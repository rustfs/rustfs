// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, write_operation_record};
use crate::admin::handlers::upload_v5::request_id_reused;
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    binding: [u8; 32],
    revision: Uuid,
    confirmed: bool,
}

pub(super) struct Claim<'a> {
    path: &'a str,
    lock: &'a WriteCommitGuard,
    record: Record,
    etag: Option<String>,
}

pub(super) fn binding(path: &str, incarnation: Uuid, change: &Change) -> S3Result<[u8; 32]> {
    let input =
        serde_json::to_vec(&(path, incarnation, &change.bucket, &change.etag, &change.update)).map_err(|_| unavailable())?;
    Ok(Sha256::digest(input).into())
}

impl<'a> Claim<'a> {
    pub(super) async fn open(
        store: &Arc<ECStore>,
        path: &'a str,
        lock: &'a WriteCommitGuard,
        binding: [u8; 32],
    ) -> S3Result<Self> {
        let mut claim = Self {
            path,
            lock,
            etag: None,
            record: Record {
                version: 1,
                binding,
                revision: Uuid::new_v4(),
                confirmed: false,
            },
        };
        claim.read(store).await?;
        Ok(claim)
    }

    async fn read(&mut self, store: &Arc<ECStore>) -> S3Result<()> {
        let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            self.path,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(result) => result,
            Err(StorageError::ConfigNotFound) => return Ok(()),
            Err(_) => return Err(unavailable()),
        };
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        if record.version != 1 || record.revision.is_nil() {
            return Err(unavailable());
        }
        if record.binding != self.record.binding {
            return Err(request_id_reused());
        }
        self.etag = Some(info.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?);
        self.record = record;
        Ok(())
    }

    pub(super) fn confirmed(&self) -> Option<Uuid> {
        self.record.confirmed.then_some(self.record.revision)
    }

    pub(super) fn committed(&self, current: Uuid) -> bool {
        self.etag.is_some() && self.record.revision == current
    }

    pub(super) async fn admit(&mut self, store: &Arc<ECStore>) -> S3Result<(Uuid, &'a WriteCommitGuard)> {
        if self.lock.is_lock_lost() {
            return Err(unavailable());
        }
        if self.etag.is_none() {
            let expected = self.record.revision;
            let condition = HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            };
            write_operation_record(store.clone(), self.path, &self.record, condition)
                .await
                .map_err(|_| unavailable())?;
            self.read(store).await?;
            if self.etag.is_none() || expected != self.record.revision || self.record.confirmed {
                return Err(unavailable());
            }
        }
        Ok((self.record.revision, self.lock))
    }

    pub(super) async fn finish(mut self, store: &Arc<ECStore>) -> S3Result<()> {
        if self.lock.is_lock_lost() {
            return Err(unavailable());
        }
        let condition = HTTPPreconditions {
            if_match: Some(self.etag.ok_or_else(unavailable)?),
            ..Default::default()
        };
        self.record.confirmed = true;
        write_operation_record(store.clone(), self.path, &self.record, condition)
            .await
            .map_err(|_| unavailable())
    }
}
