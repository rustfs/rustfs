// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, write_operation_record};
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};

impl Change {
    pub(super) fn receipt_path(&self, cluster: Uuid, caller: &[u8; 32], id: Uuid) -> S3Result<String> {
        if cluster.is_nil() {
            return Err(unavailable());
        }
        let method = if self.mode.is_some() { "update" } else { "reset" };
        Ok(format!(
            "admin-v5/operations/bucket-modes/{cluster}/{}/{method}/{}/{id}.json",
            self.section.suffix(),
            faster_hex::hex_string(caller)
        ))
    }

    pub(super) fn binding(&self, path: &str, incarnation: Uuid) -> S3Result<[u8; 32]> {
        let values = serde_json::to_vec(&(path, &self.bucket, incarnation, &self.etag, &self.mode)).map_err(|_| unavailable())?;
        Ok(Sha256::digest(values).into())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    binding: [u8; 32],
    marker: Uuid,
    saved: Option<Resource>,
}

pub(super) struct Claim<'a> {
    path: &'a str,
    guard: &'a WriteCommitGuard,
    record: Record,
    revision: Option<String>,
}

impl<'a> Claim<'a> {
    pub(super) async fn lookup(
        store: &Arc<ECStore>,
        path: &'a str,
        change: &Change,
        incarnation: Uuid,
        guard: &'a WriteCommitGuard,
    ) -> S3Result<Self> {
        let binding = change.binding(path, incarnation)?;
        let mut claim = Self {
            path,
            guard,
            record: Record {
                version: 1,
                binding,
                marker: Uuid::new_v4(),
                saved: None,
            },
            revision: None,
        };
        claim.load(store).await?;
        if let Some(resource) = claim.saved()
            && (resource.name != change.section.name(&change.bucket)
                || !valid_etag(&resource.etag)
                || resource.inherited != change.mode.is_none()
                || (change.section.validate_mode(&resource.mode).is_err()
                    && !(matches!(change.section, Section::Durability) && resource.mode == "legacy-off")))
        {
            return Err(unavailable());
        }
        Ok(claim)
    }

    async fn load(&mut self, store: &Arc<ECStore>) -> S3Result<()> {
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
        if record.version != 1 || record.marker.is_nil() {
            return Err(unavailable());
        }
        if self.record.binding != record.binding {
            return Err(request_id_reused());
        }
        self.revision = Some(info.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?);
        self.record = record;
        Ok(())
    }

    pub(super) fn saved(&self) -> Option<&Resource> {
        self.record.saved.as_ref()
    }

    pub(super) fn marker(&self) -> Uuid {
        self.record.marker
    }

    pub(super) async fn admit(&mut self, store: &Arc<ECStore>) -> S3Result<()> {
        if self.revision.is_some() {
            return Ok(());
        }
        if self.guard.is_lock_lost() {
            return Err(unavailable());
        }
        let condition = HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        };
        write_operation_record(store.clone(), self.path, &self.record, condition)
            .await
            .map_err(|_| unavailable())?;
        let marker = self.marker();
        self.load(store).await?;
        if self.revision.is_none() || self.marker() != marker || self.saved().is_some() {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn finish(mut self, store: &Arc<ECStore>, saved: &Resource) -> S3Result<()> {
        if self.guard.is_lock_lost() {
            return Err(unavailable());
        }
        let condition = HTTPPreconditions {
            if_match: Some(self.revision.ok_or_else(unavailable)?),
            ..Default::default()
        };
        self.record.saved = Some(saved.clone());
        write_operation_record(store.clone(), self.path, &self.record, condition)
            .await
            .map_err(|_| unavailable())
    }
}
