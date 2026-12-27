// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};
use rustfs_s3_types::s3_error;

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
enum Terminal {
    Succeeded,
    Partial,
    Cancelled,
}

impl Terminal {
    fn as_str(self) -> &'static str {
        match self {
            Self::Succeeded => "SUCCEEDED",
            Self::Partial => "PARTIAL",
            Self::Cancelled => "CANCELLED",
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
enum Outcome {
    Admitted,
    Finished {
        state: Terminal,
        completed: u64,
        at: OffsetDateTime,
    },
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    deployment: Uuid,
    pub(super) id: Uuid,
    pub(super) owner: [u8; 32],
    scope: [u8; 32],
    outcome: Outcome,
}

fn path(deployment: Uuid, id: Uuid) -> String {
    format!("admin-v5/operations/kms-rekey/{deployment}/{id}.json")
}

impl Record {
    pub(super) fn new(deployment: Uuid, owner: [u8; 32], scope: &Scope) -> S3Result<Self> {
        if deployment.is_nil() {
            return Err(unavailable());
        }
        let id = match request_id(scope.request_id.as_deref())? {
            None => Uuid::new_v4(),
            Some(request) => {
                let mut hash = Sha256::new();
                hash.update(b"rustfs.admin.v5.RekeyKms.v1\0");
                hash.update(deployment.as_bytes());
                hash.update(owner);
                hash.update(request.as_bytes());
                let mut bytes = [0; 16];
                bytes.copy_from_slice(&hash.finalize()[..16]);
                uuid::Builder::from_random_bytes(bytes).into_uuid()
            }
        };
        Ok(Self {
            version: 1,
            deployment,
            id,
            owner,
            scope: scope.binding()?,
            outcome: Outcome::Admitted,
        })
    }

    pub(super) fn lock(&self) -> String {
        format!("{}:attempt", path(self.deployment, self.id))
    }

    pub(super) fn matches(&self, attempt: &Self) -> S3Result<()> {
        if self.deployment != attempt.deployment || self.owner != attempt.owner || self.id != attempt.id {
            return Err(unavailable());
        }
        if self.scope != attempt.scope {
            return Err(request_id_reused());
        }
        Ok(())
    }

    pub(super) async fn read(store: &Arc<ECStore>, id: Uuid) -> S3Result<Option<(Self, String)>> {
        if store.id.is_nil() {
            return Err(unavailable());
        }
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &path(store.id, id),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(result) => result,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let record: Self = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        if record.version != 1 || record.deployment != store.id || record.id != id {
            return Err(unavailable());
        }
        let etag = info.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?;
        Ok(Some((record, etag)))
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>, lock: &WriteCommitGuard) -> S3Result<String> {
        if lock.is_lock_lost() || store.id != self.deployment || self.outcome != Outcome::Admitted {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        };
        write_operation_record(store.clone(), &path(store.id, self.id), self, conditions)
            .await
            .map_err(|_| unavailable())?;
        let (saved, revision) = Self::read(store, self.id).await?.ok_or_else(unavailable)?;
        if saved != *self {
            return Err(unavailable());
        }
        Ok(revision)
    }

    pub(super) fn complete(&mut self, job: &RekeyJobSnapshot) -> S3Result<()> {
        if self.outcome != Outcome::Admitted || job.job_id != self.id.to_string() {
            return Err(unavailable());
        }
        let state = match job.state {
            RekeyJobState::Running => return Err(unavailable()),
            RekeyJobState::Completed if job.failed > 0 => Terminal::Partial,
            RekeyJobState::Completed => Terminal::Succeeded,
            RekeyJobState::Cancelled => Terminal::Cancelled,
        };
        self.outcome = Outcome::Finished {
            state,
            completed: job.scanned,
            at: OffsetDateTime::now_utc(),
        };
        Ok(())
    }

    pub(super) async fn finish(mut self, store: Arc<ECStore>, revision: String, job: &RekeyJobSnapshot) -> S3Result<()> {
        self.complete(job)?;
        let conditions = HTTPPreconditions {
            if_match: Some(revision),
            ..Default::default()
        };
        write_operation_record(store, &path(self.deployment, self.id), &self, conditions)
            .await
            .map_err(|_| unavailable())
    }

    pub(super) fn operation(&self, owner: [u8; 32]) -> S3Result<Value> {
        if self.owner != owner {
            return Err(s3_error!(NoSuchKey));
        }
        match self.outcome {
            Outcome::Admitted => Ok(operation(self.id, "UNKNOWN", 0)),
            Outcome::Finished { state, completed, at } => {
                if OffsetDateTime::now_utc() - at >= TERMINAL_RETENTION {
                    return Err(s3_error!(NoSuchKey));
                }
                Ok(operation(self.id, state.as_str(), completed))
            }
        }
    }
}
