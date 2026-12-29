// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A restore is admitted durably before consuming the upload. A pending
//! admission with no matching cutover is unknown, never a new application.

use super::*;
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};
use restore::Target;
use rustfs_s3_types::s3_error;

const PREFIX: &str = "create-kms-restore-";

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
pub(super) enum Outcome {
    Admitted,
    Completed,
    Failed,
    Incomplete,
    Canceled,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
    binding: [u8; 32],
    target: [u8; 32],
    pub(super) manifest: String,
    pub(super) attempt: Uuid,
    state: Outcome,
    updated: OffsetDateTime,
}

fn path(deployment: Uuid, owner: [u8; 32], id: Uuid) -> String {
    format!(
        "admin-v5/operations/kms-restore/{deployment}/{}/{id}.json",
        faster_hex::hex_string(&owner)
    )
}

fn not_found() -> S3Error {
    s3_error!(NoSuchKey, "operation not found")
}

impl Receipt {
    pub(super) fn new(
        deployment: Uuid,
        owner: [u8; 32],
        id: Uuid,
        binding: [u8; 32],
        target: [u8; 32],
        manifest: String,
    ) -> Self {
        Self {
            deployment,
            owner,
            id,
            binding,
            target,
            manifest,
            attempt: Uuid::new_v4(),
            state: Outcome::Admitted,
            updated: OffsetDateTime::now_utc(),
        }
    }

    pub(super) async fn load(store: &Arc<ECStore>, owner: [u8; 32], id: Uuid) -> S3Result<Option<(Self, String)>> {
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &path(store.id, owner, id),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(value) => value,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let saved: Self = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        if saved.deployment != store.id || saved.owner != owner || saved.id != id || saved.attempt.is_nil() {
            return Err(unavailable());
        }
        if matches!(saved.state, Outcome::Completed | Outcome::Failed | Outcome::Canceled)
            && OffsetDateTime::now_utc() - saved.updated >= TERMINAL_RETENTION
        {
            return Err(not_found());
        }
        Ok(Some((saved, info.etag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)?)))
    }

    pub(super) fn matches(&self, binding: [u8; 32]) -> S3Result<()> {
        if self.binding != binding {
            return Err(request_id_reused());
        }
        Ok(())
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>) -> S3Result<String> {
        let conditions = HTTPPreconditions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        };
        write_operation_record(store.clone(), &path(store.id, self.owner, self.id), self, conditions)
            .await
            .map_err(|_| unavailable())?;
        let (saved, revision) = Self::load(store, self.owner, self.id).await?.ok_or_else(unavailable)?;
        if saved != *self {
            return Err(unavailable());
        }
        Ok(revision)
    }

    pub(super) async fn finish(&mut self, store: &Arc<ECStore>, revision: String, state: Outcome) -> S3Result<()> {
        let conditions = HTTPPreconditions {
            if_match: Some(revision),
            ..Default::default()
        };
        self.state = state;
        self.updated = OffsetDateTime::now_utc();
        write_operation_record(store.clone(), &path(store.id, self.owner, self.id), self, conditions)
            .await
            .map_err(|_| unavailable())
    }

    fn name(&self) -> String {
        format!("kmsRestores/{}", self.id)
    }

    fn etag(&self, revision: Option<Uuid>) -> S3Result<String> {
        Ok(format!("\"{}\"", faster_hex::hex_string(&digest(&(self, revision))?)))
    }

    fn view(&self, state: &str, revision: Option<Uuid>) -> S3Result<Value> {
        Ok(json!({"name":self.name(),"progress":{"state":state},"etag":self.etag(revision)?}))
    }

    pub(super) fn canceled(&self) -> S3Result<Value> {
        self.view("CANCELED", None)
    }

    pub(super) async fn can_abort(&self, target: &Target) -> S3Result<bool> {
        if !matches!(self.state, Outcome::Admitted | Outcome::Incomplete) || self.target != target.identity {
            return Ok(false);
        }
        attempt::pending(&target.directory, self.attempt, &self.manifest)
            .await
            .map_err(|_| unavailable())
    }

    pub(super) async fn authorize_abort(&self, target: &Target, etag: &str) -> S3Result<()> {
        if self.etag(Some(target.revision))? != etag {
            return Err(etag_mismatch());
        }
        if !self.can_abort(target).await? {
            return Err(precondition());
        }
        Ok(())
    }

    pub(super) async fn operation(&self, app: &AppContext) -> S3Result<Value> {
        let (state, view) = match self.state {
            Outcome::Completed => ("SUCCEEDED", self.view("COMPLETED", None)?),
            Outcome::Canceled => ("CANCELLED", Value::Null),
            Outcome::Failed => ("FAILED", Value::Null),
            Outcome::Incomplete | Outcome::Admitted => {
                // Reacquire a fresh revision only when the original target
                // and all of the operation's staged files still match.
                if let Ok(target) = Target::current(app).await
                    && self.can_abort(&target).await?
                {
                    ("PARTIAL", self.view("INCOMPLETE", Some(target.revision))?)
                } else {
                    ("UNKNOWN", Value::Null)
                }
            }
        };
        Ok(managed_operation(
            &format!("operations/{PREFIX}{}", self.id),
            &self.name(),
            view,
            state,
            false,
        ))
    }
}

pub(in crate::admin::handlers) async fn read_operation(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    name: &str,
) -> S3Result<Option<Value>> {
    let Some(raw) = name.strip_prefix(PREFIX) else {
        return Ok(None);
    };
    let id = canonical_id(raw).ok_or_else(not_found)?;
    let app = instance(req, store)?;
    let service = app.kms().handle();
    let _guard = service.admin_write().await;
    KmsBackupV5Handler::Restore.authorize(req).await?;
    let (receipt, _) = Receipt::load(store, caller_digest(req)?, id).await?.ok_or_else(not_found)?;
    receipt.operation(&app).await.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kms_restore_receipt_fences_target_revision_and_omits_file_identity() {
        let receipt = Receipt::new(Uuid::new_v4(), [1; 32], Uuid::new_v4(), [2; 32], [3; 32], "a".repeat(64));
        assert!(receipt.matches([2; 32]).is_ok());
        assert!(receipt.matches([3; 32]).is_err());
        let first = receipt.view("INCOMPLETE", Some(Uuid::new_v4())).expect("first view");
        let reopened = receipt.view("INCOMPLETE", Some(Uuid::new_v4())).expect("reopened");
        assert_eq!(first["name"], reopened["name"]);
        assert_ne!(first["etag"], reopened["etag"]);
        assert_eq!(first.as_object().expect("view").len(), 3);
        assert_eq!(receipt.canceled().expect("canceled")["progress"]["state"], "CANCELED");
        assert!(!first.to_string().contains(&receipt.attempt.to_string()));
        assert!(!first.to_string().contains(&receipt.manifest));
        assert_ne!(
            path(receipt.deployment, receipt.owner, receipt.id),
            path(receipt.deployment, [2; 32], receipt.id)
        );
    }
}
