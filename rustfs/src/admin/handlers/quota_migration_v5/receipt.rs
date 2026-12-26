// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids, write_bounded_operation_record};
use crate::storage::storage_api::{contract::object::HTTPPreconditions, ecstore_config::com};
use time::format_description::well_known::Rfc3339;

pub(super) const MAX_RECEIPT: usize = 512 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    pub(super) deployment: Uuid,
    pub(super) owner: [u8; 32],
    pub(super) id: Uuid,
}

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/{METHOD}/{deployment}/{}/", faster_hex::hex_string(owner))
}

impl Key {
    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner), self.id)
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Receipt, String)>> {
        let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECEIPT,
        )
        .await
        {
            Ok(result) => result,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let receipt: Receipt = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        receipt.validate(self)?;
        Ok(Some((receipt, info.etag.filter(|v| !v.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    pub(super) version: u8,
    pub(super) key: Key,
    pub(super) entries: Vec<Entry>,
    pub(super) created: OffsetDateTime,
    pub(super) finished: Option<OffsetDateTime>,
}

impl Receipt {
    pub(super) fn validate(&self, key: Key) -> S3Result<()> {
        if self.version != 1
            || self.key != key
            || key.deployment.is_nil()
            || key.id.is_nil()
            || self.finished.is_some() == self.entries.iter().any(|entry| entry.outcome == Outcome::Pending)
            || validate_buckets(self.entries.iter().map(|entry| entry.bucket.as_str())).is_err()
        {
            return Err(unavailable());
        }
        for entry in &self.entries {
            if let Some(binding) = &entry.binding {
                if binding.marker.is_nil()
                    || binding.incarnation.is_nil() != binding.legacy_created.is_some()
                    || !valid_etag(&binding.etag)
                    || BucketMetadata::is_canonical_vector_storage_bucket_id(&entry.bucket)
                {
                    return Err(unavailable());
                }
            } else if matches!(entry.outcome, Outcome::Pending | Outcome::Migrated) {
                return Err(unavailable());
            }
        }
        Ok(())
    }

    pub(super) async fn authorize_report(&self, req: &AdminRequest) -> S3Result<()> {
        authorize(req, "", self.key.owner).await?;
        for entry in &self.entries {
            if entry.outcome != Outcome::AccessDenied {
                super::super::bucket_settings_v5::iam_access(
                    req,
                    &entry.bucket,
                    vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)],
                )
                .await?;
            }
        }
        Ok(())
    }

    pub(super) async fn save(&self, store: &Arc<ECStore>, lock: &WriteCommitGuard, revision: Option<String>) -> S3Result<String> {
        self.validate(self.key)?;
        if lock.is_lock_lost() || self.key.deployment != store.id {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".to_owned()),
            if_match: revision,
            ..Default::default()
        };
        write_bounded_operation_record(store.clone(), &self.key.path(), self, conditions, MAX_RECEIPT)
            .await
            .map_err(|_| unavailable())?;
        let (saved, etag) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if saved != *self || lock.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(etag)
    }

    pub(super) fn render(&self, validate_only: bool) -> S3Result<Value> {
        let done = validate_only || self.finished.is_some();
        let prefix = if validate_only { "validate-quota-protocol" } else { METHOD };
        let mut failures = Vec::new();
        let mut buckets = Vec::with_capacity(self.entries.len());
        for (index, entry) in self.entries.iter().enumerate() {
            let outcome = if validate_only && entry.outcome == Outcome::Pending {
                json!("WOULD_MIGRATE")
            } else {
                json!(entry.outcome)
            };
            if entry.outcome.failed() {
                failures.push(json!({"field":format!("buckets[{index}]"), "reason":outcome}));
            }
            buckets.push(json!({"bucket":entry.bucket,"outcome":outcome}));
        }
        let state = if !done {
            "RUNNING"
        } else if failures.is_empty() {
            "SUCCEEDED"
        } else {
            "PARTIAL"
        };
        let mut output = json!({
            "name": format!("operations/{prefix}-{}",self.key.id), "done":done,
            "metadata": {
                "target":"buckets", "state":state, "resultsAvailable":false, "cancelable":false,
                "validateOnly":validate_only, "targetProtocol":QUOTA_RESERVATION_PROTOCOL_V2,"buckets":buckets,
                "createTime":self.created.format(&Rfc3339).map_err(|_| unavailable())?,
                "updateTime":self.finished.unwrap_or(self.created).format(&Rfc3339).map_err(|_| unavailable())?,
            },
        });
        if done {
            output["response"] = json!({
                "completed":(self.entries.len()-failures.len()).to_string(),
                "failed":failures.len().to_string(), "failures":failures,
            });
        }
        Ok(output)
    }
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let key = Key {
        deployment: store.id,
        owner: caller_digest(req)?,
        id,
    };
    let Some((row, _)) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|t| row.created > t)
        || row
            .finished
            .is_some_and(|t| OffsetDateTime::now_utc() - t >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    row.authorize_report(req).await?;
    row.render(false).map(Some)
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let path = prefix(store.id, owner);
    list_operation_ids(store, path, after, continuation).await
}
