// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids, write_bounded_operation_record};
use crate::storage::storage_api::{contract::object::HTTPPreconditions, ecstore_config::com};
use time::format_description::well_known::Rfc3339;

const MAX_RECEIPT: usize = 16 * 1024;

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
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
        let (data, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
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
        let receipt: Receipt = serde_json::from_slice(&data).map_err(|_| unavailable())?;
        receipt.validate(self)?;
        Ok(Some((receipt, info.etag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    pub(super) version: u8,
    pub(super) key: Key,
    pub(super) binding: [u8; 32],
    pub(super) bucket: String,
    pub(super) prefix: String,
    pub(super) incarnation: Uuid,
    pub(super) total: usize,
    pub(super) completed: usize,
    pub(super) failed: usize,
    pub(super) uncertain: usize,
    pub(super) created: OffsetDateTime,
    pub(super) finished: Option<OffsetDateTime>,
}

impl Receipt {
    pub(super) fn validate(&self, key: Key) -> S3Result<()> {
        if self.version != 1
            || self.key != key
            || key.deployment.is_nil()
            || key.id.is_nil()
            || self.incarnation.is_nil()
            || bucket_id(&self.bucket).ok() != Some(self.bucket.as_str())
            || self.prefix.len() > 1024
            || self.prefix.contains('\0')
            || self.total > REPLICATION_DIFF_MAX_SCAN
            || self.completed > self.total
            || self.failed > self.total - self.completed
            || self.uncertain > self.failed
            || self.finished.is_some() && self.completed + self.failed != self.total
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn save(&self, store: &Arc<ECStore>, lock: &WriteCommitGuard, etag: Option<String>) -> S3Result<String> {
        self.validate(self.key)?;
        if lock.is_lock_lost() || self.key.deployment != store.id {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: etag.is_none().then(|| "*".into()),
            if_match: etag,
            ..Default::default()
        };
        write_bounded_operation_record(store.clone(), &self.key.path(), self, conditions, MAX_RECEIPT)
            .await
            .map_err(|_| unavailable())?;
        let (saved, revision) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if saved != *self || lock.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(revision)
    }

    pub(super) fn interrupt(&mut self) {
        let remaining = self.total - self.completed - self.failed;
        self.uncertain += remaining;
        self.failed += remaining;
        self.finished = Some(OffsetDateTime::now_utc());
    }

    pub(super) fn render(&self, validate_only: bool) -> S3Result<Value> {
        let prefix = if validate_only {
            "validate-legacy-replica-metadata"
        } else {
            METHOD
        };
        let done = validate_only || self.finished.is_some();
        let state = if !done {
            "RUNNING"
        } else if self.failed == 0 {
            "SUCCEEDED"
        } else {
            "PARTIAL"
        };
        let mut operation = json!({
            "name":format!("operations/{prefix}-{}",self.key.id),"done":done,
            "metadata":{"target":"legacyReplicaMetadata","state":state,"resultsAvailable":false,"cancelable":false,
                "validateOnly":validate_only,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?,
                "updateTime":self.finished.unwrap_or(self.created).format(&Rfc3339).map_err(|_|unavailable())?}
        });
        if done {
            let completed = if validate_only { self.total } else { self.completed };
            let mut report = json!({"completed":completed.to_string(),"failed":self.failed.to_string()});
            if self.uncertain > 0 {
                report["failures"] = json!([{"field":"planId","reason":"REPAIR_UNCONFIRMED"}]);
            }
            operation["response"] = report;
        }
        Ok(operation)
    }

    pub(super) async fn authorize(&self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        authorize(req, &self.bucket, &self.prefix, self.key.owner).await?;
        let live = store
            .find_live_bucket_incarnation_id_from_disk(&self.bucket)
            .await
            .map_err(|_| unavailable())?;
        if live != Some(self.incarnation) {
            return Err(etag_mismatch());
        }
        Ok(())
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
    let Some((receipt, _)) = key.read(store).await? else {
        return Ok(None);
    };
    if admitted_by.is_some_and(|end| receipt.created > end)
        || receipt
            .finished
            .is_some_and(|time| OffsetDateTime::now_utc() - time >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    receipt.authorize(req, store).await?;
    receipt.render(false).map(Some)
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
