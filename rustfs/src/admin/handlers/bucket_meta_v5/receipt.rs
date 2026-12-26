// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids, write_bounded_operation_record};
use crate::storage::storage_api::{contract::object::HTTPPreconditions, ecstore_config::com};
use time::format_description::well_known::Rfc3339;

pub(super) const MAX_RECEIPT: usize = 192 * 1024;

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

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Outcome {
    Pending,
    Applied,
    Failed,
    Unconfirmed,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    pub(super) version: u8,
    pub(super) key: Key,
    pub(super) upload: Uuid,
    pub(super) plan: String,
    pub(super) entries: Vec<(String, Outcome)>,
    pub(super) created: OffsetDateTime,
    pub(super) finished: Option<OffsetDateTime>,
}

impl Receipt {
    fn validate(&self, key: Key) -> S3Result<()> {
        if self.version != 1
            || self.key != key
            || key.id.is_nil()
            || key.deployment.is_nil()
            || self.upload.is_nil()
            || !valid_plan(&self.plan)
            || !(1..=MAX_BUCKETS).contains(&self.entries.len())
            || self.entries.iter().any(|(bucket, _)| !valid_bucket(bucket))
            || self.entries.windows(2).any(|pair| pair[0].0 >= pair[1].0)
            || self.finished.is_some() == self.entries.iter().any(|(_, outcome)| *outcome == Outcome::Pending)
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn authorize_report(&self, req: &AdminRequest) -> S3Result<()> {
        for (bucket, _) in &self.entries {
            authorize(req, bucket, self.key.owner).await?;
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
        let prefix = if validate_only {
            "validate-bucket-metadata-import"
        } else {
            METHOD
        };
        let done = validate_only || self.finished.is_some();
        let mut applied = 0usize;
        let mut unconfirmed = 0usize;
        let mut failures = Vec::new();
        for (i, (_, outcome)) in self.entries.iter().enumerate() {
            match outcome {
                Outcome::Applied => applied += 1,
                Outcome::Failed => failures.push(json!({"field":format!("buckets[{i}]"),"reason":"IMPORT_FAILED"})),
                Outcome::Unconfirmed => unconfirmed += 1,
                Outcome::Pending => {}
            }
        }
        let state = if !done {
            "RUNNING"
        } else if unconfirmed > 0 || !failures.is_empty() {
            "PARTIAL"
        } else {
            "SUCCEEDED"
        };
        let mut output = json!({
            "name":format!("operations/{prefix}-{}",self.key.id),"done":done,
            "metadata":{
                "target":"bucketMetadataImports","state":state,"resultsAvailable":false,"cancelable":false,
                "validateOnly":validate_only,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?,
                "updateTime":self.finished.unwrap_or(self.created).format(&Rfc3339).map_err(|_|unavailable())?,
            }
        });
        if done {
            output["response"] = json!({
                "applied":applied.to_string(),"skipped":"0","failed":failures.len().to_string(),
                "unconfirmed":unconfirmed.to_string(),"failures":failures,"planId":self.plan,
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
