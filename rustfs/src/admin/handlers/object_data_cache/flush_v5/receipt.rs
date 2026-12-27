// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::{
    diagnostics_v5::cache_view,
    mutation_receipt_v5::{open_record, seal_record},
    operation_claims_v5::{TERMINAL_RETENTION, caller_digest, list_operation_ids, write_bounded_operation_record},
    upload_v5::canonical_id,
};
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_error::Error as StorageError,
};
use serde_json::json;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use zeroize::Zeroizing;

// The encrypted selector can include a 1 KiB object name with JSON escapes.
const MAX_RECORD_BYTES: usize = 16 * 1024;
const METHOD: &str = "flush-object-data-cache";

#[derive(Clone, Copy, Eq, PartialEq, Serialize, Deserialize)]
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
        if store.id != self.deployment || self.deployment.is_nil() {
            return Err(unavailable());
        }
        let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(result) => result,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let row: Receipt = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        row.validate(self)?;
        Ok(Some((row, info.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Sample {
    finished: OffsetDateTime,
    entries: Option<u64>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Receipt {
    version: u8,
    key: Key,
    node: String,
    digest: [u8; 32],
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sealed_scope: Option<String>,
    created: OffsetDateTime,
    sample: Option<Sample>,
}

impl Receipt {
    pub(super) async fn new(flush: &Flush, fallback: Option<Vec<u8>>) -> S3Result<Self> {
        let fallback = fallback.map(Zeroizing::new);
        let sealed_scope = match flush.scope {
            Scope::All => None,
            _ => {
                let key = rustfs_iam::keyring::encrypt_key()
                    .map(Zeroizing::new)
                    .or(fallback)
                    .ok_or_else(unavailable)?;
                Some(seal_record(key, (flush.key, flush.digest, flush.scope.clone())).await?)
            }
        };
        Ok(Self {
            version: if sealed_scope.is_some() { 2 } else { 1 },
            sealed_scope,
            key: flush.key,
            node: flush.node.clone(),
            digest: flush.digest,
            created: OffsetDateTime::now_utc(),
            sample: None,
        })
    }

    pub(super) async fn scope(&self, fallback: Option<Vec<u8>>) -> S3Result<Scope> {
        let fallback = fallback.map(Zeroizing::new);
        let Some(sealed) = &self.sealed_scope else {
            // Original receipts had no selector and required a global grant.
            return Ok(Scope::All);
        };
        let (key, digest, scope): (Key, [u8; 32], Scope) = open_record(sealed, fallback).await?;
        if key != self.key || digest != self.digest || matches!(scope, Scope::All) {
            return Err(unavailable());
        }
        Ok(scope)
    }

    fn validate(&self, key: Key) -> S3Result<()> {
        if !matches!((self.version, self.sealed_scope.is_some()), (1, false) | (2, true))
            || self.key != key
            || !self
                .node
                .strip_prefix("nodes/")
                .is_some_and(|id| id.len() == 64 && id.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()))
        {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) fn matches(&self, flush: &Flush) -> S3Result<()> {
        self.validate(flush.key)?;
        if self.digest != flush.digest {
            return Err(request_id_reused());
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, entries: Option<u64>) {
        self.sample = Some(Sample {
            finished: OffsetDateTime::now_utc(),
            entries,
        });
    }

    pub(super) async fn save(&self, store: &Arc<ECStore>, lock: &WriteCommitGuard, revision: Option<String>) -> S3Result<String> {
        self.validate(self.key)?;
        if store.id != self.key.deployment
            || store.id.is_nil()
            || lock.is_lock_lost()
            || self.sample.is_some() != revision.is_some()
        {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".to_owned()),
            if_match: revision,
            ..Default::default()
        };
        write_bounded_operation_record(store.clone(), &self.key.path(), self, conditions, MAX_RECORD_BYTES)
            .await
            .map_err(|_| unavailable())?;
        let (saved, etag) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if saved != *self || lock.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(etag)
    }

    pub(super) async fn response(&self, req: &AdminRequest, app: &Arc<AppContext>) -> S3Result<Value> {
        let include_entries = self.sample.as_ref().is_some_and(|sample| sample.entries.is_some())
            && can_see_entries(req, app, self.key.owner).await;
        self.render(include_entries, OffsetDateTime::now_utc())
    }

    pub(super) fn render(&self, include_entries: bool, now: OffsetDateTime) -> S3Result<Value> {
        let state = match self.sample {
            Some(_) => "SUCCEEDED",
            None if now - self.created > Duration::minutes(15) => "UNKNOWN",
            None => "RUNNING",
        };
        let mut operation = json!({
            "name":format!("operations/{METHOD}-{}",self.key.id),"done":self.sample.is_some(),
            "metadata":{"target":"objectDataCache","state":state,"resultsAvailable":false,"cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?}
        });
        if let Some(sample) = &self.sample {
            operation["metadata"]["updateTime"] = json!(sample.finished.format(&Rfc3339).map_err(|_| unavailable())?);
            operation["response"] = cache_view(&self.node, sample.entries.filter(|_| include_entries));
        }
        Ok(operation)
    }
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("flush-object-data-cache-").and_then(canonical_id) else {
        return Ok(None);
    };
    visible(req, store, id, None).await
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let owner = caller_digest(req)?;
    let key = Key {
        deployment: store.id,
        owner,
        id,
    };
    let Some((receipt, _)) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|t| receipt.created > t)
        || receipt
            .sample
            .as_ref()
            .is_some_and(|sample| OffsetDateTime::now_utc() - sample.finished >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    let context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let scope = receipt.scope(root_key(&context)).await?;
    let app = authorize(req, store, owner, &scope).await?;
    receipt.response(req, &app).await.map(Some)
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
