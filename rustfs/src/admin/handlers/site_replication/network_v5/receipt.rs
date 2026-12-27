// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{
    MAX_RECORD_BYTES, TERMINAL_RETENTION, caller_digest, list_operation_ids, write_operation_record,
};
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use rustfs_s3_types::s3_error;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
}

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/test-site-network/{deployment}/{}/", faster_hex::hex_string(owner))
}

impl Key {
    pub(super) fn new(deployment: Uuid, owner: [u8; 32], id: Uuid) -> Self {
        Self { deployment, owner, id }
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.deployment, &self.owner), self.id)
    }

    pub(super) async fn check_owner(self, req: &AdminRequest, store: &Arc<ECStore>) -> S3Result<()> {
        if store.id != self.deployment || authorize(req, store).await? != self.owner {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Record, String)>> {
        if store.id.is_nil() || store.id != self.deployment {
            return Err(unavailable());
        }
        let (raw, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(value) => value,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let record: Record = serde_json::from_slice(&raw).map_err(|_| unavailable())?;
        if record.version != 1 || record.key != self || !record.valid_outcome() {
            return Err(unavailable());
        }
        Ok(Some((record, info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Outcome {
    finished: OffsetDateTime,
    samples: Option<Vec<Sample>>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    key: Key,
    digest: [u8; 32],
    created: OffsetDateTime,
    outcome: Option<Outcome>,
}

impl Record {
    pub(super) fn new(key: Key, digest: [u8; 32]) -> Self {
        Self {
            version: 1,
            key,
            digest,
            created: OffsetDateTime::now_utc(),
            outcome: None,
        }
    }

    fn valid_outcome(&self) -> bool {
        let Some(samples) = self.outcome.as_ref().and_then(|outcome| outcome.samples.as_ref()) else {
            return true;
        };
        (1..=MAX_SITES).contains(&samples.len())
            && samples
                .iter()
                .all(|sample| !sample.site.is_nil() && sample.latency_ns <= MAX_NS)
            && samples.windows(2).all(|pair| pair[0].site < pair[1].site)
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>) -> S3Result<String> {
        write_operation_record(
            store.clone(),
            &self.key.path(),
            self,
            HTTPPreconditions {
                if_none_match: Some("*".to_owned()),
                ..Default::default()
            },
        )
        .await
        .map_err(|_| unavailable())?;
        let (claim, tag) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if claim != *self {
            return Err(unavailable());
        }
        Ok(tag)
    }

    pub(super) async fn finish(mut self, store: &Arc<ECStore>, tag: String, samples: Option<Vec<Sample>>) -> S3Result<Value> {
        self.outcome = Some(Outcome {
            finished: OffsetDateTime::now_utc(),
            samples,
        });
        if !self.valid_outcome() {
            return Err(unavailable());
        }
        if write_operation_record(
            store.clone(),
            &self.key.path(),
            &self,
            HTTPPreconditions {
                if_match: Some(tag),
                ..Default::default()
            },
        )
        .await
        .is_err()
        {
            let (confirmed, _) = self.key.read(store).await?.ok_or_else(unavailable)?;
            if confirmed != self {
                return Err(unavailable());
            }
        }
        self.render()
    }

    pub(super) fn replay(&self, digest: [u8; 32]) -> S3Result<Value> {
        if self.digest != digest {
            return Err(request_id_reused());
        }
        self.render()
    }

    fn render(&self) -> S3Result<Value> {
        let state = match &self.outcome {
            Some(outcome) if outcome.samples.is_some() => "SUCCEEDED",
            Some(_) => "FAILED",
            // A crash after admission leaves the original measurement
            // unconfirmed. A request replay must never re-probe the peer.
            None if OffsetDateTime::now_utc() - self.created > time::Duration::seconds(10) => "UNKNOWN",
            None => "RUNNING",
        };
        let mut operation = json!({
            "name":format!("operations/test-site-network-{}",self.key.id),
            "done":self.outcome.is_some(),
            "metadata":{
                "state":state,"target":"siteReplication","resultsAvailable":false,"cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?
            }
        });
        if let Some(outcome) = &self.outcome {
            operation["metadata"]["updateTime"] = json!(outcome.finished.format(&Rfc3339).map_err(|_| unavailable())?);
            if let Some(samples) = &outcome.samples {
                let rows = samples
                    .iter()
                    .map(|sample| {
                        json!({
                            "site":format!("replicationSites/{}",sample.site),
                            "latency":format!("{}.{:09}s",sample.latency_ns/1_000_000_000,sample.latency_ns%1_000_000_000)
                        })
                    })
                    .collect::<Vec<_>>();
                operation["response"] = json!({"samples":rows});
            } else {
                operation["error"] = json!({"code":14,"message":"Site network measurement unavailable.","details":[]});
            }
        }
        Ok(operation)
    }
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("test-site-network-").and_then(canonical_id) else {
        return Ok(None);
    };
    Ok(Some(
        visible(req, store, id, None)
            .await?
            .ok_or_else(|| s3_error!(NoSuchKey, "operation not found"))?,
    ))
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let key = Key::new(store.id, caller_digest(req)?, id);
    let Some((receipt, _)) = key.read(store).await? else { return Ok(None) };
    if admitted_by.is_some_and(|cutoff| receipt.created > cutoff)
        || receipt
            .outcome
            .as_ref()
            .is_some_and(|outcome| OffsetDateTime::now_utc() - outcome.finished >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    key.check_owner(req, store).await?;
    receipt.render().map(Some)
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
