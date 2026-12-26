// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids, write_bounded_operation_record};
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use time::format_description::well_known::Rfc3339;

const MAX_RECORD_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
}

fn prefix(deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/tier-change/{deployment}/{}/", faster_hex::hex_string(owner))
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
        if record.version != 1
            || record.key != self
            || record
                .outcome
                .as_ref()
                .is_some_and(|outcome| outcome.finished < record.created)
        {
            return Err(unavailable());
        }
        Ok(Some((record, info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize, Clone, Copy)]
enum Failure {
    Missing,
    Stale,
    Invalid,
    Exists,
    InUse,
    Unavailable,
}

impl Failure {
    fn capture(error: &S3Error) -> Self {
        match error.code().as_str() {
            "NoSuchKey" => Self::Missing,
            "EtagMismatch" => Self::Stale,
            "InvalidArgument" => Self::Invalid,
            "TierAlreadyExists" => Self::Exists,
            "TierInUse" => Self::InUse,
            _ => Self::Unavailable,
        }
    }

    fn error(self) -> S3Error {
        match self {
            Self::Missing => s3_error!(NoSuchKey),
            Self::Stale => etag_mismatch(),
            Self::Invalid => invalid(),
            Self::Unavailable => unavailable(),
            Self::Exists | Self::InUse => {
                let code = if self == Self::Exists {
                    "TierAlreadyExists"
                } else {
                    "TierInUse"
                };
                let mut error = S3Error::new(S3ErrorCode::Custom(code.into()));
                error.set_status_code(StatusCode::CONFLICT);
                error
            }
        }
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Outcome {
    finished: OffsetDateTime,
    result: Result<Value, Failure>,
}

#[derive(PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    key: Key,
    kind: MethodKind,
    digest: [u8; 32],
    created: OffsetDateTime,
    outcome: Option<Outcome>,
}

impl Record {
    pub(super) fn new(key: Key, kind: MethodKind, digest: [u8; 32]) -> Self {
        Self {
            version: 1,
            key,
            kind,
            digest,
            created: OffsetDateTime::now_utc(),
            outcome: None,
        }
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>) -> S3Result<String> {
        self.save(store, None).await
    }

    async fn save(&self, store: &Arc<ECStore>, previous: Option<String>) -> S3Result<String> {
        let conditions = HTTPPreconditions {
            if_none_match: previous.is_none().then(|| "*".to_owned()),
            if_match: previous,
            ..Default::default()
        };
        // A lost acknowledgement must not result in a second admission.
        let written = write_bounded_operation_record(store.clone(), &self.key.path(), self, conditions, MAX_RECORD_BYTES).await;
        if written.is_err() && self.outcome.is_none() {
            return Err(unavailable());
        }
        let (saved, tag) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if saved != *self {
            return Err(unavailable());
        }
        Ok(tag)
    }

    pub(super) async fn finish(mut self, store: &Arc<ECStore>, tag: String, result: S3Result<Value>) -> S3Result<Value> {
        self.outcome = Some(Outcome {
            finished: OffsetDateTime::now_utc(),
            result: result.map_err(|err| Failure::capture(&err)),
        });
        self.save(store, Some(tag)).await?;
        self.replay(self.kind, self.digest)
    }

    pub(super) fn replay(&self, kind: MethodKind, digest: [u8; 32]) -> S3Result<Value> {
        if kind != self.kind || digest != self.digest || self.expired() {
            return Err(request_id_reused());
        }
        if let Some(Outcome {
            result: Err(failure), ..
        }) = &self.outcome
        {
            return Err(failure.error());
        }
        if kind.operation() {
            return self.render();
        }
        match self.outcome.as_ref().map(|outcome| &outcome.result) {
            Some(Ok(value)) => Ok(value.clone()),
            _ => Err(unavailable()),
        }
    }

    fn expired(&self) -> bool {
        self.outcome
            .as_ref()
            .is_some_and(|outcome| OffsetDateTime::now_utc() - outcome.finished >= TERMINAL_RETENTION)
    }

    fn render(&self) -> S3Result<Value> {
        let state = match &self.outcome {
            Some(outcome) if outcome.result.is_ok() => "SUCCEEDED",
            Some(_) => "FAILED",
            None if OffsetDateTime::now_utc() - self.created > time::Duration::minutes(2) => "UNKNOWN",
            None => "RUNNING",
        };
        let mut operation = json!({
            "name":format!("operations/tier-change-{}",self.key.id),
            "done":self.outcome.is_some(),
            "metadata":{"state":state,"target":"tiers","resultsAvailable":false,"cancelable":false,
                "createTime":self.created.format(&Rfc3339).map_err(|_|unavailable())?}
        });
        if let Some(outcome) = &self.outcome {
            operation["metadata"]["updateTime"] = json!(outcome.finished.format(&Rfc3339).map_err(|_| unavailable())?);
            match &outcome.result {
                Ok(value) => operation["response"] = value.clone(),
                Err(failure) => {
                    let code = match failure {
                        Failure::Missing => 5,
                        Failure::Invalid => 3,
                        Failure::Stale => 10,
                        Failure::InUse => 9,
                        Failure::Exists => 6,
                        Failure::Unavailable => 14,
                    };
                    operation["error"] =
                        json!({"code":code,"message":"Tier configuration change was not confirmed.","details":[]});
                }
            }
        }
        Ok(operation)
    }
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("tier-change-").and_then(canonical_id) else {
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
    if !receipt.kind.operation() || admitted_by.is_some_and(|cutoff| receipt.created > cutoff) || receipt.expired() {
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
