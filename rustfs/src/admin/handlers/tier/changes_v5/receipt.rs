// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{
    TERMINAL_RETENTION, list_operation_ids, read_bounded_operation_record, record_write_preconditions,
    write_bounded_operation_record,
};
use rustfs_s3_types::s3_error;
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
        read_bounded_operation_record(store, &self.path(), MAX_RECORD_BYTES, unavailable, |record: &Record| {
            if record.version != 1
                || record.key != self
                || record
                    .outcome
                    .as_ref()
                    .is_some_and(|outcome| outcome.finished < record.created)
            {
                return Err(unavailable());
            }
            Ok(())
        })
        .await
    }
}

#[derive(PartialEq, Eq, Serialize, Deserialize, Clone, Copy)]
enum Failure {
    Missing,
    Stale,
    Invalid,
    CredentialsRejected,
    Exists,
    InUse,
    Cancelled,
    Unavailable,
    Stalled,
}

impl Failure {
    fn capture(error: &S3Error) -> Self {
        match error.code().as_str() {
            "NoSuchKey" => Self::Missing,
            "EtagMismatch" => Self::Stale,
            "InvalidArgument" => Self::Invalid,
            "TierInvalidCredentials" => Self::CredentialsRejected,
            "TierAlreadyExists" => Self::Exists,
            "TierInUse" => Self::InUse,
            "TierMutationCancelled" => Self::Cancelled,
            "TierProofStalled" => Self::Stalled,
            _ => Self::Unavailable,
        }
    }

    fn error(self) -> S3Error {
        match self {
            Self::Missing => s3_error!(NoSuchKey),
            Self::Stale => etag_mismatch(),
            Self::Invalid => invalid(),
            Self::CredentialsRejected => credentials_rejected(),
            Self::Stalled => proof_stalled(),
            Self::Unavailable => unavailable(),
            Self::Exists => conflict("TierAlreadyExists"),
            Self::InUse => conflict("TierInUse"),
            Self::Cancelled => conflict("TierMutationCancelled"),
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
        let conditions = record_write_preconditions(previous);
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
            Some(Outcome {
                result: Err(Failure::Cancelled),
                ..
            }) => "CANCELLED",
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
                        Failure::Stalled => 4,
                        Failure::Cancelled => 1,
                        Failure::Missing => 5,
                        Failure::Invalid | Failure::CredentialsRejected => 3,
                        Failure::Stale => 10,
                        Failure::InUse => 9,
                        Failure::Exists => 6,
                        Failure::Unavailable => 14,
                    };
                    let message = match failure {
                        Failure::Stalled => "The tier reference check stopped making progress.",
                        Failure::Cancelled => "The tier mutation was cancelled.",
                        Failure::InUse => "The tier is still in use.",
                        _ => "Tier configuration change was not confirmed.",
                    };
                    operation["error"] = json!({"code":code,"message":message,"details":[]});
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::admin_v5::{handler_error, response};
    use http_body_util::BodyExt as _;

    #[tokio::test]
    async fn rejected_credentials_remain_specific_after_replay() {
        let error = update_error(TierConfigUpdateError::Mutation(ERR_TIER_INVALID_CREDENTIALS.clone()));
        let replay = Failure::capture(&error).error();
        let (http, _, body) = response(handler_error(replay)).into_parts();
        assert_eq!(http, StatusCode::BAD_REQUEST);
        let wire: Value = serde_json::from_slice(&body.collect().await.unwrap().to_bytes()).unwrap();
        assert_eq!(wire["error"]["details"][0]["reason"], "TIER_INVALID_CREDENTIALS");
        assert_ne!(Failure::capture(&invalid()).error().code(), error.code());
    }

    #[tokio::test]
    async fn tier_proof_decisions_survive_receipt_replay() {
        for (code, state, rpc_code, status, reason) in [
            (ERR_TIER_BACKEND_IN_USE.code.as_str(), "FAILED", 9, "FAILED_PRECONDITION", "TIER_IN_USE"),
            (
                ERR_TIER_BACKEND_NOT_EMPTY.code.as_str(),
                "FAILED",
                9,
                "FAILED_PRECONDITION",
                "TIER_IN_USE",
            ),
            ("TierMutationCancelled", "CANCELLED", 1, "ABORTED", "TIER_MUTATION_CANCELLED"),
        ] {
            let failure = AdminError::new(code, "private backend diagnostic", StatusCode::CONFLICT);
            let error = update_error(TierConfigUpdateError::Publish(failure));
            assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
            for kind in [MethodKind::Delete, MethodKind::Clear] {
                let key = Key::new(Uuid::new_v4(), [4; 32], Uuid::new_v4());
                let mut record = Record::new(key, kind, [3; 32]);
                record.outcome = Some(Outcome {
                    finished: record.created,
                    result: Err(Failure::capture(&error)),
                });
                let bytes = serde_json::to_string(&record).unwrap();
                assert!(!bytes.contains("private backend diagnostic"));
                let saved: Record = serde_json::from_str(&bytes).unwrap();
                let replay = saved.replay(kind, [3; 32]).unwrap_err();
                assert_eq!(replay.code(), error.code());
                let (http, _, body) = response(handler_error(replay)).into_parts();
                assert_eq!(http, StatusCode::CONFLICT);
                let wire: Value = serde_json::from_slice(&body.collect().await.unwrap().to_bytes()).unwrap();
                assert_eq!(wire["error"]["status"], status);
                assert_eq!(wire["error"]["details"][0]["reason"], reason);
                let operation = saved.render().unwrap();
                assert_eq!(operation["done"], true);
                assert_eq!(operation["metadata"]["state"], state);
                assert_eq!(operation["error"]["code"], rpc_code);
                assert!(operation.get("response").is_none());
            }
        }
    }

    #[tokio::test]
    async fn tier_pending_proof_cleanup_is_not_a_confirmed_cancellation() {
        for (code, status) in [
            ("TierProofStalled", StatusCode::GATEWAY_TIMEOUT),
            ("TierMutationCleanupPending", StatusCode::SERVICE_UNAVAILABLE),
        ] {
            let failure = AdminError::new(code, "private backend diagnostic", status);
            let error = update_error(TierConfigUpdateError::Publish(failure));
            assert_eq!(Failure::capture(&error).error().status_code(), Some(StatusCode::SERVICE_UNAVAILABLE));
            let replay = Failure::capture(&error).error();
            let (_, _, body) = response(handler_error(replay)).into_parts();
            let wire: Value = serde_json::from_slice(&body.collect().await.unwrap().to_bytes()).unwrap();
            let reason = if code == "TierProofStalled" {
                "TIER_PROOF_STALLED"
            } else {
                "SERVICE_UNAVAILABLE"
            };
            assert_eq!(wire["error"]["details"][0]["reason"], reason);
        }
    }
}
