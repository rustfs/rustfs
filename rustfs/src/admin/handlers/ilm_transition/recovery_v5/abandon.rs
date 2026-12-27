// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Confirm a specific exported recovery observation. The execution receipt is
//! bound to the actor, record and export. Only the digest and result persist.

use super::*;
use crate::admin::handlers::admin_v5::deployment_methods;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, credential_digest, write_operation_record};
use crate::admin::handlers::upload_v5::request_id_reused;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_object::WriteCommitGuard,
    with_config_object_write_lock,
};
use rustfs_s3_types::s3_error;

pub(in crate::admin::handlers) struct AbandonRemoteCleanupV5Handler;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Reason {
    LegacyRemoteCleanupAbandoned,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Request {
    mode: Mode,
    observation_receipt: String,
    export_id: String,
    export_sha256: String,
    reason_code: Reason,
    #[serde(default, deserialize_with = "present_value")]
    confirm: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    acknowledge_remote_cleanup_abandoned: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Copy, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum State {
    Ready,
    Applying,
    Completed,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResultView {
    state: State,
    receipt: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Claim {
    binding: [u8; 32],
    result: Option<ResultView>,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn timestamp() -> S3Result<i64> {
    i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).map_err(|_| unavailable())
}

async fn authorize(req: &AdminRequest) -> S3Result<(String, [u8; 32])> {
    if req.credentials().is_none() {
        return Err(admin_s3_error(AdminS3ErrorCode::InvalidRequest, "authentication required"));
    }
    let credential = authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::SetTierAction)]).await?;
    Ok((recovery_actor_sha256(&credential), credential_digest(&credential)))
}

impl Request {
    fn validate(&self) -> S3Result<(bool, Option<Uuid>)> {
        let preview = self.mode.preview(self.confirm)?;
        if self.observation_receipt.is_empty() || self.acknowledge_remote_cleanup_abandoned != self.confirm {
            return Err(s3_error!(InvalidArgument));
        }
        validate_recovery_sha256(&self.export_id, "invalid recovery export")?;
        validate_recovery_sha256(&self.export_sha256, "invalid recovery export checksum")?;
        Ok((preview, request_id(self.request_id.as_deref())?))
    }

    fn scope(&self, req: &AdminRequest, record: &str) -> S3Result<PageScope> {
        PageScope::new(req, "AbandonRemoteCleanup", &(record, &self.export_id, &self.export_sha256))
    }

    async fn preview(&self, req: &AdminRequest, store: Arc<ECStore>, record: &str, actor: &str) -> S3Result<ResultView> {
        let scope = observation_scope(req, record)?;
        let observation = current_evidence(&scope, store.clone(), record, &self.observation_receipt).await?;
        dry_run_recovery_disposition(store, &observation, &self.export_id, &self.export_sha256, actor, timestamp()?)
            .await
            .map_err(map_recovery_disposition_error)?;
        let expires = (OffsetDateTime::now_utc() + ILM_RECOVERY_OBSERVATION_RECEIPT_TTL).unix_timestamp();
        let receipt = self.scope(req, record)?.encode(&(observation, expires))?;
        Ok(ResultView {
            state: State::Ready,
            receipt,
        })
    }

    async fn execute(
        &self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        record: &str,
        actor: &str,
        path: &str,
        lock: &WriteCommitGuard,
    ) -> S3Result<ResultView> {
        let binding = Sha256::digest(serde_json::to_vec(&(record, self)).map_err(|_| unavailable())?).into();
        let mut claim = Claim { binding, result: None };
        let existing = read(store, path).await?;
        if existing.as_ref().is_some_and(|(saved, _)| saved.binding != binding) {
            return Err(request_id_reused());
        }
        let existing = match existing {
            Some((
                Claim {
                    result: Some(result), ..
                },
                _,
            )) => {
                if result.state == State::Ready || validate_recovery_sha256(&result.receipt, "invalid disposition").is_err() {
                    return Err(unavailable());
                }
                return Ok(result);
            }
            other => other,
        };
        let (observation, expires): (IlmRecoveryExportObservation, i64) = self
            .scope(req, record)?
            .decode(Some(&self.observation_receipt))
            .map_err(|_| etag_mismatch())?
            .ok_or_else(etag_mismatch)?;
        if observation.control_id != record || expires <= OffsetDateTime::now_utc().unix_timestamp() {
            return Err(etag_mismatch());
        }
        let revision = match existing {
            Some((_, revision)) => revision,
            None => {
                claim.save(store, path, lock, None).await?;
                let (saved, revision) = read(store, path).await?.ok_or_else(unavailable)?;
                if saved.binding != binding || saved.result.is_some() {
                    return Err(unavailable());
                }
                revision
            }
        };
        if lock.is_lock_lost() {
            return Err(unavailable());
        }
        if authorize_recovery_admin_request(req, AdminAction::SetTierAction).await? != actor {
            return Err(s3_error!(AccessDenied));
        }
        if expires <= OffsetDateTime::now_utc().unix_timestamp() {
            return Err(etag_mismatch());
        }
        // An interrupted attempt resumes through the storage disposition's
        // original identity. It rechecks the exact copies and export proof.
        let result =
            execute_recovery_disposition(store.clone(), &observation, &self.export_id, &self.export_sha256, actor, timestamp()?)
                .await
                .map_err(map_recovery_disposition_error)?;
        let state = match recovery_disposition_response_state(result.state)? {
            IlmRecoveryDispositionResponseState::Applying => State::Applying,
            IlmRecoveryDispositionResponseState::Completed => State::Completed,
        };
        claim.result = Some(ResultView {
            state,
            receipt: result.disposition_id,
        });
        claim.save(store, path, lock, Some(revision)).await?;
        claim.result.ok_or_else(unavailable)
    }
}

async fn read(store: &Arc<ECStore>, path: &str) -> S3Result<Option<(Claim, String)>> {
    let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store.clone(),
        path,
        &StorageObjectOptions::default(),
        MAX_RECORD_BYTES,
    )
    .await
    {
        Ok(entry) => entry,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    let revision = info.etag.filter(|tag| !tag.is_empty()).ok_or_else(unavailable)?;
    Ok(Some((serde_json::from_slice(&bytes).map_err(|_| unavailable())?, revision)))
}

impl Claim {
    async fn save(&self, store: &Arc<ECStore>, path: &str, lock: &WriteCommitGuard, revision: Option<String>) -> S3Result<()> {
        if lock.is_lock_lost() {
            return Err(unavailable());
        }
        let conditions = HTTPPreconditions {
            if_none_match: revision.is_none().then(|| "*".to_owned()),
            if_match: revision,
            ..Default::default()
        };
        write_operation_record(store.clone(), path, self, conditions)
            .await
            .map_err(|_| unavailable())
    }
}

#[async_trait::async_trait]
impl Operation for AbandonRemoteCleanupV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (actor, owner) = authorize(&req).await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        if store.id.is_nil() || !deployment_methods(&req, &store).await.contains(&"AbandonRemoteCleanup") {
            return Err(unavailable());
        }
        let record = params.get("record").ok_or_else(|| s3_error!(InvalidArgument))?.to_owned();
        validate_recovery_sha256(&record, "invalid recovery record")?;
        let input: Request = read_limited_json_body(&mut req, 16 * 1024).await?;
        let (preview, id) = input.validate()?;
        let result = if preview {
            input.preview(&req, store, &record, &actor).await?
        } else {
            let id = id.unwrap_or_else(Uuid::new_v4);
            let path = format!("admin-v5/abandon-cleanup/{}/{}/{id}.json", store.id, faster_hex::hex_string(&owner));
            spawn_detached_mutation_owner(async move {
                with_config_object_write_lock(store.clone(), format!("{path}:attempt"), move |guard| async move {
                    let (live_actor, live_owner) = authorize(&req).await?;
                    if live_actor != actor
                        || live_owner != owner
                        || !object_store_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(&live, &store))
                    {
                        return Err(s3_error!(AccessDenied));
                    }
                    input.execute(&req, &store, &record, &actor, &path, &guard).await
                })
                .await
                .map_err(|_| unavailable())?
            })
            .await
            .map_err(|_| unavailable())??
        };
        owned_json_response(StatusCode::OK, &result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use proptest::prelude::*;
    use serde_json::{Value, json};

    fn preview() -> Value {
        json!({"mode":"DRY_RUN","observationReceipt":"seen","exportId":"a".repeat(64),"exportSha256":"b".repeat(64),"reasonCode":"LEGACY_REMOTE_CLEANUP_ABANDONED"})
    }

    fn accepted(v: &Value) -> Option<bool> {
        let req: Request = serde_json::from_value(v.clone()).ok()?;
        Some(req.validate().ok()?.0)
    }

    #[test]
    fn abandon_requires_an_exact_export_and_two_explicit_confirmations_only_for_execution() {
        let mut data = preview();
        assert_eq!(accepted(&data), Some(true));
        for field in ["confirm", "acknowledgeRemoteCleanupAbandoned"] {
            for value in [json!(false), json!(true), Value::Null] {
                let mut bad = data.clone();
                bad[field] = value;
                assert_eq!(accepted(&bad), None);
            }
        }
        data["mode"] = json!("EXECUTE");
        assert_eq!(accepted(&data), None);
        data["confirm"] = json!(true);
        assert_eq!(accepted(&data), None);
        data["acknowledgeRemoteCleanupAbandoned"] = json!(false);
        assert_eq!(accepted(&data), None);
        data["acknowledgeRemoteCleanupAbandoned"] = json!(true);
        assert_eq!(accepted(&data), Some(false));
        for (field, value) in [
            ("exportId", json!("A".repeat(64))),
            ("exportSha256", json!("a".repeat(63))),
            ("reasonCode", json!("OTHER")),
            ("observationReceipt", json!("")),
            ("requestId", json!(Uuid::nil())),
            ("version", json!(1)),
        ] {
            let mut bad = data.clone();
            bad[field] = value;
            assert_eq!(accepted(&bad), None);
        }
    }

    #[tokio::test]
    async fn disposition_receipts_are_created_once_and_do_not_persist_observations() {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let path = "admin-v5/abandon-cleanup/attempt.json";
        let copy = store.clone();
        with_config_object_write_lock(store.clone(), format!("{path}:attempt"), move |guard| async move {
            let mut claim = Claim {
                binding: [3; 32],
                result: None,
            };
            assert!(read(&copy, path).await?.is_none());
            claim.save(&copy, path, &guard, None).await?;
            assert!(claim.save(&copy, path, &guard, None).await.is_err());
            let (prior, version) = read(&copy, path).await?.unwrap();
            assert!(prior.result.is_none());
            assert_eq!(prior.binding, claim.binding);
            claim.result = Some(ResultView {
                state: State::Completed,
                receipt: "b".repeat(64),
            });
            claim.save(&copy, path, &guard, Some(version.clone())).await?;
            assert!(claim.save(&copy, path, &guard, Some(version)).await.is_err());
            Ok::<_, S3Error>(())
        })
        .await
        .unwrap()
        .unwrap();
        let (saved, _) = read(&store, path).await.unwrap().unwrap();
        assert!(matches!(saved.result.as_ref().map(|r| r.state), Some(State::Completed)));
        let stored = serde_json::to_value(saved).unwrap();
        assert_eq!(stored.as_object().unwrap().len(), 2);
        assert_eq!(stored["result"], json!({"state":"COMPLETED","receipt":"b".repeat(64)}));
    }

    proptest! {
        #[test]
        fn invalid_export_ids_and_extra_claim_fields_are_rejected(
            id in ".{0,63}", extra in "[a-z]{1,20}"
        ){
            let mut v=preview();
            v["exportId"]=json!(id);
            prop_assert!(accepted(&v).is_none());
            let mut claim=json!({"binding":vec![0;32],"result":null});
            prop_assume!(extra!="binding"&&extra!="result");
            claim[extra]=json!(true);
            prop_assert!(serde_json::from_value::<Claim>(claim).is_err());
        }
    }
}
