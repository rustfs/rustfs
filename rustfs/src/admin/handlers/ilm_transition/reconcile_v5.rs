// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Reconcile one inspected transition. The operation journal retains neither
//! the sealed observation nor any remote object name, version or credentials.

mod receipt;
mod retry;
#[cfg(test)]
mod tests;

use super::jobs_v5::TierAccess;
use super::reads_v5::{etag, identifier, transition_state_etag};
use super::*;
use crate::admin::handlers::admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body, valid_etag};
use crate::admin::handlers::bucket_settings_v5::present_value;
use crate::admin::handlers::operation_claims_v5::caller_digest;
use crate::admin::handlers::pagination_v5::PageScope;
use crate::admin::handlers::upload_v5::{canonical_id, request_id, request_id_reused};
use crate::admin::storage_api::bucket::metadata_sys::BucketSettingsSnapshot;
use crate::admin::storage_api::lifecycle::{
    LegacyTransitionStateReconcileOutcome, TransitionOperatorStatus, TransitionReconcileStep, legacy_transition_reconcile_ready,
    reconcile_transition_transaction_if_current,
};
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{StorageObjectOptions, ecstore_object::WriteCommitGuard, with_config_object_write_lock};
use receipt::{Key, Receipt};
pub(in crate::admin::handlers) use receipt::{get, recovery, state, transaction};
pub(in crate::admin::handlers) use retry::RetryTransitionRecoveryV5Handler;
use rustfs_s3_types::s3_error;
use serde_json::{Value, json};

const BODY_LIMIT: usize = 16 * 1024;

pub(in crate::admin::handlers) struct ReconcileTransitionTransactionV5Handler;
pub(in crate::admin::handlers) struct ReconcileTransitionStateV5Handler;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TransactionRequest {
    etag: String,
    observation_receipt: String,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StateRequest {
    etag: String,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_value")]
    plan_id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}

type StateObservation = (LegacyTransitionStateReconcileSelector, Uuid, String, i64);

fn target_scope(observation: Option<&StateObservation>) -> AdminResourceScope<'_> {
    match observation {
        Some((selector, ..)) => AdminResourceScope::bucket_object(&selector.bucket, &selector.object),
        None => AdminResourceScope::bucket_object("", ""),
    }
}

async fn authorize(req: &AdminRequest) -> S3Result<[u8; 32]> {
    let access = TierAccess::authenticate(req).await?;
    access.authorize(req, AdminAction::SetTierAction, target_scope(None)).await?;
    Ok(access.digest())
}

#[derive(Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
enum Target {
    State,
    Transaction(Uuid),
    Recovery([u8; 32]),
}

impl Target {
    fn method(self) -> &'static str {
        match self {
            Self::State => "ReconcileTransitionState",
            Self::Transaction(_) => "ReconcileTransitionTransaction",
            Self::Recovery(_) => "RetryTransitionRecovery",
        }
    }

    fn name(self) -> String {
        match self {
            Self::State => "transitionState".to_owned(),
            Self::Transaction(id) => format!("transitionTransactions/{id}"),
            Self::Recovery(id) => format!("recoveryRecords/{}", faster_hex::hex_string(&id)),
        }
    }
}

#[derive(Serialize)]
enum Input {
    Transaction(Uuid, TransactionRequest),
    State(StateRequest),
    Retry([u8; 32], retry::RetryRequest),
}

fn check_observation(expected: &str, observed: &str, expires: i64) -> S3Result<()> {
    if expected != observed || expires <= OffsetDateTime::now_utc().unix_timestamp() {
        return Err(etag_mismatch());
    }
    Ok(())
}

fn transaction_error(error: TransitionOperatorError) -> S3Error {
    match error {
        TransitionOperatorError::NotFound => s3_error!(NoSuchKey),
        TransitionOperatorError::Store(StorageError::PreconditionFailed) => etag_mismatch(),
        TransitionOperatorError::Remote(_) | TransitionOperatorError::Store(_) => unavailable(),
        _ => etag_mismatch(),
    }
}

impl TransactionRequest {
    async fn inspect(&self, req: &AdminRequest, store: &Arc<ECStore>, id: Uuid) -> S3Result<Plan> {
        let name = Target::Transaction(id).name();
        let (observed, expires): (String, i64) = PageScope::new(req, "GetTransitionTransaction", &name)?
            .decode(Some(&self.observation_receipt))?
            .ok_or_else(invalid)?;
        check_observation(&self.etag, &observed, expires)?;
        let status = inspect_transition_transaction_for_operator(store.clone(), id)
            .await
            .map_err(transaction_error)?;
        if status.transaction_id != id || etag(store.id, &name, &status)? != self.etag {
            return Err(etag_mismatch());
        }
        let step = reconcile_transition_transaction_if_current(store.clone(), &status, true)
            .await
            .map_err(transaction_error)?;
        Ok(Plan::Transaction(Box::new(status), step, expires))
    }
}

impl StateRequest {
    fn observation(&self, req: &AdminRequest) -> S3Result<Option<StateObservation>> {
        let Some(token) = &self.plan_id else { return Ok(None) };
        PageScope::new(req, "GetTransitionState", &"transitionState")?.decode(Some(token))
    }

    async fn inspect(&self, store: &Arc<ECStore>, observation: Option<StateObservation>) -> S3Result<Plan> {
        let name = "transitionState";
        let Some((selector, incarnation, observed, expires)) = observation else {
            if !self.validate_only || self.plan_id.is_some() {
                return Err(invalid());
            }
            // Only the unfiltered readiness view has no object selection.
            // Neither it nor a bucket-level summary can authorize a write.
            let ready = legacy_transition_reconcile_ready().await;
            if etag(store.id, name, &(None::<String>, None::<Uuid>, ready))? != self.etag {
                return Err(etag_mismatch());
            }
            return Ok(Plan::Readiness(ready));
        };
        check_observation(&self.etag, &observed, expires)?;
        let snapshot = BucketSettingsSnapshot::read(store.clone(), &selector.bucket)
            .await
            .map_err(|_| unavailable())?;
        if incarnation.is_nil()
            || !snapshot
                .metadata()
                .is_some_and(|row| row.bucket_incarnation_id == incarnation && row.engine_config().is_none())
        {
            return Err(etag_mismatch());
        }
        let current = store
            .inspect_legacy_transition_state(selector.clone())
            .await
            .map_err(map_legacy_transition_state_reconcile_error)?;
        if current.selector != selector
            || !current.readiness.post_ready
            || current.outcome != LegacyTransitionStateReconcileOutcome::ReadyToMigrate
            || transition_state_etag(store.id, incarnation, &current)? != self.etag
        {
            return Err(etag_mismatch());
        }
        // Supply exactly the tuple that the storage layer verifies again under
        // fleet, bucket, tier generation, object and physical metadata locks.
        let request = LegacyTransitionStateReconcileRequest {
            confirm: true,
            selector,
            source: current.source.ok_or_else(unavailable)?,
            original_sets: current.original_sets,
            target: current.target.ok_or_else(unavailable)?,
            reconciliation_digest: current.reconciliation_digest.ok_or_else(unavailable)?,
        };
        Ok(Plan::State(Box::new(request), expires))
    }
}

enum Plan {
    Transaction(Box<TransitionOperatorStatus>, TransitionReconcileStep, i64),
    State(Box<LegacyTransitionStateReconcileRequest>, i64),
    Retry(String, u64, String),
    Readiness(bool),
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Outcome {
    CandidateDeleted,
    JournalFinalized,
    Migrated,
    RetryRequested,
    StateChanged,
    CommitUnconfirmed,
}

impl Plan {
    fn preview(&self, input: &Input) -> S3Result<Value> {
        let state = match self {
            Self::Transaction(_, TransitionReconcileStep::DeleteCandidate, _) => "WOULD_DELETE_CANDIDATE",
            Self::Transaction(_, TransitionReconcileStep::FinalizeMissing, _) => "WOULD_FINALIZE_JOURNAL",
            Self::Readiness(true) => "SELECTION_REQUIRED",
            Self::Readiness(false) => "FLEET_NOT_READY",
            Self::Retry(..) => "WOULD_RETRY",
            Self::State(..) => {
                let Input::State(request) = input else { return Err(unavailable()) };
                // A preview does not mint a new plan or extend its validity.
                return Ok(json!({"state":"WOULD_MIGRATE","planId":request.plan_id.as_deref().ok_or_else(invalid)?}));
            }
        };
        Ok(json!({"state":state}))
    }

    async fn execute(self, store: Arc<ECStore>, guard: &WriteCommitGuard) -> Outcome {
        if guard.is_lock_lost() {
            return Outcome::CommitUnconfirmed;
        }
        let now = OffsetDateTime::now_utc().unix_timestamp();
        match self {
            Self::Retry(record, revision, generation) => {
                match retry_transition_recovery_for_operator(store, &record, revision, &generation).await {
                    Ok(result)
                        if result.control_id == record
                            && result.previous_revision == revision
                            && result.revision > revision
                            && result.source_generation_sha256 == generation =>
                    {
                        Outcome::RetryRequested
                    }
                    Err(TransitionOperatorError::RetryNotAllowed | TransitionOperatorError::NotFound) => Outcome::StateChanged,
                    // A stale control can also mean the post-commit proof failed.
                    _ => Outcome::CommitUnconfirmed,
                }
            }
            Self::Transaction(status, step, expires) if now < expires => {
                match reconcile_transition_transaction_if_current(store, &status, false).await {
                    Ok(applied) if applied == step => match step {
                        TransitionReconcileStep::DeleteCandidate => Outcome::CandidateDeleted,
                        TransitionReconcileStep::FinalizeMissing => Outcome::JournalFinalized,
                    },
                    Err(
                        TransitionOperatorError::InvalidState(_)
                        | TransitionOperatorError::CandidateVersionMismatch { .. }
                        | TransitionOperatorError::NotFound
                        | TransitionOperatorError::StaleRecoveryControl,
                    ) => Outcome::StateChanged,
                    _ => Outcome::CommitUnconfirmed,
                }
            }
            Self::State(request, expires) if now < expires => match store.reconcile_legacy_transition_state(*request).await {
                Ok(result)
                    if !result.changes_indeterminate && result.outcome == LegacyTransitionStateReconcileOutcome::Migrated =>
                {
                    Outcome::Migrated
                }
                Ok(result) if !result.changed && !result.changes_indeterminate => Outcome::StateChanged,
                _ => Outcome::CommitUnconfirmed,
            },
            _ => Outcome::StateChanged,
        }
    }
}

impl Input {
    fn parameters(&self) -> S3Result<(Target, bool, Uuid)> {
        let (target, tag, preview, id) = match self {
            Self::Retry(id, input) => return input.parameters(*id),
            Self::Transaction(id, input) => (Target::Transaction(*id), &input.etag, input.validate_only, &input.request_id),
            Self::State(input) => (Target::State, &input.etag, input.validate_only, &input.request_id),
        };
        if !valid_etag(tag) {
            return Err(invalid());
        }
        Ok((target, preview, request_id(id.as_deref())?.unwrap_or_else(Uuid::new_v4)))
    }

    async fn inspect(&self, req: &AdminRequest, store: &Arc<ECStore>, observation: Option<StateObservation>) -> S3Result<Plan> {
        match self {
            Self::Transaction(id, input) => input.inspect(req, store, *id).await,
            Self::State(input) => input.inspect(store, observation).await,
            Self::Retry(id, input) => input.inspect(store, *id).await,
        }
    }

    async fn submit(self, req: AdminRequest, owner: [u8; 32], observation: Option<StateObservation>) -> S3Result<AdminResponse> {
        let (target, preview, id) = self.parameters()?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        if store.id.is_nil() || !deployment_methods(&req, &store).await.contains(&target.method()) {
            return Err(unavailable());
        }
        let key = Key::new(store.id, owner, id, target);
        let binding = Sha256::digest(serde_json::to_vec(&self).map_err(|_| unavailable())?).into();
        let mut receipt = Receipt::new(key, binding, target);
        if preview {
            let result = self.inspect(&req, &store, observation).await?.preview(&self)?;
            return owned_json_response(StatusCode::OK, &receipt.render(Some(result))?);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut worker = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                // Recheck the sealed selection before returning a prior receipt or
                // starting a new mutation. No remote object name enters the journal.
                let access = TierAccess::authenticate(&req).await?;
                access
                    .authorize(&req, AdminAction::SetTierAction, target_scope(observation.as_ref()))
                    .await?;
                if access.digest() != owner
                    || !object_store_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(&store, &live))
                {
                    return Err(s3_error!(AccessDenied));
                }
                if let Some((mut prior, revision)) = key.read(&store).await? {
                    if prior.binding != binding || prior.target != target {
                        return Err(request_id_reused());
                    }
                    if prior.outcome.is_none() {
                        // An abandoned effect is not safe to repeat, even if a
                        // subsequent probe now suggests a different action.
                        prior.finish(&store, &guard, revision, Outcome::CommitUnconfirmed).await?;
                    }
                    return prior.render(None);
                }
                let plan = self.inspect(&req, &store, observation).await?;
                let revision = receipt.save(&store, &guard, None).await?;
                let _ = tx.send(receipt.render(None)?);
                let result = plan.execute(store.clone(), &guard).await;
                receipt.finish(&store, &guard, revision, result).await?;
                receipt.render(None)
            })
            .await
            .map_err(|_| unavailable())?
        });
        let output = tokio::select! {
            biased;
            result=&mut worker => result,
            first=rx=>match first {
                Ok(accepted)=>return owned_json_response(StatusCode::ACCEPTED,&accepted),
                Err(_)=>worker.await,
            }
        }
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &output)
    }
}

#[async_trait::async_trait]
impl Operation for ReconcileTransitionTransactionV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let owner = authorize(&req).await?;
        let id = identifier(params.get("transaction"))?;
        let input = read_limited_json_body(&mut req, BODY_LIMIT).await?;
        Input::Transaction(id, input).submit(req, owner, None).await
    }
}

#[async_trait::async_trait]
impl Operation for ReconcileTransitionStateV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let access = TierAccess::authenticate(&req).await?;
        let parsed = read_limited_json_body::<StateRequest>(&mut req, BODY_LIMIT)
            .await
            .and_then(|input| {
                let observation = input.observation(&req)?;
                Ok((input, observation))
            });
        let scope = match &parsed {
            Ok((_, observation)) => target_scope(observation.as_ref()),
            Err(_) => target_scope(None),
        };
        access.authorize(&req, AdminAction::SetTierAction, scope).await?;
        let (input, observation) = parsed?;
        Input::State(input).submit(req, access.digest(), observation).await
    }
}
