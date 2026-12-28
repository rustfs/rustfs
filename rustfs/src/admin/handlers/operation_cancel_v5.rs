// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{read_json_body, single_node_deployment};
use super::bucket_settings_v5::{authenticate_settings_request, present_value};
use super::groups_v5::batch;
use super::object_deletion_v5 as deletions;
use super::operation_claims_v5::{
    CancelAdmission, CancelRequestKey, CancelTarget, caller_digest, finish_cancel_claim, lookup_cancel_claim, start_cancel_claim,
};
use super::pagination_v5::parse_query;
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, current_notification_system_for_context};
use crate::admin::storage_api::rebalance::{RebalStatus, RebalanceMeta, RebalanceStopPropagationRecord};
use crate::admin::utils::owned_json_response;
use crate::kms_rekey;
use crate::storage::storage_api::{ECStore, ecstore_error::Error as StorageError, with_config_object_write_lock};
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction, KmsAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::{Uuid, Variant, Version};

pub(super) struct CancelOperationV5Handler;
pub(super) struct GetKmsRekeyStatusV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CancelRequest {
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<Uuid>,
}

pub(super) fn uuid_v4(id: Uuid) -> bool {
    id.get_variant() == Variant::RFC4122 && id.get_version() == Some(Version::Random)
}

pub(super) fn parse_target(name: &str) -> Option<CancelTarget> {
    if let Some(id) = deletions::operation_id(name) {
        return Some(CancelTarget::ObjectDeletion(id));
    }
    if let Some((kind, id)) = batch::parse_operation(name) {
        return Some(match kind {
            batch::Kind::Groups => CancelTarget::GroupBatch(id),
            _ => CancelTarget::PrincipalBatch(kind, id),
        });
    }
    let (raw, make_target): (_, fn(Uuid) -> CancelTarget) = if let Some(raw) = name.strip_prefix("rebalance-") {
        (raw, CancelTarget::Rebalance)
    } else {
        (name.strip_prefix("kms-rekey-")?, CancelTarget::KmsRekey)
    };
    let id = Uuid::try_parse(raw).ok()?;
    (uuid_v4(id) && id.hyphenated().to_string() == raw).then(|| make_target(id))
}

fn not_found() -> S3Error {
    s3_error!(NoSuchKey, "operation not found")
}

const KMS_REKEY_ACTION: Action = Action::KmsAction(KmsAction::RekeyAction);

pub(super) async fn authorize_rekey(req: &AdminRequest) -> S3Result<()> {
    authorize(req, KMS_REKEY_ACTION).await
}

async fn authorize_target(req: &AdminRequest, store: &Arc<ECStore>, target: CancelTarget) -> S3Result<()> {
    match target {
        CancelTarget::Rebalance(_) => authorize(req, Action::AdminAction(AdminAction::RebalanceAdminAction)).await,
        CancelTarget::KmsRekey(_) => authorize(req, KMS_REKEY_ACTION).await,
        CancelTarget::GroupBatch(id) => batch::get(req, store, batch::Kind::Groups, id).await.map(|_| ()),
        CancelTarget::PrincipalBatch(kind, id) => batch::get(req, store, kind, id).await.map(|_| ()),
        CancelTarget::ObjectDeletion(id) => deletions::get(req, store, id).await.map(|_| ()),
    }
}

async fn authorize(req: &AdminRequest, action: Action) -> S3Result<()> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        caller,
        info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
        vec![action],
        AdminResourceScope::bucket_object("", ""),
    )
    .await
}

async fn cancellation_owner(req: &AdminRequest, target: CancelTarget) -> S3Result<[u8; 32]> {
    match target {
        CancelTarget::GroupBatch(_) | CancelTarget::PrincipalBatch(..) => batch::owner(req).await,
        CancelTarget::Rebalance(_) | CancelTarget::KmsRekey(_) | CancelTarget::ObjectDeletion(_) => caller_digest(req),
    }
}

async fn reauthorize(
    req: &mut AdminRequest,
    app: &Arc<AppContext>,
    store: &Arc<ECStore>,
    original_caller: [u8; 32],
    target: CancelTarget,
) -> S3Result<()> {
    let current_store = authenticate_settings_request(req).await?;
    if !Arc::ptr_eq(&current_store, store) {
        return Err(s3_error!(ServiceUnavailable));
    }
    if cancellation_owner(req, target).await? != original_caller {
        return Err(s3_error!(AccessDenied));
    }
    authorize_target(req, store, target).await?;
    if app_context_from_envelope(req.envelope()).is_none_or(|current| !Arc::ptr_eq(&current, app)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(())
}

pub(super) fn rebalance_operation_name(id: &str) -> Option<String> {
    let name = format!("rebalance-{id}");
    parse_target(&name).map(|_| format!("operations/{name}"))
}

const KMS_REKEY_STATUS: &str = "kms/rekeyStatus";

fn kms_status(snapshot: &kms_rekey::RekeyJobSnapshot) -> (&'static str, Value) {
    use kms_rekey::RekeyJobState;
    let state = match snapshot.state {
        RekeyJobState::Running => "RUNNING",
        RekeyJobState::Completed if snapshot.failed != 0 => "PARTIAL",
        RekeyJobState::Completed => "SUCCEEDED",
        RekeyJobState::Cancelled => "CANCELLED",
    };
    (state, rekey_view(&snapshot.job_id, state, snapshot.scanned))
}

pub(super) fn rekey_view(id: &str, state: &str, completed: u64) -> Value {
    json!({
        "name": KMS_REKEY_STATUS,
        "operation": format!("operations/kms-rekey-{id}"),
        "progress": {
            "state": state,
            "completed": completed.to_string(),
        },
    })
}

pub(super) fn live_rekey(snapshot: &kms_rekey::RekeyJobSnapshot) -> Value {
    let (state, view) = kms_status(snapshot);
    managed_operation(
        &format!("operations/kms-rekey-{}", snapshot.job_id),
        KMS_REKEY_STATUS,
        view,
        state,
        snapshot.state == kms_rekey::RekeyJobState::Running,
    )
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum RekeyView {
    #[default]
    Basic,
    Full,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RekeyQuery {
    #[serde(default)]
    view: RekeyView,
}

fn rekey_status(snapshot: &kms_rekey::RekeyJobSnapshot, view: RekeyView) -> Value {
    let mut status = kms_status(snapshot).1;
    // Only the live, explicitly requested detail view carries bucket names.
    // Keep operation receipts and historical results independent of this projection.
    if matches!(view, RekeyView::Full) {
        let mut details = json!({
            "buckets": snapshot.buckets,
            "rewrapped": snapshot.rewrapped.to_string(),
            "alreadyCurrent": snapshot.already_current.to_string(),
            "notApplicable": snapshot.not_applicable.to_string(),
            "failed": snapshot.failed.to_string(),
        });
        if let Some(bucket) = &snapshot.current_bucket {
            details["currentBucket"] = json!(bucket);
        }
        status["details"] = details;
    }
    status
}

#[async_trait::async_trait]
impl Operation for GetKmsRekeyStatusV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        authorize(&req, KMS_REKEY_ACTION).await?;
        let query: RekeyQuery = parse_query(req.uri().query())?;
        let snapshot = kms_rekey::status(&store, None).ok_or_else(not_found)?;
        owned_json_response(StatusCode::OK, &rekey_status(&snapshot, query.view))
    }
}

pub(super) async fn read_managed_operation(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    name: &str,
    target: CancelTarget,
) -> S3Result<Value> {
    let name = format!("operations/{name}");
    let (resource, view, state, cancelable) = match target {
        CancelTarget::GroupBatch(id) => return batch::get(req, store, batch::Kind::Groups, id).await?.render(),
        CancelTarget::PrincipalBatch(kind, id) => return batch::get(req, store, kind, id).await?.render(),
        CancelTarget::ObjectDeletion(id) => return deletions::get(req, store, id).await?.render(),
        CancelTarget::Rebalance(id) => return super::rebalance::start_v5::operation(req, store, id).await,
        CancelTarget::KmsRekey(id) => {
            authorize_target(req, store, target).await?;
            let Some(snapshot) = kms_rekey::status(store, Some(&id.to_string())) else {
                return super::kms_v5::historical_rekey(req, store, id).await;
            };
            let (state, view) = kms_status(&snapshot);
            (KMS_REKEY_STATUS, view, state, snapshot.state == kms_rekey::RekeyJobState::Running)
        }
    };
    Ok(managed_operation(&name, resource, view, state, cancelable))
}

pub(super) fn managed_operation(name: &str, resource: &str, view: Value, state: &str, cancelable: bool) -> Value {
    let done = matches!(state, "SUCCEEDED" | "PARTIAL" | "FAILED" | "CANCELLED");
    let mut operation = json!({
        "name": name,
        "done": done,
        "metadata": {"target": resource, "state": state, "resultsAvailable": false, "cancelable": cancelable},
    });
    match state {
        "SUCCEEDED" | "PARTIAL" => operation["response"] = view,
        "FAILED" => operation["error"] = json!({"code": 13, "message": "operation failed", "details": []}),
        "CANCELLED" => operation["error"] = json!({"code": 1, "message": "operation cancelled", "details": []}),
        _ => {}
    }
    operation
}

async fn ensure_target(req: &AdminRequest, store: &Arc<ECStore>, target: CancelTarget) -> S3Result<()> {
    let exists = match target {
        CancelTarget::GroupBatch(id) => return batch::get(req, store, batch::Kind::Groups, id).await.map(|_| ()),
        CancelTarget::PrincipalBatch(kind, id) => return batch::get(req, store, kind, id).await.map(|_| ()),
        CancelTarget::ObjectDeletion(id) => return deletions::get(req, store, id).await.map(|_| ()),
        CancelTarget::Rebalance(id) => store
            .current_rebalance_id()
            .await
            .is_some_and(|known| known == id.to_string()),
        CancelTarget::KmsRekey(id) => kms_rekey::status(store, Some(&id.to_string())).is_some(),
    };
    exists.then_some(()).ok_or_else(not_found)
}

async fn dispatch(
    req: &AdminRequest,
    app: &AppContext,
    store: &Arc<ECStore>,
    target: CancelTarget,
    resume: bool,
) -> S3Result<()> {
    let id = match target {
        CancelTarget::GroupBatch(id) => return batch::cancel(req, store, batch::Kind::Groups, id).await,
        CancelTarget::PrincipalBatch(kind, id) => return batch::cancel(req, store, kind, id).await,
        CancelTarget::ObjectDeletion(id) => return deletions::cancel(req, store, id).await,
        CancelTarget::Rebalance(id) => id.to_string(),
        CancelTarget::KmsRekey(id) => {
            return kms_rekey::cancel(store, Some(&id.to_string()))
                .map(|_| ())
                .ok_or_else(not_found);
        }
    };
    let notification = current_notification_system_for_context(Some(app));
    if notification.is_none() && !single_node_deployment(store) {
        return Err(s3_error!(ServiceUnavailable));
    }
    ensure_target(req, store, target).await?;
    let should_propagate = store
        .cancel_rebalance_admission_for_id(&id)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    let Some(notification) = notification else {
        if should_propagate {
            store
                .stop_rebalance_for_id(Some(&id))
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?;
        }
        return Ok(());
    };
    let current = if should_propagate {
        // Use the receipt merged under the write lock. A draining worker can
        // advance the read fence as soon as the committed stop releases it.
        store
            .stop_rebalance_pending_peers(&id, OffsetDateTime::now_utc())
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?
    } else {
        super::rebalance::start_v5::snapshot(store, true).await?
    };
    let Some(mut record) = stop_confirmation(current, &id, resume)? else {
        return Ok(());
    };
    if needs_peer_stop(&record) {
        record.stop_attempt_at = Some(OffsetDateTime::now_utc());
        record.stop_failures = notification.stop_rebalance_peer_failures(Some(&id)).await;
    }
    let terminal_reload_attempt_at = OffsetDateTime::now_utc();
    let terminal_reload_failures = notification
        .load_rebalance_meta_failures(false)
        .await
        .unwrap_or_else(|_| vec!["terminal rebalance reload propagation failed".to_owned()]);
    record.terminal_reload_attempt_at = Some(terminal_reload_attempt_at);
    record.terminal_reload_failures = terminal_reload_failures;
    store
        .record_rebalance_stop_propagation(&id, record)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))
}

fn stop_confirmation(current: Option<RebalanceMeta>, id: &str, resume: bool) -> S3Result<Option<RebalanceStopPropagationRecord>> {
    // A recovery read can observe a replacement. Its receipt is never ours.
    let current = current.filter(|run| run.id == id).ok_or_else(not_found)?;
    if current.pool_stats.is_empty() {
        return Err(s3_error!(ServiceUnavailable));
    }
    if !current.pool_stats.iter().any(|pool| pool.info.status == RebalStatus::Stopped) {
        return Ok(None);
    }
    let previous = current
        .stop_propagation_snapshot()
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    Ok(pending_propagation(previous, resume))
}

fn needs_peer_stop(record: &RebalanceStopPropagationRecord) -> bool {
    !record.stop_failures.is_empty() || record.terminal_reload_attempt_at.is_none()
}

fn pending_propagation(record: Option<RebalanceStopPropagationRecord>, resume: bool) -> Option<RebalanceStopPropagationRecord> {
    match record {
        // A previously admitted cancellation on an older server may have
        // stopped locally before it had a chance to publish a peer receipt.
        None if resume => Some(RebalanceStopPropagationRecord::default()),
        Some(record) if record.needs_confirmation() => Some(record),
        _ => None,
    }
}

pub(super) fn claim_error(error: StorageError) -> S3Error {
    if matches!(error, StorageError::PreconditionFailed) {
        let mut conflict = S3Error::new(S3ErrorCode::Custom("RequestIdReused".into()));
        conflict.set_status_code(StatusCode::CONFLICT);
        return conflict;
    }
    s3_error!(ServiceUnavailable)
}

#[async_trait::async_trait]
impl Operation for CancelOperationV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let app = app_context_from_envelope(req.envelope())
            .filter(|app| Arc::ptr_eq(&app.object_store(), &store))
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let target = params.get("operation").and_then(parse_target).ok_or_else(not_found)?;
        authorize_target(&req, &store, target).await?;
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidRequest));
        }
        let request_id = if req.body_is_known_empty() {
            None
        } else {
            read_json_body::<CancelRequest>(&mut req).await?.request_id
        };
        let caller = cancellation_owner(&req, target).await?;
        if let Some(request_id) = request_id {
            if !uuid_v4(request_id) {
                return Err(s3_error!(InvalidArgument, "requestId must be a UUIDv4"));
            }
            let request = CancelRequestKey {
                caller_digest: caller,
                request_id,
            };
            with_config_object_write_lock(store.clone(), request.attempt_path(), move |attempt| async move {
                reauthorize(&mut req, &app, &store, caller, target).await?;
                let existing = lookup_cancel_claim(store.clone(), request, target)
                    .await
                    .map_err(claim_error)?;
                let resume = existing.is_some();
                let admission = match existing {
                    Some(admission) => admission,
                    None => {
                        ensure_target(&req, &store, target).await?;
                        if attempt.is_lock_lost() {
                            return Err(s3_error!(ServiceUnavailable));
                        }
                        start_cancel_claim(store.clone(), request, target)
                            .await
                            .map_err(claim_error)?
                    }
                };
                let CancelAdmission::Pending { revision } = admission else {
                    return Ok(());
                };
                reauthorize(&mut req, &app, &store, caller, target).await?;
                if attempt.is_lock_lost() {
                    return Err(s3_error!(ServiceUnavailable));
                }
                dispatch(&req, &app, &store, target, resume).await?;
                finish_cancel_claim(store, request, target, revision)
                    .await
                    .map_err(claim_error)
            })
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))??;
        } else {
            ensure_target(&req, &store, target).await?;
            reauthorize(&mut req, &app, &store, caller, target).await?;
            dispatch(&req, &app, &store, target, false).await?;
        }
        owned_json_response(StatusCode::OK, &serde_json::json!({}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn rebalance_stop_confirmation_rejects_a_successor_before_peer_dispatch() {
        let mut run = RebalanceMeta {
            id: "successor".to_owned(),
            ..Default::default()
        };
        let err = stop_confirmation(Some(run.clone()), "successor", false).expect_err("an empty run has no durable stop");
        assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
        let mut pool = crate::admin::storage_api::rebalance::RebalanceStats::default();
        pool.info.status = RebalStatus::Stopped;
        run.pool_stats.push(pool);
        for observed in [Some(run), None] {
            let err = stop_confirmation(observed, "original", true).expect_err("another generation is not a retry");
            assert_eq!(err.code(), &S3ErrorCode::NoSuchKey);
        }
    }

    #[test]
    fn rebalance_recovery_only_retries_unconfirmed_stop_phases() {
        assert!(pending_propagation(None, false).is_none());
        assert!(needs_peer_stop(&pending_propagation(None, true).unwrap()));
        let mut receipt = RebalanceStopPropagationRecord {
            stop_attempt_at: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        assert!(needs_peer_stop(&pending_propagation(Some(receipt.clone()), false).unwrap()));
        receipt.terminal_reload_attempt_at = Some(OffsetDateTime::now_utc());
        receipt.stop_failures.push("unconfirmed".to_owned());
        assert!(needs_peer_stop(&pending_propagation(Some(receipt.clone()), true).unwrap()));
        receipt.stop_failures.clear();
        receipt.terminal_reload_failures.push("unconfirmed".to_owned());
        assert!(!needs_peer_stop(&pending_propagation(Some(receipt.clone()), false).unwrap()));
        receipt.terminal_reload_failures.clear();
        assert!(pending_propagation(Some(receipt.clone()), false).is_none());
        assert!(pending_propagation(Some(receipt), true).is_none());
    }

    #[test]
    fn cancel_request_accepts_an_omitted_request_id_but_not_null_or_duplicate_fields() {
        assert!(
            serde_json::from_str::<CancelRequest>("{}")
                .expect("empty request")
                .request_id
                .is_none()
        );
        let id = Uuid::new_v4();
        let body = format!(r#"{{"requestId":"{id}"}}"#);
        assert_eq!(serde_json::from_str::<CancelRequest>(&body).expect("request ID").request_id, Some(id));
        let duplicate = format!(r#"{{"requestId":"{id}","requestId":"{id}"}}"#);
        assert!(serde_json::from_str::<CancelRequest>(&duplicate).is_err());
        assert!(serde_json::from_str::<CancelRequest>(r#"{"requestId":null}"#).is_err());
    }

    #[test]
    fn cancelling_is_observable_only_when_the_run_reaches_its_terminal_state() {
        let name = "operations/rebalance-run";
        let status = json!({"name": "rebalance", "operation": name});
        let running = managed_operation(name, "rebalance", status.clone(), "RUNNING", false);
        assert_eq!(running["done"], false);
        assert_eq!(running["metadata"]["cancelable"], false);
        assert!(running.get("response").is_none() && running.get("error").is_none());
        let cancelled = managed_operation(name, "rebalance", status, "CANCELLED", false);
        assert_eq!(cancelled["done"], true);
        assert_eq!(cancelled["error"]["code"], 1);
        assert!(cancelled.get("response").is_none());
    }

    #[test]
    fn rekey_bucket_details_are_explicit_and_never_part_of_a_receipt() {
        let snapshot = kms_rekey::RekeyJobSnapshot {
            job_id: Uuid::new_v4().to_string(),
            state: kms_rekey::RekeyJobState::Running,
            buckets: vec!["first".into(), "second".into()],
            current_bucket: Some("second".into()),
            scanned: u64::MAX,
            rewrapped: 3,
            already_current: 4,
            not_applicable: 5,
            failed: 1,
        };
        for query in [None, Some("view=BASIC")] {
            let status = rekey_status(&snapshot, parse_query::<RekeyQuery>(query).unwrap().view);
            assert_eq!(status, rekey_view(&snapshot.job_id, "RUNNING", u64::MAX));
        }
        let full = rekey_status(&snapshot, parse_query::<RekeyQuery>(Some("view=FULL")).unwrap().view);
        assert_eq!(
            full["details"],
            json!({
                "buckets":["first","second"], "currentBucket":"second",
                "rewrapped":"3", "alreadyCurrent":"4", "notApplicable":"5", "failed":"1"
            })
        );
        assert_eq!(full["progress"]["completed"], u64::MAX.to_string());
        assert!(!live_rekey(&snapshot).to_string().contains("second"));
        for query in [
            "view=",
            "view=full",
            "view=FULL&view=BASIC",
            "bucket=first",
            "view=FULL&extra",
            "view=%FF",
        ] {
            assert!(parse_query::<RekeyQuery>(Some(query)).is_err());
        }
    }

    proptest! {
        #[test]
        fn rekey_view_rejects_unknown_options(field in "extra[A-Za-z0-9]{0,20}") {
            let query = format!("view=FULL&{field}=1");
            prop_assert!(parse_query::<RekeyQuery>(Some(&query)).is_err());
        }

        #[test]
        fn cancel_request_rejects_unknown_fields(key in "extra[A-Za-z0-9]{0,20}") {
            let body = format!(r#"{{"{key}":true}}"#);
            prop_assert!(serde_json::from_str::<CancelRequest>(&body).is_err());
        }

        #[test]
        fn cancel_target_has_one_canonical_generation(suffix in "[A-Za-z0-9:/._%]{1,16}") {
            let id = Uuid::new_v4();
            prop_assert_eq!(parse_target(&format!("rebalance-{id}")), Some(CancelTarget::Rebalance(id)));
            prop_assert_eq!(parse_target(&format!("kms-rekey-{id}")), Some(CancelTarget::KmsRekey(id)));
            prop_assert_eq!(parse_target(&format!("batch-modify-group-members-{id}")), Some(CancelTarget::GroupBatch(id)));
            prop_assert_eq!(parse_target(&format!("batch-modify-group-members-{id}{suffix}")), None);
            prop_assert_eq!(parse_target(&format!("rebalance-{id}{suffix}")), None);
            prop_assert_eq!(parse_target(&format!("kms-rekey-{id}{suffix}")), None);
        }
    }
}
