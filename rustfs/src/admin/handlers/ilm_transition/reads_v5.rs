// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::jobs_v5::TierAccess;
use super::*;
use crate::admin::handlers::pagination_v5::{PageScope, invalid_page_token, page_size, parse_query};
use rustfs_s3_types::s3_error;
use serde_json::{Value, json};

pub(in crate::admin::handlers) struct GetTransitionJobV5Handler;
pub(in crate::admin::handlers) struct GetTransitionTransactionV5Handler;
pub(in crate::admin::handlers) struct ListRecoveryRecordsV5Handler;
pub(in crate::admin::handlers) struct GetRecoveryRecordV5Handler;

fn invalid() -> S3Error {
    s3_error!(InvalidArgument)
}
fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

async fn authorized(req: &AdminRequest, action: AdminAction, allow_query: bool) -> S3Result<Arc<ECStore>> {
    let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    authorize_transition_admin_request(req, action).await?;
    if !req.body_is_known_empty() || (!allow_query && req.uri().query().is_some_and(|q| !q.is_empty())) {
        return Err(invalid());
    }
    Ok(store)
}

fn reply(req: &AdminRequest, store: &Arc<ECStore>, value: Value) -> S3Result<AdminResponse> {
    if !object_store_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(&live, store)) {
        return Err(unavailable());
    }
    owned_json_response(StatusCode::OK, &value)
}

pub(super) fn identifier(raw: Option<&str>) -> S3Result<Uuid> {
    let raw = raw.ok_or_else(invalid)?;
    Uuid::parse_str(raw)
        .ok()
        .filter(|id| !id.is_nil() && id.to_string() == raw)
        .ok_or_else(invalid)
}

pub(super) fn etag(deployment: Uuid, name: &str, evidence: &impl Serialize) -> S3Result<String> {
    let bytes = serde_json::to_vec(&("transition-v5", deployment, name, evidence)).map_err(|_| unavailable())?;
    Ok(format!("\"{}\"", faster_hex::hex_string(&Sha256::digest(bytes))))
}

pub(super) fn job_view(deployment: Uuid, record: &ManualTransitionJobRecord, lost_lease: bool) -> S3Result<Value> {
    let name = format!("transitionJobs/{}", record.job_id);
    let state = match record.state {
        ManualTransitionJobState::Running if lost_lease => "UNKNOWN",
        ManualTransitionJobState::Running if record.cancel_requested => "CANCELLING",
        ManualTransitionJobState::Running => "RUNNING",
        ManualTransitionJobState::Completed => "SUCCEEDED",
        ManualTransitionJobState::Partial => "PARTIAL",
        ManualTransitionJobState::Failed => "FAILED",
        ManualTransitionJobState::Cancelled => "CANCELLED",
        ManualTransitionJobState::Unknown => "UNKNOWN",
    };
    let tag = etag(
        deployment,
        &name,
        &(record.lease_id, &record.scope_key, state, record.created_at_unix_nanos),
    )?;
    let updated = OffsetDateTime::from_unix_timestamp_nanos(record.updated_at_unix_nanos)
        .map_err(|_| unavailable())?
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| unavailable())?;
    let report = &record.report;
    let completed = if record.dry_run {
        report.dry_run_eligible
    } else {
        report.transition_completed
    };
    let mut progress = json!({"state": state, "completed":completed.to_string(), "updateTime":updated});
    if record.scan_completed && report.eligible >= completed {
        progress["total"] = json!(report.eligible.to_string());
    }
    if record.error.is_some()
        || report.transition_failed > 0
        || report.tier_failure > 0
        || matches!(state, "FAILED" | "PARTIAL" | "UNKNOWN")
    {
        progress["lastError"] = json!({"field":"progress","reason": match state {
            "UNKNOWN" => "TRANSITION_LEASE_LOST", "PARTIAL" => "TRANSITION_INCOMPLETE", _ => "TRANSITION_FAILED"
        }});
    }
    Ok(json!({"name":name,"bucket":record.bucket,"progress":progress,"etag":tag}))
}

fn transition_detail(mut record: ManualTransitionJobRecord, lost_lease: bool) -> S3Result<Value> {
    if lost_lease {
        record.state = ManualTransitionJobState::Unknown;
    }
    record.error = if lost_lease {
        Some("TRANSITION_LEASE_LOST".to_owned())
    } else {
        record.error.map(|_| "TRANSITION_FAILED".to_owned())
    };
    let mut detail = manual_transition_job_response(record);
    detail.status_endpoint = format!("/rustfs/admin/v5/transitionJobs/{}?view=DETAIL", detail.job_id);
    detail.cancel_endpoint = format!("/rustfs/admin/v5/transitionJobs/{}:cancel", detail.job_id);
    serde_json::to_value(detail).map_err(|_| unavailable())
}

#[async_trait::async_trait]
impl Operation for GetTransitionJobV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let access = TierAccess::authenticate(&req).await?;
        access
            .authorize(&req, AdminAction::SetTierAction, AdminResourceScope::bucket_object("", ""))
            .await?;
        if !req.body_is_known_empty() || !matches!(req.uri().query(), None | Some("" | "view=DETAIL")) {
            return Err(invalid());
        }
        let id = identifier(params.get("job"))?;
        let record = access.job(&req, &store, id).await?;
        // An inspection never updates an expired lease or resumes a stopped task.
        let lost_lease = if record.state == ManualTransitionJobState::Running
            && manual_transition_job_lease_expired(&record)
            && active_manual_transition_cancel_token(id).is_none()
        {
            match load_manual_transition_scope_admission(store.clone(), &record.scope_key).await {
                Ok(lease) => {
                    lease.job_id != id
                        || lease.lease_id != record.lease_id
                        || manual_transition_scope_admission_lease_expired(&lease)
                }
                Err(StorageError::ConfigNotFound) => true,
                Err(_) => return Err(unavailable()),
            }
        } else {
            false
        };
        if req.uri().query() == Some("view=DETAIL") {
            return reply(&req, &store, transition_detail(record, lost_lease)?);
        }
        reply(&req, &store, job_view(store.id, &record, lost_lease)?)
    }
}

// Only an authenticated, short-lived observation crosses the HTTP boundary.
// The raw remote key, version, backend diagnostics and local paths stay private.
fn observation(req: &AdminRequest, method: &'static str, name: &str, tag: &str) -> S3Result<String> {
    let expires = (OffsetDateTime::now_utc() + ILM_RECOVERY_OBSERVATION_RECEIPT_TTL).unix_timestamp();
    PageScope::new(req, method, &name)?.encode(&(tag, expires))
}

#[async_trait::async_trait]
impl Operation for GetTransitionTransactionV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authorized(&req, AdminAction::ListTierAction, false).await?;
        let id = identifier(params.get("transaction"))?;
        let status = inspect_transition_transaction_for_operator(store.clone(), id)
            .await
            .map_err(map_transition_operator_error)?;
        if status.transaction_id != id {
            return Err(unavailable());
        }
        let name = format!("transitionTransactions/{id}");
        let tag = etag(store.id, &name, &status)?;
        let receipt = observation(&req, "GetTransitionTransaction", &name, &tag)?;
        let state = serde_json::to_value(status.state).map_err(|_| unavailable())?;
        let state = state.as_str().ok_or_else(unavailable)?.to_ascii_uppercase();
        reply(&req, &store, json!({"name":name,"state":state,"observationReceipt":receipt,"etag":tag}))
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListQuery {
    protocol: Option<IlmRecoveryProtocol>,
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Default, Serialize, Deserialize)]
struct Cursor {
    protocol: usize,
    marker: Option<String>,
}

fn state(classification: IlmRecoveryClassification) -> &'static str {
    match classification {
        IlmRecoveryClassification::Retrying => "RETRYING",
        IlmRecoveryClassification::RetainedAmbiguous => "RETAINED_AMBIGUOUS",
        IlmRecoveryClassification::Corrupt => "CORRUPT",
        IlmRecoveryClassification::OperatorRequired => "OPERATOR_REQUIRED",
        IlmRecoveryClassification::Abandoned => "ABANDONED",
        IlmRecoveryClassification::Terminal => "TERMINAL",
    }
}

fn class_filter(raw: Option<&str>) -> S3Result<Option<IlmRecoveryClassification>> {
    use IlmRecoveryClassification::*;
    let Some(raw) = raw else { return Ok(None) };
    let (key, value) = raw.split_once('=').ok_or_else(invalid)?;
    if key.trim() != "state" {
        return Err(invalid());
    }
    let name = value
        .trim()
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .ok_or_else(invalid)?;
    [Retrying, RetainedAmbiguous, Corrupt, OperatorRequired, Abandoned, Terminal]
        .into_iter()
        .find(|c| state(*c) == name)
        .map(Some)
        .ok_or_else(invalid)
}

fn record_view(row: &IlmRecoveryControlView) -> Value {
    json!({"name":format!("recoveryRecords/{}",row.control_id),"state":state(row.classification),"protocol":row.protocol.as_str(),
           "revision":row.revision.to_string(),"sourceGenerationSha256":row.source_generation_sha256})
}

#[async_trait::async_trait]
impl Operation for ListRecoveryRecordsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authorized(&req, AdminAction::ListTierAction, true).await?;
        let query: ListQuery = parse_query(req.uri().query())?;
        let size = page_size(query.page_size.as_deref())?;
        let classification = class_filter(query.filter.as_deref())?;
        let scope = PageScope::new(&req, "ListRecoveryRecords", &(classification, query.protocol))?;
        let mut cursor: Cursor = scope.decode(query.page_token.as_deref())?.unwrap_or_default();
        let all = IlmRecoveryProtocol::all();
        let protocols = query.protocol.as_ref().map_or(all.as_slice(), std::slice::from_ref);
        if cursor.protocol >= protocols.len() {
            return Err(invalid_page_token());
        }
        let mut records = Vec::new();
        // At most one bounded storage page per protocol. A filtered page may
        // legitimately be empty and still carry a continuation token.
        while records.len() < size && cursor.protocol < protocols.len() {
            let protocol = protocols[cursor.protocol];
            let page =
                list_recovery_controls(store.clone(), protocol, classification, size - records.len(), cursor.marker.clone())
                    .await
                    .map_err(|_| unavailable())?;
            if page.incomplete || page.records.iter().any(|row| row.protocol != protocol) {
                return Err(unavailable());
            }
            records.extend(page.records.iter().map(record_view));
            if page.truncated {
                let next = page
                    .next_marker
                    .filter(|m| !m.is_empty() && Some(m) != cursor.marker.as_ref())
                    .ok_or_else(unavailable)?;
                cursor.marker = Some(next);
                break;
            }
            cursor.protocol += 1;
            cursor.marker = None;
        }
        let mut result = json!({"recoveryRecords":records});
        if cursor.protocol < protocols.len() {
            result["nextPageToken"] = json!(scope.encode(&cursor)?);
        }
        reply(&req, &store, result)
    }
}

#[async_trait::async_trait]
impl Operation for GetRecoveryRecordV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authorized(&req, AdminAction::ListTierAction, false).await?;
        let id = params.get("record").ok_or_else(invalid)?;
        validate_recovery_sha256(id, "invalid recovery record")?;
        let control = inspect_recovery_control(store.clone(), id)
            .await
            .map_err(map_recovery_control_error)?;
        if control.control_id != id {
            return Err(unavailable());
        }
        let mut result = record_view(&control);
        if let Ok(evidence) = inspect_recovery_export_observation(store.clone(), id).await {
            if evidence.control_id != id
                || evidence.control_revision != control.revision
                || evidence.classification != control.classification
                || evidence.protocol != control.protocol
            {
                return Err(s3_error!(PreconditionFailed));
            }
            let name = format!("recoveryRecords/{id}");
            let tag = etag(store.id, &name, &evidence)?;
            result["observationReceipt"] = json!(observation(&req, "GetRecoveryRecord", &name, &tag)?);
        }
        reply(&req, &store, result)
    }
}

pub(in crate::admin::handlers) struct GetTransitionStateV5Handler;

fn state_name(outcome: crate::admin::storage_api::lifecycle::LegacyTransitionStateReconcileOutcome) -> &'static str {
    use crate::admin::storage_api::lifecycle::LegacyTransitionStateReconcileOutcome::*;
    match outcome {
        ReadyToMigrate => "READY_TO_MIGRATE",
        Migrated => "MIGRATED",
        RetainedAmbiguous => "RETAINED_AMBIGUOUS",
        Corrupt => "CORRUPT",
        BackendUnavailable => "BACKEND_UNAVAILABLE",
    }
}

pub(super) fn transition_state_etag(
    deployment: Uuid,
    incarnation: Uuid,
    record: &LegacyTransitionStateReconcileResponse,
) -> S3Result<String> {
    etag(
        deployment,
        "transitionState",
        &(
            incarnation,
            &record.selector,
            record.outcome,
            &record.source,
            &record.original_sets,
            &record.target,
            &record.reconciliation_digest,
            &record.readiness,
        ),
    )
}

#[async_trait::async_trait]
impl Operation for GetTransitionStateV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        use crate::admin::storage_api::bucket::metadata_sys::BucketSettingsSnapshot;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
        let access = TierAccess::authenticate(&req).await?;
        let query = parse_query::<LegacyTransitionStateReconcileQuery>(req.uri().query());
        let scope = match &query {
            Ok(query) => AdminResourceScope::bucket_object(
                query.bucket.as_deref().unwrap_or_default(),
                query.object.as_deref().unwrap_or_default(),
            ),
            Err(_) => AdminResourceScope::bucket_object("", ""),
        };
        access.authorize(&req, AdminAction::ListTierAction, scope).await?;
        if !req.body_is_known_empty() {
            return Err(invalid());
        }
        let query = query?;
        let incarnation = if let Some(name) = &query.bucket {
            if is_reserved_or_invalid_bucket(name, false) {
                return Err(invalid());
            }
            let snapshot = BucketSettingsSnapshot::read(store.clone(), name)
                .await
                .map_err(|_| unavailable())?;
            let metadata = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
            if metadata.engine_config().is_some() || metadata.bucket_incarnation_id.is_nil() {
                return Err(unavailable());
            }
            Some(metadata.bucket_incarnation_id)
        } else {
            None
        };
        let name = "transitionState";
        if query.object.is_none() && query.version_id.is_none() {
            // Readiness does not prove the remote tuple for any object. Only
            // an exact historical version can produce an executable plan.
            let ready = crate::admin::storage_api::lifecycle::legacy_transition_reconcile_ready().await;
            let tag = etag(store.id, name, &(&query.bucket, incarnation, ready))?;
            let state = if ready { "SELECTION_REQUIRED" } else { "FLEET_NOT_READY" };
            return reply(&req, &store, json!({"name":name,"state":state,"etag":tag}));
        }
        let incarnation = incarnation.ok_or_else(invalid)?;
        let selector = parse_legacy_transition_state_reconcile_query(req.uri().query())?;
        let status = store
            .inspect_legacy_transition_state(selector)
            .await
            .map_err(map_legacy_transition_state_reconcile_error)?;
        let tag = transition_state_etag(store.id, incarnation, &status)?;
        let mut view = json!({"name":name,"state":state_name(status.outcome),"etag":tag});
        if status.readiness.post_ready && status.reconciliation_digest.is_some() {
            let expires = (OffsetDateTime::now_utc() + ILM_RECOVERY_OBSERVATION_RECEIPT_TTL).unix_timestamp();
            view["planId"] = json!(PageScope::new(&req, "GetTransitionState", &name)?.encode(&(
                &status.selector,
                incarnation,
                tag,
                expires
            ))?);
        }
        reply(&req, &store, view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn transition_ids_require_canonical_non_nil_uuids() {
        let id = Uuid::new_v4();
        assert_eq!(identifier(Some(&id.to_string())).unwrap(), id);
        for raw in [None, Some(""), Some(&Uuid::nil().to_string()), Some(&id.simple().to_string())] {
            assert!(identifier(raw).is_err());
        }
    }

    #[test]
    fn recovery_filters_and_cursors_reject_unsupported_forms() {
        assert_eq!(
            class_filter(Some("state = \"CORRUPT\"")).unwrap(),
            Some(IlmRecoveryClassification::Corrupt)
        );
        assert_eq!(class_filter(None).unwrap(), None);
        for raw in [
            "",
            "state=CORRUPT",
            "state=\"INVALID\"",
            "state=\"CORRUPT\" OR true",
            "bucket=\"a\"",
        ] {
            assert!(class_filter(Some(raw)).is_err());
        }
        for protocol in IlmRecoveryProtocol::all() {
            let query = format!("protocol={}&pageSize=1", protocol.as_str());
            assert_eq!(parse_query::<ListQuery>(Some(&query)).unwrap().protocol, Some(protocol));
        }
        for query in [
            "protocol=",
            "protocol=other",
            "protocol=tier_delete_journal&protocol=tier_delete_manifest",
        ] {
            assert!(parse_query::<ListQuery>(Some(query)).is_err());
        }
        for query in ["filter=A&filter=B", "pageSize=1&pageSize=2", "marker=1", "pageToken=%zz"] {
            assert!(parse_query::<ListQuery>(Some(query)).is_err());
        }
    }

    #[test]
    fn job_status_redacts_source_details_and_fences_lease_loss() {
        let deployment = Uuid::new_v4();
        let mut record = ManualTransitionJobRecord::new(
            Uuid::new_v4(),
            "transition-test",
            &ManualTransitionRunOptions::default(),
            "sensitive-owner",
        );
        record.error = Some("unfiltered backend failure".into());
        record.report.transition_completed = u64::MAX;
        record.prefix = "private/path".into();
        record.state = ManualTransitionJobState::Running;
        let live = job_view(deployment, &record, false).unwrap();
        assert_eq!(live["progress"]["completed"], u64::MAX.to_string());
        assert_eq!(live["progress"]["state"], "RUNNING");
        for leak in ["sensitive-owner", "unfiltered backend", "private/path"] {
            assert!(!live.to_string().contains(leak));
        }
        let lost = job_view(deployment, &record, true).unwrap();
        assert_eq!(lost["progress"]["state"], "UNKNOWN");
        assert_ne!(live["etag"], lost["etag"]);
        let detail = transition_detail(record.clone(), true).unwrap();
        assert_eq!(detail["failure_reason"], "TRANSITION_LEASE_LOST");
        assert!(!detail.to_string().contains("unfiltered backend"));
        assert!(!detail.to_string().contains("sensitive-owner"));
        assert!(detail["status_endpoint"].as_str().unwrap().starts_with("/rustfs/admin/v5/"));
        assert!(detail["cancel_endpoint"].as_str().unwrap().ends_with(":cancel"));
        record.report.transition_completed = 1;
        assert_eq!(live["etag"], job_view(deployment, &record, false).unwrap()["etag"]);
        record.lease_id = Uuid::new_v4();
        assert_ne!(live["etag"], job_view(deployment, &record, false).unwrap()["etag"]);
        assert_ne!(
            job_view(deployment, &record, false).unwrap()["etag"],
            job_view(Uuid::new_v4(), &record, false).unwrap()["etag"]
        );
    }

    #[test]
    fn transaction_tag_tracks_deployment_id_and_remote_evidence() {
        let deployment = Uuid::new_v4();
        let item = "transitionTransactions/sample";
        let tag = etag(deployment, item, &("state", "version")).unwrap();
        assert_ne!(tag, etag(deployment, item, &("state", "replacement")).unwrap());
        assert_ne!(tag, etag(Uuid::new_v4(), item, &("state", "version")).unwrap());
        assert_ne!(tag, etag(deployment, "other", &("state", "version")).unwrap());
    }
}
