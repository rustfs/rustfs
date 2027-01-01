// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read-only scanner observations and persisted usage recovery intents.

use super::operation_claims_v5::credential_digest;
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::utils::owned_json_response;
use crate::module_switches::scanner_enabled_from_env;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_scanner::ScannerRecoveryIntentRecord;
use rustfs_scanner_metrics::metrics::ScannerMetricsReport;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

pub(super) struct GetScannerV5Handler;
pub(super) struct GetExpiryStatusV5Handler;
pub(super) struct GetUsageRecoveryIntentV5Handler;

async fn authorize_read(req: &AdminRequest, action: AdminAction) -> S3Result<(Arc<AppContext>, [u8; 32])> {
    if req.method() != Method::GET {
        return Err(s3_error!(MethodNotAllowed));
    }
    if req.uri().query().is_some() || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    let cred = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(action)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    Ok((app, credential_digest(&cred)))
}

pub(super) async fn current_scanner_status(app: &AppContext, require_fence: bool) -> S3Result<Value> {
    let store = app.object_store();
    // Preserve the read-only status view on storage faults. An unfenced
    // observation cannot authorize a subsequent conditional reset.
    let fence = rustfs_scanner::scanner::scanner_reset_revision(&store).await.ok();
    if require_fence && fence.is_none() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let metrics = app.scanner_metrics().report().await;
    scanner_status(store.id, scanner_enabled_from_env(), &metrics, fence)
}

fn scanner_status(deployment: Uuid, enabled: bool, report: &ScannerMetricsReport, fence: Option<[u8; 32]>) -> S3Result<Value> {
    let state = if !enabled {
        "DISABLED"
    } else if report.collected_at.as_second() <= 0 {
        "UNAVAILABLE"
    } else if report.current_cycle_active {
        "RUNNING"
    } else {
        "IDLE"
    };
    // The durable fence includes cycle.bin and its leader generation. Local
    // completion counts and start times can differ across peers. Without a
    // cycle the metrics collector even substitutes the process start time.
    // Only an unfenced, read-only view needs local progress as a fallback.
    let mut revision = serde_json::to_vec(&(
        "rustfs.admin.v5.scanner",
        deployment,
        state,
        report.current_cycle,
        (fence.is_none() && report.current_cycle_active).then_some(report.current_started),
        fence.is_none().then_some(report.cycles_completed),
    ))
    .map_err(|_| s3_error!(InternalError))?;
    if let Some(fence) = fence {
        revision.extend_from_slice(&fence);
    }
    let digest = faster_hex::hex_string(&Sha256::digest(revision));
    let mut status = json!({"name":"scanner","state":state,"etag":format!("\"{digest}\"")});
    if enabled && report.collected_at.as_second() > 0 {
        status["sampleTime"] = json!(report.collected_at);
        if report.current_cycle_active || report.current_cycle != 0 || report.cycles_completed != 0 {
            status["cycleId"] = json!(report.current_cycle.to_string());
        }
    }
    Ok(status)
}

fn expiry_status(report: &ScannerMetricsReport) -> Value {
    let mut status = json!({"name":"expiryStatus"});
    let expiry = &report.lifecycle_expiry;
    // An uninitialized queue also has zero counters. An observed empty queue
    // has capacity or workers even when there is no outstanding work.
    if report.collected_at.as_second() > 0
        && (expiry.current_queue_capacity != 0
            || expiry.current_workers != 0
            || expiry.current_queued != 0
            || expiry.current_active != 0)
    {
        status["sampleTime"] = json!(report.collected_at);
        if let Some(pending) = expiry.current_queued.checked_add(expiry.current_active) {
            status["pending"] = json!(pending.to_string());
        }
    }
    status
}

fn expiry_detail(report: &ScannerMetricsReport) -> Value {
    let mut status = expiry_status(report);
    if status.get("sampleTime").is_some() {
        status["lifecycleExpiry"] = json!(report.lifecycle_expiry);
    }
    status
}

fn validate_intent_id(id: &str) -> S3Result<()> {
    if id.len() != 64 || !id.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

fn recovery_intent(id: &str, record: &ScannerRecoveryIntentRecord) -> S3Result<Value> {
    if record.intent_id != id {
        return Err(s3_error!(ServiceUnavailable));
    }
    // The persisted record validates the state but only timestamps acceptance.
    // A later transition cannot reuse that timestamp as its update time.
    Ok(json!({
        "name": format!("usageRecoveryIntents/{id}"),
        "state": record.state.to_ascii_uppercase(),
    }))
}

#[async_trait::async_trait]
impl Operation for GetScannerV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if super::cluster_v5::detail::requested(&req)? {
            let app = super::cluster_v5::authorize(&req, AdminAction::ServerInfoAdminAction).await?;
            return super::cluster_v5::detail::running(&req, &app, super::scanner::scanner_detail(&req)).await;
        }
        let (app, _) = authorize_read(&req, AdminAction::ServerInfoAdminAction).await?;
        let status = current_scanner_status(&app, false).await?;
        owned_json_response(StatusCode::OK, &status)
    }
}

#[async_trait::async_trait]
impl Operation for GetExpiryStatusV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if super::cluster_v5::detail::requested(&req)? {
            let app = super::cluster_v5::authorize(&req, AdminAction::ServerInfoAdminAction).await?;
            return owned_json_response(StatusCode::OK, &expiry_detail(&app.scanner_metrics().report().await));
        }
        let (app, _) = authorize_read(&req, AdminAction::ServerInfoAdminAction).await?;
        let metrics = app.scanner_metrics().report().await;
        owned_json_response(StatusCode::OK, &expiry_status(&metrics))
    }
}

#[async_trait::async_trait]
impl Operation for GetUsageRecoveryIntentV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, owner) = authorize_read(&req, AdminAction::ConfigUpdateAdminAction).await?;
        let id = params.get("intent").ok_or_else(|| s3_error!(InvalidArgument))?;
        validate_intent_id(id)?;
        let intent = match rustfs_scanner::get_scanner_usage_recovery_intent(app.object_store(), id)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?
        {
            Some(record) => recovery_intent(id, &record)?,
            None => super::scanner::reset_v5::usage_intent(&app.object_store(), owner, id)
                .await?
                .ok_or_else(|| s3_error!(NoSuchKey))?,
        };
        owned_json_response(StatusCode::OK, &intent)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::admin_v5::valid_etag;
    use crate::admin::operation::test_support::TestRequest;
    use rustfs_s3_types::S3ErrorCode;

    #[test]
    fn scanner_observations_distinguish_missing_idle_and_the_first_cycle() {
        let deployment = Uuid::from_u128(1);
        let mut report = ScannerMetricsReport::default();
        let disabled = scanner_status(deployment, false, &report, None).unwrap();
        let missing = scanner_status(deployment, true, &report, None).unwrap();
        assert_eq!(disabled["state"], "DISABLED");
        assert_eq!(missing["state"], "UNAVAILABLE");
        assert_ne!(disabled["etag"], missing["etag"]);
        for observation in [disabled, missing] {
            assert!(observation.get("sampleTime").is_none());
            assert!(observation.get("cycleId").is_none());
        }
        report.collected_at = "2026-01-03T00:00:00Z".parse().unwrap();
        let idle = scanner_status(deployment, true, &report, None).unwrap();
        let observed = scanner_status(deployment, true, &report, Some([1; 32])).unwrap();
        assert_ne!(idle["etag"], observed["etag"]);
        assert_ne!(
            observed["etag"],
            scanner_status(deployment, true, &report, Some([2; 32])).unwrap()["etag"]
        );
        assert_eq!(idle["state"], "IDLE");
        assert!(idle.get("cycleId").is_none());
        report.current_cycle_active = true;
        report.current_started = "2026-01-02T00:00:00Z".parse().unwrap();
        report.active_paths.push("private/object".into());
        let first = scanner_status(deployment, true, &report, None).unwrap();
        assert!(valid_etag(first["etag"].as_str().unwrap()));
        assert_ne!(idle["etag"], first["etag"]);
        super::super::assert_v5_golden("scanner_first_cycle.json", &first);
        report.collected_at = "2026-01-03T00:00:01Z".parse().unwrap();
        assert_eq!(scanner_status(deployment, true, &report, None).unwrap()["etag"], first["etag"]);
        assert_ne!(scanner_status(Uuid::new_v4(), true, &report, None).unwrap()["etag"], first["etag"]);
        report.current_started = report.collected_at;
        assert_ne!(scanner_status(deployment, true, &report, None).unwrap()["etag"], first["etag"]);
        report.current_cycle = u64::MAX;
        let next = scanner_status(deployment, true, &report, None).unwrap();
        assert_eq!(next["cycleId"], u64::MAX.to_string());
        assert_ne!(next["etag"], first["etag"]);
    }

    #[test]
    fn scanner_reset_revision_is_portable_across_nodes_and_restarts() {
        let deployment = Uuid::from_u128(1);
        let etag = |report: &ScannerMetricsReport, enabled, fence| {
            scanner_status(deployment, enabled, report, fence).unwrap()["etag"].clone()
        };
        let fence = Some([1; 32]);
        let first = ScannerMetricsReport {
            collected_at: "2026-01-03T00:00:00Z".parse().unwrap(),
            current_started: "2026-01-01T00:00:00Z".parse().unwrap(),
            ..Default::default()
        };
        let mut peer = first.clone();
        peer.current_started = "2026-01-02T00:00:00Z".parse().unwrap();
        for enabled in [false, true] {
            assert_eq!(etag(&first, enabled, fence), etag(&peer, enabled, fence));
            assert_eq!(etag(&first, enabled, None), etag(&peer, enabled, None));
        }

        // Only the worker may have seen the previous completion. Both nodes
        // now observe the same committed cycle and idle state.
        peer.cycles_completed = 7;
        assert_eq!(etag(&first, true, fence), etag(&peer, true, fence));
        let idle = etag(&peer, true, fence);
        peer.current_cycle_active = true;
        let running = etag(&peer, true, fence);
        assert_ne!(running, idle);
        peer.current_started = peer.collected_at;
        assert_eq!(running, etag(&peer, true, fence));
        assert_ne!(running, etag(&peer, true, Some([2; 32])));
        assert_ne!(running, etag(&peer, true, None));
        peer.current_cycle += 1;
        assert_ne!(running, etag(&peer, true, fence));
    }

    #[test]
    fn expiry_never_turns_an_unobserved_or_overflowed_backlog_into_zero() {
        let mut report = ScannerMetricsReport::default();
        let missing = json!({"name":"expiryStatus"});
        assert_eq!(expiry_status(&report), missing);
        report.collected_at = "2026-01-03T00:00:00Z".parse().unwrap();
        assert_eq!(expiry_status(&report), missing);
        assert!(expiry_detail(&report).get("lifecycleExpiry").is_none());
        report.lifecycle_expiry.current_queue_capacity = 64;
        super::super::assert_v5_golden("expiry_empty_queue.json", &expiry_status(&report));
        report.lifecycle_expiry.delete_failed = 3;
        assert_eq!(expiry_detail(&report)["lifecycleExpiry"]["delete_failed"], 3);
        assert!(expiry_status(&report).get("lifecycleExpiry").is_none());
        report.lifecycle_expiry.current_active = 2;
        report.lifecycle_expiry.current_queued = 7;
        assert_eq!(expiry_status(&report)["pending"], "9");
        report.lifecycle_expiry.current_queued = u64::MAX;
        assert!(expiry_status(&report).get("pending").is_none());
    }

    #[test]
    fn recovery_returns_only_the_requested_intent_and_its_current_state() {
        let id = "a".repeat(64);
        let mut record = ScannerRecoveryIntentRecord {
            schema_version: 1,
            intent_id: id.clone(),
            action: "usage-full-rebuild".into(),
            mode: "full-rebuild".into(),
            state: "accepted".into(),
            actor_sha256: "b".repeat(64),
            idempotency_key_sha256: "c".repeat(64),
            request_sha256: "d".repeat(64),
            accepted_at_unix_secs: 1,
        };
        for state in ["accepted", "running", "completed", "failed"] {
            record.state = state.into();
            assert_eq!(
                recovery_intent(&id, &record).unwrap(),
                json!({
                    "name":format!("usageRecoveryIntents/{id}"), "state":state.to_ascii_uppercase()
                })
            );
        }
        super::super::assert_v5_golden("usage_recovery_failed.json", &recovery_intent(&id, &record).unwrap());
        assert!(recovery_intent(&"e".repeat(64), &record).is_err());
        assert!(validate_intent_id(&id).is_ok());
        for invalid in [
            id.to_uppercase(),
            "0".repeat(63),
            "0".repeat(65),
            format!("{}.", "0".repeat(63)),
        ] {
            assert!(validate_intent_id(&invalid).is_err());
        }
    }

    proptest::proptest! {
        #[test]
        fn recovery_ids_are_exact_lowercase_hex(raw in "[a-zA-Z0-9./_%]{0,70}|[a-f0-9]{64}") {
            let canonical = faster_hex::hex_decode(raw.as_bytes(), &mut [0u8; 32]).is_ok()
                && raw.len() == 64 && raw == raw.to_ascii_lowercase();
            proptest::prop_assert_eq!(validate_intent_id(&raw).is_ok(), canonical);
        }
    }

    #[tokio::test]
    async fn read_handlers_reject_mutation_shapes_before_observing_state() {
        let path = "/rustfs/admin/v5/scanner";
        for request in [
            TestRequest::new(Method::GET, format!("{path}?reset=true")),
            TestRequest::new(Method::GET, path).body(b"{}".to_vec()),
        ] {
            let result = GetScannerV5Handler.call(request.build(), Params::new()).await;
            assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::InvalidArgument));
        }
        let request = TestRequest::new(Method::POST, path).build();
        let result = GetScannerV5Handler.call(request, Params::new()).await;
        assert!(matches!(result, Err(error) if error.code() == &S3ErrorCode::MethodNotAllowed));
    }
}
