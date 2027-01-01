// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Read-only diagnostics for the responding management node.

use super::{artifact_v5::profile_v5, cluster_v5, operation_claims_v5::credential_digest};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, current_app_context, current_outbound_tls_state};
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde_json::{Value, json};
use std::sync::Arc;

pub(super) struct GetObjectDataCacheV5Handler;
pub(super) struct GetProfilingStatusV5Handler;
pub(super) struct GetTlsDiagnosticsV5Handler;

fn validate_read(req: &AdminRequest, allow_view: bool) -> S3Result<()> {
    if req.method() != Method::GET {
        return Err(s3_error!(MethodNotAllowed));
    }
    if (!allow_view && req.uri().query().is_some()) || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

async fn authorize(req: &AdminRequest, action: AdminAction) -> S3Result<Arc<AppContext>> {
    validate_read(req, false)?;
    cluster_v5::authorize(req, action).await
}

pub(super) fn cache_view(node: &str, entries: Option<u64>) -> Value {
    // The adapter counts entries. It does not measure resident bytes.
    let mut view = json!({"name":"objectDataCache", "node":node});
    if let Some(count) = entries {
        view["entries"] = json!(count.to_string());
    }
    view
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct CacheQuery {
    view: Option<String>,
}

fn cache_detail(query: Option<&str>) -> S3Result<bool> {
    let query: CacheQuery = super::pagination_v5::parse_query(query)?;
    match query.view.as_deref() {
        None | Some("BASIC") => Ok(false),
        Some("DETAIL") => Ok(true),
        _ => Err(s3_error!(InvalidArgument)),
    }
}

fn tls_diagnostics(native_tls: Option<bool>, roots: bool, identity: bool) -> Value {
    let state = match native_tls {
        Some(true) => "TLS",
        Some(false) => "PLAINTEXT",
        None => "UNKNOWN",
    };
    let mut findings = Vec::new();
    if roots {
        findings.push(json!({"field":"outbound","reason":"TRUST_ROOTS_CONFIGURED"}));
    }
    if identity {
        findings.push(json!({"field":"outbound","reason":"MTLS_IDENTITY_CONFIGURED"}));
    }
    json!({"name":"tlsDiagnostics", "state":state, "findings":findings})
}

#[async_trait::async_trait]
impl Operation for GetObjectDataCacheV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_read(&req, true)?;
        let detail = cache_detail(req.uri().query())?;
        let app = cluster_v5::authorize(&req, AdminAction::ServerInfoAdminAction).await?;
        let node = cluster_v5::local_node_name(&app)?;
        let cache = app.object_data_cache();
        let disabled = cache.is_disabled();
        let snapshot = (detail || !disabled).then(|| cache.stats());
        let mut view = cache_view(&node, snapshot.as_ref().filter(|_| !disabled).map(|stats| stats.entries));
        if detail {
            view["mode"] = json!(cache.mode().as_str());
            view["disabled"] = json!(disabled);
            if let Some(stats) = snapshot {
                view["peakEntries"] = json!(stats.peak_entries.to_string());
                view["maxEntries"] = json!(cache.max_entries().to_string());
                view["lookups"] = json!(stats.lookups.to_string());
                view["hits"] = json!(stats.hits.to_string());
            }
        }
        owned_json_response(StatusCode::OK, &view)
    }
}

#[async_trait::async_trait]
impl Operation for GetProfilingStatusV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_read(&req, false)?;
        let (app, credential) = cluster_v5::authorize_with_credentials(&req, AdminAction::ProfilingAdminAction).await?;
        let store = app.object_store();
        let owner = faster_hex::hex_string(&credential_digest(&credential));
        owned_json_response(StatusCode::OK, &profile_v5::status(store.id, &owner, profile_v5::supported(&store))?)
    }
}

#[async_trait::async_trait]
impl Operation for GetTlsDiagnosticsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req, AdminAction::ProfilingAdminAction).await?;
        // The outbound TLS snapshot is process-local. Never cross an application
        // replacement or infer the listener's handshake from proxy headers.
        let active = || current_app_context().is_some_and(|current| Arc::ptr_eq(&current, &app));
        if req.envelope().server_context().is_none() || !active() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let outbound = current_outbound_tls_state().await;
        if !active() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let view = tls_diagnostics(
            req.envelope().native_tls_transport(),
            outbound.root_ca_pem.as_ref().is_some_and(|pem| !pem.is_empty()),
            outbound.mtls_identity.is_some(),
        );
        owned_json_response(StatusCode::OK, &view)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use rustfs_s3_types::S3ErrorCode;

    #[test]
    fn cache_view_is_explicit_and_unique() {
        assert!(!cache_detail(None).unwrap());
        assert!(!cache_detail(Some("view=BASIC")).unwrap());
        assert!(cache_detail(Some("view=DETAIL")).unwrap());
        for bad in ["view=", "view=detail", "view=BASIC&view=DETAIL", "node=local"] {
            assert!(cache_detail(Some(bad)).is_err());
        }
    }

    #[test]
    fn cache_counters_keep_unknown_zero_and_large_samples_distinct() {
        let node = format!("nodes/{:064x}", 1);
        assert_eq!(cache_view(&node, None), json!({"name":"objectDataCache","node":node}));
        super::super::assert_v5_golden("object_cache_empty.json", &cache_view(&node, Some(0)));
        assert_eq!(cache_view(&node, Some(u64::MAX))["entries"], u64::MAX.to_string());
    }

    #[test]
    fn diagnostics_report_only_local_support_and_observed_tls_facts() {
        super::super::assert_v5_golden("profiling_unsupported.json", &profile_v5::status(uuid::Uuid::nil(), "", false).unwrap());
        super::super::assert_v5_golden("tls_diagnostics.json", &tls_diagnostics(Some(true), true, true));
        assert_eq!(
            tls_diagnostics(None, false, false),
            json!({"name":"tlsDiagnostics","state":"UNKNOWN","findings":[]})
        );
        assert_eq!(tls_diagnostics(Some(false), false, false)["state"], "PLAINTEXT");
    }

    #[tokio::test]
    async fn diagnostics_do_not_accept_commands_or_selectors() {
        for (path, handler) in [
            ("/rustfs/admin/v5/profilingStatus", &GetProfilingStatusV5Handler as &dyn Operation),
            ("/rustfs/admin/v5/tlsDiagnostics", &GetTlsDiagnosticsV5Handler),
            ("/rustfs/admin/v5/objectDataCache", &GetObjectDataCacheV5Handler),
        ] {
            for (request, expected) in [
                (TestRequest::new(Method::POST, path), S3ErrorCode::MethodNotAllowed),
                (TestRequest::new(Method::GET, format!("{path}?start=true")), S3ErrorCode::InvalidArgument),
                (TestRequest::new(Method::GET, path).body(b"{}".to_vec()), S3ErrorCode::InvalidArgument),
            ] {
                let result = handler.call(request.build(), Params::new()).await;
                assert!(matches!(result, Err(error) if error.code() == &expected));
            }
        }
    }
}
