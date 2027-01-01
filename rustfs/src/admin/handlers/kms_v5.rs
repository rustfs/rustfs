// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The service overview and running-backend diagnostics are separate permissions
//! from reading configuration or performing key operations.

use super::bucket_settings_v5::authenticate_settings_request;
use super::kms_audit::{KmsAdminAudit, KmsAdminOperation};
use super::kms_dynamic::kms_config_fingerprint;
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, current_notification_system_for_context};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_kms::api_types::BackendSummary;
use rustfs_kms::backends::BackendCapabilities;
use rustfs_kms::service_manager::KmsAdminSnapshot;
use rustfs_kms::{KmsCacheStats, KmsConfigSummary, KmsServiceManager, KmsServiceStatus};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use uuid::Uuid;

mod configure;
mod keys;
mod lifecycle;
mod metadata;
mod one_shot;
mod rekey;
mod rotate;
mod service;
mod write;
pub(super) use configure::KmsConfigurationV5Handler;
pub(super) use keys::{GetKmsKeyV5Handler, ListKmsKeysV5Handler};
pub(super) use lifecycle::KeyLifecycleV5Handler;
pub(super) use metadata::{KmsMetadataV5Handler, conditional_writes_available, transit_deletion_available};
pub(super) use one_shot::{OneShotKmsV5Handler, retain_one_shot_methods};
pub(super) use rekey::{RekeyKmsV5Handler, historical_rekey, rekey_available};
pub(super) use rotate::{RotateKmsKeyV5Handler, get_rotation, rotation_available};
pub(super) use service::{KmsServiceV5Handler, get_reload};
pub(super) use write::{CreateKmsKeyV5Handler, UpdateKmsConfigV5Handler};

pub(super) struct GetKmsV5Handler;
pub(super) struct GetKmsStatusV5Handler;
pub(super) struct GetKmsConfigV5Handler;
pub(super) struct GetKmsBackupStatusV5Handler;
pub(super) struct GetKmsLocalBackupStatusV5Handler;

enum Access {
    Overview,
    Diagnostics,
    Configuration,
    BackupStatus,
    CreateKey,
    SetDefault,
}

async fn authorize(req: &mut AdminRequest, access: Access) -> S3Result<(Arc<AppContext>, bool, KmsAdminAudit)> {
    authenticate_settings_request(req).await?;
    if !matches!(access, Access::CreateKey | Access::SetDefault)
        && (!req.body_is_known_empty()
            || (!matches!(access, Access::Configuration) && req.uri().query().is_some_and(|query| !query.is_empty())))
    {
        return Err(s3_error!(InvalidArgument));
    }
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    let check = |action| {
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::KmsAction(action)],
            AdminResourceScope::bucket_object("", ""),
        )
    };
    let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
    match access {
        Access::Overview | Access::Diagnostics => {
            audit.gate_admin(check(KmsAction::ServiceControlAction).await, KmsAdminOperation::Status, None)?
        }
        Access::Configuration => audit.gate_admin(check(KmsAction::ConfigureAction).await, KmsAdminOperation::Status, None)?,
        Access::BackupStatus => audit.gate_admin(check(KmsAction::BackupAction).await, KmsAdminOperation::BackupStatus, None)?,
        Access::CreateKey => {
            audit.gate(check(KmsAction::ConfigureAction).await, rustfs_kms::KmsAuditOperation::CreateKey, None)?
        }
        Access::SetDefault => audit.gate_admin(check(KmsAction::ConfigureAction).await, KmsAdminOperation::Reconfigure, None)?,
    }
    // A denied optional section is absent. Never turn a failed policy lookup into a successful read.
    let include_configuration = if matches!(access, Access::Overview) {
        match check(KmsAction::ConfigureAction).await {
            Ok(()) => true,
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => false,
            Err(error) => return Err(error),
        }
    } else {
        false
    };
    Ok((app, include_configuration, audit))
}

fn etag(revision: Uuid) -> String {
    format!("\"{}\"", faster_hex::hex_string(&Sha256::digest(revision.as_bytes())))
}

// A legacy backend may have accepted credentials in a URL. Do not echo the URL,
// and do not present an incomplete replacement configuration to the edit form.
fn safe_origin(address: &str) -> bool {
    url::Url::parse(address).is_ok_and(|url| {
        matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.path() == "/"
            && url.query().is_none()
            && url.fragment().is_none()
            && !address.chars().any(|c| c.is_control() || c.is_whitespace())
            && !address.contains(['@', '\\'])
            && address
                .split_once("://")
                .is_some_and(|(_, authority)| !authority.strip_suffix('/').unwrap_or(authority).contains('/'))
    })
}

fn configuration(summary: &KmsConfigSummary) -> Option<Value> {
    let mut backend = match &summary.backend_summary {
        BackendSummary::Local {
            key_dir,
            has_master_key,
            file_permissions,
        } => {
            let mut local = json!({"keyDir": key_dir.to_str()?, "hasMasterKey": has_master_key});
            if let Some(permissions) = file_permissions {
                local["filePermissions"] = json!(permissions);
            }
            local
        }
        BackendSummary::VaultKv2 {
            address,
            auth_method_type,
            has_stored_credentials,
            namespace,
            mount_path,
            skip_tls_verify,
            has_custom_ca,
            has_client_identity,
            ..
        }
        | BackendSummary::VaultTransit {
            address,
            auth_method_type,
            has_stored_credentials,
            namespace,
            mount_path,
            skip_tls_verify,
            has_custom_ca,
            has_client_identity,
        } => {
            if !safe_origin(address) {
                return None;
            }
            let mut vault = json!({
                "address": address,
                "authMethodType": auth_method_type,
                "hasStoredCredentials": has_stored_credentials,
                "mountPath": mount_path,
                "skipTlsVerify": skip_tls_verify,
                "hasCustomCa": has_custom_ca,
                "hasClientIdentity": has_client_identity,
            });
            if let Some(namespace) = namespace {
                vault["namespace"] = json!(namespace);
            }
            if let BackendSummary::VaultKv2 {
                kv_mount,
                key_path_prefix,
                ..
            } = &summary.backend_summary
            {
                vault["kvMount"] = json!(kv_mount);
                vault["keyPathPrefix"] = json!(key_path_prefix);
            }
            vault
        }
        BackendSummary::Static { key_id } => json!({"keyId": key_id}),
        BackendSummary::Aws { region, endpoint_url } => {
            let mut aws = json!({});
            if let Some(region) = region {
                aws["region"] = json!(region);
            }
            if let Some(endpoint) = endpoint_url {
                if !safe_origin(endpoint) {
                    return None;
                }
                aws["endpointUrl"] = json!(endpoint);
            }
            aws
        }
    };
    backend["backendType"] = json!(summary.backend_type.as_str());
    let mut value = json!({
        "timeoutSeconds": summary.timeout_seconds.to_string(),
        "retryAttempts": summary.retry_attempts,
        "enableCache": summary.enable_cache,
        "maxCachedKeys": summary.max_cached_keys.to_string(),
        "cacheTtlSeconds": summary.cache_ttl_seconds.to_string(),
        "backendSummary": backend,
    });
    if let Some(cache) = &summary.cache_summary {
        value["cacheSummary"] = json!({
            "maxKeys": cache.max_keys.to_string(),
            "ttlSeconds": cache.ttl_seconds.to_string(),
            "enableMetrics": cache.enable_metrics,
        });
    }
    Some(value)
}

fn publication(snapshot: &KmsAdminSnapshot) -> Value {
    let state = match snapshot.status {
        KmsServiceStatus::NotConfigured => "NOT_CONFIGURED",
        KmsServiceStatus::Configured => "CONFIGURED",
        KmsServiceStatus::Running => "RUNNING",
        KmsServiceStatus::Error(_) => "ERROR",
    };
    json!({
        "name": "kms",
        "state": state,
        "provider": snapshot.backend.as_ref().map_or("unknown", |backend| backend.as_str()),
        "etag": etag(snapshot.revision),
    })
}

fn overview(snapshot: &KmsAdminSnapshot, healthy: Option<bool>) -> Value {
    let mut value = publication(snapshot);
    if let Some(healthy) = healthy {
        value["healthy"] = json!(healthy);
    }
    if let Some(summary) = &snapshot.configuration
        && let Some(config) = configuration(summary)
    {
        value["configuration"] = config;
        value["configEtag"] = json!(etag(snapshot.config_revision));
        if let Some(key) = &summary.default_key_id {
            value["defaultKey"] = json!(key);
        }
    }
    value
}

#[async_trait::async_trait]
impl Operation for GetKmsV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, include_configuration, _) = authorize(&mut req, Access::Overview).await?;
        let snapshot = app.kms().handle().admin_snapshot(include_configuration);
        let healthy = match &snapshot.service {
            Some(service) => Some(service.health_check().await.unwrap_or(false)),
            None => None,
        };
        owned_json_response(StatusCode::OK, &overview(&snapshot, healthy))
    }
}

// Configure alone does not grant the service overview's backend addresses,
// file paths or credential sources. Project only the existing cache settings.
fn config_view(summary: &KmsConfigSummary, revision: Uuid, default_key: Option<&str>) -> Value {
    let credentials_configured = match &summary.backend_summary {
        BackendSummary::Local { has_master_key, .. } => *has_master_key,
        BackendSummary::VaultKv2 {
            has_stored_credentials, ..
        }
        | BackendSummary::VaultTransit {
            has_stored_credentials, ..
        } => *has_stored_credentials,
        BackendSummary::Static { .. } => true,
        // The AWS SDK uses its ambient credential chain, never a stored secret.
        BackendSummary::Aws { .. } => false,
    };
    let mut value = json!({
        "name": "kms/config",
        "provider": summary.backend_type.as_str(),
        "settings": {
            "cacheEnabled": summary.enable_cache,
            "cacheMaxKeys": summary.max_cached_keys.to_string(),
            "cacheTtlSeconds": summary.cache_ttl_seconds.to_string(),
        },
        "credentialsConfigured": credentials_configured,
        "etag": etag(revision),
    });
    if let Some(key) = default_key {
        value["defaultKey"] = json!(key);
    }
    value
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ConfigQuery {
    view: Option<ConfigView>,
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum ConfigView {
    RevisionOnly,
}

fn revision_only(query: Option<&str>) -> S3Result<bool> {
    let query: ConfigQuery = super::pagination_v5::parse_query(query)?;
    Ok(matches!(query.view, Some(ConfigView::RevisionOnly)))
}

fn revision_view(snapshot: &KmsAdminSnapshot) -> Value {
    json!({"etag":etag(snapshot.revision)})
}

#[async_trait::async_trait]
impl Operation for GetKmsConfigV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, _, _) = authorize(&mut req, Access::Configuration).await?;
        // A configure-only principal cannot read the service overview. The
        // service revision exists even before the first provider is configured.
        if revision_only(req.uri().query())? {
            return owned_json_response(StatusCode::OK, &revision_view(&app.kms().handle().admin_snapshot(false)));
        }
        let snapshot = app.kms().handle().admin_snapshot(true);
        // Match the existing configuration read, which requires a running service.
        let service = snapshot.service.as_ref().ok_or_else(|| s3_error!(InternalError))?;
        let summary = snapshot.configuration.as_ref().ok_or_else(|| s3_error!(InternalError))?;
        let value = config_view(summary, snapshot.config_revision, service.get_default_key_id().map(String::as_str));
        owned_json_response(StatusCode::OK, &value)
    }
}

#[async_trait::async_trait]
impl Operation for GetKmsLocalBackupStatusV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, _, audit) = authorize(&mut req, Access::BackupStatus).await?;
        let view = super::kms_backup::v5::local_status(&req, &app).await;
        audit.finish_with_class(KmsAdminOperation::BackupStatus, view.as_ref().err().map(|_| "operation_failed"));
        owned_json_response(StatusCode::OK, &view?)
    }
}

#[async_trait::async_trait]
impl Operation for GetKmsBackupStatusV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, _, audit) = authorize(&mut req, Access::BackupStatus).await?;
        let manager = app.kms().handle();
        let deployment = app.deployment_id().get();
        let state = super::kms_backup::export_readiness(&manager, deployment.as_deref()).await?;
        audit.finish(KmsAdminOperation::BackupStatus, None, None);
        owned_json_response(StatusCode::OK, &json!({"name":"kms/backupStatus","state":state}))
    }
}

async fn cluster_consistent(app: &AppContext, manager: &KmsServiceManager) -> bool {
    let Some(local) = manager.get_redacted_config().await.as_ref().and_then(kms_config_fingerprint) else {
        return false;
    };
    let Some(notifications) = current_notification_system_for_context(Some(app)) else {
        return true;
    };
    notifications
        .kms_config_fingerprints()
        .await
        .into_iter()
        .all(|peer| peer.err.is_none() && peer.fingerprint.as_ref() == Some(&local))
}

fn diagnostics(
    snapshot: &KmsAdminSnapshot,
    backend_status: &str,
    consistent: bool,
    capabilities: BackendCapabilities,
    stats: Option<KmsCacheStats>,
) -> Value {
    let mut checks = Vec::new();
    if backend_status != "healthy" {
        checks.push(
            json!({"field": "backendStatus", "reason": if backend_status == "unhealthy" { "UNHEALTHY" } else { "UNAVAILABLE" }}),
        );
    }
    if !consistent {
        checks.push(json!({"field": "clusterConfig", "reason": "CONSISTENCY_UNCONFIRMED"}));
    }
    let mut value = json!({
        "name": "kms/status",
        "state": "RUNNING",
        "provider": snapshot.backend.as_ref().map_or("unknown", |backend| backend.as_str()),
        "backendStatus": backend_status,
        "checks": checks,
        "cacheEnabled": snapshot.cache_enabled,
        "clusterConfig": {"consistent": consistent},
        "capabilities": {
            "encrypt": capabilities.encrypt,
            "decrypt": capabilities.decrypt,
            "generateDataKey": capabilities.generate_data_key,
            "rotate": capabilities.rotate,
            "enableDisable": capabilities.enable_disable,
            "scheduleDeletion": capabilities.schedule_deletion,
            "versioning": capabilities.versioning,
            "physicalDelete": capabilities.physical_delete,
            "updateKeyMetadata": capabilities.update_key_metadata,
            "rewrap": capabilities.rewrap,
            "productionSupported": capabilities.production_supported,
        },
    });
    if let Some(stats) = stats {
        value["cacheStats"] = json!({
            "hitCount": stats.hits.to_string(),
            "missCount": stats.misses.to_string(),
            "entryCount": stats.entries.to_string(),
            "evictionCount": stats.evictions.to_string(),
        });
    }
    value
}

#[async_trait::async_trait]
impl Operation for GetKmsStatusV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, _, _) = authorize(&mut req, Access::Diagnostics).await?;
        let manager = app.kms().handle();
        let snapshot = manager.admin_snapshot(false);
        let service = snapshot.service.as_ref().ok_or_else(|| s3_error!(InternalError))?;
        let backend_status = match service.health_check().await {
            Ok(true) => "healthy",
            Ok(false) => "unhealthy",
            Err(_) => "error",
        };
        let stats = service.cache_stats().await;
        let consistent = cluster_consistent(&app, &manager).await;
        if manager.admin_snapshot(false).revision != snapshot.revision {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(
            StatusCode::OK,
            &diagnostics(&snapshot, backend_status, consistent, service.backend_capabilities(), stats),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_kms::KmsStatusResponse;

    fn vault_overview() -> KmsAdminSnapshot {
        let legacy: KmsStatusResponse =
            serde_json::from_str(include_str!(concat!(env!("CARGO_MANIFEST_DIR"), "/../contracts/golden/kms_status.json")))
                .expect("read typed service-status fixture");
        KmsAdminSnapshot {
            revision: Uuid::from_u128(1),
            config_revision: Uuid::from_u128(2),
            status: legacy.status,
            backend: legacy.backend_type,
            configuration: legacy.config_summary,
            cache_enabled: true,
            service: None,
        }
    }

    #[test]
    fn configuration_revision_view_needs_no_active_service_and_contains_only_the_publication_etag() {
        assert!(!revision_only(None).expect("default config view"));
        assert!(revision_only(Some("view=REVISION_ONLY")).expect("revision view"));
        for invalid in ["view=DETAIL", "view=", "view=REVISION_ONLY&view=REVISION_ONLY", "other=1"] {
            assert!(revision_only(Some(invalid)).is_err());
        }
        let empty = KmsServiceManager::new().admin_snapshot(false);
        for snapshot in [empty, vault_overview()] {
            assert_eq!(revision_view(&snapshot), json!({"etag":publication(&snapshot)["etag"]}));
        }
    }

    #[test]
    fn golden_v5_kms_status() {
        let response = overview(&vault_overview(), Some(true));
        assert_eq!(response["defaultKey"], "rustfs-master-key");
        assert_eq!(response["configuration"]["backendSummary"]["hasClientIdentity"], true);
        assert_eq!(response["configuration"]["cacheTtlSeconds"], "600");
        super::super::assert_v5_golden("kms_status.json", &response);
    }

    #[test]
    fn configure_only_view_has_the_same_revision_without_backend_details() {
        let snapshot = vault_overview();
        let mut summary = snapshot.configuration.clone().unwrap();
        summary.max_cached_keys = usize::MAX;
        let value = config_view(&summary, snapshot.config_revision, None);
        assert_eq!(
            value,
            json!({
                "name": "kms/config",
                "provider": "vault-kv2",
                "credentialsConfigured": true,
                "etag": overview(&snapshot, None)["configEtag"],
                "settings": {
                    "cacheEnabled": summary.enable_cache,
                    "cacheMaxKeys": usize::MAX.to_string(),
                    "cacheTtlSeconds": summary.cache_ttl_seconds.to_string(),
                }
            })
        );
    }

    #[test]
    fn service_only_overview_and_initialization_errors_expose_no_configuration() {
        let mut snapshot = vault_overview();
        snapshot.configuration = None;
        snapshot.status = KmsServiceStatus::Error("private backend diagnostic".into());
        let response = overview(&snapshot, None);
        assert_eq!(
            response,
            json!({
                "name": "kms", "state": "ERROR", "provider": "vault-kv2", "etag": etag(snapshot.revision),
            })
        );
        let empty = KmsServiceManager::new().admin_snapshot(true);
        assert_eq!(
            overview(&empty, None),
            json!({
                "name": "kms", "state": "NOT_CONFIGURED", "provider": "unknown", "etag": etag(empty.revision),
            })
        );
    }

    #[test]
    fn unsafe_legacy_endpoints_never_return_a_partial_editable_configuration() {
        for endpoint in [
            "https://user:private@vault.example",
            "https://vault.example/?token=private",
            "https://vault.example/private/..",
            "https://vault.example/#private",
            "file:///private",
        ] {
            let mut snapshot = vault_overview();
            let summary = snapshot.configuration.as_mut().expect("vault summary");
            let BackendSummary::VaultKv2 { address, .. } = &mut summary.backend_summary else {
                panic!("expected vault configuration");
            };
            *address = endpoint.into();
            let response = overview(&snapshot, Some(true));
            for field in ["configuration", "defaultKey", "configEtag"] {
                assert!(response.get(field).is_none(), "{field} should not be present");
            }
            assert!(!response.to_string().contains("private"));
        }
    }

    #[test]
    fn backend_diagnostics_preserve_counters_and_report_failures_without_node_details() {
        let stats = KmsCacheStats {
            hits: u64::MAX,
            misses: 1,
            entries: 0,
            evictions: 2,
        };
        let response = diagnostics(&vault_overview(), "error", false, BackendCapabilities::minimal(), Some(stats));
        assert_eq!(response["cacheStats"]["hitCount"], u64::MAX.to_string());
        assert_eq!(response["capabilities"].as_object().expect("capability matrix").len(), 11);
        assert_eq!(response["clusterConfig"], json!({"consistent": false}));
        assert_eq!(
            response["checks"],
            json!([
                {"field":"backendStatus", "reason":"UNAVAILABLE"},
                {"field":"clusterConfig", "reason":"CONSISTENCY_UNCONFIRMED"},
            ])
        );
        for field in ["defaultKey", "configuration", "configEtag", "nodes"] {
            assert!(response.get(field).is_none());
        }
        let healthy = diagnostics(&vault_overview(), "healthy", true, BackendCapabilities::minimal(), None);
        assert_eq!(healthy["checks"], json!([]));
        assert!(healthy.get("cacheStats").is_none());
    }
}
