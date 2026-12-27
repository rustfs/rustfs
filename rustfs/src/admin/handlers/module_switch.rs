// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

mod update_v5;

pub(super) use update_v5::can_update_module_switches;
pub struct UpdateModuleSwitchesV5Handler;

use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, default_admin_usecase};
use crate::admin::service::config::{
    preflight_dynamic_config_reload_for_context, signal_dynamic_config_reload_checked_for_context,
};
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::{
    auth::{
        AdminResourceScope, authenticate_envelope_credentials_with_context, authorize_admin_envelope,
        authorize_authenticated_admin_envelope_with_context_and_scope,
    },
    handlers::supervise_admin_mutation,
    router::{AdminOperation, S3Router},
    utils::owned_json_response,
};
use crate::server::{
    ADMIN_PREFIX, MODULE_SWITCHES_SIGNAL_SUBSYSTEM, ModuleSwitchSnapshot, ModuleSwitchSource, PersistedModuleSwitches,
    apply_audit_module_switch_for_context, current_module_switch_snapshot, mark_event_notifier_reconciled,
    mark_event_notifier_unreconciled, refresh_audit_module_enabled, refresh_notify_module_enabled,
    refresh_persisted_module_switches_from, refresh_persisted_module_switches_from_store, save_persisted_module_switches_to,
    validate_module_switch_update, with_notify_runtime_reconcile_lock,
};
use futures::future::BoxFuture;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, StatusCode};
use hyper::Method;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub fn register_module_switch_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/module-switches").as_str(),
        AdminOperation(&GetModuleSwitchesHandler {}),
    )?;

    r.insert(
        Method::PUT,
        format!("{}{}", ADMIN_PREFIX, "/v3/module-switches").as_str(),
        AdminOperation(&UpdateModuleSwitchesHandler {}),
    )?;

    Ok(())
}

#[derive(Debug, Deserialize)]
struct UpdateModuleSwitchesRequest {
    notify_enabled: bool,
    audit_enabled: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
struct ModuleSwitchesResponse {
    notify_enabled: bool,
    audit_enabled: bool,
    persisted_notify_enabled: bool,
    persisted_audit_enabled: bool,
    notify_source: ModuleSwitchSource,
    audit_source: ModuleSwitchSource,
    admin_discovery: ModuleSwitchDiscovery,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
struct ModuleSwitchDiscovery {
    #[serde(rename = "runtimeCapabilities")]
    runtime_capabilities: &'static str,
    #[serde(rename = "clusterSnapshot")]
    cluster_snapshot: &'static str,
    #[serde(rename = "extensionsCatalog")]
    extensions_catalog: &'static str,
}

impl From<ModuleSwitchSnapshot> for ModuleSwitchesResponse {
    fn from(value: ModuleSwitchSnapshot) -> Self {
        let usecase = default_admin_usecase();
        Self {
            notify_enabled: value.notify_enabled,
            audit_enabled: value.audit_enabled,
            persisted_notify_enabled: value.persisted_notify_enabled,
            persisted_audit_enabled: value.persisted_audit_enabled,
            notify_source: value.notify_source,
            audit_source: value.audit_source,
            admin_discovery: ModuleSwitchDiscovery {
                runtime_capabilities: usecase.runtime_capabilities_route(),
                cluster_snapshot: usecase.cluster_snapshot_route(),
                extensions_catalog: usecase.extensions_catalog_route(),
            },
        }
    }
}

fn build_response<T: Serialize>(status: StatusCode, body: &T, request_id: Option<&http::HeaderValue>) -> S3Result<AdminResponse> {
    let data = serde_json::to_vec(body).map_err(|e| s3_error!(InternalError, "failed to serialize response: {}", e))?;
    let mut header = HeaderMap::new();
    header.insert(CONTENT_TYPE, "application/json".parse().unwrap());
    if let Some(v) = request_id {
        header.insert("x-request-id", v.clone());
    }
    Ok(AdminResponse::with_headers(status, Body::from(data), header))
}

/// The pre-check keeps these endpoints' historical missing-credentials message;
/// the shared gate reports "get cred failed".
fn authorize_module_switch_request(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await?;
        Ok(())
    })
}

fn refresh_module_switch_snapshot() -> BoxFuture<'static, S3Result<ModuleSwitchSnapshot>> {
    Box::pin(async move {
        // Re-read persisted values before every console read/write so the current
        // node reflects the latest cluster-wide state instead of stale atomics.
        refresh_persisted_module_switches_from_store()
            .await
            .map_err(|e| s3_error!(InternalError, "failed to reload persisted module switches: {}", e))?;
        refresh_notify_module_enabled();
        refresh_audit_module_enabled();
        Ok(current_module_switch_snapshot())
    })
}

fn apply_module_switch_update(context: Arc<AppContext>, switches: PersistedModuleSwitches) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        preflight_dynamic_config_reload_for_context(Some(context.as_ref()), MODULE_SWITCHES_SIGNAL_SUBSYSTEM).await?;
        let store = context.object_store();
        let mut failures = with_notify_runtime_reconcile_lock(async {
            mark_event_notifier_unreconciled();
            let notification_system = rustfs_notify::ensure_live_events();
            if switches.notify_enabled {
                notification_system
                    .reload_persisted_config_from_store(store.clone())
                    .await
                    .map_err(|err| {
                        tracing::warn!(error = %err, "Failed to load notification config for module switch update");
                        s3_error!(InternalError, "failed to load notification config")
                    })?;
            }

            let transition_system = notification_system.clone();
            let notify_transition = save_persisted_module_switches_to(store.clone(), switches, move || {
                let enabled = refresh_notify_module_enabled();
                transition_system.publish_targets_enabled(enabled, None)
            })
            .await
            .map_err(|err| {
                tracing::warn!(error = %err, "Failed to save module switches");
                s3_error!(InternalError, "failed to save module switches")
            })?;

            let failures =
                finish_notification_update(store, &notification_system, notify_transition, switches.notify_enabled).await;
            Ok::<_, rustfs_s3_types::S3Error>(failures)
        })
        .await?;

        if apply_audit_module_switch_for_context(Some(context.as_ref())).await.is_err() {
            tracing::warn!(reason = "apply_failed", "Local audit runtime failed to apply module switch update");
            failures.push("local audit");
        }
        if let Err(err) =
            signal_dynamic_config_reload_checked_for_context(Some(context.as_ref()), MODULE_SWITCHES_SIGNAL_SUBSYSTEM).await
        {
            tracing::warn!(error = %err, "Peer nodes failed to apply module switch update");
            failures.push("peer module switches");
        }

        if failures.is_empty() {
            Ok(())
        } else {
            Err(s3_error!(
                InternalError,
                "module switches persisted but runtime convergence failed: {}",
                failures.join("; ")
            ))
        }
    })
}

async fn finish_notification_update(
    store: Arc<ECStore>,
    notification_system: &rustfs_notify::NotificationSystem,
    notify_transition: rustfs_notify::NotificationLifecycleTransition,
    notify_enabled: bool,
) -> Vec<&'static str> {
    let mut failures = Vec::new();
    let mut notify_converged = true;
    if let Err(err) = notify_transition.wait().await {
        tracing::warn!(error = %err, "Local notification runtime failed to apply module switch update");
        notify_converged = false;
        failures.push("local notify");
    }
    if !notify_enabled && let Err(err) = notification_system.reload_persisted_config_from_store(store).await {
        tracing::warn!(error = %err, "Local notification config cache failed to reload after module disable");
        notify_converged = false;
        failures.push("local notify config cache");
    }
    if notify_converged && notification_system.runtime_lifecycle_is_converged() {
        mark_event_notifier_reconciled();
    } else if notify_converged {
        failures.push("local notify convergence");
    }

    failures
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ModuleSwitch {
    module: &'static str,
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    persisted_enabled: Option<bool>,
    source: &'static str,
    can_update: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    reason: Option<&'static str>,
}

impl ModuleSwitch {
    fn observe(
        module: &'static str,
        enabled: bool,
        persisted_enabled: Option<bool>,
        env_key: &str,
        default_enabled: bool,
        may_update: bool,
    ) -> Self {
        // Neither the desired state nor an environment override proves that a
        // reload has reached this node. Never replace the published value.
        let (source, blocked) = match std::env::var(env_key) {
            Ok(value) => match rustfs_utils::parse_bool_str(&value) {
                Some(expected) if expected == enabled => ("ENV", Some("ENVIRONMENT_OVERRIDE")),
                Some(_) => ("UNKNOWN", Some("RUNTIME_MISMATCH")),
                None => ("UNKNOWN", Some("INVALID_ENVIRONMENT")),
            },
            Err(std::env::VarError::NotUnicode(_)) => ("UNKNOWN", Some("INVALID_ENVIRONMENT")),
            Err(std::env::VarError::NotPresent) => {
                if persisted_enabled.unwrap_or(default_enabled) != enabled {
                    ("UNKNOWN", Some("RUNTIME_MISMATCH"))
                } else if persisted_enabled.is_some() {
                    ("CONSOLE", None)
                } else {
                    ("DEFAULT", None)
                }
            }
        };
        let reason = blocked.or((!may_update).then_some("PERMISSION_DENIED"));
        Self {
            module,
            enabled,
            persisted_enabled,
            source,
            can_update: reason.is_none(),
            reason,
        }
    }
}

fn observed_switches(
    notify_enabled: bool,
    audit_enabled: bool,
    persisted: Option<PersistedModuleSwitches>,
    may_update: bool,
) -> [ModuleSwitch; 2] {
    [
        ModuleSwitch::observe(
            "NOTIFY",
            notify_enabled,
            persisted.map(|config| config.notify_enabled),
            rustfs_config::ENV_NOTIFY_ENABLE,
            rustfs_config::DEFAULT_NOTIFY_ENABLE,
            may_update,
        ),
        ModuleSwitch::observe(
            "AUDIT",
            audit_enabled,
            persisted.map(|config| config.audit_enabled),
            rustfs_config::ENV_AUDIT_ENABLE,
            rustfs_config::DEFAULT_AUDIT_ENABLE,
            may_update,
        ),
    ]
}

/// Enforce the original action independently from any extra response fields.
async fn authorize_switches(req: &AdminRequest, required: AdminAction, optional: AdminAction) -> S3Result<([u8; 32], bool)> {
    let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let (caller, owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    let authorize = |action| {
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &caller,
            owner,
            vec![Action::AdminAction(action)],
            AdminResourceScope::bucket_object("", ""),
        )
    };
    authorize(required).await?;
    let extra = match authorize(optional).await {
        Ok(()) => true,
        Err(error) if error.code() == &S3ErrorCode::AccessDenied => false,
        Err(error) => return Err(error),
    };
    Ok((super::operation_claims_v5::credential_digest(&caller), extra))
}

pub struct GetModuleSwitchesV5Handler;

pub(super) fn module_switch_etag(store_id: uuid::Uuid, generation: Option<uuid::Uuid>) -> String {
    let mut revision = Sha256::new();
    revision.update(b"moduleSwitches");
    revision.update(store_id.as_bytes());
    if let Some(generation) = generation {
        revision.update(generation.as_bytes());
    } else {
        // A conditional first write also requires the object to remain absent.
        revision.update(b"unconfigured");
    }
    format!(r#""{}""#, faster_hex::hex_string(&revision.finalize()))
}

#[async_trait::async_trait]
impl Operation for GetModuleSwitchesV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument, "moduleSwitches takes no query parameters"));
        }
        let slot = req.envelope().server_context().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let context = slot.installed_app_context().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let (_, may_update) =
            authorize_switches(&req, AdminAction::ServerInfoAdminAction, AdminAction::ConfigUpdateAdminAction).await?;
        let same_context = || {
            slot.installed_app_context()
                .is_some_and(|current| Arc::ptr_eq(&current, &context))
        };
        let store = context.object_store();
        if store.id.is_nil() || !same_context() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let store_id = store.id;
        let state = PersistedModuleSwitches::observe_from(store)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        if !same_context() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let etag = module_switch_etag(store_id, state.persisted.map(|(_, generation)| generation));
        let switches = observed_switches(
            state.notify_enabled,
            state.audit_enabled,
            state.persisted.map(|(config, _)| config),
            may_update,
        );
        owned_json_response(
            StatusCode::OK,
            &serde_json::json!({"name": "moduleSwitches", "switches": switches, "etag": etag}),
        )
    }
}

pub struct GetModuleSwitchesHandler {}

#[async_trait::async_trait]
impl Operation for GetModuleSwitchesHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_module_switch_request(&req, AdminAction::ServerInfoAdminAction).await?;
        let snapshot = refresh_module_switch_snapshot().await?;
        build_response(StatusCode::OK, &ModuleSwitchesResponse::from(snapshot), req.headers().get("x-request-id"))
    }
}

pub struct UpdateModuleSwitchesHandler {}

#[async_trait::async_trait]
impl Operation for UpdateModuleSwitchesHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize_module_switch_request(&req, AdminAction::ConfigUpdateAdminAction).await?;
        let context =
            app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(InternalError, "storage layer not initialized"))?;
        let store = context.object_store();
        refresh_persisted_module_switches_from(store.clone())
            .await
            .map_err(|e| s3_error!(InternalError, "failed to reload persisted module switches: {}", e))?;

        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;
        if body.is_empty() {
            return Err(s3_error!(InvalidRequest, "request body is required"));
        }

        let request: UpdateModuleSwitchesRequest =
            serde_json::from_slice(&body).map_err(|e| s3_error!(InvalidRequest, "invalid JSON: {}", e))?;
        let switches = PersistedModuleSwitches {
            notify_enabled: request.notify_enabled,
            audit_enabled: request.audit_enabled,
        };

        // Reject conflicting writes early so operators do not persist a console
        // value that still cannot win over an explicit env override.
        if let Err(err) = validate_module_switch_update(switches) {
            let _ = refresh_module_switch_snapshot().await;
            return Err(s3_error!(InvalidRequest, "{err}"));
        }

        supervise_admin_mutation("module switch update", apply_module_switch_update(context, switches)).await?;

        let snapshot = current_module_switch_snapshot();
        build_response(StatusCode::OK, &ModuleSwitchesResponse::from(snapshot), req.headers().get("x-request-id"))
    }
}

#[cfg(test)]
mod tests {
    use super::{ModuleSwitchDiscovery, ModuleSwitchSource, ModuleSwitchesResponse};
    use rustfs_s3_types::Body;

    /// These endpoints authorize through the shared admin gate, which reports
    /// "get cred failed" for a credential-less request. The pre-check keeps the
    /// message they have always returned (rustfs/backlog#1829).
    #[tokio::test]
    async fn module_switch_gate_keeps_its_missing_credentials_message() {
        let req = crate::admin::operation::test_support::TestRequest::new(http::Method::GET, "/rustfs/admin/v3/module-switches")
            .headers(http::HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::from(String::new()))
            .build();

        let err = super::authorize_module_switch_request(&req, rustfs_policy::policy::action::AdminAction::ServerInfoAdminAction)
            .await
            .expect_err("a request without credentials must be rejected");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("authentication required"));
    }

    #[test]
    fn module_switch_handlers_require_admin_authorization_contract() {
        let src = include_str!("module_switch.rs");
        let get_block = extract_block_between_markers(
            src,
            "impl Operation for GetModuleSwitchesHandler",
            "pub struct UpdateModuleSwitchesHandler",
        );
        let put_block = extract_block_between_markers(src, "impl Operation for UpdateModuleSwitchesHandler", "#[cfg(test)]");

        assert!(
            get_block.contains("authorize_module_switch_request(&req, AdminAction::ServerInfoAdminAction).await?;"),
            "module switch GET should require ServerInfoAdminAction"
        );
        assert!(
            put_block.contains("authorize_module_switch_request(&req, AdminAction::ConfigUpdateAdminAction).await?;"),
            "module switch PUT should require ConfigUpdateAdminAction"
        );
        assert!(
            put_block.contains(
                "supervise_admin_mutation(\"module switch update\", apply_module_switch_update(context, switches)).await?;"
            ),
            "module switch PUT must delegate the complete mutation to its supervisor"
        );
    }

    #[test]
    fn module_switch_response_exposes_admin_discovery_paths() {
        let response = ModuleSwitchesResponse {
            notify_enabled: true,
            audit_enabled: false,
            persisted_notify_enabled: true,
            persisted_audit_enabled: false,
            notify_source: ModuleSwitchSource::Console,
            audit_source: ModuleSwitchSource::Console,
            admin_discovery: ModuleSwitchDiscovery {
                runtime_capabilities: "/rustfs/admin/v4/runtime/capabilities",
                cluster_snapshot: "/rustfs/admin/v4/cluster/snapshot",
                extensions_catalog: "/rustfs/admin/v4/extensions/catalog",
            },
        };

        let value = serde_json::to_value(response).expect("module switch response should serialize");
        assert_eq!(value["admin_discovery"]["runtimeCapabilities"], "/rustfs/admin/v4/runtime/capabilities");
        assert_eq!(value["admin_discovery"]["clusterSnapshot"], "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(value["admin_discovery"]["extensionsCatalog"], "/rustfs/admin/v4/extensions/catalog");
    }

    fn extract_block_between_markers<'a>(src: &'a str, start_marker: &str, end_marker: &str) -> &'a str {
        let start = src
            .find(start_marker)
            .unwrap_or_else(|| panic!("Expected marker `{start_marker}` in source"));
        let after_start = &src[start..];
        let end = after_start
            .find(end_marker)
            .unwrap_or_else(|| panic!("Expected end marker `{end_marker}` in source"));
        &after_start[..end]
    }
}
