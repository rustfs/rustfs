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

use super::{cluster_snapshot, realtime};
use crate::admin::auth::{
    AdminResourceScope, DATA_USAGE_INFO_ACTIONS, authorize_admin_envelope, authorize_admin_envelope_with_context_and_scope,
    resolve_admin_object_read_sse_kms_principal, usage_snapshot_access,
};
use crate::admin::handlers::account::{ACCOUNT_INFO_ROUTE, ACCOUNT_PASSWORD_ROUTE};
use crate::admin::handlers::mfa::{ACCOUNT_MFA_ROUTE, MFA_CHALLENGE_ROUTE, USER_MFA_ROUTE};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::route_policy::{
    ADMIN_ROUTE_POLICY_SPECS, DEFERRED_ADMIN_ROUTE_POLICIES, DeferredAdminRoutePolicy, DeferredRoutePolicyReason,
};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    DefaultAdminUsecase, QueryServerInfoRequest, current_endpoints_handle, default_admin_usecase, object_store_from_envelope,
};
use crate::admin::storage_api::bucket::replication::{
    REMOTE_TARGET_CAPABILITY_CONTRACT_VERSION, REMOTE_TARGET_READ_ONLY_HISTORICAL_FIELDS, REMOTE_TARGET_UNSUPPORTED_FIELDS,
    REMOTE_TARGET_WRITABLE_FIELDS, REPLICATION_CAPABILITY_CONTRACT_VERSION, REPLICATION_READ_ONLY_HISTORICAL_FIELDS,
    REPLICATION_WRITABLE_FIELDS,
};
use crate::admin::storage_api::cluster::{
    CapabilityState, CapabilityStatus, ObservabilitySnapshotProvider, TopologySnapshot, TopologySnapshotProvider,
    get_online_offline_disks_stats,
};
use crate::admin::storage_api::contract::bucket::{BucketOperations as _, BucketOptions};
use crate::admin::storage_api::data_usage::load_admin_usage_snapshot;
use crate::admin::storage_api::storageclass as storage_class_contract;
use crate::admin::utils::is_compat_admin_request;
use crate::runtime_capabilities::{EndpointTopologySnapshotProvider, RustFsObservabilitySnapshotProvider};
use crate::server::ADMIN_PREFIX;
use crate::workload_admission::workload_admission_registry_snapshot;
use futures::future::BoxFuture;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue};
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_concurrency::WorkloadAdmissionRegistrySnapshot;
use rustfs_madmin::{InfoMessage, StorageInfo};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_security_governance::{AdminRouteSpec, HttpMethod};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering};
use tracing::{error, info, warn};

/// Global service-freeze flag toggled by `POST /v3/service?action=freeze`.
///
/// NOTE: RustFS does not currently route S3 request admission through this flag,
/// so freezing is advisory only — it records intent and is reflected in the
/// response, but does not actually suspend request handling. This is documented
/// in the handler and surfaced to the caller via `frozen_effective=false`.
static SERVICE_FROZEN: AtomicBool = AtomicBool::new(false);

const LOG_COMPONENT_ADMIN_API: &str = "admin_api";
const LOG_SUBSYSTEM_SYSTEM_ADMIN: &str = "system_admin";
const EVENT_ADMIN_REQUEST_REJECTED: &str = "admin_request_rejected";
const EVENT_ADMIN_REQUEST_FAILED: &str = "admin_request_failed";
const EVENT_ADMIN_RESPONSE_EMITTED: &str = "admin_response_emitted";
const OBSERVABILITY_SUMMARY_RESOLVED: &str = "observability summary resolved from provider snapshots";
const TOPOLOGY_SUMMARY_RESOLVED: &str = "topology summary resolved from capability snapshot";
const TOPOLOGY_SNAPSHOT_NOT_AVAILABLE: &str = "endpoint topology is not available before storage endpoint pools initialize";
pub(crate) const RUNTIME_CAPABILITIES_ROUTE_SUFFIX: &str = "/v4/runtime/capabilities";
const MANUAL_TRANSITION_RUN_ROUTE: &str = "/rustfs/admin/v3/ilm/transition/run";
const MANUAL_TRANSITION_JOB_ROUTE: &str = "/rustfs/admin/v3/ilm/transition/jobs/{job_id}";
const SITE_REPLICATION_INFO_ROUTE: &str = "/rustfs/admin/v3/site-replication/info";
const SITE_REPLICATION_EDIT_ROUTE: &str = "/rustfs/admin/v3/site-replication/edit";
const SITE_REPLICATION_RESYNC_ROUTE: &str = "/rustfs/admin/v3/site-replication/resync/op";
const SITE_REPLICATION_REPAIR_ROUTE: &str = "/rustfs/admin/v3/site-replication/repair";
const SITE_REPLICATION_REPAIR_STATUS_ROUTE: &str = "/rustfs/admin/v3/site-replication/repair/status";
const IAM_POLICY_ATTACH_ROUTE: &str = "/rustfs/admin/v3/idp/builtin/policy/attach";
const DATA_USAGE_INFO_ROUTE: &str = "/rustfs/admin/v3/datausageinfo";
const HEALTH_INFO_ROUTE: &str = "/rustfs/admin/v3/healthinfo";
const IAM_POLICY_DETACH_ROUTE: &str = "/rustfs/admin/v3/idp/builtin/policy/detach";
const IAM_POLICY_ENTITIES_ROUTE: &str = "/rustfs/admin/v3/idp/builtin/policy-entities";
const IAM_ACCESS_KEYS_BULK_ROUTE: &str = "/rustfs/admin/v3/list-access-keys-bulk";
const IAM_ACCESS_KEYS_BULK_LDAP_ROUTE: &str = "/rustfs/admin/v3/idp/ldap/list-access-keys-bulk";
const IAM_ACCESS_KEYS_BULK_OPENID_ROUTE: &str = "/rustfs/admin/v3/idp/openid/list-access-keys-bulk";

macro_rules! log_system_request_rejected {
    ($operation:expr, $reason:expr) => {
        warn!(
            event = EVENT_ADMIN_REQUEST_REJECTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
            operation = $operation,
            result = "rejected",
            reason = $reason,
            "admin request rejected"
        );
    };
}

macro_rules! log_system_request_failed {
    ($operation:expr, $reason:expr, $err:expr) => {
        error!(
            event = EVENT_ADMIN_REQUEST_FAILED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
            operation = $operation,
            result = "failed",
            reason = $reason,
            error = %$err,
            "admin request failed"
        );
    };
}

macro_rules! log_system_response_emitted {
    ($operation:expr) => {
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
            operation = $operation,
            result = "success",
            "admin response emitted"
        );
    };
}

pub fn register_system_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/service").as_str(),
        AdminOperation(&ServiceHandle {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/update").as_str(),
        AdminOperation(&UpdateHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/info").as_str(),
        AdminOperation(&ServerInfoHandler {}),
    )?;

    r.insert(Method::GET, "/rustfs/admin/media/v5/inspectData", AdminOperation(&InspectDataHandler {}))?;
    r.insert(Method::POST, "/rustfs/admin/media/v5/inspectData", AdminOperation(&InspectDataHandler {}))?;
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/inspect-data").as_str(),
        AdminOperation(&InspectDataHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/inspect-data").as_str(),
        AdminOperation(&InspectDataHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/storageinfo").as_str(),
        AdminOperation(&StorageInfoHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/datausageinfo").as_str(),
        AdminOperation(&DataUsageInfoHandler {}),
    )?;

    r.insert(
        Method::GET,
        "/rustfs/admin/media/v5/realtime",
        AdminOperation(&realtime::MetricsHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/realtime").as_str(),
        AdminOperation(&realtime::MetricsHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, RUNTIME_CAPABILITIES_ROUTE_SUFFIX).as_str(),
        AdminOperation(&RuntimeCapabilitiesHandler {}),
    )?;

    Ok(())
}
pub struct ServiceHandle {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ServiceAction {
    Restart,
    Stop,
    Freeze,
    Unfreeze,
}

impl ServiceAction {
    fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "restart" => Some(Self::Restart),
            "stop" => Some(Self::Stop),
            "freeze" => Some(Self::Freeze),
            "unfreeze" => Some(Self::Unfreeze),
            _ => None,
        }
    }
}

fn service_action_from_uri(uri: &http::Uri) -> Option<ServiceAction> {
    uri.query().and_then(|q| {
        url::form_urlencoded::parse(q.as_bytes()).find_map(|(k, v)| if k == "action" { ServiceAction::parse(&v) } else { None })
    })
}

#[derive(Serialize)]
struct ServiceActionResponse {
    action: &'static str,
    accepted: bool,
    /// Whether the action takes real effect on this build (vs advisory only).
    effective: bool,
    message: &'static str,
}

/// Ask the process to shut down gracefully by raising SIGTERM to itself.
///
/// The existing `wait_for_shutdown()` signal handler observes SIGTERM and runs
/// the full graceful-shutdown sequence (drains servers, flushes audit/event
/// notifiers). RustFS has no in-process supervisor that re-execs the binary, so
/// `restart` and `stop` are both honored as a graceful stop; a process manager
/// (systemd, k8s) is responsible for restarting the binary. This is documented
/// in the response so operators are not misled into expecting an in-process
/// re-exec.
// SAFETY: the only unsafe operation is `libc::raise(SIGTERM)`, which delivers a
// signal to the current process using a compile-time constant signal number and
// no pointers. It simply routes into the existing `wait_for_shutdown()` SIGTERM
// handler that runs the graceful-shutdown sequence.
#[cfg(unix)]
#[allow(unsafe_code)]
pub(super) fn request_graceful_shutdown() {
    // Defer slightly so the HTTP response can flush before shutdown begins.
    tokio::spawn(async {
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        // SAFETY: see the function-level comment; `libc::raise` with a constant
        // signal number is async-signal-safe and takes no pointer arguments.
        unsafe {
            libc::raise(libc::SIGTERM);
        }
    });
}

#[cfg(not(unix))]
pub(super) fn request_graceful_shutdown() {}

#[async_trait::async_trait]
impl Operation for ServiceHandle {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            log_system_request_rejected!("service_handle", "missing_credentials");
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }

        let Some(action) = service_action_from_uri(req.uri()) else {
            log_system_request_rejected!("service_handle", "invalid_action");
            return Err(s3_error!(InvalidRequest, "action must be one of: restart, stop, freeze, unfreeze"));
        };

        // restart/stop are destructive; freeze/unfreeze map to their own actions.
        let admin_action = match action {
            ServiceAction::Restart => AdminAction::ServiceRestartAdminAction,
            ServiceAction::Stop => AdminAction::ServiceStopAdminAction,
            ServiceAction::Freeze | ServiceAction::Unfreeze => AdminAction::ServiceFreezeAdminAction,
        };

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(admin_action)]).await?;

        let response = match action {
            ServiceAction::Restart => {
                info!(
                    event = "service_control",
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
                    action = "restart",
                    "admin requested service restart; initiating graceful shutdown (process manager must relaunch)"
                );
                request_graceful_shutdown();
                ServiceActionResponse {
                    action: "restart",
                    accepted: true,
                    effective: true,
                    message: "graceful shutdown initiated; the supervising process manager is responsible for relaunch",
                }
            }
            ServiceAction::Stop => {
                info!(
                    event = "service_control",
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
                    action = "stop",
                    "admin requested service stop; initiating graceful shutdown"
                );
                request_graceful_shutdown();
                ServiceActionResponse {
                    action: "stop",
                    accepted: true,
                    effective: true,
                    message: "graceful shutdown initiated",
                }
            }
            ServiceAction::Freeze => {
                SERVICE_FROZEN.store(true, Ordering::SeqCst);
                warn!(
                    event = "service_control",
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
                    action = "freeze",
                    "service freeze flag set; note request admission is not yet gated by this flag"
                );
                ServiceActionResponse {
                    action: "freeze",
                    accepted: true,
                    effective: false,
                    message: "freeze flag recorded, but RustFS does not yet gate request admission on it (advisory only)",
                }
            }
            ServiceAction::Unfreeze => {
                SERVICE_FROZEN.store(false, Ordering::SeqCst);
                info!(
                    event = "service_control",
                    component = LOG_COMPONENT_ADMIN_API,
                    subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
                    action = "unfreeze",
                    "service freeze flag cleared"
                );
                ServiceActionResponse {
                    action: "unfreeze",
                    accepted: true,
                    effective: false,
                    message: "freeze flag cleared (advisory only)",
                }
            }
        };

        let data = serde_json::to_vec(&response).map_err(|e| {
            log_system_request_failed!("service_handle", "serialize_service_response_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "failed to serialize service response")
        })?;
        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        log_system_response_emitted!("service_handle");
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

pub struct UpdateHandler {}

#[derive(Serialize)]
struct ServerUpdateStatus {
    current_version: String,
    updated_version: String,
    /// Always false: RustFS ships no in-process binary self-update mechanism.
    update_applied: bool,
    message: &'static str,
}

#[async_trait::async_trait]
impl Operation for UpdateHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            log_system_request_rejected!("server_update", "missing_credentials");
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }
        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ServerUpdateAdminAction)]).await?;

        // MinIO's server-update downloads and swaps the binary in place. RustFS
        // intentionally does not implement in-process self-update: binaries are
        // managed by the packaging/orchestration layer (container image, systemd
        // unit, package manager). We honor the request/response contract and
        // report that no update was applied rather than faking success.
        let current = crate::version::get_version();
        let response = ServerUpdateStatus {
            current_version: current.clone(),
            updated_version: current,
            update_applied: false,
            message: "in-process self-update is not supported; manage the RustFS binary via your image/package/orchestrator",
        };
        info!(
            event = "server_update",
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_SYSTEM_ADMIN,
            "server update requested; self-update unsupported, returning MinIO-compatible no-op status"
        );

        let data = serde_json::to_vec(&response).map_err(|e| {
            log_system_request_failed!("server_update", "serialize_update_status_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "failed to serialize update status")
        })?;
        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        log_system_response_emitted!("server_update");
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

pub struct ServerInfoHandler {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct SystemAdminDiscovery {
    #[serde(rename = "runtimeCapabilities")]
    runtime_capabilities: String,
    #[serde(rename = "clusterSnapshot")]
    cluster_snapshot: String,
    #[serde(rename = "extensionsCatalog")]
    extensions_catalog: String,
}

#[derive(Serialize)]
struct ServerInfoResponse {
    info: InfoMessage,
    #[serde(skip_serializing_if = "Option::is_none")]
    inventory: Option<rustfs_madmin::ClusterInventory>,
    admin_discovery: SystemAdminDiscovery,
    /// Startup bitrot algorithm self-test outcome (rustfs/backlog#1873):
    /// `passed` (algorithms verified at boot), `failed` (a drifted hash
    /// implementation — the process is serving with degraded integrity
    /// checking unless `RUSTFS_BITROT_SELFTEST_STRICT` aborted it), or
    /// `unknown` (not yet run or disabled).
    #[serde(rename = "bitrotSelftest")]
    bitrot_selftest: &'static str,
}

#[derive(Serialize)]
struct StorageInfoResponse {
    info: StorageInfo,
    admin_discovery: SystemAdminDiscovery,
    backend: rustfs_madmin::ErasureBackend,
}

impl StorageInfoResponse {
    fn new(mut info: StorageInfo, admin_discovery: SystemAdminDiscovery) -> Self {
        let (online, offline, unknown) = get_online_offline_disks_stats(&info.disks);
        let backend_type = match info.backend.backend_type {
            rustfs_madmin::BackendByte::FS => rustfs_madmin::BackendType::FsType,
            rustfs_madmin::BackendByte::Erasure | rustfs_madmin::BackendByte::Unknown => rustfs_madmin::BackendType::ErasureType,
        };
        let backend = rustfs_madmin::ErasureBackend {
            backend_type,
            online_disks: online.sum(),
            offline_disks: offline.sum(),
            unknown_disks: unknown.sum(),
            standard_sc_parity: info.backend.standard_sc_parity,
            rr_sc_parity: info.backend.rr_sc_parity,
            total_sets: info.backend.total_sets.clone(),
            drives_per_set: info.backend.drives_per_set.clone(),
        };
        info.backend.online_disks = online;
        info.backend.offline_disks = offline;
        Self {
            info,
            admin_discovery,
            backend,
        }
    }
}

/// madmin clients (`mc admin info`, `mc admin replicate resync`) reach these
/// routes through the `/minio/admin` prefix and decode the body directly as
/// `InfoMessage`, so the RustFS envelope is only served on `/rustfs/admin`.
fn encode_server_info_response(path: &str, response: &ServerInfoResponse) -> serde_json::Result<Vec<u8>> {
    if is_compat_admin_request(path) {
        serde_json::to_vec(&response.info)
    } else {
        serde_json::to_vec(response)
    }
}

fn server_info_inventory_requested(uri: &http::Uri) -> bool {
    !is_compat_admin_request(uri.path())
        && uri.query().is_some_and(|query| {
            url::form_urlencoded::parse(query.as_bytes()).any(|(key, value)| key == "include" && value == "inventory")
        })
}

/// Same split as [`encode_server_info_response`]: madmin decodes `StorageInfo`
/// from the bare body, while `/rustfs/admin/v3/storageinfo` exposes the envelope
/// alongside a top-level `backend` summary for direct health probes.
fn encode_storage_info_response(path: &str, response: &StorageInfoResponse) -> serde_json::Result<Vec<u8>> {
    if is_compat_admin_request(path) {
        serde_json::to_vec(&response.info)
    } else {
        serde_json::to_vec(response)
    }
}

fn system_admin_discovery(usecase: &DefaultAdminUsecase) -> SystemAdminDiscovery {
    SystemAdminDiscovery {
        runtime_capabilities: usecase.runtime_capabilities_route().to_string(),
        cluster_snapshot: usecase.cluster_snapshot_route().to_string(),
        extensions_catalog: usecase.extensions_catalog_route().to_string(),
    }
}

pub(super) async fn detail_response(usecase: &DefaultAdminUsecase, storage: bool) -> S3Result<AdminResponse> {
    use super::cluster_v5::detail::{CAPABILITIES, EXTENSIONS, SNAPSHOT};
    use crate::admin::utils::owned_json_response;
    let admin_discovery = SystemAdminDiscovery {
        runtime_capabilities: CAPABILITIES.into(),
        cluster_snapshot: SNAPSHOT.into(),
        extensions_catalog: EXTENSIONS.into(),
    };
    if storage {
        let info = usecase
            .execute_query_storage_info()
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        return owned_json_response(StatusCode::OK, &StorageInfoResponse::new(info, admin_discovery));
    }
    let result = usecase
        .execute_query_server_info(QueryServerInfoRequest {
            include_pools: true,
            include_inventory: false,
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    owned_json_response(
        StatusCode::OK,
        &ServerInfoResponse {
            info: result.info,
            inventory: result.inventory,
            admin_discovery,
            bitrot_selftest: bitrot_selftest_status_str(),
        },
    )
}

fn bitrot_selftest_status_str() -> &'static str {
    match crate::bitrot_selftest::bitrot_selftest_passed() {
        Some(true) => "passed",
        Some(false) => "failed",
        None => "unknown",
    }
}

#[async_trait::async_trait]
impl Operation for ServerInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            log_system_request_rejected!("query_server_info", "missing_credentials");
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ServerInfoAdminAction)]).await?;

        let usecase = default_admin_usecase();
        let result = usecase
            .execute_query_server_info(QueryServerInfoRequest {
                include_pools: true,
                include_inventory: server_info_inventory_requested(req.uri()),
            })
            .await
            .map_err(S3Error::from)?;
        let response = ServerInfoResponse {
            info: result.info,
            inventory: result.inventory,
            admin_discovery: system_admin_discovery(&usecase),
            bitrot_selftest: bitrot_selftest_status_str(),
        };

        let data = encode_server_info_response(req.uri().path(), &response).map_err(|e| {
            log_system_request_failed!("query_server_info", "serialize_server_info_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "parse serverInfo failed")
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        log_system_response_emitted!("query_server_info");

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

pub struct InspectDataHandler {}

/// Upper bound on how many bytes a single inspect-data response streams, to keep
/// an operator-facing diagnostic from materializing an arbitrarily large object.
const INSPECT_DATA_MAX_BYTES: usize = 64 * 1024 * 1024;

fn inspect_data_target(uri: &http::Uri) -> Option<(String, String)> {
    let mut volume: Option<String> = None;
    let mut file: Option<String> = None;
    if let Some(query) = uri.query() {
        for (k, v) in url::form_urlencoded::parse(query.as_bytes()) {
            match k.as_ref() {
                // Accept MinIO's `volume`/`file` names and the friendlier
                // `bucket`/`object` aliases.
                "volume" | "bucket" => volume = Some(v.into_owned()),
                "file" | "object" | "prefix" => file = Some(v.into_owned()),
                _ => {}
            }
        }
    }
    match (volume, file) {
        (Some(v), Some(f)) if !v.is_empty() && !f.is_empty() => Some((v, f)),
        _ => None,
    }
}

/// The object layer exempts reserved system buckets (`.rustfs.sys`, `.minio.sys`)
/// from its own bucket-name check so internal subsystems can read IAM and config
/// objects. Any admin handler accepting a caller-chosen bucket must refuse them
/// before calling into the object store, matching v4 `inspect/archive`.
fn check_inspect_data_volume(bucket: &str) -> S3Result<()> {
    crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict(bucket)
        .map_err(|_| s3_error!(InvalidArgument, "invalid inspect-data volume"))
}

#[async_trait::async_trait]
impl Operation for InspectDataHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        use crate::admin::storage_api::contract::object::{ObjectIO as _, ObjectOperations as _};
        use crate::admin::storage_api::object::StorageObjectOptions;
        use crate::admin::storage_api::sse::authorize_sse_kms_object_read;
        use tokio::io::AsyncReadExt;

        if req.credentials().is_none() {
            log_system_request_rejected!("inspect_data", "missing_credentials");
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }

        // MinIO's inspect-data exports a signed archive of raw drive files for a
        // `volume`/`file` glob. RustFS erasure-codes and (optionally) encrypts
        // object data across drives, so there is no single on-disk file to hand
        // back; instead we return the reconstructed raw object bytes for the
        // requested `volume` (bucket) + `file` (object), which is the honest,
        // usable form of "inspect this object's data" against an EC store.
        let target = inspect_data_target(req.uri());
        let scope = match target.as_ref() {
            Some((bucket, object)) => AdminResourceScope::bucket_object(bucket, object),
            None => AdminResourceScope::bucket_object("", ""),
        };
        authorize_admin_envelope_with_context_and_scope(
            req.envelope(),
            vec![Action::AdminAction(AdminAction::InspectDataAction)],
            scope,
        )
        .await?;

        let Some((bucket, object)) = target else {
            return Err(s3_error!(
                InvalidRequest,
                "inspect-data requires `volume` (bucket) and `file` (object) query parameters"
            ));
        };
        check_inspect_data_volume(&bucket)?;
        // The object layer unwraps SSE-KMS data keys without a request identity,
        // so enforce per-key `kms:Decrypt` as the authenticated caller before
        // opening the reader (to avoid leaking key state) and again on the
        // reader actually opened before returning any bytes.
        let read_principal = resolve_admin_object_read_sse_kms_principal(req.envelope_mut()).await?;

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            log_system_request_failed!("inspect_data", "object_store_unavailable", "not initialized");
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "object store is not initialized"));
        };

        let info = store
            .get_object_info(&bucket, &object, &StorageObjectOptions::default())
            .await
            .map_err(|err| {
                log_system_request_failed!("inspect_data", "open_object_reader_failed", err);
                S3Error::with_message(S3ErrorCode::NoSuchKey, format!("failed to open object `{bucket}/{object}`: {err}"))
            })?;
        authorize_sse_kms_object_read(Some(&read_principal), &info.user_defined).await?;

        let mut reader = store
            .get_object_reader(&bucket, &object, None, HeaderMap::new(), &StorageObjectOptions::default())
            .await
            .map_err(|err| {
                log_system_request_failed!("inspect_data", "open_object_reader_failed", err);
                S3Error::with_message(S3ErrorCode::NoSuchKey, format!("failed to open object `{bucket}/{object}`: {err}"))
            })?;
        authorize_sse_kms_object_read(Some(&read_principal), &reader.object_info.user_defined).await?;

        // Read up to the cap + 1 so we can detect and reject over-large targets.
        let mut buf = Vec::new();
        let mut limited = (&mut reader).take((INSPECT_DATA_MAX_BYTES as u64) + 1);
        limited
            .read_to_end(&mut buf)
            .await
            .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to read object data: {e}")))?;
        if buf.len() > INSPECT_DATA_MAX_BYTES {
            return Err(s3_error!(
                InvalidRequest,
                "object exceeds the {INSPECT_DATA_MAX_BYTES}-byte inspect-data limit; fetch it via the S3 API instead"
            ));
        }

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
        if let Ok(disposition) = HeaderValue::from_str(&format!("attachment; filename=\"inspect-{bucket}-{object}.bin\"")) {
            header.insert(http::header::CONTENT_DISPOSITION, disposition);
        }
        log_system_response_emitted!("inspect_data");
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(buf), header))
    }
}

pub struct StorageInfoHandler {}

#[async_trait::async_trait]
impl Operation for StorageInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            log_system_request_rejected!("query_storage_info", "missing_credentials");
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::StorageInfoAdminAction)]).await?;

        let usecase = default_admin_usecase();
        let info = usecase.execute_query_storage_info().await.map_err(S3Error::from)?;
        let response = StorageInfoResponse::new(info, system_admin_discovery(&usecase));

        let data = encode_storage_info_response(req.uri().path(), &response).map_err(|e| {
            log_system_request_failed!("query_storage_info", "serialize_storage_info_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "failed to serialize storage info")
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        log_system_response_emitted!("query_storage_info");

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

pub struct DataUsageInfoHandler {}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeCapabilitiesSummary {
    pub observability: CapabilityStatus,
    pub userspace_profiling: CapabilityStatus,
    pub memory_sampling: CapabilityStatus,
    pub platform: CapabilityStatus,
    pub topology: CapabilityStatus,
    pub cluster_snapshot: CapabilityStatus,
    #[serde(default)]
    pub site_replication_info: CapabilityStatus,
    #[serde(default)]
    pub site_replication_edit: CapabilityStatus,
    #[serde(default)]
    pub site_replication_resync: CapabilityStatus,
    #[serde(default)]
    pub site_replication_repair: CapabilityStatus,
    #[serde(default)]
    pub manual_transition_jobs: CapabilityStatus,
}

/// One named admin capability advertised to management clients
/// (rustfs/backlog#1900). `name` is a cross-repo wire contract: the rc
/// client gates commands on these exact strings (see rustfs/cli
/// `IAM_POLICY_DETACH_CAPABILITY` etc.), so entries may be added but
/// existing names must never be renamed or removed.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AdvertisedAdminCapability {
    pub name: &'static str,
    pub status: CapabilityStatus,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct RuntimeCapabilitiesResponse {
    pub summary: RuntimeCapabilitiesSummary,
    /// Additive field: absent in responses from older servers, so clients
    /// must treat a missing list as "no dynamic advertisement" and fall
    /// back to their pinned per-version contract.
    pub advertised: Vec<AdvertisedAdminCapability>,
    pub replication: ReplicationCapabilities,
    pub manual_transition_jobs: ManualTransitionJobCapabilities,
    pub diagnostic_probes: DiagnosticProbeCapabilities,
    pub inspect_archive: super::inspect_archive::InspectArchiveCapability,
    pub storage_classes: StorageClassCapabilities,
    pub s3_express: S3ExpressCapabilities,
    pub site_replication_repair: SiteReplicationRepairCapabilities,
    pub cluster_snapshot_path: String,
    pub cluster_snapshot_summary: Option<CapabilityStatus>,
    pub observability: crate::admin::storage_api::cluster::ObservabilitySnapshot,
    pub workload_admission: WorkloadAdmissionRegistrySnapshot,
    pub topology: Option<TopologySnapshot>,
    pub topology_status: CapabilityStatus,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ReplicationFieldState {
    Supported,
    ReadOnlyHistorical,
    Unsupported,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct ReplicationFieldCapability {
    pub name: &'static str,
    pub state: ReplicationFieldState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplicationFeatureCapabilities {
    pub contract_version: u32,
    pub status: CapabilityStatus,
    pub fields: Vec<ReplicationFieldCapability>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReplicationCapabilities {
    pub contract_version: u32,
    pub bucket_replication: ReplicationFeatureCapabilities,
    pub remote_targets: ReplicationFeatureCapabilities,
    pub mixed_version_policy: &'static str,
}

impl ReplicationCapabilities {
    pub(super) fn current() -> Self {
        let remote_target_routes = [
            admin_route_capability(HttpMethod::Get, "/rustfs/admin/v3/list-remote-targets"),
            admin_route_capability(HttpMethod::Put, "/rustfs/admin/v3/set-remote-target"),
            admin_route_capability(HttpMethod::Delete, "/rustfs/admin/v3/remove-remote-target"),
        ];
        let remote_targets_supported = remote_target_routes
            .iter()
            .all(|status| status.state == CapabilityState::Supported);

        Self {
            contract_version: REPLICATION_CAPABILITY_CONTRACT_VERSION,
            bucket_replication: ReplicationFeatureCapabilities {
                contract_version: REPLICATION_CAPABILITY_CONTRACT_VERSION,
                status: CapabilityStatus::supported()
                    .with_reason("bucket replication validation and execution contracts are registered"),
                fields: REPLICATION_WRITABLE_FIELDS
                    .iter()
                    .copied()
                    .map(|name| ReplicationFieldCapability {
                        name,
                        state: ReplicationFieldState::Supported,
                    })
                    .chain(
                        REPLICATION_READ_ONLY_HISTORICAL_FIELDS
                            .iter()
                            .copied()
                            .map(|name| ReplicationFieldCapability {
                                name,
                                state: ReplicationFieldState::ReadOnlyHistorical,
                            }),
                    )
                    .collect(),
            },
            remote_targets: ReplicationFeatureCapabilities {
                contract_version: REMOTE_TARGET_CAPABILITY_CONTRACT_VERSION,
                status: if remote_targets_supported {
                    CapabilityStatus::supported().with_reason("remote target routes and field validation are registered")
                } else {
                    CapabilityStatus::unsupported().with_reason("one or more remote target routes are unavailable")
                },
                fields: REMOTE_TARGET_WRITABLE_FIELDS
                    .iter()
                    .copied()
                    .map(|name| ReplicationFieldCapability {
                        name,
                        state: ReplicationFieldState::Supported,
                    })
                    .chain(
                        REMOTE_TARGET_READ_ONLY_HISTORICAL_FIELDS
                            .iter()
                            .copied()
                            .map(|name| ReplicationFieldCapability {
                                name,
                                state: ReplicationFieldState::ReadOnlyHistorical,
                            }),
                    )
                    .chain(
                        REMOTE_TARGET_UNSUPPORTED_FIELDS
                            .iter()
                            .copied()
                            .map(|name| ReplicationFieldCapability {
                                name,
                                state: ReplicationFieldState::Unsupported,
                            }),
                    )
                    .collect(),
            },
            mixed_version_policy: "fail_closed_when_capability_unknown_or_unsupported",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ManualTransitionJobCapabilities {
    pub contract_version: u32,
    pub status: CapabilityStatus,
    pub modes: [&'static str; 2],
    pub run_route: &'static str,
    pub status_route: &'static str,
    pub cancel_route: &'static str,
    pub job_id_format: &'static str,
    pub admission_scope: &'static str,
    pub mixed_version_policy: &'static str,
}

impl ManualTransitionJobCapabilities {
    fn current() -> Self {
        let run = admin_route_capability(HttpMethod::Post, MANUAL_TRANSITION_RUN_ROUTE);
        let status = admin_route_capability(HttpMethod::Get, MANUAL_TRANSITION_JOB_ROUTE);
        let cancel = admin_route_capability(HttpMethod::Delete, MANUAL_TRANSITION_JOB_ROUTE);
        let supported = run.state == CapabilityState::Supported
            && status.state == CapabilityState::Supported
            && cancel.state == CapabilityState::Supported;
        Self {
            contract_version: 1,
            status: if supported {
                CapabilityStatus::supported().with_reason("durable manual transition job routes are registered")
            } else {
                CapabilityStatus::unsupported().with_reason("one or more durable manual transition job routes are unavailable")
            },
            modes: ["enqueue_only", "async"],
            run_route: MANUAL_TRANSITION_RUN_ROUTE,
            status_route: MANUAL_TRANSITION_JOB_ROUTE,
            cancel_route: MANUAL_TRANSITION_JOB_ROUTE,
            job_id_format: "uuid",
            admission_scope: "bucket",
            mixed_version_policy: "fail_closed_when_capability_unknown_or_unsupported",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct SiteReplicationRepairCapabilities {
    pub contract_version: u32,
    pub status: CapabilityStatus,
    pub modes: [&'static str; 2],
    pub execute_route: &'static str,
    pub status_route: &'static str,
    pub preflight_token_contract: &'static str,
    pub operation_id_format: &'static str,
    pub max_retained_successful_operations: usize,
    pub disabled_by_default: bool,
}

impl SiteReplicationRepairCapabilities {
    fn current() -> Self {
        let execute = admin_route_capability(HttpMethod::Put, SITE_REPLICATION_REPAIR_ROUTE);
        let status = admin_route_capability(HttpMethod::Get, SITE_REPLICATION_REPAIR_STATUS_ROUTE);
        let supported = execute.state == CapabilityState::Supported && status.state == CapabilityState::Supported;
        Self {
            contract_version: 1,
            status: if supported {
                CapabilityStatus::supported().with_reason("durable dry-run, execute, and status contracts are registered")
            } else {
                CapabilityStatus::unsupported().with_reason("one or more durable repair routes are unavailable")
            },
            modes: ["dry-run", "execute"],
            execute_route: SITE_REPLICATION_REPAIR_ROUTE,
            status_route: SITE_REPLICATION_REPAIR_STATUS_ROUTE,
            preflight_token_contract: "hmac-sha256-v1",
            operation_id_format: "uuid",
            max_retained_successful_operations: 32,
            disabled_by_default: false,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DiagnosticProbeCapabilities {
    pub contract_version: u32,
    pub health_info: DiagnosticProbeCapability,
    pub inspect_archive: DiagnosticProbeCapability,
    pub observed_drive_metrics: DiagnosticProbeCapability,
    pub client_devnull: DiagnosticProbeCapability,
    pub object_speedtest: DiagnosticProbeCapability,
    pub inter_node_netperf: DiagnosticProbeCapability,
    pub site_speedtest: DiagnosticProbeCapability,
    pub site_replication_netperf: DiagnosticProbeCapability,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct DiagnosticProbeCapability {
    pub status: CapabilityStatus,
    pub mode: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub route: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_duration_secs: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrency: Option<usize>,
}

impl DiagnosticProbeCapabilities {
    fn current(inspect_archive: &super::inspect_archive::InspectArchiveCapability) -> Self {
        let unsupported = |reason, route| DiagnosticProbeCapability {
            status: CapabilityStatus::unsupported().with_reason(reason),
            mode: "unsupported",
            route,
            max_bytes: None,
            max_duration_secs: None,
            max_concurrency: None,
        };

        Self {
            contract_version: 1,
            health_info: DiagnosticProbeCapability {
                status: CapabilityStatus::supported().with_reason("reports local host telemetry and observed storage state"),
                mode: "system_observation",
                route: Some(HEALTH_INFO_ROUTE),
                max_bytes: None,
                max_duration_secs: None,
                max_concurrency: None,
            },
            inspect_archive: DiagnosticProbeCapability {
                status: inspect_archive.state.clone(),
                mode: "encrypted_drive_metadata_archive",
                route: Some(inspect_archive.route),
                max_bytes: Some(inspect_archive.max_bytes as u64),
                max_duration_secs: Some(inspect_archive.max_duration_secs),
                max_concurrency: None,
            },
            observed_drive_metrics: DiagnosticProbeCapability {
                status: CapabilityStatus::supported()
                    .with_reason("reports observed StorageInfo throughput and latency, not an active benchmark"),
                mode: "observed_storage_metrics",
                route: Some("/rustfs/admin/v3/speedtest/drive"),
                max_bytes: None,
                max_duration_secs: None,
                max_concurrency: None,
            },
            client_devnull: DiagnosticProbeCapability {
                status: CapabilityStatus::supported().with_reason("actively drains a bounded client upload"),
                mode: "active_upload_drain",
                route: Some("/rustfs/admin/v3/speedtest/client/devnull"),
                max_bytes: Some(super::diagnostics::CLIENT_DEVNULL_MAX_BYTES),
                max_duration_secs: Some(super::diagnostics::CLIENT_DEVNULL_MAX_DURATION.as_secs()),
                max_concurrency: Some(super::diagnostics::CLIENT_DEVNULL_MAX_CONCURRENCY),
            },
            object_speedtest: unsupported(
                "object PUT/GET benchmark harness is not implemented",
                Some("/rustfs/admin/v3/speedtest/object"),
            ),
            inter_node_netperf: DiagnosticProbeCapability {
                status: CapabilityStatus::supported()
                    .with_reason("actively measures bounded authenticated traffic to every remote cluster peer"),
                mode: "active_inter_node_probe",
                route: Some("/rustfs/admin/v3/speedtest/net"),
                max_bytes: Some(super::diagnostics::NETWORK_PROBE_MAX_BYTES),
                max_duration_secs: Some(super::diagnostics::NETWORK_PROBE_MAX_DURATION.as_secs()),
                max_concurrency: Some(super::diagnostics::NETWORK_PROBE_MAX_CONCURRENCY),
            },
            site_speedtest: unsupported(
                "site traffic benchmark harness is not implemented",
                Some("/rustfs/admin/v3/speedtest/site"),
            ),
            site_replication_netperf: DiagnosticProbeCapability {
                status: CapabilityStatus::unsupported().with_reason("site-replication netperf does not perform peer traffic"),
                mode: "unsupported",
                route: Some("/rustfs/admin/v3/site-replication/netperf"),
                max_bytes: None,
                max_duration_secs: None,
                max_concurrency: None,
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StorageClassCapabilities {
    pub contract_version: u32,
    pub supported_write_classes: [&'static str; 2],
    pub unsupported_write_error: &'static str,
    pub legacy_label_behavior: &'static str,
}

impl StorageClassCapabilities {
    pub(super) fn current() -> Self {
        Self {
            contract_version: storage_class_contract::CAPABILITY_CONTRACT_VERSION,
            supported_write_classes: storage_class_contract::SUPPORTED_WRITE_CLASSES,
            unsupported_write_error: storage_class_contract::UNSUPPORTED_WRITE_ERROR,
            legacy_label_behavior: storage_class_contract::LEGACY_LABEL_BEHAVIOR,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct S3ExpressZonePoolCapability {
    pub zone_id: String,
    pub pool_uuids: Vec<String>,
    pub pool_indices: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct S3ExpressCapabilities {
    pub contract_version: u32,
    pub status: CapabilityStatus,
    pub account_id: String,
    pub directory_read_v1: bool,
    pub directory_write_v1: bool,
    pub available_zones: Vec<String>,
    pub zones: Vec<S3ExpressZonePoolCapability>,
}

impl S3ExpressCapabilities {
    fn current() -> Self {
        let (account_id, available_zones, zones) = if let Some(engine) = rustfs_s3express::global_express_engine() {
            let reg = engine.zones.read();
            let azs = reg.available_zones();
            let zlist = azs
                .iter()
                .map(|z| S3ExpressZonePoolCapability {
                    zone_id: z.clone(),
                    pool_uuids: reg.active_pools_in_zone(z).into_iter().map(|u| u.to_string()).collect(),
                    pool_indices: reg.active_pool_indices_in_zone(z),
                })
                .collect();
            (engine.account_id.clone(), azs, zlist)
        } else {
            let pool_count = crate::runtime_sources::current_object_store_handle()
                .map(|s| s.pools.len().max(1))
                .unwrap_or(1);
            let zones_env = std::env::var(rustfs_s3express::zones::ENV_RUSTFS_ZONES)
                .ok()
                .unwrap_or_default();
            let single_zone = std::env::var(rustfs_s3express::zones::ENV_RUSTFS_ZONE_ID)
                .ok()
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty());
            let parsed = if !zones_env.trim().is_empty() {
                rustfs_s3express::zones::ZoneTopologyRegistry::parse_zones_env(&zones_env, pool_count).unwrap_or_default()
            } else if let Some(z) = single_zone {
                rustfs_s3express::zones::ZoneTopologyRegistry::parse_zones_env(&z, pool_count).unwrap_or_default()
            } else {
                std::collections::BTreeMap::new()
            };
            let mut by_zone: std::collections::BTreeMap<String, Vec<usize>> = std::collections::BTreeMap::new();
            for (idx, z) in parsed {
                by_zone.entry(z).or_default().push(idx);
            }
            let azs: Vec<String> = by_zone.keys().cloned().collect();
            let zlist: Vec<S3ExpressZonePoolCapability> = by_zone
                .into_iter()
                .map(|(zone_id, pool_indices)| S3ExpressZonePoolCapability {
                    zone_id,
                    pool_uuids: Vec::new(),
                    pool_indices,
                })
                .collect();
            (crate::app::express_usecase::configured_account_id(), azs, zlist)
        };
        let enabled = !available_zones.is_empty();
        Self {
            contract_version: 1,
            status: if enabled {
                CapabilityStatus::supported().with_reason("S3 Express One Zone directory buckets enabled")
            } else {
                CapabilityStatus::unsupported()
                    .with_reason("S3 Express One Zone requires RUSTFS_ZONES or RUSTFS_ZONE_ID pool-to-AZ configuration")
            },
            account_id,
            directory_read_v1: enabled,
            directory_write_v1: enabled,
            available_zones,
            zones,
        }
    }
}

pub struct RuntimeCapabilitiesHandler {}

pub(crate) fn build_runtime_capabilities_response()
-> BoxFuture<'static, Result<RuntimeCapabilitiesResponse, crate::admin::storage_api::cluster::CapabilitySnapshotError>> {
    Box::pin(async move {
        let usecase = default_admin_usecase();
        let observability_provider = RustFsObservabilitySnapshotProvider;
        let observability = observability_provider.observability_snapshot().await?;
        let workload_admission = workload_admission_registry_snapshot();
        let cluster_snapshot_discovery = cluster_snapshot::build_cluster_snapshot_discovery_response().await;
        let local_drive_count = crate::storage::all_local_disk().await.len();

        let (topology, topology_status) = if let Some(endpoint_pools) = current_endpoints_handle() {
            let topology_provider = EndpointTopologySnapshotProvider::new(endpoint_pools);
            let topology = topology_provider.topology_snapshot().await?;
            (Some(topology), CapabilityStatus::supported())
        } else {
            (None, CapabilityStatus::unknown().with_reason(TOPOLOGY_SNAPSHOT_NOT_AVAILABLE))
        };
        let summary = build_runtime_capabilities_summary(
            &observability,
            topology.as_ref(),
            &topology_status,
            cluster_snapshot_discovery.summary.as_ref(),
        );

        let inspect_archive = super::inspect_archive::InspectArchiveCapability::current(local_drive_count);
        Ok(RuntimeCapabilitiesResponse {
            summary,
            advertised: advertised_admin_capabilities(),
            replication: ReplicationCapabilities::current(),
            manual_transition_jobs: ManualTransitionJobCapabilities::current(),
            diagnostic_probes: DiagnosticProbeCapabilities::current(&inspect_archive),
            inspect_archive,
            storage_classes: StorageClassCapabilities::current(),
            s3_express: S3ExpressCapabilities::current(),
            site_replication_repair: SiteReplicationRepairCapabilities::current(),
            cluster_snapshot_path: usecase.cluster_snapshot_route().to_string(),
            cluster_snapshot_summary: cluster_snapshot_discovery.summary,
            observability,
            workload_admission,
            topology,
            topology_status,
        })
    })
}

pub(super) fn build_runtime_capabilities_summary(
    observability: &crate::admin::storage_api::cluster::ObservabilitySnapshot,
    topology: Option<&TopologySnapshot>,
    topology_status: &CapabilityStatus,
    cluster_snapshot_summary: Option<&CapabilityStatus>,
) -> RuntimeCapabilitiesSummary {
    let userspace_profiling = summarize_named_capability_statuses(
        [
            ("cpu", &observability.userspace_profiling.cpu),
            ("memory", &observability.userspace_profiling.memory),
            ("continuous_cpu", &observability.userspace_profiling.continuous_cpu),
            ("periodic_cpu", &observability.userspace_profiling.periodic_cpu),
        ],
        "userspace profiling",
    );
    let memory_sampling = summarize_named_capability_statuses(
        [
            ("process", &observability.memory_sampling.process),
            ("system", &observability.memory_sampling.system),
            ("cgroup", &observability.memory_sampling.cgroup),
        ],
        "memory sampling",
    );
    let platform = summarize_named_capability_statuses(
        [
            ("allocator", &observability.platform.allocator),
            ("ebpf", &observability.platform.ebpf),
            ("numa", &observability.platform.numa),
        ],
        "platform support",
    );
    let observability_status = if [userspace_profiling.state, memory_sampling.state, platform.state]
        .into_iter()
        .any(|state| state == CapabilityState::Unknown)
    {
        CapabilityStatus::unknown().with_reason(OBSERVABILITY_SUMMARY_RESOLVED)
    } else {
        CapabilityStatus::supported().with_reason(OBSERVABILITY_SUMMARY_RESOLVED)
    };
    let topology_summary = topology.map_or_else(
        || topology_status.clone(),
        |topology| {
            summarize_named_capability_statuses(
                [
                    ("profiling", &topology.capabilities.profiling),
                    ("numa", &topology.capabilities.numa),
                    ("failure_domain_labels", &topology.capabilities.failure_domain_labels),
                    ("media_labels", &topology.capabilities.media_labels),
                ],
                "topology capability",
            )
            .with_reason(TOPOLOGY_SUMMARY_RESOLVED)
        },
    );

    RuntimeCapabilitiesSummary {
        observability: observability_status,
        userspace_profiling,
        memory_sampling,
        platform,
        topology: topology_summary,
        cluster_snapshot: cluster_snapshot_summary.cloned().unwrap_or_else(|| {
            CapabilityStatus::unknown().with_reason("cluster snapshot is not available before storage endpoint pools initialize")
        }),
        site_replication_info: admin_route_capability(HttpMethod::Get, SITE_REPLICATION_INFO_ROUTE),
        site_replication_edit: admin_route_capability(HttpMethod::Put, SITE_REPLICATION_EDIT_ROUTE),
        site_replication_resync: admin_route_capability(HttpMethod::Put, SITE_REPLICATION_RESYNC_ROUTE),
        site_replication_repair: SiteReplicationRepairCapabilities::current().status,
        manual_transition_jobs: ManualTransitionJobCapabilities::current().status,
    }
}

fn admin_route_capability(method: HttpMethod, path: &str) -> CapabilityStatus {
    admin_route_capability_from_inventory(method, path, ADMIN_ROUTE_POLICY_SPECS, DEFERRED_ADMIN_ROUTE_POLICIES)
}

fn advertised_admin_capabilities() -> Vec<AdvertisedAdminCapability> {
    [
        ("admin.iam.policy-attach", HttpMethod::Post, IAM_POLICY_ATTACH_ROUTE),
        ("admin.iam.policy-detach", HttpMethod::Post, IAM_POLICY_DETACH_ROUTE),
        ("admin.iam.policy-entities", HttpMethod::Get, IAM_POLICY_ENTITIES_ROUTE),
        ("admin.iam.access-keys-bulk", HttpMethod::Get, IAM_ACCESS_KEYS_BULK_ROUTE),
        ("admin.iam.access-keys-bulk.ldap", HttpMethod::Get, IAM_ACCESS_KEYS_BULK_LDAP_ROUTE),
        ("admin.iam.access-keys-bulk.openid", HttpMethod::Get, IAM_ACCESS_KEYS_BULK_OPENID_ROUTE),
        // Advertised so the console can hide the profile and 2FA surfaces
        // against an older server instead of probing and handling a 404, and so
        // `rc admin capabilities` reports them.
        ("admin.account.info", HttpMethod::Get, ACCOUNT_INFO_ROUTE),
        ("admin.account.password", HttpMethod::Post, ACCOUNT_PASSWORD_ROUTE),
        ("admin.account.mfa", HttpMethod::Get, ACCOUNT_MFA_ROUTE),
        ("admin.mfa.challenge", HttpMethod::Get, MFA_CHALLENGE_ROUTE),
        ("admin.user.mfa", HttpMethod::Get, USER_MFA_ROUTE),
        // `rc du` is gated on this name. Before it was advertised the client
        // inferred it from a `1.0.0-rc.` version prefix, which no longer
        // matches once the server reports `1.0.0` (backlog#2367 E-2).
        ("admin.data-usage", HttpMethod::Get, DATA_USAGE_INFO_ROUTE),
        ("admin.diagnostics.health-snapshot", HttpMethod::Get, HEALTH_INFO_ROUTE),
        (
            "admin.diagnostics.client-devnull",
            HttpMethod::Post,
            "/rustfs/admin/v3/speedtest/client/devnull",
        ),
    ]
    .into_iter()
    .map(|(name, method, route)| AdvertisedAdminCapability {
        name,
        status: admin_route_capability(method, route),
    })
    .chain(std::iter::once(AdvertisedAdminCapability {
        // `rc watch` streams `GET /{bucket}?events=`, a misc extension route
        // dispatched by `admin::router` rather than an admin policy route,
        // so its status is not an inventory lookup (same version-prefix
        // inference on the client as `admin.data-usage`).
        name: "listen_notification",
        status: CapabilityStatus::supported()
            .with_reason("bucket listen notification (?events=) is dispatched by the admin router"),
    }))
    .collect()
}

fn admin_route_capability_from_inventory(
    method: HttpMethod,
    path: &str,
    direct: &[AdminRouteSpec],
    deferred: &[DeferredAdminRoutePolicy],
) -> CapabilityStatus {
    if direct.iter().any(|spec| spec.method() == method && spec.path() == path) {
        return CapabilityStatus::supported().with_reason("public admin route is registered with an implemented handler");
    }

    if deferred
        .iter()
        .find(|policy| policy.method() == method && policy.path() == path)
        .is_some_and(|policy| policy.reason() != DeferredRoutePolicyReason::NotImplemented)
    {
        CapabilityStatus::supported().with_reason("public admin route is registered with contextual authorization")
    } else {
        CapabilityStatus::unsupported().with_reason("public admin route is absent or not implemented")
    }
}

pub(super) fn runtime_capabilities_gate_actions() -> Vec<Action> {
    vec![Action::AdminAction(AdminAction::ServerInfoAdminAction)]
}

fn summarize_named_capability_statuses<const N: usize>(
    statuses: [(&'static str, &CapabilityStatus); N],
    subject: &'static str,
) -> CapabilityStatus {
    let unknown = statuses
        .iter()
        .filter_map(|(name, status)| (status.state == CapabilityState::Unknown).then_some(*name))
        .collect::<Vec<_>>();
    if !unknown.is_empty() {
        return CapabilityStatus::unknown().with_reason(format!("{subject} unresolved fields: {}", unknown.join(", ")));
    }

    let supported_or_disabled = statuses
        .iter()
        .any(|(_, status)| matches!(status.state, CapabilityState::Supported | CapabilityState::Disabled));
    if supported_or_disabled {
        return CapabilityStatus::supported();
    }

    let unsupported = statuses.iter().map(|(name, _)| *name).collect::<Vec<_>>();
    CapabilityStatus::unsupported().with_reason(format!("{subject} unsupported fields: {}", unsupported.join(", ")))
}

#[async_trait::async_trait]
impl Operation for RuntimeCapabilitiesHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            log_system_request_rejected!("runtime_capabilities", "missing_credentials");
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }

        authorize_admin_envelope(req.envelope(), runtime_capabilities_gate_actions()).await?;

        let response = build_runtime_capabilities_response().await.map_err(|err| {
            log_system_request_failed!("runtime_capabilities", "build_runtime_capabilities_failed", err);
            S3Error::with_message(S3ErrorCode::InternalError, "failed to build runtime capabilities snapshot")
        })?;

        let data = serde_json::to_vec(&response).map_err(|e| {
            log_system_request_failed!("runtime_capabilities", "serialize_runtime_capabilities_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "failed to serialize runtime capabilities snapshot")
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        log_system_response_emitted!("runtime_capabilities");

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

/// Authorization gate for GET datausageinfo (and prefix usage): any-of the
/// dedicated admin action OR the bucket listing action. Pinned by a unit test
/// so the gate cannot silently narrow or widen (rustfs/backlog#1306).
pub(crate) fn data_usage_info_gate_actions() -> Vec<Action> {
    DATA_USAGE_INFO_ACTIONS.to_vec()
}

#[async_trait::async_trait]
impl Operation for DataUsageInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            log_system_request_rejected!("query_data_usage_info", "missing_credentials");
            return Err(s3_error!(InvalidRequest, "get cred failed"));
        }

        let data = if super::account_info::requests_usage_snapshot(req.uri()) {
            let visible = usage_snapshot_access(&req).await?;
            let store = object_store_from_envelope(req.envelope())
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Object store unavailable"))?;
            let buckets = store
                .list_bucket(&BucketOptions {
                    cached: true,
                    no_metadata: true,
                    ..Default::default()
                })
                .await
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "Usage snapshot unavailable"))?;
            let mut names = Vec::with_capacity(buckets.len());
            for bucket in buckets {
                if visible.allows(&req, &bucket.name).await {
                    names.push(bucket.name);
                }
            }
            let view = load_admin_usage_snapshot(store, &names)
                .await
                .map_err(|err| super::account_info::data_usage_load_error(err, "Usage snapshot unavailable"))?;
            serde_json::to_vec(&view)
        } else {
            authorize_admin_envelope(req.envelope(), data_usage_info_gate_actions()).await?;
            let info = default_admin_usecase()
                .execute_query_data_usage_info()
                .await
                .map_err(S3Error::from)?;
            serde_json::to_vec(&info)
        }
        .map_err(|e| {
            log_system_request_failed!("query_data_usage_info", "serialize_data_usage_info_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "parse DataUsageInfo failed")
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        log_system_response_emitted!("query_data_usage_info");

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

#[cfg(test)]
mod tests {
    use super::{
        DataUsageInfoHandler, InspectDataHandler, MANUAL_TRANSITION_JOB_ROUTE, MANUAL_TRANSITION_RUN_ROUTE,
        OBSERVABILITY_SUMMARY_RESOLVED, RuntimeCapabilitiesHandler, SITE_REPLICATION_EDIT_ROUTE, SITE_REPLICATION_INFO_ROUTE,
        SITE_REPLICATION_REPAIR_ROUTE, SITE_REPLICATION_REPAIR_STATUS_ROUTE, SITE_REPLICATION_RESYNC_ROUTE, ServerInfoHandler,
        ServerInfoResponse, ServiceHandle, StorageInfoHandler, TOPOLOGY_SNAPSHOT_NOT_AVAILABLE, TOPOLOGY_SUMMARY_RESOLVED,
        UpdateHandler, admin_route_capability_from_inventory, build_runtime_capabilities_response,
        build_runtime_capabilities_summary, check_inspect_data_volume, data_usage_info_gate_actions, inspect_data_target,
        runtime_capabilities_gate_actions, system_admin_discovery,
    };
    use crate::admin::operation::AdminRequest;
    use crate::admin::operation::Operation;
    use crate::admin::runtime_sources::DefaultAdminUsecase;
    use crate::admin::storage_api::cluster::{
        CapabilityState, CapabilityStatus, MemorySamplingState, ObservabilitySnapshot, PlatformSupport, TopologyCapabilities,
        TopologySnapshot, UserspaceProfilingCapability,
    };
    use http::{Extensions, HeaderMap, Uri};
    use hyper::Method;
    use matchit::Params;
    use rustfs_concurrency::WorkloadClass;
    use rustfs_madmin::{InfoMessage, StorageInfo};
    use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
    use rustfs_s3_types::Body;
    use rustfs_s3_types::S3ErrorCode;
    use rustfs_security_governance::HttpMethod;
    use serde_json::json;

    /// Authz regression pin (rustfs/backlog#1306): datausageinfo stays an
    /// any-of gate over exactly DataUsageInfoAdminAction OR ListBucketAction.
    /// The OR semantics of the multi-action loop are covered by the
    /// `evaluate_admin_actions` tests in `crate::admin::auth`.
    #[test]
    fn data_usage_info_gate_keeps_dual_action_or_semantics() {
        assert_eq!(
            data_usage_info_gate_actions(),
            vec![
                Action::AdminAction(AdminAction::DataUsageInfoAdminAction),
                Action::S3Action(S3Action::ListBucketAction),
            ]
        );
    }

    #[test]
    fn diagnostic_probes_inspect_archive_follows_the_computed_capability() {
        for (local_drive_count, expected) in [(0, CapabilityState::Disabled), (1, CapabilityState::Supported)] {
            let capability = super::super::inspect_archive::InspectArchiveCapability::current(local_drive_count);
            let probes = super::DiagnosticProbeCapabilities::current(&capability);
            assert_eq!(probes.inspect_archive.status, capability.state);
            assert_eq!(probes.inspect_archive.status.state, expected);
            assert_eq!(probes.inspect_archive.route, Some(capability.route));
            assert_eq!(probes.inspect_archive.max_bytes, Some(capability.max_bytes as u64));
            assert_eq!(probes.inspect_archive.max_duration_secs, Some(capability.max_duration_secs));
        }
    }

    #[test]
    fn advertised_health_snapshot_keeps_the_health_info_permission() {
        let route = super::ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .find(|spec| spec.method() == HttpMethod::Get && spec.path() == super::HEALTH_INFO_ROUTE)
            .expect("health snapshot must resolve to an authenticated GET route");
        let action = route
            .access()
            .admin_action()
            .expect("a public health probe cannot serve host telemetry");
        assert_eq!(action.as_str(), "HealthInfoAdminAction");
        let permission: &str = AdminAction::HealthInfoAdminAction.into();
        assert_eq!(permission, "admin:OBDInfo");
    }

    /// Wire-contract pin (rustfs/backlog#1900): the rc client keys its
    /// command gates on these exact capability names, and parses each
    /// entry as `{name, status: {state, reason?}}`. Renaming or dropping
    /// a name silently disables the corresponding rc command.
    #[tokio::test]
    async fn runtime_capabilities_response_advertises_named_capabilities() {
        let response = build_runtime_capabilities_response()
            .await
            .expect("runtime capabilities response should build");

        let expected_supported = [
            "admin.iam.policy-attach",
            "admin.iam.policy-detach",
            "admin.iam.policy-entities",
            "admin.iam.access-keys-bulk",
            "admin.iam.access-keys-bulk.ldap",
            "admin.iam.access-keys-bulk.openid",
            // rc pinned these two by version prefix until 1.0.0 (backlog#2367 E-2).
            "admin.data-usage",
            "listen_notification",
            "admin.diagnostics.health-snapshot",
            "admin.diagnostics.client-devnull",
        ];
        for name in expected_supported {
            let entry = response
                .advertised
                .iter()
                .find(|capability| capability.name == name)
                .unwrap_or_else(|| panic!("{name} must be advertised"));
            assert_eq!(entry.status.state, CapabilityState::Supported, "{name} must be supported");
        }

        let mut names: Vec<&str> = response.advertised.iter().map(|capability| capability.name).collect();
        let total = names.len();
        names.sort_unstable();
        names.dedup();
        assert_eq!(names.len(), total, "advertised capability names must be unique");

        let serialized = serde_json::to_value(&response).expect("response should serialize");
        let advertised = serialized["advertised"].as_array().expect("advertised must be an array");
        let detach = advertised
            .iter()
            .find(|entry| entry["name"] == "admin.iam.policy-detach")
            .expect("serialized detach entry must exist");
        assert_eq!(detach["status"]["state"], "supported");
    }

    #[tokio::test]
    async fn runtime_capabilities_response_reports_missing_topology_before_storage_init() {
        let response = build_runtime_capabilities_response()
            .await
            .expect("runtime capabilities response should build");

        assert_eq!(response.topology, None);
        assert_eq!(response.topology_status.state, CapabilityState::Unknown);
        assert_eq!(response.topology_status.reason.as_deref(), Some(TOPOLOGY_SNAPSHOT_NOT_AVAILABLE));
        assert_eq!(response.summary.topology.state, CapabilityState::Unknown);
        assert_eq!(response.summary.topology.reason.as_deref(), Some(TOPOLOGY_SNAPSHOT_NOT_AVAILABLE));
        assert_eq!(response.cluster_snapshot_path, "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(response.cluster_snapshot_summary, None);
        assert_eq!(response.summary.cluster_snapshot.state, CapabilityState::Unknown);
        assert_eq!(response.observability.platform.os.as_deref(), Some(std::env::consts::OS));
        assert_eq!(response.workload_admission.entries().len(), WorkloadClass::REQUIRED.len());
        assert_eq!(response.summary.site_replication_info.state, CapabilityState::Supported);
        assert_eq!(response.summary.site_replication_edit.state, CapabilityState::Supported);
        assert_eq!(response.summary.site_replication_resync.state, CapabilityState::Supported);
        assert_eq!(response.summary.site_replication_repair.state, CapabilityState::Supported);
        assert_eq!(response.summary.manual_transition_jobs.state, CapabilityState::Supported);
        assert_eq!(response.replication.contract_version, 1);
        assert_eq!(response.replication.bucket_replication.contract_version, 1);
        // v4: temporary-credential fields moved from historical-only to writable.
        assert_eq!(response.replication.remote_targets.contract_version, 4);
        assert_eq!(response.replication.bucket_replication.status.state, CapabilityState::Supported);
        assert_eq!(response.replication.remote_targets.status.state, CapabilityState::Supported);
        assert_eq!(
            response.replication.mixed_version_policy,
            "fail_closed_when_capability_unknown_or_unsupported"
        );
        assert!(
            response
                .replication
                .bucket_replication
                .fields
                .iter()
                .any(|field| field.name == "Rule.DeleteReplication.Status"
                    && field.state == super::ReplicationFieldState::Supported)
        );
        assert!(
            response
                .replication
                .bucket_replication
                .fields
                .iter()
                .any(|field| field.name == "Destination.EncryptionConfiguration"
                    && field.state == super::ReplicationFieldState::ReadOnlyHistorical)
        );
        assert!(
            response
                .replication
                .remote_targets
                .fields
                .iter()
                .any(|field| field.name == "disableProxy" && field.state == super::ReplicationFieldState::Supported)
        );
        assert!(
            response
                .replication
                .remote_targets
                .fields
                .iter()
                .any(|field| field.name == "edge" && field.state == super::ReplicationFieldState::Unsupported)
        );
        assert!(
            response
                .replication
                .remote_targets
                .fields
                .iter()
                .any(|field| field.name == "healthCheckDuration" && field.state == super::ReplicationFieldState::Supported)
        );
        for name in ["credentials.sessionToken", "credentials.expiration"] {
            assert!(
                response
                    .replication
                    .remote_targets
                    .fields
                    .iter()
                    .any(|field| field.name == name && field.state == super::ReplicationFieldState::Supported),
                "remote target field {name} must be advertised as writable"
            );
        }
        assert_eq!(response.manual_transition_jobs.contract_version, 1);
        assert_eq!(response.manual_transition_jobs.status.state, CapabilityState::Supported);
        assert_eq!(response.manual_transition_jobs.modes, ["enqueue_only", "async"]);
        assert_eq!(response.manual_transition_jobs.run_route, MANUAL_TRANSITION_RUN_ROUTE);
        assert_eq!(response.manual_transition_jobs.status_route, MANUAL_TRANSITION_JOB_ROUTE);
        assert_eq!(response.manual_transition_jobs.cancel_route, MANUAL_TRANSITION_JOB_ROUTE);
        assert_eq!(response.manual_transition_jobs.job_id_format, "uuid");
        assert_eq!(response.manual_transition_jobs.admission_scope, "bucket");
        assert_eq!(
            response.manual_transition_jobs.mixed_version_policy,
            "fail_closed_when_capability_unknown_or_unsupported"
        );
        assert_eq!(response.site_replication_repair.contract_version, 1);
        assert_eq!(response.site_replication_repair.status.state, CapabilityState::Supported);
        assert_eq!(response.site_replication_repair.modes, ["dry-run", "execute"]);
        assert_eq!(response.site_replication_repair.execute_route, SITE_REPLICATION_REPAIR_ROUTE);
        assert_eq!(response.site_replication_repair.status_route, SITE_REPLICATION_REPAIR_STATUS_ROUTE);
        assert_eq!(response.site_replication_repair.preflight_token_contract, "hmac-sha256-v1");
        assert_eq!(response.site_replication_repair.operation_id_format, "uuid");
        assert_eq!(response.site_replication_repair.max_retained_successful_operations, 32);
        assert!(!response.site_replication_repair.disabled_by_default);
        assert_eq!(response.diagnostic_probes.contract_version, 1);
        assert_eq!(response.diagnostic_probes.health_info.status.state, CapabilityState::Supported);
        assert_eq!(response.diagnostic_probes.observed_drive_metrics.mode, "observed_storage_metrics");
        assert_eq!(response.diagnostic_probes.client_devnull.status.state, CapabilityState::Supported);
        assert_eq!(
            response.diagnostic_probes.client_devnull.max_bytes,
            Some(super::super::diagnostics::CLIENT_DEVNULL_MAX_BYTES)
        );
        assert_eq!(
            response.diagnostic_probes.client_devnull.max_duration_secs,
            Some(super::super::diagnostics::CLIENT_DEVNULL_MAX_DURATION.as_secs())
        );
        assert_eq!(
            response.diagnostic_probes.client_devnull.max_concurrency,
            Some(super::super::diagnostics::CLIENT_DEVNULL_MAX_CONCURRENCY)
        );
        assert_eq!(
            response.diagnostic_probes.inspect_archive.status, response.inspect_archive.state,
            "the diagnostic probe state and reason must match the top-level inspect_archive capability"
        );
        assert_eq!(response.inspect_archive.state.state, CapabilityState::Disabled);
        assert_eq!(response.diagnostic_probes.inspect_archive.mode, "encrypted_drive_metadata_archive");
        assert_eq!(response.diagnostic_probes.inspect_archive.route, Some("/rustfs/admin/v4/inspect/archive"));
        assert_eq!(
            response.diagnostic_probes.inspect_archive.max_bytes,
            Some(super::super::inspect_archive::INSPECT_ARCHIVE_MAX_BYTES as u64)
        );
        assert_eq!(
            response.diagnostic_probes.inspect_archive.max_duration_secs,
            Some(super::super::inspect_archive::INSPECT_ARCHIVE_MAX_DURATION.as_secs())
        );
        assert_eq!(response.inspect_archive.route, "/rustfs/admin/v4/inspect/archive");
        assert_eq!(response.inspect_archive.encryption, "RSA-OAEP-SHA256+AES-256-GCM-CHUNKED");
        assert_eq!(
            response.inspect_archive.max_bytes,
            super::super::inspect_archive::INSPECT_ARCHIVE_MAX_BYTES
        );
        assert_eq!(response.diagnostic_probes.inter_node_netperf.status.state, CapabilityState::Supported);
        assert_eq!(response.diagnostic_probes.inter_node_netperf.mode, "active_inter_node_probe");
        assert_eq!(
            response.diagnostic_probes.inter_node_netperf.max_bytes,
            Some(super::super::diagnostics::NETWORK_PROBE_MAX_BYTES)
        );
        assert_eq!(
            response.diagnostic_probes.inter_node_netperf.max_duration_secs,
            Some(super::super::diagnostics::NETWORK_PROBE_MAX_DURATION.as_secs())
        );
        assert_eq!(
            response.diagnostic_probes.inter_node_netperf.max_concurrency,
            Some(super::super::diagnostics::NETWORK_PROBE_MAX_CONCURRENCY)
        );
        for probe in [
            &response.diagnostic_probes.object_speedtest,
            &response.diagnostic_probes.site_speedtest,
            &response.diagnostic_probes.site_replication_netperf,
        ] {
            assert_eq!(probe.status.state, CapabilityState::Unsupported);
            assert_eq!(probe.mode, "unsupported");
            assert!(probe.status.reason.is_some());
        }
        assert_eq!(response.storage_classes.contract_version, 1);
        assert_eq!(response.storage_classes.supported_write_classes, ["STANDARD", "REDUCED_REDUNDANCY"]);
        assert_eq!(response.storage_classes.unsupported_write_error, "InvalidStorageClass");
        assert_eq!(response.storage_classes.legacy_label_behavior, "normalized_to_effective_class");

        let value = serde_json::to_value(response).expect("runtime capability response should serialize");
        assert_eq!(value["summary"]["site_replication_info"]["state"], "supported");
        assert_eq!(value["summary"]["site_replication_edit"]["state"], "supported");
        assert_eq!(value["summary"]["site_replication_resync"]["state"], "supported");
        assert_eq!(value["summary"]["site_replication_repair"]["state"], "supported");
        assert_eq!(value["summary"]["manual_transition_jobs"]["state"], "supported");
        assert_eq!(value["replication"]["contract_version"], 1);
        assert_eq!(value["replication"]["bucket_replication"]["contract_version"], 1);
        assert_eq!(value["replication"]["remote_targets"]["contract_version"], 4);
        assert_eq!(value["replication"]["bucket_replication"]["status"]["state"], "supported");
        assert_eq!(value["replication"]["remote_targets"]["status"]["state"], "supported");
        assert_eq!(
            value["replication"]["mixed_version_policy"],
            "fail_closed_when_capability_unknown_or_unsupported"
        );
        assert!(
            value["replication"]["bucket_replication"]["fields"]
                .as_array()
                .expect("bucket replication fields should be an array")
                .iter()
                .any(|field| field["name"] == "Destination.EncryptionConfiguration" && field["state"] == "read_only_historical")
        );
        assert!(
            value["replication"]["remote_targets"]["fields"]
                .as_array()
                .expect("remote target fields should be an array")
                .iter()
                .any(|field| field["name"] == "disableProxy" && field["state"] == "supported")
        );
        assert!(
            value["replication"]["remote_targets"]["fields"]
                .as_array()
                .expect("remote target fields should be an array")
                .iter()
                .any(|field| field["name"] == "edge" && field["state"] == "unsupported")
        );
        assert!(
            value["replication"]["remote_targets"]["fields"]
                .as_array()
                .expect("remote target fields should be an array")
                .iter()
                .any(|field| field["name"] == "healthCheckDuration" && field["state"] == "supported")
        );
        for name in ["credentials.sessionToken", "credentials.expiration"] {
            assert!(
                value["replication"]["remote_targets"]["fields"]
                    .as_array()
                    .expect("remote target fields should be an array")
                    .iter()
                    .any(|field| field["name"] == name && field["state"] == "supported"),
                "serialized remote target field {name} must be writable"
            );
        }
        assert_eq!(value["manual_transition_jobs"]["contract_version"], 1);
        assert_eq!(value["manual_transition_jobs"]["status"]["state"], "supported");
        assert_eq!(value["manual_transition_jobs"]["modes"], json!(["enqueue_only", "async"]));
        assert_eq!(value["manual_transition_jobs"]["run_route"], MANUAL_TRANSITION_RUN_ROUTE);
        assert_eq!(value["manual_transition_jobs"]["status_route"], MANUAL_TRANSITION_JOB_ROUTE);
        assert_eq!(value["manual_transition_jobs"]["cancel_route"], MANUAL_TRANSITION_JOB_ROUTE);
        assert_eq!(value["manual_transition_jobs"]["job_id_format"], "uuid");
        assert_eq!(value["manual_transition_jobs"]["admission_scope"], "bucket");
        assert_eq!(
            value["manual_transition_jobs"]["mixed_version_policy"],
            "fail_closed_when_capability_unknown_or_unsupported"
        );
        assert_eq!(value["site_replication_repair"]["contract_version"], 1);
        assert_eq!(value["site_replication_repair"]["status"]["state"], "supported");
        assert_eq!(value["site_replication_repair"]["modes"], json!(["dry-run", "execute"]));
        assert_eq!(value["site_replication_repair"]["execute_route"], SITE_REPLICATION_REPAIR_ROUTE);
        assert_eq!(value["site_replication_repair"]["status_route"], SITE_REPLICATION_REPAIR_STATUS_ROUTE);
        assert_eq!(value["site_replication_repair"]["max_retained_successful_operations"], 32);
        assert_eq!(value["site_replication_repair"]["disabled_by_default"], false);
        assert_eq!(value["diagnostic_probes"]["client_devnull"]["status"]["state"], "supported");
        assert_eq!(
            value["diagnostic_probes"]["client_devnull"]["max_bytes"],
            super::super::diagnostics::CLIENT_DEVNULL_MAX_BYTES
        );
        assert_eq!(
            value["diagnostic_probes"]["client_devnull"]["max_concurrency"],
            super::super::diagnostics::CLIENT_DEVNULL_MAX_CONCURRENCY
        );
        assert_eq!(value["diagnostic_probes"]["site_replication_netperf"]["status"]["state"], "unsupported");
        assert_eq!(
            value["diagnostic_probes"]["inspect_archive"]["status"], value["inspect_archive"]["state"],
            "the serialized diagnostic probe status matches the top-level inspect_archive state and reason"
        );
        assert_eq!(value["diagnostic_probes"]["inspect_archive"]["status"]["state"], "disabled");
        assert_eq!(value["diagnostic_probes"]["inspect_archive"]["mode"], "encrypted_drive_metadata_archive");
        assert_eq!(value["diagnostic_probes"]["inspect_archive"]["route"], "/rustfs/admin/v4/inspect/archive");
        assert_eq!(
            value["diagnostic_probes"]["inspect_archive"]["max_bytes"],
            super::super::inspect_archive::INSPECT_ARCHIVE_MAX_BYTES as u64
        );
        assert_eq!(
            value["diagnostic_probes"]["inspect_archive"]["max_duration_secs"],
            super::super::inspect_archive::INSPECT_ARCHIVE_MAX_DURATION.as_secs()
        );
        assert_eq!(value["inspect_archive"]["route"], "/rustfs/admin/v4/inspect/archive");
        assert_eq!(value["inspect_archive"]["encryption"], "RSA-OAEP-SHA256+AES-256-GCM-CHUNKED");
        assert_eq!(
            value["inspect_archive"]["max_bytes"],
            super::super::inspect_archive::INSPECT_ARCHIVE_MAX_BYTES as u64
        );
        assert_eq!(value["storage_classes"]["contract_version"], 1);
        assert_eq!(
            value["storage_classes"]["supported_write_classes"],
            json!(["STANDARD", "REDUCED_REDUNDANCY"])
        );
        assert_eq!(value["storage_classes"]["unsupported_write_error"], "InvalidStorageClass");
        assert_eq!(value["storage_classes"]["legacy_label_behavior"], "normalized_to_effective_class");
    }

    #[test]
    fn site_replication_capabilities_follow_public_route_inventory() {
        for (method, path) in [
            (HttpMethod::Get, SITE_REPLICATION_INFO_ROUTE),
            (HttpMethod::Put, SITE_REPLICATION_EDIT_ROUTE),
            (HttpMethod::Put, SITE_REPLICATION_RESYNC_ROUTE),
            (HttpMethod::Put, SITE_REPLICATION_REPAIR_ROUTE),
            (HttpMethod::Get, SITE_REPLICATION_REPAIR_STATUS_ROUTE),
        ] {
            assert_eq!(
                admin_route_capability_from_inventory(
                    method,
                    path,
                    crate::admin::route_policy::ADMIN_ROUTE_POLICY_SPECS,
                    crate::admin::route_policy::DEFERRED_ADMIN_ROUTE_POLICIES,
                )
                .state,
                CapabilityState::Supported,
            );
        }
    }

    #[test]
    fn manual_transition_job_capabilities_follow_public_route_inventory() {
        for (method, path) in [
            (HttpMethod::Post, MANUAL_TRANSITION_RUN_ROUTE),
            (HttpMethod::Get, MANUAL_TRANSITION_JOB_ROUTE),
            (HttpMethod::Delete, MANUAL_TRANSITION_JOB_ROUTE),
        ] {
            assert_eq!(
                admin_route_capability_from_inventory(
                    method,
                    path,
                    crate::admin::route_policy::ADMIN_ROUTE_POLICY_SPECS,
                    crate::admin::route_policy::DEFERRED_ADMIN_ROUTE_POLICIES,
                )
                .state,
                CapabilityState::Supported,
            );
        }
    }

    #[test]
    fn implemented_service_and_inspection_routes_are_supported() {
        for (method, path) in [
            (HttpMethod::Post, "/rustfs/admin/v3/service"),
            (HttpMethod::Get, "/rustfs/admin/v3/inspect-data"),
            (HttpMethod::Post, "/rustfs/admin/v3/inspect-data"),
        ] {
            assert_eq!(super::admin_route_capability(method, path).state, CapabilityState::Supported);
        }
    }

    #[test]
    fn site_replication_capabilities_reject_absent_internal_only_and_not_implemented_routes() {
        use crate::admin::route_policy::{DeferredAdminRoutePolicy, DeferredRoutePolicyReason};

        let not_implemented = [DeferredAdminRoutePolicy::new(
            HttpMethod::Put,
            SITE_REPLICATION_EDIT_ROUTE,
            DeferredRoutePolicyReason::NotImplemented,
        )];
        assert_eq!(
            admin_route_capability_from_inventory(HttpMethod::Put, SITE_REPLICATION_EDIT_ROUTE, &[], &not_implemented).state,
            CapabilityState::Unsupported,
        );
        assert_eq!(
            admin_route_capability_from_inventory(HttpMethod::Put, SITE_REPLICATION_EDIT_ROUTE, &[], &[]).state,
            CapabilityState::Unsupported,
        );

        let internal_only = crate::admin::route_policy::ADMIN_ROUTE_POLICY_SPECS
            .iter()
            .copied()
            .filter(|spec| spec.path() == "/rustfs/admin/v3/site-replication/peer/edit-capabilities")
            .collect::<Vec<_>>();
        assert_eq!(
            admin_route_capability_from_inventory(HttpMethod::Put, SITE_REPLICATION_EDIT_ROUTE, &internal_only, &[]).state,
            CapabilityState::Unsupported,
        );
    }

    #[test]
    fn older_runtime_summary_defaults_site_replication_capabilities_to_unknown() {
        let summary: super::RuntimeCapabilitiesSummary = serde_json::from_value(json!({
            "observability": { "state": "supported" },
            "userspace_profiling": { "state": "supported" },
            "memory_sampling": { "state": "supported" },
            "platform": { "state": "supported" },
            "topology": { "state": "supported" },
            "cluster_snapshot": { "state": "supported" }
        }))
        .expect("older runtime summary should remain compatible");

        assert_eq!(summary.site_replication_info.state, CapabilityState::Unknown);
        assert_eq!(summary.site_replication_edit.state, CapabilityState::Unknown);
        assert_eq!(summary.site_replication_resync.state, CapabilityState::Unknown);
        assert_eq!(summary.site_replication_repair.state, CapabilityState::Unknown);
        assert_eq!(summary.manual_transition_jobs.state, CapabilityState::Unknown);
    }

    #[tokio::test]
    async fn runtime_capabilities_authentication_failure_is_not_reported_as_unsupported() {
        let request =
            crate::admin::operation::test_support::TestRequest::new(Method::GET, "/rustfs/admin/v4/runtime/capabilities")
                .headers(HeaderMap::new())
                .extensions(Extensions::new())
                .body(Body::empty())
                .build();

        let error = RuntimeCapabilitiesHandler {}
            .call(request, Params::new())
            .await
            .expect_err("runtime capabilities must reject unauthenticated requests before capability resolution");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
    }

    /// `ServerInfoHandler` must answer an authorized admin request with the
    /// per-pool erasure-set topology (rustfs/backlog#1839). That map is only
    /// filled when the server-info query is issued with pools included, so a
    /// handler that stopped asking for them would still return 200 with an
    /// empty `pools` object instead of failing.
    #[tokio::test]
    #[serial_test::serial]
    async fn server_info_response_carries_pool_topology() {
        use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
        use crate::admin::storage_api::runtime::bootstrap_ctx;
        use http_body_util::BodyExt as _;
        use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};
        use std::sync::Arc;

        const ROOT_ACCESS_KEY: &str = "SERVERINFOROOTACCESSKEY";
        const ROOT_SECRET_KEY: &str = "serverInfoRootSecret123";

        let _ = rustfs_credentials::init_global_action_credentials(
            Some(ROOT_ACCESS_KEY.to_string()),
            Some(ROOT_SECRET_KEY.to_string()),
        );

        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("admin_server_info_pools")
            .disk_count(1)
            .init_bucket_metadata(false)
            .build()
            .await;
        // Server startup owns this write in production; the test bootstrap
        // stops short of it, and without a topology the server-info query
        // returns before it ever looks at drives.
        bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        )));

        for (path, expect_inventory) in [
            ("/rustfs/admin/v3/info", false),
            ("/rustfs/admin/v3/info?include=inventory", true),
        ] {
            let request = crate::admin::operation::test_support::TestRequest::new(Method::GET, path)
                .headers(HeaderMap::new())
                .extensions(Extensions::new())
                .body(Body::empty())
                .credentials(ROOT_ACCESS_KEY, ROOT_SECRET_KEY, None)
                .build();

            let (status, _headers, body) = super::ServerInfoHandler {}
                .call(request, Params::new())
                .await
                .expect("root admin credentials must be served server info")
                .into_parts();
            assert_eq!(status, hyper::StatusCode::OK);

            let bytes = body.collect().await.expect("server info body should read").to_bytes();
            let payload: serde_json::Value = serde_json::from_slice(&bytes).expect("server info must be json");
            let pools = payload["info"]["pools"]
                .as_object()
                .expect("server info must carry a pools object");
            assert!(
                pools.contains_key("0"),
                "server info must report the erasure-set topology of pool 0, got {pools:?}"
            );
            assert_eq!(payload.get("inventory").is_some(), expect_inventory);
            if expect_inventory {
                assert!(payload["inventory"].as_object().unwrap().contains_key("current_buckets"));
            }
        }
    }

    /// Authorization denial for this exact action is pinned to AccessDenied by
    /// `crate::admin::auth::tests::non_admin_credential_is_denied`.
    #[test]
    fn runtime_capabilities_gate_requires_server_info_authorization() {
        assert_eq!(
            runtime_capabilities_gate_actions(),
            vec![Action::AdminAction(AdminAction::ServerInfoAdminAction)]
        );
    }

    /// The startup bitrot self-test outcome must surface in server info as one
    /// of three closed-set strings, never an internal enum or a null
    /// (rustfs/backlog#1873). This test pins the string mapping; whether the
    /// process-global cell holds Some(true)/Some(false)/None is owned by
    /// `crate::bitrot_selftest`'s own tests.
    #[test]
    fn bitrot_selftest_status_str_is_a_closed_set_of_operators_strings() {
        let rendered = super::bitrot_selftest_status_str();
        assert!(matches!(rendered, "passed" | "failed" | "unknown"));
        assert_eq!(super::bitrot_selftest_status_str(), rendered);
    }

    #[test]
    fn server_info_response_exposes_admin_discovery_paths() {
        let usecase = DefaultAdminUsecase::without_context();
        let response = ServerInfoResponse {
            inventory: None,
            info: InfoMessage {
                mode: None,
                domain: None,
                region: None,
                sqs_arn: None,
                deployment_id: None,
                buckets: None,
                objects: None,
                versions: None,
                delete_markers: None,
                usage: None,
                services: None,
                backend: None,
                servers: None,
                pools: None,
            },
            admin_discovery: system_admin_discovery(&usecase),
            bitrot_selftest: super::bitrot_selftest_status_str(),
        };

        let value = serde_json::to_value(response).expect("server info response should serialize");
        assert_eq!(value["admin_discovery"]["runtimeCapabilities"], "/rustfs/admin/v4/runtime/capabilities");
        assert_eq!(value["admin_discovery"]["clusterSnapshot"], "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(value["admin_discovery"]["extensionsCatalog"], "/rustfs/admin/v4/extensions/catalog");
    }

    #[test]
    fn storage_info_response_exposes_admin_discovery_paths() {
        let usecase = DefaultAdminUsecase::without_context();
        let response = super::StorageInfoResponse::new(StorageInfo::default(), system_admin_discovery(&usecase));

        let value = serde_json::to_value(response).expect("storage info response should serialize");
        assert_eq!(value["admin_discovery"]["runtimeCapabilities"], "/rustfs/admin/v4/runtime/capabilities");
        assert_eq!(value["admin_discovery"]["clusterSnapshot"], "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(value["admin_discovery"]["extensionsCatalog"], "/rustfs/admin/v4/extensions/catalog");
    }

    fn server_info_response_with_deployment_id(deployment_id: &str) -> ServerInfoResponse {
        ServerInfoResponse {
            inventory: None,
            info: InfoMessage {
                mode: Some("online".to_string()),
                domain: None,
                region: None,
                sqs_arn: None,
                deployment_id: Some(deployment_id.to_string()),
                buckets: None,
                objects: None,
                versions: None,
                delete_markers: None,
                usage: None,
                services: None,
                backend: None,
                servers: None,
                pools: None,
            },
            admin_discovery: system_admin_discovery(&DefaultAdminUsecase::without_context()),
            bitrot_selftest: "passed",
        }
    }

    /// madmin's `ServerInfo` decodes the body directly as `InfoMessage`; an
    /// envelope leaves `deploymentID` empty, which blanks `mc admin info` and
    /// makes `mc admin replicate resync` reject every alias as "not part of
    /// cluster replication".
    #[test]
    fn server_info_on_minio_prefix_is_a_bare_madmin_info_message() {
        let response = server_info_response_with_deployment_id("deployment-123");

        let body = super::encode_server_info_response("/minio/admin/v3/info", &response).expect("server info should encode");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("server info must be json");
        assert_eq!(value["deploymentID"], "deployment-123");
        assert_eq!(value["mode"], "online");
        for envelope_key in ["info", "admin_discovery", "bitrotSelftest"] {
            assert!(value.get(envelope_key).is_none(), "madmin body must not carry `{envelope_key}`: {value}");
        }

        let decoded: InfoMessage = serde_json::from_slice(&body).expect("body must decode as InfoMessage");
        assert_eq!(decoded.deployment_id.as_deref(), Some("deployment-123"));
    }

    /// rc and the console read `/rustfs/admin/v3/info` through the `info`
    /// envelope; rc's decoder requires the key.
    #[test]
    fn server_info_on_rustfs_prefix_keeps_the_envelope() {
        let response = server_info_response_with_deployment_id("deployment-123");

        let body = super::encode_server_info_response("/rustfs/admin/v3/info", &response).expect("server info should encode");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("server info must be json");
        assert_eq!(value["info"]["deploymentID"], "deployment-123");
        assert_eq!(value["admin_discovery"]["clusterSnapshot"], "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(value["bitrotSelftest"], "passed");
        assert!(value.get("deploymentID").is_none(), "envelope must not duplicate the message: {value}");
    }

    #[test]
    fn server_info_inventory_requires_native_opt_in_and_preserves_legacy_envelopes() {
        let native = "/rustfs/admin/v3/info";
        let compat = "/minio/admin/v3/info";
        for (path, expected) in [
            (native.to_owned(), false),
            (format!("{native}?include=other"), false),
            (format!("{native}?include=inventory"), true),
            (format!("{compat}?include=inventory"), false),
        ] {
            assert_eq!(super::server_info_inventory_requested(&path.parse().unwrap()), expected);
        }
        let mut response = server_info_response_with_deployment_id("inventory-test");
        let encode = |path, response: &ServerInfoResponse| -> serde_json::Value {
            serde_json::from_slice(&super::encode_server_info_response(path, response).unwrap()).unwrap()
        };
        assert!(encode(native, &response).get("inventory").is_none());
        response.inventory = Some(rustfs_madmin::ClusterInventory {
            current_buckets: Some(2),
            ..Default::default()
        });
        let value = encode(native, &response);
        assert_eq!(value["inventory"]["current_buckets"], 2);
        assert!(value["inventory"]["measured_objects"].is_null());
        assert!(encode(compat, &response).get("inventory").is_none());
    }

    #[test]
    fn storage_info_wire_shape_depends_on_admin_prefix() {
        let mut info = StorageInfo {
            disks: [
                ("online", "ok"),
                ("offline", rustfs_madmin::ITEM_OFFLINE),
                ("unreachable", rustfs_madmin::ITEM_UNKNOWN),
            ]
            .into_iter()
            .map(|(endpoint, state)| rustfs_madmin::Disk {
                endpoint: endpoint.to_string(),
                state: state.to_string(),
                ..Default::default()
            })
            .collect(),
            backend: rustfs_madmin::BackendInfo {
                backend_type: rustfs_madmin::BackendByte::Erasure,
                standard_sc_parity: Some(2),
                rr_sc_parity: Some(2),
                total_sets: vec![1],
                drives_per_set: vec![4],
                ..Default::default()
            },
            ..Default::default()
        };
        let discovery = || system_admin_discovery(&DefaultAdminUsecase::without_context());
        let response = super::StorageInfoResponse::new(info.clone(), discovery());

        let body =
            super::encode_storage_info_response("/minio/admin/v3/storageinfo", &response).expect("storage info should encode");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("storage info must be json");
        assert!(value["disks"].is_array(), "madmin body must be a bare StorageInfo: {value}");
        assert!(value.get("info").is_none() && value.get("admin_discovery").is_none());
        assert_eq!(value["backend"]["OfflineDisks"]["offline"], 1);
        assert_eq!(value["backend"]["OfflineDisks"]["unreachable"], 0);

        let body =
            super::encode_storage_info_response("/rustfs/admin/v3/storageinfo", &response).expect("storage info should encode");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("storage info must be json");
        assert!(value["info"]["disks"].is_array(), "RustFS body must keep the envelope: {value}");
        assert_eq!(value["admin_discovery"]["clusterSnapshot"], "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(value["backend"]["backendType"], "Erasure");
        assert_eq!(value["backend"]["onlineDisks"], 1);
        assert_eq!(value["backend"]["offlineDisks"], 1);
        assert_eq!(value["backend"]["unknownDisks"], 1);

        info.disks[1].state = info.disks[0].state.clone();
        let healed = super::StorageInfoResponse::new(info.clone(), discovery());
        let body = super::encode_storage_info_response("/rustfs/admin/v3/storageinfo", &healed)
            .expect("recovered storage info should encode");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("storage info must be json");
        assert_eq!(value["backend"]["onlineDisks"], 2);
        assert_eq!(value["backend"]["offlineDisks"], 0);
        assert_eq!(value["backend"]["unknownDisks"], 1);

        info.disks[2].state = info.disks[0].state.clone();
        let fully_recovered = super::StorageInfoResponse::new(info, discovery());
        let body = super::encode_storage_info_response("/rustfs/admin/v3/storageinfo", &fully_recovered)
            .expect("fully recovered storage info should encode");
        let value: serde_json::Value = serde_json::from_slice(&body).expect("storage info must be json");
        assert_eq!(value["backend"]["onlineDisks"], 3);
        assert_eq!(value["backend"]["offlineDisks"], 0);
        assert_eq!(value["backend"]["unknownDisks"], 0);
    }

    #[test]
    fn runtime_capabilities_summary_marks_observability_supported_when_groups_are_resolved() {
        let observability = ObservabilitySnapshot {
            runtime_telemetry: CapabilityStatus::supported(),
            userspace_profiling: UserspaceProfilingCapability {
                cpu: CapabilityStatus::supported(),
                memory: CapabilityStatus::unsupported().with_reason("platform"),
                continuous_cpu: CapabilityStatus::supported(),
                periodic_cpu: CapabilityStatus::disabled(),
            },
            memory_sampling: MemorySamplingState {
                process: CapabilityStatus::supported(),
                system: CapabilityStatus::supported(),
                cgroup: CapabilityStatus::unsupported().with_reason("platform"),
            },
            platform: PlatformSupport {
                target_triple: Some("x86_64-unknown-linux-gnu".to_owned()),
                os: Some("linux".to_owned()),
                arch: Some("x86_64".to_owned()),
                allocator: CapabilityStatus::supported(),
                ebpf: CapabilityStatus::unsupported().with_reason("platform"),
                numa: CapabilityStatus::unsupported().with_reason("platform"),
            },
        };
        let topology = TopologySnapshot {
            pools: Vec::new(),
            capabilities: TopologyCapabilities {
                profiling: CapabilityStatus::supported(),
                numa: CapabilityStatus::unsupported().with_reason("platform"),
                failure_domain_labels: CapabilityStatus::supported(),
                media_labels: CapabilityStatus::unsupported().with_reason("not reported"),
            },
        };

        let summary = build_runtime_capabilities_summary(
            &observability,
            Some(&topology),
            &CapabilityStatus::supported(),
            Some(&CapabilityStatus::supported().with_reason("cluster snapshot is available")),
        );

        assert_eq!(summary.observability.state, CapabilityState::Supported);
        assert_eq!(summary.observability.reason.as_deref(), Some(OBSERVABILITY_SUMMARY_RESOLVED));
        assert_eq!(summary.userspace_profiling.state, CapabilityState::Supported);
        assert_eq!(summary.memory_sampling.state, CapabilityState::Supported);
        assert_eq!(summary.platform.state, CapabilityState::Supported);
        assert_eq!(summary.topology.state, CapabilityState::Supported);
        assert_eq!(summary.topology.reason.as_deref(), Some(TOPOLOGY_SUMMARY_RESOLVED));
        assert_eq!(summary.cluster_snapshot.state, CapabilityState::Supported);
    }

    #[test]
    fn runtime_capabilities_summary_marks_unknown_groups_when_snapshot_is_not_fully_wired() {
        let observability = ObservabilitySnapshot {
            runtime_telemetry: CapabilityStatus::supported(),
            userspace_profiling: UserspaceProfilingCapability {
                cpu: CapabilityStatus::unknown().with_reason("not wired"),
                memory: CapabilityStatus::unsupported().with_reason("platform"),
                continuous_cpu: CapabilityStatus::supported(),
                periodic_cpu: CapabilityStatus::disabled(),
            },
            memory_sampling: MemorySamplingState {
                process: CapabilityStatus::supported(),
                system: CapabilityStatus::supported(),
                cgroup: CapabilityStatus::unknown().with_reason("not wired"),
            },
            platform: PlatformSupport {
                target_triple: Some("x86_64-unknown-linux-gnu".to_owned()),
                os: Some("linux".to_owned()),
                arch: Some("x86_64".to_owned()),
                allocator: CapabilityStatus::supported(),
                ebpf: CapabilityStatus::unknown().with_reason("not wired"),
                numa: CapabilityStatus::unknown().with_reason("not wired"),
            },
        };
        let topology = TopologySnapshot {
            pools: Vec::new(),
            capabilities: TopologyCapabilities {
                profiling: CapabilityStatus::supported(),
                numa: CapabilityStatus::unknown().with_reason("not wired"),
                failure_domain_labels: CapabilityStatus::unknown().with_reason("not reported"),
                media_labels: CapabilityStatus::unknown().with_reason("not reported"),
            },
        };

        let summary = build_runtime_capabilities_summary(
            &observability,
            Some(&topology),
            &CapabilityStatus::supported(),
            Some(&CapabilityStatus::unknown().with_reason("cluster snapshot unresolved")),
        );

        assert_eq!(summary.observability.state, CapabilityState::Unknown);
        assert_eq!(summary.userspace_profiling.state, CapabilityState::Unknown);
        assert_eq!(summary.memory_sampling.state, CapabilityState::Unknown);
        assert_eq!(summary.platform.state, CapabilityState::Unknown);
        assert_eq!(summary.topology.state, CapabilityState::Unknown);
        assert_eq!(summary.cluster_snapshot.state, CapabilityState::Unknown);
        assert!(
            summary
                .userspace_profiling
                .reason
                .as_deref()
                .unwrap_or_default()
                .contains("cpu")
        );
        assert!(
            summary
                .topology
                .reason
                .as_deref()
                .unwrap_or_default()
                .contains(TOPOLOGY_SUMMARY_RESOLVED)
        );
    }

    fn credential_less_request(method: Method, uri: &'static str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, Uri::from_static(uri))
            .headers(HeaderMap::new())
            .extensions(Extensions::new())
            .body(Body::empty())
            .build()
    }

    async fn assert_missing_credentials(operation: &dyn Operation, method: Method, uri: &'static str) {
        let err = operation
            .call(credential_less_request(method, uri), Params::new())
            .await
            .expect_err("a system admin request without credentials must fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("get cred failed"));
    }

    /// Every system handler pre-checks credentials before delegating to the
    /// shared admin gate, so the credential-less response stays byte-identical to
    /// what it was before the deduplication. `ServiceHandle` in particular must
    /// keep rejecting on missing credentials *before* it parses the requested
    /// service action (rustfs/backlog#1829).
    #[tokio::test]
    async fn system_handlers_keep_their_missing_credentials_response() {
        assert_missing_credentials(&ServiceHandle {}, Method::POST, "/rustfs/admin/v3/service?action=restart").await;
        assert_missing_credentials(&ServiceHandle {}, Method::POST, "/rustfs/admin/v3/service").await;
        assert_missing_credentials(&UpdateHandler {}, Method::POST, "/rustfs/admin/v3/update").await;
        assert_missing_credentials(&ServerInfoHandler {}, Method::GET, "/rustfs/admin/v3/info").await;
        assert_missing_credentials(&ServerInfoHandler {}, Method::GET, "/rustfs/admin/v3/info?include=inventory").await;
        assert_missing_credentials(&InspectDataHandler {}, Method::GET, "/rustfs/admin/v3/inspect-data").await;
        assert_missing_credentials(&StorageInfoHandler {}, Method::GET, "/rustfs/admin/v3/storageinfo").await;
        assert_missing_credentials(&RuntimeCapabilitiesHandler {}, Method::GET, "/rustfs/admin/v4/runtime/capabilities").await;
        assert_missing_credentials(&DataUsageInfoHandler {}, Method::GET, "/rustfs/admin/v3/datausageinfo").await;
    }

    #[test]
    fn inspect_data_refuses_reserved_and_invalid_volumes() {
        for volume in [
            ".rustfs.sys",
            ".minio.sys",
            ".rustfs.sys/buckets",
            ".rustfs.sys/config/iam/users/admin/identity.json",
            "../secret",
            "bucket/sub",
            "rustfs",
        ] {
            for query in [
                format!("/rustfs/admin/v3/inspect-data?volume={volume}&file=config/iam/users/admin/identity.json"),
                format!("/minio/admin/v3/inspect-data?bucket={volume}&object=config/iam/users/admin/identity.json"),
            ] {
                let uri: Uri = query.parse().expect("uri should parse");
                let (bucket, _object) = inspect_data_target(&uri).expect("target should parse");
                let err = check_inspect_data_volume(&bucket).expect_err("reserved or invalid volume must be refused");
                assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{volume}");
                assert_eq!(err.message(), Some("invalid inspect-data volume"), "{volume}");
            }
        }

        for volume in ["data", "my-bucket", "logs.2026"] {
            check_inspect_data_volume(volume).unwrap_or_else(|err| panic!("{volume} must stay readable: {err}"));
        }
    }

    #[test]
    #[serial_test::serial]
    fn inspect_data_handler_rejects_reserved_buckets_and_reads_ordinary_bucket() {
        crate::app::gating_test_env::run_large_stack_test("inspect-data-bucket-validation", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use crate::admin::storage_api::contract::object::ObjectIO as _;
            use crate::admin::storage_api::object::{StorageObjectOptions, StoragePutObjReader};
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            store
                .make_bucket("app-data", &MakeBucketOptions::default())
                .await
                .expect("create normal bucket");
            store
                .put_object(
                    "app-data",
                    "hello.txt",
                    &mut StoragePutObjReader::from_vec(b"hello inspect".to_vec()),
                    &StorageObjectOptions::default(),
                )
                .await
                .expect("write normal object");

            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let support_key = "inspect-support";
            let support_secret = "inspect-support-secret";
            iam.create_user(
                support_key,
                &AddOrUpdateUserReq {
                    secret_key: support_secret.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create support user");
            iam.set_policy(
                "inspect-only",
                Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"]}]}"#,
                )
                .expect("parse policy"),
            )
            .await
            .expect("store policy");
            iam.policy_db_set(support_key, UserType::Reg, false, "inspect-only")
                .await
                .expect("attach policy");

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "inspect-test-root".to_owned(),
                secret_key: "inspect-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            for (method, uri) in [
                (
                    Method::GET,
                    "/rustfs/admin/v3/inspect-data?volume=.rustfs.sys&file=config/iam/format.json",
                ),
                (
                    Method::POST,
                    "/minio/admin/v3/inspect-data?bucket=.minio.sys&object=config/iam/format.json",
                ),
                (
                    Method::GET,
                    "/rustfs/admin/v3/inspect-data?volume=.rustfs.sys/config&file=iam/format.json",
                ),
            ] {
                let req = TestRequest::new(method, uri)
                    .credentials(support_key, support_secret, None)
                    .build();
                let err = InspectDataHandler {}
                    .call(req, Params::new())
                    .await
                    .expect_err("reserved system bucket must be rejected");
                assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{uri}");
                assert_eq!(err.message(), Some("invalid inspect-data volume"), "{uri}");
            }

            let ok_req = TestRequest::new(Method::GET, "/rustfs/admin/v3/inspect-data?volume=app-data&file=hello.txt")
                .credentials(support_key, support_secret, None)
                .build();
            let resp = InspectDataHandler {}
                .call(ok_req, Params::new())
                .await
                .expect("ordinary bucket object should remain readable");
            let (status, _headers, mut body) = resp.into_parts();
            assert_eq!(status, http::StatusCode::OK);
            let bytes = body.store_all_limited(4096).await.expect("read body");
            assert_eq!(bytes.as_ref(), b"hello inspect");

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn inspect_data_handler_enforces_sse_kms_key_authorization() {
        crate::app::gating_test_env::run_large_stack_test("inspect-data-kms-authz", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use crate::admin::storage_api::contract::object::ObjectIO as _;
            use crate::admin::storage_api::object::{StorageObjectOptions, StoragePutObjReader};
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use rustfs_policy::policy::action::KmsAction;
            use rustfs_sse::TestAuthorizationHooks;
            use rustfs_sse::testing::{RecordingKmsKeyAuthorizer, sse_kms_object_metadata};
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            store
                .make_bucket("tenant", &MakeBucketOptions::default())
                .await
                .expect("create bucket");
            store
                .put_object(
                    "tenant",
                    "plain.txt",
                    &mut StoragePutObjReader::from_vec(b"plain bytes".to_vec()),
                    &StorageObjectOptions::default(),
                )
                .await
                .expect("write plain object");
            store
                .put_object(
                    "tenant",
                    "salaries.csv",
                    &mut StoragePutObjReader::from_vec(b"encrypted payload".to_vec()),
                    &StorageObjectOptions {
                        user_defined: sse_kms_object_metadata(),
                        ..Default::default()
                    },
                )
                .await
                .expect("write SSE-KMS object");

            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let inspector_key = "kms-inspector";
            let inspector_secret = "kms-inspector-secret";
            iam.create_user(
                inspector_key,
                &AddOrUpdateUserReq {
                    secret_key: inspector_secret.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create inspector user");
            iam.set_policy(
                "inspect-only",
                Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:InspectData"]}]}"#,
                )
                .expect("parse policy"),
            )
            .await
            .expect("store policy");
            iam.policy_db_set(inspector_key, UserType::Reg, false, "inspect-only")
                .await
                .expect("attach policy");

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "inspect-kms-root".to_owned(),
                secret_key: "inspect-kms-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            // Denied KMS key policy must refuse SSE-KMS reads with AccessDenied
            // before opening the reader.
            let deny_authorizer = RecordingKmsKeyAuthorizer::new(false);
            let denied_req = TestRequest::new(Method::GET, "/rustfs/admin/v3/inspect-data?volume=tenant&file=salaries.csv")
                .credentials(inspector_key, inspector_secret, None)
                .extension(TestAuthorizationHooks {
                    enforced: true,
                    authorizer: deny_authorizer.clone(),
                })
                .build();
            let err = InspectDataHandler {}
                .call(denied_req, Params::new())
                .await
                .expect_err("denied KMS key must block inspect-data");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            assert_eq!(deny_authorizer.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_string())]);

            // Unencrypted objects remain readable under KMS key-policy enforcement.
            let plain_authorizer = RecordingKmsKeyAuthorizer::new(false);
            let plain_req = TestRequest::new(Method::GET, "/rustfs/admin/v3/inspect-data?volume=tenant&file=plain.txt")
                .credentials(inspector_key, inspector_secret, None)
                .extension(TestAuthorizationHooks {
                    enforced: true,
                    authorizer: plain_authorizer.clone(),
                })
                .build();
            let resp = InspectDataHandler {}
                .call(plain_req, Params::new())
                .await
                .expect("unencrypted object should remain readable");
            let (status, _headers, mut body) = resp.into_parts();
            assert_eq!(status, http::StatusCode::OK);
            assert_eq!(body.store_all_limited(4096).await.expect("read body").as_ref(), b"plain bytes");
            assert!(plain_authorizer.calls().is_empty());

            // Allowed KMS key policy passes the authorization gate (and checks the key).
            let allow_authorizer = RecordingKmsKeyAuthorizer::new(true);
            let allowed_req = TestRequest::new(Method::GET, "/rustfs/admin/v3/inspect-data?volume=tenant&file=salaries.csv")
                .credentials(inspector_key, inspector_secret, None)
                .extension(TestAuthorizationHooks {
                    enforced: true,
                    authorizer: allow_authorizer.clone(),
                })
                .build();
            let allowed_res = InspectDataHandler {}.call(allowed_req, Params::new()).await;
            if let Err(err) = allowed_res {
                assert_ne!(
                    err.code(),
                    &S3ErrorCode::AccessDenied,
                    "allowed KMS key policy must not fail with AccessDenied"
                );
            }
            assert_eq!(allow_authorizer.calls(), vec![(KmsAction::DecryptAction, "finance-key".to_string())]);

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    fn source_block<'a>(production: &'a str, marker: &str) -> &'a str {
        let block = production
            .split_once(marker)
            .unwrap_or_else(|| panic!("{marker} should exist"))
            .1;
        let end = [
            "\npub struct ",
            "\nasync fn ",
            "\npub(crate) async fn ",
            "\npub fn ",
            "\npub(crate) fn ",
            "\nfn ",
            "\nmod ",
            "\n#[cfg(test)]",
        ]
        .into_iter()
        .filter_map(|boundary| block.find(boundary))
        .min()
        .unwrap_or(block.len());
        &block[..end]
    }

    /// Pins the gate wiring: each system handler authorizes through exactly one
    /// `authorize_admin_envelope` call carrying the same action vector it used
    /// before the deduplication. The two gate-action helpers must be passed
    /// through by name so the vectors pinned by the tests above keep governing
    /// the live gate (rustfs/backlog#1829).
    #[test]
    fn system_handlers_use_the_shared_admin_gate_with_their_actions() {
        let production = include_str!("system.rs")
            .split("\n#[cfg(test)]\nmod ")
            .next()
            .expect("production source must precede the test module");

        let service_tokens = [
            "AdminAction::ServiceRestartAdminAction",
            "AdminAction::ServiceStopAdminAction",
            "AdminAction::ServiceFreezeAdminAction",
        ];
        let update_tokens = ["AdminAction::ServerUpdateAdminAction"];
        let server_info_tokens = ["AdminAction::ServerInfoAdminAction"];
        let inspect_data_tokens = ["AdminAction::InspectDataAction"];
        let storage_info_tokens = ["AdminAction::StorageInfoAdminAction"];
        let runtime_capabilities_tokens = ["runtime_capabilities_gate_actions()"];
        let data_usage_info_tokens = ["data_usage_info_gate_actions()"];

        for (handler, gate_fn, inline_admin_actions, tokens) in [
            ("ServiceHandle", "authorize_admin_envelope(", 1usize, service_tokens.as_slice()),
            ("UpdateHandler", "authorize_admin_envelope(", 1, update_tokens.as_slice()),
            ("ServerInfoHandler", "authorize_admin_envelope(", 1, server_info_tokens.as_slice()),
            (
                "InspectDataHandler",
                "authorize_admin_envelope_with_context_and_scope(",
                1,
                inspect_data_tokens.as_slice(),
            ),
            ("StorageInfoHandler", "authorize_admin_envelope(", 1, storage_info_tokens.as_slice()),
            (
                "RuntimeCapabilitiesHandler",
                "authorize_admin_envelope(",
                0,
                runtime_capabilities_tokens.as_slice(),
            ),
            ("DataUsageInfoHandler", "authorize_admin_envelope(", 0, data_usage_info_tokens.as_slice()),
        ] {
            let block = source_block(production, &format!("impl Operation for {handler}"));
            assert_eq!(
                block.matches(gate_fn).count(),
                1,
                "{handler} must use exactly one shared gate ({gate_fn})"
            );
            assert_eq!(
                block.matches("Action::AdminAction(").count(),
                inline_admin_actions,
                "{handler} must preserve its exact inline action-vector length"
            );
            for token in tokens {
                assert!(block.contains(token), "{handler} must authorize with {token}");
            }
            assert!(
                !block.contains("let cred = authorize_admin_envelope"),
                "{handler} does not consume the authenticated credentials"
            );
        }

        let inspect_data = source_block(production, "impl Operation for InspectDataHandler");
        assert!(
            inspect_data.contains("AdminResourceScope::bucket_object(bucket, object)"),
            "InspectDataHandler must scope InspectDataAction to the requested bucket and object"
        );

        assert!(!production.contains("check_key_valid(get_session_token"));
        assert!(!production.contains("validate_admin_request("));

        let inspect_data = source_block(production, "impl Operation for InspectDataHandler");
        assert!(
            inspect_data.contains("authorize_sse_kms_object_read(Some(&read_principal), &info.user_defined).await?;"),
            "InspectDataHandler must authorize kms:Decrypt before opening the object reader"
        );
        assert!(
            inspect_data
                .contains("authorize_sse_kms_object_read(Some(&read_principal), &reader.object_info.user_defined).await?;"),
            "InspectDataHandler must authorize kms:Decrypt on the opened reader before returning bytes"
        );
    }

    #[test]
    #[serial_test::serial]
    fn inspect_data_handler_enforces_bucket_and_object_resource_scope() {
        crate::app::gating_test_env::run_large_stack_test("inspect-data-resource-scope", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use crate::admin::storage_api::contract::object::ObjectIO as _;
            use crate::admin::storage_api::object::{StorageObjectOptions, StoragePutObjReader};
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            for (bucket, key, payload) in [
                ("app-data", "public/ok.txt", b"public bytes".as_slice()),
                ("app-data", "private/secret.txt", b"private bytes".as_slice()),
                ("other-bucket", "public/ok.txt", b"other bytes".as_slice()),
            ] {
                let _ = store.make_bucket(bucket, &MakeBucketOptions::default()).await;
                store
                    .put_object(
                        bucket,
                        key,
                        &mut StoragePutObjReader::from_vec(payload.to_vec()),
                        &StorageObjectOptions::default(),
                    )
                    .await
                    .expect("seed test object");
            }

            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let user = "scoped-inspector";
            let secret = "inspector-secret-1234";
            iam.create_user(
                user,
                &AddOrUpdateUserReq {
                    secret_key: secret.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create inspector user");
            iam.set_policy(
                "inspect-public-only",
                Policy::parse_config(
                    br#"{
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": "Allow",
                            "Action": ["admin:InspectData"],
                            "Resource": ["arn:aws:s3:::app-data/public/*"]
                        }]
                    }"#,
                )
                .expect("parse policy"),
            )
            .await
            .expect("store policy");
            iam.policy_db_set(user, UserType::Reg, false, "inspect-public-only")
                .await
                .expect("attach policy");

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "inspect-scope-root".to_owned(),
                secret_key: "inspect-scope-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            // In-scope bucket + prefix succeeds.
            let ok_resp = InspectDataHandler {}
                .call(
                    TestRequest::new(Method::GET, "/rustfs/admin/v3/inspect-data?volume=app-data&file=public/ok.txt")
                        .credentials(user, secret, None)
                        .build(),
                    Params::new(),
                )
                .await
                .expect("in-scope object must be readable");
            let (status, _headers, mut body) = ok_resp.into_parts();
            assert_eq!(status, http::StatusCode::OK);
            assert_eq!(body.store_all_limited(4096).await.expect("read body").as_ref(), b"public bytes");

            // Out-of-scope prefix, out-of-scope bucket, reserved bucket, and missing query params are denied.
            for uri in [
                "/rustfs/admin/v3/inspect-data?volume=app-data&file=private/secret.txt",
                "/rustfs/admin/v3/inspect-data?volume=other-bucket&file=public/ok.txt",
                "/rustfs/admin/v3/inspect-data?volume=.rustfs.sys&file=config/iam/format.json",
                "/rustfs/admin/v3/inspect-data",
            ] {
                let err = InspectDataHandler {}
                    .call(TestRequest::new(Method::GET, uri).credentials(user, secret, None).build(), Params::new())
                    .await
                    .expect_err("out-of-scope inspect-data must be denied");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "{uri}");
            }

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    #[test]
    fn s3_express_capabilities_exposes_additive_account_id_with_contract_version_1() {
        assert_eq!(crate::app::express_usecase::resolve_configured_account_id(None), "123456789012");
        assert_eq!(crate::app::express_usecase::resolve_configured_account_id(Some("   ")), "123456789012");
        assert_eq!(
            crate::app::express_usecase::resolve_configured_account_id(Some(" 987654321098 ")),
            "987654321098"
        );
        let caps = super::S3ExpressCapabilities::current();
        assert_eq!(caps.contract_version, 1);
        assert!(!caps.account_id.trim().is_empty());
        let json = serde_json::to_value(&caps).expect("serialize S3ExpressCapabilities");
        assert_eq!(json["contract_version"], 1);
        assert_eq!(json["account_id"], caps.account_id);
    }
}
