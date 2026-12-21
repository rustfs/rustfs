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

use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use futures::{FutureExt as _, future::BoxFuture};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, StatusCode, Uri};
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::{
    MaskedAccessKey,
    http::{AMZ_REQUEST_ID, REQUEST_ID_HEADER},
};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

use crate::{
    admin::runtime_sources::{
        AdminPoolStatus, QueryPoolStatusRequest, current_endpoints_handle, current_notification_system, default_admin_usecase,
    },
    admin::{
        auth::authorize_admin_envelope,
        router::{AdminOperation, S3Router},
        storage_api::runtime::{EndpointServerPools, PeerRestClient},
    },
    error::ApiError,
    server::ADMIN_PREFIX,
};
use hyper::Method;

use std::collections::HashSet;

#[derive(Debug, Clone, serde::Serialize)]
struct PoolAdminDiscovery {
    #[serde(rename = "runtimeCapabilities")]
    runtime_capabilities: String,
    #[serde(rename = "clusterSnapshot")]
    cluster_snapshot: String,
    #[serde(rename = "extensionsCatalog")]
    extensions_catalog: String,
}

#[derive(Debug, Clone, serde::Serialize)]
struct PoolStatusResponse {
    pool: AdminPoolStatus,
    admin_discovery: PoolAdminDiscovery,
}

const LOG_COMPONENT_ADMIN_API: &str = "admin_api";
const LOG_SUBSYSTEM_POOL_ADMIN: &str = "pool_admin";
const EVENT_ADMIN_REQUEST_STATE: &str = "admin_request_state";
const EVENT_ADMIN_REQUEST_REJECTED: &str = "admin_request_rejected";
const EVENT_ADMIN_REQUEST_FAILED: &str = "admin_request_failed";
const EVENT_ADMIN_RESPONSE_EMITTED: &str = "admin_response_emitted";
const POOL_ACTIVATION_FLEET_PROOF_REQUIRED: &str = "pool activation requires a live fleet capability proof";

fn admin_request_id(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(REQUEST_ID_HEADER)
        .or_else(|| headers.get(AMZ_REQUEST_ID))
        .and_then(|value| value.to_str().ok())
}

fn admin_remote_addr(req: &AdminRequest) -> Option<String> {
    req.policy_source_addr().map(|addr| addr.to_string())
}

fn log_pool_request_rejected_with_context(operation: &str, reason: &str, request_id: &str, actor: &str, remote_addr: &str) {
    warn!(
        event = EVENT_ADMIN_REQUEST_REJECTED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
        operation,
        action = operation,
        result = "rejected",
        reason,
        request_id = %request_id,
        actor = %actor,
        remote_addr = %remote_addr,
        "admin request rejected"
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PoolAuditContext<'a> {
    request_id: &'a str,
    actor: &'a str,
    remote_addr: &'a str,
}

impl<'a> PoolAuditContext<'a> {
    fn new(request_id: &'a str, actor: &'a str, remote_addr: &'a str) -> Self {
        Self {
            request_id,
            actor,
            remote_addr,
        }
    }
}

fn log_pool_request_rejected_with_audit(operation: &str, reason: &str, audit: PoolAuditContext<'_>) {
    warn!(
        event = EVENT_ADMIN_REQUEST_REJECTED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
        operation,
        action = operation,
        result = "rejected",
        reason,
        request_id = %audit.request_id,
        actor = %audit.actor,
        remote_addr = %audit.remote_addr,
        "admin request rejected"
    );
}

fn log_pool_request_rejected_with_pool_audit(operation: &str, reason: &str, pool: &str, audit: PoolAuditContext<'_>) {
    warn!(
        event = EVENT_ADMIN_REQUEST_REJECTED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
        operation,
        action = operation,
        result = "rejected",
        reason,
        request_id = %audit.request_id,
        actor = %audit.actor,
        remote_addr = %audit.remote_addr,
        pool,
        "admin request rejected"
    );
}

fn log_pool_request_rejected_with_index_audit(
    operation: &str,
    reason: &str,
    idx: usize,
    pool_count: usize,
    audit: PoolAuditContext<'_>,
) {
    warn!(
        event = EVENT_ADMIN_REQUEST_REJECTED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
        operation,
        action = operation,
        result = "rejected",
        reason,
        request_id = %audit.request_id,
        actor = %audit.actor,
        remote_addr = %audit.remote_addr,
        pool_index = idx,
        pool_count,
        "admin request rejected"
    );
}

macro_rules! log_pool_request_rejected {
    ($operation:expr, $reason:expr) => {
        warn!(
            event = EVENT_ADMIN_REQUEST_REJECTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = $operation,
            action = $operation,
            result = "rejected",
            reason = $reason,
            "admin request rejected"
        );
    };
}

macro_rules! log_pool_request_failed {
    ($operation:expr, $reason:expr, $err:expr) => {
        error!(
            event = EVENT_ADMIN_REQUEST_FAILED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = $operation,
            action = $operation,
            result = "failed",
            reason = $reason,
            error = %$err,
            "admin request failed"
        );
    };
}

macro_rules! log_pool_response_emitted {
    ($operation:expr) => {
        info!(
            event = EVENT_ADMIN_REQUEST_STATE,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = $operation,
            action = $operation,
            result = "success",
            "admin response emitted"
        );
    };
}

fn endpoints_from_context() -> Option<crate::admin::storage_api::runtime::EndpointServerPools> {
    current_endpoints_handle()
}

fn validate_start_decommission_guards(decommission_running: bool, rebalance_running: bool) -> rustfs_s3_types::S3Result<()> {
    if decommission_running {
        return Err(s3_error!(InvalidRequest, "DecommissionAlreadyRunning"));
    }

    if rebalance_running {
        return Err(S3Error::with_message(
            S3ErrorCode::OperationAborted,
            "Decommission cannot be started, rebalance is already in progress".to_string(),
        ));
    }

    Ok(())
}

#[cfg(test)]
fn validate_pool_mutation_leader(
    endpoints: &EndpointServerPools,
    idx: usize,
    operation: &str,
    audit: PoolAuditContext<'_>,
) -> rustfs_s3_types::S3Result<()> {
    let endpoint = endpoints
        .as_ref()
        .get(idx)
        .and_then(|pool| pool.endpoints.as_ref().first())
        .ok_or_else(|| pool_admin_pool_index_error_with_audit(operation, idx, endpoints.as_ref().len(), audit))?;

    if !endpoint.is_local {
        log_pool_request_rejected_with_index_audit(
            operation_to_event(operation),
            "not_pool_leader",
            idx,
            endpoints.as_ref().len(),
            audit,
        );
        return Err(S3Error::with_message(
            S3ErrorCode::OperationAborted,
            format!("Failed to {operation}: pool {idx} must be handled by its first endpoint {endpoint}"),
        ));
    }

    Ok(())
}

fn decommission_peer_target(
    endpoints: &EndpointServerPools,
    idx: usize,
    operation: &str,
    audit: PoolAuditContext<'_>,
) -> rustfs_s3_types::S3Result<Option<PeerRestClient>> {
    let endpoint = endpoints
        .as_ref()
        .get(idx)
        .and_then(|pool| pool.endpoints.as_ref().first())
        .ok_or_else(|| pool_admin_pool_index_error_with_audit(operation, idx, endpoints.as_ref().len(), audit))?;

    if endpoint.is_local {
        return Ok(None);
    }

    let grid_host = endpoint.grid_host();
    let Some(notification_sys) = current_notification_system() else {
        log_pool_request_rejected_with_index_audit(
            operation_to_event(operation),
            "notification_sys_not_initialized",
            idx,
            endpoints.as_ref().len(),
            audit,
        );
        return Err(S3Error::with_message(
            S3ErrorCode::OperationAborted,
            format!("Failed to {operation}: target pool first endpoint is not reachable"),
        ));
    };

    let Some(client) = notification_sys.peer_client_for_grid_host(&grid_host) else {
        log_pool_request_rejected_with_index_audit(
            operation_to_event(operation),
            "target_peer_not_found",
            idx,
            endpoints.as_ref().len(),
            audit,
        );
        return Err(S3Error::with_message(
            S3ErrorCode::OperationAborted,
            format!("Failed to {operation}: target pool first endpoint is not reachable"),
        ));
    };

    Ok(Some(client))
}

fn contextualize_admin_pool_api_error(
    err: crate::error::ApiError,
    operation: &str,
    pool_context: impl std::fmt::Display,
) -> crate::error::ApiError {
    crate::error::ApiError {
        code: err.code,
        message: format!("admin {operation} failed for {pool_context}: {}", err.message),
        source: err.source,
    }
}

/// A lock timeout, such as a start giving up on a gate that in-flight data
/// movement holds, is transient contention: report it as retryable and name
/// the lock instead of folding it into a generic internal error.
fn is_lock_timeout(err: &crate::storage_api::error::StorageError) -> bool {
    matches!(err, crate::storage_api::error::StorageError::Lock(rustfs_lock::LockError::Timeout { .. }))
        || crate::storage_api::capacity::is_pool_activation_lock_timeout(err)
}

fn decommission_start_api_error(err: crate::storage_api::error::StorageError) -> ApiError {
    if crate::storage_api::capacity::is_pool_activation_fleet_proof_error(&err) {
        return ApiError {
            code: S3ErrorCode::InternalError,
            message: POOL_ACTIVATION_FLEET_PROOF_REQUIRED.to_string(),
            source: Some(Box::new(err)),
        };
    }
    // `SlowDown` is a peer refusing the start-time bucket heal while its
    // movement gate has a queued writer, or a peer-forwarded start that hit
    // transient lock/gate contention (`ControlPlaneErrorServiceUnavailable`).
    if is_lock_timeout(&err) || crate::storage_api::capacity::is_retryable_pool_activation_error(&err) {
        return ApiError {
            code: S3ErrorCode::ServiceUnavailable,
            message: err.to_string(),
            source: Some(Box::new(err)),
        };
    }
    // Keep the reason: a start rejected because another one is running
    // should say so, not just "Invalid Request".
    if matches!(err, crate::storage_api::error::StorageError::DecommissionAlreadyRunning) {
        return ApiError {
            code: S3ErrorCode::InvalidRequest,
            message: err.to_string(),
            source: Some(Box::new(err)),
        };
    }
    ApiError::from(err)
}

/// The leader-local pre-check refreshes rebalance metadata before the start.
/// A busy gate there is the same retryable 503 the start itself reports, and
/// a start already running is the same rejection; any other refresh failure
/// stays an internal error.
fn decommission_start_rebalance_refresh_error(err: crate::storage_api::error::StorageError, pools_indices: &[usize]) -> S3Error {
    if is_lock_timeout(&err) || matches!(err, crate::storage_api::error::StorageError::DecommissionAlreadyRunning) {
        S3Error::from(contextualize_admin_pool_api_error(
            decommission_start_api_error(err),
            "start decommission",
            format!("pools {pools_indices:?}"),
        ))
    } else {
        s3_error!(InternalError, "failed to refresh rebalance metadata before decommission start: {}", err)
    }
}

fn decommission_admin_not_initialized_error_with_audit(operation: &str, audit: PoolAuditContext<'_>) -> S3Error {
    error!(
        event = EVENT_ADMIN_REQUEST_FAILED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
        operation = operation_to_event(operation),
        action = operation_to_event(operation),
        result = "failed",
        reason = "object_layer_not_initialized",
        request_id = %audit.request_id,
        actor = %audit.actor,
        remote_addr = %audit.remote_addr,
        error = "object layer not initialized",
        "admin request failed"
    );
    S3Error::with_message(S3ErrorCode::InternalError, format!("Failed to {operation}: object layer not initialized"))
}

fn pool_admin_missing_credentials_error(operation: &str) -> S3Error {
    log_pool_request_rejected!(operation_to_event(operation), "missing_credentials");
    S3Error::with_message(S3ErrorCode::InvalidRequest, format!("Failed to {operation}: missing credentials"))
}

fn pool_admin_missing_credentials_error_with_request(operation: &str, request_id: &str, remote_addr: &str) -> S3Error {
    warn!(
        event = EVENT_ADMIN_REQUEST_REJECTED,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
        operation = operation_to_event(operation),
        action = operation_to_event(operation),
        result = "rejected",
        reason = "missing_credentials",
        request_id = %request_id,
        remote_addr = %remote_addr,
        "admin request rejected"
    );
    S3Error::with_message(S3ErrorCode::InvalidRequest, format!("Failed to {operation}: missing credentials"))
}

fn pool_admin_query_parse_error(operation: &str) -> S3Error {
    log_pool_request_rejected!(operation_to_event(operation), "invalid_query_parameters");
    S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Failed to {operation}: invalid query parameters"))
}

fn pool_admin_query_parse_error_with_audit(operation: &str, audit: PoolAuditContext<'_>) -> S3Error {
    log_pool_request_rejected_with_audit(operation_to_event(operation), "invalid_query_parameters", audit);
    S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Failed to {operation}: invalid query parameters"))
}

fn pool_admin_pool_parse_error_with_audit(operation: &str, pool: &str, audit: PoolAuditContext<'_>) -> S3Error {
    log_pool_request_rejected_with_pool_audit(operation_to_event(operation), "invalid_pool", pool, audit);
    S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Failed to {operation}: invalid pool `{pool}`"))
}

fn pool_admin_pool_not_found_error_with_audit(operation: &str, pool: &str, audit: PoolAuditContext<'_>) -> S3Error {
    log_pool_request_rejected_with_pool_audit(operation_to_event(operation), "pool_not_found", pool, audit);
    S3Error::with_message(
        S3ErrorCode::InvalidArgument,
        format!("Failed to {operation}: pool `{pool}` was not found"),
    )
}

fn pool_admin_pool_index_error_with_audit(
    operation: &str,
    idx: usize,
    pool_count: usize,
    audit: PoolAuditContext<'_>,
) -> S3Error {
    log_pool_request_rejected_with_index_audit(operation_to_event(operation), "pool_index_out_of_range", idx, pool_count, audit);
    S3Error::with_message(
        S3ErrorCode::InvalidArgument,
        format!("Failed to {operation}: pool index {idx} is out of range for {pool_count} pools"),
    )
}

fn operation_to_event(operation: &str) -> &'static str {
    match operation {
        "list pools" => "list_pools",
        "load pool status" => "query_pool_status",
        "load decommission status" => "query_decommission_status",
        "start decommission" => "start_decommission",
        "cancel decommission" => "cancel_decommission",
        "clear decommission" => "clear_decommission",
        "load pool maintenance status" => "query_pool_maintenance_status",
        "enter pool maintenance" => "enter_pool_maintenance",
        "exit pool maintenance" => "exit_pool_maintenance",
        "check pool config" => "check_pool_config",
        "preflight pool reload" => "preflight_pool_reload",
        "reload pools" => "reload_pools",
        _ => "pool_admin",
    }
}

fn parse_pool_idx_by_id(pool: &str, endpoint_count: usize) -> Option<usize> {
    let idx = pool.parse::<usize>().ok()?;
    (idx < endpoint_count).then_some(idx)
}

fn pool_admin_discovery() -> PoolAdminDiscovery {
    let usecase = default_admin_usecase();
    PoolAdminDiscovery {
        runtime_capabilities: usecase.runtime_capabilities_route().to_string(),
        cluster_snapshot: usecase.cluster_snapshot_route().to_string(),
        extensions_catalog: usecase.extensions_catalog_route().to_string(),
    }
}

fn has_duplicate_indices(indices: &[usize]) -> bool {
    let mut seen = HashSet::with_capacity(indices.len());
    for idx in indices {
        if !seen.insert(*idx) {
            return true;
        }
    }
    false
}

pub fn register_pool_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/list").as_str(),
        AdminOperation(&ListPools {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/status").as_str(),
        AdminOperation(&StatusPool {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/decommission/status").as_str(),
        AdminOperation(&StatusDecommission {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/decommission").as_str(),
        AdminOperation(&StartDecommission {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/cancel").as_str(),
        AdminOperation(&CancelDecommission {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/clear").as_str(),
        AdminOperation(&ClearDecommission {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/maintenance/status").as_str(),
        AdminOperation(&MaintenanceStatusPool {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/maintenance/enter").as_str(),
        AdminOperation(&EnterPoolMaintenance {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/maintenance/exit").as_str(),
        AdminOperation(&ExitPoolMaintenance {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/config/check").as_str(),
        AdminOperation(&CheckPoolConfig {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/preflight").as_str(),
        AdminOperation(&PreflightPoolReload {}),
    )?;

    r.insert(
        Method::POST,
        format!("{}{}", ADMIN_PREFIX, "/v3/pools/reload").as_str(),
        AdminOperation(&ReloadPools {}),
    )?;

    Ok(())
}

pub struct ListPools {}

#[async_trait::async_trait]
impl Operation for ListPools {
    // GET <endpoint>/<admin-API>/pools/list
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(pool_admin_missing_credentials_error("list pools"));
        }

        authorize_admin_envelope(
            req.envelope(),
            vec![
                Action::AdminAction(AdminAction::ServerInfoAdminAction),
                Action::AdminAction(AdminAction::DecommissionAdminAction),
            ],
        )
        .await?;

        let usecase = default_admin_usecase();
        let pool_items = usecase.execute_list_pools().await.map_err(S3Error::from)?;

        let data = serde_json::to_vec(&pool_items).map_err(|e| {
            log_pool_request_failed!("list_pools", "serialize_pools_list_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "serialize pools list failed")
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().unwrap());
        log_pool_response_emitted!("list_pools");

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

#[derive(Debug, Deserialize, Default)]
#[serde(default)]
pub struct StatusPoolQuery {
    pub pool: String,
    #[serde(rename = "by-id")]
    pub by_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum PoolQueryMode {
    Status,
    Mutation,
}

fn parse_status_pool_query(uri: &Uri) -> Result<StatusPoolQuery, ()> {
    parse_pool_query(uri, PoolQueryMode::Status)
}

fn parse_mutation_pool_query(uri: &Uri) -> Result<StatusPoolQuery, ()> {
    parse_pool_query(uri, PoolQueryMode::Mutation)
}

fn parse_pool_query(uri: &Uri, mode: PoolQueryMode) -> Result<StatusPoolQuery, ()> {
    let mut parsed = StatusPoolQuery::default();
    let mut seen = HashSet::with_capacity(2);
    let Some(query) = uri.query() else {
        return Ok(parsed);
    };

    for (key, value) in url::form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "pool" => {
                if !seen.insert("pool") {
                    return Err(());
                }
                parsed.pool = value.into_owned();
            }
            "by-id" => {
                if !seen.insert("by-id") {
                    return Err(());
                }
                match value.as_ref() {
                    "true" | "false" => parsed.by_id = value.into_owned(),
                    _ => return Err(()),
                }
            }
            _ if mode == PoolQueryMode::Status => {}
            _ => return Err(()),
        }
    }

    Ok(parsed)
}

pub struct StatusPool {}

#[async_trait::async_trait]
impl Operation for StatusPool {
    // GET <endpoint>/<admin-API>/pools/status?pool=http://server{1...4}/disk{1...4}
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(pool_admin_missing_credentials_error("load pool status"));
        }

        authorize_admin_envelope(
            req.envelope(),
            vec![
                Action::AdminAction(AdminAction::ServerInfoAdminAction),
                Action::AdminAction(AdminAction::DecommissionAdminAction),
            ],
        )
        .await?;

        let query = parse_status_pool_query(req.uri()).map_err(|_| pool_admin_query_parse_error("load pool status"))?;

        let usecase = default_admin_usecase();
        let pools_status = usecase
            .execute_query_pool_status(QueryPoolStatusRequest {
                pool: query.pool,
                by_id: query.by_id.as_str() == "true",
            })
            .await
            .map_err(S3Error::from)?;
        let response = PoolStatusResponse {
            pool: pools_status,
            admin_discovery: pool_admin_discovery(),
        };

        let data = serde_json::to_vec(&response).map_err(|e| {
            log_pool_request_failed!("query_pool_status", "serialize_pool_status_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "parse accountInfo failed")
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().unwrap());
        log_pool_response_emitted!("query_pool_status");

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

pub struct StatusDecommission {}

#[async_trait::async_trait]
impl Operation for StatusDecommission {
    // GET <endpoint>/<admin-API>/decommission/status[?pool=http://server{1...4}/disk{1...4}]
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(pool_admin_missing_credentials_error("load decommission status"));
        }

        authorize_admin_envelope(
            req.envelope(),
            vec![
                Action::AdminAction(AdminAction::ServerInfoAdminAction),
                Action::AdminAction(AdminAction::DecommissionAdminAction),
            ],
        )
        .await?;

        let query = parse_status_pool_query(req.uri()).map_err(|_| pool_admin_query_parse_error("load decommission status"))?;

        let usecase = default_admin_usecase();
        let data = if query.pool.is_empty() {
            let status = usecase.execute_list_decommission_status().await.map_err(S3Error::from)?;
            serde_json::to_vec(&status)
        } else {
            let status = usecase
                .execute_query_decommission_status(QueryPoolStatusRequest {
                    pool: query.pool,
                    by_id: query.by_id.as_str() == "true",
                })
                .await
                .map_err(S3Error::from)?;
            serde_json::to_vec(&status)
        }
        .map_err(|e| {
            log_pool_request_failed!("query_decommission_status", "serialize_decommission_status_failed", e);
            S3Error::with_message(S3ErrorCode::InternalError, "serialize decommission status failed")
        })?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        log_pool_response_emitted!("query_decommission_status");

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
    }
}

pub struct StartDecommission {}

#[async_trait::async_trait]
impl Operation for StartDecommission {
    // POST <endpoint>/<admin-API>/pools/decommission?pool=http://server{1...4}/disk{1...4}
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        info!(
            event = EVENT_ADMIN_REQUEST_STATE,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "start_decommission",
            action = "start_decommission",
            state = "requested",
            request_id = %request_id,
            remote_addr = %remote_addr,
            "admin pool request state"
        );

        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "start decommission",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;
        let audit = PoolAuditContext::new(&request_id, &actor, &remote_addr);

        let Some(endpoints) = endpoints_from_context() else {
            log_pool_request_rejected_with_context("start_decommission", "not_implemented", &request_id, &actor, &remote_addr);
            return Err(s3_error!(NotImplemented));
        };

        if endpoints.legacy() {
            log_pool_request_rejected_with_context(
                "start_decommission",
                "legacy_endpoints_not_supported",
                &request_id,
                &actor,
                &remote_addr,
            );
            return Err(s3_error!(NotImplemented));
        }

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(decommission_admin_not_initialized_error_with_audit("start decommission", audit));
        };

        if matches!(
            crate::pool_reload::active_maintenance_mode_reconciled(req.envelope().server_context()).await,
            Some(crate::storage_api::pool_reload::TopologyReloadMode::Expand)
        ) {
            log_pool_request_rejected_with_context(
                "start_decommission",
                "pool_expansion_maintenance_active",
                &request_id,
                &actor,
                &remote_addr,
            );
            return Err(S3Error::with_message(
                S3ErrorCode::OperationAborted,
                "Decommission cannot be started while pool expansion maintenance mode is active".to_string(),
            ));
        }

        let query = parse_mutation_pool_query(req.uri())
            .map_err(|_| pool_admin_query_parse_error_with_audit("start decommission", audit))?;
        let is_byid = query.by_id.as_str() == "true";

        let pools: Vec<&str> = query.pool.split(",").collect();
        let mut parsed_indices = Vec::with_capacity(pools.len());

        let ctx = CancellationToken::new();

        for pool in pools.iter() {
            let idx = {
                if is_byid {
                    parse_pool_idx_by_id(pool, endpoints.as_ref().len())
                        .ok_or_else(|| pool_admin_pool_parse_error_with_audit("start decommission", pool, audit))?
                } else {
                    let Some(idx) = endpoints.get_pool_idx(pool) else {
                        return Err(pool_admin_pool_parse_error_with_audit("start decommission", pool, audit));
                    };
                    idx
                }
            };

            if idx >= store.pools.len() {
                return Err(pool_admin_pool_index_error_with_audit(
                    "start decommission",
                    idx,
                    store.pools.len(),
                    audit,
                ));
            }

            parsed_indices.push(idx);
        }
        if has_duplicate_indices(&parsed_indices) {
            return Err(pool_admin_query_parse_error_with_audit("start decommission", audit));
        }
        let pools_indices = parsed_indices;

        if let Some(first_idx) = pools_indices.first().copied()
            && let Some(client) = decommission_peer_target(&endpoints, first_idx, "start decommission", audit)?
        {
            let pool_context = format!("pools {:?}", pools_indices);
            client
                .start_decommission(pools_indices.clone())
                .await
                .map_err(decommission_start_api_error)
                .map_err(|err| contextualize_admin_pool_api_error(err, "start decommission", &pool_context))?;
        } else {
            store
                .load_rebalance_meta_for_decommission_start()
                .await
                .map_err(|err| decommission_start_rebalance_refresh_error(err, &pools_indices))?;
            let decommission_running = store.is_decommission_running().await;
            let rebalance_running = store.is_rebalance_started().await;
            if decommission_running {
                log_pool_request_rejected_with_context(
                    "start_decommission",
                    "decommission_already_running",
                    &request_id,
                    &actor,
                    &remote_addr,
                );
            } else if rebalance_running {
                log_pool_request_rejected_with_context(
                    "start_decommission",
                    "rebalance_in_progress",
                    &request_id,
                    &actor,
                    &remote_addr,
                );
            }
            validate_start_decommission_guards(decommission_running, rebalance_running)?;

            if !pools_indices.is_empty() {
                let pool_context = format!("pools {:?}", pools_indices);
                store
                    .decommission(ctx.clone(), pools_indices.clone())
                    .await
                    .map_err(|err| {
                        error!(
                            event = EVENT_ADMIN_REQUEST_FAILED,
                            component = LOG_COMPONENT_ADMIN_API,
                            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
                            operation = "start_decommission",
                            action = "start_decommission",
                            result = "failed",
                            reason = "storage_decommission_failed",
                            request_id = %request_id,
                            actor = %actor,
                            remote_addr = %remote_addr,
                            pool_indices = ?pools_indices,
                            error = %err,
                            "admin request failed"
                        );
                        decommission_start_api_error(err)
                    })
                    .map_err(|err| contextualize_admin_pool_api_error(err, "start decommission", &pool_context))?;
            }
        }

        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "start_decommission",
            action = "start_decommission",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            pool_indices = ?pools_indices,
            "admin response emitted"
        );
        Ok(AdminResponse::new(StatusCode::OK, Body::default()))
    }
}

pub struct CancelDecommission {}

#[async_trait::async_trait]
impl Operation for CancelDecommission {
    // POST <endpoint>/<admin-API>/pools/cancel?pool=http://server{1...4}/disk{1...4}
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        info!(
            event = EVENT_ADMIN_REQUEST_STATE,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "cancel_decommission",
            action = "cancel_decommission",
            state = "requested",
            request_id = %request_id,
            remote_addr = %remote_addr,
            "admin pool request state"
        );

        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "cancel decommission",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;
        let audit = PoolAuditContext::new(&request_id, &actor, &remote_addr);

        let Some(endpoints) = endpoints_from_context() else {
            log_pool_request_rejected_with_context("cancel_decommission", "not_implemented", &request_id, &actor, &remote_addr);
            return Err(s3_error!(NotImplemented));
        };

        if endpoints.legacy() {
            log_pool_request_rejected_with_context(
                "cancel_decommission",
                "legacy_endpoints_not_supported",
                &request_id,
                &actor,
                &remote_addr,
            );
            return Err(s3_error!(NotImplemented));
        }

        let query = parse_mutation_pool_query(req.uri())
            .map_err(|_| pool_admin_query_parse_error_with_audit("cancel decommission", audit))?;

        let is_byid = query.by_id.as_str() == "true";

        let has_idx = {
            if is_byid {
                parse_pool_idx_by_id(&query.pool, endpoints.as_ref().len())
            } else {
                endpoints.get_pool_idx(&query.pool)
            }
        };

        let Some(idx) = has_idx else {
            return Err(pool_admin_pool_not_found_error_with_audit("cancel decommission", &query.pool, audit));
        };

        if let Some(client) = decommission_peer_target(&endpoints, idx, "cancel decommission", audit)? {
            client
                .decommission_cancel(idx)
                .await
                .map_err(ApiError::from)
                .map_err(|err| contextualize_admin_pool_api_error(err, "cancel decommission", format!("pool {idx}")))?;
        } else {
            let Some(store) = object_store_from_envelope(req.envelope()) else {
                return Err(decommission_admin_not_initialized_error_with_audit("cancel decommission", audit));
            };

            store
                .decommission_cancel(idx)
                .await
                .map_err(ApiError::from)
                .map_err(|err| contextualize_admin_pool_api_error(err, "cancel decommission", format!("pool {idx}")))?;
        }

        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "cancel_decommission",
            action = "cancel_decommission",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            pool_index = idx,
            "admin response emitted"
        );
        Ok(AdminResponse::new(StatusCode::OK, Body::default()))
    }
}

pub struct ClearDecommission {}

#[async_trait::async_trait]
impl Operation for ClearDecommission {
    // POST <endpoint>/<admin-API>/pools/clear?pool=http://server{1...4}/disk{1...4}
    // Clears failed/canceled decommission metadata only; already moved data is not rolled back.
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        info!(
            event = EVENT_ADMIN_REQUEST_STATE,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "clear_decommission",
            action = "clear_decommission",
            state = "requested",
            request_id = %request_id,
            remote_addr = %remote_addr,
            "admin pool request state"
        );

        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "clear decommission",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;
        let audit = PoolAuditContext::new(&request_id, &actor, &remote_addr);

        let Some(endpoints) = endpoints_from_context() else {
            log_pool_request_rejected_with_context("clear_decommission", "not_implemented", &request_id, &actor, &remote_addr);
            return Err(s3_error!(NotImplemented));
        };

        if endpoints.legacy() {
            log_pool_request_rejected_with_context(
                "clear_decommission",
                "legacy_endpoints_not_supported",
                &request_id,
                &actor,
                &remote_addr,
            );
            return Err(s3_error!(NotImplemented));
        }

        let query = parse_mutation_pool_query(req.uri())
            .map_err(|_| pool_admin_query_parse_error_with_audit("clear decommission", audit))?;

        let is_byid = query.by_id.as_str() == "true";

        let has_idx = {
            if is_byid {
                parse_pool_idx_by_id(&query.pool, endpoints.as_ref().len())
            } else {
                endpoints.get_pool_idx(&query.pool)
            }
        };

        let Some(idx) = has_idx else {
            return Err(pool_admin_pool_not_found_error_with_audit("clear decommission", &query.pool, audit));
        };

        if let Some(client) = decommission_peer_target(&endpoints, idx, "clear decommission", audit)? {
            client
                .clear_decommission(idx)
                .await
                .map_err(ApiError::from)
                .map_err(|err| contextualize_admin_pool_api_error(err, "clear decommission", format!("pool {idx}")))?;
        } else {
            let Some(store) = object_store_from_envelope(req.envelope()) else {
                return Err(decommission_admin_not_initialized_error_with_audit("clear decommission", audit));
            };

            store
                .clear_decommission(idx)
                .await
                .map_err(ApiError::from)
                .map_err(|err| contextualize_admin_pool_api_error(err, "clear decommission", format!("pool {idx}")))?;
        }

        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "clear_decommission",
            action = "clear_decommission",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            pool_index = idx,
            "admin response emitted"
        );
        Ok(AdminResponse::new(StatusCode::OK, Body::default()))
    }
}

fn map_pool_reload_error(
    event: &'static str,
    operation: &str,
    request_id: &str,
    actor: &str,
    remote_addr: &str,
    err: crate::pool_reload::PoolReloadError,
) -> S3Error {
    tracing::warn!(
        event = event,
        component = LOG_COMPONENT_ADMIN_API,
        subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
        operation = event,
        action = event,
        result = "failed",
        request_id = %request_id,
        actor = %actor,
        remote_addr = %remote_addr,
        error = %err,
        "admin pool reload operation failed"
    );
    match err {
        crate::pool_reload::PoolReloadError::NotInitialized(_) => {
            S3Error::with_message(S3ErrorCode::InternalError, format!("Failed to {operation}: service is not initialized"))
        }
        crate::pool_reload::PoolReloadError::InvalidArgument(msg) => {
            S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Failed to {operation}: {msg}"))
        }
        crate::pool_reload::PoolReloadError::Conflict(msg) => {
            S3Error::with_message(S3ErrorCode::OperationAborted, format!("Failed to {operation}: {msg}"))
        }
        crate::pool_reload::PoolReloadError::PreconditionFailed(msg) => {
            S3Error::with_message(S3ErrorCode::PreconditionFailed, format!("Failed to {operation}: {msg}"))
        }
        crate::pool_reload::PoolReloadError::Internal(_) => {
            S3Error::with_message(S3ErrorCode::InternalError, format!("Failed to {operation}: internal pool reload error"))
        }
    }
}

fn read_pool_json_body<'a>(req: &'a mut AdminRequest, operation: &'a str) -> BoxFuture<'a, S3Result<Vec<u8>>> {
    async move {
        let body = req
            .take_body()
            .store_all_limited(rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|err| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("Failed to {operation}: {err}")))?;
        Ok(body.to_vec())
    }
    .boxed()
}

fn parse_optional_json_body<'a, T>(req: &'a mut AdminRequest, operation: &'a str) -> BoxFuture<'a, S3Result<T>>
where
    T: serde::de::DeserializeOwned + Default + Send + 'static,
{
    async move {
        let body = read_pool_json_body(req, operation).await?;
        if body.is_empty() {
            return Ok(T::default());
        }
        serde_json::from_slice(&body).map_err(|err| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Failed to {operation}: invalid JSON body: {err}"))
        })
    }
    .boxed()
}

fn parse_required_json_body<'a, T>(req: &'a mut AdminRequest, operation: &'a str) -> BoxFuture<'a, S3Result<T>>
where
    T: serde::de::DeserializeOwned + Send + 'static,
{
    async move {
        let body = read_pool_json_body(req, operation).await?;
        if body.is_empty() {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                format!("Failed to {operation}: request body is required"),
            ));
        }
        serde_json::from_slice(&body).map_err(|err| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Failed to {operation}: invalid JSON body: {err}"))
        })
    }
    .boxed()
}

fn pool_reload_json_response<T: serde::Serialize>(payload: &T, event: &'static str, operation: &str) -> S3Result<AdminResponse> {
    let data = serde_json::to_vec(payload).map_err(|err| {
        log_pool_request_failed!(event, "serialize_response_failed", err);
        S3Error::with_message(S3ErrorCode::InternalError, format!("Failed to {operation}: serialize response failed"))
    })?;
    let mut header = HeaderMap::new();
    header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(data), header))
}

pub struct MaintenanceStatusPool {}

#[async_trait::async_trait]
impl Operation for MaintenanceStatusPool {
    // GET <endpoint>/<admin-API>/v3/pools/maintenance/status
    #[tracing::instrument(skip_all)]
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "load pool maintenance status",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(
            req.envelope(),
            vec![
                Action::AdminAction(AdminAction::ServerInfoAdminAction),
                Action::AdminAction(AdminAction::DecommissionAdminAction),
            ],
        )
        .await?;

        let status = crate::pool_reload::get_maintenance_status(req.envelope().server_context())
            .await
            .map_err(|err| {
                map_pool_reload_error(
                    "query_pool_maintenance_status",
                    "load pool maintenance status",
                    &request_id,
                    &actor,
                    &remote_addr,
                    err,
                )
            })?;

        let resp = pool_reload_json_response(&status, "query_pool_maintenance_status", "load pool maintenance status")?;
        log_pool_response_emitted!("query_pool_maintenance_status");
        Ok(resp)
    }
}

pub struct EnterPoolMaintenance {}

#[async_trait::async_trait]
impl Operation for EnterPoolMaintenance {
    // POST <endpoint>/<admin-API>/v3/pools/maintenance/enter
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "enter pool maintenance",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;

        let payload: crate::pool_reload::EnterMaintenanceRequest =
            parse_required_json_body(&mut req, "enter pool maintenance").await?;
        let status = crate::pool_reload::enter_maintenance(req.envelope().server_context(), payload, actor.clone())
            .await
            .map_err(|err| {
                map_pool_reload_error("enter_pool_maintenance", "enter pool maintenance", &request_id, &actor, &remote_addr, err)
            })?;

        let resp = pool_reload_json_response(&status, "enter_pool_maintenance", "enter pool maintenance")?;
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "enter_pool_maintenance",
            action = "enter_pool_maintenance",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            "admin response emitted"
        );
        Ok(resp)
    }
}

pub struct ExitPoolMaintenance {}

#[async_trait::async_trait]
impl Operation for ExitPoolMaintenance {
    // POST <endpoint>/<admin-API>/v3/pools/maintenance/exit
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "exit pool maintenance",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;

        let payload: crate::pool_reload::ExitMaintenanceRequest =
            parse_optional_json_body(&mut req, "exit pool maintenance").await?;
        let outcome = crate::pool_reload::exit_maintenance(req.envelope().server_context(), payload, actor.clone())
            .await
            .map_err(|err| {
                map_pool_reload_error("exit_pool_maintenance", "exit pool maintenance", &request_id, &actor, &remote_addr, err)
            })?;

        let resp = pool_reload_json_response(&outcome, "exit_pool_maintenance", "exit pool maintenance")?;
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "exit_pool_maintenance",
            action = "exit_pool_maintenance",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            reloaded = outcome.reloaded,
            aborted = outcome.aborted,
            "admin response emitted"
        );
        Ok(resp)
    }
}

pub struct CheckPoolConfig {}

#[async_trait::async_trait]
impl Operation for CheckPoolConfig {
    // POST <endpoint>/<admin-API>/v3/pools/config/check
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "check pool config",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;

        let payload: crate::pool_reload::PoolConfigCheckRequest = parse_optional_json_body(&mut req, "check pool config").await?;
        let report = crate::pool_reload::check_pool_config(req.envelope().server_context(), payload)
            .await
            .map_err(|err| {
                map_pool_reload_error("check_pool_config", "check pool config", &request_id, &actor, &remote_addr, err)
            })?;

        let resp = pool_reload_json_response(&report, "check_pool_config", "check pool config")?;
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "check_pool_config",
            action = "check_pool_config",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            "admin response emitted"
        );
        Ok(resp)
    }
}

pub struct PreflightPoolReload {}

#[async_trait::async_trait]
impl Operation for PreflightPoolReload {
    // POST <endpoint>/<admin-API>/v3/pools/preflight
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "preflight pool reload",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;

        let payload: crate::pool_reload::PoolPreflightRequest =
            parse_optional_json_body(&mut req, "preflight pool reload").await?;
        let report = crate::pool_reload::preflight_pool_reload(req.envelope().server_context(), payload)
            .await
            .map_err(|err| {
                map_pool_reload_error("preflight_pool_reload", "preflight pool reload", &request_id, &actor, &remote_addr, err)
            })?;

        let resp = pool_reload_json_response(&report, "preflight_pool_reload", "preflight pool reload")?;
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "preflight_pool_reload",
            action = "preflight_pool_reload",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            "admin response emitted"
        );
        Ok(resp)
    }
}

pub struct ReloadPools {}

#[async_trait::async_trait]
impl Operation for ReloadPools {
    // POST <endpoint>/<admin-API>/v3/pools/reload
    #[tracing::instrument(skip_all)]
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let request_id = admin_request_id(req.headers()).unwrap_or_default().to_string();
        let remote_addr = admin_remote_addr(&req).unwrap_or_default();
        let Some(input_cred) = req.credentials() else {
            return Err(pool_admin_missing_credentials_error_with_request(
                "reload pools",
                &request_id,
                &remote_addr,
            ));
        };
        let actor = MaskedAccessKey(input_cred.access_key()).to_string();

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DecommissionAdminAction)]).await?;

        let payload: crate::pool_reload::PoolReloadRequest = parse_optional_json_body(&mut req, "reload pools").await?;
        let outcome = crate::pool_reload::hot_reload_pools(req.envelope().server_context(), payload, actor.clone())
            .await
            .map_err(|err| map_pool_reload_error("reload_pools", "reload pools", &request_id, &actor, &remote_addr, err))?;

        let resp = pool_reload_json_response(&outcome, "reload_pools", "reload pools")?;
        info!(
            event = EVENT_ADMIN_RESPONSE_EMITTED,
            component = LOG_COMPONENT_ADMIN_API,
            subsystem = LOG_SUBSYSTEM_POOL_ADMIN,
            operation = "reload_pools",
            action = "reload_pools",
            result = "success",
            request_id = %request_id,
            actor = %actor,
            remote_addr = %remote_addr,
            reloaded = outcome.reloaded,
            "admin response emitted"
        );
        Ok(resp)
    }
}

#[cfg(test)]
mod pools_handler_tests {
    use super::{
        AdminPoolStatus, Body, CancelDecommission, CheckPoolConfig, ClearDecommission, EnterPoolMaintenance, ExitPoolMaintenance,
        HeaderMap, ListPools, MaintenanceStatusPool, Method, Operation, POOL_ACTIVATION_FLEET_PROOF_REQUIRED, Params,
        PoolAuditContext, PreflightPoolReload, ReloadPools, S3ErrorCode, StartDecommission, StatusDecommission, StatusPool, Uri,
        admin_remote_addr, contextualize_admin_pool_api_error, decommission_admin_not_initialized_error_with_audit,
        decommission_peer_target, decommission_start_api_error, decommission_start_rebalance_refresh_error,
        has_duplicate_indices, parse_mutation_pool_query, parse_pool_idx_by_id, parse_status_pool_query,
        pool_admin_missing_credentials_error, pool_admin_missing_credentials_error_with_request,
        pool_admin_pool_index_error_with_audit, pool_admin_pool_not_found_error_with_audit,
        pool_admin_pool_parse_error_with_audit, pool_admin_query_parse_error, pool_admin_query_parse_error_with_audit,
        validate_pool_mutation_leader, validate_start_decommission_guards,
    };
    use crate::admin::operation::AdminRequest;
    use crate::admin::storage_api::runtime::{Endpoint, EndpointServerPools, Endpoints, PoolEndpoints};

    fn credential_less_request(method: Method, uri: &'static str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, Uri::from_static(uri))
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::empty())
            .build()
    }

    async fn assert_missing_credentials(operation: &dyn Operation, method: Method, uri: &'static str, message: &str) {
        let err = operation
            .call(credential_less_request(method, uri), Params::new())
            .await
            .expect_err("a pool admin request without credentials must fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some(message));
    }

    fn test_pool_endpoints(is_local: bool) -> EndpointServerPools {
        let mut endpoint = Endpoint::try_from("http://127.0.0.1:9000/disk").expect("test endpoint should parse");
        endpoint.is_local = is_local;
        EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            cmd_line: "http://127.0.0.1:9000/disk".to_string(),
            endpoints: Endpoints::from(vec![endpoint]),
            platform: String::new(),
        }])
    }

    #[test]
    fn test_parse_pool_idx_by_id_rejects_non_numeric() {
        assert_eq!(parse_pool_idx_by_id("invalid", 4), None);
    }

    #[test]
    fn test_parse_pool_idx_by_id_rejects_out_of_range() {
        assert_eq!(parse_pool_idx_by_id("4", 4), None);
    }

    #[test]
    fn test_parse_status_pool_query_ignores_unknown_but_rejects_duplicate_and_invalid_bool() {
        let unknown = "/rustfs/admin/v3/pools/status?pool=0&force=true"
            .parse()
            .expect("uri should parse");
        let query = parse_status_pool_query(&unknown).expect("status query should ignore unknown keys");
        assert_eq!(query.pool, "0");

        let duplicate = "/rustfs/admin/v3/pools/status?pool=0&pool=1"
            .parse()
            .expect("uri should parse");
        assert!(parse_status_pool_query(&duplicate).is_err());

        let invalid_bool = "/rustfs/admin/v3/pools/status?by-id=yes".parse().expect("uri should parse");
        assert!(parse_status_pool_query(&invalid_bool).is_err());
    }

    #[test]
    fn test_parse_mutation_pool_query_rejects_unknown_duplicate_and_invalid_bool() {
        let unknown = "/rustfs/admin/v3/pools/decommission?pool=0&force=true"
            .parse()
            .expect("uri should parse");
        assert!(parse_mutation_pool_query(&unknown).is_err());

        let duplicate = "/rustfs/admin/v3/pools/decommission?pool=0&pool=1"
            .parse()
            .expect("uri should parse");
        assert!(parse_mutation_pool_query(&duplicate).is_err());

        let invalid_bool = "/rustfs/admin/v3/pools/decommission?by-id=yes"
            .parse()
            .expect("uri should parse");
        assert!(parse_mutation_pool_query(&invalid_bool).is_err());
    }

    #[test]
    fn test_parse_status_pool_query_accepts_expected_keys() {
        let uri = "/rustfs/admin/v3/pools/status?pool=pool-a&by-id=true"
            .parse()
            .expect("uri should parse");
        let query = parse_status_pool_query(&uri).expect("valid query should parse");

        assert_eq!(query.pool, "pool-a");
        assert_eq!(query.by_id, "true");
    }

    #[test]
    fn test_parse_pool_idx_by_id_rejects_empty_pool_count() {
        assert_eq!(parse_pool_idx_by_id("0", 0), None);
    }

    #[test]
    fn test_parse_pool_idx_by_id_accepts_valid_index() {
        assert_eq!(parse_pool_idx_by_id("2", 4), Some(2));
    }

    #[test]
    fn test_validate_start_decommission_guards_rejects_decommission_running() {
        let err = validate_start_decommission_guards(true, false).expect_err("decommission running should be rejected");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("DecommissionAlreadyRunning"));
    }

    #[test]
    fn test_validate_start_decommission_guards_rejects_rebalance_running() {
        let err = validate_start_decommission_guards(false, true).expect_err("rebalance running should be rejected");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::OperationAborted);
        assert_eq!(err.message(), Some("Decommission cannot be started, rebalance is already in progress"));
    }

    #[test]
    fn test_validate_start_decommission_guards_prefers_decommission_over_rebalance() {
        let err = validate_start_decommission_guards(true, true).expect_err("decommission should be checked before rebalance");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("DecommissionAlreadyRunning"));
    }

    #[test]
    fn test_validate_start_decommission_guards_allows_when_idle() {
        assert!(validate_start_decommission_guards(false, false).is_ok());
    }

    #[test]
    fn test_validate_pool_mutation_leader_allows_local_first_endpoint() {
        let endpoints = test_pool_endpoints(true);
        let audit = PoolAuditContext::new("request", "actor", "remote");

        assert!(validate_pool_mutation_leader(&endpoints, 0, "cancel decommission", audit).is_ok());
    }

    #[test]
    fn test_decommission_peer_target_returns_none_for_local_first_endpoint() {
        let endpoints = test_pool_endpoints(true);
        let audit = PoolAuditContext::new("request", "actor", "remote");

        let target = decommission_peer_target(&endpoints, 0, "start decommission", audit)
            .expect("local first endpoint should resolve without peer lookup");

        assert!(target.is_none());
    }

    #[test]
    fn test_validate_pool_mutation_leader_rejects_remote_first_endpoint() {
        let endpoints = test_pool_endpoints(false);
        let audit = PoolAuditContext::new("request", "actor", "remote");

        let err = validate_pool_mutation_leader(&endpoints, 0, "cancel decommission", audit)
            .expect_err("remote first endpoint should reject mutation");

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::OperationAborted);
        assert!(
            err.message()
                .expect("rejection should include message")
                .contains("must be handled by its first endpoint")
        );
    }

    #[test]
    fn test_contextualize_admin_pool_api_error_preserves_code_and_adds_pool_context() {
        let err = crate::error::ApiError {
            code: rustfs_s3_types::S3ErrorCode::InvalidRequest,
            message: "decommission already running".to_string(),
            source: None,
        };

        let err = contextualize_admin_pool_api_error(err, "start decommission", "pools [1, 3]");

        assert_eq!(err.code, rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(
            err.message,
            "admin start decommission failed for pools [1, 3]: decommission already running"
        );
    }

    #[test]
    fn test_decommission_start_api_error_preserves_fleet_proof_retry_marker() {
        let err = crate::storage_api::error::StorageError::other(POOL_ACTIVATION_FLEET_PROOF_REQUIRED);

        let err = decommission_start_api_error(err);

        assert_eq!(err.code, rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(err.message, POOL_ACTIVATION_FLEET_PROOF_REQUIRED);
        assert!(err.source.is_some());

        let unrelated = decommission_start_api_error(crate::storage_api::error::StorageError::other("disk read failed"));
        assert_eq!(unrelated.code, rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(unrelated.message, "We encountered an internal error, please try again.");
    }

    #[test]
    fn test_decommission_start_api_error_names_a_busy_gate_as_retryable() {
        let err = crate::storage_api::error::StorageError::Lock(rustfs_lock::LockError::timeout(
            "data movement gate (decommission activation)",
            std::time::Duration::from_secs(30),
        ));

        let err = decommission_start_api_error(err);

        assert_eq!(err.code, S3ErrorCode::ServiceUnavailable);
        assert!(err.message.contains("data movement gate (decommission activation)"), "{}", err.message);
        let err = rustfs_s3_types::S3Error::from(contextualize_admin_pool_api_error(err, "start decommission", "pools [0]"));
        assert_eq!(
            err.headers().and_then(|headers| headers.get(http::header::RETRY_AFTER)),
            Some(&http::HeaderValue::from_static("1")),
            "a busy gate is advertised as retryable"
        );
    }

    #[test]
    fn test_decommission_start_api_error_reports_a_refused_preflight_heal_as_retryable() {
        let err = decommission_start_api_error(crate::storage_api::error::StorageError::SlowDown);

        assert_eq!(err.code, S3ErrorCode::ServiceUnavailable);
        let err = rustfs_s3_types::S3Error::from(contextualize_admin_pool_api_error(err, "start decommission", "pools [0]"));
        assert_eq!(err.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
    }

    #[test]
    fn test_decommission_start_api_error_maps_forwarded_service_unavailable_as_retryable_503() {
        for err in [
            crate::storage_api::error::StorageError::SlowDown,
            crate::storage_api::error::StorageError::Timeout,
            crate::storage_api::error::StorageError::TooManyOpenFiles,
            crate::storage_api::error::StorageError::NamespaceLockQuorumUnavailable {
                mode: "write",
                bucket: ".rustfs.sys".to_string(),
                object: "pool.bin".to_string(),
                required: 3,
                achieved: 1,
            },
        ] {
            let api_err = decommission_start_api_error(err);
            assert_eq!(api_err.code, S3ErrorCode::ServiceUnavailable);
            let s3_err =
                rustfs_s3_types::S3Error::from(contextualize_admin_pool_api_error(api_err, "start decommission", "pools [1]"));
            assert_eq!(s3_err.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
            assert_eq!(s3_err.code(), &S3ErrorCode::ServiceUnavailable);
            assert!(
                s3_err
                    .message()
                    .is_some_and(|message| message.starts_with("admin start decommission failed for pools [1]:")),
                "{:?}",
                s3_err.message()
            );
        }
    }

    #[test]
    fn test_decommission_start_rebalance_refresh_error_keeps_busy_gates_retryable() {
        let busy = decommission_start_rebalance_refresh_error(
            crate::storage_api::error::StorageError::Lock(rustfs_lock::LockError::timeout(
                "data movement gate (rebalance metadata refresh)",
                std::time::Duration::from_secs(20),
            )),
            &[0, 1],
        );
        assert_eq!(busy.code(), &S3ErrorCode::ServiceUnavailable);
        assert!(
            busy.message()
                .is_some_and(|message| message.contains("pools [0, 1]") && message.contains("rebalance metadata refresh")),
            "{:?}",
            busy.message()
        );
        assert_eq!(
            busy.headers().and_then(|headers| headers.get(http::header::RETRY_AFTER)),
            Some(&http::HeaderValue::from_static("1")),
            "a busy gate is advertised as retryable"
        );

        let running =
            decommission_start_rebalance_refresh_error(crate::storage_api::error::StorageError::DecommissionAlreadyRunning, &[0]);
        assert_eq!(running.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            running
                .message()
                .is_some_and(|message| message.contains("pools [0]") && message.contains("already running")),
            "{:?}",
            running.message()
        );

        let failed = decommission_start_rebalance_refresh_error(
            crate::storage_api::error::StorageError::other("rebalance metadata unreadable"),
            &[0],
        );
        assert_eq!(failed.code(), &S3ErrorCode::InternalError);
        assert!(
            failed
                .message()
                .is_some_and(|message| message.starts_with("failed to refresh rebalance metadata before decommission start")),
            "{:?}",
            failed.message()
        );
        assert!(
            failed
                .headers()
                .is_none_or(|headers| headers.get(http::header::RETRY_AFTER).is_none())
        );
    }

    #[test]
    fn test_contextualize_admin_pool_api_error_preserves_source() {
        let err = contextualize_admin_pool_api_error(
            crate::error::ApiError::other(std::io::Error::other("boom")),
            "cancel decommission",
            "pool 2",
        );

        assert!(err.message.contains("admin cancel decommission failed for pool 2"));
        assert!(err.source.is_some());
    }

    #[test]
    fn test_decommission_admin_not_initialized_error_with_audit_preserves_response_contract() {
        let audit = PoolAuditContext::new("req-1", "access-key", "127.0.0.1:9000");
        let err = decommission_admin_not_initialized_error_with_audit("start decommission", audit);

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(err.message(), Some("Failed to start decommission: object layer not initialized"));
    }

    #[test]
    fn test_pool_admin_missing_credentials_error_formats_list_context() {
        let err = pool_admin_missing_credentials_error("list pools");

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("Failed to list pools: missing credentials"));
    }

    #[test]
    fn test_pool_admin_missing_credentials_error_formats_decommission_context() {
        let err = pool_admin_missing_credentials_error("start decommission");

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("Failed to start decommission: missing credentials"));
    }

    #[test]
    fn test_pool_admin_missing_credentials_error_with_request_preserves_response_contract() {
        let err = pool_admin_missing_credentials_error_with_request("cancel decommission", "req-1", "127.0.0.1:9000");

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("Failed to cancel decommission: missing credentials"));
    }

    #[test]
    fn test_pool_admin_query_parse_error_formats_status_context() {
        let err = pool_admin_query_parse_error("load pool status");

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Failed to load pool status: invalid query parameters"));
    }

    #[test]
    fn test_admin_remote_addr_prefers_verified_proxy_client_ip() {
        let proxy: std::net::SocketAddr = "10.0.0.5:9000".parse().expect("proxy address");
        let client: std::net::SocketAddr = "203.0.113.7:7890".parse().expect("client address");
        let req = crate::admin::operation::test_support::TestRequest::new(
            hyper::Method::GET,
            http::Uri::from_static("/rustfs/admin/v3/pools"),
        )
        .extension(Some(crate::server::RemoteAddr(proxy)))
        .extension(rustfs_trusted_proxies::ClientInfo::direct(client))
        .build();

        assert_eq!(admin_remote_addr(&req).as_deref(), Some("203.0.113.7:9000"));
    }

    #[test]
    fn test_pool_audit_context_keeps_request_actor_and_remote_addr() {
        let audit = PoolAuditContext::new("req-1", "access-key", "127.0.0.1:9000");

        assert_eq!(audit.request_id, "req-1");
        assert_eq!(audit.actor, "access-key");
        assert_eq!(audit.remote_addr, "127.0.0.1:9000");
    }

    #[test]
    fn test_pool_admin_query_parse_error_with_audit_preserves_response_contract() {
        let audit = PoolAuditContext::new("req-1", "access-key", "127.0.0.1:9000");
        let err = pool_admin_query_parse_error_with_audit("start decommission", audit);

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Failed to start decommission: invalid query parameters"));
    }

    #[test]
    fn test_pool_admin_pool_parse_error_with_audit_preserves_response_contract() {
        let audit = PoolAuditContext::new("req-1", "access-key", "127.0.0.1:9000");
        let err = pool_admin_pool_parse_error_with_audit("start decommission", "pool-x", audit);

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Failed to start decommission: invalid pool `pool-x`"));
    }

    #[test]
    fn test_pool_admin_pool_index_error_with_audit_preserves_response_contract() {
        let audit = PoolAuditContext::new("req-1", "access-key", "127.0.0.1:9000");
        let err = pool_admin_pool_index_error_with_audit("start decommission", 4, 2, audit);

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert_eq!(
            err.message(),
            Some("Failed to start decommission: pool index 4 is out of range for 2 pools")
        );
    }

    #[test]
    fn test_pool_admin_pool_not_found_error_with_audit_preserves_response_contract() {
        let audit = PoolAuditContext::new("req-1", "access-key", "127.0.0.1:9000");
        let err = pool_admin_pool_not_found_error_with_audit("cancel decommission", "pool-x", audit);

        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("Failed to cancel decommission: pool `pool-x` was not found"));
    }

    #[test]
    fn test_has_duplicate_indices_detects_duplicate_indices() {
        assert!(has_duplicate_indices(&[0, 2, 1, 2, 3]));
    }

    #[test]
    fn test_has_duplicate_indices_allows_unique_and_empty_input() {
        let empty: Vec<usize> = Vec::new();
        assert!(!has_duplicate_indices(&empty));
        assert!(!has_duplicate_indices(&[0, 2, 1, 3]));
    }

    #[test]
    fn test_pool_status_response_exposes_admin_discovery_paths() {
        let response = super::PoolStatusResponse {
            pool: AdminPoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: time::OffsetDateTime::UNIX_EPOCH,
                total_size: 0,
                current_size: 0,
                used_size: 0,
                used: 0.0,
                status: "active".to_string(),
                decommission_status: "none".to_string(),
                rebalance_status: "none".to_string(),
                decommission: None,
                availability: None,
                pool_metadata_status: None,
                rebalance_metadata_status: None,
                capacity_status: None,
                observed_at: None,
            },
            admin_discovery: super::PoolAdminDiscovery {
                runtime_capabilities: "/rustfs/admin/v4/runtime/capabilities".to_string(),
                cluster_snapshot: "/rustfs/admin/v4/cluster/snapshot".to_string(),
                extensions_catalog: "/rustfs/admin/v4/extensions/catalog".to_string(),
            },
        };

        let value = serde_json::to_value(response).expect("pool status response should serialize");
        assert_eq!(value["admin_discovery"]["runtimeCapabilities"], "/rustfs/admin/v4/runtime/capabilities");
        assert_eq!(value["admin_discovery"]["clusterSnapshot"], "/rustfs/admin/v4/cluster/snapshot");
        assert_eq!(value["admin_discovery"]["extensionsCatalog"], "/rustfs/admin/v4/extensions/catalog");
    }

    /// Routing the pool handlers through the shared admin gate must not change
    /// the wire response a caller sees when it sends no credentials at all: each
    /// handler keeps its own operation-scoped message (rustfs/backlog#1829).
    #[tokio::test]
    async fn pool_handlers_keep_their_missing_credentials_response() {
        assert_missing_credentials(
            &ListPools {},
            Method::GET,
            "/rustfs/admin/v3/pools/list",
            "Failed to list pools: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &StatusPool {},
            Method::GET,
            "/rustfs/admin/v3/pools/status",
            "Failed to load pool status: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &StatusDecommission {},
            Method::GET,
            "/rustfs/admin/v3/decommission/status",
            "Failed to load decommission status: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &StartDecommission {},
            Method::POST,
            "/rustfs/admin/v3/pools/decommission",
            "Failed to start decommission: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &CancelDecommission {},
            Method::POST,
            "/rustfs/admin/v3/pools/cancel",
            "Failed to cancel decommission: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &ClearDecommission {},
            Method::POST,
            "/rustfs/admin/v3/pools/clear",
            "Failed to clear decommission: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &MaintenanceStatusPool {},
            Method::GET,
            "/rustfs/admin/v3/pools/maintenance/status",
            "Failed to load pool maintenance status: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &EnterPoolMaintenance {},
            Method::POST,
            "/rustfs/admin/v3/pools/maintenance/enter",
            "Failed to enter pool maintenance: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &ExitPoolMaintenance {},
            Method::POST,
            "/rustfs/admin/v3/pools/maintenance/exit",
            "Failed to exit pool maintenance: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &CheckPoolConfig {},
            Method::POST,
            "/rustfs/admin/v3/pools/config/check",
            "Failed to check pool config: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &PreflightPoolReload {},
            Method::POST,
            "/rustfs/admin/v3/pools/preflight",
            "Failed to preflight pool reload: missing credentials",
        )
        .await;
        assert_missing_credentials(
            &ReloadPools {},
            Method::POST,
            "/rustfs/admin/v3/pools/reload",
            "Failed to reload pools: missing credentials",
        )
        .await;
    }

    fn source_block<'a>(production: &'a str, marker: &str) -> &'a str {
        let block = production
            .split_once(marker)
            .unwrap_or_else(|| panic!("{marker} should exist"))
            .1;
        let end = ["\npub struct ", "\nasync fn ", "\npub(crate) async fn ", "\n#[cfg(test)]"]
            .into_iter()
            .filter_map(|boundary| block.find(boundary))
            .min()
            .unwrap_or(block.len());
        &block[..end]
    }

    fn assert_shared_gate_wiring(block: &str, item: &str, actions: &[&str], binds_credentials: bool) {
        assert_eq!(
            block.matches("authorize_admin_envelope(").count(),
            1,
            "{item} must use exactly one shared gate"
        );
        assert_eq!(
            block.matches("Action::AdminAction(").count(),
            actions.len(),
            "{item} must preserve its exact action-vector length"
        );
        for action in actions {
            assert!(block.contains(&format!("AdminAction::{action}")), "{item} must authorize with {action}");
        }
        assert_eq!(
            block.contains("let cred = authorize_admin_envelope("),
            binds_credentials,
            "{item} credential binding must match its payload-processing contract"
        );
    }

    /// Pins the gate wiring itself: every pool handler authorizes through
    /// `authorize_admin_envelope` with the same action vector it used before the
    /// deduplication, and the mutating handlers keep deriving their audit actor
    /// from the caller-supplied access key (rustfs/backlog#1829).
    #[test]
    fn pool_handlers_use_the_shared_admin_gate_with_their_actions() {
        let production = include_str!("pools.rs")
            .split("\n#[cfg(test)]\nmod ")
            .next()
            .expect("production source must precede the test module");

        let read_actions = ["ServerInfoAdminAction", "DecommissionAdminAction"];
        let mutate_actions = ["DecommissionAdminAction"];
        for (handler, actions) in [
            ("ListPools", read_actions.as_slice()),
            ("StatusPool", read_actions.as_slice()),
            ("StatusDecommission", read_actions.as_slice()),
            ("StartDecommission", mutate_actions.as_slice()),
            ("CancelDecommission", mutate_actions.as_slice()),
            ("ClearDecommission", mutate_actions.as_slice()),
            ("MaintenanceStatusPool", read_actions.as_slice()),
            ("CheckPoolConfig", mutate_actions.as_slice()),
            ("PreflightPoolReload", mutate_actions.as_slice()),
            ("EnterPoolMaintenance", mutate_actions.as_slice()),
            ("ExitPoolMaintenance", mutate_actions.as_slice()),
            ("ReloadPools", mutate_actions.as_slice()),
        ] {
            let block = source_block(production, &format!("impl Operation for {handler}"));
            assert_shared_gate_wiring(block, handler, actions, false);
        }

        for handler in [
            "StartDecommission",
            "CancelDecommission",
            "ClearDecommission",
            "CheckPoolConfig",
            "PreflightPoolReload",
            "EnterPoolMaintenance",
            "ExitPoolMaintenance",
            "ReloadPools",
        ] {
            let block = source_block(production, &format!("impl Operation for {handler}"));
            assert!(
                block.contains("let actor = MaskedAccessKey(input_cred.access_key()).to_string();"),
                "{handler} must keep masking the caller access key for its audit trail"
            );
        }

        assert!(!production.contains("check_key_valid(get_session_token"));
        assert!(!production.contains("validate_admin_request("));
    }
}
