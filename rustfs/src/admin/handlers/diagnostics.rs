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

//! MinIO-compatible admin diagnostics endpoints.
//!
//! Implements the lock inspection / force-unlock, health-info, log, and
//! speedtest families of the admin `/v3` API surface. Each handler wires to a
//! real RustFS subsystem where one exists (namespace lock manager, `sysinfo`
//! host telemetry, `StorageInfo` per-drive throughput) and returns
//! MinIO-compatible request/response semantics — with an explicit,
//! honestly-labeled capability note — where RustFS does not yet carry the
//! backing infrastructure (replayable raw console lines, cross-node object
//! speedtest harness).

pub(super) mod locks_v5;
pub(super) mod speed_v5;

use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials, authorize_admin_envelope, validate_admin_request_with_bucket_object,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::storage_api::access::spawn_traced;
use crate::admin::storage_api::s3::{self, S3ErrorCode};
use crate::admin::utils::owned_json_response;
use crate::server::ADMIN_PREFIX;
use crate::storage::storage_api::get_global_lock_clients;
use bytes::Bytes;
use futures::future::{BoxFuture, join_all};
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue, Uri, header::CONTENT_LENGTH};
use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_lock::{LockLeaseInfo, LockMode, LockType, ObjectKey, get_global_lock_manager};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3Result, StdError, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tokio::sync::{Semaphore, SemaphorePermit, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::warn;

const CONTENT_TYPE_NDJSON: &str = "application/x-ndjson";
pub(crate) const CLIENT_DEVNULL_MAX_BYTES: u64 = 1024 * 1024 * 1024;
pub(crate) const CLIENT_DEVNULL_MAX_DURATION: Duration = Duration::from_secs(30);
pub(crate) const CLIENT_DEVNULL_MAX_CONCURRENCY: usize = 4;
pub(crate) const CLIENT_DEVNULL_SOURCE_MAX_BYTES: u64 = 1024 * 1024;
pub(crate) const NETWORK_PROBE_MAX_CONCURRENCY: usize = 1;
pub(crate) use crate::storage::storage_api::ecstore_rpc::{
    MAX_NETWORK_PROBE_BYTES as NETWORK_PROBE_MAX_BYTES, MAX_NETWORK_PROBE_DURATION as NETWORK_PROBE_MAX_DURATION,
};
static CLIENT_DEVNULL_ADMISSION: Semaphore = Semaphore::const_new(CLIENT_DEVNULL_MAX_CONCURRENCY);
static NETWORK_PROBE_ADMISSION: Semaphore = Semaphore::const_new(NETWORK_PROBE_MAX_CONCURRENCY);

/// Cap on how many locks a single `top/locks` response enumerates, matching the
/// MinIO default page size and bounding response size on busy clusters.
const TOP_LOCKS_DEFAULT_LIMIT: usize = 1000;
const TOP_LOCKS_MAX_LIMIT: usize = 10000;

// ---------------------------------------------------------------------------
// Route registration
// ---------------------------------------------------------------------------

pub fn register_diagnostics_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/top/locks").as_str(),
        AdminOperation(&TopLocksHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/force-unlock").as_str(),
        AdminOperation(&ForceUnlockHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/healthinfo").as_str(),
        AdminOperation(&HealthInfoHandler {}),
    )?;
    // MinIO exposes the same collector under the legacy `obdinfo` alias.
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/obdinfo").as_str(),
        AdminOperation(&HealthInfoHandler {}),
    )?;

    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/log").as_str(),
        AdminOperation(&ConsoleLogHandler {}),
    )?;

    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/speedtest").as_str(),
        AdminOperation(&SpeedtestHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/speedtest/object").as_str(),
        AdminOperation(&SpeedtestHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/speedtest/drive").as_str(),
        AdminOperation(&SpeedtestHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/speedtest/net").as_str(),
        AdminOperation(&SpeedtestHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/speedtest/site").as_str(),
        AdminOperation(&SpeedtestHandler {}),
    )?;
    r.insert(
        Method::POST,
        "/rustfs/admin/media/v5/speedTest",
        AdminOperation(&SpeedtestClientDevnullHandler {}),
    )?;
    r.insert(
        Method::GET,
        "/rustfs/admin/media/v5/speedTest",
        AdminOperation(&SpeedtestClientSourceHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/speedtest/client/devnull").as_str(),
        AdminOperation(&SpeedtestClientDevnullHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/speedtest/client/devnull").as_str(),
        AdminOperation(&SpeedtestClientSourceHandler {}),
    )?;

    Ok(())
}

// ---------------------------------------------------------------------------
// Shared auth helper
// ---------------------------------------------------------------------------

/// The pre-check keeps these endpoints' historical `AccessDenied` missing-credentials
/// response; the shared gate reports `InvalidRequest` "get cred failed".
fn authorize(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        if req.credentials().is_none() {
            return Err(s3_error!(AccessDenied, "Signature is required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await?;
        Ok(())
    })
}

fn read_body(input: Body) -> BoxFuture<'static, S3Result<Vec<u8>>> {
    Box::pin(async move {
        let mut input = input;
        let body = input
            .store_all_limited(rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;
        Ok(body.to_vec())
    })
}

// ---------------------------------------------------------------------------
// #615 GET /v3/top/locks — real namespace-lock enumeration
// ---------------------------------------------------------------------------

/// A single held namespace lock, shaped for the admin "top locks" view.
#[derive(Debug, Clone, Serialize)]
pub struct LockEntry {
    /// `bucket/object` resource the lock is held on.
    pub resource: String,
    pub bucket: String,
    pub object: String,
    /// `None` means the latest version.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    /// `"WRITE"` for exclusive, `"READ"` for shared.
    #[serde(rename = "type")]
    pub lock_type: &'static str,
    pub owner: String,
    /// Physical guards sampled for this node-local resource, version, mode and owner cohort.
    /// Each node samples its cohorts independently.
    /// Consumers must treat a missing count from older responses as unknown.
    pub holder_count: u32,
    pub priority: &'static str,
    /// Wall-clock RFC3339 timestamp when the lock was acquired, if representable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub since: Option<String>,
    /// How long the lock has been held, in seconds.
    pub elapsed_secs: u64,
    /// Truncated whole seconds remaining until the lock's timeout expires (`0` when under 1s remains or already past).
    pub ttl_secs: u64,
}

#[derive(Debug, Clone, Serialize)]
pub struct TopLocksResponse {
    /// Resource, mode and owner rows before truncation.
    pub total: usize,
    pub truncated: bool,
    pub locks: Vec<LockEntry>,
    /// Present only when the lock subsystem is disabled by configuration.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub capability_note: Option<String>,
}

fn lock_priority_label(priority: rustfs_lock::fast_lock::LockPriority) -> &'static str {
    use rustfs_lock::fast_lock::LockPriority;
    match priority {
        LockPriority::Low => "LOW",
        LockPriority::Normal => "NORMAL",
        LockPriority::High => "HIGH",
        LockPriority::Critical => "CRITICAL",
    }
}

fn system_time_to_rfc3339(t: SystemTime) -> Option<String> {
    let dt: time::OffsetDateTime = t.into();
    dt.format(&time::format_description::well_known::Rfc3339).ok()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum TopLockMode {
    Read,
    Write,
}

impl TopLockMode {
    fn label(self) -> &'static str {
        match self {
            Self::Read => "READ",
            Self::Write => "WRITE",
        }
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct LockHolderKey {
    resource: ObjectKey,
    mode: TopLockMode,
    owner: String,
}

#[derive(Debug)]
struct TopLockState {
    acquired_at: SystemTime,
    ttl_secs: u64,
    holder_count: u32,
    priority: &'static str,
}

#[derive(Debug)]
struct LeaseHolderState {
    acquired_at: SystemTime,
    ttl_secs: u64,
    holder_count: u32,
    guard_ids: Option<Vec<u64>>,
}

fn build_top_locks_response(
    limit: usize,
    now: SystemTime,
    lease_infos: Vec<LockLeaseInfo>,
    fast_infos: Vec<(rustfs_lock::ObjectLockInfo, u32, Option<Vec<u64>>)>,
) -> TopLocksResponse {
    let mut lease_holders = HashMap::with_capacity(lease_infos.len());

    for info in lease_infos {
        if info.resource.object.is_empty() {
            continue;
        }
        let mode = match info.lock_type {
            LockType::Shared => TopLockMode::Read,
            LockType::Exclusive => TopLockMode::Write,
        };
        let key = LockHolderKey {
            resource: info.resource,
            mode,
            owner: info.owner,
        };
        let ttl_secs = info.remaining_ttl.as_secs();
        lease_holders
            .entry(key)
            .and_modify(|state: &mut LeaseHolderState| {
                if info.acquired_at < state.acquired_at {
                    state.acquired_at = info.acquired_at;
                }
                state.ttl_secs = state.ttl_secs.max(ttl_secs);
                state.holder_count = state.holder_count.saturating_add(1);
                match (state.guard_ids.as_mut(), info.guard_id) {
                    (Some(guard_ids), Some(guard_id)) => guard_ids.push(guard_id),
                    _ => state.guard_ids = None,
                }
            })
            .or_insert(LeaseHolderState {
                acquired_at: info.acquired_at,
                ttl_secs,
                holder_count: 1,
                guard_ids: info.guard_id.map(|guard_id| vec![guard_id]),
            });
    }
    for state in lease_holders.values_mut() {
        if let Some(guard_ids) = &mut state.guard_ids {
            guard_ids.sort_unstable();
        }
    }

    let mut infos: Vec<_> = fast_infos
        .into_iter()
        .filter(|(info, _, _)| !info.key.object.is_empty())
        .map(|(info, holder_count, guard_ids)| {
            let mode = match info.mode {
                LockMode::Shared => TopLockMode::Read,
                LockMode::Exclusive => TopLockMode::Write,
            };
            let key = LockHolderKey {
                resource: info.key,
                mode,
                owner: info.owner.to_string(),
            };
            let priority = lock_priority_label(info.priority);
            // Match the complete holder cohort so replacements cannot reuse stale lease data.
            let state = match lease_holders.remove(&key) {
                Some(lease)
                    if lease.holder_count == holder_count && lease.guard_ids.is_some() && lease.guard_ids == guard_ids =>
                {
                    TopLockState {
                        acquired_at: lease.acquired_at,
                        ttl_secs: lease.ttl_secs,
                        holder_count,
                        priority,
                    }
                }
                _ => TopLockState {
                    acquired_at: info.acquired_at,
                    ttl_secs: info.expires_at.duration_since(now).unwrap_or(Duration::ZERO).as_secs(),
                    holder_count,
                    priority,
                },
            };
            (key, state)
        })
        .collect();
    // Longest-held first, matching MinIO's `top locks` ordering intent.
    infos.sort_by_key(|(_, state)| state.acquired_at);
    let total = infos.len();
    let truncated = total > limit;

    let locks = infos
        .into_iter()
        .take(limit)
        .map(|(holder, state)| LockEntry {
            resource: format!("{}/{}", holder.resource.bucket, holder.resource.object),
            bucket: holder.resource.bucket.to_string(),
            object: holder.resource.object.to_string(),
            version: holder.resource.version.as_ref().map(|version| version.to_string()),
            lock_type: holder.mode.label(),
            owner: holder.owner,
            holder_count: state.holder_count,
            priority: state.priority,
            since: system_time_to_rfc3339(state.acquired_at),
            elapsed_secs: now.duration_since(state.acquired_at).unwrap_or(Duration::ZERO).as_secs(),
            ttl_secs: state.ttl_secs,
        })
        .collect();

    TopLocksResponse {
        total,
        truncated,
        locks,
        capability_note: None,
    }
}

fn collect_top_locks_with_clients(
    limit: usize,
    manager: Arc<rustfs_lock::GlobalLockManager>,
    clients: Vec<Arc<dyn rustfs_lock::client::LockClient>>,
) -> BoxFuture<'static, TopLocksResponse> {
    Box::pin(async move {
        let Some(fast) = manager.as_fast_lock_manager() else {
            return TopLocksResponse {
                total: 0,
                truncated: false,
                locks: Vec::new(),
                capability_note: Some(
                    "namespace lock subsystem is disabled (RUSTFS_LOCK_ENABLED=false); no locks are tracked".to_string(),
                ),
            };
        };

        let lease_infos = if clients.is_empty() {
            Vec::new()
        } else {
            join_all(clients.iter().map(|client| client.list_lock_leases()))
                .await
                .into_iter()
                .flatten()
                .collect()
        };
        // Capture holders last so released or replaced lease guards fail the merge checks.
        let fast_infos = fast.list_locks_with_holder_generations();

        build_top_locks_response(limit, SystemTime::now(), lease_infos, fast_infos)
    })
}

fn collect_top_locks(limit: usize) -> BoxFuture<'static, TopLocksResponse> {
    Box::pin(async move {
        let _ = rustfs_lock::wait_for_pending_lock_releases(Duration::from_millis(250)).await;
        let _ = rustfs_lock::client::local::reclaim_expired_local_guards().await;
        let manager = get_global_lock_manager();
        let clients = get_global_lock_clients()
            .map(|clients| clients.values().cloned().collect())
            .unwrap_or_default();
        collect_top_locks_with_clients(limit, manager, clients).await
    })
}

fn parse_top_locks_limit(uri: &Uri) -> usize {
    query_value(uri, "count")
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n > 0)
        .unwrap_or(TOP_LOCKS_DEFAULT_LIMIT)
        .min(TOP_LOCKS_MAX_LIMIT)
}

pub(super) struct GetTopLocksV5Handler;

fn top_locks_v5_limit(req: &AdminRequest) -> S3Result<usize> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Query {
        count: Option<String>,
    }

    if req.method() != Method::GET || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    let Query { count } = super::pagination_v5::parse_query(req.uri().query())?;
    let Some(raw) = count else {
        return Ok(TOP_LOCKS_DEFAULT_LIMIT);
    };
    raw.parse::<usize>()
        .ok()
        .filter(|count| (1..=TOP_LOCKS_MAX_LIMIT).contains(count) && count.to_string() == raw)
        .ok_or_else(|| s3_error!(InvalidArgument))
}

#[async_trait::async_trait]
impl Operation for GetTopLocksV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let limit = top_locks_v5_limit(&req)?;
        let app = super::cluster_v5::authorize(&req, AdminAction::TopLocksAdminAction).await?;
        // A node's physical holders and leases are diagnostic evidence only.
        // Their identities cannot authorize a V5 force-unlock.
        let snapshot = super::cluster_v5::detail::running(&req, &app, async {
            let store = app.object_store();
            let instance = store
                .weak_instance_ctx()
                .upgrade()
                .ok_or_else(|| s3_error!(ServiceUnavailable))?;
            let clients = app.lock_clients().snapshot();
            if store.setup_is_dist_erasure().await && clients.as_ref().is_none_or(|clients| clients.is_empty()) {
                return Err(s3_error!(ServiceUnavailable));
            }
            let clients = clients.map(|clients| clients.values().cloned().collect()).unwrap_or_default();
            Ok(collect_top_locks_with_clients(limit, instance.lock_manager(), clients).await)
        })
        .await?;
        owned_json_response(StatusCode::OK, &snapshot)
    }
}

pub struct TopLocksHandler {}

#[async_trait::async_trait]
impl Operation for TopLocksHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, AdminAction::TopLocksAdminAction).await?;
        let limit = parse_top_locks_limit(req.uri());
        let response = collect_top_locks(limit).await;
        owned_json_response(StatusCode::OK, &response)
    }
}

// ---------------------------------------------------------------------------
// #615 POST /v3/force-unlock — real force-release
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct ForceUnlockRequest {
    /// Resources to force-unlock. Each entry is a `bucket/object` path or a
    /// bucket-only name. Accepts either an explicit list or the MinIO-style
    /// single `resource` field.
    #[serde(default)]
    resources: Vec<String>,
    #[serde(default)]
    resource: Option<String>,
}

#[derive(Debug, Serialize)]
struct ForceUnlockResult {
    resource: String,
    released_owners: usize,
}

#[derive(Debug, Serialize)]
struct ForceUnlockResponse {
    results: Vec<ForceUnlockResult>,
    total_released: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    capability_note: Option<String>,
}

fn parse_resource(raw: &str) -> Option<ObjectKey> {
    let trimmed = raw.trim().trim_start_matches('/');
    if trimmed.is_empty() {
        return None;
    }
    match trimmed.split_once('/') {
        Some((bucket, object)) if !bucket.is_empty() && !object.is_empty() => Some(ObjectKey::new(bucket, object)),
        // Bucket-only resource: MinIO treats the bucket name itself as the object key.
        _ => Some(ObjectKey::new(trimmed, trimmed)),
    }
}

pub struct ForceUnlockHandler {}

#[async_trait::async_trait]
impl Operation for ForceUnlockHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(AccessDenied, "Signature is required"));
        };
        let (cred, owner) = authenticate_envelope_credentials(input_cred).await?;

        // Resources may arrive as a JSON body or as repeated `resource` query params.
        let mut resources: Vec<String> = query_values(req.uri(), "resource");
        let body = read_body(req.take_body()).await?;
        if !body.is_empty() {
            let parsed: ForceUnlockRequest = serde_json::from_slice(&body)
                .map_err(|e| s3_error!(InvalidRequest, "invalid force-unlock request body: {}", e))?;
            resources.extend(parsed.resources);
            resources.extend(parsed.resource);
        }

        if resources.is_empty() {
            return Err(s3_error!(InvalidRequest, "at least one resource is required"));
        }

        let mut targets = Vec::with_capacity(resources.len());
        for raw in resources {
            let Some(key) = parse_resource(&raw) else {
                return Err(s3_error!(InvalidRequest, "invalid resource: {}", raw));
            };
            let trimmed = raw.trim().trim_start_matches('/');
            let scope = match trimmed.split_once('/') {
                Some((bucket, object)) if !bucket.is_empty() && !object.is_empty() => {
                    AdminResourceScope::bucket_object(bucket, object)
                }
                _ => AdminResourceScope::bucket(trimmed),
            };
            validate_admin_request_with_bucket_object(
                req.headers(),
                &cred,
                owner,
                false,
                vec![Action::AdminAction(AdminAction::ForceUnlockAdminAction)],
                req.envelope(),
                scope,
            )
            .await?;
            targets.push((raw, key));
        }

        let manager = get_global_lock_manager();
        let Some(fast) = manager.as_fast_lock_manager() else {
            let response = ForceUnlockResponse {
                results: Vec::new(),
                total_released: 0,
                capability_note: Some(
                    "namespace lock subsystem is disabled (RUSTFS_LOCK_ENABLED=false); nothing to unlock".to_string(),
                ),
            };
            return owned_json_response(StatusCode::OK, &response);
        };

        let mut results = Vec::with_capacity(targets.len());
        let mut total_released = 0usize;
        for (raw, key) in targets {
            let released = fast.force_unlock(&key);
            total_released += released;
            results.push(ForceUnlockResult {
                resource: raw,
                released_owners: released,
            });
        }

        let response = ForceUnlockResponse {
            results,
            total_released,
            capability_note: None,
        };
        owned_json_response(StatusCode::OK, &response)
    }
}

// ---------------------------------------------------------------------------
// #607 GET /v3/healthinfo and /v3/obdinfo — real host + storage telemetry
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize)]
struct HealthCpuInfo {
    logical_cores: usize,
    brand: String,
    frequency_mhz: u64,
    usage_percent: f64,
}

#[derive(Debug, Clone, Serialize)]
struct HealthMemInfo {
    total_bytes: u64,
    used_bytes: u64,
    available_bytes: u64,
    total_swap_bytes: u64,
    used_swap_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
struct HealthOsInfo {
    os: String,
    kernel_version: Option<String>,
    os_version: Option<String>,
    hostname: Option<String>,
    arch: String,
    uptime_secs: u64,
}

#[derive(Debug, Clone, Serialize)]
struct HealthProcInfo {
    pid: u32,
    cpu_usage_percent: f32,
    memory_bytes: u64,
}

#[derive(Debug, Clone, Serialize)]
struct HealthDriveInfo {
    endpoint: String,
    drive_path: String,
    state: String,
    total_space: u64,
    used_space: u64,
    available_space: u64,
    read_throughput: f64,
    write_throughput: f64,
    read_latency: f64,
    write_latency: f64,
}

#[derive(Debug, Clone, Serialize)]
struct HealthInfoResponse {
    version: String,
    deployment_id: Option<String>,
    region: Option<String>,
    timestamp: Option<String>,
    cpu: HealthCpuInfo,
    memory: HealthMemInfo,
    os: HealthOsInfo,
    process: HealthProcInfo,
    drives: Vec<HealthDriveInfo>,
    /// Reserved MinIO health families (perf/net/config obd probes) that RustFS
    /// does not yet collect are enumerated here so clients can tell an
    /// unsupported probe apart from an empty result.
    unsupported_probes: Vec<&'static str>,
}

fn collect_health_info() -> BoxFuture<'static, S3Result<HealthInfoResponse>> {
    Box::pin(async move {
        use sysinfo::{Pid, System};

        let mut sys = System::new_all()
            .map_err(|error| s3::error(S3ErrorCode::InternalError, format!("System information unavailable: {error}")))?;
        sys.refresh_cpu_all();
        // A second sample after a short interval yields meaningful CPU usage.
        tokio::time::sleep(sysinfo::MINIMUM_CPU_UPDATE_INTERVAL).await;
        sys.refresh_cpu_all();
        sys.refresh_memory();

        let logical_cores = sys.cpus().len();
        let cpu = HealthCpuInfo {
            logical_cores,
            brand: sys.cpus().first().map(|c| c.brand().to_string()).unwrap_or_default(),
            frequency_mhz: sys.cpus().first().map(|c| c.frequency()).unwrap_or(0),
            usage_percent: if logical_cores > 0 {
                sys.cpus().iter().map(|c| c.usage() as f64).sum::<f64>() / logical_cores as f64
            } else {
                0.0
            },
        };

        let memory = HealthMemInfo {
            total_bytes: sys.total_memory(),
            used_bytes: sys.used_memory(),
            available_bytes: sys.available_memory(),
            total_swap_bytes: sys.total_swap(),
            used_swap_bytes: sys.used_swap(),
        };

        let os = HealthOsInfo {
            os: std::env::consts::OS.to_string(),
            kernel_version: System::kernel_version().ok(),
            os_version: System::long_os_version().ok(),
            hostname: System::host_name().ok(),
            arch: std::env::consts::ARCH.to_string(),
            uptime_secs: System::uptime().unwrap_or_default(),
        };

        let pid = std::process::id();
        let process = sys
            .process(Pid::from_u32(pid))
            .map(|p| HealthProcInfo {
                pid,
                cpu_usage_percent: p.cpu_usage(),
                memory_bytes: p.memory(),
            })
            .unwrap_or(HealthProcInfo {
                pid,
                cpu_usage_percent: 0.0,
                memory_bytes: 0,
            });

        let drives = collect_drive_info().await;

        Ok(HealthInfoResponse {
            version: crate::version::get_version(),
            deployment_id: crate::admin::runtime_sources::current_deployment_id(),
            region: crate::admin::runtime_sources::current_region().map(|r| r.as_str().to_string()),
            timestamp: system_time_to_rfc3339(SystemTime::now()),
            cpu,
            memory,
            os,
            process,
            drives,
            unsupported_probes: vec!["perf-net", "perf-drive-obd", "config-obd", "sys-services"],
        })
    })
}

fn collect_drive_info() -> BoxFuture<'static, Vec<HealthDriveInfo>> {
    Box::pin(async move {
        use crate::admin::runtime_sources::{DefaultAdminUsecase, default_admin_usecase};
        let usecase: DefaultAdminUsecase = default_admin_usecase();
        match usecase.execute_query_storage_info().await {
            Ok(info) => info
                .disks
                .into_iter()
                .map(|d| HealthDriveInfo {
                    endpoint: d.endpoint,
                    drive_path: d.drive_path,
                    state: d.state,
                    total_space: d.total_space,
                    used_space: d.used_space,
                    available_space: d.available_space,
                    read_throughput: d.read_throughput,
                    write_throughput: d.write_throughput,
                    read_latency: d.read_latency,
                    write_latency: d.write_latency,
                })
                .collect(),
            Err(err) => {
                warn!(error = %err, "healthinfo: storage info unavailable");
                Vec::new()
            }
        }
    })
}

pub struct HealthInfoHandler {}

#[async_trait::async_trait]
impl Operation for HealthInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, AdminAction::HealthInfoAdminAction).await?;
        health_detail().await
    }
}

pub(super) async fn health_detail() -> S3Result<AdminResponse> {
    let response = collect_health_info().await?;
    owned_json_response(StatusCode::OK, &response)
}

// ---------------------------------------------------------------------------
// #607 GET /v3/log — MinIO-compatible streaming log endpoint
// ---------------------------------------------------------------------------

/// A single console-log record, shaped after MinIO's `LogInfo`.
#[derive(Debug, Clone, Serialize)]
struct LogInfo {
    node_name: String,
    #[serde(rename = "consoleMsg")]
    console_msg: String,
    level: String,
    time: Option<String>,
    /// Distinguishes the honest keep-alive stream from real records.
    err: Option<String>,
}

pub struct ConsoleLogHandler {}

#[async_trait::async_trait]
impl Operation for ConsoleLogHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, AdminAction::ConsoleLogAdminAction).await?;

        // Only static event identifiers are retained for v5, never the raw
        // console lines expected by this stream. Keep the existing v3 notice
        // and heartbeat instead of presenting those identifiers as log text.
        let node_name = sysinfo::System::host_name().unwrap_or_else(|_| "rustfs".to_string());
        let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(8);

        spawn_traced(async move {
            let notice = LogInfo {
                node_name: node_name.clone(),
                console_msg: "RustFS does not expose an in-process console-log buffer; live log streaming is not yet \
                              available. Configure a tracing/OTLP sink to collect logs."
                    .to_string(),
                level: "INFO".to_string(),
                time: system_time_to_rfc3339(SystemTime::now()),
                err: Some("log_streaming_unsupported".to_string()),
            };
            if let Ok(mut encoded) = serde_json::to_vec(&notice) {
                encoded.push(b'\n');
                if tx.send(Ok(Bytes::from(encoded))).await.is_err() {
                    return;
                }
            }

            let mut ticker = tokio::time::interval(Duration::from_secs(15));
            ticker.tick().await;
            loop {
                tokio::select! {
                    _ = tx.closed() => break,
                    _ = ticker.tick() => {
                        // Whitespace keep-alive keeps the NDJSON stream open.
                        if tx.send(Ok(Bytes::from_static(b" \n"))).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });

        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static(CONTENT_TYPE_NDJSON));
        Ok(AdminResponse::with_headers(
            StatusCode::OK,
            Body::from_stream(super::observation_stream::authorized(req, AdminAction::ConsoleLogAdminAction, rx)),
            headers,
        ))
    }
}

// ---------------------------------------------------------------------------
// #615 POST /v3/speedtest family
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SpeedtestKind {
    Object,
    Drive,
    Net,
    Site,
}

fn speedtest_kind_from_path(path: &str) -> SpeedtestKind {
    if path.ends_with("/speedtest/drive") {
        SpeedtestKind::Drive
    } else if path.ends_with("/speedtest/net") {
        SpeedtestKind::Net
    } else if path.ends_with("/speedtest/site") {
        SpeedtestKind::Site
    } else {
        // `/speedtest` and `/speedtest/object` both mean the object throughput test.
        SpeedtestKind::Object
    }
}

#[derive(Debug, Clone, Serialize)]
struct DriveSpeedtestEntry {
    endpoint: String,
    drive_path: String,
    state: String,
    read_throughput_bytes_per_sec: f64,
    write_throughput_bytes_per_sec: f64,
    read_latency_secs: f64,
    write_latency_secs: f64,
}

#[derive(Debug, Clone, Serialize)]
struct NetworkSpeedtestEntry {
    peer_alias: String,
    outcome: &'static str,
    reason: &'static str,
    transferred_bytes: u64,
    duration_secs: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    latency_micros: Option<u64>,
}

#[derive(Debug, Clone, Serialize)]
struct SpeedtestResponse {
    kind: &'static str,
    /// `true` when the reported numbers come from a real measurement/observation
    /// on this node; `false` when the endpoint returns MinIO-compatible
    /// structure only (see `capability_note`).
    measured: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    capability_note: Option<String>,
    /// Aggregate throughput in bytes/sec across the sampled drives (drive test).
    #[serde(skip_serializing_if = "Option::is_none")]
    aggregate_read_throughput_bytes_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    aggregate_write_throughput_bytes_per_sec: Option<f64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    drives: Vec<DriveSpeedtestEntry>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    peers: Vec<NetworkSpeedtestEntry>,
    /// Bytes drained by the net/devnull probe and how long it took.
    #[serde(skip_serializing_if = "Option::is_none")]
    rx_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    duration_secs: Option<f64>,
}

fn run_drive_speedtest() -> BoxFuture<'static, S3Result<SpeedtestResponse>> {
    Box::pin(async move {
        use crate::admin::runtime_sources::default_admin_usecase;
        let usecase = default_admin_usecase();
        let info = usecase.execute_query_storage_info().await.map_err(S3Error::from)?;

        let mut drives = Vec::with_capacity(info.disks.len());
        let mut agg_read = 0.0f64;
        let mut agg_write = 0.0f64;
        for d in info.disks {
            agg_read += d.read_throughput;
            agg_write += d.write_throughput;
            drives.push(DriveSpeedtestEntry {
                endpoint: d.endpoint,
                drive_path: d.drive_path,
                state: d.state,
                read_throughput_bytes_per_sec: d.read_throughput,
                write_throughput_bytes_per_sec: d.write_throughput,
                read_latency_secs: d.read_latency,
                write_latency_secs: d.write_latency,
            });
        }

        Ok(SpeedtestResponse {
            kind: "drive",
            measured: true,
            capability_note: Some(
                "drive throughput/latency is reported from live per-drive StorageInfo observations rather than a \
                 synthetic write/read benchmark"
                    .to_string(),
            ),
            aggregate_read_throughput_bytes_per_sec: Some(agg_read),
            aggregate_write_throughput_bytes_per_sec: Some(agg_write),
            drives,
            peers: Vec::new(),
            rx_bytes: None,
            duration_secs: None,
        })
    })
}

fn object_speedtest_unsupported() -> SpeedtestResponse {
    SpeedtestResponse {
        kind: "object",
        measured: false,
        capability_note: Some(
            "object PUT/GET speedtest requires a cross-node benchmark harness and a scratch bucket lifecycle that \
             RustFS does not yet expose from the admin layer; use the drive speedtest (/v3/speedtest/drive) for live \
             per-drive throughput"
                .to_string(),
        ),
        aggregate_read_throughput_bytes_per_sec: None,
        aggregate_write_throughput_bytes_per_sec: None,
        drives: Vec::new(),
        peers: Vec::new(),
        rx_bytes: None,
        duration_secs: None,
    }
}

fn run_network_speedtest() -> BoxFuture<'static, SpeedtestResponse> {
    Box::pin(async move {
        use crate::storage::storage_api::ecstore_rpc::{NetworkPeerProbeClient, NetworkPeerProbeError};

        let Some(endpoint_pools) = crate::runtime_sources::current_endpoints_handle() else {
            return unavailable_network_speedtest("cluster topology is not initialized");
        };
        let client = NetworkPeerProbeClient::from_endpoint_pools(&endpoint_pools);
        let targets = client.targets();
        if targets.is_empty() {
            return unavailable_network_speedtest("the current topology has no remote peers");
        }
        let peer_count = u64::try_from(targets.len()).unwrap_or(u64::MAX);
        let traffic_bytes = NETWORK_PROBE_MAX_BYTES.checked_div(peer_count).unwrap_or(0);
        if traffic_bytes == 0 {
            return unavailable_network_speedtest("the current topology exceeds the probe traffic budget");
        }
        let Ok(_permit) = NETWORK_PROBE_ADMISSION.try_acquire() else {
            return unavailable_network_speedtest("another inter-node network probe is already running");
        };

        let started = std::time::Instant::now();
        let cancel = CancellationToken::new();
        let mut peers = Vec::with_capacity(targets.len());
        let mut transferred_bytes = 0_u64;
        for target in targets {
            let remaining = NETWORK_PROBE_MAX_DURATION.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                peers.push(network_speedtest_failure(target.alias, NetworkPeerProbeError::TimedOut, Duration::ZERO));
                continue;
            }
            let peer_started = std::time::Instant::now();
            match client.probe(&target.alias, traffic_bytes, remaining, &cancel).await {
                Ok(measurement) => {
                    transferred_bytes = transferred_bytes.saturating_add(measurement.transferred_bytes);
                    peers.push(NetworkSpeedtestEntry {
                        peer_alias: target.alias,
                        outcome: "SUCCEEDED",
                        reason: "COMPLETE",
                        transferred_bytes: measurement.transferred_bytes,
                        duration_secs: measurement.duration.as_secs_f64(),
                        latency_micros: u64::try_from(measurement.latency.as_micros()).ok(),
                    });
                }
                Err(error) => peers.push(network_speedtest_failure(target.alias, error, peer_started.elapsed())),
            }
        }
        let elapsed = started.elapsed().min(NETWORK_PROBE_MAX_DURATION);
        let successful = peers.iter().filter(|peer| peer.outcome == "SUCCEEDED").count();
        let throughput = (successful > 0 && !elapsed.is_zero()).then_some(transferred_bytes as f64 / elapsed.as_secs_f64());
        SpeedtestResponse {
            kind: "net",
            measured: successful > 0,
            capability_note: (successful != peers.len()).then(|| "one or more inter-node probes failed".to_string()),
            aggregate_read_throughput_bytes_per_sec: None,
            aggregate_write_throughput_bytes_per_sec: throughput,
            drives: Vec::new(),
            peers,
            rx_bytes: None,
            duration_secs: Some(elapsed.as_secs_f64()),
        }
    })
}

fn unavailable_network_speedtest(reason: &str) -> SpeedtestResponse {
    SpeedtestResponse {
        kind: "net",
        measured: false,
        capability_note: Some(reason.to_owned()),
        aggregate_read_throughput_bytes_per_sec: None,
        aggregate_write_throughput_bytes_per_sec: None,
        drives: Vec::new(),
        peers: Vec::new(),
        rx_bytes: None,
        duration_secs: None,
    }
}

fn network_speedtest_failure(
    peer_alias: String,
    error: crate::storage::storage_api::ecstore_rpc::NetworkPeerProbeError,
    duration: Duration,
) -> NetworkSpeedtestEntry {
    use crate::storage::storage_api::ecstore_rpc::NetworkPeerProbeError;
    let reason = match error {
        NetworkPeerProbeError::UnknownPeer => "UNKNOWN_PEER",
        NetworkPeerProbeError::LimitExceeded => "LIMIT_EXCEEDED",
        NetworkPeerProbeError::Cancelled => "CANCELLED",
        NetworkPeerProbeError::Unreachable => "UNREACHABLE",
        NetworkPeerProbeError::TimedOut => "TIMED_OUT",
        NetworkPeerProbeError::ProtocolFailure => "PROTOCOL_FAILURE",
    };
    NetworkSpeedtestEntry {
        peer_alias,
        outcome: "FAILED",
        reason,
        transferred_bytes: 0,
        duration_secs: duration.as_secs_f64(),
        latency_micros: None,
    }
}

pub struct SpeedtestHandler {}

#[async_trait::async_trait]
impl Operation for SpeedtestHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        // MinIO gates speedtest behind the health-info (OBD) admin action.
        authorize(&req, AdminAction::HealthInfoAdminAction).await?;
        let kind = speedtest_kind_from_path(req.uri().path());
        // Drain any request body so the connection is not left half-read.
        let _ = read_body(req.take_body()).await?;

        let response = match kind {
            SpeedtestKind::Drive => run_drive_speedtest().await?,
            SpeedtestKind::Object => object_speedtest_unsupported(),
            SpeedtestKind::Net => run_network_speedtest().await,
            SpeedtestKind::Site => SpeedtestResponse {
                kind: "site",
                measured: false,
                capability_note: Some(
                    "site speedtest aggregates peer results across a replicated deployment; not yet wired".to_string(),
                ),
                aggregate_read_throughput_bytes_per_sec: None,
                aggregate_write_throughput_bytes_per_sec: None,
                drives: Vec::new(),
                peers: Vec::new(),
                rx_bytes: None,
                duration_secs: None,
            },
        };
        owned_json_response(StatusCode::OK, &response)
    }
}

/// `POST /v3/speedtest/client/devnull` — real client-to-server upload drain.
///
/// The client streams data; the server discards it and reports how much it
/// received and how long it took, giving a genuine one-way upload throughput
/// number (mirrors MinIO's `ClientDevNull`).
pub struct SpeedtestClientDevnullHandler {}

/// `GET /v3/speedtest/client/devnull?bytes=N` — bounded generated download.
pub struct SpeedtestClientSourceHandler {}

fn client_source_bytes(uri: &Uri) -> S3Result<usize> {
    let bytes = query_value(uri, "bytes")
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| s3_error!(InvalidRequest, "client speedtest requires a positive bytes parameter"))?;
    if bytes == 0 || bytes > CLIENT_DEVNULL_SOURCE_MAX_BYTES {
        return Err(s3_error!(
            EntityTooLarge,
            "client speedtest download exceeds the {}-byte limit",
            CLIENT_DEVNULL_SOURCE_MAX_BYTES
        ));
    }
    usize::try_from(bytes).map_err(|_| s3_error!(EntityTooLarge, "client speedtest download exceeds platform limits"))
}

fn validate_client_devnull_content_length(headers: &HeaderMap) -> S3Result<()> {
    let Some(content_length) = headers.get(CONTENT_LENGTH) else {
        return Ok(());
    };
    let content_length = content_length
        .to_str()
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .ok_or_else(|| s3_error!(InvalidRequest, "invalid Content-Length for client devnull stream"))?;
    if content_length > CLIENT_DEVNULL_MAX_BYTES {
        return Err(s3_error!(
            EntityTooLarge,
            "client devnull stream exceeds the {}-byte limit",
            CLIENT_DEVNULL_MAX_BYTES
        ));
    }
    Ok(())
}

fn acquire_client_devnull_permit() -> S3Result<SemaphorePermit<'static>> {
    CLIENT_DEVNULL_ADMISSION.try_acquire().map_err(|_| {
        s3_error!(
            SlowDown,
            "client devnull concurrency limit of {} is exhausted",
            CLIENT_DEVNULL_MAX_CONCURRENCY
        )
    })
}

fn drain_client_devnull(input: Body, max_bytes: u64, max_duration: Duration) -> BoxFuture<'static, S3Result<u64>> {
    Box::pin(async move {
        tokio::time::timeout(max_duration, async move {
            let mut input = input;
            let mut total = 0u64;
            while let Some(frame) = input.frame().await {
                let frame = frame.map_err(|e| s3_error!(InvalidRequest, "failed to read devnull stream: {}", e))?;
                let Ok(chunk) = frame.into_data() else {
                    continue;
                };
                let chunk_len = u64::try_from(chunk.len())
                    .map_err(|_| s3_error!(InternalError, "devnull stream chunk length exceeds supported range"))?;
                total = total
                    .checked_add(chunk_len)
                    .ok_or_else(|| s3_error!(EntityTooLarge, "client devnull stream exceeds the configured byte limit"))?;
                if total > max_bytes {
                    return Err(s3_error!(EntityTooLarge, "client devnull stream exceeds the {}-byte limit", max_bytes));
                }
            }
            Ok(total)
        })
        .await
        .map_err(|_| {
            s3_error!(
                RequestTimeout,
                "client devnull stream exceeded the {}-second limit",
                max_duration.as_secs()
            )
        })?
    })
}

fn drain_client_devnull_with_production_limits(input: Body) -> BoxFuture<'static, S3Result<u64>> {
    drain_client_devnull(input, CLIENT_DEVNULL_MAX_BYTES, CLIENT_DEVNULL_MAX_DURATION)
}

#[async_trait::async_trait]
impl Operation for SpeedtestClientDevnullHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, AdminAction::HealthInfoAdminAction).await?;
        validate_client_devnull_content_length(req.headers())?;
        let _permit = acquire_client_devnull_permit()?;

        let started = std::time::Instant::now();
        let total = drain_client_devnull_with_production_limits(req.take_body()).await?;
        let elapsed = started.elapsed();

        let response = SpeedtestResponse {
            kind: "client-devnull",
            measured: true,
            capability_note: None,
            aggregate_read_throughput_bytes_per_sec: None,
            aggregate_write_throughput_bytes_per_sec: Some(if elapsed.as_secs_f64() > 0.0 {
                total as f64 / elapsed.as_secs_f64()
            } else {
                0.0
            }),
            drives: Vec::new(),
            peers: Vec::new(),
            rx_bytes: Some(total),
            duration_secs: Some(elapsed.as_secs_f64()),
        };
        owned_json_response(StatusCode::OK, &response)
    }
}

#[async_trait::async_trait]
impl Operation for SpeedtestClientSourceHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, AdminAction::HealthInfoAdminAction).await?;
        let bytes = client_source_bytes(req.uri())?;
        let _permit = acquire_client_devnull_permit()?;

        Ok(AdminResponse::new(StatusCode::OK, Body::from(vec![0_u8; bytes])))
    }
}

// ---------------------------------------------------------------------------
// Query helpers
// ---------------------------------------------------------------------------

fn query_value(uri: &Uri, key: &str) -> Option<String> {
    uri.query().and_then(|q| {
        url::form_urlencoded::parse(q.as_bytes()).find_map(|(k, v)| if k == key { Some(v.into_owned()) } else { None })
    })
}

fn query_values(uri: &Uri, key: &str) -> Vec<String> {
    uri.query()
        .map(|q| {
            url::form_urlencoded::parse(q.as_bytes())
                .filter_map(|(k, v)| if k == key { Some(v.into_owned()) } else { None })
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{Extensions, Uri};
    use rustfs_s3_types::S3ErrorCode;
    use tokio_stream::wrappers::ReceiverStream;

    fn build_request(method: Method, uri: &'static str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, Uri::from_static(uri))
            .headers(HeaderMap::new())
            .extensions(Extensions::new())
            .body(Body::empty())
            .build()
    }

    /// These endpoints authorize through the shared admin gate, which rejects a
    /// credential-less request with `InvalidRequest` "get cred failed". The
    /// pre-check keeps the `AccessDenied` response they have always returned
    /// (rustfs/backlog#1829).
    #[tokio::test]
    async fn diagnostics_gate_keeps_its_missing_credentials_response() {
        let err = authorize(
            &build_request(Method::GET, "/rustfs/admin/v3/top/locks"),
            AdminAction::ServerInfoAdminAction,
        )
        .await
        .expect_err("a request without credentials must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(err.message(), Some("Signature is required"));
    }

    #[tokio::test]
    async fn top_locks_handler_rejects_missing_credentials() {
        let err = TopLocksHandler {}
            .call(build_request(Method::GET, "/rustfs/admin/v3/top/locks"), Params::new())
            .await
            .expect_err("must reject anonymous requests");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[test]
    fn ghsa_cq6h_force_unlock_scopes_each_requested_resource() {
        let production = include_str!("diagnostics.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        assert!(production.contains("validate_admin_request_with_bucket_object("));
        assert!(production.contains("AdminResourceScope::bucket_object(bucket, object)"));
        assert!(production.contains("AdminResourceScope::bucket(trimmed)"));
    }

    #[tokio::test]
    async fn force_unlock_handler_rejects_missing_credentials() {
        let err = ForceUnlockHandler {}
            .call(build_request(Method::POST, "/rustfs/admin/v3/force-unlock"), Params::new())
            .await
            .expect_err("must reject anonymous requests");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn health_info_handler_rejects_missing_credentials() {
        let err = HealthInfoHandler {}
            .call(build_request(Method::GET, "/rustfs/admin/v3/healthinfo"), Params::new())
            .await
            .expect_err("must reject anonymous requests");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn speedtest_handler_rejects_missing_credentials() {
        let err = SpeedtestHandler {}
            .call(build_request(Method::POST, "/rustfs/admin/v3/speedtest/drive"), Params::new())
            .await
            .expect_err("must reject anonymous requests");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }

    #[tokio::test]
    async fn client_devnull_enforces_byte_limit_while_streaming() {
        let err = drain_client_devnull(Body::from(vec![0u8; 5]), 4, Duration::from_secs(1))
            .await
            .expect_err("stream over the byte limit must fail");

        assert_eq!(err.code(), &S3ErrorCode::EntityTooLarge);
    }

    #[tokio::test]
    async fn client_devnull_enforces_duration_limit() {
        let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(1);
        let body = Body::from_stream(ReceiverStream::new(rx));

        let err = drain_client_devnull(body, 4, Duration::ZERO)
            .await
            .expect_err("stalled stream must time out");
        assert_eq!(err.code(), &S3ErrorCode::RequestTimeout);
        assert!(
            tx.send(Ok(Bytes::from_static(b"late"))).await.is_err(),
            "timeout must drop the request body and cancel its upstream receiver"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn client_devnull_production_limits_enforce_advertised_timeout() {
        let (tx, rx) = mpsc::channel::<Result<Bytes, StdError>>(1);
        let task = tokio::spawn(drain_client_devnull_with_production_limits(Body::from_stream(ReceiverStream::new(rx))));

        tokio::task::yield_now().await;
        tokio::time::advance(CLIENT_DEVNULL_MAX_DURATION + Duration::from_millis(1)).await;

        let err = task
            .await
            .expect("production drain task must not panic")
            .expect_err("stalled production stream must time out at the advertised limit");
        assert_eq!(err.code(), &S3ErrorCode::RequestTimeout);
        assert!(
            tx.send(Ok(Bytes::from_static(b"late"))).await.is_err(),
            "production timeout must drop the request body and cancel its upstream receiver"
        );
    }

    #[tokio::test]
    async fn client_devnull_reports_exact_bounded_byte_count() {
        let total = drain_client_devnull(Body::from(vec![0u8; 4]), 4, Duration::from_secs(1))
            .await
            .expect("stream at the byte limit should succeed");

        assert_eq!(total, 4);
    }

    #[test]
    fn client_source_requires_a_bounded_positive_size() {
        let valid = format!("/rustfs/admin/v3/speedtest/client/devnull?bytes={CLIENT_DEVNULL_SOURCE_MAX_BYTES}")
            .parse::<Uri>()
            .expect("valid URI");
        assert_eq!(
            client_source_bytes(&valid).expect("size at the limit should succeed"),
            usize::try_from(CLIENT_DEVNULL_SOURCE_MAX_BYTES).expect("source limit fits usize")
        );

        for invalid in [
            "/rustfs/admin/v3/speedtest/client/devnull",
            "/rustfs/admin/v3/speedtest/client/devnull?bytes=0",
            "/rustfs/admin/v3/speedtest/client/devnull?bytes=invalid",
        ] {
            let uri = invalid.parse::<Uri>().expect("valid URI");
            assert!(client_source_bytes(&uri).is_err(), "{invalid} must fail");
        }

        let oversized = format!("/rustfs/admin/v3/speedtest/client/devnull?bytes={}", CLIENT_DEVNULL_SOURCE_MAX_BYTES + 1)
            .parse::<Uri>()
            .expect("valid URI");
        let err = client_source_bytes(&oversized).expect_err("oversized source request must fail");
        assert_eq!(err.code(), &S3ErrorCode::EntityTooLarge);
    }

    #[test]
    fn client_devnull_rejects_invalid_content_length() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_LENGTH, HeaderValue::from_static("not-a-number"));

        let err = validate_client_devnull_content_length(&headers)
            .expect_err("malformed content length must fail before reading the stream");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn client_devnull_rejects_oversized_content_length() {
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_LENGTH,
            HeaderValue::from_str(&(CLIENT_DEVNULL_MAX_BYTES + 1).to_string()).expect("valid header"),
        );

        let err = validate_client_devnull_content_length(&headers)
            .expect_err("oversized content length must fail before reading the stream");
        assert_eq!(err.code(), &S3ErrorCode::EntityTooLarge);
    }

    #[test]
    fn client_devnull_admission_fails_fast_and_recovers() {
        let permits = (0..CLIENT_DEVNULL_MAX_CONCURRENCY)
            .map(|_| acquire_client_devnull_permit().expect("admission slot"))
            .collect::<Vec<_>>();
        let err = acquire_client_devnull_permit().expect_err("exhausted admission must fail");
        assert_eq!(err.code(), &S3ErrorCode::SlowDown);

        drop(permits);
        let _permit = acquire_client_devnull_permit().expect("released admission slots must be reusable");
    }

    #[test]
    fn network_probe_admission_fails_fast_and_recovers() {
        let permit = NETWORK_PROBE_ADMISSION.try_acquire().expect("network probe admission slot");
        assert!(NETWORK_PROBE_ADMISSION.try_acquire().is_err());
        drop(permit);
        let _permit = NETWORK_PROBE_ADMISSION.try_acquire().expect("released network probe slot");
    }

    #[test]
    fn network_probe_failure_keeps_peer_attribution_and_elapsed_time() {
        let failure = network_speedtest_failure(
            "peer-2".to_owned(),
            crate::storage::storage_api::ecstore_rpc::NetworkPeerProbeError::TimedOut,
            Duration::from_millis(25),
        );
        assert_eq!(failure.peer_alias, "peer-2");
        assert_eq!(failure.outcome, "FAILED");
        assert_eq!(failure.reason, "TIMED_OUT");
        assert_eq!(failure.transferred_bytes, 0);
        assert_eq!(failure.duration_secs, 0.025);
    }

    #[test]
    fn speedtest_kind_routing() {
        assert_eq!(speedtest_kind_from_path("/rustfs/admin/v3/speedtest"), SpeedtestKind::Object);
        assert_eq!(speedtest_kind_from_path("/rustfs/admin/v3/speedtest/object"), SpeedtestKind::Object);
        assert_eq!(speedtest_kind_from_path("/rustfs/admin/v3/speedtest/drive"), SpeedtestKind::Drive);
        assert_eq!(speedtest_kind_from_path("/rustfs/admin/v3/speedtest/net"), SpeedtestKind::Net);
        assert_eq!(speedtest_kind_from_path("/rustfs/admin/v3/speedtest/site"), SpeedtestKind::Site);
    }

    #[test]
    fn parse_resource_variants() {
        let key = parse_resource("bucket/object").expect("bucket/object");
        assert_eq!(key.bucket.as_ref(), "bucket");
        assert_eq!(key.object.as_ref(), "object");

        let key = parse_resource("/leading/slash/object").expect("nested");
        assert_eq!(key.bucket.as_ref(), "leading");
        assert_eq!(key.object.as_ref(), "slash/object");

        let key = parse_resource("bucketonly").expect("bucket only");
        assert_eq!(key.bucket.as_ref(), "bucketonly");
        assert_eq!(key.object.as_ref(), "bucketonly");

        assert!(parse_resource("   ").is_none());
        assert!(parse_resource("/").is_none());
    }

    #[test]
    fn top_locks_v5_accepts_only_a_bounded_count_and_empty_get() {
        use crate::admin::operation::test_support::TestRequest;

        let path = "/rustfs/admin/v5/topLocks";
        for (query, expected) in [("", 1000), ("?count=1", 1), ("?count=1000", 1000), ("?count=10000", 10000)] {
            let req = TestRequest::new(Method::GET, format!("{path}{query}").parse::<Uri>().unwrap()).build();
            assert_eq!(top_locks_v5_limit(&req).unwrap(), expected);
        }
        for query in [
            "count=0",
            "count=10001",
            "count=01",
            "count=-1",
            "count=",
            "count=%2B1",
            "count=18446744073709551616",
            "count=1&count=2",
            "count=1&pageSize=1",
            "limit=1",
            "count",
            "count=%ZZ",
        ] {
            let req = TestRequest::new(Method::GET, format!("{path}?{query}").parse::<Uri>().unwrap()).build();
            assert_eq!(top_locks_v5_limit(&req).unwrap_err().code(), &S3ErrorCode::InvalidArgument, "{query}");
        }
        for req in [
            TestRequest::new(Method::POST, path).build(),
            TestRequest::new(Method::GET, path).body("{}".to_owned()).build(),
        ] {
            assert_eq!(top_locks_v5_limit(&req).unwrap_err().code(), &S3ErrorCode::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn top_locks_v5_never_collects_for_an_anonymous_request() {
        let req = build_request(Method::GET, "/rustfs/admin/v5/topLocks?count=1000");
        assert!(GetTopLocksV5Handler.call(req, Params::new()).await.is_err());
    }

    #[test]
    fn top_locks_limit_parsing() {
        assert_eq!(parse_top_locks_limit(&Uri::from_static("/x")), TOP_LOCKS_DEFAULT_LIMIT);
        assert_eq!(parse_top_locks_limit(&Uri::from_static("/x?count=5")), 5);
        assert_eq!(parse_top_locks_limit(&Uri::from_static("/x?count=0")), TOP_LOCKS_DEFAULT_LIMIT);
        assert_eq!(parse_top_locks_limit(&Uri::from_static("/x?count=999999")), TOP_LOCKS_MAX_LIMIT);
    }

    #[test]
    fn top_locks_prefers_renewable_lease_deadlines() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let leased_resource = ObjectKey::new("bucket", "shared-object");
        let exclusive_resource = ObjectKey::new("bucket", "write-object");
        let direct_resource = ObjectKey::new("bucket", "direct-object");
        let mixed_resource = ObjectKey::new("bucket", "mixed-object");
        let replaced_resource = ObjectKey::new("bucket", "replaced-object");
        let remaining_shared_resource = ObjectKey::new("bucket", "remaining-shared-object");
        let opaque_resource = ObjectKey::new("bucket", "opaque-object");

        let response = build_top_locks_response(
            TOP_LOCKS_DEFAULT_LIMIT,
            now,
            vec![
                LockLeaseInfo {
                    resource: leased_resource.clone(),
                    lock_type: LockType::Shared,
                    owner: "owner-a".to_string(),
                    acquired_at: now - Duration::from_secs(50),
                    guard_id: Some(11),
                    remaining_ttl: Duration::from_secs(5),
                },
                LockLeaseInfo {
                    resource: leased_resource.clone(),
                    lock_type: LockType::Shared,
                    owner: "owner-a".to_string(),
                    acquired_at: now - Duration::from_secs(40),
                    guard_id: Some(18),
                    remaining_ttl: Duration::from_secs(20),
                },
                LockLeaseInfo {
                    resource: mixed_resource.clone(),
                    lock_type: LockType::Shared,
                    owner: "owner-c".to_string(),
                    acquired_at: now - Duration::from_secs(30),
                    guard_id: Some(13),
                    remaining_ttl: Duration::from_secs(25),
                },
                LockLeaseInfo {
                    resource: exclusive_resource.clone(),
                    lock_type: LockType::Exclusive,
                    owner: "owner-d".to_string(),
                    acquired_at: now - Duration::from_secs(15),
                    guard_id: Some(12),
                    remaining_ttl: Duration::from_secs(18),
                },
                LockLeaseInfo {
                    resource: replaced_resource.clone(),
                    lock_type: LockType::Exclusive,
                    owner: "owner-e".to_string(),
                    acquired_at: now - Duration::from_secs(30),
                    guard_id: Some(14),
                    remaining_ttl: Duration::from_secs(25),
                },
                LockLeaseInfo {
                    resource: remaining_shared_resource.clone(),
                    lock_type: LockType::Shared,
                    owner: "owner-f".to_string(),
                    acquired_at: now - Duration::from_secs(30),
                    guard_id: Some(16),
                    remaining_ttl: Duration::from_secs(22),
                },
                LockLeaseInfo {
                    resource: opaque_resource.clone(),
                    lock_type: LockType::Exclusive,
                    owner: "owner-g".to_string(),
                    acquired_at: now - Duration::from_secs(30),
                    guard_id: None,
                    remaining_ttl: Duration::from_secs(30),
                },
            ],
            vec![
                (
                    rustfs_lock::ObjectLockInfo {
                        key: replaced_resource,
                        mode: LockMode::Exclusive,
                        owner: "owner-e".into(),
                        acquired_at: now - Duration::from_secs(5),
                        expires_at: now + Duration::from_secs(4),
                        priority: rustfs_lock::fast_lock::LockPriority::Normal,
                    },
                    1,
                    Some(vec![15]),
                ),
                (
                    rustfs_lock::ObjectLockInfo {
                        key: remaining_shared_resource,
                        mode: LockMode::Shared,
                        owner: "owner-f".into(),
                        acquired_at: now - Duration::from_secs(5),
                        expires_at: now + Duration::from_secs(3),
                        priority: rustfs_lock::fast_lock::LockPriority::Normal,
                    },
                    1,
                    Some(vec![16]),
                ),
                (
                    rustfs_lock::ObjectLockInfo {
                        key: exclusive_resource,
                        mode: LockMode::Exclusive,
                        owner: "owner-d".into(),
                        acquired_at: now - Duration::from_secs(15),
                        expires_at: now + Duration::from_secs(2),
                        priority: rustfs_lock::fast_lock::LockPriority::Normal,
                    },
                    1,
                    Some(vec![12]),
                ),
                (
                    rustfs_lock::ObjectLockInfo {
                        key: leased_resource,
                        mode: LockMode::Shared,
                        owner: "owner-a".into(),
                        acquired_at: now - Duration::from_secs(50),
                        expires_at: now + Duration::from_secs(1),
                        priority: rustfs_lock::fast_lock::LockPriority::Normal,
                    },
                    2,
                    Some(vec![11, 18]),
                ),
                (
                    rustfs_lock::ObjectLockInfo {
                        key: direct_resource,
                        mode: LockMode::Exclusive,
                        owner: "owner-b".into(),
                        acquired_at: now - Duration::from_secs(10),
                        expires_at: now + Duration::from_secs(7),
                        priority: rustfs_lock::fast_lock::LockPriority::Normal,
                    },
                    1,
                    Some(vec![17]),
                ),
                (
                    rustfs_lock::ObjectLockInfo {
                        key: mixed_resource,
                        mode: LockMode::Shared,
                        owner: "owner-c".into(),
                        acquired_at: now - Duration::from_secs(30),
                        expires_at: now + Duration::from_secs(9),
                        priority: rustfs_lock::fast_lock::LockPriority::Normal,
                    },
                    2,
                    None,
                ),
                (
                    rustfs_lock::ObjectLockInfo {
                        key: opaque_resource,
                        mode: LockMode::Exclusive,
                        owner: "owner-g".into(),
                        acquired_at: now - Duration::from_secs(4),
                        expires_at: now + Duration::from_secs(6),
                        priority: rustfs_lock::fast_lock::LockPriority::Normal,
                    },
                    1,
                    None,
                ),
            ],
        );

        assert_eq!(response.total, 7);
        let leased = response
            .locks
            .iter()
            .find(|entry| entry.object == "shared-object")
            .expect("lease-backed shared owner should be listed once");
        assert_eq!(leased.lock_type, "READ");
        assert_eq!(leased.holder_count, 2);
        assert_eq!(leased.elapsed_secs, 50);
        assert_eq!(leased.ttl_secs, 20);

        let exclusive = response
            .locks
            .iter()
            .find(|entry| entry.object == "write-object")
            .expect("lease-backed exclusive holder should be listed");
        assert_eq!(exclusive.lock_type, "WRITE");
        assert_eq!(exclusive.holder_count, 1);
        assert_eq!(exclusive.ttl_secs, 18);

        let direct = response
            .locks
            .iter()
            .find(|entry| entry.object == "direct-object")
            .expect("direct fast lock should remain visible");
        assert_eq!(direct.ttl_secs, 7);
        assert_eq!(direct.holder_count, 1);

        let mixed = response
            .locks
            .iter()
            .find(|entry| entry.object == "mixed-object")
            .expect("mixed direct and leased shared holders should remain visible");
        assert_eq!(mixed.ttl_secs, 9);
        assert_eq!(mixed.holder_count, 2, "incomplete lease coverage must retain the physical holder count");

        let replaced = response
            .locks
            .iter()
            .find(|entry| entry.object == "replaced-object")
            .expect("a replaced lease holder should remain visible");
        assert_eq!(replaced.ttl_secs, 4);
        assert_eq!(replaced.holder_count, 1);

        let remaining_shared = response
            .locks
            .iter()
            .find(|entry| entry.object == "remaining-shared-object")
            .expect("an older surviving shared lease should remain lease-backed");
        assert_eq!(remaining_shared.ttl_secs, 22);
        assert_eq!(remaining_shared.holder_count, 1);

        let opaque = response
            .locks
            .iter()
            .find(|entry| entry.object == "opaque-object")
            .expect("generation-less holder should remain visible");
        assert_eq!(opaque.ttl_secs, 6);
        assert_eq!(opaque.holder_count, 1);
    }

    #[test]
    fn top_locks_rejects_replaced_shared_generation() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let resource = ObjectKey::new("bucket", "replaced-shared-object");
        let response = build_top_locks_response(
            TOP_LOCKS_DEFAULT_LIMIT,
            now,
            vec![LockLeaseInfo {
                resource: resource.clone(),
                lock_type: LockType::Shared,
                owner: "owner-a".to_string(),
                acquired_at: now - Duration::from_secs(30),
                guard_id: Some(1),
                remaining_ttl: Duration::from_secs(20),
            }],
            vec![(
                rustfs_lock::ObjectLockInfo {
                    key: resource,
                    mode: LockMode::Shared,
                    owner: "owner-a".into(),
                    acquired_at: now - Duration::from_secs(2),
                    expires_at: now + Duration::from_secs(4),
                    priority: rustfs_lock::fast_lock::LockPriority::Normal,
                },
                1,
                Some(vec![2]),
            )],
        );

        let entry = response.locks.first().expect("replacement remains visible");
        assert_eq!(entry.ttl_secs, 4);
        assert_eq!(entry.elapsed_secs, 2);
        assert_eq!(entry.holder_count, 1, "a stale lease identity must not change the physical holder count");
    }

    #[tokio::test]
    async fn collect_top_locks_serializes_physical_holder_counts_by_owner() {
        use rustfs_lock::{FastObjectLockManager, GlobalLockManager};

        let manager = Arc::new(GlobalLockManager::Enabled(Arc::new(FastObjectLockManager::new())));
        let fast = manager.as_fast_lock_manager().expect("enabled fixture lock manager");
        let resource = ObjectKey::new("count-bucket", "shared-object");
        let _first = fast
            .acquire_read_lock(resource.clone(), "owner-a")
            .await
            .expect("first shared grant");
        let _second = fast
            .acquire_read_lock(resource.clone(), "owner-a")
            .await
            .expect("second shared grant for the same owner");
        let _other_owner = fast
            .acquire_read_lock(resource, "owner-b")
            .await
            .expect("shared grant for another owner");
        let _exclusive = fast
            .acquire_write_lock(ObjectKey::new("count-bucket", "write-object"), "owner-c")
            .await
            .expect("exclusive grant");

        let response = collect_top_locks_with_clients(TOP_LOCKS_DEFAULT_LIMIT, manager, Vec::new()).await;
        assert_eq!(response.total, 3, "total counts owner rows");
        assert_eq!(response.locks.len(), 3);
        assert!(!response.truncated);
        let shared: Vec<_> = response
            .locks
            .iter()
            .filter(|entry| entry.object == "shared-object")
            .collect();
        assert_eq!(shared.len(), 2);
        assert_eq!(shared.iter().map(|entry| entry.holder_count).sum::<u32>(), 3);
        assert_eq!(
            shared
                .iter()
                .find(|entry| entry.owner == "owner-a")
                .expect("owner-a row")
                .holder_count,
            2,
        );
        assert_eq!(
            shared
                .iter()
                .find(|entry| entry.owner == "owner-b")
                .expect("owner-b row")
                .holder_count,
            1,
        );
        let exclusive = response
            .locks
            .iter()
            .find(|entry| entry.object == "write-object")
            .expect("exclusive row");
        assert_eq!(exclusive.lock_type, "WRITE");
        assert_eq!(exclusive.holder_count, 1);

        let value = serde_json::to_value(&response).expect("serialize top locks");
        assert_eq!(value["total"], 3);
        let rows = value["locks"].as_array().expect("serialized lock rows");
        let shared_owner = rows
            .iter()
            .find(|row| row["owner"] == "owner-a")
            .expect("serialized owner-a row");
        assert_eq!(shared_owner["holder_count"], 2);
    }

    #[tokio::test]
    async fn collect_top_locks_reports_live_lock() {
        // Acquire a real lock through the global manager and confirm it surfaces.
        let manager = get_global_lock_manager();
        let key = ObjectKey::new("diag-bucket", "diag-object");
        // The fast-lock manager exposes the acquire API; if the lock subsystem is
        // disabled in this environment, the response must carry a capability note.
        let Some(fast) = manager.as_fast_lock_manager() else {
            let response = collect_top_locks(TOP_LOCKS_DEFAULT_LIMIT).await;
            assert!(response.capability_note.is_some() || response.locks.is_empty());
            return;
        };
        let guard = match fast.acquire_write_lock(key.clone(), "diag-owner").await {
            Ok(g) => g,
            Err(_) => {
                let response = collect_top_locks(TOP_LOCKS_DEFAULT_LIMIT).await;
                assert!(response.capability_note.is_some() || response.locks.is_empty());
                return;
            }
        };

        let response = collect_top_locks(TOP_LOCKS_DEFAULT_LIMIT).await;
        let found = response
            .locks
            .iter()
            .any(|l| l.bucket == "diag-bucket" && l.object == "diag-object");
        assert!(found, "expected the held lock to appear in top locks");
        let entry = response
            .locks
            .iter()
            .find(|l| l.bucket == "diag-bucket")
            .expect("entry present");
        assert_eq!(entry.lock_type, "WRITE");
        assert_eq!(entry.owner, "diag-owner");

        drop(guard);
    }

    #[tokio::test(start_paused = true)]
    async fn collect_top_locks_uses_refreshed_local_lease() {
        use rustfs_lock::{FastObjectLockManager, GlobalLockManager, LocalClient, LockClient, LockRequest};

        let manager = Arc::new(GlobalLockManager::Enabled(Arc::new(FastObjectLockManager::new())));
        let client = Arc::new(LocalClient::with_manager(manager.clone()));
        let request = LockRequest::new(ObjectKey::new("diag-bucket", "renewed-object"), LockType::Exclusive, "diag-owner")
            .with_ttl(Duration::from_secs(30));
        let lock_id = request.lock_id.clone();
        assert!(
            client
                .acquire_lock(&request)
                .await
                .expect("local lock acquisition should succeed")
                .success
        );

        tokio::time::advance(Duration::from_secs(20)).await;
        assert!(client.refresh(&lock_id).await.expect("local lease refresh should succeed"));

        let clients: Vec<Arc<dyn rustfs_lock::client::LockClient>> = vec![client.clone()];
        let response = collect_top_locks_with_clients(TOP_LOCKS_DEFAULT_LIMIT, manager, clients).await;
        let entry = response
            .locks
            .iter()
            .find(|entry| entry.bucket == "diag-bucket" && entry.object == "renewed-object")
            .expect("refreshed local lock should be listed");
        assert!(entry.ttl_secs >= 29, "collector must use the refreshed lease deadline");

        assert!(client.release(&lock_id).await.expect("local lock release should succeed"));
    }

    #[tokio::test(start_paused = true)]
    async fn collect_top_locks_is_read_only_and_reports_truncated_remaining_ttl() {
        use rustfs_lock::{FastObjectLockManager, GlobalLockManager, LocalClient, LockClient, LockRequest, LockStatus};

        let manager = Arc::new(GlobalLockManager::Enabled(Arc::new(FastObjectLockManager::new())));
        let client = Arc::new(LocalClient::with_manager(manager.clone()));
        let resource = ObjectKey::new("diag-bucket", "subsecond-read-lock");
        // Half-second offset puts expiry (t=30.5s) between the t=30.4s and t=30.6s 200ms reaper ticks.
        let request = LockRequest::new(resource.clone(), LockType::Shared, "peer-n6").with_ttl(Duration::from_millis(30_500));
        assert!(
            client
                .acquire_lock(&request)
                .await
                .expect("shared lock acquisition should succeed")
                .success
        );
        // Let the lazily spawned 200ms reaper initialize its interval at t=0 before advancing virtual time.
        tokio::task::yield_now().await;

        let clients: Vec<Arc<dyn rustfs_lock::client::LockClient>> = vec![client.clone()];

        // At t=29.6s, 900ms remains: truncated ttl_secs is 0 while the guard is still live.
        tokio::time::advance(Duration::from_millis(29_600)).await;
        tokio::task::yield_now().await;
        let subsecond = collect_top_locks_with_clients(TOP_LOCKS_DEFAULT_LIMIT, manager.clone(), clients.clone()).await;
        let entry = subsecond
            .locks
            .iter()
            .find(|entry| entry.bucket == "diag-bucket" && entry.object == "subsecond-read-lock")
            .expect("sub-second live read lock must remain visible");
        assert_eq!(entry.lock_type, "READ");
        assert_eq!(entry.ttl_secs, 0, "remaining TTL under 1s truncates to 0");
        assert_eq!(
            client
                .check_status(&request.lock_id)
                .await
                .expect("read live lock status")
                .expect("live guard remains registered")
                .status,
            LockStatus::Acquired
        );

        // Step through the t=30.4s tick while the lease is still live (deadline is t=30.5s),
        // then move to t=30.55s: the lease is expired, while the next 200ms reaper tick is at t=30.6s.
        // Calling top/locks must remain read-only and keep reporting the still-held physical guard.
        tokio::time::advance(Duration::from_millis(800)).await;
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(150)).await;
        tokio::task::yield_now().await;
        let before_reap = collect_top_locks_with_clients(TOP_LOCKS_DEFAULT_LIMIT, manager.clone(), clients.clone()).await;
        let expired_entry = before_reap
            .locks
            .iter()
            .find(|entry| entry.bucket == "diag-bucket" && entry.object == "subsecond-read-lock")
            .expect("unreaped physical guard must remain visible to read-only top/locks");
        assert_eq!(expired_entry.ttl_secs, 0);
        assert_eq!(
            client
                .check_status(&request.lock_id)
                .await
                .expect("read expired lock status")
                .expect("top/locks must not mutate or release an unreaped guard")
                .status,
            LockStatus::Expired
        );

        // After the t=30.6s reaper tick runs, the background reaper frees the guard on its own.
        tokio::time::advance(Duration::from_millis(100)).await;
        tokio::task::yield_now().await;
        let after_reap = collect_top_locks_with_clients(TOP_LOCKS_DEFAULT_LIMIT, manager, clients).await;
        assert!(after_reap.locks.is_empty(), "expired read lock must disappear after background reaping");
    }

    #[test]
    fn top_locks_filters_bucket_entries_before_counting_and_truncating() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(20_000);
        let mut fast_infos = Vec::with_capacity(TOP_LOCKS_MAX_LIMIT + 3);
        // Older bucket-level entries must not displace eligible object locks or distort total/truncated.
        for idx in 0..2 {
            fast_infos.push((
                rustfs_lock::ObjectLockInfo {
                    key: ObjectKey::new(format!("bucket-lock-{idx}"), ""),
                    mode: LockMode::Exclusive,
                    owner: format!("bucket-owner-{idx}").into(),
                    acquired_at: now - Duration::from_secs(15_000 - idx as u64),
                    expires_at: now + Duration::from_secs(30),
                    priority: rustfs_lock::fast_lock::LockPriority::Normal,
                },
                1,
                None,
            ));
        }
        let eligible_count = TOP_LOCKS_MAX_LIMIT + 1;
        for idx in 0..eligible_count {
            fast_infos.push((
                rustfs_lock::ObjectLockInfo {
                    key: ObjectKey::new("diag-bucket", format!("obj-{idx:05}")),
                    mode: LockMode::Shared,
                    owner: format!("owner-{idx:05}").into(),
                    acquired_at: now - Duration::from_secs((eligible_count - idx) as u64),
                    expires_at: now + Duration::from_secs(30),
                    priority: rustfs_lock::fast_lock::LockPriority::Normal,
                },
                1,
                None,
            ));
        }

        let response = build_top_locks_response(TOP_LOCKS_MAX_LIMIT, now, Vec::new(), fast_infos);
        assert_eq!(response.total, eligible_count, "total must reflect all eligible object locks");
        assert!(response.truncated, "exceeding TOP_LOCKS_MAX_LIMIT must set truncated=true");
        assert_eq!(response.locks.len(), TOP_LOCKS_MAX_LIMIT);
        assert!(
            response.locks.iter().all(|entry| !entry.object.is_empty()),
            "bucket-level locks must be excluded"
        );
        assert_eq!(response.locks[0].object, "obj-00000");
        assert_eq!(
            response.locks[TOP_LOCKS_MAX_LIMIT - 1].object,
            format!("obj-{:05}", TOP_LOCKS_MAX_LIMIT - 1)
        );
    }

    #[tokio::test]
    async fn collect_top_locks_with_clients_excludes_bucket_locks_before_limit() {
        use rustfs_lock::{FastObjectLockManager, GlobalLockManager};

        let manager = Arc::new(GlobalLockManager::Enabled(Arc::new(FastObjectLockManager::new())));
        let fast = manager.as_fast_lock_manager().expect("enabled fixture lock manager");
        let _bucket_lock = fast
            .acquire_write_lock(ObjectKey::new("diag-bucket", ""), "bucket-owner")
            .await
            .expect("bucket-level lock");
        let _obj_one = fast
            .acquire_write_lock(ObjectKey::new("diag-bucket", "obj-1"), "owner-1")
            .await
            .expect("first object lock");
        let _obj_two = fast
            .acquire_write_lock(ObjectKey::new("diag-bucket", "obj-2"), "owner-2")
            .await
            .expect("second object lock");

        let response = collect_top_locks_with_clients(1, manager, Vec::new()).await;
        assert_eq!(response.total, 2, "total must count only non-empty object locks");
        assert!(response.truncated, "limit=1 with 2 eligible locks must report truncated=true");
        assert_eq!(response.locks.len(), 1);
        assert!(!response.locks[0].object.is_empty());
    }
}
