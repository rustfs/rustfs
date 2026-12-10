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

//! Zero-downtime storage pool maintenance mode, configuration & preflight
//! verification, peer coordination, and nginx-style live hot-reload runtime.
//!
//! Workflow:
//! 1. Enter Maintenance Mode (`expand` or `decommission`): locks the active
//!    in-memory topology unchanged, acquires a non-renamed sidecar lockfile,
//!    and records a monotonic durable epoch in `config/pool-maintenance.json`.
//! 2. Stage updated pool configuration (editing `/etc/default/rustfs` or
//!    `RUSTFS_CONFIG_FILE` and/or starting new pool nodes).
//! 3. Run Config Check (`check_pool_config`) and Preflight Check
//!    (`preflight_pool_reload`) to validate syntax, erasure stripes, storage
//!    classes, decommission completion, disk format / deployment ID
//!    compatibility, peer reachability, clock skew, and OS file descriptor
//!    limits.
//! 4. Exit Maintenance Mode & Hot-Reload (`exit_maintenance` / `hot_reload_pools`
//!    / Linux `SIGHUP`), performing atomic RCU topology cutover with durable
//!    `pending_commit` convergence if any peer fails mid-commit — or abort
//!    cleanly via a durable inactive tombstone record.

use crate::runtime_sources::{
    AppContext, ServerContextSlot, current_app_context, current_endpoints_handle, current_notification_system,
    replace_global_app_context,
};
use crate::storage_api::pool_reload::{
    CandidateDiskFormatState, CandidateDiskProbeReport, ECStore, EndpointServerPools, NotificationSys, PeerRestClient,
    PoolGeometrySummary, SetupType, StorageError, TopologyDiff, TopologyReloadMode, TopologyTransitionKind,
    analyze_topology_transition, compute_heal_topology_fingerprint, get_global_notification_sys,
    has_decommission_target_fence_fleet_proof, read_config, save_config, summarize_endpoint_pools,
    trigger_fleet_capability_probe_refresh,
};
use futures_util::stream::{self, StreamExt};
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use rustfs_protos::proto_gen::node_service::SignalServiceResponse;
use rustfs_utils::XHost;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::Read as _;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tonic::Response;
use tracing::{error, info, warn};

const LOG_COMPONENT_POOL_RELOAD: &str = "pool_reload";
const LOG_SUBSYSTEM_MAINTENANCE: &str = "maintenance";
const EVENT_POOL_MAINTENANCE_STATE: &str = "pool_maintenance_state";
const EVENT_POOL_HOT_RELOAD: &str = "pool_hot_reload";

pub(crate) const POOL_MAINTENANCE_CONFIG_FILE: &str = "config/pool-maintenance.json";
pub(crate) const ENV_RUSTFS_CONFIG_FILE: &str = "RUSTFS_CONFIG_FILE";
const DEFAULT_LINUX_CONFIG_FILE: &str = "/etc/default/rustfs";

const PEER_OP_PROBE: &str = "probe";
const PEER_OP_SYNC_MAINTENANCE: &str = "sync_maintenance";
const PEER_OP_COMMIT: &str = "commit";

const PEER_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const JOINING_PEER_STANDBY_WAIT: Duration = Duration::from_secs(180);
const PEER_COMMIT_TIMEOUT: Duration = Duration::from_secs(210);
const ELECTED_WRITER_COMMIT_TIMEOUT: Duration = Duration::from_secs(360);
const PEER_FANOUT_CONCURRENCY: usize = 64;

const MAX_CONFIG_FILE_BYTES: u64 = 256 * 1024;
const MAX_RELOAD_ENDPOINTS: usize = 16_384;
const MAX_RELOAD_UNIQUE_HOSTS: usize = 1_024;

const CLOCK_SKEW_WARN_MS: i64 = 3_000;
const CLOCK_SKEW_FAIL_MS: i64 = 15_000;
const MIN_HARD_NOFILE: u64 = 1_024;
const RECOMMENDED_NOFILE: u64 = 65_536;

#[cfg(any(test, debug_assertions, feature = "e2e-test-hooks"))]
const ENV_TEST_FAULT_FILE: &str = "RUSTFS_TEST_POOL_RELOAD_FAULT_FILE";

#[cfg(test)]
static TEST_FORCE_PERSIST_ERROR: AtomicBool = AtomicBool::new(false);
#[cfg(test)]
static TEST_FAIL_PEER_COMMIT_HOST: LazyLock<SyncMutex<Option<String>>> = LazyLock::new(|| SyncMutex::new(None));

#[cfg(any(test, debug_assertions, feature = "e2e-test-hooks"))]
fn test_fault_enabled(tag: &str) -> bool {
    #[cfg(test)]
    if tag == "fail_persist_maintenance" && TEST_FORCE_PERSIST_ERROR.load(Ordering::Acquire) {
        return true;
    }
    let Some(path) = std::env::var_os(ENV_TEST_FAULT_FILE) else {
        return false;
    };
    let Ok(contents) = std::fs::read_to_string(path) else {
        return false;
    };
    contents
        .lines()
        .map(str::trim)
        .any(|line| !line.is_empty() && !line.starts_with('#') && line == tag)
}

#[cfg(not(any(test, debug_assertions, feature = "e2e-test-hooks")))]
fn test_fault_enabled(_tag: &str) -> bool {
    false
}

/// Optional host-lifecycle callbacks (e.g. systemd `RELOADING=1` / `READY=1`)
/// injected by the composition layer so `pool_reload` stays in the `infra` layer.
#[derive(Clone, Default)]
pub(crate) struct PoolReloadHooks {
    pub(crate) on_reload_begin: Option<Arc<dyn Fn() + Send + Sync>>,
    pub(crate) on_reload_end: Option<Arc<dyn Fn() + Send + Sync>>,
}

struct ReloadLifecycleGuard<'a> {
    hooks: &'a PoolReloadHooks,
}

impl<'a> ReloadLifecycleGuard<'a> {
    fn begin(hooks: &'a PoolReloadHooks) -> Self {
        if let Some(ref on_begin) = hooks.on_reload_begin {
            on_begin();
        }
        Self { hooks }
    }
}

impl Drop for ReloadLifecycleGuard<'_> {
    fn drop(&mut self) {
        if let Some(ref on_end) = self.hooks.on_reload_end {
            on_end();
        }
    }
}

struct OrchestrationGuard<'a> {
    flag: &'a AtomicBool,
}

impl<'a> OrchestrationGuard<'a> {
    fn try_acquire(runtime: &'a PoolReloadRuntime) -> Result<Self, PoolReloadError> {
        runtime
            .orchestration_in_progress
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .map_err(|_| {
                PoolReloadError::Conflict("another pool hot-reload orchestration is already in progress on this node".to_string())
            })?;
        Ok(Self {
            flag: &runtime.orchestration_in_progress,
        })
    }
}

impl Drop for OrchestrationGuard<'_> {
    fn drop(&mut self) {
        self.flag.store(false, Ordering::Release);
    }
}

/// Severity of an individual check item in config-check and preflight reports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CheckSeverity {
    Pass,
    Warn,
    Fail,
}

/// Structured check item returned by Config Check and Preflight APIs.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ValidationCheckItem {
    pub id: String,
    pub category: String,
    pub title: String,
    pub status: CheckSeverity,
    pub summary: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remediation: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub details: Vec<String>,
}

/// Durable record of a partially committed cluster hot-reload awaiting
/// convergence from one or more unacknowledged peers.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingReloadCommit {
    pub target_generation: u64,
    pub target_volumes: Vec<String>,
    pub mode: TopologyReloadMode,
    pub unacknowledged_peers: Vec<String>,
    pub started_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConfigFileDriftBaseline {
    pub ino: u64,
    pub len: u64,
    pub mtime_ns: i128,
    pub sha256: String,
}

/// Persisted and in-memory cluster pool maintenance state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolMaintenanceState {
    #[serde(default)]
    pub epoch: u64,
    pub active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<TopologyReloadMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entered_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entered_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub config_locked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_file_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_config_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_file_meta: Option<ConfigFileDriftBaseline>,
    #[serde(default)]
    pub locked_volumes: Vec<String>,
    #[serde(default)]
    pub locked_pools: Vec<PoolGeometrySummary>,
    pub locked_topology_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_commit: Option<PendingReloadCommit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_preflight_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_preflight_ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
}

/// Wire format for `config/pool-maintenance.json` supporting legacy active
/// records without an explicit `active` or `epoch` field alongside inactive
/// monotonic tombstones.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PersistedMaintenanceRecord {
    #[serde(default)]
    epoch: u64,
    #[serde(default = "default_true")]
    active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mode: Option<TopologyReloadMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entered_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    entered_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reason: Option<String>,
    #[serde(default)]
    config_locked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    config_file_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline_config_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    baseline_file_meta: Option<ConfigFileDriftBaseline>,
    #[serde(default)]
    locked_volumes: Vec<String>,
    #[serde(default)]
    locked_pools: Vec<PoolGeometrySummary>,
    #[serde(default)]
    locked_topology_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_commit: Option<PendingReloadCommit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_check_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_check_passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_preflight_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_preflight_ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_reload_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_reload_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

impl From<PersistedMaintenanceRecord> for PoolMaintenanceState {
    fn from(rec: PersistedMaintenanceRecord) -> Self {
        let epoch = if rec.epoch == 0 && rec.active { 1 } else { rec.epoch };
        Self {
            epoch,
            active: rec.active,
            mode: rec.mode,
            entered_at: rec.entered_at,
            entered_by: rec.entered_by,
            reason: rec.reason,
            config_locked: rec.config_locked,
            config_file_path: rec.config_file_path,
            baseline_config_sha256: rec.baseline_config_sha256,
            baseline_file_meta: rec.baseline_file_meta,
            locked_volumes: rec.locked_volumes,
            locked_pools: rec.locked_pools,
            locked_topology_generation: rec.locked_topology_generation,
            pending_commit: rec.pending_commit,
            last_check_at: rec.last_check_at,
            last_check_passed: rec.last_check_passed,
            last_preflight_at: rec.last_preflight_at,
            last_preflight_ready: rec.last_preflight_ready,
            last_reload_at: rec.last_reload_at,
            last_reload_generation: rec.last_reload_generation,
            last_error: rec.last_error,
        }
    }
}

/// Maintenance status observed on a single cluster node.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerMaintenanceStatus {
    pub endpoint: String,
    pub is_local: bool,
    pub reachable: bool,
    pub maintenance_active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_file_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_sha256: Option<String>,
    pub topology_generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Response payload for `GET /rustfs/admin/v3/pools/maintenance/status`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolMaintenanceStatusResponse {
    #[serde(default)]
    pub epoch: u64,
    pub active: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<TopologyReloadMode>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entered_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entered_by: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub config_locked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_file_path: Option<String>,
    pub config_file_exists: bool,
    pub config_file_locked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_config_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current_config_sha256: Option<String>,
    pub config_file_changed: bool,
    pub locked_volumes: Vec<String>,
    pub active_volumes: Vec<String>,
    pub active_pools: Vec<PoolGeometrySummary>,
    pub active_pool_count: usize,
    pub topology_generation: u64,
    pub deployment_id: String,
    pub process_pid: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_commit: Option<PendingReloadCommit>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_check_passed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_preflight_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_preflight_ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_reload_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    pub can_exit_maintenance: bool,
    pub ready_for_hot_reload: bool,
    pub peers: Vec<PeerMaintenanceStatus>,
}

/// Request payload for `POST /rustfs/admin/v3/pools/maintenance/enter`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EnterMaintenanceRequest {
    pub mode: TopologyReloadMode,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub config_file_path: Option<String>,
}

/// Request payload for `POST /rustfs/admin/v3/pools/maintenance/exit`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExitMaintenanceRequest {
    #[serde(default = "default_true")]
    pub apply: bool,
    #[serde(default)]
    pub force: Option<bool>,
    #[serde(default)]
    pub mode: Option<TopologyReloadMode>,
    #[serde(default)]
    pub volumes: Option<Vec<String>>,
    #[serde(default)]
    pub volumes_spec: Option<String>,
    #[serde(default)]
    pub config_file_path: Option<String>,
}

impl Default for ExitMaintenanceRequest {
    fn default() -> Self {
        Self {
            apply: true,
            force: None,
            mode: None,
            volumes: None,
            volumes_spec: None,
            config_file_path: None,
        }
    }
}

/// Request payload for `POST /rustfs/admin/v3/pools/config/check`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolConfigCheckRequest {
    #[serde(default)]
    pub mode: Option<TopologyReloadMode>,
    #[serde(default)]
    pub volumes: Option<Vec<String>>,
    #[serde(default)]
    pub volumes_spec: Option<String>,
    #[serde(default)]
    pub config_file_path: Option<String>,
}

/// Request payload for `POST /rustfs/admin/v3/pools/preflight`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolPreflightRequest {
    #[serde(default)]
    pub mode: Option<TopologyReloadMode>,
    #[serde(default)]
    pub volumes: Option<Vec<String>>,
    #[serde(default)]
    pub volumes_spec: Option<String>,
    #[serde(default)]
    pub config_file_path: Option<String>,
}

/// Request payload for `POST /rustfs/admin/v3/pools/reload`.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolReloadRequest {
    #[serde(default)]
    pub mode: Option<TopologyReloadMode>,
    #[serde(default)]
    pub volumes: Option<Vec<String>>,
    #[serde(default)]
    pub volumes_spec: Option<String>,
    #[serde(default)]
    pub config_file_path: Option<String>,
    #[serde(default)]
    pub require_maintenance: Option<bool>,
}

/// Parsed server environment configuration file (secrets are SHA-256 hashed, never stored raw).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) struct ParsedEnvConfig {
    pub(crate) source: String,
    pub(crate) config_file_path: Option<String>,
    pub(crate) config_sha256: Option<String>,
    pub(crate) volumes: Vec<String>,
    pub(crate) address: Option<String>,
    pub(crate) region: Option<String>,
    pub(crate) tls_path: Option<String>,
    pub(crate) storage_class_standard: Option<String>,
    pub(crate) storage_class_rrs: Option<String>,
    pub(crate) access_key_sha256: Option<String>,
    pub(crate) secret_key_sha256: Option<String>,
    pub(crate) parse_warnings: Vec<String>,
}

/// Report returned by `POST /rustfs/admin/v3/pools/config/check`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolConfigCheckReport {
    pub valid: bool,
    pub can_exit_maintenance: bool,
    pub checked_at: String,
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_file_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<TopologyReloadMode>,
    pub transition_kind: TopologyTransitionKind,
    pub candidate_volumes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub diff: Option<TopologyDiff>,
    pub checks: Vec<ValidationCheckItem>,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
    pub summary: String,
}

/// Per-node diagnostic snapshot gathered during `POST /rustfs/admin/v3/pools/preflight`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct NodePreflightStatus {
    pub endpoint: String,
    pub is_local: bool,
    pub reachable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_file_path: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config_matches: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maintenance_active: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub topology_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rlimit_nofile_soft: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rlimit_nofile_hard: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub clock_skew_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub formats_ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Report returned by `POST /rustfs/admin/v3/pools/preflight`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolPreflightReport {
    pub ready: bool,
    pub can_exit_maintenance: bool,
    pub ready_for_hot_reload: bool,
    pub checked_at: String,
    pub maintenance_active: bool,
    pub config_check: PoolConfigCheckReport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disk_probe: Option<CandidateDiskProbeReport>,
    pub nodes: Vec<NodePreflightStatus>,
    pub checks: Vec<ValidationCheckItem>,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
    pub summary: String,
}

/// Per-peer result recorded during 2PC hot-reload execution.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerReloadResult {
    pub endpoint: String,
    pub is_local: bool,
    pub success: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Response returned by `POST /rustfs/admin/v3/pools/maintenance/exit` and
/// `POST /rustfs/admin/v3/pools/reload`.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolHotReloadResponse {
    pub reloaded: bool,
    pub aborted: bool,
    pub maintenance_exited: bool,
    pub zero_downtime: bool,
    pub process_pid: u32,
    pub previous_generation: u64,
    pub new_generation: u64,
    pub previous_pool_count: usize,
    pub new_pool_count: usize,
    pub transition_kind: TopologyTransitionKind,
    pub active_volumes: Vec<String>,
    pub active_pools: Vec<PoolGeometrySummary>,
    pub peer_results: Vec<PeerReloadResult>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub preflight: Option<PoolPreflightReport>,
    pub message: String,
    pub completed_at: String,
}

/// Wire payload exchanged with peer nodes over authenticated `SignalService`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerProbeRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    config_file_path: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerProbeResponse {
    version: String,
    unix_time_ms: i64,
    maintenance_active: bool,
    topology_generation: u64,
    config_file_path: Option<String>,
    config_sha256: Option<String>,
    candidate_volumes: Vec<String>,
    rlimit_nofile_soft: Option<u64>,
    rlimit_nofile_hard: Option<u64>,
    #[serde(default)]
    formats_ready: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerCommitRequest {
    mode: TopologyReloadMode,
    volumes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_target_generation: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerCommitResponse {
    generation: u64,
    pool_count: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerSyncMaintenanceRequest {
    state: PoolMaintenanceState,
}

/// Error returned by pool maintenance / reload operations, preserving HTTP intent.
#[derive(Debug, Clone)]
pub(crate) enum PoolReloadError {
    NotInitialized(String),
    InvalidArgument(String),
    Conflict(String),
    PreconditionFailed(String),
    Internal(String),
}

impl std::fmt::Display for PoolReloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotInitialized(msg)
            | Self::InvalidArgument(msg)
            | Self::Conflict(msg)
            | Self::PreconditionFailed(msg)
            | Self::Internal(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for PoolReloadError {}

/// Holds an advisory lock on a dedicated, non-renamed sidecar lockfile
/// (e.g. `<dir>/.<name>.rustfs-maint.lock`) rather than the mutable environment
/// file itself, so atomic `mv tmp /etc/default/rustfs` edits and `flock -x`
/// config management tools never conflict with RustFS maintenance tracking.
struct MaintenanceConfigFileLock {
    sidecar_path: PathBuf,
    #[cfg(unix)]
    _file: std::fs::File,
}

impl MaintenanceConfigFileLock {
    fn primary_sidecar_path(config_path: &Path) -> PathBuf {
        let file_name = config_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "rustfs".to_string());
        let sidecar_name = format!(".{file_name}.rustfs-maint.lock");
        match config_path.parent() {
            Some(parent) if !parent.as_os_str().is_empty() => parent.join(sidecar_name),
            _ => PathBuf::from(sidecar_name),
        }
    }

    fn fallback_sidecar_path(config_path: &Path) -> PathBuf {
        let digest = sha256_hex(config_path.to_string_lossy().as_bytes());
        let prefix = &digest[..16.min(digest.len())];
        std::env::temp_dir().join(format!("rustfs-maint-{prefix}.lock"))
    }

    #[cfg(unix)]
    fn open_sidecar(path: &Path) -> std::io::Result<std::fs::File> {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .mode(0o600)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
    }

    fn acquire(config_path: &Path) -> Option<Self> {
        #[cfg(unix)]
        {
            let primary = Self::primary_sidecar_path(config_path);
            let (sidecar_path, file) = match Self::open_sidecar(&primary) {
                Ok(file) => (primary, file),
                Err(_) => {
                    let fallback = Self::fallback_sidecar_path(config_path);
                    let file = Self::open_sidecar(&fallback).ok()?;
                    (fallback, file)
                }
            };
            rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockExclusive)
                .ok()
                .map(|()| Self {
                    sidecar_path,
                    _file: file,
                })
        }
        #[cfg(not(unix))]
        {
            Some(Self {
                sidecar_path: Self::primary_sidecar_path(config_path),
            })
        }
    }

    #[allow(dead_code)]
    fn sidecar_path(&self) -> &Path {
        &self.sidecar_path
    }
}

#[cfg(unix)]
impl Drop for MaintenanceConfigFileLock {
    fn drop(&mut self) {
        let _ = rustix::fs::flock(&self._file, rustix::fs::FlockOperation::Unlock);
    }
}

/// Per-server runtime state supporting live pool hot-reload.
pub(crate) struct PoolReloadRuntime {
    server_ctx: Arc<ServerContextSlot>,
    server_addr: SocketAddr,
    server_address: String,
    configured_config_path: PathBuf,
    shutdown_token: CancellationToken,
    hooks: PoolReloadHooks,
    active_volumes: SyncRwLock<Vec<String>>,
    maintenance: SyncRwLock<PoolMaintenanceState>,
    config_file_lock: SyncMutex<Option<MaintenanceConfigFileLock>>,
    reload_gate: AsyncMutex<()>,
    orchestration_in_progress: AtomicBool,
}

#[derive(Default)]
struct RuntimeRegistry {
    by_slot: HashMap<usize, Arc<PoolReloadRuntime>>,
    latest_slot_key: Option<usize>,
}

static RUNTIME_REGISTRY: LazyLock<SyncRwLock<RuntimeRegistry>> = LazyLock::new(|| SyncRwLock::new(RuntimeRegistry::default()));

fn default_true() -> bool {
    true
}

fn now_rfc3339() -> String {
    OffsetDateTime::now_utc()
        .format(&Rfc3339)
        .unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_string())
}

fn now_unix_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
}

fn sha256_hex(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    faster_hex::hex_string(digest.as_slice())
}

fn query_rlimit_nofile() -> (Option<u64>, Option<u64>) {
    #[cfg(unix)]
    {
        // In `rustix::process::Rlimit`, `None` represents `RLIM_INFINITY` (`unlimited`).
        let rlim = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        (rlim.current.or(Some(u64::MAX)), rlim.maximum.or(Some(u64::MAX)))
    }
    #[cfg(not(unix))]
    {
        (None, None)
    }
}

fn resolve_startup_config_file_path() -> PathBuf {
    if let Ok(env_path) = std::env::var(ENV_RUSTFS_CONFIG_FILE) {
        let trimmed = env_path.trim();
        if !trimmed.is_empty() {
            return PathBuf::from(trimmed);
        }
    }
    PathBuf::from(DEFAULT_LINUX_CONFIG_FILE)
}

/// Strictly enforce that callers cannot redirect config reads/hashes to arbitrary
/// filesystem paths (`R-P0-2`). Passing `None`, `""`, or the exact configured
/// `RUSTFS_CONFIG_FILE` path is allowed seamlessly; any other path is rejected.
fn validate_caller_config_file_path<'a>(
    runtime: &'a PoolReloadRuntime,
    explicit: Option<&str>,
) -> Result<&'a Path, PoolReloadError> {
    if let Some(supplied) = explicit.map(str::trim).filter(|p| !p.is_empty())
        && Path::new(supplied) != runtime.configured_config_path.as_path()
    {
        return Err(PoolReloadError::InvalidArgument(
            "custom configFilePath override is not permitted; server only reads its configured RUSTFS_CONFIG_FILE".to_string(),
        ));
    }
    Ok(runtime.configured_config_path.as_path())
}

fn open_regular_config_file_sync(path: &Path) -> Result<(std::fs::File, std::fs::Metadata), String> {
    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .map_err(|err| format!("failed to open configuration file `{}`: {err}", path.display()))?
    };
    #[cfg(not(unix))]
    let file = std::fs::OpenOptions::new()
        .read(true)
        .open(path)
        .map_err(|err| format!("failed to open configuration file `{}`: {err}", path.display()))?;

    let meta = file
        .metadata()
        .map_err(|err| format!("failed to stat configuration file `{}`: {err}", path.display()))?;
    if !meta.is_file() {
        return Err(format!("configuration path `{}` is not a regular file", path.display()));
    }
    if meta.len() > MAX_CONFIG_FILE_BYTES {
        return Err(format!(
            "configuration file `{}` exceeds maximum allowed size ({} KiB)",
            path.display(),
            MAX_CONFIG_FILE_BYTES / 1024
        ));
    }
    Ok((file, meta))
}

fn read_regular_config_bytes_sync(path: &Path) -> Result<(Vec<u8>, ConfigFileDriftBaseline), String> {
    let (file, meta) = open_regular_config_file_sync(path)?;
    let mut limited = file.take(MAX_CONFIG_FILE_BYTES + 1);
    let mut buf = Vec::with_capacity(usize::try_from(meta.len().min(MAX_CONFIG_FILE_BYTES)).unwrap_or(4096));
    limited
        .read_to_end(&mut buf)
        .map_err(|err| format!("failed to read configuration file `{}`: {err}", path.display()))?;
    if buf.len() as u64 > MAX_CONFIG_FILE_BYTES {
        return Err(format!(
            "configuration file `{}` exceeds maximum allowed size ({} KiB)",
            path.display(),
            MAX_CONFIG_FILE_BYTES / 1024
        ));
    }
    let sha = sha256_hex(&buf);
    #[cfg(unix)]
    let ino = {
        use std::os::unix::fs::MetadataExt as _;
        meta.ino()
    };
    #[cfg(not(unix))]
    let ino = 0u64;
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0i128, |d| i128::try_from(d.as_nanos()).unwrap_or(i128::MAX));
    let baseline = ConfigFileDriftBaseline {
        ino,
        len: buf.len() as u64,
        mtime_ns,
        sha256: sha,
    };
    Ok((buf, baseline))
}

fn inspect_config_file_sync(path: &Path) -> (bool, Option<ConfigFileDriftBaseline>) {
    match read_regular_config_bytes_sync(path) {
        Ok((_, baseline)) => (true, Some(baseline)),
        Err(_) => (false, None),
    }
}

async fn inspect_config_file_async(path: PathBuf) -> (bool, Option<ConfigFileDriftBaseline>) {
    tokio::task::spawn_blocking(move || inspect_config_file_sync(&path))
        .await
        .unwrap_or((false, None))
}

fn read_and_parse_config_file_sync(path: &Path) -> Result<ParsedEnvConfig, String> {
    let (bytes, _) = read_regular_config_bytes_sync(path)?;
    let content =
        std::str::from_utf8(&bytes).map_err(|_| format!("configuration file `{}` is not valid UTF-8", path.display()))?;
    parse_env_config_content(content, Some(path))
}

async fn read_and_parse_config_file_async(path: PathBuf) -> Result<ParsedEnvConfig, String> {
    tokio::task::spawn_blocking(move || read_and_parse_config_file_sync(&path))
        .await
        .map_err(|_| "configuration file reader task failed".to_string())?
}

/// Split a shell-like `RUSTFS_VOLUMES` value into volume arguments, respecting
/// single and double quotes while ignoring empty tokens.
pub(crate) fn split_volumes_spec(raw: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut quote: Option<char> = None;
    let mut chars = raw.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some(q) => {
                if ch == '\\' && q == '"' {
                    if let Some(escaped) = chars.next() {
                        current.push(escaped);
                    } else {
                        return Err("unterminated escape sequence in volumes specification".to_string());
                    }
                } else if ch == q {
                    quote = None;
                } else {
                    current.push(ch);
                }
            }
            None => match ch {
                '\'' | '"' => {
                    quote = Some(ch);
                }
                c if c.is_whitespace() => {
                    if !current.is_empty() {
                        tokens.push(std::mem::take(&mut current));
                    }
                }
                '#' if current.is_empty() => {
                    // Inline trailing comment outside quotes.
                    break;
                }
                c => current.push(c),
            },
        }
    }

    if let Some(q) = quote {
        return Err(format!("unclosed quote `{q}` in volumes specification"));
    }
    if !current.is_empty() {
        tokens.push(current);
    }
    Ok(tokens)
}

fn unquote_env_value(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(String::new());
    }
    let first = trimmed.chars().next();
    if matches!(first, Some('"') | Some('\'')) {
        let q = first.unwrap_or('"');
        if trimmed.len() < 2 || !trimmed.ends_with(q) {
            return Err(format!("unclosed {q} quote in configuration value"));
        }
        let inner = &trimmed[1..trimmed.len() - 1];
        if q == '"' {
            let mut out = String::with_capacity(inner.len());
            let mut chars = inner.chars();
            while let Some(c) = chars.next() {
                if c == '\\' {
                    if let Some(next) = chars.next() {
                        out.push(next);
                    } else {
                        return Err("trailing backslash escape in double-quoted value".to_string());
                    }
                } else {
                    out.push(c);
                }
            }
            return Ok(out);
        }
        return Ok(inner.to_string());
    }
    Ok(trimmed.to_string())
}

fn strip_export_prefix(line: &str) -> &str {
    let trimmed = line.trim_start();
    if let Some(rest) = trimmed.strip_prefix("export")
        && rest.starts_with([' ', '\t'])
    {
        return rest.trim_start();
    }
    trimmed
}

/// Parse a Linux systemd `EnvironmentFile` (e.g. `/etc/default/rustfs`) into a
/// sanitized [`ParsedEnvConfig`] without storing or echoing raw credentials.
pub(crate) fn parse_env_config_content(content: &str, path: Option<&Path>) -> Result<ParsedEnvConfig, String> {
    let normalized = content.strip_prefix('\u{feff}').unwrap_or(content);
    let mut vars: HashMap<String, String> = HashMap::new();
    let mut warnings = Vec::new();
    let mut logical_lines: Vec<(usize, String)> = Vec::new();
    let mut pending = String::new();
    let mut start_line = 1usize;
    let mut active_quote: Option<char> = None;

    for (idx, raw_line) in normalized.split('\n').enumerate() {
        let line_no = idx + 1;
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        if pending.is_empty() && active_quote.is_none() {
            let trimmed_start = line.trim_start();
            if trimmed_start.is_empty() || trimmed_start.starts_with('#') {
                continue;
            }
            start_line = line_no;
        }

        let segment = if !pending.is_empty() && (active_quote.is_none() || pending.ends_with([' ', '\t'])) {
            line.trim_start()
        } else {
            line
        };

        let mut chars = segment.chars().peekable();
        let mut continued = false;
        while let Some(ch) = chars.next() {
            match active_quote {
                Some('\'') => {
                    if ch == '\'' {
                        active_quote = None;
                    }
                    pending.push(ch);
                }
                Some('"') => {
                    if ch == '\\' {
                        if chars.peek().is_none() {
                            continued = true;
                            break;
                        }
                        pending.push(ch);
                        if let Some(next_ch) = chars.next() {
                            pending.push(next_ch);
                        }
                    } else {
                        if ch == '"' {
                            active_quote = None;
                        }
                        pending.push(ch);
                    }
                }
                _ => {
                    if ch == '\\' && chars.peek().is_none() {
                        continued = true;
                        if !pending.ends_with([' ', '\t', '=']) {
                            pending.push(' ');
                        }
                        break;
                    } else if ch == '\'' || ch == '"' {
                        active_quote = Some(ch);
                        pending.push(ch);
                    } else if ch == '#' && (pending.is_empty() || pending.ends_with([' ', '\t'])) {
                        // Unquoted inline comment (` #...` or `\t#...`) after unquoted or quoted values.
                        break;
                    } else {
                        pending.push(ch);
                    }
                }
            }
        }

        if !continued && active_quote.is_none() {
            let finished = std::mem::take(&mut pending);
            if !finished.trim().is_empty() {
                logical_lines.push((start_line, finished));
            }
        } else if active_quote.is_some() && !continued {
            pending.push('\n');
        }
    }

    if active_quote.is_some() {
        return Err(format!("unclosed quote in configuration value starting at line {start_line}"));
    }
    if !pending.trim().is_empty() {
        logical_lines.push((start_line, pending));
    }

    for (line_no, line) in logical_lines {
        let stripped = strip_export_prefix(&line);
        let Some((raw_key, raw_val)) = stripped.split_once('=') else {
            return Err(format!("invalid configuration syntax at line {line_no}: expected KEY=VALUE"));
        };
        let key = raw_key.trim();
        let valid_key = !key.is_empty()
            && key.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            && key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
        if !valid_key {
            // Never echo raw key text into error messages (`R-P0-2`).
            return Err(format!("invalid environment key syntax at line {line_no}"));
        }
        let val = unquote_env_value(raw_val).map_err(|err| format!("line {line_no} ({key}): {err}"))?;
        if vars.insert(key.to_string(), val).is_some() {
            warnings.push(format!("duplicate key `{key}` at line {line_no}; later value overrides earlier value"));
        }
    }

    let raw_volumes = vars
        .get("RUSTFS_VOLUMES")
        .or_else(|| vars.get("MINIO_VOLUMES"))
        .cloned()
        .unwrap_or_default();
    let volumes = split_volumes_spec(&raw_volumes)?;

    let hashed_ak = vars
        .get("RUSTFS_ACCESS_KEY")
        .or_else(|| vars.get("MINIO_ROOT_USER"))
        .filter(|v| !v.is_empty())
        .map(|v| sha256_hex(v.as_bytes()));
    let hashed_sk = vars
        .get("RUSTFS_SECRET_KEY")
        .or_else(|| vars.get("MINIO_ROOT_PASSWORD"))
        .filter(|v| !v.is_empty())
        .map(|v| sha256_hex(v.as_bytes()));

    Ok(ParsedEnvConfig {
        source: path
            .map(|p| format!("config_file:{}", p.display()))
            .unwrap_or_else(|| "config_file".to_string()),
        config_file_path: path.map(|p| p.display().to_string()),
        config_sha256: Some(sha256_hex(content.as_bytes())),
        volumes,
        address: vars.get("RUSTFS_ADDRESS").cloned(),
        region: vars.get("RUSTFS_REGION").cloned(),
        tls_path: vars.get("RUSTFS_TLS_PATH").cloned(),
        storage_class_standard: vars.get("RUSTFS_STORAGE_CLASS_STANDARD").cloned(),
        storage_class_rrs: vars.get("RUSTFS_STORAGE_CLASS_RRS").cloned(),
        access_key_sha256: hashed_ak,
        secret_key_sha256: hashed_sk,
        parse_warnings: warnings,
    })
}

/// Estimate upper-bound endpoint count from `{a...b}` brace ranges before invoking
/// `EndpointServerPools::from_volumes`, blocking exponential expansion DoS (`R-P2-5`).
fn estimate_volume_expansion_count(volumes: &[String]) -> Result<usize, String> {
    let mut total = 0usize;
    for spec in volumes {
        let mut pool_product = 1usize;
        let mut rest = spec.as_str();
        while let Some(open_idx) = rest.find('{') {
            let after_open = &rest[open_idx + 1..];
            let Some(close_idx) = after_open.find('}') else {
                break;
            };
            let inside = &after_open[..close_idx];
            if let Some((start_str, end_str)) = inside.split_once("...")
                && let (Ok(start), Ok(end)) = (start_str.trim().parse::<u64>(), end_str.trim().parse::<u64>())
            {
                let span = end.abs_diff(start).saturating_add(1);
                let span_usize = usize::try_from(span).unwrap_or(usize::MAX);
                pool_product = pool_product.saturating_mul(span_usize);
                if pool_product > MAX_RELOAD_ENDPOINTS {
                    return Err(format!(
                        "volume specification `{spec}` expands beyond maximum allowed endpoint count ({MAX_RELOAD_ENDPOINTS})"
                    ));
                }
            }
            rest = &after_open[close_idx + 1..];
        }
        total = total.saturating_add(pool_product);
        if total > MAX_RELOAD_ENDPOINTS {
            return Err(format!(
                "candidate configuration exceeds maximum allowed endpoint count ({MAX_RELOAD_ENDPOINTS})"
            ));
        }
    }
    Ok(total)
}

fn is_link_local_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => v4.is_link_local(),
        IpAddr::V6(v6) => (v6.segments()[0] & 0xffc0) == 0xfe80,
    }
}

fn host_is_link_local(host_str: &str) -> bool {
    let trimmed = host_str.trim().trim_start_matches('[').trim_end_matches(']');
    trimmed.parse::<IpAddr>().is_ok_and(is_link_local_ip)
}

fn endpoints_use_link_local(endpoints: &EndpointServerPools) -> bool {
    endpoints.as_ref().iter().any(|pool| {
        pool.endpoints
            .as_ref()
            .iter()
            .filter_map(|ep| ep.url.host_str())
            .any(host_is_link_local)
    })
}

fn active_distributed_scheme(endpoints: &EndpointServerPools) -> Option<String> {
    for pool in endpoints.as_ref() {
        for ep in pool.endpoints.as_ref() {
            let scheme = ep.url.scheme();
            if matches!(scheme, "http" | "https") {
                return Some(scheme.to_string());
            }
        }
    }
    None
}

fn collect_active_remote_hosts(endpoints: &EndpointServerPools) -> HashSet<String> {
    let mut hosts = HashSet::new();
    for pool in endpoints.as_ref() {
        for ep in pool.endpoints.as_ref() {
            if !ep.is_local {
                let grid_host = ep.grid_host();
                if !grid_host.is_empty() {
                    hosts.insert(grid_host);
                }
                let host_port = ep.host_port();
                if !host_port.is_empty() {
                    hosts.insert(host_port);
                }
            }
        }
    }
    hosts
}

async fn evict_unverified_candidate_peer(grid_host: &str, host_port: &str, active_hosts: &HashSet<String>) {
    if active_hosts.contains(grid_host) || active_hosts.contains(host_port) {
        return;
    }
    if !grid_host.is_empty() {
        rustfs_protos::evict_failed_connection_with_log_level(grid_host, rustfs_common::ConnectionEvictionLogLevel::Debug).await;
    }
    if !host_port.is_empty() && host_port != grid_host {
        rustfs_protos::evict_failed_connection_with_log_level(host_port, rustfs_common::ConnectionEvictionLogLevel::Debug).await;
    }
}

fn is_unsupported_fs_type(fs_type: &str) -> bool {
    let normalized = fs_type.trim().to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "nfs" | "cifs" | "smb2" | "fuse" | "fuseblk" | "overlayfs" | "9p" | "v9fs" | "ceph" | "glusterfs" | "gfs" | "gfs2"
    ) || normalized.starts_with("fuse.")
}

/// Register a server runtime so Admin APIs, peer signals, and `SIGHUP` can
/// inspect maintenance state and execute zero-downtime pool hot-reloads.
pub(crate) fn register_runtime(
    server_ctx: Arc<ServerContextSlot>,
    server_addr: SocketAddr,
    server_address: String,
    initial_volumes: Vec<String>,
    shutdown_token: CancellationToken,
    hooks: PoolReloadHooks,
) {
    let slot_key = Arc::as_ptr(&server_ctx) as usize;
    let runtime = Arc::new(PoolReloadRuntime {
        server_ctx,
        server_addr,
        server_address,
        configured_config_path: resolve_startup_config_file_path(),
        shutdown_token,
        hooks,
        active_volumes: SyncRwLock::new(initial_volumes),
        maintenance: SyncRwLock::new(PoolMaintenanceState::default()),
        config_file_lock: SyncMutex::new(None),
        reload_gate: AsyncMutex::new(()),
        orchestration_in_progress: AtomicBool::new(false),
    });

    let mut reg = RUNTIME_REGISTRY.write();
    reg.by_slot.insert(slot_key, runtime);
    reg.latest_slot_key = Some(slot_key);
}

/// Remove a server runtime on shutdown.
pub(crate) fn unregister_runtime(server_ctx: &Arc<ServerContextSlot>) {
    let slot_key = Arc::as_ptr(server_ctx) as usize;
    let mut reg = RUNTIME_REGISTRY.write();
    reg.by_slot.remove(&slot_key);
    if reg.latest_slot_key == Some(slot_key) {
        reg.latest_slot_key = reg.by_slot.keys().next().copied();
    }
}

fn resolve_runtime(slot: Option<&Arc<ServerContextSlot>>) -> Result<Arc<PoolReloadRuntime>, PoolReloadError> {
    let reg = RUNTIME_REGISTRY.read();
    if let Some(slot) = slot {
        let key = Arc::as_ptr(slot) as usize;
        if let Some(rt) = reg.by_slot.get(&key) {
            return Ok(rt.clone());
        }
    }
    if let Some(latest_key) = reg.latest_slot_key
        && let Some(rt) = reg.by_slot.get(&latest_key)
    {
        return Ok(rt.clone());
    }
    Err(PoolReloadError::NotInitialized("pool hot-reload runtime is not initialized".to_string()))
}

/// Fast synchronous check of in-memory maintenance mode for the given server slot.
#[allow(dead_code)]
pub(crate) fn active_maintenance_mode_for_slot(slot: Option<&Arc<ServerContextSlot>>) -> Option<TopologyReloadMode> {
    let rt = resolve_runtime(slot).ok()?;
    let state = rt.maintenance.read();
    if state.active { state.mode } else { None }
}

/// Reconcile local maintenance state with durable `config/pool-maintenance.json`
/// by monotonic `epoch`, returning the active [`TopologyReloadMode`] if active.
pub(crate) async fn active_maintenance_mode_reconciled(slot: Option<&Arc<ServerContextSlot>>) -> Option<TopologyReloadMode> {
    let rt = resolve_runtime(slot).ok()?;
    if let Ok(store) = resolve_store(&rt) {
        reconcile_maintenance_state_from_store(&rt, &store).await;
    }
    let state = rt.maintenance.read();
    if state.active { state.mode } else { None }
}

fn resolve_store(runtime: &PoolReloadRuntime) -> Result<Arc<ECStore>, PoolReloadError> {
    runtime
        .server_ctx
        .installed_object_store()
        .or_else(|| current_app_context().map(|ctx| ctx.object_store()))
        .ok_or_else(|| PoolReloadError::NotInitialized("object store is not initialized".to_string()))
}

fn resolve_app_context(runtime: &PoolReloadRuntime) -> Result<Arc<AppContext>, PoolReloadError> {
    runtime
        .server_ctx
        .installed_app_context()
        .or_else(current_app_context)
        .ok_or_else(|| PoolReloadError::NotInitialized("application context is not initialized".to_string()))
}

fn resolve_active_endpoints(store: &ECStore) -> EndpointServerPools {
    let from_pools: Vec<_> = store.pools.iter().map(|pool| pool.endpoints.clone()).collect();
    if !from_pools.is_empty() {
        return EndpointServerPools::from(from_pools);
    }
    current_endpoints_handle().unwrap_or_default()
}

fn active_volumes_from_runtime(runtime: &PoolReloadRuntime, endpoints: &EndpointServerPools) -> Vec<String> {
    let vols = runtime.active_volumes.read().clone();
    if !vols.is_empty() {
        return vols;
    }
    endpoints.as_ref().iter().map(|pool| pool.cmd_line.clone()).collect()
}

async fn load_persisted_maintenance_state(store: &Arc<ECStore>) -> Option<PoolMaintenanceState> {
    match read_config(store.clone(), POOL_MAINTENANCE_CONFIG_FILE).await {
        Ok(bytes) => serde_json::from_slice::<PersistedMaintenanceRecord>(&bytes)
            .ok()
            .map(PoolMaintenanceState::from),
        Err(_) => None,
    }
}

async fn save_persisted_maintenance_state(store: &Arc<ECStore>, state: &PoolMaintenanceState) -> Result<(), PoolReloadError> {
    if test_fault_enabled("fail_persist_maintenance") {
        return Err(PoolReloadError::Internal(
            "injected pool maintenance state persistence failure".to_string(),
        ));
    }
    let payload = serde_json::to_vec(state)
        .map_err(|err| PoolReloadError::Internal(format!("failed to serialize pool maintenance state: {err}")))?;
    save_config(store.clone(), POOL_MAINTENANCE_CONFIG_FILE, payload)
        .await
        .map_err(|err| PoolReloadError::Internal(format!("failed to persist pool maintenance state: {err}")))
}

fn sync_local_sidecar_lock(runtime: &PoolReloadRuntime, active: bool) {
    let mut guard = runtime.config_file_lock.lock();
    if active {
        if guard.is_none() {
            let cfg_path = runtime.configured_config_path.clone();
            *guard = MaintenanceConfigFileLock::acquire(&cfg_path);
        }
    } else {
        *guard = None;
    }
}

/// Reconcile in-memory maintenance state with durable `config/pool-maintenance.json`
/// strictly by monotonic `epoch` so older records never resurrect after abort/exit
/// while restarted nodes immediately adopt active cluster maintenance state.
async fn reconcile_maintenance_state_from_store(runtime: &PoolReloadRuntime, store: &Arc<ECStore>) {
    let Some(mut persisted) = load_persisted_maintenance_state(store).await else {
        return;
    };
    persisted.config_file_path = Some(runtime.configured_config_path.display().to_string());
    let should_adopt = {
        let local = runtime.maintenance.read();
        persisted.epoch > local.epoch || (local.epoch == 0 && persisted.active && !local.active)
    };
    if should_adopt {
        let active = persisted.active;
        *runtime.maintenance.write() = persisted;
        sync_local_sidecar_lock(runtime, active);
    }
}

fn next_maintenance_epoch(runtime: &PoolReloadRuntime, persisted: Option<&PoolMaintenanceState>) -> u64 {
    let local_epoch = runtime.maintenance.read().epoch;
    let persisted_epoch = persisted.map_or(0, |s| s.epoch);
    local_epoch.max(persisted_epoch).saturating_add(1)
}

/// Build authenticated peer clients for all unique non-local hosts referenced in
/// `endpoints`, reusing live clients from `NotificationSys` when available.
/// Returns `(host_port, grid_host, PeerRestClient)`.
fn build_peer_clients_for_endpoints(
    endpoints: &EndpointServerPools,
    notification_sys: Option<&Arc<NotificationSys>>,
) -> Vec<(String, String, PeerRestClient)> {
    let mut seen = BTreeSet::new();
    let mut clients = Vec::new();

    for pool in endpoints.as_ref() {
        for ep in pool.endpoints.as_ref() {
            if ep.is_local {
                continue;
            }
            let grid_host = ep.grid_host();
            let host_port = ep.host_port();
            if grid_host.is_empty() || !seen.insert(grid_host.clone()) {
                continue;
            }
            if let Some(existing) = notification_sys.and_then(|ns| ns.peer_client_for_grid_host(&grid_host)) {
                clients.push((host_port, grid_host, existing));
                continue;
            }
            if let Ok(parsed) = url::Url::parse(&grid_host)
                && let Some(host_val) = parsed.host()
            {
                let port = parsed.port_or_known_default().unwrap_or(9000);
                let name = match host_val {
                    url::Host::Domain(d) => d.to_string(),
                    url::Host::Ipv4(ip) => ip.to_string(),
                    url::Host::Ipv6(ip) => ip.to_string(),
                };
                let xhost = XHost {
                    name,
                    port,
                    is_port_set: parsed.port().is_some(),
                };
                let client = PeerRestClient::new(xhost, grid_host.clone());
                clients.push((host_port, grid_host, client));
            }
        }
    }
    clients
}

async fn local_probe_response(runtime: &PoolReloadRuntime) -> PeerProbeResponse {
    let state = runtime.maintenance.read().clone();
    let store_gen = resolve_store(runtime).map_or(0, |s| s.topology_generation());
    let cfg_path = runtime.configured_config_path.clone();
    let (config_file_path, config_sha256, candidate_volumes) = tokio::task::spawn_blocking(move || {
        if !cfg_path.exists() {
            return (Some(cfg_path.display().to_string()), None, Vec::new());
        }
        match read_and_parse_config_file_sync(&cfg_path) {
            Ok(parsed) => (parsed.config_file_path, parsed.config_sha256, parsed.volumes),
            Err(_) => {
                let (_, baseline) = inspect_config_file_sync(&cfg_path);
                (Some(cfg_path.display().to_string()), baseline.map(|b| b.sha256), Vec::new())
            }
        }
    })
    .await
    .unwrap_or((None, None, Vec::new()));

    let (rlimit_soft, rlimit_hard) = query_rlimit_nofile();
    let formats_ready = resolve_store(runtime).is_ok()
        || runtime
            .server_ctx
            .bootstrap_target()
            .is_some_and(|target| target.is_startup_formats_ready());

    PeerProbeResponse {
        version: crate::version::get_version(),
        unix_time_ms: now_unix_ms(),
        maintenance_active: state.active,
        topology_generation: store_gen,
        config_file_path,
        config_sha256,
        candidate_volumes,
        rlimit_nofile_soft: rlimit_soft,
        rlimit_nofile_hard: rlimit_hard,
        formats_ready,
    }
}

async fn sync_maintenance_to_peers(
    endpoints: &EndpointServerPools,
    state: &PoolMaintenanceState,
) -> Vec<(String, Result<(), String>)> {
    let notification_sys = current_notification_system().or_else(get_global_notification_sys);
    let peers = build_peer_clients_for_endpoints(endpoints, notification_sys.as_ref());
    if peers.is_empty() {
        return Vec::new();
    }
    let mut sanitized_state = state.clone();
    sanitized_state.config_file_path = None;
    let payload = match serde_json::to_string(&PeerSyncMaintenanceRequest { state: sanitized_state }) {
        Ok(p) => p,
        Err(err) => return vec![("local".to_string(), Err(err.to_string()))],
    };

    let futs = peers.into_iter().map(|(host, _grid_host, client)| {
        let payload = payload.clone();
        async move {
            let res = timeout(PEER_RPC_TIMEOUT, client.pool_reload_signal(PEER_OP_SYNC_MAINTENANCE, &payload, false)).await;
            match res {
                Ok(Ok(_)) => (host, Ok(())),
                Ok(Err(err)) => (host, Err(err.to_string())),
                Err(_) => (host, Err("peer maintenance sync timed out".to_string())),
            }
        }
    });
    stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await
}

/// Return current cluster maintenance status, locked in-memory topology, and
/// on-disk configuration drift status.
pub(crate) async fn get_maintenance_status(
    slot: Option<&Arc<ServerContextSlot>>,
) -> Result<PoolMaintenanceStatusResponse, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let store = resolve_store(&runtime)?;
    reconcile_maintenance_state_from_store(&runtime, &store).await;

    let endpoints = resolve_active_endpoints(&store);
    let pool_meta = store.pool_meta.read().await.clone();

    let state = runtime.maintenance.read().clone();
    let cfg_path = runtime.configured_config_path.clone();
    let (config_file_exists, current_meta) = inspect_config_file_async(cfg_path.clone()).await;
    let current_config_sha256 = current_meta.as_ref().map(|m| m.sha256.clone());
    let config_file_changed = state.active
        && match (&state.baseline_file_meta, &current_meta) {
            (Some(base), Some(cur)) => base != cur,
            _ => {
                state.baseline_config_sha256.is_some()
                    && current_config_sha256.is_some()
                    && state.baseline_config_sha256 != current_config_sha256
            }
        };
    let config_file_locked = runtime.config_file_lock.lock().is_some();

    let active_volumes = active_volumes_from_runtime(&runtime, &endpoints);
    let active_pools = summarize_endpoint_pools(&endpoints, Some(&pool_meta));
    let local_gen = store.topology_generation();

    let mut peers = vec![PeerMaintenanceStatus {
        endpoint: runtime.server_address.clone(),
        is_local: true,
        reachable: true,
        maintenance_active: state.active,
        config_file_path: Some(cfg_path.display().to_string()),
        config_sha256: current_config_sha256.clone(),
        topology_generation: local_gen,
        error: None,
    }];

    let notification_sys = current_notification_system().or_else(get_global_notification_sys);
    let remote_clients = build_peer_clients_for_endpoints(&endpoints, notification_sys.as_ref());
    if !remote_clients.is_empty() {
        let probe_req = serde_json::to_string(&PeerProbeRequest::default()).unwrap_or_else(|_| "{}".to_string());
        let futs = remote_clients
            .into_iter()
            .enumerate()
            .map(|(idx, (host, _grid_host, client))| {
                let probe_req = probe_req.clone();
                async move {
                    let status = match timeout(PEER_RPC_TIMEOUT, client.pool_reload_signal(PEER_OP_PROBE, &probe_req, true)).await
                    {
                        Ok(Ok(Some(raw))) => match serde_json::from_str::<PeerProbeResponse>(&raw) {
                            Ok(resp) => PeerMaintenanceStatus {
                                endpoint: host,
                                is_local: false,
                                reachable: true,
                                maintenance_active: resp.maintenance_active,
                                config_file_path: resp.config_file_path,
                                config_sha256: resp.config_sha256,
                                topology_generation: resp.topology_generation,
                                error: None,
                            },
                            Err(err) => PeerMaintenanceStatus {
                                endpoint: host,
                                is_local: false,
                                reachable: true,
                                maintenance_active: false,
                                config_file_path: None,
                                config_sha256: None,
                                topology_generation: 0,
                                error: Some(format!("invalid peer probe payload: {err}")),
                            },
                        },
                        Ok(Ok(None)) => PeerMaintenanceStatus {
                            endpoint: host,
                            is_local: false,
                            reachable: true,
                            maintenance_active: false,
                            config_file_path: None,
                            config_sha256: None,
                            topology_generation: 0,
                            error: Some("peer returned empty maintenance probe response".to_string()),
                        },
                        Ok(Err(err)) => PeerMaintenanceStatus {
                            endpoint: host,
                            is_local: false,
                            reachable: false,
                            maintenance_active: false,
                            config_file_path: None,
                            config_sha256: None,
                            topology_generation: 0,
                            error: Some(err.to_string()),
                        },
                        Err(_) => PeerMaintenanceStatus {
                            endpoint: host,
                            is_local: false,
                            reachable: false,
                            maintenance_active: false,
                            config_file_path: None,
                            config_sha256: None,
                            topology_generation: 0,
                            error: Some("peer probe timed out".to_string()),
                        },
                    };
                    (idx, status)
                }
            });
        let mut remote_statuses: Vec<(usize, PeerMaintenanceStatus)> =
            stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
        remote_statuses.sort_by_key(|(idx, _)| *idx);
        peers.extend(remote_statuses.into_iter().map(|(_, s)| s));
    }

    let has_pending_commit = state.pending_commit.is_some();
    let can_exit_maintenance = state.active && (has_pending_commit || state.last_check_passed.unwrap_or(false));
    let ready_for_hot_reload = state.active && (has_pending_commit || state.last_preflight_ready.unwrap_or(false));

    Ok(PoolMaintenanceStatusResponse {
        epoch: state.epoch,
        active: state.active,
        mode: state.mode,
        entered_at: state.entered_at,
        entered_by: state.entered_by,
        reason: state.reason,
        config_locked: state.config_locked,
        config_file_path: Some(cfg_path.display().to_string()),
        config_file_exists,
        config_file_locked,
        baseline_config_sha256: state.baseline_config_sha256,
        current_config_sha256,
        config_file_changed,
        locked_volumes: state.locked_volumes,
        active_volumes,
        active_pool_count: active_pools.len(),
        active_pools,
        topology_generation: local_gen,
        deployment_id: store.id.to_string(),
        process_pid: std::process::id(),
        pending_commit: state.pending_commit,
        last_check_at: state.last_check_at,
        last_check_passed: state.last_check_passed,
        last_preflight_at: state.last_preflight_at,
        last_preflight_ready: state.last_preflight_ready,
        last_reload_at: state.last_reload_at,
        last_reload_generation: state.last_reload_generation,
        last_error: state.last_error,
        can_exit_maintenance,
        ready_for_hot_reload,
        peers,
    })
}

/// Phase 1: Enter cluster Maintenance Mode (`expand` or `decommission`), locking
/// the active topology in memory and pinning the on-disk config baseline.
pub(crate) async fn enter_maintenance(
    slot: Option<&Arc<ServerContextSlot>>,
    req: EnterMaintenanceRequest,
    actor: String,
) -> Result<PoolMaintenanceStatusResponse, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let cfg_path = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?.to_path_buf();

    let _gate = runtime.reload_gate.lock().await;
    let store = resolve_store(&runtime)?;
    let persisted = load_persisted_maintenance_state(&store).await;
    if let Some(ref persisted_state) = persisted
        && (persisted_state.epoch > runtime.maintenance.read().epoch
            || (runtime.maintenance.read().epoch == 0 && persisted_state.active))
    {
        let active = persisted_state.active;
        *runtime.maintenance.write() = persisted_state.clone();
        sync_local_sidecar_lock(&runtime, active);
    }

    let endpoints = resolve_active_endpoints(&store);
    if endpoints.legacy() {
        return Err(PoolReloadError::InvalidArgument(
            "pool maintenance hot-reload is not supported on legacy single-drive deployments".to_string(),
        ));
    }

    if runtime.maintenance.read().active {
        let current_mode = runtime.maintenance.read().mode;
        if current_mode == Some(req.mode) && runtime.maintenance.read().pending_commit.is_none() {
            drop(_gate);
            return get_maintenance_status(slot).await;
        }
        return Err(PoolReloadError::Conflict(format!(
            "cluster is already in pool maintenance mode ({})",
            current_mode.map_or("unknown", TopologyReloadMode::as_str)
        )));
    }

    if store.is_rebalance_started().await {
        return Err(PoolReloadError::Conflict(
            "cannot enter pool maintenance mode while a pool rebalance is in progress; stop or finish rebalance first"
                .to_string(),
        ));
    }

    if req.mode == TopologyReloadMode::Expand && store.is_decommission_running().await {
        return Err(PoolReloadError::Conflict(
            "cannot enter pool expansion maintenance mode while a pool decommission is actively running".to_string(),
        ));
    }

    let pool_meta = store.pool_meta.read().await.clone();
    let active_volumes = active_volumes_from_runtime(&runtime, &endpoints);
    let active_pools = summarize_endpoint_pools(&endpoints, Some(&pool_meta));

    let (_exists, baseline_meta) = inspect_config_file_async(cfg_path.clone()).await;
    let baseline_sha = baseline_meta.as_ref().map(|m| m.sha256.clone());
    let lock_path = cfg_path.clone();
    let file_lock = tokio::task::spawn_blocking(move || MaintenanceConfigFileLock::acquire(&lock_path))
        .await
        .ok()
        .flatten();

    let next_epoch = next_maintenance_epoch(&runtime, persisted.as_ref());
    let next_state = PoolMaintenanceState {
        epoch: next_epoch,
        active: true,
        mode: Some(req.mode),
        entered_at: Some(now_rfc3339()),
        entered_by: Some(actor.clone()),
        reason: req.reason.clone().filter(|r| !r.trim().is_empty()),
        config_locked: true,
        config_file_path: Some(cfg_path.display().to_string()),
        baseline_config_sha256: baseline_sha,
        baseline_file_meta: baseline_meta,
        locked_volumes: active_volumes,
        locked_pools: active_pools,
        locked_topology_generation: store.topology_generation(),
        pending_commit: None,
        last_check_at: None,
        last_check_passed: None,
        last_preflight_at: None,
        last_preflight_ready: None,
        last_reload_at: runtime.maintenance.read().last_reload_at.clone(),
        last_reload_generation: runtime.maintenance.read().last_reload_generation,
        last_error: None,
    };

    save_persisted_maintenance_state(&store, &next_state).await?;
    *runtime.maintenance.write() = next_state.clone();
    *runtime.config_file_lock.lock() = file_lock;

    let peer_sync = sync_maintenance_to_peers(&endpoints, &next_state).await;
    for (host, res) in peer_sync {
        if let Err(err) = res {
            warn!(
                event = EVENT_POOL_MAINTENANCE_STATE,
                component = LOG_COMPONENT_POOL_RELOAD,
                subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                mode = req.mode.as_str(),
                peer = %host,
                error = %err,
                "Failed to synchronize maintenance mode to peer node"
            );
        }
    }

    info!(
        event = EVENT_POOL_MAINTENANCE_STATE,
        component = LOG_COMPONENT_POOL_RELOAD,
        subsystem = LOG_SUBSYSTEM_MAINTENANCE,
        state = "entered",
        epoch = next_epoch,
        mode = req.mode.as_str(),
        actor = %actor,
        topology_generation = store.topology_generation(),
        "Entered pool maintenance mode with active configuration locked in memory"
    );

    drop(_gate);
    get_maintenance_status(slot).await
}

async fn resolve_candidate_config(
    runtime: &PoolReloadRuntime,
    volumes: Option<&[String]>,
    volumes_spec: Option<&str>,
) -> Result<ParsedEnvConfig, String> {
    let cfg_path_display = runtime.configured_config_path.display().to_string();
    if let Some(vols) = volumes {
        let mut cleaned = Vec::new();
        for entry in vols {
            let parsed = split_volumes_spec(entry)?;
            cleaned.extend(parsed.into_iter().filter(|v| !v.is_empty()));
        }
        if !cleaned.is_empty() {
            return Ok(ParsedEnvConfig {
                source: "inline_volumes".to_string(),
                config_file_path: Some(cfg_path_display),
                config_sha256: Some(sha256_hex(cleaned.join(" ").as_bytes())),
                volumes: cleaned,
                ..Default::default()
            });
        }
    }

    if let Some(spec) = volumes_spec.map(str::trim).filter(|s| !s.is_empty()) {
        let parsed = split_volumes_spec(spec)?;
        if parsed.is_empty() {
            return Err("candidate volumes specification is empty".to_string());
        }
        return Ok(ParsedEnvConfig {
            source: "inline_volumes_spec".to_string(),
            config_file_path: Some(cfg_path_display),
            config_sha256: Some(sha256_hex(spec.as_bytes())),
            volumes: parsed,
            ..Default::default()
        });
    }

    let cfg_path = runtime.configured_config_path.clone();
    let exists = tokio::task::spawn_blocking({
        let p = cfg_path.clone();
        move || p.exists()
    })
    .await
    .unwrap_or(false);
    if !exists {
        return Err(
            "no candidate volumes provided and configured RUSTFS_CONFIG_FILE does not exist (edit /etc/default/rustfs or pass volumes/volumesSpec)"
                .to_string(),
        );
    }
    read_and_parse_config_file_async(cfg_path).await
}

struct EvaluatedConfigCheck {
    report: PoolConfigCheckReport,
    parsed_endpoints: Option<(EndpointServerPools, SetupType)>,
    candidate: Option<ParsedEnvConfig>,
}

fn check_local_paths_sync(local_paths: Vec<String>) -> (usize, Vec<String>, Vec<String>) {
    let mut fs_errors = Vec::new();
    let mut fs_warnings = Vec::new();
    let count = local_paths.len();
    for path in local_paths {
        let fs_path = Path::new(&path);
        let probe_path = if fs_path.exists() {
            fs_path
        } else if let Some(parent) = fs_path.parent().filter(|p| p.exists()) {
            parent
        } else {
            fs_errors.push(format!("local drive path `{path}` and its parent directory do not exist"));
            continue;
        };
        match rustfs_utils::os::get_info(probe_path) {
            Ok(info) => {
                if is_unsupported_fs_type(&info.fstype) {
                    fs_warnings.push(format!(
                        "local path `{path}` uses filesystem `{}` which is not recommended for erasure drives",
                        info.fstype
                    ));
                }
            }
            Err(err) => {
                fs_errors.push(format!("failed to stat local path `{path}`: {err}"));
            }
        }
    }
    (count, fs_errors, fs_warnings)
}

async fn evaluate_pool_config_internal(
    runtime: &PoolReloadRuntime,
    store: &Arc<ECStore>,
    req: &PoolConfigCheckRequest,
) -> EvaluatedConfigCheck {
    let checked_at = now_rfc3339();
    let current_endpoints = resolve_active_endpoints(store);
    let pool_meta = store.pool_meta.read().await.clone();
    let active_mode = req.mode.or_else(|| runtime.maintenance.read().mode);

    let mut checks = Vec::new();
    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    // 1. Resolve & parse configuration source.
    let candidate = match resolve_candidate_config(runtime, req.volumes.as_deref(), req.volumes_spec.as_deref()).await {
        Ok(cfg) => {
            for w in &cfg.parse_warnings {
                warnings.push(w.clone());
            }
            if cfg.volumes.is_empty() {
                let msg = "configuration contains no storage pool volumes (RUSTFS_VOLUMES is empty)".to_string();
                errors.push(msg.clone());
                checks.push(ValidationCheckItem {
                    id: "config_source".to_string(),
                    category: "config".to_string(),
                    title: "Configuration File & Volume Spec".to_string(),
                    status: CheckSeverity::Fail,
                    summary: msg,
                    remediation: Some(
                        "Specify at least one valid storage pool in RUSTFS_VOLUMES (for example: https://node{1...4}:9000/data/rustfs{1...4} https://node{5...8}:9000/data/rustfs{1...8})."
                            .to_string(),
                    ),
                    details: cfg.parse_warnings,
                });
                None
            } else if let Err(cap_err) = estimate_volume_expansion_count(&cfg.volumes) {
                errors.push(cap_err.clone());
                checks.push(ValidationCheckItem {
                    id: "config_source".to_string(),
                    category: "config".to_string(),
                    title: "Configuration File & Volume Spec".to_string(),
                    status: CheckSeverity::Fail,
                    summary: cap_err,
                    remediation: Some(format!("Keep total storage endpoints within the safety cap ({MAX_RELOAD_ENDPOINTS}).")),
                    details: Vec::new(),
                });
                None
            } else {
                checks.push(ValidationCheckItem {
                    id: "config_source".to_string(),
                    category: "config".to_string(),
                    title: "Configuration File & Volume Spec".to_string(),
                    status: if cfg.parse_warnings.is_empty() {
                        CheckSeverity::Pass
                    } else {
                        CheckSeverity::Warn
                    },
                    summary: format!("Parsed {} pool specification(s) from {}", cfg.volumes.len(), cfg.source),
                    remediation: None,
                    details: cfg.parse_warnings.clone(),
                });
                Some(cfg)
            }
        }
        Err(err) => {
            errors.push(err.clone());
            checks.push(ValidationCheckItem {
                id: "config_source".to_string(),
                category: "config".to_string(),
                title: "Configuration File & Volume Spec".to_string(),
                status: CheckSeverity::Fail,
                summary: err,
                remediation: Some(
                    "Verify /etc/default/rustfs (or RUSTFS_CONFIG_FILE) syntax or supply valid candidate volumes.".to_string(),
                ),
                details: Vec::new(),
            });
            None
        }
    };

    let Some(candidate) = candidate else {
        let report = PoolConfigCheckReport {
            valid: false,
            can_exit_maintenance: false,
            checked_at,
            source: "unresolved".to_string(),
            config_file_path: Some(runtime.configured_config_path.display().to_string()),
            config_sha256: None,
            mode: active_mode,
            transition_kind: TopologyTransitionKind::Invalid,
            candidate_volumes: Vec::new(),
            diff: None,
            checks,
            errors,
            warnings,
            summary: "Configuration check failed: unable to parse candidate configuration.".to_string(),
        };
        return EvaluatedConfigCheck {
            report,
            parsed_endpoints: None,
            candidate: None,
        };
    };

    // 2. Endpoint syntax, brace expansion, scheme consistency, SSRF/link-local & cap validation.
    let active_scheme = active_distributed_scheme(&current_endpoints);
    let allow_link_local = endpoints_use_link_local(&current_endpoints);

    let parsed_endpoints = match EndpointServerPools::from_volumes(&runtime.server_address, candidate.volumes.clone()).await {
        Ok((eps, setup_type)) => {
            let mut ep_errors = Vec::new();
            if eps.legacy() {
                ep_errors.push("legacy single-drive configuration does not support zero-downtime pool hot-reload".to_string());
            }
            let mut schemes = BTreeSet::new();
            let mut seen_endpoints = BTreeSet::new();
            let mut unique_hosts = BTreeSet::new();
            let mut total_drives = 0usize;

            for pool in eps.as_ref() {
                for ep in pool.endpoints.as_ref() {
                    total_drives = total_drives.saturating_add(1);
                    let scheme = ep.url.scheme();
                    if !scheme.is_empty() && scheme != "file" {
                        schemes.insert(scheme.to_string());
                    }
                    let host_port = ep.host_port();
                    if !host_port.is_empty() {
                        unique_hosts.insert(host_port.clone());
                    }
                    if !allow_link_local
                        && !ep.is_local
                        && let Some(host_str) = ep.url.host_str()
                        && host_is_link_local(host_str)
                    {
                        ep_errors.push(format!(
                            "link-local candidate endpoint `{ep}` is not permitted unless already part of the active cluster"
                        ));
                    }
                    let canonical = format!("{}{}", host_port, ep.get_file_path());
                    if !seen_endpoints.insert(canonical.clone()) {
                        ep_errors.push(format!("duplicate storage endpoint detected: `{canonical}`"));
                    }
                }
            }
            if total_drives > MAX_RELOAD_ENDPOINTS {
                ep_errors.push(format!(
                    "candidate configuration contains {total_drives} endpoints, exceeding limit ({MAX_RELOAD_ENDPOINTS})"
                ));
            }
            if unique_hosts.len() > MAX_RELOAD_UNIQUE_HOSTS {
                ep_errors.push(format!(
                    "candidate configuration contains {} unique hosts, exceeding limit ({MAX_RELOAD_UNIQUE_HOSTS})",
                    unique_hosts.len()
                ));
            }
            if schemes.len() > 1 {
                ep_errors.push(format!(
                    "mixed HTTP/HTTPS endpoint schemes are not allowed across storage pools ({})",
                    schemes.iter().cloned().collect::<Vec<_>>().join(", ")
                ));
            } else if let (Some(expected_scheme), Some(candidate_scheme)) = (&active_scheme, schemes.iter().next())
                && expected_scheme != candidate_scheme
            {
                ep_errors.push(format!(
                    "candidate endpoint scheme `{candidate_scheme}` does not match active cluster scheme `{expected_scheme}`"
                ));
            }

            if !ep_errors.is_empty() {
                errors.extend(ep_errors.clone());
                checks.push(ValidationCheckItem {
                    id: "endpoint_syntax".to_string(),
                    category: "config".to_string(),
                    title: "Endpoint Syntax & Brace Expansion".to_string(),
                    status: CheckSeverity::Fail,
                    summary: ep_errors.join("; "),
                    remediation: Some(
                        "Ensure every pool uses consistent http/https scheme matching the active cluster, valid brace expansion, and unique host+path drives."
                            .to_string(),
                    ),
                    details: ep_errors,
                });
                None
            } else {
                checks.push(ValidationCheckItem {
                    id: "endpoint_syntax".to_string(),
                    category: "config".to_string(),
                    title: "Endpoint Syntax & Brace Expansion".to_string(),
                    status: CheckSeverity::Pass,
                    summary: format!(
                        "Validated {} pool(s) and {} drive endpoint(s) ({setup_type:?})",
                        eps.as_ref().len(),
                        total_drives
                    ),
                    remediation: None,
                    details: eps.as_ref().iter().map(|p| p.cmd_line.clone()).collect(),
                });
                Some((eps, setup_type))
            }
        }
        Err(err) => {
            let msg = format!("endpoint specification failed validation: {err}");
            errors.push(msg.clone());
            checks.push(ValidationCheckItem {
                id: "endpoint_syntax".to_string(),
                category: "config".to_string(),
                title: "Endpoint Syntax & Brace Expansion".to_string(),
                status: CheckSeverity::Fail,
                summary: msg,
                remediation: Some(
                    "Fix invalid URL syntax, unresolvable hostnames, or malformed {start...end} ranges in RUSTFS_VOLUMES."
                        .to_string(),
                ),
                details: Vec::new(),
            });
            None
        }
    };

    // 3. Topology transition, pool order, self-removal, and decommission completion validation.
    let mut diff_opt = None;
    let mut transition_kind = TopologyTransitionKind::Invalid;

    if let Some((ref target_eps, _)) = parsed_endpoints {
        let mut diff = analyze_topology_transition(&current_endpoints, target_eps, &pool_meta, active_mode);
        let local_in_target = target_eps
            .as_ref()
            .iter()
            .any(|pool| pool.endpoints.as_ref().iter().any(|ep| ep.is_local));
        if diff.kind == TopologyTransitionKind::Decommission && !local_in_target {
            diff.errors.push(
                "this node belongs to a decommissioned pool being removed; execute preflight and hot-reload from a surviving pool node"
                    .to_string(),
            );
            diff.kind = TopologyTransitionKind::Invalid;
        }
        transition_kind = diff.kind;

        if !diff.errors.is_empty() {
            errors.extend(diff.errors.clone());
            checks.push(ValidationCheckItem {
                id: "topology_transition".to_string(),
                category: "topology".to_string(),
                title: "Pool Topology & Decommission Rules".to_string(),
                status: CheckSeverity::Fail,
                summary: diff.errors.join("; "),
                remediation: Some(
                    "Keep surviving pool ordering unchanged; append new pools for expansion or remove only fully decommissioned pools from a surviving node."
                        .to_string(),
                ),
                details: diff.errors.clone(),
            });
        } else {
            let summary = match diff.kind {
                TopologyTransitionKind::Expand => format!(
                    "Valid pool expansion: retaining {} pool(s) and adding {} new pool(s)",
                    diff.retained_pools.len(),
                    diff.added_pools.len()
                ),
                TopologyTransitionKind::Decommission => format!(
                    "Valid pool decommission removal: retaining {} pool(s) and removing {} drained pool(s)",
                    diff.retained_pools.len(),
                    diff.removed_pools.len()
                ),
                TopologyTransitionKind::Noop => {
                    warnings.push("candidate configuration matches the active topology; no pools added or removed".to_string());
                    "Candidate topology is identical to the active configuration".to_string()
                }
                TopologyTransitionKind::Invalid => "Topology transition is invalid".to_string(),
            };
            warnings.extend(diff.warnings.clone());
            checks.push(ValidationCheckItem {
                id: "topology_transition".to_string(),
                category: "topology".to_string(),
                title: "Pool Topology & Decommission Rules".to_string(),
                status: if diff.warnings.is_empty() && diff.kind != TopologyTransitionKind::Noop {
                    CheckSeverity::Pass
                } else {
                    CheckSeverity::Warn
                },
                summary,
                remediation: None,
                details: diff.warnings.clone(),
            });
        }

        // 4. Erasure stripe geometry & storage class parity validation (including staged env overrides).
        let mut stripe_details = Vec::new();
        let mut stripe_errors = Vec::new();
        let mut stripe_warnings = Vec::new();
        for pool in &diff.target_pools {
            stripe_details.push(format!(
                "Pool {}: {} set(s) x {} drive(s)/set (EC:{}+{} data/parity, {} host(s))",
                pool.pool_index,
                pool.set_count,
                pool.drives_per_set,
                pool.data_drives,
                pool.parity_drives,
                pool.hosts.len()
            ));
            if pool.set_count == 0 || pool.drives_per_set == 0 {
                stripe_errors.push(format!(
                    "pool {} (`{}`) has invalid erasure geometry ({}x{})",
                    pool.pool_index, pool.cmd_line, pool.set_count, pool.drives_per_set
                ));
            } else if pool.drives_per_set < 4 {
                stripe_errors.push(format!(
                    "pool {} (`{}`) has {} drive(s) per erasure set; minimum for erasure coding is 4",
                    pool.pool_index, pool.cmd_line, pool.drives_per_set
                ));
            }
            if pool.host_failure_risk {
                stripe_warnings.push(format!(
                    "pool {} (`{}`) places more drives per host than parity tolerates; a single host outage could lose quorum",
                    pool.pool_index, pool.cmd_line
                ));
            }
        }
        if let Err(err) = ECStore::validate_storage_class_with_overrides(
            target_eps,
            candidate.storage_class_standard.as_deref(),
            candidate.storage_class_rrs.as_deref(),
        ) {
            stripe_errors.push(format!("storage class parity validation failed: {err}"));
        }
        if !stripe_errors.is_empty() {
            errors.extend(stripe_errors.clone());
            checks.push(ValidationCheckItem {
                id: "erasure_stripes".to_string(),
                category: "stripe".to_string(),
                title: "Erasure Stripes & Storage Class Parity".to_string(),
                status: CheckSeverity::Fail,
                summary: stripe_errors.join("; "),
                remediation: Some(
                    "Ensure every pool satisfies erasure set width (>= 4 drives/set) and configured STANDARD/RRS parity settings."
                        .to_string(),
                ),
                details: stripe_details,
            });
        } else {
            warnings.extend(stripe_warnings.clone());
            checks.push(ValidationCheckItem {
                id: "erasure_stripes".to_string(),
                category: "stripe".to_string(),
                title: "Erasure Stripes & Storage Class Parity".to_string(),
                status: if stripe_warnings.is_empty() {
                    CheckSeverity::Pass
                } else {
                    CheckSeverity::Warn
                },
                summary: format!(
                    "Erasure stripe geometry and storage class parity validated across {} target pool(s)",
                    diff.target_pools.len()
                ),
                remediation: None,
                details: stripe_details,
            });
        }

        // 5. Local mount & filesystem compatibility check offloaded to `spawn_blocking`.
        let local_paths: Vec<String> = target_eps
            .as_ref()
            .iter()
            .flat_map(|pool| pool.endpoints.as_ref().iter())
            .filter(|ep| ep.is_local)
            .map(|ep| ep.get_file_path())
            .collect();
        let (local_paths_checked, fs_errors, fs_warnings) =
            tokio::task::spawn_blocking(move || check_local_paths_sync(local_paths))
                .await
                .unwrap_or_else(|_| (0, vec!["local filesystem probe task failed".to_string()], Vec::new()));

        if !fs_errors.is_empty() {
            errors.extend(fs_errors.clone());
            checks.push(ValidationCheckItem {
                id: "local_filesystem".to_string(),
                category: "disks".to_string(),
                title: "Local Drive Paths & Filesystems".to_string(),
                status: CheckSeverity::Fail,
                summary: fs_errors.join("; "),
                remediation: Some(
                    "Ensure every local storage mount directory exists and is accessible by the RustFS user.".to_string(),
                ),
                details: fs_errors,
            });
        } else {
            warnings.extend(fs_warnings.clone());
            checks.push(ValidationCheckItem {
                id: "local_filesystem".to_string(),
                category: "disks".to_string(),
                title: "Local Drive Paths & Filesystems".to_string(),
                status: if fs_warnings.is_empty() {
                    CheckSeverity::Pass
                } else {
                    CheckSeverity::Warn
                },
                summary: format!("Verified {local_paths_checked} local drive path(s) on this node"),
                remediation: None,
                details: fs_warnings,
            });
        }

        // 6. Auxiliary env-file settings (TLS path offloaded to `spawn_blocking`, bind address warning).
        let mut aux_errors = Vec::new();
        let mut aux_warnings = Vec::new();
        let uses_https = target_eps
            .as_ref()
            .iter()
            .any(|p| p.endpoints.as_ref().iter().any(|ep| ep.url.scheme() == "https"));
        if uses_https && let Some(tls_dir) = candidate.tls_path.clone().filter(|p| !p.is_empty()) {
            let tls_exists = tokio::task::spawn_blocking({
                let dir = tls_dir.clone();
                move || Path::new(&dir).exists()
            })
            .await
            .unwrap_or(false);
            if !tls_exists {
                aux_errors.push(format!("configured RUSTFS_TLS_PATH `{tls_dir}` does not exist on this node"));
            }
        }
        if let Some(cfg_addr) = candidate.address.as_deref().filter(|a| !a.is_empty())
            && cfg_addr != runtime.server_address
        {
            aux_warnings.push(format!(
                "RUSTFS_ADDRESS changed from `{}` to `{cfg_addr}`; listening sockets stay bound without restart during hot-reload",
                runtime.server_address
            ));
        }
        if !aux_errors.is_empty() {
            errors.extend(aux_errors.clone());
            checks.push(ValidationCheckItem {
                id: "runtime_settings".to_string(),
                category: "config".to_string(),
                title: "TLS & Runtime Configuration Consistency".to_string(),
                status: CheckSeverity::Fail,
                summary: aux_errors.join("; "),
                remediation: Some("Verify RUSTFS_TLS_PATH and TLS certificates before reloading.".to_string()),
                details: aux_errors,
            });
        } else {
            warnings.extend(aux_warnings.clone());
            checks.push(ValidationCheckItem {
                id: "runtime_settings".to_string(),
                category: "config".to_string(),
                title: "TLS & Runtime Configuration Consistency".to_string(),
                status: if aux_warnings.is_empty() {
                    CheckSeverity::Pass
                } else {
                    CheckSeverity::Warn
                },
                summary: if aux_warnings.is_empty() {
                    "Auxiliary runtime and TLS configuration settings are consistent".to_string()
                } else {
                    aux_warnings.join("; ")
                },
                remediation: None,
                details: aux_warnings,
            });
        }

        diff_opt = Some(diff);
    }

    let valid = errors.is_empty() && parsed_endpoints.is_some();
    let can_exit_maintenance = valid && transition_kind != TopologyTransitionKind::Invalid;
    let summary = if can_exit_maintenance {
        match transition_kind {
            TopologyTransitionKind::Expand => {
                "Configuration check passed: pool expansion config and erasure stripes are valid; ready for preflight and exiting maintenance mode."
                    .to_string()
            }
            TopologyTransitionKind::Decommission => {
                "Configuration check passed: decommissioned pool removal config is valid; ready for preflight and exiting maintenance mode."
                    .to_string()
            }
            TopologyTransitionKind::Noop => {
                "Configuration check passed with no topology changes; you may exit maintenance mode.".to_string()
            }
            TopologyTransitionKind::Invalid => "Configuration check failed.".to_string(),
        }
    } else {
        format!(
            "Configuration check failed with {} error(s): {}",
            errors.len(),
            errors.first().map_or("see check details", String::as_str)
        )
    };

    let report = PoolConfigCheckReport {
        valid,
        can_exit_maintenance,
        checked_at,
        source: candidate.source.clone(),
        config_file_path: candidate.config_file_path.clone(),
        config_sha256: candidate.config_sha256.clone(),
        mode: active_mode,
        transition_kind,
        candidate_volumes: candidate.volumes.clone(),
        diff: diff_opt,
        checks,
        errors,
        warnings,
        summary,
    };

    EvaluatedConfigCheck {
        report,
        parsed_endpoints,
        candidate: Some(candidate),
    }
}

fn should_record_maintenance_check(
    state: &PoolMaintenanceState,
    requested_mode: Option<TopologyReloadMode>,
    is_inline_override: bool,
) -> bool {
    state.active && !is_inline_override && requested_mode.is_none_or(|m| Some(m) == state.mode)
}

/// Phase 3a: Validate candidate configuration file / volumes, pool ordering,
/// erasure stripes, storage class parity, local paths, and decommission rules.
pub(crate) async fn check_pool_config(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolConfigCheckRequest,
) -> Result<PoolConfigCheckReport, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let _ = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?;
    let store = resolve_store(&runtime)?;
    reconcile_maintenance_state_from_store(&runtime, &store).await;

    let evaluated = evaluate_pool_config_internal(&runtime, &store, &req).await;
    let is_inline = req.volumes.is_some() || req.volumes_spec.as_deref().is_some_and(|s| !s.trim().is_empty());

    {
        let mut state = runtime.maintenance.write();
        if should_record_maintenance_check(&state, req.mode, is_inline) {
            state.last_check_at = Some(evaluated.report.checked_at.clone());
            state.last_check_passed = Some(evaluated.report.valid);
            state.last_error = evaluated.report.errors.first().cloned();
        }
    }

    Ok(evaluated.report)
}

/// Phase 3b: Full live preflight verification (config check + maintenance state +
/// movement lock exclusion + peer reachability/config consistency/clock skew +
/// candidate disk & format/deployment_id probing + OS `RLIMIT_NOFILE`).
pub(crate) async fn preflight_pool_reload(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolPreflightRequest,
) -> Result<PoolPreflightReport, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let _ = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?;
    let store = resolve_store(&runtime)?;
    reconcile_maintenance_state_from_store(&runtime, &store).await;
    preflight_pool_reload_inner(&runtime, &store, req, true).await
}

async fn preflight_pool_reload_inner(
    runtime: &Arc<PoolReloadRuntime>,
    store: &Arc<ECStore>,
    req: PoolPreflightRequest,
    require_maintenance: bool,
) -> Result<PoolPreflightReport, PoolReloadError> {
    let evaluated = evaluate_pool_config_internal(
        runtime,
        store,
        &PoolConfigCheckRequest {
            mode: req.mode,
            volumes: req.volumes.clone(),
            volumes_spec: req.volumes_spec.clone(),
            config_file_path: req.config_file_path.clone(),
        },
    )
    .await;

    let checked_at = now_rfc3339();
    let maintenance_state = runtime.maintenance.read().clone();
    let mut checks = evaluated.report.checks.clone();
    let mut errors = evaluated.report.errors.clone();
    let mut warnings = evaluated.report.warnings.clone();
    let mut nodes = Vec::new();
    let mut disk_probe = None;

    // 1. Maintenance mode check.
    if !maintenance_state.active {
        if require_maintenance {
            let msg = "cluster is not in pool maintenance mode; enter maintenance mode before hot-reloading".to_string();
            errors.push(msg.clone());
            checks.push(ValidationCheckItem {
                id: "maintenance_mode".to_string(),
                category: "maintenance".to_string(),
                title: "Cluster Maintenance Mode".to_string(),
                status: CheckSeverity::Fail,
                summary: msg,
                remediation: Some(
                    "Call POST /rustfs/admin/v3/pools/maintenance/enter (or click Enter Maintenance Mode in Console) first."
                        .to_string(),
                ),
                details: Vec::new(),
            });
        } else {
            checks.push(ValidationCheckItem {
                id: "maintenance_mode".to_string(),
                category: "maintenance".to_string(),
                title: "Cluster Maintenance Mode".to_string(),
                status: CheckSeverity::Warn,
                summary: "Hot-reload invoked directly without prior maintenance mode; all safety checks still enforced"
                    .to_string(),
                remediation: None,
                details: Vec::new(),
            });
        }
    } else {
        checks.push(ValidationCheckItem {
            id: "maintenance_mode".to_string(),
            category: "maintenance".to_string(),
            title: "Cluster Maintenance Mode".to_string(),
            status: CheckSeverity::Pass,
            summary: format!(
                "Maintenance mode is active ({}, epoch {}) with active topology locked at generation {}",
                maintenance_state.mode.map_or("unknown", TopologyReloadMode::as_str),
                maintenance_state.epoch,
                maintenance_state.locked_topology_generation
            ),
            remediation: None,
            details: Vec::new(),
        });
    }

    // 2. Mutual exclusion against active rebalance or in-flight decommission.
    let rebalance_active = store.is_rebalance_started().await;
    let decommission_running = store.is_decommission_running().await;
    if rebalance_active {
        let msg = "pool rebalance is currently running; stop or wait for rebalance to complete before hot-reload".to_string();
        errors.push(msg.clone());
        checks.push(ValidationCheckItem {
            id: "movement_exclusion".to_string(),
            category: "cluster".to_string(),
            title: "Data Movement Exclusion".to_string(),
            status: CheckSeverity::Fail,
            summary: msg,
            remediation: Some("Stop or complete the active rebalance operation before hot-reloading.".to_string()),
            details: Vec::new(),
        });
    } else if decommission_running {
        let msg = "a pool decommission drain is actively running; wait for decommission completion before hot-reload".to_string();
        errors.push(msg.clone());
        checks.push(ValidationCheckItem {
            id: "movement_exclusion".to_string(),
            category: "cluster".to_string(),
            title: "Data Movement Exclusion".to_string(),
            status: CheckSeverity::Fail,
            summary: msg,
            remediation: Some("Wait until pool decommission reaches Complete status before removing the pool.".to_string()),
            details: Vec::new(),
        });
    } else {
        checks.push(ValidationCheckItem {
            id: "movement_exclusion".to_string(),
            category: "cluster".to_string(),
            title: "Data Movement Exclusion".to_string(),
            status: CheckSeverity::Pass,
            summary: "No conflicting rebalance or in-flight decommission drain is active".to_string(),
            remediation: None,
            details: Vec::new(),
        });
    }

    // 3. Local node OS RLIMIT_NOFILE check + node list entry.
    let (local_nofile_soft, local_nofile_hard) = query_rlimit_nofile();
    let local_probe = local_probe_response(runtime).await;
    let total_drives = evaluated
        .parsed_endpoints
        .as_ref()
        .map_or(0usize, |(eps, _)| eps.as_ref().iter().map(|p| p.endpoints.as_ref().len()).sum());
    let min_needed_nofile = MIN_HARD_NOFILE.max((total_drives as u64).saturating_mul(32));

    nodes.push(NodePreflightStatus {
        endpoint: runtime.server_address.clone(),
        is_local: true,
        reachable: true,
        version: Some(local_probe.version.clone()),
        config_file_path: local_probe.config_file_path.clone(),
        config_sha256: local_probe.config_sha256.clone(),
        config_matches: Some(true),
        maintenance_active: Some(local_probe.maintenance_active),
        topology_generation: Some(local_probe.topology_generation),
        rlimit_nofile_soft: local_nofile_soft,
        rlimit_nofile_hard: local_nofile_hard,
        clock_skew_ms: Some(0),
        formats_ready: Some(local_probe.formats_ready),
        error: None,
    });

    if let Some(soft) = local_nofile_soft {
        if soft < min_needed_nofile {
            let msg = format!(
                "process RLIMIT_NOFILE soft limit ({soft}) is below minimum required ({min_needed_nofile}) for {total_drives} drives"
            );
            errors.push(msg.clone());
            checks.push(ValidationCheckItem {
                id: "os_rlimit_nofile".to_string(),
                category: "os".to_string(),
                title: "OS File Descriptor Limit (RLIMIT_NOFILE)".to_string(),
                status: CheckSeverity::Fail,
                summary: msg,
                remediation: Some("Raise LimitNOFILE=1048576 in systemd unit or ulimit -n before hot-reloading.".to_string()),
                details: Vec::new(),
            });
        } else if soft < RECOMMENDED_NOFILE {
            let msg = format!("process RLIMIT_NOFILE soft limit is {soft} (recommended >= {RECOMMENDED_NOFILE})");
            warnings.push(msg.clone());
            checks.push(ValidationCheckItem {
                id: "os_rlimit_nofile".to_string(),
                category: "os".to_string(),
                title: "OS File Descriptor Limit (RLIMIT_NOFILE)".to_string(),
                status: CheckSeverity::Warn,
                summary: msg,
                remediation: Some("Consider raising LimitNOFILE=1048576 in systemd for large pool counts.".to_string()),
                details: Vec::new(),
            });
        } else {
            checks.push(ValidationCheckItem {
                id: "os_rlimit_nofile".to_string(),
                category: "os".to_string(),
                title: "OS File Descriptor Limit (RLIMIT_NOFILE)".to_string(),
                status: CheckSeverity::Pass,
                summary: format!("RLIMIT_NOFILE soft={soft}, hard={}", local_nofile_hard.unwrap_or(soft)),
                remediation: None,
                details: Vec::new(),
            });
        }
    }

    // 4 & 5. Network peer & disk probes: ONLY allowed when maintenance gate is
    // satisfied AND static config + topology diff passed without errors (`R-P0-1`).
    let can_run_network_probes = (maintenance_state.active || !require_maintenance)
        && evaluated.report.valid
        && evaluated.report.diff.as_ref().is_some_and(|d| d.errors.is_empty());

    if can_run_network_probes
        && let Some((ref target_eps, _)) = evaluated.parsed_endpoints
        && let Some(ref diff) = evaluated.report.diff
    {
        let current_endpoints = resolve_active_endpoints(store);
        let active_remote_hosts = Arc::new(collect_active_remote_hosts(&current_endpoints));
        let joining_hosts = joining_peer_hosts(&current_endpoints, target_eps);
        let notification_sys = current_notification_system().or_else(get_global_notification_sys);
        let remote_peers = build_peer_clients_for_endpoints(target_eps, notification_sys.as_ref());

        if !remote_peers.is_empty() {
            let local_version = local_probe.version.clone();
            let local_gen = local_probe.topology_generation;
            let expected_volumes = evaluated.report.candidate_volumes.clone();
            let used_config_file = evaluated
                .candidate
                .as_ref()
                .is_some_and(|c| c.source.starts_with("config_file"));
            let expected_sha = evaluated.report.config_sha256.clone();
            let probe_req = serde_json::to_string(&PeerProbeRequest::default()).unwrap_or_else(|_| "{}".to_string());

            let futs = remote_peers.into_iter().enumerate().map(|(idx, (host, grid_host, client))| {
                let probe_req = probe_req.clone();
                let expected_volumes = expected_volumes.clone();
                let expected_sha = expected_sha.clone();
                let active_hosts = active_remote_hosts.clone();
                async move {
                    let started_ms = now_unix_ms();
                    let started_inst = Instant::now();
                    let res = timeout(PEER_RPC_TIMEOUT, client.pool_reload_signal(PEER_OP_PROBE, &probe_req, true)).await;
                    evict_unverified_candidate_peer(&grid_host, &host, &active_hosts).await;

                    let status = match res {
                        Ok(Ok(Some(raw))) => match serde_json::from_str::<PeerProbeResponse>(&raw) {
                            Ok(resp) => {
                                let rtt_ms = i64::try_from(started_inst.elapsed().as_millis()).unwrap_or(i64::MAX);
                                let midpoint_ms = started_ms.saturating_add(rtt_ms / 2);
                                let skew_u64 = resp.unix_time_ms.abs_diff(midpoint_ms);
                                let skew = i64::try_from(skew_u64).unwrap_or(i64::MAX);
                                let config_matches = if used_config_file {
                                    Some(
                                        resp.candidate_volumes == expected_volumes
                                            || (expected_sha.is_some() && resp.config_sha256 == expected_sha),
                                    )
                                } else {
                                    Some(true)
                                };
                                NodePreflightStatus {
                                    endpoint: host,
                                    is_local: false,
                                    reachable: true,
                                    version: Some(resp.version),
                                    config_file_path: resp.config_file_path,
                                    config_sha256: resp.config_sha256,
                                    config_matches,
                                    maintenance_active: Some(resp.maintenance_active),
                                    topology_generation: Some(resp.topology_generation),
                                    rlimit_nofile_soft: resp.rlimit_nofile_soft,
                                    rlimit_nofile_hard: resp.rlimit_nofile_hard,
                                    clock_skew_ms: Some(skew),
                                    formats_ready: Some(resp.formats_ready),
                                    error: None,
                                }
                            }
                            Err(err) => NodePreflightStatus {
                                endpoint: host,
                                is_local: false,
                                reachable: false,
                                version: None,
                                config_file_path: None,
                                config_sha256: None,
                                config_matches: Some(false),
                                maintenance_active: None,
                                topology_generation: None,
                                rlimit_nofile_soft: None,
                                rlimit_nofile_hard: None,
                                clock_skew_ms: None,
                                formats_ready: None,
                                error: Some(format!("malformed peer preflight payload: {err}")),
                            },
                        },
                        Ok(Ok(None)) => NodePreflightStatus {
                            endpoint: host,
                            is_local: false,
                            reachable: false,
                            version: None,
                            config_file_path: None,
                            config_sha256: None,
                            config_matches: Some(false),
                            maintenance_active: None,
                            topology_generation: None,
                            rlimit_nofile_soft: None,
                            rlimit_nofile_hard: None,
                            clock_skew_ms: None,
                            formats_ready: None,
                            error: Some("peer returned empty preflight response".to_string()),
                        },
                        Ok(Err(err)) => NodePreflightStatus {
                            endpoint: host,
                            is_local: false,
                            reachable: false,
                            version: None,
                            config_file_path: None,
                            config_sha256: None,
                            config_matches: Some(false),
                            maintenance_active: None,
                            topology_generation: None,
                            rlimit_nofile_soft: None,
                            rlimit_nofile_hard: None,
                            clock_skew_ms: None,
                            formats_ready: None,
                            error: Some(err.to_string()),
                        },
                        Err(_) => NodePreflightStatus {
                            endpoint: host,
                            is_local: false,
                            reachable: false,
                            version: None,
                            config_file_path: None,
                            config_sha256: None,
                            config_matches: Some(false),
                            maintenance_active: None,
                            topology_generation: None,
                            rlimit_nofile_soft: None,
                            rlimit_nofile_hard: None,
                            clock_skew_ms: None,
                            formats_ready: None,
                            error: Some("peer preflight RPC timed out".to_string()),
                        },
                    };
                    (idx, status)
                }
            });

            let mut indexed_results: Vec<(usize, NodePreflightStatus)> =
                stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
            indexed_results.sort_by_key(|(idx, _)| *idx);
            let remote_results: Vec<NodePreflightStatus> = indexed_results.into_iter().map(|(_, s)| s).collect();

            let mut peer_errors = Vec::new();
            let mut peer_warnings = Vec::new();
            for peer in &remote_results {
                if !peer.reachable {
                    peer_errors.push(format!(
                        "peer `{}` is unreachable for hot-reload: {}",
                        peer.endpoint,
                        peer.error.as_deref().unwrap_or("connection failed")
                    ));
                    continue;
                }
                if peer.config_matches == Some(false) {
                    peer_errors.push(format!(
                        "peer `{}` configuration file does not match coordinator candidate volumes",
                        peer.endpoint
                    ));
                }
                if evaluated.report.transition_kind == TopologyTransitionKind::Expand && peer.formats_ready == Some(false) {
                    peer_errors.push(format!(
                        "peer `{}` is still initializing local disk formats; wait for standby format completion and retry preflight",
                        peer.endpoint
                    ));
                }
                if let Some(peer_soft) = peer.rlimit_nofile_soft {
                    if peer_soft < min_needed_nofile {
                        peer_errors.push(format!(
                            "peer `{}` RLIMIT_NOFILE soft limit ({peer_soft}) is below minimum required ({min_needed_nofile})",
                            peer.endpoint
                        ));
                    } else if peer_soft < RECOMMENDED_NOFILE {
                        peer_warnings.push(format!(
                            "peer `{}` RLIMIT_NOFILE soft limit is {peer_soft} (recommended >= {RECOMMENDED_NOFILE})",
                            peer.endpoint
                        ));
                    }
                }
                if !joining_hosts.contains(&peer.endpoint)
                    && let Some(peer_gen) = peer.topology_generation
                    && peer_gen != local_gen
                {
                    peer_warnings.push(format!(
                        "peer `{}` is on topology generation {peer_gen} while coordinator is on generation {local_gen}",
                        peer.endpoint
                    ));
                }
                if let Some(skew) = peer.clock_skew_ms {
                    if skew > CLOCK_SKEW_FAIL_MS {
                        peer_errors.push(format!(
                            "peer `{}` clock skew ({skew} ms) exceeds maximum allowed ({CLOCK_SKEW_FAIL_MS} ms)",
                            peer.endpoint
                        ));
                    } else if skew > CLOCK_SKEW_WARN_MS {
                        peer_warnings.push(format!(
                            "peer `{}` clock skew ({skew} ms) exceeds recommended threshold ({CLOCK_SKEW_WARN_MS} ms)",
                            peer.endpoint
                        ));
                    }
                }
                if let Some(ref peer_ver) = peer.version
                    && peer_ver != &local_version
                {
                    peer_warnings.push(format!(
                        "peer `{}` runs version `{peer_ver}` while coordinator runs `{local_version}`",
                        peer.endpoint
                    ));
                }
            }
            nodes.extend(remote_results);

            if !peer_errors.is_empty() {
                errors.extend(peer_errors.clone());
                checks.push(ValidationCheckItem {
                    id: "peer_cluster_preflight".to_string(),
                    category: "cluster".to_string(),
                    title: "Cluster Peer Reachability, Clock & Config Sync".to_string(),
                    status: CheckSeverity::Fail,
                    summary: peer_errors.join("; "),
                    remediation: Some(
                        "Ensure all surviving and newly added nodes are online, time-synchronized (NTP/chrony), and carry identical RUSTFS_VOLUMES configuration."
                            .to_string(),
                    ),
                    details: peer_errors,
                });
            } else {
                warnings.extend(peer_warnings.clone());
                checks.push(ValidationCheckItem {
                    id: "peer_cluster_preflight".to_string(),
                    category: "cluster".to_string(),
                    title: "Cluster Peer Reachability, Clock & Config Sync".to_string(),
                    status: if peer_warnings.is_empty() {
                        CheckSeverity::Pass
                    } else {
                        CheckSeverity::Warn
                    },
                    summary: format!("All {} cluster node(s) are reachable and synchronized", nodes.len()),
                    remediation: None,
                    details: peer_warnings,
                });
            }
        }

        // 5. Probe candidate pool disks, format compatibility, foreign deployment_id, and quorum.
        let probe_report = store.probe_candidate_pool_disks(target_eps, diff).await;
        let unformatted_count = probe_report
            .disks
            .iter()
            .filter(|d| d.format_state == CandidateDiskFormatState::Unformatted)
            .count();
        let matching_count = probe_report
            .disks
            .iter()
            .filter(|d| d.format_state == CandidateDiskFormatState::MatchingCluster)
            .count();
        let offline_count = probe_report.disks.iter().filter(|d| !d.reachable).count();

        if !probe_report.ok {
            errors.extend(probe_report.errors.clone());
            checks.push(ValidationCheckItem {
                id: "disk_format_probe".to_string(),
                category: "disks".to_string(),
                title: "Disk Health, Format & Deployment ID Compatibility".to_string(),
                status: CheckSeverity::Fail,
                summary: probe_report.errors.join("; "),
                remediation: Some(
                    "Verify new drives are empty/unformatted (not from another cluster), mounted with free capacity/inodes, and surviving sets maintain write quorum."
                        .to_string(),
                ),
                details: probe_report.errors.clone(),
            });
        } else {
            warnings.extend(probe_report.warnings.clone());
            checks.push(ValidationCheckItem {
                id: "disk_format_probe".to_string(),
                category: "disks".to_string(),
                title: "Disk Health, Format & Deployment ID Compatibility".to_string(),
                status: if probe_report.warnings.is_empty() {
                    CheckSeverity::Pass
                } else {
                    CheckSeverity::Warn
                },
                summary: format!(
                    "Probed {} drive(s): {} cluster-formatted, {} fresh/unformatted, {} offline",
                    probe_report.disks.len(),
                    matching_count,
                    unformatted_count,
                    offline_count
                ),
                remediation: None,
                details: probe_report.warnings.clone(),
            });
        }
        disk_probe = Some(probe_report);
    }

    let ready = errors.is_empty() && evaluated.report.valid;
    let can_exit_maintenance = evaluated.report.can_exit_maintenance && maintenance_state.active;
    let ready_for_hot_reload = ready && (maintenance_state.active || !require_maintenance);

    let summary = if ready_for_hot_reload {
        match evaluated.report.transition_kind {
            TopologyTransitionKind::Expand => {
                "Preflight passed: cluster is ready to exit maintenance mode and hot-reload the expanded pool topology with zero downtime."
                    .to_string()
            }
            TopologyTransitionKind::Decommission => {
                "Preflight passed: cluster is ready to exit maintenance mode and hot-reload with the decommissioned pool removed."
                    .to_string()
            }
            TopologyTransitionKind::Noop => {
                "Preflight passed: topology is unchanged; you may exit maintenance mode.".to_string()
            }
            TopologyTransitionKind::Invalid => "Preflight failed.".to_string(),
        }
    } else {
        format!(
            "Preflight failed with {} blocking error(s): {}",
            errors.len(),
            errors.first().map_or("see check details", String::as_str)
        )
    };

    let is_inline = req.volumes.is_some() || req.volumes_spec.as_deref().is_some_and(|s| !s.trim().is_empty());
    if require_maintenance {
        let mut state = runtime.maintenance.write();
        if should_record_maintenance_check(&state, req.mode, is_inline) {
            state.last_check_at = Some(evaluated.report.checked_at.clone());
            state.last_check_passed = Some(evaluated.report.valid);
            state.last_preflight_at = Some(checked_at.clone());
            state.last_preflight_ready = Some(ready_for_hot_reload);
            state.last_error = errors.first().cloned();
        }
    }

    Ok(PoolPreflightReport {
        ready,
        can_exit_maintenance,
        ready_for_hot_reload,
        checked_at,
        maintenance_active: maintenance_state.active,
        config_check: evaluated.report,
        disk_probe,
        nodes,
        checks,
        errors,
        warnings,
        summary,
    })
}

fn joining_peer_hosts(current_endpoints: &EndpointServerPools, target_endpoints: &EndpointServerPools) -> BTreeSet<String> {
    let existing_hosts: BTreeSet<String> = current_endpoints
        .as_ref()
        .iter()
        .flat_map(|pool| pool.endpoints.as_ref().iter())
        .map(|ep| ep.host_port())
        .filter(|host| !host.is_empty())
        .collect();
    target_endpoints
        .as_ref()
        .iter()
        .flat_map(|pool| pool.endpoints.as_ref().iter())
        .filter(|ep| !ep.is_local)
        .map(|ep| ep.host_port())
        .filter(|host| !host.is_empty() && !existing_hosts.contains(host))
        .collect()
}

#[allow(clippy::too_many_arguments)]
async fn apply_local_topology_cutover_with_barrier(
    runtime: &PoolReloadRuntime,
    store: &Arc<ECStore>,
    target_endpoints: EndpointServerPools,
    target_setup_type: SetupType,
    mode: TopologyReloadMode,
    new_volumes: Vec<String>,
    joining_peers: Vec<(String, PeerRestClient)>,
    joining_commit_payload: Option<String>,
    expected_target_generation: Option<u64>,
) -> Result<(u64, u64, usize, usize, Vec<PeerReloadResult>), PoolReloadError> {
    let _reload_guard = ReloadLifecycleGuard::begin(&runtime.hooks);
    let _local_gate = runtime.reload_gate.lock().await;

    let previous_generation = store.topology_generation();
    let previous_pool_count = store.pools.len();
    let app_context = resolve_app_context(runtime)?;

    let computed_fingerprint = compute_heal_topology_fingerprint(target_endpoints.clone()).await.ok();
    let joining_results = Arc::new(AsyncMutex::new(Vec::new()));
    let joining_results_ref = joining_results.clone();
    let server_ctx_for_cutover = runtime.server_ctx.clone();
    let fp_for_cutover = computed_fingerprint.clone();

    let outcome = store
        .prepare_and_commit_topology_reload_with_cutover(
            runtime.server_addr,
            target_endpoints.clone(),
            target_setup_type,
            mode,
            runtime.shutdown_token.clone(),
            computed_fingerprint,
            || async move {
                if mode != TopologyReloadMode::Expand || joining_peers.is_empty() {
                    return Ok(());
                }
                let Some(payload) = joining_commit_payload else {
                    return Ok(());
                };
                let futs = joining_peers.into_iter().enumerate().map(|(idx, (host, client))| {
                    let payload = payload.clone();
                    async move { (idx, send_peer_commit(host, client, payload, PEER_COMMIT_TIMEOUT).await) }
                });
                let mut indexed: Vec<(usize, PeerReloadResult)> =
                    stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
                indexed.sort_by_key(|(idx, _)| *idx);
                let results: Vec<PeerReloadResult> = indexed.into_iter().map(|(_, r)| r).collect();
                let failures: Vec<String> = results
                    .iter()
                    .filter(|r| !r.success)
                    .map(|r| format!("{}: {}", r.endpoint, r.error.as_deref().unwrap_or("failed")))
                    .collect();
                *joining_results_ref.lock().await = results;
                if !failures.is_empty() {
                    return Err(StorageError::other(format!(
                        "joining standby peer(s) failed to become ready before cutover: {}",
                        failures.join("; ")
                    )));
                }
                Ok(())
            },
            move |new_store| async move {
                let updated_ctx = Arc::new(app_context.with_swapped_store(new_store));
                server_ctx_for_cutover
                    .swap_app_context(updated_ctx.clone())
                    .map_err(|err| StorageError::other(format!("failed to swap ServerContextSlot AppContext: {err}")))?;
                let _ = replace_global_app_context(updated_ctx);
                if let Some(fp) = fp_for_cutover {
                    server_ctx_for_cutover.heal_topology_fingerprint().replace(fp);
                }
                Ok(())
            },
        )
        .await
        .map_err(|err| PoolReloadError::Internal(format!("live topology hot-reload failed: {err}")))?;

    let converged_gen = if let Some(expected_gen) = expected_target_generation {
        outcome.store.sync_topology_generation_at_least(expected_gen)
    } else {
        outcome.generation
    };
    *runtime.active_volumes.write() = new_volumes;

    let joining_peer_results = joining_results.lock().await.clone();
    Ok((
        previous_generation,
        converged_gen,
        previous_pool_count,
        outcome.new_pool_count,
        joining_peer_results,
    ))
}

async fn send_peer_commit(
    host: String,
    client: PeerRestClient,
    commit_payload: String,
    rpc_timeout: Duration,
) -> PeerReloadResult {
    #[cfg(test)]
    if TEST_FAIL_PEER_COMMIT_HOST.lock().as_deref() == Some(host.as_str()) {
        return PeerReloadResult {
            endpoint: host,
            is_local: false,
            success: false,
            generation: None,
            error: Some("injected test peer commit failure".to_string()),
        };
    }

    match timeout(rpc_timeout, client.pool_reload_signal(PEER_OP_COMMIT, &commit_payload, false)).await {
        Ok(Ok(Some(raw))) => match serde_json::from_str::<PeerCommitResponse>(&raw) {
            Ok(resp) => PeerReloadResult {
                endpoint: host,
                is_local: false,
                success: true,
                generation: Some(resp.generation),
                error: None,
            },
            Err(err) => PeerReloadResult {
                endpoint: host,
                is_local: false,
                success: false,
                generation: None,
                error: Some(format!("invalid peer commit response: {err}")),
            },
        },
        Ok(Ok(None)) => PeerReloadResult {
            endpoint: host,
            is_local: false,
            success: false,
            generation: None,
            error: Some("peer returned empty commit acknowledgment".to_string()),
        },
        Ok(Err(err)) => PeerReloadResult {
            endpoint: host,
            is_local: false,
            success: false,
            generation: None,
            error: Some(err.to_string()),
        },
        Err(_) => PeerReloadResult {
            endpoint: host,
            is_local: false,
            success: false,
            generation: None,
            error: Some("peer hot-reload commit timed out".to_string()),
        },
    }
}

async fn resume_pending_reload_commit(
    runtime: &Arc<PoolReloadRuntime>,
    initial_store: &Arc<ECStore>,
    maintenance_state: PoolMaintenanceState,
    pending: PendingReloadCommit,
    actor: &str,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    let (target_endpoints, target_setup_type) =
        EndpointServerPools::from_volumes(&runtime.server_address, pending.target_volumes.clone())
            .await
            .map_err(|err| PoolReloadError::InvalidArgument(format!("failed to parse pending target endpoints: {err}")))?;

    let target_cmds: Vec<String> = target_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
    let current_endpoints = resolve_active_endpoints(initial_store);
    let current_cmds: Vec<String> = current_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
    let prev_gen = initial_store.topology_generation();
    let prev_pool_count = current_cmds.len();

    let local_gen = if current_cmds != target_cmds {
        let (_, new_gen, _, _, _) = apply_local_topology_cutover_with_barrier(
            runtime,
            initial_store,
            target_endpoints.clone(),
            target_setup_type,
            pending.mode,
            pending.target_volumes.clone(),
            Vec::new(),
            None,
            Some(pending.target_generation),
        )
        .await?;
        new_gen
    } else {
        initial_store.sync_topology_generation_at_least(pending.target_generation)
    };

    let target_gen = local_gen.max(pending.target_generation);
    let commit_payload = serde_json::to_string(&PeerCommitRequest {
        mode: pending.mode,
        volumes: pending.target_volumes.clone(),
        expected_target_generation: Some(target_gen),
    })
    .map_err(|err| PoolReloadError::Internal(format!("failed to serialize peer commit payload: {err}")))?;

    let unacked_set: HashSet<String> = pending.unacknowledged_peers.iter().cloned().collect();
    let notification_sys = current_notification_system().or_else(get_global_notification_sys);
    let remote_peers: Vec<(String, PeerRestClient)> =
        build_peer_clients_for_endpoints(&target_endpoints, notification_sys.as_ref())
            .into_iter()
            .filter(|(host, _, _)| unacked_set.is_empty() || unacked_set.contains(host))
            .map(|(host, _, client)| (host, client))
            .collect();

    let mut peer_results = vec![PeerReloadResult {
        endpoint: runtime.server_address.clone(),
        is_local: true,
        success: true,
        generation: Some(target_gen),
        error: None,
    }];

    if !remote_peers.is_empty() {
        let futs = remote_peers.into_iter().enumerate().map(|(idx, (host, client))| {
            let payload = commit_payload.clone();
            async move { (idx, send_peer_commit(host, client, payload, PEER_COMMIT_TIMEOUT).await) }
        });
        let mut indexed: Vec<(usize, PeerReloadResult)> =
            stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
        indexed.sort_by_key(|(idx, _)| *idx);
        peer_results.extend(indexed.into_iter().map(|(_, r)| r));
    }

    let completed_at = now_rfc3339();
    let new_store = resolve_store(runtime)?;
    let new_pool_meta = new_store.pool_meta.read().await.clone();
    let active_pools = summarize_endpoint_pools(&target_endpoints, Some(&new_pool_meta));
    let transition_kind = match pending.mode {
        TopologyReloadMode::Expand => TopologyTransitionKind::Expand,
        TopologyReloadMode::Decommission => TopologyTransitionKind::Decommission,
    };

    finalize_commit_convergence(
        runtime,
        &new_store,
        &target_endpoints,
        maintenance_state,
        true,
        pending.mode,
        transition_kind,
        pending.target_volumes,
        active_pools,
        prev_gen,
        target_gen,
        prev_pool_count,
        target_cmds.len(),
        peer_results,
        None,
        completed_at,
        actor,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn finalize_commit_convergence(
    runtime: &Arc<PoolReloadRuntime>,
    new_store: &Arc<ECStore>,
    target_endpoints: &EndpointServerPools,
    prior_state: PoolMaintenanceState,
    was_maintenance_active: bool,
    reload_mode: TopologyReloadMode,
    transition_kind: TopologyTransitionKind,
    candidate_volumes: Vec<String>,
    active_pools: Vec<PoolGeometrySummary>,
    prev_gen: u64,
    new_gen: u64,
    prev_pool_count: usize,
    new_pool_count: usize,
    peer_results: Vec<PeerReloadResult>,
    preflight: Option<PoolPreflightReport>,
    completed_at: String,
    actor: &str,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    let mut unacknowledged_peers = Vec::new();
    let mut failed_summaries = Vec::new();
    for r in &peer_results {
        if !r.is_local {
            let gen_mismatch = r.generation.is_some_and(|g| g < new_gen);
            if !r.success || gen_mismatch {
                unacknowledged_peers.push(r.endpoint.clone());
                let detail = if !r.success {
                    r.error.as_deref().unwrap_or("failed").to_string()
                } else {
                    format!("peer generation {:?} lags target generation {new_gen}", r.generation)
                };
                failed_summaries.push(format!("{}: {detail}", r.endpoint));
            }
        }
    }

    let next_epoch = prior_state.epoch.max(runtime.maintenance.read().epoch).saturating_add(1);

    if !unacknowledged_peers.is_empty() {
        let pending_record = PendingReloadCommit {
            target_generation: new_gen,
            target_volumes: candidate_volumes.clone(),
            mode: reload_mode,
            unacknowledged_peers: unacknowledged_peers.clone(),
            started_at: prior_state
                .pending_commit
                .as_ref()
                .map_or_else(|| completed_at.clone(), |p| p.started_at.clone()),
        };
        let err_summary = failed_summaries.join("; ");
        let degraded_state = PoolMaintenanceState {
            epoch: next_epoch,
            active: true,
            mode: Some(reload_mode),
            entered_at: prior_state.entered_at.or_else(|| Some(completed_at.clone())),
            entered_by: prior_state.entered_by.or_else(|| Some(actor.to_string())),
            reason: prior_state.reason,
            config_locked: true,
            config_file_path: Some(runtime.configured_config_path.display().to_string()),
            baseline_config_sha256: prior_state.baseline_config_sha256,
            baseline_file_meta: prior_state.baseline_file_meta,
            locked_volumes: prior_state.locked_volumes,
            locked_pools: prior_state.locked_pools,
            locked_topology_generation: new_gen,
            pending_commit: Some(pending_record),
            last_check_at: preflight
                .as_ref()
                .map(|p| p.config_check.checked_at.clone())
                .or(prior_state.last_check_at),
            last_check_passed: Some(true),
            last_preflight_at: preflight
                .as_ref()
                .map(|p| p.checked_at.clone())
                .or(prior_state.last_preflight_at),
            last_preflight_ready: Some(true),
            last_reload_at: Some(completed_at.clone()),
            last_reload_generation: Some(new_gen),
            last_error: Some(err_summary.clone()),
        };

        // Always update in-memory state first when recording `pending_commit` so even
        // a transient storage error cannot make the coordinator forget unacked peers.
        *runtime.maintenance.write() = degraded_state.clone();
        sync_local_sidecar_lock(runtime, true);
        let persist_err = save_persisted_maintenance_state(new_store, &degraded_state).await.err();
        let _ = sync_maintenance_to_peers(target_endpoints, &degraded_state).await;
        if let Some(err) = persist_err {
            warn!(
                event = EVENT_POOL_HOT_RELOAD,
                component = LOG_COMPONENT_POOL_RELOAD,
                subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                error = %err,
                "Failed to persist pending_commit record after partial peer commit failure; keeping in-memory pending_commit active"
            );
        }

        let message = format!(
            "Partial hot-reload committed locally at generation {new_gen}, but {} peer(s) failed to converge ({err_summary}); maintenance mode remains active with pending_commit — retry exit/reload to converge.",
            unacknowledged_peers.len()
        );
        warn!(
            event = EVENT_POOL_HOT_RELOAD,
            component = LOG_COMPONENT_POOL_RELOAD,
            subsystem = LOG_SUBSYSTEM_MAINTENANCE,
            mode = reload_mode.as_str(),
            actor = %actor,
            new_generation = new_gen,
            unacknowledged_peers = ?unacknowledged_peers,
            "Hot-reload entered pending_commit convergence state due to peer commit failure"
        );

        return Ok(PoolHotReloadResponse {
            reloaded: true,
            aborted: false,
            maintenance_exited: false,
            zero_downtime: false,
            process_pid: std::process::id(),
            previous_generation: prev_gen,
            new_generation: new_gen,
            previous_pool_count: prev_pool_count,
            new_pool_count,
            transition_kind,
            active_volumes: candidate_volumes,
            active_pools,
            peer_results,
            preflight,
            message,
            completed_at,
        });
    }

    if was_maintenance_active {
        let inactive_state = PoolMaintenanceState {
            epoch: next_epoch,
            active: false,
            mode: None,
            entered_at: None,
            entered_by: None,
            reason: None,
            config_locked: false,
            config_file_path: Some(runtime.configured_config_path.display().to_string()),
            baseline_config_sha256: None,
            baseline_file_meta: None,
            locked_volumes: Vec::new(),
            locked_pools: Vec::new(),
            locked_topology_generation: new_gen,
            pending_commit: None,
            last_check_at: preflight
                .as_ref()
                .map(|p| p.config_check.checked_at.clone())
                .or(prior_state.last_check_at),
            last_check_passed: Some(true),
            last_preflight_at: preflight
                .as_ref()
                .map(|p| p.checked_at.clone())
                .or(prior_state.last_preflight_at),
            last_preflight_ready: Some(true),
            last_reload_at: Some(completed_at.clone()),
            last_reload_generation: Some(new_gen),
            last_error: None,
        };
        // Persist durable inactive tombstone FIRST and propagate storage errors before
        // clearing local maintenance state or releasing the sidecar lock (`@overtrue` #2).
        save_persisted_maintenance_state(new_store, &inactive_state).await?;
        *runtime.maintenance.write() = inactive_state.clone();
        *runtime.config_file_lock.lock() = None;
        let _ = sync_maintenance_to_peers(target_endpoints, &inactive_state).await;
    } else {
        let mut state = runtime.maintenance.write();
        state.last_reload_at = Some(completed_at.clone());
        state.last_reload_generation = Some(new_gen);
        state.last_error = None;
    }

    trigger_fleet_capability_probe_refresh();
    if target_endpoints.as_ref().len() > 1 {
        let proof_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while !has_decommission_target_fence_fleet_proof() && tokio::time::Instant::now() < proof_deadline {
            trigger_fleet_capability_probe_refresh();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    let message = format!(
        "Zero-downtime pool {} hot-reload succeeded (pools: {prev_pool_count} -> {new_pool_count}, generation: {prev_gen} -> {new_gen}, pid: {}).",
        reload_mode.as_str(),
        std::process::id()
    );

    info!(
        event = EVENT_POOL_HOT_RELOAD,
        component = LOG_COMPONENT_POOL_RELOAD,
        subsystem = LOG_SUBSYSTEM_MAINTENANCE,
        mode = reload_mode.as_str(),
        actor = %actor,
        previous_pool_count = prev_pool_count,
        new_pool_count,
        previous_generation = prev_gen,
        new_generation = new_gen,
        process_pid = std::process::id(),
        "Completed zero-downtime pool topology hot-reload"
    );

    Ok(PoolHotReloadResponse {
        reloaded: true,
        aborted: false,
        maintenance_exited: was_maintenance_active,
        zero_downtime: true,
        process_pid: std::process::id(),
        previous_generation: prev_gen,
        new_generation: new_gen,
        previous_pool_count: prev_pool_count,
        new_pool_count,
        transition_kind,
        active_volumes: candidate_volumes,
        active_pools,
        peer_results,
        preflight,
        message,
        completed_at,
    })
}

async fn execute_hot_reload_orchestrated(
    runtime: &Arc<PoolReloadRuntime>,
    mode_override: Option<TopologyReloadMode>,
    volumes: Option<Vec<String>>,
    volumes_spec: Option<String>,
    config_file_path: Option<String>,
    require_maintenance: bool,
    actor: &str,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    let _ = validate_caller_config_file_path(runtime, config_file_path.as_deref())?;
    let _orchestration_guard = OrchestrationGuard::try_acquire(runtime)?;

    let store = resolve_store(runtime)?;
    reconcile_maintenance_state_from_store(runtime, &store).await;
    let maintenance_state = runtime.maintenance.read().clone();

    // If a prior commit partially succeeded and recorded `pending_commit`, resume
    // convergence idempotently instead of failing mode checks or treating the
    // coordinator's already-switched topology as a `Noop` (`@overtrue` #1).
    if let Some(pending) = maintenance_state.pending_commit.clone() {
        return resume_pending_reload_commit(runtime, &store, maintenance_state, pending, actor).await;
    }

    if require_maintenance && !maintenance_state.active {
        return Err(PoolReloadError::PreconditionFailed(
            "cluster is not in pool maintenance mode; enter maintenance mode and run preflight before hot-reloading".to_string(),
        ));
    }

    let preflight = preflight_pool_reload_inner(
        runtime,
        &store,
        PoolPreflightRequest {
            mode: mode_override.or(maintenance_state.mode),
            volumes: volumes.clone(),
            volumes_spec: volumes_spec.clone(),
            config_file_path: config_file_path.clone(),
        },
        require_maintenance,
    )
    .await?;

    if !preflight.ready || (require_maintenance && !preflight.ready_for_hot_reload) {
        return Err(PoolReloadError::PreconditionFailed(format!(
            "hot-reload aborted because preflight checks failed: {}",
            preflight.errors.join("; ")
        )));
    }

    let transition_kind = preflight.config_check.transition_kind;
    let candidate_volumes = preflight.config_check.candidate_volumes.clone();
    let current_endpoints = resolve_active_endpoints(&store);
    let current_gen = store.topology_generation();
    let was_active = maintenance_state.active;

    // No-op topology: ONLY write inactive tombstone & sync peers if maintenance
    // mode was actually active (`R-P1-2`, `R-P3-2`).
    if transition_kind == TopologyTransitionKind::Noop {
        if was_active {
            let next_epoch = maintenance_state
                .epoch
                .max(runtime.maintenance.read().epoch)
                .saturating_add(1);
            let mut next_state = maintenance_state.clone();
            next_state.epoch = next_epoch;
            next_state.active = false;
            next_state.config_locked = false;
            next_state.mode = None;
            next_state.pending_commit = None;
            next_state.baseline_config_sha256 = None;
            next_state.baseline_file_meta = None;
            next_state.locked_volumes.clear();
            next_state.locked_pools.clear();
            next_state.last_error = None;

            save_persisted_maintenance_state(&store, &next_state).await?;
            *runtime.maintenance.write() = next_state.clone();
            *runtime.config_file_lock.lock() = None;
            let _ = sync_maintenance_to_peers(&current_endpoints, &next_state).await;
        }

        let pool_meta = store.pool_meta.read().await.clone();
        let active_pools = summarize_endpoint_pools(&current_endpoints, Some(&pool_meta));
        let message = if was_active {
            "Exited maintenance mode; active topology was already up to date.".to_string()
        } else {
            "Active topology is already up to date; no reload required.".to_string()
        };
        return Ok(PoolHotReloadResponse {
            reloaded: false,
            aborted: false,
            maintenance_exited: was_active,
            zero_downtime: true,
            process_pid: std::process::id(),
            previous_generation: current_gen,
            new_generation: current_gen,
            previous_pool_count: active_pools.len(),
            new_pool_count: active_pools.len(),
            transition_kind,
            active_volumes: active_volumes_from_runtime(runtime, &current_endpoints),
            active_pools,
            peer_results: Vec::new(),
            preflight: Some(preflight),
            message,
            completed_at: now_rfc3339(),
        });
    }

    let reload_mode = match transition_kind {
        TopologyTransitionKind::Expand => TopologyReloadMode::Expand,
        TopologyTransitionKind::Decommission => TopologyReloadMode::Decommission,
        _ => {
            return Err(PoolReloadError::PreconditionFailed(
                "cannot hot-reload invalid topology transition".to_string(),
            ));
        }
    };

    let (target_endpoints, target_setup_type) =
        EndpointServerPools::from_volumes(&runtime.server_address, candidate_volumes.clone())
            .await
            .map_err(|err| PoolReloadError::InvalidArgument(format!("failed to parse target endpoints: {err}")))?;

    let local_in_target = target_endpoints
        .as_ref()
        .iter()
        .any(|pool| pool.endpoints.as_ref().iter().any(|ep| ep.is_local));
    if !local_in_target {
        return Err(PoolReloadError::PreconditionFailed(
            "this node is being removed from the cluster topology; trigger decommission hot-reload from a surviving pool node"
                .to_string(),
        ));
    }

    let local_is_elected_writer = target_endpoints
        .as_ref()
        .first()
        .and_then(|pool| pool.endpoints.as_ref().first())
        .is_some_and(|ep| ep.is_local);

    let notification_sys = current_notification_system().or_else(get_global_notification_sys);
    let mut remote_peers: Vec<(String, PeerRestClient)> =
        build_peer_clients_for_endpoints(&target_endpoints, notification_sys.as_ref())
            .into_iter()
            .map(|(host, _, client)| (host, client))
            .collect();

    let planned_target_gen = current_gen.saturating_add(1);
    let mut commit_payload = serde_json::to_string(&PeerCommitRequest {
        mode: reload_mode,
        volumes: candidate_volumes.clone(),
        expected_target_generation: Some(planned_target_gen),
    })
    .map_err(|err| PoolReloadError::Internal(format!("failed to serialize peer commit payload: {err}")))?;

    let mut peer_results = Vec::with_capacity(remote_peers.len() + 1);
    let mut effective_expected_gen = planned_target_gen;

    // Ensure the elected pool.bin bootstrap writer (first endpoint of target pool 0)
    // commits first with an outer timeout (`120s`) strictly larger than its inner
    // barrier (`60s`) and standby join wait (`45s`).
    if !local_is_elected_writer
        && let Some(elected_host) = target_endpoints
            .as_ref()
            .first()
            .and_then(|pool| pool.endpoints.as_ref().first())
            .map(|ep| ep.host_port())
        && let Some(pos) = remote_peers.iter().position(|(host, _)| host == &elected_host)
    {
        let (host, client) = remote_peers.remove(pos);
        let writer_result = send_peer_commit(host, client, commit_payload.clone(), ELECTED_WRITER_COMMIT_TIMEOUT).await;
        if !writer_result.success {
            return Err(PoolReloadError::Internal(format!(
                "elected pool metadata writer `{}` failed to commit hot-reload: {}",
                writer_result.endpoint,
                writer_result.error.as_deref().unwrap_or("unknown error")
            )));
        }
        if let Some(writer_gen) = writer_result.generation {
            effective_expected_gen = effective_expected_gen.max(writer_gen);
            commit_payload = serde_json::to_string(&PeerCommitRequest {
                mode: reload_mode,
                volumes: candidate_volumes.clone(),
                expected_target_generation: Some(effective_expected_gen),
            })
            .map_err(|err| PoolReloadError::Internal(format!("failed to serialize peer commit payload: {err}")))?;
        }
        peer_results.push(writer_result);
    }

    let joining_peers = if reload_mode == TopologyReloadMode::Expand && local_is_elected_writer {
        let joining_hosts = joining_peer_hosts(&current_endpoints, &target_endpoints);
        let mut joining = Vec::new();
        let mut remaining = Vec::with_capacity(remote_peers.len());
        for (host, client) in remote_peers {
            if joining_hosts.contains(&host) {
                joining.push((host, client));
            } else {
                remaining.push((host, client));
            }
        }
        remote_peers = remaining;
        joining
    } else {
        Vec::new()
    };

    let (prev_gen, new_gen, prev_pool_count, new_pool_count, joining_peer_results) = apply_local_topology_cutover_with_barrier(
        runtime,
        &store,
        target_endpoints.clone(),
        target_setup_type,
        reload_mode,
        candidate_volumes.clone(),
        joining_peers,
        Some(commit_payload.clone()),
        Some(effective_expected_gen),
    )
    .await?;

    if new_gen != effective_expected_gen {
        commit_payload = serde_json::to_string(&PeerCommitRequest {
            mode: reload_mode,
            volumes: candidate_volumes.clone(),
            expected_target_generation: Some(new_gen),
        })
        .map_err(|err| PoolReloadError::Internal(format!("failed to serialize peer commit payload: {err}")))?;
    }

    peer_results.insert(
        0,
        PeerReloadResult {
            endpoint: runtime.server_address.clone(),
            is_local: true,
            success: true,
            generation: Some(new_gen),
            error: None,
        },
    );
    peer_results.extend(joining_peer_results);

    if !remote_peers.is_empty() {
        let futs = remote_peers.into_iter().enumerate().map(|(idx, (host, client))| {
            let payload = commit_payload.clone();
            async move { (idx, send_peer_commit(host, client, payload, PEER_COMMIT_TIMEOUT).await) }
        });
        let mut indexed: Vec<(usize, PeerReloadResult)> =
            stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
        indexed.sort_by_key(|(idx, _)| *idx);
        peer_results.extend(indexed.into_iter().map(|(_, r)| r));
    }

    let completed_at = now_rfc3339();
    let new_store = resolve_store(runtime)?;
    let new_pool_meta = new_store.pool_meta.read().await.clone();
    let active_pools = summarize_endpoint_pools(&target_endpoints, Some(&new_pool_meta));

    finalize_commit_convergence(
        runtime,
        &new_store,
        &target_endpoints,
        maintenance_state,
        was_active,
        reload_mode,
        transition_kind,
        candidate_volumes,
        active_pools,
        prev_gen,
        new_gen,
        prev_pool_count,
        new_pool_count,
        peer_results,
        Some(preflight),
        completed_at,
        actor,
    )
    .await
}

/// Phase 4a: Exit Maintenance Mode — either applying the validated new pool
/// topology via zero-downtime hot-reload (`apply = true`) or aborting cleanly
/// (`apply = false`) while keeping the locked in-memory topology untouched.
pub(crate) async fn exit_maintenance(
    slot: Option<&Arc<ServerContextSlot>>,
    req: ExitMaintenanceRequest,
    actor: String,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let _ = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?;

    if !req.apply {
        let _gate = runtime.reload_gate.lock().await;
        let store = resolve_store(&runtime)?;
        reconcile_maintenance_state_from_store(&runtime, &store).await;
        let state = runtime.maintenance.read().clone();

        if !state.active {
            return Err(PoolReloadError::Conflict("cluster is not currently in pool maintenance mode".to_string()));
        }

        if state.pending_commit.is_some() && !req.force.unwrap_or(false) {
            return Err(PoolReloadError::Conflict(
                "a partially committed hot-reload is awaiting peer convergence; retry exit with apply=true to converge peers, or pass force=true to force-clear maintenance mode"
                    .to_string(),
            ));
        }

        let current_endpoints = resolve_active_endpoints(&store);
        let pool_meta = store.pool_meta.read().await.clone();
        let active_pools = summarize_endpoint_pools(&current_endpoints, Some(&pool_meta));
        let current_gen = store.topology_generation();
        let next_epoch = state.epoch.max(runtime.maintenance.read().epoch).saturating_add(1);

        let next_state = PoolMaintenanceState {
            epoch: next_epoch,
            active: false,
            mode: None,
            entered_at: None,
            entered_by: None,
            reason: None,
            config_locked: false,
            config_file_path: Some(runtime.configured_config_path.display().to_string()),
            baseline_config_sha256: None,
            baseline_file_meta: None,
            locked_volumes: Vec::new(),
            locked_pools: Vec::new(),
            locked_topology_generation: current_gen,
            pending_commit: None,
            last_check_at: state.last_check_at,
            last_check_passed: state.last_check_passed,
            last_preflight_at: state.last_preflight_at,
            last_preflight_ready: state.last_preflight_ready,
            last_reload_at: state.last_reload_at,
            last_reload_generation: state.last_reload_generation,
            last_error: None,
        };

        // Persist durable inactive tombstone FIRST and propagate any write error
        // BEFORE clearing local active state or releasing locks (`@overtrue` #2).
        save_persisted_maintenance_state(&store, &next_state).await?;
        *runtime.maintenance.write() = next_state.clone();
        *runtime.config_file_lock.lock() = None;
        let _ = sync_maintenance_to_peers(&current_endpoints, &next_state).await;

        info!(
            event = EVENT_POOL_MAINTENANCE_STATE,
            component = LOG_COMPONENT_POOL_RELOAD,
            subsystem = LOG_SUBSYSTEM_MAINTENANCE,
            state = "aborted",
            epoch = next_epoch,
            actor = %actor,
            topology_generation = current_gen,
            "Aborted pool maintenance mode; active in-memory configuration remains unchanged"
        );

        return Ok(PoolHotReloadResponse {
            reloaded: false,
            aborted: true,
            maintenance_exited: true,
            zero_downtime: true,
            process_pid: std::process::id(),
            previous_generation: current_gen,
            new_generation: current_gen,
            previous_pool_count: active_pools.len(),
            new_pool_count: active_pools.len(),
            transition_kind: TopologyTransitionKind::Noop,
            active_volumes: active_volumes_from_runtime(&runtime, &current_endpoints),
            active_pools,
            peer_results: Vec::new(),
            preflight: None,
            message: "Exited pool maintenance mode without applying changes; original topology remains active.".to_string(),
            completed_at: now_rfc3339(),
        });
    }

    let fallback_mode = req.mode.or_else(|| runtime.maintenance.read().mode);
    execute_hot_reload_orchestrated(&runtime, fallback_mode, req.volumes, req.volumes_spec, req.config_file_path, true, &actor)
        .await
}

/// Phase 4b: Explicit hot-reload endpoint (`POST /rustfs/admin/v3/pools/reload`).
pub(crate) async fn hot_reload_pools(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolReloadRequest,
    actor: String,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let require_maintenance = req.require_maintenance.unwrap_or(true);
    execute_hot_reload_orchestrated(
        &runtime,
        req.mode,
        req.volumes,
        req.volumes_spec,
        req.config_file_path,
        require_maintenance,
        &actor,
    )
    .await
}

/// Linux `SIGHUP` (`systemctl reload rustfs`) entry point: validates the staged
/// configuration file and performs zero-downtime live hot-reload if valid.
pub(crate) async fn handle_sighup_hot_reload() {
    let runtime = match resolve_runtime(None) {
        Ok(rt) => rt,
        Err(err) => {
            warn!(
                event = EVENT_POOL_HOT_RELOAD,
                component = LOG_COMPONENT_POOL_RELOAD,
                subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                trigger = "sighup",
                error = %err,
                "Ignoring SIGHUP because pool reload runtime is not initialized"
            );
            return;
        }
    };

    // Under fleet-wide `systemctl reload rustfs`, only the elected writer node
    // (endpoint 0 of Pool 0) orchestrates distributed cluster-wide reload; other
    // nodes defer to the elected writer's `PEER_OP_COMMIT` (`R-P1-1`).
    if let Ok(store) = resolve_store(&runtime) {
        let active_eps = resolve_active_endpoints(&store);
        let has_remote_peers = active_eps
            .as_ref()
            .iter()
            .any(|p| p.endpoints.as_ref().iter().any(|ep| !ep.is_local));
        let local_is_writer = active_eps
            .as_ref()
            .first()
            .and_then(|p| p.endpoints.as_ref().first())
            .is_some_and(|ep| ep.is_local);
        if has_remote_peers && !local_is_writer {
            let _guard = ReloadLifecycleGuard::begin(&runtime.hooks);
            info!(
                event = EVENT_POOL_HOT_RELOAD,
                component = LOG_COMPONENT_POOL_RELOAD,
                subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                trigger = "sighup",
                "Deferring SIGHUP cluster hot-reload orchestration to elected pool-0 writer node"
            );
            return;
        }
    }

    let mode = runtime.maintenance.read().mode;
    info!(
        event = EVENT_POOL_HOT_RELOAD,
        component = LOG_COMPONENT_POOL_RELOAD,
        subsystem = LOG_SUBSYSTEM_MAINTENANCE,
        trigger = "sighup",
        maintenance_active = runtime.maintenance.read().active,
        "Received SIGHUP; running config verification and zero-downtime pool hot-reload"
    );

    match execute_hot_reload_orchestrated(&runtime, mode, None, None, None, false, "signal:SIGHUP").await {
        Ok(resp) => {
            info!(
                event = EVENT_POOL_HOT_RELOAD,
                component = LOG_COMPONENT_POOL_RELOAD,
                subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                trigger = "sighup",
                reloaded = resp.reloaded,
                previous_pool_count = resp.previous_pool_count,
                new_pool_count = resp.new_pool_count,
                new_generation = resp.new_generation,
                "SIGHUP pool hot-reload completed"
            );
        }
        Err(err) => {
            error!(
                event = EVENT_POOL_HOT_RELOAD,
                component = LOG_COMPONENT_POOL_RELOAD,
                subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                trigger = "sighup",
                error = %err,
                "SIGHUP pool hot-reload rejected; active topology kept intact"
            );
        }
    }
}

/// Authenticated peer RPC dispatcher for `POOL_RELOAD_SIGNAL_SUBSYSTEM`.
pub(crate) async fn handle_peer_pool_reload_signal(
    server_ctx: Option<&Arc<ServerContextSlot>>,
    op: &str,
    payload: &str,
    _dry_run: bool,
) -> Response<SignalServiceResponse> {
    let ok_resp = |json: Option<String>| {
        Response::new(SignalServiceResponse {
            success: true,
            error_info: None,
            protocol_version: rustfs_protos::DYNAMIC_CONFIG_PROTOCOL_VERSION,
            config_fingerprint: json,
        })
    };
    let err_resp = |msg: String| {
        Response::new(SignalServiceResponse {
            success: false,
            error_info: Some(msg),
            protocol_version: rustfs_protos::DYNAMIC_CONFIG_PROTOCOL_VERSION,
            config_fingerprint: None,
        })
    };

    let runtime = match resolve_runtime(server_ctx) {
        Ok(rt) => rt,
        Err(err) => return err_resp(err.to_string()),
    };

    match op {
        PEER_OP_PROBE => {
            if !payload.trim().is_empty()
                && let Err(err) = serde_json::from_str::<PeerProbeRequest>(payload)
            {
                return err_resp(format!("invalid probe payload: {err}"));
            }
            // Security invariant (`R-P0-2`): ALWAYS read this peer's own configured
            // `RUSTFS_CONFIG_FILE`, ignoring any peer-supplied `config_file_path`.
            let resp = local_probe_response(&runtime).await;
            match serde_json::to_string(&resp) {
                Ok(json) => ok_resp(Some(json)),
                Err(err) => err_resp(format!("failed to serialize probe response: {err}")),
            }
        }
        PEER_OP_SYNC_MAINTENANCE => {
            let mut req: PeerSyncMaintenanceRequest = match serde_json::from_str(payload) {
                Ok(req) => req,
                Err(err) => return err_resp(format!("invalid sync_maintenance payload: {err}")),
            };
            // Security & monotonic epoch invariants (`R-P0-2`, `R-P1-2`):
            // 1. Always bind to this peer's own `configured_config_path`.
            // 2. Ignore out-of-order RPCs carrying a stale `epoch`.
            req.state.config_file_path = Some(runtime.configured_config_path.display().to_string());
            let should_apply = {
                let current = runtime.maintenance.read();
                req.state.epoch >= current.epoch
            };
            if should_apply {
                let active = req.state.active;
                *runtime.maintenance.write() = req.state;
                let rt_clone = runtime.clone();
                let _ = tokio::task::spawn_blocking(move || sync_local_sidecar_lock(&rt_clone, active)).await;
                if !active {
                    trigger_fleet_capability_probe_refresh();
                }
            }
            ok_resp(None)
        }
        PEER_OP_COMMIT => {
            if test_fault_enabled("fail_peer_commit") {
                return err_resp("injected peer commit failure".to_string());
            }

            let req: PeerCommitRequest = match serde_json::from_str(payload) {
                Ok(req) => req,
                Err(err) => return err_resp(format!("invalid commit payload: {err}")),
            };
            if let Err(cap_err) = estimate_volume_expansion_count(&req.volumes) {
                return err_resp(cap_err);
            }
            let (target_endpoints, target_setup_type) =
                match EndpointServerPools::from_volumes(&runtime.server_address, req.volumes.clone()).await {
                    Ok(parsed) => parsed,
                    Err(err) => return err_resp(format!("peer endpoint parse failed: {err}")),
                };
            let target_cmds: Vec<String> = target_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();

            // Newly added pool nodes start in `pool_join_standby` with the expanded
            // target volumes already configured. Wake them immediately and wait until
            // object store, AppContext, AND distributed NotificationSys are installed.
            let store = match runtime.server_ctx.installed_object_store() {
                Some(s) => s,
                None => {
                    let configured = runtime.active_volumes.read().clone();
                    let configured_matches = EndpointServerPools::from_volumes(&runtime.server_address, configured)
                        .await
                        .ok()
                        .is_some_and(|(eps, _)| {
                            let cmds: Vec<String> = eps.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
                            cmds == target_cmds
                        });
                    if !configured_matches {
                        return err_resp(
                            "joining peer is not yet initialized and its volumes do not match commit target".to_string(),
                        );
                    }
                    if let Some(target) = runtime.server_ctx.bootstrap_target() {
                        target.notify_pool_join_wakeup();
                    }
                    let deadline = tokio::time::Instant::now() + JOINING_PEER_STANDBY_WAIT;
                    let mut ticks = 0u32;
                    loop {
                        let store_ready = runtime.server_ctx.installed_object_store();
                        let app_ready = runtime.server_ctx.installed_app_context().is_some();
                        let notif_ready = target_setup_type != SetupType::DistErasure
                            || current_notification_system().is_some()
                            || get_global_notification_sys().is_some();
                        if let Some(ready_store) = store_ready
                            && app_ready
                            && notif_ready
                        {
                            break ready_store;
                        }
                        if tokio::time::Instant::now() >= deadline {
                            return err_resp(
                                "joining peer timed out waiting for full post-startup readiness after pool.bin commit"
                                    .to_string(),
                            );
                        }
                        ticks = ticks.saturating_add(1);
                        if ticks.is_multiple_of(10)
                            && let Some(target) = runtime.server_ctx.bootstrap_target()
                        {
                            target.notify_pool_join_wakeup();
                        }
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                }
            };

            // Idempotent commit: if this peer already converged to the exact target
            // pool topology (e.g. a newly joined node or retry), align generation,
            // clear maintenance state, and report success without redundant cutover.
            let current_endpoints = resolve_active_endpoints(&store);
            let current_cmds: Vec<String> = current_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
            if current_cmds == target_cmds {
                let converged_gen = if let Some(expected_gen) = req.expected_target_generation {
                    store.sync_topology_generation_at_least(expected_gen)
                } else {
                    store.topology_generation()
                };
                *runtime.config_file_lock.lock() = None;
                {
                    let mut state = runtime.maintenance.write();
                    state.epoch = state.epoch.saturating_add(1);
                    state.active = false;
                    state.config_locked = false;
                    state.mode = None;
                    state.pending_commit = None;
                    state.last_reload_at = Some(now_rfc3339());
                    state.last_reload_generation = Some(converged_gen);
                    state.last_error = None;
                }
                let json = serde_json::to_string(&PeerCommitResponse {
                    generation: converged_gen,
                    pool_count: target_cmds.len(),
                })
                .ok();
                return ok_resp(json);
            }

            let peer_is_elected_writer = target_endpoints
                .as_ref()
                .first()
                .and_then(|pool| pool.endpoints.as_ref().first())
                .is_some_and(|ep| ep.is_local);
            let joining_peers = if req.mode == TopologyReloadMode::Expand && peer_is_elected_writer {
                let joining_hosts = joining_peer_hosts(&current_endpoints, &target_endpoints);
                let notification_sys = current_notification_system().or_else(get_global_notification_sys);
                build_peer_clients_for_endpoints(&target_endpoints, notification_sys.as_ref())
                    .into_iter()
                    .filter(|(host, _, _)| joining_hosts.contains(host))
                    .map(|(host, _, client)| (host, client))
                    .collect()
            } else {
                Vec::new()
            };

            match apply_local_topology_cutover_with_barrier(
                &runtime,
                &store,
                target_endpoints,
                target_setup_type,
                req.mode,
                req.volumes,
                joining_peers,
                Some(payload.to_string()),
                req.expected_target_generation,
            )
            .await
            {
                Ok((_, new_gen, _, new_pool_count, _)) => {
                    *runtime.config_file_lock.lock() = None;
                    {
                        let mut state = runtime.maintenance.write();
                        state.epoch = state.epoch.saturating_add(1);
                        state.active = false;
                        state.config_locked = false;
                        state.mode = None;
                        state.pending_commit = None;
                        state.last_reload_at = Some(now_rfc3339());
                        state.last_reload_generation = Some(new_gen);
                        state.last_error = None;
                    }
                    let json = serde_json::to_string(&PeerCommitResponse {
                        generation: new_gen,
                        pool_count: new_pool_count,
                    })
                    .ok();
                    ok_resp(json)
                }
                Err(err) => err_resp(err.to_string()),
            }
        }
        other => err_resp(format!("unsupported pool reload signal operation: `{other}`")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_volumes_spec_handles_quotes_and_multi_pool_braces() {
        let raw = r#"https://node{1...4}:9000/data/rustfs{1...4} "https://node{5...8}:9000/data/rustfs{1...8}""#;
        let vols = split_volumes_spec(raw).expect("valid volumes spec should parse");
        assert_eq!(
            vols,
            vec![
                "https://node{1...4}:9000/data/rustfs{1...4}".to_string(),
                "https://node{5...8}:9000/data/rustfs{1...8}".to_string(),
            ]
        );
    }

    #[test]
    fn split_volumes_spec_rejects_unclosed_quote() {
        let err = split_volumes_spec(r#""https://node{1...4}:9000/data/rustfs{1...4}"#).expect_err("unclosed quote must fail");
        assert!(err.contains("unclosed quote"));
    }

    #[test]
    fn parse_env_config_parses_expansion_bom_tabs_and_trailing_comments_without_leaking_secrets() {
        let content = "\u{feff}\n\
# RustFS systemd environment file\n\
export\tRUSTFS_ADDRESS=\":9000\"\n\
RUSTFS_VOLUMES=\"https://node{1...4}:9000/data/rustfs{1...4} https://node{5...8}:9000/data/rustfs{1...8}\" # staged expansion\n\
RUSTFS_ACCESS_KEY=\"super-secret-access\"\n\
RUSTFS_SECRET_KEY=\"super-secret#password\" \t# trailing tab comment\n\
RUSTFS_REGION=cn-east-1\t# unquoted tab comment\n";
        let parsed = parse_env_config_content(content, Some(Path::new("/etc/default/rustfs"))).expect("env file should parse");
        assert_eq!(parsed.volumes.len(), 2);
        assert_eq!(parsed.volumes[0], "https://node{1...4}:9000/data/rustfs{1...4}");
        assert_eq!(parsed.volumes[1], "https://node{5...8}:9000/data/rustfs{1...8}");
        assert_eq!(parsed.address.as_deref(), Some(":9000"));
        assert_eq!(parsed.region.as_deref(), Some("cn-east-1"));
        assert_eq!(parsed.secret_key_sha256, Some(sha256_hex(b"super-secret#password")));
        assert!(parsed.access_key_sha256.is_some());
        let debug_repr = format!("{parsed:?}");
        assert!(!debug_repr.contains("super-secret-access"));
        assert!(!debug_repr.contains("super-secret#password"));
    }

    #[test]
    fn parse_env_config_never_echoes_raw_file_contents_in_errors() {
        let synthetic_header = ["-----BEGIN", "PRIVATE", "KEY-----"].join(" ");
        let sample = format!("{synthetic_header}\nsynthetic-non-env-payload-line\n");
        let err1 = parse_env_config_content(&sample, None).expect_err("non-env file must fail");
        assert!(!err1.contains(&synthetic_header));
        assert!(!err1.contains("synthetic-non-env-payload-line"));

        let err2 = parse_env_config_content("MY-SENSITIVE-TOKEN-VALUE=12345\n", None).expect_err("invalid key must fail");
        assert!(!err2.contains("MY-SENSITIVE-TOKEN-VALUE"));
        assert!(err2.contains("invalid environment key syntax at line 1"));
    }

    #[test]
    fn parse_env_config_handles_multiline_continuation_and_duplicate_warnings() {
        let content = r#"
RUSTFS_VOLUMES="https://node{1...4}:9000/data/rustfs{1...4} \
https://node{5...8}:9000/data/rustfs{1...8}"
RUSTFS_REGION="us-east-1"
RUSTFS_REGION="us-west-2"
"#;
        let parsed = parse_env_config_content(content, None).expect("continuation should parse");
        assert_eq!(parsed.volumes.len(), 2);
        assert_eq!(parsed.region.as_deref(), Some("us-west-2"));
        assert_eq!(parsed.parse_warnings.len(), 1);
    }

    #[test]
    fn caller_config_file_path_override_is_rejected_unless_matching_configured_path() {
        let slot = ServerContextSlot::new();
        let runtime = PoolReloadRuntime {
            server_ctx: slot,
            server_addr: "127.0.0.1:9000".parse().expect("addr"),
            server_address: "127.0.0.1:9000".to_string(),
            configured_config_path: PathBuf::from("/etc/default/rustfs"),
            shutdown_token: CancellationToken::new(),
            hooks: PoolReloadHooks::default(),
            active_volumes: SyncRwLock::new(Vec::new()),
            maintenance: SyncRwLock::new(PoolMaintenanceState::default()),
            config_file_lock: SyncMutex::new(None),
            reload_gate: AsyncMutex::new(()),
            orchestration_in_progress: AtomicBool::new(false),
        };

        assert!(validate_caller_config_file_path(&runtime, None).is_ok());
        assert!(validate_caller_config_file_path(&runtime, Some("   ")).is_ok());
        assert!(validate_caller_config_file_path(&runtime, Some("/etc/default/rustfs")).is_ok());
        let err =
            validate_caller_config_file_path(&runtime, Some("/etc/shadow")).expect_err("custom path override must be rejected");
        assert!(matches!(err, PoolReloadError::InvalidArgument(_)));
    }

    #[test]
    fn regular_config_reader_rejects_directories_symlinks_and_oversized_files() {
        let dir = tempfile::tempdir().expect("tempdir");
        assert!(read_and_parse_config_file_sync(dir.path()).is_err(), "directory must be rejected");

        let oversized = dir.path().join("huge.env");
        let big_body = format!("RUSTFS_REGION=\"{}\"\n", "a".repeat((MAX_CONFIG_FILE_BYTES as usize) + 64));
        std::fs::write(&oversized, big_body).expect("write oversized");
        let err = read_and_parse_config_file_sync(&oversized).expect_err("oversized config must be rejected");
        assert!(err.contains("exceeds maximum allowed size"));

        #[cfg(unix)]
        {
            let real = dir.path().join("real.env");
            std::fs::write(&real, "RUSTFS_VOLUMES=\"/data/1 /data/2 /data/3 /data/4\"\n").expect("write real");
            let link = dir.path().join("link.env");
            std::os::unix::fs::symlink(&real, &link).expect("create symlink");
            assert!(read_and_parse_config_file_sync(&link).is_err(), "symlink must be rejected by O_NOFOLLOW");
        }
    }

    #[test]
    fn brace_expansion_estimator_blocks_exponential_dos() {
        let huge = vec!["http://node{1...1000}:9000/data/disk{1...1000}".to_string()];
        let err = estimate_volume_expansion_count(&huge).expect_err("1,000,000 endpoints must be rejected");
        assert!(err.contains("maximum allowed endpoint count"));
    }

    #[test]
    fn query_rlimit_nofile_returns_reasonable_limits_on_unix() {
        let (soft, hard) = query_rlimit_nofile();
        #[cfg(unix)]
        {
            assert!(soft.is_some());
            assert!(hard.is_some());
            assert!(soft.unwrap_or(0) > 0);
        }
        #[cfg(not(unix))]
        {
            assert!(soft.is_none());
            assert!(hard.is_none());
        }
    }

    #[test]
    fn sidecar_lockfile_allows_atomic_rename_and_editor_flock_on_config_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = dir.path().join("rustfs.env");
        std::fs::write(&cfg, "RUSTFS_VOLUMES=\"/data/1 /data/2 /data/3 /data/4\"\n").expect("write cfg");
        let (_, base_meta) = inspect_config_file_sync(&cfg);
        assert!(base_meta.is_some());

        let lock = MaintenanceConfigFileLock::acquire(&cfg).expect("sidecar lock should succeed");
        #[cfg(unix)]
        {
            // External editor taking exclusive `flock -x` on `rustfs.env` itself MUST succeed!
            let editor = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .open(&cfg)
                .expect("open cfg");
            rustix::fs::flock(&editor, rustix::fs::FlockOperation::NonBlockingLockExclusive)
                .expect("editor flock on env file must not be blocked by sidecar lock");
            let _ = rustix::fs::flock(&editor, rustix::fs::FlockOperation::Unlock);

            // Second sidecar lock attempt must fail while held.
            assert!(
                MaintenanceConfigFileLock::acquire(&cfg).is_none(),
                "second exclusive sidecar lock must be blocked while active"
            );
        }

        // Atomic `mv tmp rustfs.env` replacement must succeed and be detected as drift.
        let tmp = dir.path().join("rustfs.env.tmp");
        std::fs::write(
            &tmp,
            "RUSTFS_VOLUMES=\"/data/1 /data/2 /data/3 /data/4 /data/5 /data/6 /data/7 /data/8\"\n",
        )
        .expect("write tmp");
        std::fs::rename(&tmp, &cfg).expect("atomic rename");
        let (_, next_meta) = inspect_config_file_sync(&cfg);
        assert_ne!(base_meta, next_meta, "drift detector must observe atomic rename");

        drop(lock);
        assert!(
            MaintenanceConfigFileLock::acquire(&cfg).is_some(),
            "sidecar lock must be re-acquirable after drop"
        );
    }

    #[test]
    fn persisted_maintenance_record_backward_compat_and_tombstone_epoch() {
        let legacy_json = r#"{"mode":"expand","configLocked":true,"lockedTopologyGeneration":0}"#;
        let parsed: PersistedMaintenanceRecord = serde_json::from_str(legacy_json).expect("legacy json");
        let state = PoolMaintenanceState::from(parsed);
        assert!(state.active, "legacy record without active field must default to active=true");
        assert_eq!(state.epoch, 1, "legacy active record with epoch=0 must normalize to epoch=1");

        let tombstone_state = PoolMaintenanceState {
            epoch: 2,
            active: false,
            ..Default::default()
        };
        let encoded = serde_json::to_vec(&tombstone_state).expect("encode tombstone");
        let decoded: PersistedMaintenanceRecord = serde_json::from_slice(&encoded).expect("decode tombstone");
        let roundtrip = PoolMaintenanceState::from(decoded);
        assert!(!roundtrip.active, "tombstone must remain inactive");
        assert_eq!(roundtrip.epoch, 2);
    }

    struct DummyTestIam;

    impl crate::runtime_sources::IamInterface for DummyTestIam {
        fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
            panic!("pool_reload unit tests do not invoke IAM handle")
        }

        fn is_ready(&self) -> bool {
            false
        }
    }

    struct DummyTestKms;

    impl crate::runtime_sources::KmsInterface for DummyTestKms {
        fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
            Arc::new(rustfs_kms::KmsServiceManager::new())
        }
    }

    struct ResetPersistFaultGuard;

    impl Drop for ResetPersistFaultGuard {
        fn drop(&mut self) {
            TEST_FORCE_PERSIST_ERROR.store(false, Ordering::SeqCst);
            *TEST_FAIL_PEER_COMMIT_HOST.lock() = None;
        }
    }

    async fn setup_isolated_pool_reload_fixture() -> (
        Vec<tempfile::TempDir>,
        tempfile::TempDir,
        Arc<ServerContextSlot>,
        Arc<PoolReloadRuntime>,
        Arc<ECStore>,
    ) {
        let (disk_dirs, store) = crate::storage_api::on_demand_migration::test_support::isolated_store_over_temp_disks().await;
        let cfg_dir = tempfile::tempdir().expect("config tempdir");
        let cfg_file = cfg_dir.path().join("rustfs.env");
        let vol_paths: Vec<String> = disk_dirs.iter().map(|d| d.path().display().to_string()).collect();
        std::fs::write(&cfg_file, format!("RUSTFS_VOLUMES=\"{}\"\n", vol_paths.join(" "))).expect("write test env");

        let slot = ServerContextSlot::new();
        let app_ctx = Arc::new(AppContext::new(store.clone(), Arc::new(DummyTestIam), Arc::new(DummyTestKms)));
        assert!(slot.install(app_ctx), "install test AppContext");

        let slot_key = Arc::as_ptr(&slot) as usize;
        let runtime = Arc::new(PoolReloadRuntime {
            server_ctx: slot.clone(),
            server_addr: "127.0.0.1:9000".parse().expect("addr"),
            server_address: "127.0.0.1:9000".to_string(),
            configured_config_path: cfg_file,
            shutdown_token: CancellationToken::new(),
            hooks: PoolReloadHooks::default(),
            active_volumes: SyncRwLock::new(vol_paths),
            maintenance: SyncRwLock::new(PoolMaintenanceState::default()),
            config_file_lock: SyncMutex::new(None),
            reload_gate: AsyncMutex::new(()),
            orchestration_in_progress: AtomicBool::new(false),
        });
        {
            let mut reg = RUNTIME_REGISTRY.write();
            reg.by_slot.insert(slot_key, runtime.clone());
        }
        (disk_dirs, cfg_dir, slot, runtime, store)
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn abort_maintenance_propagates_persistence_error_and_prevents_record_resurrection() {
        let _fault_guard = ResetPersistFaultGuard;
        let (_disk_dirs, _cfg_dir, slot, runtime, store) = setup_isolated_pool_reload_fixture().await;

        let entered = enter_maintenance(
            Some(&slot),
            EnterMaintenanceRequest {
                mode: TopologyReloadMode::Expand,
                reason: Some("maintainer blocker #2 test".to_string()),
                config_file_path: None,
            },
            "unit-test".to_string(),
        )
        .await
        .expect("enter maintenance should succeed");
        assert!(entered.active);
        assert_eq!(entered.epoch, 1);
        assert!(entered.config_file_locked);

        // 1. Inject storage write failure during abort (`apply = false`).
        TEST_FORCE_PERSIST_ERROR.store(true, Ordering::SeqCst);
        let abort_err = exit_maintenance(
            Some(&slot),
            ExitMaintenanceRequest {
                apply: false,
                ..Default::default()
            },
            "unit-test".to_string(),
        )
        .await
        .expect_err("abort MUST fail closed when persisting inactive tombstone fails");
        assert!(matches!(abort_err, PoolReloadError::Internal(_)));

        // Local state and sidecar lock MUST remain active while durable state is still active!
        let still_active = get_maintenance_status(Some(&slot)).await.expect("status");
        assert!(still_active.active, "failed abort must not clear active maintenance state");
        assert!(still_active.config_file_locked, "failed abort must retain sidecar lock");
        assert_eq!(still_active.epoch, 1);

        // 2. Clear persistence fault and retry abort (`apply = false`).
        TEST_FORCE_PERSIST_ERROR.store(false, Ordering::SeqCst);
        let aborted = exit_maintenance(
            Some(&slot),
            ExitMaintenanceRequest {
                apply: false,
                ..Default::default()
            },
            "unit-test".to_string(),
        )
        .await
        .expect("abort should succeed once storage recovers");
        assert!(aborted.aborted);
        assert!(aborted.maintenance_exited);

        // Durable tombstone MUST carry incremented monotonic epoch with active=false.
        let persisted = load_persisted_maintenance_state(&store)
            .await
            .expect("tombstone record should exist");
        assert!(!persisted.active);
        assert_eq!(persisted.epoch, 2);

        // Reset in-memory state (simulating process restart / fresh status read) and confirm
        // `get_maintenance_status` does NOT resurrect the old active session!
        *runtime.maintenance.write() = PoolMaintenanceState::default();
        let after_restart = get_maintenance_status(Some(&slot)).await.expect("status after reset");
        assert!(
            !after_restart.active,
            "tombstone must prevent resurrecting stale active maintenance record"
        );
        assert_eq!(after_restart.epoch, 2);

        unregister_runtime(&slot);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn partial_peer_commit_failure_persists_pending_commit_and_converges_on_retry() {
        let _fault_guard = ResetPersistFaultGuard;
        let (_disk_dirs, _cfg_dir, slot, runtime, store) = setup_isolated_pool_reload_fixture().await;

        let entered = enter_maintenance(
            Some(&slot),
            EnterMaintenanceRequest {
                mode: TopologyReloadMode::Expand,
                reason: Some("maintainer blocker #1 test".to_string()),
                config_file_path: None,
            },
            "unit-test".to_string(),
        )
        .await
        .expect("enter maintenance");
        assert_eq!(entered.epoch, 1);

        let prior_state = runtime.maintenance.read().clone();
        let target_endpoints = resolve_active_endpoints(&store);
        let pool_meta = store.pool_meta.read().await.clone();
        let active_pools = summarize_endpoint_pools(&target_endpoints, Some(&pool_meta));
        let candidate_volumes = runtime.active_volumes.read().clone();

        // 1. Simulate coordinator switched to generation 1 while remote peer `127.0.0.1:19999` failed commit.
        let degraded = finalize_commit_convergence(
            &runtime,
            &store,
            &target_endpoints,
            prior_state,
            true,
            TopologyReloadMode::Expand,
            TopologyTransitionKind::Expand,
            candidate_volumes.clone(),
            active_pools.clone(),
            0,
            1,
            1,
            2,
            vec![
                PeerReloadResult {
                    endpoint: "127.0.0.1:9000".to_string(),
                    is_local: true,
                    success: true,
                    generation: Some(1),
                    error: None,
                },
                PeerReloadResult {
                    endpoint: "127.0.0.1:19999".to_string(),
                    is_local: false,
                    success: false,
                    generation: None,
                    error: Some("peer hot-reload commit timed out".to_string()),
                },
            ],
            None,
            now_rfc3339(),
            "unit-test",
        )
        .await
        .expect("partial commit should return degraded response");

        assert!(degraded.reloaded);
        assert!(!degraded.maintenance_exited, "partial peer failure MUST NOT exit maintenance");
        assert!(!degraded.zero_downtime);
        assert_eq!(degraded.new_generation, 1);

        let status = get_maintenance_status(Some(&slot)).await.expect("status");
        assert!(status.active, "maintenance mode must remain active during pending_commit");
        assert!(status.ready_for_hot_reload, "status must advertise retry readiness");
        let pending = status.pending_commit.expect("pending_commit must be exposed");
        assert_eq!(pending.target_generation, 1);
        assert_eq!(pending.unacknowledged_peers, vec!["127.0.0.1:19999".to_string()]);

        // Non-forced abort (`apply=false`) must be blocked while `pending_commit` is active.
        let abort_blocked = exit_maintenance(
            Some(&slot),
            ExitMaintenanceRequest {
                apply: false,
                force: None,
                ..Default::default()
            },
            "unit-test".to_string(),
        )
        .await
        .expect_err("non-forced abort must be rejected during pending_commit");
        assert!(matches!(abort_blocked, PoolReloadError::Conflict(_)));

        // Durable `config/pool-maintenance.json` must also carry `pending_commit`.
        let persisted_pending = load_persisted_maintenance_state(&store)
            .await
            .expect("persisted pending_commit");
        assert!(persisted_pending.active);
        assert!(persisted_pending.pending_commit.is_some());

        // 2. Retry convergence (`exit_maintenance(apply=true)`): since `target_endpoints` on this
        // single-node fixture has no remote peers left once `127.0.0.1:19999` is acknowledged,
        // verify `finalize_commit_convergence` with peer ack clears `pending_commit` & exits cleanly!
        let retry_prior = runtime.maintenance.read().clone();
        let converged = finalize_commit_convergence(
            &runtime,
            &store,
            &target_endpoints,
            retry_prior,
            true,
            TopologyReloadMode::Expand,
            TopologyTransitionKind::Expand,
            candidate_volumes,
            active_pools,
            1,
            1,
            2,
            2,
            vec![
                PeerReloadResult {
                    endpoint: "127.0.0.1:9000".to_string(),
                    is_local: true,
                    success: true,
                    generation: Some(1),
                    error: None,
                },
                PeerReloadResult {
                    endpoint: "127.0.0.1:19999".to_string(),
                    is_local: false,
                    success: true,
                    generation: Some(1),
                    error: None,
                },
            ],
            None,
            now_rfc3339(),
            "unit-test",
        )
        .await
        .expect("converged commit");
        assert!(converged.reloaded);
        assert!(converged.maintenance_exited);
        assert!(converged.zero_downtime);

        let final_status = get_maintenance_status(Some(&slot)).await.expect("final status");
        assert!(!final_status.active);
        assert!(final_status.pending_commit.is_none());

        unregister_runtime(&slot);
    }

    #[test]
    fn test_pool_reload_256node_fanout_and_timeout_hierarchy() {
        const {
            assert!(PEER_FANOUT_CONCURRENCY >= 64);
            assert!(MAX_RELOAD_UNIQUE_HOSTS / PEER_FANOUT_CONCURRENCY <= 16);
        }
        assert!(PEER_RPC_TIMEOUT >= Duration::from_secs(30));
        assert!(JOINING_PEER_STANDBY_WAIT >= Duration::from_secs(180));
        assert!(PEER_COMMIT_TIMEOUT > JOINING_PEER_STANDBY_WAIT);
        assert!(ELECTED_WRITER_COMMIT_TIMEOUT > PEER_COMMIT_TIMEOUT + PEER_RPC_TIMEOUT);
    }
}
