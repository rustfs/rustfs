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

mod operations;
mod validation;
mod windows;
pub(crate) use operations::{Approval, Recovery, ReloadReceipt, apply_reload, read_reloads};
pub(crate) use validation::{PoolSpec, PoolValidation, validate_pool_config};
pub(crate) use windows::{WindowCondition, WindowRequest, WindowResult, replay_window};

use crate::runtime_sources::{
    AppContext, ServerContextSlot, current_app_context, current_endpoints_handle, current_notification_system,
    replace_global_app_context,
};
use crate::storage_api::pool_reload::{
    CandidateDiskFormatState, CandidateDiskProbeReport, ECStore, EndpointServerPools, NotificationSys, PeerRestClient,
    PoolGeometrySummary, SetupType, StorageError, StorageObjectOptions, TopologyDiff, TopologyReloadMode, TopologyTransitionKind,
    analyze_topology_transition, compute_heal_topology_fingerprint, current_ctx, get_global_notification_sys,
    has_decommission_target_fence_fleet_proof, read_config_limited_preserve_empty_with_metadata_opts, storageclass,
    summarize_endpoint_pools, trigger_fleet_capability_probe_refresh,
};
use futures::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use rustfs_protos::proto_gen::node_service::SignalServiceResponse;
use rustfs_utils::XHost;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{Read as _, Write as _};
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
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
const PEER_OP_PREPARE_CONFIG: &str = "prepare_config";
const PEER_OP_ROLLBACK_CONFIG: &str = "rollback_config";
const PEER_OP_COMMIT: &str = "commit";
const PEER_OP_ROLLING_WAKEUP: &str = "rolling_wakeup";

const PEER_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const JOINING_PEER_STANDBY_WAIT: Duration = Duration::from_secs(180);
const PEER_COMMIT_TIMEOUT: Duration = Duration::from_secs(210);
const ELECTED_WRITER_COMMIT_TIMEOUT: Duration = Duration::from_secs(360);
const PEER_FANOUT_CONCURRENCY: usize = 64;

const MAX_CONFIG_FILE_BYTES: u64 = 256 * 1024;
const MAX_MAINTENANCE_BYTES: usize = 4 * 1024 * 1024;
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

/// Per-pool topology, set-membership, stripe-width, and effective EC fingerprint
/// exchanged between peers during startup, preflight, config persistence, and commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PeerPoolTopologyFingerprint {
    pub pool_index: usize,
    pub cmd_line: String,
    pub set_count: usize,
    pub drives_per_set: usize,
    pub sets: Vec<Vec<String>>,
    pub standard_parity: usize,
    pub rrs_parity: usize,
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
    #[serde(default)]
    pub persist_config: bool,
    #[serde(default)]
    pub expected_topologies: Vec<PeerPoolTopologyFingerprint>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) window_id: Option<uuid::Uuid>,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    window_id: Option<uuid::Uuid>,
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
            window_id: rec.window_id.filter(|id| !id.is_nil()),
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
    pub(crate) erasure_set_drive_count: Option<usize>,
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
    #[serde(default)]
    pub config_persisted_verified: bool,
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
    #[serde(default)]
    pub config_persisted_verified: bool,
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sender_host: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sender_effective_standard_parity: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sender_effective_rrs_parity: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sender_erasure_set_drive_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    sender_active_pool_topologies: Vec<PeerPoolTopologyFingerprint>,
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
    #[serde(default)]
    store_ready: bool,
    #[serde(default)]
    configured_volumes: Vec<String>,
    #[serde(default)]
    config_file_writable: bool,
    #[serde(default)]
    erasure_set_drive_count: Option<usize>,
    #[serde(default)]
    storage_class_standard: Option<String>,
    #[serde(default)]
    storage_class_rrs: Option<String>,
    #[serde(default)]
    effective_standard_parity: Option<usize>,
    #[serde(default)]
    effective_rrs_parity: Option<usize>,
    #[serde(default)]
    candidate_pool_topologies: Vec<PeerPoolTopologyFingerprint>,
    #[serde(default)]
    active_pool_topologies: Vec<PeerPoolTopologyFingerprint>,
    #[serde(default)]
    config_parse_error: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    startup_drift_detected: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerPrepareConfigRequest {
    mode: TopologyReloadMode,
    volumes: Vec<String>,
    persist_config: bool,
    #[serde(default)]
    expected_topologies: Vec<PeerPoolTopologyFingerprint>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerPrepareConfigResponse {
    verified: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    config_sha256: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerCommitRequest {
    mode: TopologyReloadMode,
    volumes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expected_target_generation: Option<u64>,
    #[serde(default)]
    commit_epoch: u64,
    #[serde(default)]
    persist_config: bool,
    #[serde(default)]
    expected_topologies: Vec<PeerPoolTopologyFingerprint>,
}

impl PeerCommitRequest {
    fn resume(
        state: &PoolMaintenanceState,
        pending: &PendingReloadCommit,
        generation: u64,
        topologies: &[PeerPoolTopologyFingerprint],
    ) -> Self {
        // Keep retries at the admitted epoch. Only the convergence record advances it,
        // so peers accept a repeated fence broadcast and can recover a lost final broadcast.
        Self {
            mode: pending.mode,
            volumes: pending.target_volumes.clone(),
            expected_target_generation: Some(generation),
            commit_epoch: state.epoch,
            persist_config: pending.persist_config,
            expected_topologies: topologies.to_vec(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerCommitResponse {
    generation: u64,
    pool_count: usize,
    #[serde(default)]
    config_persisted_verified: bool,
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

#[derive(Debug, Clone)]
struct StagedRollingExpansion {
    target_volumes: Vec<String>,
    target_endpoints: EndpointServerPools,
    target_setup_type: SetupType,
    target_topologies: Vec<PeerPoolTopologyFingerprint>,
}

/// Startup topology initialization plan chosen by pre-store peer agreement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StartupTopologyPlan {
    /// Start `ECStore` directly with the full configured `endpoint_pools`.
    Full,
    /// Rolling / Kubernetes StatefulSet pool expansion detected: existing live peers
    /// are serving a strict prefix (`prefix_pool_count` pools) without hot-reload
    /// maintenance while this non-elected existing-pool node is rolling forward.
    /// Boot on the active prefix to remain Ready without split-brain, then hot-reload
    /// to the full configured topology once the elected writer commits `pool.bin`.
    StagedRollingPrefix { prefix_pool_count: usize },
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
    staged_config_rollback: SyncMutex<Option<Vec<u8>>>,
    reload_gate: AsyncMutex<()>,
    orchestration_in_progress: AtomicBool,
    write_fences: AtomicU8,
    cutover_fence_notify: tokio::sync::Notify,
    startup_peer_drift_error: SyncRwLock<Option<String>>,
    bootstrap_endpoints: SyncRwLock<Option<EndpointServerPools>>,
    staged_rolling_expansion: SyncRwLock<Option<StagedRollingExpansion>>,
    rolling_expansion_observed: AtomicBool,
    rolling_activate_notify: tokio::sync::Notify,
}

const CUTOVER_WRITE_FENCE_WAIT: Duration = Duration::from_secs(3);

// Publish both reasons in one word so a writer cannot sample opposite sides of a handoff.
const CUTOVER_FENCE: u8 = 1;
const STARTUP_FENCE: u8 = 2;

#[inline]
fn is_write_fence_active(runtime: &PoolReloadRuntime) -> bool {
    runtime.write_fences.load(Ordering::Acquire) != 0
}

fn set_write_fence(runtime: &PoolReloadRuntime, reason: u8, active: bool) {
    if active {
        runtime.write_fences.fetch_or(reason, Ordering::AcqRel);
    } else if runtime.write_fences.fetch_and(!reason, Ordering::AcqRel) == reason {
        runtime.cutover_fence_notify.notify_waiters();
    }
}

// Called under maintenance.write() when a live or persisted state takes over from startup.
fn publish_cutover_fence(runtime: &PoolReloadRuntime, pending: bool) {
    let next = if pending { CUTOVER_FENCE } else { 0 };
    if runtime.write_fences.swap(next, Ordering::AcqRel) != 0 && !pending {
        runtime.cutover_fence_notify.notify_waiters();
    }
}

fn arm_peer_commit_fence(runtime: &PoolReloadRuntime, epoch: u64) {
    // Publish the epoch before releasing the lock, including while a joining peer waits for its store.
    let mut local = runtime.maintenance.write();
    local.epoch = local.epoch.max(epoch);
    publish_cutover_fence(runtime, true);
}

#[cfg(test)]
pub(crate) fn set_cutover_write_fence_for_test(slot: &Arc<ServerContextSlot>, active: bool) {
    if let Ok(runtime) = resolve_runtime(Some(slot)) {
        set_write_fence(&runtime, CUTOVER_FENCE, active);
    }
}

#[cfg(test)]
pub(crate) fn register_test_runtime_for_cutover_fence(slot: Arc<ServerContextSlot>) {
    register_runtime(
        slot,
        "127.0.0.1:9000".parse().expect("valid test addr"),
        ":9000".to_string(),
        Vec::new(),
        CancellationToken::new(),
        PoolReloadHooks::default(),
    );
}

#[cfg(test)]
fn pending_cutover_for_test() -> PoolMaintenanceState {
    PoolMaintenanceState {
        epoch: 7,
        active: true,
        mode: Some(TopologyReloadMode::Expand),
        pending_commit: Some(PendingReloadCommit {
            target_generation: 2,
            target_volumes: vec!["http://pool-0-{1...4}/data".into()],
            mode: TopologyReloadMode::Expand,
            unacknowledged_peers: vec!["pool-0-2:9000".into()],
            started_at: now_rfc3339(),
            persist_config: true,
            expected_topologies: Vec::new(),
        }),
        ..Default::default()
    }
}

#[cfg(test)]
pub(crate) fn defer_pending_cutover_for_test(slot: &Arc<ServerContextSlot>) -> impl FnOnce() + use<> {
    let runtime = resolve_runtime(Some(slot)).expect("registered test runtime");
    set_write_fence(&runtime, STARTUP_FENCE, true);
    move || apply_reconciled_maintenance_state(&runtime, Some(pending_cutover_for_test()))
}

/// Gate S3 write mutations during a distributed topology cutover so conflicting
/// topology generations can never concurrently accept writes.
///
/// - Fast path (no cutover active): single atomic acquire load, zero locks.
/// - Normal fast hot-reload (~100ms): waits briefly until cutover converges and
///   resumes transparently on the new generation's `ECStore`.
/// - Partial commit / coordinator crash (`pending_commit` unresolved past
///   `CUTOVER_WRITE_FENCE_WAIT`): rejects writes fail-closed with 503 until retry
///   converges all peers to the unique committed topology.
pub(crate) async fn wait_or_fence_s3_write_during_cutover(slot: Option<&Arc<ServerContextSlot>>) -> Result<(), String> {
    let Ok(runtime) = resolve_runtime(slot) else {
        return Ok(());
    };
    if !is_write_fence_active(&runtime) {
        return Ok(());
    }
    wait_or_fence_s3_write_during_cutover_slow(runtime).await
}

fn wait_or_fence_s3_write_during_cutover_slow(runtime: Arc<PoolReloadRuntime>) -> BoxFuture<'static, Result<(), String>> {
    Box::pin(async move {
        let deadline = tokio::time::Instant::now() + CUTOVER_WRITE_FENCE_WAIT;
        while is_write_fence_active(&runtime) {
            let notified = runtime.cutover_fence_notify.notified();
            if !is_write_fence_active(&runtime) {
                return Ok(());
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return Err(
                    "cluster pool topology cutover is pending peer convergence; write traffic is fenced to prevent conflicting-generation writes"
                        .to_string(),
                );
            }
            let _ = timeout(deadline.saturating_duration_since(now), notified).await;
        }
        Ok(())
    })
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

fn inspect_config_file_async(path: PathBuf) -> BoxFuture<'static, (bool, Option<ConfigFileDriftBaseline>)> {
    Box::pin(async move {
        tokio::task::spawn_blocking(move || inspect_config_file_sync(&path))
            .await
            .unwrap_or((false, None))
    })
}

fn read_and_parse_config_file_sync(path: &Path) -> Result<ParsedEnvConfig, String> {
    let (bytes, _) = read_regular_config_bytes_sync(path)?;
    let content =
        std::str::from_utf8(&bytes).map_err(|_| format!("configuration file `{}` is not valid UTF-8", path.display()))?;
    parse_env_config_content(content, Some(path))
}

fn read_and_parse_config_file_async(path: PathBuf) -> BoxFuture<'static, Result<ParsedEnvConfig, String>> {
    Box::pin(async move {
        tokio::task::spawn_blocking(move || read_and_parse_config_file_sync(&path))
            .await
            .map_err(|_| "configuration file reader task failed".to_string())?
    })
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

    let erasure_set_drive_count = match vars.get("RUSTFS_ERASURE_SET_DRIVE_COUNT").map(|s| s.trim()) {
        None | Some("") => None,
        Some(raw) => Some(
            raw.parse::<usize>()
                .map_err(|_| "invalid integer value for RUSTFS_ERASURE_SET_DRIVE_COUNT".to_string())?,
        ),
    };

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
        erasure_set_drive_count,
        access_key_sha256: hashed_ak,
        secret_key_sha256: hashed_sk,
        parse_warnings: warnings,
    })
}

fn process_erasure_set_drive_count() -> Option<usize> {
    std::env::var("RUSTFS_ERASURE_SET_DRIVE_COUNT")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .and_then(|v| v.parse::<usize>().ok())
}

/// Returns the cluster's locked erasure stripe width (`W >= 2`) from the active
/// store's policy lock or Pool 0 geometry, anchoring hot-reload endpoint
/// parsing even when `RUSTFS_ERASURE_SET_DRIVE_COUNT` is unset in process env
/// (for example when removing Pool 0 `4x2` while retaining Pool 1 `4x8`).
fn locked_set_drive_count_for_store(store: &ECStore) -> Option<usize> {
    store
        .locked_erasure_policy()
        .map(|lock| lock.stripe_width)
        .or_else(|| resolve_active_endpoints(store).as_ref().first().map(|p| p.drives_per_set))
        .filter(|&w| w >= 2)
}

fn locked_set_drive_count_for_commit(
    store: Option<&ECStore>,
    expected_topologies: &[PeerPoolTopologyFingerprint],
) -> Option<usize> {
    store
        .and_then(locked_set_drive_count_for_store)
        .or_else(|| expected_topologies.first().map(|t| t.drives_per_set).filter(|&w| w >= 2))
        .or_else(process_erasure_set_drive_count)
}

fn process_storage_class_standard() -> Option<String> {
    std::env::var("RUSTFS_STORAGE_CLASS_STANDARD")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

fn process_storage_class_rrs() -> Option<String> {
    std::env::var("RUSTFS_STORAGE_CLASS_RRS")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

/// Build deterministic per-pool topology fingerprints including pool order,
/// exact expanded set membership, stripe width `W`, and effective `STANDARD`/`RRS` parity `M`.
fn build_pool_topology_fingerprints(
    endpoints: &EndpointServerPools,
    standard_override: Option<&str>,
    rrs_override: Option<&str>,
) -> Result<Vec<PeerPoolTopologyFingerprint>, String> {
    let sc = ECStore::validate_storage_class_with_overrides(endpoints, standard_override, rrs_override)
        .map_err(|err| err.to_string())?;
    let mut out = Vec::with_capacity(endpoints.as_ref().len());
    for (pool_idx, pool) in endpoints.as_ref().iter().enumerate() {
        let mut sets = Vec::with_capacity(pool.set_count);
        if pool.drives_per_set > 0 {
            for set_slice in pool.endpoints.as_ref().chunks(pool.drives_per_set) {
                sets.push(set_slice.iter().map(ToString::to_string).collect());
            }
        }
        let standard_parity = sc
            .parity_for_pool(storageclass::STANDARD, pool_idx, pool.drives_per_set)
            .unwrap_or_else(|| storageclass::default_parity_count(pool.drives_per_set));
        let rrs_parity = sc
            .parity_for_pool(storageclass::RRS, pool_idx, pool.drives_per_set)
            .unwrap_or(if pool.drives_per_set == 1 {
                0
            } else {
                storageclass::DEFAULT_RRS_PARITY
            });
        out.push(PeerPoolTopologyFingerprint {
            pool_index: pool_idx,
            cmd_line: pool.cmd_line.clone(),
            set_count: pool.set_count,
            drives_per_set: pool.drives_per_set,
            sets,
            standard_parity,
            rrs_parity,
        });
    }
    Ok(out)
}

fn format_env_volumes_assignment(volumes: &[String]) -> String {
    let inner = volumes
        .iter()
        .map(|v| {
            // Stage 1: encode each volume token for `split_volumes_spec` so whitespace,
            // quotes, backslashes, or `#` never split or truncate the token.
            let needs_inner_quotes = v.is_empty() || v.chars().any(|c| c.is_whitespace() || matches!(c, '\'' | '"' | '\\' | '#'));
            if needs_inner_quotes {
                let inner_escaped = v.replace('\\', "\\\\").replace('"', "\\\"");
                format!("\"{inner_escaped}\"")
            } else {
                v.clone()
            }
        })
        .collect::<Vec<_>>()
        .join(" ");
    // Stage 2: escape for the outer double-quoted `RUSTFS_VOLUMES="..."` assignment
    // (compatible with systemd `EnvironmentFile`, POSIX shells, and `unquote_env_value`).
    let mut outer_escaped = String::with_capacity(inner.len());
    for ch in inner.chars() {
        match ch {
            '\\' | '"' | '$' | '`' => {
                outer_escaped.push('\\');
                outer_escaped.push(ch);
            }
            _ => outer_escaped.push(ch),
        }
    }
    format!("RUSTFS_VOLUMES=\"{outer_escaped}\"")
}

/// Rewrite `RUSTFS_VOLUMES` in an existing systemd environment file content,
/// preserving comments, ordering, and all other environment variables.
/// Advance `idx` through any backslash-continued or multi-line quoted physical
/// lines belonging to the logical systemd env assignment starting at `lines[*idx]`.
fn consume_logical_env_assignment_lines(lines: &[&str], iter_len: usize, idx: &mut usize) {
    let mut active_quote: Option<char> = None;
    loop {
        let cur = lines[*idx].strip_suffix('\r').unwrap_or(lines[*idx]);
        let mut chars = cur.chars().peekable();
        let mut continued = false;
        while let Some(ch) = chars.next() {
            match active_quote {
                Some('\'') => {
                    if ch == '\'' {
                        active_quote = None;
                    }
                }
                Some('"') => {
                    if ch == '\\' {
                        if chars.peek().is_none() {
                            continued = true;
                            break;
                        }
                        let _ = chars.next();
                    } else if ch == '"' {
                        active_quote = None;
                    }
                }
                None | Some(_) => {
                    if ch == '\\' && chars.peek().is_none() {
                        continued = true;
                        break;
                    } else if ch == '\'' || ch == '"' {
                        active_quote = Some(ch);
                    } else if ch == '#' {
                        break;
                    }
                }
            }
        }
        if !continued && active_quote.is_none() {
            break;
        }
        if *idx + 1 >= iter_len {
            break;
        }
        *idx += 1;
    }
}

fn rewrite_volumes_in_env_content(content: &str, volumes: &[String]) -> String {
    let has_bom = content.starts_with('\u{feff}');
    let body = content.strip_prefix('\u{feff}').unwrap_or(content);
    let assignment = format_env_volumes_assignment(volumes);

    let mut out_lines: Vec<String> = Vec::new();
    let lines: Vec<&str> = body.split('\n').collect();
    let trailing_newline = body.ends_with('\n');
    let iter_len = if trailing_newline {
        lines.len().saturating_sub(1)
    } else {
        lines.len()
    };

    let mut idx = 0usize;
    let mut replaced = false;
    while idx < iter_len {
        let raw_line = lines[idx];
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = strip_export_prefix(line);
        let is_volumes_key = trimmed
            .split_once('=')
            .is_some_and(|(k, _)| matches!(k.trim(), "RUSTFS_VOLUMES" | "MINIO_VOLUMES"));

        if is_volumes_key {
            consume_logical_env_assignment_lines(&lines, iter_len, &mut idx);
            if !replaced {
                let prefix = if line.trim_start().starts_with("export ") || line.trim_start().starts_with("export\t") {
                    "export "
                } else {
                    ""
                };
                out_lines.push(format!("{prefix}{assignment}"));
                replaced = true;
            }
        } else {
            out_lines.push(line.to_string());
        }
        idx += 1;
    }

    if !replaced {
        out_lines.push(assignment);
    }

    let mut result = String::new();
    if has_bom {
        result.push('\u{feff}');
    }
    result.push_str(&out_lines.join("\n"));
    result.push('\n');
    result
}

/// Persist or update `RUSTFS_ERASURE_SET_DRIVE_COUNT` in an existing systemd
/// environment file so the cluster's locked erasure stripe width (`W >= 2`)
/// survives cold restarts even if pool 0 is later decommissioned.
fn rewrite_erasure_set_drive_count_in_env_content(content: &str, stripe_width: usize) -> String {
    let has_bom = content.starts_with('\u{feff}');
    let body = content.strip_prefix('\u{feff}').unwrap_or(content);
    let assignment = format!("RUSTFS_ERASURE_SET_DRIVE_COUNT={stripe_width}");

    let mut out_lines: Vec<String> = Vec::new();
    let lines: Vec<&str> = body.split('\n').collect();
    let trailing_newline = body.ends_with('\n');
    let iter_len = if trailing_newline {
        lines.len().saturating_sub(1)
    } else {
        lines.len()
    };

    let mut idx = 0usize;
    let mut replaced = false;
    while idx < iter_len {
        let raw_line = lines[idx];
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = strip_export_prefix(line);
        let is_width_key = trimmed
            .split_once('=')
            .is_some_and(|(k, _)| k.trim() == "RUSTFS_ERASURE_SET_DRIVE_COUNT");
        if is_width_key {
            consume_logical_env_assignment_lines(&lines, iter_len, &mut idx);
            if !replaced {
                let prefix = if line.trim_start().starts_with("export ") || line.trim_start().starts_with("export\t") {
                    "export "
                } else {
                    ""
                };
                out_lines.push(format!("{prefix}{assignment}"));
                replaced = true;
            }
        } else {
            out_lines.push(line.to_string());
        }
        idx += 1;
    }

    if !replaced {
        out_lines.push(assignment);
    }

    let mut result = String::new();
    if has_bom {
        result.push('\u{feff}');
    }
    result.push_str(&out_lines.join("\n"));
    result.push('\n');
    result
}

fn check_config_file_writable_sync(path: &Path) -> bool {
    let Ok((_file, meta)) = open_regular_config_file_sync(path) else {
        return false;
    };
    if meta.permissions().readonly() {
        return false;
    }
    // Verify the target file itself can be opened for write without mutating
    // content (catches `root:root 0644`, `chattr +i`, and read-only mounts).
    // Parent-directory write access is NOT required: when the parent directory
    // (e.g. `/etc/default` under `ProtectSystem=full` with single-file
    // `ReadWritePaths=/etc/default/rustfs`) rejects temp-file creation,
    // `atomic_write_config_file_bytes_sync` falls back to a locked, backed-up
    // in-place rewrite of the target file.
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .is_ok()
    }
    #[cfg(not(unix))]
    {
        std::fs::OpenOptions::new().write(true).open(path).is_ok()
    }
}

fn create_in_place_config_backup_sync(path: &Path, original_bytes: &[u8]) -> Option<PathBuf> {
    let digest = sha256_hex(path.to_string_lossy().as_bytes());
    let prefix = &digest[..12.min(digest.len())];
    let backup_name = format!(
        "rustfs-config-backup-{prefix}.{}.{}.bak",
        std::process::id(),
        uuid::Uuid::new_v4().simple()
    );
    let candidate_dirs = [PathBuf::from("/var/lib/rustfs"), std::env::temp_dir()];
    for dir in candidate_dirs {
        let backup_path = dir.join(&backup_name);
        #[cfg(unix)]
        let open_res = {
            use std::os::unix::fs::OpenOptionsExt as _;
            std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&backup_path)
        };
        #[cfg(not(unix))]
        let open_res = std::fs::OpenOptions::new().write(true).create_new(true).open(&backup_path);
        let Ok(mut backup_file) = open_res else {
            continue;
        };
        if backup_file.write_all(original_bytes).is_ok() && backup_file.sync_all().is_ok() {
            return Some(backup_path);
        }
        let _ = std::fs::remove_file(&backup_path);
    }
    None
}

fn write_config_file_in_place_sync(path: &Path, new_bytes: &[u8]) -> Result<(), String> {
    use std::io::{Read as _, Seek as _, SeekFrom};

    #[cfg(unix)]
    let file = {
        use std::os::unix::fs::OpenOptionsExt as _;
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .map_err(|err| format!("configuration file `{}` is not writable: {err}", path.display()))?
    };
    #[cfg(not(unix))]
    let mut file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)
        .map_err(|err| format!("configuration file `{}` is not writable: {err}", path.display()))?;

    #[cfg(unix)]
    struct LockedFile(std::fs::File);
    #[cfg(unix)]
    impl Drop for LockedFile {
        fn drop(&mut self) {
            let _ = rustix::fs::flock(&self.0, rustix::fs::FlockOperation::Unlock);
        }
    }

    #[cfg(unix)]
    let mut locked_file = {
        rustix::fs::flock(&file, rustix::fs::FlockOperation::LockExclusive)
            .map_err(|err| format!("failed to lock configuration file `{}` for in-place write: {err}", path.display()))?;
        LockedFile(file)
    };
    #[cfg(unix)]
    let file = &mut locked_file.0;
    #[cfg(not(unix))]
    let file = &mut file;

    let mut original_bytes = Vec::new();
    file.seek(SeekFrom::Start(0))
        .and_then(|_| file.read_to_end(&mut original_bytes))
        .map_err(|err| format!("failed to read configuration file `{}` before in-place write: {err}", path.display()))?;

    let backup_path = create_in_place_config_backup_sync(path, &original_bytes);

    let write_res = (|| -> Result<(), String> {
        file.seek(SeekFrom::Start(0))
            .map_err(|err| format!("failed to seek configuration file `{}`: {err}", path.display()))?;
        file.write_all(new_bytes)
            .map_err(|err| format!("failed to write configuration file `{}` in place: {err}", path.display()))?;
        file.set_len(new_bytes.len() as u64)
            .map_err(|err| format!("failed to resize configuration file `{}`: {err}", path.display()))?;
        file.sync_all()
            .map_err(|err| format!("failed to fsync configuration file `{}`: {err}", path.display()))?;
        Ok(())
    })();

    if let Err(err) = write_res {
        let restore_ok = file
            .seek(SeekFrom::Start(0))
            .and_then(|_| file.write_all(&original_bytes))
            .and_then(|_| file.set_len(original_bytes.len() as u64))
            .and_then(|_| file.sync_all())
            .is_ok();
        if restore_ok {
            if let Some(backup) = backup_path {
                let _ = std::fs::remove_file(backup);
            }
            return Err(err);
        }
        if let Some(backup) = backup_path {
            return Err(format!("{err} (in-place rollback failed; backup preserved at `{}`)", backup.display()));
        }
        return Err(format!("{err} (in-place rollback failed)"));
    }

    if let Some(backup) = backup_path {
        let _ = std::fs::remove_file(backup);
    }
    Ok(())
}

fn atomic_write_config_file_bytes_sync(path: &Path, new_bytes: &[u8]) -> Result<(), String> {
    let (_existing_file, meta) = open_regular_config_file_sync(path)?;
    if meta.permissions().readonly() {
        return Err(format!("configuration file `{}` is read-only", path.display()));
    }
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .ok_or_else(|| format!("configuration file `{}` has no parent directory", path.display()))?;
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .ok_or_else(|| format!("configuration file `{}` has invalid filename", path.display()))?;

    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        // Verify target itself is writable (blocks immutable `chattr +i` files before rename attempt).
        std::fs::OpenOptions::new()
            .write(true)
            .custom_flags(libc::O_NOFOLLOW)
            .open(path)
            .map_err(|err| format!("configuration file `{}` is not writable: {err}", path.display()))?;
    }

    let tmp_name = format!(".{file_name}.rustfs-stage.{}.{}.tmp", std::process::id(), uuid::Uuid::new_v4().simple());
    let tmp_path = parent.join(tmp_name);

    #[cfg(unix)]
    let tmp_open_res = {
        use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
        let mode = meta.permissions().mode() & 0o777;
        std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(mode)
            .custom_flags(libc::O_NOFOLLOW)
            .open(&tmp_path)
    };
    #[cfg(not(unix))]
    let tmp_open_res = std::fs::OpenOptions::new().write(true).create_new(true).open(&tmp_path);

    let mut tmp_file = match tmp_open_res {
        Ok(file) => file,
        Err(err) if matches!(err.kind(), std::io::ErrorKind::PermissionDenied | std::io::ErrorKind::ReadOnlyFilesystem) => {
            // Parent directory is read-only (e.g. `/etc/default` under systemd
            // `ProtectSystem=full` with single-file `ReadWritePaths=/etc/default/rustfs`).
            // Fall back to a locked, backed-up in-place rewrite of the target file.
            return write_config_file_in_place_sync(path, new_bytes);
        }
        Err(err) => {
            return Err(format!("failed to create staged configuration file `{}`: {err}", tmp_path.display()));
        }
    };

    let write_res = (|| -> Result<(), String> {
        tmp_file
            .write_all(new_bytes)
            .map_err(|err| format!("failed to write staged configuration file `{}`: {err}", tmp_path.display()))?;
        tmp_file
            .sync_all()
            .map_err(|err| format!("failed to fsync staged configuration file `{}`: {err}", tmp_path.display()))?;
        Ok(())
    })();
    drop(tmp_file);
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }

    #[cfg(unix)]
    {
        let _ = std::fs::set_permissions(&tmp_path, meta.permissions());
    }

    if let Err(err) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(format!("failed to atomically replace configuration file `{}`: {err}", path.display()));
    }

    if let Ok(dir) = std::fs::File::open(parent) {
        let _ = dir.sync_all();
    }
    Ok(())
}

fn persist_volumes_to_config_file_sync(
    path: &Path,
    volumes: &[String],
    locked_stripe_width: Option<usize>,
) -> Result<(Vec<u8>, ParsedEnvConfig), String> {
    if test_fault_enabled("fail_persist_config_file") {
        return Err("injected configuration file write failure".to_string());
    }
    let (original_bytes, _) = read_regular_config_bytes_sync(path)?;
    let original_str = std::str::from_utf8(&original_bytes)
        .map_err(|_| format!("configuration file `{}` is not valid UTF-8", path.display()))?;
    let mut updated_str = rewrite_volumes_in_env_content(original_str, volumes);
    let persisted_width = locked_stripe_width.filter(|&w| w >= 2);
    if let Some(width) = persisted_width {
        updated_str = rewrite_erasure_set_drive_count_in_env_content(&updated_str, width);
    }
    atomic_write_config_file_bytes_sync(path, updated_str.as_bytes())?;

    let reparsed = match read_and_parse_config_file_sync(path) {
        Ok(reparsed) => reparsed,
        Err(err) => {
            let _ = atomic_write_config_file_bytes_sync(path, &original_bytes);
            return Err(err);
        }
    };
    if reparsed.volumes != volumes
        || persisted_width.is_some_and(|expected_w| reparsed.erasure_set_drive_count != Some(expected_w))
    {
        let _ = atomic_write_config_file_bytes_sync(path, &original_bytes);
        return Err(format!(
            "persisted configuration file `{}` verification mismatch after write",
            path.display()
        ));
    }
    Ok((original_bytes, reparsed))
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

fn evict_unverified_candidate_peer<'a>(
    grid_host: &'a str,
    host_port: &'a str,
    active_hosts: &'a HashSet<String>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if active_hosts.contains(grid_host) || active_hosts.contains(host_port) {
            return;
        }
        if !grid_host.is_empty() {
            rustfs_protos::evict_failed_connection_with_log_level(grid_host, rustfs_common::ConnectionEvictionLogLevel::Debug)
                .await;
        }
        if !host_port.is_empty() && host_port != grid_host {
            rustfs_protos::evict_failed_connection_with_log_level(host_port, rustfs_common::ConnectionEvictionLogLevel::Debug)
                .await;
        }
    })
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
        staged_config_rollback: SyncMutex::new(None),
        reload_gate: AsyncMutex::new(()),
        orchestration_in_progress: AtomicBool::new(false),
        write_fences: AtomicU8::new(0),
        cutover_fence_notify: tokio::sync::Notify::new(),
        startup_peer_drift_error: SyncRwLock::new(None),
        bootstrap_endpoints: SyncRwLock::new(None),
        staged_rolling_expansion: SyncRwLock::new(None),
        rolling_expansion_observed: AtomicBool::new(false),
        rolling_activate_notify: tokio::sync::Notify::new(),
    });

    let mut reg = RUNTIME_REGISTRY.write();
    reg.by_slot.insert(slot_key, runtime);
    reg.latest_slot_key = Some(slot_key);
}

/// Resolve the local RPC peer authority (`host:port`) from the registered
/// startup bootstrap endpoints before `ECStore::new_with_instance_ctx` has
/// populated the global `local_node_name`.
pub(crate) fn bootstrap_local_node_name() -> Option<String> {
    let runtime = resolve_runtime(None).ok()?;
    let boot_eps = runtime.bootstrap_endpoints.read().clone()?;
    for pool in boot_eps.as_ref() {
        for ep in pool.endpoints.as_ref() {
            if ep.is_local {
                let hp = ep.host_port();
                if !hp.is_empty() {
                    return Some(hp);
                }
            }
        }
    }
    let ip = runtime.server_addr.ip();
    let port = runtime.server_addr.port();
    if ip.is_ipv6() {
        Some(format!("[{ip}]:{port}"))
    } else {
        Some(format!("{ip}:{port}"))
    }
}

/// Check whether `(host, port)` is a receiver-verified local RPC authority alias
/// for this node, consulting bootstrap endpoints, active/staged `InstanceContext`
/// local endpoints (including explicitly staged Path->URL promotion identities),
/// and—only when no explicit local URL endpoints exist—receiver-verified local
/// interface IPs / OS hostname.
pub(crate) fn is_verified_local_rpc_authority(host: &str, port: u16, local_port: u16) -> bool {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    let canonical = if lower.contains(':') {
        format!("[{lower}]:{port}")
    } else {
        format!("{lower}:{port}")
    };

    let reg = RUNTIME_REGISTRY.read();
    for rt in reg.by_slot.values() {
        if let Some(boot_eps) = rt.bootstrap_endpoints.read().as_ref() {
            for pool in boot_eps.as_ref() {
                for ep in pool.endpoints.as_ref() {
                    if ep.is_local {
                        let hp = ep.host_port();
                        if !hp.is_empty() && hp.eq_ignore_ascii_case(&canonical) {
                            return true;
                        }
                    }
                }
            }
        }
    }
    drop(reg);

    current_ctx().matches_verified_local_authority(host, port, local_port)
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
        return reg.by_slot.get(&key).cloned().ok_or_else(|| {
            PoolReloadError::NotInitialized("pool hot-reload runtime is not initialized for server slot".to_string())
        });
    }
    if let Some(latest_key) = reg.latest_slot_key
        && let Some(rt) = reg.by_slot.get(&latest_key)
    {
        return Ok(rt.clone());
    }
    Err(PoolReloadError::NotInitialized("pool hot-reload runtime is not initialized".to_string()))
}

fn pool_coordinator_key() -> String {
    format!("{POOL_MAINTENANCE_CONFIG_FILE}:reload")
}

/// Cross-node starts must serialize before healing or creating metadata buckets.
/// A competing preflight can otherwise refuse a peer heal before either run is
/// durable. Acquire in the same order as reload, outside the local orchestration
/// gate. The maintenance object's own read lock still follows the start gates.
pub(crate) async fn coordinate_decommission_start(store: &ECStore) -> Result<Arc<rustfs_lock::NamespaceLockGuard>, StorageError> {
    use crate::storage_api::pool_reload::{NamespaceLocking as _, RUSTFS_META_BUCKET, get_lock_acquire_timeout};

    let lock = store.new_ns_lock(RUSTFS_META_BUCKET, &pool_coordinator_key()).await?;
    acquire_decommission_coordinator(&lock, get_lock_acquire_timeout()).await
}

async fn acquire_decommission_coordinator(
    lock: &rustfs_lock::NamespaceLockWrapper,
    timeout: Duration,
) -> Result<Arc<rustfs_lock::NamespaceLockGuard>, StorageError> {
    // A peer can hold the coordinator through bucket healing and activation.
    // Allow one more ordered wait before admission, never retry the mutation.
    let guard = match lock.get_write_lock_with_contended_hint(timeout, true).await {
        Err(rustfs_lock::LockError::Timeout { .. }) => lock.get_write_lock_with_contended_hint(timeout, true).await,
        result => result,
    }
    .map_err(|_| StorageError::SlowDown)?;
    if !lock.still_holds_write_guard(&guard) {
        return Err(StorageError::SlowDown);
    }
    Ok(Arc::new(guard))
}

/// The decommission owner holds the local orchestration gate through publication.
/// Lock order matches reload: orchestration, reload gate, movement start, store start.
/// In particular, taking a bucket topology read lock here would invert cutover.
pub(crate) async fn run_local_decommission<F: std::future::Future>(
    slot: Option<&Arc<ServerContextSlot>>,
    store: &Arc<ECStore>,
    starting: bool,
    mutation: F,
) -> Result<F::Output, PoolReloadError> {
    let slot = slot.ok_or_else(|| PoolReloadError::NotInitialized("missing decommission server slot".into()))?;
    let runtime = resolve_runtime(Some(slot))?;
    let _orchestration = OrchestrationGuard::try_acquire(&runtime)?;
    let _gate = runtime.reload_gate.lock().await;
    if !Arc::ptr_eq(&runtime, &resolve_runtime(Some(slot))?)
        || !slot
            .installed_object_store()
            .is_some_and(|active| Arc::ptr_eq(&active, store))
        || runtime.shutdown_token.is_cancelled()
    {
        return Err(PoolReloadError::PreconditionFailed("pool runtime changed".into()));
    }
    let persisted = read_maintenance_snapshot(store.clone())
        .await
        .map_err(|_| PoolReloadError::Internal("cannot verify the maintenance window".into()))?;
    let blocks = |state: &PoolMaintenanceState| blocks_decommission(state, starting);
    if blocks(&runtime.maintenance.read()) || persisted.as_ref().is_some_and(|(state, _)| blocks(state)) {
        return Err(PoolReloadError::Conflict("conflicting pool maintenance window".into()));
    }
    Ok(mutation.await)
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
pub(crate) fn active_maintenance_mode_reconciled(
    slot: Option<&Arc<ServerContextSlot>>,
) -> BoxFuture<'_, Option<TopologyReloadMode>> {
    Box::pin(async move {
        let rt = resolve_runtime(slot).ok()?;
        if let Ok(store) = resolve_store(&rt) {
            reconcile_maintenance_state_from_store(&rt, &store).await;
        }
        let state = rt.maintenance.read();
        if state.active { state.mode } else { None }
    })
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

/// Expose the editable volume expressions only for the runtime that owns
/// this request. A reload can replace the store behind a server slot.
pub(crate) fn active_volume_expressions(slot: &Arc<ServerContextSlot>, store: &Arc<ECStore>) -> Option<Vec<String>> {
    let runtime = resolve_runtime(Some(slot)).ok()?;
    let _gate = runtime.reload_gate.try_lock().ok()?;
    if runtime.shutdown_token.is_cancelled()
        || !Arc::ptr_eq(&runtime, &resolve_runtime(Some(slot)).ok()?)
        || !slot
            .installed_object_store()
            .is_some_and(|current| Arc::ptr_eq(&current, store))
    {
        return None;
    }
    let volumes = active_volumes_from_runtime(&runtime, &resolve_active_endpoints(store));
    (!volumes.is_empty() && volumes.iter().all(|volume| !volume.is_empty())).then_some(volumes)
}

/// Rebalance obtains this lease after its movement and start gates, before
/// acquiring pool or rebalance metadata locks. Never spawn a detached waiter
/// holding this lease after its enclosing start gates have been dropped.
pub(crate) fn lock_maintenance_for_rebalance(
    store: Arc<ECStore>,
) -> BoxFuture<'static, Result<rustfs_lock::NamespaceLockGuard, StorageError>> {
    lock_movement_window(store, |state| state.active)
}

fn blocks_decommission(state: &PoolMaintenanceState, starting: bool) -> bool {
    state.pending_commit.is_some() || (starting && state.active && state.mode != Some(TopologyReloadMode::Decommission))
}

/// The store polls the future only after acquiring its start gates. The window
/// read lease must fence every replica write, not just the admission check.
pub(crate) fn lock_maintenance_for_decommission(
    store: Arc<ECStore>,
    starting: bool,
) -> BoxFuture<'static, Result<rustfs_lock::NamespaceLockGuard, StorageError>> {
    lock_movement_window(store, move |state| blocks_decommission(state, starting))
}

fn lock_movement_window(
    store: Arc<ECStore>,
    blocks: impl FnOnce(&PoolMaintenanceState) -> bool + Send + 'static,
) -> BoxFuture<'static, Result<rustfs_lock::NamespaceLockGuard, StorageError>> {
    use crate::storage_api::pool_reload::{NamespaceLocking as _, RUSTFS_META_BUCKET, get_lock_acquire_timeout};

    Box::pin(async move {
        let lock = store.new_ns_lock(RUSTFS_META_BUCKET, POOL_MAINTENANCE_CONFIG_FILE).await?;
        let guard = lock
            .get_read_lock(get_lock_acquire_timeout())
            .await
            .map_err(|_| StorageError::SlowDown)?;
        if let Some((bytes, _)) = read_window_data(store, true).await?
            && blocks(&decode_maintenance_snapshot(&bytes)?)
        {
            return Err(StorageError::PreconditionFailed);
        }
        if guard.is_lock_lost() || guard.is_released() {
            return Err(StorageError::SlowDown);
        }
        Ok(guard)
    })
}

/// Observe the durable window without reconciling fences, acquiring config file locks or contacting peers.
pub(crate) async fn read_maintenance_snapshot(
    store: Arc<ECStore>,
) -> Result<Option<(PoolMaintenanceState, uuid::Uuid)>, StorageError> {
    let Some((bytes, generation)) = read_window_data(store, false).await? else { return Ok(None) };
    Ok(Some((decode_maintenance_snapshot(&bytes)?, generation)))
}

async fn read_window_data(store: Arc<ECStore>, no_lock: bool) -> Result<Option<(Vec<u8>, uuid::Uuid)>, StorageError> {
    let options = StorageObjectOptions {
        no_lock,
        suppress_read_repair: true,
        ..Default::default()
    };
    let (bytes, info) = match read_config_limited_preserve_empty_with_metadata_opts(
        store,
        POOL_MAINTENANCE_CONFIG_FILE,
        &options,
        MAX_MAINTENANCE_BYTES,
    )
    .await
    {
        Ok(value) => value,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(error) => return Err(error),
    };
    if usize::try_from(info.size).ok() != Some(bytes.len()) {
        return Err(StorageError::CorruptedFormat);
    }
    let generation = info.data_dir.filter(|id| !id.is_nil()).ok_or(StorageError::CorruptedFormat)?;
    Ok(Some((bytes, generation)))
}

fn decode_maintenance_snapshot(bytes: &[u8]) -> Result<PoolMaintenanceState, StorageError> {
    let record = serde_json::from_slice::<PersistedMaintenanceRecord>(bytes).map_err(|_| StorageError::CorruptedFormat)?;
    let state = PoolMaintenanceState::from(record);
    if state.epoch == 0
        || state.active != state.mode.is_some()
        || (!state.active && state.config_locked)
        || state.pending_commit.as_ref().is_some_and(|pending| {
            Some(pending.mode) != state.mode || pending.target_generation == 0 || pending.target_volumes.is_empty()
        })
    {
        return Err(StorageError::CorruptedFormat);
    }
    Ok(state)
}

#[cfg(test)]
static TEST_FORCE_READ_MAINTENANCE_ERROR: AtomicBool = AtomicBool::new(false);

const INVALID_MAINTENANCE_RECORD: &str = "failed to decode persisted pool maintenance state: invalid maintenance record";

fn try_load_persisted_maintenance_state(
    store: &Arc<ECStore>,
) -> BoxFuture<'_, Result<Option<PoolMaintenanceState>, PoolReloadError>> {
    Box::pin(async move {
        #[cfg(test)]
        if TEST_FORCE_READ_MAINTENANCE_ERROR.load(Ordering::SeqCst) {
            return Err(PoolReloadError::Internal("injected pool maintenance state read failure".to_string()));
        }
        match read_maintenance_snapshot(store.clone()).await {
            Ok(snapshot) => Ok(snapshot.map(|(state, _)| state)),
            Err(StorageError::CorruptedFormat) => Err(PoolReloadError::Internal(INVALID_MAINTENANCE_RECORD.into())),
            Err(err) => Err(PoolReloadError::Internal(format!(
                "failed to read persisted pool maintenance state: {err}"
            ))),
        }
    })
}

#[cfg(test)]
fn load_persisted_maintenance_state(store: &Arc<ECStore>) -> BoxFuture<'_, Option<PoolMaintenanceState>> {
    Box::pin(async move { try_load_persisted_maintenance_state(store).await.ok().flatten() })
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

fn apply_reconciled_maintenance_state(runtime: &PoolReloadRuntime, persisted: Option<PoolMaintenanceState>) {
    let mut adopted_active = None;
    {
        let mut local = runtime.maintenance.write();
        if let Some(mut state) = persisted.filter(|state| state.epoch > local.epoch) {
            state.config_file_path = Some(runtime.configured_config_path.display().to_string());
            adopted_active = Some(state.active);
            *local = state;
            publish_cutover_fence(runtime, local.pending_commit.is_some());
        } else {
            // Missing or stale state cannot release a live peer commit.
            set_write_fence(runtime, STARTUP_FENCE, false);
        }
    }
    if let Some(active) = adopted_active {
        sync_local_sidecar_lock(runtime, active);
    }
}

fn reconcile_maintenance_state_from_store_checked<'a>(
    runtime: &'a PoolReloadRuntime,
    store: &'a Arc<ECStore>,
) -> BoxFuture<'a, Result<(), PoolReloadError>> {
    Box::pin(async move {
        let persisted = try_load_persisted_maintenance_state(store).await?;
        apply_reconciled_maintenance_state(runtime, persisted);
        Ok(())
    })
}

/// Reconcile in-memory maintenance state with durable `config/pool-maintenance.json`
/// strictly by monotonic `epoch` so older records never resurrect after abort/exit
/// while restarted nodes immediately adopt active cluster maintenance state.
fn reconcile_maintenance_state_from_store<'a>(runtime: &'a PoolReloadRuntime, store: &'a Arc<ECStore>) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let _ = reconcile_maintenance_state_from_store_checked(runtime, store).await;
    })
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

fn local_probe_response(runtime: &PoolReloadRuntime) -> BoxFuture<'_, PeerProbeResponse> {
    Box::pin(async move {
        let state = runtime.maintenance.read().clone();
        let store_opt = resolve_store(runtime).ok();
        let store_gen = store_opt.as_ref().map_or(0, |s| s.topology_generation());
        let configured_volumes = runtime.active_volumes.read().clone();
        let cfg_path = runtime.configured_config_path.clone();
        let (config_file_path, config_sha256, candidate_volumes, config_file_writable, parsed_cfg, config_parse_error) =
            tokio::task::spawn_blocking(move || {
                let path_str = Some(cfg_path.display().to_string());
                if !cfg_path.exists() {
                    return (path_str, None, Vec::new(), false, None, None);
                }
                let writable = check_config_file_writable_sync(&cfg_path);
                match read_and_parse_config_file_sync(&cfg_path) {
                    Ok(parsed) => {
                        let sha = parsed.config_sha256.clone();
                        let vols = parsed.volumes.clone();
                        (parsed.config_file_path.clone().or(path_str), sha, vols, writable, Some(parsed), None)
                    }
                    Err(err) => {
                        let (_, baseline) = inspect_config_file_sync(&cfg_path);
                        (path_str, baseline.map(|b| b.sha256), Vec::new(), writable, None, Some(err))
                    }
                }
            })
            .await
            .unwrap_or((None, None, Vec::new(), false, None, Some("config probe task failed".to_string())));

        let cfg_sdc = parsed_cfg.as_ref().and_then(|c| c.erasure_set_drive_count);
        let proc_sdc = process_erasure_set_drive_count();
        let effective_sdc = cfg_sdc.or(proc_sdc);

        let cfg_sc_std = parsed_cfg
            .as_ref()
            .and_then(|c| c.storage_class_standard.clone())
            .filter(|s| !s.trim().is_empty());
        let cfg_sc_rrs = parsed_cfg
            .as_ref()
            .and_then(|c| c.storage_class_rrs.clone())
            .filter(|s| !s.trim().is_empty());
        let proc_sc_std = process_storage_class_standard();
        let proc_sc_rrs = process_storage_class_rrs();

        let effective_sc_std_override = cfg_sc_std.clone().or_else(|| proc_sc_std.clone());
        let effective_sc_rrs_override = cfg_sc_rrs.clone().or_else(|| proc_sc_rrs.clone());

        let active_pool_topologies = if let Some(ref store) = store_opt {
            let active_eps = resolve_active_endpoints(store);
            build_pool_topology_fingerprints(&active_eps, None, None).unwrap_or_default()
        } else if let Some(boot_eps) = runtime.bootstrap_endpoints.read().clone() {
            build_pool_topology_fingerprints(&boot_eps, proc_sc_std.as_deref(), proc_sc_rrs.as_deref()).unwrap_or_default()
        } else if !configured_volumes.is_empty() {
            match EndpointServerPools::from_volumes_with_set_drive_count(
                &runtime.server_address,
                configured_volumes.clone(),
                proc_sdc,
            )
            .await
            {
                Ok((eps, _)) => {
                    build_pool_topology_fingerprints(&eps, proc_sc_std.as_deref(), proc_sc_rrs.as_deref()).unwrap_or_default()
                }
                Err(_) => Vec::new(),
            }
        } else {
            Vec::new()
        };

        let candidate_pool_topologies = if !candidate_volumes.is_empty() {
            if !active_pool_topologies.is_empty()
                && candidate_volumes == configured_volumes
                && effective_sdc == proc_sdc
                && effective_sc_std_override == proc_sc_std
                && effective_sc_rrs_override == proc_sc_rrs
            {
                active_pool_topologies.clone()
            } else {
                match EndpointServerPools::from_volumes_with_set_drive_count(
                    &runtime.server_address,
                    candidate_volumes.clone(),
                    effective_sdc,
                )
                .await
                {
                    Ok((eps, _)) => build_pool_topology_fingerprints(
                        &eps,
                        effective_sc_std_override.as_deref(),
                        effective_sc_rrs_override.as_deref(),
                    )
                    .unwrap_or_default(),
                    Err(_) => Vec::new(),
                }
            }
        } else {
            Vec::new()
        };

        let effective_standard_parity = active_pool_topologies
            .first()
            .map(|p| p.standard_parity)
            .or_else(|| candidate_pool_topologies.first().map(|p| p.standard_parity));
        let effective_rrs_parity = active_pool_topologies
            .first()
            .map(|p| p.rrs_parity)
            .or_else(|| candidate_pool_topologies.first().map(|p| p.rrs_parity));

        let (rlimit_soft, rlimit_hard) = query_rlimit_nofile();
        let formats_ready = store_opt.is_some()
            || runtime
                .server_ctx
                .bootstrap_target()
                .is_some_and(|target| target.is_startup_formats_ready());
        let startup_drift_detected = if store_opt.is_some() {
            None
        } else {
            runtime.startup_peer_drift_error.read().clone()
        };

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
            store_ready: store_opt.is_some(),
            configured_volumes,
            config_file_writable,
            erasure_set_drive_count: effective_sdc,
            storage_class_standard: effective_sc_std_override,
            storage_class_rrs: effective_sc_rrs_override,
            effective_standard_parity,
            effective_rrs_parity,
            candidate_pool_topologies,
            active_pool_topologies,
            config_parse_error,
            startup_drift_detected,
        }
    })
}

/// Invoke a peer `pool_reload_signal` RPC, transparently retrying once if the
/// remote peer restarted and returned `"RPC boot epoch changed"` (which refreshes
/// the cached peer boot epoch for the immediate retry).
fn send_pool_reload_signal<'a>(
    client: &'a PeerRestClient,
    op: &'a str,
    payload: &'a str,
    dry_run: bool,
    rpc_timeout: Duration,
) -> BoxFuture<'a, Result<Result<Option<String>, StorageError>, tokio::time::error::Elapsed>> {
    Box::pin(async move {
        let first = timeout(rpc_timeout, client.pool_reload_signal(op, payload, dry_run)).await;
        if let Ok(Err(ref err)) = first
            && err.to_string().contains("RPC boot epoch changed")
        {
            return timeout(rpc_timeout, client.pool_reload_signal(op, payload, dry_run)).await;
        }
        first
    })
}

fn sync_maintenance_to_peers<'a>(
    endpoints: &'a EndpointServerPools,
    state: &'a PoolMaintenanceState,
) -> BoxFuture<'a, Vec<(String, Result<(), String>)>> {
    Box::pin(async move {
        // Use fresh PeerRestClients so maintenance propagation is never suppressed by a
        // stale NotificationSys circuit breaker after a recent peer outage/restart.
        let peers = build_peer_clients_for_endpoints(endpoints, None);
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
                let res = send_pool_reload_signal(&client, PEER_OP_SYNC_MAINTENANCE, &payload, false, PEER_RPC_TIMEOUT).await;
                match res {
                    Ok(Ok(_)) => (host, Ok(())),
                    Ok(Err(err)) => (host, Err(err.to_string())),
                    Err(_) => (host, Err("peer maintenance sync timed out".to_string())),
                }
            }
        });
        stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await
    })
}

/// Return current cluster maintenance status, locked in-memory topology, and
/// on-disk configuration drift status.
pub(crate) fn get_maintenance_status(
    slot: Option<&Arc<ServerContextSlot>>,
) -> BoxFuture<'_, Result<PoolMaintenanceStatusResponse, PoolReloadError>> {
    Box::pin(async move {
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
                        let status =
                            match send_pool_reload_signal(&client, PEER_OP_PROBE, &probe_req, true, PEER_RPC_TIMEOUT).await {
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
    })
}

/// Phase 1: Enter cluster Maintenance Mode (`expand` or `decommission`), locking
/// the active topology in memory and pinning the on-disk config baseline.
pub(crate) fn enter_maintenance(
    slot: Option<&Arc<ServerContextSlot>>,
    req: EnterMaintenanceRequest,
    actor: String,
) -> BoxFuture<'_, Result<PoolMaintenanceStatusResponse, PoolReloadError>> {
    Box::pin(async move {
        enter_window(slot, req, actor, None).await?;
        get_maintenance_status(slot).await
    })
}

pub(crate) fn enter_window(
    slot: Option<&Arc<ServerContextSlot>>,
    req: EnterMaintenanceRequest,
    actor: String,
    condition: Option<WindowCondition>,
) -> BoxFuture<'_, Result<Option<WindowResult>, PoolReloadError>> {
    Box::pin(async move {
        let runtime = resolve_runtime(slot)?;
        let cfg_path = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?.to_path_buf();

        let _gate = runtime.reload_gate.lock().await;
        let store = resolve_store(&runtime)?;
        let persisted = try_load_persisted_maintenance_state(&store).await?;
        apply_reconciled_maintenance_state(&runtime, persisted.clone());

        let endpoints = resolve_active_endpoints(&store);
        if endpoints.as_ref().is_empty() {
            return Err(PoolReloadError::InvalidArgument(
                "pool maintenance hot-reload requires at least one active storage pool".to_string(),
            ));
        }

        if runtime.maintenance.read().active {
            let current_mode = runtime.maintenance.read().mode;
            if condition.is_none() && current_mode == Some(req.mode) && runtime.maintenance.read().pending_commit.is_none() {
                return Ok(None);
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

        if store.is_decommission_running().await {
            return Err(PoolReloadError::Conflict(
                "cannot enter pool maintenance mode while a pool decommission is actively running".to_string(),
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
            window_id: condition.as_ref().map(|_| uuid::Uuid::new_v4()),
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

        let saved =
            windows::save(&store, &next_state, Some(persisted.as_ref().map_or(0, |record| record.epoch)), condition).await?;
        {
            let mut local = runtime.maintenance.write();
            *local = next_state.clone();
            set_write_fence(&runtime, STARTUP_FENCE, false);
        }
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

        Ok(saved)
    })
}

fn resolve_candidate_config<'a>(
    runtime: &'a PoolReloadRuntime,
    volumes: Option<&'a [String]>,
    volumes_spec: Option<&'a str>,
    locked_stripe_width: Option<usize>,
) -> BoxFuture<'a, Result<ParsedEnvConfig, String>> {
    Box::pin(async move {
        let cfg_path_display = runtime.configured_config_path.display().to_string();
        let inline_sdc = locked_stripe_width
            .filter(|&w| w >= 2)
            .or_else(process_erasure_set_drive_count);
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
                    erasure_set_drive_count: inline_sdc,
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
                erasure_set_drive_count: inline_sdc,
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
    })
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

fn evaluate_pool_config_internal<'a>(
    runtime: &'a PoolReloadRuntime,
    store: &'a Arc<ECStore>,
    req: &'a PoolConfigCheckRequest,
    include_runtime_checks: bool,
) -> BoxFuture<'a, EvaluatedConfigCheck> {
    Box::pin(async move {
        let checked_at = now_rfc3339();
        let current_endpoints = resolve_active_endpoints(store);
        let pool_meta = store.pool_meta.read().await.clone();
        let active_mode = req.mode.or_else(|| runtime.maintenance.read().mode);

        let mut checks = Vec::new();
        let mut errors = Vec::new();
        let mut warnings = Vec::new();

        // 1. Resolve & parse configuration source.
        let locked_sdc = locked_set_drive_count_for_store(store);
        let candidate = match resolve_candidate_config(runtime, req.volumes.as_deref(), req.volumes_spec.as_deref(), locked_sdc)
            .await
        {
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
                        remediation: Some(format!(
                            "Keep total storage endpoints within the safety cap ({MAX_RELOAD_ENDPOINTS})."
                        )),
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
                        "Verify /etc/default/rustfs (or RUSTFS_CONFIG_FILE) syntax or supply valid candidate volumes."
                            .to_string(),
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

        let parsed_endpoints = match EndpointServerPools::from_volumes_with_set_drive_count(
            &runtime.server_address,
            candidate.volumes.clone(),
            candidate.erasure_set_drive_count,
        )
        .await
        {
            Ok((eps, setup_type)) => {
                let mut ep_errors = Vec::new();
                if eps.legacy() && eps.as_ref().first().is_none_or(|p| p.drives_per_set != 1) {
                    ep_errors.push(
                        "legacy non-ellipsis multi-drive configuration requires ellipsis syntax for pool expansion".to_string(),
                    );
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
                let err_str = err.to_string();
                let msg = if let Some(expected_w) = candidate
                    .erasure_set_drive_count
                    .filter(|_| err_str.contains("Invalid set drive count"))
                {
                    format!("erasure stripe width mismatch (locked cluster stripe width W={expected_w}): {err_str}")
                } else {
                    format!("endpoint specification failed validation: {err_str}")
                };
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
                        warnings
                            .push("candidate configuration matches the active topology; no pools added or removed".to_string());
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
            let active_width = current_endpoints.as_ref().first().map(|p| p.drives_per_set);
            let active_sc = ECStore::validate_storage_class_with_kvs(&current_endpoints, None).ok();
            let active_std_parity = active_width.and_then(|w| {
                active_sc
                    .as_ref()
                    .and_then(|sc| sc.parity_for_pool(storageclass::STANDARD, 0, w))
                    .or_else(|| Some(storageclass::default_parity_count(w)))
            });
            let active_rrs_parity = active_width.and_then(|w| {
                active_sc
                    .as_ref()
                    .and_then(|sc| sc.parity_for_pool(storageclass::RRS, 0, w))
                    .or(Some(if w == 1 { 0 } else { storageclass::DEFAULT_RRS_PARITY }))
            });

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
                } else if let Some(expected_w) = active_width
                    && pool.drives_per_set != expected_w
                {
                    stripe_errors.push(format!(
                        "erasure stripe width mismatch: pool {} (`{}`) has {} drive(s)/set, expected {} matching active pool 0",
                        pool.pool_index, pool.cmd_line, pool.drives_per_set, expected_w
                    ));
                }
                if pool.host_failure_risk {
                    stripe_warnings.push(format!(
                    "pool {} (`{}`) places more drives per host than parity tolerates; a single host outage could lose quorum",
                    pool.pool_index, pool.cmd_line
                ));
                }
            }
            if let (Some(expected_w), Some(cand_sdc)) = (active_width, candidate.erasure_set_drive_count)
                && cand_sdc > 0
                && cand_sdc != expected_w
            {
                stripe_errors.push(format!(
                "configuration drift: staged RUSTFS_ERASURE_SET_DRIVE_COUNT={cand_sdc} does not match active stripe width {expected_w}"
            ));
            }
            match ECStore::validate_storage_class_with_overrides(
                target_eps,
                candidate.storage_class_standard.as_deref(),
                candidate.storage_class_rrs.as_deref(),
            ) {
                Ok(candidate_sc) => {
                    if let Some(expected_w) = active_width {
                        for (pool_idx, pool) in target_eps.as_ref().iter().enumerate() {
                            let cand_std = candidate_sc
                                .parity_for_pool(storageclass::STANDARD, pool_idx, pool.drives_per_set)
                                .unwrap_or_else(|| storageclass::default_parity_count(pool.drives_per_set));
                            if let Some(expected_std) = active_std_parity
                                && cand_std != expected_std
                            {
                                stripe_errors.push(format!(
                                "storage class parity mismatch: pool {pool_idx} (`{}`) resolves STANDARD EC:{cand_std}, expected EC:{expected_std} matching active cluster",
                                pool.cmd_line
                            ));
                            }
                            let cand_rrs = candidate_sc
                                .parity_for_pool(storageclass::RRS, pool_idx, pool.drives_per_set)
                                .unwrap_or(if pool.drives_per_set == 1 {
                                    0
                                } else {
                                    storageclass::DEFAULT_RRS_PARITY
                                });
                            if let Some(expected_rrs) = active_rrs_parity
                                && cand_rrs != expected_rrs
                            {
                                stripe_errors.push(format!(
                                "storage class parity mismatch: pool {pool_idx} (`{}`) resolves RRS EC:{cand_rrs}, expected EC:{expected_rrs} matching active cluster",
                                pool.cmd_line
                            ));
                            }
                            if pool.drives_per_set != expected_w {
                                stripe_errors.push(format!(
                                "erasure stripe width mismatch: pool {pool_idx} (`{}`) has {} drive(s)/set, expected {expected_w}",
                                pool.cmd_line, pool.drives_per_set
                            ));
                            }
                        }
                    }
                }
                Err(err) => {
                    stripe_errors.push(format!("storage class parity validation failed: {err}"));
                }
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
                        "Ensure every pool matches the active cluster stripe width W and effective STANDARD/RRS EC parity M."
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

            if include_runtime_checks {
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
    })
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
pub(crate) fn check_pool_config(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolConfigCheckRequest,
) -> BoxFuture<'_, Result<PoolConfigCheckReport, PoolReloadError>> {
    Box::pin(async move {
        let runtime = resolve_runtime(slot)?;
        let _ = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?;
        let store = resolve_store(&runtime)?;
        reconcile_maintenance_state_from_store(&runtime, &store).await;

        let evaluated = evaluate_pool_config_internal(&runtime, &store, &req, true).await;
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
    })
}

/// Phase 3b: Full live preflight verification (config check + maintenance state +
/// movement lock exclusion + peer reachability/config consistency/clock skew +
/// candidate disk & format/deployment_id probing + OS `RLIMIT_NOFILE`).
pub(crate) fn preflight_pool_reload(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolPreflightRequest,
) -> BoxFuture<'_, Result<PoolPreflightReport, PoolReloadError>> {
    Box::pin(async move {
        let runtime = resolve_runtime(slot)?;
        let _ = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?;
        let store = resolve_store(&runtime)?;
        reconcile_maintenance_state_from_store(&runtime, &store).await;
        preflight_pool_reload_inner(&runtime, &store, req, true, None).await
    })
}

fn preflight_pool_reload_inner<'a>(
    runtime: &'a Arc<PoolReloadRuntime>,
    store: &'a Arc<ECStore>,
    req: PoolPreflightRequest,
    require_maintenance: bool,
    expected: Option<[u8; 32]>,
) -> BoxFuture<'a, Result<PoolPreflightReport, PoolReloadError>> {
    Box::pin(async move {
        let evaluated = evaluate_pool_config_internal(
            runtime,
            store,
            &PoolConfigCheckRequest {
                mode: req.mode,
                volumes: req.volumes.clone(),
                volumes_spec: req.volumes_spec.clone(),
                config_file_path: req.config_file_path.clone(),
            },
            true,
        )
        .await;
        let digest = expected.and_then(|_| validation::lock_candidate(store, &evaluated, None));
        let report = run_preflight(runtime, store, req, require_maintenance, evaluated).await?;
        if expected.is_some()
            && (validation::bound_candidate(digest, &report) != expected || validation::count_offline(&report) > 0)
        {
            return Err(PoolReloadError::Conflict("pool preflight no longer matches".into()));
        }
        Ok(report)
    })
}

fn run_preflight<'a>(
    runtime: &'a Arc<PoolReloadRuntime>,
    store: &'a Arc<ECStore>,
    req: PoolPreflightRequest,
    require_maintenance: bool,
    evaluated: EvaluatedConfigCheck,
) -> BoxFuture<'a, Result<PoolPreflightReport, PoolReloadError>> {
    Box::pin(async move {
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
            let msg =
                "a pool decommission drain is actively running; wait for decommission completion before hot-reload".to_string();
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

            let used_config_file = evaluated
                .candidate
                .as_ref()
                .is_some_and(|c| c.source.starts_with("config_file"));
            let expected_topologies = build_pool_topology_fingerprints(
                target_eps,
                evaluated.candidate.as_ref().and_then(|c| c.storage_class_standard.as_deref()),
                evaluated.candidate.as_ref().and_then(|c| c.storage_class_rrs.as_deref()),
            )
            .unwrap_or_default();
            let expected_width = expected_topologies.first().map(|p| p.drives_per_set);
            let expected_std_parity = expected_topologies.first().map(|p| p.standard_parity);
            let expected_rrs_parity = expected_topologies.first().map(|p| p.rrs_parity);
            let active_topologies = build_pool_topology_fingerprints(&current_endpoints, None, None).unwrap_or_default();

            // Check local startup configuration persistence readiness BEFORE cutover:
            // - File-staged mode: local config file must parse cleanly to the exact target topology.
            // - Direct Console/API submit mode: local config file must exist and be writable so
            //   Phase 1 can atomically persist and verify the new `RUSTFS_VOLUMES` before cutover.
            if evaluated.report.transition_kind != TopologyTransitionKind::Noop {
                if !used_config_file {
                    if !local_probe.config_file_writable {
                        let msg = format!(
                            "local startup configuration file `{}` does not exist or is not writable; cannot persist target topology before hot-reload",
                            runtime.configured_config_path.display()
                        );
                        errors.push(msg.clone());
                        checks.push(ValidationCheckItem {
                        id: "local_config_persistence".to_string(),
                        category: "config".to_string(),
                        title: "Startup Configuration Persistence".to_string(),
                        status: CheckSeverity::Fail,
                        summary: msg,
                        remediation: Some(
                            "Ensure RUSTFS_CONFIG_FILE (e.g. /etc/default/rustfs) exists and is writable by the RustFS process."
                                .to_string(),
                        ),
                        details: Vec::new(),
                    });
                    } else {
                        checks.push(ValidationCheckItem {
                            id: "local_config_persistence".to_string(),
                            category: "config".to_string(),
                            title: "Startup Configuration Persistence".to_string(),
                            status: CheckSeverity::Pass,
                            summary: format!(
                                "Local startup configuration file `{}` is writable and ready for atomic persistence",
                                runtime.configured_config_path.display()
                            ),
                            remediation: None,
                            details: Vec::new(),
                        });
                    }
                } else if local_probe.candidate_pool_topologies != expected_topologies {
                    let msg = format!(
                        "local startup configuration file `{}` topology/EC/width does not match candidate topology",
                        runtime.configured_config_path.display()
                    );
                    errors.push(msg.clone());
                    checks.push(ValidationCheckItem {
                        id: "local_config_persistence".to_string(),
                        category: "config".to_string(),
                        title: "Startup Configuration Persistence".to_string(),
                        status: CheckSeverity::Fail,
                        summary: msg,
                        remediation: Some(
                            "Verify RUSTFS_CONFIG_FILE matches the exact target topology, stripe width, and EC parity."
                                .to_string(),
                        ),
                        details: Vec::new(),
                    });
                }
            }

            if !remote_peers.is_empty() {
                let local_version = local_probe.version.clone();
                let local_gen = local_probe.topology_generation;
                let expected_volumes = evaluated.report.candidate_volumes.clone();
                let probe_req = serde_json::to_string(&PeerProbeRequest::default()).unwrap_or_else(|_| "{}".to_string());

                let futs = remote_peers.into_iter().enumerate().map(|(idx, (host, grid_host, client))| {
                let probe_req = probe_req.clone();
                let expected_volumes = expected_volumes.clone();
                let expected_topologies = expected_topologies.clone();
                let active_topologies = active_topologies.clone();
                let is_joining = joining_hosts.contains(&host);
                let active_hosts = active_remote_hosts.clone();
                async move {
                    let started_ms = now_unix_ms();
                    let started_inst = Instant::now();
                    let res = send_pool_reload_signal(&client, PEER_OP_PROBE, &probe_req, true, PEER_RPC_TIMEOUT).await;
                    evict_unverified_candidate_peer(&grid_host, &host, &active_hosts).await;

                    let (status, drift_errors) = match res {
                        Ok(Ok(Some(raw))) => match serde_json::from_str::<PeerProbeResponse>(&raw) {
                            Ok(resp) => {
                                let rtt_ms = i64::try_from(started_inst.elapsed().as_millis()).unwrap_or(i64::MAX);
                                let midpoint_ms = started_ms.saturating_add(rtt_ms / 2);
                                let skew_u64 = resp.unix_time_ms.abs_diff(midpoint_ms);
                                let skew = i64::try_from(skew_u64).unwrap_or(i64::MAX);

                                let mut node_drift = Vec::new();
                                if let Some(ref parse_err) = resp.config_parse_error {
                                    node_drift.push(format!(
                                        "peer `{host}` startup config file parse error: {parse_err}"
                                    ));
                                }
                                if let (Some(exp_w), Some(peer_sdc)) = (expected_width, resp.erasure_set_drive_count)
                                    && peer_sdc > 0
                                    && peer_sdc != exp_w
                                {
                                    node_drift.push(format!(
                                        "peer `{host}` configuration drift: RUSTFS_ERASURE_SET_DRIVE_COUNT={peer_sdc} != expected stripe width {exp_w}"
                                    ));
                                }
                                if let (Some(exp_std), Some(peer_std)) = (expected_std_parity, resp.effective_standard_parity)
                                    && peer_std != exp_std
                                {
                                    node_drift.push(format!(
                                        "peer `{host}` storage class parity drift: effective STANDARD EC:{peer_std} != expected EC:{exp_std}"
                                    ));
                                }
                                if let (Some(exp_rrs), Some(peer_rrs)) = (expected_rrs_parity, resp.effective_rrs_parity)
                                    && peer_rrs != exp_rrs
                                {
                                    node_drift.push(format!(
                                        "peer `{host}` storage class parity drift: effective RRS EC:{peer_rrs} != expected EC:{exp_rrs}"
                                    ));
                                }

                                if is_joining {
                                    // Joining peer must have booted with the exact target pool order,
                                    // set members, stripe width W, and effective EC parity M.
                                    if resp.active_pool_topologies != expected_topologies {
                                        node_drift.push(format!(
                                            "joining peer `{host}` booted topology/set-members/width/EC does not match coordinator target topology"
                                        ));
                                    }
                                    if used_config_file {
                                        if resp.candidate_volumes != expected_volumes
                                            || resp.candidate_pool_topologies != expected_topologies
                                        {
                                            node_drift.push(format!(
                                                "joining peer `{host}` startup configuration file does not match coordinator target topology/width/EC"
                                            ));
                                        }
                                    } else if resp.candidate_pool_topologies != expected_topologies
                                        && !resp.config_file_writable
                                    {
                                        node_drift.push(format!(
                                            "joining peer `{host}` startup configuration file does not match target and is not writable"
                                        ));
                                    }
                                } else if used_config_file {
                                    // File-staged mode: existing peer's on-disk startup config MUST already match
                                    // pool order, set members, stripe width W, and effective EC parity M.
                                    if resp.candidate_volumes != expected_volumes
                                        || resp.candidate_pool_topologies != expected_topologies
                                    {
                                        node_drift.push(staged_peer_config_error(
                                            &host,
                                            &resp.candidate_pool_topologies,
                                            &expected_topologies,
                                        ));
                                    }
                                } else {
                                    // Direct Console/API submit from old config: existing peer's startup config
                                    // file must be writable so Phase 1 can atomically persist it before cutover,
                                    // and its currently active topology must agree with coordinator.
                                    if !resp.config_file_writable {
                                        node_drift.push(format!(
                                            "peer `{host}` startup configuration file `{}` is missing or not writable for direct hot-reload persistence",
                                            resp.config_file_path.as_deref().unwrap_or(DEFAULT_LINUX_CONFIG_FILE)
                                        ));
                                    }
                                    if !resp.active_pool_topologies.is_empty()
                                        && !active_topologies.is_empty()
                                        && resp.active_pool_topologies != active_topologies
                                    {
                                        node_drift.push(format!(
                                            "peer `{host}` active pool order/set-members/width/EC drifted from coordinator"
                                        ));
                                    }
                                    if let Some(cand_p0) = resp.candidate_pool_topologies.first() {
                                        if let Some(exp_std) = expected_std_parity
                                            && cand_p0.standard_parity != exp_std
                                        {
                                            node_drift.push(format!(
                                                "peer `{host}` startup config file STANDARD parity EC:{} drifts from active cluster EC:{exp_std}",
                                                cand_p0.standard_parity
                                            ));
                                        }
                                        if let Some(exp_w) = expected_width
                                            && cand_p0.drives_per_set != exp_w
                                        {
                                            node_drift.push(format!(
                                                "peer `{host}` startup config file stripe width {} drifts from active cluster width {exp_w}",
                                                cand_p0.drives_per_set
                                            ));
                                        }
                                    }
                                }

                                let config_matches = Some(node_drift.is_empty());
                                (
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
                                        error: if node_drift.is_empty() {
                                            None
                                        } else {
                                            Some(node_drift.join("; "))
                                        },
                                    },
                                    node_drift,
                                )
                            }
                            Err(err) => (
                                NodePreflightStatus {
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
                                Vec::new(),
                            ),
                        },
                        Ok(Ok(None)) => (
                            NodePreflightStatus {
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
                            Vec::new(),
                        ),
                        Ok(Err(err)) => (
                            NodePreflightStatus {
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
                            Vec::new(),
                        ),
                        Err(_) => (
                            NodePreflightStatus {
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
                            Vec::new(),
                        ),
                    };
                    (idx, status, drift_errors)
                }
            });

                let mut indexed_results: Vec<(usize, NodePreflightStatus, Vec<String>)> =
                    stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
                indexed_results.sort_by_key(|(idx, _, _)| *idx);

                let mut peer_errors = Vec::new();
                let mut peer_warnings = Vec::new();
                let mut remote_results = Vec::with_capacity(indexed_results.len());
                for (_, peer, drift_errors) in indexed_results {
                    if !peer.reachable {
                        peer_errors.push(format!(
                            "peer `{}` is unreachable for hot-reload: {}",
                            peer.endpoint,
                            peer.error.as_deref().unwrap_or("connection failed")
                        ));
                        remote_results.push(peer);
                        continue;
                    }
                    if !drift_errors.is_empty() {
                        peer_errors.extend(drift_errors);
                    } else if peer.config_matches == Some(false) {
                        peer_errors.push(format!(
                            "peer `{}` configuration file does not match coordinator candidate topology",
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
                    remote_results.push(peer);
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
            // Pass any remote expansion peers whose standby format initialization has not yet
            // completed so mid-write `Unformatted` + `MatchingCluster` snapshots stay retryable
            // instead of masquerading as a permanent mixed-format layout failure.
            let initializing_hosts: HashSet<String> = if evaluated.report.transition_kind == TopologyTransitionKind::Expand {
                nodes
                    .iter()
                    .filter(|n| !n.is_local && n.formats_ready != Some(true))
                    .map(|n| n.endpoint.clone())
                    .collect()
            } else {
                HashSet::new()
            };
            let probe_report = store
                .probe_candidate_pool_disks_with_initializing_hosts(target_eps, diff, &initializing_hosts)
                .await;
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

type CutoverBarrierOutcome = (u64, u64, usize, usize, Vec<PeerReloadResult>);

#[allow(clippy::too_many_arguments)]
fn apply_local_topology_cutover_with_barrier<'a>(
    runtime: &'a PoolReloadRuntime,
    store: &'a Arc<ECStore>,
    target_endpoints: EndpointServerPools,
    target_setup_type: SetupType,
    mode: TopologyReloadMode,
    new_volumes: Vec<String>,
    joining_peers: Vec<(String, PeerRestClient)>,
    joining_commit_payload: Option<String>,
    expected_target_generation: Option<u64>,
) -> BoxFuture<'a, Result<CutoverBarrierOutcome, PoolReloadError>> {
    Box::pin(async move {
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
                let succeeded_count = results.iter().filter(|r| r.success).count();
                let failures: Vec<String> = results
                    .iter()
                    .filter(|r| !r.success)
                    .map(|r| format!("{}: {}", r.endpoint, r.error.as_deref().unwrap_or("failed")))
                    .collect();
                *joining_results_ref.lock().await = results;
                if !failures.is_empty() {
                    let activation_note = if succeeded_count > 0 {
                        format!(" ({succeeded_count} joining peer(s) already activated; keeping committed pool.bin for convergence retry)")
                    } else {
                        String::new()
                    };
                    return Err(StorageError::other(format!(
                        "joining standby peer(s) failed to become ready before cutover{activation_note}: {}",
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
    })
}

fn prepare_and_verify_local_config_file<'a>(
    runtime: &'a PoolReloadRuntime,
    volumes: &'a [String],
    persist_config: bool,
    expected_topologies: &'a [PeerPoolTopologyFingerprint],
) -> BoxFuture<'a, Result<Option<String>, String>> {
    Box::pin(async move {
        let cfg_path = runtime.configured_config_path.clone();
        let volumes_owned = volumes.to_vec();
        let locked_stripe_width = expected_topologies.first().map(|t| t.drives_per_set);
        let (rollback_bytes, parsed) = tokio::task::spawn_blocking(move || {
            if persist_config {
                let (orig, reparsed) = persist_volumes_to_config_file_sync(&cfg_path, &volumes_owned, locked_stripe_width)?;
                Ok::<_, String>((Some(orig), reparsed))
            } else {
                let parsed = read_and_parse_config_file_sync(&cfg_path)?;
                if parsed.volumes != volumes_owned {
                    return Err(format!(
                        "startup configuration file `{}` volumes do not match committed topology",
                        cfg_path.display()
                    ));
                }
                Ok((None, parsed))
            }
        })
        .await
        .map_err(|err| format!("configuration persistence task panicked: {err}"))??;

        if let Some(orig) = rollback_bytes {
            *runtime.staged_config_rollback.lock() = Some(orig);
        }

        if !expected_topologies.is_empty() {
            let effective_sdc = parsed.erasure_set_drive_count.or_else(process_erasure_set_drive_count);
            let effective_std = parsed
                .storage_class_standard
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(ToOwned::to_owned)
                .or_else(process_storage_class_standard);
            let effective_rrs = parsed
                .storage_class_rrs
                .as_deref()
                .filter(|s| !s.trim().is_empty())
                .map(ToOwned::to_owned)
                .or_else(process_storage_class_rrs);
            let (eps, _) = EndpointServerPools::from_volumes_with_set_drive_count(
                &runtime.server_address,
                parsed.volumes.clone(),
                effective_sdc,
            )
            .await
            .map_err(|err| format!("persisted startup configuration failed endpoint validation: {err}"))?;
            let actual_topologies = build_pool_topology_fingerprints(&eps, effective_std.as_deref(), effective_rrs.as_deref())?;
            if actual_topologies != expected_topologies {
                rollback_local_config_file(runtime).await;
                return Err(
                    "persisted startup configuration topology/set-members/width/EC does not match committed topology".to_string(),
                );
            }
        }

        Ok(parsed.config_sha256)
    })
}

fn rollback_local_config_file(runtime: &PoolReloadRuntime) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        let orig = runtime.staged_config_rollback.lock().take();
        let Some(bytes) = orig else {
            return;
        };
        let cfg_path = runtime.configured_config_path.clone();
        let res = tokio::task::spawn_blocking(move || atomic_write_config_file_bytes_sync(&cfg_path, &bytes)).await;
        if let Ok(Err(err)) = res {
            warn!(
                event = EVENT_POOL_HOT_RELOAD,
                component = LOG_COMPONENT_POOL_RELOAD,
                subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                error = %err,
                "Failed to roll back staged startup configuration file after aborted prepare"
            );
        }
    })
}

type PeerPrepareConfigOutcome = Result<(String, Option<String>), (String, String)>;

fn send_peer_prepare_config(
    host: String,
    client: PeerRestClient,
    prepare_payload: String,
) -> BoxFuture<'static, PeerPrepareConfigOutcome> {
    Box::pin(async move {
        match send_pool_reload_signal(&client, PEER_OP_PREPARE_CONFIG, &prepare_payload, false, PEER_RPC_TIMEOUT).await {
            Ok(Ok(Some(raw))) => match serde_json::from_str::<PeerPrepareConfigResponse>(&raw) {
                Ok(resp) if resp.verified => Ok((host, resp.config_sha256)),
                Ok(_) => Err((host, "peer did not confirm startup config persistence verification".to_string())),
                Err(err) => Err((host, format!("invalid peer prepare_config response: {err}"))),
            },
            Ok(Ok(None)) => Err((host, "peer returned empty prepare_config response".to_string())),
            Ok(Err(err)) => Err((host, err.to_string())),
            Err(_) => Err((host, "peer prepare_config RPC timed out".to_string())),
        }
    })
}

fn rollback_peers_config_files(peers: Vec<(String, PeerRestClient)>) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        if peers.is_empty() {
            return;
        }
        let futs = peers.into_iter().map(|(host, client)| async move {
            if let Err(err) = send_pool_reload_signal(&client, PEER_OP_ROLLBACK_CONFIG, "{}", false, PEER_RPC_TIMEOUT).await {
                warn!(
                    event = EVENT_POOL_HOT_RELOAD,
                    component = LOG_COMPONENT_POOL_RELOAD,
                    subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                    peer = %host,
                    error = %err,
                    "Failed to roll back peer startup configuration file after aborted prepare"
                );
            }
        });
        stream::iter(futs)
            .buffer_unordered(PEER_FANOUT_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
    })
}

fn send_peer_commit(
    host: String,
    client: PeerRestClient,
    commit_payload: String,
    rpc_timeout: Duration,
) -> BoxFuture<'static, PeerReloadResult> {
    Box::pin(async move {
        #[cfg(test)]
        if TEST_FAIL_PEER_COMMIT_HOST.lock().as_deref() == Some(host.as_str()) {
            return PeerReloadResult {
                endpoint: host,
                is_local: false,
                success: false,
                generation: None,
                config_persisted_verified: false,
                error: Some("injected test peer commit failure".to_string()),
            };
        }

        match send_pool_reload_signal(&client, PEER_OP_COMMIT, &commit_payload, false, rpc_timeout).await {
            Ok(Ok(Some(raw))) => match serde_json::from_str::<PeerCommitResponse>(&raw) {
                Ok(resp) => PeerReloadResult {
                    endpoint: host,
                    is_local: false,
                    success: true,
                    generation: Some(resp.generation),
                    config_persisted_verified: resp.config_persisted_verified,
                    error: None,
                },
                Err(err) => PeerReloadResult {
                    endpoint: host,
                    is_local: false,
                    success: false,
                    generation: None,
                    config_persisted_verified: false,
                    error: Some(format!("invalid peer commit response: {err}")),
                },
            },
            Ok(Ok(None)) => PeerReloadResult {
                endpoint: host,
                is_local: false,
                success: false,
                generation: None,
                config_persisted_verified: false,
                error: Some("peer returned empty commit acknowledgment".to_string()),
            },
            Ok(Err(err)) => PeerReloadResult {
                endpoint: host,
                is_local: false,
                success: false,
                generation: None,
                config_persisted_verified: false,
                error: Some(err.to_string()),
            },
            Err(_) => PeerReloadResult {
                endpoint: host,
                is_local: false,
                success: false,
                generation: None,
                config_persisted_verified: false,
                error: Some("peer hot-reload commit timed out".to_string()),
            },
        }
    })
}

fn resume_pending_reload_commit<'a>(
    runtime: &'a Arc<PoolReloadRuntime>,
    initial_store: &'a Arc<ECStore>,
    maintenance_state: PoolMaintenanceState,
    pending: PendingReloadCommit,
    operation: Option<WindowRequest>,
    actor: &'a str,
) -> BoxFuture<'a, Result<PoolHotReloadResponse, PoolReloadError>> {
    Box::pin(async move {
        let locked_sdc = locked_set_drive_count_for_commit(Some(initial_store), &pending.expected_topologies);
        let (target_endpoints, target_setup_type) = EndpointServerPools::from_volumes_with_set_drive_count(
            &runtime.server_address,
            pending.target_volumes.clone(),
            locked_sdc,
        )
        .await
        .map_err(|err| PoolReloadError::InvalidArgument(format!("failed to parse pending target endpoints: {err}")))?;

        let expected_topologies = if !pending.expected_topologies.is_empty() {
            pending.expected_topologies.clone()
        } else {
            build_pool_topology_fingerprints(&target_endpoints, None, None).unwrap_or_default()
        };

        // Ensure local startup config file is persisted & verified before resuming cutover.
        prepare_and_verify_local_config_file(runtime, &pending.target_volumes, pending.persist_config, &expected_topologies)
            .await
            .map_err(|err| {
                PoolReloadError::Internal(format!("failed to verify local startup configuration during resume: {err}"))
            })?;

        let target_cmds: Vec<String> = target_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
        let current_endpoints = resolve_active_endpoints(initial_store);
        let current_cmds: Vec<String> = current_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
        let prev_gen = initial_store.topology_generation();
        let prev_pool_count = current_cmds.len();

        let notification_sys = current_notification_system().or_else(get_global_notification_sys);
        let mut remote_peers: Vec<(String, PeerRestClient)> =
            build_peer_clients_for_endpoints(&target_endpoints, notification_sys.as_ref())
                .into_iter()
                .map(|(host, _, client)| (host, client))
                .collect();

        let local_is_elected_writer = target_endpoints
            .as_ref()
            .first()
            .and_then(|pool| pool.endpoints.as_ref().first())
            .is_some_and(|ep| ep.is_local);

        let mut target_gen = pending.target_generation.max(prev_gen);
        let make_commit_payload = |commit_gen| {
            serde_json::to_string(&PeerCommitRequest::resume(&maintenance_state, &pending, commit_gen, &expected_topologies))
                .map_err(|err| PoolReloadError::Internal(format!("failed to serialize peer commit payload: {err}")))
        };

        let mut peer_results = Vec::with_capacity(remote_peers.len() + 1);
        let unacked_set: HashSet<String> = pending.unacknowledged_peers.iter().cloned().collect();

        // Sequence elected writer FIRST if coordinator is not elected writer and elected writer is unacked.
        if !local_is_elected_writer
            && let Some(elected_host) = target_endpoints
                .as_ref()
                .first()
                .and_then(|pool| pool.endpoints.as_ref().first())
                .map(|ep| ep.host_port())
            && (unacked_set.is_empty() || unacked_set.contains(&elected_host))
            && let Some(pos) = remote_peers.iter().position(|(host, _)| host == &elected_host)
        {
            let (host, client) = remote_peers.remove(pos);
            let payload = make_commit_payload(target_gen)?;
            let writer_result = send_peer_commit(host, client, payload, ELECTED_WRITER_COMMIT_TIMEOUT).await;
            if let Some(writer_gen) = writer_result.generation {
                target_gen = target_gen.max(writer_gen);
            }
            peer_results.push(writer_result);
        }

        let joining_peers =
            if pending.mode == TopologyReloadMode::Expand && local_is_elected_writer && current_cmds != target_cmds {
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

        let (local_gen, joining_peer_results) = if current_cmds != target_cmds {
            let payload = make_commit_payload(target_gen)?;
            let (_, new_gen, _, _, j_res) = apply_local_topology_cutover_with_barrier(
                runtime,
                initial_store,
                target_endpoints.clone(),
                target_setup_type,
                pending.mode,
                pending.target_volumes.clone(),
                joining_peers,
                Some(payload),
                Some(target_gen),
            )
            .await?;
            (new_gen, j_res)
        } else {
            (initial_store.sync_topology_generation_at_least(target_gen), Vec::new())
        };
        target_gen = target_gen.max(local_gen);

        peer_results.insert(
            0,
            PeerReloadResult {
                endpoint: runtime.server_address.clone(),
                is_local: true,
                success: true,
                generation: Some(target_gen),
                config_persisted_verified: true,
                error: None,
            },
        );
        peer_results.extend(joining_peer_results);

        let remaining_peers: Vec<(String, PeerRestClient)> = remote_peers
            .into_iter()
            .filter(|(host, _)| unacked_set.is_empty() || unacked_set.contains(host))
            .collect();

        if !remaining_peers.is_empty() {
            let commit_payload = make_commit_payload(target_gen)?;
            let futs = remaining_peers.into_iter().enumerate().map(|(idx, (host, client))| {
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
            pending.persist_config,
            expected_topologies,
            active_pools,
            prev_gen,
            target_gen,
            prev_pool_count,
            target_cmds.len(),
            peer_results,
            None,
            completed_at,
            operation,
            actor,
        )
        .await
    })
}

#[allow(clippy::too_many_arguments)]
fn finalize_commit_convergence<'a>(
    runtime: &'a Arc<PoolReloadRuntime>,
    new_store: &'a Arc<ECStore>,
    target_endpoints: &'a EndpointServerPools,
    prior_state: PoolMaintenanceState,
    was_maintenance_active: bool,
    reload_mode: TopologyReloadMode,
    transition_kind: TopologyTransitionKind,
    candidate_volumes: Vec<String>,
    persist_config: bool,
    expected_topologies: Vec<PeerPoolTopologyFingerprint>,
    active_pools: Vec<PoolGeometrySummary>,
    prev_gen: u64,
    new_gen: u64,
    prev_pool_count: usize,
    new_pool_count: usize,
    peer_results: Vec<PeerReloadResult>,
    preflight: Option<PoolPreflightReport>,
    completed_at: String,
    operation: Option<WindowRequest>,
    actor: &'a str,
) -> BoxFuture<'a, Result<PoolHotReloadResponse, PoolReloadError>> {
    Box::pin(async move {
        let mut unacknowledged_peers = Vec::new();
        let mut failed_summaries = Vec::new();
        let mut all_configs_verified = true;
        for r in &peer_results {
            if !r.config_persisted_verified {
                all_configs_verified = false;
            }
            if !r.is_local {
                let gen_mismatch = r.generation.is_some_and(|g| g < new_gen);
                if !r.success || gen_mismatch || !r.config_persisted_verified {
                    unacknowledged_peers.push(r.endpoint.clone());
                    let detail = if !r.success {
                        r.error.as_deref().unwrap_or("failed").to_string()
                    } else if !r.config_persisted_verified {
                        "startup configuration persistence was not verified on peer".to_string()
                    } else {
                        format!("peer generation {:?} lags target generation {new_gen}", r.generation)
                    };
                    failed_summaries.push(format!("{}: {detail}", r.endpoint));
                }
            }
        }

        let next_epoch = prior_state.epoch.max(runtime.maintenance.read().epoch).saturating_add(1);

        if !unacknowledged_peers.is_empty() || !all_configs_verified {
            let pending_record = PendingReloadCommit {
                target_generation: new_gen,
                target_volumes: candidate_volumes.clone(),
                mode: reload_mode,
                unacknowledged_peers: unacknowledged_peers.clone(),
                started_at: prior_state
                    .pending_commit
                    .as_ref()
                    .map_or_else(|| completed_at.clone(), |p| p.started_at.clone()),
                persist_config,
                expected_topologies,
            };
            let err_summary = failed_summaries.join("; ");
            let degraded_state = PoolMaintenanceState {
                epoch: next_epoch,
                window_id: prior_state.window_id,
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
            let persist_err = windows::save_reload(new_store, &degraded_state, None, operation.map(operations::Event::Advance))
                .await
                .err();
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
                config_persisted_verified: false,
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

        // All nodes converged and verified persisted startup configuration; drop rollback buffer
        // and clear conflicting-generation write fence across every participating node.
        *runtime.staged_config_rollback.lock() = None;

        let inactive_state = PoolMaintenanceState {
            epoch: next_epoch,
            window_id: None,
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
        // clearing local maintenance state, releasing the sidecar lock, or lowering the write fence.
        windows::save_reload(new_store, &inactive_state, None, operation.map(operations::Event::Advance)).await?;
        *runtime.maintenance.write() = inactive_state.clone();
        *runtime.config_file_lock.lock() = None;
        set_write_fence(runtime, CUTOVER_FENCE, false);
        let _ = sync_maintenance_to_peers(target_endpoints, &inactive_state).await;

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
            config_persisted_verified: true,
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
    })
}

fn execute_hot_reload_orchestrated<'a>(
    runtime: &'a Arc<PoolReloadRuntime>,
    mode_override: Option<TopologyReloadMode>,
    volumes: Option<Vec<String>>,
    volumes_spec: Option<String>,
    config_file_path: Option<String>,
    require_maintenance: bool,
    actor: &'a str,
) -> BoxFuture<'a, Result<PoolHotReloadResponse, PoolReloadError>> {
    let request = PoolReloadRequest {
        mode: mode_override,
        volumes,
        volumes_spec,
        config_file_path,
        require_maintenance: Some(require_maintenance),
    };
    Box::pin(operations::orchestrate(runtime.clone(), request, actor.to_owned(), None))
}

fn execute_locked_reload<'a>(
    runtime: &'a Arc<PoolReloadRuntime>,
    request: PoolReloadRequest,
    actor: &'a str,
    attempt: &'a operations::Attempt,
) -> BoxFuture<'a, Result<PoolHotReloadResponse, PoolReloadError>> {
    Box::pin(async move {
        let PoolReloadRequest {
            mode: mode_override,
            volumes,
            volumes_spec,
            config_file_path,
            require_maintenance,
        } = request;
        let require_maintenance = require_maintenance.unwrap_or(true);
        let approval = attempt.approval.as_ref();
        let operation = approval.map(|proof| proof.request);

        let _ = validate_caller_config_file_path(runtime, config_file_path.as_deref())?;
        let _orchestration_guard = OrchestrationGuard::try_acquire(runtime)?;

        let store = resolve_store(runtime)?;
        reconcile_maintenance_state_from_store_checked(runtime, &store).await?;
        let mut maintenance_state = runtime.maintenance.read().clone();

        attempt.verify(&store, &maintenance_state).await?;
        if let Some(approval) = approval {
            // Older active records use the physical revision as their identity.
            // Preserve it when publishing this window's first cutover intent.
            maintenance_state.window_id.get_or_insert(approval.revision);
        }

        // If a prior commit partially succeeded and recorded `pending_commit`, resume
        // convergence idempotently instead of failing mode checks or treating the
        // coordinator's already-switched topology as a `Noop` (`@overtrue` #1).
        if let Some(mut pending) = maintenance_state.pending_commit.clone() {
            if approval.is_some() {
                // Admission precedes fence propagation. A crash between those
                // writes leaves a valid receipt but no proof that every live
                // writer has stopped accepting conflicting generations.
                set_write_fence(runtime, CUTOVER_FENCE, true);
                let current = resolve_active_endpoints(&store);
                let replies = sync_maintenance_to_peers(&current, &maintenance_state).await;
                if !operations::all_writers_fenced(&current, &replies) {
                    return Err(PoolReloadError::Internal("pending cutover fence not confirmed".into()));
                }
                attempt.check_lock()?;
                // All files were already verified before admission. Never
                // overwrite a subsequently replaced file during recovery.
                pending.persist_config = false;
            }
            return resume_pending_reload_commit(runtime, &store, maintenance_state, pending, operation, actor).await;
        }

        // Idempotent retry on lost HTTP response: if a prior hot-reload already
        // committed and exited maintenance, and the caller retries the EXACT same
        // target volumes (via either `/pools/maintenance/exit` or `/pools/reload`),
        // verify persisted config matches and return converged OK instead of
        // failing or double-appending.
        if !maintenance_state.active
            && maintenance_state.last_reload_generation.is_some()
            && (volumes.is_some() || volumes_spec.as_deref().is_some_and(|s| !s.trim().is_empty()))
            && let Ok(cand) = resolve_candidate_config(
                runtime,
                volumes.as_deref(),
                volumes_spec.as_deref(),
                locked_set_drive_count_for_store(&store),
            )
            .await
        {
            let current_endpoints = resolve_active_endpoints(&store);
            let current_cmds: Vec<String> = current_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
            if cand.volumes == current_cmds {
                let expected_topologies = build_pool_topology_fingerprints(&current_endpoints, None, None).unwrap_or_default();
                if prepare_and_verify_local_config_file(runtime, &cand.volumes, false, &expected_topologies)
                    .await
                    .is_ok()
                {
                    let current_gen = store.topology_generation();
                    let pool_meta = store.pool_meta.read().await.clone();
                    let active_pools = summarize_endpoint_pools(&current_endpoints, Some(&pool_meta));
                    return Ok(PoolHotReloadResponse {
                        reloaded: false,
                        aborted: false,
                        maintenance_exited: true,
                        zero_downtime: true,
                        config_persisted_verified: true,
                        process_pid: std::process::id(),
                        previous_generation: current_gen,
                        new_generation: current_gen,
                        previous_pool_count: active_pools.len(),
                        new_pool_count: active_pools.len(),
                        transition_kind: TopologyTransitionKind::Noop,
                        active_volumes: current_cmds,
                        active_pools,
                        peer_results: vec![PeerReloadResult {
                            endpoint: runtime.server_address.clone(),
                            is_local: true,
                            success: true,
                            generation: Some(current_gen),
                            config_persisted_verified: true,
                            error: None,
                        }],
                        preflight: None,
                        message: "Target topology is already committed and verified on disk (idempotent retry converged)."
                            .to_string(),
                        completed_at: now_rfc3339(),
                    });
                }
            }
        }

        // Coordinator crash recovery with staged config: if maintenance is still active
        // and this coordinator already booted into the staged target topology (different
        // from `locked_volumes`), drive any lagging peers to converge to the same unique
        // target topology via `resume_pending_reload_commit` instead of failing as a local Noop.
        if approval.is_none()
            && maintenance_state.active
            && !maintenance_state.locked_volumes.is_empty()
            && let Ok(cand) = resolve_candidate_config(
                runtime,
                volumes.as_deref(),
                volumes_spec.as_deref(),
                locked_set_drive_count_for_store(&store),
            )
            .await
        {
            let current_endpoints = resolve_active_endpoints(&store);
            let current_cmds: Vec<String> = current_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
            if cand.volumes == current_cmds && cand.volumes != maintenance_state.locked_volumes {
                let inferred_mode = mode_override.or(maintenance_state.mode).unwrap_or(
                    if cand.volumes.len() < maintenance_state.locked_volumes.len() {
                        TopologyReloadMode::Decommission
                    } else {
                        TopologyReloadMode::Expand
                    },
                );
                let expected_topologies = build_pool_topology_fingerprints(&current_endpoints, None, None).unwrap_or_default();
                let synthetic_pending = PendingReloadCommit {
                    target_generation: store.topology_generation().max(1),
                    target_volumes: cand.volumes.clone(),
                    mode: inferred_mode,
                    unacknowledged_peers: Vec::new(),
                    started_at: now_rfc3339(),
                    persist_config: !cand.source.starts_with("config_file"),
                    expected_topologies,
                };
                return resume_pending_reload_commit(runtime, &store, maintenance_state, synthetic_pending, None, actor).await;
            }
        }

        if require_maintenance && !maintenance_state.active {
            return Err(PoolReloadError::PreconditionFailed(
                "cluster is not in pool maintenance mode; enter maintenance mode and run preflight before hot-reloading"
                    .to_string(),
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
            approval.map(|proof| proof.fingerprint),
        )
        .await?;
        attempt.check_lock()?;

        if !preflight.ready || (require_maintenance && !preflight.ready_for_hot_reload) {
            return Err(PoolReloadError::PreconditionFailed(format!(
                "hot-reload aborted because preflight checks failed: {}",
                preflight.errors.join("; ")
            )));
        }

        let transition_kind = preflight.config_check.transition_kind;
        let candidate_volumes = preflight.config_check.candidate_volumes.clone();
        let used_config_file = preflight.config_check.source.starts_with("config_file");
        let persist_config = !used_config_file;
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
                next_state.window_id = None;
                next_state.config_locked = false;
                next_state.mode = None;
                next_state.pending_commit = None;
                next_state.baseline_config_sha256 = None;
                next_state.baseline_file_meta = None;
                next_state.locked_volumes.clear();
                next_state.locked_pools.clear();
                next_state.last_error = None;

                windows::save_reload(
                    &store,
                    &next_state,
                    Some(maintenance_state.epoch),
                    approval.map(|proof| proof.admit(&current_endpoints)),
                )
                .await?;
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
                config_persisted_verified: true,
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

        let locked_sdc = locked_set_drive_count_for_store(&store);
        let (target_endpoints, target_setup_type) = EndpointServerPools::from_volumes_with_set_drive_count(
            &runtime.server_address,
            candidate_volumes.clone(),
            locked_sdc,
        )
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

        let staged_local_identities: Vec<String> = target_endpoints
            .as_ref()
            .iter()
            .flat_map(|pool| pool.endpoints.as_ref().iter())
            .filter(|ep| ep.is_local)
            .map(|ep| ep.host_port())
            .filter(|hp| !hp.is_empty())
            .collect();
        let _staged_local_identities_guard = current_ctx().register_staged_local_identities(staged_local_identities);

        let expected_topologies = build_pool_topology_fingerprints(&target_endpoints, None, None)
            .map_err(|err| PoolReloadError::PreconditionFailed(format!("target topology fingerprint failed: {err}")))?;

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

        // PHASE 1: Atomically persist (for direct submit) and re-read-verify the real
        // startup config file on EVERY participating node BEFORE touching `pool.bin`
        // or switching live traffic. Abort and roll back config files on any failure.
        let verified_sha =
            prepare_and_verify_local_config_file(runtime, &candidate_volumes, persist_config, &expected_topologies)
                .await
                .map_err(|err| {
                    PoolReloadError::PreconditionFailed(format!(
                        "local startup configuration persistence/verification failed before cutover: {err}"
                    ))
                })?;

        let check_staged = approval.is_some() && used_config_file;
        if check_staged && (verified_sha.is_none() || verified_sha != preflight.config_check.config_sha256) {
            return Err(PoolReloadError::Conflict("staged pool configuration changed".into()));
        }

        if !remote_peers.is_empty() {
            let prepare_payload = serde_json::to_string(&PeerPrepareConfigRequest {
                mode: reload_mode,
                volumes: candidate_volumes.clone(),
                persist_config,
                expected_topologies: expected_topologies.clone(),
            })
            .map_err(|err| PoolReloadError::Internal(format!("failed to serialize prepare_config payload: {err}")))?;

            let prepare_futs = remote_peers.clone().into_iter().map(|(host, client)| {
                let payload = prepare_payload.clone();
                async move { send_peer_prepare_config(host, client, payload).await }
            });
            type PeerPrepareResult = Result<(String, Option<String>), (String, String)>;
            let prepare_results: Vec<PeerPrepareResult> = stream::iter(prepare_futs)
                .buffer_unordered(PEER_FANOUT_CONCURRENCY)
                .collect()
                .await;

            let mut prepared_hosts = HashSet::new();
            let mut prepare_errors = Vec::new();
            for res in prepare_results {
                match res {
                    Ok((host, digest)) => {
                        if check_staged
                            && !(digest.is_some()
                                && preflight
                                    .nodes
                                    .iter()
                                    .any(|node| !node.is_local && node.endpoint == host && node.config_sha256 == digest))
                        {
                            prepare_errors.push(format!("{host}: staged pool configuration changed"));
                        }
                        prepared_hosts.insert(host);
                    }
                    Err((host, err)) => {
                        prepare_errors.push(format!("{host}: {err}"));
                    }
                }
            }
            if !prepare_errors.is_empty() {
                rollback_local_config_file(runtime).await;
                let rollback_targets: Vec<(String, PeerRestClient)> = remote_peers
                    .iter()
                    .filter(|(host, _)| prepared_hosts.contains(host))
                    .cloned()
                    .collect();
                rollback_peers_config_files(rollback_targets).await;
                return Err(PoolReloadError::PreconditionFailed(format!(
                    "hot-reload aborted before commit because startup configuration persistence/verification failed on peer(s): {}",
                    prepare_errors.join("; ")
                )));
            }
        }

        let planned_target_gen = current_gen.saturating_add(1);
        let commit_epoch = maintenance_state
            .epoch
            .max(runtime.maintenance.read().epoch)
            .saturating_add(1);

        // PHASE 1.5: Persist durable `pending_commit` intent AND arm the conflicting-generation
        // S3 write fence across ALL existing peers BEFORE elected-writer `pool.bin` mutation or
        // joining-peer wakeup so:
        //  1) a coordinator crash at ANY point during Phase 2 converges idempotently on retry;
        //  2) conflicting topology generations (Gen N vs Gen N+1) can never concurrently accept writes.
        let intent_record = PendingReloadCommit {
            target_generation: planned_target_gen,
            target_volumes: candidate_volumes.clone(),
            mode: reload_mode,
            unacknowledged_peers: remote_peers.iter().map(|(h, _)| h.clone()).collect(),
            started_at: now_rfc3339(),
            persist_config,
            expected_topologies: expected_topologies.clone(),
        };
        let mut intent_state = maintenance_state.clone();
        intent_state.active = true;
        intent_state.mode = Some(reload_mode);
        intent_state.epoch = commit_epoch;
        intent_state.locked_topology_generation = planned_target_gen;
        intent_state.pending_commit = Some(intent_record);
        *runtime.maintenance.write() = intent_state.clone();
        set_write_fence(runtime, CUTOVER_FENCE, true);
        let admission = async {
            attempt.check_lock()?;
            windows::save_reload(
                &store,
                &intent_state,
                Some(maintenance_state.epoch),
                approval.map(|proof| proof.admit(&target_endpoints)),
            )
            .await
        }
        .await;
        if let Err(err) = admission {
            set_write_fence(runtime, CUTOVER_FENCE, false);
            rollback_local_config_file(runtime).await;
            rollback_peers_config_files(remote_peers).await;
            *runtime.maintenance.write() = maintenance_state;
            return Err(err);
        }
        let sync_results = sync_maintenance_to_peers(&current_endpoints, &intent_state).await;
        let all_fenced = approval.is_none() || operations::all_writers_fenced(&current_endpoints, &sync_results);
        let failed_fence_peers: Vec<String> = sync_results
            .into_iter()
            .filter_map(|(host, res)| res.err().map(|e| format!("{host}: {e}")))
            .collect();
        if !all_fenced || !failed_fence_peers.is_empty() {
            let mut rollback_state = maintenance_state.clone();
            rollback_state.epoch = commit_epoch.saturating_add(1);
            rollback_state.pending_commit = None;
            let rollback =
                windows::save_reload(&store, &rollback_state, Some(commit_epoch), operation.map(operations::Event::Advance))
                    .await;
            if operation.is_some() {
                // Keep the durable plan and its fence if abort could not be
                // recorded. Never advertise a conflicting release.
                rollback?;
            }
            *runtime.maintenance.write() = rollback_state.clone();
            set_write_fence(runtime, CUTOVER_FENCE, false);
            let _ = sync_maintenance_to_peers(&current_endpoints, &rollback_state).await;
            rollback_local_config_file(runtime).await;
            rollback_peers_config_files(remote_peers).await;
            return Err(PoolReloadError::PreconditionFailed(format!(
                "hot-reload aborted before commit because write-fence synchronization failed on existing peer(s): {}",
                failed_fence_peers.join("; ")
            )));
        }

        attempt.check_lock()?;
        let make_commit_payload = |target_gen: u64| {
            serde_json::to_string(&PeerCommitRequest {
                mode: reload_mode,
                volumes: candidate_volumes.clone(),
                expected_target_generation: Some(target_gen),
                commit_epoch,
                persist_config,
                expected_topologies: expected_topologies.clone(),
            })
            .map_err(|err| PoolReloadError::Internal(format!("failed to serialize peer commit payload: {err}")))
        };

        let mut commit_payload = make_commit_payload(planned_target_gen)?;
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
                commit_payload = make_commit_payload(effective_expected_gen)?;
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

        let (prev_gen, new_gen, prev_pool_count, new_pool_count, joining_peer_results) =
            apply_local_topology_cutover_with_barrier(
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
            commit_payload = make_commit_payload(new_gen)?;
        }

        peer_results.insert(
            0,
            PeerReloadResult {
                endpoint: runtime.server_address.clone(),
                is_local: true,
                success: true,
                generation: Some(new_gen),
                config_persisted_verified: true,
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
            persist_config,
            expected_topologies,
            active_pools,
            prev_gen,
            new_gen,
            prev_pool_count,
            new_pool_count,
            peer_results,
            Some(preflight),
            completed_at,
            operation,
            actor,
        )
        .await
    })
}

/// Phase 4a: Exit Maintenance Mode — either applying the validated new pool
/// topology via zero-downtime hot-reload (`apply = true`) or aborting cleanly
/// (`apply = false`) while keeping the locked in-memory topology untouched.
pub(crate) fn exit_maintenance(
    slot: Option<&Arc<ServerContextSlot>>,
    req: ExitMaintenanceRequest,
    actor: String,
) -> BoxFuture<'_, Result<PoolHotReloadResponse, PoolReloadError>> {
    Box::pin(async move {
        let runtime = resolve_runtime(slot)?;
        let _ = validate_caller_config_file_path(&runtime, req.config_file_path.as_deref())?;

        if !req.apply {
            return abort_window(slot, actor, req.force.unwrap_or(false), None)
                .await
                .map(|(response, _)| response);
        }

        let fallback_mode = req.mode.or_else(|| runtime.maintenance.read().mode);
        execute_hot_reload_orchestrated(
            &runtime,
            fallback_mode,
            req.volumes,
            req.volumes_spec,
            req.config_file_path,
            true,
            &actor,
        )
        .await
    })
}

pub(crate) fn abort_window(
    slot: Option<&Arc<ServerContextSlot>>,
    actor: String,
    force: bool,
    condition: Option<WindowCondition>,
) -> BoxFuture<'_, Result<(PoolHotReloadResponse, Option<WindowResult>), PoolReloadError>> {
    Box::pin(async move {
        let runtime = resolve_runtime(slot)?;
        let _gate = runtime.reload_gate.lock().await;
        let store = resolve_store(&runtime)?;
        reconcile_maintenance_state_from_store_checked(&runtime, &store).await?;
        let state = runtime.maintenance.read().clone();

        if !state.active {
            return Err(PoolReloadError::Conflict("cluster is not currently in pool maintenance mode".to_string()));
        }

        if state.pending_commit.is_some() && !force {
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
            window_id: None,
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
        let saved = windows::save(&store, &next_state, Some(state.epoch), condition).await?;
        {
            let mut local = runtime.maintenance.write();
            *local = next_state.clone();
            set_write_fence(&runtime, STARTUP_FENCE, false);
        }
        *runtime.config_file_lock.lock() = None;
        set_write_fence(&runtime, CUTOVER_FENCE, false);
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

        Ok((
            PoolHotReloadResponse {
                reloaded: false,
                aborted: true,
                maintenance_exited: true,
                zero_downtime: true,
                config_persisted_verified: true,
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
            },
            saved,
        ))
    })
}

/// Phase 4b: Explicit hot-reload endpoint (`POST /rustfs/admin/v3/pools/reload`).
pub(crate) fn hot_reload_pools(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolReloadRequest,
    actor: String,
) -> BoxFuture<'_, Result<PoolHotReloadResponse, PoolReloadError>> {
    Box::pin(async move {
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
    })
}

/// Linux `SIGHUP` (`systemctl reload rustfs`) entry point: validates the staged
/// configuration file and performs zero-downtime live hot-reload if valid.
pub(crate) fn handle_sighup_hot_reload() -> BoxFuture<'static, ()> {
    Box::pin(async move {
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
    })
}

/// Authenticated peer RPC dispatcher for `POOL_RELOAD_SIGNAL_SUBSYSTEM`.
pub(crate) fn handle_peer_pool_reload_signal<'a>(
    server_ctx: Option<&'a Arc<ServerContextSlot>>,
    op: &'a str,
    payload: &'a str,
    _dry_run: bool,
) -> BoxFuture<'a, Response<SignalServiceResponse>> {
    Box::pin(async move {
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
                let probe_req = if payload.trim().is_empty() {
                    PeerProbeRequest::default()
                } else {
                    match serde_json::from_str::<PeerProbeRequest>(payload) {
                        Ok(req) => req,
                        Err(err) => return err_resp(format!("invalid probe payload: {err}")),
                    }
                };
                // Security invariant (`R-P0-2`): ALWAYS read this peer's own configured
                // `RUSTFS_CONFIG_FILE`, ignoring any peer-supplied `config_file_path`.
                let mut resp = local_probe_response(&runtime).await;
                // Bidirectional startup drift detection: if this node is still in cold
                // startup (store not yet initialized and maintenance inactive), check
                // any sender topology/EC/width attached to an incoming startup probe so
                // a drifted peer that exits quickly cannot go unobserved.
                if resolve_store(&runtime).is_err()
                    && !resp.maintenance_active
                    && runtime.staged_rolling_expansion.read().is_none()
                    && (probe_req.sender_effective_standard_parity.is_some()
                        || probe_req.sender_effective_rrs_parity.is_some()
                        || probe_req.sender_erasure_set_drive_count.is_some()
                        || !probe_req.sender_active_pool_topologies.is_empty())
                {
                    let sender_label = probe_req.sender_host.as_deref().unwrap_or("peer");
                    let sender_is_rolling_prefix = runtime.rolling_expansion_observed.load(Ordering::Acquire)
                        && !probe_req.sender_active_pool_topologies.is_empty()
                        && probe_req.sender_active_pool_topologies.len() < resp.active_pool_topologies.len()
                        && resp
                            .active_pool_topologies
                            .starts_with(&probe_req.sender_active_pool_topologies);
                    let drift = compare_startup_peer_topology(
                        sender_label,
                        &resp.active_pool_topologies,
                        resp.effective_standard_parity,
                        resp.effective_rrs_parity,
                        resp.active_pool_topologies.first().map(|p| p.drives_per_set),
                        resp.erasure_set_drive_count,
                        &probe_req.sender_active_pool_topologies,
                        probe_req.sender_effective_standard_parity,
                        probe_req.sender_effective_rrs_parity,
                        probe_req.sender_erasure_set_drive_count,
                        false,
                        sender_is_rolling_prefix,
                    );
                    if !drift.is_empty() {
                        let msg = drift.join("; ");
                        let mut guard = runtime.startup_peer_drift_error.write();
                        if guard.is_none() {
                            *guard = Some(msg);
                        }
                        resp.startup_drift_detected = guard.clone();
                    }
                }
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
                let active = req.state.active;
                let applied = {
                    let mut local = runtime.maintenance.write();
                    let pending = req.state.pending_commit.is_some();
                    let current = req.state.epoch >= local.epoch;
                    if pending && (!current || test_fault_enabled("fail_pending_fence")) {
                        return err_resp("pending cutover fence not installed".into());
                    }
                    if current {
                        *local = req.state;
                        publish_cutover_fence(&runtime, pending);
                    }
                    current
                };
                if applied {
                    let rt_clone = runtime.clone();
                    let _ = tokio::task::spawn_blocking(move || sync_local_sidecar_lock(&rt_clone, active)).await;
                    if !active {
                        trigger_fleet_capability_probe_refresh();
                    }
                }
                ok_resp(None)
            }
            PEER_OP_PREPARE_CONFIG => {
                let req: PeerPrepareConfigRequest = match serde_json::from_str(payload) {
                    Ok(req) => req,
                    Err(err) => return err_resp(format!("invalid prepare_config payload: {err}")),
                };
                if let Err(cap_err) = estimate_volume_expansion_count(&req.volumes) {
                    return err_resp(cap_err);
                }
                match prepare_and_verify_local_config_file(&runtime, &req.volumes, req.persist_config, &req.expected_topologies)
                    .await
                {
                    Ok(sha) => {
                        let json = serde_json::to_string(&PeerPrepareConfigResponse {
                            verified: true,
                            config_sha256: sha,
                        })
                        .ok();
                        ok_resp(json)
                    }
                    Err(err) => err_resp(err),
                }
            }
            PEER_OP_ROLLBACK_CONFIG => {
                rollback_local_config_file(&runtime).await;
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

                // Guarantee startup config file persistence & verification on this peer
                // even during retry/resume of a peer that was temporarily unreachable during Phase 1.
                if let Err(err) =
                    prepare_and_verify_local_config_file(&runtime, &req.volumes, req.persist_config, &req.expected_topologies)
                        .await
                {
                    return err_resp(format!("peer startup configuration persistence/verification failed: {err}"));
                }

                // Keep conflicting-generation write fence armed on this peer (including newly
                // joining peers) until the coordinator confirms ALL peers converged and broadcasts
                // `PEER_OP_SYNC_MAINTENANCE` with `pending_commit: None`.
                if req.commit_epoch > 0 {
                    arm_peer_commit_fence(&runtime, req.commit_epoch);
                }

                let existing_store = runtime.server_ctx.installed_object_store();
                let commit_sdc = locked_set_drive_count_for_commit(existing_store.as_deref(), &req.expected_topologies);
                let (target_endpoints, target_setup_type) = match EndpointServerPools::from_volumes_with_set_drive_count(
                    &runtime.server_address,
                    req.volumes.clone(),
                    commit_sdc,
                )
                .await
                {
                    Ok(parsed) => parsed,
                    Err(err) => return err_resp(format!("peer endpoint parse failed: {err}")),
                };
                let target_cmds: Vec<String> = target_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();

                // Newly added pool nodes start in `pool_join_standby` with the expanded
                // target volumes already configured. Wake them immediately and wait until
                // object store, AppContext, AND distributed NotificationSys are installed.
                let store = match existing_store {
                    Some(s) => s,
                    None => {
                        let configured = runtime.active_volumes.read().clone();
                        let configured_matches = EndpointServerPools::from_volumes_with_set_drive_count(
                            &runtime.server_address,
                            configured,
                            commit_sdc,
                        )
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
                    *runtime.staged_config_rollback.lock() = None;
                    {
                        let mut state = runtime.maintenance.write();
                        if req.commit_epoch == 0 {
                            *runtime.config_file_lock.lock() = None;
                            state.active = false;
                            state.window_id = None;
                            state.config_locked = false;
                            state.mode = None;
                            state.pending_commit = None;
                            set_write_fence(&runtime, CUTOVER_FENCE, false);
                        }
                        state.last_reload_at = Some(now_rfc3339());
                        state.last_reload_generation = Some(converged_gen);
                        state.last_error = None;
                    }
                    let json = serde_json::to_string(&PeerCommitResponse {
                        generation: converged_gen,
                        pool_count: target_cmds.len(),
                        config_persisted_verified: true,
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
                        *runtime.staged_config_rollback.lock() = None;
                        {
                            let mut state = runtime.maintenance.write();
                            if req.commit_epoch == 0 {
                                *runtime.config_file_lock.lock() = None;
                                state.active = false;
                                state.window_id = None;
                                state.config_locked = false;
                                state.mode = None;
                                state.pending_commit = None;
                                set_write_fence(&runtime, CUTOVER_FENCE, false);
                            }
                            state.last_reload_at = Some(now_rfc3339());
                            state.last_reload_generation = Some(new_gen);
                            state.last_error = None;
                        }
                        let json = serde_json::to_string(&PeerCommitResponse {
                            generation: new_gen,
                            pool_count: new_pool_count,
                            config_persisted_verified: true,
                        })
                        .ok();
                        ok_resp(json)
                    }
                    Err(err) => err_resp(err.to_string()),
                }
            }
            PEER_OP_ROLLING_WAKEUP => {
                // Wake both `pool_join_standby` joiners (new pool pods) and staged
                // rolling-prefix existing-pool pods without accepting any untrusted
                // topology payload from the caller.
                if let Some(target) = runtime.server_ctx.bootstrap_target() {
                    target.notify_pool_join_wakeup();
                }
                runtime.rolling_activate_notify.notify_one();
                ok_resp(None)
            }
            other => err_resp(format!("unsupported pool reload signal operation: `{other}`")),
        }
    })
}

fn staged_peer_config_error(
    host: &str,
    staged: &[PeerPoolTopologyFingerprint],
    expected: &[PeerPoolTopologyFingerprint],
) -> String {
    // A different pool layout can itself change the computed parity.
    if staged.len() == expected.len()
        && let Some((peer, target)) = staged.iter().zip(expected).find(|(a, b)| a != b)
        && peer.pool_index == target.pool_index
        && peer.set_count == target.set_count
        && !peer.sets.is_empty()
        && peer.drives_per_set == target.drives_per_set
        && peer.sets == target.sets
    {
        for (class, actual, wanted) in [
            ("STANDARD", peer.standard_parity, target.standard_parity),
            ("RRS", peer.rrs_parity, target.rrs_parity),
        ] {
            if actual != wanted {
                return format!(
                    "peer `{host}` staged startup configuration file has {class} parity drift in pool {}: EC:{actual} != expected EC:{wanted}",
                    target.pool_index
                );
            }
        }
    }
    format!(
        "peer `{host}` staged startup configuration file does not match coordinator candidate volumes, set members, stripe width, or EC parity"
    )
}

fn is_bare_local_promotion_pool_match(peer_pool: &PeerPoolTopologyFingerprint, local_pool: &PeerPoolTopologyFingerprint) -> bool {
    if peer_pool.pool_index != 0
        || local_pool.pool_index != 0
        || peer_pool.set_count != local_pool.set_count
        || peer_pool.drives_per_set != local_pool.drives_per_set
        || peer_pool.standard_parity != local_pool.standard_parity
        || peer_pool.rrs_parity != local_pool.rrs_parity
        || peer_pool.sets.len() != local_pool.sets.len()
    {
        return false;
    }
    let mut single_host: Option<String> = None;
    for (peer_set, local_set) in peer_pool.sets.iter().zip(local_pool.sets.iter()) {
        if peer_set.len() != local_set.len() {
            return false;
        }
        for (peer_ep, local_ep) in peer_set.iter().zip(local_set.iter()) {
            if peer_ep.starts_with("http://") || peer_ep.starts_with("https://") {
                return false;
            }
            let Ok(parsed) = url::Url::parse(local_ep) else {
                return false;
            };
            let Some(host_str) = parsed.host_str() else {
                return false;
            };
            let host_key = format!("{host_str}:{}", parsed.port_or_known_default().unwrap_or(80));
            match &single_host {
                Some(existing) if existing != &host_key => return false,
                None => single_host = Some(host_key),
                _ => {}
            }
            if parsed.path() != peer_ep.as_str() {
                return false;
            }
        }
    }
    single_host.is_some()
}

#[allow(clippy::too_many_arguments)]
fn compare_startup_peer_topology(
    peer_host: &str,
    local_topologies: &[PeerPoolTopologyFingerprint],
    local_std: Option<usize>,
    local_rrs: Option<usize>,
    local_width: Option<usize>,
    local_sdc: Option<usize>,
    peer_topologies: &[PeerPoolTopologyFingerprint],
    peer_std: Option<usize>,
    peer_rrs: Option<usize>,
    peer_sdc: Option<usize>,
    peer_maintenance_active: bool,
    peer_store_ready: bool,
) -> Vec<String> {
    let mut drift_errors = Vec::new();
    if let (Some(exp_std), Some(p_std)) = (local_std, peer_std)
        && p_std != exp_std
    {
        drift_errors.push(format!(
            "peer `{peer_host}` effective STANDARD parity EC:{p_std} differs from local EC:{exp_std}"
        ));
    }
    if let (Some(exp_rrs), Some(p_rrs)) = (local_rrs, peer_rrs)
        && p_rrs != exp_rrs
    {
        drift_errors.push(format!(
            "peer `{peer_host}` effective RRS parity EC:{p_rrs} differs from local EC:{exp_rrs}"
        ));
    }
    if let (Some(exp_w), Some(p_sdc)) = (local_width, peer_sdc)
        && p_sdc > 0
        && p_sdc != exp_w
    {
        drift_errors.push(format!(
            "peer `{peer_host}` RUSTFS_ERASURE_SET_DRIVE_COUNT={p_sdc} differs from local stripe width {exp_w}"
        ));
    }
    if let (Some(l_sdc), Some(p_w)) = (local_sdc, peer_topologies.first().map(|p| p.drives_per_set))
        && l_sdc > 0
        && p_w > 0
        && l_sdc != p_w
    {
        drift_errors.push(format!(
            "local RUSTFS_ERASURE_SET_DRIVE_COUNT={l_sdc} differs from peer `{peer_host}` stripe width {p_w}"
        ));
    }
    if !peer_topologies.is_empty() && !local_topologies.is_empty() && peer_topologies != local_topologies {
        // Allow exact strict-prefix expansion (identical stripe width W, EC parity M,
        // and Pool 0..K-1 set members/order) in two safe cases:
        // 1. Live hot-reload expansion (`peer_maintenance_active == true`), including
        //    single-node bare-path Pool 0 promotion to a single-host URL pool.
        // 2. Live rolling / Kubernetes StatefulSet expansion (`peer_store_ready == true`)
        //    where an already-initialized cluster is serving a strict prefix while pods
        //    roll forward to the expanded pool list.
        // Cold-boot drift (`!peer_maintenance_active && !peer_store_ready`), shrunk/stale
        // configs (`peer_topologies.len() >= local_topologies.len()`), reordered pools,
        // and mutated set members remain hard fatal errors.
        let is_exact_strict_prefix =
            peer_topologies.len() < local_topologies.len() && local_topologies.starts_with(peer_topologies);
        let is_valid_hot_expand_prefix = peer_maintenance_active
            && peer_topologies.len() < local_topologies.len()
            && (local_topologies.starts_with(peer_topologies)
                || (peer_topologies.len() == 1 && is_bare_local_promotion_pool_match(&peer_topologies[0], &local_topologies[0])));
        let is_valid_rolling_expand_prefix = peer_store_ready && is_exact_strict_prefix;
        if !is_valid_hot_expand_prefix && !is_valid_rolling_expand_prefix {
            drift_errors.push(format!("peer `{peer_host}` pool order/set-members/width/EC differs from local topology"));
        }
    }
    drift_errors
}

fn classify_startup_topology_plan(
    endpoint_pools: &EndpointServerPools,
    local_topologies: &[PeerPoolTopologyFingerprint],
    reached_responses: &HashMap<String, PeerProbeResponse>,
    existing_maint_pool_count: Option<usize>,
) -> StartupTopologyPlan {
    if existing_maint_pool_count.is_some() || local_topologies.len() <= 1 {
        return StartupTopologyPlan::Full;
    }

    // The elected bootstrap writer (pool 0, endpoint 0) must always boot the full
    // configured topology so it can durably commit the expanded `pool.bin`.
    let local_is_elected_writer = endpoint_pools
        .as_ref()
        .first()
        .and_then(|pool| pool.endpoints.as_ref().first())
        .is_some_and(|ep| ep.is_local);
    if local_is_elected_writer {
        return StartupTopologyPlan::Full;
    }

    // If any live peer is already serving the full expanded topology, `pool.bin` has
    // already been committed and this node should boot the full topology directly.
    let any_peer_serving_full = reached_responses
        .values()
        .any(|resp| resp.store_ready && !resp.maintenance_active && resp.active_pool_topologies == local_topologies);
    if any_peer_serving_full {
        return StartupTopologyPlan::Full;
    }

    let running_prefix_pool_count = reached_responses
        .values()
        .filter(|resp| {
            resp.store_ready
                && !resp.maintenance_active
                && !resp.active_pool_topologies.is_empty()
                && resp.active_pool_topologies.len() < local_topologies.len()
                && local_topologies.starts_with(&resp.active_pool_topologies)
        })
        .map(|resp| resp.active_pool_topologies.len())
        .max();

    let Some(prefix_pool_count) = running_prefix_pool_count else {
        return StartupTopologyPlan::Full;
    };

    // Only existing-pool nodes (not strictly new-pool joiners) stage on the active prefix;
    // strictly new-pool nodes boot Full so they format their new pool and park in `pool_join_standby`.
    let local_is_in_existing_prefix = endpoint_pools
        .as_ref()
        .iter()
        .take(prefix_pool_count)
        .any(|pool| pool.endpoints.as_ref().iter().any(|ep| ep.is_local));
    if local_is_in_existing_prefix {
        StartupTopologyPlan::StagedRollingPrefix { prefix_pool_count }
    } else {
        StartupTopologyPlan::Full
    }
}

/// Clear any transient pre-store `startup_peer_drift_error` once `ECStore` has
/// initialized so a ready node never echoes stale startup drift on future probes.
pub(crate) fn clear_startup_peer_drift_error(slot: &Arc<ServerContextSlot>) {
    if let Ok(runtime) = resolve_runtime(Some(slot)) {
        *runtime.startup_peer_drift_error.write() = None;
    }
}

/// Update `active_volumes` to reflect the staged rolling-expansion prefix while
/// preserving the full target topology inside `staged_rolling_expansion`.
pub(crate) fn stage_rolling_expansion_prefix_volumes(slot: &Arc<ServerContextSlot>, prefix_volumes: Vec<String>) {
    if let Ok(runtime) = resolve_runtime(Some(slot)) {
        *runtime.active_volumes.write() = prefix_volumes;
    }
}

/// Spawn a cancel-safe watcher on a non-elected existing-pool node that booted in
/// `StartupTopologyPlan::StagedRollingPrefix` mode. Once the elected writer rolls
/// forward and commits the expanded `pool.bin` (observed via any live peer serving
/// the exact target topology), this node atomically hot-reloads in place from the
/// active prefix to the full configured topology with zero downtime.
pub(crate) fn spawn_staged_rolling_expansion_watcher(slot: &Arc<ServerContextSlot>) {
    let Ok(runtime) = resolve_runtime(Some(slot)) else {
        return;
    };
    if runtime.staged_rolling_expansion.read().is_none() {
        return;
    }
    let shutdown_token = runtime.shutdown_token.clone();
    tokio::spawn(async move {
        const WATCH_POLL_INTERVAL: Duration = Duration::from_secs(2);
        const WATCH_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

        info!(
            component = LOG_COMPONENT_POOL_RELOAD,
            subsystem = LOG_SUBSYSTEM_MAINTENANCE,
            "Started staged rolling pool expansion watcher; awaiting elected writer commit"
        );

        loop {
            if shutdown_token.is_cancelled() {
                break;
            }
            if !runtime.maintenance.read().active {
                let staged = runtime.staged_rolling_expansion.read().clone();
                let Some(staged) = staged else {
                    break;
                };
                if let Ok(store) = resolve_store(&runtime) {
                    if store.pools.len() >= staged.target_endpoints.as_ref().len() {
                        *runtime.staged_rolling_expansion.write() = None;
                        break;
                    }
                    let notification_sys = current_notification_system().or_else(get_global_notification_sys);
                    let peers = build_peer_clients_for_endpoints(&staged.target_endpoints, notification_sys.as_ref());
                    let futs = peers.into_iter().map(|(host, _grid_host, client)| async move {
                        let res = send_pool_reload_signal(&client, PEER_OP_PROBE, "{}", true, WATCH_PROBE_TIMEOUT).await;
                        (host, res)
                    });
                    let results: Vec<_> = stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
                    let target_committed_peer = results.into_iter().find_map(|(host, res)| {
                        let Ok(Ok(Some(raw))) = res else {
                            return None;
                        };
                        let Ok(resp) = serde_json::from_str::<PeerProbeResponse>(&raw) else {
                            return None;
                        };
                        (resp.store_ready && !resp.maintenance_active && resp.active_pool_topologies == staged.target_topologies)
                            .then_some(host)
                    });

                    if let Some(peer_host) = target_committed_peer {
                        info!(
                            component = LOG_COMPONENT_POOL_RELOAD,
                            subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                            committed_peer = %peer_host,
                            current_pools = store.pools.len(),
                            target_pools = staged.target_endpoints.as_ref().len(),
                            "Observed committed expanded topology on peer; activating staged rolling expansion"
                        );
                        match apply_local_topology_cutover_with_barrier(
                            &runtime,
                            &store,
                            staged.target_endpoints.clone(),
                            staged.target_setup_type.clone(),
                            TopologyReloadMode::Expand,
                            staged.target_volumes.clone(),
                            Vec::new(),
                            None,
                            None,
                        )
                        .await
                        {
                            Ok((_, new_gen, prev_pools, new_pools, _)) => {
                                *runtime.bootstrap_endpoints.write() = Some(staged.target_endpoints.clone());
                                *runtime.staged_rolling_expansion.write() = None;
                                info!(
                                    event = EVENT_POOL_HOT_RELOAD,
                                    component = LOG_COMPONENT_POOL_RELOAD,
                                    subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                                    previous_pool_count = prev_pools,
                                    new_pool_count = new_pools,
                                    new_generation = new_gen,
                                    "Staged rolling pool expansion cutover completed cleanly"
                                );
                                break;
                            }
                            Err(err) => {
                                warn!(
                                    component = LOG_COMPONENT_POOL_RELOAD,
                                    subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                                    error = %err,
                                    "Staged rolling pool expansion cutover deferred; retrying"
                                );
                            }
                        }
                    }
                }
            }

            tokio::select! {
                _ = shutdown_token.cancelled() => break,
                _ = runtime.rolling_activate_notify.notified() => {}
                _ = tokio::time::sleep(WATCH_POLL_INTERVAL) => {}
            }
        }
    });
}

/// Best-effort wakeup broadcast from the elected bootstrap writer after committing
/// a multi-pool topology on startup so standby new-pool joiners and staged
/// rolling-prefix peers converge immediately.
pub(crate) async fn notify_peers_rolling_expansion_committed(
    slot: &Arc<ServerContextSlot>,
    endpoint_pools: &EndpointServerPools,
) {
    if endpoint_pools.as_ref().len() <= 1 {
        return;
    }
    let is_elected_writer = endpoint_pools
        .as_ref()
        .first()
        .and_then(|pool| pool.endpoints.as_ref().first())
        .is_some_and(|ep| ep.is_local);
    if !is_elected_writer {
        return;
    }
    if resolve_runtime(Some(slot)).is_err() {
        return;
    }
    let notification_sys = current_notification_system().or_else(get_global_notification_sys);
    let peers = build_peer_clients_for_endpoints(endpoint_pools, notification_sys.as_ref());
    if peers.is_empty() {
        return;
    }
    const WAKEUP_RPC_TIMEOUT: Duration = Duration::from_secs(2);
    let futs = peers.into_iter().map(|(_host, _grid_host, client)| async move {
        let _ = send_pool_reload_signal(&client, PEER_OP_ROLLING_WAKEUP, "{}", false, WAKEUP_RPC_TIMEOUT).await;
    });
    let _: Vec<_> = stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
}

const STARTUP_MAINTENANCE_RECONCILE_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const STARTUP_MAINTENANCE_RECONCILE_MAX_BACKOFF: Duration = Duration::from_secs(5);

fn is_permanent_maintenance_reconcile_error(err: &PoolReloadError) -> bool {
    matches!(
        err,
        PoolReloadError::Internal(msg) if msg == INVALID_MAINTENANCE_RECORD
    )
}

async fn run_startup_maintenance_reconcile_retry_with<LoadFn, LoadFut>(
    runtime: Arc<PoolReloadRuntime>,
    initial_backoff: Duration,
    max_backoff: Duration,
    mut load_state: LoadFn,
) where
    LoadFn: FnMut() -> LoadFut,
    LoadFut: std::future::Future<Output = Result<Option<PoolMaintenanceState>, PoolReloadError>>,
{
    let mut backoff = initial_backoff.max(Duration::from_millis(1));
    let max_backoff = max_backoff.max(backoff);
    let mut attempts: u32 = 0;
    let mut last_error: Option<String> = None;

    loop {
        tokio::select! {
            biased;
            _ = runtime.shutdown_token.cancelled() => break,
            _ = tokio::time::sleep(backoff) => {}
        }
        if runtime.shutdown_token.is_cancelled() {
            break;
        }
        {
            let local = runtime.maintenance.read();
            if local.epoch > 0 {
                set_write_fence(&runtime, STARTUP_FENCE, false);
                break;
            }
        }
        attempts = attempts.saturating_add(1);
        match load_state().await {
            Ok(persisted) => {
                apply_reconciled_maintenance_state(&runtime, persisted);
                let fence_active = is_write_fence_active(&runtime);
                info!(
                    event = "pool_maintenance_startup_reconcile_recovered",
                    attempts, fence_active, "Startup pool maintenance state reconciliation recovered"
                );
                break;
            }
            Err(err) if is_permanent_maintenance_reconcile_error(&err) => {
                error!(
                    event = "pool_maintenance_startup_reconcile_permanent_failure",
                    attempts,
                    error = %err,
                    "Persisted pool maintenance state is permanently corrupt; keeping S3 cutover write fence active until operator repair"
                );
                break;
            }
            Err(err) => {
                let err_text = err.to_string();
                if last_error.as_deref() != Some(err_text.as_str()) {
                    warn!(
                        event = "pool_maintenance_startup_reconcile_retry_failed",
                        attempts,
                        error = %err,
                        "Startup pool maintenance state read retry failed; keeping S3 cutover write fence active"
                    );
                    last_error = Some(err_text);
                }
                backoff = backoff.saturating_mul(2).min(max_backoff);
            }
        }
    }
}

/// Reconcile persisted pool maintenance metadata after `ECStore` initialization.
///
/// Fails closed if `config/pool-maintenance.json` cannot be conclusively read at
/// startup: arms the startup fence so the restarted node cannot accept
/// conflicting-generation S3 writes during an in-flight pool cutover, and retries
/// in the background until a conclusive read either clears the fence or adopts
/// the durable maintenance / `pending_commit` state.
pub(crate) fn reconcile_startup_maintenance_state<'a>(
    slot: &'a Arc<ServerContextSlot>,
    store: &'a Arc<ECStore>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let Ok(runtime) = resolve_runtime(Some(slot)) else {
            return;
        };
        if let Err(err) = reconcile_maintenance_state_from_store_checked(&runtime, store).await {
            let should_fence = {
                let local = runtime.maintenance.write();
                if local.epoch == 0 {
                    set_write_fence(&runtime, STARTUP_FENCE, true);
                    true
                } else {
                    set_write_fence(&runtime, STARTUP_FENCE, false);
                    false
                }
            };
            if !should_fence {
                return;
            }
            let permanent = is_permanent_maintenance_reconcile_error(&err);
            error!(
                event = "pool_maintenance_startup_reconcile_deferred",
                permanent,
                error = %err,
                "Failed to read persisted pool maintenance state at startup; fencing S3 writes fail-closed"
            );
            if !permanent && !runtime.shutdown_token.is_cancelled() {
                let dynamic_store = store.dynamic_handle();
                tokio::spawn(run_startup_maintenance_reconcile_retry_with(
                    runtime,
                    STARTUP_MAINTENANCE_RECONCILE_INITIAL_BACKOFF,
                    STARTUP_MAINTENANCE_RECONCILE_MAX_BACKOFF,
                    move || {
                        let current = dynamic_store.current();
                        async move { try_load_persisted_maintenance_state(&current).await }
                    },
                ));
            }
        }
    })
}

/// Pre-store cross-node topology, set-membership, stripe-width `W`, and
/// effective EC parity `M` agreement gate.
///
/// Runs AFTER the HTTP/gRPC server binds and `PoolReloadRuntime` is registered
/// (so peers can exchange `PEER_OP_PROBE`), and STRICTLY BEFORE
/// `ECStore::new_with_instance_ctx` persists `format.json` / `pool.bin` or marks
/// `SystemStage::StorageReady`.
///
/// - Cold startup drift (EC parity, stripe width, set members, or pool order):
///   aborts immediately before any storage metadata mutation or S3 readiness.
/// - Hot-expand joining node whose local config drifts from a maintenance-active
///   existing cluster: parks in pre-store standby so the coordinator's
///   `/pools/preflight` can observe and reject the exact drift without touching
///   existing pool metadata.
/// - Degraded restart (an offline peer never answers within the bounded window
///   and no reachable peer reports drift): proceeds cleanly to store init.
pub(crate) fn verify_startup_peer_topology_agreement_pre_store<'a>(
    slot: &'a Arc<ServerContextSlot>,
    endpoint_pools: &'a EndpointServerPools,
    readiness: &'a rustfs_common::GlobalReadiness,
    shutdown_token: &'a CancellationToken,
) -> BoxFuture<'a, std::io::Result<StartupTopologyPlan>> {
    Box::pin(async move {
        let Ok(runtime) = resolve_runtime(Some(slot)) else {
            return Ok(StartupTopologyPlan::Full);
        };
        *runtime.bootstrap_endpoints.write() = Some(endpoint_pools.clone());
        let remote_peers = build_peer_clients_for_endpoints(endpoint_pools, None);
        if remote_peers.is_empty() {
            return Ok(StartupTopologyPlan::Full);
        }

        let local_topologies = build_pool_topology_fingerprints(endpoint_pools, None, None).map_err(std::io::Error::other)?;
        let local_width = local_topologies.first().map(|p| p.drives_per_set);
        let local_std = local_topologies.first().map(|p| p.standard_parity);
        let local_rrs = local_topologies.first().map(|p| p.rrs_parity);
        let local_sdc = process_erasure_set_drive_count();
        let local_host = endpoint_pools
            .as_ref()
            .iter()
            .flat_map(|p| p.endpoints.as_ref().iter())
            .find(|ep| ep.is_local)
            .map(|ep| ep.host_port());

        let probe_req = serde_json::to_string(&PeerProbeRequest {
            config_file_path: None,
            sender_host: local_host,
            sender_effective_standard_parity: local_std,
            sender_effective_rrs_parity: local_rrs,
            sender_erasure_set_drive_count: local_sdc,
            sender_active_pool_topologies: local_topologies.clone(),
        })
        .unwrap_or_else(|_| "{}".to_string());

        const STARTUP_PEER_AGREEMENT_WAIT: Duration = Duration::from_secs(6);
        const STARTUP_PEER_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
        const STARTUP_PEER_RETRY_INTERVAL: Duration = Duration::from_millis(200);
        const STARTUP_DRIFT_GOSSIP_HOLD: Duration = Duration::from_millis(1200);

        let deadline = tokio::time::Instant::now() + STARTUP_PEER_AGREEMENT_WAIT;
        let mut reached_responses: HashMap<String, PeerProbeResponse> = HashMap::new();

        loop {
            if shutdown_token.is_cancelled() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "startup peer topology agreement cancelled",
                ));
            }

            let pending_peers: Vec<_> = remote_peers
                .iter()
                .filter(|(host, _, _)| !reached_responses.contains_key(host))
                .cloned()
                .collect();

            if !pending_peers.is_empty() {
                let futs = pending_peers.into_iter().map(|(host, _grid_host, client)| {
                    let probe_req = probe_req.clone();
                    async move {
                        let res =
                            send_pool_reload_signal(&client, PEER_OP_PROBE, &probe_req, true, STARTUP_PEER_PROBE_TIMEOUT).await;
                        (host, res)
                    }
                });
                let results: Vec<_> = stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
                for (host, res) in results {
                    if let Ok(Ok(Some(raw))) = res
                        && let Ok(resp) = serde_json::from_str::<PeerProbeResponse>(&raw)
                    {
                        reached_responses.insert(host, resp);
                    }
                }
            }

            let existing_maint_pool_count = reached_responses
                .values()
                .filter(|resp| {
                    resp.maintenance_active
                        && !resp.active_pool_topologies.is_empty()
                        && resp.active_pool_topologies.len() < local_topologies.len()
                })
                .map(|resp| resp.active_pool_topologies.len())
                .min();

            let local_is_strictly_new_pool = existing_maint_pool_count.is_some_and(|existing_count| {
                endpoint_pools
                    .as_ref()
                    .iter()
                    .enumerate()
                    .all(|(idx, pool)| idx >= existing_count || !pool.endpoints.as_ref().iter().any(|ep| ep.is_local))
            });

            if reached_responses.values().any(|resp| {
                resp.store_ready
                    && !resp.maintenance_active
                    && !resp.active_pool_topologies.is_empty()
                    && resp.active_pool_topologies.len() < local_topologies.len()
                    && local_topologies.starts_with(&resp.active_pool_topologies)
            }) {
                runtime.rolling_expansion_observed.store(true, Ordering::Release);
            }

            let mut drift_errors = Vec::new();
            for (host, resp) in &reached_responses {
                // If an existing-pool coordinator confirmed maintenance is active and this
                // node is strictly a new-pool joiner, treat same-prefix existing peers as
                // part of that maintenance-active cluster even if async sync lagged on one peer.
                let peer_maint_effective = resp.maintenance_active
                    || existing_maint_pool_count
                        .is_some_and(|cnt| local_is_strictly_new_pool && resp.active_pool_topologies.len() == cnt);
                drift_errors.extend(compare_startup_peer_topology(
                    host,
                    &local_topologies,
                    local_std,
                    local_rrs,
                    local_width,
                    local_sdc,
                    &resp.active_pool_topologies,
                    resp.effective_standard_parity,
                    resp.effective_rrs_parity,
                    resp.erasure_set_drive_count,
                    peer_maint_effective,
                    resp.store_ready,
                ));
                if !local_is_strictly_new_pool && let Some(ref peer_drift) = resp.startup_drift_detected {
                    drift_errors.push(format!("peer `{host}` reported startup drift: {peer_drift}"));
                }
            }
            if !local_is_strictly_new_pool && let Some(ref inbound_drift) = *runtime.startup_peer_drift_error.read() {
                drift_errors.push(inbound_drift.clone());
            }

            if local_is_strictly_new_pool {
                // This node cannot serve S3 until an external expansion commit.
                // Do not consume clients' timeouts waiting for operator action.
                readiness.defer_startup_hold_until_storage_ready();
                if !drift_errors.is_empty() {
                    warn!(
                        component = LOG_COMPONENT_POOL_RELOAD,
                        subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                        drift = %drift_errors.join("; "),
                        "Hot-expand joining node detected topology/EC/width drift against maintenance-active cluster; parking in pre-store standby so coordinator preflight can reject cleanly"
                    );
                    tokio::select! {
                        _ = shutdown_token.cancelled() => {
                            return Err(std::io::Error::new(
                                std::io::ErrorKind::Interrupted,
                                "drifted joining node cancelled while parked in pre-store standby",
                            ));
                        }
                        _ = tokio::time::sleep(Duration::from_secs(2)) => {
                            reached_responses.clear();
                            continue;
                        }
                    }
                }
                if reached_responses.len() == remote_peers.len() || tokio::time::Instant::now() >= deadline {
                    return Ok(StartupTopologyPlan::Full);
                }
            } else {
                if !drift_errors.is_empty() {
                    let summary = drift_errors.join("; ");
                    {
                        let mut guard = runtime.startup_peer_drift_error.write();
                        if guard.is_none() {
                            *guard = Some(summary.clone());
                        }
                    }
                    // Best-effort notify any remaining peers before exiting so still-booting
                    // peers observe this node's drift via `startup_drift_detected` or sender fields.
                    let remaining: Vec<_> = remote_peers
                        .iter()
                        .filter(|(host, _, _)| !reached_responses.contains_key(host))
                        .cloned()
                        .collect();
                    if !remaining.is_empty() {
                        let futs = remaining.into_iter().map(|(_host, _grid_host, client)| {
                            let probe_req = probe_req.clone();
                            async move {
                                let _ = send_pool_reload_signal(&client, PEER_OP_PROBE, &probe_req, true, Duration::from_secs(1))
                                    .await;
                            }
                        });
                        let _: Vec<_> = stream::iter(futs).buffer_unordered(PEER_FANOUT_CONCURRENCY).collect().await;
                    }
                    tokio::select! {
                        _ = shutdown_token.cancelled() => {}
                        _ = tokio::time::sleep(STARTUP_DRIFT_GOSSIP_HOLD) => {}
                    }
                    return Err(std::io::Error::other(format!("startup peer configuration drift detected: {summary}")));
                }
                if reached_responses.len() == remote_peers.len() || tokio::time::Instant::now() >= deadline {
                    let plan = classify_startup_topology_plan(
                        endpoint_pools,
                        &local_topologies,
                        &reached_responses,
                        existing_maint_pool_count,
                    );
                    if let StartupTopologyPlan::StagedRollingPrefix { prefix_pool_count } = plan {
                        let target_volumes = runtime.active_volumes.read().clone();
                        let target_setup_type = if endpoint_pools.get_nodes().len() > 1 {
                            SetupType::DistErasure
                        } else {
                            SetupType::Erasure
                        };
                        *runtime.staged_rolling_expansion.write() = Some(StagedRollingExpansion {
                            target_volumes,
                            target_endpoints: endpoint_pools.clone(),
                            target_setup_type,
                            target_topologies: local_topologies,
                        });
                        info!(
                            component = LOG_COMPONENT_POOL_RELOAD,
                            subsystem = LOG_SUBSYSTEM_MAINTENANCE,
                            prefix_pool_count,
                            target_pool_count = endpoint_pools.as_ref().len(),
                            "Detected live rolling pool expansion; staging startup on active prefix pools until elected writer commits"
                        );
                    }
                    return Ok(plan);
                }
            }

            tokio::select! {
                _ = shutdown_token.cancelled() => {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "startup peer topology agreement cancelled",
                    ));
                }
                _ = tokio::time::sleep(STARTUP_PEER_RETRY_INTERVAL) => {}
            }
        }
    })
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
            staged_config_rollback: SyncMutex::new(None),
            reload_gate: AsyncMutex::new(()),
            orchestration_in_progress: AtomicBool::new(false),
            write_fences: AtomicU8::new(0),
            cutover_fence_notify: tokio::sync::Notify::new(),
            startup_peer_drift_error: SyncRwLock::new(None),
            bootstrap_endpoints: SyncRwLock::new(None),
            staged_rolling_expansion: SyncRwLock::new(None),
            rolling_expansion_observed: AtomicBool::new(false),
            rolling_activate_notify: tokio::sync::Notify::new(),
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
    fn maintenance_snapshot_distinguishes_legacy_windows_tombstones_and_invalid_data() {
        let legacy = decode_maintenance_snapshot(br#"{"mode":"expand","configLocked":true}"#).expect("legacy window");
        assert!(legacy.active);
        assert_eq!(legacy.epoch, 1);
        assert_eq!(legacy.mode, Some(TopologyReloadMode::Expand));
        let tombstone = decode_maintenance_snapshot(br#"{"epoch":2,"active":false}"#).expect("inactive tombstone");
        assert!(!tombstone.active);
        for invalid in [
            "",
            "{",
            "{}",
            r#"{"active":false}"#,
            r#"{"active":true,"epoch":1}"#,
            r#"{"active":false,"epoch":2,"mode":"expand"}"#,
            r#"{"active":false,"epoch":2,"configLocked":true}"#,
            r#"{"mode":"expand","pendingCommit":{"mode":"decommission","targetGeneration":1,"targetVolumes":["a"],"unacknowledgedPeers":[],"startedAt":"t"}}"#,
        ] {
            assert!(matches!(
                decode_maintenance_snapshot(invalid.as_bytes()),
                Err(StorageError::CorruptedFormat)
            ));
        }
    }

    proptest::proptest! {
        #[test]
        fn maintenance_snapshot_rejects_truncated_records(size in 0usize..256) {
            let record = br#"{"epoch":11,"active":true,"mode":"expand","configLocked":true}"#;
            let truncated = &record[..size % record.len()];
            proptest::prop_assert!(decode_maintenance_snapshot(truncated).is_err());
        }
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
            TEST_FORCE_READ_MAINTENANCE_ERROR.store(false, Ordering::SeqCst);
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
            staged_config_rollback: SyncMutex::new(None),
            reload_gate: AsyncMutex::new(()),
            orchestration_in_progress: AtomicBool::new(false),
            write_fences: AtomicU8::new(0),
            cutover_fence_notify: tokio::sync::Notify::new(),
            startup_peer_drift_error: SyncRwLock::new(None),
            bootstrap_endpoints: SyncRwLock::new(None),
            staged_rolling_expansion: SyncRwLock::new(None),
            rolling_expansion_observed: AtomicBool::new(false),
            rolling_activate_notify: tokio::sync::Notify::new(),
        });
        {
            let mut reg = RUNTIME_REGISTRY.write();
            reg.by_slot.insert(slot_key, runtime.clone());
        }
        (disk_dirs, cfg_dir, slot, runtime, store)
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn local_decommission_serializes_with_maintenance_and_rechecks_the_durable_window() {
        let (_disks, _config, slot, runtime, store) = setup_isolated_pool_reload_fixture().await;
        let concurrent = OrchestrationGuard::try_acquire(&runtime).expect("other orchestration");
        assert!(matches!(
            run_local_decommission(Some(&slot), &store, true, async {}).await,
            Err(PoolReloadError::Conflict(_))
        ));
        drop(concurrent);
        run_local_decommission(Some(&slot), &store, true, async {
            assert!(runtime.reload_gate.try_lock().is_err());
            assert!(OrchestrationGuard::try_acquire(&runtime).is_err());
        })
        .await
        .expect("admit");
        let gate = runtime.reload_gate.lock().await;
        let enter = enter_maintenance(
            Some(&slot),
            EnterMaintenanceRequest {
                mode: TopologyReloadMode::Expand,
                reason: Some("expansion test".to_owned()),
                config_file_path: None,
            },
            "test".to_owned(),
        );
        tokio::pin!(enter);
        assert!(futures::poll!(&mut enter).is_pending());
        let waiting = run_local_decommission(Some(&slot), &store, true, async { panic!("stale admission") });
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        assert!(OrchestrationGuard::try_acquire(&runtime).is_err());
        drop(gate);
        enter.await.expect("publish expansion window");
        assert!(matches!(waiting.await, Err(PoolReloadError::Conflict(_))));
        *runtime.maintenance.write() = PoolMaintenanceState::default();
        assert!(matches!(
            run_local_decommission(Some(&slot), &store, true, async {}).await,
            Err(PoolReloadError::Conflict(_))
        ));
        // A stop remains available even while admission of new work is blocked.
        run_local_decommission(Some(&slot), &store, false, async {})
            .await
            .expect("cancel");
        let gate = runtime.reload_gate.lock().await;
        let waiting = run_local_decommission(Some(&slot), &store, false, async {});
        tokio::pin!(waiting);
        assert!(futures::poll!(&mut waiting).is_pending());
        unregister_runtime(&slot);
        drop(gate);
        assert!(waiting.await.is_err());
        assert!(runtime.reload_gate.try_lock().is_ok());
        assert!(OrchestrationGuard::try_acquire(&runtime).is_ok());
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
    async fn decommission_waits_once_more_for_a_busy_coordinator_before_admission() {
        use crate::storage_api::pool_reload::RUSTFS_META_BUCKET;
        use rustfs_lock::{FastObjectLockManager, GlobalLockManager, NamespaceLock, NamespaceLockWrapper, ObjectKey};

        let timeout = Duration::from_millis(250);
        for release in [true, false] {
            let backend = Arc::new(FastObjectLockManager::new());
            let manager = Arc::new(GlobalLockManager::Enabled(backend.clone()));
            let participant = |owner: &str| {
                NamespaceLockWrapper::new(
                    NamespaceLock::with_local_manager("pool".into(), manager.clone()),
                    ObjectKey::new(RUSTFS_META_BUCKET, pool_coordinator_key()),
                    owner.into(),
                )
            };
            let holder = participant("holder");
            let waiter = participant("waiter");
            let guard = holder.get_write_lock(timeout).await.unwrap();
            let timeouts = || backend.get_metrics().shard_metrics.timeouts;
            let acquire = acquire_decommission_coordinator(&waiter, timeout);
            let result = tokio::time::timeout(Duration::from_secs(5), async {
                if release {
                    let (result, ()) = tokio::join!(acquire, async {
                        while timeouts() == 0 {
                            tokio::time::sleep(Duration::from_millis(5)).await;
                        }
                        drop(guard);
                    });
                    result
                } else {
                    acquire.await
                }
            })
            .await
            .expect("coordinator wait must be bounded");

            if release {
                assert!(waiter.still_holds_write_guard(&result.unwrap()));
                assert_eq!(timeouts(), 1);
            } else {
                assert!(matches!(result, Err(StorageError::SlowDown)));
                assert_eq!(timeouts(), 2);
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn reload_rejects_a_busy_or_revoked_coordinator_without_leaking_admission() {
        use crate::storage_api::pool_reload::WriteCommitGuard;
        use rustfs_lock::{FastObjectLockManager, GlobalLockManager, NamespaceLock, NamespaceLockWrapper, ObjectKey};

        let (_disks, _config, slot, runtime, store) = setup_isolated_pool_reload_fixture().await;
        let before = std::fs::read(&runtime.configured_config_path).unwrap();
        let generation = store.topology_generation();
        let timeout = Duration::from_secs(5);

        // Local decommission takes these in order. The reload coordinator
        // must fail fast without waiting for the cutover gate it holds.
        let owner = OrchestrationGuard::try_acquire(&runtime).unwrap();
        let gate = runtime.reload_gate.lock().await;
        let reload = execute_hot_reload_orchestrated(&runtime, None, None, None, None, false, "test");
        let rejected = tokio::time::timeout(timeout, reload)
            .await
            .expect("contended reload deadlocked");
        assert!(matches!(rejected, Err(PoolReloadError::Conflict(_))));
        assert!(OrchestrationGuard::try_acquire(&runtime).is_err());
        drop(gate);
        drop(owner);

        // Revoke a real grant on a private manager so no unrelated fixture
        // or process can lose a lease.
        let manager = Arc::new(FastObjectLockManager::new());
        let namespace = NamespaceLock::with_local_manager("reload".into(), Arc::new(GlobalLockManager::Enabled(manager.clone())));
        let key = ObjectKey::new("test", format!("{POOL_MAINTENANCE_CONFIG_FILE}:reload"));
        let lock = NamespaceLockWrapper::new(namespace, key.clone(), "coordinator".into());
        let attempt = operations::Attempt {
            lock: WriteCommitGuard::acquire(&lock, timeout).await.unwrap(),
            approval: None,
        };
        attempt.check_lock().unwrap();
        assert_eq!(manager.force_unlock(&key), 1);
        let request = PoolReloadRequest {
            require_maintenance: Some(false),
            ..Default::default()
        };
        let rejected = execute_locked_reload(&runtime, request, "test", &attempt).await;
        assert!(matches!(rejected, Err(PoolReloadError::Conflict(_))));
        assert!(OrchestrationGuard::try_acquire(&runtime).is_ok());
        assert!(runtime.reload_gate.try_lock().is_ok());
        assert!(runtime.write_fences.load(Ordering::Acquire) & CUTOVER_FENCE == 0);
        assert!(runtime.staged_config_rollback.lock().is_none());
        assert!(read_maintenance_snapshot(store.clone()).await.unwrap().is_none());
        assert_eq!(store.topology_generation(), generation);
        assert_eq!(std::fs::read(&runtime.configured_config_path).unwrap(), before);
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
            false,
            Vec::new(),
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
                    config_persisted_verified: true,
                    error: None,
                },
                PeerReloadResult {
                    endpoint: "127.0.0.1:19999".to_string(),
                    is_local: false,
                    success: false,
                    generation: None,
                    config_persisted_verified: false,
                    error: Some("peer hot-reload commit timed out".to_string()),
                },
            ],
            None,
            now_rfc3339(),
            None,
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
            false,
            Vec::new(),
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
                    config_persisted_verified: true,
                    error: None,
                },
                PeerReloadResult {
                    endpoint: "127.0.0.1:19999".to_string(),
                    is_local: false,
                    success: true,
                    generation: Some(1),
                    config_persisted_verified: true,
                    error: None,
                },
            ],
            None,
            now_rfc3339(),
            None,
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
    fn format_env_volumes_assignment_roundtrips_whitespace_quotes_dollar_backtick_and_backslash() {
        let volumes = vec![
            "http://node1:9000/data/pool{1...4}".to_string(),
            "/data/my disk 1".to_string(),
            r#"/data/a "quoted" $HOME `id` 'single' \tail"#.to_string(),
            "/data/$plain_var".to_string(),
            "/data/hash#path".to_string(),
        ];

        let assignment = format_env_volumes_assignment(&volumes);
        assert!(assignment.starts_with("RUSTFS_VOLUMES=\""), "assignment: {assignment}");
        assert!(assignment.ends_with('"'), "assignment: {assignment}");
        assert!(
            !assignment.contains("'/data/my disk 1'"),
            "must not emit raw single-quoted token inside double-quoted assignment: {assignment}"
        );
        assert!(
            assignment.contains("\\$HOME") && assignment.contains("\\$plain_var") && assignment.contains("\\`id\\`"),
            "dollar signs and backticks must be escaped inside double-quoted assignment: {assignment}"
        );

        let env_content =
            rewrite_volumes_in_env_content("# header\nRUSTFS_ADDRESS=\":9000\"\nRUSTFS_VOLUMES=\"/old\"\n", &volumes);
        let parsed = parse_env_config_content(&env_content, None).expect("re-parse written env config");
        assert_eq!(
            parsed.volumes, volumes,
            "written RUSTFS_VOLUMES must round-trip losslessly through parse_env_config_content"
        );
    }

    #[test]
    fn persist_volumes_to_config_file_sync_locks_stripe_width_for_w_ge_2_and_omits_for_w1() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg_path = dir.path().join("rustfs.env");
        std::fs::write(
            &cfg_path,
            "# header\nRUSTFS_ADDRESS=\":9000\"\nRUSTFS_STORAGE_CLASS_STANDARD=\"EC:4\"\nRUSTFS_VOLUMES=\"http://n{1...4}:9000/data/d{1...2}\"\n",
        )
        .expect("write initial env file");

        let expanded = vec![
            "http://n{1...4}:9000/data/d{1...2}".to_string(),
            "http://n{5...8}:9000/data/d{1...8}".to_string(),
        ];
        let (_orig, reparsed) =
            persist_volumes_to_config_file_sync(&cfg_path, &expanded, Some(8)).expect("persist W=8 expansion config");
        assert_eq!(reparsed.volumes, expanded);
        assert_eq!(reparsed.erasure_set_drive_count, Some(8));
        assert_eq!(reparsed.storage_class_standard.as_deref(), Some("EC:4"));

        // Second rewrite is idempotent and does not duplicate RUSTFS_ERASURE_SET_DRIVE_COUNT.
        let expanded2 = vec![
            "http://n{1...4}:9000/data/d{1...2}".to_string(),
            "http://n{5...8}:9000/data/d{1...8}".to_string(),
            "http://n{9...16}:9000/data/d{1...2}".to_string(),
        ];
        let (_orig2, reparsed2) =
            persist_volumes_to_config_file_sync(&cfg_path, &expanded2, Some(8)).expect("idempotent persist W=8 expansion config");
        assert_eq!(reparsed2.volumes, expanded2);
        assert_eq!(reparsed2.erasure_set_drive_count, Some(8));
        let raw = std::fs::read_to_string(&cfg_path).expect("read persisted env");
        assert_eq!(raw.matches("RUSTFS_ERASURE_SET_DRIVE_COUNT=").count(), 1, "raw env:\n{raw}");

        // W=1 single-drive clusters MUST NOT write RUSTFS_ERASURE_SET_DRIVE_COUNT=1.
        let cfg_w1 = dir.path().join("rustfs-w1.env");
        std::fs::write(&cfg_w1, "RUSTFS_VOLUMES=\"/data/d1\"\n").expect("write w1 env");
        let w1_vols = vec![
            "http://n1:9000/data/d{1...1}".to_string(),
            "http://n2:9000/data/d{1...1}".to_string(),
        ];
        let (_orig_w1, reparsed_w1) =
            persist_volumes_to_config_file_sync(&cfg_w1, &w1_vols, Some(1)).expect("persist W=1 expansion config");
        assert_eq!(reparsed_w1.volumes, w1_vols);
        assert_eq!(reparsed_w1.erasure_set_drive_count, None);

        // Backslash-continued and multi-line quoted RUSTFS_ERASURE_SET_DRIVE_COUNT assignments
        // must be consumed completely without leaving orphan continuation lines.
        let cfg_continued = dir.path().join("rustfs-continued.env");
        std::fs::write(
            &cfg_continued,
            "RUSTFS_ADDRESS=\":9000\"\nRUSTFS_ERASURE_SET_DRIVE_COUNT=\\\n8\nRUSTFS_VOLUMES=\"http://n{1...4}:9000/data/d{1...2}\"\n",
        )
        .expect("write continued width env");
        let (_orig_cont, reparsed_cont) = persist_volumes_to_config_file_sync(&cfg_continued, &expanded, Some(8))
            .expect("persist over backslash-continued width assignment");
        assert_eq!(reparsed_cont.volumes, expanded);
        assert_eq!(reparsed_cont.erasure_set_drive_count, Some(8));
        let raw_cont = std::fs::read_to_string(&cfg_continued).expect("read persisted continued env");
        assert!(
            !raw_cont.lines().any(|line| line.trim() == "8"),
            "orphan continuation line must not remain in persisted env:\n{raw_cont}"
        );

        // If the persisted file fails read-back reparse, original bytes must be restored.
        let cfg_broken = dir.path().join("rustfs-broken.env");
        let original_broken = "RUSTFS_VOLUMES=\"http://n{1...4}:9000/data/d{1...2}\"\nUNCLOSED_QUOTE=\"never-closed\n";
        std::fs::write(&cfg_broken, original_broken).expect("write broken env");
        let err = persist_volumes_to_config_file_sync(&cfg_broken, &expanded, Some(8))
            .expect_err("read-back parse error must fail and roll back");
        assert!(!err.is_empty(), "expected non-empty parse error");
        let restored = std::fs::read_to_string(&cfg_broken).expect("read rolled-back env");
        assert_eq!(
            restored, original_broken,
            "original env bytes must be restored when read-back verification fails to parse"
        );
    }

    #[cfg(unix)]
    #[test]
    fn single_file_writable_and_in_place_fallback_succeed_with_read_only_parent_dir() {
        use std::os::unix::fs::PermissionsExt as _;

        let dir = tempfile::tempdir().expect("tempdir");
        let cfg_path = dir.path().join("rustfs");
        let initial = "# header\nRUSTFS_ADDRESS=\"0.0.0.0:9000\"\nRUSTFS_VOLUMES=\"http://n1:9000/data/d{1...4}\"\n";
        std::fs::write(&cfg_path, initial).expect("write initial config");
        std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o660)).expect("chmod 0660");

        struct RestoreDirMode(PathBuf);
        impl Drop for RestoreDirMode {
            fn drop(&mut self) {
                let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
            }
        }

        // Lock parent directory to 0555 (simulating `/etc/default` under ProtectSystem=full
        // with single-file ReadWritePaths=/etc/default/rustfs).
        std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o555)).expect("chmod dir 0555");
        let _restore = RestoreDirMode(dir.path().to_path_buf());

        assert!(
            check_config_file_writable_sync(&cfg_path),
            "writable target file inside read-only parent dir must pass writability check"
        );

        let expanded = vec![
            "http://n1:9000/data/d{1...4}".to_string(),
            "http://n2:9000/data/d{1...4}".to_string(),
        ];
        let (orig_bytes, reparsed) =
            persist_volumes_to_config_file_sync(&cfg_path, &expanded, Some(4)).expect("persist via in-place fallback");
        assert_eq!(orig_bytes, initial.as_bytes());
        assert_eq!(reparsed.volumes, expanded);
        assert_eq!(reparsed.erasure_set_drive_count, Some(4));

        // Direct in-place write shrinking the file back to original bytes must also truncate cleanly.
        write_config_file_in_place_sync(&cfg_path, &orig_bytes).expect("in-place rollback to shorter original");
        assert_eq!(std::fs::read_to_string(&cfg_path).expect("read rolled-back config"), initial);

        // Read-only target file must still fail writability check.
        std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o444)).expect("chmod 0444");
        assert!(
            !check_config_file_writable_sync(&cfg_path),
            "read-only target file must fail writability check"
        );
        std::fs::set_permissions(&cfg_path, std::fs::Permissions::from_mode(0o660)).expect("restore 0660");
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn pool0_removal_preserves_locked_stripe_width_without_env_override() {
        let _fault_guard = ResetPersistFaultGuard;
        temp_env::async_with_vars(
            [
                ("RUSTFS_ERASURE_SET_DRIVE_COUNT", None::<&str>),
                ("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", Some("true")),
                (storageclass::STANDARD_ENV, None::<&str>),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let root = tempfile::tempdir().expect("pool0 removal root dir");
                for i in 1..=8 {
                    std::fs::create_dir_all(root.path().join(format!("pool0/d{i}"))).expect("create pool0 disk");
                }
                for i in 1..=32 {
                    std::fs::create_dir_all(root.path().join(format!("pool1/d{i}"))).expect("create pool1 disk");
                }

                // Pool 0 has 8 drives (4x2 scale -> W=8); Pool 1 has 32 drives (4x8 scale -> 4 sets of W=8).
                let pool0_spec = format!("{}/pool0/d{{1...8}}", root.path().display());
                let pool1_spec = format!("{}/pool1/d{{1...32}}", root.path().display());

                // Confirm the unanchored hazard: without locked W=8 in process env, 32 drives alone
                // auto-resolve to W=16 (2 sets of 16) instead of locked W=8 (4 sets of 8).
                let (unanchored_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", vec![pool1_spec.clone()])
                    .await
                    .expect("unanchored pool1 parse");
                assert_eq!(unanchored_eps.as_ref()[0].drives_per_set, 16);
                assert_eq!(unanchored_eps.as_ref()[0].set_count, 2);

                // Boot the 2-pool cluster (pool0 + pool1) with RUSTFS_ERASURE_SET_DRIVE_COUNT unset.
                let initial_vols = vec![pool0_spec.clone(), pool1_spec.clone()];
                let (initial_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", initial_vols.clone())
                    .await
                    .expect("parse 2-pool W=8 topology");
                assert_eq!(initial_eps.as_ref().len(), 2);
                assert_eq!(initial_eps.as_ref()[0].drives_per_set, 8);
                assert_eq!(initial_eps.as_ref()[1].drives_per_set, 8);
                assert_eq!(initial_eps.as_ref()[1].set_count, 4);

                let instance_ctx = crate::storage_api::startup::storage::new_instance_ctx();
                instance_ctx.set_endpoints(initial_eps.clone());
                crate::storage_api::startup::storage::init_local_disks_with_instance_ctx(&instance_ctx, initial_eps.clone())
                    .await
                    .expect("init local disks for 2-pool W=8 store");
                let store = ECStore::new_with_instance_ctx(
                    "127.0.0.1:9000".parse().expect("addr"),
                    initial_eps,
                    CancellationToken::new(),
                    instance_ctx,
                )
                .await
                .expect("build 2-pool W=8 store");

                let startup_sc = storageclass::lookup_config_for_pools(&rustfs_config::server_config::KVS::new(), &[8, 8])
                    .expect("resolve W=8 EC:4");
                let locked = store
                    .enforce_and_persist_erasure_policy_lock(&startup_sc)
                    .await
                    .expect("persist W=8 EC:4 policy lock");
                assert_eq!(locked.stripe_width, 8);

                // Mark Pool 0 as decommission-complete and persist durable `pool.bin` across Pool 0 and Pool 1
                // so live topology reload validates the surviving Pool 1 disks against real on-disk `pool.bin`.
                store
                    .prepare_scanner_pause_backlog_retirement_for_test(0, 1024)
                    .await
                    .expect("start decommission for Pool 0");
                store
                    .complete_scanner_pause_backlog_retirement_for_test(0)
                    .await
                    .expect("persist decommission-complete pool.bin for Pool 0");

                // Write post-expansion env file containing RUSTFS_ERASURE_SET_DRIVE_COUNT=8.
                let cfg_dir = tempfile::tempdir().expect("env config dir");
                let cfg_file = cfg_dir.path().join("rustfs.env");
                std::fs::write(
                    &cfg_file,
                    format!("RUSTFS_VOLUMES=\"{} {}\"\nRUSTFS_ERASURE_SET_DRIVE_COUNT=8\n", pool0_spec, pool1_spec),
                )
                .expect("write post-expansion env file");

                let slot = ServerContextSlot::new();
                let app_ctx = Arc::new(AppContext::new(store.clone(), Arc::new(DummyTestIam), Arc::new(DummyTestKms)));
                assert!(slot.install(app_ctx), "install test AppContext");
                let slot_key = Arc::as_ptr(&slot) as usize;
                let runtime = Arc::new(PoolReloadRuntime {
                    server_ctx: slot.clone(),
                    server_addr: "127.0.0.1:9000".parse().expect("addr"),
                    server_address: "127.0.0.1:9000".to_string(),
                    configured_config_path: cfg_file.clone(),
                    shutdown_token: CancellationToken::new(),
                    hooks: PoolReloadHooks::default(),
                    active_volumes: SyncRwLock::new(initial_vols),
                    maintenance: SyncRwLock::new(PoolMaintenanceState::default()),
                    config_file_lock: SyncMutex::new(None),
                    staged_config_rollback: SyncMutex::new(None),
                    reload_gate: AsyncMutex::new(()),
                    orchestration_in_progress: AtomicBool::new(false),
                    write_fences: AtomicU8::new(0),
                    cutover_fence_notify: tokio::sync::Notify::new(),
                    startup_peer_drift_error: SyncRwLock::new(None),
                    bootstrap_endpoints: SyncRwLock::new(None),
                    staged_rolling_expansion: SyncRwLock::new(None),
                    rolling_expansion_observed: AtomicBool::new(false),
                    rolling_activate_notify: tokio::sync::Notify::new(),
                });
                {
                    let mut reg = RUNTIME_REGISTRY.write();
                    reg.by_slot.insert(slot_key, runtime.clone());
                }

                // 1. Inline `volumes` and `volumesSpec` config check removing Pool 0 MUST preserve W=8 (4x8).
                for req in [
                    PoolConfigCheckRequest {
                        mode: Some(TopologyReloadMode::Decommission),
                        volumes: Some(vec![pool1_spec.clone()]),
                        volumes_spec: None,
                        config_file_path: None,
                    },
                    PoolConfigCheckRequest {
                        mode: Some(TopologyReloadMode::Decommission),
                        volumes: None,
                        volumes_spec: Some(pool1_spec.clone()),
                        config_file_path: None,
                    },
                ] {
                    let evaluated = evaluate_pool_config_internal(&runtime, &store, &req, true).await;
                    assert!(
                        evaluated.report.valid,
                        "Pool 0 removal check must pass with locked W=8; errors={:?}",
                        evaluated.report.errors
                    );
                    assert_eq!(evaluated.report.transition_kind, TopologyTransitionKind::Decommission);
                    let (eps, _) = evaluated.parsed_endpoints.expect("parsed surviving pool1 endpoints");
                    assert_eq!(eps.as_ref().len(), 1);
                    assert_eq!(eps.as_ref()[0].drives_per_set, 8);
                    assert_eq!(eps.as_ref()[0].set_count, 4);
                }

                // 2. End-to-end orchestrated hot-reload removing Pool 0 via inline `volumes` MUST succeed
                // with locked W=8 and persist RUSTFS_ERASURE_SET_DRIVE_COUNT=8 without env override.
                let _entered = enter_maintenance(
                    Some(&slot),
                    EnterMaintenanceRequest {
                        mode: TopologyReloadMode::Decommission,
                        reason: Some("remove drained pool0 4x2 retaining pool1 4x8".to_string()),
                        config_file_path: None,
                    },
                    "unit-test".to_string(),
                )
                .await
                .expect("enter decommission maintenance");

                let reloaded = execute_hot_reload_orchestrated(
                    &runtime,
                    Some(TopologyReloadMode::Decommission),
                    Some(vec![pool1_spec.clone()]),
                    None,
                    None,
                    true,
                    "unit-test",
                )
                .await
                .expect("hot-reload removing Pool 0 must succeed with locked W=8");
                assert!(reloaded.reloaded);
                assert_eq!(reloaded.new_pool_count, 1);
                assert_eq!(reloaded.active_pools.len(), 1);
                assert_eq!(reloaded.active_pools[0].drives_per_set, 8);
                assert_eq!(reloaded.active_pools[0].set_count, 4);

                let reparsed_env = read_and_parse_config_file_sync(&cfg_file).expect("reparse persisted env");
                assert_eq!(reparsed_env.volumes, vec![pool1_spec.clone()]);
                assert_eq!(reparsed_env.erasure_set_drive_count, Some(8));

                // 3. Peer commit signal (`PEER_OP_COMMIT`) and `resume_pending_reload_commit` MUST also
                // parse surviving Pool 1 (`4x8`) at locked W=8 (NOT unanchored W=16) without env override.
                let reloaded_store = slot.installed_object_store().expect("reloaded active store");
                assert_eq!(reloaded_store.locked_erasure_policy(), Some(locked));
                let expected_topologies =
                    build_pool_topology_fingerprints(&resolve_active_endpoints(&reloaded_store), None, None)
                        .expect("build surviving pool1 fingerprints");
                assert_eq!(expected_topologies.len(), 1);
                assert_eq!(expected_topologies[0].drives_per_set, 8);
                assert_eq!(expected_topologies[0].set_count, 4);

                let commit_payload = serde_json::to_string(&PeerCommitRequest {
                    mode: TopologyReloadMode::Decommission,
                    volumes: vec![pool1_spec.clone()],
                    expected_target_generation: Some(reloaded_store.topology_generation()),
                    commit_epoch: 0,
                    persist_config: true,
                    expected_topologies: expected_topologies.clone(),
                })
                .expect("serialize peer commit");
                let peer_resp = handle_peer_pool_reload_signal(Some(&slot), PEER_OP_COMMIT, &commit_payload, false)
                    .await
                    .into_inner();
                assert!(
                    peer_resp.success,
                    "PEER_OP_COMMIT for surviving pool1 4x8 must succeed with locked W=8: {:?}",
                    peer_resp.error_info
                );

                let resume_state = runtime.maintenance.read().clone();
                let pending = PendingReloadCommit {
                    target_generation: reloaded_store.topology_generation(),
                    target_volumes: vec![pool1_spec.clone()],
                    mode: TopologyReloadMode::Decommission,
                    unacknowledged_peers: Vec::new(),
                    started_at: now_rfc3339(),
                    persist_config: true,
                    expected_topologies,
                };
                let resumed = resume_pending_reload_commit(&runtime, &reloaded_store, resume_state, pending, None, "unit-test")
                    .await
                    .expect("resume_pending_reload_commit for surviving pool1 4x8 must succeed with locked W=8");
                assert_eq!(resumed.active_pools.len(), 1);
                assert_eq!(resumed.active_pools[0].drives_per_set, 8);
                assert_eq!(resumed.active_pools[0].set_count, 4);

                unregister_runtime(&slot);
            },
        )
        .await;
    }

    fn sample_pool_fingerprint(
        pool_index: usize,
        drives_per_set: usize,
        standard_parity: usize,
        host_prefix: &str,
    ) -> PeerPoolTopologyFingerprint {
        let sets = vec![
            (0..drives_per_set)
                .map(|idx| format!("http://{host_prefix}-{}:9000/data/rustfs{}", idx / 2, idx % 2))
                .collect(),
        ];
        PeerPoolTopologyFingerprint {
            pool_index,
            cmd_line: format!("http://{host_prefix}-{{0...2}}:9000/data/rustfs{{0...1}}"),
            set_count: 1,
            drives_per_set,
            standard_parity,
            rrs_parity: 2.min(standard_parity),
            sets,
        }
    }

    #[test]
    fn staged_peer_config_reports_the_drifting_storage_class_only_for_matching_sets() {
        let expected = [
            sample_pool_fingerprint(0, 6, 3, "first"),
            sample_pool_fingerprint(1, 6, 3, "next"),
        ];
        let error = |pools: &[PeerPoolTopologyFingerprint]| staged_peer_config_error("n2", pools, &expected);
        let mut staged = expected.clone();
        staged[1].standard_parity = 2;
        assert!(error(&staged).contains("STANDARD parity drift in pool 1: EC:2 != expected EC:3"));
        staged[1].standard_parity = 3;
        staged[1].rrs_parity = 1;
        assert!(error(&staged).contains("RRS parity drift in pool 1: EC:1 != expected EC:2"));
        staged[1].sets[0].reverse();
        assert_eq!(error(&staged), error(&[]));
        assert!(!error(&staged).contains("drift"));
    }

    fn sample_probe_response(
        topologies: Vec<PeerPoolTopologyFingerprint>,
        store_ready: bool,
        maintenance_active: bool,
    ) -> PeerProbeResponse {
        PeerProbeResponse {
            version: "test".to_string(),
            unix_time_ms: 0,
            maintenance_active,
            topology_generation: 1,
            config_file_path: None,
            config_sha256: None,
            candidate_volumes: Vec::new(),
            rlimit_nofile_soft: None,
            rlimit_nofile_hard: None,
            formats_ready: store_ready,
            store_ready,
            configured_volumes: Vec::new(),
            config_file_writable: false,
            erasure_set_drive_count: None,
            storage_class_standard: None,
            storage_class_rrs: None,
            effective_standard_parity: topologies.first().map(|p| p.standard_parity),
            effective_rrs_parity: topologies.first().map(|p| p.rrs_parity),
            candidate_pool_topologies: Vec::new(),
            active_pool_topologies: topologies,
            config_parse_error: None,
            startup_drift_detected: None,
        }
    }

    #[test]
    fn compare_startup_peer_topology_allows_live_rolling_prefix_and_rejects_cold_or_mutated_drift() {
        let pool0 = sample_pool_fingerprint(0, 6, 3, "pool-0");
        let pool1 = sample_pool_fingerprint(1, 6, 3, "pool-1");
        let expanded = vec![pool0.clone(), pool1];
        let prefix = vec![pool0];

        // 1. Live running cluster serving exact strict prefix -> allowed for rolling/K8s expansion.
        let errs = compare_startup_peer_topology(
            "pool-0-0:9000",
            &expanded,
            Some(3),
            Some(2),
            Some(6),
            None,
            &prefix,
            Some(3),
            Some(2),
            None,
            false,
            true,
        );
        assert!(errs.is_empty(), "live strict prefix expansion must be accepted, got {errs:?}");

        // 2. Cold boot drift (`peer_store_ready == false`, `maintenance_active == false`) -> rejected.
        let errs = compare_startup_peer_topology(
            "pool-0-0:9000",
            &expanded,
            Some(3),
            Some(2),
            Some(6),
            None,
            &prefix,
            Some(3),
            Some(2),
            None,
            false,
            false,
        );
        assert!(!errs.is_empty(), "cold-boot pool-count mismatch must remain fatal");

        // 3. EC parity mismatch even when peer is live -> rejected.
        let errs = compare_startup_peer_topology(
            "pool-0-0:9000",
            &expanded,
            Some(3),
            Some(2),
            Some(6),
            None,
            &prefix,
            Some(2),
            Some(2),
            None,
            false,
            true,
        );
        assert!(!errs.is_empty(), "EC parity mismatch must remain fatal");

        // 4. Mutated Pool 0 set membership even when peer is live -> rejected.
        let mutated_pool0 = sample_pool_fingerprint(0, 6, 3, "mutated-pool-0");
        let errs = compare_startup_peer_topology(
            "pool-0-0:9000",
            &expanded,
            Some(3),
            Some(2),
            Some(6),
            None,
            &[mutated_pool0],
            Some(3),
            Some(2),
            None,
            false,
            true,
        );
        assert!(!errs.is_empty(), "mutated Pool 0 membership must remain fatal");

        // 5. Shrunk stale node (`local = [pool0]`, `peer = [pool0, pool1]`) -> rejected.
        let errs = compare_startup_peer_topology(
            "pool-0-0:9000",
            &prefix,
            Some(3),
            Some(2),
            Some(6),
            None,
            &expanded,
            Some(3),
            Some(2),
            None,
            false,
            true,
        );
        assert!(!errs.is_empty(), "stale shrunk local topology must remain fatal");
    }

    #[test]
    fn classify_startup_topology_plan_stages_non_elected_existing_peers_only() {
        use crate::storage_api::site_replication::{Endpoint, Endpoints, PoolEndpoints};

        let make_pool = |pool_idx: i32, host_prefix: &str, local_host: &str| -> PoolEndpoints {
            let mut eps = Vec::new();
            for h in 0..3 {
                let host = format!("{host_prefix}-{h}");
                for d in 0..2 {
                    let mut ep =
                        Endpoint::try_from(format!("http://{host}:9000/data/rustfs{d}").as_str()).expect("valid test endpoint");
                    ep.is_local = host == local_host;
                    ep.pool_idx = pool_idx;
                    ep.set_idx = 0;
                    ep.disk_idx = h * 2 + d;
                    eps.push(ep);
                }
            }
            PoolEndpoints {
                legacy: false,
                set_count: 1,
                cmd_line: format!("http://{host_prefix}-{{0...2}}:9000/data/rustfs{{0...1}}"),
                drives_per_set: 6,
                endpoints: Endpoints::from(eps),
                platform: String::new(),
            }
        };

        let pool0_fp = sample_pool_fingerprint(0, 6, 3, "pool-0");
        let pool1_fp = sample_pool_fingerprint(1, 6, 3, "pool-1");
        let expanded_fp = vec![pool0_fp.clone(), pool1_fp];
        let prefix_fp = vec![pool0_fp];

        let mut running_prefix_peers = HashMap::new();
        running_prefix_peers.insert("pool-0-0:9000".to_string(), sample_probe_response(prefix_fp, true, false));

        // 1. Non-elected existing Pool 0 pod (`pool-0-2`) stages on `[pool-0]`.
        let eps_p0_2 = EndpointServerPools::from(vec![make_pool(0, "pool-0", "pool-0-2"), make_pool(1, "pool-1", "pool-0-2")]);
        assert_eq!(
            classify_startup_topology_plan(&eps_p0_2, &expanded_fp, &running_prefix_peers, None),
            StartupTopologyPlan::StagedRollingPrefix { prefix_pool_count: 1 }
        );

        // 2. Elected writer (`pool-0-0`) ALWAYS boots Full so it commits `pool.bin`.
        let eps_p0_0 = EndpointServerPools::from(vec![make_pool(0, "pool-0", "pool-0-0"), make_pool(1, "pool-1", "pool-0-0")]);
        assert_eq!(
            classify_startup_topology_plan(&eps_p0_0, &expanded_fp, &running_prefix_peers, None),
            StartupTopologyPlan::Full
        );

        // 3. Strictly new-pool joiner (`pool-1-0`) ALWAYS boots Full (formats Pool 1 + `pool_join_standby`).
        let eps_p1_0 = EndpointServerPools::from(vec![make_pool(0, "pool-0", "pool-1-0"), make_pool(1, "pool-1", "pool-1-0")]);
        assert_eq!(
            classify_startup_topology_plan(&eps_p1_0, &expanded_fp, &running_prefix_peers, None),
            StartupTopologyPlan::Full
        );

        // 4. Once any live peer serves the full expanded topology, non-elected pods boot Full directly.
        let mut mixed_committed_peers = running_prefix_peers.clone();
        mixed_committed_peers.insert("pool-0-0:9000".to_string(), sample_probe_response(expanded_fp.clone(), true, false));
        assert_eq!(
            classify_startup_topology_plan(&eps_p0_2, &expanded_fp, &mixed_committed_peers, None),
            StartupTopologyPlan::Full
        );

        // 5. Explicit hot-reload maintenance active -> never auto-stage rolling prefix.
        assert_eq!(
            classify_startup_topology_plan(&eps_p0_2, &expanded_fp, &running_prefix_peers, Some(1)),
            StartupTopologyPlan::Full
        );
    }

    #[tokio::test]
    async fn peer_rolling_wakeup_signal_wakes_staged_notify_without_mutating_topology() {
        let slot = ServerContextSlot::new();
        register_runtime(
            slot.clone(),
            "127.0.0.1:9000".parse().expect("valid addr"),
            "127.0.0.1:9000".to_string(),
            vec!["http://pool-0-{0...2}:9000/data/rustfs{0...1}".to_string()],
            CancellationToken::new(),
            PoolReloadHooks::default(),
        );
        let runtime = resolve_runtime(Some(&slot)).expect("runtime registered");

        let resp = handle_peer_pool_reload_signal(Some(&slot), PEER_OP_ROLLING_WAKEUP, "{}", false)
            .await
            .into_inner();
        assert!(resp.success, "rolling_wakeup must succeed: {:?}", resp.error_info);

        tokio::time::timeout(Duration::from_secs(1), runtime.rolling_activate_notify.notified())
            .await
            .expect("rolling_wakeup must release rolling_activate_notify immediately");
        assert_eq!(
            *runtime.active_volumes.read(),
            vec!["http://pool-0-{0...2}:9000/data/rustfs{0...1}".to_string()],
            "rolling_wakeup must never mutate active_volumes directly"
        );

        unregister_runtime(&slot);
    }

    #[tokio::test]
    async fn inbound_probe_from_restarting_prefix_peer_does_not_poison_rolling_expansion() {
        use crate::storage_api::site_replication::{Endpoint, Endpoints, PoolEndpoints};

        let make_pool = |pool_idx: i32, host_prefix: &str, local_host: &str| -> PoolEndpoints {
            let mut eps = Vec::new();
            for h in 0..3 {
                let host = format!("{host_prefix}-{h}");
                for d in 0..2 {
                    let mut ep =
                        Endpoint::try_from(format!("http://{host}:9000/data/rustfs{d}").as_str()).expect("valid test endpoint");
                    ep.is_local = host == local_host;
                    ep.pool_idx = pool_idx;
                    ep.set_idx = 0;
                    ep.disk_idx = h * 2 + d;
                    eps.push(ep);
                }
            }
            PoolEndpoints {
                legacy: false,
                set_count: 1,
                cmd_line: format!("http://{host_prefix}-{{0...2}}:9000/data/rustfs{{0...1}}"),
                drives_per_set: 6,
                endpoints: Endpoints::from(eps),
                platform: String::new(),
            }
        };

        let slot = ServerContextSlot::new();
        let expanded_vols = vec![
            "http://pool-0-{0...2}:9000/data/rustfs{0...1}".to_string(),
            "http://pool-1-{0...2}:9000/data/rustfs{0...1}".to_string(),
        ];
        register_runtime(
            slot.clone(),
            "127.0.0.1:9000".parse().expect("valid addr"),
            "127.0.0.1:9000".to_string(),
            expanded_vols,
            CancellationToken::new(),
            PoolReloadHooks::default(),
        );
        let runtime = resolve_runtime(Some(&slot)).expect("runtime registered");

        let pool0 = make_pool(0, "pool-0", "pool-0-0");
        let pool1 = make_pool(1, "pool-1", "pool-0-0");
        let expanded_eps = EndpointServerPools::from(vec![pool0.clone(), pool1]);
        let prefix_eps = EndpointServerPools::from(vec![pool0]);
        let prefix_fp = build_pool_topology_fingerprints(&prefix_eps, None, None).expect("prefix fp");
        *runtime.bootstrap_endpoints.write() = Some(expanded_eps);

        // Mark that this node observed live rolling expansion peers serving the prefix.
        runtime.rolling_expansion_observed.store(true, Ordering::Release);

        // An un-upgraded 1-pool peer restarts concurrently and sends PEER_OP_PROBE([pool-0]).
        let probe_req = PeerProbeRequest {
            config_file_path: None,
            sender_host: Some("pool-0-1:9000".to_string()),
            sender_effective_standard_parity: Some(prefix_fp[0].standard_parity),
            sender_effective_rrs_parity: Some(prefix_fp[0].rrs_parity),
            sender_erasure_set_drive_count: None,
            sender_active_pool_topologies: prefix_fp.clone(),
        };
        let payload = serde_json::to_string(&probe_req).expect("serialize probe");
        let resp = handle_peer_pool_reload_signal(Some(&slot), PEER_OP_PROBE, &payload, false)
            .await
            .into_inner();
        assert!(resp.success);
        assert!(
            runtime.startup_peer_drift_error.read().is_none(),
            "restarting 1-pool predecessor must not poison rolling-expansion node: {:?}",
            *runtime.startup_peer_drift_error.read()
        );

        // However, if a peer sends mismatched EC parity during rolling expansion, drift IS recorded.
        let mut bad_ec_req = probe_req;
        bad_ec_req.sender_effective_standard_parity = Some(prefix_fp[0].standard_parity + 1);
        let bad_payload = serde_json::to_string(&bad_ec_req).expect("serialize bad probe");
        let _ = handle_peer_pool_reload_signal(Some(&slot), PEER_OP_PROBE, &bad_payload, false).await;
        assert!(
            runtime.startup_peer_drift_error.read().is_some(),
            "genuine EC parity drift must still be caught during rolling expansion"
        );

        // Clearing startup drift upon store readiness removes any sticky error.
        clear_startup_peer_drift_error(&slot);
        assert!(runtime.startup_peer_drift_error.read().is_none());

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

    #[tokio::test(start_paused = true)]
    async fn startup_maintenance_read_error_fences_s3_writes_until_conclusive_none_clears_fence() {
        use std::sync::atomic::AtomicUsize;

        let slot = ServerContextSlot::new();
        register_test_runtime_for_cutover_fence(slot.clone());
        let runtime = resolve_runtime(Some(&slot)).expect("registered test runtime");

        // Simulate startup transient read failure -> fail-closed fence MUST be armed!
        set_write_fence(&runtime, STARTUP_FENCE, true);
        assert!(is_write_fence_active(&runtime));

        let slot_for_write = slot.clone();
        let mut s3_write = tokio::spawn(async move { wait_or_fence_s3_write_during_cutover(Some(&slot_for_write)).await });
        tokio::task::yield_now().await;
        assert!(!s3_write.is_finished(), "S3 write must wait while startup maintenance fence is armed");

        let attempts = Arc::new(AtomicUsize::new(0));
        let retry_attempts = Arc::clone(&attempts);
        let retry = tokio::spawn(run_startup_maintenance_reconcile_retry_with(
            runtime.clone(),
            Duration::from_millis(20),
            Duration::from_millis(80),
            move || {
                let retry_attempts = Arc::clone(&retry_attempts);
                async move {
                    let n = retry_attempts.fetch_add(1, Ordering::SeqCst) + 1;
                    if n == 1 {
                        Err(PoolReloadError::Internal("transient quorum read timeout".to_string()))
                    } else {
                        Ok(None)
                    }
                }
            },
        ));

        // After first failed attempt, fence must stay active.
        tokio::time::advance(Duration::from_millis(25)).await;
        tokio::task::yield_now().await;
        assert!(is_write_fence_active(&runtime), "fence must remain active after transient retry error");

        // After second attempt returns conclusive Ok(None), fence clears and S3 write unblocks.
        tokio::time::advance(Duration::from_millis(100)).await;
        retry.await.expect("startup maintenance retry task finishes");
        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        assert!(!is_write_fence_active(&runtime));
        assert!(
            (&mut s3_write).await.expect("S3 write task joins").is_ok(),
            "S3 write must unblock transparently once conclusive absence clears startup fence"
        );

        unregister_runtime(&slot);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn startup_maintenance_distinguishes_missing_from_empty_record() {
        let (_disks, _cfg, slot, runtime, store) = setup_isolated_pool_reload_fixture().await;
        set_write_fence(&runtime, STARTUP_FENCE, true);
        reconcile_startup_maintenance_state(&slot, &store).await;
        assert!(!is_write_fence_active(&runtime));

        crate::storage_api::pool_reload::save_config(store.clone(), POOL_MAINTENANCE_CONFIG_FILE, Vec::new())
            .await
            .expect("persist empty maintenance record");
        reconcile_startup_maintenance_state(&slot, &store).await;
        assert!(is_write_fence_active(&runtime), "an empty record must fence writes");
        let error = try_load_persisted_maintenance_state(&store)
            .await
            .expect_err("corrupt record");
        assert!(is_permanent_maintenance_reconcile_error(&error));
        unregister_runtime(&slot);
    }

    #[tokio::test]
    async fn resumed_peer_commit_accepts_repeated_fence_and_recovers_without_final_broadcast() {
        let slot = ServerContextSlot::new();
        register_test_runtime_for_cutover_fence(slot.clone());
        let runtime = resolve_runtime(Some(&slot)).expect("registered test runtime");
        let state = pending_cutover_for_test();
        let pending = state.pending_commit.as_ref().expect("pending cutover");
        let commit = PeerCommitRequest::resume(&state, pending, pending.target_generation, &pending.expected_topologies);
        arm_peer_commit_fence(&runtime, commit.commit_epoch);
        let next_epoch = state.epoch + 1;
        let payload = serde_json::to_string(&PeerSyncMaintenanceRequest { state }).expect("encode pending state");
        let reply = handle_peer_pool_reload_signal(Some(&slot), PEER_OP_SYNC_MAINTENANCE, &payload, false)
            .await
            .into_inner();
        assert!(reply.success, "retry after coordinator interruption must confirm the fence");
        assert!(is_write_fence_active(&runtime));
        apply_reconciled_maintenance_state(
            &runtime,
            Some(PoolMaintenanceState {
                epoch: next_epoch,
                ..Default::default()
            }),
        );
        assert!(!is_write_fence_active(&runtime), "durable convergence must release the fence");
        let stale = handle_peer_pool_reload_signal(Some(&slot), PEER_OP_SYNC_MAINTENANCE, &payload, false)
            .await
            .into_inner();
        assert!(!stale.success);
        assert!(!is_write_fence_active(&runtime));
        unregister_runtime(&slot);
    }

    #[tokio::test(start_paused = true)]
    async fn startup_maintenance_read_error_adopts_pending_commit_and_keeps_fence_active() {
        let slot = ServerContextSlot::new();
        register_test_runtime_for_cutover_fence(slot.clone());
        let runtime = resolve_runtime(Some(&slot)).expect("registered test runtime");

        set_write_fence(&runtime, STARTUP_FENCE, true);

        let released = runtime.cutover_fence_notify.notified();

        run_startup_maintenance_reconcile_retry_with(
            runtime.clone(),
            Duration::from_millis(10),
            Duration::from_millis(40),
            || async { Ok(Some(pending_cutover_for_test())) },
        )
        .await;

        assert!(
            futures::FutureExt::now_or_never(released).is_none(),
            "handoff must not wake waiting writers"
        );
        assert_eq!(runtime.maintenance.read().epoch, 7);
        assert!(runtime.maintenance.read().pending_commit.is_some());
        assert!(runtime.write_fences.load(Ordering::Acquire) & STARTUP_FENCE == 0);
        assert!(
            is_write_fence_active(&runtime),
            "fence must stay active when recovered maintenance state has pending_commit"
        );

        // Writes exceeding CUTOVER_WRITE_FENCE_WAIT must fail closed (never split-brain!).
        let fence_err = wait_or_fence_s3_write_during_cutover(Some(&slot))
            .await
            .expect_err("pending_commit must reject S3 writes fail-closed");
        assert!(fence_err.contains("fenced"));

        unregister_runtime(&slot);
    }

    #[tokio::test(start_paused = true)]
    async fn startup_maintenance_reconcile_preserves_newer_live_epoch_fence_and_stops_on_corrupt_json() {
        use std::sync::atomic::AtomicUsize;

        let slot = ServerContextSlot::new();
        register_test_runtime_for_cutover_fence(slot.clone());
        let runtime = resolve_runtime(Some(&slot)).expect("registered test runtime");

        // 1. Corrupt persisted JSON fails closed and stops retrying immediately.
        set_write_fence(&runtime, STARTUP_FENCE, true);
        let corrupt_attempts = Arc::new(AtomicUsize::new(0));
        let ca = Arc::clone(&corrupt_attempts);
        run_startup_maintenance_reconcile_retry_with(
            runtime.clone(),
            Duration::from_millis(10),
            Duration::from_millis(40),
            move || {
                let ca = Arc::clone(&ca);
                async move {
                    ca.fetch_add(1, Ordering::SeqCst);
                    Err(PoolReloadError::Internal(INVALID_MAINTENANCE_RECORD.into()))
                }
            },
        )
        .await;
        assert_eq!(corrupt_attempts.load(Ordering::SeqCst), 1);
        assert!(
            is_write_fence_active(&runtime),
            "corrupt pool-maintenance.json must stay failed-closed without spinning forever"
        );

        // A joining peer may have no pending record when the commit RPC arrives.
        let released = runtime.cutover_fence_notify.notified();
        arm_peer_commit_fence(&runtime, 12);
        assert!(futures::FutureExt::now_or_never(released).is_none());
        assert_eq!(runtime.write_fences.load(Ordering::Acquire), CUTOVER_FENCE);
        for candidate_epoch in [9u64, 12u64] {
            apply_reconciled_maintenance_state(
                &runtime,
                Some(PoolMaintenanceState {
                    active: true,
                    epoch: candidate_epoch,
                    pending_commit: None,
                    ..Default::default()
                }),
            );
            assert_eq!(runtime.maintenance.read().epoch, 12);
            assert!(
                runtime.write_fences.load(Ordering::Acquire) & CUTOVER_FENCE != 0,
                "equal/lower-epoch reconcile ({candidate_epoch}) must never disarm active PEER_OP_COMMIT cutover fence"
            );
        }
        apply_reconciled_maintenance_state(&runtime, None);
        assert!(
            runtime.write_fences.load(Ordering::Acquire) & CUTOVER_FENCE != 0,
            "None reconcile when local.epoch > 0 must never disarm active PEER_OP_COMMIT cutover fence"
        );

        // A live epoch ends startup retries without another read.
        set_write_fence(&runtime, CUTOVER_FENCE, false);
        set_write_fence(&runtime, STARTUP_FENCE, true);
        *runtime.maintenance.write() = PoolMaintenanceState {
            active: false,
            epoch: 15,
            pending_commit: None,
            ..Default::default()
        };
        run_startup_maintenance_reconcile_retry_with(
            runtime.clone(),
            Duration::from_millis(5),
            Duration::from_millis(20),
            || async { panic!("load_state must not be called once live epoch > 0 took over") },
        )
        .await;
        assert!(
            !is_write_fence_active(&runtime),
            "startup_reconcile_fence must clear once live epoch > 0 takes over"
        );

        unregister_runtime(&slot);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn enter_pool_maintenance_fails_closed_on_transient_read_error_without_regressing_epoch_or_wedging_fence() {
        let _fault_guard = ResetPersistFaultGuard;
        let (_disk_dirs, _cfg_dir, slot, runtime, store) = setup_isolated_pool_reload_fixture().await;

        // Persist authoritative `epoch = 6` with an active `pending_commit` barrier on disk.
        let persisted_before = PoolMaintenanceState {
            epoch: 6,
            active: true,
            mode: Some(TopologyReloadMode::Expand),
            pending_commit: Some(PendingReloadCommit {
                target_generation: 2,
                target_volumes: runtime.active_volumes.read().clone(),
                mode: TopologyReloadMode::Expand,
                unacknowledged_peers: vec!["127.0.0.1:19999".to_string()],
                started_at: now_rfc3339(),
                persist_config: false,
                expected_topologies: Vec::new(),
            }),
            ..Default::default()
        };
        windows::save(&store, &persisted_before, Some(0), None)
            .await
            .expect("persist epoch=6 pending_commit");

        // The window read fails transiently while writes are healthy.
        *runtime.maintenance.write() = PoolMaintenanceState::default();
        set_write_fence(&runtime, STARTUP_FENCE, true);
        TEST_FORCE_READ_MAINTENANCE_ERROR.store(true, Ordering::SeqCst);

        let err = enter_maintenance(
            Some(&slot),
            EnterMaintenanceRequest {
                mode: TopologyReloadMode::Expand,
                reason: Some("transient read fault test".to_string()),
                config_file_path: None,
            },
            "unit-test".to_string(),
        )
        .await
        .expect_err("enter_maintenance must fail closed on transient persisted read error");
        assert!(matches!(err, PoolReloadError::Internal(_)));
        assert_eq!(
            runtime.maintenance.read().epoch,
            0,
            "local epoch must not advance to 1 on unreadable store"
        );

        // Clear read fault: on-disk `epoch = 6` and `pending_commit` MUST still be intact!
        TEST_FORCE_READ_MAINTENANCE_ERROR.store(false, Ordering::SeqCst);
        let on_disk = try_load_persisted_maintenance_state(&store)
            .await
            .expect("read recovered store")
            .expect("persisted maintenance state intact");
        assert_eq!(on_disk.epoch, 6, "enter_maintenance must never overwrite higher epoch with epoch=1");
        assert!(on_disk.pending_commit.is_some(), "pending_commit barrier must remain intact on disk");

        // Recovery transfers the startup fence to the pending cutover.
        reconcile_maintenance_state_from_store_checked(&runtime, &store)
            .await
            .expect("reconcile recovers");
        assert_eq!(runtime.maintenance.read().epoch, 6);
        assert_eq!(runtime.write_fences.load(Ordering::Acquire), CUTOVER_FENCE);

        unregister_runtime(&slot);
    }
}
