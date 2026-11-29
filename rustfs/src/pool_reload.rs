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
//!    in-memory topology unchanged and pins/hashes the on-disk config file.
//! 2. Stage updated pool configuration (editing `/etc/default/rustfs` or
//!    `RUSTFS_CONFIG_FILE` and/or starting new pool nodes).
//! 3. Run Config Check (`check_pool_config`) and Preflight Check
//!    (`preflight_pool_reload`) to validate syntax, erasure stripes, storage
//!    classes, decommission completion, disk format / deployment ID
//!    compatibility, peer reachability, clock skew, and OS file descriptor
//!    limits.
//! 4. Exit Maintenance Mode & Hot-Reload (`exit_maintenance` / `hot_reload_pools`
//!    / Linux `SIGHUP`), performing atomic RCU topology cutover without closing
//!    listeners or restarting the process — or abort cleanly leaving the locked
//!    configuration untouched.

use crate::runtime_sources::{
    AppContext, ServerContextSlot, current_app_context, current_endpoints_handle, current_notification_system,
    replace_global_app_context,
};
use crate::storage_api::pool_reload::{
    CandidateDiskFormatState, CandidateDiskProbeReport, ECStore, EndpointServerPools, NotificationSys, PeerRestClient,
    PoolGeometrySummary, SetupType, StorageError, TopologyDiff, TopologyReloadMode, TopologyTransitionKind,
    analyze_topology_transition, delete_config, get_global_notification_sys, has_decommission_target_fence_fleet_proof,
    read_config, refresh_heal_topology_fingerprint, save_config, summarize_endpoint_pools,
    trigger_fleet_capability_probe_refresh,
};
use futures_util::future::join_all;
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
use rustfs_protos::proto_gen::node_service::SignalServiceResponse;
use rustfs_utils::XHost;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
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

const PEER_RPC_TIMEOUT: Duration = Duration::from_secs(15);
const PEER_COMMIT_TIMEOUT: Duration = Duration::from_secs(60);
const CLOCK_SKEW_WARN_MS: i64 = 3_000;
const CLOCK_SKEW_FAIL_MS: i64 = 15_000;
const MIN_HARD_NOFILE: u64 = 1_024;
const RECOMMENDED_NOFILE: u64 = 65_536;

/// Optional host-lifecycle callbacks (e.g. systemd `RELOADING=1` / `READY=1`)
/// injected by the composition layer so `pool_reload` stays in the `infra` layer.
#[derive(Clone, Default)]
pub(crate) struct PoolReloadHooks {
    pub(crate) on_reload_begin: Option<Arc<dyn Fn() + Send + Sync>>,
    pub(crate) on_reload_end: Option<Arc<dyn Fn() + Send + Sync>>,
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

/// Persisted and in-memory cluster pool maintenance state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolMaintenanceState {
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
    #[serde(default)]
    pub locked_volumes: Vec<String>,
    #[serde(default)]
    pub locked_pools: Vec<PoolGeometrySummary>,
    pub locked_topology_generation: u64,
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
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PeerProbeRequest {
    #[serde(default)]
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

/// Holds an advisory shared file lock (`flock(LOCK_SH | LOCK_NB)`) on the server
/// configuration file while Maintenance Mode is active on Unix hosts.
struct MaintenanceConfigFileLock {
    #[cfg(unix)]
    _file: std::fs::File,
}

impl MaintenanceConfigFileLock {
    fn acquire(path: &Path) -> Option<Self> {
        #[cfg(unix)]
        {
            let file = std::fs::OpenOptions::new().read(true).open(path).ok()?;
            // Shared non-blocking lock marks the config file as pinned by this
            // maintenance session without blocking editors that read/replace it.
            rustix::fs::flock(&file, rustix::fs::FlockOperation::NonBlockingLockShared).ok()?;
            Some(Self { _file: file })
        }
        #[cfg(not(unix))]
        {
            path.exists().then_some(Self {})
        }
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
    shutdown_token: CancellationToken,
    hooks: PoolReloadHooks,
    active_volumes: SyncRwLock<Vec<String>>,
    maintenance: SyncRwLock<PoolMaintenanceState>,
    config_file_lock: SyncMutex<Option<MaintenanceConfigFileLock>>,
    reload_gate: AsyncMutex<()>,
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
        let rlim = rustix::process::getrlimit(rustix::process::Resource::Nofile);
        (rlim.current, rlim.maximum)
    }
    #[cfg(not(unix))]
    {
        (None, None)
    }
}

fn resolve_default_config_file_path(explicit: Option<&str>) -> Option<PathBuf> {
    if let Some(path) = explicit.map(str::trim).filter(|p| !p.is_empty()) {
        return Some(PathBuf::from(path));
    }
    if let Ok(env_path) = std::env::var(ENV_RUSTFS_CONFIG_FILE) {
        let trimmed = env_path.trim();
        if !trimmed.is_empty() {
            return Some(PathBuf::from(trimmed));
        }
    }
    let default_path = PathBuf::from(DEFAULT_LINUX_CONFIG_FILE);
    if default_path.exists() {
        return Some(default_path);
    }
    None
}

fn hash_file_if_exists(path: &Path) -> (bool, Option<String>) {
    match std::fs::read(path) {
        Ok(bytes) => (true, Some(sha256_hex(&bytes))),
        Err(_) => (false, None),
    }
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
    // Strip trailing unquoted `# comment`.
    let value = match trimmed.find(" #") {
        Some(idx) => trimmed[..idx].trim_end(),
        None => trimmed,
    };
    Ok(value.to_string())
}

/// Parse a Linux systemd `EnvironmentFile` (e.g. `/etc/default/rustfs`) into a
/// sanitized [`ParsedEnvConfig`] without storing raw credentials.
pub(crate) fn parse_env_config_content(content: &str, path: Option<&Path>) -> Result<ParsedEnvConfig, String> {
    let mut vars: HashMap<String, String> = HashMap::new();
    let mut warnings = Vec::new();
    let mut logical_lines: Vec<(usize, String)> = Vec::new();
    let mut pending = String::new();
    let mut start_line = 1usize;

    for (idx, line) in content.lines().enumerate() {
        let line_no = idx + 1;
        let trimmed = line.trim();
        if pending.is_empty() {
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            start_line = line_no;
        }
        if let Some(continued) = trimmed.strip_suffix('\\') {
            pending.push_str(continued);
            pending.push(' ');
        } else {
            pending.push_str(trimmed);
            logical_lines.push((start_line, std::mem::take(&mut pending)));
        }
    }
    if !pending.is_empty() {
        logical_lines.push((start_line, pending));
    }

    for (line_no, line) in logical_lines {
        let stripped = line.strip_prefix("export ").map_or(line.as_str(), str::trim_start);
        let Some((raw_key, raw_val)) = stripped.split_once('=') else {
            return Err(format!("invalid configuration syntax at line {line_no}: expected KEY=VALUE"));
        };
        let key = raw_key.trim();
        if key.is_empty() || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
            return Err(format!("invalid environment key `{key}` at line {line_no}"));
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

    let access_key_sha256 = vars
        .get("RUSTFS_ACCESS_KEY")
        .or_else(|| vars.get("MINIO_ROOT_USER"))
        .filter(|v| !v.is_empty())
        .map(|v| sha256_hex(v.as_bytes()));
    let secret_key_sha256 = vars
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
        access_key_sha256,
        secret_key_sha256,
        parse_warnings: warnings,
    })
}

fn read_and_parse_config_file(path: &Path) -> Result<ParsedEnvConfig, String> {
    let content =
        std::fs::read_to_string(path).map_err(|err| format!("failed to read configuration file `{}`: {err}", path.display()))?;
    parse_env_config_content(&content, Some(path))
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
        shutdown_token,
        hooks,
        active_volumes: SyncRwLock::new(initial_volumes),
        maintenance: SyncRwLock::new(PoolMaintenanceState::default()),
        config_file_lock: SyncMutex::new(None),
        reload_gate: AsyncMutex::new(()),
    });

    let mut reg = RUNTIME_REGISTRY.write();
    reg.by_slot.insert(slot_key, runtime);
    reg.latest_slot_key = Some(slot_key);
}

/// Remove a server runtime on shutdown.
#[allow(dead_code)]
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

/// Check whether pool maintenance mode is currently active for the given server
/// slot, returning its active [`TopologyReloadMode`] if so.
pub(crate) fn active_maintenance_mode_for_slot(slot: Option<&Arc<ServerContextSlot>>) -> Option<TopologyReloadMode> {
    let rt = resolve_runtime(slot).ok()?;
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
        Ok(bytes) => serde_json::from_slice(&bytes).ok(),
        Err(_) => None,
    }
}

async fn save_persisted_maintenance_state(store: &Arc<ECStore>, state: &PoolMaintenanceState) -> Result<(), PoolReloadError> {
    let payload = serde_json::to_vec(state)
        .map_err(|err| PoolReloadError::Internal(format!("failed to serialize pool maintenance state: {err}")))?;
    save_config(store.clone(), POOL_MAINTENANCE_CONFIG_FILE, payload)
        .await
        .map_err(|err| PoolReloadError::Internal(format!("failed to persist pool maintenance state: {err}")))
}

async fn clear_persisted_maintenance_state(store: &Arc<ECStore>) {
    if let Err(err) = delete_config(store.clone(), POOL_MAINTENANCE_CONFIG_FILE).await
        && !matches!(err, StorageError::ConfigNotFound | StorageError::FileNotFound)
    {
        warn!(
            event = EVENT_POOL_MAINTENANCE_STATE,
            component = LOG_COMPONENT_POOL_RELOAD,
            subsystem = LOG_SUBSYSTEM_MAINTENANCE,
            state = "delete_persisted_state_warning",
            error = %err,
            "Failed to remove persisted pool maintenance state file"
        );
    }
}

/// Build authenticated peer clients for all unique non-local hosts referenced in
/// `endpoints`, reusing live clients from `NotificationSys` when available.
fn build_peer_clients_for_endpoints(
    endpoints: &EndpointServerPools,
    notification_sys: Option<&Arc<NotificationSys>>,
) -> Vec<(String, PeerRestClient)> {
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
                clients.push((host_port, existing));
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
                clients.push((host_port, PeerRestClient::new(xhost, grid_host)));
            }
        }
    }
    clients
}

fn local_probe_response(runtime: &PoolReloadRuntime, config_file_override: Option<&str>) -> PeerProbeResponse {
    let state = runtime.maintenance.read().clone();
    let store_gen = resolve_store(runtime).map_or(0, |s| s.topology_generation());
    let cfg_path = resolve_default_config_file_path(config_file_override.or(state.config_file_path.as_deref()));
    let (config_file_path, config_sha256, candidate_volumes) = match cfg_path {
        Some(path) if path.exists() => match read_and_parse_config_file(&path) {
            Ok(parsed) => (parsed.config_file_path, parsed.config_sha256, parsed.volumes),
            Err(_) => {
                let (_, sha) = hash_file_if_exists(&path);
                (Some(path.display().to_string()), sha, Vec::new())
            }
        },
        Some(path) => (Some(path.display().to_string()), None, Vec::new()),
        None => (None, None, Vec::new()),
    };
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
    let payload = match serde_json::to_string(&PeerSyncMaintenanceRequest { state: state.clone() }) {
        Ok(p) => p,
        Err(err) => return vec![("local".to_string(), Err(err.to_string()))],
    };

    let futs = peers.into_iter().map(|(host, client)| {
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
    join_all(futs).await
}

/// Return current cluster maintenance status, locked in-memory topology, and
/// on-disk configuration drift status.
pub(crate) async fn get_maintenance_status(
    slot: Option<&Arc<ServerContextSlot>>,
) -> Result<PoolMaintenanceStatusResponse, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let store = resolve_store(&runtime)?;
    let endpoints = resolve_active_endpoints(&store);
    let pool_meta = store.pool_meta.read().await.clone();

    // Hydrate in-memory maintenance state from durable cluster config if inactive locally.
    {
        let locally_active = runtime.maintenance.read().active;
        if !locally_active
            && let Some(persisted) = load_persisted_maintenance_state(&store).await
            && persisted.active
        {
            *runtime.maintenance.write() = persisted;
        }
    }

    let state = runtime.maintenance.read().clone();
    let cfg_path = resolve_default_config_file_path(state.config_file_path.as_deref());
    let (config_file_exists, current_config_sha256) = match &cfg_path {
        Some(path) => hash_file_if_exists(path),
        None => (false, None),
    };
    let config_file_changed = state.active
        && state.baseline_config_sha256.is_some()
        && current_config_sha256.is_some()
        && state.baseline_config_sha256 != current_config_sha256;
    let config_file_locked = runtime.config_file_lock.lock().is_some();

    let active_volumes = active_volumes_from_runtime(&runtime, &endpoints);
    let active_pools = summarize_endpoint_pools(&endpoints, Some(&pool_meta));
    let local_gen = store.topology_generation();

    let mut peers = vec![PeerMaintenanceStatus {
        endpoint: runtime.server_address.clone(),
        is_local: true,
        reachable: true,
        maintenance_active: state.active,
        config_file_path: cfg_path.as_ref().map(|p| p.display().to_string()),
        config_sha256: current_config_sha256.clone(),
        topology_generation: local_gen,
        error: None,
    }];

    let notification_sys = current_notification_system().or_else(get_global_notification_sys);
    let remote_clients = build_peer_clients_for_endpoints(&endpoints, notification_sys.as_ref());
    if !remote_clients.is_empty() {
        let probe_req = serde_json::to_string(&PeerProbeRequest {
            config_file_path: state.config_file_path.clone(),
        })
        .unwrap_or_else(|_| "{}".to_string());
        let futs = remote_clients.into_iter().map(|(host, client)| {
            let probe_req = probe_req.clone();
            async move {
                match timeout(PEER_RPC_TIMEOUT, client.pool_reload_signal(PEER_OP_PROBE, &probe_req, true)).await {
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
                }
            }
        });
        peers.extend(join_all(futs).await);
    }

    let can_exit_maintenance = state.active && state.last_check_passed.unwrap_or(false);
    let ready_for_hot_reload = state.active && state.last_preflight_ready.unwrap_or(false);

    Ok(PoolMaintenanceStatusResponse {
        active: state.active,
        mode: state.mode,
        entered_at: state.entered_at,
        entered_by: state.entered_by,
        reason: state.reason,
        config_locked: state.config_locked,
        config_file_path: cfg_path.map(|p| p.display().to_string()).or(state.config_file_path),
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
    let _gate = runtime.reload_gate.lock().await;
    let store = resolve_store(&runtime)?;
    let endpoints = resolve_active_endpoints(&store);

    if endpoints.legacy() {
        return Err(PoolReloadError::InvalidArgument(
            "pool maintenance hot-reload is not supported on legacy single-drive deployments".to_string(),
        ));
    }

    if runtime.maintenance.read().active {
        let current_mode = runtime.maintenance.read().mode;
        if current_mode == Some(req.mode) {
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

    let cfg_path = resolve_default_config_file_path(req.config_file_path.as_deref());
    let (baseline_sha, file_lock) = match &cfg_path {
        Some(path) => {
            let (exists, sha) = hash_file_if_exists(path);
            let lock = if exists {
                MaintenanceConfigFileLock::acquire(path)
            } else {
                None
            };
            (sha, lock)
        }
        None => (None, None),
    };

    let next_state = PoolMaintenanceState {
        active: true,
        mode: Some(req.mode),
        entered_at: Some(now_rfc3339()),
        entered_by: Some(actor.clone()),
        reason: req.reason.clone().filter(|r| !r.trim().is_empty()),
        config_locked: true,
        config_file_path: cfg_path.as_ref().map(|p| p.display().to_string()),
        baseline_config_sha256: baseline_sha,
        locked_volumes: active_volumes,
        locked_pools: active_pools,
        locked_topology_generation: store.topology_generation(),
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
        mode = req.mode.as_str(),
        actor = %actor,
        topology_generation = store.topology_generation(),
        "Entered pool maintenance mode with active configuration locked in memory"
    );

    drop(_gate);
    get_maintenance_status(slot).await
}

fn resolve_candidate_config(
    runtime: &PoolReloadRuntime,
    volumes: Option<&[String]>,
    volumes_spec: Option<&str>,
    config_file_path: Option<&str>,
) -> Result<ParsedEnvConfig, String> {
    if let Some(vols) = volumes {
        let cleaned: Vec<String> = vols
            .iter()
            .flat_map(|entry| split_volumes_spec(entry).unwrap_or_else(|_| vec![entry.trim().to_string()]))
            .filter(|v| !v.is_empty())
            .collect();
        if !cleaned.is_empty() {
            return Ok(ParsedEnvConfig {
                source: "inline_volumes".to_string(),
                config_file_path: config_file_path
                    .map(ToOwned::to_owned)
                    .or_else(|| runtime.maintenance.read().config_file_path.clone()),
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
            config_file_path: config_file_path
                .map(ToOwned::to_owned)
                .or_else(|| runtime.maintenance.read().config_file_path.clone()),
            config_sha256: Some(sha256_hex(spec.as_bytes())),
            volumes: parsed,
            ..Default::default()
        });
    }

    let state_path = runtime.maintenance.read().config_file_path.clone();
    let cfg_path = resolve_default_config_file_path(config_file_path.or(state_path.as_deref())).ok_or_else(|| {
        "no candidate volumes provided and no configuration file found (set RUSTFS_CONFIG_FILE, edit /etc/default/rustfs, or pass volumes/volumesSpec)"
            .to_string()
    })?;
    read_and_parse_config_file(&cfg_path)
}

struct EvaluatedConfigCheck {
    report: PoolConfigCheckReport,
    parsed_endpoints: Option<(EndpointServerPools, SetupType)>,
    candidate: Option<ParsedEnvConfig>,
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
    let candidate = match resolve_candidate_config(
        runtime,
        req.volumes.as_deref(),
        req.volumes_spec.as_deref(),
        req.config_file_path.as_deref(),
    ) {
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
                    details: cfg.parse_warnings.clone(),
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
            config_file_path: req.config_file_path.clone(),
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

    // 2. Endpoint syntax, brace expansion, scheme consistency, and duplicate detection.
    let parsed_endpoints = match EndpointServerPools::from_volumes(&runtime.server_address, candidate.volumes.clone()).await {
        Ok((eps, setup_type)) => {
            let mut ep_errors = Vec::new();
            if eps.legacy() {
                ep_errors.push("legacy single-drive configuration does not support zero-downtime pool hot-reload".to_string());
            }
            let mut schemes = BTreeSet::new();
            let mut seen_endpoints = BTreeSet::new();
            for pool in eps.as_ref() {
                for ep in pool.endpoints.as_ref() {
                    let scheme = ep.url.scheme();
                    if !scheme.is_empty() {
                        schemes.insert(scheme.to_string());
                    }
                    let canonical = format!("{}{}", ep.host_port(), ep.get_file_path());
                    if !seen_endpoints.insert(canonical.clone()) {
                        ep_errors.push(format!("duplicate storage endpoint detected: `{canonical}`"));
                    }
                }
            }
            if schemes.len() > 1 {
                ep_errors.push(format!(
                    "mixed HTTP/HTTPS endpoint schemes are not allowed across storage pools ({})",
                    schemes.into_iter().collect::<Vec<_>>().join(", ")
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
                        "Ensure every pool uses consistent http/https scheme, valid brace expansion, and unique host+path drives."
                            .to_string(),
                    ),
                    details: ep_errors,
                });
                None
            } else {
                let total_drives: usize = eps.as_ref().iter().map(|p| p.endpoints.as_ref().len()).sum();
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

    // 3. Topology transition, pool order, and decommission completion validation.
    let mut diff_opt = None;
    let mut transition_kind = TopologyTransitionKind::Invalid;

    if let Some((ref target_eps, _)) = parsed_endpoints {
        let diff = analyze_topology_transition(&current_endpoints, target_eps, &pool_meta, active_mode);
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
                    "Keep existing pool ordering unchanged; append new pools for expansion or remove only fully decommissioned pools."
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

        // 4. Erasure stripe geometry & storage class parity validation.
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
            }
            if pool.drives_per_set > 1 && pool.drives_per_set < 4 {
                stripe_errors.push(format!(
                    "pool {} (`{}`) has {} drives per erasure set; minimum for erasure coding is 4",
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
        if let Err(err) = ECStore::validate_startup_storage_class(target_eps) {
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

        // 5. Local mount & filesystem compatibility check for local drives on this host.
        let mut fs_errors = Vec::new();
        let mut fs_warnings = Vec::new();
        let mut local_paths_checked = 0usize;
        for pool in target_eps.as_ref() {
            for ep in pool.endpoints.as_ref() {
                if !ep.is_local {
                    continue;
                }
                local_paths_checked += 1;
                let path = ep.get_file_path();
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
        }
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

        // 6. Auxiliary env-file settings (TLS path, non-hot-reloadable bind address warning).
        let mut aux_errors = Vec::new();
        let mut aux_warnings = Vec::new();
        let uses_https = target_eps
            .as_ref()
            .iter()
            .any(|p| p.endpoints.as_ref().iter().any(|ep| ep.url.scheme() == "https"));
        if uses_https
            && let Some(tls_dir) = candidate.tls_path.as_deref().filter(|p| !p.is_empty())
            && !Path::new(tls_dir).exists()
        {
            aux_errors.push(format!("configured RUSTFS_TLS_PATH `{tls_dir}` does not exist on this node"));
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

/// Phase 3a: Validate candidate configuration file / volumes, pool ordering,
/// erasure stripes, storage class parity, local paths, and decommission rules.
pub(crate) async fn check_pool_config(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolConfigCheckRequest,
) -> Result<PoolConfigCheckReport, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let store = resolve_store(&runtime)?;
    let evaluated = evaluate_pool_config_internal(&runtime, &store, &req).await;

    {
        let mut state = runtime.maintenance.write();
        state.last_check_at = Some(evaluated.report.checked_at.clone());
        state.last_check_passed = Some(evaluated.report.valid);
        if !evaluated.report.valid {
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
    let store = resolve_store(&runtime)?;
    let evaluated = evaluate_pool_config_internal(
        &runtime,
        &store,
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
            status: CheckSeverity::Pass,
            summary: format!(
                "Maintenance mode is active ({}) with active topology locked at generation {}",
                maintenance_state.mode.map_or("unknown", TopologyReloadMode::as_str),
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
    let local_probe = local_probe_response(&runtime, req.config_file_path.as_deref());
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
        let total_drives = evaluated
            .parsed_endpoints
            .as_ref()
            .map_or(0usize, |(eps, _)| eps.as_ref().iter().map(|p| p.endpoints.as_ref().len()).sum());
        let min_needed = MIN_HARD_NOFILE.max((total_drives as u64).saturating_mul(32));
        if soft < min_needed {
            let msg = format!(
                "process RLIMIT_NOFILE soft limit ({soft}) is below minimum required ({min_needed}) for {total_drives} drives"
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

    // 4. Peer reachability, version/clock-skew, and cross-node config consistency.
    if let Some((ref target_eps, _)) = evaluated.parsed_endpoints {
        let notification_sys = current_notification_system().or_else(get_global_notification_sys);
        let remote_peers = build_peer_clients_for_endpoints(target_eps, notification_sys.as_ref());
        if !remote_peers.is_empty() {
            let local_now_ms = now_unix_ms();
            let local_version = local_probe.version.clone();
            let expected_volumes = evaluated.report.candidate_volumes.clone();
            let used_config_file = evaluated
                .candidate
                .as_ref()
                .is_some_and(|c| c.source.starts_with("config_file"));
            let expected_sha = evaluated.report.config_sha256.clone();
            let probe_req = serde_json::to_string(&PeerProbeRequest {
                config_file_path: req.config_file_path.clone().or(maintenance_state.config_file_path.clone()),
            })
            .unwrap_or_else(|_| "{}".to_string());

            let futs = remote_peers.into_iter().map(|(host, client)| {
                let probe_req = probe_req.clone();
                let expected_volumes = expected_volumes.clone();
                let expected_sha = expected_sha.clone();
                async move {
                    match timeout(PEER_RPC_TIMEOUT, client.pool_reload_signal(PEER_OP_PROBE, &probe_req, true)).await {
                        Ok(Ok(Some(raw))) => match serde_json::from_str::<PeerProbeResponse>(&raw) {
                            Ok(resp) => {
                                let skew = (resp.unix_time_ms - local_now_ms).abs();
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
                    }
                }
            });

            let remote_results = join_all(futs).await;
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
        if let Some(ref diff) = evaluated.report.diff
            && diff.errors.is_empty()
        {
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
                        "Verify new drives are empty/unformatted (not from another cluster), mounted with free capacity/inodes, and surviving sets maintain quorum."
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
    }

    let ready = errors.is_empty() && evaluated.report.valid;
    let can_exit_maintenance = evaluated.report.can_exit_maintenance && maintenance_state.active;
    let ready_for_hot_reload = ready && maintenance_state.active;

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

    {
        let mut state = runtime.maintenance.write();
        state.last_check_at = Some(evaluated.report.checked_at.clone());
        state.last_check_passed = Some(evaluated.report.valid);
        state.last_preflight_at = Some(checked_at.clone());
        state.last_preflight_ready = Some(ready_for_hot_reload);
        state.last_error = errors.first().cloned();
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
) -> Result<(u64, u64, usize, usize, Vec<PeerReloadResult>), PoolReloadError> {
    let previous_generation = store.topology_generation();
    let previous_pool_count = store.pools.len();
    let app_context = resolve_app_context(runtime)?;

    if let Some(ref on_begin) = runtime.hooks.on_reload_begin {
        on_begin();
    }

    let fingerprint = crate::storage::rpc::node_service::heal::heal_topology_fingerprint(&target_endpoints).ok();
    let joining_results = Arc::new(AsyncMutex::new(Vec::new()));
    let joining_results_ref = joining_results.clone();
    let outcome_res = store
        .prepare_and_commit_topology_reload_with_barrier(
            runtime.server_addr,
            target_endpoints.clone(),
            target_setup_type,
            mode,
            runtime.shutdown_token.clone(),
            fingerprint,
            || async move {
                if mode != TopologyReloadMode::Expand || joining_peers.is_empty() {
                    return Ok(());
                }
                let Some(payload) = joining_commit_payload else {
                    return Ok(());
                };
                let futs = joining_peers
                    .into_iter()
                    .map(|(host, client)| send_peer_commit(host, client, payload.clone()));
                let results = join_all(futs).await;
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
        )
        .await;

    let outcome = match outcome_res {
        Ok(outcome) => outcome,
        Err(err) => {
            if let Some(ref on_end) = runtime.hooks.on_reload_end {
                on_end();
            }
            return Err(PoolReloadError::Internal(format!("live topology hot-reload failed: {err}")));
        }
    };

    // Atomically swap AppContext (which also rebinds IAM's ObjectStore via ArcSwap)
    // and refresh the per-server + global heal topology fingerprint caches.
    let updated_ctx = Arc::new(app_context.with_swapped_store(outcome.store.clone()));
    let _ = runtime.server_ctx.swap_app_context(updated_ctx.clone());
    let _ = replace_global_app_context(updated_ctx);
    let _ = refresh_heal_topology_fingerprint(runtime.server_ctx.heal_topology_fingerprint(), target_endpoints.clone()).await;
    *runtime.active_volumes.write() = new_volumes;

    if let Some(ref on_end) = runtime.hooks.on_reload_end {
        on_end();
    }

    let joining_peer_results = joining_results.lock().await.clone();
    Ok((
        previous_generation,
        outcome.generation,
        previous_pool_count,
        outcome.new_pool_count,
        joining_peer_results,
    ))
}

async fn send_peer_commit(host: String, client: PeerRestClient, commit_payload: String) -> PeerReloadResult {
    match timeout(PEER_COMMIT_TIMEOUT, client.pool_reload_signal(PEER_OP_COMMIT, &commit_payload, false)).await {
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
            success: true,
            generation: None,
            error: None,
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

async fn execute_hot_reload_locked(
    runtime: &Arc<PoolReloadRuntime>,
    mode_override: Option<TopologyReloadMode>,
    volumes: Option<Vec<String>>,
    volumes_spec: Option<String>,
    config_file_path: Option<String>,
    require_maintenance: bool,
    actor: &str,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    let store = resolve_store(runtime)?;
    let maintenance_state = runtime.maintenance.read().clone();

    if require_maintenance && !maintenance_state.active {
        return Err(PoolReloadError::PreconditionFailed(
            "cluster is not in pool maintenance mode; enter maintenance mode and run preflight before hot-reloading".to_string(),
        ));
    }

    let preflight = preflight_pool_reload_unlocked(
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

    // No-op topology: exit maintenance cleanly without mutating pools.
    if transition_kind == TopologyTransitionKind::Noop {
        let mut next_state = runtime.maintenance.read().clone();
        next_state.active = false;
        next_state.config_locked = false;
        next_state.mode = None;
        next_state.last_error = None;
        *runtime.maintenance.write() = next_state.clone();
        *runtime.config_file_lock.lock() = None;
        clear_persisted_maintenance_state(&store).await;
        let _ = sync_maintenance_to_peers(&current_endpoints, &next_state).await;

        let pool_meta = store.pool_meta.read().await.clone();
        let active_pools = summarize_endpoint_pools(&current_endpoints, Some(&pool_meta));
        return Ok(PoolHotReloadResponse {
            reloaded: false,
            aborted: false,
            maintenance_exited: true,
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
            message: "Exited maintenance mode; active topology was already up to date.".to_string(),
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
    let mut remote_peers = build_peer_clients_for_endpoints(&target_endpoints, notification_sys.as_ref());
    let commit_payload = serde_json::to_string(&PeerCommitRequest {
        mode: reload_mode,
        volumes: candidate_volumes.clone(),
    })
    .map_err(|err| PoolReloadError::Internal(format!("failed to serialize peer commit payload: {err}")))?;

    let mut peer_results = Vec::with_capacity(remote_peers.len() + 1);

    // Ensure the elected pool.bin bootstrap writer (first endpoint of target pool 0)
    // commits first so non-writer nodes and newly joining pools observe the updated
    // durable `pool.bin` without waiting or deadlocking.
    if !local_is_elected_writer
        && let Some(elected_host) = target_endpoints
            .as_ref()
            .first()
            .and_then(|pool| pool.endpoints.as_ref().first())
            .map(|ep| ep.host_port())
        && let Some(pos) = remote_peers.iter().position(|(host, _)| host == &elected_host)
    {
        let (host, client) = remote_peers.remove(pos);
        let writer_result = send_peer_commit(host, client, commit_payload.clone()).await;
        if !writer_result.success {
            return Err(PoolReloadError::Internal(format!(
                "elected pool metadata writer `{}` failed to commit hot-reload: {}",
                writer_result.endpoint,
                writer_result.error.as_deref().unwrap_or("unknown error")
            )));
        }
        peer_results.push(writer_result);
    }

    // When expanding from the elected writer, activate all newly joining standby
    // peers inside the two-phase barrier AFTER `pool.bin` is committed and BEFORE
    // this node (or any existing peer) exposes the new pool to live S3 traffic.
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
    )
    .await?;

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
        let futs = remote_peers
            .into_iter()
            .map(|(host, client)| send_peer_commit(host, client, commit_payload.clone()));
        peer_results.extend(join_all(futs).await);
    }

    let completed_at = now_rfc3339();
    let new_store = resolve_store(runtime)?;
    let new_pool_meta = new_store.pool_meta.read().await.clone();
    let active_pools = summarize_endpoint_pools(&target_endpoints, Some(&new_pool_meta));

    let failed_peers: Vec<String> = peer_results
        .iter()
        .filter(|r| !r.success)
        .map(|r| format!("{}: {}", r.endpoint, r.error.as_deref().unwrap_or("failed")))
        .collect();

    let next_state = PoolMaintenanceState {
        active: false,
        mode: None,
        entered_at: None,
        entered_by: None,
        reason: None,
        config_locked: false,
        config_file_path: runtime.maintenance.read().config_file_path.clone(),
        baseline_config_sha256: None,
        locked_volumes: Vec::new(),
        locked_pools: Vec::new(),
        locked_topology_generation: new_gen,
        last_check_at: Some(preflight.config_check.checked_at.clone()),
        last_check_passed: Some(true),
        last_preflight_at: Some(preflight.checked_at.clone()),
        last_preflight_ready: Some(true),
        last_reload_at: Some(completed_at.clone()),
        last_reload_generation: Some(new_gen),
        last_error: if failed_peers.is_empty() {
            None
        } else {
            Some(failed_peers.join("; "))
        },
    };
    *runtime.maintenance.write() = next_state.clone();
    *runtime.config_file_lock.lock() = None;
    clear_persisted_maintenance_state(&new_store).await;
    let _ = sync_maintenance_to_peers(&target_endpoints, &next_state).await;

    // Wake fleet capability probes across the converged cluster and wait briefly
    // for cross-pool decommission target fence proof establishment so immediate
    // post-expansion decommission/rebalance operations succeed without delay.
    trigger_fleet_capability_probe_refresh();
    if failed_peers.is_empty() && target_endpoints.as_ref().len() > 1 {
        let proof_deadline = tokio::time::Instant::now() + Duration::from_secs(6);
        while !has_decommission_target_fence_fleet_proof() && tokio::time::Instant::now() < proof_deadline {
            trigger_fleet_capability_probe_refresh();
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    let message = if failed_peers.is_empty() {
        format!(
            "Zero-downtime pool {} hot-reload succeeded (pools: {prev_pool_count} -> {new_pool_count}, generation: {prev_gen} -> {new_gen}, pid: {}).",
            reload_mode.as_str(),
            std::process::id()
        )
    } else {
        format!(
            "Local hot-reload succeeded (pools: {prev_pool_count} -> {new_pool_count}), but {} peer(s) reported errors: {}",
            failed_peers.len(),
            failed_peers.join("; ")
        )
    };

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
        peer_failures = failed_peers.len(),
        "Completed zero-downtime pool topology hot-reload"
    );

    Ok(PoolHotReloadResponse {
        reloaded: true,
        aborted: false,
        maintenance_exited: true,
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
        preflight: Some(preflight),
        message,
        completed_at,
    })
}

async fn preflight_pool_reload_unlocked(
    runtime: &Arc<PoolReloadRuntime>,
    store: &Arc<ECStore>,
    req: PoolPreflightRequest,
    require_maintenance: bool,
) -> Result<PoolPreflightReport, PoolReloadError> {
    let mut report = preflight_pool_reload(Some(&runtime.server_ctx), req).await?;
    if !require_maintenance && !report.maintenance_active {
        // When invoked with `require_maintenance = false` (e.g., direct `SIGHUP`),
        // downgrade the maintenance-mode check to a warning while keeping all
        // config, stripe, disk, decommission, peer, and OS guards strictly enforced.
        report.errors.retain(|e| !e.contains("not in pool maintenance mode"));
        for item in &mut report.checks {
            if item.id == "maintenance_mode" && item.status == CheckSeverity::Fail {
                item.status = CheckSeverity::Warn;
                item.summary =
                    "Hot-reload invoked directly without prior maintenance mode; all safety checks still enforced".to_string();
            }
        }
        report.ready = report.errors.is_empty() && report.config_check.valid;
        report.ready_for_hot_reload = report.ready;
    }
    let _ = store;
    Ok(report)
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
    let _gate = runtime.reload_gate.lock().await;
    let store = resolve_store(&runtime)?;
    let state = runtime.maintenance.read().clone();

    if !state.active {
        return Err(PoolReloadError::Conflict("cluster is not currently in pool maintenance mode".to_string()));
    }

    if !req.apply {
        let current_endpoints = resolve_active_endpoints(&store);
        let pool_meta = store.pool_meta.read().await.clone();
        let active_pools = summarize_endpoint_pools(&current_endpoints, Some(&pool_meta));
        let current_gen = store.topology_generation();

        let next_state = PoolMaintenanceState {
            active: false,
            mode: None,
            entered_at: None,
            entered_by: None,
            reason: None,
            config_locked: false,
            config_file_path: state.config_file_path,
            baseline_config_sha256: None,
            locked_volumes: Vec::new(),
            locked_pools: Vec::new(),
            locked_topology_generation: current_gen,
            last_check_at: state.last_check_at,
            last_check_passed: state.last_check_passed,
            last_preflight_at: state.last_preflight_at,
            last_preflight_ready: state.last_preflight_ready,
            last_reload_at: state.last_reload_at,
            last_reload_generation: state.last_reload_generation,
            last_error: None,
        };
        *runtime.maintenance.write() = next_state.clone();
        *runtime.config_file_lock.lock() = None;
        clear_persisted_maintenance_state(&store).await;
        let _ = sync_maintenance_to_peers(&current_endpoints, &next_state).await;

        info!(
            event = EVENT_POOL_MAINTENANCE_STATE,
            component = LOG_COMPONENT_POOL_RELOAD,
            subsystem = LOG_SUBSYSTEM_MAINTENANCE,
            state = "aborted",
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

    execute_hot_reload_locked(
        &runtime,
        req.mode.or(state.mode),
        req.volumes,
        req.volumes_spec,
        req.config_file_path,
        true,
        &actor,
    )
    .await
}

/// Phase 4b: Explicit hot-reload endpoint (`POST /rustfs/admin/v3/pools/reload`).
pub(crate) async fn hot_reload_pools(
    slot: Option<&Arc<ServerContextSlot>>,
    req: PoolReloadRequest,
    actor: String,
) -> Result<PoolHotReloadResponse, PoolReloadError> {
    let runtime = resolve_runtime(slot)?;
    let _gate = runtime.reload_gate.lock().await;
    let require_maintenance = req.require_maintenance.unwrap_or(true);
    execute_hot_reload_locked(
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

    let _gate = runtime.reload_gate.lock().await;
    let mode = runtime.maintenance.read().mode;
    info!(
        event = EVENT_POOL_HOT_RELOAD,
        component = LOG_COMPONENT_POOL_RELOAD,
        subsystem = LOG_SUBSYSTEM_MAINTENANCE,
        trigger = "sighup",
        maintenance_active = runtime.maintenance.read().active,
        "Received SIGHUP; running config verification and zero-downtime pool hot-reload"
    );

    match execute_hot_reload_locked(&runtime, mode, None, None, None, false, "signal:SIGHUP").await {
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
            let req: PeerProbeRequest = if payload.trim().is_empty() {
                PeerProbeRequest { config_file_path: None }
            } else {
                match serde_json::from_str(payload) {
                    Ok(req) => req,
                    Err(err) => return err_resp(format!("invalid probe payload: {err}")),
                }
            };
            let resp = local_probe_response(&runtime, req.config_file_path.as_deref());
            match serde_json::to_string(&resp) {
                Ok(json) => ok_resp(Some(json)),
                Err(err) => err_resp(format!("failed to serialize probe response: {err}")),
            }
        }
        PEER_OP_SYNC_MAINTENANCE => {
            let req: PeerSyncMaintenanceRequest = match serde_json::from_str(payload) {
                Ok(req) => req,
                Err(err) => return err_resp(format!("invalid sync_maintenance payload: {err}")),
            };
            let cfg_lock = if req.state.active {
                resolve_default_config_file_path(req.state.config_file_path.as_deref())
                    .as_deref()
                    .and_then(MaintenanceConfigFileLock::acquire)
            } else {
                None
            };
            *runtime.maintenance.write() = req.state;
            *runtime.config_file_lock.lock() = cfg_lock;
            if !runtime.maintenance.read().active {
                trigger_fleet_capability_probe_refresh();
            }
            ok_resp(None)
        }
        PEER_OP_COMMIT => {
            let req: PeerCommitRequest = match serde_json::from_str(payload) {
                Ok(req) => req,
                Err(err) => return err_resp(format!("invalid commit payload: {err}")),
            };
            let _gate = runtime.reload_gate.lock().await;
            let (target_endpoints, target_setup_type) =
                match EndpointServerPools::from_volumes(&runtime.server_address, req.volumes.clone()).await {
                    Ok(parsed) => parsed,
                    Err(err) => return err_resp(format!("peer endpoint parse failed: {err}")),
                };
            let target_cmds: Vec<String> = target_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();

            // Newly added pool nodes start in `pool_join_standby` with the expanded
            // target volumes already configured. Wake them immediately and wait until
            // `server_ctx.installed_object_store()` is populated so `NodeService`
            // exits restricted `BootstrapLocalTarget` mode before returning success.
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
                    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
                    let mut ticks = 0u32;
                    loop {
                        if let Some(ready_store) = runtime.server_ctx.installed_object_store() {
                            break ready_store;
                        }
                        if tokio::time::Instant::now() >= deadline {
                            return err_resp(
                                "joining peer timed out waiting for standby storage startup after pool.bin commit".to_string(),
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
            // pool topology (e.g. a newly joined node or retry), clear maintenance
            // state and report success without triggering a redundant cutover.
            let current_endpoints = resolve_active_endpoints(&store);
            let current_cmds: Vec<String> = current_endpoints.as_ref().iter().map(|p| p.cmd_line.clone()).collect();
            if current_cmds == target_cmds {
                *runtime.config_file_lock.lock() = None;
                let mut state = runtime.maintenance.write();
                state.active = false;
                state.config_locked = false;
                state.mode = None;
                state.last_reload_at = Some(now_rfc3339());
                state.last_reload_generation = Some(store.topology_generation());
                state.last_error = None;
                let json = serde_json::to_string(&PeerCommitResponse {
                    generation: store.topology_generation(),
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
                    .filter(|(host, _)| joining_hosts.contains(host))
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
            )
            .await
            {
                Ok((_, new_gen, _, new_pool_count, _)) => {
                    *runtime.config_file_lock.lock() = None;
                    let mut state = runtime.maintenance.write();
                    state.active = false;
                    state.config_locked = false;
                    state.mode = None;
                    state.last_reload_at = Some(now_rfc3339());
                    state.last_reload_generation = Some(new_gen);
                    state.last_error = None;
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
    fn parse_env_config_parses_expansion_and_never_stores_raw_secrets() {
        let content = r#"
# RustFS systemd environment file
export RUSTFS_ADDRESS=":9000"
RUSTFS_VOLUMES="https://node{1...4}:9000/data/rustfs{1...4} https://node{5...8}:9000/data/rustfs{1...8}"
RUSTFS_ACCESS_KEY="super-secret-access"
RUSTFS_SECRET_KEY="super-secret-password"
RUSTFS_REGION="cn-east-1"
"#;
        let parsed = parse_env_config_content(content, Some(Path::new("/etc/default/rustfs"))).expect("env file should parse");
        assert_eq!(parsed.volumes.len(), 2);
        assert_eq!(parsed.volumes[0], "https://node{1...4}:9000/data/rustfs{1...4}");
        assert_eq!(parsed.volumes[1], "https://node{5...8}:9000/data/rustfs{1...8}");
        assert_eq!(parsed.address.as_deref(), Some(":9000"));
        assert_eq!(parsed.region.as_deref(), Some("cn-east-1"));
        assert!(parsed.access_key_sha256.is_some());
        assert!(parsed.secret_key_sha256.is_some());
        let debug_repr = format!("{parsed:?}");
        assert!(!debug_repr.contains("super-secret-access"));
        assert!(!debug_repr.contains("super-secret-password"));
    }

    #[test]
    fn parse_env_config_rejects_malformed_line() {
        let err = parse_env_config_content("BROKEN_LINE_WITHOUT_EQUALS\n", None).expect_err("malformed line must fail");
        assert!(err.contains("expected KEY=VALUE"));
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
    fn maintenance_file_lock_pins_and_releases_config_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let cfg = dir.path().join("rustfs.env");
        std::fs::write(&cfg, "RUSTFS_VOLUMES=\"/data/1 /data/2\"\n").expect("write cfg");
        let lock = MaintenanceConfigFileLock::acquire(&cfg).expect("advisory lock should succeed");
        #[cfg(unix)]
        {
            let probe = std::fs::OpenOptions::new().read(true).open(&cfg).expect("open cfg");
            assert!(
                rustix::fs::flock(&probe, rustix::fs::FlockOperation::NonBlockingLockExclusive).is_err(),
                "exclusive lock must be blocked while maintenance shared lock is held"
            );
        }
        drop(lock);
        #[cfg(unix)]
        {
            let probe = std::fs::OpenOptions::new().read(true).open(&cfg).expect("open cfg");
            rustix::fs::flock(&probe, rustix::fs::FlockOperation::NonBlockingLockExclusive)
                .expect("exclusive lock must succeed after maintenance lock is dropped");
            let _ = rustix::fs::flock(&probe, rustix::fs::FlockOperation::Unlock);
        }
    }
}
