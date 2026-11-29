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

//! Live zero-downtime pool topology validation, disk/format preflight probing,
//! and RCU generation hot-reload for [`ECStore`].

use super::init::{
    format_load_retry_exhausted, pool_first_endpoint_is_local, preflight_startup_rpc_secret, resolve_startup_pool_defaults,
    should_retry_format_load,
};
use super::init_format::{self, check_disk_fatal_errs};
use super::{
    ECStore, init_local_peer, prewarm_local_disk_id_map_with_instance_ctx, refresh_local_disks_for_topology_reload,
    refresh_lock_clients,
};
use crate::cluster::rpc::S3PeerSys;
use crate::core::pools::{PoolMeta, PoolMetaBootstrapAuthority, PoolMetaWriteState};
use crate::core::sets::Sets;
use crate::disk::error::DiskError;
use crate::disk::{DiskAPI, DiskInfoOptions, DiskOption, FORMAT_CONFIG_FILE, RUSTFS_META_BUCKET, format::FormatV3};
use crate::error::{Error, Result};
use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints, SetupType};
use crate::runtime::sources as runtime_sources;
use crate::services::notification_sys::replace_global_notification_sys;
use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
use futures::future::join_all;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_TOPOLOGY_RELOAD: &str = "topology_reload";
const EVENT_TOPOLOGY_RELOAD_STAGE: &str = "topology_reload_stage";
const POOL_META_BOOTSTRAP_PENDING_MARKER: &str = "pool metadata bootstrap pending";
const NON_WRITER_POOL_META_WAIT_ATTEMPTS: usize = 60;
const NON_WRITER_POOL_META_WAIT_INTERVAL: Duration = Duration::from_millis(500);
const MIN_RECOMMENDED_FREE_INODES: u64 = 1_000;

/// Intended maintenance operation mode for a live topology reload.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopologyReloadMode {
    Expand,
    Decommission,
}

impl TopologyReloadMode {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Expand => "expand",
            Self::Decommission => "decommission",
        }
    }
}

/// Classification of the diff between active and candidate endpoint topologies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TopologyTransitionKind {
    Expand,
    Decommission,
    Noop,
    Invalid,
}

impl TopologyTransitionKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Expand => "expand",
            Self::Decommission => "decommission",
            Self::Noop => "noop",
            Self::Invalid => "invalid",
        }
    }
}

/// Geometry and host distribution summary of one storage pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PoolGeometrySummary {
    pub pool_index: usize,
    pub cmd_line: String,
    pub set_count: usize,
    pub drives_per_set: usize,
    pub parity_drives: usize,
    pub data_drives: usize,
    pub endpoint_count: usize,
    pub local_endpoint_count: usize,
    pub hosts: Vec<String>,
    pub decommissioned: bool,
    pub decommission_complete: bool,
    pub unresolved_entries: usize,
    pub host_failure_risk: bool,
}

/// Structured diff between the active in-memory pool topology and a candidate topology.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TopologyDiff {
    pub kind: TopologyTransitionKind,
    pub current_pools: Vec<PoolGeometrySummary>,
    pub target_pools: Vec<PoolGeometrySummary>,
    pub added_pools: Vec<PoolGeometrySummary>,
    pub removed_pools: Vec<PoolGeometrySummary>,
    pub retained_pools: Vec<PoolGeometrySummary>,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

/// Format state observed on a single disk during preflight probing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CandidateDiskFormatState {
    Unformatted,
    MatchingCluster,
    ForeignCluster,
    TopologyMismatch,
    Corrupt,
    Offline,
}

/// Per-endpoint disk probe report collected during expansion/decommission preflight.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateDiskProbe {
    pub pool_index: usize,
    pub endpoint: String,
    pub host: String,
    pub is_local: bool,
    pub reachable: bool,
    pub format_state: CandidateDiskFormatState,
    pub deployment_id: Option<String>,
    pub total_bytes: u64,
    pub free_bytes: u64,
    pub free_inodes: u64,
    pub fs_type: String,
    pub error: Option<String>,
}

/// Aggregated disk & quorum probe report for candidate topology preflight.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateDiskProbeReport {
    pub ok: bool,
    pub disks: Vec<CandidateDiskProbe>,
    pub errors: Vec<String>,
    pub warnings: Vec<String>,
}

/// Outcome of a committed live topology hot-reload.
#[derive(Clone)]
pub struct TopologyReloadOutcome {
    pub store: Arc<ECStore>,
    pub generation: u64,
    pub mode: TopologyReloadMode,
    pub previous_pool_count: usize,
    pub new_pool_count: usize,
    pub added_pools: Vec<String>,
    pub removed_pools: Vec<String>,
    pub buckets_propagated: usize,
    pub duration_ms: u64,
}

fn pool_hosts(pool: &PoolEndpoints) -> Vec<String> {
    let mut hosts = BTreeSet::new();
    for ep in pool.endpoints.as_ref() {
        let host = ep.host_port();
        if !host.is_empty() {
            hosts.insert(host);
        }
    }
    hosts.into_iter().collect()
}

fn max_drives_per_host_in_set(pool: &PoolEndpoints) -> usize {
    if pool.drives_per_set == 0 {
        return 0;
    }
    let mut max_per_host = 0usize;
    for set_slice in pool.endpoints.as_ref().chunks(pool.drives_per_set) {
        let mut host_counts: BTreeMap<String, usize> = BTreeMap::new();
        for ep in set_slice {
            let host = ep.host_port();
            if !host.is_empty() {
                let count = host_counts.entry(host).or_insert(0);
                *count = count.saturating_add(1);
                max_per_host = max_per_host.max(*count);
            }
        }
    }
    max_per_host
}

/// Summarize a single [`PoolEndpoints`] geometry combined with optional persisted [`PoolMeta`].
pub fn summarize_pool_geometry(
    pool_index: usize,
    pool: &PoolEndpoints,
    parity_drives: usize,
    pool_meta: Option<&PoolMeta>,
) -> PoolGeometrySummary {
    let status = pool_meta.and_then(|meta| meta.pools.iter().find(|entry| entry.cmd_line == pool.cmd_line));
    let decom = status.and_then(|entry| entry.decommission.as_ref());
    let decommissioned = decom.is_some();
    let decommission_complete = decom.is_some_and(|info| info.complete);
    let unresolved_entries = decom.map_or(0, |info| info.unresolved_entries.len());
    let local_endpoint_count = pool.endpoints.as_ref().iter().filter(|ep| ep.is_local).count();
    let hosts = pool_hosts(pool);
    let max_per_host = max_drives_per_host_in_set(pool);
    // In a multi-host pool, losing one host loses availability if that host holds
    // more drives in a single erasure set than the set's parity tolerance.
    let host_failure_risk = if hosts.len() > 1 {
        max_per_host > parity_drives
    } else {
        pool.drives_per_set > 1 && parity_drives == 0
    };

    PoolGeometrySummary {
        pool_index,
        cmd_line: pool.cmd_line.clone(),
        set_count: pool.set_count,
        drives_per_set: pool.drives_per_set,
        parity_drives,
        data_drives: pool.drives_per_set.saturating_sub(parity_drives),
        endpoint_count: pool.endpoints.as_ref().len(),
        local_endpoint_count,
        hosts,
        decommissioned,
        decommission_complete,
        unresolved_entries,
        host_failure_risk,
    }
}

/// Summarize all pools in an [`EndpointServerPools`].
pub fn summarize_endpoint_pools(endpoints: &EndpointServerPools, pool_meta: Option<&PoolMeta>) -> Vec<PoolGeometrySummary> {
    let parities = resolve_startup_pool_defaults(endpoints).ok();
    endpoints
        .as_ref()
        .iter()
        .enumerate()
        .map(|(idx, pool)| {
            let parity = parities
                .as_ref()
                .and_then(|list| list.get(idx).copied())
                .unwrap_or_else(|| crate::store::init_format::ec_drives_no_config(pool.drives_per_set).unwrap_or(0));
            summarize_pool_geometry(idx, pool, parity, pool_meta)
        })
        .collect()
}

/// Analyze and validate the transition from `current` active topology to `target` candidate topology.
///
/// Enforces distributed storage safety invariants:
/// - Target topology must be non-empty and satisfy storage class / erasure parity rules.
/// - No duplicate endpoints across pools, no mixed schemes or endpoint types.
/// - An expansion must preserve all existing pools intact and add at least one new pool.
/// - A decommission removal must remove only pools with `decommission.complete == true`,
///   zero unresolved entries, and no active capacity reservation, leaving at least one healthy pool.
/// - Simultaneous expansion and pool removal in one step is rejected.
pub fn analyze_topology_transition(
    current: &EndpointServerPools,
    target: &EndpointServerPools,
    pool_meta: &PoolMeta,
    expected_mode: Option<TopologyReloadMode>,
) -> TopologyDiff {
    let current_pools = summarize_endpoint_pools(current, Some(pool_meta));
    let target_pools = summarize_endpoint_pools(target, Some(pool_meta));

    let mut errors = Vec::new();
    let mut warnings = Vec::new();

    if target.as_ref().is_empty() {
        errors.push("target configuration contains no storage pools".to_string());
    }

    if let Err(err) = ECStore::validate_startup_storage_class(target) {
        errors.push(format!("storage class / erasure stripe validation failed: {err}"));
    }

    // Check cross-pool endpoint collisions, scheme uniformity, and stripe sanity.
    let mut seen_endpoints: HashMap<String, usize> = HashMap::new();
    let mut global_scheme: Option<String> = None;
    let mut global_type = None;
    for (pool_idx, pool) in target.as_ref().iter().enumerate() {
        if pool.set_count == 0 || pool.drives_per_set == 0 {
            errors.push(format!(
                "pool {pool_idx} (`{}`) has invalid erasure geometry: sets={}, drives_per_set={}",
                pool.cmd_line, pool.set_count, pool.drives_per_set
            ));
        }
        if pool.endpoints.as_ref().len() != pool.set_count.saturating_mul(pool.drives_per_set) {
            errors.push(format!(
                "pool {pool_idx} (`{}`) endpoint count {} does not equal sets({}) * drives_per_set({})",
                pool.cmd_line,
                pool.endpoints.as_ref().len(),
                pool.set_count,
                pool.drives_per_set
            ));
        }
        for ep in pool.endpoints.as_ref() {
            let scheme = ep.url.scheme().to_string();
            if let Some(ref expected) = global_scheme {
                if expected != &scheme {
                    errors.push(format!(
                        "mixed endpoint URL schemes detected: expected `{expected}` but pool {pool_idx} uses `{scheme}`"
                    ));
                }
            } else {
                global_scheme = Some(scheme);
            }
            let ep_type = ep.get_type();
            if let Some(ref expected_type) = global_type {
                if expected_type != &ep_type {
                    errors.push(format!("mixed endpoint styles detected in pool {pool_idx}"));
                }
            } else {
                global_type = Some(ep_type);
            }
            let key = ep.to_string();
            if let Some(prev_pool) = seen_endpoints.insert(key.clone(), pool_idx) {
                errors.push(format!("duplicate endpoint `{key}` appears in both pool {prev_pool} and pool {pool_idx}"));
            }
        }
    }

    let current_by_cmd: HashMap<&str, &PoolGeometrySummary> = current_pools.iter().map(|p| (p.cmd_line.as_str(), p)).collect();
    let target_by_cmd: HashMap<&str, &PoolGeometrySummary> = target_pools.iter().map(|p| (p.cmd_line.as_str(), p)).collect();

    let mut added_pools = Vec::new();
    let mut removed_pools = Vec::new();
    let mut retained_pools = Vec::new();

    for pool in &target_pools {
        if current_by_cmd.contains_key(pool.cmd_line.as_str()) {
            retained_pools.push(pool.clone());
        } else {
            added_pools.push(pool.clone());
        }
    }

    for pool in &current_pools {
        if !target_by_cmd.contains_key(pool.cmd_line.as_str()) {
            removed_pools.push(pool.clone());
        }
    }

    // Detect forbidden in-place mutation of an existing pool (e.g., resizing drives on same hosts/paths).
    let current_endpoints: HashMap<String, &str> = current
        .as_ref()
        .iter()
        .flat_map(|pool| {
            pool.endpoints
                .as_ref()
                .iter()
                .map(move |ep| (ep.to_string(), pool.cmd_line.as_str()))
        })
        .collect();
    for added in &added_pools {
        if let Some(target_pool) = target.as_ref().get(added.pool_index) {
            for ep in target_pool.endpoints.as_ref() {
                if let Some(old_cmd) = current_endpoints.get(&ep.to_string()) {
                    errors.push(format!(
                        "endpoint `{ep}` already belongs to active pool `{old_cmd}`; in-place modification of an existing pool is forbidden — add a new pool instead"
                    ));
                    break;
                }
            }
        }
    }

    // Check host failure domain warnings on added/target pools.
    for pool in &target_pools {
        if pool.host_failure_risk {
            warnings.push(format!(
                "pool {} (`{}`) places more drives per host in a single erasure set than its parity tolerance ({} parity drives); a single host failure could impact availability",
                pool.pool_index, pool.cmd_line, pool.parity_drives
            ));
        }
        if pool.parity_drives == 0 {
            warnings.push(format!(
                "pool {} (`{}`) has 0 parity drives (no drive failure redundancy)",
                pool.pool_index, pool.cmd_line
            ));
        }
    }

    // Classify transition kind.
    let kind = match (added_pools.is_empty(), removed_pools.is_empty()) {
        (true, true) => {
            // Check whether pool ordering changed.
            let order_changed = current_pools
                .iter()
                .zip(target_pools.iter())
                .any(|(a, b)| a.cmd_line != b.cmd_line);
            if order_changed {
                errors.push("reordering existing pools without expansion or decommission is not permitted".to_string());
                TopologyTransitionKind::Invalid
            } else {
                warnings.push("target configuration is identical to the active in-memory pool topology".to_string());
                TopologyTransitionKind::Noop
            }
        }
        (false, true) => TopologyTransitionKind::Expand,
        (true, false) => TopologyTransitionKind::Decommission,
        (false, false) => {
            errors.push(
                "cannot simultaneously add new pools and remove existing pools in a single maintenance reload; execute expansion and decommission as separate operations"
                    .to_string(),
            );
            TopologyTransitionKind::Invalid
        }
    };

    // Verify expected maintenance mode matches detected transition.
    if let Some(mode) = expected_mode {
        match (mode, kind) {
            (TopologyReloadMode::Expand, TopologyTransitionKind::Decommission) => {
                errors.push(
                    "maintenance mode is `expand`, but target configuration removes existing pools instead of adding new pools"
                        .to_string(),
                );
            }
            (TopologyReloadMode::Decommission, TopologyTransitionKind::Expand) => {
                errors.push(
                    "maintenance mode is `decommission`, but target configuration adds new pools instead of removing a decommissioned pool"
                        .to_string(),
                );
            }
            (_, TopologyTransitionKind::Noop) => {
                errors.push(format!(
                    "target configuration introduces no topology change for `{}` maintenance mode",
                    mode.as_str()
                ));
            }
            _ => {}
        }
    }

    // Expansion-specific invariants: existing pools must remain in their original order prefix.
    if kind == TopologyTransitionKind::Expand {
        for (idx, current_pool) in current_pools.iter().enumerate() {
            if target_pools
                .get(idx)
                .is_none_or(|target_pool| target_pool.cmd_line != current_pool.cmd_line)
            {
                errors.push(format!(
                    "existing pool {idx} (`{}`) must remain at index {idx}; new pools must be appended after existing pools",
                    current_pool.cmd_line
                ));
            }
        }
        // Check if any already-completed decommissioned pool is still left in the config.
        for pool in &target_pools {
            if pool.decommission_complete {
                warnings.push(format!(
                    "pool {} (`{}`) has completed decommission; consider removing it in a separate decommission maintenance reload",
                    pool.pool_index, pool.cmd_line
                ));
            }
        }
    }

    // Decommission-specific invariants: every removed pool MUST have completed decommission cleanly.
    if kind == TopologyTransitionKind::Decommission {
        if retained_pools.is_empty() {
            errors.push("cannot remove all storage pools; at least one active pool must remain".to_string());
        }
        let all_retained_decommissioned = !retained_pools.is_empty() && retained_pools.iter().all(|pool| pool.decommissioned);
        if all_retained_decommissioned {
            errors.push("cannot remove pool when every remaining pool is also being decommissioned".to_string());
        }
        for removed in &removed_pools {
            let status = pool_meta.pools.iter().find(|entry| entry.cmd_line == removed.cmd_line);
            match status.and_then(|entry| entry.decommission.as_ref()) {
                None => {
                    errors.push(format!(
                        "pool {} (`{}`) has not been decommissioned; drain the pool before removing it from configuration",
                        removed.pool_index, removed.cmd_line
                    ));
                }
                Some(info) => {
                    if !info.complete {
                        errors.push(format!(
                            "pool {} (`{}`) decommission is not complete (failed={}, canceled={}, objects_failed={})",
                            removed.pool_index, removed.cmd_line, info.failed, info.canceled, info.items_decommission_failed
                        ));
                    }
                    if !info.unresolved_entries.is_empty() {
                        errors.push(format!(
                            "pool {} (`{}`) still has {} unresolved decommission entries",
                            removed.pool_index,
                            removed.cmd_line,
                            info.unresolved_entries.len()
                        ));
                    }
                    if info
                        .capacity_reservation
                        .as_ref()
                        .is_some_and(|reservation| reservation.released_at.is_none())
                    {
                        errors.push(format!(
                            "pool {} (`{}`) still holds an active decommission capacity reservation",
                            removed.pool_index, removed.cmd_line
                        ));
                    }
                }
            }
        }
    }

    let final_kind = if errors.is_empty() {
        kind
    } else {
        TopologyTransitionKind::Invalid
    };

    TopologyDiff {
        kind: final_kind,
        current_pools,
        target_pools,
        added_pools,
        removed_pools,
        retained_pools,
        errors,
        warnings,
    }
}

fn is_pool_meta_bootstrap_pending(err: &Error) -> bool {
    err.to_string().contains(POOL_META_BOOTSTRAP_PENDING_MARKER)
}

impl ECStore {
    /// Returns the current topology hot-reload generation for this store instance.
    pub fn topology_generation(&self) -> u64 {
        self.ctx.topology_generation()
    }

    /// Returns true if `other` belongs to the exact same `InstanceContext` as `self`.
    pub fn same_instance_ctx(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.ctx, &other.ctx)
    }

    /// Probe candidate disks and erasure formats for an expansion or decommission
    /// preflight check without mutating any disk or cluster state.
    pub async fn probe_candidate_pool_disks(
        self: &Arc<Self>,
        target: &EndpointServerPools,
        diff: &TopologyDiff,
    ) -> CandidateDiskProbeReport {
        let mut errors = Vec::new();
        let mut warnings = Vec::new();
        let mut disks = Vec::new();

        // Determine which target pool indices need disk/format probing:
        // - For expansion: probe all added pools thoroughly (plus quick quorum sanity on retained pools).
        // - For decommission: probe all retained (surviving) pools to confirm read/write quorum.
        let added_cmds: HashSet<&str> = diff.added_pools.iter().map(|p| p.cmd_line.as_str()).collect();
        let probe_opt = DiskOption {
            cleanup: false,
            health_check: false,
        };

        for (pool_idx, pool_eps) in target.as_ref().iter().enumerate() {
            let is_added = added_cmds.contains(pool_eps.cmd_line.as_str());
            let mut futures = Vec::with_capacity(pool_eps.endpoints.as_ref().len());

            for ep in pool_eps.endpoints.as_ref() {
                let ep_clone = ep.clone();
                let instance_ctx = self.ctx.clone();
                let cluster_id = self.id;
                let expected_sets = pool_eps.set_count;
                let expected_drives_per_set = pool_eps.drives_per_set;
                let opt = probe_opt.clone();

                futures.push(async move {
                    let host = ep_clone.host_port();
                    let ep_str = ep_clone.to_string();
                    // Reuse live registered disk if present; otherwise open read-only probe handle.
                    let existing = if ep_clone.is_local {
                        instance_ctx.local_disk_map().read().await.get(&ep_str).cloned().flatten()
                    } else {
                        None
                    };
                    let disk_res = match existing {
                        Some(disk) => Ok(disk),
                        None => crate::disk::new_disk_for_instance(&instance_ctx, &ep_clone, &opt).await,
                    };
                    let disk = match disk_res {
                        Ok(disk) => disk,
                        Err(err) => {
                            return CandidateDiskProbe {
                                pool_index: pool_idx,
                                endpoint: ep_str,
                                host,
                                is_local: ep_clone.is_local,
                                reachable: false,
                                format_state: CandidateDiskFormatState::Offline,
                                deployment_id: None,
                                total_bytes: 0,
                                free_bytes: 0,
                                free_inodes: 0,
                                fs_type: String::new(),
                                error: Some(err.to_string()),
                            };
                        }
                    };

                    let info_res = disk.disk_info(&DiskInfoOptions::default()).await;
                    let (total_bytes, free_bytes, free_inodes, fs_type, info_err) = match info_res {
                        Ok(info) => (info.total, info.free, info.free_inodes, info.fs_type, None),
                        Err(err) => (0, 0, 0, String::new(), Some(err.to_string())),
                    };

                    let (format_state, dep_id, fmt_err) = match disk.read_all(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE).await {
                        Ok(raw) => match serde_json::from_slice::<FormatV3>(raw.as_ref()) {
                            Ok(fmt) => {
                                if fmt.id != cluster_id {
                                    (
                                        CandidateDiskFormatState::ForeignCluster,
                                        Some(fmt.id.to_string()),
                                        Some(format!(
                                            "disk belongs to foreign cluster deployment ID {} (expected {})",
                                            fmt.id, cluster_id
                                        )),
                                    )
                                } else if fmt.erasure.sets.len() != expected_sets
                                    || fmt.erasure.sets.first().map_or(0, Vec::len) != expected_drives_per_set
                                {
                                    (
                                        CandidateDiskFormatState::TopologyMismatch,
                                        Some(fmt.id.to_string()),
                                        Some(format!(
                                            "disk format geometry ({}x{}) does not match target pool ({}x{})",
                                            fmt.erasure.sets.len(),
                                            fmt.erasure.sets.first().map_or(0, Vec::len),
                                            expected_sets,
                                            expected_drives_per_set
                                        )),
                                    )
                                } else {
                                    (CandidateDiskFormatState::MatchingCluster, Some(fmt.id.to_string()), None)
                                }
                            }
                            Err(err) => (CandidateDiskFormatState::Corrupt, None, Some(format!("corrupted format.json: {err}"))),
                        },
                        Err(DiskError::VolumeNotFound | DiskError::FileNotFound | DiskError::UnformattedDisk) => {
                            (CandidateDiskFormatState::Unformatted, None, None)
                        }
                        Err(err) => (
                            CandidateDiskFormatState::Offline,
                            None,
                            Some(format!("failed to read disk format: {err}")),
                        ),
                    };

                    CandidateDiskProbe {
                        pool_index: pool_idx,
                        endpoint: ep_str,
                        host,
                        is_local: ep_clone.is_local,
                        reachable: info_err.is_none() && format_state != CandidateDiskFormatState::Offline,
                        format_state,
                        deployment_id: dep_id,
                        total_bytes,
                        free_bytes,
                        free_inodes,
                        fs_type,
                        error: fmt_err.or(info_err),
                    }
                });
            }

            let pool_probes = join_all(futures).await;
            let mut online_count = 0usize;
            let mut unformatted_count = 0usize;
            let mut matching_count = 0usize;

            for probe in &pool_probes {
                if probe.reachable {
                    online_count = online_count.saturating_add(1);
                }
                match probe.format_state {
                    CandidateDiskFormatState::Unformatted => unformatted_count = unformatted_count.saturating_add(1),
                    CandidateDiskFormatState::MatchingCluster => matching_count = matching_count.saturating_add(1),
                    CandidateDiskFormatState::ForeignCluster => {
                        errors.push(format!(
                            "pool {} endpoint `{}` belongs to a foreign cluster ({})",
                            pool_idx,
                            probe.endpoint,
                            probe.deployment_id.as_deref().unwrap_or("unknown")
                        ));
                    }
                    CandidateDiskFormatState::TopologyMismatch => {
                        errors.push(format!(
                            "pool {} endpoint `{}` has incompatible erasure geometry: {}",
                            pool_idx,
                            probe.endpoint,
                            probe.error.as_deref().unwrap_or("mismatch")
                        ));
                    }
                    CandidateDiskFormatState::Corrupt => {
                        errors.push(format!(
                            "pool {} endpoint `{}` has corrupted format metadata: {}",
                            pool_idx,
                            probe.endpoint,
                            probe.error.as_deref().unwrap_or("corrupt")
                        ));
                    }
                    CandidateDiskFormatState::Offline => {
                        if is_added {
                            errors.push(format!(
                                "new pool {} endpoint `{}` is unreachable: {}",
                                pool_idx,
                                probe.endpoint,
                                probe.error.as_deref().unwrap_or("offline")
                            ));
                        } else {
                            warnings.push(format!(
                                "existing pool {} endpoint `{}` is currently offline: {}",
                                pool_idx,
                                probe.endpoint,
                                probe.error.as_deref().unwrap_or("offline")
                            ));
                        }
                    }
                }
                if probe.reachable && probe.free_inodes > 0 && probe.free_inodes < MIN_RECOMMENDED_FREE_INODES {
                    warnings.push(format!(
                        "pool {} endpoint `{}` has low free inodes ({})",
                        pool_idx, probe.endpoint, probe.free_inodes
                    ));
                }
            }

            let total_in_pool = pool_probes.len();
            if is_added {
                // New pool requires ALL endpoints reachable and consistent (either all fresh unformatted
                // or already formatted with THIS cluster's deployment ID in quorum).
                if online_count < total_in_pool {
                    errors.push(format!(
                        "new pool {pool_idx} (`{}`) has only {online_count}/{total_in_pool} reachable drives; all drives must be online before expansion",
                        pool_eps.cmd_line
                    ));
                } else if unformatted_count > 0 && matching_count > 0 {
                    errors.push(format!(
                        "new pool {pool_idx} (`{}`) mixes {unformatted_count} unformatted drives with {matching_count} formatted drives",
                        pool_eps.cmd_line
                    ));
                }
            } else {
                // Retained/surviving pool must maintain strict write quorum per erasure set.
                let parity = crate::store::init_format::ec_drives_no_config(pool_eps.drives_per_set).unwrap_or(0);
                let required_per_set = pool_eps.drives_per_set.saturating_sub(parity).max(1);
                for (set_idx, set_probes) in pool_probes.chunks(pool_eps.drives_per_set).enumerate() {
                    let set_online = set_probes
                        .iter()
                        .filter(|p| p.reachable && p.format_state == CandidateDiskFormatState::MatchingCluster)
                        .count();
                    if set_online < required_per_set {
                        errors.push(format!(
                            "surviving pool {pool_idx} set {set_idx} has only {set_online}/{} healthy drives (need at least {required_per_set} for quorum)",
                            pool_eps.drives_per_set
                        ));
                    }
                }
            }

            disks.extend(pool_probes);
        }

        // For decommission removal, also verify pool metadata write gate is healthy.
        if diff.kind == TopologyTransitionKind::Decommission {
            let gate = self.pool_meta_write_gate_status().await;
            if !gate.writes_ready || gate.write_blocked {
                errors.push(format!(
                    "pool metadata write gate is blocked (reason: {}); recover pool.bin before removing a pool",
                    gate.reason.unwrap_or("unknown")
                ));
            }
        }

        CandidateDiskProbeReport {
            ok: errors.is_empty(),
            disks,
            errors,
            warnings,
        }
    }

    /// Execute a zero-downtime live pool topology hot-reload, returning the newly
    /// published generation `Arc<ECStore>` without closing listeners or restarting
    /// the process.
    ///
    /// # Safety / Consistency Guarantees
    /// - Serialized against rebalance and decommission starts via `self.start_gate`.
    /// - Reuses live local `DiskStore` handles and the primary `LocalClient` lock
    ///   table so in-flight requests on the previous `Arc<ECStore>` generation
    ///   complete cleanly and maintain mutual exclusion with new requests.
    /// - Validates all pools, formats newly added pools with the cluster's existing
    ///   `deployment_id`, persists updated `pool.bin` across quorum, propagates
    ///   existing buckets onto newly expanded pools, refreshes storage class and
    ///   notification peer clients, and atomically swaps global & instance handles.
    pub async fn prepare_and_commit_topology_reload(
        self: &Arc<Self>,
        server_addr: SocketAddr,
        target_endpoints: EndpointServerPools,
        target_setup_type: SetupType,
        mode: TopologyReloadMode,
        shutdown_token: CancellationToken,
        topology_fingerprint: Option<String>,
    ) -> Result<TopologyReloadOutcome> {
        self.prepare_and_commit_topology_reload_with_barrier(
            server_addr,
            target_endpoints,
            target_setup_type,
            mode,
            shutdown_token,
            topology_fingerprint,
            || async { Ok(()) },
        )
        .await
    }

    /// Execute a two-phase zero-downtime live pool topology hot-reload, invoking
    /// `before_cutover` strictly AFTER `pool.bin` has been durably committed across
    /// quorum and strictly BEFORE this node switches live S3 traffic to the new
    /// `ECStore` generation.
    ///
    /// During pool expansion, the elected writer uses `before_cutover` to wake and
    /// await all newly joining standby nodes until their full `ECStore` is installed
    /// (exiting restricted `BootstrapLocalTarget` mode), eliminating any window in
    /// which live user-bucket writes could be routed to a standby peer.
    #[allow(clippy::too_many_arguments)]
    pub async fn prepare_and_commit_topology_reload_with_barrier<F, Fut>(
        self: &Arc<Self>,
        server_addr: SocketAddr,
        target_endpoints: EndpointServerPools,
        target_setup_type: SetupType,
        mode: TopologyReloadMode,
        shutdown_token: CancellationToken,
        topology_fingerprint: Option<String>,
        before_cutover: F,
    ) -> Result<TopologyReloadOutcome>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<()>>,
    {
        let started = Instant::now();
        let _start_guard = self.start_gate.lock().await;

        if self.is_rebalance_started().await {
            return Err(Error::other("cannot hot-reload pool topology while a rebalance is in progress"));
        }

        let current_endpoints = self
            .ctx
            .endpoints()
            .unwrap_or_else(runtime_sources::endpoint_pools_or_default);
        let current_pool_meta = self.pool_meta.read().await.clone();

        let diff = analyze_topology_transition(&current_endpoints, &target_endpoints, &current_pool_meta, Some(mode));
        if !diff.errors.is_empty() {
            return Err(Error::other(format!("topology reload rejected: {}", diff.errors.join("; "))));
        }

        let default_pool_parities = resolve_startup_pool_defaults(&target_endpoints)?;
        preflight_startup_rpc_secret(&target_endpoints)?;

        // Resolve the target storage class configuration up front so candidate
        // pool metadata commits use the exact target pool layout without racing
        // against in-flight requests on the active store generation.
        let target_sc_kvs = runtime_sources::server_config()
            .and_then(|cfg| cfg.get_value(crate::config::com::STORAGE_CLASS_SUB_SYS, rustfs_config::DEFAULT_DELIMITER))
            .unwrap_or_default();
        let target_drive_counts: Vec<usize> = target_endpoints.as_ref().iter().map(|p| p.drives_per_set).collect();
        let target_storage_class = crate::config::storageclass::lookup_config_for_pools(&target_sc_kvs, &target_drive_counts)?;
        let target_storage_class_arc = Arc::new(target_storage_class.clone());

        // Capture existing buckets BEFORE topology swap so we can ensure every
        // existing bucket directory exists on any newly added pool.
        let existing_buckets = if mode == TopologyReloadMode::Expand {
            self.list_buckets_for_metadata_startup().await.unwrap_or_default()
        } else {
            Vec::new()
        };

        // Capture previous local disk/lock registries so a failure before commit
        // restores the exact active state cleanly.
        let previous_endpoints = current_endpoints.clone();
        let previous_pool_count = self.pools.len();

        refresh_local_disks_for_topology_reload(&self.ctx, target_endpoints.clone()).await?;
        refresh_lock_clients(target_endpoints.clone());

        let build_result: Result<(Arc<ECStore>, usize)> = async {
            let mut host = server_addr.ip().to_string();
            if host.is_empty() {
                host = runtime_sources::rustfs_host().await;
            }
            let mut port = server_addr.port().to_string();
            if port.is_empty() {
                port = runtime_sources::rustfs_port().to_string();
            }
            init_local_peer(&target_endpoints, &host, &port).await;

            let added_cmds: HashSet<&str> = diff.added_pools.iter().map(|p| p.cmd_line.as_str()).collect();
            let mut new_pools = Vec::with_capacity(target_endpoints.as_ref().len());
            let mut new_disk_map = HashMap::with_capacity(target_endpoints.as_ref().len());
            let mut local_disks = Vec::new();
            let mut pool_meta_bootstrap_authorities = Vec::with_capacity(target_endpoints.as_ref().len());

            for (i, pool_eps) in target_endpoints.as_ref().iter().enumerate() {
                let is_added_pool = added_cmds.contains(pool_eps.cmd_line.as_str());
                // For a newly added pool, the pool's first endpoint creates format.json
                // with the cluster's existing deployment_id. If the coordinator is expanding
                // a remote pool whose nodes haven't formatted yet, allow pool-0 elected writer
                // to format unformatted drives too when local pool-0 is the coordinator.
                let pool_first_is_local = pool_first_endpoint_is_local(pool_eps);
                let coordinator_can_format_new_pool =
                    is_added_pool && target_endpoints.as_ref().first().is_some_and(pool_first_endpoint_is_local);
                let allow_format_creator = pool_first_is_local || coordinator_can_format_new_pool;

                let parity_drives = default_pool_parities
                    .get(i)
                    .copied()
                    .ok_or_else(|| Error::other(format!("topology reload failed to resolve parity for pool {i}")))?;

                let (mut disks, errs) = init_format::init_disks(
                    &self.ctx,
                    &pool_eps.endpoints,
                    &DiskOption {
                        cleanup: false,
                        health_check: true,
                    },
                )
                .await;
                check_disk_fatal_errs(&errs)?;

                let loaded_format = {
                    let mut times = 0_u32;
                    let mut interval = 1_u64;
                    loop {
                        match init_format::connect_load_init_formats_with_instance_ctx(
                            &self.ctx,
                            allow_format_creator,
                            &mut disks,
                            pool_eps.set_count,
                            pool_eps.drives_per_set,
                            Some(self.id),
                        )
                        .await
                        {
                            Ok(fm) => break Ok(fm),
                            Err(e) if !should_retry_format_load(&e) => break Err(e),
                            Err(e) if format_load_retry_exhausted(&e, times) || times >= 6 => {
                                break Err(Error::other(format!(
                                    "topology reload failed to load format for pool {i} after {times} retries: {e}"
                                )));
                            }
                            Err(_) => {}
                        }
                        times = times.saturating_add(1);
                        interval = (interval * 2).min(4);
                        tokio::select! {
                            _ = shutdown_token.cancelled() => {
                                return Err(Error::other("topology reload cancelled while loading formats"));
                            }
                            _ = sleep(Duration::from_secs(interval)) => {}
                        }
                        for disk in disks.iter().flatten() {
                            disk.reset_health_for_store_init_retry();
                        }
                    }
                }?;

                let fm = loaded_format.format;
                if fm.id != self.id {
                    return Err(Error::other(format!(
                        "topology reload aborted: pool {i} deployment ID {} does not match cluster deployment ID {}",
                        fm.id, self.id
                    )));
                }
                pool_meta_bootstrap_authorities.push(if is_added_pool {
                    loaded_format.pool_meta_bootstrap_authority
                } else {
                    PoolMetaBootstrapAuthority::None
                });

                for disk in disks.iter().flatten() {
                    disk.enable_health_check();
                    if disk.is_local() {
                        local_disks.push(disk.clone());
                    }
                }

                let sets = Sets::new_with_instance_ctx(disks.clone(), pool_eps, &fm, i, parity_drives, self.ctx.clone()).await?;
                new_pools.push(sets);
                new_disk_map.insert(i, disks);
            }

            if target_setup_type != SetupType::DistErasure {
                runtime_sources::record_local_disks(&self.ctx, local_disks).await;
            }
            prewarm_local_disk_id_map_with_instance_ctx(&self.ctx).await;

            // Ensure existing buckets exist on all newly added pools before publishing traffic to them.
            let mut buckets_propagated = 0usize;
            if mode == TopologyReloadMode::Expand && !existing_buckets.is_empty() {
                for (pool_idx, pool_sets) in new_pools.iter().enumerate() {
                    if !added_cmds.contains(pool_sets.endpoints.cmd_line.as_str()) {
                        continue;
                    }
                    for bucket in &existing_buckets {
                        let opts = MakeBucketOptions {
                            force_create: true,
                            ..Default::default()
                        };
                        match pool_sets.make_bucket(&bucket.name, &opts).await {
                            Ok(()) => {
                                buckets_propagated = buckets_propagated.saturating_add(1);
                            }
                            Err(err) if crate::error::is_err_bucket_exists(&err) => {}
                            Err(err) => {
                                warn!(
                                    event = EVENT_TOPOLOGY_RELOAD_STAGE,
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_TOPOLOGY_RELOAD,
                                    stage = "propagate_bucket",
                                    pool_index = pool_idx,
                                    bucket = %bucket.name,
                                    error = %err,
                                    "Failed to create existing bucket on newly added pool during hot-reload"
                                );
                                return Err(Error::other(format!(
                                    "failed to propagate bucket `{}` onto expanded pool {pool_idx}: {err}",
                                    bucket.name
                                )));
                            }
                        }
                    }
                }
            }

            let peer_sys = S3PeerSys::new_with_instance_ctx(&target_endpoints, self.ctx.clone());
            let mut candidate_pool_meta = PoolMeta::new(&new_pools, &current_pool_meta)?;
            candidate_pool_meta.dont_save = true;
            let elected_bootstrap_writer = new_pools
                .first()
                .is_some_and(|pool| pool_first_endpoint_is_local(&pool.endpoints));
            let pool_meta_write_state = PoolMetaWriteState::for_startup_with_pool_bootstrap_authorities(
                self.id,
                pool_meta_bootstrap_authorities,
                elected_bootstrap_writer,
            );

            let new_ec = Arc::new(ECStore {
                id: self.id,
                disk_map: new_disk_map,
                pools: new_pools,
                peer_sys,
                pool_meta: RwLock::new(candidate_pool_meta),
                rebalance_meta: RwLock::new(self.rebalance_meta.read().await.clone()),
                decommission_cancelers: RwLock::new(vec![None; target_endpoints.as_ref().len()]),
                start_gate: Mutex::new(()),
                pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::new(pool_meta_write_state),
                ctx: self.ctx.clone(),
                bucket_fence_registry: self.bucket_fence_registry.clone(),
            });

            // Pin the resolved target storage class on the staged generation before
            // persisting `pool.bin.identity` / `pool.bin`, so writes target the new
            // pool layout while the live generation keeps serving uninterrupted.
            for pool in &new_ec.pools {
                for set in &pool.disk_set {
                    set.set_storage_class_config_override(Some(target_storage_class_arc.clone()));
                }
            }

            // Persist or observe the updated durable `pool.bin` across quorum.
            let mut attempt = 0usize;
            loop {
                match new_ec.init_pool_metadata_for_startup().await {
                    Ok(_) => break,
                    Err(err) if is_pool_meta_bootstrap_pending(&err) && attempt < NON_WRITER_POOL_META_WAIT_ATTEMPTS => {
                        attempt = attempt.saturating_add(1);
                        tokio::select! {
                            _ = shutdown_token.cancelled() => {
                                return Err(Error::other("topology reload cancelled while waiting for pool.bin commit"));
                            }
                            _ = sleep(NON_WRITER_POOL_META_WAIT_INTERVAL) => {}
                        }
                    }
                    Err(err) => return Err(err),
                }
            }

            // Two-phase cutover barrier: run caller coordination (e.g. waking and
            // awaiting joining standby peers so they exit bootstrap mode) AFTER
            // `pool.bin` is durable on quorum and BEFORE this node routes any live
            // S3 traffic to the new generation.
            before_cutover().await?;

            Ok((new_ec, buckets_propagated))
        }
        .await;

        let (new_ec, buckets_propagated) = match build_result {
            Ok(result) => result,
            Err(err) => {
                // Roll back local disk and lock client registries to the untouched active topology.
                let _ = refresh_local_disks_for_topology_reload(&self.ctx, previous_endpoints.clone()).await;
                refresh_lock_clients(previous_endpoints);
                return Err(err);
            }
        };

        // Pin the retiring store generation to the previous storage class snapshot
        // so any in-flight requests still finishing on `self` never observe a
        // mismatched pool count after `GLOBAL_STORAGE_CLASS` switches over.
        let previous_storage_class = runtime_sources::storage_class_config_snapshot();
        for pool in &self.pools {
            for set in &pool.disk_set {
                set.set_storage_class_config_override(Some(previous_storage_class.clone()));
            }
        }

        // Atomic RCU cutover: publish the new topology, storage class, and generation
        // store without closing any TCP listeners or interrupting in-flight requests.
        crate::config::set_global_storage_class(target_storage_class);
        for pool in &new_ec.pools {
            for set in &pool.disk_set {
                set.set_storage_class_config_override(None);
            }
        }
        self.ctx.replace_endpoints(target_endpoints.clone());
        self.ctx.update_erasure_type(target_setup_type).await;
        let node_count = u64::try_from(target_endpoints.get_nodes().len().max(1)).unwrap_or(1);
        self.ctx.replace_bucket_monitor(node_count);
        self.ctx.rebind_bucket_metadata_store(new_ec.clone()).await;
        runtime_sources::replace_object_store(new_ec.clone());
        let _ = replace_global_notification_sys(target_endpoints.clone(), topology_fingerprint).await;
        let generation = self.ctx.advance_topology_generation();

        let duration_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        let added_pools: Vec<String> = diff.added_pools.iter().map(|p| p.cmd_line.clone()).collect();
        let removed_pools: Vec<String> = diff.removed_pools.iter().map(|p| p.cmd_line.clone()).collect();

        info!(
            event = EVENT_TOPOLOGY_RELOAD_STAGE,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_TOPOLOGY_RELOAD,
            state = "committed",
            mode = mode.as_str(),
            generation,
            previous_pool_count,
            new_pool_count = new_ec.pools.len(),
            added_pool_count = added_pools.len(),
            removed_pool_count = removed_pools.len(),
            buckets_propagated,
            duration_ms,
            "Committed live zero-downtime pool topology hot-reload"
        );
        debug!(
            added_pools = ?added_pools,
            removed_pools = ?removed_pools,
            "Topology hot-reload pool delta"
        );

        Ok(TopologyReloadOutcome {
            store: new_ec,
            generation,
            mode,
            previous_pool_count,
            new_pool_count: target_endpoints.as_ref().len(),
            added_pools,
            removed_pools,
            buckets_propagated,
            duration_ms,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::pools::{PoolDecommissionInfo, PoolStatus};
    use crate::layout::endpoint::Endpoint;
    use crate::layout::endpoints::Endpoints;
    use time::OffsetDateTime;

    fn make_pool(pool_idx: i32, host_prefix: &str, drives_per_set: usize) -> PoolEndpoints {
        let mut endpoints = Vec::with_capacity(drives_per_set);
        for d in 0..drives_per_set {
            let mut ep = Endpoint::try_from(format!("http://{host_prefix}-{}:9000/data/d{}", d + 1, d + 1).as_str())
                .expect("test endpoint must parse");
            ep.pool_idx = pool_idx;
            ep.set_idx = 0;
            ep.disk_idx = i32::try_from(d).expect("disk index fits i32");
            ep.is_local = d == 0 && pool_idx == 0;
            endpoints.push(ep);
        }
        PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set,
            cmd_line: format!("http://{host_prefix}-{{1...{drives_per_set}}}:9000/data/d{{1...{drives_per_set}}}"),
            endpoints: Endpoints::from(endpoints),
            platform: String::new(),
        }
    }

    fn pool_meta_from(pools: &EndpointServerPools, completed_decommission: &[usize]) -> PoolMeta {
        PoolMeta {
            version: 1,
            dont_save: true,
            pools: pools
                .as_ref()
                .iter()
                .enumerate()
                .map(|(idx, pool)| PoolStatus {
                    id: idx,
                    cmd_line: pool.cmd_line.clone(),
                    last_update: OffsetDateTime::now_utc(),
                    decommission: completed_decommission.contains(&idx).then(|| PoolDecommissionInfo {
                        complete: true,
                        ..Default::default()
                    }),
                })
                .collect(),
        }
    }

    #[test]
    fn analyze_topology_transition_accepts_valid_expansion() {
        let current = EndpointServerPools::from(vec![make_pool(0, "node-a", 4)]);
        let target = EndpointServerPools::from(vec![make_pool(0, "node-a", 4), make_pool(1, "node-b", 4)]);
        let meta = pool_meta_from(&current, &[]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Expand));
        assert_eq!(diff.kind, TopologyTransitionKind::Expand);
        assert!(diff.errors.is_empty(), "unexpected errors: {:?}", diff.errors);
        assert_eq!(diff.added_pools.len(), 1);
        assert_eq!(diff.retained_pools.len(), 1);
        assert!(diff.removed_pools.is_empty());
    }

    #[test]
    fn analyze_topology_transition_accepts_completed_decommission_removal() {
        let current = EndpointServerPools::from(vec![make_pool(0, "node-a", 4), make_pool(1, "node-b", 4)]);
        let target = EndpointServerPools::from(vec![make_pool(0, "node-b", 4)]);
        let meta = pool_meta_from(&current, &[0]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Decommission));
        assert_eq!(diff.kind, TopologyTransitionKind::Decommission);
        assert!(diff.errors.is_empty(), "unexpected errors: {:?}", diff.errors);
        assert_eq!(diff.removed_pools.len(), 1);
        assert_eq!(diff.retained_pools.len(), 1);
        assert!(diff.added_pools.is_empty());
    }

    #[test]
    fn analyze_topology_transition_rejects_removing_active_non_decommissioned_pool() {
        let current = EndpointServerPools::from(vec![make_pool(0, "node-a", 4), make_pool(1, "node-b", 4)]);
        let target = EndpointServerPools::from(vec![make_pool(0, "node-b", 4)]);
        let meta = pool_meta_from(&current, &[]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Decommission));
        assert_eq!(diff.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff.errors.iter().any(|e| e.contains("has not been decommissioned")),
            "expected non-decommissioned error, got {:?}",
            diff.errors
        );
    }

    #[test]
    fn analyze_topology_transition_rejects_mixed_expand_and_remove() {
        let current = EndpointServerPools::from(vec![make_pool(0, "node-a", 4), make_pool(1, "node-b", 4)]);
        let target = EndpointServerPools::from(vec![make_pool(0, "node-b", 4), make_pool(1, "node-c", 4)]);
        let meta = pool_meta_from(&current, &[0]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Expand));
        assert_eq!(diff.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff.errors
                .iter()
                .any(|e| e.contains("simultaneously add new pools and remove")),
            "expected mixed transition error, got {:?}",
            diff.errors
        );
    }

    #[test]
    fn analyze_topology_transition_rejects_duplicate_endpoints_across_pools() {
        let p0 = make_pool(0, "node-a", 4);
        let mut p1 = make_pool(1, "node-a", 4);
        p1.cmd_line = "http://node-a-{1...4}:9000/data/d{1...4}#dup".to_string();
        let current = EndpointServerPools::from(vec![p0.clone()]);
        let target = EndpointServerPools::from(vec![p0, p1]);
        let meta = pool_meta_from(&current, &[]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Expand));
        assert_eq!(diff.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff.errors.iter().any(|e| e.contains("duplicate endpoint")),
            "expected duplicate endpoint error, got {:?}",
            diff.errors
        );
    }

    #[test]
    fn analyze_topology_transition_rejects_mode_mismatch() {
        let current = EndpointServerPools::from(vec![make_pool(0, "node-a", 4)]);
        let target = EndpointServerPools::from(vec![make_pool(0, "node-a", 4), make_pool(1, "node-b", 4)]);
        let meta = pool_meta_from(&current, &[]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Decommission));
        assert_eq!(diff.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff.errors.iter().any(|e| e.contains("maintenance mode is `decommission`")),
            "expected mode mismatch error, got {:?}",
            diff.errors
        );
    }
}
