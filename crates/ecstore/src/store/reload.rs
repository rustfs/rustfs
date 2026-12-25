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

use super::ECStore;
use super::init::{
    format_load_retry_exhausted, pool_first_endpoint_is_local, preflight_startup_rpc_secret, resolve_startup_pool_defaults,
    should_retry_format_load,
};
use super::init_format::{self, check_disk_fatal_errs};
use super::peer::{build_staged_lock_clients_map, resolve_local_peer_name};
use crate::cluster::rpc::S3PeerSys;
use crate::core::pools::{PoolMeta, PoolMetaBootstrapAuthority, PoolMetaWriteState};
use crate::core::sets::Sets;
use crate::disk::error::DiskError;
use crate::disk::{DiskAPI, DiskInfoOptions, DiskOption, DiskStore, FORMAT_CONFIG_FILE, RUSTFS_META_BUCKET, format::FormatV3};
use crate::error::{Error, Result};
use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints, SetupType};
use crate::runtime::instance::InstanceContext;
use crate::runtime::sources as runtime_sources;
use crate::services::notification_sys::replace_global_notification_sys;
use crate::storage_api_contracts::bucket::{BucketInfo, BucketOperations, MakeBucketOptions};
use futures::future::BoxFuture;
use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock};
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_TOPOLOGY_RELOAD: &str = "topology_reload";
const EVENT_TOPOLOGY_RELOAD_STAGE: &str = "topology_reload_stage";
const POOL_META_BOOTSTRAP_PENDING_MARKER: &str = "pool metadata bootstrap pending";
const NON_WRITER_POOL_META_WAIT_ATTEMPTS: usize = 440;
const NON_WRITER_POOL_META_WAIT_INTERVAL: Duration = Duration::from_millis(500);
const POOL_META_LOCK_RETRY_MAX_ATTEMPTS: usize = 6;
const POOL_META_LOCK_RETRY_BASE_MS: u64 = 150;
const POOL_META_LOCK_RETRY_MAX_MS: u64 = 1_000;
const MIN_RECOMMENDED_FREE_INODES: u64 = 1_000;

#[cfg(test)]
type PoolMetaLockRetryHook = Arc<dyn Fn(usize) + Send + Sync>;

#[cfg(test)]
static TEST_POOL_META_LOCK_RETRY_HOOK: std::sync::LazyLock<std::sync::Mutex<Option<PoolMetaLockRetryHook>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(None));

#[cfg(test)]
struct ScopedPoolMetaLockRetryHook;

#[cfg(test)]
impl ScopedPoolMetaLockRetryHook {
    fn install(hook: impl Fn(usize) + Send + Sync + 'static) -> Self {
        let mut slot = TEST_POOL_META_LOCK_RETRY_HOOK
            .lock()
            .expect("pool meta lock retry hook mutex");
        assert!(slot.is_none(), "concurrent test pool meta lock retry hook");
        *slot = Some(Arc::new(hook));
        Self
    }
}

#[cfg(test)]
impl Drop for ScopedPoolMetaLockRetryHook {
    fn drop(&mut self) {
        *TEST_POOL_META_LOCK_RETRY_HOOK
            .lock()
            .expect("pool meta lock retry hook mutex") = None;
    }
}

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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_disk_drives_per_set: Option<usize>,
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

/// Lightweight, generation-aware handle to an instance's live [`ECStore`].
///
/// Resolves the active `ECStore` generation published on [`InstanceContext`]
/// without retaining superseded generations after a live topology hot-reload.
#[derive(Clone)]
pub struct DynamicECStoreHandle {
    ctx: Arc<InstanceContext>,
    cell: Arc<std::sync::RwLock<Arc<ECStore>>>,
}

impl std::fmt::Debug for DynamicECStoreHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicECStoreHandle")
            .field("generation", &self.ctx.topology_generation())
            .finish()
    }
}

impl DynamicECStoreHandle {
    /// Return the currently active [`ECStore`] generation for this instance.
    pub fn current(&self) -> Arc<ECStore> {
        if let Some(live) = self.ctx.live_store() {
            return live;
        }
        self.cell.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }

    /// Return the current topology hot-reload generation for this instance.
    pub fn topology_generation(&self) -> u64 {
        self.ctx.topology_generation()
    }

    fn require_live(&self) -> Result<Arc<ECStore>> {
        Ok(self.current())
    }
}

#[async_trait::async_trait]
impl crate::storage_api_contracts::object::ObjectIO for DynamicECStoreHandle {
    type Error = Error;
    type RangeSpec = crate::storage_api_contracts::range::HTTPRangeSpec;
    type HeaderMap = http::HeaderMap;
    type ObjectOptions = crate::object_api::ObjectOptions;
    type ObjectInfo = crate::object_api::ObjectInfo;
    type GetObjectReader = crate::object_api::GetObjectReader;
    type PutObjectReader = crate::object_api::PutObjReader;

    async fn get_object_reader(
        &self,
        bucket: &str,
        object: &str,
        range: Option<Self::RangeSpec>,
        h: Self::HeaderMap,
        opts: &Self::ObjectOptions,
    ) -> Result<Self::GetObjectReader> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectIO::get_object_reader(store.as_ref(), bucket, object, range, h, opts).await
    }

    async fn put_object(
        &self,
        bucket: &str,
        object: &str,
        data: &mut Self::PutObjectReader,
        opts: &Self::ObjectOptions,
    ) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectIO::put_object(store.as_ref(), bucket, object, data, opts).await
    }
}

#[async_trait::async_trait]
impl crate::storage_api_contracts::bucket::BucketOperations for DynamicECStoreHandle {
    type Error = Error;

    async fn make_bucket(&self, bucket: &str, opts: &MakeBucketOptions) -> Result<()> {
        let store = self.require_live()?;
        BucketOperations::make_bucket(store.as_ref(), bucket, opts).await
    }

    async fn get_bucket_info(
        &self,
        bucket: &str,
        opts: &crate::storage_api_contracts::bucket::BucketOptions,
    ) -> Result<BucketInfo> {
        let store = self.require_live()?;
        BucketOperations::get_bucket_info(store.as_ref(), bucket, opts).await
    }

    async fn list_bucket(&self, opts: &crate::storage_api_contracts::bucket::BucketOptions) -> Result<Vec<BucketInfo>> {
        let store = self.require_live()?;
        BucketOperations::list_bucket(store.as_ref(), opts).await
    }

    async fn delete_bucket(&self, bucket: &str, opts: &crate::storage_api_contracts::bucket::DeleteBucketOptions) -> Result<()> {
        let store = self.require_live()?;
        BucketOperations::delete_bucket(store.as_ref(), bucket, opts).await
    }
}

#[async_trait::async_trait]
impl crate::storage_api_contracts::object::ObjectOperations for DynamicECStoreHandle {
    type Error = Error;
    type ObjectInfo = crate::object_api::ObjectInfo;
    type ObjectOptions = crate::object_api::ObjectOptions;
    type FileInfo = rustfs_filemeta::FileInfo;
    type ObjectToDelete = crate::storage_api_contracts::object::ObjectToDelete;
    type DeletedObject = crate::storage_api_contracts::object::DeletedObject;

    async fn get_object_info(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::get_object_info(store.as_ref(), bucket, object, opts).await
    }

    async fn try_confirm_objects_absent(&self, bucket: &str, objects: &[&str]) -> bool {
        let Ok(store) = self.require_live() else {
            return false;
        };
        crate::storage_api_contracts::object::ObjectOperations::try_confirm_objects_absent(store.as_ref(), bucket, objects).await
    }

    async fn get_object_info_for_delete(
        &self,
        bucket: &str,
        object: &str,
        opts: &Self::ObjectOptions,
    ) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::get_object_info_for_delete(store.as_ref(), bucket, object, opts)
            .await
    }

    async fn verify_object_integrity(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<()> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::verify_object_integrity(store.as_ref(), bucket, object, opts)
            .await
    }

    async fn copy_object(
        &self,
        src_bucket: &str,
        src_object: &str,
        dst_bucket: &str,
        dst_object: &str,
        src_info: &mut Self::ObjectInfo,
        src_opts: &Self::ObjectOptions,
        dst_opts: &Self::ObjectOptions,
    ) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::copy_object(
            store.as_ref(),
            src_bucket,
            src_object,
            dst_bucket,
            dst_object,
            src_info,
            src_opts,
            dst_opts,
        )
        .await
    }

    async fn delete_object_version(&self, bucket: &str, object: &str, fi: &Self::FileInfo, force_del_marker: bool) -> Result<()> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::delete_object_version(
            store.as_ref(),
            bucket,
            object,
            fi,
            force_del_marker,
        )
        .await
    }

    async fn delete_object(&self, bucket: &str, object: &str, opts: Self::ObjectOptions) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::delete_object(store.as_ref(), bucket, object, opts).await
    }

    async fn delete_objects(
        &self,
        bucket: &str,
        objects: Vec<Self::ObjectToDelete>,
        opts: Self::ObjectOptions,
    ) -> (Vec<Self::DeletedObject>, Vec<Option<Error>>) {
        let Ok(store) = self.require_live() else {
            let errs = (0..objects.len())
                .map(|_| Some(Error::other("storage not initialized")))
                .collect();
            return (Vec::new(), errs);
        };
        crate::storage_api_contracts::object::ObjectOperations::delete_objects(store.as_ref(), bucket, objects, opts).await
    }

    async fn put_object_metadata(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::put_object_metadata(store.as_ref(), bucket, object, opts).await
    }

    async fn get_object_tags(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<String> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::get_object_tags(store.as_ref(), bucket, object, opts).await
    }

    async fn put_object_tags(
        &self,
        bucket: &str,
        object: &str,
        tags: &str,
        opts: &Self::ObjectOptions,
    ) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::put_object_tags(store.as_ref(), bucket, object, tags, opts).await
    }

    async fn delete_object_tags(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<Self::ObjectInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::delete_object_tags(store.as_ref(), bucket, object, opts).await
    }

    async fn add_partial(&self, bucket: &str, object: &str, version_id: &str) -> Result<()> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::add_partial(store.as_ref(), bucket, object, version_id).await
    }

    async fn transition_object(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<()> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::transition_object(store.as_ref(), bucket, object, opts).await
    }

    async fn restore_transitioned_object(self: Arc<Self>, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<()> {
        let store = self.require_live()?;
        crate::storage_api_contracts::object::ObjectOperations::restore_transitioned_object(store, bucket, object, opts).await
    }
}

#[async_trait::async_trait]
impl crate::storage_api_contracts::list::ListOperations for DynamicECStoreHandle {
    type Error = Error;
    type ListObjectsV2Info = crate::storage_api_contracts::list::StorageListObjectsV2Info<crate::object_api::ObjectInfo>;
    type ListObjectVersionsInfo =
        crate::storage_api_contracts::list::StorageListObjectVersionsInfo<crate::object_api::ObjectInfo>;
    type ObjectInfoOrErr = crate::storage_api_contracts::list::StorageObjectInfoOrErr<crate::object_api::ObjectInfo, Error>;
    type WalkOptions = crate::storage_api_contracts::list::StorageWalkOptions<fn(&rustfs_filemeta::FileInfo) -> bool>;
    type WalkCancellation = CancellationToken;
    type WalkResultSender = tokio::sync::mpsc::Sender<Self::ObjectInfoOrErr>;

    async fn list_objects_v2(
        self: Arc<Self>,
        bucket: &str,
        prefix: &str,
        continuation_token: Option<String>,
        delimiter: Option<String>,
        max_keys: i32,
        fetch_owner: bool,
        start_after: Option<String>,
        incl_deleted: bool,
    ) -> Result<Self::ListObjectsV2Info> {
        let store = self.require_live()?;
        crate::storage_api_contracts::list::ListOperations::list_objects_v2(
            store,
            bucket,
            prefix,
            continuation_token,
            delimiter,
            max_keys,
            fetch_owner,
            start_after,
            incl_deleted,
        )
        .await
    }

    async fn list_object_versions(
        self: Arc<Self>,
        bucket: &str,
        prefix: &str,
        marker: Option<String>,
        version_marker: Option<String>,
        delimiter: Option<String>,
        max_keys: i32,
    ) -> Result<Self::ListObjectVersionsInfo> {
        let store = self.require_live()?;
        crate::storage_api_contracts::list::ListOperations::list_object_versions(
            store,
            bucket,
            prefix,
            marker,
            version_marker,
            delimiter,
            max_keys,
        )
        .await
    }

    async fn walk(
        self: Arc<Self>,
        rx: CancellationToken,
        bucket: &str,
        prefix: &str,
        result: Self::WalkResultSender,
        opts: Self::WalkOptions,
    ) -> Result<()> {
        let store = self.require_live()?;
        crate::storage_api_contracts::list::ListOperations::walk(store, rx, bucket, prefix, result, opts).await
    }
}

#[async_trait::async_trait]
impl crate::bucket::replication::ReplicationVersionHistory for DynamicECStoreHandle {
    async fn object_version_history(&self, bucket: &str, object: &str) -> Result<Vec<crate::object_api::ObjectInfo>> {
        self.require_live()?.read_replication_version_history(bucket, object).await
    }
}

#[async_trait::async_trait]
impl crate::storage_api_contracts::namespace::NamespaceLocking for DynamicECStoreHandle {
    type Error = Error;
    type NamespaceLock = rustfs_lock::NamespaceLockWrapper;

    async fn new_ns_lock(&self, bucket: &str, object: &str) -> Result<Self::NamespaceLock> {
        let store = self.require_live()?;
        crate::storage_api_contracts::namespace::NamespaceLocking::new_ns_lock(store.as_ref(), bucket, object).await
    }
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
    let sc_parities: Option<Vec<usize>> = ECStore::validate_storage_class_with_kvs(endpoints, None).ok().map(|sc| {
        endpoints
            .as_ref()
            .iter()
            .enumerate()
            .map(|(idx, pool)| {
                sc.parity_for_pool(crate::config::storageclass::STANDARD, idx, pool.drives_per_set)
                    .unwrap_or_else(|| crate::store::init_format::ec_drives_no_config(pool.drives_per_set).unwrap_or(0))
            })
            .collect()
    });
    let fallback_parities = resolve_startup_pool_defaults(endpoints).ok();
    endpoints
        .as_ref()
        .iter()
        .enumerate()
        .map(|(idx, pool)| {
            let parity = sc_parities
                .as_ref()
                .and_then(|list| list.get(idx).copied())
                .or_else(|| fallback_parities.as_ref().and_then(|list| list.get(idx).copied()))
                .unwrap_or_else(|| crate::store::init_format::ec_drives_no_config(pool.drives_per_set).unwrap_or(0));
            summarize_pool_geometry(idx, pool, parity, pool_meta)
        })
        .collect()
}

/// Returns true when a single-node local pool 0 (e.g. `/data/rustfs1` or
/// `/data/rustfs{1...4}`) is being canonically promoted to a single-host URL or
/// ellipsis pool 0 (e.g. `http://node1:9000/data/rustfs{1...4}`) with identical
/// local file paths, set count, and stripe width in exact order.
pub fn is_single_pool_local_promotion(current: &EndpointServerPools, target: &EndpointServerPools) -> bool {
    if current.as_ref().len() != 1 {
        return false;
    }
    let Some(cur_p0) = current.as_ref().first() else {
        return false;
    };
    let Some(tgt_p0) = target.as_ref().first() else {
        return false;
    };
    if cur_p0.cmd_line == tgt_p0.cmd_line {
        return false;
    }
    if cur_p0.set_count != tgt_p0.set_count || cur_p0.drives_per_set != tgt_p0.drives_per_set {
        return false;
    }
    if cur_p0.endpoints.as_ref().iter().any(|ep| !ep.is_local) || tgt_p0.endpoints.as_ref().iter().any(|ep| !ep.is_local) {
        return false;
    }
    let cur_paths: Vec<String> = cur_p0.endpoints.as_ref().iter().map(|ep| ep.get_file_path()).collect();
    let tgt_paths: Vec<String> = tgt_p0.endpoints.as_ref().iter().map(|ep| ep.get_file_path()).collect();
    !cur_paths.is_empty() && cur_paths == tgt_paths
}

/// Analyze and validate the transition from `current` active topology to `target` candidate topology.
///
/// Enforces distributed storage safety invariants:
/// - Target topology must be non-empty and satisfy storage class / erasure parity rules.
/// - All pools must share identical actual stripe width `W` and effective EC parity `M`.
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

    let current_sc = if !current.as_ref().is_empty() {
        ECStore::validate_storage_class_with_kvs(current, None).ok()
    } else {
        None
    };

    match ECStore::validate_storage_class_with_kvs(target, None) {
        Ok(target_sc) => {
            if let (Some(cur_p0), Some(cur_sc)) = (current.as_ref().first(), current_sc.as_ref()) {
                let active_width = cur_p0.drives_per_set;
                let active_std = cur_sc
                    .parity_for_pool(crate::config::storageclass::STANDARD, 0, active_width)
                    .unwrap_or_else(|| crate::config::storageclass::default_parity_count(active_width));
                let active_rrs = cur_sc
                    .parity_for_pool(crate::config::storageclass::RRS, 0, active_width)
                    .unwrap_or(if active_width == 1 {
                        0
                    } else {
                        crate::config::storageclass::DEFAULT_RRS_PARITY
                    });
                for (pool_idx, pool) in target.as_ref().iter().enumerate() {
                    if pool.drives_per_set != active_width {
                        errors.push(format!(
                            "erasure stripe width mismatch: target pool {pool_idx} (`{}`) has {} drive(s)/set, expected {} matching active pool 0 (`{}`)",
                            pool.cmd_line, pool.drives_per_set, active_width, cur_p0.cmd_line
                        ));
                    }
                    let tgt_std = target_sc
                        .parity_for_pool(crate::config::storageclass::STANDARD, pool_idx, pool.drives_per_set)
                        .unwrap_or_else(|| crate::config::storageclass::default_parity_count(pool.drives_per_set));
                    if tgt_std != active_std {
                        errors.push(format!(
                            "storage class parity mismatch: target pool {pool_idx} (`{}`) resolves STANDARD EC:{tgt_std}, expected EC:{active_std} matching active cluster",
                            pool.cmd_line
                        ));
                    }
                    let tgt_rrs = target_sc
                        .parity_for_pool(crate::config::storageclass::RRS, pool_idx, pool.drives_per_set)
                        .unwrap_or(if pool.drives_per_set == 1 {
                            0
                        } else {
                            crate::config::storageclass::DEFAULT_RRS_PARITY
                        });
                    if tgt_rrs != active_rrs {
                        errors.push(format!(
                            "storage class parity mismatch: target pool {pool_idx} (`{}`) resolves RRS EC:{tgt_rrs}, expected EC:{active_rrs} matching active cluster",
                            pool.cmd_line
                        ));
                    }
                }
            }
        }
        Err(err) => {
            errors.push(format!("storage class / erasure stripe validation failed: {err}"));
        }
    }

    // Check cross-pool endpoint collisions, scheme uniformity, and stripe sanity.
    let mut seen_endpoints: HashMap<String, usize> = HashMap::new();
    let mut global_scheme: Option<String> = None;
    let mut global_type = None;
    for (pool_idx, pool) in target.as_ref().iter().enumerate() {
        if pool.set_count == 0
            || pool.drives_per_set == 0
            || pool.drives_per_set > crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT
        {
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

    let promoted_pool0 = is_single_pool_local_promotion(current, target);
    let current_by_cmd: HashMap<&str, &PoolGeometrySummary> = current_pools.iter().map(|p| (p.cmd_line.as_str(), p)).collect();
    let target_by_cmd: HashMap<&str, &PoolGeometrySummary> = target_pools.iter().map(|p| (p.cmd_line.as_str(), p)).collect();

    let mut added_pools = Vec::new();
    let mut removed_pools = Vec::new();
    let mut retained_pools = Vec::new();

    for (idx, pool) in target_pools.iter().enumerate() {
        if current_by_cmd.contains_key(pool.cmd_line.as_str()) || (promoted_pool0 && idx == 0) {
            retained_pools.push(pool.clone());
        } else {
            added_pools.push(pool.clone());
        }
    }

    for (idx, pool) in current_pools.iter().enumerate() {
        if !target_by_cmd.contains_key(pool.cmd_line.as_str()) && !(promoted_pool0 && idx == 0) {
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
    let current_local_paths: HashMap<String, &str> = current
        .as_ref()
        .iter()
        .flat_map(|pool| {
            pool.endpoints
                .as_ref()
                .iter()
                .filter(|ep| ep.is_local)
                .map(move |ep| (ep.get_file_path(), pool.cmd_line.as_str()))
        })
        .collect();
    for added in &added_pools {
        if let Some(target_pool) = target.as_ref().get(added.pool_index) {
            for ep in target_pool.endpoints.as_ref() {
                if let Some(old_cmd) = current_endpoints.get(&ep.to_string()).or_else(|| {
                    if ep.is_local {
                        current_local_paths.get(&ep.get_file_path())
                    } else {
                        None
                    }
                }) {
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
            if promoted_pool0 && idx == 0 {
                continue;
            }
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
        // Reject expansion if any already-completed decommissioned pool is still present
        // in the configuration (`PoolMeta::validate` forbids expanding over completed decommissions).
        for pool in &target_pools {
            if pool.decommission_complete {
                errors.push(format!(
                    "pool {} (`{}`) has already completed decommission; remove completed decommissioned pools in a `decommission` maintenance reload before expanding",
                    pool.pool_index, pool.cmd_line
                ));
            }
        }
    }

    // Decommission-specific invariants: every removed pool MUST have completed decommission cleanly,
    // and surviving pools must retain their exact relative ordering.
    if kind == TopologyTransitionKind::Decommission {
        let current_retained_order: Vec<&str> = current_pools
            .iter()
            .filter(|p| target_by_cmd.contains_key(p.cmd_line.as_str()))
            .map(|p| p.cmd_line.as_str())
            .collect();
        let target_retained_order: Vec<&str> = target_pools.iter().map(|p| p.cmd_line.as_str()).collect();
        if current_retained_order != target_retained_order {
            errors.push(
                "reordering surviving pools during decommission hot-reload is not permitted; keep surviving pools in their original relative order"
                    .to_string(),
            );
        }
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

fn probe_local_unregistered_disk_sync(
    pool_idx: usize,
    ep_str: String,
    host: String,
    file_path: String,
    cluster_id: uuid::Uuid,
    expected_sets: usize,
    expected_drives_per_set: usize,
) -> CandidateDiskProbe {
    let root = std::path::PathBuf::from(&file_path);
    let meta = match std::fs::metadata(&root) {
        Ok(meta) => meta,
        Err(err) => {
            return CandidateDiskProbe {
                pool_index: pool_idx,
                endpoint: ep_str,
                host,
                is_local: true,
                reachable: false,
                format_state: CandidateDiskFormatState::Offline,
                deployment_id: None,
                total_bytes: 0,
                free_bytes: 0,
                free_inodes: 0,
                fs_type: String::new(),
                on_disk_drives_per_set: None,
                error: Some(format!("local drive path `{file_path}` unavailable: {err}")),
            };
        }
    };
    if !meta.is_dir() {
        return CandidateDiskProbe {
            pool_index: pool_idx,
            endpoint: ep_str,
            host,
            is_local: true,
            reachable: false,
            format_state: CandidateDiskFormatState::Offline,
            deployment_id: None,
            total_bytes: 0,
            free_bytes: 0,
            free_inodes: 0,
            fs_type: String::new(),
            on_disk_drives_per_set: None,
            error: Some(format!("local drive path `{file_path}` is not a directory")),
        };
    }

    let (total_bytes, free_bytes, free_inodes, fs_type, info_err) = match rustfs_utils::os::get_info(&file_path) {
        Ok(info) => (info.total, info.free, info.ffree, info.fstype, None),
        Err(err) => (0, 0, 0, String::new(), Some(err.to_string())),
    };

    let fmt_path = root.join(RUSTFS_META_BUCKET).join(FORMAT_CONFIG_FILE);
    let (format_state, dep_id, on_disk_w, fmt_err) = match std::fs::read(&fmt_path) {
        Ok(raw) => classify_probed_format(&raw, cluster_id, expected_sets, expected_drives_per_set),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => (CandidateDiskFormatState::Unformatted, None, None, None),
        Err(err) => (
            CandidateDiskFormatState::Offline,
            None,
            None,
            Some(format!("failed to read disk format: {err}")),
        ),
    };

    CandidateDiskProbe {
        pool_index: pool_idx,
        endpoint: ep_str,
        host,
        is_local: true,
        reachable: info_err.is_none() && format_state != CandidateDiskFormatState::Offline,
        format_state,
        deployment_id: dep_id,
        total_bytes,
        free_bytes,
        free_inodes,
        fs_type,
        on_disk_drives_per_set: on_disk_w,
        error: fmt_err.or(info_err),
    }
}

fn classify_probed_format(
    raw: &[u8],
    cluster_id: uuid::Uuid,
    expected_sets: usize,
    expected_drives_per_set: usize,
) -> (CandidateDiskFormatState, Option<String>, Option<usize>, Option<String>) {
    match serde_json::from_slice::<FormatV3>(raw) {
        Ok(fmt) => {
            let observed_w = fmt.erasure.sets.first().map(Vec::len);
            if fmt.id != cluster_id {
                (
                    CandidateDiskFormatState::ForeignCluster,
                    Some(fmt.id.to_string()),
                    observed_w,
                    Some(format!(
                        "disk belongs to foreign cluster deployment ID {} (expected {})",
                        fmt.id, cluster_id
                    )),
                )
            } else if fmt.erasure.sets.len() != expected_sets || observed_w.unwrap_or(0) != expected_drives_per_set {
                (
                    CandidateDiskFormatState::TopologyMismatch,
                    Some(fmt.id.to_string()),
                    observed_w,
                    Some(format!(
                        "disk format geometry ({}x{}) does not match target pool ({}x{})",
                        fmt.erasure.sets.len(),
                        observed_w.unwrap_or(0),
                        expected_sets,
                        expected_drives_per_set
                    )),
                )
            } else {
                (CandidateDiskFormatState::MatchingCluster, Some(fmt.id.to_string()), observed_w, None)
            }
        }
        Err(err) => (
            CandidateDiskFormatState::Corrupt,
            None,
            None,
            Some(format!("corrupted format.json: {err}")),
        ),
    }
}

fn classify_added_pool_disk_probe_error(
    pool_idx: usize,
    cmd_line: &str,
    online_count: usize,
    total_in_pool: usize,
    unformatted_count: usize,
    matching_count: usize,
    pool_initializing: bool,
) -> Option<String> {
    if online_count < total_in_pool {
        Some(format!(
            "new pool {pool_idx} (`{cmd_line}`) has only {online_count}/{total_in_pool} reachable drives; all drives must be online before expansion"
        ))
    } else if unformatted_count > 0 && matching_count > 0 {
        if pool_initializing {
            Some(format!(
                "new pool {pool_idx} (`{cmd_line}`) is still initializing local disk formats ({matching_count}/{total_in_pool} formatted); wait for standby format completion and retry preflight"
            ))
        } else {
            Some(format!(
                "new pool {pool_idx} (`{cmd_line}`) mixes {unformatted_count} unformatted drives with {matching_count} formatted drives"
            ))
        }
    } else {
        None
    }
}

fn collect_remote_hosts(endpoints: &EndpointServerPools) -> HashSet<String> {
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

async fn evict_unretained_peer_connection(grid_host: &str, host_port: &str, retained_hosts: &HashSet<String>) {
    if retained_hosts.contains(grid_host) || retained_hosts.contains(host_port) {
        return;
    }
    if !grid_host.is_empty() {
        rustfs_protos::evict_failed_connection_with_log_level(grid_host, rustfs_common::ConnectionEvictionLogLevel::Debug).await;
    }
    if !host_port.is_empty() && host_port != grid_host {
        rustfs_protos::evict_failed_connection_with_log_level(host_port, rustfs_common::ConnectionEvictionLogLevel::Debug).await;
    }
}

async fn propagate_buckets_to_added_pools(
    new_pools: &[Arc<Sets>],
    added_cmds: &HashSet<&str>,
    buckets: &[BucketInfo],
    already_propagated: &mut HashSet<String>,
) -> Result<usize> {
    let mut count = 0usize;
    for bucket in buckets {
        if !already_propagated.insert(bucket.name.clone()) {
            continue;
        }
        for (pool_idx, pool_sets) in new_pools.iter().enumerate() {
            if !added_cmds.contains(pool_sets.endpoints.cmd_line.as_str()) {
                continue;
            }
            let opts = MakeBucketOptions {
                force_create: true,
                ..Default::default()
            };
            match pool_sets.make_bucket(&bucket.name, &opts).await {
                Ok(()) => {
                    count = count.saturating_add(1);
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
                    return Err(Error::other_with_context(
                        "failed to propagate bucket onto expanded pool",
                        format!("bucket `{}`, pool {pool_idx}: {err}", bucket.name),
                    ));
                }
            }
        }
    }
    Ok(count)
}

impl ECStore {
    /// Returns the current topology hot-reload generation for this store instance.
    pub fn topology_generation(&self) -> u64 {
        self.ctx.topology_generation()
    }

    /// Subscribe to monotonic topology hot-reload generation updates for this store instance.
    pub fn subscribe_topology_generation(&self) -> tokio::sync::watch::Receiver<u64> {
        self.ctx.subscribe_topology_generation()
    }

    /// Advance this instance's topology generation monotonically to at least
    /// `min_generation` (used when a newly joined standby peer converges onto an
    /// active cluster's reload generation).
    pub fn sync_topology_generation_at_least(&self, min_generation: u64) -> u64 {
        self.ctx.sync_topology_generation_at_least(min_generation)
    }

    /// Returns true if `other` belongs to the exact same `InstanceContext` as `self`.
    pub fn same_instance_ctx(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.ctx, &other.ctx)
    }

    /// Identify the runtime across topology reloads without keeping it alive.
    pub fn weak_instance_ctx(&self) -> Weak<InstanceContext> {
        Arc::downgrade(&self.ctx)
    }

    /// Return a generation-aware handle that resolves this instance's live [`ECStore`]
    /// and eagerly rebinds to successor generations at hot-reload cutover.
    pub fn dynamic_handle(self: &Arc<Self>) -> DynamicECStoreHandle {
        let cell = Arc::new(std::sync::RwLock::new(self.clone()));
        self.ctx.register_rebindable_store_cell(&cell);
        DynamicECStoreHandle {
            ctx: self.ctx.clone(),
            cell,
        }
    }

    /// Return `(node_count, total_endpoint_drives)` for the currently active
    /// topology on this store's `InstanceContext`, if endpoints are configured.
    pub fn active_topology_node_and_drive_counts(&self) -> Option<(usize, usize)> {
        let endpoints = self.ctx.endpoints()?;
        let nodes = endpoints.get_nodes().len();
        let drives = endpoints.as_ref().iter().map(|pool| pool.endpoints.as_ref().len()).sum();
        Some((nodes, drives))
    }

    /// Retire an superseded `ECStore` generation after atomic cutover: stops every
    /// `Sets` reconnect monitor, closes remote disk clients, evicts decommissioned
    /// peer channels from the connection cache, and closes removed local disk handles.
    pub(crate) async fn retire(&self, retained_remote_hosts: &HashSet<String>, removed_local_disks: Vec<DiskStore>) {
        for pool in &self.pools {
            pool.stop_endpoint_monitor();
        }
        let mut evicted_keys = HashSet::new();
        for disks in self.disk_map.values() {
            for disk in disks.iter().flatten() {
                if !disk.is_local() {
                    let ep = disk.endpoint();
                    let grid_host = ep.grid_host();
                    let host_port = ep.host_port();
                    let _ = disk.close().await;
                    let key = if !grid_host.is_empty() {
                        grid_host.clone()
                    } else {
                        host_port.clone()
                    };
                    if evicted_keys.insert(key) {
                        evict_unretained_peer_connection(&grid_host, &host_port, retained_remote_hosts).await;
                    }
                }
            }
        }
        for disk in removed_local_disks {
            if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
                wrapper.retire_handle();
            }
            let _ = disk.close().await;
        }
    }

    /// Probe candidate disks and erasure formats for an expansion or decommission
    /// preflight check without mutating any disk, directory, or cluster state.
    pub fn probe_candidate_pool_disks<'a>(
        self: &'a Arc<Self>,
        target: &'a EndpointServerPools,
        diff: &'a TopologyDiff,
    ) -> BoxFuture<'a, CandidateDiskProbeReport> {
        Box::pin(async move {
            self.probe_candidate_pool_disks_with_initializing_hosts(target, diff, &HashSet::new())
                .await
        })
    }

    /// Probe candidate disks and erasure formats while accounting for joining peers
    /// whose standby format initialization (`startup_formats_ready`) has not yet
    /// completed, so a mid-write snapshot of freshly created `format.json` files is
    /// reported as a retryable standby-init error instead of a permanent mixed-format
    /// layout failure.
    pub fn probe_candidate_pool_disks_with_initializing_hosts<'a>(
        self: &'a Arc<Self>,
        target: &'a EndpointServerPools,
        diff: &'a TopologyDiff,
        initializing_hosts: &'a HashSet<String>,
    ) -> BoxFuture<'a, CandidateDiskProbeReport> {
        Box::pin(async move {
            let mut errors = Vec::new();
            let mut warnings = Vec::new();
            let mut disks = Vec::new();

            if let Err(err) = preflight_startup_rpc_secret(target) {
                errors.push(format!("internode RPC secret preflight failed: {err}"));
            }

            let active_endpoints = self
                .ctx
                .endpoints()
                .unwrap_or_else(runtime_sources::endpoint_pools_or_default);
            let active_remote_hosts = collect_remote_hosts(&active_endpoints);
            let resolved_parities = Self::validate_storage_class_with_kvs(target, None)
                .ok()
                .and_then(|cfg| cfg.parities_for_sc(crate::config::storageclass::STANDARD));

            let existing_local_snapshot: Vec<(String, std::path::PathBuf, DiskStore)> = {
                let map_arc = self.ctx.local_disk_map();
                let guard = map_arc.read().await;
                guard
                    .iter()
                    .filter_map(|(ep_str, maybe_disk)| {
                        let disk = maybe_disk.as_ref()?.clone();
                        let path = std::path::PathBuf::from(disk.endpoint().get_file_path());
                        Some((ep_str.clone(), path, disk))
                    })
                    .collect()
            };
            let existing_local_snapshot = Arc::new(existing_local_snapshot);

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
                    let local_snapshot = existing_local_snapshot.clone();
                    let active_hosts = active_remote_hosts.clone();

                    futures.push(async move {
                        let host = ep_clone.host_port();
                        let grid_host = ep_clone.grid_host();
                        let ep_str = ep_clone.to_string();

                        if ep_clone.is_local {
                            let file_path = ep_clone.get_file_path().to_string();
                            let candidate_path = std::path::PathBuf::from(&file_path);
                            let matched_existing = local_snapshot
                                .iter()
                                .find(|(k, p, _)| k == &ep_str || p == &candidate_path)
                                .map(|(_, _, d)| d.clone());

                            let existing = match matched_existing {
                                Some(d) => Some(d),
                                None => {
                                    let snap = local_snapshot.clone();
                                    let cp = candidate_path.clone();
                                    tokio::task::spawn_blocking(move || {
                                        let canon_cand = std::fs::canonicalize(&cp).ok()?;
                                        snap.iter()
                                            .find(|(_, p, _)| std::fs::canonicalize(p).ok().as_ref() == Some(&canon_cand))
                                            .map(|(_, _, d)| d.clone())
                                    })
                                    .await
                                    .ok()
                                    .flatten()
                                }
                            };

                            if let Some(disk) = existing {
                                let info_res = disk.disk_info(&DiskInfoOptions::default()).await;
                                let (total_bytes, free_bytes, free_inodes, fs_type, info_err) = match info_res {
                                    Ok(info) => (info.total, info.free, info.free_inodes, info.fs_type, None),
                                    Err(err) => (0, 0, 0, String::new(), Some(err.to_string())),
                                };
                                let (format_state, dep_id, on_disk_w, fmt_err) = match disk
                                    .read_all(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE)
                                    .await
                                {
                                    Ok(raw) => {
                                        classify_probed_format(raw.as_ref(), cluster_id, expected_sets, expected_drives_per_set)
                                    }
                                    Err(DiskError::VolumeNotFound | DiskError::FileNotFound | DiskError::UnformattedDisk) => {
                                        (CandidateDiskFormatState::Unformatted, None, None, None)
                                    }
                                    Err(err) => (
                                        CandidateDiskFormatState::Offline,
                                        None,
                                        None,
                                        Some(format!("failed to read disk format: {err}")),
                                    ),
                                };
                                return CandidateDiskProbe {
                                    pool_index: pool_idx,
                                    endpoint: ep_str,
                                    host,
                                    is_local: true,
                                    reachable: info_err.is_none() && format_state != CandidateDiskFormatState::Offline,
                                    format_state,
                                    deployment_id: dep_id,
                                    total_bytes,
                                    free_bytes,
                                    free_inodes,
                                    fs_type,
                                    on_disk_drives_per_set: on_disk_w,
                                    error: fmt_err.or(info_err),
                                };
                            }

                            // Pure read-only filesystem probe: NEVER call LocalDisk::new on unregistered paths!
                            return match tokio::task::spawn_blocking(move || {
                                probe_local_unregistered_disk_sync(
                                    pool_idx,
                                    ep_str.clone(),
                                    host.clone(),
                                    file_path,
                                    cluster_id,
                                    expected_sets,
                                    expected_drives_per_set,
                                )
                            })
                            .await
                            {
                                Ok(probe) => probe,
                                Err(err) => CandidateDiskProbe {
                                    pool_index: pool_idx,
                                    endpoint: ep_clone.to_string(),
                                    host: ep_clone.host_port(),
                                    is_local: true,
                                    reachable: false,
                                    format_state: CandidateDiskFormatState::Offline,
                                    deployment_id: None,
                                    total_bytes: 0,
                                    free_bytes: 0,
                                    free_inodes: 0,
                                    fs_type: String::new(),
                                    on_disk_drives_per_set: None,
                                    error: Some(format!("local disk probe worker panicked: {err}")),
                                },
                            };
                        }

                        crate::cluster::rpc::http_auth::with_v2_only_rpc_signing(async move {
                            let disk = match crate::disk::new_disk_for_instance(&instance_ctx, &ep_clone, &opt).await {
                                Ok(disk) => disk,
                                Err(err) => {
                                    evict_unretained_peer_connection(&grid_host, &host, &active_hosts).await;
                                    return CandidateDiskProbe {
                                        pool_index: pool_idx,
                                        endpoint: ep_str,
                                        host,
                                        is_local: false,
                                        reachable: false,
                                        format_state: CandidateDiskFormatState::Offline,
                                        deployment_id: None,
                                        total_bytes: 0,
                                        free_bytes: 0,
                                        free_inodes: 0,
                                        fs_type: String::new(),
                                        on_disk_drives_per_set: None,
                                        error: Some(err.to_string()),
                                    };
                                }
                            };

                            let info_res = disk.disk_info(&DiskInfoOptions::default()).await;
                            let (total_bytes, free_bytes, free_inodes, fs_type, info_err) = match info_res {
                                Ok(info) => (info.total, info.free, info.free_inodes, info.fs_type, None),
                                Err(err) => (0, 0, 0, String::new(), Some(err.to_string())),
                            };

                            let (format_state, dep_id, on_disk_w, fmt_err) =
                                match disk.read_all(RUSTFS_META_BUCKET, FORMAT_CONFIG_FILE).await {
                                    Ok(raw) => {
                                        classify_probed_format(raw.as_ref(), cluster_id, expected_sets, expected_drives_per_set)
                                    }
                                    Err(DiskError::VolumeNotFound | DiskError::FileNotFound | DiskError::UnformattedDisk) => {
                                        (CandidateDiskFormatState::Unformatted, None, None, None)
                                    }
                                    Err(err) => (
                                        CandidateDiskFormatState::Offline,
                                        None,
                                        None,
                                        Some(format!("failed to read disk format: {err}")),
                                    ),
                                };

                            let _ = disk.close().await;
                            evict_unretained_peer_connection(&grid_host, &host, &active_hosts).await;

                            CandidateDiskProbe {
                                pool_index: pool_idx,
                                endpoint: ep_str,
                                host,
                                is_local: false,
                                reachable: info_err.is_none() && format_state != CandidateDiskFormatState::Offline,
                                format_state,
                                deployment_id: dep_id,
                                total_bytes,
                                free_bytes,
                                free_inodes,
                                fs_type,
                                on_disk_drives_per_set: on_disk_w,
                                error: fmt_err.or(info_err),
                            }
                        })
                        .await
                    });
                }

                let mut indexed_probes: Vec<(usize, CandidateDiskProbe)> = stream::iter(futures.into_iter().enumerate())
                    .map(|(idx, fut)| async move { (idx, fut.await) })
                    .buffer_unordered(16)
                    .collect()
                    .await;
                indexed_probes.sort_by_key(|(idx, _)| *idx);
                let pool_probes: Vec<CandidateDiskProbe> = indexed_probes.into_iter().map(|(_, p)| p).collect();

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
                    // or already formatted with THIS cluster's deployment ID in quorum). If any peer in this
                    // added pool has not yet finished standby format initialization, a mid-write snapshot of
                    // `Unformatted` + `MatchingCluster` drives is transient and must stay retryable.
                    let pool_initializing = pool_eps
                        .endpoints
                        .as_ref()
                        .iter()
                        .any(|ep| initializing_hosts.contains(&ep.host_port()));
                    if let Some(err) = classify_added_pool_disk_probe_error(
                        pool_idx,
                        &pool_eps.cmd_line,
                        online_count,
                        total_in_pool,
                        unformatted_count,
                        matching_count,
                        pool_initializing,
                    ) {
                        errors.push(err);
                    }
                } else if pool_eps.drives_per_set > 0 {
                    // Retained/surviving pool must maintain strict write quorum per erasure set:
                    // when data == parity, write quorum is `data + 1` (preventing 50/50 split-brain).
                    let parity = resolved_parities
                        .as_ref()
                        .and_then(|v| v.get(pool_idx).copied())
                        .or_else(|| crate::store::init_format::ec_drives_no_config(pool_eps.drives_per_set).ok())
                        .unwrap_or(0);
                    let data = pool_eps.drives_per_set.saturating_sub(parity);
                    let required_per_set = if data > 0 && data == parity { data + 1 } else { data.max(1) };
                    for (set_idx, set_probes) in pool_probes.chunks(pool_eps.drives_per_set).enumerate() {
                        let set_online = set_probes
                            .iter()
                            .filter(|p| p.reachable && p.format_state == CandidateDiskFormatState::MatchingCluster)
                            .count();
                        if set_online < required_per_set {
                            errors.push(format!(
                            "surviving pool {pool_idx} set {set_idx} has only {set_online}/{} healthy drives (need at least {required_per_set} for write quorum)",
                            pool_eps.drives_per_set
                        ));
                        }
                    }
                }

                disks.extend(pool_probes);
            }

            // Cross-check every added pool's stripe width `W` against retained pool 0's
            // actual on-disk `format.json` width (never trusting in-memory config alone).
            if diff.kind == TopologyTransitionKind::Expand
                && let Some(observed_on_disk_width) = disks
                    .iter()
                    .find(|p| p.pool_index == 0 && p.format_state == CandidateDiskFormatState::MatchingCluster)
                    .and_then(|p| p.on_disk_drives_per_set)
            {
                for added in &diff.added_pools {
                    if added.drives_per_set != observed_on_disk_width {
                        errors.push(format!(
                            "added pool {} (`{}`) stripe width {} does not match active pool 0 on-disk format stripe width {}",
                            added.pool_index, added.cmd_line, added.drives_per_set, observed_on_disk_width
                        ));
                    }
                }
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
        })
    }

    /// Execute a zero-downtime live pool topology hot-reload, returning the newly
    /// published generation `Arc<ECStore>` without closing listeners or restarting
    /// the process.
    pub fn prepare_and_commit_topology_reload(
        self: &Arc<Self>,
        server_addr: SocketAddr,
        target_endpoints: EndpointServerPools,
        target_setup_type: SetupType,
        mode: TopologyReloadMode,
        shutdown_token: CancellationToken,
        topology_fingerprint: Option<String>,
    ) -> BoxFuture<'_, Result<TopologyReloadOutcome>> {
        self.prepare_and_commit_topology_reload_with_barrier(
            server_addr,
            target_endpoints,
            target_setup_type,
            mode,
            shutdown_token,
            topology_fingerprint,
            || async { Ok(()) },
        )
    }

    /// Execute a two-phase zero-downtime live pool topology hot-reload, invoking
    /// `before_cutover` strictly AFTER `pool.bin` has been durably committed across
    /// quorum and strictly BEFORE this node switches live S3 traffic to the new
    /// `ECStore` generation.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_and_commit_topology_reload_with_barrier<'a, F, Fut>(
        self: &'a Arc<Self>,
        server_addr: SocketAddr,
        target_endpoints: EndpointServerPools,
        target_setup_type: SetupType,
        mode: TopologyReloadMode,
        shutdown_token: CancellationToken,
        topology_fingerprint: Option<String>,
        before_cutover: F,
    ) -> BoxFuture<'a, Result<TopologyReloadOutcome>>
    where
        F: FnOnce() -> Fut + Send + 'a,
        Fut: std::future::Future<Output = Result<()>> + Send + 'a,
    {
        self.prepare_and_commit_topology_reload_with_cutover(
            server_addr,
            target_endpoints,
            target_setup_type,
            mode,
            shutdown_token,
            topology_fingerprint,
            before_cutover,
            |_new_ec| async { Ok(()) },
        )
    }

    /// Execute a two-phase zero-downtime live pool topology hot-reload with a unified
    /// atomic `on_cutover` hook so upper-layer `ServerContextSlot` / `AppContext` / `IAM`
    /// handles switch in lockstep with `ECStore` and `BucketMetadataSys`.
    #[allow(clippy::too_many_arguments)]
    pub fn prepare_and_commit_topology_reload_with_cutover<'a, F, Fut, C, CFut>(
        self: &'a Arc<Self>,
        server_addr: SocketAddr,
        target_endpoints: EndpointServerPools,
        target_setup_type: SetupType,
        mode: TopologyReloadMode,
        shutdown_token: CancellationToken,
        topology_fingerprint: Option<String>,
        before_cutover: F,
        on_cutover: C,
    ) -> BoxFuture<'a, Result<TopologyReloadOutcome>>
    where
        F: FnOnce() -> Fut + Send + 'a,
        Fut: std::future::Future<Output = Result<()>> + Send + 'a,
        C: FnOnce(Arc<Self>) -> CFut + Send + 'a,
        CFut: std::future::Future<Output = Result<()>> + Send + 'a,
    {
        Box::pin(async move {
            let started = Instant::now();
            let movement_gate = self.ctx.movement_start_gate();
            let _movement_guard = movement_gate.lock().await;
            let _start_guard = self.start_gate.lock().await;

            self.ensure_not_retired()?;
            if self.is_rebalance_started().await {
                return Err(Error::other("cannot hot-reload pool topology while a rebalance is in progress"));
            }
            if self.is_decommission_running().await {
                return Err(Error::other("cannot hot-reload pool topology while a pool decommission is in progress"));
            }

            let current_endpoints = self
                .ctx
                .endpoints()
                .unwrap_or_else(runtime_sources::endpoint_pools_or_default);
            let current_pool_meta = self.pool_meta.read().await.clone();

            let diff = analyze_topology_transition(&current_endpoints, &target_endpoints, &current_pool_meta, Some(mode));
            if !diff.errors.is_empty() {
                return Err(Error::other_with_context("topology reload rejected", diff.errors.join("; ")));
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
            let target_storage_class =
                crate::config::storageclass::lookup_config_for_pools(&target_sc_kvs, &target_drive_counts)?;
            if let Some(locked_policy) = self.locked_erasure_policy()
                && let Some(&first_width) = target_drive_counts.first()
                && let Some(target_policy) =
                    crate::config::storageclass::ClusterErasurePolicyLock::from_config(first_width, &target_storage_class)
            {
                locked_policy.validate_against(
                    target_policy.stripe_width,
                    target_policy.standard_parity,
                    target_policy.rrs_parity,
                )?;
            }
            let target_storage_class_arc = Arc::new(target_storage_class.clone());

            // Capture existing buckets BEFORE topology swap (propagating errors!) so every
            // existing bucket directory exists on newly added pools before traffic cutover.
            let existing_buckets = if mode == TopologyReloadMode::Expand {
                self.list_buckets_for_metadata_startup().await?
            } else {
                Vec::new()
            };

            let previous_pool_count = self.pools.len();
            let promoted_pool0 = is_single_pool_local_promotion(&current_endpoints, &target_endpoints);
            let mut old_to_new_pool = HashMap::new();
            for (new_idx, pool_eps) in target_endpoints.as_ref().iter().enumerate() {
                if promoted_pool0 && new_idx == 0 {
                    old_to_new_pool.insert(0, 0);
                    continue;
                }
                if let Some((old_idx, _)) = current_endpoints
                    .as_ref()
                    .iter()
                    .enumerate()
                    .find(|(_, cur)| cur.cmd_line == pool_eps.cmd_line)
                {
                    old_to_new_pool.insert(old_idx, new_idx);
                }
            }

            // Stage local disks, lock clients, and local peer identity WITHOUT mutating
            // any live registry until atomic cutover.
            let staged_local_identities: Vec<String> = target_endpoints
                .as_ref()
                .iter()
                .flat_map(|pool| pool.endpoints.as_ref().iter())
                .filter(|ep| ep.is_local)
                .map(|ep| ep.host_port())
                .filter(|hp| !hp.is_empty())
                .collect();
            let _staged_local_identities_guard = self.ctx.register_staged_local_identities(staged_local_identities);
            let mut staged_locals =
                runtime_sources::prepare_staged_local_disks_for_reload(&self.ctx, target_endpoints.clone()).await?;
            let staged_lock_clients = build_staged_lock_clients_map(&target_endpoints);
            let staged_lock_registry = runtime_sources::LockRegistry::new(staged_lock_clients.clone());
            let mut host = server_addr.ip().to_string();
            if host.is_empty() {
                host = runtime_sources::rustfs_host().await;
            }
            let mut port = server_addr.port().to_string();
            if port.is_empty() {
                port = runtime_sources::rustfs_port().to_string();
            }
            let staged_local_node_name = resolve_local_peer_name(&target_endpoints, &host, &port);
            let active_remote_hosts = collect_remote_hosts(&current_endpoints);
            let retained_remote_hosts = collect_remote_hosts(&target_endpoints);

            let mut opened_remote_disks: Vec<DiskStore> = Vec::new();
            let mut created_sets: Vec<Arc<Sets>> = Vec::new();
            let mut pool_meta_persisted_by_writer = false;

            let build_result: Result<(Arc<ECStore>, HashSet<String>, usize)> = async {
            let added_cmds: HashSet<&str> = diff.added_pools.iter().map(|p| p.cmd_line.as_str()).collect();
            let mut new_pools = Vec::with_capacity(target_endpoints.as_ref().len());
            let mut new_disk_map = HashMap::with_capacity(target_endpoints.as_ref().len());
            let mut pool_meta_bootstrap_authorities = Vec::with_capacity(target_endpoints.as_ref().len());
            let mut expected_on_disk_width: Option<usize> = None;

            for (i, pool_eps) in target_endpoints.as_ref().iter().enumerate() {
                let is_added_pool = added_cmds.contains(pool_eps.cmd_line.as_str());
                // Single-creator invariant: ONLY the node owning endpoint 0 of pool `i`
                // may create `format.json` on unformatted drives in pool `i`.
                let allow_format_creator = pool_first_endpoint_is_local(pool_eps);

                let parity_drives = default_pool_parities.get(i).copied().ok_or_else(|| {
                    Error::other_with_context("topology reload failed to resolve pool parity", format!("pool {i}"))
                })?;

                let (mut disks, errs) = init_format::init_disks_with_staged_locals(
                    &self.ctx,
                    &pool_eps.endpoints,
                    &DiskOption {
                        cleanup: false,
                        health_check: true,
                    },
                    &staged_locals.local_disk_map,
                )
                .await;
                for disk in disks.iter().flatten() {
                    if !disk.is_local() {
                        opened_remote_disks.push(disk.clone());
                    }
                }
                check_disk_fatal_errs(&errs)?;

                let loaded_format = {
                    let mut times = 0_u32;
                    let mut interval = 1_u64;
                    loop {
                        match init_format::connect_load_init_formats_staged(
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
                                break Err(Error::other_with_context(
                                    "topology reload failed to load pool format after retries",
                                    format!("pool {i} after {times} retries: {e}"),
                                ));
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
                    return Err(Error::InconsistentDisk);
                }
                let on_disk_width = fm.erasure.sets.first().map_or(0, Vec::len);
                if let Some(expected_w) = expected_on_disk_width {
                    if on_disk_width != expected_w {
                        return Err(Error::InvalidArgument(
                            "pool".to_owned(),
                            "topology".to_owned(),
                            format!(
                                "topology reload rejected: pool {i} on-disk format stripe width {on_disk_width} does not match pool 0 stripe width {expected_w}"
                            ),
                        ));
                    }
                } else {
                    expected_on_disk_width = Some(on_disk_width);
                }
                pool_meta_bootstrap_authorities.push(if is_added_pool {
                    loaded_format.pool_meta_bootstrap_authority
                } else {
                    PoolMetaBootstrapAuthority::None
                });

                runtime_sources::sync_staged_local_disks_with_quorum(&mut staged_locals, i, pool_eps, &disks);
                for disk in disks.iter().flatten() {
                    disk.enable_health_check();
                }

                let sets = Sets::new_with_staged_resources(
                    disks.clone(),
                    pool_eps,
                    &fm,
                    i,
                    parity_drives,
                    self.ctx.clone(),
                    Some(target_setup_type == SetupType::DistErasure),
                    staged_locals.set_drives.get(i).map(Vec::as_slice),
                    Some(&staged_lock_registry),
                    Some(staged_local_node_name.clone()),
                )
                .await?;
                created_sets.push(sets.clone());
                new_pools.push(sets);
                new_disk_map.insert(i, disks);
            }

            let mut propagated_names = HashSet::new();
            let mut buckets_propagated = 0usize;
            if mode == TopologyReloadMode::Expand && !existing_buckets.is_empty() {
                buckets_propagated = buckets_propagated.saturating_add(
                    propagate_buckets_to_added_pools(&new_pools, &added_cmds, &existing_buckets, &mut propagated_names).await?,
                );
            }

            let remapped_rebalance_meta = {
                let current_rebal = self.rebalance_meta.read().await.clone();
                current_rebal.map(|mut meta| {
                    if !meta.pool_stats.is_empty() {
                        let mut next_stats =
                            vec![crate::services::rebalance::RebalanceStats::default(); target_endpoints.as_ref().len()];
                        for (&old_idx, &new_idx) in &old_to_new_pool {
                            if let Some(stat) = meta.pool_stats.get(old_idx)
                                && let Some(slot) = next_stats.get_mut(new_idx)
                            {
                                *slot = stat.clone();
                            }
                        }
                        meta.pool_stats = next_stats;
                    }
                    meta
                })
            };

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
                rebalance_meta: RwLock::new(remapped_rebalance_meta),
                decommission_cancelers: RwLock::new(vec![None; target_endpoints.as_ref().len()]),
                start_gate: Mutex::new(()),
                pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::new(pool_meta_write_state),
                ctx: self.ctx.clone(),
                bucket_fence_registry: self.bucket_fence_registry.clone(),
                bucket_validation: Default::default(),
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
            let mut bootstrap_pending_attempt = 0usize;
            let mut lock_retry_attempt = 0usize;
            loop {
                let init_result = {
                    // Serialize the elected writer's staged `pool.bin` commit against the
                    // still-live generation's `pool_meta_save_gate` (matching lock order:
                    // `movement_start_gate -> start_gate -> pool_meta_save_gate -> ns_lock`),
                    // releasing the gate immediately after each attempt so backoff and
                    // `before_cutover` never hold it.
                    let _live_pool_meta_save_guard = if elected_bootstrap_writer {
                        Some(tokio::select! {
                            _ = shutdown_token.cancelled() => {
                                return Err(Error::other("topology reload cancelled while waiting for pool metadata save gate"));
                            }
                            guard = self.pool_meta_save_gate.write() => guard,
                        })
                    } else {
                        None
                    };
                    new_ec.init_pool_metadata_for_startup().await
                };
                match init_result {
                    Ok(_) => {
                        if elected_bootstrap_writer {
                            pool_meta_persisted_by_writer = true;
                        }
                        break;
                    }
                    Err(err)
                        if is_pool_meta_bootstrap_pending(&err)
                            && bootstrap_pending_attempt < NON_WRITER_POOL_META_WAIT_ATTEMPTS =>
                    {
                        bootstrap_pending_attempt = bootstrap_pending_attempt.saturating_add(1);
                        tokio::select! {
                            _ = shutdown_token.cancelled() => {
                                return Err(Error::other("topology reload cancelled while waiting for pool.bin commit"));
                            }
                            _ = sleep(NON_WRITER_POOL_META_WAIT_INTERVAL) => {}
                        }
                    }
                    Err(err)
                        if crate::core::pools::is_pool_activation_lock_timeout(&err)
                            && lock_retry_attempt < POOL_META_LOCK_RETRY_MAX_ATTEMPTS =>
                    {
                        lock_retry_attempt = lock_retry_attempt.saturating_add(1);
                        let backoff_ms = POOL_META_LOCK_RETRY_BASE_MS
                            .saturating_mul(1_u64 << (lock_retry_attempt - 1).min(4))
                            .min(POOL_META_LOCK_RETRY_MAX_MS);
                        let backoff = Duration::from_millis(backoff_ms);
                        warn!(
                            event = EVENT_TOPOLOGY_RELOAD_STAGE,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_TOPOLOGY_RELOAD,
                            stage = "pool_meta_lock_retry",
                            elected_bootstrap_writer,
                            attempt = lock_retry_attempt,
                            max_attempts = POOL_META_LOCK_RETRY_MAX_ATTEMPTS,
                            retry_delay_ms = backoff_ms,
                            error = %err,
                            "Topology reload pool.bin lock timed out; retrying after backoff"
                        );
                        #[cfg(test)]
                        if let Some(hook) = TEST_POOL_META_LOCK_RETRY_HOOK
                            .lock()
                            .expect("pool meta lock retry hook mutex")
                            .clone()
                        {
                            hook(lock_retry_attempt);
                        }
                        tokio::select! {
                            _ = shutdown_token.cancelled() => {
                                return Err(Error::other("topology reload cancelled while retrying pool.bin lock"));
                            }
                            _ = sleep(backoff) => {}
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

            Ok((new_ec, propagated_names, buckets_propagated))
        }
        .await;

            let (new_ec, mut propagated_names, mut buckets_propagated) = match build_result {
                Ok(result) => result,
                Err(err) => {
                    for sets in created_sets {
                        sets.stop_endpoint_monitor();
                    }
                    for disk in opened_remote_disks {
                        let ep = disk.endpoint();
                        let grid_host = ep.grid_host();
                        let host_port = ep.host_port();
                        let _ = disk.close().await;
                        evict_unretained_peer_connection(&grid_host, &host_port, &active_remote_hosts).await;
                    }
                    runtime_sources::abort_staged_local_disks_for_reload(staged_locals).await;
                    if pool_meta_persisted_by_writer
                        && !err.to_string().contains("already activated")
                        && let Err(rb_err) = self.rollback_pool_meta_after_failed_reload(&current_pool_meta).await
                    {
                        warn!(
                            event = EVENT_TOPOLOGY_RELOAD_STAGE,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_TOPOLOGY_RELOAD,
                            stage = "rollback_pool_meta",
                            error = %rb_err,
                            "Failed to roll back pool.bin after aborted staged hot-reload"
                        );
                    }
                    return Err(err);
                }
            };

            // Hold exclusive `bucket_topology_gate` across the final delta bucket sync
            // and atomic RCU cutover so concurrent `CreateBucket` operations cannot
            // straddle old/new generations or miss bucket propagation on expanded pools.
            let bucket_gate = self.ctx.bucket_topology_gate();
            let _bucket_cutover_guard = bucket_gate.write().await;

            if mode == TopologyReloadMode::Expand {
                let added_cmds: HashSet<&str> = diff.added_pools.iter().map(|p| p.cmd_line.as_str()).collect();
                let latest_buckets = self.list_buckets_for_metadata_startup().await?;
                buckets_propagated = buckets_propagated.saturating_add(
                    propagate_buckets_to_added_pools(&new_ec.pools, &added_cmds, &latest_buckets, &mut propagated_names).await?,
                );
            }

            // Pin the retiring store generation to the previous storage class snapshot
            // so any in-flight requests still finishing on `self` never observe a
            // mismatched pool count after the active storage class switches over.
            let previous_storage_class = runtime_sources::storage_class_config_snapshot();
            for pool in &self.pools {
                for set in &pool.disk_set {
                    set.set_storage_class_config_override(Some(previous_storage_class.clone()));
                }
            }

            // Atomic RCU cutover: commit staged local disk registries (including shifted
            // `pool_idx` on surviving disks and pruned `local_disk_id_map`), lock clients,
            // positional state, storage class, BucketMetadataSys, and upper-layer handles.
            let removed_local_disks = runtime_sources::commit_staged_local_disks_for_reload(&self.ctx, staged_locals).await?;
            self.ctx.reconcile_positional_pool_state(&old_to_new_pool);
            self.ctx.delete_recovery_hints().reset_on_topology_reload(&old_to_new_pool);
            runtime_sources::replace_lock_clients(staged_lock_clients);
            runtime_sources::set_local_node_name(staged_local_node_name).await;

            crate::config::set_global_storage_class(target_storage_class);
            for pool in &new_ec.pools {
                for set in &pool.disk_set {
                    set.set_storage_class_config_override(None);
                }
            }
            self.ctx.replace_endpoints(target_endpoints.clone());
            self.ctx.update_erasure_type(target_setup_type.clone()).await;
            let node_count = u64::try_from(target_endpoints.get_nodes().len().max(1)).unwrap_or(1);
            self.ctx.replace_bucket_monitor(node_count);
            self.ctx.rebind_bucket_metadata_store_sync(&new_ec);
            if target_setup_type == SetupType::DistErasure {
                crate::bucket::metadata_sys::ensure_refresh_buckets_metadata_loop_started(&self.ctx);
            }
            self.ctx.set_live_store(&new_ec);
            runtime_sources::replace_object_store(new_ec.clone());
            on_cutover(new_ec.clone()).await?;
            drop(_bucket_cutover_guard);
            let _ = replace_global_notification_sys(target_endpoints.clone(), topology_fingerprint).await;
            let generation = self.ctx.advance_topology_generation();

            // Retire Gen-N-1 background monitors/connections and transfer per-generation
            // background supervisors onto `new_ec`.
            self.retire(&retained_remote_hosts, removed_local_disks).await;
            let _ = new_ec.spawn_generation_background_workers(&target_endpoints, &shutdown_token);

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
        crate::runtime::sources::ensure_test_rpc_secret();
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
        crate::runtime::sources::ensure_test_rpc_secret();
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

    #[test]
    fn analyze_topology_transition_rejects_surviving_pool_reordering_during_decommission() {
        let current = EndpointServerPools::from(vec![
            make_pool(0, "node-a", 4),
            make_pool(1, "node-b", 4),
            make_pool(2, "node-c", 4),
        ]);
        // Remove Pool 0 (completed), but swap surviving Pool 1 and Pool 2!
        let target = EndpointServerPools::from(vec![make_pool(0, "node-c", 4), make_pool(1, "node-b", 4)]);
        let meta = pool_meta_from(&current, &[0]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Decommission));
        assert_eq!(diff.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff.errors.iter().any(|e| e.contains("reordering surviving pools")),
            "expected surviving pool reordering error, got {:?}",
            diff.errors
        );
    }

    #[test]
    fn analyze_topology_transition_accepts_local_to_distributed_promotion() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let mut local_pool = make_pool(0, "local-a", 4);
        for ep in local_pool.endpoints.as_mut() {
            ep.is_local = true;
        }
        let remote_pool = make_pool(1, "remote-b", 4);
        let current = EndpointServerPools::from(vec![local_pool.clone()]);
        let target = EndpointServerPools::from(vec![local_pool, remote_pool]);
        let meta = pool_meta_from(&current, &[]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Expand));
        assert_eq!(diff.kind, TopologyTransitionKind::Expand);
        assert!(diff.errors.is_empty(), "unexpected errors: {:?}", diff.errors);
        assert_eq!(diff.retained_pools.len(), 1);
        assert_eq!(diff.added_pools.len(), 1);
    }

    #[test]
    fn analyze_topology_transition_rejects_expand_when_completed_decommission_pool_remains() {
        let current = EndpointServerPools::from(vec![make_pool(0, "node-a", 4), make_pool(1, "node-b", 4)]);
        let target = EndpointServerPools::from(vec![
            make_pool(0, "node-a", 4),
            make_pool(1, "node-b", 4),
            make_pool(2, "node-c", 4),
        ]);
        let meta = pool_meta_from(&current, &[0]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Expand));
        assert_eq!(diff.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff.errors.iter().any(|e| e.contains("has already completed decommission")),
            "expected completed-decommission blocking error on expand, got {:?}",
            diff.errors
        );
    }

    #[test]
    fn analyze_topology_transition_rejects_mixed_stripe_width_expansion() {
        let current = EndpointServerPools::from(vec![make_pool(0, "node-a", 4)]);
        let target = EndpointServerPools::from(vec![make_pool(0, "node-a", 4), make_pool(1, "node-single", 1)]);
        let meta = pool_meta_from(&current, &[]);

        let diff = analyze_topology_transition(&current, &target, &meta, Some(TopologyReloadMode::Expand));
        assert_eq!(diff.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff.errors.iter().any(|e| e.contains("erasure stripe width mismatch")),
            "expected stripe width mismatch error for 4-drive + 1-drive pool, got {:?}",
            diff.errors
        );

        let current_w8 = EndpointServerPools::from(vec![make_pool(0, "node-a", 8)]);
        let target_w8_w4 = EndpointServerPools::from(vec![make_pool(0, "node-a", 8), make_pool(1, "node-b", 4)]);
        let meta_w8 = pool_meta_from(&current_w8, &[]);
        let diff_w8 = analyze_topology_transition(&current_w8, &target_w8_w4, &meta_w8, Some(TopologyReloadMode::Expand));
        assert_eq!(diff_w8.kind, TopologyTransitionKind::Invalid);
        assert!(
            diff_w8.errors.iter().any(|e| e.contains("erasure stripe width mismatch")),
            "expected stripe width mismatch error for W=8 + W=4, got {:?}",
            diff_w8.errors
        );
    }

    #[test]
    fn analyze_topology_transition_accepts_uniform_1x1_and_multiset_same_width() {
        crate::runtime::sources::ensure_test_rpc_secret();
        let current_1x1 = EndpointServerPools::from(vec![make_pool(0, "node-a", 1)]);
        let target_1x1 = EndpointServerPools::from(vec![make_pool(0, "node-a", 1), make_pool(1, "node-b", 1)]);
        let meta_1x1 = pool_meta_from(&current_1x1, &[]);
        let diff_1x1 = analyze_topology_transition(&current_1x1, &target_1x1, &meta_1x1, Some(TopologyReloadMode::Expand));
        assert_eq!(diff_1x1.kind, TopologyTransitionKind::Expand, "errors: {:?}", diff_1x1.errors);
        assert!(diff_1x1.errors.is_empty(), "1x1+1x1 should have no errors: {:?}", diff_1x1.errors);

        let mut p0_4x4 = make_pool(0, "pool0-node", 16);
        p0_4x4.set_count = 1;
        p0_4x4.drives_per_set = 16;
        let mut p1_4x8 = make_pool(1, "pool1-node", 32);
        p1_4x8.set_count = 2;
        p1_4x8.drives_per_set = 16;
        let current_4x4 = EndpointServerPools::from(vec![p0_4x4.clone()]);
        let target_4x4_4x8 = EndpointServerPools::from(vec![p0_4x4, p1_4x8]);
        let meta_4x4 = pool_meta_from(&current_4x4, &[]);
        let diff_4x4 = analyze_topology_transition(&current_4x4, &target_4x4_4x8, &meta_4x4, Some(TopologyReloadMode::Expand));
        assert_eq!(diff_4x4.kind, TopologyTransitionKind::Expand, "errors: {:?}", diff_4x4.errors);
        assert!(diff_4x4.errors.is_empty(), "4x4+4x8 (1x16 + 2x16) should succeed: {:?}", diff_4x4.errors);
    }

    #[test]
    fn probe_local_unregistered_disk_sync_is_purely_read_only_without_creating_rustfs_sys() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path_str = dir.path().display().to_string();
        let probe = probe_local_unregistered_disk_sync(1, path_str.clone(), String::new(), path_str, uuid::Uuid::new_v4(), 1, 4);
        assert!(probe.reachable, "empty candidate directory should be reachable: {probe:?}");
        assert_eq!(probe.format_state, CandidateDiskFormatState::Unformatted);
        assert!(probe.total_bytes > 0, "statvfs should report positive total_bytes");
        assert!(
            !dir.path().join(RUSTFS_META_BUCKET).exists(),
            "read-only candidate probe MUST NOT create .rustfs.sys directory"
        );
        let entries: Vec<_> = std::fs::read_dir(dir.path()).expect("read_dir").collect();
        assert!(
            entries.is_empty(),
            "read-only candidate probe MUST NOT leave any probe or reserve files behind: {entries:?}"
        );
    }

    #[test]
    fn added_pool_disk_probe_treats_mid_init_partial_format_as_retryable() {
        let cmd = "http://b6-n{13...24}:9000/data/rustfs{1...4}";

        // While joining peers still have startup_formats_ready == false, probing concurrently
        // with `write_format_file_all` can see a mix of `Unformatted` and `MatchingCluster`
        // drives. That snapshot must be reported as retryable standby initialization rather
        // than a permanent mixed-format layout failure.
        let initializing_err = classify_added_pool_disk_probe_error(2, cmd, 48, 48, 13, 35, true)
            .expect("mid-init partial format must still block ready=true");
        assert!(
            initializing_err.contains("still initializing local disk formats")
                && initializing_err.contains("35/48 formatted")
                && !initializing_err.contains("mixes"),
            "unexpected error for initializing pool: {initializing_err}"
        );

        // Once all peers in the added pool report formats_ready == true, a residual mix of
        // unformatted and formatted drives remains a hard blocking layout error.
        let settled_err = classify_added_pool_disk_probe_error(2, cmd, 48, 48, 13, 35, false)
            .expect("settled mixed-format pool must fail preflight");
        assert!(
            settled_err.contains("mixes 13 unformatted drives with 35 formatted drives"),
            "unexpected error for settled mixed pool: {settled_err}"
        );

        // Unreachable drives always fail with reachability error even during initialization.
        let offline_err =
            classify_added_pool_disk_probe_error(2, cmd, 47, 48, 12, 35, true).expect("offline drives must fail preflight");
        assert!(
            offline_err.contains("has only 47/48 reachable drives"),
            "unexpected error for offline drives: {offline_err}"
        );

        // Uniform all-unformatted or all-matching pools pass pool-level consistency.
        assert_eq!(classify_added_pool_disk_probe_error(2, cmd, 48, 48, 48, 0, true), None);
        assert_eq!(classify_added_pool_disk_probe_error(2, cmd, 48, 48, 0, 48, false), None);
    }

    #[test]
    fn analyze_topology_transition_validates_all_stripe_widths_1_to_16_and_w8_multi_scale_expansions() {
        // 1. User's exact W=8 multi-scale expansion chain: 4x2 (1x8) -> +4x8 (4x8) -> +8x2 (2x8) -> +16x24 (48x8).
        let make_remote_pool = |pool_idx: usize, nodes: usize, drives: usize, sets: usize, width: usize| -> PoolEndpoints {
            let mut eps = Vec::with_capacity(nodes * drives);
            for d in 1..=drives {
                for n in 1..=nodes {
                    let mut ep = Endpoint::try_from(format!("http://p{pool_idx}-n{n}:9000/data/d{d}").as_str()).unwrap();
                    ep.set_pool_index(pool_idx);
                    eps.push(ep);
                }
            }
            PoolEndpoints {
                legacy: false,
                set_count: sets,
                drives_per_set: width,
                endpoints: Endpoints::from(eps),
                cmd_line: format!("http://p{pool_idx}-n{{1...{nodes}}}:9000/data/d{{1...{drives}}}"),
                platform: String::new(),
            }
        };

        let p0_4x2 = make_remote_pool(0, 4, 2, 1, 8);
        let p1_4x8 = make_remote_pool(1, 4, 8, 4, 8);
        let p2_8x2 = make_remote_pool(2, 8, 2, 2, 8);
        let p3_16x24 = make_remote_pool(3, 16, 24, 48, 8);

        let cur = EndpointServerPools::from(vec![p0_4x2.clone()]);
        let meta = pool_meta_from(&cur, &[]);

        for (label, target_pools) in [
            ("4x2 -> +4x8", vec![p0_4x2.clone(), p1_4x8.clone()]),
            ("4x2 -> +8x2", vec![p0_4x2.clone(), p2_8x2.clone()]),
            ("4x2 -> +4x8 -> +8x2 -> +16x24", vec![p0_4x2.clone(), p1_4x8, p2_8x2, p3_16x24]),
        ] {
            let target = EndpointServerPools::from(target_pools);
            let diff = analyze_topology_transition(&cur, &target, &meta, Some(TopologyReloadMode::Expand));
            assert_eq!(diff.kind, TopologyTransitionKind::Expand, "{label}: errors={:?}", diff.errors);
            assert!(diff.errors.is_empty(), "{label}: unexpected errors={:?}", diff.errors);
            assert!(
                diff.target_pools.iter().all(|p| p.drives_per_set == 8),
                "{label}: every pool must maintain W=8"
            );
        }

        // Incompatible stripe width on expansion (4x2 W=8 -> +4x3 W=12) MUST be rejected.
        let p1_4x3_bad = make_remote_pool(1, 4, 3, 1, 12);
        let bad_target = EndpointServerPools::from(vec![p0_4x2, p1_4x3_bad]);
        let bad_diff = analyze_topology_transition(&cur, &bad_target, &meta, Some(TopologyReloadMode::Expand));
        assert!(
            bad_diff.errors.iter().any(|e| e.contains("erasure stripe width mismatch")),
            "4x2 + 4x3 must reject stripe width drift: {:?}",
            bad_diff.errors
        );

        // 2. Every stripe width W in 1..=16 accepts uniform multi-pool expansion and rejects width drift.
        for width in 1usize..=crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT {
            let p0 = make_remote_pool(0, 1, width, 1, width);
            let p1_ok = make_remote_pool(1, 2, width, 2, width);
            let cur_w = EndpointServerPools::from(vec![p0.clone()]);
            let meta_w = pool_meta_from(&cur_w, &[]);
            let tgt_ok = EndpointServerPools::from(vec![p0.clone(), p1_ok]);
            let diff_ok = analyze_topology_transition(&cur_w, &tgt_ok, &meta_w, Some(TopologyReloadMode::Expand));
            assert!(
                diff_ok.errors.is_empty(),
                "W={width} uniform expansion must succeed: {:?}",
                diff_ok.errors
            );

            let other_width = if width == 16 { 8 } else { width + 1 };
            let p1_drift = make_remote_pool(1, 1, other_width, 1, other_width);
            let tgt_drift = EndpointServerPools::from(vec![p0, p1_drift]);
            let diff_drift = analyze_topology_transition(&cur_w, &tgt_drift, &meta_w, Some(TopologyReloadMode::Expand));
            assert!(
                diff_drift.errors.iter().any(|e| e.contains("erasure stripe width mismatch")),
                "W={width} -> W={other_width} drift must be rejected: {:?}",
                diff_drift.errors
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn topology_reload_retries_transient_pool_meta_lock_timeout_and_serializes_live_save_gate() {
        use crate::core::pools::POOL_META_NAME;
        use crate::storage_api_contracts::namespace::NamespaceLocking as _;

        crate::runtime::sources::ensure_test_rpc_secret();

        let temp = tempfile::tempdir().expect("temp dir");
        let p0_root = temp.path().join("pool0");
        let p1_root = temp.path().join("pool1");
        for idx in 1..=4 {
            std::fs::create_dir_all(p0_root.join(format!("d{idx}"))).expect("create pool0 disk dir");
            std::fs::create_dir_all(p1_root.join(format!("d{idx}"))).expect("create pool1 disk dir");
        }

        let p0_spec = format!("{}/d{{1...4}}", p0_root.display());
        let p1_spec = format!("{}/d{{1...4}}", p1_root.display());
        let addr: SocketAddr = "127.0.0.1:9000".parse().expect("valid addr");

        temp_env::async_with_vars(
            [
                ("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", Some("true")),
                (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1")),
            ],
            async {
                let (initial_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", vec![p0_spec.clone()])
                    .await
                    .expect("parse pool0 endpoints");
                let (target_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", vec![p0_spec, p1_spec])
                    .await
                    .expect("parse expanded endpoints");

                let ctx = Arc::new(InstanceContext::new());
                let lockers: Vec<Arc<dyn rustfs_lock::LockClient>> = (0..4)
                    .map(|_| {
                        Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new())))
                            as Arc<dyn rustfs_lock::LockClient>
                    })
                    .collect();
                let _scoped_lockers = crate::core::sets::ScopedSetLockers::install(ctx.clone(), lockers);

                ctx.set_endpoints(initial_eps.clone());
                crate::store::init_local_disks_with_instance_ctx(&ctx, initial_eps.clone())
                    .await
                    .expect("init local disks");
                let shutdown = CancellationToken::new();
                let store = ECStore::new_with_instance_ctx(addr, initial_eps, shutdown.clone(), ctx.clone())
                    .await
                    .expect("build initial single-pool store");
                ctx.update_erasure_type(SetupType::DistErasure).await;

                let pool_lock = store.pools[0]
                    .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
                    .await
                    .expect("create pool.bin namespace lock");
                let shared_holder = pool_lock
                    .get_read_lock(Duration::from_secs(5))
                    .await
                    .expect("acquire shared pool.bin read lock");

                let observed_save_gate_locked = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let observed_save_gate_free_during_backoff = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let retry_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let first_retry_observed = Arc::new(tokio::sync::Notify::new());

                let store_hook = Arc::clone(&store);
                let free_flag_hook = Arc::clone(&observed_save_gate_free_during_backoff);
                let retry_attempts_hook = Arc::clone(&retry_attempts);
                let first_retry_hook = Arc::clone(&first_retry_observed);
                let _retry_hook = ScopedPoolMetaLockRetryHook::install(move |attempt| {
                    retry_attempts_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if store_hook.pool_meta_save_gate.try_read().is_ok() {
                        free_flag_hook.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    if attempt == 1 {
                        first_retry_hook.notify_one();
                    }
                });

                let observed_save_gate_locked_bg = Arc::clone(&observed_save_gate_locked);
                let store_bg = Arc::clone(&store);
                let first_retry_wait = Arc::clone(&first_retry_observed);
                let releaser = tokio::spawn(async move {
                    // Keep `shared_holder` held until Attempt 1 deterministically enters the
                    // `pool_meta_lock_retry` path; only then drop it so Attempt 2 can commit.
                    let notified = first_retry_wait.notified();
                    tokio::pin!(notified);
                    loop {
                        if store_bg.pool_meta_save_gate.try_read().is_err() {
                            observed_save_gate_locked_bg.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        tokio::select! {
                            _ = &mut notified => break,
                            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                        }
                    }
                    drop(shared_holder);
                });

                let outcome = store
                    .prepare_and_commit_topology_reload(
                        addr,
                        target_eps,
                        SetupType::DistErasure,
                        TopologyReloadMode::Expand,
                        shutdown.clone(),
                        None,
                    )
                    .await
                    .expect("topology reload must retry transient pool.bin lock timeout");
                releaser.await.expect("shared holder task must finish");

                assert_eq!(outcome.new_pool_count, 2);
                assert_eq!(
                    retry_attempts.load(std::sync::atomic::Ordering::SeqCst),
                    1,
                    "Attempt 1 must time out under the held shared lock and Attempt 2 must succeed"
                );
                assert!(
                    observed_save_gate_locked.load(std::sync::atomic::Ordering::SeqCst),
                    "elected writer topology reload must hold live self.pool_meta_save_gate during pool.bin commit"
                );
                assert!(
                    observed_save_gate_free_during_backoff.load(std::sync::atomic::Ordering::SeqCst),
                    "elected writer topology reload must release live self.pool_meta_save_gate before retry backoff"
                );
                for pool in &outcome.store.pools {
                    pool.stop_endpoint_monitor();
                }
                for pool in &store.pools {
                    pool.stop_endpoint_monitor();
                }
                shutdown.cancel();
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn topology_reload_cancels_promptly_during_pool_meta_lock_retry_backoff() {
        use crate::core::pools::POOL_META_NAME;
        use crate::storage_api_contracts::namespace::NamespaceLocking as _;

        crate::runtime::sources::ensure_test_rpc_secret();

        let temp = tempfile::tempdir().expect("temp dir");
        let p0_root = temp.path().join("pool0");
        let p1_root = temp.path().join("pool1");
        for idx in 1..=4 {
            std::fs::create_dir_all(p0_root.join(format!("d{idx}"))).expect("create pool0 disk dir");
            std::fs::create_dir_all(p1_root.join(format!("d{idx}"))).expect("create pool1 disk dir");
        }

        let p0_spec = format!("{}/d{{1...4}}", p0_root.display());
        let p1_spec = format!("{}/d{{1...4}}", p1_root.display());
        let addr: SocketAddr = "127.0.0.1:9000".parse().expect("valid addr");

        temp_env::async_with_vars(
            [
                ("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", Some("true")),
                (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1")),
            ],
            async {
                let (initial_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", vec![p0_spec.clone()])
                    .await
                    .expect("parse pool0 endpoints");
                let (target_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", vec![p0_spec, p1_spec])
                    .await
                    .expect("parse expanded endpoints");

                let ctx = Arc::new(InstanceContext::new());
                let lockers: Vec<Arc<dyn rustfs_lock::LockClient>> = (0..4)
                    .map(|_| {
                        Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new())))
                            as Arc<dyn rustfs_lock::LockClient>
                    })
                    .collect();
                let _scoped_lockers = crate::core::sets::ScopedSetLockers::install(ctx.clone(), lockers);

                ctx.set_endpoints(initial_eps.clone());
                crate::store::init_local_disks_with_instance_ctx(&ctx, initial_eps.clone())
                    .await
                    .expect("init local disks");
                let store_shutdown = CancellationToken::new();
                let store = ECStore::new_with_instance_ctx(addr, initial_eps, store_shutdown.clone(), ctx.clone())
                    .await
                    .expect("build initial single-pool store");
                ctx.update_erasure_type(SetupType::DistErasure).await;

                let pool_lock = store.pools[0]
                    .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
                    .await
                    .expect("create pool.bin namespace lock");
                let _shared_holder = pool_lock
                    .get_read_lock(Duration::from_secs(5))
                    .await
                    .expect("acquire shared pool.bin read lock");

                let reload_shutdown = CancellationToken::new();
                let cancel_trigger = reload_shutdown.clone();
                let retry_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let observed_save_gate_free_during_backoff = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let retry_attempts_hook = Arc::clone(&retry_attempts);
                let free_flag_hook = Arc::clone(&observed_save_gate_free_during_backoff);
                let store_hook = Arc::clone(&store);
                let _retry_hook = ScopedPoolMetaLockRetryHook::install(move |attempt| {
                    retry_attempts_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if store_hook.pool_meta_save_gate.try_read().is_ok() {
                        free_flag_hook.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    if attempt == 1 {
                        cancel_trigger.cancel();
                    }
                });

                let started = Instant::now();
                let err = match store
                    .prepare_and_commit_topology_reload(
                        addr,
                        target_eps,
                        SetupType::DistErasure,
                        TopologyReloadMode::Expand,
                        reload_shutdown,
                        None,
                    )
                    .await
                {
                    Ok(_) => panic!("cancelled reload must abort instead of burning every retry attempt"),
                    Err(err) => err,
                };

                assert_eq!(
                    retry_attempts.load(std::sync::atomic::Ordering::SeqCst),
                    1,
                    "cancellation during first retry backoff must stop before Attempt 2"
                );
                assert!(
                    observed_save_gate_free_during_backoff.load(std::sync::atomic::Ordering::SeqCst),
                    "live self.pool_meta_save_gate must be free during retry backoff"
                );
                assert!(err.to_string().contains("cancelled"), "expected cancellation error, got: {err}");
                assert!(
                    started.elapsed() < Duration::from_secs(4),
                    "cancelled reload should abort promptly instead of burning all retries (elapsed={:?})",
                    started.elapsed()
                );
                for pool in &store.pools {
                    pool.stop_endpoint_monitor();
                }
                store_shutdown.cancel();
            },
        )
        .await;
    }

    #[cfg(feature = "test-util")]
    #[tokio::test]
    #[serial_test::serial]
    async fn topology_reload_decommission_removal_retries_transient_pool_meta_lock_timeout() {
        use crate::core::pools::POOL_META_NAME;
        use crate::storage_api_contracts::namespace::NamespaceLocking as _;

        crate::runtime::sources::ensure_test_rpc_secret();

        let temp = tempfile::tempdir().expect("temp dir");
        let p0_root = temp.path().join("pool0");
        let p1_root = temp.path().join("pool1");
        for idx in 1..=4 {
            std::fs::create_dir_all(p0_root.join(format!("d{idx}"))).expect("create pool0 disk dir");
            std::fs::create_dir_all(p1_root.join(format!("d{idx}"))).expect("create pool1 disk dir");
        }

        let p0_spec = format!("{}/d{{1...4}}", p0_root.display());
        let p1_spec = format!("{}/d{{1...4}}", p1_root.display());
        let addr: SocketAddr = "127.0.0.1:9000".parse().expect("valid addr");

        temp_env::async_with_vars(
            [
                ("RUSTFS_UNSAFE_BYPASS_DISK_CHECK", Some("true")),
                (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1")),
            ],
            async {
                let (initial_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", vec![p0_spec.clone(), p1_spec])
                    .await
                    .expect("parse 2-pool endpoints");
                let (target_eps, _) = EndpointServerPools::from_volumes("127.0.0.1:9000", vec![p0_spec])
                    .await
                    .expect("parse post-removal pool0 endpoints");

                let ctx = Arc::new(InstanceContext::new());
                let lockers: Vec<Arc<dyn rustfs_lock::LockClient>> = (0..4)
                    .map(|_| {
                        Arc::new(rustfs_lock::LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new())))
                            as Arc<dyn rustfs_lock::LockClient>
                    })
                    .collect();
                let _scoped_lockers = crate::core::sets::ScopedSetLockers::install(ctx.clone(), lockers);

                ctx.set_endpoints(initial_eps.clone());
                crate::store::init_local_disks_with_instance_ctx(&ctx, initial_eps.clone())
                    .await
                    .expect("init local disks");
                let shutdown = CancellationToken::new();
                let store = ECStore::new_with_instance_ctx(addr, initial_eps, shutdown.clone(), ctx.clone())
                    .await
                    .expect("build initial 2-pool store");

                store
                    .prepare_scanner_pause_backlog_retirement_for_test(1, 1024)
                    .await
                    .expect("start decommission for pool 1");
                store
                    .complete_scanner_pause_backlog_retirement_for_test(1)
                    .await
                    .expect("complete decommission for pool 1");
                ctx.update_erasure_type(SetupType::DistErasure).await;

                let pool_lock = store.pools[0]
                    .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
                    .await
                    .expect("create pool.bin namespace lock");
                let shared_holder = pool_lock
                    .get_read_lock(Duration::from_secs(5))
                    .await
                    .expect("acquire shared pool.bin read lock");

                let observed_save_gate_locked = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let observed_save_gate_free_during_backoff = Arc::new(std::sync::atomic::AtomicBool::new(false));
                let retry_attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let first_retry_observed = Arc::new(tokio::sync::Notify::new());

                let store_hook = Arc::clone(&store);
                let free_flag_hook = Arc::clone(&observed_save_gate_free_during_backoff);
                let retry_attempts_hook = Arc::clone(&retry_attempts);
                let first_retry_hook = Arc::clone(&first_retry_observed);
                let _retry_hook = ScopedPoolMetaLockRetryHook::install(move |attempt| {
                    retry_attempts_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    if store_hook.pool_meta_save_gate.try_read().is_ok() {
                        free_flag_hook.store(true, std::sync::atomic::Ordering::SeqCst);
                    }
                    if attempt == 1 {
                        first_retry_hook.notify_one();
                    }
                });

                let observed_save_gate_locked_bg = Arc::clone(&observed_save_gate_locked);
                let store_bg = Arc::clone(&store);
                let first_retry_wait = Arc::clone(&first_retry_observed);
                let releaser = tokio::spawn(async move {
                    let notified = first_retry_wait.notified();
                    tokio::pin!(notified);
                    loop {
                        if store_bg.pool_meta_save_gate.try_read().is_err() {
                            observed_save_gate_locked_bg.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        tokio::select! {
                            _ = &mut notified => break,
                            _ = tokio::time::sleep(Duration::from_millis(20)) => {}
                        }
                    }
                    drop(shared_holder);
                });

                let outcome = store
                    .prepare_and_commit_topology_reload(
                        addr,
                        target_eps,
                        SetupType::DistErasure,
                        TopologyReloadMode::Decommission,
                        shutdown.clone(),
                        None,
                    )
                    .await
                    .expect("decommission pool removal must retry transient pool.bin lock timeout");
                releaser.await.expect("shared holder task must finish");

                assert_eq!(outcome.previous_pool_count, 2);
                assert_eq!(outcome.new_pool_count, 1);
                assert_eq!(
                    retry_attempts.load(std::sync::atomic::Ordering::SeqCst),
                    1,
                    "decommission removal Attempt 1 must hit LockError::Timeout before holder drops, and Attempt 2 must succeed"
                );
                assert!(
                    observed_save_gate_locked.load(std::sync::atomic::Ordering::SeqCst),
                    "elected writer decommission removal must hold live self.pool_meta_save_gate during pool.bin commit"
                );
                assert!(
                    observed_save_gate_free_during_backoff.load(std::sync::atomic::Ordering::SeqCst),
                    "elected writer decommission removal must release live self.pool_meta_save_gate before retry backoff"
                );
                for pool in &outcome.store.pools {
                    pool.stop_endpoint_monitor();
                }
                for pool in &store.pools {
                    pool.stop_endpoint_monitor();
                }
                shutdown.cancel();
            },
        )
        .await;
    }
}
