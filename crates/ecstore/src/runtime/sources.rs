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

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, LazyLock, OnceLock, RwLock as StdRwLock},
    time::SystemTime,
};

use crate::bucket::bandwidth::monitor::Monitor;
use crate::disk::endpoint::Endpoint;
use crate::runtime::instance::InstanceContext;
use crate::{
    bucket::lifecycle::bucket_lifecycle_ops::{ExpiryState, TransitionState},
    bucket::metadata_sys::{BucketMetadataSys, get_global_bucket_metadata_sys},
    bucket::replication::{DynReplicationPool, ReplicationStats},
    config::{get_global_storage_class, get_global_storage_class_snapshot, set_global_storage_class, storageclass},
    disk::{DiskAPI, DiskOption, DiskStore, new_disk},
    error::{Error, Result},
    layout::endpoints::{EndpointServerPools, SetupType},
    runtime::global::{
        GLOBAL_BOOT_TIME, GLOBAL_LIFECYCLE_SYS, GLOBAL_LOCAL_NODE_NAME_FALLBACK, GLOBAL_ROOT_DISK_THRESHOLD,
        get_background_services_cancel_token, get_global_bucket_monitor, get_global_deployment_id, get_global_endpoints,
        get_global_endpoints_opt, get_global_lock_client, get_global_lock_clients, get_global_region, get_global_tier_config_mgr,
        global_rustfs_port, init_global_bucket_monitor, is_dist_erasure, is_erasure, is_erasure_sd, is_first_cluster_node_local,
        replace_global_lock_clients, replace_object_layer, resolve_object_store_handle, set_global_lock_client,
        set_global_lock_clients, set_object_layer, update_erasure_type,
    },
    services::batch_processor::{GlobalBatchProcessors, get_global_processors},
    services::notification_sys::{NotificationSys, get_global_notification_sys},
    services::tier::tier::TierConfigMgr,
    store::ECStore,
};
use rustfs_concurrency::WorkloadAdmissionSnapshotProvider;
use rustfs_config::server_config::{Config, get_global_server_config, set_global_server_config};
use rustfs_gateway_types::persistence::PersistedLifecycleConfiguration;
use rustfs_io_metrics::internode_metrics::global_internode_metrics;
use rustfs_lock::client::LockClient;
use rustfs_s3_types::Region;
use tokio::sync::{OwnedRwLockReadGuard, RwLock};
use tokio_util::sync::CancellationToken;
#[cfg(test)]
use tonic::transport::Channel;
use uuid::Uuid;

#[cfg(test)]
const TEST_RPC_SECRET: &str = "test-rpc-secret";

pub(crate) type WorkloadSnapshotProviderRef = Arc<dyn WorkloadAdmissionSnapshotProvider + Send + Sync>;
pub type ScannerDirtyUsageMutationObserver = Arc<dyn Fn(&str, &str, ScannerDirtyUsageMutationSource) + Send + Sync + 'static>;
pub type ScannerRecoveryWakeHook = Arc<dyn Fn() + Send + Sync + 'static>;
pub type ScannerMaintenanceChangeHook = Arc<dyn Fn(&str) + Send + Sync + 'static>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScannerDirtyUsageMutationSource {
    Replication,
    TierExpiration,
}

#[derive(Clone, Default)]
pub(crate) struct LockRegistry {
    clients: HashMap<String, Arc<dyn LockClient>>,
}

impl LockRegistry {
    pub(crate) fn new(clients: HashMap<String, Arc<dyn LockClient>>) -> Self {
        Self { clients }
    }

    pub(crate) fn clients_for_endpoints(&self, endpoints: &[Endpoint]) -> Vec<Arc<dyn LockClient>> {
        let mut seen_hosts = HashSet::with_capacity(endpoints.len());
        let mut clients = Vec::with_capacity(endpoints.len());

        for endpoint in endpoints {
            let host_port = endpoint.host_port();
            if host_port.is_empty() || !seen_hosts.insert(host_port.clone()) {
                continue;
            }

            if let Some(client) = self.clients.get(&host_port) {
                clients.push(client.clone());
            }
        }

        clients
    }
}

static WORKLOAD_ADMISSION_SNAPSHOT_PROVIDER: OnceLock<WorkloadSnapshotProviderRef> = OnceLock::new();
static SCANNER_DIRTY_USAGE_MUTATION_OBSERVER: LazyLock<StdRwLock<Option<ScannerDirtyUsageMutationObserver>>> =
    LazyLock::new(|| StdRwLock::new(None));
static SCANNER_RECOVERY_WAKE_HOOK: LazyLock<StdRwLock<Option<ScannerRecoveryWakeHook>>> = LazyLock::new(|| StdRwLock::new(None));
static SCANNER_MAINTENANCE_CHANGE_HOOK: LazyLock<StdRwLock<Option<ScannerMaintenanceChangeHook>>> =
    LazyLock::new(|| StdRwLock::new(None));

pub(crate) fn set_workload_admission_snapshot_provider(
    provider: WorkloadSnapshotProviderRef,
) -> std::result::Result<(), WorkloadSnapshotProviderRef> {
    WORKLOAD_ADMISSION_SNAPSHOT_PROVIDER.set(provider)
}

pub(crate) fn workload_admission_snapshot_provider() -> Option<WorkloadSnapshotProviderRef> {
    WORKLOAD_ADMISSION_SNAPSHOT_PROVIDER.get().cloned()
}

pub fn set_scanner_dirty_usage_mutation_observer(
    observer: Option<ScannerDirtyUsageMutationObserver>,
) -> Option<ScannerDirtyUsageMutationObserver> {
    let mut slot = SCANNER_DIRTY_USAGE_MUTATION_OBSERVER
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    std::mem::replace(&mut *slot, observer)
}

pub(crate) fn notify_scanner_dirty_usage_mutation(bucket: &str, object: &str, source: ScannerDirtyUsageMutationSource) {
    if bucket.is_empty() || object.is_empty() {
        return;
    }
    let observer = SCANNER_DIRTY_USAGE_MUTATION_OBSERVER
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(observer) = observer {
        observer(bucket, object, source);
    }
}

pub fn register_scanner_recovery_wake_hook(hook: Option<ScannerRecoveryWakeHook>) -> Option<ScannerRecoveryWakeHook> {
    let mut slot = SCANNER_RECOVERY_WAKE_HOOK
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    std::mem::replace(&mut *slot, hook)
}

pub(crate) fn notify_scanner_recovery_wake() {
    let hook = SCANNER_RECOVERY_WAKE_HOOK
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(hook) = hook {
        hook();
    }
}

pub fn register_scanner_maintenance_change_hook(
    hook: Option<ScannerMaintenanceChangeHook>,
) -> Option<ScannerMaintenanceChangeHook> {
    let mut slot = SCANNER_MAINTENANCE_CHANGE_HOOK
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    std::mem::replace(&mut *slot, hook)
}

pub fn notify_scanner_maintenance_change(bucket: &str) {
    if bucket.is_empty() {
        return;
    }
    let hook = SCANNER_MAINTENANCE_CHANGE_HOOK
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(hook) = hook {
        hook(bucket);
    }
}

pub(crate) fn record_erasure_write_quorum_failure(stage: &'static str, dominant_error: &'static str) {
    global_internode_metrics().record_erasure_write_quorum_failure(stage, dominant_error);
}

pub fn object_store_handle() -> Option<Arc<ECStore>> {
    resolve_object_store_handle()
}

pub fn endpoint_pools() -> Option<EndpointServerPools> {
    get_global_endpoints_opt()
}

pub(crate) fn endpoint_pools_or_default() -> EndpointServerPools {
    get_global_endpoints()
}

pub(crate) fn endpoint_erasure_set_count() -> Option<usize> {
    endpoint_pools().map(|endpoints| endpoints.es_count())
}

pub(crate) fn endpoint_pool_is_local(endpoints: &EndpointServerPools, pool_index: usize) -> bool {
    endpoints
        .as_ref()
        .get(pool_index)
        .is_some_and(|pool| pool.endpoints.as_ref().first().is_some_and(|endpoint| endpoint.is_local))
}

pub async fn first_cluster_node_is_local() -> bool {
    is_first_cluster_node_local().await
}

pub async fn setup_is_erasure() -> bool {
    is_erasure().await
}

pub async fn setup_is_dist_erasure() -> bool {
    is_dist_erasure().await
}

pub async fn setup_is_erasure_sd() -> bool {
    is_erasure_sd().await
}

#[allow(
    dead_code,
    reason = "setup-type override used only by tests across this crate (backlog#1823)"
)]
pub(crate) async fn current_setup_type() -> SetupType {
    if setup_is_dist_erasure().await {
        SetupType::DistErasure
    } else if setup_is_erasure_sd().await {
        SetupType::ErasureSD
    } else if setup_is_erasure().await {
        SetupType::Erasure
    } else {
        SetupType::Unknown
    }
}

#[allow(
    dead_code,
    reason = "setup-type override used only by tests across this crate (backlog#1823)"
)]
pub(crate) async fn set_setup_type(setup_type: SetupType) {
    update_erasure_type(setup_type).await;
}

pub(crate) async fn local_node_name() -> String {
    rustfs_common::get_global_local_node_name().await
}

pub(crate) async fn set_local_node_name(node_name: String) {
    // Also stamp the internode-metrics server label: io-metrics is a leaf
    // crate and no longer resolves node identity itself (backlog#1834).
    rustfs_io_metrics::internode_metrics::set_internode_server_label(node_name.as_str());
    rustfs_common::set_global_local_node_name(&node_name).await;
}

pub(crate) fn default_local_node_name() -> String {
    GLOBAL_LOCAL_NODE_NAME_FALLBACK.to_string()
}

pub fn rustfs_port() -> u16 {
    global_rustfs_port()
}

pub(crate) fn background_services_cancel_token() -> Option<CancellationToken> {
    get_background_services_cancel_token()
}

pub(crate) async fn rustfs_host() -> String {
    rustfs_common::get_global_rustfs_host().await
}

pub(crate) async fn rustfs_addr() -> String {
    rustfs_common::get_global_addr().await
}

pub fn boot_time() -> Option<SystemTime> {
    GLOBAL_BOOT_TIME.get().cloned()
}

pub(crate) fn boot_uptime_secs() -> u64 {
    boot_time()
        .and_then(|boot_time| SystemTime::now().duration_since(boot_time).ok())
        .unwrap_or_default()
        .as_secs()
}

pub(crate) async fn ensure_boot_time() {
    GLOBAL_BOOT_TIME.get_or_init(|| async { SystemTime::now() }).await;
}

pub(crate) async fn root_disk_threshold_for_erasure_disk() -> Option<u64> {
    if is_erasure_sd().await {
        None
    } else {
        Some(*GLOBAL_ROOT_DISK_THRESHOLD.read().await)
    }
}

#[cfg(test)]
pub(crate) async fn cache_test_node_channel(addr: String, channel: Channel) {
    rustfs_common::cache_connection(addr, channel).await;
}

#[cfg(test)]
pub(crate) async fn test_node_channel_is_cached(addr: &str) -> bool {
    rustfs_common::has_cached_connection(addr).await
}

#[cfg(test)]
pub(crate) fn ensure_test_rpc_secret() {
    let _ = rustfs_credentials::set_global_rpc_secret(TEST_RPC_SECRET.to_owned());
}

pub(crate) fn deployment_upload_id(upload_id: &str) -> String {
    base64_simd::URL_SAFE_NO_PAD
        .encode_to_string(format!("{}.{}", get_global_deployment_id().unwrap_or_default(), upload_id).as_bytes())
}

pub fn deployment_id() -> Option<String> {
    get_global_deployment_id()
}

/// Test-only inverse of [`deployment_upload_id`]: returns the raw
/// `<uuid>x<timestamp>` suffix without the deployment-id prefix. Under plain
/// `cargo test` (thread-parallel, shared process globals) a concurrently
/// running test that re-initializes a store can swap the global deployment id
/// between create time and list time, so assertions must compare only this
/// suffix, never the full encoded upload id.
#[cfg(test)]
pub(crate) fn upload_uuid_suffix(upload_id: &str) -> String {
    base64_simd::URL_SAFE_NO_PAD
        .decode_to_vec(upload_id.as_bytes())
        .ok()
        .and_then(|decoded| String::from_utf8(decoded).ok())
        .and_then(|decoded| decoded.split_once('.').map(|(_, suffix)| suffix.to_owned()))
        .unwrap_or_else(|| upload_id.to_owned())
}

pub(crate) fn replication_pool() -> Option<Arc<DynReplicationPool>> {
    crate::runtime::global::current_ctx().replication_pool()
}

pub(crate) fn replication_stats() -> Option<Arc<ReplicationStats>> {
    crate::runtime::global::current_ctx().replication_stats()
}

pub(crate) fn replication_runtime_initialized() -> bool {
    crate::runtime::global::current_ctx().replication_initialized()
}

pub fn global_lock_client() -> Option<Arc<dyn LockClient>> {
    get_global_lock_client()
}

pub fn global_lock_clients() -> Option<Arc<HashMap<String, Arc<dyn LockClient>>>> {
    get_global_lock_clients()
}

pub(crate) fn lock_registry() -> Option<LockRegistry> {
    global_lock_clients()
        .map(|clients| LockRegistry::new(clients.iter().map(|(host, client)| (host.clone(), client.clone())).collect()))
}

pub(crate) fn set_primary_lock_client(client: Arc<dyn LockClient>) -> std::result::Result<(), Arc<dyn LockClient>> {
    set_global_lock_client(client)
}

pub(crate) fn set_lock_clients(
    clients: HashMap<String, Arc<dyn LockClient>>,
) -> std::result::Result<(), HashMap<String, Arc<dyn LockClient>>> {
    set_global_lock_clients(clients)
}

pub(crate) fn replace_lock_clients(
    clients: HashMap<String, Arc<dyn LockClient>>,
) -> Option<Arc<HashMap<String, Arc<dyn LockClient>>>> {
    replace_global_lock_clients(clients)
}

pub(crate) async fn publish_object_store(store: Arc<ECStore>) {
    set_object_layer(store).await;
}

pub(crate) fn replace_object_store(store: Arc<ECStore>) -> Option<Arc<ECStore>> {
    replace_object_layer(store)
}

pub(crate) fn notification_sys() -> Option<Arc<NotificationSys>> {
    get_global_notification_sys()
}

pub(crate) fn bucket_metadata_sys() -> Option<Arc<RwLock<BucketMetadataSys>>> {
    get_global_bucket_metadata_sys()
}

pub fn region() -> Option<Region> {
    get_global_region()
}

pub(crate) fn server_config() -> Option<Config> {
    get_global_server_config()
}

pub(crate) fn set_server_config(config: Config) {
    set_global_server_config(config);
}

pub(crate) fn storage_class_config() -> Option<storageclass::Config> {
    get_global_storage_class()
}

pub(crate) fn storage_class_config_snapshot() -> Arc<storageclass::Config> {
    get_global_storage_class_snapshot()
}

pub(crate) fn set_storage_class_config(config: storageclass::Config) {
    set_global_storage_class(config);
}

pub(crate) fn batch_processors() -> &'static GlobalBatchProcessors {
    get_global_processors()
}

pub fn global_tier_config_mgr() -> Arc<RwLock<TierConfigMgr>> {
    get_global_tier_config_mgr()
}

pub(crate) async fn bucket_lifecycle_config(bucket: &str) -> Option<PersistedLifecycleConfiguration> {
    GLOBAL_LIFECYCLE_SYS.get(bucket).await
}

pub(crate) fn delete_bucket_monitor_entry(bucket: &str) {
    if let Some(monitor) = get_global_bucket_monitor() {
        monitor.delete_bucket(bucket);
    }
}

pub fn bucket_monitor() -> Option<Arc<Monitor>> {
    get_global_bucket_monitor()
}

/// Acquire a read guard over the local disk map as an **owned** guard.
///
/// Returns an [`OwnedRwLockReadGuard`] (holding an `Arc` clone of the lock)
/// rather than a `'static` borrow of the process global. This decouples callers
/// (notably the heal crate, which holds the guard across `.await`) from the
/// global's `'static` lifetime, so the map can later move into the per-instance
/// `InstanceContext` (Phase 5 disk-registry migration, backlog#939) without a
/// cross-crate signature change. Single-instance behavior is unchanged.
pub async fn local_disk_map_read() -> OwnedRwLockReadGuard<HashMap<String, Option<DiskStore>>> {
    local_disk_map_handle().read_owned().await
}

pub(crate) fn init_bucket_monitor_for_current_endpoints() {
    let num_nodes = get_global_endpoints().get_nodes().len().try_into().unwrap_or(u64::MAX);
    init_global_bucket_monitor(num_nodes);
}

pub(crate) fn local_disk_map_handle() -> Arc<RwLock<HashMap<String, Option<DiskStore>>>> {
    crate::runtime::global::current_ctx().local_disk_map()
}

pub(crate) fn local_disk_id_map_handle() -> Arc<RwLock<HashMap<Uuid, String>>> {
    crate::runtime::global::current_ctx().local_disk_id_map()
}

pub(crate) fn tier_config_mgr_handle() -> Arc<RwLock<TierConfigMgr>> {
    get_global_tier_config_mgr()
}

pub fn expiry_state_handle() -> Arc<RwLock<ExpiryState>> {
    crate::runtime::global::current_ctx().expiry_state()
}

pub fn transition_state_handle() -> Arc<TransitionState> {
    crate::runtime::global::current_ctx().transition_state()
}

pub(crate) async fn local_disk_by_path(path: &str) -> Option<DiskStore> {
    local_disk_map_handle().read().await.get(path).cloned().flatten()
}

pub(crate) async fn local_disk_path_by_id(disk_id: &Uuid) -> Option<String> {
    local_disk_id_map_handle().read().await.get(disk_id).cloned()
}

#[cfg(test)]
pub(crate) async fn clear_local_disk_id_map_for_test() {
    local_disk_id_map_handle().write().await.clear();
}

pub(crate) async fn replace_local_disk_id(previous: Option<Uuid>, current: Option<Uuid>, endpoint: String) {
    let id_map = local_disk_id_map_handle();
    let mut disk_id_map = id_map.write().await;
    if let Some(previous_id) = previous
        && disk_id_map
            .get(&previous_id)
            .is_some_and(|registered_endpoint| registered_endpoint == &endpoint)
    {
        disk_id_map.remove(&previous_id);
    }
    if let Some(current_id) = current {
        disk_id_map.insert(current_id, endpoint);
    }
}

pub(crate) async fn reconcile_local_disk_ids(
    instance_ctx: &InstanceContext,
    pool_endpoints: &[String],
    selected: &[(Uuid, String)],
) {
    let pool_endpoints = pool_endpoints.iter().map(String::as_str).collect::<HashSet<_>>();
    let disk_id_map = instance_ctx.local_disk_id_map();
    let mut disk_ids = disk_id_map.write().await;
    disk_ids.retain(|_, registered_endpoint| !pool_endpoints.contains(registered_endpoint.as_str()));
    disk_ids.extend(selected.iter().cloned());
}

pub(crate) async fn quarantine_local_disks(instance_ctx: &InstanceContext, endpoints: &[Endpoint]) -> Result<()> {
    quarantine_local_disks_preserving_bootstrap_routes(instance_ctx, endpoints, &[]).await
}

/// Keep an already registered path available to its in-flight format writer.
/// All runtime voting slots are still cleared; no route is admitted or revived.
/// Only the format loader's explicit local unformatted observations may use it.
pub(crate) async fn quarantine_local_disks_preserving_bootstrap_routes(
    instance_ctx: &InstanceContext,
    endpoints: &[Endpoint],
    unformatted_bootstrap_routes: &[Endpoint],
) -> Result<()> {
    if unformatted_bootstrap_routes
        .iter()
        .any(|route| !route.is_local || !endpoints.contains(route))
    {
        return Err(Error::CorruptedFormat);
    }
    let bootstrap_routes = unformatted_bootstrap_routes.iter().collect::<HashSet<_>>();
    let slots = endpoints
        .iter()
        .map(|endpoint| {
            Ok((
                usize::try_from(endpoint.pool_idx).map_err(|_| Error::CorruptedFormat)?,
                usize::try_from(endpoint.set_idx).map_err(|_| Error::CorruptedFormat)?,
                usize::try_from(endpoint.disk_idx).map_err(|_| Error::CorruptedFormat)?,
            ))
        })
        .collect::<Result<Vec<_>>>()?;

    let local_disk_map = instance_ctx.local_disk_map();
    let mut local_disks = local_disk_map.write().await;
    for endpoint in endpoints {
        if !bootstrap_routes.contains(endpoint) {
            local_disks.insert(endpoint.to_string(), None);
        }
    }
    drop(local_disks);

    let set_drives = instance_ctx.local_disk_set_drives();
    let mut local_set_drives = set_drives.write().await;
    if local_set_drives.is_empty() {
        return Ok(());
    }
    for (pool_idx, set_idx, disk_idx) in slots {
        let disk = local_set_drives
            .get_mut(pool_idx)
            .and_then(|sets| sets.get_mut(set_idx))
            .and_then(|disks| disks.get_mut(disk_idx))
            .ok_or(Error::CorruptedFormat)?;
        *disk = None;
    }
    Ok(())
}

pub(crate) async fn record_local_disks(instance_ctx: &Arc<InstanceContext>, disks: Vec<DiskStore>) {
    let map = instance_ctx.local_disk_map();
    let mut global_local_disk_map = map.write().await;
    for disk in disks {
        if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
            wrapper.get_disk().usage_watch_binding.bind(&instance_ctx.usage_watches);
        }
        let path = disk.endpoint().to_string();
        global_local_disk_map.insert(path, Some(disk));
    }
}

pub(crate) async fn local_disk_set_drive(
    instance_ctx: &Arc<InstanceContext>,
    pool_idx: usize,
    set_idx: usize,
    disk_idx: usize,
) -> Option<DiskStore> {
    instance_ctx.local_disk_set_drives().read().await[pool_idx][set_idx][disk_idx].clone()
}

pub(crate) async fn local_disk_paths() -> Vec<String> {
    local_disk_map_handle().read().await.keys().cloned().collect()
}

/// Local disks registered on an explicit instance context (backlog#1052 S7).
pub(crate) async fn local_disks_in(instance_ctx: &InstanceContext) -> Vec<DiskStore> {
    instance_ctx
        .local_disk_map()
        .read()
        .await
        .values()
        .filter_map(|v| v.as_ref().cloned())
        .collect()
}

pub(crate) async fn local_disks() -> Vec<DiskStore> {
    local_disk_map_handle()
        .read()
        .await
        .values()
        .filter_map(|v| v.as_ref().cloned())
        .collect()
}

pub(crate) async fn local_disk_entries() -> Vec<Option<DiskStore>> {
    local_disk_map_handle().read().await.values().cloned().collect()
}

pub(crate) async fn initialize_local_disk_maps(
    instance_ctx: &Arc<InstanceContext>,
    endpoint_pools: EndpointServerPools,
    opt: &DiskOption,
) -> Result<()> {
    let multipart_authority = instance_ctx.bind_multipart_proof_topology(&endpoint_pools)?;
    // Every caller passes the FULL topology, so (re)initialization must replace
    // any previous registration wholesale: appending would leave the pool/set
    // vectors sized for a stale topology and panic on wider disk indices (seen
    // as cross-test contamination under single-process `cargo test`).
    let set_drives = instance_ctx.local_disk_set_drives();
    let mut global_set_drives = set_drives.write().await;
    global_set_drives.clear();
    for pool_eps in endpoint_pools.as_ref().iter() {
        let mut set_count_drives = Vec::with_capacity(pool_eps.set_count);
        for _ in 0..pool_eps.set_count {
            set_count_drives.push(vec![None; pool_eps.drives_per_set]);
        }

        global_set_drives.push(set_count_drives);
    }

    let map = instance_ctx.local_disk_map();
    let mut global_local_disk_map = map.write().await;
    global_local_disk_map.clear();

    for pool_eps in endpoint_pools.as_ref().iter() {
        for ep in pool_eps.endpoints.as_ref().iter() {
            if !ep.is_local {
                continue;
            }

            let disk = match new_disk(ep, opt).await {
                Ok(disk) => disk,
                Err(crate::disk::error::DiskError::FileAccessDenied | crate::disk::error::DiskError::VolumeNotFound) => {
                    // Preserve the configured slot when a local volume is unavailable.
                    // LocalDisk logs the cause; format loading retains authority
                    // over fatal errors and quorum. Never create a missing root.
                    global_local_disk_map.insert(ep.to_string(), None);
                    continue;
                }
                Err(err) => return Err(err.into()),
            };
            if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
                wrapper.get_disk().usage_watch_binding.bind(&instance_ctx.usage_watches);
                wrapper.get_disk().bind_multipart_proof_authority(&multipart_authority)?;
            }
            let path = disk.endpoint().to_string();
            let pool_idx = usize::try_from(ep.pool_idx).map_err(|err| {
                crate::error::Error::other(format!("store init failed to convert pool index `{}`: {err}", ep.pool_idx))
            })?;
            let set_idx = usize::try_from(ep.set_idx).map_err(|err| {
                crate::error::Error::other(format!("store init failed to convert set index `{}`: {err}", ep.set_idx))
            })?;
            let disk_idx = usize::try_from(ep.disk_idx).map_err(|err| {
                crate::error::Error::other(format!("store init failed to convert disk index `{}`: {err}", ep.disk_idx))
            })?;

            global_local_disk_map.insert(path, Some(disk.clone()));
            global_set_drives[pool_idx][set_idx][disk_idx] = Some(disk);
        }
    }

    Ok(())
}

pub(crate) struct StagedLocalDiskTopology {
    pub(crate) set_drives: crate::runtime::global::TypeLocalDiskSetDrives,
    pub(crate) local_disk_map: HashMap<String, Option<DiskStore>>,
    pub(crate) newly_opened: Vec<DiskStore>,
    pub(crate) pool_index_updates: Vec<(DiskStore, i32)>,
    pub(crate) removed_local_disks: Vec<DiskStore>,
    pub(crate) endpoint_pools: EndpointServerPools,
}

fn canonical_local_disk_path(ep: &Endpoint) -> std::path::PathBuf {
    let raw = std::path::PathBuf::from(ep.get_file_path());
    std::fs::canonicalize(&raw).unwrap_or(raw)
}

/// Stage local disk handles for a candidate topology WITHOUT mutating any live
/// registry (`local_disk_map`, `local_disk_set_drives`, `local_disk_id_map`)
/// or live `LocalDisk` pool indices until atomic cutover.
pub(crate) async fn prepare_staged_local_disks_for_reload(
    instance_ctx: &Arc<InstanceContext>,
    endpoint_pools: EndpointServerPools,
) -> Result<StagedLocalDiskTopology> {
    let reload_opt = DiskOption {
        cleanup: false,
        health_check: true,
    };

    let existing_by_endpoint = instance_ctx.local_disk_map().read().await.clone();
    let mut existing_by_path: HashMap<std::path::PathBuf, DiskStore> = HashMap::new();
    let mut all_existing_disks: Vec<DiskStore> = Vec::new();
    for disk in existing_by_endpoint.values().flatten() {
        existing_by_path.insert(canonical_local_disk_path(&disk.endpoint()), disk.clone());
        all_existing_disks.push(disk.clone());
    }

    let mut next_set_drives = Vec::with_capacity(endpoint_pools.as_ref().len());
    for pool_eps in endpoint_pools.as_ref().iter() {
        let mut set_count_drives = Vec::with_capacity(pool_eps.set_count);
        for _ in 0..pool_eps.set_count {
            set_count_drives.push(vec![None; pool_eps.drives_per_set]);
        }
        next_set_drives.push(set_count_drives);
    }

    let mut next_local_disk_map = HashMap::new();
    let mut newly_opened = Vec::new();
    let mut pool_index_updates = Vec::new();
    let mut retained_ptrs: HashSet<usize> = HashSet::new();

    for pool_eps in endpoint_pools.as_ref().iter() {
        for ep in pool_eps.endpoints.as_ref().iter() {
            if !ep.is_local {
                continue;
            }
            let ep_key = ep.to_string();
            let existing = existing_by_endpoint.get(&ep_key).cloned().flatten().or_else(|| {
                existing_by_path
                    .get(&canonical_local_disk_path(ep))
                    .filter(|d| d.endpoint().to_string() == ep_key)
                    .cloned()
            });
            let disk = if let Some(live_disk) = existing {
                retained_ptrs.insert(Arc::as_ptr(&live_disk) as usize);
                if live_disk.endpoint().pool_idx != ep.pool_idx {
                    pool_index_updates.push((live_disk.clone(), ep.pool_idx));
                }
                live_disk
            } else {
                match new_disk(ep, &reload_opt).await {
                    Ok(disk) => {
                        newly_opened.push(disk.clone());
                        disk
                    }
                    Err(crate::disk::error::DiskError::FileAccessDenied | crate::disk::error::DiskError::VolumeNotFound) => {
                        next_local_disk_map.insert(ep_key, None);
                        continue;
                    }
                    Err(err) => {
                        for opened in newly_opened {
                            if let crate::disk::Disk::Local(wrapper) = opened.as_ref() {
                                wrapper.retire_handle();
                            }
                            let _ = opened.close().await;
                        }
                        return Err(err.into());
                    }
                }
            };
            let pool_idx = usize::try_from(ep.pool_idx).map_err(|err| {
                crate::error::Error::other_with_context(
                    "topology reload failed to convert pool index",
                    format!("pool_idx={}: {err}", ep.pool_idx),
                )
            })?;
            let set_idx = usize::try_from(ep.set_idx).map_err(|err| {
                crate::error::Error::other_with_context(
                    "topology reload failed to convert set index",
                    format!("set_idx={}: {err}", ep.set_idx),
                )
            })?;
            let disk_idx = usize::try_from(ep.disk_idx).map_err(|err| {
                crate::error::Error::other_with_context(
                    "topology reload failed to convert disk index",
                    format!("disk_idx={}: {err}", ep.disk_idx),
                )
            })?;
            next_local_disk_map.insert(ep_key, Some(disk.clone()));
            next_set_drives[pool_idx][set_idx][disk_idx] = Some(disk);
        }
    }

    let removed_local_disks = all_existing_disks
        .into_iter()
        .filter(|d| !retained_ptrs.contains(&(Arc::as_ptr(d) as usize)))
        .collect();

    Ok(StagedLocalDiskTopology {
        set_drives: next_set_drives,
        local_disk_map: next_local_disk_map,
        newly_opened,
        pool_index_updates,
        removed_local_disks,
        endpoint_pools,
    })
}

/// Synchronize post-quorum format quarantine decisions into the staged local
/// disk structures before atomic cutover.
pub(crate) fn sync_staged_local_disks_with_quorum(
    staged: &mut StagedLocalDiskTopology,
    pool_idx: usize,
    pool_eps: &crate::layout::endpoints::PoolEndpoints,
    quorum_disks: &[Option<DiskStore>],
) {
    if pool_eps.drives_per_set == 0 {
        return;
    }
    for (flat_idx, ep) in pool_eps.endpoints.as_ref().iter().enumerate() {
        if !ep.is_local {
            continue;
        }
        let set_idx = flat_idx / pool_eps.drives_per_set;
        let disk_idx = flat_idx % pool_eps.drives_per_set;
        let selected = quorum_disks.get(flat_idx).cloned().flatten();
        staged.local_disk_map.insert(ep.to_string(), selected.clone());
        if let Some(slot) = staged
            .set_drives
            .get_mut(pool_idx)
            .and_then(|sets| sets.get_mut(set_idx))
            .and_then(|drives| drives.get_mut(disk_idx))
        {
            *slot = selected;
        }
    }
}

/// Discard newly opened candidate local disks when a staged reload aborts before cutover.
pub(crate) async fn abort_staged_local_disks_for_reload(staged: StagedLocalDiskTopology) {
    for disk in staged.newly_opened {
        if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
            wrapper.retire_handle();
        }
        let _ = disk.close().await;
    }
}

/// Commit staged local disk registries, updated `pool_idx` locations, multipart
/// proof topology, and pruned `local_disk_id_map` atomically at cutover.
pub(crate) async fn commit_staged_local_disks_for_reload(
    instance_ctx: &Arc<InstanceContext>,
    staged: StagedLocalDiskTopology,
) -> Result<Vec<DiskStore>> {
    let multipart_authority = instance_ctx.replace_multipart_proof_topology(&staged.endpoint_pools)?;
    for (disk, new_pool_idx) in &staged.pool_index_updates {
        if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
            wrapper.get_disk().set_pool_index(*new_pool_idx);
        }
    }

    let mut active_disk_ids: HashMap<Uuid, String> = HashMap::new();
    for (ep_key, maybe_disk) in &staged.local_disk_map {
        let Some(disk) = maybe_disk else { continue };
        if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
            wrapper.get_disk().usage_watch_binding.bind(&instance_ctx.usage_watches);
            wrapper.get_disk().replace_multipart_proof_authority(&multipart_authority)?;
        }
        if let Ok(Some(disk_id)) = disk.get_disk_id().await {
            active_disk_ids.insert(disk_id, ep_key.clone());
        }
    }

    let set_drives = instance_ctx.local_disk_set_drives();
    let map = instance_ctx.local_disk_map();
    let id_map = instance_ctx.local_disk_id_map();
    let mut global_set_drives = set_drives.write().await;
    let mut global_local_disk_map = map.write().await;
    let mut global_id_map = id_map.write().await;
    *global_set_drives = staged.set_drives;
    *global_local_disk_map = staged.local_disk_map;
    *global_id_map = active_disk_ids;
    Ok(staged.removed_local_disks)
}

/// Refresh local disk registries for a live topology hot-reload.
///
/// Retains existing live `DiskStore` handles for unchanged local paths without
/// running destructive startup `cleanup`, opens only newly added local disks
/// with `cleanup = false`, and re-indexes `(pool_idx, set_idx, disk_idx)` to
/// match `endpoint_pools`.
pub(crate) async fn refresh_local_disk_maps_for_reload(
    instance_ctx: &Arc<InstanceContext>,
    endpoint_pools: EndpointServerPools,
) -> Result<()> {
    let staged = prepare_staged_local_disks_for_reload(instance_ctx, endpoint_pools).await?;
    let removed = commit_staged_local_disks_for_reload(instance_ctx, staged).await?;
    for disk in removed {
        if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
            wrapper.retire_handle();
        }
        let _ = disk.close().await;
    }
    Ok(())
}

/// Narrow `local_disk_set_drives` and multipart proof topology to `prefix_pools`
/// during staged rolling multi-pool expansion while keeping any local drives
/// belonging to appended pools registered in `local_disk_map`.
///
/// On shared-host multi-pool expansions (where a single node owns local drives
/// in both Pool 0 and Pool 1), retiring Pool-1 local handles before the elected
/// writer formats Pool 1 would cause remote format RPCs to fail with
/// `DiskNotFound` and deadlock rollout convergence.
pub(crate) async fn stage_prefix_local_disks_preserving_rpc_map(
    instance_ctx: &Arc<InstanceContext>,
    prefix_pools: EndpointServerPools,
) -> Result<()> {
    let staged = prepare_staged_local_disks_for_reload(instance_ctx, prefix_pools).await?;
    let multipart_authority = instance_ctx.replace_multipart_proof_topology(&staged.endpoint_pools)?;
    for (disk, new_pool_idx) in &staged.pool_index_updates {
        if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
            wrapper.get_disk().set_pool_index(*new_pool_idx);
        }
    }

    let mut active_disk_ids: HashMap<Uuid, String> = HashMap::new();
    for (ep_key, maybe_disk) in &staged.local_disk_map {
        let Some(disk) = maybe_disk else { continue };
        if let crate::disk::Disk::Local(wrapper) = disk.as_ref() {
            wrapper.get_disk().usage_watch_binding.bind(&instance_ctx.usage_watches);
            wrapper.get_disk().replace_multipart_proof_authority(&multipart_authority)?;
        }
        if let Ok(Some(disk_id)) = disk.get_disk_id().await {
            active_disk_ids.insert(disk_id, ep_key.clone());
        }
    }

    let set_drives = instance_ctx.local_disk_set_drives();
    let map = instance_ctx.local_disk_map();
    let id_map = instance_ctx.local_disk_id_map();
    let mut global_set_drives = set_drives.write().await;
    let mut global_local_disk_map = map.write().await;
    let mut global_id_map = id_map.write().await;
    *global_set_drives = staged.set_drives;
    // Merge prefix disks into `local_disk_map` without evicting local drives
    // belonging to yet-to-be-activated expansion pools so the elected writer can
    // still format them over internode RPC prior to cutover.
    for (ep_key, maybe_disk) in staged.local_disk_map {
        global_local_disk_map.insert(ep_key, maybe_disk);
    }
    for (disk_id, ep_key) in active_disk_ids {
        global_id_map.insert(disk_id, ep_key);
    }
    Ok(())
}

pub(crate) async fn init_tier_config_mgr(store: Arc<ECStore>) -> Result<()> {
    init_tier_config_mgr_handle(store.tier_config_mgr(), store).await
}

pub(crate) async fn init_tier_config_mgr_handle(handle: Arc<RwLock<TierConfigMgr>>, store: Arc<ECStore>) -> Result<()> {
    let initial_reload = TierConfigMgr::reload_handle(&handle, store.clone()).await;
    // Startup may continue after a transient recovery failure. Its retained
    // mutation fences still need a worker to consume later commit notifications.
    tokio::spawn(TierConfigMgr::refresh_tier_config_handle(handle.clone(), store));
    if initial_reload.is_err() {
        TierConfigMgr::request_committed_mutation_refresh(&handle).await;
    }
    initial_reload?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        LockRegistry, ScannerDirtyUsageMutationSource, clear_local_disk_id_map_for_test, local_disk_path_by_id, local_node_name,
        notify_scanner_dirty_usage_mutation, notify_scanner_recovery_wake, reconcile_local_disk_ids,
        register_scanner_recovery_wake_hook, replace_local_disk_id, set_local_node_name,
        set_scanner_dirty_usage_mutation_observer,
    };
    use crate::disk::{DiskAPI, endpoint::Endpoint};
    use rustfs_lock::{LocalClient, LockClient};
    use std::{
        collections::HashMap,
        sync::{Arc, Mutex},
    };
    use uuid::Uuid;

    fn url_endpoint(raw: &str) -> Endpoint {
        Endpoint {
            url: url::Url::parse(raw).expect("test endpoint url"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        }
    }

    #[test]
    fn lock_registry_selects_unique_clients_in_endpoint_order() {
        let client_a: Arc<dyn LockClient> = Arc::new(LocalClient::new());
        let client_b: Arc<dyn LockClient> = Arc::new(LocalClient::new());
        let registry = LockRegistry::new(HashMap::from([
            ("node-a:9000".to_string(), client_a.clone()),
            ("node-b:9000".to_string(), client_b.clone()),
        ]));
        let endpoints = vec![
            url_endpoint("http://node-a:9000/data-a"),
            url_endpoint("http://node-a:9000/data-b"),
            url_endpoint("http://node-missing:9000/data"),
            url_endpoint("http://node-b:9000/data"),
        ];

        let clients = registry.clients_for_endpoints(&endpoints);

        assert_eq!(clients.len(), 2);
        assert!(Arc::ptr_eq(&clients[0], &client_a));
        assert!(Arc::ptr_eq(&clients[1], &client_b));
    }

    #[test]
    #[serial_test::serial(scanner_dirty_usage_mutation_observer)]
    fn scanner_dirty_usage_mutation_observer_filters_empty_identity_and_preserves_source() {
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_clone = Arc::clone(&observed);
        let previous = set_scanner_dirty_usage_mutation_observer(Some(Arc::new(move |bucket, object, source| {
            observed_clone.lock().expect("observer lock should not be poisoned").push((
                bucket.to_string(),
                object.to_string(),
                source,
            ));
        })));

        notify_scanner_dirty_usage_mutation("photos", "2026/image.jpg", ScannerDirtyUsageMutationSource::Replication);
        notify_scanner_dirty_usage_mutation("", "2026/empty-bucket.jpg", ScannerDirtyUsageMutationSource::TierExpiration);
        notify_scanner_dirty_usage_mutation("photos", "", ScannerDirtyUsageMutationSource::TierExpiration);
        notify_scanner_dirty_usage_mutation("archive", "expired.bin", ScannerDirtyUsageMutationSource::TierExpiration);
        set_scanner_dirty_usage_mutation_observer(previous);

        assert_eq!(
            *observed.lock().expect("observer lock should not be poisoned"),
            vec![
                (
                    "photos".to_string(),
                    "2026/image.jpg".to_string(),
                    ScannerDirtyUsageMutationSource::Replication
                ),
                (
                    "archive".to_string(),
                    "expired.bin".to_string(),
                    ScannerDirtyUsageMutationSource::TierExpiration
                ),
            ]
        );
    }

    #[test]
    #[serial_test::serial(scanner_recovery_wake_hook)]
    fn scanner_recovery_wake_hook_invokes_registered_callback_and_is_noop_when_unset() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let previous = register_scanner_recovery_wake_hook(None);
        notify_scanner_recovery_wake();

        let wakes = Arc::new(AtomicUsize::new(0));
        let wakes_clone = Arc::clone(&wakes);
        let _ = register_scanner_recovery_wake_hook(Some(Arc::new(move || {
            wakes_clone.fetch_add(1, Ordering::SeqCst);
        })));
        notify_scanner_recovery_wake();
        notify_scanner_recovery_wake();
        assert_eq!(wakes.load(Ordering::SeqCst), 2);

        register_scanner_recovery_wake_hook(None);
        notify_scanner_recovery_wake();
        assert_eq!(wakes.load(Ordering::SeqCst), 2);

        register_scanner_recovery_wake_hook(previous);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn local_node_name_round_trips_through_common_runtime_helper() {
        let previous = local_node_name().await;
        let next = "runtime-source-local-node-test".to_string();

        set_local_node_name(next.clone()).await;
        let observed = local_node_name().await;
        set_local_node_name(previous).await;

        assert_eq!(observed, next);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn clearing_a_stale_disk_id_does_not_remove_another_endpoint() {
        clear_local_disk_id_map_for_test().await;
        let disk_id = Uuid::new_v4();
        replace_local_disk_id(None, Some(disk_id), "endpoint-a".to_string()).await;

        replace_local_disk_id(Some(disk_id), None, "endpoint-b".to_string()).await;

        assert_eq!(local_disk_path_by_id(&disk_id).await, Some("endpoint-a".to_string()));
        clear_local_disk_id_map_for_test().await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn reconciling_pool_disk_ids_preserves_other_endpoints() {
        let instance_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let process_ctx = crate::runtime::global::current_ctx();
        let bootstrap_ctx = crate::runtime::instance::bootstrap_ctx();
        let retained_id = Uuid::new_v4();
        let removed_id = Uuid::new_v4();
        let selected_id = Uuid::new_v4();
        let process_sentinel = Uuid::new_v4();
        let bootstrap_sentinel = Uuid::new_v4();
        instance_ctx.local_disk_id_map().write().await.extend([
            (retained_id, "endpoint-a".to_string()),
            (removed_id, "endpoint-b".to_string()),
        ]);
        process_ctx
            .local_disk_id_map()
            .write()
            .await
            .insert(process_sentinel, "endpoint-b".to_string());
        bootstrap_ctx
            .local_disk_id_map()
            .write()
            .await
            .insert(bootstrap_sentinel, "endpoint-b".to_string());

        reconcile_local_disk_ids(
            &instance_ctx,
            &["endpoint-b".to_string(), "endpoint-c".to_string()],
            &[(selected_id, "endpoint-c".to_string())],
        )
        .await;

        let disk_ids = instance_ctx.local_disk_id_map();
        let disk_ids = disk_ids.read().await;
        assert_eq!(disk_ids.get(&retained_id).map(String::as_str), Some("endpoint-a"));
        assert_eq!(disk_ids.get(&removed_id), None);
        assert_eq!(disk_ids.get(&selected_id).map(String::as_str), Some("endpoint-c"));
        drop(disk_ids);
        assert_eq!(
            process_ctx
                .local_disk_id_map()
                .read()
                .await
                .get(&process_sentinel)
                .map(String::as_str),
            Some("endpoint-b")
        );
        assert_eq!(
            bootstrap_ctx
                .local_disk_id_map()
                .read()
                .await
                .get(&bootstrap_sentinel)
                .map(String::as_str),
            Some("endpoint-b")
        );
        process_ctx.local_disk_id_map().write().await.remove(&process_sentinel);
        bootstrap_ctx.local_disk_id_map().write().await.remove(&bootstrap_sentinel);
    }

    /// Re-initializing the same context with a WIDER topology must replace the
    /// previous registration, not append to it: the stale pool-0 drive vector
    /// (sized for the narrow topology) made `global_set_drives[0][0][disk_idx]`
    /// panic for the wider set's higher disk indices. CI's nextest
    /// process-per-test isolation never exercises re-init, so this pins it.
    #[tokio::test]
    async fn reinitializing_local_disk_maps_replaces_previous_topology() {
        use crate::disk::DiskOption;
        use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};

        let temp_dir = tempfile::tempdir().expect("reinit test directory should be created");
        let build_pools = |label: &str, disk_count: usize| {
            let mut endpoints = Vec::new();
            for disk_idx in 0..disk_count {
                let disk_path = temp_dir.path().join(format!("{label}-disk{disk_idx}"));
                std::fs::create_dir_all(&disk_path).expect("reinit test disk should be created");
                let mut endpoint =
                    Endpoint::try_from(disk_path.to_str().expect("disk path should be utf8")).expect("endpoint should parse");
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(disk_idx);
                endpoints.push(endpoint);
            }
            EndpointServerPools(vec![PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: disk_count,
                endpoints: Endpoints::from(endpoints),
                cmd_line: format!("reinit-test-{label}"),
                platform: format!("OS: {} | Arch: {}", std::env::consts::OS, std::env::consts::ARCH),
            }])
        };
        let opt = DiskOption {
            cleanup: false,
            health_check: false,
        };

        let instance_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        super::initialize_local_disk_maps(&instance_ctx, build_pools("narrow", 2), &opt)
            .await
            .expect("narrow topology should initialize");
        let first_authority = instance_ctx.multipart_proof_verification_context();
        super::initialize_local_disk_maps(&instance_ctx, build_pools("wide", 4), &opt)
            .await
            .expect("re-initializing with a wider topology must not panic or fail");
        assert!(first_authority.same_authority(&instance_ctx.multipart_proof_verification_context()));

        let set_drives = instance_ctx.local_disk_set_drives();
        let set_drives = set_drives.read().await;
        assert_eq!(set_drives.len(), 1, "stale pools must not accumulate across re-inits");
        assert_eq!(set_drives[0][0].len(), 4, "pool 0 set 0 must be sized for the new topology");
        assert!(
            set_drives[0][0].iter().all(Option::is_some),
            "every wide-topology drive slot must be registered"
        );
        drop(set_drives);

        let disk_map = instance_ctx.local_disk_map();
        let disk_map = disk_map.read().await;
        assert_eq!(disk_map.len(), 4, "stale narrow-topology disk entries must be dropped");
        assert!(
            disk_map.keys().all(|path| path.contains("wide-disk")),
            "only the new topology's disks may remain registered: {:?}",
            disk_map.keys().collect::<Vec<_>>()
        );
    }
    #[tokio::test]
    async fn missing_local_volume_preserves_offline_slot_without_creating_root() {
        use crate::disk::{DiskOption, error::DiskError};
        use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints};

        for drive_count in [2, 3, 4] {
            let directory = tempfile::tempdir().expect("create volume parent");
            let mut endpoints = Vec::new();
            for index in 0..drive_count {
                let path = directory.path().join(format!("disk{index}"));
                if index != 0 {
                    std::fs::create_dir(&path).expect("create surviving volume");
                }
                let mut endpoint = Endpoint::try_from(path.to_str().expect("UTF-8 path")).expect("local endpoint");
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(index);
                endpoints.push(endpoint);
            }
            let missing = endpoints[0].to_string();
            let pools = EndpointServerPools(vec![PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: drive_count,
                endpoints: endpoints.into(),
                cmd_line: "missing-volume".into(),
                platform: "test".into(),
            }]);
            let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
            let options = DiskOption {
                cleanup: true,
                health_check: false,
            };
            super::initialize_local_disk_maps(&ctx, pools.clone(), &options)
                .await
                .expect("missing volume should remain offline for quorum evaluation");
            let map = ctx.local_disk_map();
            let map = map.read().await;
            assert_eq!(map.len(), drive_count);
            assert!(matches!(map.get(&missing), Some(None)));
            assert_eq!(map.values().flatten().count(), drive_count - 1);
            drop(map);
            let drives = ctx.local_disk_set_drives();
            let drives = drives.read().await;
            assert_eq!(drives[0][0].len(), drive_count);
            assert!(drives[0][0][0].is_none());
            assert!(drives[0][0][1..].iter().all(Option::is_some));
            drop(drives);

            let (disks, errors) = crate::store::init_format::init_disks(&ctx, &pools.0[0].endpoints, &options).await;
            assert!(disks[0].is_none());
            assert_eq!(errors[0], Some(DiskError::VolumeNotFound));
            assert!(disks[1..].iter().all(Option::is_some));
            assert!(errors[1..].iter().all(Option::is_none));
            assert!(!directory.path().join("disk0").exists(), "startup must not create a missing mount root");
        }
    }

    #[tokio::test]
    async fn invalid_local_volume_still_fails_registry_initialization() {
        use crate::disk::DiskOption;
        use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints};

        let directory = tempfile::tempdir().expect("create volume parent");
        let path = directory.path().join("regular-file");
        std::fs::write(&path, b"preserve existing file").expect("create invalid volume");
        let mut endpoint = Endpoint::try_from(path.to_str().expect("UTF-8 path")).expect("local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let pools = EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: vec![endpoint].into(),
            cmd_line: "invalid-volume".into(),
            platform: "test".into(),
        }]);
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let options = DiskOption {
            cleanup: true,
            health_check: false,
        };
        super::initialize_local_disk_maps(&ctx, pools, &options)
            .await
            .expect_err("a non-directory volume must retain its initialization error");
        assert_eq!(std::fs::read(&path).expect("read existing file"), b"preserve existing file");
    }

    #[tokio::test]
    async fn multipart_invalid_registry_pool_index_has_no_authority_or_registry_effect() {
        use crate::disk::DiskOption;
        use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints};
        let directory = tempfile::tempdir().unwrap();
        let make_topology = |label: &str, pool_index: usize| {
            let path = directory.path().join(label);
            std::fs::create_dir_all(&path).unwrap();
            let mut endpoint = Endpoint::try_from(path.to_str().unwrap()).unwrap();
            endpoint.set_pool_index(pool_index);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(0);
            EndpointServerPools(vec![PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: 1,
                endpoints: vec![endpoint].into(),
                cmd_line: label.into(),
                platform: "test".into(),
            }])
        };
        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let valid = make_topology("registered", 0);
        let options = DiskOption {
            cleanup: false,
            health_check: false,
        };
        super::initialize_local_disk_maps(&ctx, valid.clone(), &options)
            .await
            .unwrap();
        let authority = ctx.multipart_proof_verification_context();
        let before = ctx.local_disk_map().read().await.clone();
        let invalid = make_topology("invalid", 1);
        let endpoint = &invalid.0[0].endpoints.as_ref()[0];
        assert!(
            super::initialize_local_disk_maps(&ctx, invalid.clone(), &options)
                .await
                .is_err()
        );
        assert!(authority.same_authority(&ctx.multipart_proof_verification_context()));
        assert!(authority.validate_endpoint(endpoint).is_err());
        assert!(
            !std::path::Path::new(&endpoint.get_file_path()).join(".rustfs.sys").exists(),
            "invalid registration must fail before disk initialization"
        );
        let after = ctx.local_disk_map().read().await.clone();
        assert_eq!(before.len(), after.len());
        for (path, disk) in before {
            assert!(Arc::ptr_eq(disk.as_ref().unwrap(), after.get(&path).unwrap().as_ref().unwrap()));
        }
        let drives = ctx.local_disk_set_drives();
        let drives = drives.read().await;
        assert_eq!((drives.len(), drives[0].len(), drives[0][0].len()), (1, 1, 1));
        assert_eq!(drives[0][0][0].as_ref().unwrap().endpoint(), valid.0[0].endpoints.as_ref()[0]);
    }

    #[tokio::test]
    async fn stage_prefix_local_disks_preserves_appended_pool_drives_in_rpc_map() {
        use crate::disk::DiskOption;
        use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints};

        let directory = tempfile::tempdir().expect("create tempdir");
        let make_pool = |pool_index: usize| {
            let path = directory.path().join(format!("pool{pool_index}-disk0"));
            std::fs::create_dir_all(&path).expect("create disk dir");
            let mut endpoint = Endpoint::try_from(path.to_str().expect("utf8 path")).expect("local endpoint");
            endpoint.set_pool_index(pool_index);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(0);
            PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: 1,
                endpoints: vec![endpoint].into(),
                cmd_line: format!("pool-{pool_index}"),
                platform: "test".into(),
            }
        };

        let pool0 = make_pool(0);
        let pool1 = make_pool(1);
        let pool1_key = pool1.endpoints.as_ref()[0].to_string();
        let full_pools = EndpointServerPools(vec![pool0.clone(), pool1]);
        let prefix_pools = EndpointServerPools(vec![pool0]);

        let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        let options = DiskOption {
            cleanup: false,
            health_check: false,
        };
        super::initialize_local_disk_maps(&ctx, full_pools.clone(), &options)
            .await
            .expect("full pools init");

        super::stage_prefix_local_disks_preserving_rpc_map(&ctx, prefix_pools)
            .await
            .expect("stage prefix preserving rpc map");

        // Active set drives must narrow to Pool 0 only.
        let set_drives = ctx.local_disk_set_drives();
        assert_eq!(set_drives.read().await.len(), 1, "active set_drives must contain only Pool 0");

        // Local disk RPC map must still keep Pool 1's local drive open so the elected writer can format it.
        let rpc_map = ctx.local_disk_map();
        let rpc_map_guard = rpc_map.read().await;
        assert!(
            rpc_map_guard.get(&pool1_key).and_then(Option::as_ref).is_some(),
            "Pool-1 local drive must remain registered in local_disk_map for internode format RPCs"
        );
    }
}
