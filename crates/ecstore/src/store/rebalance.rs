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

use super::*;
use crate::config::storageclass;
use crate::core::pools::merge_pool_status_refresh;
use crate::layout::pool_space::{ServerPoolsAvailableSpace, build_server_pools_available_space};
use crate::runtime::sources as runtime_sources;
use crate::storage_api_contracts::{admin::StorageAdminApi, namespace::NamespaceLocking as _, object::ObjectOperations as _};
use futures::stream::{FuturesUnordered, StreamExt};
use tracing::Instrument as _;
pub(in crate::store) mod support;

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_POOLS: &str = "pools";
const EVENT_POOL_META_RELOAD: &str = "pool_meta_reload";

type PoolAndSetLocation = (Option<usize>, Option<usize>, Option<usize>);

#[cfg(test)]
struct PreparedPoolReadFallbackBarrierState {
    object: String,
    pause_before_refetch: bool,
    fanout_arrived: tokio::sync::Notify,
    fanout_release: tokio::sync::Notify,
    refetch_arrived: tokio::sync::Notify,
    refetch_release: tokio::sync::Notify,
}

#[cfg(test)]
pub(in crate::store) struct PreparedPoolReadFallbackBarrier {
    state: Arc<PreparedPoolReadFallbackBarrierState>,
}

#[cfg(test)]
static PREPARED_POOL_READ_FALLBACK_BARRIER: std::sync::OnceLock<
    std::sync::Mutex<Option<Arc<PreparedPoolReadFallbackBarrierState>>>,
> = std::sync::OnceLock::new();

#[cfg(test)]
impl PreparedPoolReadFallbackBarrier {
    pub(in crate::store) fn install(object: &str, pause_before_refetch: bool) -> Self {
        let state = Arc::new(PreparedPoolReadFallbackBarrierState {
            object: object.to_string(),
            pause_before_refetch,
            fanout_arrived: tokio::sync::Notify::new(),
            fanout_release: tokio::sync::Notify::new(),
            refetch_arrived: tokio::sync::Notify::new(),
            refetch_release: tokio::sync::Notify::new(),
        });
        *PREPARED_POOL_READ_FALLBACK_BARRIER
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("prepared pool read fallback barrier must not be poisoned") = Some(Arc::clone(&state));
        Self { state }
    }

    pub(in crate::store) async fn wait_after_fanout(&self) {
        self.state.fanout_arrived.notified().await;
    }

    pub(in crate::store) fn release_after_fanout(&self) {
        self.state.fanout_release.notify_one();
    }

    pub(in crate::store) async fn wait_before_refetch(&self) {
        self.state.refetch_arrived.notified().await;
    }

    pub(in crate::store) fn release_before_refetch(&self) {
        self.state.refetch_release.notify_one();
    }
}

#[cfg(test)]
impl Drop for PreparedPoolReadFallbackBarrier {
    fn drop(&mut self) {
        self.state.fanout_release.notify_waiters();
        self.state.refetch_release.notify_waiters();
        if let Some(barrier) = PREPARED_POOL_READ_FALLBACK_BARRIER.get() {
            *barrier
                .lock()
                .expect("prepared pool read fallback barrier must not be poisoned") = None;
        }
    }
}

#[cfg(test)]
async fn pause_prepared_pool_read_after_fanout(object: &str) {
    let state = PREPARED_POOL_READ_FALLBACK_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("prepared pool read fallback barrier must not be poisoned")
        .as_ref()
        .filter(|state| state.object == object)
        .cloned();
    if let Some(state) = state {
        state.fanout_arrived.notify_one();
        state.fanout_release.notified().await;
    }
}

#[cfg(test)]
async fn pause_prepared_pool_read_before_refetch(object: &str) {
    let state = PREPARED_POOL_READ_FALLBACK_BARRIER
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("prepared pool read fallback barrier must not be poisoned")
        .as_ref()
        .filter(|state| state.object == object && state.pause_before_refetch)
        .cloned();
    if let Some(state) = state {
        state.refetch_arrived.notify_one();
        state.refetch_release.notified().await;
    }
}
/// Capacity that every online drive of one pool reports to free-space target
/// selection, per store, until the guard drops.
#[cfg(all(test, feature = "test-util"))]
static POOL_SPACE_FOR_TEST: std::sync::Mutex<Vec<(Uuid, usize, crate::disk::DiskInfo)>> = std::sync::Mutex::new(Vec::new());

#[cfg(all(test, feature = "test-util"))]
pub(crate) struct PoolSpaceForTest(Uuid);

#[cfg(all(test, feature = "test-util"))]
impl PoolSpaceForTest {
    pub(crate) fn install(store: Uuid, pools: &[(usize, crate::disk::DiskInfo)]) -> Self {
        POOL_SPACE_FOR_TEST
            .lock()
            .expect("pool space override must not be poisoned")
            .extend(pools.iter().map(|(pool, info)| (store, *pool, info.clone())));
        Self(store)
    }
}

#[cfg(all(test, feature = "test-util"))]
impl Drop for PoolSpaceForTest {
    fn drop(&mut self) {
        POOL_SPACE_FOR_TEST
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .retain(|(store, _, _)| *store != self.0);
    }
}

#[cfg(all(test, feature = "test-util"))]
fn pool_space_for_test(
    store: Uuid,
    pool: usize,
    infos: Vec<Option<crate::disk::DiskInfo>>,
) -> Vec<Option<crate::disk::DiskInfo>> {
    let overrides = POOL_SPACE_FOR_TEST.lock().expect("pool space override must not be poisoned");
    let Some((_, _, info)) = overrides
        .iter()
        .find(|(override_store, override_pool, _)| *override_store == store && *override_pool == pool)
    else {
        return infos;
    };
    infos.into_iter().map(|disk| disk.map(|_| info.clone())).collect()
}

#[cfg(test)]
use support::resolve_latest_object_info_candidates;
use support::{
    LatestObjectInfoCandidate, PoolErr, PoolObjInfo, pool_lookup_not_found_error, rebalance_disk_set_lookup_error,
    resolve_latest_object_info_candidates_with_pool_state, resolve_rebalance_delete_from_all_pools_results,
    resolve_store_rebalance_pool_meta_reload_result, validate_prepared_pool_refetch_identity,
};

#[derive(Debug, Default, Eq, PartialEq)]
struct BackendStorageClassInfo {
    standard_sc_data: Vec<usize>,
    standard_sc_parities: Vec<usize>,
    standard_sc_parity: Option<usize>,
    rr_sc_data: Vec<usize>,
    rr_sc_parities: Vec<usize>,
    rr_sc_parity: Option<usize>,
}

fn resolve_pool_layout(
    drives_per_set: &[usize],
    mut parity_for_pool: impl FnMut(usize, usize) -> Option<usize>,
) -> Option<(Vec<usize>, Vec<usize>)> {
    let mut parities = Vec::with_capacity(drives_per_set.len());
    let mut data = Vec::with_capacity(drives_per_set.len());

    for (pool_index, &drives) in drives_per_set.iter().enumerate() {
        if drives == 0 {
            return None;
        }

        let parity = parity_for_pool(pool_index, drives)?;
        let data_drives = drives.checked_sub(parity)?;
        if data_drives == 0 || parity > data_drives {
            return None;
        }

        data.push(data_drives);
        parities.push(parity);
    }

    Some((parities, data))
}

fn homogeneous_parity(parities: &[usize]) -> Option<usize> {
    let first = *parities.first()?;
    parities.iter().all(|&parity| parity == first).then_some(first)
}

fn resolve_complete_pool_layouts(
    drives_per_set: &[usize],
    standard_parity_for_pool: impl FnMut(usize, usize) -> Option<usize>,
    rr_parity_for_pool: impl FnMut(usize, usize) -> Option<usize>,
) -> Option<BackendStorageClassInfo> {
    let (standard_sc_parities, standard_sc_data) = resolve_pool_layout(drives_per_set, standard_parity_for_pool)?;
    let (rr_sc_parities, rr_sc_data) = resolve_pool_layout(drives_per_set, rr_parity_for_pool)?;

    for ((&standard_parity, &rr_parity), &drives) in standard_sc_parities.iter().zip(&rr_sc_parities).zip(drives_per_set) {
        storageclass::validate_parity_inner(standard_parity, rr_parity, drives).ok()?;
    }

    Some(BackendStorageClassInfo {
        standard_sc_parity: homogeneous_parity(&standard_sc_parities),
        standard_sc_data,
        standard_sc_parities,
        rr_sc_parity: homogeneous_parity(&rr_sc_parities),
        rr_sc_data,
        rr_sc_parities,
    })
}

fn resolve_backend_storage_class_info(
    config: &storageclass::Config,
    drives_per_set: &[usize],
    default_standard_parities: &[usize],
) -> BackendStorageClassInfo {
    if drives_per_set.len() != default_standard_parities.len() {
        return BackendStorageClassInfo::default();
    }

    if !config.is_initialized() {
        let Some((standard_sc_parities, standard_sc_data)) =
            resolve_pool_layout(drives_per_set, |pool_index, _| default_standard_parities.get(pool_index).copied())
        else {
            return BackendStorageClassInfo::default();
        };

        return BackendStorageClassInfo {
            standard_sc_parity: homogeneous_parity(&standard_sc_parities),
            standard_sc_data,
            standard_sc_parities,
            ..Default::default()
        };
    }

    match (config.parities_for_sc(storageclass::STANDARD), config.parities_for_sc(storageclass::RRS)) {
        (Some(standard), Some(rr)) if standard.len() == drives_per_set.len() && rr.len() == drives_per_set.len() => {
            resolve_complete_pool_layouts(
                drives_per_set,
                |pool_index, drives| config.parity_for_pool(storageclass::STANDARD, pool_index, drives),
                |pool_index, drives| config.parity_for_pool(storageclass::RRS, pool_index, drives),
            )
            .unwrap_or_default()
        }
        (None, None) => {
            let Some(standard) = config.get_parity_for_sc(storageclass::STANDARD) else {
                return BackendStorageClassInfo::default();
            };
            let Some(rr) = config.get_parity_for_sc(storageclass::RRS) else {
                return BackendStorageClassInfo::default();
            };

            resolve_complete_pool_layouts(drives_per_set, |_, _| Some(standard), |_, _| Some(rr)).unwrap_or_default()
        }
        _ => BackendStorageClassInfo::default(),
    }
}

fn build_backend_info(
    config: &storageclass::Config,
    drives_per_set: &[usize],
    default_standard_parities: &[usize],
    total_sets: &[usize],
) -> rustfs_madmin::BackendInfo {
    let storage_class_info = if total_sets.len() == drives_per_set.len() {
        resolve_backend_storage_class_info(config, drives_per_set, default_standard_parities)
    } else {
        BackendStorageClassInfo::default()
    };

    rustfs_madmin::BackendInfo {
        backend_type: rustfs_madmin::BackendByte::Erasure,
        online_disks: rustfs_madmin::BackendDisks::new(),
        offline_disks: rustfs_madmin::BackendDisks::new(),
        standard_sc_data: storage_class_info.standard_sc_data,
        standard_sc_parities: storage_class_info.standard_sc_parities,
        standard_sc_parity: storage_class_info.standard_sc_parity,
        rr_sc_data: storage_class_info.rr_sc_data,
        rr_sc_parities: storage_class_info.rr_sc_parities,
        rr_sc_parity: storage_class_info.rr_sc_parity,
        total_sets: total_sets.to_vec(),
        drives_per_set: drives_per_set.to_vec(),
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ExistingPoolLookup {
    Placement,
    DeleteMarker,
    ConditionalSystemDelete,
    CheckpointMatch,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LatestObjectInfoPolicy {
    Read,
    ConditionalWrite,
    ReplicationProxy,
}

/// Identifies set `set_idx` of `pool` in the pool-space cache by the first
/// drive UUID of that set in the pool's `format.json`. Unlike the pool index or
/// the `Sets` object, it stays the same when a hot reload rebuilds the pool and
/// never names two sets. `None` when the layout has no such set.
pub(super) fn pool_space_set_id(pool: &crate::core::sets::Sets, set_idx: usize) -> Option<Uuid> {
    pool.format
        .erasure
        .sets
        .get(set_idx)?
        .first()
        .copied()
        .filter(|id| !id.is_nil())
}

impl ECStore {
    #[instrument(level = "debug", skip(self))]
    pub(super) async fn delete_all(&self, bucket: &str, prefix: &str) -> Result<()> {
        let sets: Vec<_> = self.pools.iter().flat_map(|pool| pool.disk_set.iter().cloned()).collect();
        let results = if let Some(limit) = Self::bucket_sets_concurrency_limit(sets.len()) {
            futures::stream::iter(
                sets.into_iter()
                    .map(|set| async move { set.delete_all(bucket, prefix).await }),
            )
            .buffer_unordered(limit)
            .collect::<Vec<_>>()
            .await
        } else {
            join_all(
                sets.into_iter()
                    .map(|set| async move { set.delete_all(bucket, prefix).await }),
            )
            .await
        };

        let mut errs = Vec::new();

        for res in results {
            match res {
                Ok(_) => errs.push(None),
                Err(e) => errs.push(Some(e)),
            }
        }

        debug!("store delete_all errs {:?}", errs);

        Ok(())
    }

    pub(super) async fn delete_prefix(&self, bucket: &str, object: &str, opts: &ObjectOptions) -> Result<()> {
        let dispatch_scope = if opts.tier_delete_journal_api.is_some() {
            let incarnation = opts.expected_bucket_incarnation_id.ok_or(StorageError::PreconditionFailed)?;
            let authorization = opts
                .tier_delete_dispatch_authorization
                .as_ref()
                .ok_or_else(|| Error::other("prefix mutation is missing its dispatched-journal authorization"))?;
            authorization.ensure_current(bucket, incarnation, object)?;
            Some((authorization, incarnation))
        } else {
            None
        };
        if opts.lifecycle_delete_all.is_some() {
            let mut preflight_opts = opts.clone();
            preflight_opts
                .lifecycle_delete_all
                .as_mut()
                .ok_or(StorageError::PreconditionFailed)?
                .phase = crate::object_api::LifecycleDeleteAllPhase::Preflight;
            for pool in &self.pools {
                if let Some((authorization, incarnation)) = dispatch_scope {
                    authorization.ensure_current(bucket, incarnation, object)?;
                }
                #[cfg(test)]
                lifecycle_delete_all_test_failure(crate::object_api::LifecycleDeleteAllPhase::Preflight, pool.pool_idx)?;
                pool.delete_object(bucket, object, preflight_opts.clone()).await?;
            }

            opts.lifecycle_delete_all_journal()
                .ok_or(StorageError::PreconditionFailed)?
                .lock()
                .mark_mutation_started();
            if let Some((authorization, incarnation)) = dispatch_scope {
                authorization.mark_mutation_started(bucket, incarnation, object)?;
            }
            let mut non_trigger_opts = opts.clone();
            non_trigger_opts
                .lifecycle_delete_all
                .as_mut()
                .ok_or(StorageError::PreconditionFailed)?
                .phase = crate::object_api::LifecycleDeleteAllPhase::History;
            for pool in &self.pools {
                if let Some((authorization, incarnation)) = dispatch_scope {
                    authorization.ensure_current(bucket, incarnation, object)?;
                }
                #[cfg(test)]
                lifecycle_delete_all_test_failure(crate::object_api::LifecycleDeleteAllPhase::History, pool.pool_idx)?;
                let mut pool_opts = non_trigger_opts.clone();
                pool_opts.delete_prefix = true;
                pool.delete_object(bucket, object, pool_opts).await?;
            }

            let mut final_preflight_opts = opts.clone();
            final_preflight_opts
                .lifecycle_delete_all
                .as_mut()
                .ok_or(StorageError::PreconditionFailed)?
                .phase = crate::object_api::LifecycleDeleteAllPhase::FinalPreflight;
            let mut trigger_pools = Vec::new();
            for (pool_index, pool) in self.pools.iter().enumerate() {
                if let Some((authorization, incarnation)) = dispatch_scope {
                    authorization.ensure_current(bucket, incarnation, object)?;
                }
                #[cfg(test)]
                lifecycle_delete_all_test_failure(crate::object_api::LifecycleDeleteAllPhase::FinalPreflight, pool.pool_idx)?;
                let result = pool.delete_object(bucket, object, final_preflight_opts.clone()).await?;
                if !result.name.is_empty() {
                    trigger_pools.push(pool_index);
                }
            }
            if trigger_pools.is_empty() {
                return Err(StorageError::PreconditionFailed);
            }

            let mut trigger_opts = opts.clone();
            trigger_opts
                .lifecycle_delete_all
                .as_mut()
                .ok_or(StorageError::PreconditionFailed)?
                .phase = crate::object_api::LifecycleDeleteAllPhase::Trigger;
            for pool_index in trigger_pools {
                if let Some((authorization, incarnation)) = dispatch_scope {
                    authorization.ensure_current(bucket, incarnation, object)?;
                }
                #[cfg(test)]
                lifecycle_delete_all_test_failure(crate::object_api::LifecycleDeleteAllPhase::Trigger, pool_index)?;
                let mut pool_opts = trigger_opts.clone();
                pool_opts.delete_prefix = true;
                self.pools[pool_index].delete_object(bucket, object, pool_opts).await?;
            }
            return Ok(());
        }

        let scoped_cleanup = opts
            .scanner_publication_commit_scope
            .as_ref()
            .zip(opts.http_preconditions.as_ref())
            .filter(|_| bucket == RUSTFS_META_BUCKET && opts.delete_prefix_object);
        let _cleanup_outcome =
            scoped_cleanup.map(|(scope, _)| crate::object_api::ScannerPublicationCommitScopeGuard::new(scope.clone()));
        let mut first_error = None;
        let mut first_volume_error = None;
        let mut has_success = false;
        if let Some((authorization, incarnation)) = dispatch_scope {
            authorization.mark_mutation_started(bucket, incarnation, object)?;
        }
        for pool in &self.pools {
            if let Some((authorization, incarnation)) = dispatch_scope {
                authorization.ensure_current(bucket, incarnation, object)?;
            }
            let mut opts = opts.clone();
            opts.delete_prefix = true;
            if let Some((scope, preconditions)) = scoped_cleanup {
                // The exact-object delete retains its namespace writer across
                // this lookup and dispatch. Never remove an unobserved revision.
                let lookup = ObjectOptions {
                    no_lock: true,
                    suppress_read_repair: true,
                    preserve_delete_marker: true,
                    ..Default::default()
                };
                let disks = pool.get_disks_by_key(object);
                let current = disks.get_object_info(bucket, object, &lookup).await;
                if let Some(error) =
                    crate::set_disk::SetDisks::evaluate_write_precondition(current, preconditions, bucket, object, &lookup)
                {
                    if matches!(error, StorageError::PreconditionFailed) || crate::error::is_err_object_not_found(&error) {
                        continue;
                    }
                    return Err(error);
                }
                opts.scanner_publication_commit_scope = Some(scope.pool_delete_participant());
            }
            match pool.delete_object(bucket, object, opts).await {
                Ok(_) => has_success = true,
                Err(err) if scoped_cleanup.is_none() && is_err_strict_volume_not_found(&err) => {
                    if first_volume_error.is_none() {
                        first_volume_error = Some(err);
                    }
                }
                Err(err) => {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
            }
        }

        let result = match first_error {
            Some(err) => Err(err),
            None if has_success => Ok(()),
            None => match first_volume_error {
                Some(err) => Err(err),
                None if scoped_cleanup.is_some() => Err(StorageError::PreconditionFailed),
                None => Ok(()),
            },
        };
        if let Some((scope, _)) = scoped_cleanup
            && result.is_ok()
        {
            let _ = scope.mark_committed();
        }
        result
    }

    pub(super) async fn get_available_pool_idx(&self, bucket: &str, object: &str, size: i64) -> Option<usize> {
        self.get_available_pool_idx_preferring(bucket, object, size, None, None).await
    }

    pub(super) async fn get_available_pool_idx_excluding(
        &self,
        bucket: &str,
        object: &str,
        size: i64,
        excluded_pool_idx: usize,
    ) -> Option<usize> {
        self.get_available_pool_idx_preferring(bucket, object, size, Some(excluded_pool_idx), None)
            .await
    }

    /// Free-space choice among the pools that can take `size` more bytes,
    /// weighted by available space. `preferred_pool_idx` is returned whenever
    /// it passes the same checks, so a full or excluded pool is never forced.
    pub(super) async fn get_available_pool_idx_preferring(
        &self,
        bucket: &str,
        object: &str,
        size: i64,
        excluded_pool_idx: Option<usize>,
        preferred_pool_idx: Option<usize>,
    ) -> Option<usize> {
        let server_pools = self.get_server_pools_available_space(bucket, object, size, None).await;
        Self::choose_writable_pool(server_pools, excluded_pool_idx, preferred_pool_idx)
    }

    /// Check this store's live membership against the current directory write
    /// policy proof. Single-server layouts require no remote acknowledgements.
    ///
    /// # Errors
    /// A retired store, incomplete topology, mixed fleet, or expired capability
    /// proof cannot authorize publication of a new directory snapshot.
    pub fn ensure_directory_write_capability(&self) -> Result<()> {
        if !cfg!(unix) {
            return Err(Error::other("Directory segment retirement is unavailable on this platform"));
        }
        self.ensure_not_retired()?;
        if self.pools.is_empty() || self.pools.iter().any(|pool| pool.endpoints.endpoints.as_ref().is_empty()) {
            return Err(Error::other("Missing S3 Express pool topology"));
        }
        let remote = self
            .pools
            .iter()
            .flat_map(|pool| pool.endpoints.endpoints.as_ref().iter())
            .filter(|ep| ep.get_type() == EndpointType::Url && !ep.is_local)
            .map(Endpoint::host_port)
            .collect::<std::collections::BTreeSet<_>>();
        if !remote.is_empty() && !crate::services::notification_sys::directory_writer_fleet_ready(&remote) {
            return Err(Error::other("S3 Express write policy is not confirmed on all peers"));
        }
        Ok(())
    }

    /// Put an immutable segment under the local data movement fence. A
    /// concurrent operation that suspends this pool waits for its writes.
    ///
    /// # Errors
    /// Fails on a stale topology, missing writer proof, suspended destination,
    /// invalid segment path, or failed storage write. Never retries on another pool.
    pub async fn put_directory_segment(
        &self,
        idx: usize,
        key: &str,
        data: &mut PutObjReader,
        reservation: &rustfs_lock::NamespaceLockGuard,
    ) -> Result<()> {
        let mut permit = crate::api::storage::DirectoryPublication::register_local(key)?;
        if reservation.is_released() || reservation.is_lock_lost() {
            return Err(Error::other("Directory write reservation lost"));
        }
        let pool = self
            .pools
            .get(idx)
            .ok_or_else(|| Error::other("Directory pool unavailable"))?;
        permit.confirm((idx, pool.get_disks_by_key(key).set_index))?;
        self.put_prepared_directory_segment(idx, key, data, reservation, &permit)
            .await
    }

    /// Write with a permit acquired before publishing the durable reservation.
    ///
    /// # Errors
    /// A permit for a different segment or one revoked during preparation
    /// cannot authorize this write. Topology and owner checks still apply.
    pub async fn put_prepared_directory_segment(
        &self,
        idx: usize,
        key: &str,
        data: &mut PutObjReader,
        reservation: &rustfs_lock::NamespaceLockGuard,
        permit: &crate::api::storage::DirectoryPublication,
    ) -> Result<()> {
        use crate::storage_api_contracts::object::ObjectIO as _;
        let gate = self.ctx.data_movement_operation_gate();
        let _guard = gate.read().await;
        self.ensure_directory_write_capability()?;
        let pool = self
            .pools
            .get(idx)
            .ok_or_else(|| Error::other("Directory pool unavailable"))?;
        permit.check(key, (idx, pool.get_disks_by_key(key).set_index))?;
        if !key.starts_with("__rustfs_dir_internal__/") || self.is_suspended(idx).await || self.is_pool_rebalancing(idx).await {
            return Err(Error::other("Directory write destination unavailable"));
        }
        if reservation.is_released() || reservation.is_lock_lost() {
            return Err(Error::other("Directory write reservation lost"));
        }
        let mut opts = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        opts.add_namespace_lock_guard(reservation);
        pool.put_object(RUSTFS_META_BUCKET, key, data, &opts)
            .await
            .inspect_err(|err| self.forget_pool_space_after_write_error(idx, key, err))?;
        Ok(())
    }

    /// Remove exactly one immutable Express attempt and verify absence on
    /// every member of its original erasure set. The caller must first bind
    /// the pool UUID and set, close the object to readers and fence future
    /// writes to this unique address. A failed attempt may be retried with
    /// the same identity. This is not a fence for reusable storage slots.
    ///
    /// # Errors
    /// Fails closed on stale capabilities, movement, lock loss, membership
    /// changes, an unknown physical layout or incomplete disk confirmation.
    pub async fn delete_directory_segment(
        &self,
        idx: usize,
        key: &str,
        operation: &rustfs_lock::NamespaceLockGuard,
        exclusive: &rustfs_lock::NamespaceLockGuard,
    ) -> Result<()> {
        if !crate::disk::local::express::valid_key(key) {
            return Err(Error::other("Invalid directory segment address"));
        }
        // Match put_directory_segment's data-movement -> physical key order.
        let gate = self.ctx.data_movement_operation_gate();
        let _guard = gate.read().await;
        self.ensure_directory_write_capability()?;
        let pool = self
            .pools
            .get(idx)
            .ok_or_else(|| Error::other("Directory pool unavailable"))?;
        if self.is_suspended(idx).await || self.is_pool_rebalancing(idx).await {
            return Err(Error::other("Directory delete destination unavailable"));
        }
        pool.get_disks_by_key(key)
            .delete_directory_segment(key, operation, exclusive)
            .await?;
        self.ensure_directory_write_capability()
    }

    /// Select an unsuspended directory data pool without probing disks outside
    /// the supplied AZ. The caller must write to exactly the returned pool.
    /// Returning `None` never authorizes a global placement fallback.
    pub async fn select_directory_write_pool(&self, bucket: &str, object: &str, size: usize, allowed: &[usize]) -> Option<usize> {
        if allowed.is_empty() || is_meta_bucketname(bucket) {
            return None;
        }
        let size = i64::try_from(size).ok()?;
        let pools = self
            .get_server_pools_available_space(bucket, object, size, Some(allowed))
            .await;
        Self::choose_writable_pool(pools, None, None)
    }

    fn choose_writable_pool(
        mut server_pools: ServerPoolsAvailableSpace,
        excluded_pool_idx: Option<usize>,
        preferred_pool_idx: Option<usize>,
    ) -> Option<usize> {
        server_pools.filter_max_used(100 - (100_f64 * DISK_RESERVE_FRACTION) as u64);

        if let Some(pool) = excluded_pool_idx.and_then(|idx| server_pools.0.get_mut(idx)) {
            pool.available = 0;
        }
        if let Some(pool_idx) = preferred_pool_idx
            && server_pools.0.get(pool_idx).is_some_and(|pool| pool.available > 0)
        {
            return Some(pool_idx);
        }

        let total = server_pools.total_available();
        if total == 0 {
            return None;
        }

        let mut rng = rand::rng();
        let random_u64: u64 = rng.random_range(0..total);

        let choose = random_u64 % total;
        let mut at_total = 0;

        for pool in server_pools.iter() {
            at_total += pool.available;
            if at_total > choose && pool.available > 0 {
                return Some(pool.index);
            }
        }

        None
    }

    async fn get_server_pools_available_space(
        &self,
        bucket: &str,
        object: &str,
        size: i64,
        allowed: Option<&[usize]>,
    ) -> ServerPoolsAvailableSpace {
        // Placement reads one set per pool, so every new key costs a
        // `DiskInfo` call on each drive of that set in every pool. A cached
        // reading that started up to `POOL_SPACE_CACHE_TTL` ago is enough:
        // pools are normally excluded at `DISK_RESERVE_FRACTION` headroom, well
        // before a drive is full. A write that fails for lack of space or
        // quorum drops its set's reading (see
        // `forget_pool_space_after_write_error`), and for the hold-off after
        // it every placement reads that set's drives, as without the cache.
        let topology_generation = self.ctx.topology_generation();

        let mut n_sets = vec![0; self.pools.len()];
        let mut infos = vec![Vec::new(); self.pools.len()];
        let pool_inputs = join_all(self.pools.iter().enumerate().map(|(idx, pool)| async move {
            if allowed.is_some_and(|ids| !ids.contains(&idx)) {
                return (idx, 0, Vec::new());
            }
            if self.is_suspended(idx).await || self.is_pool_rebalancing(idx).await {
                return (idx, 0, Vec::new());
            }

            let set = pool.get_disks_by_key(object);
            let set_idx = set.set_index;
            let set_id = pool_space_set_id(pool, set_idx);
            let disks = set.disk_inventory().await;
            let disk_infos = if let Some(cached) = set_id
                .and_then(|set_id| self.ctx.pool_space_cache.get(topology_generation, set_id))
                .filter(|cached| {
                    disks.len() == cached.len()
                        && disks
                            .iter()
                            .zip(cached.iter())
                            .all(|(disk, info)| disk.is_some() == info.is_some())
                }) {
                cached
            } else {
                let read_started = self.ctx.pool_space_cache.now();
                let fetched = get_disk_infos(&disks).await;
                let all_present_healthy = disks
                    .iter()
                    .zip(fetched.iter())
                    .all(|(disk, info)| disk.is_none() || info.is_some());
                if let Some(set_id) = set_id
                    && !fetched.is_empty()
                    && all_present_healthy
                {
                    self.ctx
                        .pool_space_cache
                        .insert(topology_generation, set_id, fetched.clone(), read_started);
                }
                fetched
            };
            #[cfg(all(test, feature = "test-util"))]
            let disk_infos = pool_space_for_test(self.id, idx, disk_infos);

            if allowed.is_some() {
                let data = pool.set_drive_count.saturating_sub(pool.default_parity_count);
                let quorum = data + usize::from(data == pool.default_parity_count);
                if disk_infos.iter().flatten().filter(|disk| disk.total > 0).count() < quorum {
                    return (idx, 0, Vec::new());
                }
            }
            (idx, pool.set_count, disk_infos)
        }))
        .await;

        for (idx, set_count, disk_infos) in pool_inputs {
            n_sets[idx] = set_count;
            infos[idx] = disk_infos;
        }

        build_server_pools_available_space(bucket, size, &n_sets, &infos).await
    }

    /// Placement may have chosen `pool_idx` from a cached free-space reading
    /// of `object`'s set. If a write there failed for lack of space or write
    /// quorum, drop that reading so the next placement reads the set again.
    pub(super) fn forget_pool_space_after_write_error(&self, pool_idx: usize, object: &str, err: &Error) {
        if let Some(pool) = self.pools.get(pool_idx)
            && let Some(set_id) = pool_space_set_id(pool, pool.get_disks_by_key(object).set_index)
        {
            self.ctx.pool_space_cache.forget_after_write_error(set_id, err);
        }
    }

    pub(super) async fn is_suspended(&self, idx: usize) -> bool {
        // TODO(backlog): acquire pool metadata lock for consistent suspension check

        let pool_meta = self.pool_meta.read().await;

        pool_meta.is_suspended(idx)
    }

    pub(super) async fn get_pool_idx(&self, bucket: &str, object: &str, size: i64) -> Result<usize> {
        let idx = match self
            .get_pool_idx_existing_with_opts(
                bucket,
                object,
                &ObjectOptions {
                    skip_decommissioned: true,
                    skip_rebalancing: true,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(res) => res,
            Err(err) => {
                if !is_err_object_not_found(&err) {
                    return Err(err);
                }

                if let Some(hit_idx) = self.get_available_pool_idx(bucket, object, size).await {
                    hit_idx
                } else {
                    return Err(Error::DiskFull);
                }
            }
        };

        Ok(idx)
    }

    pub(super) async fn get_pool_idx_no_lock(&self, bucket: &str, object: &str, size: i64) -> Result<usize> {
        self.get_pool_idx_no_lock_with_budget(bucket, object, size, None).await
    }

    pub(super) async fn get_pool_idx_no_lock_with_budget(
        &self,
        bucket: &str,
        object: &str,
        size: i64,
        bulk_delete_io_budget: Option<Arc<crate::object_api::BulkDeleteIoBudget>>,
    ) -> Result<usize> {
        let opts = ObjectOptions {
            no_lock: true,
            skip_decommissioned: true,
            skip_rebalancing: true,
            bulk_delete_io_budget,
            ..Default::default()
        };
        let idx = match self.get_pool_idx_existing_with_opts(bucket, object, &opts).await {
            Ok(res) => res,
            Err(err) => {
                if !is_err_object_not_found(&err) {
                    return Err(err);
                }

                if let Some(idx) = self.get_available_pool_idx(bucket, object, size).await {
                    idx
                } else {
                    warn!("get_pool_idx_no_lock: disk full {}/{}", bucket, object);
                    return Err(Error::DiskFull);
                }
            }
        };

        Ok(idx)
    }

    pub(super) async fn get_pool_idx_existing_with_opts(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<usize> {
        let (pinfo, _) = self.get_pool_info_existing_with_opts(bucket, object, opts).await?;
        Ok(pinfo.index)
    }

    pub(super) async fn get_pool_info_existing_with_opts(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<(PoolObjInfo, Vec<PoolErr>)> {
        self.internal_get_pool_info_existing_with_opts(bucket, object, opts, ExistingPoolLookup::Placement, &[])
            .await
    }

    /// A conditional checkpoint PUT normally probes every pool twice before
    /// staging. Take the ordinary placement read locks on the first fanout,
    /// retaining the stricter conditional-write error policy. Do not carry
    /// this observation across staging as a commit proof.
    #[inline(never)]
    pub(super) fn directory_checkpoint_preflight<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        opts: &'a ObjectOptions,
    ) -> futures::future::BoxFuture<'a, Result<Option<usize>>> {
        Box::pin(async move {
            let mut lookup = opts.clone();
            lookup.http_preconditions = None;
            lookup.version_id = None;
            lookup.no_lock = false;
            lookup.metadata_cache_safe = false;
            lookup.metadata_cache_fence_proof = None;
            lookup.suppress_read_repair = true;
            lookup.skip_decommissioned = false;
            lookup.skip_rebalancing = false;
            let current = self
                .internal_get_pool_info_existing_with_opts(bucket, object, &lookup, ExistingPoolLookup::CheckpointMatch, &[])
                .await
                .and_then(|result| lookup.precondition_check(&result.0.object_info).map(|()| result));
            if let Some(pre) = &opts.http_preconditions
                && let Some(error) = crate::set_disk::SetDisks::evaluate_write_precondition(
                    current.as_ref().map(|(winner, _)| &winner.object_info).map_err(Clone::clone),
                    pre,
                    bucket,
                    object,
                    opts,
                )
            {
                return Err(error);
            }
            let (winner, present) = current?;
            let info = winner.object_info;

            // Read ties and placement ties have different precedence. Only one
            // healthy, live, strictly positive-time copy yields the same target
            // under both rules. Otherwise repeat normal placement, including
            // decommission and rebalance handling.
            let idx = winner.index;
            let target = if matches!(present.as_slice(), [entry] if entry.index == Some(idx) && entry.err.is_none())
                && info.mod_time.is_some_and(|t| t > OffsetDateTime::UNIX_EPOCH)
                && info.version_id.is_none_or(|id| id.is_nil())
                && !info.delete_marker
                && !self.is_suspended(idx).await
                && !self.is_pool_rebalancing(idx).await
            {
                Some(idx)
            } else {
                None
            };
            Ok(target)
        })
    }

    // Run only after the fixed domain and every physical domain are locked.
    // A healthy target's full logical read can also prove each physical head.
    // No placement observation, earlier request or other pool supplies a CAS.
    pub(crate) async fn try_directory_checkpoint_predecessors(
        &self,
        target: &crate::set_disk::SetDisks,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        disks: &[Option<DiskStore>],
        writes: &mut [FileInfo],
    ) -> Result<Option<Box<super::object::PutPredecessors>>> {
        use crate::set_disk::SetDisks;
        let idx = target.pool_index;
        if self.single_pool()
            || !SetDisks::is_directory_checkpoint_match(bucket, object, opts)
            || self
                .pools
                .get(idx)
                .is_none_or(|pool| !std::ptr::eq(pool.get_disks_by_key(object).as_ref(), target))
        {
            return Ok(None);
        }
        let Some(pre) = &opts.http_preconditions else { return Ok(None) };
        let mut lookup = opts.clone();
        lookup.version_id = None;
        lookup.http_preconditions = None;
        lookup.no_lock = true;
        lookup.metadata_cache_safe = false;
        lookup.metadata_cache_fence_proof = None;
        lookup.suppress_read_repair = true;

        // Do not short-circuit the fanout. Like ConditionalWrite, visit even
        // suspended and rebalancing pools and retain input-order errors.
        let lookup = &lookup;
        let others = self
            .pools
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != idx)
            .map(|(_, pool)| async move { pool.get_object_info(bucket, object, lookup).await.map(Some) });
        let (selected, mut results) = tokio::join!(
            target.read_and_bind_checkpoint_pool(bucket, object, lookup, disks, writes),
            join_all(others),
        );
        let proven = matches!(&selected, Ok(Some(_)));
        results.insert(idx, selected);
        let mut candidates = Vec::with_capacity(self.pools.len());
        for (index, result) in results.into_iter().enumerate() {
            let (info, err) = match result {
                Ok(Some(info)) => (Some(info), None),
                Ok(None) => continue,
                Err(error) if is_err_object_not_found(&error) || is_err_version_not_found(&error) => (None, Some(error)),
                Err(error) => return Err(error),
            };
            candidates.push(LatestObjectInfoCandidate { idx: index, info, err });
        }
        if !proven {
            return Ok(None);
        }
        let suspended = {
            let meta = self.pool_meta.read().await;
            (0..self.pools.len())
                .map(|index| meta.is_suspended(index))
                .collect::<Vec<_>>()
        };
        let (info, _) = resolve_latest_object_info_candidates_with_pool_state(candidates, &suspended, bucket, object, lookup)?;
        lookup.precondition_check(&info)?;
        if let Some(error) = SetDisks::evaluate_write_precondition(Ok(&info), pre, bucket, object, opts) {
            return Err(error);
        }
        self.resolve_put_predecessors(bucket, object, opts, Some(info), opts.replaced_version_id()?)
            .await
            .map(Some)
    }

    pub(super) async fn get_pool_info_for_delete_marker(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<(PoolObjInfo, Vec<PoolErr>)> {
        self.internal_get_pool_info_existing_with_opts(bucket, object, opts, ExistingPoolLookup::DeleteMarker, &[])
            .await
    }

    pub(super) async fn get_pool_info_for_exact_delete(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        sources: &[usize],
    ) -> Result<(PoolObjInfo, Vec<PoolErr>)> {
        // Source admission performs its own strict absence read under the same
        // write lock. Do not repeat it as a weaker foreground metadata lookup.
        let policy = if !self.single_pool()
            && !opts.versioned
            && !opts.version_suspended
            && opts.version_id.is_none()
            && opts
                .http_preconditions
                .as_ref()
                .is_some_and(|pre| pre.if_match_value().is_some())
            && crate::core::pools::decommission_meta_record_prefix(bucket, object).is_some()
        {
            ExistingPoolLookup::ConditionalSystemDelete
        } else {
            ExistingPoolLookup::Placement
        };
        self.internal_get_pool_info_existing_with_opts(bucket, object, opts, policy, sources)
            .await
    }

    /// Match the caller's condition against the logical record under the fixed
    /// namespace writer. Bind each other pool to its own observed revision and
    /// remove the winner last so a failed cleanup cannot expose an older copy.
    async fn conditional_system_delete_targets(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        winner: &PoolObjInfo,
        pools: Vec<PoolObjInfo>,
    ) -> Result<Vec<PoolErr>> {
        use crate::storage_api_contracts::object::DeleteObjectCondition;

        opts.precondition_check(&winner.object_info)?;
        let fixed = self.handle_new_ns_lock(bucket, object).await?;
        if self.ctx.lock_manager().is_disabled() || !opts.borrows_target_write_lock(bucket, object, &fixed)? {
            return Err(Error::PreconditionFailed);
        }

        let mut targets = Vec::with_capacity(pools.len());
        let incarnation = crate::core::pools::decommission_bucket_metadata_path(bucket, object)
            .is_some_and(|(_, file)| file == crate::bucket::metadata::BUCKET_INCARNATION_FILE);
        for pool in pools.into_iter().filter(|pool| pool.err.is_none()) {
            let info = pool.object_info;
            let tag = info.etag.ok_or(Error::PreconditionFailed)?;
            if info.delete_marker
                || info.version_id.is_some_and(|id| !id.is_nil())
                || info.mod_time.is_none()
                || !matches!(DeleteObjectCondition::parse(&tag), Ok(DeleteObjectCondition::MatchEtag(_)))
                || (incarnation && winner.object_info.etag.as_ref() != Some(&tag))
            {
                return Err(Error::PreconditionFailed);
            }
            if pool.index != winner.index {
                targets.push(PoolErr {
                    index: Some(pool.index),
                    err: None,
                    secondary_delete_etag: Some(tag),
                });
            }
        }
        targets.push(PoolErr {
            index: Some(winner.index),
            ..Default::default()
        });
        Ok(targets)
    }

    async fn internal_get_pool_info_existing_with_opts(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        policy: ExistingPoolLookup,
        excluded: &[usize],
    ) -> Result<(PoolObjInfo, Vec<PoolErr>)> {
        let require_all_pool_reads = policy != ExistingPoolLookup::Placement;
        let mut futures = Vec::new();
        for (index, pool) in self.pools.iter().enumerate() {
            if excluded.contains(&index) {
                continue;
            }
            let mut pool_opts = opts.clone();
            if !pool_opts.metadata_chg {
                pool_opts.version_id = None;
            }

            futures.push(async move { (index, pool.get_object_info(bucket, object, &pool_opts).await) });
        }

        let results = join_all(futures).await;

        let mut ress = Vec::new();

        for (index, res) in results {
            match res {
                Ok(r) => {
                    ress.push(PoolObjInfo {
                        index,
                        object_info: r,
                        err: None,
                    });
                }
                Err(e) => {
                    // A readable older pool cannot prove ownership of the
                    // current version while another pool is unreadable. Check
                    // both raw and object-scoped quorum errors before sorting.
                    if require_all_pool_reads && !is_err_object_not_found(&e) && !is_err_version_not_found(&e) {
                        return Err(match (policy, e) {
                            (
                                ExistingPoolLookup::DeleteMarker,
                                Error::ErasureReadQuorum | Error::InsufficientReadQuorum(_, _),
                            ) => Error::ErasureWriteQuorum,
                            (_, err) => err,
                        });
                    }
                    ress.push(PoolObjInfo {
                        index,
                        err: Some(e),
                        ..Default::default()
                    });
                }
            }
        }

        // A missing key or a single copy keeps the normal exact-delete
        // preconditions, including If-Match on a missing system record.
        let resolve_latest = match policy {
            ExistingPoolLookup::ConditionalSystemDelete => ress.iter().filter(|pool| pool.err.is_none()).nth(1).is_some(),
            _ => require_all_pool_reads,
        };
        if resolve_latest {
            let suspended_pools = {
                let pool_meta = self.pool_meta.read().await;
                (0..self.pools.len())
                    .map(|idx| pool_meta.is_suspended(idx))
                    .collect::<Vec<_>>()
            };
            let candidates = ress
                .iter()
                .map(|pinfo| LatestObjectInfoCandidate {
                    info: pinfo.err.is_none().then(|| pinfo.object_info.clone()),
                    idx: pinfo.index,
                    err: pinfo.err.clone(),
                })
                .collect();
            let (object_info, index) =
                resolve_latest_object_info_candidates_with_pool_state(candidates, &suspended_pools, bucket, object, opts)?;
            let winner = PoolObjInfo {
                index,
                object_info,
                err: None,
            };
            let pools_with_object = if policy == ExistingPoolLookup::ConditionalSystemDelete {
                self.conditional_system_delete_targets(bucket, object, opts, &winner, ress)
                    .await?
            } else {
                self.pools_with_object(&ress, opts).await
            };
            return Ok((winner, pools_with_object));
        }

        ress.sort_by(|a, b| {
            let at = a.object_info.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH);
            let bt = b.object_info.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH);

            bt.cmp(&at)
        });

        let mut active_ress = Vec::with_capacity(ress.len());
        for pinfo in &ress {
            if opts.skip_decommissioned && self.is_suspended(pinfo.index).await {
                continue;
            }

            if opts.skip_rebalancing && self.is_pool_rebalancing(pinfo.index).await {
                continue;
            }

            active_ress.push(pinfo);
        }

        // Fail closed when any active pool failed with a non-NotFound error
        // (e.g. ErasureReadQuorum): another pool's older copy must not hide
        // an unreadable sibling pool.
        for pinfo in &active_ress {
            if let Some(err) = pinfo.err.as_ref()
                && !is_err_object_not_found(err)
                && !is_err_version_not_found(err)
            {
                return Err(err.clone());
            }
        }

        let mut def_pool = PoolObjInfo::default();
        let mut has_def_pool = false;

        for pinfo in active_ress {
            if pinfo.err.is_none() {
                return Ok((pinfo.clone(), self.pools_with_object(&ress, opts).await));
            }

            let err = pinfo.err.as_ref().expect("operation should succeed");

            def_pool = pinfo.clone();
            has_def_pool = true;
            // https://docs.aws.amazon.com/AmazonS3/latest/userguide/conditional-deletes.html
            if is_err_object_not_found(err)
                && let Err(err) = opts.precondition_check(&pinfo.object_info)
            {
                return Err(err);
            }

            if pinfo.object_info.delete_marker && !pinfo.object_info.name.is_empty() {
                return Ok((pinfo.clone(), Vec::new()));
            }
        }

        if opts.replication_request && opts.delete_marker && has_def_pool {
            return Ok((def_pool, Vec::new()));
        }

        Err(pool_lookup_not_found_error(bucket, object, opts))
    }

    async fn pools_with_object(&self, pools: &[PoolObjInfo], opts: &ObjectOptions) -> Vec<PoolErr> {
        let mut errs = Vec::new();

        for pool in pools.iter() {
            if opts.skip_decommissioned && self.is_suspended(pool.index).await {
                continue;
            }

            if opts.skip_rebalancing && self.is_pool_rebalancing(pool.index).await {
                continue;
            }

            if let Some(err) = &pool.err {
                if err == &Error::ErasureReadQuorum {
                    errs.push(PoolErr {
                        index: Some(pool.index),
                        err: Some(Error::ErasureReadQuorum),
                        ..Default::default()
                    });
                }
            } else {
                errs.push(PoolErr {
                    index: Some(pool.index),
                    ..Default::default()
                });
            }
        }
        errs
    }

    pub(super) async fn get_latest_object_info_with_idx(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<(ObjectInfo, usize)> {
        self.get_latest_object_info_with_pool_policy(bucket, object, opts, LatestObjectInfoPolicy::Read)
            .await
    }

    /// Completed sources have passed the terminal empty-pool verification and can
    /// be removed from the deployment. Active, failed and canceled sources remain readable.
    pub(super) async fn completed_decommission_pools(&self) -> Vec<usize> {
        self.pool_meta
            .read()
            .await
            .pools
            .iter()
            .enumerate()
            .filter_map(|(idx, status)| {
                status
                    .decommission
                    .as_ref()
                    .filter(|info| info.complete && !info.failed && !info.canceled && info.unresolved_entries.is_empty())
                    .map(|_| idx)
            })
            .collect()
    }

    /// Observe every pool for a conditional-write preflight. This does not
    /// hold the namespace locks needed to prove a condition at publication.
    pub(crate) async fn get_latest_object_info_for_conditional_write(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<(ObjectInfo, usize)> {
        self.get_latest_object_info_with_pool_policy(bucket, object, opts, LatestObjectInfoPolicy::ConditionalWrite)
            .await
    }

    pub(super) async fn get_latest_object_info_for_replication_proxy(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<ObjectInfo> {
        self.get_latest_object_info_with_pool_policy(bucket, object, opts, LatestObjectInfoPolicy::ReplicationProxy)
            .await
            .map(|(info, _)| info)
    }

    async fn get_latest_object_info_with_pool_policy(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        policy: LatestObjectInfoPolicy,
    ) -> Result<(ObjectInfo, usize)> {
        let require_all_pools = policy != LatestObjectInfoPolicy::Read;
        let suspended_pools = if opts.skip_decommissioned && !require_all_pools {
            let pool_meta = self.pool_meta.read().await;
            Some(
                (0..self.pools.len())
                    .map(|idx| pool_meta.is_suspended(idx))
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        let completed = if require_all_pools && !is_meta_bucketname(bucket) {
            self.completed_decommission_pools().await
        } else {
            Vec::new()
        };
        let mut futures = Vec::with_capacity(self.pools.len());
        for (idx, pool) in self.pools.iter().enumerate() {
            if completed.contains(&idx) || suspended_pools.as_ref().is_some_and(|pools| pools[idx]) {
                continue;
            }

            if opts.skip_rebalancing && !require_all_pools && self.is_pool_rebalancing(idx).await {
                continue;
            }

            futures.push(async move {
                let result = if policy == LatestObjectInfoPolicy::ReplicationProxy {
                    let set = pool.get_disks_by_key(object);
                    set.get_object_info_for_replication_proxy(bucket, object, opts).await
                } else {
                    pool.get_object_info(bucket, object, opts).await
                };
                (idx, result)
            });
        }

        let results = join_all(futures).await;
        let mut candidates = Vec::with_capacity(self.pools.len());

        for (idx, result) in results {
            match result {
                Ok(res) => {
                    candidates.push(LatestObjectInfoCandidate {
                        info: Some(res),
                        idx,
                        err: None,
                    });
                }
                Err(e) => {
                    if require_all_pools && !is_err_object_not_found(&e) && !is_err_version_not_found(&e) {
                        return Err(e);
                    }
                    candidates.push(LatestObjectInfoCandidate {
                        info: None,
                        idx,
                        err: Some(e),
                    });
                }
            }
        }

        let suspended_pools = match suspended_pools {
            Some(pools) => pools,
            None => {
                let pool_meta = self.pool_meta.read().await;
                (0..self.pools.len())
                    .map(|idx| pool_meta.is_suspended(idx))
                    .collect::<Vec<_>>()
            }
        };

        // Delete markers are returned as latest object infos here. Higher-level
        // access paths are responsible for translating them into read/write
        // semantics such as object-not-found or method-not-allowed.
        resolve_latest_object_info_candidates_with_pool_state(candidates, &suspended_pools, bucket, object, opts)
    }

    pub(super) async fn prepare_latest_object_metadata_with_idx(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
    ) -> Result<(crate::set_disk::PreparedGetObjectMetadata, usize)> {
        let suspended_pools = if opts.skip_decommissioned {
            let pool_meta = self.pool_meta.read().await;
            Some(
                (0..self.pools.len())
                    .map(|idx| pool_meta.is_suspended(idx))
                    .collect::<Vec<_>>(),
            )
        } else {
            None
        };
        let mut futures = FuturesUnordered::new();
        for (idx, pool) in self.pools.iter().enumerate() {
            if suspended_pools.as_ref().is_some_and(|pools| pools[idx]) {
                continue;
            }

            if opts.skip_rebalancing && self.is_pool_rebalancing(idx).await {
                continue;
            }

            futures.push(async move {
                let result = pool
                    .prepare_get_object_reader_metadata(bucket, object, opts)
                    .await
                    .map_err(|err| to_object_err(err, vec![bucket, object]));
                (idx, result)
            });
        }

        let mut candidates = (0..self.pools.len()).map(|_| None).collect::<Vec<_>>();
        // Retain one provisional winner. Other pools only need their lightweight
        // identity for final conflict checks; if pool state changes while the
        // fanout runs, the final winner is refetched and revalidated below.
        let mut latest_prepared = None;
        let mut latest_mod_time = None;
        let mut provisional_dynamic_pool_state = None;
        while let Some((idx, result)) = futures.next().await {
            match result {
                Ok(metadata) => {
                    let mod_time = metadata.object_info().mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH);
                    let info = metadata.object_info().clone();
                    let retain = match (latest_mod_time, latest_prepared.as_ref()) {
                        (None, _) => true,
                        (Some(current), _) if mod_time > current => true,
                        (Some(current), _) if mod_time < current => false,
                        (Some(_), Some((current_idx, _))) => {
                            if suspended_pools.is_none() && provisional_dynamic_pool_state.is_none() {
                                let pool_meta = self.pool_meta.read().await;
                                provisional_dynamic_pool_state = Some(
                                    (0..self.pools.len())
                                        .map(|pool_idx| pool_meta.is_suspended(pool_idx))
                                        .collect::<Vec<_>>(),
                                );
                            }
                            let provisional_pool_state = suspended_pools
                                .as_ref()
                                .or(provisional_dynamic_pool_state.as_ref())
                                .ok_or_else(|| Error::other("GET pool state snapshot is unavailable"))?;
                            let new_key = (provisional_pool_state.get(idx).copied().unwrap_or(false), std::cmp::Reverse(idx));
                            let current_key = (
                                provisional_pool_state.get(*current_idx).copied().unwrap_or(false),
                                std::cmp::Reverse(*current_idx),
                            );
                            new_key < current_key
                        }
                        (Some(_), None) => true,
                    };
                    if retain {
                        if latest_mod_time.is_none_or(|current| mod_time > current) {
                            latest_mod_time = Some(mod_time);
                        }
                        latest_prepared = Some((idx, metadata));
                    }
                    candidates[idx] = Some(LatestObjectInfoCandidate {
                        info: Some(info),
                        idx,
                        err: None,
                    });
                }
                Err(err) => {
                    candidates[idx] = Some(LatestObjectInfoCandidate {
                        info: None,
                        idx,
                        err: Some(err),
                    });
                }
            }
        }

        #[cfg(test)]
        pause_prepared_pool_read_after_fanout(object).await;

        let suspended_pools = match suspended_pools {
            Some(pools) => pools,
            None => {
                let pool_meta = self.pool_meta.read().await;
                (0..self.pools.len())
                    .map(|idx| pool_meta.is_suspended(idx))
                    .collect::<Vec<_>>()
            }
        };

        let candidates = candidates.into_iter().flatten().collect();
        let (winner_info, winner_idx) =
            resolve_latest_object_info_candidates_with_pool_state(candidates, &suspended_pools, bucket, object, opts)?;
        if let Some((prepared_idx, metadata)) = latest_prepared
            && prepared_idx == winner_idx
        {
            return Ok((metadata, winner_idx));
        }

        let pool = self.pools.get(winner_idx).ok_or(Error::ErasureReadQuorum)?;
        #[cfg(test)]
        pause_prepared_pool_read_before_refetch(object).await;
        let metadata = pool
            .prepare_get_object_reader_metadata(bucket, object, opts)
            .await
            .map_err(|err| to_object_err(err, vec![bucket, object]))?;
        validate_prepared_pool_refetch_identity(&winner_info, metadata.object_info())?;
        Ok((metadata, winner_idx))
    }

    pub(super) async fn delete_object_from_all_pools(
        &self,
        bucket: &str,
        object: &str,
        opts: &ObjectOptions,
        exact: &ObjectInfo,
        errs: Vec<PoolErr>,
    ) -> Result<ObjectInfo> {
        let shared_release_fence = self
            .reconcile_decommission_capacity_before_exact_delete(bucket, object, opts, exact)
            .await?;
        // Retain the pool.bin reader across the multi-pool loop only when the
        // caller already owns the outer object write lock (`opts.no_lock`).
        // Otherwise drop it before acquiring per-pool object locks so
        // `object -> pool.bin` lock order is never inverted (e.g.
        // `expected_current_version_id`), and never hold it on single-pool setups.
        let mut shared_release_fence =
            if !self.single_pool() && opts.no_lock && super::object::delete_only_releases_capacity(opts) {
                shared_release_fence
            } else {
                drop(shared_release_fence);
                None
            };

        let mut results = Vec::with_capacity(errs.len());

        for pe in errs {
            let Some(idx) = pe.index else { continue };
            if pe.err.as_ref() == Some(&StorageError::ErasureWriteQuorum) {
                results.push(Err(StorageError::ErasureWriteQuorum));
                continue;
            }
            if shared_release_fence
                .as_ref()
                .is_some_and(crate::core::pools::PoolMetaReleaseFence::is_lock_lost)
            {
                shared_release_fence = None;
            }
            let pool = self.pools[idx].clone();
            let mut pool_opts = opts.clone();
            let secondary = pe.secondary_delete_etag.is_some();
            if let Some(tag) = pe.secondary_delete_etag {
                pool_opts.http_preconditions = Some(crate::storage_api_contracts::object::HTTPPreconditions {
                    if_match: Some(tag),
                    ..Default::default()
                });
            }
            let result = self
                .run_external_decommission_capacity_object_delete_with_release_fence(
                    idx,
                    bucket,
                    (object, object),
                    pool_opts,
                    shared_release_fence.as_ref(),
                    |opts| async move { pool.delete_object(bucket, object, opts).await },
                )
                .await;
            if secondary {
                result?;
            } else {
                results.push(result);
            }
        }
        drop(shared_release_fence);

        resolve_rebalance_delete_from_all_pools_results(results, bucket, object)
    }

    /// Peer reload entry: refreshes in-memory pool metadata from the shared
    /// persisted snapshot. Returns whether newer state was actually merged so
    /// callers only trigger missing-worker recovery after a real state change;
    /// delayed snapshots are merged monotonically and never blind-assigned.
    pub fn reload_pool_meta(&self) -> futures::future::BoxFuture<'_, Result<bool>> {
        Box::pin(async move {
            // Serialize the durable reload with local movement transitions. Loading
            // before acquiring this gate would allow a stale disk snapshot to
            // overwrite a newer local transition after the writer commits.
            let movement_gate = self.ctx.data_movement_operation_gate();
            let _movement_guard = movement_gate.write().await;
            let reloaded = resolve_store_rebalance_pool_meta_reload_result(
                self.load_runtime_pool_meta("store rebalance pool meta reload failed").await,
                "reload_pool_meta",
            )?;

            // Lock order: release the decommission_cancelers guard before taking
            // the pool_meta write guard; neither is held without the movement gate.
            let active_workers = {
                let cancelers = self.decommission_cancelers.read().await;
                cancelers
                    .iter()
                    .map(|canceler| canceler.as_ref().is_some_and(DecommissionCanceler::is_active))
                    .collect::<Vec<_>>()
            };

            let incoming_has_pools = !reloaded.pools.is_empty();
            let mut pool_meta = self.pool_meta.write().await;
            let movement_before = pool_meta.clone();
            let merged_newer = merge_pool_status_refresh(&mut pool_meta, reloaded, &active_workers);
            if crate::core::pools::pool_meta_movement_snapshot_changed(&movement_before, &pool_meta) {
                self.ctx.advance_data_movement_operation_epoch();
            }

            if !merged_newer && !incoming_has_pools {
                warn!(
                    event = EVENT_POOL_META_RELOAD,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_POOLS,
                    result = "ignored",
                    reason = "missing_metadata",
                    "Peer pool meta reload ignored because persisted metadata is missing"
                );
            } else if !merged_newer {
                debug!(
                    event = EVENT_POOL_META_RELOAD,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_POOLS,
                    result = "ignored",
                    reason = "stale_snapshot",
                    "Peer pool meta reload ignored as a stale snapshot"
                );
            }

            Ok(merged_newer)
        })
    }

    /// Disk information deduplication function
    ///
    /// Use multiple field combinations to ensure uniqueness:
    /// - endpoint (node address)
    /// - drive_path (mount path)
    /// - pool_index (pool index)
    /// - set_index (Collection Index)
    /// - disk_index (disk index)
    pub(crate) fn deduplicate_disks(disks: Vec<rustfs_madmin::Disk>) -> Vec<rustfs_madmin::Disk> {
        use std::collections::HashMap;
        use std::collections::hash_map::Entry;

        let mut unique_disks: HashMap<String, rustfs_madmin::Disk> = HashMap::new();
        let mut duplicate_count = 0;

        for disk in disks {
            let key = format!(
                "{}|{}|p{}s{}d{}",
                disk.endpoint, disk.drive_path, disk.pool_index, disk.set_index, disk.disk_index
            );

            match unique_disks.entry(key) {
                Entry::Vacant(entry) => {
                    entry.insert(disk);
                }
                Entry::Occupied(_) => {
                    duplicate_count += 1;
                }
            }
        }

        if duplicate_count > 0 {
            debug!("Deduplicated {} duplicate disk entries", duplicate_count);
        }

        unique_disks.into_values().collect()
    }

    #[instrument(level = "trace", skip(self))]
    pub(super) async fn handle_new_ns_lock(&self, bucket: &str, object: &str) -> Result<NamespaceLockWrapper> {
        self.pools[0].new_ns_lock(bucket, object).await
    }

    pub(super) fn handle_backend_info(&self) -> futures::future::BoxFuture<'_, rustfs_madmin::BackendInfo> {
        let span = tracing::info_span!("handle_backend_info");
        Box::pin(
            async move {
                let drives_per_set = StorageAdminApi::set_drive_counts(self);
                let default_standard_parities = self.pools.iter().map(|pool| pool.default_parity_count).collect::<Vec<_>>();
                let storage_class = runtime_sources::storage_class_config_snapshot();
                let total_sets = self.pools.iter().map(|pool| pool.set_count).collect::<Vec<_>>();

                build_backend_info(&storage_class, &drives_per_set, &default_standard_parities, &total_sets)
            }
            .instrument(span),
        )
    }

    pub(super) fn handle_storage_info(&self) -> futures::future::BoxFuture<'_, rustfs_madmin::StorageInfo> {
        let span = tracing::info_span!("handle_storage_info");
        Box::pin(
            async move {
                let Some(notification_sy) = runtime_sources::notification_sys() else {
                    return rustfs_madmin::StorageInfo::default();
                };

                let mut info = notification_sy.storage_info(self).await;

                // 🔧 Defensive deduplication: This protection mechanism is retained even if the upstream is fixed
                let original_count = info.disks.len();
                info.disks = Self::deduplicate_disks(info.disks);
                let final_count = info.disks.len();

                if original_count != final_count {
                    warn!(
                        "Storage info deduplication: removed {} duplicate disk entries ({} -> {})",
                        original_count - final_count,
                        original_count,
                        final_count
                    );
                }

                let (online_disks, offline_disks, _unknown_disks) =
                    crate::diagnostics::admin_server_info::get_online_offline_disks_stats(&info.disks);
                info.backend.online_disks = online_disks;
                info.backend.offline_disks = offline_disks;

                info
            }
            .instrument(span),
        )
    }

    pub(super) fn handle_local_storage_info(
        &self,
        include_metrics: bool,
    ) -> futures::future::BoxFuture<'_, rustfs_madmin::StorageInfo> {
        let span = tracing::info_span!("handle_local_storage_info", include_metrics);
        Box::pin(
            async move {
                let mut futures = Vec::with_capacity(self.pools.len());

                for pool in self.pools.iter() {
                    futures.push(pool.local_storage_info_snapshot(include_metrics))
                }

                let results = join_all(futures).await;

                let mut disks = Vec::new();

                for res in results.into_iter() {
                    disks.extend(res.disks);
                }

                // 🔧 Defensive deduplication: when aggregating disks from all pools, drop duplicate
                //  entries that may be reported multiple times by backends; this extra layer is kept
                //  even if the upstream reporting is later fixed.
                let original_count = disks.len();
                disks = Self::deduplicate_disks(disks);

                if original_count != disks.len() {
                    warn!("Local storage info deduplication: {} -> {}", original_count, disks.len());
                }

                let backend = StorageAdminApi::backend_info(self).await;
                rustfs_madmin::StorageInfo {
                    backend,
                    disks,
                    ..Default::default()
                }
            }
            .instrument(span),
        )
    }

    pub(super) fn handle_get_disks(
        &self,
        pool_idx: usize,
        set_idx: usize,
    ) -> futures::future::BoxFuture<'_, Result<Vec<Option<DiskStore>>>> {
        let span = tracing::info_span!("handle_get_disks", pool_idx, set_idx);
        Box::pin(
            async move {
                if pool_idx < self.pools.len() && set_idx < self.pools[pool_idx].disk_set.len() {
                    Ok(self.pools[pool_idx].disk_set[set_idx].disk_inventory().await)
                } else {
                    Err(rebalance_disk_set_lookup_error(pool_idx, set_idx, self.pools.len()))
                }
            }
            .instrument(span),
        )
    }

    #[instrument(skip(self))]
    pub(super) fn handle_set_drive_counts(&self) -> Vec<usize> {
        let mut counts = vec![0; self.pools.len()];

        for (i, pool) in self.pools.iter().enumerate() {
            counts[i] = pool.set_drive_count();
        }
        counts
    }

    pub(super) fn handle_get_pool_and_set<'a>(
        &'a self,
        id: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<PoolAndSetLocation>> {
        let span = tracing::info_span!("handle_get_pool_and_set", id);
        Box::pin(
            async move {
                for (pool_idx, pool) in self.pools.iter().enumerate() {
                    for (set_idx, set) in pool.format.erasure.sets.iter().enumerate() {
                        for (disk_idx, disk_id) in set.iter().enumerate() {
                            if disk_id.to_string() == id {
                                return Ok((Some(pool_idx), Some(set_idx), Some(disk_idx)));
                            }
                        }
                    }
                }

                Err(Error::DiskNotFound)
            }
            .instrument(span),
        )
    }
}

#[cfg(test)]
static LIFECYCLE_DELETE_ALL_TEST_FAILURE: std::sync::Mutex<Option<(crate::object_api::LifecycleDeleteAllPhase, usize)>> =
    std::sync::Mutex::new(None);

#[cfg(test)]
fn lifecycle_delete_all_test_failure(phase: crate::object_api::LifecycleDeleteAllPhase, pool_index: usize) -> Result<()> {
    if LIFECYCLE_DELETE_ALL_TEST_FAILURE
        .lock()
        .expect("lifecycle delete-all failure hook should not poison")
        .is_some_and(|failure| failure == (phase, pool_index))
    {
        return Err(StorageError::PreconditionFailed);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::replication::{ReplicationStatusType, VersionPurgeStatusType};
    use crate::config::com::{read_config_no_lock_preserve_empty_with_metadata, save_config};
    use crate::config::storageclass::{CLASS_RRS, CLASS_STANDARD, lookup_config_for_pools_without_env};
    use crate::core::pools::{
        POOL_META_IDENTITY_NAME, POOL_META_NAME, POOL_META_VERSION, PoolDecommissionInfo, PoolStatus,
        initialized_pool_meta_identity_for_test, pool_meta_v3_commit_state_for_test,
    };
    use crate::core::sets::Sets;
    use crate::disk::error::DiskError;
    use crate::layout::endpoint::Endpoint;
    use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
    use crate::object_api::ObjectLockConfigSnapshot;
    use crate::set_disk::get_lock_acquire_timeout;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;
    use crate::storage_api_contracts::object::ObjectIO as _;
    use arc_swap::ArcSwap;
    use rustfs_config::server_config::KVS;
    use rustfs_filemeta::FileInfo;
    use std::sync::Arc;
    use time::{Duration as TimeDuration, OffsetDateTime};
    use tokio_util::sync::CancellationToken;

    async fn setup_multi_pool_test_store(
        name: &str,
        drives_per_pool: &[usize],
    ) -> (tempfile::TempDir, Arc<ECStore>, CancellationToken) {
        let temp_dir = tempfile::tempdir().expect("multi-pool test directory should be created");
        let mut pools = Vec::with_capacity(drives_per_pool.len());
        for (pool_index, drives_per_set) in drives_per_pool.iter().copied().enumerate() {
            let mut endpoints = Vec::with_capacity(drives_per_set);
            for disk_index in 0..drives_per_set {
                let disk_path = temp_dir.path().join(format!("pool{pool_index}-disk{disk_index}"));
                tokio::fs::create_dir_all(&disk_path)
                    .await
                    .expect("multi-pool test disk should be created");
                let mut endpoint =
                    Endpoint::try_from(disk_path.to_str().expect("disk path should be utf8")).expect("endpoint should parse");
                endpoint.set_pool_index(pool_index);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(disk_index);
                endpoints.push(endpoint);
            }
            pools.push(PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set,
                endpoints: Endpoints::from(endpoints),
                cmd_line: format!("{name}-pool-{pool_index}"),
                platform: "test".to_string(),
            });
        }

        let endpoint_pools = EndpointServerPools(pools);
        let instance_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        crate::store::init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
            .await
            .expect("multi-pool local disks should initialize");
        let shutdown = CancellationToken::new();
        let store = ECStore::new_with_instance_ctx(
            "127.0.0.1:0".parse().expect("test address should parse"),
            endpoint_pools,
            shutdown.clone(),
            instance_ctx,
        )
        .await
        .expect("multi-pool store should initialize");
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        (temp_dir, store, shutdown)
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn directory_checkpoint_locked_multipool_read_preserves_parents_and_errors() {
        let (_dir, store, shutdown) = setup_multi_pool_test_store("express-locked-head", &[4, 4]).await;
        let bucket = RUSTFS_META_BUCKET;
        let key = "s3express/state.json";
        let target = store.pools[1].get_disks_by_key(key);
        let initial = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        let seed = target
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![0x42; 48 * 1024]), &initial)
            .await
            .expect("seed target");
        let opts = ObjectOptions {
            http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                if_match: Some(seed.etag.clone().expect("committed ETag")),
                ..Default::default()
            }),
            ..initial
        };
        let guards = store
            .acquire_physical_object_write_locks("put_object_commit", bucket, key, Vec::new())
            .await
            .expect("all commit locks");
        assert!(!guards.is_empty() && guards.iter().all(|guard| !guard.is_lock_lost()));
        let base = FileInfo::new_for_object(bucket, key, 2, 2);
        let slots = || {
            (1..=4)
                .map(|index| {
                    let mut write = base.clone();
                    write.erasure.index = index;
                    write
                })
                .collect::<Vec<_>>()
        };
        let mut disks = target.disk_inventory().await;
        disks.rotate_right(base.erasure.distribution[0] - 1);
        let mut heads = Vec::new();
        for disk in &disks {
            heads.push(
                disk.as_ref()
                    .expect("online")
                    .read_version(bucket, bucket, key, "", &crate::disk::ReadOptions::default())
                    .await
                    .expect("physical head"),
            );
        }
        let mut expected = slots();
        crate::disk::local::express_checkpoint::bind(&mut expected, &heads, &vec![None; disks.len()]).expect("original CAS");
        let baseline = store
            .multipool_put_predecessors(bucket, key, &opts)
            .await
            .expect("original predecessor");
        let mut writes = slots();
        let observed = store
            .try_directory_checkpoint_predecessors(&target, bucket, key, &opts, &disks, &mut writes)
            .await
            .expect("checkpoint predecessor")
            .expect("complete healthy proof");
        assert_eq!(
            observed.current().expect("current").etag,
            baseline.current().expect("original current").etag
        );
        assert_eq!(
            observed.replaced().expect("replaced").etag,
            baseline.replaced().expect("original replaced").etag
        );
        for (write, old) in writes.iter().zip(&expected) {
            assert_eq!(write.metadata, old.metadata);
        }

        let mut stale = opts.clone();
        stale.http_preconditions.as_mut().expect("condition").if_match = Some("stale".into());
        assert!(matches!(
            store
                .try_directory_checkpoint_predecessors(&target, bucket, key, &stale, &disks, &mut slots())
                .await,
            Err(Error::PreconditionFailed)
        ));
        for bad in [0, 1] {
            let mut changed = disks.clone();
            if bad == 0 {
                changed[0] = None;
            } else {
                changed.swap(0, 1);
            }
            let mut untouched = slots();
            assert!(
                store
                    .try_directory_checkpoint_predecessors(&target, bucket, key, &opts, &changed, &mut untouched)
                    .await
                    .expect("return to ordinary checks")
                    .is_none()
            );
            assert!(untouched.iter().all(|write| write.metadata.is_empty()));
        }
        let other = store.pools[0].get_disks_by_key(key);
        let saved = std::mem::replace(&mut *other.disks.write().await, vec![None; 4]);
        let baseline = store
            .multipool_put_predecessors(bucket, key, &opts)
            .await
            .err()
            .expect("unavailable peer pool");
        let error = store
            .try_directory_checkpoint_predecessors(&target, bucket, key, &opts, &disks, &mut slots())
            .await
            .err()
            .expect("unavailable peer pool must block publication");
        assert_eq!(error, baseline);
        *other.disks.write().await = saved;
        drop(guards);

        // The target still has the expected ETag. A newer head elsewhere
        // must veto the write even when every physical parent matches.
        let newer = ObjectOptions {
            mod_time: Some(seed.mod_time.expect("seed time") + TimeDuration::seconds(10)),
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        other
            .put_object(bucket, key, &mut PutObjReader::from_vec(b"new peer generation".to_vec()), &newer)
            .await
            .expect("second copy");
        let guards = store
            .acquire_physical_object_write_locks("put_object_commit", bucket, key, Vec::new())
            .await
            .expect("reacquire all commit locks");
        let expected = store
            .multipool_put_predecessors(bucket, key, &opts)
            .await
            .err()
            .expect("newer peer");
        assert_eq!(expected, Error::PreconditionFailed);
        let error = store
            .try_directory_checkpoint_predecessors(&target, bucket, key, &opts, &disks, &mut slots())
            .await
            .err()
            .expect("cannot condition on the target alone");
        assert_eq!(error, expected);
        drop(guards);
        shutdown.cancel();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn directory_checkpoint_rechecks_parent_after_preflight_while_body_is_staged() {
        use tokio::io::AsyncWriteExt as _;

        let (_dir, store, shutdown) = setup_multi_pool_test_store("express-preflight-race", &[4, 4]).await;
        let key = "s3express/state.json";
        let seed = store.pools[1]
            .put_object(
                RUSTFS_META_BUCKET,
                key,
                &mut PutObjReader::from_vec(b"seed".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed");
        let opts = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                if_match: Some(seed.etag.expect("seed ETag")),
                ..Default::default()
            }),
            ..Default::default()
        };
        let payload = b"staged-but-late";
        let (mut tx, rx) = tokio::io::duplex(1);
        let mut body = PutObjReader::new(
            rustfs_rio::HashReader::from_stream(rx, payload.len() as i64, payload.len() as i64, None, None, false)
                .expect("streaming checkpoint"),
        );
        let other = Arc::clone(&store);
        let late_opts = opts.clone();
        let late = tokio::spawn(async move { other.put_object(RUSTFS_META_BUCKET, key, &mut body, &late_opts).await });
        // Eight bytes cannot fit the one-byte pipe until the first writer
        // has passed preflight. Its parent is now valid but not pinned.
        tokio::time::timeout(std::time::Duration::from_secs(15), async {
            tx.write_all(&payload[..8]).await.expect("begin streaming");
            let winner = store
                .put_object(RUSTFS_META_BUCKET, key, &mut PutObjReader::from_vec(b"winner".to_vec()), &opts)
                .await
                .expect("competing checkpoint");
            tx.write_all(&payload[8..]).await.expect("finish streaming");
            drop(tx);
            assert_eq!(
                late.await.expect("late writer").expect_err("superseded parent"),
                Error::PreconditionFailed
            );
            let (current, pool) = store
                .get_latest_object_info_for_conditional_write(RUSTFS_META_BUCKET, key, &ObjectOptions::default())
                .await
                .expect("winner");
            assert_eq!(pool, 1);
            assert_eq!(current.etag, winner.etag);
        })
        .await
        .expect("a stalled body must not block the competing commit");
        shutdown.cancel();
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn directory_checkpoint_preflight_preserves_multipool_placement_and_locked_cas() {
        let (_dir, store, shutdown) = setup_multi_pool_test_store("express-preflight", &[4, 4]).await;
        let key = "s3express/state.json";
        let missing = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                if_match: Some("missing".into()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let expected = store
            .read_current_for_put(RUSTFS_META_BUCKET, key, &missing)
            .await
            .expect_err("missing parent");
        assert!(is_err_object_not_found(&expected));
        assert_eq!(
            store
                .directory_checkpoint_preflight(RUSTFS_META_BUCKET, key, &missing)
                .await
                .expect_err("must not create on If-Match"),
            expected
        );
        let seed = store.pools[1]
            .put_object(
                RUSTFS_META_BUCKET,
                key,
                &mut PutObjReader::from_vec(b"seed".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed the second pool");
        let opts = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                if_match: Some(seed.etag.expect("seed ETag")),
                ..Default::default()
            }),
            ..Default::default()
        };
        let target = store
            .directory_checkpoint_preflight(RUSTFS_META_BUCKET, key, &opts)
            .await
            .expect("unique copy");
        assert_eq!(target, Some(1));
        assert_eq!(
            target,
            Some(
                store
                    .get_pool_idx(RUSTFS_META_BUCKET, key, 1)
                    .await
                    .expect("existing placement")
            )
        );
        let updated = store
            .put_object(RUSTFS_META_BUCKET, key, &mut PutObjReader::from_vec(b"next".to_vec()), &opts)
            .await
            .expect("conditional checkpoint");
        let stale = store
            .put_object(RUSTFS_META_BUCKET, key, &mut PutObjReader::from_vec(b"late".to_vec()), &opts)
            .await
            .expect_err("stale checkpoint must not overwrite the committed revision");
        assert_eq!(stale, Error::PreconditionFailed);
        assert_eq!(
            store.pools[1]
                .get_object_info(RUSTFS_META_BUCKET, key, &ObjectOptions::default())
                .await
                .expect("updated on original pool")
                .etag,
            updated.etag
        );
        store.pools[0]
            .put_object(
                RUSTFS_META_BUCKET,
                key,
                &mut PutObjReader::from_vec(b"other".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("create a second copy");
        let latest = store
            .get_latest_object_info_for_conditional_write(RUSTFS_META_BUCKET, key, &ObjectOptions::default())
            .await
            .expect("latest of both copies")
            .0;
        let mut dual = opts;
        dual.http_preconditions.as_mut().expect("condition").if_match = latest.etag;
        assert_eq!(
            store
                .directory_checkpoint_preflight(RUSTFS_META_BUCKET, key, &dual)
                .await
                .expect("multiple copies"),
            None
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn directory_segment_delete_needs_every_original_disk_and_preserves_other_pools() {
        use crate::storage_api_contracts::namespace::NamespaceLocking as _;

        let (temp, store, shutdown) = setup_multi_pool_test_store("directory-segment-delete", &[4, 4]).await;
        let pool = &store.pools[0];
        let operation = pool
            .new_ns_lock(RUSTFS_META_BUCKET, "s3express/test-transaction")
            .await
            .expect("operation lock")
            .get_write_lock(Duration::from_secs(5))
            .await
            .expect("operation fence");
        let mut exclusive = pool
            .new_ns_lock(RUSTFS_META_BUCKET, "s3express/test-readers")
            .await
            .expect("reader lock")
            .get_write_lock(Duration::from_secs(5))
            .await
            .expect("reader fence");
        let key = format!(
            "__rustfs_dir_internal__/{}/{}/seg-00000/{}",
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4()
        );
        for pool in 0..2 {
            let mut reader = PutObjReader::from_vec(vec![7; 128 * 1024]);
            store
                .put_directory_segment(pool, &key, &mut reader, &exclusive)
                .await
                .expect("seed immutable segment");
        }
        let exists = |pool: usize, index: usize| {
            temp.path()
                .join(format!("pool{pool}-disk{index}"))
                .join(RUSTFS_META_BUCKET)
                .join(&key)
                .exists()
        };
        let set = pool.get_disks_by_key(&key);
        pool.stop_endpoint_monitor_for_test().await;
        let disk = set.disks.write().await[0].take().expect("test disk");
        assert!(store.delete_directory_segment(0, &key, &operation, &exclusive).await.is_err());
        assert!((0..4).all(|i| exists(0, i)));
        set.disks.write().await[0] = Some(disk.clone());
        let wrong = crate::disk::local::express::request_path(Uuid::new_v4(), &key);
        let opts = crate::disk::DeleteOptions {
            immediate: true,
            ..Default::default()
        };
        assert!(disk.delete(RUSTFS_META_BUCKET, &wrong, opts).await.is_err());
        assert!(exists(0, 0));
        store
            .delete_directory_segment(0, &key, &operation, &exclusive)
            .await
            .expect("confirm every member");
        store
            .delete_directory_segment(0, &key, &operation, &exclusive)
            .await
            .expect("replay after lost acknowledgement");
        assert!((0..4).all(|i| !exists(0, i) && exists(1, i)));
        exclusive.release();
        assert!(store.delete_directory_segment(1, &key, &operation, &exclusive).await.is_err());
        assert!((0..4).all(|i| exists(1, i)));
        shutdown.cancel();
    }

    async fn seed_system_delete_pair(store: &ECStore, key: &str, tied: bool) -> [String; 2] {
        use crate::config::com::save_config_with_opts_and_metadata;

        let mut meta = PoolMeta::new(&store.pools, &PoolMeta::default()).expect("initial multi-pool metadata");
        meta.pools[0].decommission = Some(PoolDecommissionInfo {
            start_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        });
        persist_reload_snapshot(store, &meta).await;
        *store.pool_meta.write().await = meta;
        assert!(store.is_suspended(0).await);
        let mut tags = [String::new(), String::new()];
        for (index, tag) in tags.iter_mut().enumerate() {
            let seconds = if index == 0 || tied { 1 } else { 2 };
            let info = save_config_with_opts_and_metadata(
                store.pools[index].clone(),
                key,
                format!("revision-{index}").into_bytes(),
                &ObjectOptions {
                    mod_time: Some(OffsetDateTime::UNIX_EPOCH + TimeDuration::seconds(seconds)),
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed a system record on each physical pool");
            *tag = info.etag.expect("system record has an ETag");
        }
        assert_ne!(tags[0], tags[1]);
        tags
    }

    fn system_delete_if_match(tag: &str) -> ObjectOptions {
        ObjectOptions {
            http_preconditions: Some(crate::storage_api_contracts::object::HTTPPreconditions {
                if_match: Some(tag.to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn issue_11024_system_delete_if_match_removes_superseded_copy_on_suspended_pool() {
        let (_dir, store, shutdown) = setup_multi_pool_test_store("catalog-delete", &[4, 4]).await;
        let key = "s3tables/catalog/object";
        let [_, current] = seed_system_delete_pair(&store, key, false).await;
        store
            .delete_object(RUSTFS_META_BUCKET, key, system_delete_if_match(&current))
            .await
            .expect("the current tag authorizes deletion of the logical record");
        for pool in &store.pools {
            let error = pool
                .get_object_info(RUSTFS_META_BUCKET, key, &ObjectOptions::default())
                .await
                .expect_err("neither pool can retain a readable record");
            assert!(is_err_object_not_found(&error), "{error:?}");
        }
        shutdown.cancel();
    }

    #[tokio::test]
    async fn issue_11024_system_delete_if_match_rejects_stale_or_ambiguous_authority_before_mutation() {
        for (key, tied, requested) in [
            ("s3vectors/catalog/object", false, 0),
            ("s3tables/catalog/object", true, 1),
            ("buckets/catalog-test/.bucket-incarnation", false, 1),
        ] {
            let (_dir, store, shutdown) = setup_multi_pool_test_store("catalog-conflict", &[4, 4]).await;
            let tags = seed_system_delete_pair(&store, key, tied).await;
            let err = store
                .delete_object(RUSTFS_META_BUCKET, key, system_delete_if_match(&tags[requested]))
                .await
                .expect_err("an invalid condition must fail");
            assert_eq!(
                err,
                if tied {
                    Error::ErasureWriteQuorum
                } else {
                    Error::PreconditionFailed
                }
            );
            for (pool, expected) in store.pools.iter().zip(tags) {
                let saved = pool
                    .get_object_info(RUSTFS_META_BUCKET, key, &ObjectOptions::default())
                    .await
                    .expect("both copies must survive a failed preflight");
                assert_eq!(saved.etag, Some(expected));
            }
            shutdown.cancel();
        }
    }

    #[tokio::test]
    async fn issue_11024_system_delete_if_match_stops_before_winner_on_changed_secondary() {
        let (_dir, store, shutdown) = setup_multi_pool_test_store("catalog-dispatch", &[4, 4]).await;
        let key = "buckets/catalog-test/record";
        let bucket = RUSTFS_META_BUCKET;
        let [_, current] = seed_system_delete_pair(&store, key, false).await;
        let (winner, targets) = {
            let guard = store
                .acquire_object_write_lock("delete_object", bucket, key)
                .await
                .expect("lock preflight");
            let mut opts = system_delete_if_match(&current);
            opts.no_lock = true;
            guard.add_namespace_lock_fence(&mut opts);
            store
                .get_pool_info_for_exact_delete(bucket, key, &opts, &[])
                .await
                .expect("plan delete")
        };
        // Force a new generation into the gap between discovery and dispatch.
        let changed = crate::config::com::save_config_with_opts_and_metadata(
            store.pools[0].clone(),
            key,
            b"replacement".to_vec(),
            &ObjectOptions::default(),
        )
        .await
        .expect("replace the observed secondary copy");
        let guard = store
            .acquire_object_write_lock("delete_object", bucket, key)
            .await
            .expect("lock dispatch");
        let mut opts = system_delete_if_match(&current);
        opts.no_lock = true;
        guard.add_namespace_lock_fence(&mut opts);
        let err = store
            .delete_object_from_all_pools(bucket, key, &opts, &winner.object_info, targets)
            .await
            .expect_err("the secondary condition must fail");
        assert_eq!(err, Error::PreconditionFailed);
        drop(opts);
        drop(guard);
        for (pool, expected) in store.pools.iter().zip([changed.etag, Some(current)]) {
            let saved = pool
                .get_object_info(bucket, key, &ObjectOptions::default())
                .await
                .expect("the changed secondary and original winner must both survive");
            assert_eq!(saved.etag, expected);
        }
        shutdown.cancel();
    }

    async fn run_scanner_observed_cleanup(
        if_match_override: Option<&str>,
        second_payload: Option<&[u8]>,
        lose_second_quorum: bool,
    ) -> (
        Result<crate::object_api::ObjectInfo>,
        crate::object_api::ScannerPublicationCommitState,
        Vec<bool>,
    ) {
        use crate::config::com::save_config_with_opts_and_metadata;
        use crate::storage_api_contracts::object::HTTPPreconditions;
        use std::time::Duration;

        let (_directories, store, shutdown) = setup_multi_pool_test_store("scanner-observed-cleanup", &[4, 4]).await;
        let object = "buckets/.usage.observed.json";
        let mut tags = Vec::new();
        let old_payload = b"old observed snapshot";
        for (pool, payload) in store.pools.iter().zip([Some(old_payload.as_slice()), second_payload]) {
            let Some(payload) = payload else { continue };
            let info = save_config_with_opts_and_metadata(pool.clone(), object, payload.to_vec(), &ObjectOptions::default())
                .await
                .expect("seed an observed snapshot on each pool");
            tags.push(info.etag.expect("seed has CAS tag"));
        }
        if let Some(second_payload) = second_payload {
            assert_eq!(tags[0] == tags[1], old_payload == second_payload);
        }
        let epoch = store.scanner_data_usage_publication_epoch().await.expect("publication epoch");
        let scope = store
            .scanner_data_usage_publication_commit_scope(epoch, tokio::time::Instant::now() + Duration::from_secs(30), Vec::new())
            .await
            .expect("admit observed cleanup");
        let disconnected = if lose_second_quorum {
            let pool = &store.pools[1];
            tokio::time::timeout(Duration::from_secs(10), pool.stop_endpoint_monitor_for_test())
                .await
                .expect("fixture must own the disk slots");
            let set = pool.get_disks_by_key(object);
            let original = {
                let mut disks = set.disks.write().await;
                let offline = vec![None; disks.len()];
                std::mem::replace(&mut *disks, offline)
            };
            Some((set, original))
        } else {
            None
        };
        let result = store
            .delete_object(
                crate::disk::RUSTFS_META_BUCKET,
                object,
                ObjectOptions {
                    delete_prefix: true,
                    delete_prefix_object: true,
                    http_preconditions: Some(HTTPPreconditions {
                        if_match: Some(if_match_override.map_or_else(|| tags.remove(0), str::to_owned)),
                        ..Default::default()
                    }),
                    scanner_publication_commit_scope: Some(scope.clone()),
                    ..Default::default()
                },
            )
            .await;
        if let Some((set, disks)) = disconnected {
            *set.disks.write().await = disks;
            assert!(!scope.release_movement_permit().await, "partial cleanup cannot release its permit");
        }
        let mut still_present = Vec::new();
        for pool in &store.pools {
            still_present.push(
                read_config_no_lock_preserve_empty_with_metadata(pool.clone(), object)
                    .await
                    .is_ok(),
            );
        }
        shutdown.cancel();
        (result, scope.state(), still_present)
    }

    #[tokio::test]
    async fn scanner_observed_cleanup_must_keep_scope_live_across_both_pools() {
        let (result, state, still_present) = run_scanner_observed_cleanup(None, Some(b"old observed snapshot"), false).await;
        assert!(result.is_ok(), "result {result:?}, scope {state:?}, pool copies {still_present:?}");
        assert_eq!(state, crate::object_api::ScannerPublicationCommitState::Committed);
        assert_eq!(still_present, vec![false, false]);
    }

    #[tokio::test]
    async fn scanner_observed_cleanup_must_preserve_both_pools_if_cas_changed() {
        let (result, state, still_present) =
            run_scanner_observed_cleanup(Some("stale-cas-token"), Some(b"old observed snapshot"), false).await;
        assert!(
            matches!(result, Err(StorageError::PreconditionFailed))
                && state == crate::object_api::ScannerPublicationCommitState::AbortedBeforeCommit
                && still_present == [true, true],
            "result {result:?}, scope {state:?}, pool copies {still_present:?}"
        );
    }

    #[tokio::test]
    async fn scanner_observed_cleanup_must_preserve_a_nonmatching_pool_copy() {
        let (result, state, still_present) = run_scanner_observed_cleanup(None, Some(b"newer observed snapshot"), false).await;
        assert!(result.is_ok(), "result {result:?}, scope {state:?}, pool copies {still_present:?}");
        assert_eq!(state, crate::object_api::ScannerPublicationCommitState::Committed);
        assert_eq!(still_present, vec![false, true]);
    }

    #[tokio::test]
    async fn scanner_observed_cleanup_must_succeed_when_another_pool_has_no_copy() {
        let (result, state, still_present) = run_scanner_observed_cleanup(None, None, false).await;
        assert!(result.is_ok(), "result {result:?}, scope {state:?}, pool copies {still_present:?}");
        assert_eq!(state, crate::object_api::ScannerPublicationCommitState::Committed);
        assert_eq!(still_present, vec![false, false]);
    }

    #[tokio::test]
    async fn scanner_observed_cleanup_must_retain_ownership_after_partial_failure() {
        let (result, state, still_present) = run_scanner_observed_cleanup(None, Some(b"old observed snapshot"), true).await;
        assert!(result.is_err(), "partial cleanup must fail");
        assert_eq!(state, crate::object_api::ScannerPublicationCommitState::Indeterminate);
        assert_eq!(still_present, vec![false, true]);
    }

    struct LifecycleDeleteAllFailureGuard;

    impl Drop for LifecycleDeleteAllFailureGuard {
        fn drop(&mut self) {
            *LIFECYCLE_DELETE_ALL_TEST_FAILURE
                .lock()
                .expect("lifecycle delete-all failure hook should not poison") = None;
        }
    }

    async fn seed_multi_pool_delete_all(store: &Arc<ECStore>, bucket: &str, object: &str) -> ObjectOptions {
        let trigger_id = Uuid::new_v4();
        for (pool_index, pool) in store.pools.iter().enumerate() {
            let mut history_reader = PutObjReader::from_vec(format!("{object}-history-{pool_index}").into_bytes());
            pool.put_object(
                bucket,
                object,
                &mut history_reader,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(Uuid::new_v4().to_string()),
                    mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
                    ..Default::default()
                },
            )
            .await
            .expect("history should be stored");
            let mut trigger_reader = PutObjReader::from_vec(format!("{object}-trigger-{pool_index}").into_bytes());
            pool.put_object(
                bucket,
                object,
                &mut trigger_reader,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(trigger_id.to_string()),
                    mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(2)),
                    ..Default::default()
                },
            )
            .await
            .expect("shared trigger should be stored");
        }
        let mut opts = ObjectOptions {
            delete_prefix: true,
            delete_prefix_object: true,
            versioned: true,
            lifecycle_delete_all: Some(crate::object_api::LifecycleDeleteAllRequest {
                version_id: Some(trigger_id),
                delete_marker: false,
                action: rustfs_scanner_metrics::metrics::IlmAction::DeleteAllVersionsAction,
                rule_id: "rule".to_string(),
                phase: crate::object_api::LifecycleDeleteAllPhase::Preflight,
            }),
            object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(
                crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
            ))),
            delete_replication_config_snapshot: Some(Arc::new(
                crate::bucket::replication::DeleteReplicationConfigSnapshot::default(),
            )),
            ..Default::default()
        };
        opts.ensure_lifecycle_delete_all_journal();
        opts
    }

    async fn ordinary_version_count(store: &ECStore, pool_index: usize, bucket: &str, object: &str) -> usize {
        store.pools[pool_index].disk_set[0]
            .load_file_info_versions_exact(bucket, object)
            .await
            .expect("pool metadata should load")
            .map(|versions| {
                versions
                    .versions
                    .iter()
                    .filter(|version| !version.tier_free_version())
                    .count()
            })
            .unwrap_or_default()
    }

    #[tokio::test]
    async fn delete_prefix_attempts_later_pools_after_an_earlier_pool_error() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("delete-prefix", &[4, 4]).await;
        let bucket = format!("delete-prefix-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in both pools");

        let first_pool_disks = store.pools[0].disk_set[0].disks.read().await.clone();
        for disk in first_pool_disks.iter().flatten() {
            disk.write_all(&bucket, "blocked", bytes::Bytes::from_static(b"not-a-directory"))
                .await
                .expect("first pool should contain a blocking parent file");
        }
        let later_pool_disks = store.pools[1].disk_set[0].disks.read().await.clone();
        let later_data_disk = later_pool_disks[0].clone().expect("later pool should have its first disk");
        later_data_disk
            .write_all(&bucket, "blocked/prefix/object", bytes::Bytes::from_static(b"data"))
            .await
            .expect("later pool should contain the prefix on its available disk");
        *store.pools[1].disk_set[0].disks.write().await = vec![Some(later_data_disk.clone()), None, None, None];

        let err = store
            .delete_prefix(&bucket, "blocked/prefix", &ObjectOptions::default())
            .await
            .expect_err("the first pool's hard error must be returned");

        assert!(
            matches!(err, StorageError::PrefixAccessDenied(ref error_bucket, ref error_prefix)
                if error_bucket == &bucket && error_prefix == "blocked/prefix"),
            "unexpected multi-pool delete error: {err:?}"
        );
        assert!(matches!(
            later_data_disk.read_all(&bucket, "blocked/prefix/object").await,
            Err(DiskError::FileNotFound)
        ));

        *store.pools[1].disk_set[0].disks.write().await = later_pool_disks.clone();
        for disk in first_pool_disks.iter().flatten() {
            disk.write_all(&bucket, "second-blocked", bytes::Bytes::from_static(b"not-a-directory"))
                .await
                .expect("first pool should contain a second blocking parent file");
        }
        for disk in later_pool_disks.iter().flatten() {
            disk.write_all(&bucket, "second-blocked/prefix/object", bytes::Bytes::from_static(b"data"))
                .await
                .expect("later pool should contain the second prefix");
        }
        let err = store
            .delete_prefix(&bucket, "second-blocked/prefix", &ObjectOptions::default())
            .await
            .expect_err("a successful later pool must not override the first pool's hard error");
        assert!(
            matches!(err, StorageError::PrefixAccessDenied(ref error_bucket, ref error_prefix)
                if error_bucket == &bucket && error_prefix == "second-blocked/prefix"),
            "unexpected hard-error plus success result: {err:?}"
        );
        for disk in later_pool_disks.iter().flatten() {
            assert!(matches!(
                disk.read_all(&bucket, "second-blocked/prefix/object").await,
                Err(DiskError::FileNotFound)
            ));
        }

        for disk in later_pool_disks.iter().flatten() {
            disk.delete_volume(&bucket, true)
                .await
                .expect("the bucket should be absent from the later pool");
        }
        let healthy_object = "healthy/prefix/object";
        for disk in first_pool_disks.iter().flatten() {
            disk.write_all(&bucket, healthy_object, bytes::Bytes::from_static(b"data"))
                .await
                .expect("the first pool should contain the healthy prefix");
        }
        store
            .delete_prefix(&bucket, "healthy/prefix", &ObjectOptions::default())
            .await
            .expect("one successful pool should make a partially missing bucket idempotent");
        for disk in first_pool_disks.iter().flatten() {
            assert!(matches!(disk.read_all(&bucket, healthy_object).await, Err(DiskError::FileNotFound)));
        }

        let missing_bucket = format!("delete-prefix-missing-{}", Uuid::new_v4().simple());
        let err = store
            .delete_prefix(&missing_bucket, "missing/prefix", &ObjectOptions::default())
            .await
            .expect_err("a bucket missing from every pool must remain an error");
        assert_eq!(err, StorageError::BucketNotFound(missing_bucket));

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn lifecycle_delete_all_history_failure_preserves_trigger_and_retry_converges() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("lifecycle-delete-all", &[4, 4]).await;
        let bucket = format!("lifecycle-delete-all-{}", Uuid::new_v4().simple());
        let object = "object";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in both pools");

        assert!(store.pools.len() >= 2);
        for (pool_index, pool) in store.pools.iter().enumerate().take(2) {
            let mut reader = PutObjReader::from_vec(format!("pool-{pool_index}-history").into_bytes());
            pool.put_object(
                &bucket,
                object,
                &mut reader,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("historical version should be stored");
        }
        let marker = store.pools[0]
            .delete_object(
                &bucket,
                object,
                ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("trigger marker should be stored in the first pool");
        let marker_id = marker.version_id.expect("trigger marker should have a version id");
        let mut opts = ObjectOptions {
            delete_prefix: true,
            delete_prefix_object: true,
            versioned: true,
            lifecycle_delete_all: Some(crate::object_api::LifecycleDeleteAllRequest {
                version_id: Some(marker_id),
                delete_marker: true,
                action: rustfs_scanner_metrics::metrics::IlmAction::DelMarkerDeleteAllVersionsAction,
                rule_id: "rule".to_string(),
                phase: crate::object_api::LifecycleDeleteAllPhase::Preflight,
            }),
            object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(
                crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
            ))),
            delete_replication_config_snapshot: Some(Arc::new(
                crate::bucket::replication::DeleteReplicationConfigSnapshot::default(),
            )),
            ..Default::default()
        };
        opts.ensure_lifecycle_delete_all_journal();

        let _failure_guard = LifecycleDeleteAllFailureGuard;
        *LIFECYCLE_DELETE_ALL_TEST_FAILURE
            .lock()
            .expect("lifecycle delete-all failure hook should not poison") =
            Some((crate::object_api::LifecycleDeleteAllPhase::History, 1));
        let err = store
            .delete_prefix(&bucket, object, &opts)
            .await
            .expect_err("a later pool history failure must stop before trigger deletion");
        assert_eq!(err, StorageError::PreconditionFailed);
        assert!(
            opts.lifecycle_delete_all_journal()
                .expect("delete-all journal should be initialized")
                .lock()
                .mutation_started()
        );

        let first_pool = store.pools[0].disk_set[0]
            .load_file_info_versions_exact(&bucket, object)
            .await
            .expect("first pool metadata should load")
            .expect("the trigger should remain");
        let first_pool_ordinary: Vec<&FileInfo> = first_pool
            .versions
            .iter()
            .filter(|version| !version.tier_free_version())
            .collect();
        assert_eq!(first_pool_ordinary.len(), 1);
        assert_eq!(first_pool_ordinary[0].version_id, Some(marker_id));
        assert!(first_pool_ordinary[0].deleted);

        *LIFECYCLE_DELETE_ALL_TEST_FAILURE
            .lock()
            .expect("lifecycle delete-all failure hook should not poison") = None;
        store
            .delete_prefix(&bucket, object, &opts)
            .await
            .expect("retry should delete remaining history and its trigger owner");
        for pool in &store.pools {
            assert!(
                pool.disk_set[0]
                    .load_file_info_versions_exact(&bucket, object)
                    .await
                    .expect("pool metadata should load after retry")
                    .is_none(),
                "all ordinary versions should be removed after retry"
            );
        }

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn lifecycle_delete_all_phase_failures_preserve_barriers_and_retry() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("lifecycle-delete-all-phases", &[4, 4]).await;
        let bucket = format!("lifecycle-delete-all-phases-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in both pools");
        let _failure_guard = LifecycleDeleteAllFailureGuard;

        for (object, phase, expected_counts, mutation_started) in [
            ("preflight-failure", crate::object_api::LifecycleDeleteAllPhase::Preflight, [2, 2], false),
            (
                "final-preflight-failure",
                crate::object_api::LifecycleDeleteAllPhase::FinalPreflight,
                [1, 1],
                true,
            ),
            ("trigger-failure", crate::object_api::LifecycleDeleteAllPhase::Trigger, [0, 1], true),
        ] {
            let opts = seed_multi_pool_delete_all(&store, &bucket, object).await;
            *LIFECYCLE_DELETE_ALL_TEST_FAILURE
                .lock()
                .expect("lifecycle delete-all failure hook should not poison") = Some((phase, 1));
            let err = store
                .delete_prefix(&bucket, object, &opts)
                .await
                .expect_err("injected phase failure should stop the transaction");
            assert_eq!(err, StorageError::PreconditionFailed);
            assert_eq!(
                opts.lifecycle_delete_all_journal()
                    .expect("delete-all journal should be initialized")
                    .lock()
                    .mutation_started(),
                mutation_started
            );
            assert_eq!(ordinary_version_count(&store, 0, &bucket, object).await, expected_counts[0]);
            assert_eq!(ordinary_version_count(&store, 1, &bucket, object).await, expected_counts[1]);

            *LIFECYCLE_DELETE_ALL_TEST_FAILURE
                .lock()
                .expect("lifecycle delete-all failure hook should not poison") = None;
            store
                .delete_prefix(&bucket, object, &opts)
                .await
                .expect("retry should converge after the injected failure is removed");
            assert_eq!(ordinary_version_count(&store, 0, &bucket, object).await, 0);
            assert_eq!(ordinary_version_count(&store, 1, &bucket, object).await, 0);
        }

        shutdown.cancel();
    }

    fn assert_backend_layout_empty(info: &rustfs_madmin::BackendInfo) {
        assert!(info.standard_sc_parities.is_empty());
        assert!(info.standard_sc_data.is_empty());
        assert_eq!(info.standard_sc_parity, None);
        assert!(info.rr_sc_parities.is_empty());
        assert!(info.rr_sc_data.is_empty());
        assert_eq!(info.rr_sc_parity, None);
    }

    #[test]
    fn build_backend_info_reports_heterogeneous_automatic_config_in_pool_order() {
        let config = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("automatic storage class should resolve");

        let info = build_backend_info(&config, &[4, 2], &[2, 1], &[7, 3]);

        assert!(matches!(info.backend_type, rustfs_madmin::BackendByte::Erasure));
        assert_eq!(info.standard_sc_parities, vec![2, 1]);
        assert_eq!(info.standard_sc_data, vec![2, 1]);
        assert_eq!(info.standard_sc_parity, None);
        assert_eq!(info.rr_sc_parities, vec![1, 1]);
        assert_eq!(info.rr_sc_data, vec![3, 1]);
        assert_eq!(info.rr_sc_parity, Some(1));
        assert_eq!(info.drives_per_set, vec![4, 2]);
        assert_eq!(info.total_sets, vec![7, 3]);
    }

    #[test]
    fn build_backend_info_keeps_truthful_homogeneous_scalar() {
        let mut kvs = KVS::new();
        kvs.insert(CLASS_STANDARD.to_string(), "EC:2".to_string());
        let config =
            lookup_config_for_pools_without_env(&kvs, &[4, 6]).expect("explicit storage class should resolve for every pool");

        let info = build_backend_info(&config, &[4, 6], &[2, 3], &[1, 1]);

        assert_eq!(info.standard_sc_parities, vec![2, 2]);
        assert_eq!(info.standard_sc_data, vec![2, 4]);
        assert_eq!(info.standard_sc_parity, Some(2));
        assert_eq!(info.rr_sc_parities, vec![1, 1]);
        assert_eq!(info.rr_sc_data, vec![3, 5]);
        assert_eq!(info.rr_sc_parity, Some(1));
    }

    #[test]
    fn build_backend_info_reports_single_disk_pool_without_inventing_parity() {
        let config = lookup_config_for_pools_without_env(&KVS::new(), &[4, 1]).expect("single disk pool should resolve");

        let info = build_backend_info(&config, &[4, 1], &[2, 0], &[1, 1]);

        assert_eq!(info.standard_sc_parities, vec![2, 0]);
        assert_eq!(info.standard_sc_data, vec![2, 1]);
        assert_eq!(info.standard_sc_parity, None);
        assert_eq!(info.rr_sc_parities, vec![1, 0]);
        assert_eq!(info.rr_sc_data, vec![3, 1]);
        assert_eq!(info.rr_sc_parity, None);
    }

    #[test]
    fn build_backend_info_uses_pool_defaults_only_when_truly_uninitialized() {
        let info = build_backend_info(&Default::default(), &[4, 2], &[1, 0], &[1, 1]);

        assert_eq!(info.standard_sc_parities, vec![1, 0]);
        assert_eq!(info.standard_sc_data, vec![3, 2]);
        assert_eq!(info.standard_sc_parity, None);
        assert!(info.rr_sc_parities.is_empty());
        assert!(info.rr_sc_data.is_empty());
        assert_eq!(info.rr_sc_parity, None);
    }

    #[test]
    fn build_backend_info_fails_closed_on_initialized_snapshot_mismatch() {
        let config = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("automatic storage class should resolve");

        let info = build_backend_info(&config, &[4, 6], &[1, 2], &[1, 1]);

        assert_backend_layout_empty(&info);
        assert_eq!(info.drives_per_set, vec![4, 6]);
        assert_eq!(info.total_sets, vec![1, 1]);
    }

    #[test]
    fn build_backend_info_expands_valid_legacy_scalar_snapshot() {
        let mut kvs = KVS::new();
        kvs.insert(CLASS_STANDARD.to_string(), "EC:2".to_string());
        kvs.insert(CLASS_RRS.to_string(), "EC:1".to_string());
        let current =
            lookup_config_for_pools_without_env(&kvs, &[4, 6]).expect("distinct legacy scalars should resolve for every pool");
        let encoded = serde_json::to_string(&current).expect("config should serialize");
        let legacy: storageclass::Config = serde_json::from_str(&encoded).expect("legacy scalar config should deserialize");

        let info = build_backend_info(&legacy, &[4, 6], &[2, 3], &[1, 1]);

        assert_eq!(info.standard_sc_parities, vec![2, 2]);
        assert_eq!(info.standard_sc_data, vec![2, 4]);
        assert_eq!(info.standard_sc_parity, Some(2));
        assert_eq!(info.rr_sc_parities, vec![1, 1]);
        assert_eq!(info.rr_sc_data, vec![3, 5]);
        assert_eq!(info.rr_sc_parity, Some(1));
    }

    #[test]
    fn build_backend_info_rejects_legacy_scalar_invalid_for_later_pool() {
        let current = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("automatic config should resolve");
        let encoded = serde_json::to_string(&current).expect("config should serialize");
        let legacy: storageclass::Config = serde_json::from_str(&encoded).expect("legacy scalar config should deserialize");

        let info = build_backend_info(&legacy, &[4, 2], &[2, 1], &[1, 1]);

        assert_backend_layout_empty(&info);
    }

    #[test]
    fn build_backend_info_never_reports_invalid_geometry() {
        let config = storageclass::Config::default();

        assert_backend_layout_empty(&build_backend_info(&config, &[4, 2], &[5, 1], &[1, 1]));
        assert_backend_layout_empty(&build_backend_info(&config, &[0], &[0], &[1]));
        assert_backend_layout_empty(&build_backend_info(&config, &[4], &[3], &[1]));
    }

    #[test]
    fn build_backend_info_rejects_mismatched_topology_lengths() {
        let config = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("automatic storage class should resolve");

        assert_backend_layout_empty(&build_backend_info(&config, &[4, 2], &[2], &[1, 1]));
        assert_backend_layout_empty(&build_backend_info(&config, &[4, 2], &[2, 1], &[1]));

        let empty = build_backend_info(&Default::default(), &[], &[], &[]);
        assert_backend_layout_empty(&empty);
        assert!(empty.drives_per_set.is_empty());
        assert!(empty.total_sets.is_empty());
    }

    #[test]
    fn build_backend_info_uses_one_complete_arc_swap_snapshot() {
        let old = lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("old config should resolve");
        let mut new_kvs = KVS::new();
        new_kvs.insert(CLASS_STANDARD.to_string(), "EC:1".to_string());
        let new = lookup_config_for_pools_without_env(&new_kvs, &[4, 2]).expect("new config should resolve");
        let snapshots = ArcSwap::from_pointee(old);
        let held_old = snapshots.load_full();
        snapshots.store(Arc::new(new));

        let old_info = build_backend_info(&held_old, &[4, 2], &[2, 1], &[1, 1]);
        let new_info = build_backend_info(&snapshots.load_full(), &[4, 2], &[2, 1], &[1, 1]);

        assert_eq!(old_info.standard_sc_parities, vec![2, 1]);
        assert_eq!(old_info.standard_sc_data, vec![2, 1]);
        assert_eq!(old_info.standard_sc_parity, None);
        assert_eq!(old_info.rr_sc_parities, vec![1, 1]);
        assert_eq!(new_info.standard_sc_parities, vec![1, 1]);
        assert_eq!(new_info.standard_sc_data, vec![3, 1]);
        assert_eq!(new_info.standard_sc_parity, Some(1));
        assert_eq!(new_info.rr_sc_parities, vec![1, 1]);
    }

    fn object_info_with_mod_time(unix_ts: i64, delete_marker: bool) -> ObjectInfo {
        ObjectInfo {
            mod_time: Some(OffsetDateTime::from_unix_timestamp(unix_ts).expect("operation should succeed")),
            delete_marker,
            ..Default::default()
        }
    }

    fn object_info_with_identity(unix_ts: i64, delete_marker: bool, version_id: Uuid, etag: Option<String>) -> ObjectInfo {
        ObjectInfo {
            version_id: Some(version_id),
            etag,
            ..object_info_with_mod_time(unix_ts, delete_marker)
        }
    }

    #[test]
    fn resolve_latest_object_info_candidates_returns_latest_delete_marker() {
        let candidates = vec![
            LatestObjectInfoCandidate {
                info: Some(object_info_with_mod_time(10, false)),
                idx: 0,
                err: None,
            },
            LatestObjectInfoCandidate {
                info: Some(object_info_with_mod_time(20, true)),
                idx: 1,
                err: None,
            },
        ];

        let (info, idx) = resolve_latest_object_info_candidates(candidates, "bucket", "object", &ObjectOptions::default())
            .expect("operation should succeed");

        assert_eq!(idx, 1);
        assert!(info.delete_marker);
    }

    /// A write during a rebalance goes to another pool than the versions that are not moved yet. Once it
    /// is deleted by its id, the current version is the one in the old pool.
    #[test]
    fn resolve_latest_object_info_candidates_passes_over_a_version_that_is_being_purged() {
        use VersionPurgeStatusType::{Empty, Failed, Pending};

        let candidate = |idx: usize, unix_ts: i64, delete_marker: bool, version_purge_status: VersionPurgeStatusType| {
            LatestObjectInfoCandidate {
                info: Some(ObjectInfo {
                    version_purge_status,
                    ..object_info_with_identity(unix_ts, delete_marker, Uuid::from_u128(unix_ts as u128), None)
                }),
                idx,
                err: None,
            }
        };
        let latest = ObjectOptions::default();
        let explicit = ObjectOptions {
            version_id: Some(Uuid::from_u128(20).to_string()),
            ..Default::default()
        };
        for (case, first, second, opts, expected) in [
            ("an older version is left", (10, false, Empty), (20, true, Pending), &latest, Some(0)),
            ("a target refused the purge", (10, false, Empty), (20, true, Failed), &latest, Some(0)),
            ("the key was deleted before", (10, true, Empty), (20, true, Pending), &latest, Some(0)),
            ("the key was written since", (30, false, Empty), (20, true, Pending), &latest, Some(0)),
            ("nothing is left", (10, true, Pending), (20, true, Pending), &latest, Some(1)),
            ("the version was asked for", (10, false, Empty), (20, true, Pending), &explicit, Some(1)),
            ("a copy in the other pool", (20, false, Empty), (20, true, Pending), &latest, None),
        ] {
            let candidates = vec![
                candidate(0, first.0, first.1, first.2),
                candidate(1, second.0, second.1, second.2),
            ];
            let resolved = resolve_latest_object_info_candidates(candidates, "bucket", "object", opts);
            assert_eq!(resolved.ok().map(|(_, idx)| idx), expected, "{case}");
        }
    }

    #[test]
    fn resolve_latest_object_info_candidates_prefers_higher_pool_idx_on_equal_mod_time_for_equivalent_candidates() {
        let candidates = vec![
            LatestObjectInfoCandidate {
                info: Some(object_info_with_mod_time(10, false)),
                idx: 0,
                err: None,
            },
            LatestObjectInfoCandidate {
                info: Some(object_info_with_mod_time(10, false)),
                idx: 1,
                err: None,
            },
        ];

        let (_, idx) = resolve_latest_object_info_candidates(candidates, "bucket", "object", &ObjectOptions::default())
            .expect("operation should succeed");

        assert_eq!(idx, 1);
    }

    #[test]
    fn resolve_latest_object_info_candidates_prefers_active_target_over_higher_suspended_source() {
        let source = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        let target = source.clone();

        let (info, idx) = resolve_latest_object_info_candidates_with_pool_state(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(target),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(source),
                    idx: 1,
                    err: None,
                },
            ],
            &[false, true],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("an active committed target should fence an equivalent suspended source");

        assert_eq!(idx, 0);
        assert_eq!(info.version_id, Some(Uuid::from_u128(1)));
    }

    #[test]
    fn resolve_latest_object_info_candidates_keeps_lone_suspended_source_readable() {
        let source = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));

        let (_, idx) = resolve_latest_object_info_candidates_with_pool_state(
            vec![LatestObjectInfoCandidate {
                info: Some(source),
                idx: 1,
                err: None,
            }],
            &[false, true],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("a source-only object must remain readable before migration commits");

        assert_eq!(idx, 1);
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_suspended_source_identity_conflict() {
        let target = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-new".to_string()));
        let source = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-old".to_string()));

        let err = resolve_latest_object_info_candidates_with_pool_state(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(target),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(source),
                    idx: 1,
                    err: None,
                },
            ],
            &[false, true],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect_err("pool state must not mask an equal-time identity conflict");

        assert_eq!(err, Error::ErasureReadQuorum);
    }

    #[test]
    fn resolve_latest_object_info_candidates_keeps_index_fallback_for_fully_equivalent_identities() {
        let candidates = vec![
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()))),
                idx: 2,
                err: None,
            },
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()))),
                idx: 7,
                err: None,
            },
        ];

        let (info, idx) = resolve_latest_object_info_candidates(candidates, "bucket", "object", &ObjectOptions::default())
            .expect("equivalent replicas must resolve deterministically");

        assert_eq!(idx, 7);
        assert_eq!(info.version_id, Some(Uuid::from_u128(1)));
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_equal_time_version_id_conflict() {
        let candidates = vec![
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()))),
                idx: 0,
                err: None,
            },
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(2), Some("etag-a".to_string()))),
                idx: 1,
                err: None,
            },
        ];

        let err = resolve_latest_object_info_candidates(candidates, "bucket", "object", &ObjectOptions::default())
            .expect_err("divergent version ids must not silently resolve to the higher pool index");

        assert_eq!(err, Error::ErasureReadQuorum);
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_equal_time_etag_conflict() {
        let candidates = vec![
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-old".to_string()))),
                idx: 0,
                err: None,
            },
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-new".to_string()))),
                idx: 1,
                err: None,
            },
        ];

        let err = resolve_latest_object_info_candidates(candidates, "bucket", "object", &ObjectOptions::default())
            .expect_err("divergent etags must not silently resolve to the higher pool index");

        assert_eq!(err, Error::ErasureReadQuorum);
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_equal_time_delete_marker_conflict() {
        let candidates = vec![
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(1), None)),
                idx: 0,
                err: None,
            },
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, true, Uuid::from_u128(1), Some("etag-a".to_string()))),
                idx: 1,
                err: None,
            },
        ];

        let err = resolve_latest_object_info_candidates(candidates, "bucket", "object", &ObjectOptions::default())
            .expect_err("a delete marker tied with a live version must not be masked by the pool index");

        assert_eq!(err, Error::ErasureReadQuorum);
    }

    fn assert_equal_time_identity_conflict(left: ObjectInfo, right: ObjectInfo) {
        let err = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(left),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(right),
                    idx: 1,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect_err("equal-time identity divergence must fail closed");

        assert_eq!(err, Error::ErasureReadQuorum);
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_equal_time_payload_identity_conflicts() {
        let base = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));

        let mut size = base.clone();
        size.size = 1;
        assert_equal_time_identity_conflict(base.clone(), size);

        let mut actual_size = base.clone();
        actual_size.actual_size = 1;
        assert_equal_time_identity_conflict(base.clone(), actual_size);

        let mut checksum = base.clone();
        checksum.checksum = Some(bytes::Bytes::from_static(b"checksum"));
        assert_equal_time_identity_conflict(base.clone(), checksum);

        let mut parts = base.clone();
        parts.parts = std::sync::Arc::new(vec![rustfs_filemeta::ObjectPartInfo {
            etag: "part-etag".to_string(),
            number: 1,
            size: 1,
            ..Default::default()
        }]);
        assert_equal_time_identity_conflict(base.clone(), parts);

        let mut transition = base;
        transition.transitioned_object.tier = "tier-a".to_string();
        assert_equal_time_identity_conflict(
            object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string())),
            transition,
        );
    }

    #[test]
    fn resolve_latest_object_info_candidates_accepts_data_movement_rewrites() {
        let mut source = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        source.data_dir = Some(Uuid::from_u128(1));

        let mut target = source.clone();
        target.data_dir = Some(Uuid::from_u128(2));
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_DATA_MOVED,
            "true".to_string(),
        );
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_ACTUAL_SIZE,
            "0".to_string(),
        );

        let (info, idx) = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(source),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(target.clone()),
                    idx: 1,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("a committed data-movement target must remain readable before source cleanup");

        assert_eq!(idx, 1);
        assert_eq!(info.data_dir, target.data_dir);
    }

    /// A partially moved entry: the retained source lists every version, the
    /// target only the ones copied so far (rustfs/backlog#2873, defect F).
    #[test]
    fn resolve_latest_object_info_candidates_accepts_a_moved_copy_with_a_shorter_version_list() {
        let mut source = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        source.data_dir = Some(Uuid::from_u128(1));
        source.num_versions = 5;
        source.successor_mod_time = Some(OffsetDateTime::from_unix_timestamp(20).expect("test timestamp should be valid"));

        let mut target = source.clone();
        target.data_dir = Some(Uuid::from_u128(2));
        target.num_versions = 4;
        target.is_latest = !source.is_latest;
        target.successor_mod_time = None;
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_DATA_MOVED,
            "true".to_string(),
        );
        rustfs_utils::http::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::SUFFIX_ACTUAL_SIZE,
            "0".to_string(),
        );

        let (info, idx) = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(source),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(target.clone()),
                    idx: 1,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("a version copied by a partially moved entry must stay readable");

        assert_eq!(idx, 1);
        assert_eq!(info.data_dir, target.data_dir);
    }

    /// An exact copy of an identified version, such as a delete marker copied
    /// by a partially moved entry, is the same version whatever each pool's
    /// version list holds.
    #[test]
    fn resolve_latest_object_info_candidates_accepts_an_identified_version_with_a_shorter_version_list() {
        let source = object_info_with_identity(10, true, Uuid::from_u128(1), None);
        let mut target = source.clone();
        target.num_versions = source.num_versions + 3;
        target.successor_mod_time = Some(OffsetDateTime::from_unix_timestamp(20).expect("test timestamp should be valid"));

        let (info, idx) = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(source),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(target),
                    idx: 1,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("an exact copy of an identified version must resolve");

        assert_eq!(idx, 1);
        assert!(info.delete_marker);
    }

    /// The delete marker a partially moved entry copied carries the target's
    /// bucket incarnation fence and a shorter version list; it is still the
    /// source's marker, so the latest read answers with that marker.
    #[test]
    fn resolve_latest_object_info_candidates_accepts_a_copied_delete_marker_with_its_incarnation_fence() {
        let mut source = object_info_with_identity(10, true, Uuid::from_u128(1), None);
        source.num_versions = 4;
        let mut target = source.clone();
        target.num_versions = 2;
        rustfs_utils::http::metadata_compat::insert_str(
            Arc::make_mut(&mut target.user_defined),
            rustfs_utils::http::metadata_compat::SUFFIX_BUCKET_INCARNATION_ID,
            Uuid::from_u128(2).to_string(),
        );

        let (info, idx) = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(source),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(target),
                    idx: 1,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("a copied delete marker must resolve as the latest version");

        assert_eq!(idx, 1);
        assert!(info.delete_marker);
    }

    fn tiered_null_version_file_info() -> FileInfo {
        FileInfo {
            volume: "bucket".to_string(),
            name: "object".to_string(),
            version_id: None,
            mod_time: Some(OffsetDateTime::from_unix_timestamp(10).expect("test timestamp should be valid")),
            size: 1024,
            metadata: std::collections::HashMap::from([("etag".to_string(), "tiered-etag".to_string())]),
            transition_status: rustfs_filemeta::TRANSITION_COMPLETE.to_string(),
            transition_tier: "WARM".to_string(),
            transitioned_objname: "remote/object".to_string(),
            transition_version: Some("remote-version".to_string()),
            transition_version_state: rustfs_filemeta::TransitionVersionState::Exact,
            num_versions: 3,
            is_latest: false,
            successor_mod_time: Some(OffsetDateTime::from_unix_timestamp(20).expect("test timestamp should be valid")),
            ..FileInfo::new("bucket/object", 2, 2)
        }
    }

    /// Tiered migration publishes metadata without a data-moved marker. The
    /// same null version can be historical on the source and latest on a
    /// partially populated target.
    #[test]
    fn resolve_latest_object_info_candidates_accepts_a_tiered_null_version_with_a_shorter_history() {
        use rustfs_filemeta::TransitionVersionState;

        for (remote_version, state) in [
            (Some("remote-version"), TransitionVersionState::Exact),
            (None, TransitionVersionState::KnownDisabled),
            (Some("null"), TransitionVersionState::SuspendedNull),
            (Some("legacy-version"), TransitionVersionState::Unknown),
            (None, TransitionVersionState::Unknown),
        ] {
            let mut source_file = tiered_null_version_file_info();
            source_file.transition_version = remote_version.map(str::to_string);
            source_file.transition_version_state = state;
            let mut target_file = source_file.clone();
            crate::data_movement::prepare_tiered_data_movement_file_info(&mut target_file)
                .expect("tiered metadata preparation should preserve the remote tuple");
            target_file.num_versions = 1;
            target_file.is_latest = true;
            target_file.successor_mod_time = None;

            for versioned in [false, true] {
                let source = ObjectInfo::from_file_info(&source_file, "bucket", "object", versioned);
                let target = ObjectInfo::from_file_info(&target_file, "bucket", "object", versioned);
                assert_eq!(source.version_id, versioned.then_some(Uuid::nil()));
                assert!(!rustfs_utils::http::contains_key_str(
                    &target.user_defined,
                    rustfs_utils::http::SUFFIX_DATA_MOVED
                ));

                let (info, idx) = resolve_latest_object_info_candidates(
                    vec![
                        LatestObjectInfoCandidate {
                            info: Some(source),
                            idx: 0,
                            err: None,
                        },
                        LatestObjectInfoCandidate {
                            info: Some(target),
                            idx: 1,
                            err: None,
                        },
                    ],
                    "bucket",
                    "object",
                    &ObjectOptions {
                        version_id: Some("null".to_string()),
                        versioned,
                        ..Default::default()
                    },
                )
                .expect("an exact tiered null-version copy must remain readable before source cleanup");

                assert_eq!(idx, 1);
                assert_eq!(info.version_id, versioned.then_some(Uuid::nil()));
                assert_eq!(info.transitioned_object.status, rustfs_filemeta::TRANSITION_COMPLETE);
                assert_eq!(info.transitioned_object.tier, "WARM");
                assert_eq!(info.transitioned_object.name, "remote/object");
                assert_eq!(info.transitioned_object.version_id, remote_version.unwrap_or_default());
            }
        }
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_tiered_null_version_identity_conflicts() {
        let source = ObjectInfo::from_file_info(&tiered_null_version_file_info(), "bucket", "object", true);
        let changes: [fn(&mut ObjectInfo); 5] = [
            |info| info.transitioned_object.tier = "OTHER".to_string(),
            |info| info.transitioned_object.name = "remote/other".to_string(),
            |info| info.transitioned_object.version_id = "other-version".to_string(),
            |info| info.size += 1,
            |info| info.etag = Some("other-etag".to_string()),
        ];

        for change in changes {
            let mut target = source.clone();
            target.num_versions = 1;
            change(&mut target);
            assert_equal_time_identity_conflict(source.clone(), target);
        }
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_tiered_null_history_without_a_complete_remote_tuple() {
        let source = ObjectInfo::from_file_info(&tiered_null_version_file_info(), "bucket", "object", true);
        let changes: [fn(&mut ObjectInfo); 5] = [
            |info| info.transitioned_object.status.clear(),
            |info| info.transitioned_object.status = "pending".to_string(),
            |info| info.transitioned_object.tier.clear(),
            |info| info.transitioned_object.name.clear(),
            |info| info.transitioned_object.free_version = true,
        ];

        for change in changes {
            let mut source = source.clone();
            change(&mut source);
            let mut target = source.clone();
            target.num_versions = 1;
            assert_equal_time_identity_conflict(source, target);
        }
    }

    /// A null version has no id to prove both pools hold the same version, so
    /// a differing version list still fails closed.
    #[test]
    fn resolve_latest_object_info_candidates_rejects_null_version_history_conflict() {
        let mut left = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        left.version_id = None;
        let mut right = left.clone();
        right.num_versions = left.num_versions + 1;
        assert_equal_time_identity_conflict(left.clone(), right);

        let mut right = left.clone();
        right.is_latest = !left.is_latest;
        assert_equal_time_identity_conflict(left.clone(), right);

        let mut right = left.clone();
        right.successor_mod_time = Some(OffsetDateTime::from_unix_timestamp(20).expect("test timestamp should be valid"));
        assert_equal_time_identity_conflict(left, right);
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_unmarked_data_dir_conflict() {
        let mut left = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        left.data_dir = Some(Uuid::from_u128(1));

        let mut right = left.clone();
        right.data_dir = Some(Uuid::from_u128(2));

        assert_equal_time_identity_conflict(left, right);
    }

    #[test]
    fn resolve_latest_object_info_candidates_accepts_internal_metadata_aliases() {
        let base = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        let mut rustfs_alias = base.clone();
        rustfs_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
            "x-rustfs-internal-compression".to_string(),
            "zstd".to_string(),
        )]));
        let mut minio_alias = base.clone();
        minio_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
            "X-MINIO-INTERNAL-COMPRESSION".to_string(),
            "zstd".to_string(),
        )]));

        let (_, idx) = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(rustfs_alias),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(minio_alias),
                    idx: 1,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("same-value internal aliases should resolve");
        assert_eq!(idx, 1);

        let mut dual_alias = base.clone();
        dual_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([
            ("x-rustfs-internal-compression".to_string(), "zstd".to_string()),
            ("x-minio-internal-compression".to_string(), "zstd".to_string()),
        ]));
        let mut single_alias = base;
        single_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
            "x-rustfs-internal-compression".to_string(),
            "zstd".to_string(),
        )]));

        let (_, idx) = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(dual_alias),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(single_alias),
                    idx: 1,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("dual-key and single-key internal metadata should resolve");
        assert_eq!(idx, 1);
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_different_internal_metadata_alias_values() {
        let base = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        let mut rustfs_alias = base.clone();
        rustfs_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
            "x-rustfs-internal-compression".to_string(),
            "zstd".to_string(),
        )]));
        let mut minio_alias = base;
        minio_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
            "x-minio-internal-compression".to_string(),
            "snappy".to_string(),
        )]));

        assert_equal_time_identity_conflict(rustfs_alias, minio_alias);
    }

    #[test]
    fn resolve_latest_object_info_candidates_preserves_dynamic_internal_metadata_identity_case() {
        for suffix_prefix in ["replication-reset-", "replication-delete-marker-version-"] {
            let base = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
            let mut rustfs_alias = base.clone();
            rustfs_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
                format!(
                    "X-RUSTFS-INTERNAL-{}{suffix}",
                    suffix_prefix.to_uppercase(),
                    suffix = "arn:aws:s3:::Bucket"
                ),
                "value".to_string(),
            )]));
            let mut minio_alias = base.clone();
            minio_alias.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
                format!("x-minio-internal-{suffix_prefix}arn:aws:s3:::Bucket"),
                "value".to_string(),
            )]));

            let (_, idx) = resolve_latest_object_info_candidates(
                vec![
                    LatestObjectInfoCandidate {
                        info: Some(rustfs_alias.clone()),
                        idx: 0,
                        err: None,
                    },
                    LatestObjectInfoCandidate {
                        info: Some(minio_alias),
                        idx: 1,
                        err: None,
                    },
                ],
                "bucket",
                "object",
                &ObjectOptions::default(),
            )
            .expect("dynamic internal aliases with the same target should resolve");
            assert_eq!(idx, 1);

            let mut different_target_case = base;
            different_target_case.user_defined = std::sync::Arc::new(std::collections::HashMap::from([(
                format!("x-minio-internal-{suffix_prefix}arn:aws:s3:::bucket"),
                "value".to_string(),
            )]));

            assert_equal_time_identity_conflict(rustfs_alias, different_target_case);
        }
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_conflicting_internal_metadata_aliases_in_one_candidate() {
        let base = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        let mut first = base.clone();
        first.user_defined = std::sync::Arc::new(std::collections::HashMap::from([
            ("x-rustfs-internal-compression".to_string(), "zstd".to_string()),
            ("x-minio-internal-compression".to_string(), "snappy".to_string()),
        ]));
        let mut second = base;
        second.user_defined = first.user_defined.clone();

        assert_equal_time_identity_conflict(first, second);
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_replication_identity_conflict() {
        let base = object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()));

        let mut replication = base.clone();
        replication.replication_status_internal = Some("PENDING".to_string());
        replication.replication_status = ReplicationStatusType::Pending;
        assert_equal_time_identity_conflict(base.clone(), replication);

        let mut purge = base.clone();
        purge.version_purge_status_internal = Some("PENDING".to_string());
        purge.version_purge_status = VersionPurgeStatusType::Pending;
        assert_equal_time_identity_conflict(base.clone(), purge);

        let mut decision = base;
        decision.replication_decision = "replicate".to_string();
        assert_equal_time_identity_conflict(
            object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string())),
            decision,
        );
    }

    #[test]
    fn resolve_latest_object_info_candidates_rejects_none_vs_unix_epoch_mod_time() {
        let mut without_mod_time = object_info_with_identity(0, false, Uuid::from_u128(1), Some("etag-a".to_string()));
        without_mod_time.mod_time = None;
        let with_unix_epoch = object_info_with_identity(0, false, Uuid::from_u128(1), Some("etag-a".to_string()));

        assert_equal_time_identity_conflict(without_mod_time, with_unix_epoch);
    }

    #[test]
    fn resolve_latest_object_info_candidates_ignores_older_identity_conflicts() {
        let latest = object_info_with_identity(20, false, Uuid::from_u128(1), Some("etag-latest".to_string()));
        let mut older = object_info_with_identity(10, true, Uuid::from_u128(2), Some("etag-old".to_string()));
        older.data_dir = Some(Uuid::from_u128(2));

        let (info, idx) = resolve_latest_object_info_candidates(
            vec![
                LatestObjectInfoCandidate {
                    info: Some(latest),
                    idx: 0,
                    err: None,
                },
                LatestObjectInfoCandidate {
                    info: Some(older),
                    idx: 9,
                    err: None,
                },
            ],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .expect("older identity divergence must not affect the latest candidate");

        assert_eq!(idx, 0);
        assert_eq!(
            info.mod_time,
            Some(OffsetDateTime::from_unix_timestamp(20).expect("operation should succeed"))
        );
    }

    #[test]
    fn resolve_latest_object_info_candidates_ignores_not_found_pools_when_resolving() {
        let candidates = vec![
            LatestObjectInfoCandidate {
                info: Some(object_info_with_identity(10, false, Uuid::from_u128(1), Some("etag-a".to_string()))),
                idx: 0,
                err: None,
            },
            LatestObjectInfoCandidate {
                info: None,
                idx: 1,
                err: Some(Error::ObjectNotFound("bucket".to_string(), "object".to_string())),
            },
        ];

        let (info, idx) = resolve_latest_object_info_candidates(candidates, "bucket", "object", &ObjectOptions::default())
            .expect("not-found pools must not block resolution of found candidates");

        assert_eq!(idx, 0);
        assert_eq!(info.version_id, Some(Uuid::from_u128(1)));
    }

    #[test]
    fn resolve_latest_object_info_candidates_returns_non_not_found_error() {
        let err = resolve_latest_object_info_candidates(
            vec![LatestObjectInfoCandidate {
                info: None,
                idx: 0,
                err: Some(Error::ErasureReadQuorum),
            }],
            "bucket",
            "object",
            &ObjectOptions::default(),
        )
        .unwrap_err();

        assert_eq!(err, Error::ErasureReadQuorum);
    }

    #[test]
    fn resolve_latest_object_info_candidates_returns_version_not_found_for_versioned_lookups() {
        let err = resolve_latest_object_info_candidates(
            vec![LatestObjectInfoCandidate {
                info: None,
                idx: 0,
                err: Some(Error::ObjectNotFound("bucket".to_string(), "object".to_string())),
            }],
            "bucket",
            "object",
            &ObjectOptions {
                version_id: Some("vid-1".to_string()),
                ..Default::default()
            },
        )
        .unwrap_err();

        assert_eq!(
            err,
            Error::VersionNotFound("bucket".to_string(), "object".to_string(), "vid-1".to_string())
        );
    }

    #[test]
    fn pool_lookup_not_found_error_returns_object_not_found_for_latest_lookup() {
        let err = pool_lookup_not_found_error("bucket", "object", &ObjectOptions::default());

        assert_eq!(err, Error::ObjectNotFound("bucket".to_string(), "object".to_string()));
    }

    #[test]
    fn pool_lookup_not_found_error_returns_version_not_found_for_versioned_lookup() {
        let err = pool_lookup_not_found_error(
            "bucket",
            "object",
            &ObjectOptions {
                version_id: Some("vid-1".to_string()),
                ..Default::default()
            },
        );

        assert_eq!(
            err,
            Error::VersionNotFound("bucket".to_string(), "object".to_string(), "vid-1".to_string())
        );
    }

    #[test]
    fn resolve_store_rebalance_pool_meta_reload_result_passthrough_ok() {
        resolve_store_rebalance_pool_meta_reload_result(Ok(()), "reload_pool_meta")
            .expect("successful pool meta reload should pass through");
    }

    #[test]
    fn resolve_store_rebalance_pool_meta_reload_result_wraps_error_context() {
        let err = resolve_store_rebalance_pool_meta_reload_result::<()>(Err(Error::SlowDown), "reload_pool_meta")
            .expect_err("failed pool meta reload should be wrapped");
        let err_message = err.to_string();
        assert!(err_message.contains("store rebalance pool meta reload failed during reload_pool_meta"));
        assert!(err_message.contains(&Error::SlowDown.to_string()));
    }

    #[test]
    fn resolve_rebalance_delete_from_all_pools_results_fails_on_later_pool_error() {
        let err = resolve_rebalance_delete_from_all_pools_results(
            vec![
                Ok(ObjectInfo {
                    bucket: "bucket".to_string(),
                    name: "object".to_string(),
                    ..Default::default()
                }),
                Err(Error::SlowDown),
            ],
            "bucket",
            "object",
        )
        .expect_err("non-ignorable errors from later pools must not be hidden");
        assert_eq!(err, Error::SlowDown);
    }

    #[test]
    fn resolve_rebalance_delete_from_all_pools_results_ignores_later_not_found_after_success() {
        let info = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "object".to_string(),
            ..Default::default()
        };

        let resolved = resolve_rebalance_delete_from_all_pools_results(
            vec![
                Ok(info.clone()),
                Err(Error::ObjectNotFound("bucket".to_string(), "object".to_string())),
            ],
            "bucket",
            "object",
        )
        .expect("not-found errors from other pools should be ignored when a delete succeeds");

        assert_eq!(resolved.bucket, info.bucket);
        assert_eq!(resolved.name, info.name);
    }

    #[test]
    fn resolve_rebalance_delete_from_all_pools_results_accepts_success_after_not_found() {
        let info = ObjectInfo {
            bucket: "bucket".to_string(),
            name: "object".to_string(),
            ..Default::default()
        };

        let resolved = resolve_rebalance_delete_from_all_pools_results(
            vec![
                Err(Error::ObjectNotFound("bucket".to_string(), "object".to_string())),
                Ok(info.clone()),
            ],
            "bucket",
            "object",
        )
        .expect("a successful delete should pass even when an earlier pool reports not-found");

        assert_eq!(resolved.bucket, info.bucket);
        assert_eq!(resolved.name, info.name);
    }

    #[test]
    fn resolve_rebalance_delete_from_all_pools_results_fails_when_all_results_are_ignored_errors() {
        let err = resolve_rebalance_delete_from_all_pools_results(
            vec![
                Err(Error::ObjectNotFound("bucket".to_string(), "object".to_string())),
                Err(Error::VersionNotFound("bucket".to_string(), "object".to_string(), "vid-1".to_string())),
            ],
            "bucket",
            "object",
        )
        .expect_err("all ignored errors without any successful delete should still fail");
        assert_eq!(
            err,
            Error::VersionNotFound("bucket".to_string(), "object".to_string(), "vid-1".to_string())
        );
    }

    #[test]
    fn resolve_rebalance_delete_from_all_pools_results_fails_on_write_quorum_even_with_success() {
        let err = resolve_rebalance_delete_from_all_pools_results(
            vec![
                Ok(ObjectInfo {
                    bucket: "bucket".to_string(),
                    name: "object".to_string(),
                    ..Default::default()
                }),
                Err(Error::ErasureWriteQuorum),
            ],
            "bucket",
            "object",
        )
        .expect_err("write quorum failures must fail the aggregate delete");
        assert_eq!(err, Error::ErasureWriteQuorum);
    }

    #[test]
    fn rebalance_disk_set_lookup_error_formats_pool_and_set_context() {
        let err = rebalance_disk_set_lookup_error(2, 7, 3);

        assert!(
            err.to_string()
                .contains("failed to resolve rebalance disk set: pool index 2, set index 7, pool count 3")
        );
    }

    fn reload_test_pool_status(decommission: Option<PoolDecommissionInfo>, last_update: time::OffsetDateTime) -> PoolStatus {
        PoolStatus {
            id: 0,
            cmd_line: "pool-0".to_string(),
            last_update,
            decommission,
        }
    }

    fn reload_test_pool_meta(pool: PoolStatus) -> PoolMeta {
        PoolMeta {
            version: POOL_META_VERSION,
            pools: vec![pool],
            dont_save: false,
        }
    }

    async fn persist_reload_snapshot(store: &ECStore, snapshot: &PoolMeta) {
        snapshot
            .save_for_startup(store.pools.clone())
            .await
            .expect("pool meta snapshot should persist to every pool");
    }

    #[derive(Debug)]
    struct PoolMetaCommitPauseStorage {
        inner: Arc<Sets>,
        pause_committed_pool_meta: bool,
        paused: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::object::ObjectIO for PoolMetaCommitPauseStorage {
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
        ) -> std::result::Result<Self::GetObjectReader, Error> {
            self.inner.get_object_reader(bucket, object, range, h, opts).await
        }

        async fn put_object(
            &self,
            bucket: &str,
            object: &str,
            data: &mut Self::PutObjectReader,
            opts: &Self::ObjectOptions,
        ) -> std::result::Result<Self::ObjectInfo, Error> {
            let result = self.inner.put_object(bucket, object, data, opts).await;
            if result.is_ok() && object == POOL_META_NAME && self.pause_committed_pool_meta {
                let committed = read_config_no_lock_preserve_empty_with_metadata(self.inner.clone(), POOL_META_NAME)
                    .await
                    .ok()
                    .and_then(|(payload, _)| pool_meta_v3_commit_state_for_test(payload).ok())
                    .is_some_and(|(_, committed)| committed);
                if committed {
                    self.paused.notify_one();
                    self.release.notified().await;
                }
            }
            result
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_runtime_load_waits_for_multi_pool_commit_fence() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-load-fence", &[2, 2]).await;
        let old = PoolMeta::new(&store.pools, &PoolMeta::default()).expect("initial pool metadata should be built");
        old.save_for_startup(store.pools.clone())
            .await
            .expect("old V3 pool metadata should persist");
        let (old_payload, _) = read_config_no_lock_preserve_empty_with_metadata(store.pools[0].clone(), POOL_META_NAME)
            .await
            .expect("old V3 pool metadata should be readable");
        let (old_generation, old_committed) =
            pool_meta_v3_commit_state_for_test(old_payload).expect("old replica should be a V3 envelope");
        assert!(old_committed, "old generation should be committed before the mixed-state save");
        let next_generation = old_generation.checked_add(1).expect("test generation should not exhaust");
        let mut newer = old.clone();
        newer.pools[0].last_update += TimeDuration::seconds(1);

        let pool_meta_lock = store.pools[0]
            .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
            .await
            .expect("pool metadata lock should be created");
        let pool_meta_guard = pool_meta_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("pool metadata write fence should be acquired");
        let started = Arc::new(tokio::sync::Notify::new());
        let mut load_task = tokio::spawn({
            let store = store.clone();
            let started = started.clone();
            async move {
                started.notify_one();
                store.load_runtime_pool_meta("test runtime pool metadata load").await
            }
        });
        started.notified().await;
        let save_paused = Arc::new(tokio::sync::Notify::new());
        let save_release = Arc::new(tokio::sync::Notify::new());
        let save_task = tokio::spawn({
            let newer = newer.clone();
            let pools = vec![
                Arc::new(PoolMetaCommitPauseStorage {
                    inner: store.pools[0].clone(),
                    pause_committed_pool_meta: true,
                    paused: save_paused.clone(),
                    release: save_release.clone(),
                }),
                Arc::new(PoolMetaCommitPauseStorage {
                    inner: store.pools[1].clone(),
                    pause_committed_pool_meta: false,
                    paused: save_paused.clone(),
                    release: save_release.clone(),
                }),
            ];
            async move { newer.save_for_startup(pools).await }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), save_paused.notified())
            .await
            .expect("the newer V3 generation should pause after the first replica commit");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(100), &mut load_task)
                .await
                .is_err(),
            "runtime load must not observe a partially committed V3 generation while fenced"
        );
        let (committed_payload, _) = read_config_no_lock_preserve_empty_with_metadata(store.pools[0].clone(), POOL_META_NAME)
            .await
            .expect("first replica should be readable while the runtime read is fenced");
        let (pending_payload, _) = read_config_no_lock_preserve_empty_with_metadata(store.pools[1].clone(), POOL_META_NAME)
            .await
            .expect("second replica should be readable while the runtime read is fenced");
        assert_eq!(
            pool_meta_v3_commit_state_for_test(committed_payload).expect("first replica should be a V3 envelope"),
            (next_generation, true),
            "first replica should hold the committed new generation before the fence releases"
        );
        assert_eq!(
            pool_meta_v3_commit_state_for_test(pending_payload).expect("second replica should be a V3 envelope"),
            (next_generation, false),
            "second replica should still hold the pending new generation before the fence releases"
        );

        save_release.notify_one();
        save_task
            .await
            .expect("newer V3 save task should not panic")
            .expect("the newer generation should finish while the runtime read is fenced");
        drop(pool_meta_guard);

        let loaded = tokio::time::timeout(std::time::Duration::from_secs(5), load_task)
            .await
            .expect("runtime load should finish after commit publication")
            .expect("runtime load task should not panic")
            .expect("runtime load should select the completed snapshot");
        assert_eq!(loaded.pools[0].last_update, newer.pools[0].last_update);
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn runtime_save_current_pool_meta_reaches_v3_cas_and_disarms_transaction() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-runtime-cas", &[2]).await;
        let bootstrapped = store
            .load_runtime_pool_meta("verify fresh bootstrap V3 CAS save")
            .await
            .expect("fresh startup should durably publish pool metadata");
        assert_eq!(bootstrapped.version, 3);
        let (bootstrap_payload, _) = read_config_no_lock_preserve_empty_with_metadata(store.pools[0].clone(), POOL_META_NAME)
            .await
            .expect("fresh bootstrap V3 replica should be readable");
        assert_eq!(
            pool_meta_v3_commit_state_for_test(bootstrap_payload).expect("fresh bootstrap V3 envelope should decode"),
            (1, true)
        );

        let saved_at = OffsetDateTime::now_utc() + TimeDuration::seconds(30);
        {
            let mut pool_meta = store.pool_meta.write().await;
            pool_meta.pools[0].last_update = saved_at;
        }

        store
            .save_current_pool_meta_for_test(&[0])
            .await
            .expect("runtime pool metadata save should reach V3 conditional writes");
        store
            .ensure_pool_meta_side_effects_safe("runtime save publication")
            .await
            .expect("successful runtime publication must disarm the transaction guard");
        let persisted = store
            .load_runtime_pool_meta("verify runtime V3 CAS save")
            .await
            .expect("runtime load should observe the committed save");
        assert_eq!(persisted.version, 3);
        assert_eq!(persisted.pools[0].last_update, saved_at);
        let (runtime_payload, _) = read_config_no_lock_preserve_empty_with_metadata(store.pools[0].clone(), POOL_META_NAME)
            .await
            .expect("runtime V3 replica should be readable");
        assert_eq!(
            pool_meta_v3_commit_state_for_test(runtime_payload).expect("runtime V3 envelope should decode"),
            (2, true)
        );

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn stale_clear_decommission_cannot_erase_active_or_queued_replacement() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-stale-clear", &[2, 2]).await;
        let replacement_time = OffsetDateTime::UNIX_EPOCH + TimeDuration::seconds(100);
        let cases = [
            (
                "failed-active",
                PoolDecommissionInfo {
                    failed: true,
                    ..Default::default()
                },
                PoolDecommissionInfo {
                    start_time: Some(replacement_time),
                    ..Default::default()
                },
            ),
            (
                "canceled-queued",
                PoolDecommissionInfo {
                    canceled: true,
                    ..Default::default()
                },
                PoolDecommissionInfo {
                    queued: true,
                    ..Default::default()
                },
            ),
        ];

        for (case, stale_terminal, replacement_info) in cases {
            let mut replacement = store
                .load_runtime_pool_meta("prepare stale clear replacement")
                .await
                .expect("the current durable pool metadata should load");
            replacement.pools[0].last_update = replacement_time;
            replacement.pools[0].decommission = Some(replacement_info.clone());
            persist_reload_snapshot(&store, &replacement).await;

            let mut stale_local = replacement.clone();
            stale_local.pools[0].last_update = OffsetDateTime::UNIX_EPOCH;
            stale_local.pools[0].decommission = Some(stale_terminal.clone());
            *store.pool_meta.write().await = stale_local;

            let err = store
                .clear_decommission(0)
                .await
                .expect_err("a stale terminal clear must not erase a durable replacement");
            assert!(
                err.to_string()
                    .contains("persisted active or queued decommission cannot be cleared"),
                "unexpected {case} rejection: {err}"
            );

            let durable = store
                .load_runtime_pool_meta("verify stale clear replacement")
                .await
                .expect("the durable replacement should remain readable");
            let durable_info = durable.pools[0]
                .decommission
                .as_ref()
                .expect("the durable replacement must not be cleared");
            assert_eq!(durable.pools[0].last_update, replacement_time, "{case} replacement revision changed");
            assert_eq!(
                durable_info.start_time, replacement_info.start_time,
                "{case} replacement generation changed"
            );
            assert_eq!(durable_info.queued, replacement_info.queued, "{case} replacement queue state changed");

            let local = store.pool_meta.read().await;
            let local_info = local.pools[0]
                .decommission
                .as_ref()
                .expect("the failed clear must roll back the stale local terminal state");
            assert_eq!(local_info.failed, stale_terminal.failed, "{case} failed state was not rolled back");
            assert_eq!(local_info.canceled, stale_terminal.canceled, "{case} canceled state was not rolled back");
        }

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_pool_meta_reload_does_not_rollback_newer_local_states() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-reload-stale", &[2]).await;

        let stale_time = OffsetDateTime::now_utc();
        let newer_time = stale_time + TimeDuration::seconds(30);
        let progressed_states: [(&str, PoolDecommissionInfo); 4] = [
            (
                "queued",
                PoolDecommissionInfo {
                    queued: true,
                    start_time: Some(stale_time),
                    ..Default::default()
                },
            ),
            (
                "canceled",
                PoolDecommissionInfo {
                    canceled: true,
                    start_time: Some(stale_time),
                    ..Default::default()
                },
            ),
            (
                "failed",
                PoolDecommissionInfo {
                    failed: true,
                    start_time: Some(stale_time),
                    ..Default::default()
                },
            ),
            (
                "complete",
                PoolDecommissionInfo {
                    complete: true,
                    start_time: Some(stale_time),
                    ..Default::default()
                },
            ),
        ];

        for (state_label, local_state) in progressed_states {
            {
                let mut pool_meta = store.pool_meta.write().await;
                *pool_meta = reload_test_pool_meta(reload_test_pool_status(Some(local_state.clone()), newer_time));
            }

            // A delayed peer message carries a snapshot that predates the local progression.
            let stale_snapshot = reload_test_pool_meta(reload_test_pool_status(
                Some(PoolDecommissionInfo {
                    start_time: Some(stale_time),
                    ..Default::default()
                }),
                stale_time,
            ));
            persist_reload_snapshot(&store, &stale_snapshot).await;

            let merged_newer = store.reload_pool_meta().await.expect("stale reload should succeed");
            assert!(
                !merged_newer,
                "a delayed reload must not report merged newer state for the {state_label} progression"
            );

            let pool_meta = store.pool_meta.read().await;
            let info = pool_meta.pools[0]
                .decommission
                .as_ref()
                .expect("local decommission state should survive a stale reload");
            assert_eq!(info.queued, local_state.queued, "{state_label} queued flag must not roll back");
            assert_eq!(info.canceled, local_state.canceled, "{state_label} canceled flag must not roll back");
            assert_eq!(info.failed, local_state.failed, "{state_label} failed flag must not roll back");
            assert_eq!(info.complete, local_state.complete, "{state_label} complete flag must not roll back");
            assert_eq!(
                pool_meta.pools[0].last_update, newer_time,
                "{state_label} progress timestamp must be kept"
            );
        }

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_pool_meta_reload_merges_newer_state_and_is_idempotent_on_duplicate_delivery() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-reload-duplicate", &[2]).await;

        let older_time = OffsetDateTime::now_utc();
        let newer_time = older_time + TimeDuration::seconds(30);

        {
            let mut pool_meta = store.pool_meta.write().await;
            *pool_meta = reload_test_pool_meta(reload_test_pool_status(
                Some(PoolDecommissionInfo {
                    items_decommissioned: 1,
                    ..Default::default()
                }),
                older_time,
            ));
        }
        let newer_snapshot = reload_test_pool_meta(reload_test_pool_status(
            Some(PoolDecommissionInfo {
                complete: true,
                items_decommissioned: 10,
                ..Default::default()
            }),
            newer_time,
        ));
        persist_reload_snapshot(&store, &newer_snapshot).await;

        let merged_newer = store.reload_pool_meta().await.expect("first reload should succeed");
        assert!(merged_newer, "a strictly newer persisted snapshot must merge");

        {
            let pool_meta = store.pool_meta.read().await;
            let info = pool_meta.pools[0].decommission.as_ref().expect("merged decommission state");
            assert!(info.complete);
            assert_eq!(info.items_decommissioned, 10);
            assert_eq!(pool_meta.pools[0].last_update, newer_time);
        }

        // Redelivering the same generation must be a no-op.
        let duplicate_merged = store.reload_pool_meta().await.expect("duplicate reload should succeed");
        assert!(!duplicate_merged, "a duplicate delivery must not re-apply merged state");

        {
            let pool_meta = store.pool_meta.read().await;
            let info = pool_meta.pools[0].decommission.as_ref().expect("merged decommission state");
            assert!(info.complete);
            assert_eq!(info.items_decommissioned, 10);
            assert_eq!(pool_meta.pools[0].last_update, newer_time);
        }

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_pool_meta_reload_keeps_active_worker_progress_over_newer_snapshot() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-reload-worker", &[2]).await;
        *store.decommission_cancelers.write().await = vec![Some(crate::core::pools::DecommissionCanceler::new_for_test(
            CancellationToken::new(),
        ))];

        let worker_time = OffsetDateTime::now_utc();
        let newer_time = worker_time + TimeDuration::seconds(30);

        {
            let mut pool_meta = store.pool_meta.write().await;
            *pool_meta = reload_test_pool_meta(reload_test_pool_status(
                Some(PoolDecommissionInfo {
                    start_time: Some(worker_time),
                    items_decommissioned: 10,
                    bytes_done: 1_024,
                    ..Default::default()
                }),
                worker_time,
            ));
        }
        // Even a strictly newer terminal snapshot must not override a live worker.
        let newer_terminal_snapshot = reload_test_pool_meta(reload_test_pool_status(
            Some(PoolDecommissionInfo {
                complete: true,
                ..Default::default()
            }),
            newer_time,
        ));
        persist_reload_snapshot(&store, &newer_terminal_snapshot).await;

        let merged_newer = store
            .reload_pool_meta()
            .await
            .expect("reload under an active worker should succeed");
        assert!(!merged_newer, "an active local worker must block snapshot replacement");

        let pool_meta = store.pool_meta.read().await;
        let info = pool_meta.pools[0]
            .decommission
            .as_ref()
            .expect("worker progress should remain");
        assert!(!info.complete);
        assert_eq!(info.items_decommissioned, 10);
        assert_eq!(info.bytes_done, 1_024);
        assert_eq!(pool_meta.pools[0].last_update, worker_time);

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_pool_meta_reload_latches_recovery_when_initialized_metadata_is_missing() {
        let (temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-reload-missing", &[2]).await;

        let kept_time = OffsetDateTime::now_utc();
        {
            let mut pool_meta = store.pool_meta.write().await;
            *pool_meta = reload_test_pool_meta(reload_test_pool_status(
                Some(PoolDecommissionInfo {
                    complete: true,
                    ..Default::default()
                }),
                kept_time,
            ));
        }
        // Persist first so the test controls exactly what exists on disk.
        persist_reload_snapshot(
            &store,
            &reload_test_pool_meta(reload_test_pool_status(
                Some(PoolDecommissionInfo {
                    complete: true,
                    ..Default::default()
                }),
                kept_time,
            )),
        )
        .await;

        let mut deleted_any = false;
        for disk_index in 0..2 {
            let pool_bin_dir = temp_dir
                .path()
                .join(format!("pool0-disk{disk_index}"))
                .join(crate::disk::RUSTFS_META_BUCKET)
                .join(crate::core::pools::POOL_META_NAME);
            if pool_bin_dir.exists() {
                tokio::fs::remove_dir_all(&pool_bin_dir)
                    .await
                    .expect("persisted pool metadata object dir should be removable");
                deleted_any = true;
            }
        }
        // The meta-bucket layout may nest objects per pool; fall back to removing
        // every pool.bin object directory below the temp root.
        if !deleted_any {
            panic!("no pool.bin found under {:?}", temp_dir.path());
        }

        let err = store
            .reload_pool_meta()
            .await
            .expect_err("an initialized cluster with every pool.bin missing must require recovery");
        assert!(err.to_string().contains("initialized cluster identity exists"));
        store
            .ensure_pool_meta_side_effects_safe("test reload side effect")
            .await
            .expect_err("the recovery-required reload must latch the runtime side-effect gate");

        let pool_meta = store.pool_meta.read().await;
        let info = pool_meta.pools[0]
            .decommission
            .as_ref()
            .expect("missing persisted metadata must not default local state away");
        assert!(info.complete);
        assert_eq!(pool_meta.pools[0].last_update, kept_time);

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_pool_meta_reload_latches_recovery_after_identity_epoch_conflict() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-reload-identity-conflict", &[2, 2]).await;
        let conflicting_identity =
            initialized_pool_meta_identity_for_test(store.id, 2).expect("conflicting initialized identity should encode");
        save_config(store.pools[1].clone(), POOL_META_IDENTITY_NAME, conflicting_identity)
            .await
            .expect("second pool identity should be replaced for the conflict scenario");

        let err = store
            .reload_pool_meta()
            .await
            .expect_err("divergent identity epochs must reject runtime reload");
        assert!(
            err.to_string()
                .contains("identity replicas disagree on cluster identity or epoch")
        );
        store
            .ensure_pool_meta_side_effects_safe("identity epoch conflict side effect")
            .await
            .expect_err("identity epoch conflict must latch the runtime side-effect gate");

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_pool_meta_reload_latches_recovery_after_future_identity_version() {
        let (_temp_dir, store, shutdown) = setup_multi_pool_test_store("pool-meta-reload-future-identity", &[2, 2]).await;
        let (mut future_identity, _) =
            read_config_no_lock_preserve_empty_with_metadata(store.pools[1].clone(), POOL_META_IDENTITY_NAME)
                .await
                .expect("current identity should be readable");
        let current_version = u16::from_le_bytes([future_identity[2], future_identity[3]]);
        let future_version = current_version
            .checked_add(1)
            .expect("identity version should have a future value");
        future_identity[2..4].copy_from_slice(&future_version.to_le_bytes());
        save_config(store.pools[1].clone(), POOL_META_IDENTITY_NAME, future_identity)
            .await
            .expect("second pool identity should be replaced with a future version");

        let err = store
            .reload_pool_meta()
            .await
            .expect_err("a future identity version must reject runtime reload");
        assert!(err.to_string().contains("pool metadata incompatible"));
        store
            .ensure_pool_meta_side_effects_safe("future identity version side effect")
            .await
            .expect_err("future identity version must latch the runtime side-effect gate");

        shutdown.cancel();
    }
}

#[cfg(test)]
mod pool_space_cache_tests {
    use super::*;
    use crate::set_disk::rename_fault_injection;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;
    use crate::storage_api_contracts::object::ObjectIO as _;
    use std::time::Duration;

    const NO_EXPIRY: Duration = Duration::from_secs(3600);

    fn set_id(store: &ECStore, pool_idx: usize, object: &str) -> Uuid {
        let pool = &store.pools[pool_idx];
        pool_space_set_id(pool, pool.get_disks_by_key(object).set_index).expect("set id")
    }

    /// `DiskInfo` calls so far on the drives of `object`'s set in `pool_idx`.
    async fn disk_info_calls(store: &ECStore, pool_idx: usize, object: &str) -> u64 {
        let mut calls = 0;
        for disk in store.pools[pool_idx]
            .get_disks_by_key(object)
            .disk_inventory()
            .await
            .into_iter()
            .flatten()
        {
            calls += disk
                .metrics_snapshot()
                .and_then(|m| m.api_calls.get("disk_info").copied())
                .unwrap_or(0);
        }
        calls
    }

    #[tokio::test]
    async fn a_failed_put_makes_placement_read_its_set_like_main_for_the_hold_off() {
        let (_temp_dirs, store, _peer) = crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        let total_sets: usize = store.pools.iter().map(|pool| pool.set_count).sum();
        assert!(total_sets < 16, "the fixture must stay below the former wide-cluster threshold");
        let (bucket, object) = ("pool-space-hold-off", "placement/hold-off");
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let generation = store.ctx.topology_generation();
        let cache = &store.ctx.pool_space_cache;
        let t0 = std::time::Instant::now();
        cache.set_clock_for_test(t0);
        let cached = |pool_idx| cache.get_with_ttl(generation, set_id(&store, pool_idx, object), NO_EXPIRY);

        assert!(store.get_available_pool_idx(bucket, object, 4).await.is_some());
        assert!(cached(0).is_some() && cached(1).is_some(), "placement must cache both pools");

        // One failed rename of the set's two drives leaves the write below quorum.
        let fault = rename_fault_injection::fail_rename_on(object, &[0]);
        let err = store
            .put_object(bucket, object, &mut PutObjReader::from_vec(b"data".to_vec()), &ObjectOptions::default())
            .await
            .expect_err("a PUT that commits on one of two drives must lose write quorum");
        drop(fault);
        assert!(matches!(err, Error::ErasureWriteQuorum | Error::InsufficientWriteQuorum(_, _)), "{err:?}");
        let dropped: Vec<usize> = (0..2).filter(|&pool_idx| cached(pool_idx).is_none()).collect();
        assert_eq!(dropped.len(), 1, "only the written set's reading must be dropped");
        let dropped = dropped[0];

        // The set's drives still report their old free space. During the
        // hold-off every placement reads them again and nothing is cached.
        for _ in 0..5 {
            let before = disk_info_calls(&store, dropped, object).await;
            assert!(store.get_available_pool_idx(bucket, object, 4).await.is_some());
            let drives = store.pools[dropped].get_disks_by_key(object).disk_inventory().await.len() as u64;
            assert!(
                disk_info_calls(&store, dropped, object).await >= before + drives,
                "placement must read the set"
            );
            assert!(cached(dropped).is_none(), "no reading of the set may be cached during the hold-off");
        }
        assert!(cached(1 - dropped).is_some(), "the other pool keeps its reading");

        // After the hold-off the drives still report their pre-failure free
        // space, and that reading is cached again: the hold-off is best effort.
        cache.set_clock_for_test(t0 + Duration::from_secs(5));
        assert!(store.get_available_pool_idx(bucket, object, 4).await.is_some());
        assert!(
            cached(dropped).is_some(),
            "after the hold-off the drives' unchanged free space is cached again (best effort, as documented)"
        );
    }

    #[tokio::test]
    async fn a_failure_in_one_store_drops_the_same_set_in_another_store_sharing_the_context() {
        // Like the old and new stores during a hot reload: one instance context,
        // separate `Sets` objects for the same physical pools.
        let (_temp_dirs, store, other) = crate::services::rebalance::test_two_pool_stores(None).await;
        assert!(Arc::ptr_eq(&store.ctx, &other.ctx) && !Arc::ptr_eq(&store.pools[0], &other.pools[0]));
        let object = "placement/reload-alias";
        let generation = other.ctx.topology_generation();
        other.ctx.pool_space_cache.set_clock_for_test(std::time::Instant::now());
        let id = set_id(&other, 0, object);
        assert_eq!(set_id(&store, 0, object), id);

        assert!(other.get_available_pool_idx("bucket", object, 4).await.is_some());
        assert!(other.ctx.pool_space_cache.get_with_ttl(generation, id, NO_EXPIRY).is_some());
        store.forget_pool_space_after_write_error(0, object, &Error::StorageFull);
        assert!(other.get_available_pool_idx("bucket", object, 4).await.is_some());
        assert!(
            other.ctx.pool_space_cache.get_with_ttl(generation, id, NO_EXPIRY).is_none(),
            "a failure seen by one store must drop and hold off the other store's reading of the same set"
        );
    }

    #[tokio::test]
    async fn a_failed_directory_segment_put_drops_and_holds_off_its_set_cache() {
        use crate::storage_api_contracts::namespace::NamespaceLocking as _;

        let (_temp_dirs, store, _peer) = crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        let bucket = "dir--use1-az1--x-s3";
        let key = format!(
            "__rustfs_dir_internal__/{}/{}/seg-00000/{}",
            Uuid::new_v4(),
            Uuid::new_v4(),
            Uuid::new_v4()
        );
        let generation = store.ctx.topology_generation();
        let cache = &store.ctx.pool_space_cache;
        cache.set_clock_for_test(std::time::Instant::now());
        let cached = |pool_idx| cache.get_with_ttl(generation, set_id(&store, pool_idx, &key), NO_EXPIRY);

        assert_eq!(store.select_directory_write_pool(bucket, &key, 4, &[1]).await, Some(1));
        assert!(cached(1).is_some(), "directory placement must populate the allowed pool set cache");
        assert!(cached(0).is_none(), "disallowed pools outside the AZ must not be probed or cached");

        let reservation = store.pools[1]
            .new_ns_lock(RUSTFS_META_BUCKET, "s3express/readers/pool-space-cache-test")
            .await
            .expect("reservation lock")
            .get_read_lock(Duration::from_secs(5))
            .await
            .expect("reader reservation");
        let fault = rename_fault_injection::fail_rename_on(&key, &[0]);
        let err = store
            .put_directory_segment(1, &key, &mut PutObjReader::from_vec(b"data".to_vec()), &reservation)
            .await
            .expect_err("directory segment write below quorum must fail");
        drop(fault);
        assert!(matches!(err, Error::ErasureWriteQuorum | Error::InsufficientWriteQuorum(_, _)), "{err:?}");
        assert!(cached(1).is_none(), "failed directory segment write must drop its set's cached space");

        let before = disk_info_calls(&store, 1, &key).await;
        assert_eq!(store.select_directory_write_pool(bucket, &key, 4, &[1]).await, Some(1));
        let drives = store.pools[1].get_disks_by_key(&key).disk_inventory().await.len() as u64;
        assert!(
            disk_info_calls(&store, 1, &key).await >= before + drives,
            "directory placement must read the set fresh during the hold-off"
        );
        assert!(cached(1).is_none(), "set reading must stay uncached during the hold-off");
    }

    #[tokio::test]
    async fn multipool_degraded_pool_read_quorum_does_not_resurrect_stale_copy() {
        let (_temp_dirs, store, _peer) = crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        let bucket = "multipool-quorum-anti-resurrection";
        let object = "key.bin";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");

        // Write V1 directly onto pool 0, then make pool 1 unreadable (all disks offline).
        store.pools[0]
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(b"stale-v1".to_vec()),
                &ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("seed stale V1 on pool 0");

        let pool1_set = store.pools[1].get_disks_by_key(object);
        {
            let mut disks = pool1_set.disks.write().await;
            for slot in disks.iter_mut() {
                if let Some(disk) = slot.take() {
                    disk.close().await.expect("stop disk health monitoring");
                }
            }
        }

        let read_err = store
            .get_latest_object_info_with_idx(bucket, object, &ObjectOptions::default())
            .await
            .expect_err("read path must fail closed rather than resurrecting pool 0 V1 when pool 1 loses read quorum");
        assert!(
            matches!(read_err, Error::ErasureReadQuorum | Error::InsufficientReadQuorum(_, _)),
            "expected read quorum error, got {read_err:?}"
        );

        let existing_err = store
            .get_pool_info_existing_with_opts(
                bucket,
                object,
                &ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("!require_all_pool_reads lookup must not swallow sibling pool read quorum failure");
        assert!(
            matches!(existing_err, Error::ErasureReadQuorum | Error::InsufficientReadQuorum(_, _)),
            "expected read quorum error, got {existing_err:?}"
        );
    }
}
