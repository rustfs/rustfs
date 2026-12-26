use super::meta::{
    RebalanceMetaMergeOutcome, RebalanceMetadataLoadError, clear_rebalance_cancel_token, clone_first_arc,
    clone_rebalance_pool_stats, defer_bucket_in_rebalance_queue, ensure_valid_rebalance_pool_index,
    invalid_rebalance_pool_index_error, is_rebalance_actively_running, is_rebalance_conflicting_with_decommission,
    mark_rebalance_bucket_done, merge_rebalance_meta, percent_free_ratio, rebalance_metadata_not_initialized_error,
    record_rebalance_cleanup_warning_in_meta, record_rebalance_stop_propagation_snapshot, resolve_next_rebalance_bucket,
    rollback_rebalance_start_meta_snapshot_for_id, should_accept_rebalance_stats_update, should_pool_participate,
    stop_rebalance_meta_snapshot_for_id, validate_init_rebalance_state,
};
use super::planning::RebalancePlan;
use super::worker::{
    rebalance_max_attempts, rebalance_meta_lock_error, resolve_load_rebalance_stats_update_result,
    resolve_rebalance_deferred_last_error, resolve_rebalance_meta_load_result, resolve_rebalance_meta_save_result,
    retry_rebalance_metadata_access,
};
use super::{
    DiskStat, EVENT_REBALANCE_BUCKET, EVENT_REBALANCE_STATE, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_REBALANCE, REBAL_META_NAME,
    RebalStatus, RebalanceDeferKind, RebalanceInfo, RebalanceMeta, RebalanceStats, RebalanceStopPropagationRecord,
    encode_rebalance_stop_propagation_record,
};
use crate::core::pools::{
    GateWaitBudget, PoolMeta, PoolRebalanceActivationFence, PoolRebalanceWorkerFence, acquire_gate_within,
    acquire_pool_activation_fleet_proof, acquire_pool_rebalance_activation_locks, acquire_pool_rebalance_worker_locks,
    pool_meta_has_active_decommission,
};
use crate::error::{Error, Result};
use crate::object_api::ObjectOptions;
use crate::set_disk::get_lock_acquire_timeout;
use crate::storage_api_contracts::{
    admin::StorageAdminApi,
    namespace::NamespaceLocking as StorageNamespaceLocking,
    object::{EcstoreObjectIO, EcstoreObjectOperations},
};
use crate::store::ECStore;
use futures::future::BoxFuture;
use rustfs_filemeta::FileInfo;
use std::sync::Arc;
use time::OffsetDateTime;
use tracing::Instrument as _;
use tracing::{debug, info};
use uuid::Uuid;

struct RequestedRun {
    id: Uuid,
    previous: Option<String>,
    // Acquired only after both local start gates. A topology reload may
    // itself persist the window while holding those gates.
    maintenance: BoxFuture<'static, Result<rustfs_lock::NamespaceLockGuard>>,
}

struct GuardedRun {
    id: Uuid,
    previous: Option<String>,
    maintenance: rustfs_lock::NamespaceLockGuard,
}

#[derive(Clone, Copy)]
struct Activation<'a> {
    locks: &'a PoolRebalanceActivationFence,
    deployment: Uuid,
    request: Option<&'a GuardedRun>,
}

impl Activation<'_> {
    fn ensure_held(&self) -> Result<()> {
        self.locks.ensure_held()?;
        if self
            .request
            .is_some_and(|req| req.maintenance.is_lock_lost() || req.maintenance.is_released())
        {
            return Err(Error::PreconditionFailed);
        }
        Ok(())
    }

    fn verify(&self, observed: Option<&str>) -> Result<()> {
        self.ensure_held()?;
        if let Some(request) = self.request {
            // Even a no-op run may have finished between inventory and
            // admission. Never replace an unobserved generation.
            if request.previous.as_deref() != observed {
                return Err(Error::RebalanceAlreadyRunning);
            }
        }
        Ok(())
    }
}

pub(super) type OwnedActivationWriteGuard = tokio::sync::OwnedRwLockWriteGuard<()>;
pub(super) type BoxedActivationFence = Box<PoolRebalanceActivationFence>;

pub(crate) const REBALANCE_REFRESH_START_GATE: &str = "start gate (rebalance metadata refresh)";
pub(crate) const REBALANCE_REFRESH_ACTIVATION_GATE: &str = "rebalance activation gate (rebalance metadata refresh)";
pub(crate) const REBALANCE_REFRESH_MOVEMENT_GATE: &str = "data movement gate (rebalance metadata refresh)";

#[cfg(test)]
static FAIL_NEXT_REBALANCE_ACTIVATION_SAVE: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);

#[cfg(test)]
static REBALANCE_DISK_STATS_OVERRIDES: std::sync::OnceLock<std::sync::Mutex<std::collections::HashMap<Uuid, Vec<DiskStat>>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
pub(super) fn fail_next_rebalance_activation_save_for_test(rebalance_id: &str) {
    *FAIL_NEXT_REBALANCE_ACTIVATION_SAVE
        .lock()
        .expect("rebalance activation save failure hook should not be poisoned") = Some(rebalance_id.to_string());
}

#[cfg(test)]
fn set_rebalance_disk_stats_override_for_test(store_id: Uuid, disk_stats: Vec<DiskStat>) {
    REBALANCE_DISK_STATS_OVERRIDES
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
        .lock()
        .expect("rebalance disk stats override should not be poisoned")
        .insert(store_id, disk_stats);
}

#[cfg(test)]
fn take_rebalance_disk_stats_override_for_test(store_id: Uuid) -> Option<Vec<DiskStat>> {
    REBALANCE_DISK_STATS_OVERRIDES
        .get_or_init(|| std::sync::Mutex::new(std::collections::HashMap::new()))
        .lock()
        .expect("rebalance disk stats override should not be poisoned")
        .remove(&store_id)
}

fn ensure_rebalance_activation_pool_meta_allowed(meta: &PoolMeta) -> Result<()> {
    if pool_meta_has_active_decommission(meta) {
        return Err(Error::DecommissionAlreadyRunning);
    }

    Ok(())
}

pub(super) enum RebalanceWorkerActivationFence {
    Ready(Box<PoolRebalanceWorkerFence>),
    NotStartedTerminal,
}

fn persisted_rebalance_requires_worker_activation<S>(pool: Arc<S>, expected_id: &str) -> BoxFuture<'_, Result<bool>>
where
    S: EcstoreObjectIO,
{
    Box::pin(async move {
        let mut persisted = RebalanceMeta::new();
        persisted
            .load_with_opts(
                pool,
                ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await?;
        if persisted.id != expected_id {
            return Err(Error::other(format!(
                "rebalance metadata changed before worker activation: expected {expected_id}, found {}",
                persisted.id
            )));
        }
        Ok(crate::services::rebalance::rebalance_requires_worker_activation(&persisted))
    })
}

pub(super) struct RebalanceRunGuard {
    _local_guard: tokio::sync::OwnedRwLockReadGuard<()>,
    persisted_guard: rustfs_lock::NamespaceLockGuard,
}

#[cfg(any(test, feature = "test-util"))]
struct RebalanceStopWaitProbeState {
    expected_id: String,
    attempted: std::sync::atomic::AtomicBool,
    notify: tokio::sync::Notify,
}

#[cfg(any(test, feature = "test-util"))]
static REBALANCE_STOP_WAIT_PROBES: std::sync::OnceLock<std::sync::Mutex<Vec<Arc<RebalanceStopWaitProbeState>>>> =
    std::sync::OnceLock::new();

#[cfg(any(test, feature = "test-util"))]
pub(super) struct RebalanceStopWaitProbe {
    state: Arc<RebalanceStopWaitProbeState>,
}

#[cfg(any(test, feature = "test-util"))]
impl RebalanceStopWaitProbe {
    pub(super) fn install(expected_id: &str) -> Self {
        let state = Arc::new(RebalanceStopWaitProbeState {
            expected_id: expected_id.to_string(),
            attempted: std::sync::atomic::AtomicBool::new(false),
            notify: tokio::sync::Notify::new(),
        });
        REBALANCE_STOP_WAIT_PROBES
            .get_or_init(|| std::sync::Mutex::new(Vec::new()))
            .lock()
            .expect("rebalance stop wait probe should not be poisoned")
            .push(Arc::clone(&state));
        Self { state }
    }

    pub(super) fn wait_until_attempted(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            tokio::time::timeout(std::time::Duration::from_secs(30), async {
                while !self.state.attempted.load(std::sync::atomic::Ordering::Acquire) {
                    self.state.notify.notified().await;
                }
            })
            .await
            .expect("rebalance stop should reach the deterministic activation wait probe");
        })
    }
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for RebalanceStopWaitProbe {
    fn drop(&mut self) {
        let mut probes = REBALANCE_STOP_WAIT_PROBES
            .get_or_init(|| std::sync::Mutex::new(Vec::new()))
            .lock()
            .expect("rebalance stop wait probe should not be poisoned");
        probes.retain(|state| !Arc::ptr_eq(state, &self.state));
    }
}

#[cfg(any(test, feature = "test-util"))]
fn observe_rebalance_stop_wait_attempt(expected_id: Option<&str>) {
    let probes = REBALANCE_STOP_WAIT_PROBES
        .get_or_init(|| std::sync::Mutex::new(Vec::new()))
        .lock()
        .expect("rebalance stop wait probe should not be poisoned")
        .clone();
    for state in probes {
        if expected_id == Some(state.expected_id.as_str()) {
            state.attempted.store(true, std::sync::atomic::Ordering::Release);
            state.notify.notify_one();
        }
    }
}

impl RebalanceRunGuard {
    pub(super) fn ensure_held(&self, stage: &str) -> Result<()> {
        #[cfg(test)]
        let forced_lost = self
            .persisted_guard
            .lock_lost_signal()
            .is_some_and(|signal| crate::object_api::namespace_lock_signal_test_fence_is_lost(&signal));
        #[cfg(not(test))]
        let forced_lost = false;
        if self.persisted_guard.is_lock_lost() || forced_lost {
            return Err(Error::other(format!("rebalance distributed run fence lost during {stage}")));
        }
        Ok(())
    }

    pub(super) fn lock_lost_signal(&self) -> Option<Arc<rustfs_lock::distributed_lock::LockLostSignal>> {
        self.persisted_guard.lock_lost_signal()
    }
}

fn acquire_persisted_rebalance_run_guard<'a, S>(
    pool: Arc<S>,
    expected_id: &'a str,
    stage: &'a str,
) -> BoxFuture<'a, Result<rustfs_lock::NamespaceLockGuard>>
where
    S: EcstoreObjectIO
        + EcstoreObjectOperations
        + StorageNamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    Box::pin(async move {
        let ns_lock = pool.new_ns_lock(crate::disk::RUSTFS_META_BUCKET, REBAL_META_NAME).await?;
        let guard = ns_lock
            .get_read_lock(get_lock_acquire_timeout())
            .await
            .map_err(|err| rebalance_meta_lock_error(err, "read"))?;
        let mut opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        opts.add_namespace_lock_guard(&guard);
        let object_info = pool
            .get_object_info(crate::disk::RUSTFS_META_BUCKET, REBAL_META_NAME, &opts)
            .await;
        let persisted_run_id = match object_info {
            Ok(object_info) => {
                let metadata = object_info.user_defined.as_ref();
                let run_id = rustfs_utils::http::metadata_compat::get_consistent_str(
                    metadata,
                    rustfs_utils::http::metadata_compat::SUFFIX_REBALANCE_RUN_ID,
                );
                if run_id.is_none()
                    && rustfs_utils::http::metadata_compat::contains_key_str(
                        metadata,
                        rustfs_utils::http::metadata_compat::SUFFIX_REBALANCE_RUN_ID,
                    )
                {
                    return Err(Error::other(format!("rebalance run marker is inconsistent during {stage}")));
                }
                run_id.map(str::to_string)
            }
            Err(err) if crate::error::is_err_object_not_found(&err) => None,
            Err(err) => return Err(err),
        };
        if let Some(persisted_run_id) = persisted_run_id {
            if persisted_run_id != expected_id {
                return Err(Error::other(format!(
                    "stale rebalance run rejected during {stage}: expected {expected_id}, found {persisted_run_id}"
                )));
            }
        } else {
            // Metadata written before the fixed-size run marker was introduced
            // remains readable during rolling upgrades.
            let mut persisted = RebalanceMeta::new();
            persisted.load_with_opts(pool, opts).await?;
            ensure_rebalance_worker_active(Some(&persisted), expected_id, stage)?;
        }
        if guard.is_lock_lost() {
            return Err(Error::other(format!("rebalance distributed run fence lost during {stage}")));
        }
        Ok(guard)
    })
}

fn merge_and_save_rebalance_meta_no_lock<'a, S>(
    pool: Arc<S>,
    local_snapshot: &'a RebalanceMeta,
    stage: &'a str,
    opts: ObjectOptions,
    activation_fence: Option<Activation<'a>>,
    expected_id: Option<&'a str>,
) -> BoxFuture<'a, Result<RebalanceMeta>>
where
    S: EcstoreObjectIO,
{
    Box::pin(async move {
        let mut opts = opts;

        if let Some(activation) = activation_fence
            && let Some(request) = activation.request
        {
            activation.ensure_held()?;
            super::history::ensure_unused(pool.clone(), activation.deployment, request.id, &opts).await?;
        }
        let mut merged = RebalanceMeta::new();
        match merged.load_with_opts(pool.clone(), opts.clone()).await {
            Ok(()) => {
                if let Some(expected_id) = expected_id {
                    ensure_rebalance_run_id(Some(&merged), expected_id, stage)?;
                }
                if let Some(activation) = activation_fence
                    && expected_id.is_none()
                {
                    // The shared rebalance.bin lock orders both v3 and v5
                    // rollovers. Never merge a replay into the live worker.
                    // A failed stop must remain addressable until the peers
                    // confirm it. A node's cached receipt may predate that confirmation.
                    let pending_stop = merged.pool_stats.iter().any(|pool| pool.info.status == RebalStatus::Stopped)
                        && merged
                            .stop_propagation_snapshot()?
                            .is_some_and(|record| record.needs_confirmation());
                    if pending_stop
                        || merged.id == local_snapshot.id
                        || !super::meta::is_rebalance_meta_replaceable_for_new_id(&merged)
                    {
                        return Err(Error::RebalanceAlreadyRunning);
                    }
                    activation.verify(Some(&merged.id))?;
                    let mut archive_options = opts.clone();
                    activation.locks.add_namespace_lock_fence(&mut archive_options);
                    super::history::archive(pool.clone(), activation.deployment, &merged, archive_options).await?;
                }
                if merge_rebalance_meta(&mut merged, local_snapshot) == RebalanceMetaMergeOutcome::RejectedActiveConflict {
                    return Err(Error::RebalanceAlreadyRunning);
                }
            }
            Err(Error::ConfigNotFound) => {
                if expected_id.is_some() {
                    return Err(rebalance_metadata_not_initialized_error(stage));
                }
                if let Some(activation) = activation_fence {
                    activation.verify(None)?;
                }
                merged = local_snapshot.clone();
            }
            Err(err) => return Err(Error::other(format!("rebalance meta load before save failed during {stage}: {err}"))),
        }

        if let Some(activation) = activation_fence {
            activation.locks.add_namespace_lock_fence(&mut opts);
            activation.ensure_held()?;
            if let Some(request) = activation.request {
                super::history::reserve(pool.clone(), activation.deployment, request.id, opts.clone()).await?;
                activation.ensure_held()?;
            }
        }
        #[cfg(test)]
        let barrier_pool = pool.clone();
        merged.save_with_opts(pool, opts).await?;
        #[cfg(test)]
        if let Some(activation) = activation_fence {
            crate::core::pools::pause_pool_activation_after_durable_save(&barrier_pool, activation.locks).await;
        }
        // With an activation fence, a successful save is the commit point. Lease
        // loss after this point cannot make the durable activation uncommitted.
        Ok(merged)
    })
}

pub(super) fn ensure_rebalance_run_id(meta: Option<&RebalanceMeta>, expected_id: &str, stage: &str) -> Result<()> {
    let Some(meta) = meta else {
        return Err(rebalance_metadata_not_initialized_error(stage));
    };
    if meta.id != expected_id {
        return Err(Error::other(format!(
            "stale rebalance worker rejected during {stage}: expected {expected_id}, found {}",
            meta.id
        )));
    }
    Ok(())
}

pub(super) fn ensure_rebalance_worker_active(meta: Option<&RebalanceMeta>, expected_id: &str, stage: &str) -> Result<()> {
    ensure_rebalance_run_id(meta, expected_id, stage)?;
    let Some(meta) = meta else {
        return Err(rebalance_metadata_not_initialized_error(stage));
    };
    if meta.stopped_at.is_some() || meta.stop_requested {
        return Err(Error::OperationCanceled);
    }
    if meta
        .cancel
        .as_ref()
        .is_some_and(tokio_util::sync::CancellationToken::is_cancelled)
        || !is_rebalance_conflicting_with_decommission(meta)
    {
        return Err(Error::other(format!("inactive rebalance worker rejected during {stage}: {expected_id}")));
    }
    Ok(())
}

pub(super) fn validate_rebalance_disk_stats_coverage(disk_stats: &[DiskStat], pools: &PoolMeta) -> Result<()> {
    for (idx, disk_stat) in disk_stats.iter().enumerate() {
        if !pools.is_suspended(idx) && disk_stat.total_space == 0 {
            return Err(Error::other(format!(
                "rebalance storage info is incomplete: pool {idx} has no reported capacity"
            )));
        }
    }

    Ok(())
}

fn select_rebalance_sources(meta: &mut RebalanceMeta, pool_meta: &PoolMeta, now: OffsetDateTime) {
    // Placement excludes suspended pools. Counting their free space can make
    // every writable pool a source and leave the run without a destination.
    let mut total_free = 0;
    let mut total_capacity = 0;
    for (idx, stat) in meta.pool_stats.iter().enumerate() {
        if !pool_meta.is_suspended(idx) {
            total_free += stat.init_free_space;
            total_capacity += stat.init_capacity;
        }
    }
    meta.percent_free_goal = percent_free_ratio(total_free, total_capacity);

    for (idx, stat) in meta.pool_stats.iter_mut().enumerate() {
        if !pool_meta.is_suspended(idx)
            && should_pool_participate(stat.init_free_space, stat.init_capacity, meta.percent_free_goal)
        {
            stat.participating = true;
            stat.info = RebalanceInfo {
                start_time: Some(now),
                status: RebalStatus::Started,
                ..Default::default()
            };
        }
    }
    meta.stopped_at = (!meta.pool_stats.iter().any(|stat| stat.participating)).then_some(now);
}

fn pool_rebalance_status_from_meta(meta: Option<&RebalanceMeta>, pool_index: usize) -> (RebalStatus, bool) {
    meta.and_then(|meta| meta.pool_stats.get(pool_index))
        .filter(|pool_stat| pool_stat.participating)
        .map(|pool_stat| (pool_stat.info.status, pool_stat.info.stopping))
        .unwrap_or_default()
}

fn merge_rebalance_status_refresh(current: &mut Option<RebalanceMeta>, persisted: RebalanceMeta) -> bool {
    if persisted.id.is_empty() && persisted.pool_stats.is_empty() {
        return clear_rebalance_status_refresh(current);
    }

    let before = current.clone();
    match current.as_mut() {
        Some(current_meta) => {
            if merge_rebalance_meta(current_meta, &persisted) == RebalanceMetaMergeOutcome::RejectedActiveConflict
                && !is_rebalance_actively_running(current_meta)
            {
                *current = Some(persisted);
            }
        }
        None => {
            *current = Some(persisted);
        }
    }

    match (before.as_ref(), current.as_ref()) {
        (None, None) => false,
        (None, Some(_)) | (Some(_), None) => true,
        (Some(before), Some(after)) => rebalance_movement_snapshot_changed(Some(before), after),
    }
}

type RebalanceControlPoolFingerprint = (bool, RebalStatus, bool, Option<String>, Option<OffsetDateTime>);
type RebalanceControlFingerprint = Option<(String, Option<OffsetDateTime>, Vec<RebalanceControlPoolFingerprint>)>;

fn rebalance_control_fingerprint(meta: Option<&RebalanceMeta>) -> RebalanceControlFingerprint {
    meta.map(|meta| {
        (
            meta.id.clone(),
            meta.stopped_at,
            meta.pool_stats
                .iter()
                .map(|pool| {
                    (
                        pool.participating,
                        pool.info.status,
                        pool.info.stopping,
                        pool.info.last_error.clone(),
                        pool.info.end_time,
                    )
                })
                .collect(),
        )
    })
}

/// Apply a persisted status refresh (`None` when no rebalance was recorded).
/// Returns whether the movement snapshot changed.
fn merge_persisted_rebalance_status(current: &mut Option<RebalanceMeta>, persisted: Option<RebalanceMeta>) -> bool {
    match persisted {
        Some(persisted) => merge_rebalance_status_refresh(current, persisted),
        None => clear_rebalance_status_refresh(current),
    }
}

fn clear_rebalance_status_refresh(current: &mut Option<RebalanceMeta>) -> bool {
    if current.as_ref().is_none_or(|meta| !is_rebalance_actively_running(meta)) {
        current.take().is_some()
    } else {
        false
    }
}

fn rebalance_movement_snapshot_changed(current: Option<&RebalanceMeta>, persisted: &RebalanceMeta) -> bool {
    let Some(current) = current else {
        return true;
    };

    current.id != persisted.id
        || current.stopped_at != persisted.stopped_at
        || current.pool_stats.len() != persisted.pool_stats.len()
        || current
            .pool_stats
            .iter()
            .zip(persisted.pool_stats.iter())
            .any(|(current, persisted)| {
                current.participating != persisted.participating
                    || current.info.status != persisted.info.status
                    || current.info.stopping != persisted.info.stopping
            })
}

impl ECStore {
    // Transition order is start_gate -> activation_gate -> movement gate -> rebalance_meta;
    // the probe read below is released before the activation gate.
    pub(super) fn rebalance_activation_write_guard<'a>(
        &'a self,
        expected_id: Option<&'a str>,
        stage: &'a str,
    ) -> BoxFuture<'a, Result<Option<OwnedActivationWriteGuard>>> {
        Box::pin(async move { self.rebalance_activation_write_guard_within(expected_id, stage, None).await })
    }

    fn rebalance_activation_write_guard_within<'a>(
        &'a self,
        expected_id: Option<&'a str>,
        stage: &'a str,
        budget: Option<&'a GateWaitBudget>,
    ) -> BoxFuture<'a, Result<Option<OwnedActivationWriteGuard>>> {
        Box::pin(async move {
            let activation_gate = {
                let meta = self.rebalance_meta.read().await;
                if let Some(expected_id) = expected_id {
                    ensure_rebalance_run_id(meta.as_ref(), expected_id, stage)?;
                }
                meta.as_ref().map(|meta| Arc::clone(&meta.activation_gate))
            };
            Ok(match activation_gate {
                Some(gate) => Some(acquire_gate_within(budget, REBALANCE_REFRESH_ACTIVATION_GATE, gate.write_owned()).await?),
                None => None,
            })
        })
    }

    pub(super) fn rebalance_run_guard<'a>(
        &'a self,
        expected_id: &'a str,
        stage: &'a str,
    ) -> BoxFuture<'a, Result<RebalanceRunGuard>> {
        Box::pin(async move {
            // Runtime fence order is activation_gate -> rebalance.bin.
            let activation_gate = {
                let meta = self.rebalance_meta.read().await;
                ensure_rebalance_worker_active(meta.as_ref(), expected_id, stage)?;
                Arc::clone(
                    &meta
                        .as_ref()
                        .ok_or_else(|| rebalance_metadata_not_initialized_error(stage))?
                        .activation_gate,
                )
            };
            let guard = Arc::clone(&activation_gate).read_owned().await;
            let meta = self.rebalance_meta.read().await;
            ensure_rebalance_worker_active(meta.as_ref(), expected_id, stage)?;
            let current_gate = &meta
                .as_ref()
                .ok_or_else(|| rebalance_metadata_not_initialized_error(stage))?
                .activation_gate;
            if !Arc::ptr_eq(&activation_gate, current_gate) {
                return Err(Error::other(format!(
                    "stale rebalance activation gate rejected during {stage}: {expected_id}"
                )));
            }
            drop(meta);
            let pool = clone_first_arc(self.pools.as_slice(), "rebalance run fence: no pools available")?;
            let persisted_guard = acquire_persisted_rebalance_run_guard(pool, expected_id, stage).await?;
            Ok(RebalanceRunGuard {
                _local_guard: guard,
                persisted_guard,
            })
        })
    }

    pub(super) fn save_rebalance_meta_with_merge<'a, S>(
        &'a self,
        pool: Arc<S>,
        local_snapshot: &'a RebalanceMeta,
        stage: &'a str,
    ) -> BoxFuture<'a, Result<()>>
    where
        S: EcstoreObjectIO + StorageNamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
    {
        Box::pin(async move {
            self.save_rebalance_meta_with_merge_for_id(pool, local_snapshot, stage, None)
                .await
                .map(drop)
        })
    }

    pub(super) fn save_rebalance_meta_for_id_with_merge<'a, S>(
        &'a self,
        pool: Arc<S>,
        local_snapshot: &'a RebalanceMeta,
        stage: &'a str,
        expected_id: &'a str,
    ) -> BoxFuture<'a, Result<()>>
    where
        S: EcstoreObjectIO + StorageNamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
    {
        Box::pin(async move {
            self.save_rebalance_meta_with_merge_for_id(pool, local_snapshot, stage, Some(expected_id))
                .await
                .map(drop)
        })
    }

    pub(super) fn save_rebalance_meta_under_activation_fence<'a, S>(
        &'a self,
        pool: Arc<S>,
        local_snapshot: &'a RebalanceMeta,
        stage: &'a str,
        activation_fence: &'a PoolRebalanceActivationFence,
        expected_id: &'a str,
    ) -> BoxFuture<'a, Result<()>>
    where
        S: EcstoreObjectIO,
    {
        Box::pin(async move {
            #[cfg(test)]
            {
                let mut fail_id = FAIL_NEXT_REBALANCE_ACTIVATION_SAVE
                    .lock()
                    .expect("rebalance activation save failure hook should not be poisoned");
                if fail_id.as_deref() == Some(local_snapshot.id.as_str()) {
                    fail_id.take();
                    return Err(Error::other("injected rebalance activation save failure"));
                }
            }
            merge_and_save_rebalance_meta_no_lock(
                pool,
                local_snapshot,
                stage,
                ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
                Some(Activation {
                    locks: activation_fence,
                    deployment: self.id,
                    request: None,
                }),
                Some(expected_id),
            )
            .await
            .map(drop)
        })
    }

    fn save_rebalance_meta_with_merge_for_id<'a, S>(
        &'a self,
        pool: Arc<S>,
        local_snapshot: &'a RebalanceMeta,
        stage: &'a str,
        expected_id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<RebalanceMeta>>
    where
        S: EcstoreObjectIO + StorageNamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
    {
        Box::pin(async move {
            let ns_lock = pool.new_ns_lock(crate::disk::RUSTFS_META_BUCKET, REBAL_META_NAME).await?;
            let guard = retry_rebalance_metadata_access(None, rebalance_max_attempts(), || async {
                ns_lock
                    .get_write_lock(get_lock_acquire_timeout())
                    .await
                    .map_err(|err| rebalance_meta_lock_error(err, "write"))
            })
            .await?;
            let guard = Arc::new(guard);
            let mut opts = ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            };
            opts.add_owned_write_lock(Arc::clone(&guard), crate::disk::RUSTFS_META_BUCKET, REBAL_META_NAME);

            let merged = merge_and_save_rebalance_meta_no_lock(pool, local_snapshot, stage, opts, None, expected_id).await?;
            if guard.is_lock_lost() {
                return Err(Error::other("rebalance metadata lock lost during metadata commit"));
            }
            Ok(merged)
        })
    }

    fn save_rebalance_activation_meta_with_merge<'a, S>(
        &'a self,
        pool: Arc<S>,
        local_snapshot: &'a mut RebalanceMeta,
        plan: &'a RebalancePlan,
        request: Option<&'a GuardedRun>,
        now: OffsetDateTime,
        stage: &'a str,
    ) -> BoxFuture<'a, Result<()>>
    where
        S: EcstoreObjectIO + StorageNamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
    {
        Box::pin(async move {
            #[cfg(test)]
            crate::core::pools::observe_pool_activation_start_attempt(crate::core::pools::PoolActivationStartKind::Rebalance);
            const REBALANCE_ACTIVATION_LOCK_MAX_ATTEMPTS: usize = 3;
            let max_attempts = rebalance_max_attempts().min(REBALANCE_ACTIVATION_LOCK_MAX_ATTEMPTS);
            let (mut pool_meta_guard, activation_fence) = retry_rebalance_metadata_access(None, max_attempts, || {
                let pool = Arc::clone(&pool);
                async move {
                    let fleet_proof = acquire_pool_activation_fleet_proof(&self.ctx).await?;
                    let pool_meta_guard = self.pool_meta_save_gate.write().await;
                    pool_meta_guard.ensure_write_safe(stage)?;
                    let activation_fence = acquire_pool_rebalance_activation_locks(pool, fleet_proof).await?;
                    Ok((pool_meta_guard, activation_fence))
                }
            })
            .await?;
            let pool_meta = self
                .load_runtime_pool_meta_under_activation_fence(&mut pool_meta_guard, &activation_fence, stage)
                .await?;
            ensure_rebalance_activation_pool_meta_allowed(&pool_meta)?;
            plan.validate_pools(&pool_meta)?;
            validate_rebalance_disk_stats_coverage(&plan.stats, &pool_meta)?;
            select_rebalance_sources(local_snapshot, &pool_meta, now);
            let mut opts = ObjectOptions {
                no_lock: true,
                ..Default::default()
            };
            if let Some(request) = request {
                opts.add_namespace_lock_guard(&request.maintenance);
            }

            merge_and_save_rebalance_meta_no_lock(
                pool,
                local_snapshot,
                stage,
                opts,
                Some(Activation {
                    locks: &activation_fence,
                    deployment: self.id,
                    request,
                }),
                None,
            )
            .await
            .map(drop)
        })
    }

    pub(super) fn fence_rebalance_worker_activation<'a, S>(
        &'a self,
        pool: Arc<S>,
        expected_id: &'a str,
    ) -> BoxFuture<'a, Result<RebalanceWorkerActivationFence>>
    where
        S: EcstoreObjectIO + StorageNamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
    {
        Box::pin(async move {
            // Lock order: pool_meta_save_gate -> rebalance.bin -> pool.bin. These
            // shared fences admit a peer without waiting for the run's own entries.
            let mut pool_meta_guard = self.pool_meta_save_gate.write().await;
            pool_meta_guard.ensure_write_safe("rebalance worker activation")?;
            let mut worker_fence = acquire_pool_rebalance_worker_locks(pool.clone()).await?;
            let pool_meta = self
                .load_runtime_pool_meta_under_worker_fence(&mut pool_meta_guard, &worker_fence, "rebalance worker activation")
                .await?;
            ensure_rebalance_activation_pool_meta_allowed(&pool_meta)?;
            let needs_activation = persisted_rebalance_requires_worker_activation(pool, expected_id).await?;
            worker_fence.ensure_held()?;
            if !needs_activation {
                return Ok(RebalanceWorkerActivationFence::NotStartedTerminal);
            }

            let fleet_proof = acquire_pool_activation_fleet_proof(&self.ctx).await?;
            worker_fence.set_fleet_proof(fleet_proof);
            worker_fence.ensure_held()?;
            Ok(RebalanceWorkerActivationFence::Ready(Box::new(worker_fence)))
        })
    }

    pub(super) fn fence_rebalance_worker_metadata_update<'a, S>(
        &'a self,
        pool: Arc<S>,
        expected_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<BoxedActivationFence>>>
    where
        S: EcstoreObjectIO + StorageNamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
    {
        Box::pin(async move {
            // The admission read fences must already be dropped. Reacquire in the
            // original order and revalidate every durable boundary across that gap.
            let mut pool_meta_guard = self.pool_meta_save_gate.write().await;
            pool_meta_guard.ensure_write_safe("rebalance worker metadata update")?;
            let mut activation_fence = acquire_pool_rebalance_activation_locks(pool.clone(), None).await?;
            let pool_meta = self
                .load_runtime_pool_meta_under_activation_fence(
                    &mut pool_meta_guard,
                    &activation_fence,
                    "rebalance worker metadata update",
                )
                .await?;
            ensure_rebalance_activation_pool_meta_allowed(&pool_meta)?;
            let needs_activation = persisted_rebalance_requires_worker_activation(pool, expected_id).await?;
            activation_fence.ensure_held()?;
            if !needs_activation {
                return Ok(None);
            }

            let fleet_proof = acquire_pool_activation_fleet_proof(&self.ctx).await?;
            activation_fence.set_fleet_proof(fleet_proof);
            activation_fence.ensure_held()?;
            Ok(Some(Box::new(activation_fence)))
        })
    }

    pub fn load_rebalance_meta(&self) -> BoxFuture<'_, Result<()>> {
        let span = tracing::info_span!("load_rebalance_meta");
        Box::pin(async move { self.load_rebalance_meta_within(None).await }.instrument(span))
    }

    /// `budget` bounds the waits for the start, activation and movement gates;
    /// once it is spent the load fails before it reads or publishes anything.
    pub(crate) fn load_rebalance_meta_within<'a>(&'a self, budget: Option<&'a GateWaitBudget>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let _start_guard = acquire_gate_within(budget, REBALANCE_REFRESH_START_GATE, self.start_gate.lock()).await?;
            self.load_rebalance_meta_under_start_gate_within(budget).await
        })
    }

    /// Cancels local admission before refreshing the persisted stop target under the start gate.
    pub fn prepare_rebalance_stop(&self) -> BoxFuture<'_, Result<Option<String>>> {
        Box::pin(async move {
            let _start_guard = self.start_gate.lock().await;

            let (local_stop_id, activation_gate) = {
                let mut rebalance_meta = self.rebalance_meta.write().await;
                if let Some(meta) = rebalance_meta.as_mut()
                    && is_rebalance_conflicting_with_decommission(meta)
                {
                    meta.stop_requested = true;
                    meta.cancel
                        .get_or_insert_with(tokio_util::sync::CancellationToken::new)
                        .cancel();
                    #[cfg(any(test, feature = "test-util"))]
                    observe_rebalance_stop_wait_attempt(Some(meta.id.as_str()));
                    (Some(meta.id.clone()), Some(Arc::clone(&meta.activation_gate)))
                } else {
                    (None, None)
                }
            };

            // An in-flight entry already owns the activation read gate. Admission
            // has been cancelled above, so do not wait on that same gate merely to
            // refresh a stop target: the eventual stop operation will take the
            // write gate after the entry drains. If the gate is currently free,
            // retain the historical reload behaviour (which observes a worker that
            // reached a terminal state just before this request).
            if let Some(gate) = activation_gate
                && gate.try_write_owned().is_err()
            {
                return Ok(local_stop_id);
            }

            self.load_rebalance_meta_under_start_gate().await?;

            let mut rebalance_meta = self.rebalance_meta.write().await;
            let Some(meta) = rebalance_meta.as_mut() else {
                return Ok(None);
            };
            if meta.stopped_at.is_some() || (!is_rebalance_conflicting_with_decommission(meta) && !meta.stop_requested) {
                return Ok(None);
            }
            if meta.id.is_empty() {
                return Err(Error::other("active rebalance metadata has no activation id"));
            }
            meta.stop_requested = true;
            meta.cancel
                .get_or_insert_with(tokio_util::sync::CancellationToken::new)
                .cancel();
            Ok(Some(meta.id.clone()))
        })
    }

    pub(crate) fn load_rebalance_meta_under_start_gate(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move { self.load_rebalance_meta_under_start_gate_within(None).await })
    }

    /// `budget` bounds the waits for the activation and movement writers;
    /// once it is spent the load fails before it reads or publishes anything.
    pub(crate) fn load_rebalance_meta_under_start_gate_within<'a>(
        &'a self,
        budget: Option<&'a GateWaitBudget>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut meta = RebalanceMeta::new();
            debug!(
                event = EVENT_REBALANCE_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REBALANCE,
                state = "metadata_loading",
                "Loading rebalance metadata"
            );
            let pool = clone_first_arc(&self.pools, "rebalanceMeta: no pools available")?;
            let _activation_guard = self
                .rebalance_activation_write_guard_within(None, "load rebalance metadata", budget)
                .await?;
            let movement_gate = self.ctx.data_movement_operation_gate();
            let _movement_guard = acquire_gate_within(budget, REBALANCE_REFRESH_MOVEMENT_GATE, movement_gate.write()).await?;
            let loaded = resolve_rebalance_meta_load_result(meta.load(pool).await)?;
            if loaded {
                let movement_changed = {
                    let mut rebalance_meta = self.rebalance_meta.write().await;
                    let before = rebalance_meta.clone();
                    if let Some(current) = rebalance_meta.as_mut()
                        && !current.id.is_empty()
                        && current.id == meta.id
                    {
                        merge_rebalance_meta(current, &meta);
                    } else {
                        clear_rebalance_cancel_token(rebalance_meta.as_mut());
                        *rebalance_meta = Some(meta);
                    }

                    match (before.as_ref(), rebalance_meta.as_ref()) {
                        (None, None) => false,
                        (None, Some(_)) | (Some(_), None) => true,
                        (Some(before), Some(after)) => rebalance_movement_snapshot_changed(Some(before), after),
                    }
                };

                if movement_changed {
                    self.ctx.advance_data_movement_operation_epoch();
                }
                drop(_movement_guard);
                resolve_load_rebalance_stats_update_result(self.update_rebalance_stats().await)?;
                debug!(
                    event = EVENT_REBALANCE_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REBALANCE,
                    state = "metadata_loaded",
                    "Loaded rebalance metadata"
                );
            } else {
                let movement_changed = self.rebalance_meta.read().await.is_some();
                {
                    let mut rebalance_meta = self.rebalance_meta.write().await;
                    *rebalance_meta = None;
                }
                if movement_changed {
                    self.ctx.advance_data_movement_operation_epoch();
                }
                drop(_movement_guard);
                debug!(
                    event = EVENT_REBALANCE_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REBALANCE,
                    state = "metadata_missing",
                    reason = "rebalance_not_started",
                    "Rebalance metadata not found"
                );
            }

            Ok(())
        })
    }

    /// Rebalance metadata for an admin status read. It never waits on the
    /// start, activation or data-movement gates, which a pending start or an
    /// in-flight movement side effect can hold for as long as that work runs.
    /// Disk/RPC loading also executes outside those gates (mirroring
    /// `try_refresh_pool_status_meta`) so slow status reads never hold the
    /// exclusive movement gate across I/O; publication into `rebalance_meta`
    /// occurs only when no local movement epoch or rebalance ID transition
    /// raced with the read.
    pub fn rebalance_status_meta_snapshot(&self) -> BoxFuture<'_, Result<Option<RebalanceMeta>>> {
        let span = tracing::info_span!("rebalance_status_meta_snapshot");
        Box::pin(
            async move {
                let epoch_exhausted_before = self.ctx.data_movement_operation_epoch_exhausted();
                let operation_epoch_before = self.ctx.data_movement_operation_epoch();
                let (id_before, status_fence_before, fingerprint_before) = {
                    let guard = self.rebalance_meta.read().await;
                    (
                        guard.as_ref().map(|meta| meta.id.clone()),
                        self.ctx.rebalance_status_fence_gen(),
                        rebalance_control_fingerprint(guard.as_ref()),
                    )
                };
                let persisted = self.load_rebalance_status_meta().await?;

                let fence_matches = |current: Option<&RebalanceMeta>| {
                    !epoch_exhausted_before
                        && !self.ctx.data_movement_operation_epoch_exhausted()
                        && self.ctx.data_movement_operation_epoch() == operation_epoch_before
                        && self.ctx.rebalance_status_fence_gen() == status_fence_before
                        && current.map(|meta| &meta.id) == id_before.as_ref()
                        && rebalance_control_fingerprint(current) == fingerprint_before
                };

                // Transition order is start_gate -> activation_gate -> movement gate -> rebalance_meta.
                // Load persisted metadata before taking any gate so metadata I/O never blocks
                // concurrent movement readers on `data_movement_operation_gate`.
                if let Ok(_start_guard) = self.start_gate.try_lock() {
                    let activation_gate = self
                        .rebalance_meta
                        .read()
                        .await
                        .as_ref()
                        .map(|meta| Arc::clone(&meta.activation_gate));
                    let activation_guard = match activation_gate {
                        Some(gate) => gate.try_write_owned().ok().map(Some),
                        None => Some(None),
                    };
                    if let Some(_activation_guard) = activation_guard
                        && let Ok(_movement_guard) = self.ctx.data_movement_operation_gate().try_write_owned()
                    {
                        let mut rebalance_meta = self.rebalance_meta.write().await;
                        if fence_matches(rebalance_meta.as_ref()) {
                            if merge_persisted_rebalance_status(&mut rebalance_meta, persisted) {
                                self.ctx.advance_data_movement_operation_epoch();
                            }
                            self.ctx.advance_rebalance_status_fence_gen();
                            return Ok(rebalance_meta.clone());
                        }
                        return Ok(rebalance_meta.clone());
                    }
                }

                let mut snapshot = self.rebalance_meta.read().await.clone();
                if fence_matches(snapshot.as_ref()) {
                    merge_persisted_rebalance_status(&mut snapshot, persisted);
                }
                Ok(snapshot)
            }
            .instrument(span),
        )
    }

    /// Admin-only rebalance status snapshot. Diagnostic reads may use the last
    /// published state when the persisted record is temporarily unavailable;
    /// mutation paths continue to use the authoritative loaders above.
    pub fn rebalance_admin_diagnostic_snapshot(&self) -> BoxFuture<'_, (Option<RebalanceMeta>, &'static str)> {
        Box::pin(async move {
            let fallback = self.rebalance_meta.read().await.clone();
            match self.rebalance_status_meta_snapshot().await {
                Ok(snapshot) => (snapshot, "fresh"),
                Err(err) => {
                    let status = if error_chain_has_rebalance_metadata_load_error(&err) {
                        "recovery_required"
                    } else if fallback.is_some() {
                        "stale"
                    } else {
                        "unknown"
                    };
                    (fallback, status)
                }
            }
        })
    }

    /// Persisted rebalance metadata, or `None` when no rebalance was recorded.
    fn load_rebalance_status_meta(&self) -> BoxFuture<'_, Result<Option<RebalanceMeta>>> {
        Box::pin(async move {
            let pool = clone_first_arc(&self.pools, "refresh_rebalance_status_meta: no pools available")?;
            let mut persisted = RebalanceMeta::new();
            let loaded = match persisted.load(pool).await {
                Ok(()) => Ok(Some(persisted)),
                Err(Error::ConfigNotFound) => Ok(None),
                Err(err) => Err(Error::other_with_context("rebalance metadata refresh failed during pool status", err)),
            };
            #[cfg(test)]
            {
                let pause = self
                    .ctx
                    .rebalance_status_load_pause
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take();
                if let Some((entered, resume)) = pause {
                    entered.notify_one();
                    resume.notified().await;
                }
            }
            loaded
        })
    }

    /// Rebalance status of one pool in a snapshot returned by
    /// [`ECStore::rebalance_status_meta_snapshot`].
    pub fn pool_rebalance_status(rebalance_meta: Option<&RebalanceMeta>, pool_index: usize) -> (RebalStatus, bool) {
        pool_rebalance_status_from_meta(rebalance_meta, pool_index)
    }

    pub fn update_rebalance_stats(&self) -> BoxFuture<'_, Result<()>> {
        let span = tracing::info_span!("update_rebalance_stats");
        Box::pin(
            async move {
                let mut ok = false;

                let pool_stats = {
                    let rebalance_meta = self.rebalance_meta.read().await;
                    clone_rebalance_pool_stats(rebalance_meta.as_ref())?
                };

                debug!(
                    event = EVENT_REBALANCE_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REBALANCE,
                    pool_count = pool_stats.len(),
                    "Refreshing rebalance stats snapshot"
                );

                for i in 0..self.pools.len() {
                    if pool_stats.get(i).is_none() {
                        let mut rebalance_meta = self.rebalance_meta.write().await;
                        debug!(
                            event = EVENT_REBALANCE_STATE,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REBALANCE,
                            pool_index = i,
                            state = "pool_stat_missing",
                            "Adding missing rebalance pool stats entry"
                        );
                        if let Some(meta) = rebalance_meta.as_mut() {
                            meta.pool_stats.push(RebalanceStats::default());
                        }
                        ok = true;
                        drop(rebalance_meta);
                    }
                }

                if ok {
                    debug!(
                        event = EVENT_REBALANCE_STATE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REBALANCE,
                        state = "metadata_saving",
                        "Saving rebalance metadata after stats refresh"
                    );

                    let rebalance_meta = self.rebalance_meta.read().await;
                    if let Some(meta) = rebalance_meta.as_ref() {
                        let pool = clone_first_arc(&self.pools, "update_rebalance_stats: no pools available")?;
                        resolve_rebalance_meta_save_result(
                            self.save_rebalance_meta_for_id_with_merge(pool, meta, "update_rebalance_stats", meta.id.as_str())
                                .await,
                            "update_rebalance_stats",
                        )?;
                    }
                }

                Ok(())
            }
            .instrument(span),
        )
    }

    pub fn rebalance_pool_disk_stats<'a>(&'a self, buckets: &'a [String]) -> BoxFuture<'a, Vec<DiskStat>> {
        let span = tracing::info_span!("rebalance_pool_disk_stats", ?buckets);
        Box::pin(
            async move {
                let storage = StorageAdminApi::storage_info(self).await;
                self.sample_rebalance_disk_stats(buckets, &storage).await
            }
            .instrument(span),
        )
    }

    fn init_rebalance_meta(
        &self,
        buckets: Vec<String>,
        plan: RebalancePlan,
        request: Option<GuardedRun>,
    ) -> BoxFuture<'_, Result<String>> {
        let span = tracing::info_span!("init_rebalance_meta", ?buckets);
        Box::pin(
            async move {
                info!(
                    event = EVENT_REBALANCE_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REBALANCE,
                    state = "initializing",
                    bucket_count = buckets.len(),
                    "Initializing rebalance metadata"
                );

                let now = self.next_scanner_data_movement_update(OffsetDateTime::now_utc()).await;
                let mut meta = RebalanceMeta {
                    id: request.as_ref().map_or_else(Uuid::new_v4, |request| request.id).to_string(),
                    pool_stats: plan
                        .stats
                        .iter()
                        .map(|stat| RebalanceStats {
                            init_free_space: stat.available_space,
                            init_capacity: stat.total_space,
                            buckets: buckets.clone(),
                            rebalanced_buckets: Vec::with_capacity(buckets.len()),
                            ..Default::default()
                        })
                        .collect(),
                    ..Default::default()
                };

                let pool = clone_first_arc(&self.pools, "init_rebalance_meta: no pools available")?;
                let saved = self
                    .save_rebalance_activation_meta_with_merge(
                        pool,
                        &mut meta,
                        &plan,
                        request.as_ref(),
                        now,
                        "init_rebalance_meta",
                    )
                    .await;
                // Keep the original admission errors for the conditional API.
                // The legacy path retains its contextual metadata diagnostics.
                if request.is_some() {
                    saved?
                } else {
                    resolve_rebalance_meta_save_result(saved, "init_rebalance_meta")?
                }

                info!(
                    event = EVENT_REBALANCE_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REBALANCE,
                    state = "metadata_initialized",
                    bucket_count = buckets.len(),
                    "Rebalance metadata initialized"
                );

                let id = meta.id.clone();

                {
                    let mut rebalance_meta = self.rebalance_meta.write().await;
                    *rebalance_meta = Some(meta);
                    drop(rebalance_meta);
                }

                Ok(id)
            }
            .instrument(span),
        )
    }

    pub fn init_and_start_rebalance(self: &Arc<Self>, buckets: Vec<String>) -> BoxFuture<'_, Result<String>> {
        let span = tracing::info_span!("init_and_start_rebalance");
        Box::pin(async move {
        let id = self.init_rebalance_start(buckets).await?;
        if let Err(start_err) = self.start_rebalance_for_id(&id).await {
            if let Err(rollback_err) = self
                .rollback_rebalance_start_without_worker_for_id(Some(&id), start_err.to_string())
                .await
            {
                return Err(Error::other(format!(
                    "failed to start rebalance after metadata initialized for {id}: {start_err}; rollback failed: {rollback_err}"
                )));
            }

            return Err(Error::other(format!(
                "failed to start rebalance after metadata initialized for {id}; local metadata was finalized as failed: {start_err}"
            )));
        }

        Ok(id)
    }.instrument(span))
    }

    pub fn init_rebalance_start(self: &Arc<Self>, buckets: Vec<String>) -> BoxFuture<'_, Result<String>> {
        self.init_rebalance_start_inner(Some(buckets), StorageAdminApi::storage_info(self.as_ref()), None)
    }

    /// Discover the inventory from the durable pool snapshot on each start attempt.
    pub fn init_rebalance_start_from_inventory(self: &Arc<Self>) -> BoxFuture<'_, Result<String>> {
        self.init_rebalance_start_inner(None, StorageAdminApi::storage_info(self.as_ref()), None)
    }

    /// Publish a caller-bound run identity as part of the original durable
    /// activation, after validating the maintenance window in lock order.
    ///
    /// # Errors
    /// Rejects invalid run identities, conflicting data movement, an unreadable
    /// or active maintenance window, and failure to commit the activation.
    pub fn init_rebalance_start_for_request(
        self: &Arc<Self>,
        id: Uuid,
        previous: Option<String>,
        maintenance: BoxFuture<'static, Result<rustfs_lock::NamespaceLockGuard>>,
    ) -> BoxFuture<'_, Result<String>> {
        if id.get_version_num() != 4 || id.get_variant() != uuid::Variant::RFC4122 {
            return Box::pin(std::future::ready(Err(Error::PreconditionFailed)));
        }
        self.init_rebalance_start_inner(
            None,
            StorageAdminApi::storage_info(self.as_ref()),
            Some(RequestedRun {
                id,
                previous,
                maintenance,
            }),
        )
    }

    #[cfg(test)]
    pub(super) fn init_rebalance_start_with_storage(
        self: &Arc<Self>,
        storage: rustfs_madmin::StorageInfo,
    ) -> BoxFuture<'_, Result<String>> {
        self.init_rebalance_start_inner(None, std::future::ready(storage), None)
    }

    fn init_rebalance_start_inner<'a>(
        self: &'a Arc<Self>,
        buckets: Option<Vec<String>>,
        storage: impl std::future::Future<Output = rustfs_madmin::StorageInfo> + Send + 'a,
        request: Option<RequestedRun>,
    ) -> BoxFuture<'a, Result<String>> {
        let span = tracing::info_span!("init_rebalance_start");
        Box::pin(
            async move {
                // Only this entry point takes the planning gate. Stop, reload and
                // foreground operations can proceed during the inventory walk.
                let _planning = match self.ctx.rebalance_planning_gate.try_lock() {
                    Ok(guard) => guard,
                    Err(_) => {
                        if request.is_some() {
                            // Let a concurrent admission publish its ID before the
                            // caller checks for a matching replay. Do not re-plan.
                            drop(self.ctx.rebalance_planning_gate.lock().await);
                        }
                        return Err(Error::RebalanceAlreadyRunning);
                    }
                };
                self.ensure_rebalance_initialization_allowed().await?;
                let movement_gate = self.ctx.data_movement_operation_gate();
                let expected_epoch = {
                    let _guard = movement_gate.read().await;
                    self.ensure_not_retired()?;
                    if self.ctx.data_movement_operation_epoch_exhausted() {
                        return Err(Error::PreconditionFailed);
                    }
                    self.ctx.data_movement_operation_epoch()
                };
                // Inventory and usage walks can span many buckets. Keep them outside
                // the activation gates and discard their result after an intervening transition.
                #[cfg(test)]
                if let Some(stats) = take_rebalance_disk_stats_override_for_test(self.id) {
                    return self
                        .init_rebalance_start_with_plan(
                            buckets.unwrap_or_default(),
                            RebalancePlan::from_stats(stats),
                            expected_epoch,
                            request,
                        )
                        .await;
                }
                // The local view may lag an update made by another node. Use one
                // durable view for both bucket listings and all set walks, then
                // recheck eligibility under the activation fence before saving.
                let pools = self.load_runtime_pool_meta("plan rebalance").await?;
                ensure_rebalance_activation_pool_meta_allowed(&pools)?;
                let buckets = match buckets {
                    Some(buckets) => buckets,
                    None => self.list_rebalance_buckets(&pools).await?,
                };
                let storage = storage.await;
                let plan = self.prepare_rebalance_plan(&buckets, &pools, &storage).await?;
                self.init_rebalance_start_with_plan(buckets, plan, expected_epoch, request)
                    .await
            }
            .instrument(span),
        )
    }

    fn ensure_rebalance_initialization_allowed(&self) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.ensure_not_retired()?;
            let decommission_running = self.is_decommission_running().await;
            let rebalance_meta = self.rebalance_meta.read().await;
            validate_init_rebalance_state(decommission_running, rebalance_meta.as_ref())
        })
    }

    fn init_rebalance_start_with_plan(
        self: &Arc<Self>,
        buckets: Vec<String>,
        plan: RebalancePlan,
        expected_epoch: u64,
        request: Option<RequestedRun>,
    ) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move {
            let movement_start_gate = self.ctx.movement_start_gate();
            let _instance_start_guard = movement_start_gate.lock().await;
            let _start_guard = self.start_gate.lock().await;
            self.ensure_rebalance_initialization_allowed().await?;
            // Lock order: movement start, instance start, maintenance, then the
            // activation, movement and metadata gates. Drop all before peer RPC.
            let request = match request {
                None => None,
                Some(request) => Some(GuardedRun {
                    id: request.id,
                    previous: request.previous,
                    maintenance: request.maintenance.await?,
                }),
            };
            let _activation_guard = self
                .rebalance_activation_write_guard(None, "initialize replacement rebalance")
                .await?;
            let movement_gate = self.ctx.data_movement_operation_gate();
            let _movement_guard = movement_gate.write().await;

            if self.ctx.data_movement_operation_epoch_exhausted() || self.ctx.data_movement_operation_epoch() != expected_epoch {
                return Err(Error::PreconditionFailed);
            }

            let id = self.init_rebalance_meta(buckets, plan, request).await?;
            self.ctx.advance_data_movement_operation_epoch();
            Ok(id)
        })
    }

    pub fn start_rebalance_for_id<'a>(self: &'a Arc<Self>, expected_id: &'a str) -> BoxFuture<'a, Result<()>> {
        let span = tracing::info_span!("start_rebalance_for_id", expected_id);
        Box::pin(
            async move {
                let movement_start_gate = self.ctx.movement_start_gate();
                let _instance_start_guard = movement_start_gate.lock().await;
                let _start_guard = self.start_gate.lock().await;
                self.ensure_not_retired()?;
                let _activation_guard = self
                    .rebalance_activation_write_guard(Some(expected_id), "start rebalance")
                    .await?;
                let movement_gate = self.ctx.data_movement_operation_gate();
                let _movement_guard = movement_gate.write().await;

                {
                    let rebalance_meta = self.rebalance_meta.read().await;
                    let Some(meta) = rebalance_meta.as_ref() else {
                        return Err(Error::ConfigNotFound);
                    };
                    if meta.id != expected_id {
                        return Err(Error::other(format!(
                            "rebalance metadata changed before start: expected {expected_id}, found {}",
                            meta.id
                        )));
                    }
                    if meta.stopped_at.is_some() {
                        if !is_rebalance_conflicting_with_decommission(meta) {
                            debug!(
                                event = EVENT_REBALANCE_STATE,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REBALANCE,
                                state = "start_skipped",
                                reason = "not_started_terminal",
                                rebalance_id = %expected_id,
                                "Skipped rebalance start because metadata is already terminal"
                            );
                            return Ok(());
                        }
                        return Err(Error::other(format!("rebalance {expected_id} was stopped before start")));
                    }
                }

                if self.start_rebalance_under_gate().await? {
                    self.ctx.advance_data_movement_operation_epoch();
                }
                Ok(())
            }
            .instrument(span),
        )
    }

    pub fn rollback_rebalance_start_for_id<'a>(
        self: &'a Arc<Self>,
        expected_id: Option<&'a str>,
        start_error: String,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.rollback_rebalance_start_without_worker_for_id(expected_id, start_error)
                .await
        })
    }

    pub fn update_pool_stats<'a>(&'a self, pool_index: usize, bucket: String, fi: &'a FileInfo) -> BoxFuture<'a, Result<()>> {
        let span = tracing::trace_span!("update_pool_stats", pool_index, ?bucket);
        Box::pin(async move { self.update_pool_stats_batch(pool_index, bucket, &[fi]).await }.instrument(span))
    }

    pub fn update_pool_stats_batch<'a>(
        &'a self,
        pool_index: usize,
        bucket: String,
        versions: &'a [&'a FileInfo],
    ) -> BoxFuture<'a, Result<()>> {
        let span = tracing::trace_span!("update_pool_stats_batch", pool_index, ?bucket);
        Box::pin(async move { self.update_pool_stats_batch_for_id(pool_index, bucket, versions, None).await }.instrument(span))
    }

    pub(super) fn update_pool_stats_batch_for_rebalance<'a>(
        &'a self,
        pool_index: usize,
        bucket: String,
        versions: &'a [&'a FileInfo],
        expected_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.update_pool_stats_batch_for_id(pool_index, bucket, versions, Some(expected_id))
                .await
        })
    }

    fn update_pool_stats_batch_for_id<'a>(
        &'a self,
        pool_index: usize,
        bucket: String,
        versions: &'a [&'a FileInfo],
        expected_id: Option<&'a str>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if versions.is_empty() {
                return Ok(());
            }

            let mut rebalance_meta = self.rebalance_meta.write().await;
            if let Some(expected_id) = expected_id {
                ensure_rebalance_worker_active(rebalance_meta.as_ref(), expected_id, "update rebalance pool stats")?;
            }
            if let Some(meta) = rebalance_meta.as_mut() {
                if !should_accept_rebalance_stats_update(meta, pool_index) {
                    return Ok(());
                }

                if let Some(pool_stat) = meta.pool_stats.get_mut(pool_index) {
                    pool_stat.update_batch(bucket, versions);
                }
            }

            Ok(())
        })
    }

    pub fn next_rebal_bucket<'a>(&'a self, pool_index: usize, expected_id: &'a str) -> BoxFuture<'a, Result<Option<String>>> {
        let span = tracing::trace_span!("next_rebal_bucket", pool_index, expected_id);
        Box::pin(
            async move {
                let rebalance_meta = self.rebalance_meta.read().await;
                ensure_rebalance_worker_active(rebalance_meta.as_ref(), expected_id, "next rebalance bucket")?;
                debug!(
                    event = EVENT_REBALANCE_BUCKET,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REBALANCE,
                    pool_index,
                    has_meta = rebalance_meta.is_some(),
                    state = "next_bucket_lookup",
                    "Rebalance next bucket lookup"
                );
                resolve_next_rebalance_bucket(rebalance_meta.as_ref(), pool_index)
            }
            .instrument(span),
        )
    }

    pub fn bucket_rebalance_done<'a>(
        &'a self,
        pool_index: usize,
        bucket: String,
        expected_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        let span = tracing::trace_span!("bucket_rebalance_done", pool_index, ?bucket, expected_id);
        Box::pin(
            async move {
                let mut rebalance_meta = self.rebalance_meta.write().await;
                ensure_rebalance_worker_active(rebalance_meta.as_ref(), expected_id, "mark rebalance bucket done")?;
                mark_rebalance_bucket_done(rebalance_meta.as_mut(), pool_index, &bucket)
            }
            .instrument(span),
        )
    }

    pub(super) fn record_rebalance_cleanup_warning<'a>(
        &'a self,
        pool_index: usize,
        bucket: &'a str,
        object: &'a str,
        message: String,
        expected_id: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut rebalance_meta = self.rebalance_meta.write().await;
            ensure_rebalance_worker_active(rebalance_meta.as_ref(), expected_id, "record rebalance cleanup warning")?;
            record_rebalance_cleanup_warning_in_meta(
                rebalance_meta.as_mut(),
                pool_index,
                bucket,
                object,
                message,
                OffsetDateTime::now_utc(),
            )
        })
    }

    pub(super) fn defer_rebalance_bucket<'a>(
        &'a self,
        pool_index: usize,
        bucket: String,
        last_error: String,
        expected_id: &'a str,
        kind: RebalanceDeferKind,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let mut rebalance_meta = self.rebalance_meta.write().await;
            ensure_rebalance_worker_active(rebalance_meta.as_ref(), expected_id, "defer rebalance bucket")?;
            let Some(meta) = rebalance_meta.as_mut() else {
                return Err(rebalance_metadata_not_initialized_error("defer rebalance bucket"));
            };
            let pool_count = meta.pool_stats.len();
            ensure_valid_rebalance_pool_index(pool_count, pool_index)?;
            let Some(pool_stat) = meta.pool_stats.get_mut(pool_index) else {
                return Err(invalid_rebalance_pool_index_error(pool_index, pool_count));
            };

            defer_bucket_in_rebalance_queue(pool_stat, &bucket)?;
            // A deferred marker without owners came from a checkpoint. Do not
            // mistake the next deferral for the only one still outstanding.
            if kind == RebalanceDeferKind::Entry
                && (!pool_stat.deferred_entry_buckets.is_empty() || !super::meta::has_deferred_rebalance_error(pool_stat))
            {
                pool_stat.deferred_entry_buckets.insert(bucket.clone());
            }
            let pending_entry_defer = pool_stat.info.last_error.clone();
            pool_stat.info.last_error = resolve_rebalance_deferred_last_error(kind, pending_entry_defer.as_deref(), &last_error);
            meta.last_refreshed_at = Some(OffsetDateTime::now_utc());
            self.ctx.advance_rebalance_status_fence_gen();
            Ok(())
        })
    }

    pub fn is_rebalance_started(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let rebalance_meta = self.rebalance_meta.read().await;
            if let Some(meta) = rebalance_meta.as_ref() {
                meta.pool_stats.iter().enumerate().for_each(|(i, v)| {
                    debug!(
                        event = EVENT_REBALANCE_STATE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REBALANCE,
                        pool_index = i,
                        participating = v.participating,
                        status = ?v.info.status,
                        state = "status_inspected",
                        "Rebalance status inspected"
                    );
                });

                let started = is_rebalance_conflicting_with_decommission(meta);
                if started {
                    debug!(
                        event = EVENT_REBALANCE_STATE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REBALANCE,
                        state = "running",
                        "Rebalance is running"
                    );
                    return true;
                }
            }

            debug!(
                event = EVENT_REBALANCE_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REBALANCE,
                state = "not_running",
                "Rebalance is not running"
            );
            false
        })
    }

    pub fn is_rebalance_conflicting_with_decommission(&self) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let rebalance_meta = self.rebalance_meta.read().await;
            rebalance_meta
                .as_ref()
                .is_some_and(is_rebalance_conflicting_with_decommission)
        })
    }

    pub fn is_pool_rebalancing(&self, pool_index: usize) -> BoxFuture<'_, bool> {
        Box::pin(async move {
            let rebalance_meta = self.rebalance_meta.read().await;
            if let Some(ref meta) = *rebalance_meta {
                if meta.stopped_at.is_some() {
                    return false;
                }

                if let Some(pool_stat) = meta.pool_stats.get(pool_index) {
                    return pool_stat.participating && pool_stat.info.status == RebalStatus::Started;
                }
            }

            false
        })
    }

    pub fn current_rebalance_id(&self) -> BoxFuture<'_, Option<String>> {
        Box::pin(async move {
            let rebalance_meta = self.rebalance_meta.read().await;
            rebalance_meta
                .as_ref()
                .and_then(|meta| (!meta.id.is_empty()).then(|| meta.id.clone()))
        })
    }

    /// Close admission for the identified run. A terminal run needs no stop propagation.
    pub fn cancel_rebalance_admission_for_id<'a>(&'a self, expected_id: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let _start_guard = self.start_gate.lock().await;
            let mut rebalance_meta = self.rebalance_meta.write().await;
            ensure_rebalance_run_id(rebalance_meta.as_ref(), expected_id, "cancel rebalance admission")?;
            let meta = rebalance_meta
                .as_mut()
                .ok_or_else(|| rebalance_metadata_not_initialized_error("cancel rebalance admission"))?;
            if meta.stopped_at.is_some() || (!is_rebalance_conflicting_with_decommission(meta) && !meta.stop_requested) {
                return Ok(false);
            }
            meta.stop_requested = true;
            meta.cancel
                .get_or_insert_with(tokio_util::sync::CancellationToken::new)
                .cancel();
            Ok(true)
        })
    }

    pub fn stop_rebalance(self: &Arc<Self>) -> BoxFuture<'_, Result<()>> {
        let span = tracing::info_span!("stop_rebalance");
        Box::pin(async move { self.stop_rebalance_for_id(None).await }.instrument(span))
    }

    pub fn stop_rebalance_for_id<'a>(self: &'a Arc<Self>, expected_id: Option<&'a str>) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.stop_rebalance_local(expected_id, None).await.map(drop) })
    }

    /// Return the merged run that committed the local stop and peer receipt.
    /// The worker can publish another checkpoint as soon as the gates reopen.
    pub fn stop_rebalance_pending_peers<'a>(
        self: &'a Arc<Self>,
        expected_id: &'a str,
        started: OffsetDateTime,
    ) -> BoxFuture<'a, Result<Option<RebalanceMeta>>> {
        self.stop_rebalance_local(Some(expected_id), Some(started))
    }

    fn stop_rebalance_local<'a>(
        self: &'a Arc<Self>,
        expected_id: Option<&'a str>,
        propagation_started: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<Option<RebalanceMeta>>> {
        let span = tracing::info_span!("stop_rebalance_for_id", ?expected_id);
        Box::pin(
            async move {
                let _start_guard = self.start_gate.lock().await;
                let activation_gate = {
                    let mut rebalance_meta = self.rebalance_meta.write().await;
                    if let Some(expected_id) = expected_id {
                        ensure_rebalance_run_id(rebalance_meta.as_ref(), expected_id, "stop rebalance")?;
                    }
                    rebalance_meta.as_mut().map(|meta| {
                        meta.stop_requested |= is_rebalance_conflicting_with_decommission(meta);
                        let cancel = meta.cancel.get_or_insert_with(tokio_util::sync::CancellationToken::new);
                        cancel.cancel();
                        Arc::clone(&meta.activation_gate)
                    })
                };
                let _activation_guard = match activation_gate {
                    Some(gate) => {
                        #[cfg(any(test, feature = "test-util"))]
                        observe_rebalance_stop_wait_attempt(expected_id);
                        Some(gate.write_owned().await)
                    }
                    None => None,
                };
                let movement_gate = self.ctx.data_movement_operation_gate();
                let _movement_guard = movement_gate.write().await;
                let stopped_at = self.next_scanner_data_movement_update(OffsetDateTime::now_utc()).await;
                let (previous_meta, meta_to_save) = {
                    let mut rebalance_meta = self.rebalance_meta.write().await;
                    let previous_meta = rebalance_meta.clone();
                    let meta_to_save = stop_rebalance_meta_snapshot_for_id(
                        rebalance_meta.as_mut(),
                        stopped_at,
                        expected_id,
                        propagation_started,
                    )?;
                    (previous_meta, meta_to_save)
                };

                if let Some(meta_to_save) = meta_to_save {
                    let pool = clone_first_arc(self.pools.as_slice(), "stop_rebalance: no pools available")?;
                    let save_result = resolve_rebalance_meta_save_result(
                        self.save_rebalance_meta_with_merge_for_id(
                            pool,
                            &meta_to_save,
                            "stop_rebalance",
                            Some(meta_to_save.id.as_str()),
                        )
                        .await,
                        "stop_rebalance",
                    );
                    let committed = match save_result {
                        Ok(committed) => committed,
                        Err(err) => {
                            *self.rebalance_meta.write().await = previous_meta;
                            return Err(err);
                        }
                    };
                    self.ctx.advance_data_movement_operation_epoch();
                    return Ok(Some(committed));
                }

                Ok(None)
            }
            .instrument(span),
        )
    }

    fn rollback_rebalance_start_without_worker_for_id<'a>(
        self: &'a Arc<Self>,
        expected_id: Option<&'a str>,
        start_error: String,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let _start_guard = self.start_gate.lock().await;
            let _activation_guard = self
                .rebalance_activation_write_guard(expected_id, "rollback rebalance start")
                .await?;
            let movement_gate = self.ctx.data_movement_operation_gate();
            let _movement_guard = movement_gate.write().await;
            let failed_at = self.next_scanner_data_movement_update(OffsetDateTime::now_utc()).await;
            let meta_to_save = {
                let mut rebalance_meta = self.rebalance_meta.write().await;
                rollback_rebalance_start_meta_snapshot_for_id(rebalance_meta.as_mut(), failed_at, expected_id, start_error)
            };

            if let Some(meta_to_save) = meta_to_save {
                let pool = clone_first_arc(self.pools.as_slice(), "rollback_rebalance_start: no pools available")?;
                resolve_rebalance_meta_save_result(
                    self.save_rebalance_meta_for_id_with_merge(
                        pool,
                        &meta_to_save,
                        "rollback_rebalance_start",
                        meta_to_save.id.as_str(),
                    )
                    .await,
                    "rollback_rebalance_start",
                )?;
                self.ctx.advance_data_movement_operation_epoch();
            }

            Ok(())
        })
    }

    pub fn record_rebalance_stop_propagation<'a>(
        self: &'a Arc<Self>,
        expected_id: &'a str,
        record: RebalanceStopPropagationRecord,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if !record.has_failures() && record.terminal_reload_attempt_at.is_none() {
                return Ok(());
            }

            // Order matches local stop: start -> activation -> movement -> rebalance.bin.
            let _start_guard = self.start_gate.lock().await;
            let _activation_guard = self
                .rebalance_activation_write_guard(Some(expected_id), "record rebalance stop propagation")
                .await?;
            let movement_gate = self.ctx.data_movement_operation_gate();
            let _movement_guard = movement_gate.write().await;
            let mut next = {
                let current = self.rebalance_meta.read().await;
                ensure_rebalance_run_id(current.as_ref(), expected_id, "record rebalance stop propagation")?;
                current.clone().ok_or(Error::CorruptedFormat)?
            };
            let encoded = encode_rebalance_stop_propagation_record(&record);
            record_rebalance_stop_propagation_snapshot(&mut next, &encoded, OffsetDateTime::now_utc());
            let pool = clone_first_arc(self.pools.as_slice(), "record_rebalance_stop_propagation: no pools available")?;
            resolve_rebalance_meta_save_result(
                self.save_rebalance_meta_for_id_with_merge(pool, &next, "record_rebalance_stop_propagation", expected_id)
                    .await,
                "record_rebalance_stop_propagation",
            )?;
            // A failed persistence attempt must leave the cached pending
            // receipt intact so that the same generation can still recover.
            *self.rebalance_meta.write().await = Some(next);
            self.ctx.advance_data_movement_operation_epoch();
            Ok(())
        })
    }
}

fn error_chain_has_rebalance_metadata_load_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(error) = current {
        if error.downcast_ref::<RebalanceMetadataLoadError>().is_some() {
            return true;
        }
        current = if let Some(io) = error.downcast_ref::<std::io::Error>() {
            io.get_ref().map(|source| source as &(dyn std::error::Error + 'static))
        } else {
            error.source()
        };
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::com::read_config_no_lock_preserve_empty_with_metadata;
    use crate::core::pools::{
        DecommissionErasureLayout, DecommissionPoolCapacityInfo, POOL_META_NAME, PoolActivationDurableSaveBarrier,
        PoolActivationStartKind, PoolActivationStartProbe, PoolMetaWriteState, persist_pool_meta_identity_for_startup,
        set_decommission_capacity_info_overrides_for_test,
    };
    use crate::disk::DiskAPI;
    use crate::object_api::NamespaceLockFence;
    use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause, hermetic_set_disks_isolated};

    fn maintenance_lease(store: &Arc<ECStore>, released: bool) -> BoxFuture<'static, Result<rustfs_lock::NamespaceLockGuard>> {
        let store = store.clone();
        Box::pin(async move {
            let lock = store
                .new_ns_lock(crate::disk::RUSTFS_META_BUCKET, "config/pool-maintenance.json")
                .await?;
            let mut guard = lock
                .get_read_lock(get_lock_acquire_timeout())
                .await
                .map_err(|_| Error::SlowDown)?;
            if released {
                assert!(guard.release())
            }
            Ok(guard)
        })
    }

    fn next_noop(store: &ECStore) {
        set_rebalance_disk_stats_override_for_test(
            store.id,
            vec![
                DiskStat {
                    total_space: 100,
                    available_space: 50
                };
                2
            ],
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_rollover_preserves_cold_replays_and_rejects_a_stale_start_after_an_immediate_completion() {
        let (_dirs, store, peer) = crate::services::rebalance::test_rebalance_history_stores().await;
        let original = Uuid::new_v4();
        next_noop(&store);
        let first = store
            .init_rebalance_start_for_request(original, None, maintenance_lease(&store, false))
            .await
            .unwrap();
        assert_eq!(first, original.to_string());
        // A different node planned against the empty state. Even when the
        // winner had no work to do, the stale admission must not replace it.
        next_noop(&peer);
        let stale = peer
            .init_rebalance_start_for_request(Uuid::new_v4(), None, maintenance_lease(&peer, false))
            .await;
        assert!(matches!(stale, Err(Error::RebalanceAlreadyRunning)));
        assert!(RebalanceMeta::read_admin_history(&peer, original).await.unwrap().is_none());
        assert_eq!(RebalanceMeta::read_admin_snapshot(&peer).await.unwrap().unwrap().id, first);

        // A legacy start archives the previous terminal generation too.
        peer.load_rebalance_meta().await.unwrap();
        next_noop(&peer);
        let second = peer.init_rebalance_start(Vec::new()).await.unwrap();
        assert_ne!(first, second);
        *store.rebalance_meta.write().await = None;
        let (archived, _) = RebalanceMeta::read_admin_history(&store, original)
            .await
            .expect("read retired rebalance history from the first node")
            .expect("the second node must archive the original generation");
        assert_eq!(archived.id, first);
        assert!(archived.stopped_at.is_some());
        assert!(archived.pool_stats.iter().all(|pool| !pool.participating));
        next_noop(&store);
        let replay = store
            .init_rebalance_start_for_request(original, Some(second.clone()), maintenance_lease(&store, false))
            .await;
        assert!(matches!(replay, Err(Error::RebalanceAlreadyRunning)));
        assert_eq!(RebalanceMeta::read_admin_snapshot(&store).await.unwrap().unwrap().id, second);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_upgrade_never_reuses_an_id_replaced_by_a_pre_history_writer() {
        let (_dirs, store, peer) = crate::services::rebalance::test_rebalance_history_stores().await;
        let id = Uuid::new_v4();
        next_noop(&store);
        store
            .init_rebalance_start_for_request(id, None, maintenance_lease(&store, false))
            .await
            .unwrap();
        // Simulate an older writer that knows only the single metadata file.
        let mut older = RebalanceMeta::read_admin_snapshot(&peer).await.unwrap().unwrap();
        older.id = Uuid::new_v4().to_string();
        older.save(peer.pools[0].clone()).await.unwrap();
        assert!(RebalanceMeta::read_admin_history(&peer, id).await.unwrap().is_none());
        next_noop(&peer);
        let replay = peer
            .init_rebalance_start_for_request(id, Some(older.id.clone()), maintenance_lease(&peer, false))
            .await;
        assert!(matches!(replay, Err(Error::RebalanceAlreadyRunning)));
        assert_eq!(RebalanceMeta::read_admin_snapshot(&peer).await.unwrap().unwrap().id, older.id);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_released_maintenance_lease_prevents_first_publication() {
        let (_dirs, store, peer) = crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        next_noop(&store);
        let result = store
            .init_rebalance_start_for_request(Uuid::new_v4(), None, maintenance_lease(&store, true))
            .await;
        assert!(matches!(result, Err(Error::PreconditionFailed)));
        assert!(RebalanceMeta::read_admin_snapshot(&peer).await.unwrap().is_none());
        assert!(store.rebalance_meta.read().await.is_none());
    }

    #[tokio::test]
    async fn rebalance_status_snapshot_does_not_wait_for_a_pending_start_or_stuck_movement() {
        let id = "rebalance-status-snapshot";
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: id.to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Completed,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
        // This node has not observed the persisted run yet.
        *store.rebalance_meta.write().await = None;

        // A start waiting on the movement writer holds the start gate, and an
        // in-flight movement side effect holds its read admission.
        let pending_start = store.start_gate.lock().await;
        let stuck_side_effect = store.ctx.data_movement_operation_gate().read_owned().await;
        let epoch = store.ctx.data_movement_operation_epoch();
        let snapshot = tokio::time::timeout(std::time::Duration::from_secs(10), store.rebalance_status_meta_snapshot())
            .await
            .expect("a status read must not wait for a start or in-flight data movement")
            .expect("persisted rebalance metadata should be readable");
        assert_eq!(snapshot.as_ref().map(|meta| meta.id.as_str()), Some(id));
        assert_eq!(
            ECStore::pool_rebalance_status(snapshot.as_ref(), 0),
            (RebalStatus::Completed, false),
            "the status read reports the persisted run"
        );
        assert!(
            store.rebalance_meta.read().await.is_none(),
            "busy gates must keep the refresh from publishing"
        );
        assert_eq!(store.ctx.data_movement_operation_epoch(), epoch);

        drop(stuck_side_effect);
        drop(pending_start);
        store
            .rebalance_status_meta_snapshot()
            .await
            .expect("free gates should allow the refresh to publish");
        assert_eq!(
            store.rebalance_meta.read().await.as_ref().map(|meta| meta.id.clone()),
            Some(id.to_string())
        );
        assert!(
            store.ctx.data_movement_operation_epoch() > epoch,
            "a published refresh advances the epoch"
        );
    }

    #[tokio::test]
    async fn rebalance_status_snapshot_does_not_wait_for_an_in_flight_rebalance_entry() {
        let id = "rebalance-status-activation";
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: id.to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Completed,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
        // This node knows the run but not yet its per-pool state.
        let activation_gate = {
            let mut rebalance_meta = store.rebalance_meta.write().await;
            let meta = rebalance_meta.as_mut().expect("the fixture installs the run in memory");
            meta.pool_stats.clear();
            Arc::clone(&meta.activation_gate)
        };

        // An in-flight rebalance entry holds the activation read gate.
        let in_flight_entry = activation_gate.read_owned().await;
        let epoch = store.ctx.data_movement_operation_epoch();
        let snapshot = tokio::time::timeout(std::time::Duration::from_secs(10), store.rebalance_status_meta_snapshot())
            .await
            .expect("a status read must not wait for an in-flight rebalance entry")
            .expect("persisted rebalance metadata should be readable");
        assert_eq!(
            snapshot.as_ref().map(|meta| meta.pool_stats.len()),
            Some(1),
            "the status read reports the persisted pool state"
        );
        assert!(
            store
                .rebalance_meta
                .read()
                .await
                .as_ref()
                .is_some_and(|meta| meta.pool_stats.is_empty()),
            "a busy activation gate must keep the refresh from publishing"
        );
        assert_eq!(store.ctx.data_movement_operation_epoch(), epoch);

        drop(in_flight_entry);
        store
            .rebalance_status_meta_snapshot()
            .await
            .expect("free gates should allow the refresh to publish");
        assert_eq!(store.rebalance_meta.read().await.as_ref().map(|meta| meta.pool_stats.len()), Some(1));
    }

    #[tokio::test]
    async fn rebalance_status_read_recovers_after_metadata_lock_timeout() {
        let id = "rebalance-status-lock-retry";
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: id.to_string(),
            pool_stats: vec![RebalanceStats::default()],
            ..Default::default()
        })
        .await;
        let ns_lock = store.pools[0]
            .new_ns_lock(crate::disk::RUSTFS_META_BUCKET, REBAL_META_NAME)
            .await
            .expect("metadata lock should be available");
        let writer = ns_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("hold metadata writer");
        let retried = Arc::new(tokio::sync::Notify::new());
        let refresh = super::super::worker::REBALANCE_METADATA_RETRY_PROBE
            .scope(Arc::clone(&retried), store.rebalance_status_meta_snapshot());
        tokio::pin!(refresh);
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::select! {
                _ = retried.notified() => {},
                result = &mut refresh => panic!("status read must retry its contended metadata lock: {result:?}"),
            }
        })
        .await
        .expect("status read should encounter a real lock timeout");
        drop(writer);
        tokio::time::timeout(std::time::Duration::from_secs(30), refresh)
            .await
            .expect("status refresh should finish after the writer releases")
            .expect("transient metadata contention must not fail status refresh");
        assert_eq!(
            store
                .rebalance_meta
                .read()
                .await
                .as_ref()
                .expect("metadata must remain present")
                .id,
            id
        );
    }

    #[tokio::test]
    async fn rebalance_status_meta_snapshot_does_not_hold_movement_gate_across_metadata_load() {
        let id = "rebalance-status-lock-outside-load";
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: id.to_string(),
            pool_stats: vec![RebalanceStats::default()],
            ..Default::default()
        })
        .await;
        let ns_lock = store.pools[0]
            .new_ns_lock(crate::disk::RUSTFS_META_BUCKET, REBAL_META_NAME)
            .await
            .expect("metadata lock should be available");
        let writer = ns_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("hold metadata writer");
        let retried = Arc::new(tokio::sync::Notify::new());
        let refresh = super::super::worker::REBALANCE_METADATA_RETRY_PROBE
            .scope(Arc::clone(&retried), store.rebalance_status_meta_snapshot());
        tokio::pin!(refresh);
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::select! {
                _ = retried.notified() => {},
                result = &mut refresh => panic!("status read must retry its contended metadata lock: {result:?}"),
            }
        })
        .await
        .expect("status read should encounter a real lock timeout");

        assert!(
            store.ctx.data_movement_operation_gate().try_read().is_ok(),
            "rebalance_status_meta_snapshot must not hold data_movement_operation_gate write lock across metadata load"
        );
        assert!(
            store.start_gate.try_lock().is_ok(),
            "rebalance_status_meta_snapshot must not hold start_gate across metadata load"
        );

        drop(writer);
        tokio::time::timeout(std::time::Duration::from_secs(30), refresh)
            .await
            .expect("status refresh should finish after the writer releases")
            .expect("transient metadata contention must not fail status refresh");
    }

    #[tokio::test]
    async fn rebalance_stats_save_drains_entries_before_taking_movement_gate() {
        let id = "rebalance-checkpoint-admission";
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: id.to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
        let entry = store.rebalance_run_guard(id, "first entry").await.unwrap();
        let save = store.save_rebalance_stats_for_id(0, super::super::RebalSaveOpt::Stats, id);
        tokio::pin!(save);
        assert!(futures::poll!(&mut save).is_pending());

        // The pending checkpoint must let the first entry finish, but a new entry
        // must not acquire another shared rebalance.bin lock ahead of the writer.
        let movement = store.ctx.data_movement_operation_gate();
        let finish = movement.try_read().expect("checkpoint blocked an admitted entry");
        let later = store.rebalance_run_guard(id, "next entry");
        tokio::pin!(later);
        assert!(futures::poll!(&mut later).is_pending());
        let gate = {
            let mut local = store.rebalance_meta.write().await;
            let meta = local.as_mut().unwrap();
            meta.pool_stats[0].num_objects = 7;
            Arc::clone(&meta.activation_gate)
        };
        assert!(gate.try_read().is_err(), "new readers must queue behind the checkpoint");
        drop(finish);
        drop(entry);

        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            save.await.expect("checkpoint must finish before the next entry");
            let resumed = later.await.expect("entry admission must resume after save");
            resumed.ensure_held("resumed entry").unwrap();
        })
        .await
        .expect("checkpoint or next entry stalled");
        let mut persisted = RebalanceMeta::new();
        persisted.load(Arc::clone(&store.pools[0])).await.unwrap();
        assert_eq!(persisted.id, id);
        assert_eq!(persisted.pool_stats[0].num_objects, 7);
    }

    #[tokio::test]
    async fn rebalance_stats_save_recovers_after_metadata_lock_timeout() {
        let id = "rebalance-stats-lock-retry";
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: id.to_string(),
            pool_stats: vec![RebalanceStats::default()],
            ..Default::default()
        })
        .await;
        store
            .rebalance_meta
            .write()
            .await
            .as_mut()
            .expect("local metadata must exist")
            .pool_stats[0]
            .num_objects = 7;
        let ns_lock = store.pools[0]
            .new_ns_lock(crate::disk::RUSTFS_META_BUCKET, REBAL_META_NAME)
            .await
            .expect("metadata lock should be available");
        let reader = ns_lock
            .get_read_lock(get_lock_acquire_timeout())
            .await
            .expect("hold a migration read fence");
        let retried = Arc::new(tokio::sync::Notify::new());
        let save = super::super::worker::REBALANCE_METADATA_RETRY_PROBE.scope(
            Arc::clone(&retried),
            store.save_rebalance_stats_for_id(0, super::super::RebalSaveOpt::Stats, id),
        );
        tokio::pin!(save);
        tokio::time::timeout(std::time::Duration::from_secs(30), async {
            tokio::select! {
                _ = retried.notified() => {},
                result = &mut save => panic!("stats save must retry its contended metadata lock: {result:?}"),
            }
        })
        .await
        .expect("stats save should encounter a real lock timeout");
        drop(reader);
        tokio::time::timeout(std::time::Duration::from_secs(30), save)
            .await
            .expect("stats save should finish after the migration read fence releases")
            .expect("transient metadata contention must not lose stats");
        let mut persisted = RebalanceMeta::new();
        persisted
            .load(Arc::clone(&store.pools[0]))
            .await
            .expect("persisted stats must be readable");
        assert_eq!(persisted.id, id);
        assert_eq!(persisted.pool_stats[0].num_objects, 7);
    }

    async fn persist_initialized_identity_then_remove_pool_meta(store: &Arc<ECStore>) {
        let deployment_id = store
            .ctx
            .deployment_id()
            .expect("test store should have a deployment identity");
        let mut write_state = PoolMetaWriteState::for_startup(deployment_id, false);
        persist_pool_meta_identity_for_startup(store.pools.clone(), &mut write_state, true)
            .await
            .expect("initialized pool metadata identity should persist");
        *store.pool_meta_save_gate.write().await = write_state;
        // Simulate physical loss; raw deletion of authoritative pool.bin is
        // deliberately rejected by the native metadata mutation guard.
        for pool in &store.pools {
            let (original_identity, _) =
                read_config_no_lock_preserve_empty_with_metadata(pool.clone(), crate::core::pools::POOL_META_IDENTITY_NAME)
                    .await
                    .expect("initialized identity before physical pool metadata loss");
            let metadata_set = pool.get_disks_by_key(POOL_META_NAME);
            let disks = metadata_set.disks.read().await.clone();
            assert!(disks.iter().all(Option::is_some), "metadata-loss fixture requires every replica online");
            for disk in disks.iter().flatten() {
                assert!(disk.is_local(), "metadata-loss fixture requires local disks");
                let metadata = std::path::PathBuf::from(disk.endpoint().get_file_path())
                    .join(crate::disk::RUSTFS_META_BUCKET)
                    .join(POOL_META_NAME);
                tokio::fs::remove_dir_all(&metadata)
                    .await
                    .expect("remove the actual pool metadata shard");
                assert!(
                    !tokio::fs::try_exists(&metadata)
                        .await
                        .expect("inspect physically absent metadata")
                );
            }
            let (identity_after, _) =
                read_config_no_lock_preserve_empty_with_metadata(pool.clone(), crate::core::pools::POOL_META_IDENTITY_NAME)
                    .await
                    .expect("initialized identity survives physical metadata loss");
            assert!(
                identity_after == original_identity,
                "fault injection must preserve the initialized identity bytes"
            );
        }
    }

    async fn assert_activation_locks_released(store: &Arc<ECStore>) {
        let fleet_proof = acquire_pool_activation_fleet_proof(&store.ctx)
            .await
            .expect("fleet proof should remain available");
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            acquire_pool_rebalance_activation_locks(store.pools[0].clone(), fleet_proof),
        )
        .await
        .expect("a rejected activation must release namespace fences promptly")
        .expect("a rejected activation must release both namespace fences");
    }

    #[tokio::test]
    async fn rebalance_stop_wait_probe_matches_run_id() {
        let probe = RebalanceStopWaitProbe::install("rebalance-stop-current");

        observe_rebalance_stop_wait_attempt(Some("rebalance-stop-stale"));
        assert!(!probe.state.attempted.load(std::sync::atomic::Ordering::Acquire));

        observe_rebalance_stop_wait_attempt(Some("rebalance-stop-current"));
        probe.wait_until_attempted().await;
    }

    #[test]
    fn rebalance_stop_classification_checks_identity_and_explicit_intent() {
        let mut meta = RebalanceMeta {
            id: "current".to_string(),
            cancel: Some(tokio_util::sync::CancellationToken::new()),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        ensure_rebalance_worker_active(Some(&meta), "current", "test").expect("active worker");
        meta.cancel.as_ref().unwrap().cancel();
        assert!(
            !matches!(
                ensure_rebalance_worker_active(Some(&meta), "current", "test"),
                Err(Error::OperationCanceled)
            ),
            "a sibling failure is not an operator stop"
        );
        meta.stop_requested = true;
        assert!(matches!(
            ensure_rebalance_worker_active(Some(&meta), "current", "test"),
            Err(Error::OperationCanceled)
        ));
        assert!(
            !matches!(ensure_rebalance_worker_active(Some(&meta), "old", "test"), Err(Error::OperationCanceled)),
            "stale identity remains a failure even during stop"
        );
        assert!(!matches!(
            ensure_rebalance_worker_active(None, "current", "test"),
            Err(Error::OperationCanceled)
        ));
    }

    #[tokio::test]
    async fn rebalance_stop_intent_does_not_survive_replacement_run_reload() {
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: "replacement".to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Completed,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
        let previous_gate = {
            let mut meta = store.rebalance_meta.write().await;
            let meta = meta.as_mut().unwrap();
            meta.id = "previous".to_string();
            meta.stop_requested = true;
            let cancel = tokio_util::sync::CancellationToken::new();
            cancel.cancel();
            meta.cancel = Some(cancel);
            Arc::clone(&meta.activation_gate)
        };
        store.load_rebalance_meta().await.expect("reload replacement run");
        let meta = store.rebalance_meta.read().await;
        let meta = meta.as_ref().unwrap();
        assert_eq!(meta.id, "replacement");
        assert!(!meta.stop_requested);
        assert!(meta.cancel.is_none());
        assert!(!Arc::ptr_eq(&previous_gate, &meta.activation_gate));
    }

    #[tokio::test]
    async fn cancel_rebalance_admission_is_id_checked_and_idempotent() {
        let rebalance_id = "rebalance-admission-current";
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: rebalance_id.to_string(),
            percent_free_goal: 1.0,
            cancel: Some(cancel.clone()),
            pool_stats: vec![RebalanceStats {
                participating: true,
                init_capacity: 100,
                info: RebalanceInfo {
                    start_time: Some(OffsetDateTime::now_utc()),
                    status: RebalStatus::Started,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;

        let error = store
            .cancel_rebalance_admission_for_id("rebalance-admission-replacement")
            .await
            .expect_err("a stale admin stop must not cancel the current run");
        assert!(error.to_string().contains("expected rebalance-admission-replacement"));
        assert!(!cancel.is_cancelled());

        store
            .cancel_rebalance_admission_for_id(rebalance_id)
            .await
            .expect("the current run admission should close");
        store
            .cancel_rebalance_admission_for_id(rebalance_id)
            .await
            .expect("retrying admission cancellation should be idempotent");
        assert!(cancel.is_cancelled());
        let err = store
            .update_pool_stats_batch_for_rebalance(0, "bucket".to_string(), &[&FileInfo::default()], rebalance_id)
            .await
            .expect_err("stop racing with a final stats update must cancel that update");
        assert!(matches!(err, Error::OperationCanceled), "operator stop lost its cancellation type: {err}");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_stop_returns_a_concurrent_terminal_checkpoint_instead_of_local_intent() {
        let id = Uuid::new_v4().to_string();
        let mut run = RebalanceMeta {
            id: id.clone(),
            pool_stats: vec![RebalanceStats::default(), RebalanceStats::default()],
            ..Default::default()
        };
        run.pool_stats[0].participating = true;
        run.pool_stats[0].info.status = RebalStatus::Started;
        let (_dirs, store, peer) =
            crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(Some(run.clone())).await;
        let reader = run.activation_gate.read().await;
        assert!(store.cancel_rebalance_admission_for_id(&id).await.unwrap());
        let probe = RebalanceStopWaitProbe::install(&id);
        let mut stopping = store.stop_rebalance_pending_peers(&id, OffsetDateTime::now_utc());
        tokio::select! {
            () = probe.wait_until_attempted() => {}
            _ = &mut stopping => panic!("the stop bypassed the active reader"),
        }

        // The peer reaches a terminal failure while the local stop drains.
        // No pending receipt may be invented for a pool that already failed.
        run.pool_stats[0].info.status = RebalStatus::Failed;
        run.pool_stats[0].info.end_time = Some(OffsetDateTime::now_utc());
        run.pool_stats[0].bytes = 73;
        peer.save_rebalance_meta_for_id_with_merge(peer.pools[0].clone(), &run, "final peer checkpoint", &id)
            .await
            .expect("commit the terminal peer checkpoint");
        drop(reader);
        let committed = stopping.await.expect("complete the stop").expect("return the committed run");
        let durable = RebalanceMeta::read_admin_snapshot(&peer).await.unwrap().unwrap();
        for observed in [committed, durable] {
            assert_eq!(observed.id, id);
            assert_eq!(observed.pool_stats[0].bytes, 73);
            assert_eq!(observed.pool_stats[0].info.status, RebalStatus::Failed);
            assert!(observed.stop_propagation_snapshot().unwrap().is_none());
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_stop_waits_for_durable_peer_and_reload_confirmations() {
        let generation = Uuid::new_v4().to_string();
        let id = generation.as_str();
        let started = OffsetDateTime::now_utc();
        let (_dirs, store, peer) =
            crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(Some(RebalanceMeta {
                id: id.to_owned(),
                pool_stats: vec![
                    RebalanceStats {
                        participating: true,
                        info: RebalanceInfo {
                            status: RebalStatus::Started,
                            start_time: Some(started),
                            ..Default::default()
                        },
                        ..Default::default()
                    },
                    RebalanceStats::default(),
                ],
                ..Default::default()
            }))
            .await;
        assert!(store.cancel_rebalance_admission_for_id(id).await.unwrap());
        let committed = store
            .stop_rebalance_pending_peers(id, started)
            .await
            .expect("commit the local stop")
            .expect("return the committed generation");
        let pending = RebalanceMeta::read_admin_snapshot(&store).await.unwrap().unwrap();
        assert_eq!(committed.id, pending.id);
        assert_eq!(committed.stopped_at, pending.stopped_at);
        assert_eq!(
            committed.stop_propagation_snapshot().unwrap(),
            pending.stop_propagation_snapshot().unwrap()
        );
        assert_eq!(pending.pool_stats[0].info.status, RebalStatus::Stopped);
        let receipt = pending.stop_propagation_snapshot().unwrap().unwrap();
        assert_eq!(receipt.stop_attempt_at, Some(started));
        assert!(receipt.terminal_reload_attempt_at.is_none());
        assert!(!pending.has_terminal_topology());
        peer.load_rebalance_meta().await.unwrap();
        next_noop(&peer);
        let blocked = peer
            .init_rebalance_start_for_request(Uuid::new_v4(), Some(id.to_owned()), maintenance_lease(&peer, false))
            .await;
        assert!(matches!(blocked, Err(Error::RebalanceAlreadyRunning)));

        let mut update = RebalanceStopPropagationRecord {
            stop_attempt_at: Some(started),
            stop_failures: vec!["peer stop timeout".to_owned()],
            terminal_reload_attempt_at: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        store.record_rebalance_stop_propagation(id, update.clone()).await.unwrap();
        // A delayed ordinary stop cannot discard a prior failed acknowledgement.
        store.stop_rebalance_for_id(Some(id)).await.unwrap();
        let failed = RebalanceMeta::read_admin_snapshot(&store).await.unwrap().unwrap();
        assert_eq!(failed.stop_propagation_snapshot().unwrap(), Some(update.clone()));
        update.stop_failures.clear();
        update.terminal_reload_failures.push("peer reload timeout".to_owned());
        store.record_rebalance_stop_propagation(id, update.clone()).await.unwrap();
        let reloading = RebalanceMeta::read_admin_snapshot(&store).await.unwrap().unwrap();
        assert_eq!(reloading.stop_propagation_snapshot().unwrap(), Some(update.clone()));
        assert!(!reloading.has_terminal_topology());

        let stale = update.clone();
        update.terminal_reload_failures.clear();
        update.terminal_reload_attempt_at = Some(OffsetDateTime::now_utc());
        assert!(
            store
                .record_rebalance_stop_propagation("wrong-generation", update.clone())
                .await
                .is_err()
        );
        assert_eq!(
            RebalanceMeta::read_admin_snapshot(&store)
                .await
                .unwrap()
                .unwrap()
                .stop_propagation_snapshot()
                .unwrap(),
            Some(stale.clone())
        );
        store.record_rebalance_stop_propagation(id, update.clone()).await.unwrap();
        store.record_rebalance_stop_propagation(id, stale).await.unwrap();
        let confirmed = RebalanceMeta::read_admin_snapshot(&store).await.unwrap().unwrap();
        assert!(confirmed.has_terminal_topology());
        assert_eq!(confirmed.stop_propagation_snapshot().unwrap(), Some(update.clone()));
        assert_eq!(confirmed.stopped_at, pending.stopped_at);

        // The peer still caches an earlier pending receipt. A late stop must
        // return the merged confirmation, not the stale local proposal.
        let delayed = peer
            .stop_rebalance_pending_peers(id, OffsetDateTime::now_utc())
            .await
            .expect("merge the delayed cancellation")
            .expect("return the committed confirmation");
        assert_eq!(delayed.stop_propagation_snapshot().unwrap(), Some(update.clone()));
        assert!(delayed.has_terminal_topology());

        // Only the durable record under the activation fence decides whether rollover is safe.
        next_noop(&peer);
        let successor = peer.init_rebalance_start(Vec::new()).await.unwrap();
        assert_ne!(successor, id);
        assert!(store.stop_rebalance_pending_peers(id, started).await.is_err());
        assert!(store.record_rebalance_stop_propagation(id, update).await.is_err());
        assert_eq!(RebalanceMeta::read_admin_snapshot(&peer).await.unwrap().unwrap().id, successor);
    }

    #[tokio::test]
    async fn prepare_rebalance_stop_preserves_intent_when_worker_stops_before_reload() {
        let id = "stop-worker-before-reload";
        let cancel = tokio_util::sync::CancellationToken::new();
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: id.to_string(),
            cancel: Some(cancel.clone()),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Stopped,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
        let gate = {
            let mut meta = store.rebalance_meta.write().await;
            let meta = meta.as_mut().expect("local rebalance metadata");
            meta.pool_stats[0].info.status = RebalStatus::Started;
            Arc::clone(&meta.activation_gate)
        };
        assert_eq!(
            store.prepare_rebalance_stop().await.expect("prepare the same run stop"),
            Some(id.to_string())
        );
        {
            let meta = store.rebalance_meta.read().await;
            let meta = meta.as_ref().expect("reloaded stop target");
            assert!(Arc::ptr_eq(&gate, &meta.activation_gate), "reload must retain the drained run's gate");
            assert!(meta.cancel.as_ref().is_some_and(|token| token.is_cancelled()));
        }
        store
            .stop_rebalance_for_id(Some(id))
            .await
            .expect("finish the stop after the worker's terminal event");
        store
            .load_rebalance_meta()
            .await
            .expect("reload the acknowledged durable stop");
        let meta = store.rebalance_meta.read().await;
        let meta = meta.as_ref().expect("durable stopped metadata");
        assert!(meta.stopped_at.is_some(), "a successful stop must retain its durable timestamp");
        assert_eq!(meta.pool_stats[0].info.status, RebalStatus::Stopped);
    }

    async fn assert_rebalance_plan_after_snapshot(cached_per_set: [usize; 2]) {
        use crate::data_usage::{DATA_USAGE_CACHE_NAME, DATA_USAGE_ROOT, load_data_usage_cache};
        use crate::disk::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};
        use crate::object_api::PutObjReader;
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::{ObjectIO, ObjectOperations};
        use rustfs_data_usage::DataUsageEntry;

        const OBJECT_SIZE: usize = 256 * 1024;
        const LIVE_PER_SET: [usize; 2] = [3, 2];
        let (_dirs, store, _) = crate::services::rebalance::test_two_pool_stores_with_three_drive_sets().await;
        let bucket = format!("rebalance-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let buckets = [bucket.clone()];
        for (pool_idx, pool) in store.pools.iter().enumerate() {
            let cached = cached_per_set[pool_idx];
            let live = LIVE_PER_SET[pool_idx];
            let encoded = rmp_serde::to_vec_named(&serde_json::json!({
                "info": {
                    "name": DATA_USAGE_ROOT,
                    "next_cycle": 1,
                    "last_update": std::time::SystemTime::now(),
                    "skip_healing": false,
                    "snapshot_complete": true,
                },
                "cache": {
                    (DATA_USAGE_ROOT): DataUsageEntry {
                        children: [bucket.clone()].into_iter().collect(),
                        ..Default::default()
                    },
                    (bucket.as_str()): DataUsageEntry {
                        size: cached * OBJECT_SIZE,
                        objects: cached,
                        versions: cached,
                        ..Default::default()
                    },
                },
            }))
            .expect("encode complete scanner cache");

            for set in &pool.disk_set {
                let keys = (0..256)
                    .map(|idx| format!("pool-{pool_idx}-{idx}"))
                    .filter(|key| Arc::ptr_eq(set, &pool.get_disks_by_key(key)))
                    .take(cached.max(live))
                    .collect::<Vec<_>>();
                assert_eq!(keys.len(), cached.max(live));
                let put = async |key: &str| {
                    let mut reader = PutObjReader::from_vec(vec![0x37; OBJECT_SIZE]);
                    set.put_object(&bucket, key, &mut reader, &ObjectOptions::default())
                        .await
                        .expect("write object to its owning set");
                };
                for key in keys.iter().take(cached) {
                    put(key).await;
                }
                set.put_object(
                    RUSTFS_META_BUCKET,
                    &format!("{BUCKET_META_PREFIX}/{DATA_USAGE_CACHE_NAME}"),
                    &mut PutObjReader::from_vec(encoded.clone()),
                    &ObjectOptions::default(),
                )
                .await
                .expect("persist complete scanner cache");
                for key in keys.iter().skip(cached) {
                    put(key).await;
                }
                for key in keys.iter().skip(live) {
                    set.delete_object(&bucket, key, ObjectOptions::default())
                        .await
                        .expect("delete object after the scan");
                }
                let snapshot = load_data_usage_cache(set.as_ref(), DATA_USAGE_CACHE_NAME)
                    .await
                    .expect("read the original scanner snapshot")
                    .dui(DATA_USAGE_ROOT, &buckets);
                assert!(snapshot.is_complete_bucket_usage_snapshot());
                assert_eq!(snapshot.objects_total_size, u64::try_from(cached * OBJECT_SIZE).expect("cached bytes"));
            }
        }

        let mut storage = StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await;
        for disk in &mut storage.disks {
            disk.total_space = 8 * 1024 * 1024;
            disk.available_space = disk.total_space;
            disk.used_space = 0;
        }
        let stats = store
            .plan_rebalance_disk_stats(&buckets, &storage)
            .await
            .expect("plan from the current contents of both pools")
            .stats;
        let mut meta = RebalanceMeta {
            pool_stats: stats
                .iter()
                .map(|stat| RebalanceStats {
                    init_free_space: stat.available_space,
                    init_capacity: stat.total_space,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let pool_meta = store.pool_meta.read().await;
        select_rebalance_sources(&mut meta, &pool_meta, OffsetDateTime::now_utc());
        let [source, target] = meta.pool_stats.as_slice() else {
            panic!("expected two pools");
        };
        assert_eq!(source.info.status, RebalStatus::Started);
        assert_eq!(target.info.status, RebalStatus::None);

        // Two three-drive sets per pool. Six versus four live objects require
        // moving one 256 KiB object (384 KiB at EC:1 plus 4 KiB metadata).
        const POOL_BYTES: u64 = 48 * 1024 * 1024;
        const OBJECT_BYTES: u64 = 388 * 1024;
        assert_eq!(source.init_free_space, POOL_BYTES - 6 * OBJECT_BYTES);
        assert_eq!(target.init_free_space, POOL_BYTES - 4 * OBJECT_BYTES);
        let expected_goal = (POOL_BYTES - 5 * OBJECT_BYTES) as f64 / POOL_BYTES as f64;
        assert!((meta.percent_free_goal - expected_goal).abs() < f64::EPSILON);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_planning_corrects_inverted_nonzero_snapshots() {
        assert_rebalance_plan_after_snapshot([1, 2]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_planning_counts_destination_writes_with_mixed_zero_and_nonzero_snapshots() {
        assert_rebalance_plan_after_snapshot([0, 1]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_planning_excludes_deletions_after_nonzero_snapshots() {
        assert_rebalance_plan_after_snapshot([3, 4]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_planning_detects_imbalance_after_equal_nonzero_snapshots() {
        assert_rebalance_plan_after_snapshot([1, 1]).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_planning_checks_empty_usage_snapshots_for_new_objects() {
        use crate::data_usage::{DATA_USAGE_CACHE_NAME, DATA_USAGE_ROOT};
        use crate::disk::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO;
        use rustfs_data_usage::{DataUsageCache, DataUsageEntry};

        let (_dirs, store, _) = crate::services::rebalance::test_two_pool_stores_with_three_drive_sets().await;
        let bucket = format!("rebalance-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let buckets = [bucket.clone()];
        let empty_entry = DataUsageEntry::default();
        let root_entry = DataUsageEntry {
            children: [bucket.clone()].into_iter().collect(),
            ..Default::default()
        };
        let encoded = rmp_serde::to_vec_named(&serde_json::json!({
            "info": {
                "name": DATA_USAGE_ROOT,
                "next_cycle": 1,
                "last_update": std::time::SystemTime::now(),
                "skip_healing": false,
                "snapshot_complete": true,
            },
            "cache": {
                (DATA_USAGE_ROOT): root_entry,
                (bucket.as_str()): empty_entry,
            },
        }))
        .expect("encode complete empty scanner cache");
        let cache = DataUsageCache::unmarshal(&encoded).expect("decode scanner cache");
        let initial_usage = cache.dui(DATA_USAGE_ROOT, &buckets);
        assert!(initial_usage.is_complete_bucket_usage_snapshot());
        assert_eq!(initial_usage.objects_total_count, 0);
        for pool in &store.pools {
            for set in &pool.disk_set {
                set.put_object(
                    RUSTFS_META_BUCKET,
                    &format!("{BUCKET_META_PREFIX}/{DATA_USAGE_CACHE_NAME}"),
                    &mut PutObjReader::from_vec(encoded.clone()),
                    &ObjectOptions::default(),
                )
                .await
                .expect("persist empty cache");
            }
        }

        // An appended pool can have no volume for a bucket that already
        // exists on the original pool.
        for set in &store.pools[1].disk_set {
            for disk in set.disk_inventory().await.into_iter().flatten() {
                disk.delete_volume(&bucket, false)
                    .await
                    .expect("make the target volume absent");
            }
        }

        let storage = StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await;
        let stats = store
            .plan_rebalance_disk_stats(&buckets, &storage)
            .await
            .expect("established empty volumes and absent volumes both report zero use")
            .stats;
        validate_rebalance_disk_stats_coverage(&stats, &PoolMeta::default()).expect("both empty pools should report capacity");
        assert!(stats.iter().all(|pool| pool.total_space == pool.available_space));

        let body = vec![0x37; 256 * 1024];
        store.pools[0]
            .put_object(
                &bucket,
                "written-after-scan",
                &mut PutObjReader::from_vec(body),
                &ObjectOptions::default(),
            )
            .await
            .expect("write object to the original pool after the scan");
        let source_set = store.pools[0].get_disks_by_key("written-after-scan");
        source_set.disks.write().await[0] = None;
        let stats = store
            .plan_rebalance_disk_stats(&buckets, &storage)
            .await
            .expect("the source set still has read quorum")
            .stats;
        let [source, target] = stats.as_slice() else {
            panic!("expected exactly two pools");
        };
        assert!(source.available_space < source.total_space, "the source must include the post-scan write");
        assert_eq!(target.available_space, target.total_space, "the target is still empty");

        let pool_meta = store.pool_meta.read().await;
        let mut rebalance = RebalanceMeta {
            pool_stats: stats
                .iter()
                .map(|pool| RebalanceStats {
                    init_free_space: pool.available_space,
                    init_capacity: pool.total_space,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        select_rebalance_sources(&mut rebalance, &pool_meta, OffsetDateTime::now_utc());
        assert_eq!(rebalance.pool_stats[0].info.status, RebalStatus::Started);
        assert_eq!(rebalance.pool_stats[1].info.status, RebalStatus::None);
        drop(pool_meta);

        let target_disks = store.pools[1].disk_set[0].disk_inventory().await;
        target_disks[0]
            .as_ref()
            .expect("target disk")
            .make_volume(&bucket)
            .await
            .expect("restore one target volume");
        assert!(
            matches!(store.plan_rebalance_disk_stats(&buckets, &storage).await, Err(Error::ErasureReadQuorum)),
            "aggregate missing is inconclusive when another reader's volume exists"
        );

        let status = store.sample_rebalance_disk_stats(&buckets, &storage).await;
        assert_eq!(status[1].available_space, status[1].total_space);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_planning_fails_closed_when_usage_cache_is_missing_and_online_disks_below_quorum() {
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};

        let (_dirs, store, _) = crate::services::rebalance::test_two_pool_stores_with_three_drive_sets().await;
        let bucket = format!("rebalance-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let buckets = [bucket];
        let storage = StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await;

        // With no usage cache persisted yet, losing read quorum on a set must
        // fail closed rather than reporting zero owned bytes.
        {
            let mut disks = store.pools[1].disk_set[0].disks.write().await;
            disks[1] = None;
            disks[2] = None;
        }
        assert!(
            matches!(store.plan_rebalance_disk_stats(&buckets, &storage).await, Err(Error::ErasureReadQuorum)),
            "sub-quorum online drives without a usage cache must fail closed"
        );

        // Zero online drives must also fail closed when verifying activation stats.
        store.pools[1].disk_set[0].disks.write().await[0] = None;
        assert!(
            matches!(store.plan_rebalance_disk_stats(&buckets, &storage).await, Err(Error::ErasureReadQuorum)),
            "zero online drives without a usage cache must fail closed"
        );

        // Status sampling stays best-effort without failing activation.
        let status = store.sample_rebalance_disk_stats(&buckets, &storage).await;
        assert_eq!(status[1].available_space, status[1].total_space);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_planning_fails_closed_when_usage_cache_is_missing_or_incomplete_and_volume_presence_is_inconclusive() {
        use crate::data_usage::{DATA_USAGE_CACHE_NAME, DATA_USAGE_ROOT};
        use crate::disk::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO;
        use rustfs_data_usage::{DataUsageCache, DataUsageEntry};

        let (_dirs, store, _) = crate::services::rebalance::test_two_pool_stores_with_three_drive_sets().await;
        let bucket = format!("rebalance-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let buckets = [bucket.clone()];
        let storage = StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await;

        let target_disks = store.pools[1].disk_set[0].disk_inventory().await;
        for disk in target_disks.iter().skip(1).flatten() {
            disk.delete_volume(&bucket, false)
                .await
                .expect("remove volume on two of three target drives");
        }

        // Missing cache + VolumeNotFound from listing while one drive still holds the volume.
        assert!(
            matches!(store.plan_rebalance_disk_stats(&buckets, &storage).await, Err(Error::ErasureReadQuorum)),
            "missing cache with inconclusive volume presence must fail closed"
        );

        // Persist an incomplete usage snapshot and verify it still fails closed.
        let empty_entry = DataUsageEntry::default();
        let root_entry = DataUsageEntry {
            children: [bucket.clone()].into_iter().collect(),
            ..Default::default()
        };
        let encoded = rmp_serde::to_vec_named(&serde_json::json!({
            "info": {
                "name": DATA_USAGE_ROOT,
                "next_cycle": 1,
                "last_update": std::time::SystemTime::now(),
                "skip_healing": false,
                "snapshot_complete": false,
            },
            "cache": {
                (DATA_USAGE_ROOT): root_entry,
                (bucket.as_str()): empty_entry,
            },
        }))
        .expect("encode incomplete scanner cache");
        let cache = DataUsageCache::unmarshal(&encoded).expect("decode incomplete scanner cache");
        assert!(!cache.dui(DATA_USAGE_ROOT, &buckets).is_complete_bucket_usage_snapshot());
        for pool in &store.pools {
            for set in &pool.disk_set {
                set.put_object(
                    RUSTFS_META_BUCKET,
                    &format!("{BUCKET_META_PREFIX}/{DATA_USAGE_CACHE_NAME}"),
                    &mut PutObjReader::from_vec(encoded.clone()),
                    &ObjectOptions::default(),
                )
                .await
                .expect("persist incomplete cache");
            }
        }
        assert!(
            matches!(store.plan_rebalance_disk_stats(&buckets, &storage).await, Err(Error::ErasureReadQuorum)),
            "incomplete cache with inconclusive volume presence must fail closed"
        );

        // Once the volume is absent on all target drives, activation verification succeeds.
        target_disks[0]
            .as_ref()
            .expect("remaining target disk")
            .delete_volume(&bucket, false)
            .await
            .expect("remove remaining target volume");
        let stats = store
            .plan_rebalance_disk_stats(&buckets, &storage)
            .await
            .expect("absent volume across all target drives confirms zero usage")
            .stats;
        assert!(stats.iter().all(|pool| pool.total_space == pool.available_space));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_rejects_usage_collected_before_a_movement_transition() {
        let previous_run = RebalanceMeta {
            id: "completed-before-usage-preparation".to_owned(),
            stopped_at: Some(OffsetDateTime::UNIX_EPOCH),
            pool_stats: vec![RebalanceStats::default(); 2],
            ..Default::default()
        };
        let previous_id = previous_run.id.clone();
        let (_dirs, store, _) = crate::services::rebalance::test_two_pool_stores(Some(previous_run)).await;
        let expected_epoch = store.ctx.data_movement_operation_epoch();
        {
            let gate = store.ctx.data_movement_operation_gate();
            let _guard = gate.write().await;
            store.ctx.advance_data_movement_operation_epoch();
        }
        let disk_stats = [50, 100]
            .map(|available_space| DiskStat {
                total_space: 100,
                available_space,
            })
            .to_vec();
        assert!(matches!(
            store
                .init_rebalance_start_with_plan(Vec::new(), RebalancePlan::from_stats(disk_stats), expected_epoch, None)
                .await,
            Err(Error::PreconditionFailed)
        ));
        assert_eq!(store.current_rebalance_id().await.as_deref(), Some(previous_id.as_str()));
        let mut persisted = RebalanceMeta::new();
        persisted
            .load(Arc::clone(&store.pools[0]))
            .await
            .expect("read the earlier completed run");
        assert_eq!(persisted.id, previous_id);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn equal_free_ratio_admin_no_participant_rebalance_succeeds_and_persists_terminal_generation_after_restart() {
        let (_temp_dirs, store, restarted) =
            crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        let movement_floor = OffsetDateTime::from_unix_timestamp(4_100_000_000).expect("future test timestamp should be valid");
        *store.rebalance_meta.write().await = Some(RebalanceMeta {
            id: "previous-terminal-rebalance".to_string(),
            stopped_at: Some(movement_floor),
            ..Default::default()
        });
        set_rebalance_disk_stats_override_for_test(
            store.id,
            vec![
                DiskStat {
                    total_space: 100,
                    available_space: 50,
                },
                DiskStat {
                    total_space: 100,
                    available_space: 50,
                },
            ],
        );

        let rebalance_id = store
            .init_and_start_rebalance(vec!["equal-ratio-no-op".to_string()])
            .await
            .expect("equal free ratio admin rebalance should succeed as a terminal no-op");
        let stopped_at = {
            let local = store.rebalance_meta.read().await;
            let local = local.as_ref().expect("no-op rebalance metadata should remain available");
            assert_eq!(local.id, rebalance_id);
            assert!(local.pool_stats.iter().all(|pool_stat| !pool_stat.participating));
            let stopped_at = local.stopped_at.expect("no-op rebalance must persist a terminal timestamp");
            assert_eq!(stopped_at, movement_floor + time::Duration::nanoseconds(1));
            stopped_at
        };

        let stopped_generation =
            u64::try_from(stopped_at.unix_timestamp_nanos()).expect("terminal timestamp should map to scanner generation");
        let live_status = store.scanner_data_movement_pause_status().await;
        assert!(!live_status.paused);
        assert_eq!(live_status.movement_generation, stopped_generation);

        restarted
            .load_rebalance_meta()
            .await
            .expect("restarted store should load the persisted no-op rebalance metadata");
        let status = restarted.scanner_data_movement_pause_status().await;

        assert!(!status.paused);
        assert_eq!(status.movement_generation, stopped_generation);
        assert_eq!(restarted.scanner_data_movement_generation(), stopped_generation);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_activation_rejects_initialized_cluster_with_all_pool_meta_missing() {
        let (_temp_dirs, store, _other_store) = crate::services::rebalance::test_two_pool_stores(None).await;
        persist_initialized_identity_then_remove_pool_meta(&store).await;
        set_rebalance_disk_stats_override_for_test(
            store.id,
            vec![
                DiskStat {
                    total_space: 100,
                    available_space: 0,
                },
                DiskStat {
                    total_space: 100,
                    available_space: 100,
                },
            ],
        );

        let err = store
            .init_rebalance_start(vec!["missing-pool-meta".to_string()])
            .await
            .expect_err("rebalance activation must fail closed when every pool.bin is missing");
        assert!(err.to_string().contains("initialized cluster identity exists"));
        store
            .ensure_pool_meta_side_effects_safe("rebalance activation after missing pool metadata")
            .await
            .expect_err("the missing metadata observation must latch the shared runtime gate");

        let mut persisted = RebalanceMeta::new();
        assert!(
            matches!(persisted.load(store.pools[0].clone()).await, Err(Error::ConfigNotFound)),
            "rejected activation must not create rebalance metadata"
        );
        assert_activation_locks_released(&store).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_worker_rejects_initialized_cluster_with_all_pool_meta_missing() {
        let rebalance_id = "missing-pool-meta-worker";
        let active = RebalanceMeta {
            id: rebalance_id.to_string(),
            percent_free_goal: 0.5,
            pool_stats: vec![
                RebalanceStats {
                    participating: true,
                    init_capacity: 100,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats {
                    participating: true,
                    init_capacity: 100,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (_temp_dirs, store, _other_store) = crate::services::rebalance::test_two_pool_stores(Some(active)).await;
        persist_initialized_identity_then_remove_pool_meta(&store).await;

        let err = match store
            .fence_rebalance_worker_activation(store.pools[0].clone(), rebalance_id)
            .await
        {
            Ok(_) => panic!("worker activation must not return a fence when every pool.bin is missing"),
            Err(err) => err,
        };
        assert!(err.to_string().contains("initialized cluster identity exists"));
        store
            .ensure_pool_meta_side_effects_safe("rebalance worker after missing pool metadata")
            .await
            .expect_err("worker validation must latch the shared runtime gate");
        assert_activation_locks_released(&store).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_init_missing_fleet_proof_preserves_metadata_and_rechecks_competing_run() {
        let previous_id = "completed-before-capability-refresh";
        let terminal = RebalanceMeta {
            id: previous_id.to_string(),
            stopped_at: Some(OffsetDateTime::now_utc()),
            pool_stats: vec![RebalanceStats::default(); 2],
            ..Default::default()
        };
        let (_temp_dirs, store, competing_store) = crate::services::rebalance::test_two_pool_stores(Some(terminal.clone())).await;
        let disk_stats = vec![
            DiskStat {
                total_space: 100,
                available_space: 0,
            },
            DiskStat {
                total_space: 100,
                available_space: 100,
            },
        ];
        let initial_epoch = store.ctx.data_movement_operation_epoch();
        let proof_guard = crate::services::notification_sys::without_cross_pool_fence_fleet_proof_for_test();
        set_rebalance_disk_stats_override_for_test(store.id, disk_stats.clone());
        let err = store
            .init_rebalance_start(vec!["waiting-request".to_string()])
            .await
            .expect_err("initialization must fail closed while the live proof is missing");
        assert!(
            err.to_string()
                .contains("pool activation requires a live fleet capability proof")
        );
        assert!(
            crate::core::pools::is_pool_activation_fleet_proof_error(&err),
            "the admin handler retries init only on this error shape: {err}"
        );
        assert_eq!(store.ctx.data_movement_operation_epoch(), initial_epoch);
        {
            let local = store.rebalance_meta.read().await;
            let local = local.as_ref().expect("failed initialization must preserve the previous run");
            assert_eq!(local.id, previous_id);
            assert_eq!(local.stopped_at, terminal.stopped_at);
            assert!(local.cancel.is_none(), "failed initialization must not start a worker");
        }
        let mut persisted = RebalanceMeta::new();
        persisted
            .load(store.pools[0].clone())
            .await
            .expect("failed initialization must leave durable metadata readable");
        assert_eq!(persisted.id, previous_id);
        assert_eq!(persisted.stopped_at, terminal.stopped_at);

        drop(proof_guard);
        set_rebalance_disk_stats_override_for_test(competing_store.id, disk_stats.clone());
        let winning_id = competing_store
            .init_rebalance_start(vec!["winning-request".to_string()])
            .await
            .expect("a ready request must be able to initialize one run after the failed attempt");
        assert_ne!(winning_id, previous_id);

        // The waiting request still holds its old local snapshot. Its retry must
        // recheck durable state under the activation locks before publishing.
        set_rebalance_disk_stats_override_for_test(store.id, disk_stats);
        let remote_conflict = store
            .init_rebalance_start(vec!["waiting-request".to_string()])
            .await
            .expect_err("the waiting request must not replace a durable competing run");
        assert!(
            matches!(
                crate::data_movement::data_movement_stage_source(&remote_conflict),
                Some(Error::RebalanceAlreadyRunning)
            ),
            "the save-stage error must retain the typed competing-run conflict: {remote_conflict:?}"
        );
        let local_conflict = competing_store
            .init_rebalance_start(vec!["another-request".to_string()])
            .await
            .expect_err("a local retry must not replace its active run");
        assert!(
            matches!(local_conflict, Error::RebalanceAlreadyRunning),
            "the local admission check must report the competing-run conflict: {local_conflict:?}"
        );
        persisted
            .load(store.pools[0].clone())
            .await
            .expect("the competing run must remain durable after both rejected retries");
        assert_eq!(persisted.id, winning_id);
        assert_eq!(persisted.pool_stats[0].buckets, vec!["winning-request".to_string()]);
        assert_eq!(
            store
                .rebalance_meta
                .read()
                .await
                .as_ref()
                .expect("old local run must survive")
                .id,
            previous_id
        );
        assert_eq!(store.ctx.data_movement_operation_epoch(), initial_epoch + 1);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_worker_skips_terminal_metadata_without_fleet_proof() {
        let rebalance_id = "terminal-metadata-without-proof";
        let completed = RebalanceMeta {
            id: rebalance_id.to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Completed,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        let (_temp_dirs, store, _other_store) = crate::services::rebalance::test_two_pool_stores(Some(completed)).await;
        let _proof_guard = crate::services::notification_sys::without_cross_pool_fence_fleet_proof_for_test();

        let activation = store
            .fence_rebalance_worker_activation(store.pools[0].clone(), rebalance_id)
            .await
            .expect("terminal metadata should not require a fleet proof");
        assert!(matches!(activation, RebalanceWorkerActivationFence::NotStartedTerminal));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_worker_still_requires_fleet_proof_for_active_metadata() {
        let rebalance_id = "active-metadata-without-proof";
        let active = RebalanceMeta {
            id: rebalance_id.to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        let (_temp_dirs, store, _other_store) = crate::services::rebalance::test_two_pool_stores(Some(active)).await;
        let _proof_guard = crate::services::notification_sys::without_cross_pool_fence_fleet_proof_for_test();

        let err = match store
            .fence_rebalance_worker_activation(store.pools[0].clone(), rebalance_id)
            .await
        {
            Ok(_) => panic!("active metadata must not be admitted without a fleet proof"),
            Err(err) => err,
        };
        assert!(
            err.to_string()
                .contains("pool activation requires a live fleet capability proof")
        );
    }

    async fn assert_worker_write_upgrade_revalidates_durable_state(change: &str) {
        let rebalance_id = "rebalance-worker-write-upgrade";
        let active = RebalanceMeta {
            id: rebalance_id.to_string(),
            percent_free_goal: 0.5,
            pool_stats: vec![
                RebalanceStats {
                    participating: true,
                    init_capacity: 100,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats::default(),
            ],
            ..Default::default()
        };
        let (_temp_dirs, store, peer) =
            crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(Some(active.clone())).await;
        let arrived = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let worker = Arc::clone(&store);
        let mut tasks = tokio::task::JoinSet::new();
        tasks.spawn(
            super::super::runtime::REBALANCE_WORKER_WRITE_UPGRADE_BARRIER
                .scope((Arc::clone(&arrived), Arc::clone(&release)), async move {
                    worker.start_rebalance_for_id(rebalance_id).await
                }),
        );
        tokio::time::timeout(std::time::Duration::from_secs(30), arrived.notified())
            .await
            .expect("empty-queue activation must release its read fences before requesting write authority");

        let mut changed = active.clone();
        match change {
            "stopped" => {
                changed.stopped_at = Some(OffsetDateTime::now_utc());
                changed.pool_stats[0].info.status = RebalStatus::Stopped;
            }
            "replaced" => changed.id = "replacement-rebalance-run".to_string(),
            "decommission" => {
                let mut pool_meta = peer.pool_meta.read().await.clone();
                pool_meta.pools[0].decommission = Some(crate::core::pools::PoolDecommissionInfo {
                    start_time: Some(OffsetDateTime::now_utc()),
                    ..Default::default()
                });
                pool_meta
                    .save(peer.pools.clone())
                    .await
                    .expect("a competing pool metadata writer must acquire the released pool fence");
            }
            _ => panic!("unknown durable state transition"),
        }
        changed
            .save_with_opts(
                peer.pools[0].clone(),
                ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("a competing run writer must acquire the released rebalance fence");
        release.notify_one();
        let result = tokio::time::timeout(std::time::Duration::from_secs(30), tasks.join_next())
            .await
            .expect("activation must finish after the durable transition")
            .expect("activation task must be tracked")
            .expect("activation must not panic");
        match change {
            "stopped" => result.expect("a durably stopped run must become an activation no-op"),
            "replaced" => assert!(
                result
                    .expect_err("a replaced run must reject stale activation")
                    .to_string()
                    .contains("expected"),
            ),
            "decommission" => assert!(matches!(result, Err(Error::DecommissionAlreadyRunning))),
            _ => unreachable!(),
        }
        let mut persisted = RebalanceMeta::new();
        persisted
            .load(peer.pools[0].clone())
            .await
            .expect("the competing durable state must remain readable");
        assert_eq!(persisted.id, changed.id, "activation must not overwrite the run identity");
        assert_eq!(persisted.stopped_at, changed.stopped_at, "activation must not overwrite the stop marker");
        assert_eq!(persisted.pool_stats[0].info.status, changed.pool_stats[0].info.status);
        assert!(
            store
                .rebalance_meta
                .read()
                .await
                .as_ref()
                .expect("local metadata must remain present")
                .cancel
                .is_none(),
            "rejected activation must not install a worker token",
        );
        assert_activation_locks_released(&store).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_worker_write_upgrade_rechecks_stop() {
        assert_worker_write_upgrade_revalidates_durable_state("stopped").await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_worker_write_upgrade_rechecks_run_identity() {
        assert_worker_write_upgrade_revalidates_durable_state("replaced").await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_worker_write_upgrade_rechecks_decommission() {
        assert_worker_write_upgrade_revalidates_durable_state("decommission").await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_activation_adopts_commit_after_post_save_fence_loss() {
        let (_temp_dirs, store, _other_store) = crate::services::rebalance::test_two_pool_stores(None).await;
        set_rebalance_disk_stats_override_for_test(
            store.id,
            vec![
                DiskStat {
                    total_space: 100,
                    available_space: 0,
                },
                DiskStat {
                    total_space: 100,
                    available_space: 100,
                },
            ],
        );
        let barrier = PoolActivationDurableSaveBarrier::install(&store.pools[0]);
        let start_store = Arc::clone(&store);
        let start_task = tokio::spawn(async move {
            start_store
                .init_rebalance_start(vec!["post-commit-fence-loss".to_string()])
                .await
        });

        barrier.wait_until_paused().await;
        barrier.release_after_fence_loss();
        let rebalance_id = tokio::time::timeout(std::time::Duration::from_secs(30), start_task)
            .await
            .expect("rebalance activation should finish after its durable commit")
            .expect("rebalance activation task should not panic")
            .expect("post-commit fence loss must not report the committed activation as failed");

        let local_meta = store.rebalance_meta.read().await;
        let local = local_meta
            .as_ref()
            .expect("the committed rebalance metadata should be installed locally");
        assert_eq!(local.id, rebalance_id);
        assert!(is_rebalance_conflicting_with_decommission(local));
        drop(local_meta);

        let mut persisted = RebalanceMeta::new();
        persisted
            .load(store.pools[0].clone())
            .await
            .expect("the committed rebalance metadata should remain readable");
        assert_eq!(persisted.id, rebalance_id);
        assert!(is_rebalance_conflicting_with_decommission(&persisted));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rebalance_worker_admission_installs_committed_candidate_after_post_save_fence_loss() {
        let rebalance_id = "post-save-worker-admission";
        let active = RebalanceMeta {
            id: rebalance_id.to_string(),
            percent_free_goal: 0.5,
            pool_stats: vec![
                RebalanceStats {
                    participating: true,
                    init_free_space: 50,
                    init_capacity: 100,
                    buckets: vec!["completed-pool-bucket".to_string()],
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats {
                    participating: true,
                    init_capacity: 100,
                    buckets: vec!["active-pool-bucket".to_string()],
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (_temp_dirs, store, _other_store) = crate::services::rebalance::test_two_pool_stores(Some(active)).await;
        let barrier = PoolActivationDurableSaveBarrier::install(&store.pools[0]);
        let start_store = Arc::clone(&store);
        let start_task = tokio::spawn(async move { start_store.start_rebalance().await });

        barrier.wait_until_paused().await;
        barrier.release_after_fence_loss();
        tokio::time::timeout(std::time::Duration::from_secs(30), start_task)
            .await
            .expect("rebalance worker admission should finish after its durable commit")
            .expect("rebalance worker admission task should not panic")
            .expect("post-commit fence loss must not reject the committed worker candidate");

        let local_meta = store.rebalance_meta.read().await;
        let local = local_meta
            .as_ref()
            .expect("the committed worker candidate should remain installed locally");
        assert_eq!(local.id, rebalance_id);
        assert_eq!(local.pool_stats[0].info.status, RebalStatus::Completed);
        let admitted_cancel = local
            .cancel
            .clone()
            .expect("the committed worker candidate should install its cancellation token");
        assert!(!admitted_cancel.is_cancelled());
        drop(local_meta);

        admitted_cancel.cancel();
        assert!(admitted_cancel.is_cancelled());

        let mut persisted = RebalanceMeta::new();
        persisted
            .load(store.pools[0].clone())
            .await
            .expect("the committed worker candidate should remain readable");
        assert_eq!(persisted.id, rebalance_id);
        assert_eq!(persisted.pool_stats[0].info.status, RebalStatus::Completed);
    }

    async fn assert_real_activation_start_race(paused_kind: PoolActivationStartKind) {
        let (_temp_dirs, rebalance_store, decommission_store) =
            crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        crate::services::rebalance::promote_test_pool_meta_to_v2(&rebalance_store).await;
        crate::services::rebalance::promote_test_pool_meta_to_v2(&decommission_store).await;
        let disk_stats = vec![
            DiskStat {
                total_space: 100,
                available_space: 0,
            },
            DiskStat {
                total_space: 100,
                available_space: 100,
            },
        ];
        set_rebalance_disk_stats_override_for_test(rebalance_store.id, disk_stats.clone());
        set_rebalance_disk_stats_override_for_test(decommission_store.id, disk_stats);
        let layout = DecommissionErasureLayout { data: 1, parity: 0 };
        let capacity_snapshot = vec![
            DecommissionPoolCapacityInfo::for_test(0, layout, 0, 100, 100),
            DecommissionPoolCapacityInfo::for_test(1, layout, 200, 200, 0),
        ];
        // Decommission start samples capacity before and inside its durable activation fence.
        set_decommission_capacity_info_overrides_for_test(
            decommission_store.id,
            vec![capacity_snapshot.clone(), capacity_snapshot],
        );
        let (first_object, competing_object, competing_kind) = match paused_kind {
            PoolActivationStartKind::Rebalance => {
                (REBAL_META_NAME, crate::core::pools::POOL_META_NAME, PoolActivationStartKind::Decommission)
            }
            PoolActivationStartKind::Decommission => {
                (crate::core::pools::POOL_META_NAME, REBAL_META_NAME, PoolActivationStartKind::Rebalance)
            }
        };
        let first_barrier = PutObjectCommitBarrier::install(
            crate::disk::RUSTFS_META_BUCKET,
            first_object,
            PutObjectCommitPause::BeforeQuotaRename,
        );
        let competing_barrier = PutObjectCommitBarrier::install(
            crate::disk::RUSTFS_META_BUCKET,
            competing_object,
            PutObjectCommitPause::BeforeQuotaRename,
        );

        let mut rebalance_task;
        let mut decommission_task;
        let mut observed_rebalance_result = None;
        let mut observed_decommission_result = None;
        let reached_activation = if paused_kind == PoolActivationStartKind::Rebalance {
            let store = Arc::clone(&rebalance_store);
            rebalance_task =
                tokio::spawn(async move { store.init_rebalance_start(vec!["bucket".to_string()]).await.map(|_| ()) });
            tokio::select! {
                _ = first_barrier.wait_until_paused() => {}
                result = &mut rebalance_task => {
                    panic!("real rebalance start finished before its activation commit: {:?}", result.expect("rebalance activation task should not panic"));
                }
            }
            let probe = PoolActivationStartProbe::install(competing_kind);
            let store = Arc::clone(&decommission_store);
            decommission_task = tokio::spawn(async move { store.start_decommission(vec![0]).await });
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                tokio::select! {
                    _ = probe.wait_until_attempted() => true,
                    result = &mut decommission_task => {
                        observed_decommission_result = Some(result.expect("decommission activation task should not panic"));
                        false
                    }
                }
            })
            .await
            .unwrap_or(false)
        } else {
            let store = Arc::clone(&decommission_store);
            decommission_task = tokio::spawn(async move { store.start_decommission(vec![0]).await });
            tokio::select! {
                _ = first_barrier.wait_until_paused() => {}
                result = &mut decommission_task => {
                    panic!("real decommission start finished before its activation commit: {:?}", result.expect("decommission activation task should not panic"));
                }
            }
            let probe = PoolActivationStartProbe::install(competing_kind);
            let store = Arc::clone(&rebalance_store);
            rebalance_task =
                tokio::spawn(async move { store.init_rebalance_start(vec!["bucket".to_string()]).await.map(|_| ()) });
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                tokio::select! {
                    _ = probe.wait_until_attempted() => true,
                    result = &mut rebalance_task => {
                        observed_rebalance_result = Some(result.expect("rebalance activation task should not panic"));
                        false
                    }
                }
            })
            .await
            .unwrap_or(false)
        };

        // A competing start may be fenced while refreshing persisted metadata,
        // before it reaches the activation save, or at the activation commit.
        let competing_reached_commit = if reached_activation {
            tokio::time::timeout(std::time::Duration::from_secs(15), async {
                if paused_kind == PoolActivationStartKind::Rebalance {
                    tokio::select! {
                        _ = competing_barrier.wait_until_paused() => true,
                        result = &mut decommission_task => {
                            observed_decommission_result = Some(result.expect("decommission activation task should not panic"));
                            false
                        }
                    }
                } else {
                    tokio::select! {
                        _ = competing_barrier.wait_until_paused() => true,
                        result = &mut rebalance_task => {
                            observed_rebalance_result = Some(result.expect("rebalance activation task should not panic"));
                            false
                        }
                    }
                }
            })
            .await
            .expect("competing activation should either finish or reach its commit")
        } else {
            false
        };
        if competing_reached_commit {
            competing_barrier.release();
        }
        drop(competing_barrier);
        first_barrier.release();
        drop(first_barrier);

        let rebalance_result = match observed_rebalance_result {
            Some(result) => result,
            None => tokio::time::timeout(std::time::Duration::from_secs(15), &mut rebalance_task)
                .await
                .expect("real rebalance activation should finish")
                .expect("rebalance activation task should not panic"),
        };
        let decommission_result = match observed_decommission_result {
            Some(result) => result,
            None => tokio::time::timeout(std::time::Duration::from_secs(15), &mut decommission_task)
                .await
                .expect("real decommission activation should finish")
                .expect("decommission activation task should not panic"),
        };
        assert!(
            !competing_reached_commit,
            "the competing real start reached its commit while the other activation lock was held"
        );
        assert_ne!(
            rebalance_result.is_ok(),
            decommission_result.is_ok(),
            "exactly one real activation entry may commit"
        );

        let mut persisted_rebalance = RebalanceMeta::new();
        let rebalance_committed = persisted_rebalance
            .load(rebalance_store.pools[0].clone())
            .await
            .is_ok_and(|_| is_rebalance_conflicting_with_decommission(&persisted_rebalance));
        let mut persisted_pool = PoolMeta::default();
        persisted_pool
            .load_no_lock_from_replicas(rebalance_store.pools.clone())
            .await
            .expect("persisted pool metadata should remain readable");
        let decommission_committed = pool_meta_has_active_decommission(&persisted_pool);
        assert_eq!(
            usize::from(rebalance_committed) + usize::from(decommission_committed),
            1,
            "at most one persisted activation state may be active"
        );
        assert_eq!(rebalance_committed, paused_kind == PoolActivationStartKind::Rebalance);
        assert_eq!(decommission_committed, paused_kind == PoolActivationStartKind::Decommission);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn real_rebalance_and_decommission_starts_commit_at_most_one_side() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], async {
            assert_real_activation_start_race(PoolActivationStartKind::Rebalance).await;
            assert_real_activation_start_race(PoolActivationStartKind::Decommission).await;
        })
        .await;
    }

    #[test]
    fn rebalance_selects_sources_only_among_writable_pools_after_decommission() {
        let now = OffsetDateTime::UNIX_EPOCH;
        let pool_meta = PoolMeta {
            pools: (0..4)
                .map(|id| crate::core::pools::PoolStatus {
                    id,
                    cmd_line: format!("pool-{id}"),
                    last_update: now,
                    decommission: (id == 0).then(|| crate::core::pools::PoolDecommissionInfo {
                        start_time: Some(now),
                        complete: true,
                        ..Default::default()
                    }),
                })
                .collect(),
            ..Default::default()
        };
        // A retired pool can be either emptier or fuller than the live pools.
        for retired_free in [100, 40] {
            let mut meta = RebalanceMeta {
                pool_stats: [retired_free, 94, 95, 96]
                    .map(|free| RebalanceStats {
                        init_capacity: 100,
                        init_free_space: free,
                        ..Default::default()
                    })
                    .to_vec(),
                ..Default::default()
            };
            select_rebalance_sources(&mut meta, &pool_meta, now);
            assert_eq!(meta.percent_free_goal, 0.95);
            assert_eq!(
                meta.pool_stats.iter().map(|p| p.info.status).collect::<Vec<_>>(),
                [RebalStatus::None, RebalStatus::Started, RebalStatus::None, RebalStatus::None]
            );
            assert!(meta.stopped_at.is_none());
        }
    }

    #[test]
    fn rebalance_activation_rejects_persisted_decommission_despite_idle_local_snapshot() {
        let persisted = PoolMeta {
            pools: vec![crate::core::pools::PoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(crate::core::pools::PoolDecommissionInfo {
                    start_time: Some(OffsetDateTime::UNIX_EPOCH),
                    ..Default::default()
                }),
            }],
            ..Default::default()
        };

        let err = ensure_rebalance_activation_pool_meta_allowed(&persisted)
            .expect_err("persisted decommission must block a stale rebalance admission");
        assert!(matches!(err, Error::DecommissionAlreadyRunning));
    }

    #[test]
    fn rebalance_activation_allows_persisted_idle_pool_meta() {
        assert!(ensure_rebalance_activation_pool_meta_allowed(&PoolMeta::default()).is_ok());
    }

    #[tokio::test]
    async fn rebalance_merge_save_does_not_commit_after_namespace_fence_loss() {
        let (_temp_dirs, _disk_stores, set_disks) = hermetic_set_disks_isolated(4).await;

        let persisted = RebalanceMeta {
            id: "rebalance-a".to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                bytes: 1,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        persisted
            .save(set_disks.clone())
            .await
            .expect("baseline rebalance metadata should be saved");

        let mut update = persisted.clone();
        update.pool_stats[0].bytes = 999;
        let err = merge_and_save_rebalance_meta_no_lock(
            set_disks.clone(),
            &update,
            "lost namespace fence test",
            ObjectOptions {
                no_lock: true,
                namespace_lock_fence: Some(NamespaceLockFence::lost_for_test()),
                ..Default::default()
            },
            None,
            Some(persisted.id.as_str()),
        )
        .await
        .expect_err("lost namespace fence must reject the metadata commit");
        assert!(matches!(err, Error::NamespaceLockQuorumUnavailable { .. }));

        let mut after = RebalanceMeta::new();
        after
            .load(set_disks)
            .await
            .expect("baseline rebalance metadata should remain readable");
        assert_eq!(after.id, persisted.id);
        assert_eq!(after.pool_stats[0].bytes, 1);
    }

    #[tokio::test]
    async fn persisted_rebalance_run_fence_rejects_stale_active_node_after_remote_stop() {
        let (_temp_dirs, _disk_stores, set_disks) = hermetic_set_disks_isolated(4).await;
        let active = RebalanceMeta {
            id: "rebalance-a".to_string(),
            cancel: Some(tokio_util::sync::CancellationToken::new()),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        active
            .save(set_disks.clone())
            .await
            .expect("active rebalance metadata should be saved");
        ensure_rebalance_worker_active(Some(&active), active.id.as_str(), "stale node precondition")
            .expect("the stale node snapshot should still look active locally");

        let mut stopped = active.clone();
        stopped.stopped_at = Some(OffsetDateTime::now_utc());
        stopped.pool_stats[0].info.stopping = true;
        stopped
            .save(set_disks.clone())
            .await
            .expect("remote stop should replace persisted metadata");

        let err = acquire_persisted_rebalance_run_guard(set_disks, active.id.as_str(), "cross-node stale snapshot")
            .await
            .expect_err("persisted stop must fence a node that missed stop propagation");
        assert!(
            matches!(err, Error::OperationCanceled),
            "a durable remote stop cancels the same run: {err}"
        );
    }

    #[test]
    fn pool_rebalance_status_ignores_non_participating_pool_state() {
        let meta = RebalanceMeta {
            pool_stats: vec![
                RebalanceStats {
                    participating: false,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        stopping: true,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats {
                    participating: true,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            ],
            ..Default::default()
        };

        assert_eq!(pool_rebalance_status_from_meta(Some(&meta), 0), (RebalStatus::None, false));
        assert_eq!(pool_rebalance_status_from_meta(Some(&meta), 1), (RebalStatus::Started, false));
        assert_eq!(pool_rebalance_status_from_meta(Some(&meta), 2), (RebalStatus::None, false));
    }

    #[test]
    fn rebalance_status_refresh_applies_persisted_terminal_state() {
        let rebalance_id = "rebalance-id".to_string();
        let now = OffsetDateTime::from_unix_timestamp(1_000).expect("test timestamp should be valid");
        let mut current = Some(RebalanceMeta {
            id: rebalance_id.clone(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    start_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        });
        let persisted = RebalanceMeta {
            id: rebalance_id,
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Completed,
                    start_time: Some(now),
                    end_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };

        assert!(merge_rebalance_status_refresh(&mut current, persisted));

        let refreshed = current.as_ref().expect("refresh should keep rebalance metadata");
        assert_eq!(refreshed.pool_stats[0].info.status, RebalStatus::Completed);
        assert_eq!(refreshed.pool_stats[0].info.end_time, Some(now));
    }

    #[test]
    fn rebalance_status_refresh_preserves_runtime_cancel_token() {
        let rebalance_id = "rebalance-id".to_string();
        let now = OffsetDateTime::from_unix_timestamp(1_000).expect("test timestamp should be valid");
        let mut current = Some(RebalanceMeta {
            id: rebalance_id.clone(),
            cancel: Some(tokio_util::sync::CancellationToken::new()),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    start_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        });
        let persisted = RebalanceMeta {
            id: rebalance_id,
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    start_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };

        assert!(!merge_rebalance_status_refresh(&mut current, persisted));

        assert!(
            current.as_ref().and_then(|meta| meta.cancel.as_ref()).is_some(),
            "status refresh must not drop the runtime cancellation token"
        );
    }

    #[test]
    fn rebalance_status_refresh_preserves_local_active_different_id_conflict() {
        let now = OffsetDateTime::from_unix_timestamp(1_000).expect("test timestamp should be valid");
        let mut current = Some(RebalanceMeta {
            id: "old-active-id".to_string(),
            cancel: Some(tokio_util::sync::CancellationToken::new()),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    start_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        });
        let persisted = RebalanceMeta {
            id: "new-terminal-id".to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Completed,
                    start_time: Some(now),
                    end_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };

        merge_rebalance_status_refresh(&mut current, persisted);

        let refreshed = current.as_ref().expect("local active metadata should remain visible");
        assert_eq!(refreshed.id, "old-active-id");
        assert_eq!(refreshed.pool_stats[0].info.status, RebalStatus::Started);
        assert!(
            refreshed.cancel.is_some(),
            "status refresh must not drop a live runtime cancellation token"
        );
    }

    #[test]
    fn rebalance_status_refresh_replaces_stale_memory_without_runtime_token() {
        let now = OffsetDateTime::from_unix_timestamp(1_000).expect("test timestamp should be valid");
        let mut current = Some(RebalanceMeta {
            id: "old-stale-id".to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    start_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        });
        let persisted = RebalanceMeta {
            id: "new-terminal-id".to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Completed,
                    start_time: Some(now),
                    end_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };

        merge_rebalance_status_refresh(&mut current, persisted);

        let refreshed = current.as_ref().expect("persisted metadata should replace stale memory");
        assert_eq!(refreshed.id, "new-terminal-id");
        assert_eq!(refreshed.pool_stats[0].info.status, RebalStatus::Completed);
        assert!(refreshed.cancel.is_none());
    }

    #[tokio::test]
    async fn load_rebalance_meta_merges_completed_pool_without_clobbering_active_pool_progress() {
        let rebalance_id = "rebalance-multipool-peer-merge";
        let now = OffsetDateTime::from_unix_timestamp(2_000).expect("test timestamp should be valid");
        let persisted_meta = RebalanceMeta {
            id: rebalance_id.to_string(),
            percent_free_goal: 0.5,
            pool_stats: vec![
                RebalanceStats {
                    participating: true,
                    rebalanced_buckets: vec!["worm-bucket".to_string()],
                    num_objects: 9,
                    num_versions: 9,
                    bytes: 8_192,
                    info: RebalanceInfo {
                        status: RebalStatus::Completed,
                        start_time: Some(now),
                        end_time: Some(now),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats {
                    participating: true,
                    buckets: vec!["local-bucket".to_string(), "pending-bucket".to_string()],
                    num_objects: 2,
                    num_versions: 2,
                    bytes: 1_024,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        start_time: Some(now),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let (_temp_dirs, _coordinator, peer) =
            crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(Some(persisted_meta)).await;

        let active_cancel = tokio_util::sync::CancellationToken::new();
        let peer_gate = {
            let mut meta = peer.rebalance_meta.write().await;
            let meta = meta.as_mut().expect("peer rebalance metadata should be initialized");
            meta.cancel = Some(active_cancel.clone());
            meta.pool_stats = vec![
                RebalanceStats {
                    participating: true,
                    buckets: vec!["worm-bucket".to_string()],
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        start_time: Some(now),
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats {
                    participating: true,
                    buckets: vec!["pending-bucket".to_string()],
                    rebalanced_buckets: vec!["local-bucket".to_string()],
                    num_objects: 7,
                    num_versions: 7,
                    bytes: 4_096,
                    info: RebalanceInfo {
                        status: RebalStatus::Started,
                        start_time: Some(now),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            ];
            Arc::clone(&meta.activation_gate)
        };

        assert!(peer.is_pool_rebalancing(0).await, "pool 0 starts rebalancing on peer");
        assert!(peer.is_pool_rebalancing(1).await, "pool 1 starts rebalancing on peer");
        let epoch_before = peer.ctx.data_movement_operation_epoch();

        peer.load_rebalance_meta()
            .await
            .expect("peer should reload persisted rebalance metadata");

        assert!(
            !peer.is_pool_rebalancing(0).await,
            "completed pool 0 must stop reporting rebalancing on peer after reload"
        );
        assert!(peer.is_pool_rebalancing(1).await, "active pool 1 must remain rebalancing");
        assert!(
            peer.ctx.data_movement_operation_epoch() > epoch_before,
            "transitioning pool 0 to Completed on peer must advance movement epoch"
        );

        let meta = peer.rebalance_meta.read().await;
        let meta = meta.as_ref().expect("peer rebalance metadata should remain present");
        assert!(Arc::ptr_eq(&peer_gate, &meta.activation_gate));
        assert!(meta.cancel.as_ref().is_some_and(|token| !token.is_cancelled()));
        assert_eq!(meta.pool_stats[0].info.status, RebalStatus::Completed);
        assert_eq!(meta.pool_stats[0].num_objects, 9);
        assert_eq!(meta.pool_stats[0].bytes, 8_192);
        assert!(meta.pool_stats[0].buckets.is_empty());
        assert_eq!(meta.pool_stats[0].rebalanced_buckets, vec!["worm-bucket".to_string()]);
        assert_eq!(meta.pool_stats[1].info.status, RebalStatus::Started);
        assert_eq!(meta.pool_stats[1].num_objects, 7);
        assert_eq!(meta.pool_stats[1].num_versions, 7);
        assert_eq!(meta.pool_stats[1].bytes, 4_096);
        assert_eq!(meta.pool_stats[1].rebalanced_buckets, vec!["local-bucket".to_string()]);
        assert_eq!(meta.pool_stats[1].buckets, vec!["pending-bucket".to_string()]);
    }

    #[tokio::test]
    async fn load_rebalance_meta_does_not_regress_local_completed_pool_to_started() {
        let rebalance_id = "rebalance-no-regress-terminal";
        let now = OffsetDateTime::from_unix_timestamp(3_000).expect("test timestamp should be valid");
        let (_temp_dirs, store) = crate::services::rebalance::test_store_with_persisted_rebalance_meta(RebalanceMeta {
            id: rebalance_id.to_string(),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    start_time: Some(now),
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        })
        .await;
        {
            let mut meta = store.rebalance_meta.write().await;
            let meta = meta.as_mut().expect("local rebalance metadata should be present");
            meta.pool_stats[0].info.status = RebalStatus::Completed;
            meta.pool_stats[0].info.end_time = Some(now);
        }

        let epoch_before = store.ctx.data_movement_operation_epoch();
        store
            .load_rebalance_meta()
            .await
            .expect("stale persisted Started state should merge cleanly");

        assert!(!store.is_pool_rebalancing(0).await, "local Completed pool must not regress to Started");
        assert_eq!(
            store.ctx.data_movement_operation_epoch(),
            epoch_before,
            "no-op terminal reload must not advance movement epoch unnecessarily"
        );
        let meta = store.rebalance_meta.read().await;
        let meta = meta.as_ref().expect("local rebalance metadata should remain present");
        assert_eq!(meta.pool_stats[0].info.status, RebalStatus::Completed);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn save_rebalance_activation_meta_retries_transient_pool_meta_lock_timeout() {
        use crate::core::pools::POOL_META_NAME;
        use crate::disk::RUSTFS_META_BUCKET;
        use crate::storage_api_contracts::namespace::NamespaceLocking as _;

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1")),
                ("RUSTFS_REBALANCE_MAX_ATTEMPTS", Some("3")),
            ],
            async {
                let (_temp_dirs, store, _peer) = crate::services::rebalance::test_two_pool_stores(None).await;
                let pool_lock = store.pools[0]
                    .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
                    .await
                    .expect("pool metadata lock should be created");
                let shared_holder = pool_lock
                    .get_read_lock(std::time::Duration::from_secs(5))
                    .await
                    .expect("shared holder should acquire pool.bin read lock");

                let releaser = tokio::spawn(async move {
                    tokio::time::sleep(std::time::Duration::from_millis(1200)).await;
                    drop(shared_holder);
                });

                let mut meta = RebalanceMeta {
                    id: Uuid::new_v4().to_string(),
                    pool_stats: vec![
                        RebalanceStats {
                            init_capacity: 100,
                            init_free_space: 10,
                            ..Default::default()
                        },
                        RebalanceStats {
                            init_capacity: 100,
                            init_free_space: 90,
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                };
                let plan = RebalancePlan::from_stats(
                    meta.pool_stats
                        .iter()
                        .map(|stat| DiskStat {
                            total_space: stat.init_capacity,
                            available_space: stat.init_free_space,
                        })
                        .collect(),
                );
                let now = OffsetDateTime::now_utc();
                store
                    .save_rebalance_activation_meta_with_merge(
                        Arc::clone(&store.pools[0]),
                        &mut meta,
                        &plan,
                        None,
                        now,
                        "init_rebalance_meta",
                    )
                    .await
                    .expect("activation metadata save should retry after transient pool.bin shared lock timeout");
                releaser.await.expect("shared lock releaser should complete");
            },
        )
        .await;
    }

    #[tokio::test]
    async fn rebalance_status_meta_snapshot_does_not_block_on_movement_read_guard() {
        let (_temp_dirs, store, _peer) = crate::services::rebalance::test_two_pool_stores(None).await;
        let persisted_id = Uuid::new_v4().to_string();
        let persisted_meta = RebalanceMeta {
            id: persisted_id.clone(),
            stopped_at: Some(OffsetDateTime::now_utc()),
            pool_stats: vec![RebalanceStats::default(), RebalanceStats::default()],
            ..Default::default()
        };
        persisted_meta
            .save(Arc::clone(&store.pools[0]))
            .await
            .expect("persist completed rebalance meta");

        // Hold a shared movement read guard (simulating an in-flight scanner
        // publication lease or bucket deletion cleanup) while polling status.
        let movement_read = store.ctx.data_movement_operation_gate().read_owned().await;
        let epoch_before = store.ctx.data_movement_operation_epoch();
        let snapshot = store
            .rebalance_status_meta_snapshot()
            .await
            .expect("status read must complete without waiting on movement write gate");
        assert_eq!(snapshot.as_ref().map(|meta| meta.id.as_str()), Some(persisted_id.as_str()));
        assert!(
            store.rebalance_meta.read().await.is_none(),
            "contended movement gate must keep status refresh private"
        );
        assert_eq!(store.ctx.data_movement_operation_epoch(), epoch_before);
        drop(movement_read);

        // Once the movement gate is free, status refresh publishes cleanly.
        let published = store
            .rebalance_status_meta_snapshot()
            .await
            .expect("uncontended status read should publish");
        assert_eq!(published.as_ref().map(|meta| meta.id.as_str()), Some(persisted_id.as_str()));
        assert_eq!(
            store.rebalance_meta.read().await.as_ref().map(|meta| meta.id.as_str()),
            Some(persisted_id.as_str())
        );

        // Now pause `load_rebalance_status_meta()` mid-I/O after it reads an active
        // run with `last_error: None`, prove concurrent movement read guards succeed
        // immediately while paused, mutate `defer_rebalance_bucket` + `save_rebalance_stats_for_id`
        // during the pause, and verify the stale pre-save read never clobbers `last_error`.
        let active_id = Uuid::new_v4().to_string();
        let active_meta = RebalanceMeta {
            id: active_id.clone(),
            pool_stats: vec![
                RebalanceStats {
                    participating: true,
                    buckets: vec!["hot-bucket".to_string()],
                    info: RebalanceInfo {
                        start_time: Some(OffsetDateTime::now_utc()),
                        status: RebalStatus::Started,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats::default(),
            ],
            ..Default::default()
        };
        active_meta
            .save(Arc::clone(&store.pools[0]))
            .await
            .expect("persist active rebalance meta without last_error");
        *store.rebalance_meta.write().await = Some(active_meta);

        let entered = Arc::new(tokio::sync::Notify::new());
        let resume = Arc::new(tokio::sync::Notify::new());
        *store
            .ctx
            .rebalance_status_load_pause
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((Arc::clone(&entered), Arc::clone(&resume)));

        let store_for_poll = Arc::clone(&store);
        let poll_task = tokio::spawn(async move { store_for_poll.rebalance_status_meta_snapshot().await });
        tokio::time::timeout(std::time::Duration::from_secs(3), entered.notified())
            .await
            .expect("status read must reach paused I/O boundary");

        // Movement read guards must never block while status I/O is paused.
        let concurrent_movement_read = store
            .ctx
            .data_movement_operation_gate()
            .try_read_owned()
            .expect("movement read guard must succeed while status load is paused");
        drop(concurrent_movement_read);

        // Concurrent deferred bucket + checkpoint save does not bump `data_movement_operation_epoch`,
        // yet must still fence out the stale pre-save status load from clobbering `last_error`.
        store
            .defer_rebalance_bucket(
                0,
                "hot-bucket".to_string(),
                "transient target timeout".to_string(),
                &active_id,
                RebalanceDeferKind::Entry,
            )
            .await
            .expect("record deferred bucket error while status load is paused");
        store
            .save_rebalance_stats_for_id(0, crate::services::rebalance::RebalSaveOpt::Stats, &active_id)
            .await
            .expect("save deferred rebalance stats");
        let expected_err = store.rebalance_meta.read().await.as_ref().unwrap().pool_stats[0]
            .info
            .last_error
            .clone();
        assert!(
            expected_err
                .as_deref()
                .is_some_and(|msg| msg.contains("transient target timeout")),
            "expected deferred last_error to be set, got {expected_err:?}"
        );

        resume.notify_one();
        let post_race_snapshot = poll_task
            .await
            .expect("join status poll")
            .expect("status poll after concurrent defer");
        assert_eq!(
            post_race_snapshot.as_ref().unwrap().pool_stats[0].info.last_error,
            expected_err,
            "stale pre-save status load must not clobber returned deferred last_error"
        );
        assert_eq!(
            store.rebalance_meta.read().await.as_ref().unwrap().pool_stats[0]
                .info
                .last_error,
            expected_err,
            "stale pre-save status load must not clobber live deferred last_error"
        );

        // Fallback path (`movement_read` held) must also refuse to merge a stale
        // persisted run across a concurrent rebalance ID transition.
        let entered2 = Arc::new(tokio::sync::Notify::new());
        let resume2 = Arc::new(tokio::sync::Notify::new());
        *store
            .ctx
            .rebalance_status_load_pause
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some((Arc::clone(&entered2), Arc::clone(&resume2)));
        let store_for_poll2 = Arc::clone(&store);
        let poll_task2 = tokio::spawn(async move { store_for_poll2.rebalance_status_meta_snapshot().await });
        tokio::time::timeout(std::time::Duration::from_secs(3), entered2.notified())
            .await
            .expect("second status read must reach paused I/O boundary");
        let newer_id = Uuid::new_v4().to_string();
        store.rebalance_meta.write().await.as_mut().unwrap().id = newer_id.clone();
        let held_movement_read = store.ctx.data_movement_operation_gate().read_owned().await;
        resume2.notify_one();
        let fallback_snapshot = poll_task2
            .await
            .expect("join fallback status poll")
            .expect("fallback status poll");
        drop(held_movement_read);
        assert_eq!(
            fallback_snapshot.as_ref().map(|meta| meta.id.as_str()),
            Some(newer_id.as_str()),
            "contended fallback must not merge stale persisted data across a rebalance ID change"
        );
    }
}
