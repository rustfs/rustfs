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
use crate::core::pools::{POOL_META_NAME, load_pool_meta_identity_observing};
use crate::disk::{self, current_resource_unit, error::DiskError, with_optional_resource_unit};
use crate::services::rebalance::{REBAL_META_NAME, RebalStatus};
use crate::set_disk::get_lock_acquire_timeout;
use crate::storage_api_contracts::bucket::BUCKET_LIFECYCLE_LOCK_OBJECT;
use crate::storage_api_contracts::heal::HealOperations as _;
use crate::storage_api_contracts::namespace::NamespaceLocking as _;
use rustfs_common::mrf_channel::MrfDeleteMarkerPurge;
use rustfs_lock::NamespaceLockGuard;
use std::collections::BTreeSet;
use tracing::{Instrument as _, trace};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_HEAL: &str = "heal";

/// Refuse bucket-volume removal in a bucket heal scope that holds only the
/// lifecycle reader.
///
/// Object writes and heals hold the same shared lock, and it cannot be upgraded
/// to the writer without deadlocking against them. Removal runs only under the
/// writer: `heal_bucket_at_incarnation` takes it instead of the reader, and an
/// unbound bucket heal takes it before it dispatches a removal.
fn reject_bucket_removal_under_lifecycle_reader(bucket: &str, remove: bool, dry_run: bool) -> Result<()> {
    if remove && !dry_run {
        return Err(StorageError::InvalidArgument(
            bucket.to_owned(),
            "remove".to_owned(),
            "an incarnation-bound heal holds only the bucket lifecycle reader and cannot remove bucket volumes".to_owned(),
        ));
    }
    Ok(())
}

/// Whether the lifecycle writer a bucket heal took for remove mode has lost
/// its quorum.
fn bucket_heal_lifecycle_writer_lost(bucket: &str, guard: &NamespaceLockGuard) -> bool {
    bucket_heal_writer_loss_injected(bucket) || guard.is_lock_lost()
}

/// The retryable refusal of a bucket heal whose lifecycle writer lost its quorum.
fn bucket_heal_lifecycle_writer_lost_error(bucket: &str) -> Error {
    StorageError::namespace_lock_unavailable("bucket_heal_lifecycle_write", bucket, BUCKET_LIFECYCLE_LOCK_OBJECT)
}

/// Convert a peer's bucket heal error. A lost lifecycle writer crosses the
/// disk layer as the source of an I/O error; return it as the typed lock
/// quorum loss.
fn bucket_heal_peer_error(error: DiskError) -> Error {
    match error {
        DiskError::Io(error)
            if matches!(
                error.get_ref().and_then(|source| source.downcast_ref::<Error>()),
                Some(Error::NamespaceLockQuorumUnavailable { .. })
            ) =>
        {
            Error::from(error)
        }
        error => Error::from(error),
    }
}

#[cfg(not(test))]
fn bucket_heal_writer_loss_injected(_bucket: &str) -> bool {
    false
}

#[cfg(test)]
fn bucket_heal_writer_loss_injected(bucket: &str) -> bool {
    BUCKET_HEAL_WRITER_LOSS_HOOK
        .lock()
        .expect("bucket heal writer loss hook mutex")
        .as_deref()
        == Some(bucket)
}

/// Names a bucket whose bucket-heal lifecycle writer reports a lost quorum.
#[cfg(test)]
static BUCKET_HEAL_WRITER_LOSS_HOOK: std::sync::LazyLock<std::sync::Mutex<Option<String>>> =
    std::sync::LazyLock::new(|| std::sync::Mutex::new(None));

const EVENT_HEAL_ABANDONED_PARTS: &str = "heal_abandoned_parts";
const EVENT_HEAL_FORMAT_COMPLETED: &str = "heal_format_completed";
const EVENT_HEAL_OBJECT_STARTED: &str = "heal_object_started";
const EVENT_HEAL_DELETE_RECOVERY_BLOCKED: &str = "heal_delete_recovery_blocked";

/// How an incarnation-bound bucket heal holds the bucket lifecycle lock.
pub(crate) enum BucketHealLifecycle {
    /// The shared lock, validated through `BucketFenceRegistry`. Object writes and
    /// heals hold it too, so this heal never removes bucket volumes.
    Read(super::BucketIncarnationFenceGuard),
    /// The exclusive lock, under which a bucket heal may remove bucket volumes.
    /// `None` on a peer: its coordinator holds the distributed writer, and the
    /// peer must not ask for the lifecycle lock again.
    Write(Option<NamespaceLockGuard>),
}

/// Which lifecycle lock an incarnation-bound bucket heal admits itself under.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BucketHealLockMode {
    Read,
    Write,
    /// The requesting coordinator holds the distributed writer.
    CoordinatorWrite,
}

/// An explicit bucket-heal admission owns one lifecycle generation through its write tail.
pub(crate) struct BucketHealScope {
    pub(crate) bucket: String,
    pub(crate) incarnation: uuid::Uuid,
    pub(crate) store: Arc<ECStore>,
    lifecycle: BucketHealLifecycle,
}

impl BucketHealScope {
    /// Fail when this node lost its lifecycle lock. A lost writer reaches
    /// disk-layer callers as the typed source of an I/O error.
    pub(crate) fn check(&self) -> disk::error::Result<()> {
        self.ensure_held().map_err(|error| match error {
            Error::Io(error) => DiskError::Io(error),
            error => DiskError::other(error),
        })
    }

    /// [`Self::check`] for store-level callers: a lost writer is the retryable
    /// `NamespaceLockQuorumUnavailable`.
    pub(crate) fn ensure_held(&self) -> Result<()> {
        if !self.is_lock_lost() {
            return Ok(());
        }
        Err(match self.lifecycle {
            BucketHealLifecycle::Read(_) => Error::other("bucket heal incarnation fence was lost"),
            BucketHealLifecycle::Write(_) => bucket_heal_lifecycle_writer_lost_error(&self.bucket),
        })
    }

    fn is_lock_lost(&self) -> bool {
        match &self.lifecycle {
            BucketHealLifecycle::Read(fence) => fence.is_lock_lost(),
            BucketHealLifecycle::Write(guard) => guard
                .as_ref()
                .is_some_and(|guard| bucket_heal_lifecycle_writer_lost(&self.bucket, guard)),
        }
    }

    /// Whether this heal, or the coordinator that requested it, holds the lifecycle writer.
    pub(crate) fn holds_lifecycle_writer(&self) -> bool {
        matches!(self.lifecycle, BucketHealLifecycle::Write(_))
    }

    /// The lifecycle guard this node holds, if any.
    fn lifecycle_guard(&self) -> Option<&NamespaceLockGuard> {
        match &self.lifecycle {
            BucketHealLifecycle::Read(fence) => fence.namespace_lock_guard(),
            BucketHealLifecycle::Write(guard) => guard.as_ref(),
        }
    }
}

tokio::task_local! {
    static BUCKET_HEAL_SCOPE: Arc<BucketHealScope>;
}

pub(crate) fn bucket_heal_scope(bucket: &str) -> Option<Arc<BucketHealScope>> {
    BUCKET_HEAL_SCOPE
        .try_with(|scope| (scope.bucket == bucket).then(|| scope.clone()))
        .ok()
        .flatten()
}

/// Resolve only the two canonical bucket records; other internal paths carry no bucket authority.
pub(super) fn bucket_metadata_owner(object: &str) -> Option<&str> {
    use crate::bucket::metadata::{BUCKET_INCARNATION_FILE, BUCKET_METADATA_FILE};
    let (prefix, rest) = object.split_once('/')?;
    let (bucket, file) = rest.split_once('/')?;
    (prefix == disk::BUCKET_META_PREFIX
        && matches!(file, BUCKET_METADATA_FILE | BUCKET_INCARNATION_FILE)
        && check_valid_bucket_name_strict(bucket).is_ok())
    .then_some(bucket)
}

/// The bucket whose deletion removes `object` along with its metadata prefix.
///
/// Wider than [`bucket_metadata_owner`]: every object below the prefix goes with
/// the bucket, but only the canonical records carry its authority.
fn bucket_metadata_prefix_owner<'a>(bucket: &str, object: &'a str) -> Option<&'a str> {
    if bucket != RUSTFS_META_BUCKET {
        return None;
    }
    let (owner, rest) = object
        .strip_prefix(disk::BUCKET_META_PREFIX)?
        .strip_prefix('/')?
        .split_once('/')?;
    (!rest.is_empty() && !super::utils::is_reserved_or_invalid_bucket(owner, false)).then_some(owner)
}

pub(crate) fn bucket_heal_scope_for_object(bucket: &str, object: &str) -> Option<Arc<BucketHealScope>> {
    let owner = if bucket == RUSTFS_META_BUCKET {
        bucket_metadata_owner(object)?
    } else {
        bucket
    };
    bucket_heal_scope(owner)
}

/// Storage-owned proof for the exact version and every selected erasure location.
/// This is an in-process result, never reconstructed from admin drive telemetry.
#[derive(Debug)]
pub struct HealObjectAbsenceProof {
    pub bucket: String,
    pub object: String,
    pub version_id: String,
    pub bucket_incarnation_id: Uuid,
    pub pool_index: Option<usize>,
    pub set_index: Option<usize>,
    pub locations: Vec<(usize, usize)>,
    pub removed: bool,
    pub corrupt_index_discarded: bool,
}

#[derive(Debug)]
pub struct HealObjectStorageResult {
    pub item: HealResultItem,
    pub error: Option<Error>,
    pub absence: Option<HealObjectAbsenceProof>,
}

fn invalid_heal_pool_index(pool_idx: usize, pool_count: usize) -> Error {
    StorageError::InvalidArgument(
        "heal".to_string(),
        "pool".to_string(),
        format!("invalid heal pool index {pool_idx} for {pool_count} pools"),
    )
}

/// Refuses a heal aimed at a pool outside the layout or fenced by decommission.
fn ensure_heal_pool_target(pool_meta: &crate::core::pools::PoolMeta, opts: &HealOpts) -> Result<()> {
    let Some(pool_idx) = opts.pool else {
        return Ok(());
    };
    if pool_idx >= pool_meta.pools.len() {
        return Err(invalid_heal_pool_index(pool_idx, pool_meta.pools.len()));
    }
    if pool_meta.is_suspended(pool_idx) {
        let complete = pool_meta.pools[pool_idx]
            .decommission
            .as_ref()
            .is_some_and(|decommission| decommission.complete);
        return Err(if complete {
            StorageError::InvalidArgument(
                "heal".to_string(),
                "pool".to_string(),
                format!("heal pool {pool_idx} has completed decommission"),
            )
        } else {
            Error::SlowDown
        });
    }
    Ok(())
}

fn is_pool_meta_object(bucket: &str, object: &str) -> bool {
    bucket == RUSTFS_META_BUCKET && object == POOL_META_NAME
}

/// Republish only for a confirmed missing, stale, or corrupt replica. A failed
/// probe (including a timeout) can leave the replica intact. Republishing to
/// the other drives in that case can leave no quorum after the next drive loss.
fn pool_meta_drive_needs_repair(state: &str) -> bool {
    use rustfs_heal_contracts::heal_channel::DriveState;
    state == DriveState::Missing.to_str() || state == DriveState::Corrupt.to_str()
}

#[derive(Debug, Clone, Copy)]
enum HealFormatPoolSkip {
    Completed,
    Retryable,
}

#[derive(Debug)]
enum HealFormatRebalance {
    Missing,
    Current(RebalanceMeta),
    Historical,
}

impl HealFormatRebalance {
    fn current(&self) -> Option<&RebalanceMeta> {
        match self {
            Self::Current(meta) => Some(meta),
            Self::Missing | Self::Historical => None,
        }
    }
}

#[derive(Debug, thiserror::Error)]
#[error(
    "format repair blocked: rebalance metadata describes {stored_pools} pools but the deployment has {current_pools}; the historical run is not confirmed terminal"
)]
struct HealFormatRebalanceTopologyMismatch {
    stored_pools: usize,
    current_pools: usize,
}

fn classify_heal_format_rebalance(meta: Option<RebalanceMeta>, current_pools: usize) -> Result<HealFormatRebalance> {
    let Some(meta) = meta else {
        return Ok(HealFormatRebalance::Missing);
    };
    if meta.pool_stats.len() == current_pools {
        return Ok(HealFormatRebalance::Current(meta));
    }
    if meta.has_terminal_topology() {
        return Ok(HealFormatRebalance::Historical);
    }
    Err(Error::other(HealFormatRebalanceTopologyMismatch {
        stored_pools: meta.pool_stats.len(),
        current_pools,
    }))
}

fn classify_heal_format_pool(
    pool_idx: usize,
    pool_cmd_line: &str,
    pool_meta: &PoolMeta,
    rebalance_meta: Option<&RebalanceMeta>,
) -> Option<HealFormatPoolSkip> {
    let Some(pool) = pool_meta.pools.get(pool_idx) else {
        return Some(HealFormatPoolSkip::Retryable);
    };

    if pool.id != pool_idx || pool_cmd_line.is_empty() || pool.cmd_line.is_empty() || pool.cmd_line != pool_cmd_line {
        return Some(HealFormatPoolSkip::Retryable);
    }

    if let Some(decommission) = pool.decommission.as_ref() {
        if decommission.complete {
            return Some(HealFormatPoolSkip::Completed);
        }
        if decommission.failed || decommission.canceled || decommission.queued || pool_meta.is_suspended(pool_idx) {
            return Some(HealFormatPoolSkip::Retryable);
        }
    }

    if let Some(meta) = rebalance_meta {
        let Some(pool_stats) = meta.pool_stats.get(pool_idx) else {
            return Some(HealFormatPoolSkip::Retryable);
        };
        if pool_stats.info.stopping || (pool_stats.participating && pool_stats.info.status == RebalStatus::Started) {
            return Some(HealFormatPoolSkip::Retryable);
        }
    }

    None
}

fn select_pool_heal_result(
    results: impl IntoIterator<Item = (HealResultItem, Option<Error>)>,
    version_id: &str,
) -> (HealResultItem, Option<Error>) {
    let mut first_failure = None;
    for (item, error) in results {
        let Some(error) = error else { return (item, None) };
        if first_failure.is_none() && !is_err_object_not_found(&error) && !is_err_version_not_found(&error) {
            first_failure = Some((item, Some(error)));
        }
    }

    first_failure.unwrap_or_else(|| {
        let missing = if version_id.is_empty() {
            Error::FileNotFound
        } else {
            Error::FileVersionNotFound
        };
        (HealResultItem::default(), Some(missing))
    })
}

fn heal_format_pool_skip_error(skip: HealFormatPoolSkip) -> Error {
    match skip {
        HealFormatPoolSkip::Completed => StorageError::NoHealRequired,
        HealFormatPoolSkip::Retryable => StorageError::SlowDown,
    }
}

fn unclean_pool_metadata_pool_barrier(
    pool_idx: usize,
    pool_cmd_line: &str,
    pool_meta: &PoolMeta,
    rebalance_meta: Option<&RebalanceMeta>,
) -> Option<HealFormatPoolSkip> {
    if let Some(skip) = classify_heal_format_pool(pool_idx, pool_cmd_line, pool_meta, rebalance_meta) {
        return Some(skip);
    }
    if rebalance_meta.is_some_and(|meta| !meta.has_terminal_topology())
        || pool_meta.pools.iter().any(|pool| {
            pool.decommission
                .as_ref()
                .is_some_and(|info| info.has_decommission_state() && !info.complete && !info.failed && !info.canceled)
        })
    {
        return Some(HealFormatPoolSkip::Retryable);
    }
    None
}

fn is_unclean_pool_metadata_inspect_unavailable(error: &disk::error::DiskError) -> bool {
    match error {
        disk::error::DiskError::DiskNotFound
        | disk::error::DiskError::FaultyDisk
        | disk::error::DiskError::FaultyRemoteDisk
        | disk::error::DiskError::DiskOngoingReq
        | disk::error::DiskError::Timeout
        | disk::error::DiskError::RemoteClientUnavailable(_) => true,
        disk::error::DiskError::Io(source) => {
            if let Some(status) = crate::cluster::rpc::client::embedded_tonic_status(source) {
                return status.code() == tonic::Code::DeadlineExceeded
                    || crate::cluster::rpc::client::is_network_like_status(status)
                    || (matches!(status.code(), tonic::Code::Internal | tonic::Code::Unknown)
                        && std::error::Error::source(status).is_some_and(|inner| inner.is::<tonic::transport::Error>()));
            }
            matches!(
                source.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::BrokenPipe
                    | std::io::ErrorKind::NotConnected
                    | std::io::ErrorKind::ConnectionAborted
                    | std::io::ErrorKind::UnexpectedEof
                    | std::io::ErrorKind::WouldBlock
                    | std::io::ErrorKind::Interrupted
            ) || crate::cluster::rpc::client::is_network_like_disk_error(error)
        }
        _ => false,
    }
}

fn heal_format_fence_lost_error() -> Error {
    StorageError::SlowDown
}

impl ECStore {
    /// Whether this exact storage instance requires an incarnation-bound write
    /// for the object currently owned by a bucket-heal scope.
    pub fn object_requires_incarnation(&self, bucket: &str, object: &str) -> bool {
        bucket_heal_scope_for_object(bucket, object).is_some_and(|scope| std::ptr::eq(Arc::as_ptr(&scope.store), self))
    }

    pub fn purge_delete_marker_with_proof<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        object: &'a str,
        version_id: &'a str,
        purge: &'a MrfDeleteMarkerPurge,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if opts.dry_run || opts.no_lock || !purge.is_valid() {
                return Err(StorageError::PreconditionFailed);
            }
            let version = Uuid::parse_str(version_id)
                .ok()
                .filter(|version| !version.is_nil())
                .ok_or(StorageError::PreconditionFailed)?;
            let (Some(pool_index), Some(set_index)) = (opts.pool, opts.set) else {
                return Err(StorageError::PreconditionFailed);
            };
            let mut marker = rustfs_filemeta::MetaDeleteMarker::default();
            let consumed = marker.unmarshal_msg(&purge.marker)?;
            if usize::try_from(consumed).ok() != Some(purge.marker.len())
                || marker.version_id != Some(version)
                || marker.stable_identity() != purge.marker_identity
            {
                return Err(StorageError::PreconditionFailed);
            }
            let marker_info = marker.clone().into_fileinfo(bucket, object, false)?;
            if !marker_info.is_canonical_delete_marker()
                || marker_info.delete_marker_incarnation() != Some(purge.marker_incarnation_id)
            {
                return Err(StorageError::PreconditionFailed);
            }

            let current = self.bucket_incarnation_id_from_disk(bucket).await?;
            if current.is_nil() {
                return Err(StorageError::BucketNotFound(bucket.to_owned()));
            }
            let original = purge.bucket_incarnation_id;
            let object = object.to_owned();
            self.run_bucket_heal_at_incarnation(bucket, current, opts, move |store, bucket, _opts| async move {
                let scope = bucket_heal_scope(&bucket).ok_or(StorageError::PreconditionFailed)?;
                scope.check()?;
                if original != current {
                    let retirement_store = crate::bucket::metadata_sys::object_store_if_initialized_in(&store.ctx)
                        .await
                        .ok_or(StorageError::PreconditionFailed)?;
                    if !crate::bucket::retirement::is_retired(retirement_store, &bucket, original).await? {
                        return Err(StorageError::PreconditionFailed);
                    }
                }
                let pool = store
                    .pools
                    .get(pool_index)
                    .ok_or_else(|| invalid_heal_pool_index(pool_index, store.pools.len()))?;
                let set = pool.disk_set.get(set_index).cloned().ok_or_else(|| {
                    StorageError::InvalidArgument(
                        "heal".to_string(),
                        "set".to_string(),
                        format!("invalid heal set index {set_index} for pool {pool_index}"),
                    )
                })?;
                set.purge_delete_marker_exact(&bucket, &object, version, marker).await
            })
            .await
        })
    }

    /// Run `operation` in a bucket heal scope under the lifecycle reader. Object,
    /// MRF and delete-recovery heals share it; none of them may take the writer.
    pub(super) async fn run_bucket_heal_at_incarnation<T, F, Fut>(
        self: &Arc<Self>,
        bucket: &str,
        expected: uuid::Uuid,
        opts: &HealOpts,
        operation: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>, String, HealOpts) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        self.run_bucket_heal_at_incarnation_in(bucket, expected, opts, BucketHealLockMode::Read, operation)
            .await
    }

    async fn run_bucket_heal_at_incarnation_in<T, F, Fut>(
        self: &Arc<Self>,
        bucket: &str,
        expected: uuid::Uuid,
        opts: &HealOpts,
        mode: BucketHealLockMode,
        operation: F,
    ) -> Result<T>
    where
        T: Send + 'static,
        F: FnOnce(Arc<Self>, String, HealOpts) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        if expected.is_nil() || self.ctx.lock_manager().is_disabled() {
            return Err(Error::other(
                "incarnation-bound bucket heal requires a valid identity and namespace locking",
            ));
        }
        // Lock order: bucket lifecycle, then bucket/object and capacity locks used by healing.
        // DeleteBucket publishes a durable retirement record before removing `.bucket-incarnation`,
        // so a retired expected generation classifies as BucketNotFound rather than corrupt metadata.
        let lifecycle = match self.acquire_bucket_heal_lifecycle(bucket, expected, mode).await {
            Ok(lifecycle) => lifecycle,
            Err(err @ StorageError::BucketNotFound(_)) => return Err(err),
            Err(err) => {
                if matches!(self.is_bucket_incarnation_retired(bucket, expected).await, Ok(true)) {
                    return Err(StorageError::BucketNotFound(bucket.to_owned()));
                }
                if matches!(
                    self.get_bucket_info_from_sets(
                        bucket,
                        &crate::storage_api_contracts::bucket::BucketOptions::default(),
                    )
                    .await,
                    Err(ref info_err) if crate::error::is_err_strict_volume_not_found(info_err)
                ) {
                    return Err(StorageError::BucketNotFound(bucket.to_owned()));
                }
                return Err(err);
            }
        };
        let scope = Arc::new(BucketHealScope {
            bucket: bucket.to_owned(),
            incarnation: expected,
            store: self.clone(),
            lifecycle,
        });
        let store = self.clone();
        let bucket = bucket.to_owned();
        let opts = *opts;
        // Dropping a caller's cancellation/timeout waiter must not release the lifecycle
        // owner while a storage operation is still committing.
        tokio::spawn(with_optional_resource_unit(
            current_resource_unit(),
            BUCKET_HEAL_SCOPE.scope(scope.clone(), async move {
                scope.ensure_held()?;
                // An error the operation returned stands; a lock lost after it must not replace it.
                let result = operation(store, bucket, opts).await?;
                scope.ensure_held()?;
                Ok(result)
            }),
        ))
        .await
        .map_err(|error| Error::other_with_context("bucket heal owner task failed", error))?
    }

    /// Take the lifecycle lock `mode` names and validate `expected` under it.
    ///
    /// The reader validates through `BucketFenceRegistry`. A writer excludes every
    /// registered reader, so no memo there can vouch for the generation: under it,
    /// and on a peer whose coordinator holds it, `expected` is checked against
    /// the identity read from disk.
    async fn acquire_bucket_heal_lifecycle(
        &self,
        bucket: &str,
        expected: uuid::Uuid,
        mode: BucketHealLockMode,
    ) -> Result<BucketHealLifecycle> {
        let guard = match mode {
            BucketHealLockMode::Read => {
                return Ok(BucketHealLifecycle::Read(self.acquire_bucket_incarnation_fence(bucket, expected).await?));
            }
            BucketHealLockMode::Write => Some(self.acquire_bucket_lifecycle_write_lock(bucket).await?),
            BucketHealLockMode::CoordinatorWrite => None,
        };
        if self.bucket_incarnation_id_from_disk(bucket).await? != expected {
            return Err(StorageError::BucketNotFound(bucket.to_owned()));
        }
        if guard
            .as_ref()
            .is_some_and(|guard| bucket_heal_lifecycle_writer_lost(bucket, guard))
        {
            return Err(bucket_heal_lifecycle_writer_lost_error(bucket));
        }
        Ok(BucketHealLifecycle::Write(guard))
    }

    /// Preflight or finish selected historical delete-marker transactions for one object.
    ///
    /// Apply requires the fingerprint of a complete dry-run. If a disk operation fails partway
    /// through apply, inspect a fresh dry-run before repeating. The completed groups retain receipts.
    ///
    /// # Errors
    ///
    /// Rejects invalid targets and stale or unsafe evidence before applying any group.
    /// Disk and quorum errors can require a fresh dry-run after a partially completed apply.
    pub async fn heal_historical_marker_transactions(
        self: &Arc<Self>,
        mut request: super::HistoricalMarkerHealRequest,
    ) -> Result<super::HistoricalMarkerHealReport> {
        request.validate()?;
        check_valid_bucket_name_strict(&request.bucket)?;
        check_object_args(&request.bucket, &request.object)?;
        if crate::bucket::utils::is_meta_bucketname(&request.bucket) || request.object.ends_with('/') {
            return Err(StorageError::PreconditionFailed);
        }
        let bucket = request.bucket.clone();
        let incarnation = request.incarnation;
        self.run_bucket_heal_at_incarnation(&bucket, incarnation, &HealOpts::default(), move |store, bucket, _| async move {
            let scope = bucket_heal_scope(&bucket).ok_or(StorageError::PreconditionFailed)?;
            let gate = store.ctx.data_movement_operation_gate();
            let _movement_guard = gate.read().await;
            let pool = store
                .pools
                .get(request.pool)
                .ok_or_else(|| invalid_heal_pool_index(request.pool, store.pools.len()))?;
            if store.is_suspended(request.pool).await || store.is_pool_rebalancing(request.pool).await {
                return Err(StorageError::SlowDown);
            }
            let object = encode_dir_object(&request.object);
            let set = pool
                .disk_set
                .get(request.set)
                .filter(|set| Arc::ptr_eq(set, &pool.get_disks_by_key(&object)))
                .ok_or(StorageError::PreconditionFailed)?;
            let disks = pool
                .format
                .erasure
                .sets
                .get(request.set)
                .ok_or(StorageError::PreconditionFailed)?;
            set.recover_historical_markers(&object, request, disks, scope.clone(), &|| scope.check().is_ok())
                .await
        })
        .await
    }

    /// Admit heal against a persisted generation, even when bucket directories
    /// have fallen below ordinary read quorum. Initialize missing legacy
    /// identity only through the fenced mutation admission.
    ///
    /// # Errors
    /// Fails if the persisted identity is invalid, retired, or cannot be safely initialized.
    pub async fn admit_bucket_heal(&self, bucket: &str) -> Result<uuid::Uuid> {
        if let Some(incarnation) = metadata_sys::find_bucket_incarnation_id_in(&self.ctx, bucket).await? {
            if self.is_bucket_incarnation_retired(bucket, incarnation).await? {
                return Err(StorageError::BucketNotFound(bucket.to_owned()));
            }
            return Ok(incarnation);
        }
        self.admit_bucket_mutation(bucket).await
    }

    /// Inspect every participant and sibling transaction for one user key in its selected set.
    /// A partial inspection never produces a fingerprint authorizing a subsequent discard.
    pub async fn inspect_delete_residue(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        pool: usize,
        set: usize,
    ) -> Result<rustfs_madmin::heal_commands::DeleteResidueInspection> {
        self.admin_delete_residue(bucket, object, pool, set, None).await
    }

    /// Discard only eligible historical evidence under a fresh exact-key inspection.
    /// A stale or ineligible preview returns PreconditionFailed. If a drive fails after
    /// others have discarded their copies, inspect again before retrying.
    pub async fn discard_delete_residue(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        pool: usize,
        set: usize,
        expected_fingerprint: &str,
    ) -> Result<rustfs_madmin::heal_commands::DeleteResidueInspection> {
        if expected_fingerprint.len() != 64
            || !expected_fingerprint
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        {
            return Err(StorageError::PreconditionFailed);
        }
        self.admin_delete_residue(bucket, object, pool, set, Some(expected_fingerprint.to_owned()))
            .await
    }

    async fn admin_delete_residue(
        self: &Arc<Self>,
        bucket: &str,
        object: &str,
        pool_index: usize,
        set_index: usize,
        expected: Option<String>,
    ) -> Result<rustfs_madmin::heal_commands::DeleteResidueInspection> {
        use rustfs_madmin::heal_commands::DeleteResidueInspection;
        check_valid_bucket_name_strict(bucket)?;
        check_object_args(bucket, object)?;
        if crate::bucket::utils::is_meta_bucketname(bucket) {
            return Err(StorageError::BucketNameInvalid(bucket.to_owned()));
        }
        // Validate the target before a first inspection can initialize a legacy identity.
        let pool = self
            .pools
            .get(pool_index)
            .ok_or_else(|| invalid_heal_pool_index(pool_index, self.pools.len()))?
            .clone();
        let physical_key = encode_dir_object(object);
        let set = pool
            .disk_set
            .get(set_index)
            .filter(|set| Arc::ptr_eq(set, &pool.get_disks_by_key(&physical_key)))
            .cloned()
            .ok_or_else(|| {
                StorageError::InvalidArgument(
                    "delete residue".to_owned(),
                    "set".to_owned(),
                    "selected set does not own the key".to_owned(),
                )
            })?;
        // Only discovery can initialize a legacy bucket. A discard must name
        // evidence from a prior inspection of an already persisted generation.
        let incarnation = if expected.is_some() {
            metadata_sys::find_bucket_incarnation_id_in(&self.ctx, bucket)
                .await?
                .ok_or(StorageError::PreconditionFailed)?
        } else {
            self.admit_bucket_heal(bucket).await?
        };
        let object = object.to_owned();
        self.run_bucket_heal_at_incarnation(bucket, incarnation, &HealOpts::default(), move |store, bucket, _| async move {
            let scope = bucket_heal_scope(&bucket).ok_or(StorageError::PreconditionFailed)?;
            let gate = store.ctx.data_movement_operation_gate();
            let movement_guard = gate.read_owned().await;
            // Operators still need to inspect evidence while a pool is moving.
            if expected.is_some() && (store.is_suspended(pool_index).await || store.is_pool_rebalancing(pool_index).await) {
                return Err(StorageError::SlowDown);
            }
            let (config_guard, allows_discard) =
                metadata_sys::legacy_discard_config_guard_in(&store.ctx, &bucket, incarnation).await?;
            let report = DeleteResidueInspection {
                bucket,
                object,
                pool: pool_index,
                set: set_index,
                incarnation: incarnation.to_string(),
                complete: false,
                reason: String::new(),
                participants: Vec::new(),
                transactions: Vec::new(),
                fingerprint: None,
                reclaimed: 0,
            };
            set.operator_delete_residue(
                &physical_key,
                report,
                expected.as_deref(),
                allows_discard,
                pool.format.erasure.sets.get(set_index).map(Vec::as_slice).unwrap_or_default(),
                Arc::new(move || {
                    // Retain the lifecycle, configuration and movement fences through deferred disk writes.
                    let _guard = &movement_guard;
                    scope.check().is_ok() && !config_guard.is_lock_lost()
                }),
            )
            .await
        })
        .await
    }

    /// Recover hidden delete journals through the lifecycle-owned heal boundary.
    pub fn recover_delete_transactions<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<HealResultItem>> {
        Box::pin(async move {
            Ok(self
                .recover_delete_transactions_at_incarnation(bucket, None, None, opts)
                .await?
                .unwrap_or_else(|| HealResultItem {
                    heal_item_type: HealItemType::Bucket.to_string(),
                    bucket: bucket.to_owned(),
                    detail: "delete recovery: discovered=0".to_owned(),
                    ..Default::default()
                }))
        })
    }

    pub fn recover_delete_transactions_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        object: Option<&'a str>,
        expected: Option<Uuid>,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<Option<HealResultItem>>> {
        Box::pin(async move {
            self.recover_delete_transactions_in_scope(bucket, object, None, expected, opts)
                .await
        })
    }

    pub fn recover_delete_prefix_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        prefix: &'a str,
        expected: Option<Uuid>,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<Option<HealResultItem>>> {
        Box::pin(async move {
            self.recover_delete_transactions_in_scope(bucket, None, Some(prefix), expected, opts)
                .await
        })
    }

    async fn recover_delete_transactions_in_scope(
        self: &Arc<Self>,
        bucket: &str,
        object: Option<&str>,
        prefix: Option<&str>,
        expected: Option<Uuid>,
        opts: &HealOpts,
    ) -> Result<Option<HealResultItem>> {
        if opts.no_lock && !opts.dry_run {
            return Err(StorageError::InvalidArgument(
                "heal".to_string(),
                "no_lock".to_string(),
                "delete recovery requires namespace locking".to_string(),
            ));
        }
        let expected = match expected {
            Some(expected) => expected,
            None => match self.bucket_incarnation_id_from_disk(bucket).await {
                Ok(expected) => expected,
                Err(err) => {
                    if matches!(
                        self.get_bucket_info_from_sets(
                            bucket,
                            &crate::storage_api_contracts::bucket::BucketOptions::default(),
                        )
                        .await,
                        Err(ref info_err) if crate::error::is_err_strict_volume_not_found(info_err)
                    ) {
                        return Err(StorageError::BucketNotFound(bucket.to_owned()));
                    }
                    return Err(err);
                }
            },
        };
        let scan_cancel = object.is_none().then(tokio_util::sync::CancellationToken::new);
        // The bucket owner can outlive the waiter. Cancel discovery when the
        // caller leaves, while letting any already-started settlement drain.
        let _cancel_scan_on_drop = scan_cancel.clone().map(tokio_util::sync::CancellationToken::drop_guard);
        let object = object.map(encode_dir_object);
        let prefix = prefix.map(str::to_owned);
        self.run_bucket_heal_at_incarnation(bucket, expected, opts, |store, bucket, opts| async move {
            let scope = bucket_heal_scope(&bucket).ok_or(StorageError::PreconditionFailed)?;
            let explicit_delete = opts.remove
                && metadata_sys::has_authoritative_never_versioned_state_in(&store.ctx, &bucket).await?
                && matches!(
                    metadata_sys::get_object_lock_config_state_in(&store.ctx, &bucket).await?,
                    metadata_sys::ObjectLockConfigState::ConfirmedAbsent
                );
            let movement_gate = store.ctx.data_movement_operation_gate();
            let _movement_guard = movement_gate.read().await;
            let can_commit = || scope.check().is_ok();
            let recovery_context = crate::set_disk::DeleteRecoveryContext {
                dry_run: opts.dry_run,
                scan_cancel: scan_cancel.as_ref(),
                explicit_delete,
                classify_generation_conflicts: true,
                deferred_lock_owner: (!opts.dry_run).then(|| Arc::new(scope.clone()) as Arc<dyn Send + Sync>),
                ..crate::set_disk::DeleteRecoveryContext::new(Some(scope.incarnation), &can_commit)
            };
            let mut summary = crate::set_disk::DeleteRecoverySummary::default();
            for pool in store.get_pools_for_heal_object(&opts)? {
                if store.is_suspended(pool.pool_idx).await || store.is_pool_rebalancing(pool.pool_idx).await {
                    return Err(StorageError::SlowDown);
                }
                for (set_index, set) in pool.disk_set.iter().enumerate() {
                    if opts.set.is_some_and(|requested| requested != set_index) {
                        continue;
                    }
                    if let Some(object) = &object {
                        if !Arc::ptr_eq(set, &pool.get_disks_by_key(object)) {
                            continue;
                        }
                        summary.add(set.recover_delete_object(&bucket, object, recovery_context.clone()).await?);
                    } else if let Some(prefix) = &prefix {
                        summary.add(set.recover_delete_prefix(&bucket, prefix, recovery_context.clone()).await?);
                    } else {
                        summary.add(set.recover_delete_bucket(&bucket, recovery_context.clone()).await?);
                    }
                }
            }
            if let Some(object) = &object
                && !opts.dry_run
                && summary.blocked > 0
            {
                tracing::debug!(
                    event = EVENT_HEAL_DELETE_RECOVERY_BLOCKED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_HEAL,
                    state = "insufficient_evidence",
                    bucket = ?bucket,
                    object = ?decode_dir_object(object),
                    transaction = ?summary.conflicting_transaction,
                    pool = opts.pool,
                    set = opts.set,
                    legacy_ambiguous = summary.legacy_ambiguous,
                    other_blocked = summary.blocked - summary.legacy_ambiguous,
                    "Exact-key delete recovery is blocked"
                );
            }
            if object.is_some() && summary.pending > 0 {
                return Err(StorageError::ErasureReadQuorum);
            }
            if let Some(object) = &object
                && !opts.dry_run
                && summary.blocked > 0
            {
                return Err(summary.unresolved_heal_error(&bucket, object).unwrap_or(StorageError::SlowDown));
            }
            let delete_recovery = rustfs_madmin::heal_commands::DeleteRecoveryStatus {
                pending: summary.pending,
                blocked: summary.blocked,
                failed: summary.failed,
                dry_run_discovered: opts.dry_run.then_some(summary.discovered),
            };
            if summary.discovered == 0 && !delete_recovery.has_unresolved() {
                return Ok(None);
            }
            Ok(Some(HealResultItem {
                heal_item_type: if object.is_some() {
                    HealItemType::Object
                } else {
                    HealItemType::Bucket
                }
                .to_string(),
                object: object.map(|object| decode_dir_object(&object)).or(prefix).unwrap_or_default(),
                bucket,
                detail: format!(
                    "delete recovery{}: discovered={}, committed={}, rolled_back={}, reclaimed={}, blocked={}, pending={}, failed={}",
                    if opts.dry_run { " (dry run)" } else { "" },
                    summary.discovered,
                    summary.committed,
                    summary.rolled_back,
                    summary.reclaimed,
                    summary.blocked,
                    summary.pending,
                    summary.failed
                ),
                delete_recovery: Some(delete_recovery),
                ..Default::default()
            }))
        })
        .await
    }

    /// Heal a bucket on the generation `expected`. A heal that may remove bucket
    /// volumes (`remove` without `dry_run`, with or without `recreate`) admits
    /// itself under the lifecycle writer instead of the reader; every other heal,
    /// like object and delete-recovery heals, keeps the reader.
    pub fn heal_bucket_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        expected: uuid::Uuid,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<HealResultItem>> {
        Box::pin(async move {
            let mode = if opts.remove && !opts.dry_run {
                BucketHealLockMode::Write
            } else {
                BucketHealLockMode::Read
            };
            self.run_bucket_heal_at_incarnation_in(bucket, expected, opts, mode, move |store, bucket, mut opts| async move {
                if !opts.recreate && !opts.remove {
                    let mut missing = false;
                    for (pool, set) in store.heal_erasure_set_scopes(&opts).await? {
                        missing |= store.pools[pool].get_disks(set).bucket_needs_reconstruction(&bucket).await?;
                    }
                    if missing {
                        crate::bucket::metadata_sys::validate_bucket_reconstruction_in(&store.ctx, &bucket, expected).await?;
                        opts.recreate = true;
                    }
                }
                store.heal_bucket(&bucket, &opts).await
            })
            .await
        })
    }

    /// Heal this node's share of a bucket for a coordinator's incarnation-bound
    /// heal. With `coordinator_holds_writer`, the coordinator holds the distributed
    /// lifecycle writer: asking for the lifecycle lock here would wait behind it,
    /// so only `expected` is validated, and removal is allowed. Otherwise the
    /// heal takes the reader and refuses removal.
    pub fn heal_local_bucket_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        expected: uuid::Uuid,
        opts: &'a HealOpts,
        fenced_pools: Vec<usize>,
        pools: Option<Vec<usize>>,
        coordinator_holds_writer: bool,
    ) -> futures::future::BoxFuture<'a, Result<HealResultItem>> {
        Box::pin(async move {
            let mode = if coordinator_holds_writer {
                BucketHealLockMode::CoordinatorWrite
            } else {
                BucketHealLockMode::Read
            };
            self.run_bucket_heal_at_incarnation_in(bucket, expected, opts, mode, |store, bucket, opts| async move {
                let under_writer = bucket_heal_scope(&bucket).is_some_and(|scope| scope.holds_lifecycle_writer());
                reject_bucket_removal_under_lifecycle_reader(&bucket, opts.remove && !under_writer, opts.dry_run)?;
                let peer =
                    crate::cluster::rpc::peer_s3_client::LocalPeerS3Client::new_with_instance_ctx(None, pools, store.ctx.clone());
                crate::cluster::rpc::peer_s3_client::PeerS3Client::heal_bucket_with_fence(&peer, &bucket, &opts, &fenced_pools)
                    .await
                    .map_err(bucket_heal_peer_error)
            })
            .await
        })
    }

    pub fn heal_object_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        object: &'a str,
        version_id: &'a str,
        expected: uuid::Uuid,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<HealObjectStorageResult>> {
        Box::pin(async move {
            let object = object.to_owned();
            let version_id = version_id.to_owned();
            self.run_bucket_heal_at_incarnation(bucket, expected, opts, |store, bucket, opts| async move {
                store
                    .heal_object_with_absence_proof(&bucket, &object, &version_id, &opts, false)
                    .await
            })
            .await
        })
    }

    pub fn discard_corrupt_single_drive_index_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        object: &'a str,
        expected: uuid::Uuid,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<Option<HealObjectStorageResult>>> {
        Box::pin(async move {
            let object = object.to_owned();
            self.run_bucket_heal_at_incarnation(bucket, expected, opts, |store, bucket, opts| async move {
                store
                    .discard_corrupt_single_drive_index_with_absence_proof(&bucket, &object, &opts)
                    .await
            })
            .await
        })
    }

    pub fn discard_corrupt_single_drive_index_with_proof<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        object: &'a str,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<Option<HealObjectStorageResult>>> {
        Box::pin(async move {
            if opts.dry_run
                || opts.no_lock
                || opts.read_repair
                || self.ctx.lock_manager().is_disabled()
                || super::utils::is_reserved_or_invalid_bucket(bucket, false)
            {
                return Ok(None);
            }
            if bucket_heal_scope(bucket).is_none_or(|scope| !std::ptr::eq(scope.store.as_ref(), self.as_ref()))
                && let Ok(expected) = self.bucket_incarnation_id_from_disk(bucket).await
                && !expected.is_nil()
            {
                return self
                    .discard_corrupt_single_drive_index_at_incarnation(bucket, object, expected, opts)
                    .await;
            }
            self.discard_corrupt_single_drive_index_with_absence_proof(bucket, object, opts)
                .await
        })
    }

    pub fn heal_mrf_object_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        object: &'a str,
        version_id: &'a str,
        expected: uuid::Uuid,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<HealObjectStorageResult>> {
        Box::pin(async move {
            let object = object.to_owned();
            let version_id = version_id.to_owned();
            self.run_bucket_heal_at_incarnation(bucket, expected, opts, |store, bucket, opts| async move {
                store
                    .heal_object_with_authoritative_absence_proof(&bucket, &object, &version_id, &opts)
                    .await
            })
            .await
        })
    }

    /// Check whether an unversioned MRF target is absent from its original set.
    /// A true result requires every configured drive and no pending delete recovery.
    ///
    /// # Errors
    /// Returns an error if storage cannot establish identity, locks, or complete reads.
    pub fn probe_mrf_unversioned_absence<'a>(
        &'a self,
        anchor: &'a rustfs_common::mrf_channel::MrfDurableRepairAnchor,
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            use rustfs_common::mrf_channel::MrfKind;

            let (Some(scope), None, MrfKind::PartialWrite) = (anchor.scope, anchor.version_id, anchor.kind) else {
                return Ok(false);
            };
            let bucket = anchor.bucket.as_ref();
            let object = anchor.object.as_ref();
            if anchor.bucket_incarnation_id.is_nil()
                || self.ctx.lock_manager().is_disabled()
                || super::utils::is_reserved_or_invalid_bucket(bucket, false)
                || object.ends_with('/')
            {
                return Ok(false);
            }
            let pool_index = scope.pool_index as usize;
            let set_index = scope.set_index as usize;
            let opts = HealOpts {
                pool: Some(pool_index),
                set: Some(set_index),
                ..Default::default()
            };
            let bucket_guard = self
                .acquire_bucket_incarnation_fence(bucket, anchor.bucket_incarnation_id)
                .await?;
            let pool = self
                .pools
                .get(pool_index)
                .ok_or_else(|| invalid_heal_pool_index(pool_index, self.pools.len()))?;
            if self.pool_meta.read().await.is_suspended(pool_index) {
                return Ok(false);
            }
            let set = pool.get_disks_for_heal_object(object, &opts)?;
            let capacity_store = (!self.single_pool()).then_some(self);
            let absent = set.probe_mrf_unversioned_absence(bucket, object, capacity_store).await?;
            self.validate_bucket_incarnation_fence(&bucket_guard, bucket)?;
            Ok(absent)
        })
    }

    async fn acquire_heal_format_fence(
        &self,
        suppress_rebalance_read_repair: bool,
    ) -> Result<(
        crate::core::pools::PoolMetaSaveGateWriteGuard<'_>,
        NamespaceLockGuard,
        NamespaceLockGuard,
        PoolMeta,
        HealFormatRebalance,
    )> {
        let metadata_pool = self
            .pools
            .first()
            .cloned()
            .ok_or_else(|| Error::other("heal format requires at least one storage pool"))?;
        let mut write_state = self.pool_meta_save_gate.write().await;
        write_state.ensure_write_safe("heal format fence failed")?;

        // Metadata fence order is part of the decommission/rebalance protocol:
        // pool.bin must always be acquired before rebalance.bin. A read guard is
        // sufficient to freeze the pool snapshot and lets replacement format
        // recovery coexist with ordinary Heal's capacity fence. The rebalance
        // write guard still serializes format repair and excludes transitions.
        let pool_lock = metadata_pool.new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME).await?;
        let pool_guard = pool_lock.get_read_lock(get_lock_acquire_timeout()).await?;
        let rebalance_lock = metadata_pool.new_ns_lock(RUSTFS_META_BUCKET, REBAL_META_NAME).await?;
        let rebalance_guard = rebalance_lock.get_write_lock(get_lock_acquire_timeout()).await?;

        if pool_guard.is_lock_lost() || rebalance_guard.is_lock_lost() {
            return Err(heal_format_fence_lost_error());
        }

        load_pool_meta_identity_observing(self.pools.clone(), &mut write_state).await?;
        let mut pool_meta = PoolMeta::default();
        let replica_state = pool_meta
            .load_no_lock_from_replicas_observing(self.pools.clone(), &mut write_state)
            .await?;
        write_state.observe_replicas(replica_state);
        write_state.ensure_missing_metadata_can_initialize()?;
        write_state.ensure_write_safe("heal format fence failed")?;
        if pool_meta.pools.len() != self.pools.len()
            || pool_meta.pools.iter().enumerate().any(|(pool_idx, pool)| {
                pool.id != pool_idx || pool.cmd_line.is_empty() || pool.cmd_line != self.pools[pool_idx].endpoints.cmd_line
            })
        {
            return Err(heal_format_fence_lost_error());
        }

        let mut rebalance_meta = RebalanceMeta::new();
        let rebalance_meta = match rebalance_meta
            .load_with_opts(
                metadata_pool,
                ObjectOptions {
                    no_lock: true,
                    suppress_read_repair: suppress_rebalance_read_repair,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(()) => Some(rebalance_meta),
            Err(Error::ConfigNotFound) => None,
            Err(err) => return Err(err),
        };

        // Keep historical status on disk, but never use its obsolete indices
        // to gate the current pools. The current pool identity remains fenced.
        let rebalance_meta = classify_heal_format_rebalance(rebalance_meta, self.pools.len())?;

        write_state.ensure_write_safe("heal format fence failed")?;
        if pool_guard.is_lock_lost() || rebalance_guard.is_lock_lost() {
            return Err(heal_format_fence_lost_error());
        }

        Ok((write_state, pool_guard, rebalance_guard, pool_meta, rebalance_meta))
    }

    /// Snapshot only the object sets participating in this request. The sampler
    /// resolves their physical leaves before Heal enters namespace/cache locks.
    pub fn physical_heal_plan(&self, object: &str, opts: &HealOpts) -> Result<Option<crate::disk::PhysicalResourcePlan>> {
        if let Some(index) = opts.pool
            && index >= self.pools.len()
        {
            return Err(invalid_heal_pool_index(index, self.pools.len()));
        }
        let object = rustfs_utils::path::encode_dir_object_ref(object);
        let mut selected: Option<crate::disk::PhysicalResourcePlan> = None;
        for (index, pool) in self.pools.iter().enumerate() {
            if opts.pool.is_some_and(|requested| requested != index) {
                continue;
            }
            let set = pool.get_disks_for_heal_object(&object, opts)?;
            let Some(plan) = set.physical_heal_admission.plan() else { return Ok(None) };
            if let Some(selected) = &mut selected {
                if selected.union_with(&plan).is_err() {
                    return Ok(None);
                }
            } else {
                selected = Some(plan);
            }
        }
        Ok(selected)
    }

    fn get_pools_for_heal_object(&self, opts: &HealOpts) -> Result<Vec<Arc<Sets>>> {
        match opts.pool {
            Some(pool_idx) => Ok(vec![
                self.pools
                    .get(pool_idx)
                    .cloned()
                    .ok_or_else(|| invalid_heal_pool_index(pool_idx, self.pools.len()))?,
            ]),
            None => Ok(self.pools.clone()),
        }
    }

    async fn verify_unclean_pool_metadata_disk(disk: &disk::DiskStore, admitted_id: Uuid) -> Result<Arc<dyn Send + Sync>> {
        let disk::Disk::Local(local) = disk.as_ref() else {
            return Err(Error::PreconditionFailed);
        };
        local
            .get_disk()
            .pool_meta_repair_format_fence(admitted_id)
            .await?
            .ok_or(Error::PreconditionFailed)
    }

    /// Finds missing pool metadata on the formatted local disks admitted for
    /// this set. Discovery never repairs the object or publishes metadata.
    pub async fn unclean_pool_metadata_needs_repair(
        &self,
        pool_index: usize,
        set_index: usize,
        admitted: &[(String, Uuid)],
    ) -> Result<bool> {
        use disk::{PoolMetaNativeObject, PoolMetaNativeRecoveryRequest as Request, PoolMetaNativeRecoveryResponse as Response};

        let movement = self.ctx.movement_start_gate();
        let _movement_guard = movement.lock().await;
        self.ensure_not_retired()?;
        let pool = self.pools.get(pool_index).ok_or(Error::PreconditionFailed)?;
        let set = pool.disk_set.get(set_index).ok_or(Error::PreconditionFailed)?;
        if !Arc::ptr_eq(set, &pool.get_disks_by_key(POOL_META_NAME)) {
            return Ok(false);
        }

        let disks = set.disks.read().await.clone();
        let mut missing = false;
        for (endpoint, admitted_id) in admitted {
            let slot = set
                .set_endpoints
                .iter()
                .position(|entry| entry.is_local && entry.to_string() == *endpoint)
                .ok_or(Error::PreconditionFailed)?;
            let disk = disks.get(slot).and_then(Option::as_ref).ok_or(Error::SlowDown)?;
            let _format_fence = Self::verify_unclean_pool_metadata_disk(disk, *admitted_id).await?;
            let Response::Inspected(snapshot) = disk
                .pool_meta_native_recovery(Request::Inspect {
                    object: PoolMetaNativeObject::PoolBin,
                })
                .await?
            else {
                return Err(Error::PreconditionFailed);
            };
            if snapshot.disk_id != *admitted_id {
                return Err(Error::PreconditionFailed);
            }
            if snapshot.current.is_none() {
                if !snapshot.backups.is_empty() {
                    return Err(Error::SlowDown);
                }
                missing = true;
            }
        }
        Ok(missing)
    }

    /// Repair only absent pool metadata shards after an unclean rejoin.
    /// Each local endpoint must still have its disk identity from admission.
    pub async fn repair_unclean_pool_metadata(
        self: &Arc<Self>,
        pool_index: usize,
        set_index: usize,
        admitted: Vec<(String, Uuid)>,
    ) -> Result<()> {
        // Native Apply may retain a disk publication after its caller is
        // cancelled. Keep the wider metadata fences alive through readback.
        let store = Arc::clone(self);
        let (completion, result) = tokio::sync::oneshot::channel();
        self.ctx.spawn_detached_mutation(async move {
            let outcome = store
                .repair_unclean_pool_metadata_owned(pool_index, set_index, &admitted, &completion)
                .await;
            let _ = completion.send(outcome);
        });
        result.await.map_err(Error::other)?
    }

    async fn repair_unclean_pool_metadata_owned(
        &self,
        pool_index: usize,
        set_index: usize,
        admitted: &[(String, Uuid)],
        completion: &tokio::sync::oneshot::Sender<Result<()>>,
    ) -> Result<()> {
        use disk::{PoolMetaNativeObject, PoolMetaNativeRecoveryRequest as Request, PoolMetaNativeRecoveryResponse as Response};

        if admitted.is_empty() || admitted.iter().any(|(_, id)| id.is_nil()) {
            return Err(Error::PreconditionFailed);
        }
        let movement = self.ctx.movement_start_gate();
        // The movement gate precedes the save gate and pool/rebalance
        // namespace fences, matching the existing format-heal lock order.
        let _movement_guard = movement.lock().await;
        if completion.is_closed() {
            return Err(Error::OperationCanceled);
        }
        self.ensure_not_retired()?;
        let pool = self.pools.get(pool_index).ok_or(Error::PreconditionFailed)?;
        let set = pool.disk_set.get(set_index).ok_or(Error::PreconditionFailed)?;
        let mut local_slots = BTreeSet::new();
        for (endpoint, _) in admitted {
            let slot = set
                .set_endpoints
                .iter()
                .position(|entry| entry.is_local && entry.to_string() == *endpoint)
                .ok_or(Error::PreconditionFailed)?;
            if !local_slots.insert(slot) {
                return Err(Error::PreconditionFailed);
            }
        }
        if !Arc::ptr_eq(set, &pool.get_disks_by_key(POOL_META_NAME)) {
            // The ordinary user-object pass still completes on a non-owning set.
            return Ok(());
        }

        let (mut state, pool_guard, rebalance_guard, pool_meta, rebalance_meta) = self.acquire_heal_format_fence(true).await?;
        match unclean_pool_metadata_pool_barrier(pool_index, &pool.endpoints.cmd_line, &pool_meta, rebalance_meta.current()) {
            Some(HealFormatPoolSkip::Completed) => return Ok(()),
            Some(HealFormatPoolSkip::Retryable) => return Err(Error::SlowDown),
            None => {}
        }
        let ensure_fences = || {
            if pool_guard.is_lock_lost() || rebalance_guard.is_lock_lost() {
                Err(heal_format_fence_lost_error())
            } else {
                Ok(())
            }
        };

        let disks = set.disks.read().await.clone();
        if disks.len() != set.set_endpoints.len() {
            return Err(Error::PreconditionFailed);
        }
        let mut disk_ids = BTreeSet::new();
        let mut missing = Vec::new();
        let mut shards = Vec::with_capacity(disks.len());
        for (slot, endpoint) in set.set_endpoints.iter().enumerate() {
            ensure_fences()?;
            let name = endpoint.to_string();
            let expected = admitted.iter().find(|(admitted, _)| *admitted == name).map(|(_, id)| *id);
            let Some(disk) = disks[slot].as_ref() else {
                if expected.is_none() {
                    shards.push(None);
                    continue;
                }
                return Err(Error::SlowDown);
            };
            let _format_fence = match expected {
                Some(admitted_id) => Some(Self::verify_unclean_pool_metadata_disk(disk, admitted_id).await?),
                None => None,
            };
            let snapshot = match disk
                .pool_meta_native_recovery(Request::Inspect {
                    object: PoolMetaNativeObject::PoolBin,
                })
                .await
            {
                Ok(Response::Inspected(snapshot)) => snapshot,
                Ok(_) => return Err(Error::PreconditionFailed),
                Err(err) if expected.is_none() && is_unclean_pool_metadata_inspect_unavailable(&err) => {
                    shards.push(None);
                    continue;
                }
                Err(err) => return Err(err.into()),
            };
            if snapshot.disk_id.is_nil()
                || !disk_ids.insert(snapshot.disk_id)
                || expected.is_some_and(|id| id != snapshot.disk_id)
            {
                return Err(Error::PreconditionFailed);
            }
            if snapshot.current.is_none() {
                if !snapshot.backups.is_empty() {
                    return Err(Error::SlowDown);
                }
                if expected.is_some() {
                    missing.push((slot, snapshot.disk_id, snapshot.inventory_sha256()?));
                }
            }
            shards.push(snapshot.current);
        }
        ensure_fences()?;
        if missing.is_empty() {
            return Ok(());
        }
        let slots: Vec<usize> = missing.iter().map(|(slot, _, _)| *slot).collect();
        let replacements = self
            .rebuild_unclean_pool_metadata_slots(pool, &mut state, &shards, &slots)
            .await?;
        for ((slot, disk_id, inventory_sha256), replacement) in missing.into_iter().zip(replacements) {
            ensure_fences()?;
            let disk = disks[slot].as_ref().ok_or(Error::PreconditionFailed)?;
            let _format_fence = Self::verify_unclean_pool_metadata_disk(disk, disk_id).await?;
            ensure_fences()?;
            if completion.is_closed() {
                return Err(Error::OperationCanceled);
            }
            let response = disk
                .pool_meta_native_recovery(Request::Apply {
                    object: PoolMetaNativeObject::PoolBin,
                    expected_disk_id: disk_id,
                    expected_current_sha256: None,
                    expected_backup_inventory_sha256: inventory_sha256,
                    replacement: replacement.clone(),
                })
                .await?;
            if response != Response::Applied {
                return Err(Error::PreconditionFailed);
            }
            // Once Apply has started, keep the metadata fences through
            // readback even if the caller stops waiting.
            ensure_fences()?;
            #[cfg(target_os = "linux")]
            if disk.replacement_mount_lease_root().is_none() {
                return Err(Error::PreconditionFailed);
            }
            let Response::Inspected(verified) = disk
                .pool_meta_native_recovery(Request::Inspect {
                    object: PoolMetaNativeObject::PoolBin,
                })
                .await?
            else {
                return Err(Error::PreconditionFailed);
            };
            if verified.disk_id != disk_id || !verified.backups.is_empty() || verified.current.as_ref() != Some(&replacement) {
                return Err(Error::PreconditionFailed);
            }
        }
        ensure_fences()
    }

    /// Whether a replacement set owns this pool's `pool.bin` replica.
    /// Placement is determined by the same hash as metadata writes, never by
    /// whether a shard is currently readable on the replacement disk.
    pub fn replacement_pool_metadata_required(&self, pool_index: usize, set_index: usize) -> Result<bool> {
        let pool = self
            .pools
            .get(pool_index)
            .ok_or_else(|| invalid_heal_pool_index(pool_index, self.pools.len()))?;
        let target_set = pool.get_disks_for_heal_object(
            POOL_META_NAME,
            &HealOpts {
                set: Some(set_index),
                ..Default::default()
            },
        )?;
        Ok(Arc::ptr_eq(&target_set, &pool.get_disks_by_key(POOL_META_NAME)))
    }

    /// Read the published bucket identity without fabricating or migrating metadata.
    /// Absence is distinct from quorum, corruption and transaction-fence failures.
    pub fn replacement_bucket_incarnation_from_disk<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
    ) -> futures::future::BoxFuture<'a, Result<Option<uuid::Uuid>>> {
        Box::pin(async move {
            let transaction =
                crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_read_lock_in(&self.ctx, bucket).await?;
            let incarnation = crate::bucket::metadata::load_bucket_incarnation(self.clone(), bucket).await?;
            if transaction.is_lock_lost() {
                return Err(Error::PreconditionFailed);
            }
            Ok(incarnation)
        })
    }

    /// Restore the bucket configuration and incarnation before retiring a replacement marker.
    pub fn heal_replacement_bucket_metadata<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        opts: &'a HealOpts,
        targets: &'a [String],
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            // Reject an invalid request before touching the drives so callers keep
            // the PreconditionFailed contract for bad buckets and options.
            if opts.pool.is_none()
                || opts.set.is_none()
                || targets.is_empty()
                || opts.dry_run
                || opts.no_lock
                || check_valid_bucket_name_strict(bucket).is_err()
            {
                return Err(Error::PreconditionFailed);
            }
            let expected = self.bucket_incarnation_id_from_disk(bucket).await?;
            self.heal_replacement_bucket_metadata_at_incarnation(bucket, expected, opts, targets)
                .await
        })
    }

    /// Keep a replacement pass bound to its admitted bucket through metadata commit.
    pub fn heal_replacement_bucket_metadata_at_incarnation<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        expected: uuid::Uuid,
        opts: &'a HealOpts,
        targets: &'a [String],
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            use crate::bucket::metadata::{BUCKET_INCARNATION_FILE, BUCKET_METADATA_FILE};
            use crate::bucket::metadata_sys::acquire_bucket_metadata_transaction_read_lock_in;

            let (Some(pool_index), Some(set_index)) = (opts.pool, opts.set) else {
                return Err(Error::PreconditionFailed);
            };
            if targets.is_empty() || opts.dry_run || opts.no_lock || check_valid_bucket_name_strict(bucket).is_err() {
                return Err(Error::PreconditionFailed);
            }
            let pool = self
                .pools
                .get(pool_index)
                .ok_or_else(|| invalid_heal_pool_index(pool_index, self.pools.len()))?;
            let target_set = pool.get_disks_for_heal_object(BUCKET_METADATA_FILE, opts)?;
            if targets.iter().any(|target| {
                target_set
                    .set_endpoints
                    .iter()
                    .filter(|endpoint| endpoint.to_string() == *target)
                    .count()
                    != 1
            }) {
                return Err(Error::PreconditionFailed);
            }
            let objects: Vec<_> = [BUCKET_METADATA_FILE, BUCKET_INCARNATION_FILE]
                .into_iter()
                .map(|file| format!("{}/{bucket}/{file}", disk::BUCKET_META_PREFIX))
                .filter(|object| Arc::ptr_eq(&target_set, &pool.get_disks_by_key(object)))
                .collect();
            if objects.is_empty() {
                return Ok(());
            }

            // Read the persisted identity without lazy migration: a replacement
            // must never turn lost configuration into newly fabricated defaults.
            let targets = targets.to_vec();
            self.run_bucket_heal_at_incarnation(bucket, expected, opts, move |store, bucket, opts| async move {
                // Match config writers: lifecycle, metadata transaction, object locks.
                // Keep the transaction stable through target readback, including when
                // the caller is cancelled and the storage owner finishes its write.
                let transaction = acquire_bucket_metadata_transaction_read_lock_in(&store.ctx, &bucket).await?;
                for object in objects {
                    let scope = bucket_heal_scope(&bucket).ok_or(Error::PreconditionFailed)?;
                    scope.check()?;
                    if transaction.is_lock_lost() {
                        return Err(Error::PreconditionFailed);
                    }
                    // Config objects occupy one pool, unlike pool.bin. Require a
                    // successful all-pool lookup before accepting another pool's ownership.
                    if !store.single_pool() {
                        let (owner, _) = store
                            .get_pool_info_for_delete_marker(RUSTFS_META_BUCKET, &object, &ObjectOptions::default())
                            .await?;
                        if owner.index != pool_index {
                            continue;
                        }
                    }
                    let metadata_opts = HealOpts { remove: false, ..opts };
                    let (result, error) = store.heal_object(RUSTFS_META_BUCKET, &object, "", &metadata_opts).await?;
                    if let Some(error) = error {
                        return Err(error);
                    }
                    for target in &targets {
                        let mut drives = result.after.drives.iter().filter(|drive| &drive.endpoint == target);
                        if !drives.next().is_some_and(|drive| drive.state == "ok") || drives.next().is_some() {
                            return Err(Error::PreconditionFailed);
                        }
                    }
                    if !store
                        .replacement_targets_have_version(RUSTFS_META_BUCKET, &object, "", pool_index, set_index, &targets)
                        .await?
                    {
                        return Err(Error::PreconditionFailed);
                    }
                }
                if transaction.is_lock_lost() {
                    return Err(Error::PreconditionFailed);
                }
                Ok(())
            })
            .await
        })
    }

    /// Return online formatted drive counts for every live `(pool_idx, set_idx)` in the cluster.
    pub fn online_drive_counts_by_set(&self) -> futures::future::BoxFuture<'_, Vec<((u32, u32), usize)>> {
        Box::pin(async move {
            let mut counts = Vec::new();
            for pool in &self.pools {
                let Ok(pool_idx) = u32::try_from(pool.pool_idx) else {
                    continue;
                };
                for set in &pool.disk_set {
                    let Ok(set_idx) = u32::try_from(set.set_index) else {
                        continue;
                    };
                    let (disks, _) = set.get_online_disks_with_healing(false).await;
                    counts.push(((pool_idx, set_idx), disks.len()));
                }
            }
            counts
        })
    }

    /// Return every live erasure set selected by an object-heal scope.
    pub fn heal_erasure_set_scopes<'a>(
        &'a self,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<Vec<(usize, usize)>>> {
        Box::pin(async move {
            let pools = self.get_pools_for_heal_object(opts)?;
            let pool_meta = self.pool_meta.read().await;
            let mut scopes = Vec::new();

            for pool in pools {
                let suspended_complete = pool_meta.is_suspended(pool.pool_idx).then(|| {
                    pool_meta
                        .pools
                        .get(pool.pool_idx)
                        .and_then(|status| status.decommission.as_ref())
                        .is_some_and(|decommission| decommission.complete)
                });
                if let Some(complete) = suspended_complete {
                    if opts.pool.is_some() {
                        return Err(if complete {
                            StorageError::InvalidArgument(
                                "heal".to_string(),
                                "pool".to_string(),
                                format!("heal pool {} has completed decommission", pool.pool_idx),
                            )
                        } else {
                            Error::SlowDown
                        });
                    }
                    continue;
                }

                if let Some(set_idx) = opts.set {
                    if set_idx >= pool.disk_set.len() {
                        return Err(StorageError::InvalidArgument(
                            "heal".to_string(),
                            "set".to_string(),
                            format!(
                                "invalid heal set index {set_idx} for pool {} with {} sets",
                                pool.pool_idx,
                                pool.disk_set.len()
                            ),
                        ));
                    }
                    scopes.push((pool.pool_idx, set_idx));
                } else {
                    scopes.extend((0..pool.disk_set.len()).map(|set_idx| (pool.pool_idx, set_idx)));
                }
            }

            if scopes.is_empty() {
                return Err(Error::SlowDown);
            }

            Ok(scopes)
        })
    }

    pub(super) fn handle_heal_format(
        &self,
        dry_run: bool,
    ) -> futures::future::BoxFuture<'_, Result<(HealResultItem, Option<Error>)>> {
        let span = tracing::info_span!("handle_heal_format", dry_run);
        Box::pin(
            async move {
                let mut r = HealResultItem {
                    heal_item_type: HealItemType::Metadata.to_string(),
                    detail: "disk-format".to_string(),
                    ..Default::default()
                };

                let mut count_no_heal = 0;
                let mut count_completed = 0;
                let mut first_error = None;
                for (pool_idx, pool) in self.pools.iter().enumerate() {
                    let (mut write_state, pool_guard, rebalance_guard, pool_meta, rebalance_meta) =
                        self.acquire_heal_format_fence(false).await?;
                    if pool_guard.is_lock_lost() || rebalance_guard.is_lock_lost() {
                        first_error.get_or_insert(heal_format_fence_lost_error());
                        break;
                    }
                    if let Some(skip) =
                        classify_heal_format_pool(pool_idx, &pool.endpoints.cmd_line, &pool_meta, rebalance_meta.current())
                    {
                        if matches!(skip, HealFormatPoolSkip::Completed) {
                            count_completed += 1;
                        } else {
                            first_error.get_or_insert(heal_format_pool_skip_error(skip));
                        }
                        continue;
                    }

                    let fence_lost = || {
                        let lost = pool_guard.is_lock_lost()
                            || rebalance_guard.is_lock_lost()
                            || write_state.ensure_write_safe("heal format write fence failed").is_err();
                        if lost {
                            write_state.block_writes_after_fence_loss();
                        }
                        lost
                    };
                    let (mut result, err) = pool.heal_format_with_fence(dry_run, fence_lost).await?;
                    if let Some(err) = err {
                        match err {
                            StorageError::NoHealRequired => {
                                count_no_heal += 1;
                            }
                            err => {
                                first_error.get_or_insert(err);
                            }
                        }
                    }
                    r.disk_count += result.disk_count;
                    r.set_count += result.set_count;
                    r.before.drives.append(&mut result.before.drives);
                    r.after.drives.append(&mut result.after.drives);

                    // A lease can be lost after the final write; fail closed before
                    // reporting the pool as successfully healed.
                    let fence_lost = pool_guard.is_lock_lost()
                        || rebalance_guard.is_lock_lost()
                        || write_state.ensure_write_safe("heal format publication fence failed").is_err();
                    if fence_lost {
                        write_state.block_writes_after_fence_loss();
                        first_error.get_or_insert(heal_format_fence_lost_error());
                        break;
                    }
                }
                if let Some(err) = first_error {
                    return Ok((r, Some(err)));
                }
                if count_no_heal + count_completed == self.pools.len() {
                    info!(
                        event = EVENT_HEAL_FORMAT_COMPLETED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_HEAL,
                        dry_run,
                        result = "no_heal_required",
                        pool_count = self.pools.len(),
                        "Heal format completed"
                    );
                    return Ok((r, Some(StorageError::NoHealRequired)));
                }
                info!(
                    event = EVENT_HEAL_FORMAT_COMPLETED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_HEAL,
                    dry_run,
                    result = "healed_or_inspected",
                    disk_count = r.disk_count,
                    set_count = r.set_count,
                    "Heal format completed"
                );
                Ok((r, None))
            }
            .instrument(span),
        )
    }

    /// Read-only admission for one legacy pre-format recovery handoff. The
    /// caller holds the target execution leases and validates their owners.
    pub fn replacement_preformat_retry_is_safe<'a>(
        &'a self,
        pool_index: usize,
        set_index: usize,
        targets: &'a [String],
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let pool = self
                .pools
                .get(pool_index)
                .ok_or_else(|| invalid_heal_pool_index(pool_index, self.pools.len()))?;
            let Some(set) = pool.disk_set.get(set_index) else {
                return Err(StorageError::PreconditionFailed);
            };
            let (write_state, pool_guard, rebalance_guard, pool_meta, rebalance_meta) =
                self.acquire_heal_format_fence(false).await?;
            if !matches!(rebalance_meta, HealFormatRebalance::Historical)
                || classify_heal_format_pool(pool_index, &pool.endpoints.cmd_line, &pool_meta, None).is_some()
                || targets.is_empty()
            {
                return Ok(false);
            }

            let mut slots = BTreeSet::new();
            let mut target_disks = Vec::with_capacity(targets.len());
            for target in targets {
                let Some((slot, endpoint)) = set
                    .set_endpoints
                    .iter()
                    .enumerate()
                    .find(|(_, endpoint)| endpoint.to_string() == *target)
                else {
                    return Ok(false);
                };
                if !endpoint.is_local || !slots.insert(slot) {
                    return Ok(false);
                }
                // Open the current mounted target; a cached disk handle can still
                // refer to the previous disk at the same endpoint.
                let target_disk = disk::new_disk(
                    endpoint,
                    &disk::DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await?;
                if !target_disk.is_blank_replacement_target().await? {
                    return Ok(false);
                }
                target_disks.push(target_disk);
            }

            let (_, error) = set
                .heal_replacement_format_with_fence(true, targets, || pool_guard.is_lock_lost() || rebalance_guard.is_lock_lost())
                .await?;
            write_state.ensure_write_safe("pre-format recovery admission fence failed")?;
            if pool_guard.is_lock_lost() || rebalance_guard.is_lock_lost() {
                return Err(heal_format_fence_lost_error());
            }
            for target_disk in target_disks {
                if !target_disk.is_blank_replacement_target().await? {
                    return Ok(false);
                }
            }
            Ok(error.is_none())
        })
    }

    pub fn heal_replacement_format<'a>(
        &'a self,
        dry_run: bool,
        pool_index: usize,
        set_index: usize,
        targets: &'a [String],
    ) -> futures::future::BoxFuture<'a, Result<(HealResultItem, Option<Error>)>> {
        let span = tracing::info_span!("heal_replacement_format", dry_run, pool_index, set_index, target_count = targets.len());
        Box::pin(
            async move {
                let pool = self
                    .pools
                    .get(pool_index)
                    .ok_or_else(|| invalid_heal_pool_index(pool_index, self.pools.len()))?;
                let set = pool.disk_set.get(set_index).cloned().ok_or_else(|| {
                    StorageError::InvalidArgument(
                        "heal".to_string(),
                        "set".to_string(),
                        format!("invalid heal set index {set_index} for pool {pool_index}"),
                    )
                })?;

                let (mut write_state, pool_guard, rebalance_guard, pool_meta, rebalance_meta) =
                    self.acquire_heal_format_fence(false).await?;
                if let Some(skip) =
                    classify_heal_format_pool(pool_index, &pool.endpoints.cmd_line, &pool_meta, rebalance_meta.current())
                {
                    return Ok((HealResultItem::default(), Some(heal_format_pool_skip_error(skip))));
                }

                let fence_lost = || {
                    let lost = pool_guard.is_lock_lost()
                        || rebalance_guard.is_lock_lost()
                        || write_state
                            .ensure_write_safe("replacement format write fence failed")
                            .is_err();
                    if lost {
                        write_state.block_writes_after_fence_loss();
                    }
                    lost
                };
                let result = set.heal_replacement_format_with_fence(dry_run, targets, fence_lost).await?;
                let fence_lost = pool_guard.is_lock_lost()
                    || rebalance_guard.is_lock_lost()
                    || write_state
                        .ensure_write_safe("replacement format publication fence failed")
                        .is_err();
                if fence_lost {
                    write_state.block_writes_after_fence_loss();
                    return Ok((result.0, Some(heal_format_fence_lost_error())));
                }
                Ok(result)
            }
            .instrument(span),
        )
    }

    pub fn replacement_targets_have_version<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: &'a str,
        pool_index: usize,
        set_index: usize,
        targets: &'a [String],
    ) -> futures::future::BoxFuture<'a, Result<bool>> {
        let span = tracing::info_span!(
            "replacement_targets_have_version",
            bucket,
            object,
            version_id,
            pool_index,
            set_index,
            target_count = targets.len()
        );
        Box::pin(
            async move {
                let object = encode_dir_object(object);
                let pool = self
                    .pools
                    .get(pool_index)
                    .ok_or_else(|| invalid_heal_pool_index(pool_index, self.pools.len()))?;
                let set = pool.disk_set.get(set_index).ok_or_else(|| {
                    StorageError::InvalidArgument(
                        "heal".to_string(),
                        "set".to_string(),
                        format!("invalid heal set index {set_index} for pool {pool_index}"),
                    )
                })?;

                set.replacement_targets_have_version(bucket, &object, version_id, targets)
                    .await
                    .map_err(Into::into)
            }
            .instrument(span),
        )
    }

    /// Check only the selected set. A different pool's absence cannot certify
    /// a configuration entry on this replacement.
    ///
    /// # Errors
    /// Returns a storage error if the object lock or metadata read fails.
    pub async fn replacement_iam_remnant(&self, object: &str, opts: &HealOpts, targets: &[String]) -> Result<bool> {
        let (Some(pool), Some(set)) = (opts.pool, opts.set) else {
            return Ok(false);
        };
        let Some(set) = self.pools.get(pool).and_then(|p| p.disk_set.get(set)) else {
            return Ok(false);
        };
        Ok(set.replacement_iam_remnant(object, targets).await?)
    }

    pub(super) fn handle_heal_bucket<'a>(
        &'a self,
        bucket: &'a str,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<HealResultItem>> {
        let span = tracing::info_span!("handle_heal_bucket", bucket, ?opts);
        Box::pin(
            async move {
                // A bucket heal that removes bucket volumes needs the lifecycle writer, so
                // the removal cannot interleave with bucket creation or deletion, or with
                // an object commit, which hold the lifecycle lock. Without `recreate`, a
                // bucket missing in every pool switches the heal to remove mode; with
                // `remove`, the heal removes empty volumes even under `recreate`. Probe
                // without the lifecycle lock first: a heal that resolves to recreate only
                // needs no writer. Otherwise take the writer, as bucket creation and
                // deletion do, and probe again under it. An incarnation-bound heal owns the
                // lifecycle lock already: under the writer it may remove, under the reader
                // it refuses. The lifecycle lock comes before the movement snapshot, so the
                // snapshot is released while the writer is taken.
                let movement_gate = self.ctx.data_movement_operation_gate();
                let mut _movement_guard = movement_gate.read().await;
                // Pool metadata that needs recovery and a fenced target pool block every
                // bucket heal; report them before probing the peers, as the guarded checks
                // below do.
                self.pool_meta_save_gate
                    .read()
                    .await
                    .ensure_write_safe("bucket heal cannot run while pool metadata requires recovery")?;
                ensure_heal_pool_target(&*self.pool_meta.read().await, opts)?;
                let scope = bucket_heal_scope(bucket).filter(|scope| std::ptr::eq(scope.store.as_ref(), self));
                let (lifecycle_guard, probe) = if let Some(scope) = &scope {
                    let probe = self.peer_sys.probe_heal_bucket(bucket, opts).await?;
                    if !scope.holds_lifecycle_writer() {
                        reject_bucket_removal_under_lifecycle_reader(bucket, probe.removes_volumes(), opts.dry_run)?;
                    }
                    (None, Some(probe))
                } else if self.bucket_heal_may_remove_volumes(bucket, opts) {
                    let probe = self.peer_sys.probe_heal_bucket(bucket, opts).await?;
                    if probe.removes_volumes() {
                        drop(_movement_guard);
                        let guard = self.acquire_bucket_lifecycle_write_lock(bucket).await?;
                        _movement_guard = movement_gate.read().await;
                        (Some(guard), Some(self.peer_sys.probe_heal_bucket(bucket, opts).await?))
                    } else {
                        (None, Some(probe))
                    }
                } else {
                    (None, None)
                };
                let ensure_lifecycle_held = || {
                    if lifecycle_guard
                        .as_ref()
                        .is_some_and(|guard| bucket_heal_lifecycle_writer_lost(bucket, guard))
                        || scope
                            .as_ref()
                            .is_some_and(|scope| scope.holds_lifecycle_writer() && scope.is_lock_lost())
                    {
                        Err(bucket_heal_lifecycle_writer_lost_error(bucket))
                    } else {
                        Ok(())
                    }
                };
                let save_guard = self.pool_meta_save_gate.write().await;
                save_guard.ensure_write_safe("bucket heal cannot run while pool metadata requires recovery")?;
                let mut fenced_pools = BTreeSet::new();
                {
                    let pool_meta = self.pool_meta.read().await;
                    fenced_pools.extend((0..pool_meta.pools.len()).filter(|pool_idx| pool_meta.is_suspended(*pool_idx)));
                    ensure_heal_pool_target(&pool_meta, opts)?;
                }

                let dispatch_fenced_pools = fenced_pools.iter().copied().collect::<Vec<_>>();
                drop(save_guard);
                ensure_lifecycle_held()?;
                let mut res = self
                    .peer_sys
                    .heal_bucket_with_fence_from_movement_guarded_coordinator(bucket, opts, &dispatch_fenced_pools, probe)
                    .await
                    .map_err(bucket_heal_peer_error)?;
                ensure_lifecycle_held()?;
                {
                    let pool_meta = self.pool_meta.read().await;
                    fenced_pools.extend((0..pool_meta.pools.len()).filter(|pool_idx| pool_meta.is_suspended(*pool_idx)));
                }
                if !fenced_pools.is_empty() {
                    let pools = fenced_pools.iter().map(usize::to_string).collect::<Vec<_>>().join(", ");
                    res.detail = format!("skipped: bucket-volume heal fenced on decommission-suspended pool(s): {pools}");
                }

                Ok(res)
            }
            .instrument(span),
        )
    }

    /// Whether a bucket heal can remove volumes and then needs its own lifecycle
    /// writer: with `remove`, even under `recreate`, or without `recreate`, when the
    /// bucket may resolve to remove mode.
    fn bucket_heal_may_remove_volumes(&self, bucket: &str, opts: &HealOpts) -> bool {
        (opts.remove || !opts.recreate)
            && !opts.dry_run
            && !opts.no_lock
            && !self.ctx.lock_manager().is_disabled()
            && !super::utils::is_reserved_or_invalid_bucket(bucket, false)
    }

    pub(super) fn handle_heal_object<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        version_id: &'a str,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<(HealResultItem, Option<Error>)>> {
        let span = tracing::trace_span!(
            "handle_heal_object",
            bucket = %bucket,
            object = %object,
            version_id = %version_id
        );
        Box::pin(
            async move {
                let mut absence = None;
                let heal = self.handle_heal_object_with_absence(
                    bucket,
                    object,
                    version_id,
                    opts,
                    &mut absence,
                    crate::set_disk::AbsenceProofRequest {
                        retirement: None,
                        allow_unversioned: false,
                    },
                );
                match bucket_metadata_prefix_owner(bucket, object) {
                    Some(owner) if !opts.dry_run && !opts.no_lock => self.heal_bucket_metadata_object(owner, object, heal).await,
                    _ => heal.await,
                }
            }
            .instrument(span),
        )
    }

    /// Run `heal` for an object below `owner`'s metadata prefix while the bucket
    /// cannot be deleted.
    ///
    /// Bucket deletion removes the prefix once, on every drive in parallel and
    /// without object locks. A repair that reads the drives which still have the
    /// object would restore it on the others, where nothing removes it again.
    ///
    /// Lock order: bucket lifecycle, then data movement, then object namespace.
    async fn heal_bucket_metadata_object(
        &self,
        owner: &str,
        object: &str,
        heal: impl Future<Output = Result<(HealResultItem, Option<Error>)>> + Send,
    ) -> Result<(HealResultItem, Option<Error>)> {
        // Reacquiring the reader behind a queued writer would deadlock with the
        // lifecycle lock this scope already holds.
        if let Some(scope) = bucket_heal_scope(owner).filter(|scope| std::ptr::eq(scope.store.as_ref(), self)) {
            scope.ensure_held()?;
            return heal.await;
        }
        let guard = self.acquire_bucket_lifecycle_read_lock(owner).await?;
        // Copies left by a deleted bucket must not spread. Any other outcome,
        // such as too few drives answering, does not prove the bucket is gone.
        if let Err(error) = self.get_bucket_info_from_sets(owner, &BucketOptions::default()).await
            && crate::error::is_err_strict_volume_not_found(&error)
        {
            return Ok((
                HealResultItem::default(),
                Some(StorageError::ObjectNotFound(RUSTFS_META_BUCKET.to_owned(), object.to_owned())),
            ));
        }
        super::bucket::await_bucket_namespace_operation(Some(&guard), owner, "bucket metadata heal", heal).await
    }

    pub fn heal_object_with_proof<'a>(
        self: &'a Arc<Self>,
        bucket: &'a str,
        object: &'a str,
        version_id: &'a str,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<HealObjectStorageResult>> {
        Box::pin(async move {
            if !opts.dry_run
                && !opts.no_lock
                && !self.ctx.lock_manager().is_disabled()
                && !super::utils::is_reserved_or_invalid_bucket(bucket, false)
                && bucket_heal_scope(bucket).is_none_or(|scope| !std::ptr::eq(scope.store.as_ref(), self.as_ref()))
                && let Ok(expected) = self.bucket_incarnation_id_from_disk(bucket).await
                && !expected.is_nil()
            {
                return self
                    .heal_object_at_incarnation(bucket, object, version_id, expected, opts)
                    .await;
            }
            if !opts.dry_run
                && !opts.no_lock
                && bucket_metadata_prefix_owner(bucket, object).is_some_and(|owner| bucket_heal_scope(owner).is_none())
            {
                // As in a bucket heal scope: dropping the caller must not release
                // the lifecycle reader while the repair is still committing.
                let store = self.clone();
                let (bucket, object, version_id) = (bucket.to_owned(), object.to_owned(), version_id.to_owned());
                let opts = *opts;
                return tokio::spawn(with_optional_resource_unit(current_resource_unit(), async move {
                    store
                        .heal_object_with_absence_proof(&bucket, &object, &version_id, &opts, false)
                        .await
                }))
                .await
                .map_err(|error| Error::other_with_context("bucket metadata heal owner task failed", error))?;
            }
            self.heal_object_with_absence_proof(bucket, object, version_id, opts, false)
                .await
        })
    }

    async fn heal_object_with_authoritative_absence_proof(
        &self,
        bucket: &str,
        object: &str,
        version_id: &str,
        opts: &HealOpts,
    ) -> Result<HealObjectStorageResult> {
        let mut result = self
            .heal_object_with_absence_proof(bucket, object, version_id, opts, true)
            .await?;
        // The report carries the caller's ID. The selected storage version is
        // recorded independently in resolved_version_id.
        if version_id.is_empty() && result.item.version_id == crate::set_disk::SetDisks::MRF_NULL_VERSION {
            result.item.version_id.clear();
        }
        Ok(result)
    }

    async fn heal_object_with_absence_proof(
        &self,
        bucket: &str,
        object: &str,
        version_id: &str,
        opts: &HealOpts,
        durable_mrf: bool,
    ) -> Result<HealObjectStorageResult> {
        // A durable unversioned write targets the null slot even in diagnostic
        // modes. Keep the original ID for the receipt that matches the intent.
        let selector = if durable_mrf && version_id.is_empty() {
            crate::set_disk::SetDisks::MRF_NULL_VERSION
        } else {
            version_id
        };
        // Object heal may recreate a missing bucket volume before committing a
        // shard. Keep the current bucket generation fenced for the whole
        // operation, including the ordinary unversioned path.
        if opts.dry_run || opts.no_lock || super::utils::is_reserved_or_invalid_bucket(bucket, false) {
            let (item, error) = self.handle_heal_object(bucket, object, selector, opts).await?;
            return Ok(HealObjectStorageResult {
                item,
                error,
                absence: None,
            });
        }

        // Match object publication: bucket lifecycle before capacity and object
        // namespace locks. Keep the incarnation pinned through proof delivery.
        // Reuse the admission's owner: reacquiring a read lock behind a queued
        // lifecycle writer would deadlock with the read lock we already hold.
        let scope = bucket_heal_scope(bucket).filter(|scope| std::ptr::eq(scope.store.as_ref(), self));
        let guard = if let Some(scope) = &scope {
            scope.ensure_held()?;
            None
        } else {
            Some(self.acquire_bucket_lifecycle_read_lock(bucket).await?)
        };
        let lifecycle_guard = scope
            .as_ref()
            .and_then(|scope| scope.lifecycle_guard())
            .or(guard.as_ref())
            .ok_or_else(|| Error::other("bucket heal requires a held lifecycle guard"))?;
        let fence_is_lost = || {
            scope.as_ref().is_some_and(|scope| scope.is_lock_lost())
                || guard.as_ref().is_some_and(NamespaceLockGuard::is_lock_lost)
                || lifecycle_guard.is_lock_lost()
        };
        let retirement = crate::bucket::retirement::MarkerRetirementContext {
            store: crate::bucket::metadata_sys::object_store_if_initialized_in(&self.ctx).await,
            current_incarnation: if let Some(scope) = &scope {
                Some(scope.incarnation)
            } else {
                self.bucket_incarnation_id_from_disk(bucket)
                    .await
                    .ok()
                    .filter(|id| !id.is_nil())
            },
            lifecycle_guard,
        };
        let mut proofs = None;
        let (item, mut error) = self
            .handle_heal_object_with_absence(
                bucket,
                object,
                selector,
                opts,
                &mut proofs,
                crate::set_disk::AbsenceProofRequest {
                    retirement: Some(&retirement),
                    allow_unversioned: durable_mrf,
                },
            )
            .await?;
        let corrupt_index_discarded = proofs
            .as_ref()
            .is_some_and(|proofs| proofs.iter().any(|proof| proof.corrupt_index_discarded));
        if corrupt_index_discarded && fence_is_lost() {
            return Err(Error::NamespaceLockQuorumUnavailable {
                mode: "write",
                bucket: bucket.to_owned(),
                object: object.to_owned(),
                required: 1,
                achieved: 0,
            });
        }
        // Read the authoritative incarnation only for an absence candidate.
        // The lifecycle guard has pinned it throughout the storage operation.
        let incarnation = if proofs.is_some() && !fence_is_lost() {
            if let Some(scope) = &scope {
                Some(scope.incarnation)
            } else if corrupt_index_discarded {
                let id = self.bucket_incarnation_id_from_disk(bucket).await?;
                (!id.is_nil()).then_some(id)
            } else {
                self.bucket_incarnation_id_from_disk(bucket)
                    .await
                    .ok()
                    .filter(|id| !id.is_nil())
            }
        } else {
            None
        };
        let absence = match (incarnation, proofs) {
            (Some(incarnation), Some(proofs)) if !fence_is_lost() => {
                let removed = proofs.iter().any(|proof| proof.removed);
                Some(HealObjectAbsenceProof {
                    bucket: bucket.to_owned(),
                    object: object.to_owned(),
                    version_id: version_id.to_owned(),
                    bucket_incarnation_id: incarnation,
                    pool_index: opts.pool,
                    set_index: opts.set,
                    removed,
                    corrupt_index_discarded,
                    locations: proofs.into_iter().map(|proof| (proof.pool_index, proof.set_index)).collect(),
                })
            }
            _ => None,
        };
        if absence.is_some() {
            error = None;
        }
        Ok(HealObjectStorageResult { item, error, absence })
    }

    async fn discard_corrupt_single_drive_index_with_absence_proof(
        &self,
        bucket: &str,
        object: &str,
        opts: &HealOpts,
    ) -> Result<Option<HealObjectStorageResult>> {
        if opts.dry_run || opts.no_lock || opts.read_repair || super::utils::is_reserved_or_invalid_bucket(bucket, false) {
            return Ok(None);
        }
        let scope = bucket_heal_scope(bucket).filter(|scope| std::ptr::eq(scope.store.as_ref(), self));
        let guard = if let Some(scope) = &scope {
            scope.ensure_held()?;
            None
        } else {
            Some(self.acquire_bucket_lifecycle_read_lock(bucket).await?)
        };
        let lifecycle_guard = scope
            .as_ref()
            .and_then(|scope| scope.lifecycle_guard())
            .or(guard.as_ref())
            .ok_or_else(|| Error::other("bucket heal requires a held lifecycle guard"))?;
        let fence_is_lost = || {
            scope.as_ref().is_some_and(|scope| scope.is_lock_lost())
                || guard.as_ref().is_some_and(NamespaceLockGuard::is_lock_lost)
                || lifecycle_guard.is_lock_lost()
        };
        let retirement = crate::bucket::retirement::MarkerRetirementContext {
            store: crate::bucket::metadata_sys::object_store_if_initialized_in(&self.ctx).await,
            current_incarnation: if let Some(scope) = &scope {
                Some(scope.incarnation)
            } else {
                self.bucket_incarnation_id_from_disk(bucket)
                    .await
                    .ok()
                    .filter(|id| !id.is_nil())
            },
            lifecycle_guard,
        };
        let mut proofs = None;
        let Some((item, mut error)) = self
            .handle_discard_corrupt_single_drive_index(
                bucket,
                object,
                opts,
                &mut proofs,
                crate::set_disk::AbsenceProofRequest {
                    retirement: Some(&retirement),
                    allow_unversioned: true,
                },
            )
            .await?
        else {
            return Ok(None);
        };
        if fence_is_lost() {
            return Err(Error::NamespaceLockQuorumUnavailable {
                mode: "write",
                bucket: bucket.to_owned(),
                object: object.to_owned(),
                required: 1,
                achieved: 0,
            });
        }
        let incarnation = if proofs.is_some() {
            if let Some(scope) = &scope {
                Some(scope.incarnation)
            } else {
                let id = self.bucket_incarnation_id_from_disk(bucket).await?;
                (!id.is_nil()).then_some(id)
            }
        } else {
            None
        };
        let absence = match (incarnation, proofs) {
            (Some(incarnation), Some(proofs)) if !fence_is_lost() => {
                let removed = proofs.iter().any(|proof| proof.removed);
                let corrupt_index_discarded = proofs.iter().any(|proof| proof.corrupt_index_discarded);
                Some(HealObjectAbsenceProof {
                    bucket: bucket.to_owned(),
                    object: object.to_owned(),
                    version_id: String::new(),
                    bucket_incarnation_id: incarnation,
                    pool_index: opts.pool,
                    set_index: opts.set,
                    removed,
                    corrupt_index_discarded,
                    locations: proofs.into_iter().map(|proof| (proof.pool_index, proof.set_index)).collect(),
                })
            }
            _ => None,
        };
        if absence.is_some() {
            error = None;
        }
        Ok(Some(HealObjectStorageResult { item, error, absence }))
    }

    async fn handle_discard_corrupt_single_drive_index(
        &self,
        bucket: &str,
        object: &str,
        opts: &HealOpts,
        absence: &mut Option<Vec<crate::set_disk::HealedObjectAbsence>>,
        proof: crate::set_disk::AbsenceProofRequest<'_>,
    ) -> Result<Option<(HealResultItem, Option<Error>)>> {
        let object = encode_dir_object(object);
        *absence = None;
        let pools = self.get_pools_for_heal_object(opts)?;
        if pools.len() != 1 {
            return Ok(None);
        }
        let pool = &pools[0];
        {
            let pool_meta = self.pool_meta.read().await;
            if pool_meta.is_suspended(pool.pool_idx) {
                return Ok(None);
            }
        }
        if is_pool_meta_object(bucket, &object) {
            return Ok(None);
        }
        let capacity_store = (!self.single_pool()).then_some(self);
        let Some((mut item, error, proof)) = pool
            .discard_corrupt_single_drive_index(bucket, &object, opts, proof, capacity_store)
            .await?
        else {
            return Ok(None);
        };
        item.object = decode_dir_object(&item.object);
        if let Some(proof) = proof {
            *absence = Some(vec![proof]);
        }
        Ok(Some((item, error)))
    }

    async fn handle_heal_object_with_absence(
        &self,
        bucket: &str,
        object: &str,
        version_id: &str,
        opts: &HealOpts,
        absence: &mut Option<Vec<crate::set_disk::HealedObjectAbsence>>,
        proof: crate::set_disk::AbsenceProofRequest<'_>,
    ) -> Result<(HealResultItem, Option<Error>)> {
        trace!(
            event = EVENT_HEAL_OBJECT_STARTED,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_HEAL,
            bucket = %bucket,
            object = %object,
            version_id = %version_id,
            remove = opts.remove,
            scan_mode = ?opts.scan_mode,
            "Heal object started"
        );
        let object = encode_dir_object(object);

        *absence = None;
        let pools = self.get_pools_for_heal_object(opts)?;
        let requested_pool_count = pools.len();
        if let Some(set_idx) = opts.set {
            for pool in &pools {
                if set_idx >= pool.disk_set.len() {
                    let err = StorageError::InvalidArgument(
                        "heal".to_string(),
                        "set".to_string(),
                        format!(
                            "invalid heal set index {set_idx} for pool {} with {} sets",
                            pool.pool_idx,
                            pool.disk_set.len()
                        ),
                    );
                    if opts.pool.is_some() {
                        return Err(err);
                    }
                    return Ok((HealResultItem::default(), Some(err)));
                }
            }
        }
        #[cfg(test)]
        let store_id = self.id;

        let mut heal_pools = Vec::with_capacity(pools.len());
        for pool in pools.iter() {
            let suspended_complete = {
                let pool_meta = self.pool_meta.read().await;
                pool_meta.is_suspended(pool.pool_idx).then(|| {
                    pool_meta
                        .pools
                        .get(pool.pool_idx)
                        .and_then(|status| status.decommission.as_ref())
                        .is_some_and(|decommission| decommission.complete)
                })
            };
            if let Some(complete) = suspended_complete {
                if opts.dry_run && !complete {
                    // A dry run only classifies what it reads. It must remain
                    // able to diagnose a pool whose decommission has not
                    // completed, which is when operators need the evidence;
                    // mutating heals keep deferring until the pool settles.
                    heal_pools.push(Arc::clone(pool));
                    continue;
                }
                if opts.pool.is_some() {
                    let _ = pool.get_disks_for_heal_object(&object, opts)?;
                    let err = if complete {
                        StorageError::InvalidArgument(
                            "heal".to_string(),
                            "pool".to_string(),
                            format!("heal pool {} has completed decommission", pool.pool_idx),
                        )
                    } else {
                        Error::SlowDown
                    };
                    return Ok((HealResultItem::default(), Some(err)));
                }
                continue;
            }
            heal_pools.push(Arc::clone(pool));
        }
        let results = if is_pool_meta_object(bucket, &object) && !opts.no_lock && !heal_pools.is_empty() {
            let target_pool_indices = heal_pools.iter().map(|pool| pool.pool_idx).collect::<Vec<_>>();
            match self.acquire_pool_meta_object_heal_fence(&target_pool_indices).await {
                Ok((pool_meta_guard, admissions, mut save_guard)) => {
                    let fixed_set = self.pools.first().and_then(|pool| pool.disk_set.first()).cloned();
                    let mut results = Vec::with_capacity(heal_pools.len());
                    // The metadata writer is shared across these repairs. Keep
                    // its mutable write state in the original lock order; each
                    // target still fans out to its disks concurrently.
                    for (pool, admission) in heal_pools.iter().zip(admissions) {
                        let pool = Arc::clone(pool);
                        let pool_object = object.clone();
                        let fixed_set = fixed_set.clone();
                        let pool_meta_guard = Arc::clone(&pool_meta_guard);
                        let mut opts = *opts;
                        let result = async {
                            admission?;
                            let fixed_set = fixed_set.ok_or_else(|| Error::other("pool metadata heal requires a fixed set"))?;
                            let target_set = pool.get_disks_for_heal_object(&pool_object, &opts)?;
                            opts.no_lock = fixed_set.shares_namespace_lock_domain(&target_set).await;
                            #[cfg(test)]
                            if !opts.no_lock {
                                crate::core::pools::notify_decommission_external_heal_target_lock_attempted();
                            }
                            #[cfg(test)]
                            crate::core::pools::notify_decommission_external_heal_operation_started(store_id);
                            self.heal_pool_meta_object_with_cas(&pool, version_id, &opts, proof, pool_meta_guard, &mut save_guard)
                                .await
                        }
                        .await;
                        results.push(result);
                    }
                    drop(pool_meta_guard);
                    drop(save_guard);
                    results
                }
                // The shared fence failed before any pool could produce a result.
                Err(err) => vec![Err(err)],
            }
        } else {
            let capacity_store = (!self.single_pool()).then_some(self);
            let futures = heal_pools
                .iter()
                .map(|pool| pool.heal_object_with_absence(bucket, &object, version_id, opts, proof, capacity_store));
            join_all(futures).await
        };

        let mut proofs = Vec::with_capacity(requested_pool_count);
        let mut pool_results = Vec::with_capacity(results.len());

        for res in results.into_iter() {
            match res {
                Ok((mut result, err, proof)) => {
                    if let Some(proof) = proof
                        && (err.is_none()
                            || err
                                .as_ref()
                                .is_some_and(|err| is_err_object_not_found(err) || is_err_version_not_found(err)))
                    {
                        proofs.push(proof);
                    }
                    result.object = decode_dir_object(&result.object);
                    pool_results.push((result, err));
                }
                Err(err) => pool_results.push((HealResultItem::default(), Some(err))),
            }
        }

        // Absence in one pool cannot discharge a responsibility covering other
        // pools, including skipped decommission sources or failed lookups.
        if requested_pool_count > 0 && proofs.len() == requested_pool_count {
            *absence = Some(proofs);
        }

        Ok(select_pool_heal_result(pool_results, version_id))
    }

    async fn heal_pool_meta_object_with_cas(
        &self,
        pool: &Arc<Sets>,
        version_id: &str,
        opts: &HealOpts,
        proof: crate::set_disk::AbsenceProofRequest<'_>,
        guard: Arc<NamespaceLockGuard>,
        state: &mut crate::core::pools::PoolMetaWriteState,
    ) -> Result<(HealResultItem, Option<Error>, Option<crate::set_disk::HealedObjectAbsence>)> {
        // Observe through the ordinary healer, but let only the owning pool
        // metadata CAS publish replacements. Its native conditions also cover
        // missing members without admitting an unconditional heal overwrite.
        let mut inspect_opts = *opts;
        inspect_opts.dry_run = true;
        let version = if Uuid::parse_str(version_id).is_ok_and(|version| version.is_nil()) {
            ""
        } else {
            version_id
        };
        let (before, error, absence) = pool
            .heal_object_with_absence(RUSTFS_META_BUCKET, POOL_META_NAME, version, &inspect_opts, proof, None)
            .await?;
        let target = pool.get_disks_for_heal_object(POOL_META_NAME, opts)?;
        let owns_replica = Arc::ptr_eq(&target, &pool.get_disks_by_key(POOL_META_NAME));
        let needs_repair = before
            .after
            .drives
            .iter()
            .any(|drive| pool_meta_drive_needs_repair(&drive.state));
        if opts.dry_run || error.is_some() || !owns_replica || !needs_repair {
            return Ok((before, error, absence));
        }
        if let Err(error) = self
            .heal_pool_meta_replica_under_fence(pool.pool_idx, Arc::clone(&guard), state)
            .await
        {
            return Ok((before, Some(error), None));
        }
        let (mut after, error, _) = pool
            .heal_object_with_absence(RUSTFS_META_BUCKET, POOL_META_NAME, version, &inspect_opts, proof, None)
            .await?;
        after.before = before.before;
        if guard.is_lock_lost() {
            return Ok((after, Some(Error::SlowDown), None));
        }
        if error.is_none() && !after.after.drives.is_empty() && after.after.drives.iter().all(|drive| drive.state == "ok") {
            after.metadata_verified = true;
            after.metadata_repair_verified = true;
        }
        Ok((after, error, None))
    }

    pub(super) fn handle_check_abandoned_parts<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        opts: &'a HealOpts,
    ) -> futures::future::BoxFuture<'a, Result<()>> {
        let span = tracing::trace_span!("handle_check_abandoned_parts", bucket, object, ?opts);
        Box::pin(
            async move {
                let object = encode_dir_object(object);
                let pools = self.get_pools_for_heal_object(opts)?;

                let mut futures = Vec::with_capacity(pools.len());
                for pool in pools.iter() {
                    futures.push(pool.check_abandoned_parts(bucket, &object, opts));
                }

                let mut first_error = None;
                for result in join_all(futures).await {
                    if let Err(err) = result
                        && first_error.is_none()
                    {
                        first_error = Some(err);
                    }
                }

                if let Some(err) = first_error {
                    return Err(err);
                }

                trace!(
                    event = EVENT_HEAL_ABANDONED_PARTS,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_HEAL,
                    state = "completed",
                    result = "ok",
                    bucket,
                    object,
                    dry_run = opts.dry_run,
                    "Heal abandoned parts completed"
                );

                Ok(())
            }
            .instrument(span),
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata_sys;
    use crate::cluster::rpc::PeerS3Client;
    use crate::config::com::{delete_config, read_config_no_lock_preserve_empty_with_metadata, save_config};
    use crate::core::pools::{
        DecommissionCapacityAdmission, DecommissionCapacityLockOrderBarrier, DecommissionErasureLayout,
        DecommissionPoolCapacityInfo, POOL_META_IDENTITY_NAME, PoolDecommissionInfo, PoolMetaReplicaState, PoolStatus,
        initialized_pool_meta_identity_for_test, set_decommission_capacity_info_overrides_for_test,
    };
    use crate::core::sets::HealFormatAfterSaveBarrier;
    use crate::disk::error::Result as DiskResult;
    use crate::disk::{DeleteOptions, DiskOption, DiskStore, FORMAT_CONFIG_FILE, format::FormatV3, new_disk};
    use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
    use crate::runtime::instance::InstanceContext;
    use crate::services::rebalance::{
        RebalanceInfo, RebalanceStats, test_three_pool_stores_with_isolated_node_contexts, test_two_pool_stores,
        test_two_pool_stores_with_three_drive_sets,
    };
    use crate::storage_api_contracts::bucket::{
        BucketInfo, BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions,
    };
    use crate::storage_api_contracts::object::{ObjectIO as _, ObjectOperations};
    use crate::store::init_format::{load_format_erasure, save_format_file};
    use crate::store::init_local_disks_with_instance_ctx;
    use rustfs_heal_contracts::heal_channel::DriveState;
    use tokio_util::sync::CancellationToken;

    fn pool_heal_item(object: &str) -> HealResultItem {
        HealResultItem {
            object: object.to_owned(),
            ..Default::default()
        }
    }

    #[test]
    fn pool_heal_result_preserves_first_failure_and_its_typed_source() {
        let quorum = Error::NamespaceLockQuorumUnavailable {
            mode: "write",
            bucket: "test-bucket".into(),
            object: "object".into(),
            required: 2,
            achieved: 1,
        };
        let (item, error) = select_pool_heal_result(
            [
                (pool_heal_item("missing"), Some(Error::FileNotFound)),
                (pool_heal_item("quorum"), Some(Error::from(DiskError::other(quorum)))),
                (pool_heal_item("later failure"), Some(Error::Unexpected)),
            ],
            "",
        );

        assert_eq!(item.object, "quorum");
        let Some(Error::Io(io)) = error else { panic!("expected wrapped storage error") };
        let source = io.get_ref().and_then(|source| source.downcast_ref::<Error>());
        assert!(matches!(source, Some(Error::NamespaceLockQuorumUnavailable {
            mode: "write", bucket, object, required: 2, achieved: 1,
        }) if bucket == "test-bucket" && object == "object"));
    }

    #[test]
    fn pool_heal_result_prefers_first_success_across_pools() {
        let (item, error) = select_pool_heal_result(
            [
                (pool_heal_item("failed"), Some(Error::Unexpected)),
                (pool_heal_item("first success"), None),
                (pool_heal_item("second success"), None),
            ],
            "",
        );
        assert_eq!(item.object, "first success");
        assert!(error.is_none());
    }

    #[test]
    fn pool_heal_result_reports_missing_for_the_requested_version() {
        for (version_id, expected_error) in [("", Error::FileNotFound), ("some-version", Error::FileVersionNotFound)] {
            let (item, error) = select_pool_heal_result(
                [
                    (pool_heal_item("missing object"), Some(Error::FileNotFound)),
                    (pool_heal_item("missing version"), Some(Error::FileVersionNotFound)),
                ],
                version_id,
            );
            assert_eq!(item.object, HealResultItem::default().object);
            assert_eq!(error, Some(expected_error));
        }
    }

    #[derive(Debug)]
    struct BlockingHealPeer {
        started: Arc<tokio::sync::Notify>,
        release: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl PeerS3Client for BlockingHealPeer {
        async fn heal_bucket(&self, _bucket: &str, _opts: &HealOpts) -> DiskResult<HealResultItem> {
            self.started.notify_one();
            self.release.notified().await;
            Ok(HealResultItem::default())
        }

        async fn make_bucket(&self, _bucket: &str, _opts: &MakeBucketOptions) -> DiskResult<()> {
            Ok(())
        }

        async fn list_bucket(&self, _opts: &BucketOptions) -> DiskResult<Vec<BucketInfo>> {
            Ok(Vec::new())
        }

        async fn delete_bucket(&self, _bucket: &str, _opts: &DeleteBucketOptions) -> DiskResult<()> {
            Ok(())
        }

        async fn get_bucket_info(&self, _bucket: &str, _opts: &BucketOptions) -> DiskResult<BucketInfo> {
            Ok(BucketInfo::default())
        }

        fn get_pools(&self) -> Option<Vec<usize>> {
            Some(vec![0, 1])
        }
    }

    #[derive(Debug)]
    struct WriterQueuedLocalHealPeer {
        movement_gate: Arc<tokio::sync::RwLock<()>>,
        writer_queued: Arc<tokio::sync::Notify>,
        writer_acquired: Arc<tokio::sync::Notify>,
    }

    #[async_trait::async_trait]
    impl PeerS3Client for WriterQueuedLocalHealPeer {
        async fn heal_bucket(&self, _bucket: &str, _opts: &HealOpts) -> DiskResult<HealResultItem> {
            let _movement_guard = self
                .movement_gate
                .try_read()
                .map_err(|_| crate::disk::error::DiskError::TooManyOpenFiles)?;
            Ok(HealResultItem::default())
        }

        async fn heal_bucket_with_fence_from_movement_guarded_coordinator(
            &self,
            _bucket: &str,
            _opts: &HealOpts,
            _fenced_pools: &[usize],
        ) -> DiskResult<HealResultItem> {
            Ok(HealResultItem::default())
        }

        async fn make_bucket(&self, _bucket: &str, _opts: &MakeBucketOptions) -> DiskResult<()> {
            Ok(())
        }

        async fn list_bucket(&self, _opts: &BucketOptions) -> DiskResult<Vec<BucketInfo>> {
            Ok(Vec::new())
        }

        async fn delete_bucket(&self, _bucket: &str, _opts: &DeleteBucketOptions) -> DiskResult<()> {
            Ok(())
        }

        async fn get_bucket_info(&self, _bucket: &str, _opts: &BucketOptions) -> DiskResult<BucketInfo> {
            let movement_gate = self.movement_gate.clone();
            let writer_acquired = self.writer_acquired.clone();
            tokio::spawn(async move {
                let _movement_guard = movement_gate.write().await;
                writer_acquired.notify_one();
            });
            while self.movement_gate.try_read().is_ok() {
                tokio::task::yield_now().await;
            }
            self.writer_queued.notify_one();
            Ok(BucketInfo::default())
        }

        fn get_pools(&self) -> Option<Vec<usize>> {
            Some(vec![0, 1])
        }
    }

    async fn minimal_heal_pool(pool_idx: usize, set_count: usize) -> Arc<Sets> {
        let format = FormatV3::new(set_count, 1);
        let endpoints = (0..set_count)
            .map(|set_idx| {
                let endpoint_url = format!("http://127.0.0.1:{}/data", 19000 + pool_idx + set_idx * 2);
                let mut endpoint = Endpoint::try_from(endpoint_url.as_str()).expect("endpoint should parse");
                endpoint.set_pool_index(pool_idx);
                endpoint.set_set_index(set_idx);
                endpoint.set_disk_index(0);
                endpoint
            })
            .collect::<Vec<_>>();
        Sets::new(
            vec![None; set_count],
            &PoolEndpoints {
                legacy: false,
                set_count,
                drives_per_set: 1,
                endpoints: Endpoints::from(endpoints),
                cmd_line: String::new(),
                platform: String::new(),
            },
            &format,
            pool_idx,
            0,
        )
        .await
        .expect("minimal pool should build")
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn delete_recovery_operator_discard_is_scoped_to_the_selected_pool() {
        let (root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = "operator-cross-pool";
        let key = "object";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let options = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        for (pool, contents) in store.pools.iter().zip([b"old bytes", b"new bytes"]) {
            pool.put_object(bucket, key, &mut PutObjReader::from_vec(contents.to_vec()), &options)
                .await
                .expect("put distinct pool copy");
        }
        let transaction = Uuid::new_v4();
        for disk in store.pools[0].disk_set[0].disk_inventory().await.into_iter().flatten() {
            disk.delete_version(
                bucket,
                key,
                rustfs_filemeta::FileInfo {
                    name: key.to_owned(),
                    ..Default::default()
                },
                false,
                DeleteOptions {
                    old_data_dir: Some(transaction),
                    ..Default::default()
                },
            )
            .await
            .expect("create legacy source pool residue");
        }
        let other_pool_metadata = (0..4)
            .map(|slot| root.path().join(format!("pool1-disk{slot}/{bucket}/{key}/xl.meta")))
            .map(|path| {
                let bytes = std::fs::read(&path).expect("other pool's live copy");
                (path, bytes)
            })
            .collect::<Vec<_>>();
        let proof = store
            .inspect_delete_residue(bucket, key, 0, 0)
            .await
            .expect("inspect source pool")
            .fingerprint
            .expect("source residue");
        assert!(matches!(
            store.discard_delete_residue(bucket, key, 1, 0, &proof).await,
            Err(StorageError::PreconditionFailed)
        ));
        assert_eq!(
            store
                .discard_delete_residue(bucket, key, 0, 0, &proof)
                .await
                .expect("scoped cleanup")
                .reclaimed,
            1
        );
        for (path, contents) in other_pool_metadata {
            assert_eq!(std::fs::read(path).expect("other pool remains live"), contents);
        }
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn delete_residue_inspection_survives_a_decommissioning_pool() {
        let (_root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = "residue-decommission-inspection";
        let key = "object";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let options = ObjectOptions {
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        store.pools[0]
            .put_object(bucket, key, &mut PutObjReader::from_vec(vec![9; 512 * 1024]), &options)
            .await
            .expect("put the key to inspect");
        store.pool_meta.write().await.pools[0].decommission = Some(PoolDecommissionInfo {
            start_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        });

        let inspection = store
            .inspect_delete_residue(bucket, key, 0, 0)
            .await
            .expect("a read-only inspection must not be refused by decommission state");
        assert_eq!(inspection.object, key);

        let error = store
            .discard_delete_residue(bucket, key, 0, 0, &"0".repeat(64))
            .await
            .expect_err("a discard must still require a settled pool");
        assert!(
            matches!(error, StorageError::SlowDown),
            "discard must keep deferring while the pool is decommissioning: {error:?}"
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn admin_bucket_recovery_recreates_missing_directories_at_current_incarnation() {
        let (root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = "admin-bucket-recovery";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create a committed bucket generation");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("persisted generation");
        for disk in 1..4 {
            tokio::fs::remove_dir(root.path().join(format!("pool0-disk{disk}/{bucket}")))
                .await
                .expect("remove only an empty fixture bucket directory");
        }
        store
            .heal_bucket_at_incarnation(bucket, incarnation, &HealOpts::default())
            .await
            .expect("default administrator recovery should use committed generation authority");
        for disk in 0..4 {
            assert!(root.path().join(format!("pool0-disk{disk}/{bucket}")).is_dir());
        }
        assert_eq!(
            store
                .bucket_incarnation_id_from_disk(bucket)
                .await
                .expect("recovered generation"),
            incarnation
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn admin_bucket_recovery_rejects_missing_corrupt_uncommitted_and_retired_authority() {
        let (root, store, shutdown) = multi_pool_heal_store().await;
        for state in ["missing", "corrupt", "uncommitted", "mismatched", "retired"] {
            let bucket = format!("recovery-authority-{state}");
            store
                .make_bucket(&bucket, &MakeBucketOptions::default())
                .await
                .expect("create fixture generation");
            let incarnation = store
                .bucket_incarnation_id_from_disk(&bucket)
                .await
                .expect("fixture identity");
            let (mut metadata, persisted) = metadata_sys::get_config_from_disk_with_presence_in(&store.ctx, &bucket)
                .await
                .expect("committed metadata");
            assert!(persisted && metadata.bucket_creation_committed);
            let path = metadata.save_file_path();
            match state {
                "missing" => delete_config(store.clone(), &path).await.expect("remove metadata authority"),
                "corrupt" => save_config(store.clone(), &path, b"corrupt bucket metadata".to_vec())
                    .await
                    .expect("corrupt authority"),
                "uncommitted" | "mismatched" => {
                    if state == "uncommitted" {
                        metadata.bucket_creation_committed = false;
                    } else {
                        metadata.bucket_incarnation_id = Uuid::new_v4();
                    }
                    metadata
                        .save_with_store_committed(store.clone())
                        .await
                        .expect("inject inconsistent metadata authority");
                }
                "retired" => {
                    // A returning disk may retain a directory after retirement was committed.
                    crate::bucket::retirement::commit_retirement(store.clone(), &bucket, incarnation, &ObjectOptions::default())
                        .await
                        .expect("persist retirement evidence");
                }
                _ => unreachable!("fixed fixture states"),
            }
            for disk in 1..4 {
                tokio::fs::remove_dir(root.path().join(format!("pool0-disk{disk}/{bucket}")))
                    .await
                    .expect("lose fixture directories");
            }
            assert!(
                store
                    .heal_bucket_at_incarnation(&bucket, incarnation, &HealOpts::default())
                    .await
                    .is_err(),
                "must reject {state}"
            );
            for disk in 1..4 {
                assert!(
                    !root.path().join(format!("pool0-disk{disk}/{bucket}")).exists(),
                    "{state} cannot authorize reconstruction"
                );
            }
        }
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn admin_bucket_recovery_rejects_offline_disks_and_fully_missing_sets() {
        for offline in [false, true] {
            let (root, store, shutdown) = multi_pool_heal_store().await;
            let bucket = "recovery-unproven-set";
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("fixture bucket");
            let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("fixture identity");
            let first_missing = usize::from(offline);
            for disk in first_missing..4 {
                tokio::fs::remove_dir(root.path().join(format!("pool0-disk{disk}/{bucket}")))
                    .await
                    .expect("remove fixture directories");
            }
            if offline {
                let disk = store.pools[0].disk_set[0].disks.read().await[0]
                    .clone()
                    .expect("online fixture disk");
                disk.close().await.expect("stop disk monitoring");
                disk.force_offline_for_test();
            }
            assert!(
                store
                    .heal_bucket_at_incarnation(bucket, incarnation, &HealOpts::default())
                    .await
                    .is_err()
            );
            for disk in first_missing..4 {
                assert!(!root.path().join(format!("pool0-disk{disk}/{bucket}")).exists());
            }
            shutdown.cancel();
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn admin_bucket_recovery_dry_run_preserves_missing_directories() {
        let (root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = "recovery-dry-run";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("fixture bucket");
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("fixture identity");
        for disk in 1..4 {
            tokio::fs::remove_dir(root.path().join(format!("pool0-disk{disk}/{bucket}")))
                .await
                .expect("remove fixture directories");
        }
        store
            .heal_bucket_at_incarnation(
                bucket,
                incarnation,
                &HealOpts {
                    dry_run: true,
                    ..Default::default()
                },
            )
            .await
            .expect("dry run can inspect eligible recovery");
        for disk in 1..4 {
            assert!(
                !root.path().join(format!("pool0-disk{disk}/{bucket}")).exists(),
                "dry run must not reconstruct directories"
            );
        }
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn historical_heal_backup_survives_stale_incarnation_and_movement() {
        use crate::disk::local::{DurabilityMode, durability_mode, durability_mode_override, effective_durability};

        let _mode = durability_mode_override::set(DurabilityMode::Strict);
        temp_env::async_with_vars(
            [
                ("RUSTFS_DURABILITY_MODE", Some("strict")),
                ("RUSTFS_NEW_BUCKET_DURABILITY_MODE", Some("strict")),
            ],
            async {
                let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
                assert_eq!(durability_mode(), DurabilityMode::Strict, "process durability must be strict");
                let bucket = "heal-retained-backup";
                let object = "object";
                store
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("original bucket");
                assert_eq!(effective_durability(bucket), DurabilityMode::Strict, "original bucket must be strict");
                let old = store
                    .bucket_incarnation_id_from_disk(bucket)
                    .await
                    .expect("original identity");
                store
                    .delete_bucket(bucket, &DeleteBucketOptions::default())
                    .await
                    .expect("delete original empty bucket");
                store
                    .make_bucket(bucket, &MakeBucketOptions::default())
                    .await
                    .expect("same-name successor");
                assert_eq!(effective_durability(bucket), DurabilityMode::Strict, "successor bucket must be strict");
                let current = store
                    .bucket_incarnation_id_from_disk(bucket)
                    .await
                    .expect("successor identity");
                assert_ne!(old, current);
                let set = &store.pools[0].disk_set[0];
                set.put_object(
                    bucket,
                    object,
                    &mut PutObjReader::from_vec(vec![73; 512 * 1024]),
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("write successor object");
                let disks: Vec<_> = set.disks.read().await.iter().flatten().cloned().collect();
                assert_eq!(disks.len(), 4);
                let mut evidence = Vec::new();
                for disk in &disks {
                    let metadata = disk.read_all(bucket, "object/xl.meta").await.expect("current metadata");
                    let info = disk
                        .read_version("", bucket, object, "", &Default::default())
                        .await
                        .expect("current generation");
                    let transaction = info.data_dir.expect("external shard directory");
                    let backup = format!("{object}/{transaction}/xl.meta.bkp");
                    disk.write_all(bucket, &backup, metadata.clone())
                        .await
                        .expect("retain unreceipted historical backup");
                    let inspection = disk
                        .inspect_delete_transaction(bucket, object, transaction)
                        .await
                        .expect("read-only historical inspection");
                    assert_eq!(inspection.state, crate::disk::DeleteRecoveryState::Absent);
                    assert!(inspection.journal.is_none());
                    assert!(inspection.backup_digest.is_some(), "delete absence must not hide the retained backup");
                    evidence.push((transaction, backup, metadata, inspection.fingerprint));
                }
                let opts = HealOpts {
                    pool: Some(0),
                    set: Some(0),
                    ..Default::default()
                };
                assert!(
                    store
                        .recover_delete_transactions_at_incarnation(bucket, Some(object), Some(old), &opts)
                        .await
                        .is_err(),
                    "an old bucket admission cannot inspect or settle its successor"
                );

                for rebalance in [false, true] {
                    let movement_gate = store.ctx.data_movement_operation_gate();
                    let held = movement_gate.write().await;
                    let mut recovery = tokio::spawn({
                        let store = store.clone();
                        async move {
                            store
                                .recover_delete_transactions_at_incarnation(bucket, Some(object), Some(current), &opts)
                                .await
                        }
                    });
                    assert!(
                        tokio::time::timeout(std::time::Duration::from_millis(100), &mut recovery)
                            .await
                            .is_err(),
                        "recovery must wait for the movement owner before inspecting backups"
                    );
                    if rebalance {
                        *store.rebalance_meta.write().await = Some(RebalanceMeta {
                            id: Uuid::new_v4().to_string(),
                            pool_stats: vec![RebalanceStats {
                                participating: true,
                                info: RebalanceInfo {
                                    status: RebalStatus::Started,
                                    ..Default::default()
                                },
                                ..Default::default()
                            }],
                            ..Default::default()
                        });
                    } else {
                        store.pool_meta.write().await.pools[0].decommission = Some(PoolDecommissionInfo {
                            start_time: Some(OffsetDateTime::now_utc()),
                            ..Default::default()
                        });
                    }
                    drop(held);
                    let error = tokio::time::timeout(std::time::Duration::from_secs(10), recovery)
                        .await
                        .expect("released recovery must finish")
                        .expect("recovery task")
                        .expect_err("active movement must defer historical recovery");
                    assert_eq!(error, StorageError::SlowDown);
                    *store.rebalance_meta.write().await = None;
                    store.pool_meta.write().await.pools[0].decommission = None;
                }
                store
                    .recover_delete_transactions_at_incarnation(bucket, Some(object), Some(current), &opts)
                    .await
                    .expect("fresh recovery can proceed after movement stops");
                for (disk, (transaction, backup, metadata, fingerprint)) in disks.iter().zip(evidence) {
                    assert_eq!(
                        disk.read_all(bucket, "object/xl.meta")
                            .await
                            .expect("preserved current metadata"),
                        metadata
                    );
                    assert_eq!(disk.read_all(bucket, &backup).await.expect("preserved historical backup"), metadata);
                    let inspection = disk
                        .inspect_delete_transaction(bucket, object, transaction)
                        .await
                        .expect("retained backup remains queryable");
                    assert_eq!(inspection.fingerprint, fingerprint);
                    assert!(inspection.backup_digest.is_some());
                    assert!(inspection.journal.is_none());
                }
                shutdown.cancel();
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bucket_incarnation_heal_preserves_successor_shards_and_allows_fresh_repair() {
        let (_root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = format!("heal-incarnation-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("original bucket");
        let old = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("original identity");
        store
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("normal bucket deletion");
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("same-name successor");
        let new = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("successor identity");
        assert_ne!(old, new);
        let object = "successor-version";
        let version = Uuid::new_v4().to_string();
        let set = store.pools[0].get_disks(0);
        let mut reader = PutObjReader::from_vec(vec![17; 512 * 1024]);
        set.put_object(
            &bucket,
            object,
            &mut reader,
            &ObjectOptions {
                versioned: true,
                version_id: Some(version.clone()),
                // Drain every rename before the fixture removes a physical shard.
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("write successor version");
        let missing = set.disks.read().await[0].clone().expect("missing target");
        let healthy = set.disks.read().await[1].clone().expect("healthy target");
        missing
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("remove one successor shard");
        let baseline = healthy
            .read_all(&bucket, &format!("{object}/xl.meta"))
            .await
            .expect("healthy baseline");
        let opts = HealOpts {
            pool: Some(0),
            set: Some(0),
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
            ..Default::default()
        };
        // Positive control for the original bug: name-only healing repairs the successor.
        let (_, error) = store
            .heal_object(&bucket, object, &version, &opts)
            .await
            .expect("unbound control");
        assert!(error.is_none());
        assert!(missing.read_xl(&bucket, object, false).await.is_ok());
        missing
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("restore the same missing-shard condition");
        let fi = healthy
            .read_version("", &bucket, object, &version, &Default::default())
            .await
            .expect("successor metadata");
        let disk_ref = healthy.endpoint().to_string();
        assert!(
            store
                .write_local_metadata_at_incarnation(&disk_ref, (&bucket, object), fi.clone(), old)
                .await
                .is_err()
        );
        assert!(
            store
                .delete_local_path_at_incarnation(
                    &disk_ref,
                    (&bucket, object),
                    DeleteOptions {
                        recursive: true,
                        immediate: true,
                        ..Default::default()
                    },
                    old
                )
                .await
                .is_err()
        );
        assert!(
            store
                .delete_local_version_at_incarnation(
                    &disk_ref,
                    (&bucket, object),
                    fi.clone(),
                    false,
                    DeleteOptions::default(),
                    old
                )
                .await
                .is_err()
        );
        assert!(
            store
                .rename_local_data_at_incarnation(&disk_ref, (&bucket, object), &fi, (&bucket, "stale-destination"), old)
                .await
                .is_err()
        );
        for file in [".metadata.bin", ".bucket-incarnation"] {
            let metadata = format!("buckets/{bucket}/{file}");
            assert!(
                store
                    .rename_local_data_at_incarnation(&disk_ref, (&bucket, object), &fi, (RUSTFS_META_BUCKET, &metadata), old)
                    .await
                    .is_err(),
                "stale remote heal must not replace the successor's {file}"
            );
        }
        assert!(store.heal_bucket_at_incarnation(&bucket, old, &opts).await.is_err());
        assert!(
            store
                .heal_object_at_incarnation(&bucket, object, &version, old, &opts)
                .await
                .is_err()
        );
        assert!(
            missing.read_xl(&bucket, object, false).await.is_err(),
            "obsolete admission must not publish a shard"
        );
        assert_eq!(
            healthy
                .read_all(&bucket, &format!("{object}/xl.meta"))
                .await
                .expect("healthy after stale heal"),
            baseline
        );
        store
            .heal_bucket_at_incarnation(&bucket, new, &opts)
            .await
            .expect("fresh bucket metadata repair");
        let result = store
            .heal_object_at_incarnation(&bucket, object, &version, new, &opts)
            .await
            .expect("new admission repair");
        assert!(result.error.is_none(), "new admission must repair independently: {:?}", result.error);
        assert!(
            missing.read_xl(&bucket, object, false).await.is_ok(),
            "new admission publishes the missing shard"
        );
        store
            .write_local_metadata_at_incarnation(&disk_ref, (&bucket, object), fi.clone(), new)
            .await
            .expect("fresh target metadata");
        store
            .delete_local_version_at_incarnation(&disk_ref, (&bucket, object), fi, false, DeleteOptions::default(), new)
            .await
            .expect("fresh target version cleanup");
        healthy
            .write_all(&bucket, "fresh-cleanup/data", bytes::Bytes::from_static(b"temporary"))
            .await
            .expect("cleanup fixture");
        store
            .delete_local_path_at_incarnation(
                &disk_ref,
                (&bucket, "fresh-cleanup"),
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
                new,
            )
            .await
            .expect("fresh target path cleanup");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn read_repair_receipt_only_certifies_a_committed_protected_version() {
        use crate::object_api::{ShardIntegrityWriteMode, WriteCompletion};

        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("read-repair-receipt-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let incarnation = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("bucket incarnation");
        let set = store.pools[0].get_disks(0);
        let opts = HealOpts {
            read_repair: true,
            pool: Some(0),
            set: Some(0),
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
            ..Default::default()
        };
        for (object, mode, expected) in [
            ("protected.bin", ShardIntegrityWriteMode::Protected, true),
            ("legacy.bin", ShardIntegrityWriteMode::Legacy, false),
        ] {
            let version = Uuid::new_v4().to_string();
            set.put_object(
                &bucket,
                object,
                &mut PutObjReader::from_vec(vec![0x19; 1024 * 1024]),
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(version.clone()),
                    shard_integrity_write_mode: Some(mode),
                    write_completion: WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("put exact version");
            let target = set.disks.read().await[0].clone().expect("target");
            let meta = target
                .read_version("", &bucket, object, &version, &Default::default())
                .await
                .expect("metadata");
            let part = format!("{object}/{}/part.1", meta.data_dir.expect("external data"));
            let baseline = target.read_all(&bucket, &part).await.expect("original shard");
            target
                .delete(
                    &bucket,
                    &part,
                    DeleteOptions {
                        immediate: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("remove one shard");
            let repair = store
                .heal_object_at_incarnation(&bucket, object, &version, incarnation, &opts)
                .await
                .expect("repair");
            assert!(repair.error.is_none(), "{:?}", repair.error);
            assert_eq!(repair.item.repair_verified, expected, "{object}");
            assert!(!repair.item.integrity_verified && !repair.item.metadata_verified && repair.absence.is_none());
            assert_eq!(target.read_all(&bucket, &part).await.expect("repaired shard"), baseline);
            let repeat = store
                .heal_object_at_incarnation(&bucket, object, &version, incarnation, &opts)
                .await
                .expect("repeat");
            assert!(repeat.error.is_none(), "{:?}", repeat.error);
            assert!(!repeat.item.repair_verified && !repeat.item.integrity_verified && repeat.absence.is_none());
        }
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bucket_incarnation_fence_survives_caller_abort_at_real_repair_commit() {
        use crate::set_disk::ReadRepairPauseScope;

        let (_root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = format!("heal-commit-owner-{}", Uuid::new_v4().simple());
        let object = "history.bin";
        let version = Uuid::new_v4().to_string();
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("original bucket");
        let old = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("original identity");
        let set = store.pools[0].get_disks(0);
        let mut reader = PutObjReader::from_vec(vec![0x17; 1024 * 1024]);
        set.put_object(
            &bucket,
            object,
            &mut reader,
            &ObjectOptions {
                versioned: true,
                version_id: Some(version.clone()),
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("original acknowledged version");
        let missing = set.disks.read().await[0].clone().expect("repair target");
        let healthy = set.disks.read().await[1].clone().expect("healthy target");
        let baseline = healthy
            .read_all(&bucket, &format!("{object}/xl.meta"))
            .await
            .expect("healthy metadata baseline");
        let original = healthy
            .read_version("", &bucket, object, &version, &Default::default())
            .await
            .expect("original version metadata");
        assert!(original.data.is_none(), "the commit barrier fixture must use actual external data shards");
        missing
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("remove one physical shard");

        // The scope pauses the real repair after reconstruction, immediately
        // before its generation check and final shard rename.
        let (_pause, arrived, release) = ReadRepairPauseScope::install_incarnation_commit(&bucket, object);
        let (drained_tx, drained_rx) = tokio::sync::oneshot::channel();
        let worker_store = store.clone();
        let worker_bucket = bucket.clone();
        let worker_version = version.clone();
        let opts = HealOpts {
            pool: Some(0),
            set: Some(0),
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
            ..Default::default()
        };
        let mut waiter = tokio::spawn(async move {
            worker_store
                .run_bucket_heal_at_incarnation(&worker_bucket, old, &opts, move |store, bucket, opts| async move {
                    let result = store.heal_object_with_proof(&bucket, object, &worker_version, &opts).await?;
                    drained_tx
                        .send(result)
                        .expect("retain the actual storage result after caller cancellation");
                    Ok(())
                })
                .await
        });
        tokio::select! {
            paused = tokio::time::timeout(std::time::Duration::from_secs(10), arrived.notified()) => {
                paused.expect("real missing-shard repair reaches the final commit pause");
            }
            completed = &mut waiter => panic!("repair ended before the actual final commit barrier: {completed:?}"),
        }
        assert!(
            missing.read_xl(&bucket, object, false).await.is_err(),
            "final shard is not published at the pause"
        );
        println!("incarnation_commit_barrier: final_rename_paused");
        waiter.abort();
        assert!(waiter.await.expect_err("caller aborted").is_cancelled());
        let mut writer = Box::pin(store.acquire_bucket_lifecycle_write_lock(&bucket));
        assert!(
            futures::poll!(&mut writer).is_pending(),
            "bucket deletion/recreation cannot acquire its generation writer while the cancelled repair still owns commit"
        );
        println!("incarnation_commit_barrier: caller_aborted_writer_pending");
        release.notify_one();
        let result = tokio::time::timeout(std::time::Duration::from_secs(10), drained_rx)
            .await
            .expect("actual repair drains after release")
            .expect("retained repair result");
        assert!(
            result.error.is_none(),
            "physical repair must succeed before lifecycle handoff: {:?}",
            result.error
        );
        let guard = tokio::time::timeout(std::time::Duration::from_secs(10), writer)
            .await
            .expect("generation writer acquires only after physical repair drains")
            .expect("generation writer");
        assert!(
            missing.read_xl(&bucket, object, false).await.is_ok(),
            "the physical shard is published before writer admission"
        );
        let repaired = missing
            .read_version("", &bucket, object, &version, &Default::default())
            .await
            .expect("repaired exact version metadata");
        assert_eq!(repaired.version_id, original.version_id);
        assert_eq!(repaired.data_dir, original.data_dir);
        let checked = missing
            .check_parts(&bucket, object, &repaired)
            .await
            .expect("verify the published physical shard");
        assert_eq!(
            checked.results,
            vec![crate::disk::CHECK_PART_SUCCESS],
            "the actual published part passes bitrot verification"
        );
        assert_eq!(
            healthy
                .read_all(&bucket, &format!("{object}/xl.meta"))
                .await
                .expect("healthy after repair"),
            baseline,
            "repair does not overwrite the surviving version"
        );
        println!("incarnation_commit_barrier: repair_drained_writer_acquired");
        drop(guard);

        set.delete_object(
            &bucket,
            object,
            ObjectOptions {
                versioned: true,
                version_id: Some(version.clone()),
                ..Default::default()
            },
        )
        .await
        .expect("normal explicit deletion of the old version");
        store
            .delete_bucket(&bucket, &DeleteBucketOptions::default())
            .await
            .expect("normal empty bucket deletion");
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("same-name successor bucket");
        let new = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("successor identity");
        assert_ne!(old, new);
        let successor_version = Uuid::new_v4().to_string();
        let mut successor_reader = PutObjReader::from_vec(vec![0x29; 512 * 1024]);
        set.put_object(
            &bucket,
            object,
            &mut successor_reader,
            &ObjectOptions {
                versioned: true,
                version_id: Some(successor_version),
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("acknowledged successor version");
        let successor = healthy
            .read_all(&bucket, &format!("{object}/xl.meta"))
            .await
            .expect("successor metadata");
        assert!(
            store
                .heal_object_at_incarnation(&bucket, object, &version, old, &opts)
                .await
                .is_err()
        );
        assert_eq!(
            healthy
                .read_all(&bucket, &format!("{object}/xl.meta"))
                .await
                .expect("successor after obsolete admission"),
            successor,
            "obsolete admission cannot change the same-name successor"
        );
        println!("incarnation_commit_barrier: successor_rejects_obsolete_admission");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bucket_incarnation_heal_owner_survives_cancelled_waiter_and_queued_writer() {
        use crate::disk::{current_resource_unit, with_background_resource_unit};
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        let resources = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one unit"), 1);
        let (_root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = format!("heal-owner-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let identity = store.bucket_incarnation_id_from_disk(&bucket).await.expect("identity");
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (drained_tx, drained_rx) = tokio::sync::oneshot::channel();
        let worker_store = store.clone();
        let worker_bucket = bucket.clone();
        let waiter = tokio::spawn(with_background_resource_unit(resources.acquire().await, async move {
            worker_store
                .run_bucket_heal_at_incarnation(
                    &worker_bucket,
                    identity,
                    &HealOpts::default(),
                    move |store, bucket, opts| async move {
                        started_tx
                            .send(current_resource_unit().is_some())
                            .expect("announce held generation");
                        release_rx.await.expect("release commit");
                        let result = store
                            .heal_object_with_proof(&bucket, "history.txt", &Uuid::new_v4().to_string(), &opts)
                            .await?;
                        let proof = result.absence.expect("absence proof must reuse the held lifecycle owner");
                        assert_eq!(proof.bucket_incarnation_id, identity);
                        assert_eq!(proof.locations.len(), 2);
                        drained_tx.send(()).expect("announce drain");
                        Ok(())
                    },
                )
                .await
        }));
        let inherited = started_rx.await.expect("operation acquired generation fence");
        waiter.abort();
        assert!(waiter.await.expect_err("waiter aborted").is_cancelled());
        let held = resources.snapshot().active;
        let writer_store = store.clone();
        let writer_bucket = bucket.clone();
        let mut writer = Box::pin(writer_store.acquire_bucket_lifecycle_write_lock(&writer_bucket));
        assert!(
            futures::poll!(&mut writer).is_pending(),
            "cancellation must not release the live operation's generation"
        );
        release_tx.send(()).expect("finish operation");
        tokio::time::timeout(std::time::Duration::from_secs(10), drained_rx)
            .await
            .expect("proof must not reacquire a lifecycle read lock behind the queued writer")
            .expect("physical operation drains");
        let guard = tokio::time::timeout(std::time::Duration::from_secs(10), writer)
            .await
            .expect("writer resumes after drain")
            .expect("lifecycle writer");
        drop(guard);
        shutdown.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while resources.snapshot().active != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("drained heal releases its resource unit");
        assert!(inherited, "owned bucket heal must inherit resource ownership");
        assert_eq!(held, 1, "cancelled waiter must not release a live heal's resource unit");
    }

    async fn minimal_heal_store() -> ECStore {
        ECStore {
            id: Uuid::new_v4(),
            disk_map: HashMap::new(),
            pools: vec![minimal_heal_pool(0, 1).await, minimal_heal_pool(1, 1).await],
            peer_sys: S3PeerSys {
                clients: Vec::new(),
                pools_count: 2,
            },
            pool_meta: RwLock::new(PoolMeta::default()),
            rebalance_meta: RwLock::new(None),
            decommission_cancelers: RwLock::new(Vec::new()),
            start_gate: Mutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::default(),
            ctx: crate::runtime::instance::bootstrap_ctx(),
            bucket_fence_registry: std::sync::Arc::default(),
            bucket_validation: Default::default(),
        }
    }

    #[tokio::test]
    async fn physical_heal_plan_uses_the_real_pool_set_and_directory_placement() {
        use crate::disk::PhysicalDiskBinding;
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
        };
        use std::num::NonZeroU16;

        let mut store = minimal_heal_store().await;
        store.pools[0] = minimal_heal_pool(0, 2).await;
        let pool = &store.pools[0];
        let a = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let b = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        for (set, gate) in pool.disk_set.iter().zip([&a, &b]) {
            let binding = PhysicalDiskBinding::default();
            binding.set_test_capacity(vec![gate.clone()]).expect("physical fixture");
            set.physical_heal_admission
                .set_test_plan(binding.plan().expect("live").resource_plan());
        }
        let node = NodeAdmission::new(NonZeroU16::MIN);
        node.update(
            &mut FeedbackController::new(),
            Some(FeedbackObservation {
                generation: 1,
                max_concurrency: 1,
                pressure: ResourcePressure::Unknown,
                completed_units: None,
            }),
        );
        let directory = (0..100)
            .map(|n| format!("dir{n}/"))
            .find(|name| {
                store.pools[0].get_disks_by_key(name).set_index
                    != store.pools[0].get_disks_by_key(&encode_dir_object(name)).set_index
            })
            .expect("different directory placement");
        for object in ["plain-object", directory.as_str()] {
            for set in [None, Some(0), Some(1)] {
                let opts = HealOpts {
                    pool: Some(0),
                    set,
                    ..Default::default()
                };
                let expected = store.pools[0]
                    .get_disks_for_heal_object(&encode_dir_object(object), &opts)
                    .expect("placement")
                    .set_index;
                let permit = store
                    .physical_heal_plan(object, &opts)
                    .expect("valid selection")
                    .expect("known set")
                    .try_acquire(&node)
                    .expect("physical admission");
                assert_eq!((a.snapshot().active, b.snapshot().active), if expected == 0 { (1, 0) } else { (0, 1) });
                drop(permit);
            }
        }
        assert!(
            store
                .physical_heal_plan("object", &HealOpts::default())
                .expect("valid all pools")
                .is_none(),
            "an undiscovered participating pool cannot be skipped"
        );
        for opts in [
            HealOpts {
                pool: Some(2),
                ..Default::default()
            },
            HealOpts {
                pool: Some(0),
                set: Some(2),
                ..Default::default()
            },
        ] {
            assert!(matches!(
                store.physical_heal_plan("object", &opts),
                Err(StorageError::InvalidArgument(..))
            ));
        }
    }

    async fn remove_pool_meta_shard(store: &ECStore, pool_idx: usize) -> DiskStore {
        let target_set = store.pools[pool_idx].get_disks_by_key(POOL_META_NAME);
        let missing_disk = target_set.disks.read().await[0]
            .clone()
            .expect("pool metadata fixture disk should be online");
        assert!(missing_disk.is_local(), "pool metadata fault fixture requires a local disk");
        tokio::fs::remove_dir_all(
            std::path::Path::new(&missing_disk.endpoint().get_file_path())
                .join(RUSTFS_META_BUCKET)
                .join(POOL_META_NAME),
        )
        .await
        .expect("remove one physical metadata shard without relaxing the native mutation guard");
        assert!(
            missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_err(),
            "pool metadata fixture must start with one missing shard"
        );
        missing_disk
    }

    #[tokio::test]
    async fn heal_erasure_set_scopes_follow_requested_pool_and_set() {
        let store = minimal_heal_store().await;

        assert_eq!(
            store
                .heal_erasure_set_scopes(&HealOpts::default())
                .await
                .expect("unscoped heal should enumerate every live set"),
            vec![(0, 0), (1, 0)]
        );
        assert_eq!(
            store
                .heal_erasure_set_scopes(&HealOpts {
                    pool: Some(1),
                    set: Some(0),
                    ..Default::default()
                })
                .await
                .expect("scoped heal should enumerate only its requested set"),
            vec![(1, 0)]
        );

        let err = store
            .heal_erasure_set_scopes(&HealOpts {
                pool: Some(0),
                set: Some(1),
                ..Default::default()
            })
            .await
            .expect_err("an invalid set scope must fail closed");
        assert!(matches!(err, Error::InvalidArgument(..)));
    }

    fn pool_meta_with_decommission(info: PoolDecommissionInfo) -> PoolMeta {
        PoolMeta {
            pools: vec![PoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: Some(info),
            }],
            ..Default::default()
        }
    }

    #[test]
    fn heal_format_pool_state_barriers_are_classified() {
        let active = pool_meta_with_decommission(PoolDecommissionInfo {
            start_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        });
        assert!(matches!(
            classify_heal_format_pool(0, "pool-0", &active, None),
            Some(HealFormatPoolSkip::Retryable)
        ));

        for info in [
            PoolDecommissionInfo {
                failed: true,
                ..Default::default()
            },
            PoolDecommissionInfo {
                canceled: true,
                ..Default::default()
            },
        ] {
            assert!(matches!(
                classify_heal_format_pool(0, "pool-0", &pool_meta_with_decommission(info), None),
                Some(HealFormatPoolSkip::Retryable)
            ));
        }

        let completed = pool_meta_with_decommission(PoolDecommissionInfo {
            complete: true,
            ..Default::default()
        });
        assert!(matches!(
            classify_heal_format_pool(0, "pool-0", &completed, None),
            Some(HealFormatPoolSkip::Completed)
        ));
    }

    #[test]
    fn heal_format_pool_rebalance_barriers_and_identity_are_fail_closed() {
        let identity_meta = pool_meta_with_decommission(PoolDecommissionInfo::default());
        let rebalance = RebalanceMeta {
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
        assert!(matches!(
            classify_heal_format_pool(0, "pool-0", &identity_meta, Some(&rebalance)),
            Some(HealFormatPoolSkip::Retryable)
        ));

        let stopping = RebalanceMeta {
            pool_stats: vec![RebalanceStats {
                info: RebalanceInfo {
                    stopping: true,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(matches!(
            classify_heal_format_pool(0, "pool-0", &identity_meta, Some(&stopping)),
            Some(HealFormatPoolSkip::Retryable)
        ));

        let identity = pool_meta_with_decommission(PoolDecommissionInfo::default());
        assert!(matches!(
            classify_heal_format_pool(0, "pool-new", &identity, None),
            Some(HealFormatPoolSkip::Retryable)
        ));

        let identity_without_decommission = PoolMeta {
            pools: vec![PoolStatus {
                id: 0,
                cmd_line: "pool-0".to_string(),
                last_update: OffsetDateTime::UNIX_EPOCH,
                decommission: None,
            }],
            ..Default::default()
        };
        assert!(matches!(
            classify_heal_format_pool(0, "pool-new", &identity_without_decommission, None),
            Some(HealFormatPoolSkip::Retryable)
        ));

        assert!(matches!(
            classify_heal_format_pool(0, "", &identity_meta, None),
            Some(HealFormatPoolSkip::Retryable)
        ));

        assert!(matches!(
            classify_heal_format_pool(0, "pool-0", &PoolMeta::default(), None),
            Some(HealFormatPoolSkip::Retryable)
        ));

        let stopped = RebalanceMeta {
            stopped_at: Some(OffsetDateTime::UNIX_EPOCH),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Stopped,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(classify_heal_format_pool(0, "pool-0", &identity_meta, Some(&stopped)).is_none());

        let stopping_after_stop = RebalanceMeta {
            stopped_at: Some(OffsetDateTime::UNIX_EPOCH),
            pool_stats: vec![RebalanceStats {
                participating: true,
                info: RebalanceInfo {
                    status: RebalStatus::Started,
                    stopping: true,
                    ..Default::default()
                },
                ..Default::default()
            }],
            ..Default::default()
        };
        assert!(matches!(
            classify_heal_format_pool(0, "pool-0", &identity_meta, Some(&stopping_after_stop)),
            Some(HealFormatPoolSkip::Retryable)
        ));
    }

    #[test]
    fn skipped_heal_format_pool_is_never_reported_as_success() {
        assert!(matches!(
            heal_format_pool_skip_error(HealFormatPoolSkip::Retryable),
            StorageError::SlowDown
        ));
        assert!(matches!(
            heal_format_pool_skip_error(HealFormatPoolSkip::Completed),
            StorageError::NoHealRequired
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bucket_heal_without_recreate_waits_for_an_in_flight_bucket_creation() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-remove-race-{}", Uuid::new_v4().simple());
        let disks: Vec<_> = store.pools[0].disk_set[0]
            .disks
            .read()
            .await
            .iter()
            .map(|disk| disk.clone().expect("online fixture disk"))
            .collect();
        assert_eq!(disks.len(), 4);

        // A bucket creation holds the lifecycle writer while it makes the
        // volume disk by disk. Stop it after the first disk.
        let creation = store
            .acquire_bucket_lifecycle_write_lock(&bucket)
            .await
            .expect("creation lifecycle writer");
        disks[0].make_volume(&bucket).await.expect("first volume of the creation");

        // Three of four disks lack the volume, so a heal without `recreate`
        // resolves to remove mode for this bucket.
        let heal_store = store.clone();
        let heal_bucket = bucket.clone();
        let mut heal = tokio::spawn(async move { heal_store.heal_bucket(&heal_bucket, &HealOpts::default()).await });
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut heal).await;
        assert!(
            early.is_err(),
            "bucket heal must wait for the in-flight creation's lifecycle writer, finished with {early:?}"
        );

        for disk in &disks[1..] {
            disk.make_volume(&bucket).await.expect("remaining volumes of the creation");
        }
        drop(creation);
        tokio::time::timeout(std::time::Duration::from_secs(10), heal)
            .await
            .expect("bucket heal finishes after the creation")
            .expect("bucket heal task")
            .expect("bucket heal of the created bucket");
        for (index, disk) in disks.iter().enumerate() {
            disk.stat_volume(&bucket)
                .await
                .unwrap_or_else(|error| panic!("created bucket volume on disk {index} must survive the heal: {error:?}"));
        }
        shutdown.cancel();
    }

    async fn heal_fixture_disks(store: &ECStore) -> Vec<crate::disk::DiskStore> {
        let disks: Vec<_> = store.pools[0].disk_set[0]
            .disks
            .read()
            .await
            .iter()
            .map(|disk| disk.clone().expect("online fixture disk"))
            .collect();
        assert_eq!(disks.len(), 4);
        disks
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bucket_heal_of_a_present_bucket_does_not_take_the_lifecycle_writer() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-present-{}", Uuid::new_v4().simple());
        let disks = heal_fixture_disks(&store).await;
        // Present on a write quorum but missing on one disk: the heal resolves to
        // `recreate` and must not wait for the lifecycle writer.
        for disk in &disks[..3] {
            disk.make_volume(&bucket).await.expect("bucket volume");
        }

        // An object commit holds the lifecycle reader for its whole commit; a
        // writer would wait for it until the lock acquisition times out.
        let reader = store
            .acquire_bucket_lifecycle_read_lock(&bucket)
            .await
            .expect("lifecycle reader of an object commit");
        tokio::time::timeout(std::time::Duration::from_secs(2), store.heal_bucket(&bucket, &HealOpts::default()))
            .await
            .expect("heal of a present bucket must not wait for the lifecycle writer")
            .expect("heal of a present bucket");
        drop(reader);
        for (index, disk) in disks.iter().enumerate() {
            disk.stat_volume(&bucket)
                .await
                .unwrap_or_else(|error| panic!("bucket volume on disk {index} must exist after the heal: {error:?}"));
        }
        shutdown.cancel();
    }

    /// A created bucket left with one volume: every pool reports it missing, so a
    /// bucket heal without `recreate` resolves to remove mode.
    async fn bucket_with_one_leftover_volume(store: &Arc<ECStore>, prefix: &str) -> (String, Uuid, Vec<crate::disk::DiskStore>) {
        let bucket = format!("{prefix}-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let incarnation = store.bucket_incarnation_id_from_disk(&bucket).await.expect("bucket identity");
        let disks = heal_fixture_disks(store).await;
        for disk in &disks[1..] {
            disk.delete_volume(&bucket, false).await.expect("drop bucket volume");
        }
        (bucket, incarnation, disks)
    }

    /// An object commit holds the lifecycle reader for its whole commit. A heal
    /// that waits for the lifecycle writer stays pending while it is held, until
    /// the lock acquisition times out after `get_lock_acquire_timeout` (5 s).
    async fn hold_object_commit_reader(store: &ECStore, bucket: &str) -> rustfs_lock::NamespaceLockGuard {
        store
            .acquire_bucket_lifecycle_read_lock(bucket)
            .await
            .expect("lifecycle reader of an object commit")
    }

    const WAITS_FOR_WRITER: std::time::Duration = std::time::Duration::from_secs(2);
    const NO_DEADLOCK: std::time::Duration = std::time::Duration::from_secs(30);

    #[tokio::test]
    #[serial_test::serial]
    async fn incarnation_bound_bucket_removal_takes_the_lifecycle_writer() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let (bucket, incarnation, disks) = bucket_with_one_leftover_volume(&store, "heal-incarnation-remove").await;
        let opts = HealOpts {
            remove: true,
            ..Default::default()
        };

        let reader = hold_object_commit_reader(&store, &bucket).await;
        let blocked = tokio::time::timeout(WAITS_FOR_WRITER, store.heal_bucket_at_incarnation(&bucket, incarnation, &opts)).await;
        assert!(
            blocked.is_err(),
            "a removing heal must wait for the lifecycle writer while an object commit holds the reader, got {blocked:?}"
        );
        disks[0]
            .stat_volume(&bucket)
            .await
            .expect("no volume may be removed while an object commit holds the lifecycle reader");
        drop(reader);

        tokio::time::timeout(NO_DEADLOCK, store.heal_bucket_at_incarnation(&bucket, incarnation, &opts))
            .await
            .expect("a removing heal must finish once the reader is released")
            .expect("an incarnation-bound heal removes bucket volumes under the lifecycle writer");
        assert!(
            matches!(disks[0].stat_volume(&bucket).await, Err(DiskError::VolumeNotFound)),
            "the leftover volume must be removed under the lifecycle writer"
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn incarnation_bound_object_heal_with_remove_keeps_the_lifecycle_reader() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-object-remove-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let incarnation = store.bucket_incarnation_id_from_disk(&bucket).await.expect("bucket identity");
        let object = "object-heal-remove";
        store.pools[0]
            .get_disks(0)
            .put_object(
                &bucket,
                object,
                &mut PutObjReader::from_vec(vec![23; 64 * 1024]),
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("object");

        // Object, MRF and delete-recovery heals pass `remove` too. They share the
        // incarnation admission with bucket heals but must keep the reader, or
        // they would stall behind every object commit of the bucket.
        let reader = hold_object_commit_reader(&store, &bucket).await;
        let result = tokio::time::timeout(
            WAITS_FOR_WRITER,
            store.heal_object_at_incarnation(
                &bucket,
                object,
                "",
                incarnation,
                &HealOpts {
                    remove: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("an object heal with remove must not wait for the lifecycle writer");
        drop(reader);
        result.expect("object heal with remove");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn incarnation_bound_local_bucket_heal_refuses_removal_under_the_lifecycle_reader() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let (bucket, incarnation, disks) = bucket_with_one_leftover_volume(&store, "heal-local-incarnation-remove").await;
        let opts = HealOpts {
            remove: true,
            ..Default::default()
        };
        let result = store
            .heal_local_bucket_at_incarnation(&bucket, incarnation, &opts, Vec::new(), None, false)
            .await;
        assert!(
            matches!(result, Err(StorageError::InvalidArgument(..))),
            "a peer-side incarnation-bound heal without the coordinator's writer must refuse bucket volume removal, got {result:?}"
        );
        disks[0]
            .stat_volume(&bucket)
            .await
            .expect("the leftover volume must survive a refused removal");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn recreating_bucket_heal_with_remove_takes_the_lifecycle_writer() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-recreate-remove-{}", Uuid::new_v4().simple());
        let disks = heal_fixture_disks(&store).await;
        for disk in &disks {
            disk.make_volume(&bucket).await.expect("empty bucket volume");
        }
        // An admin bucket heal with `remove_corrupted` and the default `recreate_missing`.
        let opts = HealOpts {
            remove: true,
            recreate: true,
            ..Default::default()
        };

        let reader = hold_object_commit_reader(&store, &bucket).await;
        let blocked = tokio::time::timeout(WAITS_FOR_WRITER, store.heal_bucket(&bucket, &opts)).await;
        assert!(
            blocked.is_err(),
            "`recreate` must not let a removing heal skip the lifecycle writer, got {blocked:?}"
        );
        for (index, disk) in disks.iter().enumerate() {
            disk.stat_volume(&bucket).await.unwrap_or_else(|error| {
                panic!("bucket volume on disk {index} must survive while an object commit holds the reader: {error:?}")
            });
        }
        drop(reader);

        tokio::time::timeout(NO_DEADLOCK, store.heal_bucket(&bucket, &opts))
            .await
            .expect("a removing heal must finish once the reader is released")
            .expect("recreating heal with remove");
        for (index, disk) in disks.iter().enumerate() {
            assert!(
                matches!(disk.stat_volume(&bucket).await, Err(DiskError::VolumeNotFound)),
                "empty bucket volume on disk {index} must be removed under the lifecycle writer"
            );
        }
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn incarnation_bound_bucket_removal_validates_the_generation_under_the_writer() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let (bucket, _incarnation, disks) = bucket_with_one_leftover_volume(&store, "heal-remove-stale").await;
        let stale = Uuid::new_v4();
        let result = store
            .heal_bucket_at_incarnation(
                &bucket,
                stale,
                &HealOpts {
                    remove: true,
                    ..Default::default()
                },
            )
            .await;
        assert!(
            matches!(&result, Err(StorageError::BucketNotFound(name)) if *name == bucket),
            "a removing heal admitted for another generation must not run, got {result:?}"
        );
        disks[0]
            .stat_volume(&bucket)
            .await
            .expect("a heal of another generation must not remove the leftover volume");
        shutdown.cancel();
    }

    /// A peer standing in for a remote node: it sends the bucket heal through the
    /// RPC encoding, and runs it on a task outside the coordinator's bucket heal
    /// scope, the way `node_service::handle_heal_bucket` does.
    #[derive(Debug)]
    struct RemoteNodePeer {
        store: Arc<ECStore>,
        local: crate::cluster::rpc::LocalPeerS3Client,
        lifecycle_writer_requests: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl RemoteNodePeer {
        async fn heal_bucket_rpc(&self, bucket: &str, opts: &HealOpts, fenced_pools: &[usize]) -> DiskResult<HealResultItem> {
            let (incarnation, lifecycle_writer) = crate::cluster::rpc::peer_s3_client::heal_bucket_rpc_scope(bucket);
            let options = crate::cluster::rpc::encode_heal_bucket_rpc_options(*opts, fenced_pools, lifecycle_writer)?;
            let store = self.store.clone();
            let bucket = bucket.to_owned();
            let writer_requests = self.lifecycle_writer_requests.clone();
            tokio::spawn(async move {
                let (opts, fenced_pools, lifecycle_writer) = crate::cluster::rpc::decode_heal_bucket_rpc_options(&options)?;
                if lifecycle_writer {
                    writer_requests.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
                let expected = Uuid::from_slice(&incarnation).expect("incarnation-bound bucket heal RPC");
                store
                    .heal_local_bucket_at_incarnation(&bucket, expected, &opts, fenced_pools, Some(vec![0]), lifecycle_writer)
                    .await
                    .map_err(|error| DiskError::other(error.to_string()))
            })
            .await
            .expect("remote node task")
        }
    }

    #[async_trait::async_trait]
    impl PeerS3Client for RemoteNodePeer {
        async fn heal_bucket(&self, bucket: &str, opts: &HealOpts) -> DiskResult<HealResultItem> {
            self.heal_bucket_rpc(bucket, opts, &[]).await
        }

        async fn heal_bucket_with_fence(
            &self,
            bucket: &str,
            opts: &HealOpts,
            fenced_pools: &[usize],
        ) -> DiskResult<HealResultItem> {
            self.heal_bucket_rpc(bucket, opts, fenced_pools).await
        }

        async fn make_bucket(&self, bucket: &str, opts: &MakeBucketOptions) -> DiskResult<()> {
            self.local.make_bucket(bucket, opts).await
        }

        async fn list_bucket(&self, opts: &crate::storage_api_contracts::bucket::BucketOptions) -> DiskResult<Vec<BucketInfo>> {
            self.local.list_bucket(opts).await
        }

        async fn delete_bucket(&self, bucket: &str, opts: &DeleteBucketOptions) -> DiskResult<()> {
            self.local.delete_bucket(bucket, opts).await
        }

        async fn get_bucket_info(
            &self,
            bucket: &str,
            opts: &crate::storage_api_contracts::bucket::BucketOptions,
        ) -> DiskResult<BucketInfo> {
            self.local.get_bucket_info(bucket, opts).await
        }

        fn get_pools(&self) -> Option<Vec<usize>> {
            Some(vec![0])
        }
    }

    /// A second node over the same disks and lock manager as `peer`: the lock
    /// manager stands in for the distributed lifecycle lock both nodes share.
    /// Its peers are itself and `peer`, reached through [`RemoteNodePeer`].
    async fn coordinator_node_with_remote_peer(
        peer: &Arc<ECStore>,
        writer_requests: Arc<std::sync::atomic::AtomicUsize>,
    ) -> Arc<ECStore> {
        let local = || crate::cluster::rpc::LocalPeerS3Client::new_with_instance_ctx(None, Some(vec![0]), peer.ctx.clone());
        let remote: Box<dyn PeerS3Client> = Box::new(RemoteNodePeer {
            store: peer.clone(),
            local: local(),
            lifecycle_writer_requests: writer_requests,
        });
        let own: Box<dyn PeerS3Client> = Box::new(local());
        Arc::new(ECStore {
            id: Uuid::new_v4(),
            disk_map: peer.disk_map.clone(),
            pools: peer.pools.clone(),
            peer_sys: S3PeerSys {
                clients: vec![Arc::new(own), Arc::new(remote)],
                pools_count: 1,
            },
            pool_meta: RwLock::new(peer.pool_meta.read().await.clone()),
            rebalance_meta: RwLock::new(None),
            decommission_cancelers: RwLock::new(Vec::new()),
            start_gate: Mutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::default(),
            ctx: peer.ctx.clone(),
            bucket_fence_registry: Arc::default(),
            bucket_validation: Default::default(),
        })
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn multi_peer_incarnation_bound_bucket_removal_runs_under_the_coordinators_writer() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-multi-peer-remove-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let incarnation = store.bucket_incarnation_id_from_disk(&bucket).await.expect("bucket identity");
        let disks = heal_fixture_disks(&store).await;
        let lifecycle_writer_requests = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let coordinator = coordinator_node_with_remote_peer(&store, lifecycle_writer_requests.clone()).await;

        // The remote node shares the lifecycle lock with the coordinator. Asking for
        // it again behind the coordinator's writer waits until the acquisition times
        // out and fails the remote node's share of the heal.
        let result = tokio::time::timeout(
            NO_DEADLOCK,
            coordinator.heal_bucket_at_incarnation(
                &bucket,
                incarnation,
                &HealOpts {
                    remove: true,
                    recreate: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("a multi-peer removal must not deadlock on the coordinator's lifecycle writer");
        result.expect("multi-peer incarnation-bound bucket removal");
        assert_eq!(
            lifecycle_writer_requests.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the remote node must be told that the coordinator holds the lifecycle writer"
        );
        for (index, disk) in disks.iter().enumerate() {
            assert!(
                matches!(disk.stat_volume(&bucket).await, Err(DiskError::VolumeNotFound)),
                "empty bucket volume on disk {index} must be removed"
            );
        }
        drop(coordinator);
        shutdown.cancel();
    }

    struct BucketHealWriterLoss;

    impl BucketHealWriterLoss {
        fn install(bucket: &str) -> Self {
            let mut slot = BUCKET_HEAL_WRITER_LOSS_HOOK
                .lock()
                .expect("bucket heal writer loss hook mutex");
            assert!(slot.is_none(), "concurrent bucket heal writer loss hook");
            *slot = Some(bucket.to_string());
            Self
        }
    }

    impl Drop for BucketHealWriterLoss {
        fn drop(&mut self) {
            *BUCKET_HEAL_WRITER_LOSS_HOOK
                .lock()
                .expect("bucket heal writer loss hook mutex") = None;
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bucket_heal_removal_refuses_retryably_when_the_lifecycle_writer_is_lost() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-writer-lost-{}", Uuid::new_v4().simple());
        let disks = heal_fixture_disks(&store).await;
        // One leftover volume: the bucket is missing in every pool, so the heal
        // resolves to remove mode and takes the lifecycle writer.
        disks[0].make_volume(&bucket).await.expect("leftover volume");

        let loss = BucketHealWriterLoss::install(&bucket);
        let err = store
            .heal_bucket(&bucket, &HealOpts::default())
            .await
            .expect_err("a heal whose lifecycle writer is lost must not report success");
        drop(loss);
        assert!(
            matches!(
                &err,
                StorageError::NamespaceLockQuorumUnavailable { mode: "bucket_heal_lifecycle_write", bucket: lost, .. }
                    if *lost == bucket
            ),
            "a lost lifecycle writer must surface as a retryable lock quorum loss, got {err:?}"
        );
        disks[0]
            .stat_volume(&bucket)
            .await
            .expect("a heal that lost its lifecycle writer must not remove the leftover volume");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn incarnation_bound_bucket_removal_refuses_retryably_when_the_lifecycle_writer_is_lost() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-incarnation-writer-lost-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let incarnation = store.bucket_incarnation_id_from_disk(&bucket).await.expect("bucket identity");
        let disks = heal_fixture_disks(&store).await;

        let loss = BucketHealWriterLoss::install(&bucket);
        let err = store
            .heal_bucket_at_incarnation(
                &bucket,
                incarnation,
                &HealOpts {
                    remove: true,
                    recreate: true,
                    ..Default::default()
                },
            )
            .await
            .expect_err("a removing heal whose lifecycle writer is lost must not run");
        drop(loss);
        assert!(
            matches!(
                &err,
                StorageError::NamespaceLockQuorumUnavailable { mode: "bucket_heal_lifecycle_write", bucket: lost, .. }
                    if *lost == bucket
            ),
            "a lost lifecycle writer must surface as a retryable lock quorum loss, got {err:?}"
        );
        for (index, disk) in disks.iter().enumerate() {
            disk.stat_volume(&bucket).await.unwrap_or_else(|error| {
                panic!("bucket volume on disk {index} must survive a heal that lost its writer: {error:?}")
            });
        }
        shutdown.cancel();
    }

    /// Run an incarnation-bound removal and lose its lifecycle writer after
    /// admission, when the local peer is about to remove the bucket volumes.
    async fn heal_removal_losing_the_writer_mid_heal(store: &Arc<ECStore>, bucket: &str) -> Result<HealResultItem> {
        let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.expect("bucket identity");
        let barrier = crate::cluster::rpc::peer_s3_client::install_heal_bucket_pre_mutation_barrier();
        let heal = tokio::spawn({
            let store = store.clone();
            let bucket = bucket.to_owned();
            async move {
                let opts = HealOpts {
                    remove: true,
                    recreate: true,
                    ..Default::default()
                };
                store.heal_bucket_at_incarnation(&bucket, incarnation, &opts).await
            }
        });
        tokio::time::timeout(NO_DEADLOCK, barrier.wait_until_paused())
            .await
            .expect("the admitted removal must reach the bucket volume mutation");
        let loss = BucketHealWriterLoss::install(bucket);
        barrier.release();
        let result = tokio::time::timeout(NO_DEADLOCK, heal)
            .await
            .expect("a removal that lost its writer must finish")
            .expect("bucket heal task");
        drop(loss);
        result
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn incarnation_bound_bucket_removal_reports_a_writer_lost_mid_heal_as_retryable() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-writer-lost-mid-heal-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        let disks = heal_fixture_disks(&store).await;

        let err = heal_removal_losing_the_writer_mid_heal(&store, &bucket)
            .await
            .expect_err("a removal whose lifecycle writer is lost must not report success");
        assert!(
            matches!(
                &err,
                StorageError::NamespaceLockQuorumUnavailable { mode: "bucket_heal_lifecycle_write", bucket: lost, .. }
                    if *lost == bucket
            ),
            "a writer lost mid-heal must surface as a lock quorum loss, got {err:?}"
        );
        // rustfs-heal retries quorum errors (HealErrorClass::Transient).
        assert!(err.is_quorum_error());
        for (index, disk) in disks.iter().enumerate() {
            disk.stat_volume(&bucket).await.unwrap_or_else(|error| {
                panic!("bucket volume on disk {index} must survive a heal that lost its writer: {error:?}")
            });
        }
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn incarnation_bound_bucket_heal_keeps_its_own_error_when_the_writer_is_lost_after_it() {
        use crate::cluster::rpc::peer_s3_client::{HealBucketOperation, HealBucketOperationFailure};

        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("heal-writer-lost-after-error-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket");
        // Disk 0 fails its volume removal on its own; the heal reports that
        // failure, and the writer is lost before the heal returns.
        let _failure =
            HealBucketOperationFailure::install(&bucket, 0, HealBucketOperation::Delete, DiskError::VolumeAccessDenied);

        let err = heal_removal_losing_the_writer_mid_heal(&store, &bucket)
            .await
            .expect_err("a removal with a failed disk must not report success");
        assert!(
            matches!(err, StorageError::VolumeAccessDenied),
            "the error the heal returned must not be replaced by the later writer loss, got {err:?}"
        );
        shutdown.cancel();
    }

    async fn multi_pool_heal_store() -> (tempfile::TempDir, Arc<ECStore>, CancellationToken) {
        heal_store_with_pool_count(2).await
    }

    async fn heal_store_with_pool_count(pool_count: usize) -> (tempfile::TempDir, Arc<ECStore>, CancellationToken) {
        let temp_dir = tempfile::tempdir().expect("multi-pool heal test directory should be created");
        let mut pool_endpoints = Vec::new();
        for pool_index in 0..pool_count {
            let mut endpoints = Vec::new();
            for disk_index in 0..4 {
                let disk_path = temp_dir.path().join(format!("pool{pool_index}-disk{disk_index}"));
                tokio::fs::create_dir_all(&disk_path)
                    .await
                    .expect("multi-pool heal test disk should be created");
                let mut endpoint = Endpoint::try_from(disk_path.to_str().expect("disk path should be utf8"))
                    .expect("test endpoint should parse");
                endpoint.set_pool_index(pool_index);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(disk_index);
                endpoints.push(endpoint);
            }
            pool_endpoints.push(PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: 4,
                endpoints: Endpoints::from(endpoints),
                cmd_line: format!("heal-owner-pool-{pool_index}"),
                platform: "test".to_string(),
            });
        }

        let endpoint_pools = EndpointServerPools::from(pool_endpoints);
        let instance_ctx = Arc::new(InstanceContext::new());
        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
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
        .expect("multi-pool test store should initialize");
        metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        (temp_dir, store, shutdown)
    }

    #[test]
    fn bucket_metadata_heal_owner_rejects_path_aliases_and_unrelated_records() {
        for file in [".metadata.bin", ".bucket-incarnation"] {
            assert_eq!(bucket_metadata_owner(&format!("buckets/example/{file}")), Some("example"));
        }
        for path in [
            "/buckets/example/.metadata.bin",
            "buckets/../.metadata.bin",
            "buckets/example/../.metadata.bin",
            "buckets/example/.metadata.bin/extra",
            "buckets/example//.metadata.bin",
            "buckets/example/.metadata.bin.old",
            "config/iam/example/.metadata.bin",
            "buckets/example/usage.json",
        ] {
            assert_eq!(bucket_metadata_owner(path), None, "unexpected bucket authority for {path}");
        }
    }

    #[test]
    fn every_object_below_a_bucket_metadata_prefix_goes_with_its_bucket() {
        for file in [
            ".metadata.bin",
            ".bucket-incarnation",
            ".usage-cache.bin",
            ".usage-cache.bin.pages/id/page",
        ] {
            assert_eq!(
                bucket_metadata_prefix_owner(RUSTFS_META_BUCKET, &format!("buckets/example/{file}")),
                Some("example")
            );
        }
        for path in [
            "buckets/.usage-cache.bin",
            "buckets/.usage-cache.bin.pages/id/page",
            "buckets/.deleted-buckets/example/marker",
            "buckets/.rustfs.sys/.usage-cache.bin",
            "buckets/../.metadata.bin",
            "buckets/example",
            "buckets/example/",
            "bucketsexample/file",
            "bucket-retirements/example/id.json",
            "config/iam/example/policy.json",
        ] {
            assert_eq!(bucket_metadata_prefix_owner(RUSTFS_META_BUCKET, path), None, "{path}");
        }
        assert_eq!(bucket_metadata_prefix_owner("example", "buckets/example/.metadata.bin"), None);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn replacement_directory_object_readback_and_exact_recovery_use_encoded_key() {
        let (_root, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = "directory-replacement-readback";
        let object = "folder/";
        let encoded = encode_dir_object(object);
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        store
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(Vec::new()),
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("write directory object through the public store entry");
        let set = &store.pools[0].disk_set[0];
        let targets = vec![set.set_endpoints[0].to_string()];
        assert!(
            store
                .replacement_targets_have_version(bucket, object, "", 0, 0, &targets)
                .await
                .expect("readback")
        );
        let two_targets = set.set_endpoints[..2].iter().map(ToString::to_string).collect::<Vec<_>>();
        let null_version = Uuid::nil().to_string();
        assert!(
            store
                .replacement_targets_have_version(bucket, object, &null_version, 0, 0, &two_targets)
                .await
                .expect("null version on both targets")
        );
        for (version, targets) in [("invalid-version", targets.as_slice()), ("", &["unknown-disk".to_string()])] {
            assert!(
                !store
                    .replacement_targets_have_version(bucket, object, version, 0, 0, targets)
                    .await
                    .expect("reject malformed version or unknown target")
            );
        }
        let disk = set.disks.read().await[0].clone().expect("target disk");
        disk.delete(
            bucket,
            &encoded,
            DeleteOptions {
                recursive: true,
                immediate: true,
                ..Default::default()
            },
        )
        .await
        .expect("remove target directory shard");
        assert!(
            !store
                .replacement_targets_have_version(bucket, object, "", 0, 0, &targets)
                .await
                .expect("missing target")
        );
        let opts = HealOpts {
            pool: Some(0),
            set: Some(0),
            ..Default::default()
        };
        let (result, error) = store
            .heal_object(bucket, object, "", &opts)
            .await
            .expect("heal directory object");
        assert!(error.is_none(), "heal failed: {error:?}");
        assert_eq!(result.object, object);
        assert!(
            store
                .replacement_targets_have_version(bucket, object, "", 0, 0, &targets)
                .await
                .expect("healed readback")
        );
        assert!(
            store
                .replacement_targets_have_version(bucket, &encoded, "", 0, 0, &targets)
                .await
                .expect("encoded readback")
        );

        // Exact-object recovery must inspect the same physical namespace and
        // reject corrupt proof rather than silently report no transactions.
        let metadata = disk
            .read_all(bucket, &format!("{encoded}/xl.meta"))
            .await
            .expect("healed metadata");
        disk.write_all(
            bucket,
            &format!("{encoded}/{}/delete-prepared", Uuid::new_v4()),
            b"invalid proof".to_vec().into(),
        )
        .await
        .expect("seed corrupt recovery proof");
        store
            .recover_delete_transactions_at_incarnation(bucket, Some(object), None, &HealOpts { dry_run: true, ..opts })
            .await
            .expect_err("directory recovery must discover and reject the corrupt proof");
        assert_eq!(
            disk.read_all(bucket, &format!("{encoded}/xl.meta"))
                .await
                .expect("unchanged metadata"),
            metadata
        );
        shutdown.cancel();
    }

    #[tokio::test]
    async fn replacement_bucket_metadata_respects_pool_ownership_and_required_records() {
        let (root, store, shutdown) = multi_pool_heal_store().await;
        let bucket = "replacement-bucket-metadata";
        for invalid_bucket in ["MixedCase", "../example", RUSTFS_META_BUCKET] {
            assert!(matches!(
                store
                    .heal_replacement_bucket_metadata(
                        invalid_bucket,
                        &HealOpts {
                            pool: Some(0),
                            set: Some(0),
                            ..Default::default()
                        },
                        &[root.path().join("pool0-disk0").to_string_lossy().into_owned()],
                    )
                    .await,
                Err(Error::PreconditionFailed)
            ));
        }
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket and its persisted records");
        let mut owned = 0;
        for pool in 0..2 {
            let target = root.path().join(format!("pool{pool}-disk0"));
            let records: Vec<_> = [".metadata.bin", ".bucket-incarnation"]
                .into_iter()
                .map(|file| {
                    let path = target.join(RUSTFS_META_BUCKET).join("buckets").join(bucket).join(file);
                    let exists = path.join("xl.meta").exists();
                    if exists {
                        std::fs::remove_dir_all(&path).expect("remove replacement metadata shard");
                        owned += 1;
                    }
                    (path, exists)
                })
                .collect();
            store
                .heal_replacement_bucket_metadata(
                    bucket,
                    &HealOpts {
                        pool: Some(pool),
                        set: Some(0),
                        recreate: true,
                        ..Default::default()
                    },
                    &[target.to_string_lossy().into_owned()],
                )
                .await
                .expect("repair owned records and accept authoritative ownership in the other pool");
            for (path, existed) in records {
                assert_eq!(path.join("xl.meta").exists(), existed, "wrong placement for {}", path.display());
            }
        }
        assert_eq!(owned, 2, "each required record must have exactly one owning pool");
        let object = format!("buckets/{bucket}/.metadata.bin");
        let owner = store
            .get_pool_idx_existing_with_opts(RUSTFS_META_BUCKET, &object, &ObjectOptions::default())
            .await
            .expect("persisted metadata owner");
        let disk = store.pools[owner].disk_set[0].disks.read().await[0]
            .clone()
            .expect("metadata target disk");
        let fi = disk
            .read_version(
                "",
                RUSTFS_META_BUCKET,
                &object,
                "",
                &disk::ReadOptions {
                    read_data: true,
                    ..Default::default()
                },
            )
            .await
            .expect("inline metadata to repair through target-side admission");
        assert!(fi.data.is_some(), "fixture must contain an inline metadata shard");
        let target_path = root.path().join(format!("pool{owner}-disk0"));
        std::fs::remove_dir_all(target_path.join(RUSTFS_META_BUCKET).join(&object)).expect("remove remote target shard");
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("current incarnation");
        store
            .rename_local_data_at_incarnation(
                &disk.endpoint().to_string(),
                (disk::RUSTFS_META_TMP_BUCKET, "metadata-heal-control"),
                &fi,
                (RUSTFS_META_BUCKET, &object),
                incarnation,
            )
            .await
            .expect("the target-side RPC admission must accept current bucket metadata repair");
        assert!(target_path.join(RUSTFS_META_BUCKET).join(&object).join("xl.meta").exists());
        let (configuration, _) = read_config_no_lock_preserve_empty_with_metadata(store.clone(), &object)
            .await
            .expect("read the current bucket configuration");
        crate::config::com::save_config_with_opts(
            store.clone(),
            &object,
            configuration,
            &ObjectOptions {
                max_parity: true,
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("publish a newer config revision on the target disk");
        let committed =
            std::fs::read(target_path.join(RUSTFS_META_BUCKET).join(&object).join("xl.meta")).expect("new target configuration");
        assert!(
            store
                .rename_local_data_at_incarnation(
                    &disk.endpoint().to_string(),
                    (disk::RUSTFS_META_TMP_BUCKET, "delayed-metadata-heal"),
                    &fi,
                    (RUSTFS_META_BUCKET, &object),
                    incarnation,
                )
                .await
                .is_err(),
            "a delayed repair must not overwrite a newer config in the same incarnation"
        );
        assert_eq!(
            std::fs::read(target_path.join(RUSTFS_META_BUCKET).join(&object).join("xl.meta")).expect("retained configuration"),
            committed,
            "rejected repair must leave the newer configuration unchanged"
        );
        for pool in 0..2 {
            for disk in 0..4 {
                let path = root
                    .path()
                    .join(format!("pool{pool}-disk{disk}"))
                    .join(RUSTFS_META_BUCKET)
                    .join("buckets")
                    .join(bucket)
                    .join(".metadata.bin");
                if path.exists() {
                    std::fs::remove_dir_all(path).expect("remove every copy of required bucket configuration");
                }
            }
        }
        metadata_sys::remove_bucket_metadata_in(&store.ctx, bucket)
            .await
            .expect("remove the cached configuration so repair cannot rely on it");
        assert!(
            store
                .heal_replacement_bucket_metadata(
                    bucket,
                    &HealOpts {
                        pool: Some(0),
                        set: Some(0),
                        recreate: true,
                        ..Default::default()
                    },
                    &[root.path().join("pool0-disk0").to_string_lossy().into_owned()],
                )
                .await
                .is_err(),
            "total metadata loss must not be accepted as ownership in another pool"
        );
        for pool in 0..2 {
            assert!(
                !root
                    .path()
                    .join(format!("pool{pool}-disk0"))
                    .join(RUSTFS_META_BUCKET)
                    .join(&object)
                    .exists(),
                "missing required configuration must not be recreated with defaults"
            );
        }
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn mrf_unversioned_absence_can_share_multipool_read_admission() {
        let (_temp_dir, store, shutdown) = multi_pool_heal_store().await;
        let bucket = format!("mrf-absence-{}", Uuid::new_v4().simple());
        let object = "target.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket in both pools");
        let target = store.pools[1].get_disks(0);
        let fixed_set = store.pools[0].get_disks(0);
        let read_lock = fixed_set
            .new_ns_lock(&bucket, object)
            .await
            .expect("open the fixed namespace")
            .get_read_lock(get_lock_acquire_timeout())
            .await
            .expect("hold a concurrent reader");
        let absent = tokio::time::timeout(
            Duration::from_secs(10),
            target.probe_mrf_unversioned_absence(&bucket, object, Some(&store)),
        )
        .await
        .expect("the absence probe must coexist with a reader")
        .expect("read the empty target set");
        assert!(absent);
        drop(read_lock);
        target
            .put_object(
                &bucket,
                object,
                &mut PutObjReader::from_vec(b"live object".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("write a live object in the target set");
        assert!(
            !target
                .probe_mrf_unversioned_absence(&bucket, object, Some(&store))
                .await
                .expect("probe the live target")
        );
        let versioned_only = "versioned-only.bin";
        target
            .put_object(
                &bucket,
                versioned_only,
                &mut PutObjReader::from_vec(b"newer version".to_vec()),
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write only a UUID version");
        assert!(
            target
                .probe_mrf_unversioned_absence(&bucket, versioned_only, Some(&store))
                .await
                .expect("a UUID version does not occupy the null slot")
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn absence_proof_requires_every_selected_pool() {
        let (_temp_dir, store, shutdown) = multi_pool_heal_store().await;
        let bucket = format!("absence-scope-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket in both pools");
        let version = Uuid::new_v4().to_string();
        let result = store
            .heal_object_with_proof(&bucket, "history.txt", &version, &HealOpts::default())
            .await
            .expect("exact absence lookup should complete across both pools");
        assert!(result.error.is_none());
        let proof = result.absence.expect("all selected pools proved the exact version absent");
        assert_eq!(proof.locations, vec![(0, 0), (1, 0)]);
        assert_eq!((proof.pool_index, proof.set_index), (None, None));
        assert_eq!(proof.bucket, bucket);
        assert_eq!(proof.version_id, version);
        assert!(!proof.removed, "already absent versions do not count as another cleanup");

        store.pool_meta.write().await.pools[1].decommission = Some(PoolDecommissionInfo {
            start_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        });
        let partial = store
            .heal_object_with_proof(&bucket, "history.txt", &version, &HealOpts::default())
            .await
            .expect("unscoped heal should retain its legacy suspended-pool behavior");
        assert!(partial.absence.is_none(), "an uninspected suspended pool prevents global absence proof");
        shutdown.cancel();
    }

    fn heal_test_format_path(temp_dir: &tempfile::TempDir, pool_index: usize, disk_index: usize) -> std::path::PathBuf {
        temp_dir
            .path()
            .join(format!("pool{pool_index}-disk{disk_index}"))
            .join(crate::disk::RUSTFS_META_BUCKET)
            .join(FORMAT_CONFIG_FILE)
    }

    async fn remove_heal_test_format(
        temp_dir: &tempfile::TempDir,
        store: &ECStore,
        pool_index: usize,
        disk_index: usize,
    ) -> String {
        let endpoint = store.pools[pool_index].endpoints.endpoints.as_ref()[disk_index].clone();
        let target = endpoint.to_string();
        let format_path = heal_test_format_path(temp_dir, pool_index, disk_index);
        tokio::fs::remove_file(&format_path)
            .await
            .expect("replacement target format should be removable");
        assert!(
            !tokio::fs::try_exists(&format_path)
                .await
                .expect("replacement target format path should be inspectable")
        );
        let replacement = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("unformatted replacement disk should open");
        let set = &store.pools[pool_index].disk_set[0];
        let target_slot = set
            .set_endpoints
            .iter()
            .position(|candidate| candidate == &endpoint)
            .expect("replacement endpoint should belong to its set");
        set.disks.write().await[target_slot] = Some(replacement);
        target
    }

    async fn assert_heal_test_format_missing(temp_dir: &tempfile::TempDir, pool_index: usize, disk_index: usize) {
        assert!(
            !tokio::fs::try_exists(heal_test_format_path(temp_dir, pool_index, disk_index))
                .await
                .expect("replacement target format path should be inspectable"),
            "format heal must not write the replacement target"
        );
    }

    fn completed_two_pool_rebalance() -> RebalanceMeta {
        RebalanceMeta {
            id: Uuid::new_v4().to_string(),
            pool_stats: vec![
                RebalanceStats {
                    participating: true,
                    info: RebalanceInfo {
                        status: RebalStatus::Completed,
                        ..Default::default()
                    },
                    ..Default::default()
                },
                RebalanceStats::default(),
            ],
            ..Default::default()
        }
    }

    #[test]
    fn historical_rebalance_topology_requires_every_pool_to_be_terminal() {
        use crate::services::rebalance::{RebalanceStopPropagationRecord, encode_rebalance_stop_propagation_record};

        assert!(matches!(
            classify_heal_format_rebalance(Some(completed_two_pool_rebalance()), 1),
            Ok(HealFormatRebalance::Historical)
        ));
        // Expansion has the same historical-index problem as removal.
        assert!(matches!(
            classify_heal_format_rebalance(Some(completed_two_pool_rebalance()), 3),
            Ok(HealFormatRebalance::Historical)
        ));
        assert!(matches!(classify_heal_format_rebalance(None, 1), Ok(HealFormatRebalance::Missing)));
        for status in [RebalStatus::Completed, RebalStatus::Stopped, RebalStatus::Failed] {
            let mut meta = completed_two_pool_rebalance();
            meta.pool_stats[0].info.status = status;
            assert!(meta.has_terminal_topology(), "terminal status {status:?}");
        }

        let mut invalid = Vec::new();
        for index in 0..2 {
            let mut active = completed_two_pool_rebalance();
            active.stopped_at = Some(OffsetDateTime::UNIX_EPOCH);
            active.pool_stats[index].info.status = RebalStatus::Started;
            invalid.push(active);
            let mut stopping = completed_two_pool_rebalance();
            stopping.pool_stats[index].info.stopping = true;
            invalid.push(stopping);
        }
        let mut unknown_participant = completed_two_pool_rebalance();
        unknown_participant.pool_stats[0].info.status = RebalStatus::None;
        invalid.push(unknown_participant);
        let mut no_id = completed_two_pool_rebalance();
        no_id.id.clear();
        invalid.push(no_id);
        invalid.push(RebalanceMeta::default());
        for record in [
            RebalanceStopPropagationRecord {
                stop_attempt_at: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            },
            RebalanceStopPropagationRecord {
                stop_failures: vec!["peer".to_string()],
                ..Default::default()
            },
            RebalanceStopPropagationRecord {
                terminal_reload_attempt_at: Some(OffsetDateTime::UNIX_EPOCH),
                terminal_reload_failures: vec!["peer".to_string()],
                ..Default::default()
            },
        ] {
            let mut meta = completed_two_pool_rebalance();
            meta.pool_stats[1].info.last_error = Some(encode_rebalance_stop_propagation_record(&record));
            invalid.push(meta);
        }
        let mut malformed = completed_two_pool_rebalance();
        malformed.pool_stats[0].info.last_error = Some("rebalance stop propagation incomplete: invalid".to_string());
        invalid.push(malformed);
        for meta in invalid {
            let error = classify_heal_format_rebalance(Some(meta), 1).expect_err("uncertain history must block repair");
            assert!(error.to_string().contains("not confirmed terminal"));
            assert!(!error.to_string().contains("request rate"));
        }
        let mut acknowledged = completed_two_pool_rebalance();
        acknowledged.pool_stats[0].info.last_error =
            Some(encode_rebalance_stop_propagation_record(&RebalanceStopPropagationRecord {
                stop_attempt_at: Some(OffsetDateTime::UNIX_EPOCH),
                terminal_reload_attempt_at: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            }));
        assert!(acknowledged.has_terminal_topology());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn replacement_format_after_historical_pool_removal() {
        let (temp_dir, store, shutdown) = heal_store_with_pool_count(1).await;
        let mut meta = completed_two_pool_rebalance();
        meta.save(store.pools[0].clone())
            .await
            .expect("persist historical two-pool run");
        let (before, _) = read_config_no_lock_preserve_empty_with_metadata(store.pools[0].clone(), REBAL_META_NAME)
            .await
            .expect("read historical run before repair");
        let target = remove_heal_test_format(&temp_dir, &store, 0, 3).await;

        // Even a worker in a removed pool must fence every current format write.
        meta.pool_stats[1].participating = true;
        meta.pool_stats[1].info.status = RebalStatus::Started;
        meta.save(store.pools[0].clone())
            .await
            .expect("persist active historical pool");
        let err = store
            .heal_replacement_format(false, 0, 0, std::slice::from_ref(&target))
            .await
            .expect_err("removed active source must block format repair");
        assert!(err.to_string().contains("2 pools but the deployment has 1"));
        assert_heal_test_format_missing(&temp_dir, 0, 3).await;
        meta.pool_stats[1] = RebalanceStats::default();
        meta.save(store.pools[0].clone())
            .await
            .expect("persist terminal history again");

        let (result, error) = store
            .heal_replacement_format(false, 0, 0, std::slice::from_ref(&target))
            .await
            .expect("terminal historical topology must allow target format repair");
        assert!(error.is_none(), "target repair: {error:?}");
        assert!(result.after.drives.iter().all(|drive| !drive.uuid.is_empty()));
        let disk = store.pools[0].disk_set[0].disks.read().await[3]
            .clone()
            .expect("replacement disk");
        let repaired = load_format_erasure(&disk, true).await.expect("read repaired target format");
        assert!(!repaired.erasure.this.is_nil());

        remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        let (_, error) = store
            .handle_heal_format(false)
            .await
            .expect("full format heal uses the same historical fence");
        assert!(error.is_none(), "full format repair: {error:?}");
        assert!(heal_test_format_path(&temp_dir, 0, 3).exists());
        let (after, _) = read_config_no_lock_preserve_empty_with_metadata(store.pools[0].clone(), REBAL_META_NAME)
            .await
            .expect("historical status remains readable");
        assert_eq!(before, after, "format repair must not rewrite historical rebalance status");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn preformat_retry_requires_historical_topology_and_a_blank_target() {
        let (temp_dir, store, shutdown) = heal_store_with_pool_count(1).await;
        completed_two_pool_rebalance()
            .save(store.pools[0].clone())
            .await
            .expect("persist historical two-pool run");
        let target = remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        assert!(
            !store
                .replacement_preformat_retry_is_safe(0, 0, std::slice::from_ref(&target))
                .await
                .expect("inspect target with old metadata"),
            "missing format alone must not admit a disk containing old metadata"
        );
        let target_path = temp_dir.path().join("pool0-disk3");
        for entry in std::fs::read_dir(&target_path).expect("list target fixture") {
            let entry = entry.expect("target fixture entry");
            if entry.file_type().expect("fixture entry type").is_dir() {
                std::fs::remove_dir_all(entry.path()).expect("clear replacement fixture directory");
            } else {
                std::fs::remove_file(entry.path()).expect("clear replacement fixture file");
            }
        }
        let target_disk = store.pools[0].disk_set[0].disks.read().await[3]
            .clone()
            .expect("replacement disk");
        if !cfg!(target_os = "linux") {
            assert!(target_disk.acquire_replacement_execution_lease().await.is_err());
            assert!(
                !store
                    .replacement_preformat_retry_is_safe(0, 0, &[target])
                    .await
                    .expect("platforms without pinned mount identity must reject compatibility recovery")
            );
            shutdown.cancel();
            return;
        }
        let _lease = target_disk
            .acquire_replacement_execution_lease()
            .await
            .expect("own replacement executor");
        assert!(
            store
                .replacement_preformat_retry_is_safe(0, 0, std::slice::from_ref(&target))
                .await
                .expect("inspect blank target")
        );
        assert_heal_test_format_missing(&temp_dir, 0, 3).await;
        std::fs::create_dir(target_path.join("user-bucket")).expect("simulate residual user bucket");
        assert!(
            !store
                .replacement_preformat_retry_is_safe(0, 0, std::slice::from_ref(&target))
                .await
                .expect("inspect nonblank target")
        );
        std::fs::remove_dir(target_path.join("user-bucket")).expect("remove fixture bucket");
        delete_config(store.pools[0].clone(), REBAL_META_NAME)
            .await
            .expect("remove historical run");
        assert!(
            !store
                .replacement_preformat_retry_is_safe(0, 0, &[target])
                .await
                .expect("ordinary replacement has no compatibility authority")
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn replacement_format_heal_coexists_with_capacity_read_fence() {
        let (temp_dir, store, shutdown) = multi_pool_heal_store().await;
        let target = remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        let capacity_guard = store
            .acquire_external_decommission_capacity_fence(&[0], DecommissionCapacityAdmission::Heal)
            .await
            .expect("ordinary heal capacity fence should be acquired");

        let (_, err) =
            tokio::time::timeout(std::time::Duration::from_secs(2), store.heal_replacement_format(false, 0, 0, &[target]))
                .await
                .expect("replacement format heal must not wait on an existing capacity read fence")
                .expect("replacement format heal should complete");

        assert!(err.is_none(), "replacement format heal should succeed: {err:?}");
        assert!(
            tokio::fs::try_exists(heal_test_format_path(&temp_dir, 0, 3))
                .await
                .expect("replacement target format path should be inspectable"),
            "replacement format heal should restore the target while the capacity read fence is held"
        );
        drop(capacity_guard);
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn replacement_format_heal_remains_blocked_by_pool_metadata_writer() {
        let (temp_dir, store, shutdown) = multi_pool_heal_store().await;
        let target = remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        let pool_lock = store.pools[0]
            .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
            .await
            .expect("pool metadata lock should be created");
        let pool_writer = pool_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("pool metadata writer should be acquired");

        assert!(
            tokio::time::timeout(
                std::time::Duration::from_secs(1),
                store.heal_replacement_format(false, 0, 0, std::slice::from_ref(&target)),
            )
            .await
            .is_err(),
            "replacement format heal must wait for a pool metadata writer"
        );
        assert_heal_test_format_missing(&temp_dir, 0, 3).await;

        drop(pool_writer);
        let (_, err) =
            tokio::time::timeout(std::time::Duration::from_secs(30), store.heal_replacement_format(false, 0, 0, &[target]))
                .await
                .expect("replacement format heal should resume after the writer releases")
                .expect("replacement format heal should complete after the writer releases");
        assert!(err.is_none(), "replacement format heal should succeed: {err:?}");
        assert!(
            tokio::fs::try_exists(heal_test_format_path(&temp_dir, 0, 3))
                .await
                .expect("replacement target format path should be inspectable"),
            "replacement format heal should restore the target after the writer releases"
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn full_format_heal_preblocked_pool_metadata_never_writes_format() {
        let (temp_dir, store, shutdown) = multi_pool_heal_store().await;
        remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        store
            .pool_meta_save_gate
            .write()
            .await
            .observe_replicas(PoolMetaReplicaState {
                needs_repair: true,
                repair_write_safe: false,
            });

        let err = store
            .handle_heal_format(false)
            .await
            .expect_err("a preblocked pool metadata state must reject full format heal");
        assert!(
            err.to_string()
                .contains("restart after all replicas are readable and consistent")
        );
        assert_heal_test_format_missing(&temp_dir, 0, 3).await;
        store
            .ensure_pool_meta_side_effects_safe("preblocked format heal side effect")
            .await
            .expect_err("the preblocked state must remain sticky");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn full_format_heal_future_identity_never_writes_format_and_latches() {
        let (temp_dir, store, shutdown) = multi_pool_heal_store().await;
        remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        let (mut future_identity, _) =
            read_config_no_lock_preserve_empty_with_metadata(store.pools[1].clone(), POOL_META_IDENTITY_NAME)
                .await
                .expect("current identity should be readable");
        let future_version = u16::from_le_bytes([future_identity[2], future_identity[3]])
            .checked_add(1)
            .expect("identity version should have a future value");
        future_identity[2..4].copy_from_slice(&future_version.to_le_bytes());
        save_config(store.pools[1].clone(), POOL_META_IDENTITY_NAME, future_identity)
            .await
            .expect("future identity should be persisted");

        let err = store
            .handle_heal_format(false)
            .await
            .expect_err("a future identity must reject full format heal");
        assert!(err.to_string().contains("pool metadata incompatible"));
        assert_heal_test_format_missing(&temp_dir, 0, 3).await;
        store
            .ensure_pool_meta_side_effects_safe("future identity format heal side effect")
            .await
            .expect_err("the future identity rejection must latch the write gate");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn replacement_format_heal_epoch_conflict_never_writes_format_and_latches() {
        let (temp_dir, store, shutdown) = multi_pool_heal_store().await;
        let target = remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        let conflicting_identity =
            initialized_pool_meta_identity_for_test(store.id, 2).expect("conflicting identity should encode");
        save_config(store.pools[1].clone(), POOL_META_IDENTITY_NAME, conflicting_identity)
            .await
            .expect("conflicting identity should be persisted");

        let err = store
            .heal_replacement_format(false, 0, 0, &[target])
            .await
            .expect_err("an identity epoch conflict must reject replacement format heal");
        assert!(
            err.to_string()
                .contains("identity replicas disagree on cluster identity or epoch")
        );
        assert_heal_test_format_missing(&temp_dir, 0, 3).await;
        store
            .ensure_pool_meta_side_effects_safe("epoch conflict replacement format side effect")
            .await
            .expect_err("the identity epoch conflict must latch the write gate");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn replacement_format_heal_initialized_identity_without_pool_meta_never_writes_and_latches() {
        let (temp_dir, store, shutdown) = multi_pool_heal_store().await;
        let target = remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        // Simulate physical loss; raw deletion of authoritative pool.bin is
        // deliberately rejected by the native metadata mutation guard.
        for pool in &store.pools {
            let (original_identity, _) = read_config_no_lock_preserve_empty_with_metadata(pool.clone(), POOL_META_IDENTITY_NAME)
                .await
                .expect("initialized identity before physical pool metadata loss");
            let metadata_set = pool.get_disks_by_key(POOL_META_NAME);
            let disks = metadata_set.disks.read().await.clone();
            assert!(disks.iter().all(Option::is_some), "metadata-loss fixture requires every replica online");
            for disk in disks.iter().flatten() {
                assert!(disk.is_local(), "metadata-loss fixture requires local disks");
                let metadata = std::path::PathBuf::from(disk.endpoint().get_file_path())
                    .join(RUSTFS_META_BUCKET)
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
            let (identity_after, _) = read_config_no_lock_preserve_empty_with_metadata(pool.clone(), POOL_META_IDENTITY_NAME)
                .await
                .expect("initialized identity survives physical metadata loss");
            assert!(
                identity_after == original_identity,
                "fault injection must preserve the initialized identity bytes"
            );
        }

        let err = store
            .heal_replacement_format(false, 0, 0, &[target])
            .await
            .expect_err("initialized identity without pool metadata must reject replacement format heal");
        assert!(err.to_string().contains("initialized cluster identity exists"));
        assert_heal_test_format_missing(&temp_dir, 0, 3).await;
        store
            .ensure_pool_meta_side_effects_safe("missing pool metadata replacement format side effect")
            .await
            .expect_err("missing initialized pool metadata must latch the write gate");
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn full_format_heal_lost_after_last_save_does_not_publish_or_renew_and_latches() {
        let (temp_dir, store, shutdown) = multi_pool_heal_store().await;
        tokio::time::timeout(std::time::Duration::from_secs(30), store.pools[0].stop_endpoint_monitor_for_test())
            .await
            .expect("endpoint reconnection must stop before the format-loss fixture takes ownership");
        let target = remove_heal_test_format(&temp_dir, &store, 0, 3).await;
        store.pools[0].disk_set[0].disks.write().await[3] = None;
        let barrier = HealFormatAfterSaveBarrier::install(&store.pools[0], 3);
        let recovery_latch = store.pool_meta_save_gate.write().await.aborted_transaction_latch_for_test();
        let mut heal = tokio::spawn({
            let store = Arc::clone(&store);
            async move { store.handle_heal_format(false).await }
        });

        barrier.wait_until_paused().await;
        let saved = tokio::fs::read(heal_test_format_path(&temp_dir, 0, 3))
            .await
            .expect("the last replacement format must be durable before fence loss");
        let saved = FormatV3::try_from(saved.as_slice()).expect("the durable replacement format should decode");
        assert_eq!(saved.erasure.this, store.pools[0].format.erasure.sets[0][3]);
        recovery_latch.store(true, std::sync::atomic::Ordering::SeqCst);
        barrier.release();

        let (result, err) = tokio::time::timeout(std::time::Duration::from_secs(30), &mut heal)
            .await
            .expect("format heal should stop after the lost fence")
            .expect("format heal task should not panic")
            .expect("format heal should return its fenced result");
        assert!(matches!(err, Some(StorageError::SlowDown)));
        assert!(
            result
                .after
                .drives
                .iter()
                .any(|drive| drive.endpoint == target && drive.state == DriveState::Missing.to_string()),
            "the lost fence must prevent the durable format from being published in the heal result"
        );
        assert!(
            store.pools[0].disk_set[0].disks.read().await[3].is_none(),
            "the lost fence must prevent renew_disk from attaching the replacement"
        );
        recovery_latch.store(false, std::sync::atomic::Ordering::SeqCst);
        store
            .ensure_pool_meta_side_effects_safe("post-save format fence loss side effect")
            .await
            .expect_err("post-save format fence loss must remain sticky");
        shutdown.cancel();
    }

    #[tokio::test]
    async fn heal_object_pool_scope_selects_only_requested_pool() {
        let store = minimal_heal_store().await;
        let pools = store
            .get_pools_for_heal_object(&HealOpts {
                pool: Some(1),
                ..Default::default()
            })
            .expect("requested pool should be selected");

        assert_eq!(pools.len(), 1);
        assert!(Arc::ptr_eq(&pools[0], &store.pools[1]));
    }

    #[tokio::test]
    async fn heal_object_pool_scope_rejects_invalid_pool() {
        let store = minimal_heal_store().await;
        let err = store
            .get_pools_for_heal_object(&HealOpts {
                pool: Some(2),
                ..Default::default()
            })
            .expect_err("out-of-range pool scope must fail closed");

        assert!(
            matches!(err, StorageError::InvalidArgument(_, ref field, ref reason)
                if field == "pool" && reason.contains("invalid heal pool index 2 for 2 pools")),
            "unexpected invalid pool error: {err:?}"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unclean_pool_metadata_repair_cancellation_stops_queued_write() {
        let (_temp_dirs, store, _other_store) = test_two_pool_stores(None).await;
        let disk = remove_pool_meta_shard(&store, 0).await;
        let admitted = [(disk.endpoint().to_string(), disk.get_disk_id().await.unwrap().unwrap())];
        let movement = store.ctx.movement_start_gate();
        let guard = movement.lock().await;
        let (completion, result) = tokio::sync::oneshot::channel();

        let repair = store.repair_unclean_pool_metadata_owned(0, 0, &admitted, &completion);
        tokio::pin!(repair);
        assert!(futures::poll!(&mut repair).is_pending());
        drop(result);
        drop(guard);

        assert_eq!(repair.await, Err(Error::OperationCanceled));
        assert!(disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_err());
    }

    #[test]
    fn unclean_pool_metadata_inspect_unavailable_excludes_cancellation_and_precondition() {
        use crate::disk::error::{DiskError, RpcStatusError};

        for unavailable in [
            DiskError::DiskNotFound,
            DiskError::FaultyDisk,
            DiskError::FaultyRemoteDisk,
            DiskError::DiskOngoingReq,
            DiskError::Timeout,
            DiskError::RemoteClientUnavailable("peer offline".to_owned()),
            DiskError::Io(std::io::Error::other(RpcStatusError::from(tonic::Status::unavailable("peer down")))),
            DiskError::Io(std::io::Error::other(RpcStatusError::from(tonic::Status::deadline_exceeded(
                "rpc timeout",
            )))),
            DiskError::Io(std::io::Error::from(std::io::ErrorKind::ConnectionRefused)),
            DiskError::Io(std::io::Error::from(std::io::ErrorKind::TimedOut)),
        ] {
            assert!(
                is_unclean_pool_metadata_inspect_unavailable(&unavailable),
                "expected unavailable error to be tolerated on non-admitted slot: {unavailable:?}"
            );
        }

        for non_transient in [
            DiskError::UnsupportedDisk,
            DiskError::FileCorrupt,
            DiskError::DiskAccessDenied,
            DiskError::UnformattedDisk,
            DiskError::Io(std::io::Error::other(RpcStatusError::from(tonic::Status::cancelled("caller cancelled")))),
            DiskError::Io(std::io::Error::other(RpcStatusError::from(tonic::Status::failed_precondition(
                "stale fence",
            )))),
            DiskError::Io(std::io::Error::other(RpcStatusError::from(tonic::Status::permission_denied("bad auth")))),
            DiskError::Io(std::io::Error::other("invalid recovery response payload")),
        ] {
            assert!(
                !is_unclean_pool_metadata_inspect_unavailable(&non_transient),
                "non-transient error must not be swallowed: {non_transient:?}"
            );
        }
    }

    #[test]
    fn unclean_pool_metadata_completed_decommission_classifies_as_completed_not_retryable() {
        let completed = pool_meta_with_decommission(PoolDecommissionInfo {
            complete: true,
            ..Default::default()
        });
        assert!(matches!(
            unclean_pool_metadata_pool_barrier(0, "pool-0", &completed, None),
            Some(HealFormatPoolSkip::Completed)
        ));

        let active = pool_meta_with_decommission(PoolDecommissionInfo {
            start_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        });
        assert!(matches!(
            unclean_pool_metadata_pool_barrier(0, "pool-0", &active, None),
            Some(HealFormatPoolSkip::Retryable)
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unclean_pool_metadata_repair_succeeds_with_offline_or_unreachable_non_admitted_slot() {
        let (_temp_dir, store, shutdown) = multi_pool_heal_store().await;
        tokio::time::timeout(std::time::Duration::from_secs(30), store.pools[0].stop_endpoint_monitor_for_test())
            .await
            .expect("endpoint monitor should stop");

        let meta_set = store.pools[0].get_disks_by_key(POOL_META_NAME);
        let non_admitted_disk = meta_set.disks.read().await[3]
            .clone()
            .expect("non-admitted fixture disk should be online");

        // 1) Non-admitted slot is None (offline/dead) while 3 donors >= data_blocks (2) remain.
        let missing_disk = remove_pool_meta_shard(&store, 0).await;
        let admitted = vec![(missing_disk.endpoint().to_string(), missing_disk.get_disk_id().await.unwrap().unwrap())];
        meta_set.disks.write().await[3] = None;
        store
            .repair_unclean_pool_metadata(0, 0, admitted.clone())
            .await
            .expect("repair should succeed when a non-admitted slot is None and >= data_blocks donors remain");
        assert!(
            missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_ok(),
            "admitted slot shard must be restored despite offline non-admitted slot"
        );

        // 2) Non-admitted slot is Some(disk) but unreachable/faulted.
        let missing_disk = remove_pool_meta_shard(&store, 0).await;
        non_admitted_disk.force_offline_for_test();
        meta_set.disks.write().await[3] = Some(non_admitted_disk);
        store
            .repair_unclean_pool_metadata(0, 0, admitted)
            .await
            .expect("repair should succeed when a non-admitted slot is unreachable and >= data_blocks donors remain");
        assert!(
            missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_ok(),
            "admitted slot shard must be restored despite unreachable non-admitted slot"
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unclean_pool_metadata_repair_fails_closed_below_data_blocks_or_with_non_admitted_backups() {
        let (_temp_dir, store, shutdown) = multi_pool_heal_store().await;
        tokio::time::timeout(std::time::Duration::from_secs(30), store.pools[0].stop_endpoint_monitor_for_test())
            .await
            .expect("endpoint monitor should stop");

        let meta_set = store.pools[0].get_disks_by_key(POOL_META_NAME);
        let non_admitted_disk = meta_set.disks.read().await[3]
            .clone()
            .expect("non-admitted fixture disk should be online");
        let missing_disk = remove_pool_meta_shard(&store, 0).await;
        let admitted = vec![(missing_disk.endpoint().to_string(), missing_disk.get_disk_id().await.unwrap().unwrap())];

        // Reachable non-admitted slot with missing current and non-empty backups must fail closed with SlowDown.
        let non_admitted_meta_dir = std::path::Path::new(&non_admitted_disk.endpoint().get_file_path())
            .join(RUSTFS_META_BUCKET)
            .join(POOL_META_NAME);
        let non_admitted_backup_dir = non_admitted_meta_dir.join(Uuid::new_v4().to_string());
        let non_admitted_head = tokio::fs::read(non_admitted_meta_dir.join("xl.meta"))
            .await
            .expect("read non-admitted pool.bin head");
        tokio::fs::remove_dir_all(&non_admitted_meta_dir)
            .await
            .expect("remove non-admitted pool.bin");
        tokio::fs::create_dir_all(&non_admitted_backup_dir)
            .await
            .expect("create non-admitted backup dir");
        tokio::fs::write(non_admitted_backup_dir.join("xl.meta.bkp"), &non_admitted_head)
            .await
            .expect("write non-admitted backup");

        let err = store
            .repair_unclean_pool_metadata(0, 0, admitted.clone())
            .await
            .expect_err("non-admitted disk with backups must block repair with SlowDown");
        assert!(matches!(err, Error::SlowDown), "expected SlowDown, got {err:?}");
        assert!(missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_err());

        // Dropping two non-admitted slots leaves 1 donor < data_blocks (2); must fail closed.
        tokio::fs::remove_dir_all(&non_admitted_meta_dir)
            .await
            .expect("clear non-admitted backup");
        {
            let mut disks = meta_set.disks.write().await;
            disks[2] = None;
            disks[3] = None;
        }
        assert!(
            store.repair_unclean_pool_metadata(0, 0, admitted).await.is_err(),
            "repair must fail closed when fewer than data_blocks donors remain"
        );
        assert!(missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_err());
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unclean_pool_metadata_repair_completed_decommission_returns_ok_without_slow_down() {
        let (_temp_dir, store, shutdown) = multi_pool_heal_store().await;

        let mut completed_meta = store.pool_meta.read().await.clone();
        let started = OffsetDateTime::now_utc();
        completed_meta.pools[0].last_update = started;
        completed_meta.pools[0].decommission = Some(PoolDecommissionInfo {
            start_time: Some(started),
            ..Default::default()
        });
        completed_meta
            .save(store.pools.clone())
            .await
            .expect("active decommission metadata should be persisted");
        completed_meta.pools[0].last_update = started + time::Duration::seconds(1);
        completed_meta.pools[0].decommission = Some(PoolDecommissionInfo {
            complete: true,
            ..Default::default()
        });
        completed_meta
            .save(store.pools.clone())
            .await
            .expect("completed decommission metadata should be persisted");

        let missing_disk = remove_pool_meta_shard(&store, 0).await;
        let admitted = vec![(missing_disk.endpoint().to_string(), missing_disk.get_disk_id().await.unwrap().unwrap())];

        store
            .repair_unclean_pool_metadata(0, 0, admitted)
            .await
            .expect("completed decommission pool must return Ok(()) instead of SlowDown");
        assert!(
            missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_err(),
            "completed decommission skip must not rewrite the decommissioned pool's shard"
        );
        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_read_repair_reuses_its_write_fence() {
        let (_temp_dirs, store, _other_store) = test_two_pool_stores(None).await;
        let missing_disk = remove_pool_meta_shard(&store, 0).await;

        let (result, err) = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            store.handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    read_repair: true,
                    pool: Some(0),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("pool metadata read repair must not wait on its own capacity fence")
        .expect("pool metadata read repair should complete");

        assert!(err.is_none(), "pool metadata read repair should succeed: {err:?}");
        assert_eq!(result.object, POOL_META_NAME);
        assert!(
            missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_ok(),
            "pool metadata read repair should restore the missing shard"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_read_repair_does_not_republish_for_an_unreachable_drive() {
        // Three drives at EC:1. A republish while one drive is unreachable would
        // give the two others a version the unreachable drive lacks; losing one
        // of them later would leave pool.bin without read quorum.
        let (_temp_dirs, store, _other_store) = test_two_pool_stores_with_three_drive_sets().await;
        let disks: Vec<DiskStore> = store.pools[0]
            .get_disks_by_key(POOL_META_NAME)
            .disks
            .read()
            .await
            .iter()
            .map(|disk| disk.clone().expect("pool metadata fixture disk should be online"))
            .collect();
        assert_eq!(disks.len(), 3);
        let unreachable = &disks[0];
        unreachable.close().await.expect("stop disk monitoring");
        unreachable.force_offline_for_test();
        let mut replicas_before = Vec::new();
        for disk in &disks[1..] {
            let raw = disk
                .read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false)
                .await
                .expect("reachable pool metadata replica");
            replicas_before.push(raw.buf);
        }

        let (result, error) = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            store.handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    read_repair: true,
                    pool: Some(0),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("pool metadata read repair should not hang on an unreachable drive")
        .expect("pool metadata read repair should report its outcome");

        assert!(error.is_none(), "pool metadata inspection should have read quorum: {error:?}");
        assert!(!result.metadata_repair_verified, "skipping a write must not report a verified repair");
        assert!(
            result
                .after
                .drives
                .iter()
                .any(|drive| [DriveState::Offline.to_string(), DriveState::Faulty.to_string()].contains(&drive.state)),
            "the fixture drive should be reported unreachable: {:?}",
            result.after.drives
        );
        for (disk, before) in disks[1..].iter().zip(replicas_before) {
            let after = disk
                .read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false)
                .await
                .expect("reachable pool metadata replica");
            assert_eq!(after.buf, before, "pool.bin must keep the version the unreachable drive holds");
        }
    }

    #[test]
    fn pool_meta_drive_needs_repair_only_for_confirmed_replica_damage() {
        for state in [
            DriveState::Ok,
            DriveState::Offline,
            DriveState::Faulty,
            DriveState::Unknown(DiskError::Timeout.to_string()),
            DriveState::Unknown(DiskError::from(tonic::Status::deadline_exceeded("metadata read deadline")).to_string()),
            DriveState::Unknown(DiskError::from(tonic::Status::permission_denied("metadata read denied")).to_string()),
        ] {
            assert!(!pool_meta_drive_needs_repair(state.to_str()), "{state:?}");
        }
        for state in [DriveState::Missing, DriveState::Corrupt] {
            assert!(pool_meta_drive_needs_repair(state.to_str()), "{state:?}");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_dry_run_preserves_missing_shard() {
        let (_temp_dirs, store, _other_store) = test_two_pool_stores(None).await;
        let missing_disk = remove_pool_meta_shard(&store, 0).await;
        let (result, error) = store
            .handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    dry_run: true,
                    pool: Some(0),
                    ..Default::default()
                },
            )
            .await
            .expect("pool metadata dry-run inspection");
        assert!(
            error.is_none(),
            "readable canonical metadata should support a dry-run inspection: {error:?}"
        );
        assert_eq!(result.object, POOL_META_NAME);
        assert!(
            result
                .before
                .drives
                .iter()
                .any(|drive| drive.state == DriveState::Missing.to_string())
        );
        assert!(
            missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_err(),
            "dry-run must not perform the controlled CAS"
        );
    }

    // The RPC lock service uses the raw ObjectKey and one backend per node,
    // even when the requesting sets carry different pool namespace strings.
    async fn pool_meta_heal_store_with_lock_domains(source: &Arc<ECStore>, shared: bool) -> Arc<ECStore> {
        use rustfs_lock::client::{LockClient, local::LocalClient};

        let clients = || {
            (0..2)
                .map(|_| {
                    Arc::new(LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new()))) as Arc<dyn LockClient>
                })
                .collect::<Vec<_>>()
        };
        let first = clients();
        let second = if shared { first.clone() } else { clients() };
        let mut pools = source.pools.clone();
        for (pool, lockers) in pools.iter_mut().zip([first, second]) {
            for set in &mut Arc::make_mut(pool).disk_set {
                Arc::make_mut(set).lockers = lockers.clone();
            }
        }
        let endpoints: EndpointServerPools = pools.iter().map(|pool| pool.endpoints.clone()).collect::<Vec<_>>().into();
        let state = source.pool_meta_save_gate.write().await.independent_clone_for_test();
        Arc::new(ECStore {
            id: Uuid::new_v4(),
            disk_map: Default::default(),
            pools,
            peer_sys: crate::cluster::rpc::S3PeerSys::new_with_instance_ctx(&endpoints, Arc::clone(&source.ctx)),
            pool_meta: tokio::sync::RwLock::new(source.pool_meta.read().await.clone()),
            rebalance_meta: tokio::sync::RwLock::new(None),
            decommission_cancelers: tokio::sync::RwLock::new(vec![None; 2]),
            start_gate: tokio::sync::Mutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::new(state),
            ctx: Arc::clone(&source.ctx),
            bucket_fence_registry: Arc::default(),
            bucket_validation: Default::default(),
        })
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_same_distributed_backend_has_one_raw_lock_across_pools() {
        let (_dirs, source, _peer) = test_two_pool_stores(None).await;
        let store = pool_meta_heal_store_with_lock_domains(&source, true).await;
        let first = store.pools[0].get_disks_by_key(POOL_META_NAME);
        let second = store.pools[1].get_disks_by_key(POOL_META_NAME);
        let first_lock = first
            .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
            .await
            .expect("first pool lock");
        let second_lock = second
            .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
            .await
            .expect("second pool lock");
        let guard = first_lock
            .get_write_lock(std::time::Duration::from_secs(2))
            .await
            .expect("first writer");
        assert!(
            second_lock
                .get_write_lock(std::time::Duration::from_millis(150))
                .await
                .is_err(),
            "different pool namespaces still conflict on the same backend and object key"
        );
        drop(guard);
        second_lock
            .get_write_lock(std::time::Duration::from_secs(3))
            .await
            .expect("second writer should acquire after the first releases");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_reuses_same_distributed_backend_across_pools() {
        let (_dirs, source, _peer) = test_two_pool_stores(None).await;
        let store = pool_meta_heal_store_with_lock_domains(&source, true).await;
        let (item, error) = tokio::time::timeout(
            std::time::Duration::from_secs(3),
            store.handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    pool: Some(1),
                    dry_run: true,
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("inspection must reuse the fixed pool's writer when the lock backend is shared")
        .expect("pool metadata heal inspection should return a result");
        assert!(error.is_none(), "inspection should succeed: {error:?}");
        assert_eq!(item.object, POOL_META_NAME);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_repairs_other_pool_with_shared_distributed_backend() {
        let (_dirs, source, _peer) = test_two_pool_stores(None).await;
        let store = pool_meta_heal_store_with_lock_domains(&source, true).await;
        let missing = remove_pool_meta_shard(&store, 1).await;
        let (item, error) = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            store.handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    pool: Some(1),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("cross-pool repair must not reenter the shared writer")
        .expect("pool metadata repair should return a result");
        assert!(error.is_none(), "cross-pool repair should complete: {error:?}");
        assert_eq!(item.object, POOL_META_NAME);
        assert!(
            missing.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_ok(),
            "the selected missing shard must be restored"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_keeps_target_lock_for_independent_distributed_backend() {
        let (_dirs, source, _peer) = test_two_pool_stores(None).await;
        let store = pool_meta_heal_store_with_lock_domains(&source, false).await;
        let target = store.pools[1].get_disks_by_key(POOL_META_NAME);
        let lock = target
            .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
            .await
            .expect("target lock");
        let guard = lock
            .get_write_lock(std::time::Duration::from_secs(2))
            .await
            .expect("hold target lock");
        let barrier = DecommissionCapacityLockOrderBarrier::install(store.id, store.id);
        let heal_store = Arc::clone(&store);
        let mut heal = tokio::spawn(async move {
            heal_store
                .handle_heal_object(
                    RUSTFS_META_BUCKET,
                    POOL_META_NAME,
                    "",
                    &HealOpts {
                        pool: Some(1),
                        dry_run: true,
                        ..Default::default()
                    },
                )
                .await
        });
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            barrier.wait_until_external_heal_target_lock_attempted(),
        )
        .await
        .expect("inspection must attempt the independent target lock");
        assert!(!heal.is_finished(), "inspection must wait while the target writer is held");
        drop(guard);
        let (item, error) = tokio::time::timeout(std::time::Duration::from_secs(3), &mut heal)
            .await
            .expect("inspection should progress after target lock release")
            .expect("heal task should not panic")
            .expect("pool metadata heal inspection should return a result");
        assert!(error.is_none(), "inspection should succeed: {error:?}");
        assert_eq!(item.object, POOL_META_NAME);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_cas_repairs_only_the_requested_pool() {
        let (_temp_dirs, store, _other_store) = test_two_pool_stores(None).await;
        let selected_missing = remove_pool_meta_shard(&store, 0).await;
        let unselected_missing = remove_pool_meta_shard(&store, 1).await;
        let (result, error) = store
            .handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    pool: Some(0),
                    ..Default::default()
                },
            )
            .await
            .expect("targeted pool metadata heal");
        assert!(error.is_none(), "the selected pool metadata replica should heal: {error:?}");
        assert_eq!(result.object, POOL_META_NAME);
        assert!(
            selected_missing
                .read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false)
                .await
                .is_ok()
        );
        assert!(
            unselected_missing
                .read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false)
                .await
                .is_err(),
            "targeted metadata heal must not rewrite an unselected pool"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_retains_save_gate_before_writer_through_native_cas() {
        let (_directories, store, _other_store) = test_two_pool_stores(None).await;
        let missing = remove_pool_meta_shard(&store, 0).await;
        let (guard, admissions, mut state) = store.acquire_pool_meta_object_heal_fence(&[0]).await.expect("heal authority");
        assert!(admissions.into_iter().all(|admission| admission.is_ok()));
        assert!(store.pool_meta_save_gate.try_write().is_err(), "heal must retain the earlier save gate");
        let writer_store = Arc::clone(&store);
        let writer = tokio::spawn(async move { writer_store.save_current_pool_meta_for_test(&[0]).await });
        tokio::task::yield_now().await;
        assert!(!writer.is_finished(), "ordinary writer must queue before taking its namespace writer");
        tokio::time::timeout(
            std::time::Duration::from_secs(10),
            store.heal_pool_meta_replica_under_fence(0, Arc::clone(&guard), &mut state),
        )
        .await
        .expect("heal cannot wait for a gate held by the queued writer")
        .expect("native heal");
        drop(guard);
        drop(state);
        tokio::time::timeout(std::time::Duration::from_secs(10), writer)
            .await
            .expect("queued writer must progress after heal")
            .expect("writer task")
            .expect("writer result");
        assert!(missing.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_ok());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_preserves_typed_lock_timeout() {
        let (_temp_dirs, store, _other_store) = test_two_pool_stores(None).await;
        let lock = store.pools[0]
            .new_ns_lock(RUSTFS_META_BUCKET, POOL_META_NAME)
            .await
            .expect("pool metadata lock should be created");
        let guard = lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("pool metadata lock should be acquired");

        let (_, err) = temp_env::async_with_vars(
            [(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))],
            store.handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    pool: Some(0),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("pool metadata lock timeout should be mapped into the heal result");

        assert!(
            matches!(err, Some(Error::Lock(rustfs_lock::LockError::Timeout { .. }))),
            "pool metadata heal must preserve the recoverable lock timeout: {err:?}"
        );
        drop(guard);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_neighbor_keeps_ordinary_object_locking() {
        let (_temp_dirs, store, _other_store) = test_two_pool_stores(None).await;
        let object = "pool.bin.backup";
        save_config(store.pools[0].clone(), object, b"neighbor metadata".to_vec())
            .await
            .expect("neighbor metadata fixture should be written");

        let target_set = store.pools[0].get_disks_by_key(object);
        let lock = target_set
            .new_ns_lock(RUSTFS_META_BUCKET, object)
            .await
            .expect("neighbor metadata lock should be created");
        let guard = lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .expect("neighbor metadata lock should be acquired");
        let barrier = DecommissionCapacityLockOrderBarrier::install(store.id, store.id);
        let heal_store = Arc::clone(&store);
        let mut heal = tokio::spawn(async move {
            heal_store
                .handle_heal_object(
                    RUSTFS_META_BUCKET,
                    object,
                    "",
                    &HealOpts {
                        pool: Some(0),
                        ..Default::default()
                    },
                )
                .await
        });

        barrier.wait_until_external_heal_target_lock_attempted().await;
        tokio::task::yield_now().await;
        assert!(!heal.is_finished(), "neighbor metadata heal must retain ordinary object locking");
        drop(guard);

        let (result, err) = tokio::time::timeout(std::time::Duration::from_secs(30), &mut heal)
            .await
            .expect("neighbor metadata heal should finish after the object lock is released")
            .expect("neighbor metadata heal task should not panic")
            .expect("neighbor metadata heal should complete");
        assert!(err.is_none(), "neighbor metadata heal should succeed: {err:?}");
        assert_eq!(result.object, object);
        drop(barrier);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn targeted_heal_is_blocked_by_exact_fit_decommission_reservation() {
        use rustfs_common::mrf_channel::{
            MrfDurableRepairAnchor, MrfIngressResult, MrfIntent, MrfKind, MrfScope, release_mrf_intent,
            try_rearm_mrf_replay_intent,
        };

        let (_temp_dirs, store, _other_store) = test_two_pool_stores(None).await;
        let bucket = format!("heal-capacity-{}", Uuid::new_v4().simple());
        let object = "targeted-heal.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("heal capacity bucket should be created");

        let incarnation = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("MRF probe bucket incarnation should be readable");
        let mut intent = MrfIntent {
            bucket: Arc::from(bucket.as_str()),
            object: Arc::from("absent-mrf-target.bin"),
            version_id: None,
            kind: MrfKind::PartialWrite,
            scope: Some(MrfScope {
                pool_index: 1,
                set_index: 0,
            }),
            lease: None,
            enqueued_at_ms: 0,
            attempts: 0,
            delete_marker_purge: None,
        };
        assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
        let anchor = MrfDurableRepairAnchor::from_intent(&intent, incarnation).expect("MRF probe anchor should be valid");
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(2), store.probe_mrf_unversioned_absence(&anchor))
                .await
                .expect("unreserved MRF probe should finish")
                .expect("unreserved MRF probe should be admitted"),
            "an absent target should be proven before the reservation"
        );

        let target_set = store.pools[1].get_disks(0);
        let mut reader = PutObjReader::from_vec(b"targeted heal body".to_vec());
        target_set
            .put_object(&bucket, object, &mut reader, &ObjectOptions::default())
            .await
            .expect("targeted heal fixture should be written");
        let missing_disk = target_set.disks.read().await[0]
            .clone()
            .expect("targeted heal fixture disk should be online");
        missing_disk
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("targeted heal fixture shard should be removed");
        assert!(
            missing_disk.read_xl(&bucket, object, false).await.is_err(),
            "targeted heal fixture must start with one missing metadata copy"
        );

        let layout = DecommissionErasureLayout { data: 1, parity: 0 };
        set_decommission_capacity_info_overrides_for_test(
            store.id,
            vec![vec![
                DecommissionPoolCapacityInfo::for_test(0, layout, 0, 30, 30),
                DecommissionPoolCapacityInfo::for_test(1, layout, 60, 60, 0),
            ]],
        );
        store
            .save_current_pool_meta_for_decommission_start(&[0], Vec::new())
            .await
            .expect("the exact-fit decommission reservation should activate");
        {
            let pool_meta = store.pool_meta.read().await;
            let reservation = pool_meta.pools[0]
                .decommission
                .as_ref()
                .and_then(|info| info.capacity_reservation.as_ref())
                .expect("the active decommission reservation should be durable");
            assert_eq!(reservation.targets.len(), 1);
            assert_eq!(reservation.targets[0].pool_index, 1);
            assert_eq!(reservation.targets[0].reserved_physical_bytes, 60);
        }

        let probe = tokio::time::timeout(std::time::Duration::from_secs(2), store.probe_mrf_unversioned_absence(&anchor))
            .await
            .expect("reserved-target MRF admission should finish");
        release_mrf_intent(&intent);
        assert!(
            matches!(probe, Err(Error::SlowDown)),
            "reserved-target MRF probe must remain capacity-blocked: {probe:?}"
        );

        let (_, err) = store
            .handle_heal_object(
                &bucket,
                object,
                "",
                &HealOpts {
                    pool: Some(1),
                    set: Some(0),
                    ..Default::default()
                },
            )
            .await
            .expect("targeted heal should return a mapped capacity result");
        assert!(matches!(err, Some(Error::SlowDown)), "targeted heal must be capacity-blocked: {err:?}");
        assert!(
            missing_disk.read_xl(&bucket, object, false).await.is_err(),
            "capacity-blocked targeted heal must not rewrite the missing shard"
        );

        let (_, err) = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            store.handle_heal_object(
                RUSTFS_META_BUCKET,
                POOL_META_NAME,
                "",
                &HealOpts {
                    pool: Some(1),
                    ..Default::default()
                },
            ),
        )
        .await
        .expect("pool metadata admission should not recurse on its namespace lock")
        .expect("pool metadata capacity rejection should be mapped");
        assert!(
            matches!(err, Some(Error::SlowDown)),
            "pool metadata heal must preserve target reservation admission: {err:?}"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pool_meta_heal_keeps_per_target_capacity_admission() {
        let (_temp_dirs, store, _other_store) = test_three_pool_stores_with_isolated_node_contexts(None).await;
        let layout = DecommissionErasureLayout { data: 1, parity: 0 };
        set_decommission_capacity_info_overrides_for_test(
            store.id,
            vec![vec![
                DecommissionPoolCapacityInfo::for_test(0, layout, 0, 30, 30),
                DecommissionPoolCapacityInfo::for_test(1, layout, 60, 60, 0),
                DecommissionPoolCapacityInfo::for_test(2, layout, 60, 60, 0),
            ]],
        );
        store
            .save_current_pool_meta_for_decommission_start(&[0], Vec::new())
            .await
            .expect("pool metadata reservation should activate");
        {
            let pool_meta = store.pool_meta.read().await;
            let reservation = pool_meta.pools[0]
                .decommission
                .as_ref()
                .and_then(|info| info.capacity_reservation.as_ref())
                .expect("pool metadata reservation should be durable");
            assert_eq!(reservation.targets.len(), 1);
            assert_eq!(reservation.targets[0].pool_index, 1);
        }

        let missing_disk = remove_pool_meta_shard(&store, 2).await;

        let (result, err) = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            store.handle_heal_object(RUSTFS_META_BUCKET, POOL_META_NAME, "", &HealOpts::default()),
        )
        .await
        .expect("unscoped pool metadata heal should complete")
        .expect("unscoped pool metadata heal should return a mapped result");

        assert!(err.is_none(), "an admitted target should let unscoped metadata heal succeed: {err:?}");
        assert_eq!(result.object, POOL_META_NAME);
        assert!(
            missing_disk.read_xl(RUSTFS_META_BUCKET, POOL_META_NAME, false).await.is_ok(),
            "unscoped metadata heal should repair the admitted target while another target is reserved"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn targeted_heal_keeps_target_lock_for_different_lock_domain() {
        let (_temp_dirs, store, other_store) = test_three_pool_stores_with_isolated_node_contexts(None).await;
        let bucket = format!("heal-lock-domain-{}", Uuid::new_v4().simple());
        let object = "different-domain-heal.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("heal lock-domain bucket should be created");

        let target_set = other_store.pools[1].get_disks(0);
        let mut reader = PutObjReader::from_vec(b"different lock domain body".to_vec());
        target_set
            .put_object(&bucket, object, &mut reader, &ObjectOptions::default())
            .await
            .expect("heal lock-domain fixture should be written");
        let missing_disk = target_set.disks.read().await[0]
            .clone()
            .expect("heal lock-domain fixture disk should be online");
        missing_disk
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("heal lock-domain fixture shard should be removed");
        assert!(
            missing_disk.read_xl(&bucket, object, false).await.is_err(),
            "heal lock-domain fixture must start with one missing metadata copy"
        );

        let layout = DecommissionErasureLayout { data: 1, parity: 0 };
        set_decommission_capacity_info_overrides_for_test(
            store.id,
            vec![vec![
                DecommissionPoolCapacityInfo::for_test(0, layout, 0, 30, 30),
                DecommissionPoolCapacityInfo::for_test(1, layout, 0, 100, 100),
                DecommissionPoolCapacityInfo::for_test(2, layout, 60, 60, 0),
            ]],
        );
        store
            .save_current_pool_meta_for_decommission_start(&[0], Vec::new())
            .await
            .expect("heal lock-domain reservation should activate");
        {
            let pool_meta = store.pool_meta.read().await;
            let reservation = pool_meta.pools[0]
                .decommission
                .as_ref()
                .and_then(|info| info.capacity_reservation.as_ref())
                .expect("heal lock-domain reservation should be durable");
            assert_eq!(reservation.targets.len(), 1);
            assert_eq!(reservation.targets[0].pool_index, 2);
        }
        let pool_meta = store.pool_meta.read().await.clone();
        *other_store.pool_meta.write().await = pool_meta;

        let fixed_set = other_store.pools[0].disk_set[0].clone();
        assert!(
            !fixed_set.shares_namespace_lock_domain(&target_set).await,
            "heal fixture must use different fixed and target lock domains"
        );
        let barrier = DecommissionCapacityLockOrderBarrier::install(store.id, other_store.id);
        let heal_store = Arc::clone(&other_store);
        let heal_bucket = bucket.clone();
        let heal_object = object.to_string();
        let mut heal = tokio::spawn(async move {
            heal_store
                .handle_heal_object(
                    &heal_bucket,
                    &heal_object,
                    "",
                    &HealOpts {
                        pool: Some(1),
                        set: Some(0),
                        ..Default::default()
                    },
                )
                .await
        });

        barrier.wait_until_external_capacity_released().await;
        barrier.wait_until_external_heal_target_lock_attempted().await;

        let (_, err) = tokio::time::timeout(std::time::Duration::from_secs(30), &mut heal)
            .await
            .expect("targeted heal should finish after target lock release")
            .expect("targeted heal task should not panic")
            .expect("targeted heal should complete");
        assert!(err.is_none(), "targeted heal should repair after target lock release: {err:?}");
        assert!(
            missing_disk.read_xl(&bucket, object, false).await.is_ok(),
            "targeted heal should rewrite the missing shard after the target lock is released"
        );
        drop(barrier);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn targeted_heal_reuses_shared_target_lock_without_reentrant_lock() {
        let (_temp_dirs, store, _other_store) = test_three_pool_stores_with_isolated_node_contexts(None).await;
        let bucket = format!("heal-shared-lock-domain-{}", Uuid::new_v4().simple());
        let object = "shared-domain-heal.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("shared heal lock-domain bucket should be created");

        let target_set = store.pools[0].get_disks(0);
        let mut reader = PutObjReader::from_vec(b"shared lock domain body".to_vec());
        target_set
            .put_object(&bucket, object, &mut reader, &ObjectOptions::default())
            .await
            .expect("shared heal lock-domain fixture should be written");
        let missing_disk = target_set.disks.read().await[0]
            .clone()
            .expect("shared heal lock-domain fixture disk should be online");
        missing_disk
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("shared heal lock-domain fixture shard should be removed");
        assert!(
            missing_disk.read_xl(&bucket, object, false).await.is_err(),
            "shared heal lock-domain fixture must start with one missing metadata copy"
        );

        let layout = DecommissionErasureLayout { data: 1, parity: 0 };
        set_decommission_capacity_info_overrides_for_test(
            store.id,
            vec![vec![
                DecommissionPoolCapacityInfo::for_test(0, layout, 0, 100, 100),
                DecommissionPoolCapacityInfo::for_test(1, layout, 60, 60, 0),
                DecommissionPoolCapacityInfo::for_test(2, layout, 0, 30, 30),
            ]],
        );
        store
            .save_current_pool_meta_for_decommission_start(&[2], Vec::new())
            .await
            .expect("shared heal lock-domain reservation should activate");
        {
            let pool_meta = store.pool_meta.read().await;
            let reservation = pool_meta.pools[2]
                .decommission
                .as_ref()
                .and_then(|info| info.capacity_reservation.as_ref())
                .expect("shared heal lock-domain reservation should be durable");
            assert_eq!(reservation.targets.len(), 1);
            assert_eq!(reservation.targets[0].pool_index, 1);
            assert_eq!(reservation.targets[0].reserved_physical_bytes, 60);
        }

        let fixed_set = store.pools[0].disk_set[0].clone();
        assert!(
            fixed_set.shares_namespace_lock_domain(&target_set).await,
            "shared heal fixture must use one fixed and target lock domain"
        );

        let barrier = DecommissionCapacityLockOrderBarrier::install(store.id, store.id);
        let heal_store = Arc::clone(&store);
        let heal_bucket = bucket.clone();
        let heal_object = object.to_string();
        let mut heal = tokio::spawn(async move {
            heal_store
                .handle_heal_object(
                    &heal_bucket,
                    &heal_object,
                    "",
                    &HealOpts {
                        pool: Some(0),
                        set: Some(0),
                        ..Default::default()
                    },
                )
                .await
        });

        barrier.wait_until_external_capacity_released().await;
        barrier.wait_until_external_heal_operation_started().await;
        let (_, err) = tokio::time::timeout(std::time::Duration::from_secs(5), &mut heal)
            .await
            .expect("shared-domain heal must not reenter the fixed namespace lock")
            .expect("shared-domain heal task should not panic")
            .expect("shared-domain heal should complete");
        assert!(err.is_none(), "shared-domain heal should repair after admission: {err:?}");
        assert!(
            missing_disk.read_xl(&bucket, object, false).await.is_ok(),
            "shared-domain heal should rewrite the missing shard"
        );
        drop(barrier);
    }

    #[tokio::test]
    async fn scoped_heal_object_defers_when_requested_pool_is_suspended() {
        let mut store = minimal_heal_store().await;
        store.pool_meta = RwLock::new(PoolMeta {
            pools: vec![
                PoolStatus {
                    id: 0,
                    cmd_line: "pool-0".to_string(),
                    last_update: OffsetDateTime::UNIX_EPOCH,
                    decommission: None,
                },
                PoolStatus {
                    id: 1,
                    cmd_line: "pool-1".to_string(),
                    last_update: OffsetDateTime::UNIX_EPOCH,
                    decommission: Some(PoolDecommissionInfo {
                        start_time: Some(OffsetDateTime::UNIX_EPOCH),
                        ..Default::default()
                    }),
                },
            ],
            ..Default::default()
        });

        let (_, err) = store
            .handle_heal_object(
                "bucket",
                "object",
                "",
                &HealOpts {
                    pool: Some(1),
                    set: Some(0),
                    ..Default::default()
                },
            )
            .await
            .expect("suspended pool should return a deferred heal result");

        assert!(matches!(err, Some(StorageError::SlowDown)));

        let (_, err) = store
            .handle_heal_object(
                "bucket",
                "object",
                "",
                &HealOpts {
                    set: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect("unscoped heal should return the active pool result");

        assert!(matches!(err, Some(StorageError::InvalidArgument(_, ref field, _)) if field == "set"));

        let err = store
            .handle_heal_object(
                "bucket",
                "object",
                "",
                &HealOpts {
                    pool: Some(1),
                    set: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect_err("invalid set scope should fail before suspended pool deferral");

        assert!(matches!(err, StorageError::InvalidArgument(_, ref field, _) if field == "set"));

        {
            let mut pool_meta = store.pool_meta.write().await;
            let decommission = pool_meta.pools[1]
                .decommission
                .as_mut()
                .expect("test pool should have decommission state");
            decommission.complete = true;
        }
        let (_, err) = store
            .handle_heal_object(
                "bucket",
                "object",
                "",
                &HealOpts {
                    pool: Some(1),
                    set: Some(0),
                    ..Default::default()
                },
            )
            .await
            .expect("completed pool should return a terminal heal result");

        assert!(matches!(
            err,
            Some(StorageError::InvalidArgument(_, ref field, ref reason))
                if field == "pool" && reason.contains("completed decommission")
        ));

        for canceled in [false, true] {
            {
                let mut pool_meta = store.pool_meta.write().await;
                let decommission = pool_meta.pools[1]
                    .decommission
                    .as_mut()
                    .expect("test pool should have decommission state");
                decommission.complete = false;
                decommission.failed = !canceled;
                decommission.canceled = canceled;
            }
            let (_, err) = store
                .handle_heal_object(
                    "bucket",
                    "object",
                    "",
                    &HealOpts {
                        pool: Some(1),
                        set: Some(0),
                        ..Default::default()
                    },
                )
                .await
                .expect("clearable terminal pool should return a deferred heal result");

            assert!(matches!(err, Some(StorageError::SlowDown)));
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn scoped_heal_object_dry_run_inspects_pool_suspended_by_decommission() {
        let (_dirs, store, _peer) = test_two_pool_stores(None).await;
        let bucket = "dry-run-decommission-diagnosis";
        let object = "probe";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create the bucket the dry run must inspect");
        store.pools[1]
            .get_disks(0)
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(vec![7; 512 * 1024]),
                &ObjectOptions::default(),
            )
            .await
            .expect("write the object the dry run must find");
        store.pool_meta.write().await.pools[1].decommission = Some(PoolDecommissionInfo {
            start_time: Some(OffsetDateTime::UNIX_EPOCH),
            ..Default::default()
        });

        let (item, error) = store
            .handle_heal_object(
                bucket,
                object,
                "",
                &HealOpts {
                    pool: Some(1),
                    set: Some(0),
                    dry_run: true,
                    ..Default::default()
                },
            )
            .await
            .expect("a dry run must not be deferred by a decommissioning pool");

        assert!(
            error.is_none(),
            "dry-run diagnosis should read the decommissioning pool instead of returning SlowDown: {error:?}"
        );
        assert_eq!(item.object, object);

        let (_, error) = store
            .handle_heal_object(
                bucket,
                object,
                "",
                &HealOpts {
                    pool: Some(1),
                    set: Some(0),
                    ..Default::default()
                },
            )
            .await
            .expect("a mutating heal must still return the deferred result");

        assert!(
            matches!(error, Some(StorageError::SlowDown)),
            "mutating heal must keep deferring while the pool is decommissioning: {error:?}"
        );
    }

    #[tokio::test]
    async fn scoped_heal_bucket_blocks_before_dispatch_when_pool_is_suspended() {
        let mut store = minimal_heal_store().await;
        store.pool_meta = RwLock::new(PoolMeta {
            pools: vec![
                PoolStatus {
                    id: 0,
                    cmd_line: "pool-0".to_string(),
                    last_update: OffsetDateTime::UNIX_EPOCH,
                    decommission: None,
                },
                PoolStatus {
                    id: 1,
                    cmd_line: "pool-1".to_string(),
                    last_update: OffsetDateTime::UNIX_EPOCH,
                    decommission: Some(PoolDecommissionInfo {
                        start_time: Some(OffsetDateTime::UNIX_EPOCH),
                        ..Default::default()
                    }),
                },
            ],
            ..Default::default()
        });

        let err = store
            .handle_heal_bucket(
                "bucket",
                &HealOpts {
                    pool: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect_err("suspended pool must be blocked before bucket-heal fan-out");
        assert_eq!(err, Error::SlowDown);

        store.pool_meta.write().await.pools[1]
            .decommission
            .as_mut()
            .expect("decommission state should exist")
            .complete = true;
        let err = store
            .handle_heal_bucket(
                "bucket",
                &HealOpts {
                    pool: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect_err("completed pool must remain fenced from bucket heal");
        assert!(
            matches!(err, StorageError::InvalidArgument(_, ref field, ref reason)
                if field == "pool" && reason.contains("completed decommission")),
            "unexpected completed-pool error: {err:?}"
        );
    }

    #[tokio::test]
    async fn bucket_heal_blocks_before_dispatch_after_unreadable_pool_meta_replica() {
        let store = minimal_heal_store().await;
        store
            .pool_meta_save_gate
            .write()
            .await
            .observe_replicas(PoolMetaReplicaState {
                needs_repair: true,
                repair_write_safe: false,
            });

        let err = store
            .handle_heal_bucket("bucket", &HealOpts::default())
            .await
            .expect_err("bucket heal must stay blocked until restart after an unreadable replica");

        assert!(
            err.to_string()
                .contains("restart after all replicas are readable and consistent")
        );
    }

    #[tokio::test]
    async fn bucket_heal_releases_save_gate_before_peer_dispatch_and_holds_movement_snapshot() {
        let mut store = minimal_heal_store().await;
        let started = Arc::new(tokio::sync::Notify::new());
        let release = Arc::new(tokio::sync::Notify::new());
        let peer: Box<dyn PeerS3Client> = Box::new(BlockingHealPeer {
            started: started.clone(),
            release: release.clone(),
        });
        store.peer_sys.clients = vec![Arc::new(peer)];
        let store = Arc::new(store);
        let movement_gate = store.ctx.data_movement_operation_gate();
        let mut heal = tokio::spawn({
            let store = store.clone();
            async move { store.handle_heal_bucket("bucket", &HealOpts::default()).await }
        });

        tokio::time::timeout(std::time::Duration::from_secs(1), started.notified())
            .await
            .expect("peer dispatch should start");
        assert!(
            store.pool_meta_save_gate.try_write().is_ok(),
            "coordinator must release its local save gate before waiting for peers"
        );
        assert!(
            movement_gate.try_write().is_err(),
            "bucket heal must hold the movement snapshot through peer dispatch"
        );

        release.notify_one();
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut heal)
            .await
            .expect("bucket heal should finish after peer release")
            .expect("bucket heal task should not panic")
            .expect("bucket heal should succeed");
    }

    #[tokio::test]
    async fn bucket_heal_local_fanout_does_not_reenter_movement_read_behind_queued_writer() {
        let mut store = minimal_heal_store().await;
        let movement_gate = store.ctx.data_movement_operation_gate();
        let writer_queued = Arc::new(tokio::sync::Notify::new());
        let writer_acquired = Arc::new(tokio::sync::Notify::new());
        let peer: Box<dyn PeerS3Client> = Box::new(WriterQueuedLocalHealPeer {
            movement_gate: movement_gate.clone(),
            writer_queued: writer_queued.clone(),
            writer_acquired: writer_acquired.clone(),
        });
        store.peer_sys.clients = vec![Arc::new(peer)];
        let store = Arc::new(store);
        let mut heal = tokio::spawn({
            let store = store.clone();
            async move { store.handle_heal_bucket("bucket", &HealOpts::default()).await }
        });

        tokio::time::timeout(std::time::Duration::from_secs(1), writer_queued.notified())
            .await
            .expect("movement writer should queue during local peer lookup");
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut heal)
            .await
            .expect("local fan-out must not reenter movement read behind the queued writer")
            .expect("bucket heal task should not panic")
            .expect("bucket heal should succeed");
        tokio::time::timeout(std::time::Duration::from_secs(1), writer_acquired.notified())
            .await
            .expect("queued movement writer should proceed after bucket heal releases its read guard");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unscoped_heal_object_suspended_owner_semantics() {
        let (_temp_dir, store, shutdown) = multi_pool_heal_store().await;
        let bucket = format!("heal-owner-{}", Uuid::new_v4().simple());
        let active_object = "active-owner";
        let suspended_only_object = "suspended-only";
        let duplicate_object = "duplicate-owner";
        let marker_object = "marker-owner";
        let quorum_object = "quorum-owner";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket should be created in all pools");

        let mut active_reader = PutObjReader::from_vec(b"active owner".to_vec());
        store.pools[0]
            .put_object(
                &bucket,
                active_object,
                &mut active_reader,
                &ObjectOptions {
                    // Drain the rename tail before removing a physical shard.
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("active owner object should be written");
        let active_disks = store.pools[0].disk_set[0].disks.read().await.clone();
        let missing_active_disk = active_disks[0].clone().expect("active disk should be online");
        missing_active_disk
            .delete(
                &bucket,
                active_object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("active owner shard should be removed for repair");
        assert!(
            missing_active_disk.read_xl(&bucket, active_object, false).await.is_err(),
            "the active owner fixture must start with one missing metadata copy"
        );

        let mut suspended_reader = PutObjReader::from_vec(b"suspended owner".to_vec());
        store.pools[1]
            .put_object(&bucket, suspended_only_object, &mut suspended_reader, &ObjectOptions::default())
            .await
            .expect("suspended owner object should be written");
        for (pool_index, mod_time) in [1_i64, 2_i64].into_iter().enumerate() {
            let mut duplicate_reader = PutObjReader::from_vec(format!("duplicate-pool-{pool_index}").into_bytes());
            store.pools[pool_index]
                .put_object(
                    &bucket,
                    duplicate_object,
                    &mut duplicate_reader,
                    &ObjectOptions {
                        mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(mod_time)),
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("duplicate owner object should be written");
        }
        let duplicate_missing_disk = store.pools[0].disk_set[0].disks.read().await[0]
            .clone()
            .expect("duplicate active owner disk should be online");
        duplicate_missing_disk
            .delete(
                &bucket,
                duplicate_object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("duplicate active owner shard should be removed for repair");
        let history_version = Uuid::new_v4();
        let mut history_reader = PutObjReader::from_vec(b"marker history".to_vec());
        store.pools[0]
            .put_object(
                &bucket,
                marker_object,
                &mut history_reader,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(history_version.to_string()),
                    mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
                    ..Default::default()
                },
            )
            .await
            .expect("versioned marker history should be written");
        store.pools[0]
            .delete_object(
                &bucket,
                marker_object,
                ObjectOptions {
                    versioned: true,
                    mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(2)),
                    ..Default::default()
                },
            )
            .await
            .expect("delete marker should be written");
        let mut quorum_reader = PutObjReader::from_vec(b"quorum boundary".to_vec());
        store.pools[0]
            .put_object(&bucket, quorum_object, &mut quorum_reader, &ObjectOptions::default())
            .await
            .expect("quorum boundary object should be written");
        {
            let mut pool_meta = store.pool_meta.write().await;
            let mut next = PoolMeta::new(&store.pools, &pool_meta).expect("pool metadata should be rebuilt");
            next.pools[1].decommission = Some(PoolDecommissionInfo {
                start_time: Some(OffsetDateTime::UNIX_EPOCH),
                ..Default::default()
            });
            *pool_meta = next;
        }

        let (_, duplicate_owner) = store
            .get_latest_object_info_with_idx(&bucket, duplicate_object, &ObjectOptions::default())
            .await
            .expect("duplicate owner should resolve");
        assert_eq!(duplicate_owner, 1, "latest duplicate must win when all pools are eligible");
        let (_, active_duplicate_owner) = store
            .get_latest_object_info_with_idx(
                &bucket,
                duplicate_object,
                &ObjectOptions {
                    skip_decommissioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("active duplicate owner should resolve");
        assert_eq!(
            active_duplicate_owner, 0,
            "suspended duplicate must be excluded from active owner selection"
        );
        let (duplicate_result, duplicate_err) = store
            .handle_heal_object(&bucket, duplicate_object, "", &HealOpts::default())
            .await
            .expect("duplicate owner heal should complete through the production path");
        assert_eq!(duplicate_result.object, duplicate_object);
        assert!(duplicate_err.is_none(), "active duplicate should be repaired: {duplicate_err:?}");
        assert!(
            duplicate_missing_disk.read_xl(&bucket, duplicate_object, false).await.is_ok(),
            "production heal must repair the active duplicate owner rather than the suspended owner"
        );
        let (marker_info, marker_owner) = store
            .get_latest_object_info_with_idx(
                &bucket,
                marker_object,
                &ObjectOptions {
                    skip_decommissioned: true,
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("latest delete marker should resolve");
        assert_eq!(marker_owner, 0);
        assert!(marker_info.delete_marker, "latest version must preserve delete-marker semantics");

        let (active_result, active_err) = store
            .handle_heal_object(&bucket, active_object, "", &HealOpts::default())
            .await
            .expect("unscoped active-owner heal should complete");
        assert_eq!(active_result.object, active_object);
        assert!(active_err.is_none(), "active owner must be selected even with a suspended pool");
        assert!(
            missing_active_disk.read_xl(&bucket, active_object, false).await.is_ok(),
            "active owner heal must write the missing disk metadata: result={active_result:?}, err={active_err:?}"
        );
        assert!(
            store.pools[1]
                .get_object_info(&bucket, active_object, &ObjectOptions::default())
                .await
                .is_err(),
            "the suspended pool must not be written for an active-owner object"
        );

        let (suspended_result, suspended_err) = store
            .handle_heal_object(&bucket, suspended_only_object, "", &HealOpts::default())
            .await
            .expect("unscoped suspended-only heal should return a terminal result");
        assert!(suspended_result.object.is_empty());
        assert!(matches!(suspended_err, Some(Error::FileNotFound)));
        assert!(
            store.pools[1]
                .get_object_info(&bucket, suspended_only_object, &ObjectOptions::default())
                .await
                .is_ok(),
            "suspended-only data must remain untouched when unscoped heal reports absent"
        );

        let (_, explicit_err) = store
            .handle_heal_object(
                &bucket,
                suspended_only_object,
                "",
                &HealOpts {
                    pool: Some(1),
                    ..Default::default()
                },
            )
            .await
            .expect("explicit suspended-owner heal should return a mapped error");
        assert!(matches!(explicit_err, Some(Error::SlowDown)));

        let original_quorum_disks = store.pools[0].disk_set[0].disks.read().await.clone();
        let surviving_quorum_disk = original_quorum_disks[3].clone();
        *store.pools[0].disk_set[0].disks.write().await = vec![None, None, None, surviving_quorum_disk];
        let (_, quorum_err) = store
            .handle_heal_object(&bucket, quorum_object, "", &HealOpts::default())
            .await
            .expect("quorum boundary heal should return a mapped result");
        *store.pools[0].disk_set[0].disks.write().await = original_quorum_disks;
        let quorum_err = quorum_err
            .as_ref()
            .expect("heal must fail closed when capacity admission cannot verify pool metadata");
        let quorum_failure = quorum_err
            .pool_metadata_failure()
            .expect("capacity admission failure should preserve typed pool metadata context");
        assert_eq!(
            quorum_failure.kind,
            crate::error::PoolMetadataFailure::ReadUnavailable,
            "read-only capacity admission failure must remain retryable"
        );
        assert_eq!(quorum_failure.operation, "target capacity admission failed");
        assert_eq!(quorum_failure.phase, "pool_read");
        assert!(
            store.pool_meta_writes_ready().await,
            "read-only capacity admission failure must not latch the pool metadata writer"
        );
        shutdown.cancel();
    }

    #[tokio::test]
    async fn handle_heal_format_continues_after_a_pool_error() {
        let canonical_format = FormatV3::new(1, 3);
        let mut foreign_format = canonical_format.clone();
        foreign_format.id = Uuid::new_v4();
        let mut temp_dirs = Vec::new();
        let mut endpoints = Vec::new();
        let mut disks = Vec::new();

        for disk_index in 0..3 {
            let temp_dir = tempfile::tempdir().expect("temporary disk root should be created");
            let mut endpoint = Endpoint::try_from(temp_dir.path().to_str().expect("temporary path should be UTF-8"))
                .expect("temporary endpoint should parse");
            endpoint.set_pool_index(0);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(disk_index);
            let disk = new_disk(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("temporary disk should open");
            let mut disk_format = foreign_format.clone();
            disk_format.erasure.this = foreign_format.erasure.sets[0][disk_index];
            save_format_file(&Some(disk.clone()), &Some(disk_format))
                .await
                .expect("foreign format should be written");
            temp_dirs.push(temp_dir);
            endpoints.push(endpoint);
            disks.push(Some(disk));
        }

        let pool_endpoints = PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 3,
            endpoints: Endpoints::from(endpoints),
            cmd_line: "foreign-format-majority-test".to_string(),
            platform: "test".to_string(),
        };
        let pool = Sets::new(disks, &pool_endpoints, &canonical_format, 0, 1)
            .await
            .expect("test pool should build around the cached canonical format");

        let mut recoverable_format = FormatV3::new(1, 3);
        recoverable_format.id = canonical_format.id;
        let mut recoverable_temp_dirs = Vec::new();
        let mut recoverable_endpoints = Vec::new();
        let mut recoverable_disks = Vec::new();
        for disk_index in 0..3 {
            let temp_dir = tempfile::tempdir().expect("temporary disk root should be created");
            let mut endpoint = Endpoint::try_from(temp_dir.path().to_str().expect("temporary path should be UTF-8"))
                .expect("temporary endpoint should parse");
            endpoint.set_pool_index(1);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(disk_index);
            let disk = new_disk(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("temporary disk should open");
            let mut disk_format = recoverable_format.clone();
            disk_format.erasure.this = recoverable_format.erasure.sets[0][disk_index];
            save_format_file(&Some(disk.clone()), &Some(disk_format))
                .await
                .expect("recoverable format should be written before pool metadata");
            recoverable_temp_dirs.push(temp_dir);
            recoverable_endpoints.push(endpoint);
            recoverable_disks.push(Some(disk));
        }
        let recoverable_pool_endpoints = PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 3,
            endpoints: Endpoints::from(recoverable_endpoints),
            cmd_line: "recoverable-format-test".to_string(),
            platform: "test".to_string(),
        };
        let recoverable_pool = Sets::new(recoverable_disks, &recoverable_pool_endpoints, &recoverable_format, 1, 1)
            .await
            .expect("recoverable test pool should build");

        let endpoint_pools = EndpointServerPools::from(vec![pool_endpoints.clone(), recoverable_pool_endpoints.clone()]);
        let store = ECStore {
            id: canonical_format.id,
            disk_map: HashMap::new(),
            pools: vec![pool, recoverable_pool],
            peer_sys: S3PeerSys::new(&endpoint_pools),
            pool_meta: RwLock::new(PoolMeta::default()),
            rebalance_meta: RwLock::new(None),
            decommission_cancelers: RwLock::new(Vec::new()),
            start_gate: Mutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::default(),
            ctx: crate::runtime::instance::bootstrap_ctx(),
            bucket_fence_registry: std::sync::Arc::default(),
            bucket_validation: Default::default(),
        };

        let err = store
            .handle_heal_format(false)
            .await
            .expect_err("missing pool metadata must fail closed before format writes");
        assert!(err.to_string().contains("no durable bootstrap identity or pool.bin replica"));
        store
            .ensure_pool_meta_side_effects_safe("missing format-heal metadata side effect")
            .await
            .expect_err("missing metadata must latch the format-heal write gate");

        let pool_meta = PoolMeta::new(&store.pools, &PoolMeta::default()).expect("initial pool metadata should be built");
        pool_meta
            .save_for_startup(store.pools.clone())
            .await
            .expect("pool metadata should be persisted before format heal");
        *store.pool_meta_save_gate.write().await = crate::core::pools::PoolMetaWriteState::default();

        let replacement_endpoint = store.pools[1].endpoints.endpoints.as_ref()[2].clone();
        tokio::fs::remove_file(
            recoverable_temp_dirs[2]
                .path()
                .join(crate::disk::RUSTFS_META_BUCKET)
                .join(FORMAT_CONFIG_FILE),
        )
        .await
        .expect("the target format must be removed only after durable pool metadata exists");
        let replacement_disk = new_disk(
            &replacement_endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("the unformatted replacement disk must reopen");
        assert!(matches!(
            load_format_erasure(&replacement_disk, true).await,
            Err(crate::disk::error::DiskError::UnformattedDisk)
        ));
        let replacement_set = &store.pools[1].disk_set[0];
        let replacement_slot = replacement_set
            .set_endpoints
            .iter()
            .position(|endpoint| endpoint == &replacement_endpoint)
            .expect("the replacement must remain in its original set");
        replacement_set.disks.write().await[replacement_slot] = Some(replacement_disk.clone());

        let (result, err) = store
            .handle_heal_format(false)
            .await
            .expect("format heal should return the typed pool error");
        assert!(
            matches!(err, Some(StorageError::CorruptedFormat)),
            "foreign format majority must not be downgraded to a successful heal: {err:?}"
        );
        assert_eq!(result.disk_count, 3, "the recoverable pool should still be inspected");
        let healed = load_format_erasure(&replacement_disk, true)
            .await
            .expect("the later pool should be healed despite the first pool error");
        assert_eq!(healed.erasure.this, recoverable_format.erasure.sets[0][2]);

        // A decommission persists its active attempt before it can complete.
        let mut completed_meta =
            PoolMeta::new(&store.pools, &PoolMeta::default()).expect("initial pool metadata should be built");
        let started = OffsetDateTime::now_utc();
        for status in &mut completed_meta.pools {
            status.last_update = started;
            status.decommission = Some(PoolDecommissionInfo {
                start_time: Some(started),
                ..Default::default()
            });
        }
        completed_meta
            .save(store.pools.clone())
            .await
            .expect("active pool metadata should be persisted");
        for status in &mut completed_meta.pools {
            status.last_update = started + time::Duration::seconds(1);
            if let Some(info) = status.decommission.as_mut() {
                info.complete = true;
                info.start_time = None;
            }
        }
        completed_meta
            .save(store.pools.clone())
            .await
            .expect("completed pool metadata should be persisted");
        let (_, err) = store
            .handle_heal_format(false)
            .await
            .expect("completed pools should be reported as a no-op");
        assert!(matches!(err, Some(StorageError::NoHealRequired)));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn delete_local_version_and_path_at_incarnation_preserve_disk_error_variants() {
        use crate::disk::{
            DeleteOptions, DiskAPI, OVERWRITE_ABORT_RECEIPT, OverwriteRollbackProof, STORAGE_FORMAT_FILE,
            STORAGE_FORMAT_FILE_BACKUP,
        };

        let (temp_dir, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("peer-disk-err-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .expect("bucket incarnation");
        let object = "cas-mismatch.bin";
        store
            .put_object(
                &bucket,
                object,
                &mut PutObjReader::from_vec(b"version-1-payload".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("put V1");

        let disk_path = temp_dir.path().join("pool0-disk0");
        let obj_dir = disk_path.join(&bucket).join(object);
        let v1_bytes = tokio::fs::read(obj_dir.join(STORAGE_FORMAT_FILE))
            .await
            .expect("read V1 xl.meta");

        tokio::time::sleep(std::time::Duration::from_millis(15)).await;
        store
            .put_object(
                &bucket,
                object,
                &mut PutObjReader::from_vec(b"version-2-payload".to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("put V2");

        let v2_bytes = tokio::fs::read(obj_dir.join(STORAGE_FORMAT_FILE))
            .await
            .expect("read V2 xl.meta");
        let rollback_dir = Uuid::new_v4();
        let backup_dir = obj_dir.join(rollback_dir.to_string());
        tokio::fs::create_dir_all(&backup_dir).await.expect("create backup dir");
        tokio::fs::write(backup_dir.join(STORAGE_FORMAT_FILE_BACKUP), &v1_bytes)
            .await
            .expect("write xl.meta.bkp");
        let real_proof = OverwriteRollbackProof::from_metadata(&v2_bytes, &v1_bytes);
        tokio::fs::write(backup_dir.join(OVERWRITE_ABORT_RECEIPT), real_proof.receipt())
            .await
            .expect("write abort receipt");

        let disk_ref = store.pools[0].endpoints.endpoints.as_ref()[0].to_string();
        let disk = store.pools[0].disk_set[0].disks.read().await[0]
            .clone()
            .expect("local disk 0");
        let fi = disk
            .read_version("", &bucket, object, "", &crate::disk::ReadOptions::default())
            .await
            .expect("read V2 FileInfo");

        // Mismatched expected_overwrite proof must preserve DiskError::DiskOngoingReq (not DiskError::Other).
        let wrong_proof = OverwriteRollbackProof::from_metadata(b"wrong-live", b"wrong-backup");
        let mismatch_err = store
            .delete_local_version_at_incarnation(
                &disk_ref,
                (&bucket, object),
                fi.clone(),
                false,
                DeleteOptions {
                    undo_write: true,
                    old_data_dir: Some(rollback_dir),
                    expected_overwrite: Some(wrong_proof.clone()),
                    ..Default::default()
                },
                incarnation,
            )
            .await
            .expect_err("mismatched expected_overwrite must fail");
        assert_eq!(
            mismatch_err,
            DiskError::DiskOngoingReq,
            "expected DiskError::DiskOngoingReq without variant erasure, got {mismatch_err:?}"
        );

        // Missing object on undo_write must preserve DiskError::FileNotFound.
        let missing_version_err = store
            .delete_local_version_at_incarnation(
                &disk_ref,
                (&bucket, "does-not-exist.bin"),
                fi,
                false,
                DeleteOptions {
                    undo_write: true,
                    old_data_dir: Some(rollback_dir),
                    expected_overwrite: Some(wrong_proof),
                    ..Default::default()
                },
                incarnation,
            )
            .await
            .expect_err("missing object must fail");
        assert_eq!(
            missing_version_err,
            DiskError::FileNotFound,
            "expected DiskError::FileNotFound without variant erasure, got {missing_version_err:?}"
        );

        // Unknown local disk ref on delete_local_path_at_incarnation must preserve DiskError::DiskNotFound.
        let missing_disk_err = store
            .delete_local_path_at_incarnation(
                "http://127.0.0.1:9999/nonexistent-disk",
                (&bucket, "missing/subpath"),
                DeleteOptions::default(),
                incarnation,
            )
            .await
            .expect_err("unknown local disk must fail");
        assert_eq!(
            missing_disk_err,
            DiskError::DiskNotFound,
            "expected DiskError::DiskNotFound from delete_local_path_at_incarnation, got {missing_disk_err:?}"
        );

        shutdown.cancel();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn degraded_set_object_heal_proceeds_when_quorum_has_no_delete_tx_and_fails_closed_when_tx_present() {
        use crate::disk::DeleteOptions;

        let (temp_dir, store, shutdown) = heal_store_with_pool_count(1).await;
        let bucket = format!("degraded-heal-quorum-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let object = "payload.bin";
        let body = vec![0x6b; 64 * 1024];
        store
            .put_object(&bucket, object, &mut PutObjReader::from_vec(body), &ObjectOptions::default())
            .await
            .expect("put object");

        let set = &store.pools[0].disk_set[0];
        let orig_disks = set.disks.read().await.clone();
        let disk2 = orig_disks[2].clone().expect("disk 2");

        // Take disk 3 offline (3 of 4 online > N/2 -> strict majority confirms no delete tx).
        set.disks.write().await[3] = None;

        // 1. Shared-lock degraded heal (remove=false) repairs damaged online disk 2 instead of SlowDown.
        disk2
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("delete disk 2 shard");
        let shared_opts = HealOpts {
            remove: false,
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
            ..Default::default()
        };
        let shared_res = store
            .heal_object_with_proof(&bucket, object, "", &shared_opts)
            .await
            .expect("degraded shared-lock heal must not return SlowDown when quorum has no delete tx");
        assert!(shared_res.error.is_none(), "shared-lock heal error: {:?}", shared_res.error);
        assert!(
            disk2.read_xl(&bucket, object, false).await.is_ok(),
            "disk 2 must be repaired while disk 3 is offline"
        );

        // 2. Exclusive write-lock degraded heal (remove=true) also repairs damaged online disk 2.
        disk2
            .delete(
                &bucket,
                object,
                DeleteOptions {
                    recursive: true,
                    immediate: true,
                    ..Default::default()
                },
            )
            .await
            .expect("delete disk 2 shard again");
        let remove_opts = HealOpts {
            remove: true,
            scan_mode: rustfs_heal_contracts::heal_channel::HealScanMode::Deep,
            ..Default::default()
        };
        let remove_res = store
            .heal_object_with_proof(&bucket, object, "", &remove_opts)
            .await
            .expect("degraded write-lock heal must not return SlowDown when quorum has no delete tx");
        assert!(remove_res.error.is_none(), "write-lock heal error: {:?}", remove_res.error);
        assert!(
            disk2.read_xl(&bucket, object, false).await.is_ok(),
            "disk 2 must be repaired under remove=true while disk 3 is offline"
        );

        // 3. When an active delete-transaction marker exists on an online drive while disk 3 is offline,
        //    BOTH shared-lock and write-lock heals must still fail closed with SlowDown.
        let tx_dir = temp_dir
            .path()
            .join("pool0-disk0")
            .join(&bucket)
            .join(object)
            .join(Uuid::new_v4().to_string());
        tokio::fs::create_dir_all(&tx_dir).await.expect("create tx dir");
        tokio::fs::write(tx_dir.join("delete-prepared"), b"pending-tx")
            .await
            .expect("write delete-prepared marker");

        let assert_slowdown = |res: Result<HealObjectStorageResult>, label: &str| match res {
            Ok(out) => {
                assert!(
                    matches!(out.error, Some(StorageError::SlowDown)),
                    "{label}: expected Some(SlowDown), got {:?}",
                    out.error
                );
                assert!(out.absence.is_none(), "{label}: must not return absence proof on SlowDown");
            }
            Err(err) => {
                assert!(matches!(err, StorageError::SlowDown), "{label}: expected Err(SlowDown), got {err:?}");
            }
        };

        assert_slowdown(
            store.heal_object_with_proof(&bucket, object, "", &shared_opts).await,
            "shared-lock heal with active delete tx",
        );
        assert_slowdown(
            store.heal_object_with_proof(&bucket, object, "", &remove_opts).await,
            "write-lock heal with active delete tx",
        );

        tokio::fs::remove_dir_all(&tx_dir).await.expect("remove tx dir");

        // 4. When <= N/2 drives are online (2 of 4 offline -> no strict majority), both paths fail closed.
        set.disks.write().await[2] = None;
        assert_slowdown(
            store.heal_object_with_proof(&bucket, object, "", &shared_opts).await,
            "shared-lock heal without strict majority",
        );
        assert_slowdown(
            store.heal_object_with_proof(&bucket, object, "", &remove_opts).await,
            "write-lock heal without strict majority",
        );

        *set.disks.write().await = orig_disks;
        shutdown.cancel();
    }
}
