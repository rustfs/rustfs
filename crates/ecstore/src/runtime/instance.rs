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

//! Per-instance runtime state ("instance context").
//!
//! Phase 5 of the global-singleton consolidation (backlog#939). State that
//! carries an `ECStore` instance's identity/runtime is being moved out of the
//! process-level statics in [`super::global`] into this context so that
//! multiple `ECStore` instances can coexist in one process without
//! cross-contaminating each other's state.
//!
//! ## Isolation carrier
//!
//! Multi-instance disambiguation is carried by the **object graph**
//! (`ECStore` → `Vec<Arc<Sets>>` → `SetDisks`), each holding an
//! `Arc<InstanceContext>`. Instance-scoped reads resolve through `self.ctx`,
//! so no call-site signatures change. (A `task_local` was rejected during
//! design review: it does not propagate across the many internal
//! `tokio::spawn` boundaries in the data/background paths.)
//!
//! ## Backward compatibility
//!
//! The legacy free-function facade in [`super::global`]
//! (`is_erasure`/`update_erasure_type`/…) resolves the *current* instance via
//! the object-store resolver and falls back to the process-level
//! [`bootstrap_ctx`] when no store is published yet. Because `ECStore::new`
//! **adopts** the same bootstrap `Arc` (rather than minting a fresh one),
//! startup writes and post-construction reads hit the same cell and
//! single-instance behavior is byte-for-byte unchanged.

mod applied_config;

use super::global::TypeLocalDiskSetDrives;
use crate::bucket::bandwidth::monitor::Monitor;
use crate::bucket::lifecycle::bucket_lifecycle_ops::{ExpiryState, TransitionState};
use crate::bucket::metadata_sys::BucketMetadataSys;
use crate::bucket::replication::{DynReplicationPool, ReplicationStats};
use crate::disk::DiskStore;
use crate::disk::multipart_source::ProofVerificationContext;
use crate::layout::endpoints::{EndpointServerPools, SetupType};
use crate::object_api::ObjectEncryptionResolver;
use crate::services::event_notification::EventNotifier;
use crate::services::tier::tier::TierConfigMgr;
use crate::store::bucket_validation::BucketValidationCaches;
use crate::store::delete_recovery_inventory::DeleteResidueCursors;
use crate::store::delete_recovery_runtime::DeleteRecoveryHints;
use arc_swap::ArcSwapOption;
use rustfs_lock::{GlobalLockManager, get_global_lock_manager};
use rustfs_s3_types::Region;
use std::borrow::Borrow;
use std::collections::{HashMap, HashSet};
use std::num::NonZeroUsize;
use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
};
use tokio::sync::{Mutex, Notify, OnceCell, OwnedRwLockReadGuard, OwnedSemaphorePermit, RwLock, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::Instrument as _;
use uuid::Uuid;

const SCANNER_PUBLICATION_STATE_UNKNOWN: u8 = 0;
const SCANNER_PUBLICATION_STATE_ALLOWED: u8 = 1;
const SCANNER_PUBLICATION_STATE_BLOCKED: u8 = 2;

pub(crate) const SCANNER_PUBLICATION_LEASE_MAX_ENTRIES: usize = 256;

/// A lease is deliberately short-lived.  The coordinator treats expiry as a
/// failed publication rather than silently continuing with a peer that may
/// have started movement after the lease was abandoned.
pub(crate) const SCANNER_PUBLICATION_LEASE_TTL: std::time::Duration = std::time::Duration::from_secs(60);

const POOL_SPACE_CACHE_TTL: std::time::Duration = std::time::Duration::from_secs(2);
const POOL_SPACE_CACHE_MAX_ENTRIES: usize = 1024;
/// How long a failed write keeps its set out of the cache. Until then every
/// placement reads the set's drives, as placement does on a cluster without
/// the cache. Readings taken before the failure or started during the
/// hold-off, or that take longer than it, are never cached.
///
/// This is best effort, not a freshness bound. Drives keep their own 2 s
/// capacity cache, which serves its last sample while it refreshes and after a
/// failed refresh, and `DiskInfo` carries no sample time. After the hold-off, a
/// drive's last sample can be cached for up to one TTL even if it predates the
/// failure.
const POOL_SPACE_RECACHE_HOLD_OFF: std::time::Duration = std::time::Duration::from_secs(4);

type PoolSpaceCacheKey = (u64, Uuid);
/// When the reading started, and the reading.
type PoolSpaceCacheEntry = (std::time::Instant, Vec<Option<crate::disk::DiskInfo>>);

/// Short-TTL cache of healthy set-level `DiskInfo` vectors for multi-pool write
/// placement, scoped by topology hot-reload generation. Once it holds
/// `POOL_SPACE_CACHE_MAX_ENTRIES`, an insert first removes expired entries and
/// those of other generations.
///
/// Sets are identified by a physical `set_id` (the store uses the first drive
/// UUID of the set in `format.json`), which stays the same when a hot reload
/// rebuilds a surviving pool, so a failed write in the old store also drops
/// and holds off the new store's reading.
#[derive(Debug, Default)]
pub(crate) struct PoolSpaceDiskInfoCache {
    state: parking_lot::RwLock<PoolSpaceCacheState>,
    /// Replaces the clock in tests.
    #[cfg(test)]
    clock_for_test: parking_lot::Mutex<Option<std::time::Instant>>,
}

#[derive(Debug, Default)]
struct PoolSpaceCacheState {
    entries: HashMap<PoolSpaceCacheKey, PoolSpaceCacheEntry>,
    /// The latest failed write of each set, kept for two hold-offs: a reading
    /// still running when its record goes has taken longer than a hold-off,
    /// which `insert` rejects on its own.
    failed_at: HashMap<Uuid, std::time::Instant>,
}

impl PoolSpaceDiskInfoCache {
    /// The time this cache uses; placement takes a reading's start time here.
    pub(crate) fn now(&self) -> std::time::Instant {
        #[cfg(test)]
        if let Some(now) = *self.clock_for_test.lock() {
            return now;
        }
        std::time::Instant::now()
    }

    #[cfg(test)]
    pub(crate) fn set_clock_for_test(&self, now: std::time::Instant) {
        *self.clock_for_test.lock() = Some(now);
    }

    pub(crate) fn get(&self, generation: u64, set_id: Uuid) -> Option<Vec<Option<crate::disk::DiskInfo>>> {
        self.get_with_ttl(generation, set_id, POOL_SPACE_CACHE_TTL)
    }

    /// A reading of the set that started less than `ttl` ago.
    pub(crate) fn get_with_ttl(
        &self,
        generation: u64,
        set_id: Uuid,
        ttl: std::time::Duration,
    ) -> Option<Vec<Option<crate::disk::DiskInfo>>> {
        let now = self.now();
        let state = self.state.read();
        let (read_started, infos) = state.entries.get(&(generation, set_id))?;
        (now.saturating_duration_since(*read_started) < ttl).then(|| infos.clone())
    }

    /// Cache a reading of the set's drives that started at `read_started`,
    /// unless it started before the set's last failure or within a hold-off
    /// after it, or took a hold-off or longer.
    pub(crate) fn insert(
        &self,
        generation: u64,
        set_id: Uuid,
        infos: Vec<Option<crate::disk::DiskInfo>>,
        read_started: std::time::Instant,
    ) {
        let mut state = self.state.write();
        let now = self.now();
        state
            .failed_at
            .retain(|_, failed_at| now.saturating_duration_since(*failed_at) < 2 * POOL_SPACE_RECACHE_HOLD_OFF);
        if now.saturating_duration_since(read_started) >= POOL_SPACE_RECACHE_HOLD_OFF
            || state
                .failed_at
                .get(&set_id)
                .is_some_and(|failed_at| read_started.saturating_duration_since(*failed_at) < POOL_SPACE_RECACHE_HOLD_OFF)
        {
            return;
        }
        if state.entries.len() >= POOL_SPACE_CACHE_MAX_ENTRIES {
            state.entries.retain(|&(entry_gen, _), (entry_started, _)| {
                entry_gen == generation && now.saturating_duration_since(*entry_started) < POOL_SPACE_CACHE_TTL
            });
        }
        state.entries.insert((generation, set_id), (read_started, infos));
    }

    /// After a write to set `set_id` fails with an error a full drive can
    /// cause, drop that set's reading and hold it off. Returns whether it did.
    pub(crate) fn forget_after_write_error(&self, set_id: Uuid, err: &crate::error::Error) -> bool {
        if !is_write_capacity_or_quorum_error(err) {
            return false;
        }
        let mut state = self.state.write();
        let now = self.now();
        state.entries.retain(|&(_, entry_set), _| entry_set != set_id);
        state
            .failed_at
            .retain(|_, failed_at| now.saturating_duration_since(*failed_at) < 2 * POOL_SPACE_RECACHE_HOLD_OFF);
        state.failed_at.insert(set_id, now);
        true
    }
}

/// Errors a set returns when its drives ran out of space: a full drive fails
/// its part of the write, and enough of them lose write quorum. Object-layer
/// errors map write-quorum loss to `InsufficientWriteQuorum`, and a drive
/// writer can surface `ENOSPC` as a raw I/O error.
fn is_write_capacity_or_quorum_error(err: &crate::error::Error) -> bool {
    use crate::error::Error;
    match err {
        Error::DiskFull | Error::StorageFull | Error::ErasureWriteQuorum | Error::InsufficientWriteQuorum(_, _) => true,
        Error::Io(io_error) => io_error.kind() == std::io::ErrorKind::StorageFull,
        _ => false,
    }
}

/// Observational leases hold data-movement fencing but may coexist with
/// ordinary namespace commits; authoritative leases require a stable namespace.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum ScannerPublicationLeasePurpose {
    Authoritative,
    Observational,
}

/// Movement read admission granted with a publication lease. Lease-scoped
/// target operations share it rather than queueing a second read on the gate.
pub(crate) type ScannerPublicationLeasePermit = Arc<OwnedRwLockReadGuard<()>>;

pub(crate) struct ScannerPublicationLeaseEntry {
    pub(crate) expires_at: Instant,
    pub(crate) movement_generation: u64,
    pub(crate) namespace_generation: Option<u64>,
    pub(crate) purpose: ScannerPublicationLeasePurpose,
    pub(crate) operation_guard: ScannerPublicationLeasePermit,
}

pub(crate) struct NamespaceCommitGuard {
    ctx: Arc<InstanceContext>,
    counted: bool,
    _usage_watch: Option<super::usage_watch::UsageWatchMutationGuard>,
}

impl Drop for NamespaceCommitGuard {
    fn drop(&mut self) {
        if self.counted {
            // Publish the new generation before a zero-pending publication probe.
            self.ctx.advance_namespace_commit_generation();
            self.ctx.namespace_commits.fetch_sub(1, Ordering::AcqRel);
        }
    }
}

/// A durable decommission pause as seen by this instance's worker watchdog.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DecommissionPauseRecord {
    pub(crate) reason: String,
    /// The pool's settled progress when it paused; see
    /// [`DecommissionCountLedger::progress`].
    pub(crate) progress: u64,
    /// Consecutive pauses on `reason` without progress in between.
    pub(crate) repeats: u32,
    /// The watchdog does not relaunch the pool before this instant.
    pub(crate) relaunch_after: Instant,
}

/// What this instance counted for one decommission generation of a pool.
///
/// Progress counters persist only at checkpoints and a resumed pass relists
/// the bucket, so a retained entry (one whose source stays) is seen again on
/// every pass. The ledger keeps its counted versions so a relist in the same
/// process does not count them twice.
#[derive(Debug, Default)]
pub(crate) struct DecommissionCountLedger {
    generation: Option<time::OffsetDateTime>,
    /// (bucket, object, version id, delete marker) of retained versions.
    retained: HashSet<(String, String, Option<uuid::Uuid>, bool)>,
    retained_key_bytes: usize,
    /// Entries whose source was cleaned up. Only moving an entry off the pool
    /// advances it; a relisted retained entry cannot.
    cleaned_entries: u64,
}

impl DecommissionCountLedger {
    const MAX_RETAINED_VERSIONS: usize = 1024;
    const MAX_RETAINED_KEY_BYTES: usize = 1024 * 1024;

    /// Whether this version is counted now: a retained version once, and a
    /// cleaned-up version unless it was already counted while retained.
    /// When the retained ledger is full, omit that progress count until source
    /// cleanup. This bounds diagnostic memory without evicting deduplication
    /// evidence or blocking data movement.
    pub(crate) fn admit(&mut self, bucket: &str, object: &str, version: (Option<uuid::Uuid>, bool), cleaned: bool) -> bool {
        let key_bytes = bucket.len().saturating_add(object.len());
        if cleaned {
            // Most successful entries never needed retained-version tracking.
            if self.retained.is_empty() || key_bytes > Self::MAX_RETAINED_KEY_BYTES {
                return true;
            }
            let key = (bucket.to_owned(), object.to_owned(), version.0, version.1);
            if self.retained.remove(&key) {
                self.retained_key_bytes -= key_bytes;
                return false;
            }
            return true;
        }
        if self.retained.len() >= Self::MAX_RETAINED_VERSIONS
            || key_bytes > Self::MAX_RETAINED_KEY_BYTES.saturating_sub(self.retained_key_bytes)
        {
            return false;
        }
        let key = (bucket.to_owned(), object.to_owned(), version.0, version.1);
        if self.retained.insert(key) {
            self.retained_key_bytes += key_bytes;
            true
        } else {
            false
        }
    }

    pub(crate) fn record_cleaned_entry(&mut self) {
        self.cleaned_entries = self.cleaned_entries.saturating_add(1);
    }

    pub(crate) fn progress(&self) -> u64 {
        self.cleaned_entries
    }
}

#[derive(Debug)]
struct ListReadBudget {
    permits: Arc<Semaphore>,
    capacity: usize,
}

impl ListReadBudget {
    fn new(capacity: usize) -> Self {
        let capacity = capacity
            .min(Semaphore::MAX_PERMITS)
            .min(usize::try_from(u32::MAX).unwrap_or(usize::MAX));
        Self {
            permits: Arc::new(Semaphore::new(capacity)),
            capacity,
        }
    }

    fn weight(&self, fanout: usize) -> usize {
        // Admit a full walk even when its fanout exceeds the configured budget.
        fanout.max(1).min(self.capacity)
    }

    async fn acquire(&self, fanout: usize) -> Result<Option<Arc<OwnedSemaphorePermit>>, tokio::sync::AcquireError> {
        if self.capacity == 0 {
            return Ok(None);
        }
        let weight = u32::try_from(self.weight(fanout)).unwrap_or(u32::MAX);
        self.permits
            .clone()
            .acquire_many_owned(weight)
            .await
            .map(|permit| Some(Arc::new(permit)))
    }
}

/// Runtime state owned by a single `ECStore` instance.
///
/// This is intentionally minimal in the first migration slice; subsequent
/// slices move additional identity/runtime state (topology, disk registry,
/// service handles, cancellation token) into this struct.
pub struct InstanceContext {
    /// The deployment's erasure setup type.
    ///
    /// Single source of truth for the derived `is_erasure` /
    /// `is_dist_erasure` / `is_erasure_sd` predicates, replacing the three
    /// previously-independent process-global erasure-mode bools (which could
    /// drift out of sync). Stored as one value so the three predicates can
    /// never observe a torn intermediate state.
    erasure_kind: RwLock<SetupType>,
    /// Snapshot of the creating thread's affinity and CPU quota for instance workers.
    worker_parallelism: NonZeroUsize,
    list_read_budget: OnceLock<ListReadBudget>,
    #[cfg(feature = "internode-transport")]
    internode_data_transport: OnceLock<Arc<dyn crate::api::rpc::InternodeDataTransport>>,
    /// This instance's namespace lock manager (Phase 5 Slice 3, backlog#939).
    ///
    /// Owned per-instance so two instances no longer share a lock namespace
    /// (which would make same-named objects in different instances falsely
    /// contend). Single-instance aliases the process singleton, so behavior is
    /// unchanged; see [`bootstrap_ctx`].
    lock_manager: Arc<GlobalLockManager>,
    /// This instance's S3 region (Phase 5 Slice 4, backlog#939).
    ///
    /// Write-once like the process global it replaces: startup sets it exactly
    /// once and a duplicate write fails fast (see [`InstanceContext::set_region`]).
    region: OnceLock<Region>,
    /// Further regions this instance accepts as a bucket `LocationConstraint`
    /// besides [`Self::region`] - the tail of a comma-separated `RUSTFS_REGION`.
    /// Write-once like `region`.
    additional_regions: OnceLock<Vec<Region>>,
    /// This instance's deployment id (Phase 5 Slice 5, backlog#939).
    ///
    /// Write-once identity, mirrored by `ECStore::id` (both come from the same
    /// startup value). Replaces the process-global deployment-id static.
    deployment_id: OnceLock<Uuid>,
    applied_config: applied_config::AppliedConfig,
    /// This instance's endpoint topology (Phase 5 Slice 6, backlog#939).
    ///
    /// Published once during startup via [`Self::set_endpoints`] and atomically
    /// swapped on live pool topology hot-reload via [`Self::replace_endpoints`].
    endpoints: ArcSwapOption<EndpointServerPools>,
    /// Monotonic topology generation counter incremented on each live hot-reload.
    topology_generation: AtomicU64,
    /// Monotonic watch channel broadcasting live topology hot-reload generations
    /// so long-lived background tasks (such as the data scanner) wake immediately
    /// and rebind onto the newly published `ECStore` generation.
    topology_generation_tx: tokio::sync::watch::Sender<u64>,
    // Check Send and Sync once at construction. Otherwise each future
    // holding this context can revisit the entire store through its back references.
    stores: Box<dyn Borrow<StoreBindings> + Send + Sync>,
    /// Raw pointer address of the currently active `ECStore` generation (0 before
    /// publication), used to reject deferred movement starts on retired generations.
    active_store_ptr: std::sync::atomic::AtomicUsize,
    /// Per-generation cancellation token cancelled and rotated on each hot-reload.
    active_generation_cancel: std::sync::Mutex<Option<CancellationToken>>,
    /// Shared across `ECStore` generations of this instance so rebalance,
    /// decommission, and topology hot-reload starts serialize even across
    /// generation retirement.
    movement_start_gate: Arc<Mutex<()>>,
    // Bound inventory work without holding the movement or topology gates during a walk.
    pub(crate) rebalance_planning_gate: Mutex<()>,
    /// Set once startup disk format discovery/creation and local disk-ID map
    /// prewarming have completed (before entering `pool_join_standby`).
    startup_formats_ready: AtomicBool,
    /// Ensures the distributed `BucketMetadataSys` background refresh loop is
    /// spawned at most once (either at `DistErasure` boot or upon live
    /// `Erasure`/`ErasureSD` -> `DistErasure` hot-reload).
    bucket_metadata_refresh_started: AtomicBool,
    /// Instant wakeup notifier for a node waiting in `pool_join_standby` once
    /// the elected pool writer commits `pool.bin`.
    pool_join_wakeup: Notify,
    /// Only a complete validated topology may enable native local proof origin.
    multipart_proof_topology: parking_lot::RwLock<Option<([u8; 32], ProofVerificationContext)>>,
    /// This instance's tier configuration manager (Phase 5 Slice 7, backlog#939).
    ///
    /// Lazily materialized on first access so `InstanceContext::new()` stays
    /// cheap: single-instance creates one shared manager on first use — exactly
    /// the "create-once, then share" semantics of the eager process static it
    /// replaces — while a genuinely independent instance gets its own.
    tier_config_mgr: OnceLock<Arc<RwLock<TierConfigMgr>>>,
    /// This instance's event notifier (Phase 5 Slice 8, backlog#939).
    ///
    /// Lazily materialized like the tier config manager; holds the instance's
    /// notification target list. Replaces the eager process static.
    event_notifier: OnceLock<Arc<RwLock<EventNotifier>>>,
    /// This instance's lifecycle expiry state (Phase 5 Slice 9, backlog#939).
    ///
    /// Lazily materialized; holds the instance's expiry worker channels/stats.
    /// Replaces the eager process static.
    expiry_state: OnceLock<Arc<RwLock<ExpiryState>>>,
    /// This instance's lifecycle transition state (Phase 5 Slice 9, backlog#939).
    ///
    /// Lazily materialized; holds the instance's transition workers/stats.
    /// Replaces the eager process static.
    transition_state: OnceLock<Arc<TransitionState>>,
    /// This instance's bucket bandwidth monitor (Phase 5 Slice 10, backlog#939).
    ///
    /// Set once at startup with the cluster node count (see
    /// [`InstanceContext::init_bucket_monitor`]) and atomically refreshed when
    /// cluster membership changes on live topology hot-reload.
    bucket_monitor: ArcSwapOption<Monitor>,
    /// This instance's background replication stats (Phase 5 Slice 11, backlog#939).
    ///
    /// Async set-once (workers are spawned during init); read as `None` until
    /// `init_background_replication` runs. Replaces the process-global static.
    replication_stats: OnceCell<Arc<ReplicationStats>>,
    /// This instance's background replication pool (Phase 5 Slice 11, backlog#939).
    ///
    /// Async set-once, built with the live storage during init. Replaces the
    /// process-global static.
    replication_pool: OnceCell<Arc<DynReplicationPool>>,
    /// This instance's local disk registry (Phase 5 Slice 12, backlog#939).
    ///
    /// Populated during storage startup (before the `ECStore` exists) via the
    /// bootstrap context that the store then adopts, so startup writes and later
    /// reads share one registry. Replaces the three `GLOBAL_LOCAL_DISK_*`
    /// statics: the path→disk map, the disk-id→endpoint map, and the
    /// pool/set/drive layout.
    local_disk_map: Arc<RwLock<HashMap<String, Option<DiskStore>>>>,
    local_disk_id_map: Arc<RwLock<HashMap<Uuid, String>>>,
    local_disk_set_drives: Arc<RwLock<TypeLocalDiskSetDrives>>,
    /// Receiver-verified local `host:port` identities explicitly staged during a
    /// live Path->URL promotion or topology reload window (ref-counted for RAII).
    staged_local_identities: Arc<parking_lot::RwLock<HashMap<String, usize>>>,
    /// Cluster-wide immutable erasure stripe width (`W`) and storage-class EC
    /// parities (`STANDARD`, `RRS`), latched at startup and persisted on disk.
    locked_erasure_policy: std::sync::RwLock<Option<crate::config::storageclass::ClusterErasurePolicyLock>>,
    /// This instance's background-services cancellation token (Phase 5 Slice 13,
    /// backlog#939).
    ///
    /// Set once at startup; cancelling it stops this instance's background
    /// workers (scanner/heal/tier/lifecycle) without touching another instance.
    /// Replaces the process-global cancel-token static.
    background_cancel_token: OnceLock<CancellationToken>,
    /// Serializes data-movement transitions with scanner publication commits.
    /// Readers are held across one publication commit; movement transitions
    /// take the writer at their durable state commit boundary.
    data_movement_operation_gate: Arc<RwLock<()>>,
    /// Serializes `CreateBucket` execution with live topology hot-reload cutover
    /// so in-flight bucket creations never straddle old/new pool generations or
    /// miss physical directory propagation onto newly expanded pools.
    bucket_topology_gate: Arc<RwLock<()>>,
    pub(crate) bucket_validation_caches: BucketValidationCaches,
    /// Short-lived per-generation cache of set-level [`crate::disk::DiskInfo`] snapshots
    /// used by multi-pool write placement (`get_server_pools_available_space`), so a
    /// new key does not send a `DiskInfo` call to every drive of one set in every pool.
    pub(crate) pool_space_cache: PoolSpaceDiskInfoCache,
    /// Set while an operator decommission start runs on this instance. A
    /// start runs detached from its caller, so this keeps abandoned requests
    /// and their retries from stacking concurrent starts and preflight heals.
    decommission_start_in_flight: AtomicBool,
    /// The last durable pause of each local decommission, keyed by pool
    /// index. The worker watchdog backs off relaunching a pool that keeps
    /// pausing on the same cause without progress.
    decommission_pauses: std::sync::Mutex<HashMap<usize, DecommissionPauseRecord>>,
    /// Per-pool counting ledger of the current decommission generation.
    decommission_count_ledgers: std::sync::Mutex<HashMap<usize, DecommissionCountLedger>>,
    /// Remote scanner publication leases own a read guard until explicit
    /// release or bounded expiry.  Keeping the guard in storage-owned state
    /// makes a remote movement transition wait on the same fence as a local
    /// scanner commit.
    scanner_publication_leases: Arc<Mutex<HashMap<Uuid, ScannerPublicationLeaseEntry>>>,
    /// Monotonic admission epoch paired with the operation gate. A
    /// publication admitted before a movement transition must never be
    /// mistaken for one admitted after the transition.
    data_movement_operation_epoch: AtomicU64,
    /// Once the admission epoch reaches its reserved terminal value, no new
    /// publication may be admitted. Keeping this state separate from the
    /// saturating counter prevents an unchanged `u64::MAX` value from being
    /// mistaken for a fresh epoch after overflow.
    data_movement_operation_epoch_exhausted: AtomicBool,
    /// Storage-owned generation for movement state changes.  This is separate
    /// from the publication admission epoch so scanners can wait for a
    /// terminal/clear transition without treating the wake as a publication
    /// permit.
    data_movement_generation: AtomicU64,
    data_movement_generation_exhausted: AtomicBool,
    data_movement_generation_notify: Arc<Notify>,
    rebalance_status_fence_gen: AtomicU64,
    #[cfg(test)]
    pub(crate) rebalance_status_load_pause: std::sync::Mutex<Option<(Arc<Notify>, Arc<Notify>)>>,
    /// Last storage-owned movement snapshot observed under the operation
    /// gate. SetDisks cache writers fail closed until ECStore refreshes it.
    scanner_publication_state: AtomicU8,
    namespace_commits: AtomicU64,
    namespace_commit_generation: AtomicU64,
    pub(crate) usage_watches: Arc<super::usage_watch::UsageWatchRegistry>,
    /// Resolves object-encryption material at the application boundary.
    object_encryption_resolver: OnceLock<Arc<dyn ObjectEncryptionResolver>>,
    pub(crate) delete_residue_cursors: DeleteResidueCursors,
    delete_recovery_hints: DeleteRecoveryHints,
    tier_delete_journal_recovery_stores: std::sync::Mutex<HashSet<Uuid>>,
    #[cfg(test)]
    suppress_tier_delete_journal_recovery: bool,
    transition_transaction_recovery_stores: std::sync::Mutex<HashSet<Uuid>>,
    tier_delete_journal_recovery_wakeup: tokio::sync::Notify,
    /// Object mutations that run on their own task so that dropping the
    /// caller (for example, an S3 client disconnect) cannot stop them between
    /// their on-disk steps. Shutdown waits for them after the HTTP drain.
    detached_mutations: TaskTracker,
    /// Limits v1 settlements that may outlive a successful object response.
    pub(crate) v1_quota_settlement_slots: Arc<Semaphore>,
}

struct StoreBindings {
    /// Weak pointer to the currently active `ECStore` generation for this
    /// instance context, updated on startup and on every live hot-reload so
    /// long-lived background subsystems resolve the live generation without
    /// pinning retired `ECStore` generations in memory.
    live_store: std::sync::RwLock<std::sync::Weak<crate::store::ECStore>>,
    /// Weak registry of external `DynamicECStoreHandle` cells eagerly rebound
    /// to each newly published `ECStore` generation at cutover so retired
    /// generations are released immediately even when subsystems are idle.
    rebindable_store_cells: std::sync::Mutex<Vec<std::sync::Weak<std::sync::RwLock<Arc<crate::store::ECStore>>>>>,
    /// Storage owner for authenticated Tier Commit replay before AppContext installation.
    startup_tier_commit_store: tokio::sync::watch::Sender<std::sync::Weak<crate::store::ECStore>>,
    /// This instance's bucket metadata system (backlog#1052 S3).
    ///
    /// Set once when storage startup initializes bucket metadata for this
    /// instance's store; holds the store handle plus the bucket→metadata
    /// cache, so it is inherently per-store. Replaces the process-global
    /// bucket-metadata static (whose double-init panicked process-wide).
    ///
    /// Uses `std::sync::Mutex` instead of `OnceLock` so test fixtures that
    /// share the bootstrap context can reinitialize the metadata system with
    /// their own `ECStore` without panicking. Production startup still sets
    /// this exactly once.
    bucket_metadata_sys: std::sync::Mutex<Option<Arc<RwLock<BucketMetadataSys>>>>,
    bucket_metadata_store_cell: std::sync::Mutex<Option<Arc<std::sync::RwLock<std::sync::Weak<crate::store::ECStore>>>>>,
}

impl InstanceContext {
    fn stores(&self) -> &StoreBindings {
        self.stores.as_ref().borrow()
    }

    /// Create a fresh instance context in the initial [`SetupType::Unknown`]
    /// state with its own lock manager — byte-for-byte equivalent to the old
    /// all-`false` erasure globals.
    pub fn new() -> Self {
        Self::with_lock_manager(Arc::new(GlobalLockManager::new()))
    }

    /// Select this instance's transport before creating or reconnecting remote disks.
    /// Returns an error for a repeated installation or an unsupported configured name.
    #[cfg(feature = "internode-transport")]
    pub fn install_internode_data_transport(
        &self,
        provider: Arc<dyn crate::api::rpc::InternodeDataTransport>,
    ) -> std::io::Result<()> {
        let configured = std::env::var(rustfs_config::ENV_RUSTFS_INTERNODE_DATA_TRANSPORT).ok();
        self.select_internode_data_transport(provider, configured.as_deref())
    }

    #[cfg(feature = "internode-transport")]
    pub(crate) fn select_internode_data_transport(
        &self,
        provider: Arc<dyn crate::api::rpc::InternodeDataTransport>,
        configured: Option<&str>,
    ) -> std::io::Result<()> {
        let name = provider.name();
        if name.is_empty()
            || name.len() > 64
            || !name.bytes().all(|byte| byte.is_ascii_lowercase() || byte == b'-')
            || rustfs_config::KNOWN_INTERNODE_DATA_TRANSPORT_BACKENDS.contains(&name)
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "invalid external internode transport name",
            ));
        }
        let selected = match configured.map(str::trim).filter(|v| !v.is_empty()) {
            Some(value) if value.eq_ignore_ascii_case(name) => provider,
            value => crate::cluster::rpc::internode_data_transport::build_internode_data_transport(value)
                .map_err(std::io::Error::other)?,
        };
        self.internode_data_transport
            .set(selected)
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::AlreadyExists, "internode transport already installed"))
    }

    #[cfg(feature = "internode-transport")]
    pub(crate) fn internode_data_transport(&self) -> Option<&Arc<dyn crate::api::rpc::InternodeDataTransport>> {
        self.internode_data_transport.get()
    }

    /// Bound native listing fanout independently of GET body permits. A walk
    /// keeps its shared grant until all of its disk producers have terminated.
    /// Acquire before creating the merge channels or taking object locks.
    pub(crate) async fn acquire_list_read_budget(
        &self,
        fanout: usize,
    ) -> Result<Option<Arc<OwnedSemaphorePermit>>, tokio::sync::AcquireError> {
        self.list_read_budget
            .get_or_init(|| {
                ListReadBudget::new(rustfs_utils::get_env_usize(
                    rustfs_config::ENV_OBJECT_MAX_CONCURRENT_DISK_READS,
                    rustfs_config::DEFAULT_OBJECT_MAX_CONCURRENT_DISK_READS,
                ))
            })
            .acquire(fanout)
            .await
    }

    pub(crate) fn list_read_budget_has_capacity(&self, fanout: usize) -> Option<bool> {
        self.list_read_budget
            .get()
            .map(|budget| budget.permits.available_permits() >= budget.weight(fanout))
    }

    /// Build a context bound to a specific lock manager.
    ///
    /// [`bootstrap_ctx`] uses this to alias the process-global lock manager so
    /// single-instance deployments keep one shared namespace; `new` mints a
    /// fresh manager for a genuinely independent instance.
    fn with_lock_manager(lock_manager: Arc<GlobalLockManager>) -> Self {
        Self {
            erasure_kind: RwLock::new(SetupType::Unknown),
            worker_parallelism: super::detect_worker_parallelism(),
            list_read_budget: OnceLock::new(),
            #[cfg(feature = "internode-transport")]
            internode_data_transport: OnceLock::new(),
            lock_manager,
            region: OnceLock::new(),
            additional_regions: OnceLock::new(),
            deployment_id: OnceLock::new(),
            applied_config: applied_config::AppliedConfig::default(),
            endpoints: ArcSwapOption::empty(),
            topology_generation: AtomicU64::new(0),
            topology_generation_tx: tokio::sync::watch::channel(0).0,
            stores: Box::new(StoreBindings {
                live_store: std::sync::RwLock::new(std::sync::Weak::new()),
                rebindable_store_cells: std::sync::Mutex::new(Vec::new()),
                startup_tier_commit_store: tokio::sync::watch::channel(std::sync::Weak::new()).0,
                bucket_metadata_sys: std::sync::Mutex::new(None),
                bucket_metadata_store_cell: std::sync::Mutex::new(None),
            }),
            active_store_ptr: std::sync::atomic::AtomicUsize::new(0),
            active_generation_cancel: std::sync::Mutex::new(None),
            movement_start_gate: Arc::new(Mutex::new(())),
            rebalance_planning_gate: Mutex::new(()),
            startup_formats_ready: AtomicBool::new(false),
            bucket_metadata_refresh_started: AtomicBool::new(false),
            pool_join_wakeup: Notify::new(),
            multipart_proof_topology: parking_lot::RwLock::new(None),
            tier_config_mgr: OnceLock::new(),
            event_notifier: OnceLock::new(),
            expiry_state: OnceLock::new(),
            transition_state: OnceLock::new(),
            bucket_monitor: ArcSwapOption::empty(),
            replication_stats: OnceCell::new(),
            replication_pool: OnceCell::new(),
            local_disk_map: Arc::new(RwLock::new(HashMap::new())),
            local_disk_id_map: Arc::new(RwLock::new(HashMap::new())),
            local_disk_set_drives: Arc::new(RwLock::new(Vec::new())),
            staged_local_identities: Arc::new(parking_lot::RwLock::new(HashMap::new())),
            locked_erasure_policy: std::sync::RwLock::new(None),
            background_cancel_token: OnceLock::new(),
            data_movement_operation_gate: Arc::new(RwLock::new(())),
            bucket_topology_gate: Arc::new(RwLock::new(())),
            bucket_validation_caches: BucketValidationCaches::default(),
            pool_space_cache: PoolSpaceDiskInfoCache::default(),
            decommission_start_in_flight: AtomicBool::new(false),
            decommission_pauses: std::sync::Mutex::new(HashMap::new()),
            decommission_count_ledgers: std::sync::Mutex::new(HashMap::new()),
            scanner_publication_leases: Arc::new(Mutex::new(HashMap::new())),
            data_movement_operation_epoch: AtomicU64::new(0),
            data_movement_operation_epoch_exhausted: AtomicBool::new(false),
            data_movement_generation: AtomicU64::new(0),
            data_movement_generation_exhausted: AtomicBool::new(false),
            data_movement_generation_notify: Arc::new(Notify::new()),
            rebalance_status_fence_gen: AtomicU64::new(0),
            #[cfg(test)]
            rebalance_status_load_pause: std::sync::Mutex::new(None),
            scanner_publication_state: AtomicU8::new(SCANNER_PUBLICATION_STATE_UNKNOWN),
            namespace_commits: AtomicU64::new(0),
            namespace_commit_generation: AtomicU64::new(0),
            usage_watches: Arc::new(super::usage_watch::UsageWatchRegistry::default()),
            object_encryption_resolver: OnceLock::new(),
            delete_residue_cursors: DeleteResidueCursors::default(),
            delete_recovery_hints: DeleteRecoveryHints::default(),
            tier_delete_journal_recovery_stores: std::sync::Mutex::new(HashSet::new()),
            #[cfg(test)]
            suppress_tier_delete_journal_recovery: false,
            transition_transaction_recovery_stores: std::sync::Mutex::new(HashSet::new()),
            tier_delete_journal_recovery_wakeup: tokio::sync::Notify::new(),
            detached_mutations: TaskTracker::new(),
            v1_quota_settlement_slots: Arc::new(Semaphore::new(64)),
        }
    }

    #[cfg(test)]
    pub(crate) fn with_lock_manager_for_test(lock_manager: Arc<GlobalLockManager>) -> Self {
        Self::with_lock_manager(lock_manager)
    }

    pub(crate) fn worker_parallelism(&self) -> NonZeroUsize {
        self.worker_parallelism
    }

    /// This instance's namespace lock manager.
    pub fn lock_manager(&self) -> Arc<GlobalLockManager> {
        self.lock_manager.clone()
    }

    /// Returns the startup-locked cluster erasure policy (`W`, `STANDARD` EC,
    /// `RRS` EC) once established for this instance.
    pub fn locked_erasure_policy(&self) -> Option<crate::config::storageclass::ClusterErasurePolicyLock> {
        *self
            .locked_erasure_policy
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Records the startup-locked cluster erasure policy (`W`, `STANDARD` EC,
    /// `RRS` EC) for this instance.
    pub fn set_locked_erasure_policy(&self, policy: crate::config::storageclass::ClusterErasurePolicyLock) {
        let mut guard = self
            .locked_erasure_policy
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *guard = Some(policy);
    }

    /// Run a multi-step mutation on its own task and wait for its output.
    ///
    /// Dropping the returned future leaves the task running to completion, so
    /// the mutation, together with the locks and guards it owns, never stops
    /// between two of its on-disk steps because its caller went away.
    pub(crate) async fn run_detached_mutation<F>(&self, mutation: F) -> Result<F::Output, tokio::task::JoinError>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.spawn_detached_mutation(mutation).await
    }

    pub(crate) fn spawn_detached_mutation<F>(&self, mutation: F) -> tokio::task::JoinHandle<F::Output>
    where
        F: std::future::Future + Send + 'static,
        F::Output: Send + 'static,
    {
        // Capture before spawning: Tokio tasks do not inherit request task-locals.
        #[cfg(feature = "diagnostic-read-version-caller")]
        let mutation = crate::cluster::rpc::runtime_sources::with_captured_read_version_context(
            rustfs_io_metrics::internode_metrics::ReadVersionContextBoundary::DetachedMutation,
            mutation,
        );
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        let context = rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_context();
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        let mutation = rustfs_io_metrics::s3_http_metrics::with_s3_http_operation_context(context, mutation);
        self.detached_mutations.spawn(mutation.in_current_span())
    }

    /// Wait up to `timeout` for every detached mutation to finish. Returns
    /// `false` when some are still running at the deadline.
    pub async fn wait_for_detached_mutations(&self, timeout: std::time::Duration) -> bool {
        self.detached_mutations.close();
        tokio::time::timeout(timeout, self.detached_mutations.wait()).await.is_ok()
    }

    #[cfg(test)]
    pub(crate) fn detached_mutation_count(&self) -> usize {
        self.detached_mutations.len()
    }

    pub(crate) fn data_movement_operation_gate(&self) -> Arc<RwLock<()>> {
        Arc::clone(&self.data_movement_operation_gate)
    }

    pub(crate) fn bucket_topology_gate(&self) -> Arc<RwLock<()>> {
        Arc::clone(&self.bucket_topology_gate)
    }

    /// Claim the single decommission start slot; `false` when a start is
    /// already running. Release it with [`Self::end_decommission_start`].
    pub(crate) fn try_begin_decommission_start(&self) -> bool {
        self.decommission_start_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    pub(crate) fn end_decommission_start(&self) {
        self.decommission_start_in_flight.store(false, Ordering::Release);
    }

    pub(crate) fn decommission_start_running(&self) -> bool {
        self.decommission_start_in_flight.load(Ordering::Acquire)
    }

    /// Record a durable pause of `pool_index`; `update` derives the new record
    /// from the previous one.
    pub(crate) fn record_decommission_pause(
        &self,
        pool_index: usize,
        update: impl FnOnce(Option<&DecommissionPauseRecord>) -> DecommissionPauseRecord,
    ) -> DecommissionPauseRecord {
        let mut pauses = self
            .decommission_pauses
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let record = update(pauses.get(&pool_index));
        pauses.insert(pool_index, record.clone());
        record
    }

    /// Run `update` on `pool_index`'s counting ledger for `generation`,
    /// starting a fresh ledger when the generation changed.
    pub(crate) fn with_decommission_count_ledger<T>(
        &self,
        pool_index: usize,
        generation: time::OffsetDateTime,
        update: impl FnOnce(&mut DecommissionCountLedger) -> T,
    ) -> T {
        let mut ledgers = self
            .decommission_count_ledgers
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let ledger = ledgers.entry(pool_index).or_default();
        if ledger.generation != Some(generation) {
            *ledger = DecommissionCountLedger {
                generation: Some(generation),
                ..Default::default()
            };
        }
        update(ledger)
    }

    pub(crate) fn decommission_pause(&self, pool_index: usize) -> Option<DecommissionPauseRecord> {
        self.decommission_pauses
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&pool_index)
            .cloned()
    }

    /// Remap positional per-pool decommission pauses and count ledgers across a
    /// committed topology hot-reload (`old_pool_idx -> new_pool_idx`), pruning
    /// removed pools and shifting retained pools when an earlier pool is removed.
    pub(crate) fn reconcile_positional_pool_state(&self, old_to_new_pool: &HashMap<usize, usize>) {
        {
            let mut pauses = self
                .decommission_pauses
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let old_pauses = std::mem::take(&mut *pauses);
            for (old_idx, record) in old_pauses {
                if let Some(&new_idx) = old_to_new_pool.get(&old_idx) {
                    pauses.insert(new_idx, record);
                }
            }
        }
        {
            let mut ledgers = self
                .decommission_count_ledgers
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let old_ledgers = std::mem::take(&mut *ledgers);
            for (old_idx, ledger) in old_ledgers {
                if let Some(&new_idx) = old_to_new_pool.get(&old_idx) {
                    ledgers.insert(new_idx, ledger);
                }
            }
        }
    }

    pub(crate) async fn install_scanner_publication_lease(
        &self,
        token: Uuid,
        expires_at: Instant,
        movement_generation: u64,
        namespace_generation: Option<u64>,
        purpose: ScannerPublicationLeasePurpose,
        operation_guard: OwnedRwLockReadGuard<()>,
    ) -> bool {
        let mut leases = self.scanner_publication_leases.lock().await;
        if leases.len() >= SCANNER_PUBLICATION_LEASE_MAX_ENTRIES {
            return false;
        }
        leases.insert(
            token,
            ScannerPublicationLeaseEntry {
                expires_at,
                movement_generation,
                namespace_generation,
                purpose,
                operation_guard: Arc::new(operation_guard),
            },
        );
        true
    }

    pub(crate) async fn remove_scanner_publication_lease(&self, token: Uuid) -> bool {
        self.scanner_publication_leases.lock().await.remove(&token).is_some()
    }

    /// Return the generations and purpose from the same live lease while the
    /// caller holds the movement read guard. Namespace commits do not take that
    /// guard, so strict leases compare their saved generation after this await.
    /// The process-owned table rejects tokens from a prior instance or expiry.
    pub(crate) async fn scanner_publication_lease_generations(
        &self,
        token: Uuid,
    ) -> Option<(u64, Option<u64>, ScannerPublicationLeasePurpose)> {
        self.scanner_publication_lease_admission(token)
            .await
            .map(|(movement_generation, namespace_generation, purpose, _)| (movement_generation, namespace_generation, purpose))
    }

    /// Return the live lease's generations and purpose together with a share
    /// of its movement read admission. The share keeps movement writers out
    /// for as long as the caller holds it, even if the lease is released or
    /// expires meanwhile, without queueing a new read behind a waiting writer.
    pub(crate) async fn scanner_publication_lease_admission(
        &self,
        token: Uuid,
    ) -> Option<(u64, Option<u64>, ScannerPublicationLeasePurpose, ScannerPublicationLeasePermit)> {
        let mut leases = self.scanner_publication_leases.lock().await;
        let now = Instant::now();
        let (expires_at, movement_generation, namespace_generation, purpose, permit) = leases.get(&token).map(|entry| {
            (
                entry.expires_at,
                entry.movement_generation,
                entry.namespace_generation,
                entry.purpose,
                Arc::clone(&entry.operation_guard),
            )
        })?;
        if expires_at <= now {
            leases.remove(&token);
            return None;
        }
        Some((movement_generation, namespace_generation, purpose, permit))
    }

    pub(crate) async fn expire_scanner_publication_lease(&self, token: Uuid, expires_at: Instant) {
        let mut leases = self.scanner_publication_leases.lock().await;
        let should_remove = leases.get(&token).is_some_and(|entry| entry.expires_at <= expires_at);
        if should_remove {
            leases.remove(&token);
        }
    }

    pub(crate) fn data_movement_operation_epoch(&self) -> u64 {
        self.data_movement_operation_epoch.load(Ordering::Acquire)
    }

    pub(crate) fn data_movement_operation_epoch_exhausted(&self) -> bool {
        self.data_movement_operation_epoch_exhausted.load(Ordering::Acquire)
    }

    pub(crate) fn data_movement_generation(&self) -> u64 {
        self.data_movement_generation.load(Ordering::Acquire)
    }

    pub(crate) fn data_movement_generation_exhausted(&self) -> bool {
        self.data_movement_generation_exhausted.load(Ordering::Acquire)
    }

    pub(crate) fn data_movement_generation_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.data_movement_generation_notify)
    }

    pub(crate) fn rebalance_status_fence_gen(&self) -> u64 {
        self.rebalance_status_fence_gen.load(Ordering::Acquire)
    }

    pub(crate) fn advance_rebalance_status_fence_gen(&self) {
        self.rebalance_status_fence_gen.fetch_add(1, Ordering::AcqRel);
    }

    pub(crate) fn observe_durable_data_movement_generation(&self, generation: u64) {
        if generation == 0 || self.data_movement_generation_exhausted.load(Ordering::Acquire) {
            return;
        }
        let previous = self.data_movement_generation.fetch_max(generation, Ordering::AcqRel);
        if generation == u64::MAX {
            self.data_movement_generation_exhausted.store(true, Ordering::Release);
        }
        if generation > previous {
            self.data_movement_generation_notify.notify_waiters();
        }
    }

    pub(crate) fn scanner_publication_state_allowed(&self) -> bool {
        !self.data_movement_operation_epoch_exhausted()
            && !self.data_movement_generation_exhausted()
            && self.scanner_publication_state.load(Ordering::Acquire) == SCANNER_PUBLICATION_STATE_ALLOWED
    }

    pub(crate) fn begin_namespace_commit(self: &Arc<Self>) -> Arc<NamespaceCommitGuard> {
        self.begin_namespace_commit_scoped(None)
    }

    pub(crate) fn begin_namespace_commit_for_bucket(self: &Arc<Self>, bucket: &str) -> Arc<NamespaceCommitGuard> {
        if crate::bucket::utils::is_meta_bucketname(bucket) {
            return Arc::new(NamespaceCommitGuard {
                ctx: Arc::clone(self),
                counted: false,
                _usage_watch: None,
            });
        }
        self.begin_namespace_commit_scoped(Some(bucket))
    }

    fn begin_namespace_commit_scoped(self: &Arc<Self>, bucket: Option<&str>) -> Arc<NamespaceCommitGuard> {
        let usage_watch = self.usage_watches.begin(bucket);
        let counted = self
            .namespace_commits
            .try_update(Ordering::AcqRel, Ordering::Acquire, |count| count.checked_add(1))
            .is_ok();
        if counted {
            self.advance_namespace_commit_generation();
        } else {
            self.namespace_commit_generation.store(u64::MAX, Ordering::Release);
        }
        Arc::new(NamespaceCommitGuard {
            ctx: Arc::clone(self),
            counted,
            _usage_watch: Some(usage_watch),
        })
    }

    fn advance_namespace_commit_generation(&self) {
        let _ = self
            .namespace_commit_generation
            .try_update(Ordering::AcqRel, Ordering::Acquire, |generation| Some(generation.saturating_add(1)));
    }

    pub(crate) fn namespace_commit_generation(&self) -> u64 {
        self.namespace_commit_generation.load(Ordering::Acquire)
    }

    /// Whether a namespace commit is still pending. The scanner publication
    /// barrier no longer consults it (an ordinary PUT shades its bucket
    /// instead); fixtures use it to drain rename tails deterministically.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn namespace_commits_pending(&self) -> bool {
        self.namespace_commits.load(Ordering::Acquire) != 0 || self.namespace_commit_generation() == u64::MAX
    }

    pub(crate) fn set_scanner_publication_state(&self, blocked: bool) {
        self.scanner_publication_state.store(
            if blocked {
                SCANNER_PUBLICATION_STATE_BLOCKED
            } else {
                SCANNER_PUBLICATION_STATE_ALLOWED
            },
            Ordering::Release,
        );
    }

    pub(crate) fn advance_data_movement_operation_epoch(&self) -> u64 {
        let (previous, result) = self.advance_data_movement_operation_epoch_only();
        if result != previous {
            let _ = self.advance_data_movement_generation();
        }
        result
    }

    pub(crate) fn advance_data_movement_operation_epoch_to_durable_generation(&self, generation: u64) -> u64 {
        let (_, result) = self.advance_data_movement_operation_epoch_only();
        self.observe_durable_data_movement_generation(generation);
        result
    }

    fn advance_data_movement_operation_epoch_only(&self) -> (u64, u64) {
        self.scanner_publication_state
            .store(SCANNER_PUBLICATION_STATE_UNKNOWN, Ordering::Release);
        let previous = self.data_movement_operation_epoch.load(Ordering::Acquire);
        let _ = self
            .data_movement_operation_epoch
            .try_update(Ordering::AcqRel, Ordering::Acquire, |epoch| Some(epoch.saturating_add(1)));
        let result = self.data_movement_operation_epoch.load(Ordering::Acquire);
        if result == u64::MAX {
            self.data_movement_operation_epoch_exhausted.store(true, Ordering::Release);
        }
        (previous, result)
    }

    /// Advance the movement generation after a durable movement transition.
    /// The generation is deliberately bounded: once it reaches `u64::MAX`,
    /// publication and generation-based waits fail closed rather than reusing
    /// an indistinguishable saturated value.
    pub(crate) fn advance_data_movement_generation(&self) -> Option<u64> {
        if self.data_movement_generation_exhausted.load(Ordering::Acquire) {
            return None;
        }
        let updated = self
            .data_movement_generation
            .try_update(Ordering::AcqRel, Ordering::Acquire, |generation| generation.checked_add(1));
        match updated {
            Ok(previous) => {
                let Some(generation) = previous.checked_add(1) else {
                    self.data_movement_generation_exhausted.store(true, Ordering::Release);
                    return None;
                };
                if generation == u64::MAX {
                    self.data_movement_generation_exhausted.store(true, Ordering::Release);
                }
                self.data_movement_generation_notify.notify_waiters();
                Some(generation)
            }
            Err(_) => {
                self.data_movement_generation_exhausted.store(true, Ordering::Release);
                None
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn set_data_movement_operation_epoch_for_test(&self, epoch: u64) {
        self.data_movement_operation_epoch.store(epoch, Ordering::Release);
        self.data_movement_operation_epoch_exhausted
            .store(epoch == u64::MAX, Ordering::Release);
        self.scanner_publication_state
            .store(SCANNER_PUBLICATION_STATE_UNKNOWN, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_namespace_commit_generation_for_test(&self, generation: u64) {
        self.namespace_commit_generation.store(generation, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn set_data_movement_generation_for_test(&self, generation: u64) {
        self.data_movement_generation.store(generation, Ordering::Release);
        self.data_movement_generation_exhausted
            .store(generation == u64::MAX, Ordering::Release);
    }

    /// Install the application-owned object-encryption resolver once.
    pub fn set_object_encryption_resolver(
        &self,
        resolver: Arc<dyn ObjectEncryptionResolver>,
    ) -> Result<(), Arc<dyn ObjectEncryptionResolver>> {
        self.object_encryption_resolver.set(resolver)
    }

    /// Return the configured object-encryption resolver, if startup installed one.
    pub fn object_encryption_resolver(&self) -> Option<&dyn ObjectEncryptionResolver> {
        self.object_encryption_resolver.get().map(Arc::as_ref)
    }

    /// Set this instance's S3 region.
    ///
    /// Write-once: panics on a second write, preserving the startup fail-fast
    /// contract of the process global it replaces.
    pub fn set_region(&self, region: Region) {
        self.region
            .set(region)
            .expect("instance region should be initialized once during startup");
    }

    /// This instance's S3 region, if it has been set.
    pub fn region(&self) -> Option<Region> {
        self.region.get().cloned()
    }

    /// Set the further regions this instance accepts as a bucket
    /// `LocationConstraint` besides its own [`Self::region`].
    ///
    /// Write-once: panics on a second write, like [`Self::set_region`].
    pub fn set_additional_regions(&self, regions: Vec<Region>) {
        self.additional_regions
            .set(regions)
            .expect("instance additional regions should be initialized once during startup");
    }

    /// The further regions this instance accepts as a bucket
    /// `LocationConstraint`; empty unless startup set some.
    pub fn additional_regions(&self) -> Vec<Region> {
        self.additional_regions.get().cloned().unwrap_or_default()
    }

    /// Set this instance's deployment id.
    ///
    /// Write-once: panics on a second write, preserving the startup fail-fast
    /// contract of the process global it replaces.
    pub fn set_deployment_id(&self, id: Uuid) {
        self.deployment_id
            .set(id)
            .expect("instance deployment id should be initialized once during startup");
    }

    /// This instance's deployment id, if it has been set.
    pub fn deployment_id(&self) -> Option<Uuid> {
        self.deployment_id.get().copied()
    }

    /// Set this instance's endpoint topology.
    ///
    /// Write-once during startup: panics on a second write, preserving the
    /// startup fail-fast contract. Live topology hot-reload uses
    /// [`Self::replace_endpoints`].
    pub fn set_endpoints(&self, endpoints: EndpointServerPools) {
        assert!(
            self.endpoints.load().is_none(),
            "instance endpoints should be initialized once during storage startup"
        );
        self.endpoints.store(Some(Arc::new(endpoints)));
    }

    /// Atomically replace this instance's endpoint topology during a live
    /// hot-reload, returning the previous topology if one was set.
    pub fn replace_endpoints(&self, endpoints: EndpointServerPools) -> Option<EndpointServerPools> {
        self.endpoints
            .swap(Some(Arc::new(endpoints)))
            .map(|prev| prev.as_ref().clone())
    }

    /// Current topology reload generation (0 at initial boot, incremented per hot-reload).
    pub fn topology_generation(&self) -> u64 {
        self.topology_generation.load(Ordering::Acquire)
    }

    /// Subscribe to monotonic topology hot-reload generation updates for this instance.
    pub fn subscribe_topology_generation(&self) -> tokio::sync::watch::Receiver<u64> {
        self.topology_generation_tx.subscribe()
    }

    /// Increment and return the new topology generation after a live hot-reload commit.
    pub(crate) fn advance_topology_generation(&self) -> u64 {
        let next = self.topology_generation.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        self.topology_generation_tx.send_if_modified(|watched| {
            if *watched < next {
                *watched = next;
                true
            } else {
                false
            }
        });
        next
    }

    pub(crate) fn sync_topology_generation_at_least(&self, min_generation: u64) -> u64 {
        let mut current = self.topology_generation.load(Ordering::Acquire);
        while current < min_generation {
            match self
                .topology_generation
                .compare_exchange_weak(current, min_generation, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.topology_generation_tx.send_if_modified(|watched| {
                        if *watched < min_generation {
                            *watched = min_generation;
                            true
                        } else {
                            false
                        }
                    });
                    return min_generation;
                }
                Err(observed) => current = observed,
            }
        }
        current
    }

    /// Publish the currently active `ECStore` generation for this instance context.
    pub(crate) fn set_live_store(&self, store: &Arc<crate::store::ECStore>) {
        let new_ptr = Arc::as_ptr(store) as usize;
        self.active_store_ptr.store(new_ptr, Ordering::Release);
        *self
            .stores()
            .live_store
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::downgrade(store);
        let mut cells = self
            .stores()
            .rebindable_store_cells
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        cells.retain(|weak_cell| {
            let Some(cell) = weak_cell.upgrade() else {
                return false;
            };
            *cell.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::clone(store);
            true
        });
    }

    pub(crate) fn register_rebindable_store_cell(&self, cell: &Arc<std::sync::RwLock<Arc<crate::store::ECStore>>>) {
        if let Some(live) = self.live_store() {
            *cell.write().unwrap_or_else(std::sync::PoisonError::into_inner) = live;
        }
        self.stores()
            .rebindable_store_cells
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .push(Arc::downgrade(cell));
    }

    pub(crate) fn active_store_ptr(&self) -> usize {
        self.active_store_ptr.load(Ordering::Acquire)
    }

    /// Cancel any previous generation's background worker token and install a
    /// fresh child token of `parent` for the newly active generation.
    pub(crate) fn rotate_generation_cancel(&self, parent: &CancellationToken) -> CancellationToken {
        let next = parent.child_token();
        let prev = self
            .active_generation_cancel
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .replace(next.clone());
        if let Some(prev) = prev {
            prev.cancel();
        }
        next
    }

    /// Resolve the currently active `ECStore` generation for this instance context,
    /// if still alive.
    pub fn live_store(&self) -> Option<Arc<crate::store::ECStore>> {
        self.stores()
            .live_store
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .upgrade()
    }

    /// Shared start-gate mutex serializing rebalance, decommission, and topology
    /// hot-reload start transitions across `ECStore` generations.
    pub(crate) fn movement_start_gate(&self) -> Arc<Mutex<()>> {
        Arc::clone(&self.movement_start_gate)
    }

    /// Record that local disk formats and disk-ID maps are initialized and ready
    /// to serve remote I/O during standby pool join.
    pub(crate) fn mark_startup_formats_ready(&self) {
        self.startup_formats_ready.store(true, Ordering::Release);
    }

    /// Whether startup disk format discovery and disk-ID prewarming have completed.
    pub fn is_startup_formats_ready(&self) -> bool {
        self.startup_formats_ready.load(Ordering::Acquire)
    }

    pub(crate) fn publish_startup_tier_commit_store(&self, store: &Arc<crate::store::ECStore>) {
        self.stores().startup_tier_commit_store.send_replace(Arc::downgrade(store));
    }

    pub(crate) async fn wait_for_startup_tier_commit_store(&self) -> Option<Arc<crate::store::ECStore>> {
        let mut store = self.stores().startup_tier_commit_store.subscribe();
        let owner = store.wait_for(|owner| owner.strong_count() != 0).await.ok()?;
        owner.upgrade()
    }

    /// Wake a standby joining node immediately after the elected writer commits `pool.bin`.
    pub fn notify_pool_join_wakeup(&self) {
        self.pool_join_wakeup.notify_one();
    }

    /// Wait until notified that `pool.bin` was committed during standby pool join.
    pub(crate) async fn wait_pool_join_wakeup(&self) {
        self.pool_join_wakeup.notified().await;
    }

    /// Pin this instance's published endpoint topology, if it has been set.
    pub fn endpoint_snapshot(&self) -> Option<Arc<EndpointServerPools>> {
        self.endpoints.load_full()
    }

    /// This instance's endpoint topology, if it has been set.
    pub fn endpoints(&self) -> Option<EndpointServerPools> {
        self.endpoint_snapshot().map(|eps| eps.as_ref().clone())
    }

    /// Keep one authority identity across complete local registry reinitializations.
    /// Changing the instance or crossing the local/RPC mode boundary is forbidden.
    pub(crate) fn bind_multipart_proof_topology(
        &self,
        endpoints: &EndpointServerPools,
    ) -> crate::disk::error::Result<ProofVerificationContext> {
        // Registry vectors are indexed by pool_idx. Validate every index before
        // adding endpoint permissions or allowing a caller to clear the registry.
        if endpoints.as_ref().iter().enumerate().any(|(pool, entry)| {
            entry
                .endpoints
                .as_ref()
                .iter()
                .any(|endpoint| usize::try_from(endpoint.pool_idx).ok() != Some(pool))
        }) {
            return Err(crate::disk::error::DiskError::InconsistentDisk);
        }
        let (identity, authority) = ProofVerificationContext::for_topology(endpoints)?;
        let mut guard = self.multipart_proof_topology.write();
        if let Some((stored_id, stored_auth)) = guard.as_ref() {
            if *stored_id != identity {
                stored_auth.register_topology(&authority)?;
            }
            return Ok(stored_auth.clone());
        }
        *guard = Some((identity, authority.clone()));
        Ok(authority)
    }

    /// Atomically replace the multipart proof topology's active endpoint set
    /// during a committed live hot-reload (supporting both local endpoint pruning
    /// and explicit `Local` <-> `RpcOnly` authority-kind transitions while failing
    /// closed on any genuine `replace_topology` inconsistency).
    pub(crate) fn replace_multipart_proof_topology(
        &self,
        endpoints: &EndpointServerPools,
    ) -> crate::disk::error::Result<ProofVerificationContext> {
        if endpoints.as_ref().iter().enumerate().any(|(pool, entry)| {
            entry
                .endpoints
                .as_ref()
                .iter()
                .any(|endpoint| usize::try_from(endpoint.pool_idx).ok() != Some(pool))
        }) {
            return Err(crate::disk::error::DiskError::InconsistentDisk);
        }
        let (identity, authority) = ProofVerificationContext::for_topology(endpoints)?;
        let mut guard = self.multipart_proof_topology.write();
        if let Some((stored_id, stored_auth)) = guard.as_mut() {
            if stored_auth.is_authority_kind_transition(&authority) {
                *guard = Some((identity, authority.clone()));
                return Ok(authority);
            }
            stored_auth.replace_topology(&authority)?;
            *stored_id = identity;
            return Ok(stored_auth.clone());
        }
        *guard = Some((identity, authority.clone()));
        Ok(authority)
    }

    /// Temporarily register receiver-verified local `host:port` identities staged
    /// during a live Path->URL promotion or topology reload window.
    ///
    /// Dropping the returned RAII guard decrements the reference count and removes
    /// any alias once no staging scope retains it.
    pub fn register_staged_local_identities(&self, identities: impl IntoIterator<Item = String>) -> StagedLocalIdentitiesGuard {
        let mut registered = Vec::new();
        let mut guard = self.staged_local_identities.write();
        for raw in identities {
            if let Some(canonical) = canonicalize_authority_host_port(&raw) {
                *guard.entry(canonical.clone()).or_insert(0) += 1;
                registered.push(canonical);
            }
        }
        StagedLocalIdentitiesGuard {
            registry: Arc::clone(&self.staged_local_identities),
            identities: registered,
        }
    }

    /// Return whether `(host, port)` matches a receiver-verified local identity for
    /// this instance:
    /// 1. An active local URL endpoint in `self.endpoints()` (or fallback global endpoints);
    /// 2. An explicitly staged local promotion identity in `self.staged_local_identities`;
    /// 3. An explicit non-wildcard `RUSTFS_LOCAL_ENDPOINT_HOST` paired with `local_port`;
    /// 4. A non-wildcard `global_local_node_name` matching `(host, port)`;
    /// 5. Only when this instance has no explicit local URL endpoints yet (Path-only /
    ///    wildcard bootstrap promotion window): a verified local interface IP
    ///    (`rustfs_utils::is_local_ip`) or this host's OS hostname (`localhost` / `hostname`)
    ///    paired with `local_port`.
    pub fn matches_verified_local_authority(&self, host: &str, port: u16, local_port: u16) -> bool {
        let Some(canonical) = format_canonical_host_port(host, port) else {
            return false;
        };

        let endpoints = self.endpoints().or_else(crate::runtime::sources::endpoint_pools);
        let mut has_explicit_local_url_endpoints = false;
        if let Some(ref pools) = endpoints {
            for pool in pools.as_ref() {
                for ep in pool.endpoints.as_ref() {
                    if ep.is_local {
                        let hp = ep.host_port();
                        if !hp.is_empty() {
                            has_explicit_local_url_endpoints = true;
                            if canonicalize_authority_host_port(&hp).as_deref() == Some(canonical.as_str()) {
                                return true;
                            }
                        }
                    }
                }
            }
        }

        if self
            .staged_local_identities
            .read()
            .get(&canonical)
            .is_some_and(|&count| count > 0)
        {
            return true;
        }

        if port == local_port
            && let Ok(explicit_host) = std::env::var(rustfs_config::ENV_LOCAL_ENDPOINT_HOST)
        {
            let trimmed = explicit_host.trim();
            if !trimmed.is_empty()
                && !is_unspecified_host_literal(trimmed)
                && format_canonical_host_port(trimmed, local_port).as_deref() == Some(canonical.as_str())
            {
                return true;
            }
        }

        if let Some(local_node_name) = rustfs_common::try_get_global_local_node_name()
            && !is_wildcard_node_name(&local_node_name)
            && canonicalize_authority_host_port(&local_node_name).as_deref() == Some(canonical.as_str())
        {
            return true;
        }

        // Only fall back to OS local interface IPs / OS hostname when this instance has
        // no explicit local URL endpoints (e.g. Path-only single-node serving Path->URL
        // promotion probes before cutover, or wildcard-bound bootstrap without URL endpoints).
        if !has_explicit_local_url_endpoints && port == local_port {
            let trimmed_host = host.trim().trim_start_matches('[').trim_end_matches(']');
            if let Ok(ip) = trimmed_host.parse::<std::net::IpAddr>() {
                return !ip.is_unspecified() && rustfs_utils::is_local_ip(&ip);
            }
            let lower = trimmed_host.to_ascii_lowercase();
            if local_os_hostnames().contains(lower.as_str()) {
                return true;
            }
        }

        false
    }

    pub(crate) fn multipart_proof_verification_context(&self) -> ProofVerificationContext {
        self.multipart_proof_topology
            .read()
            .as_ref()
            .map(|(_, authority)| authority.clone())
            .unwrap_or_default()
    }

    /// This instance's tier configuration manager, materializing it on first
    /// access. Shared for the lifetime of the instance.
    pub fn tier_config_mgr(&self) -> Arc<RwLock<TierConfigMgr>> {
        self.tier_config_mgr.get_or_init(TierConfigMgr::new).clone()
    }

    /// This instance's event notifier, materializing it on first access.
    /// Shared for the lifetime of the instance.
    pub fn event_notifier(&self) -> Arc<RwLock<EventNotifier>> {
        self.event_notifier.get_or_init(EventNotifier::new).clone()
    }

    /// This instance's lifecycle expiry state, materializing it on first
    /// access. Shared for the lifetime of the instance.
    pub fn expiry_state(&self) -> Arc<RwLock<ExpiryState>> {
        self.expiry_state.get_or_init(ExpiryState::new).clone()
    }

    /// This instance's lifecycle transition state, materializing it on first
    /// access. Shared for the lifetime of the instance.
    pub fn transition_state(&self) -> Arc<TransitionState> {
        self.transition_state.get_or_init(TransitionState::new).clone()
    }

    /// Initialize this instance's bucket bandwidth monitor with the cluster
    /// node count. Returns `false` if it was already initialized (the caller
    /// logs; matches the process global's ignore-and-warn behavior).
    pub fn init_bucket_monitor(&self, num_nodes: u64) -> bool {
        if self.bucket_monitor.load().is_some() {
            return false;
        }
        self.bucket_monitor.store(Some(Monitor::new(num_nodes)));
        true
    }

    /// Atomically replace this instance's bucket bandwidth monitor for a live
    /// topology reload with an updated node count, preserving configured bucket
    /// bandwidth limits.
    pub fn replace_bucket_monitor(&self, num_nodes: u64) {
        let normalized = num_nodes.max(1);
        if let Some(existing) = self.bucket_monitor.load_full() {
            if existing.node_count == normalized {
                return;
            }
            self.bucket_monitor.store(Some(existing.with_inherited_limits(normalized)));
        } else {
            self.bucket_monitor.store(Some(Monitor::new(normalized)));
        }
    }

    /// This instance's bucket bandwidth monitor, if it has been initialized.
    pub fn bucket_monitor(&self) -> Option<Arc<Monitor>> {
        self.bucket_monitor.load_full()
    }

    /// This instance's background replication stats, if initialized.
    pub fn replication_stats(&self) -> Option<Arc<ReplicationStats>> {
        self.replication_stats.get().cloned()
    }

    /// This instance's background replication pool, if initialized.
    pub fn replication_pool(&self) -> Option<Arc<DynReplicationPool>> {
        self.replication_pool.get().cloned()
    }

    /// Whether background replication has been initialized for this instance.
    pub fn replication_initialized(&self) -> bool {
        self.replication_stats.get().is_some() && self.replication_pool.get().is_some()
    }

    /// The replication stats cell, for the async `init_background_replication`
    /// owner to `get_or_init`. Exposed to the replication module only.
    pub(crate) fn replication_stats_cell(&self) -> &OnceCell<Arc<ReplicationStats>> {
        &self.replication_stats
    }

    /// The replication pool cell, for the async `init_background_replication`
    /// owner to `get_or_init`. Exposed to the replication module only.
    pub(crate) fn replication_pool_cell(&self) -> &OnceCell<Arc<DynReplicationPool>> {
        &self.replication_pool
    }

    /// Handle to this instance's local path→disk map.
    pub(crate) fn local_disk_map(&self) -> Arc<RwLock<HashMap<String, Option<DiskStore>>>> {
        self.local_disk_map.clone()
    }

    /// Snapshot the boot-time disk registry before a store is published.
    /// Missing local drives remain explicit so startup receipts cannot treat
    /// an available subset as the complete instance inventory.
    pub async fn local_disk_inventory(&self) -> Vec<Option<DiskStore>> {
        self.local_disk_map.read().await.values().cloned().collect()
    }

    /// Handle to this instance's local disk-id→endpoint map.
    pub(crate) fn local_disk_id_map(&self) -> Arc<RwLock<HashMap<Uuid, String>>> {
        self.local_disk_id_map.clone()
    }

    /// Handle to this instance's local pool/set/drive layout.
    pub(crate) fn local_disk_set_drives(&self) -> Arc<RwLock<TypeLocalDiskSetDrives>> {
        self.local_disk_set_drives.clone()
    }

    /// Set this instance's bucket metadata system. Replaces any existing
    /// value so test fixtures that share the bootstrap context can
    /// reinitialize with their own store. Returns `true` if this is the
    /// first initialization (no previous value existed).
    pub fn init_bucket_metadata_sys(&self, sys: Arc<RwLock<BucketMetadataSys>>) -> bool {
        let mut guard = self
            .stores()
            .bucket_metadata_sys
            .lock()
            .expect("bucket_metadata_sys lock poisoned");
        let is_first = guard.is_none();
        *guard = Some(sys);
        *self
            .stores()
            .bucket_metadata_store_cell
            .lock()
            .expect("bucket_metadata_store_cell lock poisoned") = None;
        is_first
    }

    pub(crate) fn init_bucket_metadata_sys_with_store_cell(
        &self,
        sys: Arc<RwLock<BucketMetadataSys>>,
        store_cell: Arc<std::sync::RwLock<std::sync::Weak<crate::store::ECStore>>>,
    ) -> bool {
        let mut guard = self
            .stores()
            .bucket_metadata_sys
            .lock()
            .expect("bucket_metadata_sys lock poisoned");
        let is_first = guard.is_none();
        *guard = Some(sys);
        *self
            .stores()
            .bucket_metadata_store_cell
            .lock()
            .expect("bucket_metadata_store_cell lock poisoned") = Some(store_cell);
        is_first
    }

    /// This instance's bucket metadata system, if initialized.
    pub fn bucket_metadata_sys(&self) -> Option<Arc<RwLock<BucketMetadataSys>>> {
        self.stores()
            .bucket_metadata_sys
            .lock()
            .expect("bucket_metadata_sys lock poisoned")
            .clone()
    }

    /// Claim one-shot ownership of spawning the distributed bucket metadata
    /// refresh loop for this instance. Returns `true` only on the first call.
    pub(crate) fn claim_bucket_metadata_refresh_loop(&self) -> bool {
        self.bucket_metadata_refresh_started
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Rebind this instance's bucket metadata system to a newly hot-reloaded
    /// `ECStore` generation wait-free without contending on outer async
    /// `BucketMetadataSys` read/write locks.
    pub fn rebind_bucket_metadata_store_sync(&self, store: &Arc<crate::store::ECStore>) {
        if let Some(cell) = self
            .stores()
            .bucket_metadata_store_cell
            .lock()
            .expect("bucket_metadata_store_cell lock poisoned")
            .clone()
        {
            *cell.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::downgrade(store);
            return;
        }
        if let Some(sys) = self.bucket_metadata_sys()
            && let Ok(guard) = sys.try_read()
        {
            guard.rebind_store(store.clone());
        }
    }

    /// Async-compatible wrapper around [`Self::rebind_bucket_metadata_store_sync`].
    pub async fn rebind_bucket_metadata_store(&self, store: Arc<crate::store::ECStore>) {
        if let Some(cell) = self
            .stores()
            .bucket_metadata_store_cell
            .lock()
            .expect("bucket_metadata_store_cell lock poisoned")
            .clone()
        {
            *cell.write().unwrap_or_else(std::sync::PoisonError::into_inner) = Arc::downgrade(&store);
            return;
        }
        if let Some(sys) = self.bucket_metadata_sys() {
            sys.read().await.rebind_store(store);
        }
    }

    /// Remove the `BucketMetadataSys` when its backing `ECStore` is gone.
    pub fn clear_bucket_metadata_sys_if_stale(&self) {
        let mut guard = self
            .stores()
            .bucket_metadata_sys
            .lock()
            .expect("bucket_metadata_sys lock poisoned");
        if let Some(sys) = guard.as_ref() {
            let cell_opt = self
                .stores()
                .bucket_metadata_store_cell
                .lock()
                .expect("bucket_metadata_store_cell lock poisoned")
                .clone();
            let is_stale = if let Some(cell) = cell_opt {
                cell.read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .upgrade()
                    .is_none()
            } else {
                match sys.try_read() {
                    Ok(s) => s.is_store_stale(),
                    Err(_) => false,
                }
            };
            if is_stale {
                *guard = None;
                *self
                    .stores()
                    .bucket_metadata_store_cell
                    .lock()
                    .expect("bucket_metadata_store_cell lock poisoned") = None;
            }
        }
    }

    /// Set this instance's background-services cancellation token (once).
    pub fn init_background_cancel_token(&self, token: CancellationToken) -> Result<(), CancellationToken> {
        self.background_cancel_token.set(token)
    }

    /// This instance's background-services cancellation token, if initialized.
    pub fn background_cancel_token(&self) -> Option<CancellationToken> {
        self.background_cancel_token.get().cloned()
    }

    pub(crate) fn bind_background_cancel_token(&self, token: CancellationToken) -> CancellationToken {
        self.background_cancel_token.get_or_init(|| token).clone()
    }

    pub(crate) fn delete_recovery_hints(&self) -> &DeleteRecoveryHints {
        &self.delete_recovery_hints
    }

    pub(crate) fn mark_tier_delete_journal_recovery_started(&self, store_id: Uuid) -> bool {
        #[cfg(test)]
        if self.suppress_tier_delete_journal_recovery {
            return false;
        }
        self.tier_delete_journal_recovery_stores
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(store_id)
    }

    #[cfg(test)]
    pub(crate) fn suppress_tier_delete_journal_recovery_for_test(&mut self) {
        self.suppress_tier_delete_journal_recovery = true;
    }

    pub(crate) fn mark_transition_transaction_recovery_started(&self, store_id: Uuid) -> bool {
        self.transition_transaction_recovery_stores
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(store_id)
    }

    pub(crate) fn wake_tier_delete_journal_recovery(&self) {
        self.tier_delete_journal_recovery_wakeup.notify_one();
    }

    pub(crate) async fn wait_for_tier_delete_journal_recovery(&self) {
        self.tier_delete_journal_recovery_wakeup.notified().await;
    }

    /// Update this instance's erasure setup type.
    pub async fn update_erasure_type(&self, setup_type: SetupType) {
        *self.erasure_kind.write().await = setup_type;
    }

    /// Whether this instance uses erasure coding.
    ///
    /// True for both single-node ([`SetupType::Erasure`]) and distributed
    /// ([`SetupType::DistErasure`]) erasure setups, matching the original
    /// `update_erasure_type` derivation where `DistErasure` implied
    /// `is_erasure == true`.
    pub async fn is_erasure(&self) -> bool {
        matches!(*self.erasure_kind.read().await, SetupType::Erasure | SetupType::DistErasure)
    }

    /// Whether this instance uses distributed erasure coding.
    pub async fn is_dist_erasure(&self) -> bool {
        *self.erasure_kind.read().await == SetupType::DistErasure
    }

    /// Whether this instance uses single-drive erasure coding.
    pub async fn is_erasure_sd(&self) -> bool {
        *self.erasure_kind.read().await == SetupType::ErasureSD
    }
}

impl Default for InstanceContext {
    fn default() -> Self {
        Self::new()
    }
}

// Manual Debug: service handles (e.g. the tier config manager) are not Debug,
// so summarize their materialization state rather than their contents.
impl std::fmt::Debug for InstanceContext {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("InstanceContext")
            .field("erasure_kind", &self.erasure_kind)
            .field("region", &self.region)
            .field("deployment_id", &self.deployment_id)
            .field("endpoints", &self.endpoints)
            .field("tier_config_mgr_set", &self.tier_config_mgr.get().is_some())
            .field("event_notifier_set", &self.event_notifier.get().is_some())
            .field("expiry_state_set", &self.expiry_state.get().is_some())
            .field("transition_state_set", &self.transition_state.get().is_some())
            .field("bucket_monitor_set", &self.bucket_monitor.load().is_some())
            .field(
                "bucket_metadata_sys_set",
                &self.stores().bucket_metadata_sys.lock().map(|g| g.is_some()).unwrap_or(false),
            )
            .field("replication_stats_set", &self.replication_stats.get().is_some())
            .field("replication_pool_set", &self.replication_pool.get().is_some())
            .field("background_cancel_token_set", &self.background_cancel_token.get().is_some())
            .field(
                "tier_delete_journal_recovery_store_count",
                &self
                    .tier_delete_journal_recovery_stores
                    .lock()
                    .map_or(0, |stores| stores.len()),
            )
            .field(
                "transition_transaction_recovery_store_count",
                &self
                    .transition_transaction_recovery_stores
                    .lock()
                    .map_or(0, |stores| stores.len()),
            )
            .finish_non_exhaustive()
    }
}

/// RAII guard that revokes staged local promotion identities on drop.
pub struct StagedLocalIdentitiesGuard {
    registry: Arc<parking_lot::RwLock<HashMap<String, usize>>>,
    identities: Vec<String>,
}

impl Drop for StagedLocalIdentitiesGuard {
    fn drop(&mut self) {
        let mut guard = self.registry.write();
        for identity in &self.identities {
            if let Some(count) = guard.get_mut(identity) {
                if *count <= 1 {
                    guard.remove(identity);
                } else {
                    *count -= 1;
                }
            }
        }
    }
}

fn format_canonical_host_port(host: &str, port: u16) -> Option<String> {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    if trimmed.is_empty() {
        return None;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.contains(':') {
        Some(format!("[{lower}]:{port}"))
    } else {
        Some(format!("{lower}:{port}"))
    }
}

fn canonicalize_authority_host_port(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    let auth = trimmed.parse::<http::uri::Authority>().ok()?;
    let port = auth.port_u16()?;
    format_canonical_host_port(auth.host(), port)
}

fn is_unspecified_host_literal(host: &str) -> bool {
    let trimmed = host.trim().trim_start_matches('[').trim_end_matches(']');
    trimmed.is_empty() || trimmed.parse::<std::net::IpAddr>().is_ok_and(|ip| ip.is_unspecified())
}

fn is_wildcard_node_name(node_name: &str) -> bool {
    if node_name.starts_with(":::") {
        return true;
    }
    if let Ok(sock) = node_name.parse::<std::net::SocketAddr>() {
        return sock.ip().is_unspecified();
    }
    false
}

fn local_os_hostnames() -> &'static HashSet<String> {
    static HOSTNAMES: OnceLock<HashSet<String>> = OnceLock::new();
    HOSTNAMES.get_or_init(|| {
        let mut set = HashSet::new();
        set.insert("localhost".to_owned());
        if let Ok(os_name) = hostname::get()
            && let Some(name) = os_name.to_str()
        {
            let lower = name.trim().to_ascii_lowercase();
            if !lower.is_empty() {
                if let Some((short, _)) = lower.split_once('.')
                    && !short.is_empty()
                {
                    set.insert(short.to_owned());
                }
                set.insert(lower);
            }
        }
        set
    })
}

/// Process-level bootstrap instance context.
///
/// Storage startup writes erasure state before any `ECStore` exists (see
/// `init_startup_storage_foundation`), so the context must exist ahead of the
/// object graph. `ECStore::new` adopts this same `Arc` via [`bootstrap_ctx`],
/// guaranteeing that startup writes and post-construction reads share one cell.
static BOOTSTRAP_CTX: OnceLock<Arc<InstanceContext>> = OnceLock::new();

/// Return the process-level bootstrap instance context, creating it on first
/// access.
///
/// This is the single-instance default that the legacy free-function facade
/// falls back to before an `ECStore` is published, and the `Arc` that
/// `ECStore::new` adopts as its own `ctx`.
pub fn bootstrap_ctx() -> Arc<InstanceContext> {
    BOOTSTRAP_CTX
        .get_or_init(|| Arc::new(InstanceContext::with_lock_manager(get_global_lock_manager())))
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn list_read_budget_weights_and_clamps_fanout() {
        let budget = ListReadBudget::new(8);
        let first = budget.acquire(3).await.expect("first walk").expect("bounded grant");
        assert_eq!(budget.permits.available_permits(), 5);
        let mut blocked = std::pin::pin!(budget.acquire(6));
        assert!(futures::poll!(&mut blocked).is_pending());
        drop(first);
        let second = blocked.await.expect("queued walk").expect("bounded grant");
        assert_eq!(budget.permits.available_permits(), 2);
        drop(second);
        let oversized = budget
            .acquire(usize::MAX)
            .await
            .expect("oversized walk")
            .expect("bounded grant");
        assert_eq!(budget.permits.available_permits(), 0);
        drop(oversized);
        assert_eq!(budget.permits.available_permits(), 8);
    }

    #[tokio::test]
    async fn list_read_budget_zero_preserves_unbounded_configuration() {
        let ctx = InstanceContext::new();
        assert_eq!(ctx.list_read_budget_has_capacity(1), None);
        ctx.list_read_budget.set(ListReadBudget::new(0)).expect("fresh context");
        assert!(
            ctx.acquire_list_read_budget(usize::MAX)
                .await
                .expect("disabled budget")
                .is_none()
        );
        assert_eq!(ctx.list_read_budget_has_capacity(usize::MAX), Some(true));
    }

    #[tokio::test]
    async fn list_read_budget_cancelled_waiter_returns_partial_grant() {
        let budget = ListReadBudget::new(4);
        let held = budget.acquire(3).await.expect("first walk");
        {
            let mut waiter = std::pin::pin!(budget.acquire(4));
            assert!(futures::poll!(&mut waiter).is_pending());
        }
        assert_eq!(budget.permits.available_permits(), 1);
        drop(held);
        assert!(budget.acquire(4).await.expect("next walk").is_some());
    }

    #[tokio::test]
    async fn list_read_budget_shared_grant_survives_parent_drop() {
        let budget = ListReadBudget::new(4);
        let parent = budget.acquire(4).await.expect("first walk").expect("bounded grant");
        let producer = parent.clone();
        drop(parent);
        assert_eq!(budget.permits.available_permits(), 0);
        drop(producer);
        assert_eq!(budget.permits.available_permits(), 4);
    }

    #[tokio::test]
    async fn list_read_budget_is_shared_by_context_and_isolated_between_instances() {
        let first = Arc::new(InstanceContext::new());
        first.list_read_budget.set(ListReadBudget::new(4)).expect("fresh context");
        let same = first.clone();
        let other = InstanceContext::new();
        other.list_read_budget.set(ListReadBudget::new(4)).expect("fresh context");
        let held = first.acquire_list_read_budget(4).await.expect("first context");
        assert_eq!(same.list_read_budget_has_capacity(4), Some(false));
        assert_eq!(other.list_read_budget_has_capacity(4), Some(true));
        let mut waiter = std::pin::pin!(same.acquire_list_read_budget(1));
        assert!(futures::poll!(&mut waiter).is_pending());
        assert!(
            other
                .acquire_list_read_budget(4)
                .await
                .expect("independent context")
                .is_some()
        );
        drop(held);
        assert!(waiter.await.expect("shared context resumed").is_some());
        assert_eq!(same.list_read_budget_has_capacity(4), Some(true));
    }

    #[tokio::test]
    async fn list_read_budget_reports_capacity_for_the_requested_fanout() {
        let ctx = InstanceContext::new();
        ctx.list_read_budget.set(ListReadBudget::new(64)).expect("fresh context");
        let held = ctx.acquire_list_read_budget(48).await.expect("first walk");
        assert_eq!(ctx.list_read_budget_has_capacity(16), Some(true));
        assert_eq!(ctx.list_read_budget_has_capacity(48), Some(false));
        drop(held);
        assert_eq!(ctx.list_read_budget_has_capacity(48), Some(true));
    }

    #[test]
    fn list_read_budget_extreme_configuration_is_bounded_without_panicking() {
        let budget = ListReadBudget::new(usize::MAX);
        assert!(budget.capacity <= Semaphore::MAX_PERMITS);
        assert!(u32::try_from(budget.capacity).is_ok());
    }

    #[test]
    fn decommission_count_ledger_bounds_retained_entries() {
        let mut ledger = super::DecommissionCountLedger::default();
        for index in 0..1024 {
            assert!(ledger.admit("bucket", &format!("key-{index}"), (None, false), false));
        }
        assert!(!ledger.admit("bucket", "overflow", (None, false), false));
        assert_eq!(ledger.retained.len(), 1024);
        // An uncounted retained version can still be counted after cleanup.
        assert!(ledger.admit("bucket", "overflow", (None, false), true));
        assert!(!ledger.admit("bucket", "key-0", (None, false), true));
        assert!(ledger.admit("bucket", "next", (None, false), false));
        assert!(!ledger.admit("bucket", "next", (None, false), false));
        assert_eq!(ledger.retained.len(), 1024);
    }

    #[test]
    fn decommission_count_ledger_bounds_retained_key_bytes() {
        let mut ledger = super::DecommissionCountLedger::default();
        let bucket = "b".repeat(63);
        let object_prefix = "x".repeat(1020);
        let mut admitted = 0;
        for index in 0..1024 {
            admitted += usize::from(ledger.admit(&bucket, &format!("{object_prefix}{index:04}"), (None, false), false));
        }
        assert!(admitted > 0 && admitted < 1024);
        assert!(ledger.retained.iter().map(|(b, o, _, _)| b.len() + o.len()).sum::<usize>() <= 1024 * 1024);
        // Removal releases the byte reservation as well as the entry slot.
        assert!(!ledger.admit(&bucket, &format!("{object_prefix}0000"), (None, false), true));
        assert!(ledger.admit(&bucket, &format!("{object_prefix}1024"), (None, false), false));
    }

    #[test]
    fn namespace_commit_guards_are_instance_local_and_count_until_last_owner() {
        let first = Arc::new(InstanceContext::new());
        let other = Arc::new(InstanceContext::new());
        first.set_scanner_publication_state(false);
        other.set_scanner_publication_state(false);
        assert!(first.scanner_publication_state_allowed());
        let one = first.begin_namespace_commit();
        let shared_owner = Arc::clone(&one);
        let two = first.begin_namespace_commit();
        assert!(first.namespace_commits_pending());
        assert!(first.scanner_publication_state_allowed(), "pending writes must not block scan admission");
        assert_eq!(first.namespace_commit_generation(), 2);
        assert!(!other.namespace_commits_pending());
        assert_eq!(other.namespace_commit_generation(), 0);
        assert!(other.scanner_publication_state_allowed());
        drop(one);
        assert_eq!(first.namespace_commit_generation(), 2);
        drop(shared_owner);
        assert!(first.namespace_commits_pending());
        assert_eq!(first.namespace_commit_generation(), 3);
        drop(two);
        assert!(!first.namespace_commits_pending());
        assert_eq!(first.namespace_commit_generation(), 4);
        assert!(first.scanner_publication_state_allowed());
    }

    #[test]
    fn namespace_commit_counter_exhaustion_keeps_publication_blocked() {
        for (count, generation) in [(0, u64::MAX - 1), (u64::MAX, 0)] {
            let ctx = Arc::new(InstanceContext::new());
            ctx.set_scanner_publication_state(false);
            ctx.namespace_commits.store(count, Ordering::Release);
            ctx.namespace_commit_generation.store(generation, Ordering::Release);
            let guard = ctx.begin_namespace_commit();
            assert!(ctx.namespace_commits_pending());
            assert_eq!(ctx.namespace_commit_generation(), u64::MAX);
            drop(guard);
            assert!(ctx.namespace_commits_pending());
            assert_eq!(ctx.namespace_commit_generation(), u64::MAX);
            assert_eq!(ctx.namespace_commits.load(Ordering::Acquire), count);
        }
    }

    #[test]
    fn meta_bucket_namespace_commits_do_not_advance_scanner_generation() {
        let ctx = Arc::new(InstanceContext::new());
        let owner = Uuid::new_v4();
        let incarnation = Uuid::new_v4();
        let watch = ctx
            .usage_watches
            .observe(
                owner,
                &crate::runtime::usage_watch::ScannerUsageWatchRequest {
                    bucket: "user-bucket".to_string(),
                    bucket_incarnation: incarnation,
                    session_id: None,
                    watch_id: None,
                    release: false,
                },
            )
            .expect("user bucket watch installs");

        for meta_bucket in [crate::disk::RUSTFS_META_BUCKET, ".rustfs.sys/buckets/user-bucket"] {
            let guard = ctx.begin_namespace_commit_for_bucket(meta_bucket);
            assert!(!ctx.namespace_commits_pending(), "{meta_bucket} must stay uncounted");
            assert_eq!(ctx.namespace_commit_generation(), 0, "{meta_bucket} must not bump generation");
            drop(guard);
            assert_eq!(ctx.namespace_commit_generation(), 0, "{meta_bucket} drop must not bump generation");
        }

        let after_meta = ctx
            .usage_watches
            .observe(
                owner,
                &crate::runtime::usage_watch::ScannerUsageWatchRequest {
                    bucket: "user-bucket".to_string(),
                    bucket_incarnation: incarnation,
                    session_id: Some(watch.session_id),
                    watch_id: Some(watch.watch_id),
                    release: false,
                },
            )
            .expect("meta-bucket commits must not invalidate user watches");
        assert_eq!(after_meta.revision, watch.revision);

        let user_guard = ctx.begin_namespace_commit_for_bucket("user-bucket");
        assert!(ctx.namespace_commits_pending());
        assert_eq!(ctx.namespace_commit_generation(), 1);
        drop(user_guard);
        assert!(!ctx.namespace_commits_pending());
        assert_eq!(ctx.namespace_commit_generation(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn scanner_lease_generations_remain_bound_until_expiry() {
        let ctx = Arc::new(InstanceContext::new());
        let token = Uuid::new_v4();
        let gate = ctx.data_movement_operation_gate();
        let permit = gate.clone().read_owned().await;
        assert!(
            ctx.install_scanner_publication_lease(
                token,
                Instant::now() + SCANNER_PUBLICATION_LEASE_TTL,
                7,
                Some(11),
                ScannerPublicationLeasePurpose::Authoritative,
                permit,
            )
            .await
        );
        drop(ctx.begin_namespace_commit());
        assert_eq!(ctx.namespace_commit_generation(), 2);
        assert_eq!(
            ctx.scanner_publication_lease_generations(token).await,
            Some((7, Some(11), ScannerPublicationLeasePurpose::Authoritative))
        );
        assert!(gate.clone().try_write_owned().is_err(), "lookup must retain the stored permit");
        tokio::time::advance(SCANNER_PUBLICATION_LEASE_TTL).await;
        assert_eq!(ctx.scanner_publication_lease_generations(token).await, None);
        assert!(!ctx.remove_scanner_publication_lease(token).await);
        assert!(gate.try_write_owned().is_ok(), "expiry releases the stored permit");
    }

    // The SetupType inputs must derive the exact (is_erasure,
    // is_dist_erasure, is_erasure_sd) triples that the original three
    // process-global erasure bools produced via update_erasure_type().
    #[tokio::test]
    async fn erasure_predicates_match_legacy_derivation() {
        let cases = [
            // (input, is_erasure, is_dist_erasure, is_erasure_sd)
            (SetupType::Unknown, false, false, false),
            (SetupType::FS, false, false, false),
            (SetupType::Erasure, true, false, false),
            // DistErasure implies is_erasure == true (legacy global.rs:267-269).
            (SetupType::DistErasure, true, true, false),
            (SetupType::ErasureSD, false, false, true),
        ];

        for (input, want_erasure, want_dist, want_sd) in cases {
            let ctx = InstanceContext::new();
            ctx.update_erasure_type(input.clone()).await;
            assert_eq!(ctx.is_erasure().await, want_erasure, "is_erasure for {input:?}");
            assert_eq!(ctx.is_dist_erasure().await, want_dist, "is_dist_erasure for {input:?}");
            assert_eq!(ctx.is_erasure_sd().await, want_sd, "is_erasure_sd for {input:?}");
        }
    }

    // A detached mutation keeps running after its caller is dropped, and
    // shutdown waits for it instead of tearing it down mid-way.
    #[tokio::test]
    async fn detached_mutation_outlives_dropped_caller_and_is_awaited() {
        let ctx = InstanceContext::new();
        let finished = Arc::new(AtomicBool::new(false));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let mut caller = Box::pin(ctx.run_detached_mutation({
            let finished = Arc::clone(&finished);
            async move {
                let _ = release_rx.await;
                finished.store(true, Ordering::Release);
            }
        }));
        assert!(futures::poll!(caller.as_mut()).is_pending());
        drop(caller);
        assert_eq!(ctx.detached_mutation_count(), 1, "dropping the caller must not cancel the mutation");

        assert!(
            !ctx.wait_for_detached_mutations(std::time::Duration::from_millis(50)).await,
            "the wait must report a mutation that is still running"
        );
        release_tx.send(()).expect("the detached mutation should still be waiting");
        assert!(ctx.wait_for_detached_mutations(std::time::Duration::from_secs(5)).await);
        assert!(finished.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn detached_mutations_keep_operation_and_guards_after_caller_drops() {
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, current_s3_http_operation_name, with_s3_http_operation_context,
        };

        let mut request = S3HttpRequestGuard::new("DELETE");
        let operation = request.in_scope(|| {
            rustfs_io_metrics::s3_http_metrics::observe_s3_http_operation(rustfs_s3_ops::S3Operation::DeleteObject);
            current_s3_http_operation_context().expect("delete operation was captured")
        });
        for parent in [Some(operation), None] {
            let ctx = InstanceContext::new();
            let gate = Arc::new(RwLock::new(()));
            let guard = gate.clone().read_owned().await;
            let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let (result_tx, result_rx) = tokio::sync::oneshot::channel();
            let expected = parent.map(|_| "s3:DeleteObject");
            let mut caller = Box::pin(with_s3_http_operation_context(
                parent,
                ctx.run_detached_mutation(async move {
                    release_rx.await.expect("release detached mutation");
                    result_tx
                        .send(current_s3_http_operation_name())
                        .expect("report detached operation");
                    drop(guard);
                }),
            ));
            assert!(futures::poll!(caller.as_mut()).is_pending());
            drop(caller);
            assert_eq!(current_s3_http_operation_name(), None, "parent scope was restored");
            assert_eq!(ctx.detached_mutation_count(), 1);
            assert!(gate.try_write().is_err(), "mutation retains the owned guard after caller cancellation");
            release_tx.send(()).expect("detached mutation is still alive");
            assert_eq!(result_rx.await.expect("detached operation result"), expected);
            assert!(ctx.wait_for_detached_mutations(std::time::Duration::from_secs(5)).await);
            assert!(gate.try_write().is_ok(), "completion releases the mutation guard");
        }
    }

    #[tokio::test]
    async fn detached_mutation_captures_operation_when_polled_and_keeps_results() {
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, current_s3_http_operation_name, observe_s3_http_operation,
            with_s3_http_operation_context,
        };

        let mut request = S3HttpRequestGuard::new("PUT");
        let operation = request.in_scope(|| {
            observe_s3_http_operation(rustfs_s3_ops::S3Operation::PutObject);
            current_s3_http_operation_context().expect("PUT operation context")
        });
        let ctx = InstanceContext::new();
        let mutation = ctx.run_detached_mutation(async { (current_s3_http_operation_name(), Err::<(), _>("mutation failure")) });
        let result = with_s3_http_operation_context(Some(operation), mutation)
            .await
            .expect("mutation task completes");
        assert_eq!(result, (Some("s3:PutObject"), Err("mutation failure")));
        assert_eq!(current_s3_http_operation_name(), None);

        let mutation = request.in_scope(|| ctx.run_detached_mutation(async { current_s3_http_operation_name() }));
        assert_eq!(mutation.await.expect("unscoped poll completes"), None);

        let failure =
            with_s3_http_operation_context(Some(operation), ctx.run_detached_mutation(async { panic!("mutation panic") }))
                .await
                .expect_err("child panic remains a join failure");
        assert!(failure.is_panic());
        assert_eq!(current_s3_http_operation_name(), None);
        assert!(ctx.wait_for_detached_mutations(std::time::Duration::from_secs(5)).await);
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[tokio::test]
    async fn detached_mutations_keep_existing_context_after_waiter_drop_and_nested_spawn() {
        use crate::cluster::rpc::runtime_sources::{
            current_read_version_entry_source, current_read_version_request_caller, with_read_version_entry,
            with_read_version_request_caller,
        };
        use rustfs_io_metrics::internode_metrics::{ReadVersionEntrySource, ReadVersionRequestCaller};

        let ctx = Arc::new(InstanceContext::new());
        let child_ctx = Arc::clone(&ctx);
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
        let mut caller = Box::pin(with_read_version_request_caller(ReadVersionRequestCaller::Object, async {
            with_read_version_entry(ReadVersionEntrySource::LifecycleRecovery, async {
                ctx.run_detached_mutation(async move {
                    entered_tx.send(()).expect("mutation caller is present");
                    release_rx.await.expect("mutation may finish");
                    let observed = with_read_version_entry(ReadVersionEntrySource::ConfigRead, async {
                        child_ctx
                            .run_detached_mutation(async {
                                (current_read_version_request_caller(), current_read_version_entry_source())
                            })
                            .await
                            .expect("nested mutation joins")
                    })
                    .await;
                    finished_tx.send(observed).expect("completion observer remains live");
                })
                .await
            })
            .await
        }));
        assert!(futures::poll!(caller.as_mut()).is_pending());
        entered_rx.await.expect("mutation entered");
        drop(caller);
        assert_eq!(current_read_version_request_caller(), None);
        assert_eq!(current_read_version_entry_source(), None);
        assert_eq!(ctx.detached_mutation_count(), 1);
        release_tx.send(()).expect("mutation remains alive after waiter drop");
        assert_eq!(
            finished_rx.await.expect("nested mutation completes"),
            (Some(ReadVersionRequestCaller::Object), Some(ReadVersionEntrySource::LifecycleRecovery))
        );
        assert_eq!(
            ctx.run_detached_mutation(async { (current_read_version_request_caller(), current_read_version_entry_source()) })
                .await
                .expect("unscoped mutation joins"),
            (None, None)
        );
        assert!(ctx.wait_for_detached_mutations(std::time::Duration::from_secs(5)).await);
    }

    // A fresh context (before any update) reflects the initial all-false state.
    #[tokio::test]
    async fn fresh_context_is_all_false() {
        let ctx = InstanceContext::new();
        assert!(!ctx.is_erasure().await);
        assert!(!ctx.is_dist_erasure().await);
        assert!(!ctx.is_erasure_sd().await);
    }

    // bootstrap_ctx() is a stable process singleton: repeated calls return the
    // same Arc, so a startup write is visible to a later read through it.
    #[tokio::test]
    async fn bootstrap_ctx_is_stable_singleton() {
        let a = bootstrap_ctx();
        let b = bootstrap_ctx();
        assert!(Arc::ptr_eq(&a, &b), "bootstrap_ctx must return the same Arc");
    }

    // Two independent contexts do not share erasure state — the property that
    // lets two ECStore instances (each carrying its own ctx) stay isolated.
    #[tokio::test]
    async fn distinct_contexts_do_not_share_state() {
        let ctx_a = Arc::new(InstanceContext::new());
        let ctx_b = Arc::new(InstanceContext::new());
        ctx_a.update_erasure_type(SetupType::DistErasure).await;
        ctx_b.update_erasure_type(SetupType::ErasureSD).await;

        assert!(ctx_a.is_dist_erasure().await && ctx_a.is_erasure().await);
        assert!(!ctx_a.is_erasure_sd().await);

        assert!(ctx_b.is_erasure_sd().await);
        assert!(!ctx_b.is_erasure().await && !ctx_b.is_dist_erasure().await);
    }

    // Single-instance zero-change: the bootstrap context's lock manager is the
    // very same Arc the process singleton hands out, so the lock namespace is
    // unchanged from before Slice 3.
    #[tokio::test]
    async fn bootstrap_lock_manager_aliases_process_singleton() {
        assert!(
            Arc::ptr_eq(&bootstrap_ctx().lock_manager(), &get_global_lock_manager()),
            "bootstrap context must alias the process lock-manager singleton"
        );
    }

    // Two independent contexts own distinct lock managers — the property that
    // stops two instances from falsely contending on same-named objects.
    #[tokio::test]
    async fn distinct_contexts_have_distinct_lock_managers() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();
        assert!(
            !Arc::ptr_eq(&ctx_a.lock_manager(), &ctx_b.lock_manager()),
            "fresh contexts must not share a lock manager"
        );
    }

    fn region(name: &str) -> Region {
        name.parse().expect("valid test region")
    }

    // A fresh context has no region until set; set-then-get round-trips.
    #[tokio::test]
    async fn region_set_and_get() {
        let ctx = InstanceContext::new();
        assert_eq!(ctx.region(), None);
        ctx.set_region(region("us-east-1"));
        assert_eq!(ctx.region(), Some(region("us-east-1")));
    }

    // Two contexts hold independent regions.
    #[tokio::test]
    async fn distinct_contexts_have_distinct_region() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();
        ctx_a.set_region(region("us-east-1"));
        ctx_b.set_region(region("eu-west-1"));
        assert_eq!(ctx_a.region(), Some(region("us-east-1")));
        assert_eq!(ctx_b.region(), Some(region("eu-west-1")));
    }

    // The region is write-once: a second set fails fast, preserving the
    // startup contract of the process global it replaced.
    #[tokio::test]
    #[should_panic(expected = "initialized once")]
    async fn set_region_twice_panics() {
        let ctx = InstanceContext::new();
        ctx.set_region(region("us-east-1"));
        ctx.set_region(region("eu-west-1"));
    }

    // Additional regions default to none and are write-once like the region.
    #[tokio::test]
    async fn additional_regions_set_and_get() {
        let ctx = InstanceContext::new();
        assert!(ctx.additional_regions().is_empty());
        ctx.set_additional_regions(vec![region("ap-southeast-2"), region("us-west-2")]);
        assert_eq!(ctx.additional_regions(), vec![region("ap-southeast-2"), region("us-west-2")]);
    }

    #[tokio::test]
    #[should_panic(expected = "initialized once")]
    async fn set_additional_regions_twice_panics() {
        let ctx = InstanceContext::new();
        ctx.set_additional_regions(vec![region("us-west-2")]);
        ctx.set_additional_regions(vec![region("eu-west-1")]);
    }

    // A fresh context has no deployment id until set; set-then-get round-trips.
    #[tokio::test]
    async fn deployment_id_set_and_get() {
        let ctx = InstanceContext::new();
        assert_eq!(ctx.deployment_id(), None);
        let id = Uuid::new_v4();
        ctx.set_deployment_id(id);
        assert_eq!(ctx.deployment_id(), Some(id));
    }

    // Two contexts hold independent deployment ids.
    #[tokio::test]
    async fn distinct_contexts_have_distinct_deployment_id() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();
        let id_a = Uuid::new_v4();
        let id_b = Uuid::new_v4();
        ctx_a.set_deployment_id(id_a);
        ctx_b.set_deployment_id(id_b);
        assert_eq!(ctx_a.deployment_id(), Some(id_a));
        assert_eq!(ctx_b.deployment_id(), Some(id_b));
    }

    // The deployment id is write-once: a second set fails fast.
    #[tokio::test]
    #[should_panic(expected = "initialized once")]
    async fn set_deployment_id_twice_panics() {
        let ctx = InstanceContext::new();
        ctx.set_deployment_id(Uuid::new_v4());
        ctx.set_deployment_id(Uuid::new_v4());
    }

    fn endpoints_with_pools(n: usize) -> EndpointServerPools {
        use crate::layout::endpoint::Endpoint;
        use crate::layout::endpoints::{Endpoints, PoolEndpoints};
        let pool = PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: Endpoints::from(vec![Endpoint::try_from("http://127.0.0.1:9000/data0").expect("valid endpoint")]),
            cmd_line: "test".to_string(),
            platform: "test".to_string(),
        };
        EndpointServerPools((0..n).map(|_| pool.clone()).collect())
    }

    // A fresh context has no endpoints until set; set-then-get round-trips.
    #[tokio::test]
    async fn endpoints_set_and_get() {
        let ctx = InstanceContext::new();
        assert!(ctx.endpoints().is_none());
        ctx.set_endpoints(endpoints_with_pools(1));
        assert_eq!(ctx.endpoints().expect("endpoints set").0.len(), 1);
    }

    // Two contexts hold independent endpoint topologies.
    #[tokio::test]
    async fn distinct_contexts_have_distinct_endpoints() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();
        ctx_a.set_endpoints(endpoints_with_pools(1));
        ctx_b.set_endpoints(endpoints_with_pools(2));
        assert_eq!(ctx_a.endpoints().expect("a").0.len(), 1);
        assert_eq!(ctx_b.endpoints().expect("b").0.len(), 2);
    }

    // Endpoints are write-once: a second set fails fast.
    #[tokio::test]
    #[should_panic(expected = "initialized once")]
    async fn set_endpoints_twice_panics() {
        let ctx = InstanceContext::new();
        ctx.set_endpoints(endpoints_with_pools(1));
        ctx.set_endpoints(endpoints_with_pools(2));
    }

    // The tier config manager is materialized once and shared for the
    // instance's lifetime — the "create-once, then share" contract of the
    // eager process static it replaced.
    #[tokio::test]
    async fn tier_config_mgr_is_stable_within_an_instance() {
        let ctx = InstanceContext::new();
        assert!(
            Arc::ptr_eq(&ctx.tier_config_mgr(), &ctx.tier_config_mgr()),
            "repeated access must return the same manager"
        );
    }

    // Two contexts own distinct tier config managers.
    #[tokio::test]
    async fn distinct_contexts_have_distinct_tier_config_mgr() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();
        assert!(
            !Arc::ptr_eq(&ctx_a.tier_config_mgr(), &ctx_b.tier_config_mgr()),
            "fresh contexts must not share a tier config manager"
        );
    }

    // The event notifier is materialized once and shared within an instance.
    #[tokio::test]
    async fn event_notifier_is_stable_within_an_instance() {
        let ctx = InstanceContext::new();
        assert!(
            Arc::ptr_eq(&ctx.event_notifier(), &ctx.event_notifier()),
            "repeated access must return the same notifier"
        );
    }

    // Two contexts own distinct event notifiers.
    #[tokio::test]
    async fn distinct_contexts_have_distinct_event_notifier() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();
        assert!(
            !Arc::ptr_eq(&ctx_a.event_notifier(), &ctx_b.event_notifier()),
            "fresh contexts must not share an event notifier"
        );
    }

    // Lifecycle expiry/transition state are each stable within an instance and
    // distinct across instances.
    #[tokio::test]
    async fn lifecycle_state_is_stable_within_and_distinct_across_instances() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();

        assert!(Arc::ptr_eq(&ctx_a.expiry_state(), &ctx_a.expiry_state()));
        assert!(Arc::ptr_eq(&ctx_a.transition_state(), &ctx_a.transition_state()));

        assert!(!Arc::ptr_eq(&ctx_a.expiry_state(), &ctx_b.expiry_state()));
        assert!(!Arc::ptr_eq(&ctx_a.transition_state(), &ctx_b.transition_state()));
    }

    // The bucket monitor is None until initialized, set-once (second init is a
    // no-op returning false), and independent across instances.
    #[tokio::test]
    async fn bucket_monitor_init_once_and_isolated() {
        let ctx_a = InstanceContext::new();
        assert!(ctx_a.bucket_monitor().is_none());
        assert!(ctx_a.init_bucket_monitor(4));
        assert!(ctx_a.bucket_monitor().is_some());
        assert!(!ctx_a.init_bucket_monitor(8), "second init must be ignored");

        let ctx_b = InstanceContext::new();
        assert!(ctx_b.bucket_monitor().is_none(), "a fresh instance has its own uninitialized monitor");
    }

    // Replication state is None until initialized, and independent per instance.
    // (The real async init spawns workers and needs live storage; here we only
    // exercise the read side and cross-instance isolation.)
    #[tokio::test]
    async fn replication_state_is_isolated() {
        let ctx_a = InstanceContext::new();
        assert!(ctx_a.replication_stats().is_none());
        assert!(ctx_a.replication_pool().is_none());
        assert!(!ctx_a.replication_initialized());

        ctx_a.replication_stats_cell().set(Arc::new(ReplicationStats::new())).ok();
        assert!(ctx_a.replication_stats().is_some());
        // The pool is still unset, so replication is not fully initialized.
        assert!(!ctx_a.replication_initialized());

        let ctx_b = InstanceContext::new();
        assert!(
            ctx_b.replication_stats().is_none(),
            "a distinct instance has independent replication state"
        );
    }

    // The background cancel token is set-once, and cancelling one instance's
    // token leaves a distinct instance's uninitialized.
    #[tokio::test]
    async fn background_cancel_token_init_once_and_isolated() {
        let ctx_a = InstanceContext::new();
        assert!(ctx_a.background_cancel_token().is_none());

        let token = CancellationToken::new();
        ctx_a.init_background_cancel_token(token.clone()).expect("init once");
        assert!(ctx_a.background_cancel_token().is_some());
        assert!(
            ctx_a.init_background_cancel_token(CancellationToken::new()).is_err(),
            "second init rejected"
        );

        let ctx_b = InstanceContext::new();
        assert!(ctx_b.background_cancel_token().is_none(), "distinct instance is independent");

        token.cancel();
        assert!(ctx_a.background_cancel_token().unwrap().is_cancelled());
    }

    #[test]
    fn tier_delete_journal_recovery_is_deduplicated_per_store_and_instance() {
        let ctx_a = InstanceContext::new();
        let ctx_b = InstanceContext::new();
        let store_a = Uuid::new_v4();
        let store_b = Uuid::new_v4();

        assert!(ctx_a.mark_tier_delete_journal_recovery_started(store_a));
        assert!(!ctx_a.mark_tier_delete_journal_recovery_started(store_a));
        assert!(ctx_a.mark_tier_delete_journal_recovery_started(store_b));
        assert!(ctx_b.mark_tier_delete_journal_recovery_started(store_a));

        let mut manual_ctx = InstanceContext::new();
        manual_ctx.suppress_tier_delete_journal_recovery_for_test();
        assert!(!manual_ctx.mark_tier_delete_journal_recovery_started(store_a));
        assert!(!manual_ctx.mark_tier_delete_journal_recovery_started(store_b));
        assert!(ctx_b.mark_tier_delete_journal_recovery_started(store_b));
    }

    #[test]
    fn background_cancel_token_binds_the_provided_shutdown_token() {
        let ctx = InstanceContext::new();
        let shutdown = CancellationToken::new();
        let first = ctx.bind_background_cancel_token(shutdown.clone());
        let second = ctx.bind_background_cancel_token(CancellationToken::new());

        shutdown.cancel();
        assert!(first.is_cancelled());
        assert!(second.is_cancelled());
        assert!(
            ctx.background_cancel_token()
                .expect("shutdown token should be published")
                .is_cancelled()
        );
    }

    // Phase 5 acceptance (backlog#939): two independent instance contexts share
    // NONE of the runtime state that used to live in process globals. This is
    // the end-to-end proof that the object-graph isolation carrier works — every
    // field migrated across Slices 1-13 is verified independent here.
    #[tokio::test]
    async fn two_instances_isolate_all_migrated_state() {
        let a = InstanceContext::new();
        let b = InstanceContext::new();

        // Erasure setup type (Slice 1).
        a.update_erasure_type(SetupType::DistErasure).await;
        b.update_erasure_type(SetupType::ErasureSD).await;
        assert!(a.is_dist_erasure().await && !b.is_dist_erasure().await);
        assert!(b.is_erasure_sd().await && !a.is_erasure_sd().await);

        // Lock manager (Slice 3).
        assert!(!Arc::ptr_eq(&a.lock_manager(), &b.lock_manager()));

        // Region (Slice 4).
        a.set_region("us-east-1".parse().expect("region"));
        b.set_region("eu-west-1".parse().expect("region"));
        assert_eq!(a.region().expect("a region"), "us-east-1".parse().expect("region"));
        assert_eq!(b.region().expect("b region"), "eu-west-1".parse().expect("region"));

        // Deployment id (Slice 5).
        let (id_a, id_b) = (Uuid::new_v4(), Uuid::new_v4());
        a.set_deployment_id(id_a);
        b.set_deployment_id(id_b);
        assert_eq!(a.deployment_id(), Some(id_a));
        assert_eq!(b.deployment_id(), Some(id_b));

        // Service handles (Slices 7-11): each instance materializes its own.
        assert!(!Arc::ptr_eq(&a.tier_config_mgr(), &b.tier_config_mgr()));
        assert!(!Arc::ptr_eq(&a.event_notifier(), &b.event_notifier()));
        assert!(!Arc::ptr_eq(&a.expiry_state(), &b.expiry_state()));
        assert!(!Arc::ptr_eq(&a.transition_state(), &b.transition_state()));

        // Local disk registry (Slice 12): a write to one is invisible to the other.
        a.local_disk_map().write().await.insert("/disk-a".to_string(), None);
        assert_eq!(a.local_disk_map().read().await.len(), 1);
        assert_eq!(b.local_disk_map().read().await.len(), 0);

        // Bucket monitor (Slice 10): set-once per instance.
        assert!(a.init_bucket_monitor(4));
        assert!(a.bucket_monitor().is_some() && b.bucket_monitor().is_none());

        // Background cancel token (Slice 13): cancelling one doesn't touch the other.
        let token_a = CancellationToken::new();
        a.init_background_cancel_token(token_a.clone()).expect("init a");
        token_a.cancel();
        assert!(a.background_cancel_token().expect("a token").is_cancelled());
        assert!(b.background_cancel_token().is_none());
    }
}

#[cfg(test)]
mod multipart_instance_authority_tests {
    use super::*;
    use crate::layout::endpoint::Endpoint;
    use crate::layout::endpoints::PoolEndpoints;

    fn local_topology(root: &str) -> EndpointServerPools {
        let mut endpoint = Endpoint::try_from(root).expect("local endpoint should parse");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 1,
            endpoints: vec![endpoint].into(),
            cmd_line: String::new(),
            platform: String::new(),
        }])
    }

    #[test]
    fn multipart_instance_authority_is_explicit_stable_across_local_topologies() {
        let ctx = InstanceContext::new();
        assert!(matches!(ctx.multipart_proof_verification_context(), ProofVerificationContext::RpcOnly));
        let topology = local_topology("/tmp/multipart-instance-a");
        let first = ctx
            .bind_multipart_proof_topology(&topology)
            .expect("complete local topology should bind");
        let again = ctx
            .bind_multipart_proof_topology(&topology)
            .expect("reopening the same topology should retain authority");
        assert!(first.same_authority(&again));
        assert!(first.same_authority(&ctx.multipart_proof_verification_context()));
        let replacement = local_topology("/tmp/multipart-instance-b");
        let extended = ctx
            .bind_multipart_proof_topology(&replacement)
            .expect("a complete local reinitialization should retain the native owner");
        assert!(first.same_authority(&extended));
        first.validate_endpoint(&topology.0[0].endpoints.as_ref()[0]).unwrap();
        first.validate_endpoint(&replacement.0[0].endpoints.as_ref()[0]).unwrap();
        assert!(first.same_authority(&ctx.multipart_proof_verification_context()));
        let independent = InstanceContext::new().bind_multipart_proof_topology(&topology).unwrap();
        assert!(!first.same_authority(&independent));
    }

    #[test]
    fn multipart_distributed_instance_never_becomes_local_after_reinitialization() {
        let ctx = InstanceContext::new();
        let mut topology = local_topology("/tmp/multipart-remote-instance");
        topology.0[0].endpoints.as_mut()[0].is_local = false;
        assert!(matches!(
            ctx.bind_multipart_proof_topology(&topology).unwrap(),
            ProofVerificationContext::RpcOnly
        ));
        topology.0[0].endpoints.as_mut()[0].is_local = true;
        assert!(ctx.bind_multipart_proof_topology(&topology).is_err());
        assert!(matches!(ctx.multipart_proof_verification_context(), ProofVerificationContext::RpcOnly));
    }

    #[test]
    fn multipart_parallel_topology_bind_retains_one_instance_authority() {
        let ctx = Arc::new(InstanceContext::new());
        let topologies = (0..4)
            .map(|slot| local_topology(&format!("/tmp/multipart-parallel-instance-{slot}")))
            .collect::<Vec<_>>();
        let authorities = std::thread::scope(|scope| {
            let mut tasks = Vec::with_capacity(topologies.len());
            for topology in &topologies {
                let ctx = ctx.clone();
                tasks.push(scope.spawn(move || ctx.bind_multipart_proof_topology(topology).unwrap()));
            }
            tasks.into_iter().map(|task| task.join().unwrap()).collect::<Vec<_>>()
        });
        assert!(authorities.iter().all(|authority| authority.same_authority(&authorities[0])));
        for topology in topologies {
            authorities[0]
                .validate_endpoint(&topology.0[0].endpoints.as_ref()[0])
                .unwrap();
        }
    }
    #[test]
    fn multipart_topology_registration_rejects_invalid_indices_and_mode_switch_without_granting_endpoints() {
        let ctx = InstanceContext::new();
        let original = local_topology("/tmp/multipart-original-registry");
        let first = ctx.bind_multipart_proof_topology(&original).unwrap();
        let candidate = local_topology("/tmp/multipart-unregistered-candidate");
        let mut outside = candidate.clone();
        outside.0[0].endpoints.as_mut()[0].set_pool_index(1);
        assert!(
            ctx.bind_multipart_proof_topology(&outside).is_err(),
            "one pool cannot address registry slot one"
        );
        assert!(first.validate_endpoint(&outside.0[0].endpoints.as_ref()[0]).is_err());
        let fresh = InstanceContext::new();
        assert!(fresh.bind_multipart_proof_topology(&outside).is_err());
        assert!(
            fresh.multipart_proof_topology.read().is_none(),
            "invalid initial registration must have no authority effect"
        );

        let mut sparse = candidate.clone();
        let mut second = local_topology("/tmp/multipart-unregistered-second").0.remove(0);
        second.endpoints.as_mut()[0].set_pool_index(2);
        sparse.0.push(second);
        assert!(ctx.bind_multipart_proof_topology(&sparse).is_err());
        assert!(
            first.validate_endpoint(&candidate.0[0].endpoints.as_ref()[0]).is_err(),
            "a valid early pool cannot be partially granted"
        );
        let mut mixed = candidate.clone();
        let mut second = local_topology("/tmp/multipart-remote-later-pool").0.remove(0);
        second.endpoints.as_mut()[0].set_pool_index(1);
        second.endpoints.as_mut()[0].is_local = false;
        mixed.0.push(second);
        assert!(
            ctx.bind_multipart_proof_topology(&mixed).is_err(),
            "local authority cannot switch mode for a remote later pool"
        );
        assert!(first.validate_endpoint(&candidate.0[0].endpoints.as_ref()[0]).is_err());
        let mut incomplete = candidate.clone();
        incomplete.0[0].drives_per_set = 2;
        assert!(ctx.bind_multipart_proof_topology(&incomplete).is_err());
        assert!(first.validate_endpoint(&candidate.0[0].endpoints.as_ref()[0]).is_err());
        assert!(first.same_authority(&ctx.multipart_proof_verification_context()));
        first.validate_endpoint(&original.0[0].endpoints.as_ref()[0]).unwrap();
    }

    #[test]
    fn replace_multipart_proof_topology_allows_explicit_authority_kind_transition_and_fails_closed_on_inconsistency() {
        let ctx = InstanceContext::new();
        let local_a = local_topology("/tmp/multipart-replace-local-a");
        let auth_a = ctx
            .bind_multipart_proof_topology(&local_a)
            .expect("initial local topology bind");
        assert!(matches!(auth_a, ProofVerificationContext::Local(_)));

        // Same-kind Local -> Local replacement updates in place preserving the authority handle.
        let local_b = local_topology("/tmp/multipart-replace-local-b");
        let auth_b = ctx
            .replace_multipart_proof_topology(&local_b)
            .expect("local -> local replacement must update in place");
        assert!(auth_a.same_authority(&auth_b));
        assert!(auth_b.validate_endpoint(&local_b.0[0].endpoints.as_ref()[0]).is_ok());
        assert!(
            auth_b.validate_endpoint(&local_a.0[0].endpoints.as_ref()[0]).is_err(),
            "removed local endpoint must be pruned on replacement"
        );

        // Genuine inconsistency must fail closed and leave the stored authority unchanged.
        let mut inconsistent = local_topology("/tmp/multipart-replace-inconsistent");
        inconsistent.0[0].endpoints.as_mut()[0].set_pool_index(2);
        assert!(
            ctx.replace_multipart_proof_topology(&inconsistent).is_err(),
            "invalid pool_idx replacement must fail closed"
        );
        assert!(auth_a.same_authority(&ctx.multipart_proof_verification_context()));
        assert!(auth_b.validate_endpoint(&local_b.0[0].endpoints.as_ref()[0]).is_ok());

        // Direct replace_topology must still fail closed on authority kind mismatch.
        let mut dist = local_topology("/tmp/multipart-replace-dist");
        dist.0[0].endpoints.as_mut()[0].is_local = false;
        let (_, dist_auth) = ProofVerificationContext::for_topology(&dist).expect("valid rpc-only candidate");
        assert!(
            auth_b.replace_topology(&dist_auth).is_err(),
            "raw replace_topology must fail closed on Local -> RpcOnly mismatch"
        );

        // Explicit Local -> RpcOnly committed hot-reload transition succeeds and swaps authority.
        let replaced_rpc = ctx
            .replace_multipart_proof_topology(&dist)
            .expect("explicit Local -> RpcOnly transition must succeed");
        assert!(matches!(replaced_rpc, ProofVerificationContext::RpcOnly));
        assert!(matches!(ctx.multipart_proof_verification_context(), ProofVerificationContext::RpcOnly));

        // Explicit RpcOnly -> Local committed hot-reload transition succeeds and swaps back.
        let local_c = local_topology("/tmp/multipart-replace-local-c");
        let replaced_local = ctx
            .replace_multipart_proof_topology(&local_c)
            .expect("explicit RpcOnly -> Local transition must succeed");
        assert!(matches!(replaced_local, ProofVerificationContext::Local(_)));
        assert!(replaced_local.validate_endpoint(&local_c.0[0].endpoints.as_ref()[0]).is_ok());
        assert!(replaced_local.same_authority(&ctx.multipart_proof_verification_context()));
    }

    #[test]
    fn pool_space_disk_info_cache_scopes_by_generation_and_expires_by_ttl() {
        let cache = PoolSpaceDiskInfoCache::default();
        let set = Uuid::from_u128(3);
        let sample = vec![Some(crate::disk::DiskInfo {
            total: 1024 * 1024,
            free: 512 * 1024,
            used: 512 * 1024,
            ..Default::default()
        })];

        assert!(cache.get(1, set).is_none());
        cache.insert(1, set, sample, cache.now());

        let hit = cache.get(1, set).expect("same generation must hit");
        assert_eq!(hit.len(), 1);
        assert_eq!(hit[0].as_ref().map(|d| d.free), Some(512 * 1024));

        assert!(
            cache.get(2, set).is_none(),
            "hot-reload topology generation bump must invalidate cached pool space"
        );
        assert!(
            cache.get_with_ttl(1, set, std::time::Duration::ZERO).is_none(),
            "zero TTL must treat cached snapshot as expired"
        );
    }

    #[test]
    fn pool_space_disk_info_cache_ages_scopes_and_holds_off_readings() {
        let t0 = std::time::Instant::now();
        let ms = std::time::Duration::from_millis;
        let (set, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let sample = || vec![Some(crate::disk::DiskInfo::default())];
        let cache = PoolSpaceDiskInfoCache::default();
        let at = |now: std::time::Instant| cache.set_clock_for_test(now);

        // Readings age from when they started, per generation and set.
        at(t0 + ms(1900));
        cache.insert(1, set, sample(), t0);
        assert!(cache.get(1, set).is_some() && cache.get(2, set).is_none() && cache.get(1, other).is_none());
        at(t0 + ms(2100));
        assert!(cache.get(1, set).is_none(), "a reading expires one TTL after it started");

        // A failure drops only its set's reading.
        cache.insert(1, other, sample(), t0 + ms(2000));
        cache.insert(1, set, sample(), t0 + ms(2000));
        assert!(cache.forget_after_write_error(set, &crate::error::Error::StorageFull));
        assert!(cache.get(1, set).is_none() && cache.get(1, other).is_some());

        let failed = t0 + ms(2100);
        for (started, inserted, cached, why) in [
            (failed - ms(10), failed + ms(10), false, "started before the failure"),
            (failed + ms(10), failed + ms(20), false, "started during the hold-off"),
            (failed + ms(3900), failed + ms(4100), false, "started in the hold-off, finished after it"),
            (failed + ms(4000), failed + ms(4010), true, "started after the hold-off"),
            (failed + ms(4000), failed + ms(8100), false, "took longer than a hold-off"),
            (failed - ms(10), failed + ms(8200), false, "started before a failure whose record is gone"),
        ] {
            let cache = PoolSpaceDiskInfoCache::default();
            cache.set_clock_for_test(failed);
            assert!(cache.forget_after_write_error(set, &crate::error::Error::StorageFull));
            cache.set_clock_for_test(inserted);
            cache.insert(1, other, sample(), inserted);
            assert!(cache.get(1, other).is_some(), "a failure must not reject another set's reading ({why})");
            cache.insert(1, set, sample(), started);
            cache.set_clock_for_test(started.max(inserted - ms(1)));
            assert_eq!(cache.get_with_ttl(1, set, 2 * POOL_SPACE_RECACHE_HOLD_OFF).is_some(), cached, "{why}");
            assert_eq!(
                cache.state.read().failed_at.contains_key(&set),
                inserted < failed + 2 * POOL_SPACE_RECACHE_HOLD_OFF,
                "failure records are removed after two hold-offs ({why})"
            );
        }
    }

    #[test]
    fn pool_space_disk_info_cache_drops_readings_only_for_space_and_quorum_errors() {
        use crate::error::Error;
        let set = Uuid::from_u128(1);
        let io = |kind| Error::Io(std::io::Error::from(kind));
        for (err, drops) in [
            (Error::DiskFull, true),
            (Error::StorageFull, true),
            (io(std::io::ErrorKind::StorageFull), true),
            (Error::ErasureWriteQuorum, true),
            (Error::InsufficientWriteQuorum("bucket".to_owned(), "object".to_owned()), true),
            (Error::PreconditionFailed, false),
            (Error::SlowDown, false),
            (Error::VolumeNotFound, false),
            (io(std::io::ErrorKind::TimedOut), false),
        ] {
            let cache = PoolSpaceDiskInfoCache::default();
            cache.insert(1, set, vec![Some(crate::disk::DiskInfo::default())], cache.now());
            assert_eq!(cache.forget_after_write_error(set, &err), drops, "{err:?}");
            assert_eq!(cache.get(1, set).is_none(), drops, "{err:?}");
        }
    }
}
