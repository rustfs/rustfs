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

// #730: scanner/data-usage state is partially migrated and still owns staged cache helpers.

mod admin_bucket_identity;
pub(crate) use admin_bucket_identity::current_admin_bucket_incarnations;
pub use admin_bucket_identity::verified_account_bucket_usage;
pub mod local_snapshot;
mod scan_progress;
mod snapshot_view;
pub use scan_progress::{load_bucket_scan_progress_for_admin, load_bucket_scan_progress_for_admin_checked};
pub use snapshot_view::{AdminUsageSnapshot, ObservedBucketUsage, load_admin_usage_snapshot};

use crate::storage_api_contracts::{
    bucket::{BucketOperations as _, BucketOptions},
    list::{ListOperations as _, StorageListObjectVersionsInfo},
    object::{EcstoreObjectIO, HTTPPreconditions, ObjectOperations as _},
};
use crate::{
    bucket::{metadata_sys::get_replication_config, versioning::VersioningApi as _, versioning_sys::BucketVersioningSys},
    config::com::{read_config, read_config_preserve_empty},
    disk::{DiskAPI, RUSTFS_META_BUCKET},
    error::{Error, classify_system_path_failure_reason},
    object_api::{ObjectInfo, ObjectOptions, PutObjReader},
    runtime::sources as runtime_sources,
    store::ECStore,
};
use futures::future::BoxFuture;
pub use local_snapshot::{LocalUsageSnapshot, read_snapshot as read_local_snapshot, snapshot_path};
use rustfs_data_usage::{
    BucketTargetUsageInfo, BucketUsageInfo, CompressionTotalInfo, DATA_USAGE_OBJECT_NAME, DATA_USAGE_OBSERVED_OBJECT_NAME,
    DataUsageCache, DataUsageInfo, DiskUsageStatus, LEGACY_DATA_USAGE_OBJECT_NAME, SizeHistogram, VersionsHistogram,
    observed_data_usage_is_newer, observed_data_usage_is_newer_than_identity,
};
use rustfs_io_metrics::record_system_path_failure;
use rustfs_utils::path::SLASH_SEPARATOR;
use std::{
    collections::{HashMap, HashSet, hash_map::Entry},
    future::Future,
    sync::{
        Arc, LazyLock, OnceLock,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::{Duration, SystemTime},
};
use tokio::fs;
use tokio::sync::{Mutex as TokioMutex, RwLock, watch};
use tracing::Instrument as _;
use tracing::{debug, error, info};

type LoadedBucketUsageForRemoval = (DataUsageInfo, String);
pub type LocalSnapshotsAggregate = (Vec<DiskUsageStatus>, DataUsageInfo);
pub type PrefixUsageInvalidationHook = Arc<dyn Fn(&str) + Send + Sync + 'static>;

static PREFIX_USAGE_INVALIDATION_HOOK: LazyLock<std::sync::RwLock<Option<PrefixUsageInvalidationHook>>> =
    LazyLock::new(|| std::sync::RwLock::new(None));

/// Register the process-wide hook that drops scanner prefix-usage cache entries
/// when bucket usage is cleaned up after deletion.
pub fn register_prefix_usage_invalidation_hook(hook: PrefixUsageInvalidationHook) {
    let mut slot = PREFIX_USAGE_INVALIDATION_HOOK
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    *slot = Some(hook);
}

pub(crate) fn notify_prefix_usage_invalidation(bucket: &str) {
    let hook = PREFIX_USAGE_INVALIDATION_HOOK
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(hook) = hook {
        hook(bucket);
    }
}

// Data usage storage constants
pub const DATA_USAGE_ROOT: &str = SLASH_SEPARATOR;
const DATA_COMPRESSION_TOTAL_NAME: &str = ".compression.json";
pub const DATA_USAGE_CACHE_NAME: &str = ".usage-cache.bin";
const DATA_USAGE_CACHE_TTL_SECS: u64 = 30;
// Preserve the previous 1 + 2 + ... + 512 ms wait budget for a stalled refresh.
const USAGE_CACHE_REFRESH_WAIT: Duration = Duration::from_millis(1023);
// Admin status/usage views tolerate only a short cross-node staleness window
// because scanner saves invalidate only the leader's process-local cache.
const ADMIN_DATA_USAGE_CACHE_TTL_SECS: u64 = 2;
const ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS: u64 = 1;
const ADMIN_USAGE_INCARNATION_CONCURRENCY: usize = 4;
// Keep the optional companion budget inside the overall refresh deadline.
const ADMIN_USAGE_REFRESH_TIMEOUT: Duration = Duration::from_millis(2_500);
const ADMIN_USAGE_COMPANION_TIMEOUT: Duration = Duration::from_secs(2);
pub(crate) const ADMIN_USAGE_INCARNATION_TIMEOUT: Duration = Duration::from_secs(2);
// A scanner save invalidates only the saving process's snapshot cache; every
// other node sees it only after reloading. A fail-closed usage lookup for a
// bucket the cached snapshot does not mention at all may reload a copy this
// old, so a bucket created after the last load is not reported unknown for the
// rest of the TTL once the scanner leader has published it. Such early
// reloads are spaced by the same interval whatever their outcome.
const DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS: u64 = 5;
const LIVE_BUCKET_USAGE_MAX_ENTRIES: u64 = 1024;
const DATA_USAGE_REMOVE_CAS_RETRIES: usize = 3;

#[derive(Debug, Clone)]
struct CachedBucketUsage {
    usage: BucketUsageInfo,
    authoritative: bool,
    refreshed_at: SystemTime,
    usage_updated_at: SystemTime,
    // Set by request-path mutations until a scanner snapshot catches up to the same core counts.
    dirty: bool,
    // Set when an observed snapshot cannot replace this absolute baseline.
    stale_snapshot_pending: bool,
    // First complete scanner generation observed after an unknown-baseline
    // mutation. A strictly later generation is required before the mutation
    // evidence can be discarded.
    pending_scanner_position: Option<(u64, u64)>,
    // Generation that supplied this absolute baseline, retained across mutations.
    scanner_position: Option<(u64, u64)>,
    // Deletes are visible to admin immediately, but quota admission keeps
    // them pending until a complete scanner generation reconciles the set.
    // This marker intentionally remains process-local: the delete request
    // updates this overlay before the scanner writes a durable snapshot. If
    // the process restarts first, loading the persisted complete snapshot
    // restores the pre-reconciliation (larger) baseline, which is
    // conservative for quota admission. A persisted post-delete snapshot is
    // necessarily a complete scanner reconciliation and therefore creates a
    // fresh cache entry with no pending hold.
    pending_negative_delta: u64,
    pending_negative_updated_at: Option<SystemTime>,
    pending_negative_reconciliation: Option<PendingDeleteReconciliation>,
    in_flight_expirations: Arc<AtomicUsize>,
}

#[derive(Debug, Clone)]
struct PendingDeleteReconciliation {
    bytes: u64,
    deleted_at: SystemTime,
    observed: Option<((u64, u64), SystemTime)>,
}

impl CachedBucketUsage {
    fn reconcile_pending_deletes(&mut self, position: Option<(u64, u64)>, updated_at: SystemTime) {
        let Some(position) = position else { return };
        let Some(pending) = self.pending_negative_reconciliation.as_mut() else { return };
        match pending.observed {
            None if updated_at >= pending.deleted_at => pending.observed = Some((position, updated_at)),
            Some((previous, observed_at)) if position.0 >= previous.0 && position.1 > previous.1 && updated_at >= observed_at => {
                self.pending_negative_delta = self.pending_negative_delta.saturating_sub(pending.bytes);
                self.pending_negative_reconciliation = self
                    .pending_negative_updated_at
                    .filter(|_| self.pending_negative_delta > 0)
                    .map(|deleted_at| PendingDeleteReconciliation {
                        bytes: self.pending_negative_delta,
                        deleted_at,
                        observed: (updated_at >= deleted_at).then_some((position, updated_at)),
                    });
            }
            _ => {}
        }
    }
}

/// Keeps a scanner refresh from including a delete before its memory receipt.
pub(crate) struct ExpiryUsageAccounting<'a> {
    bucket: &'a str,
    in_flight: Arc<AtomicUsize>,
}

impl<'a> ExpiryUsageAccounting<'a> {
    pub(crate) fn commit(self, deleted_size: u64) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut cache = memory_cache().write().await;
            if let Some(entry) = cache.get_mut(self.bucket)
                && Arc::ptr_eq(&entry.in_flight_expirations, &self.in_flight)
            {
                apply_bucket_object_delete_memory(entry, deleted_size, true);
            }
        })
    }
}

impl Drop for ExpiryUsageAccounting<'_> {
    fn drop(&mut self) {
        self.in_flight.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(crate) fn begin_expiry_usage_accounting(bucket: &str) -> BoxFuture<'_, ExpiryUsageAccounting<'_>> {
    Box::pin(async move {
        ensure_bucket_usage_cached(bucket).await;
        let mut cache = memory_cache().write().await;
        // The caller owns the bucket name through commit. Avoid allocating either
        // a receipt name or a map key for every expiry in an already cached bucket.
        let in_flight = match cache.get(bucket) {
            Some(entry) => Arc::clone(&entry.in_flight_expirations),
            None => {
                let entry = cached_bucket_usage_now(BucketUsageInfo::default());
                let in_flight = Arc::clone(&entry.in_flight_expirations);
                cache.insert(bucket.to_owned(), entry);
                in_flight
            }
        };
        in_flight.fetch_add(1, Ordering::AcqRel);
        ExpiryUsageAccounting { bucket, in_flight }
    })
}

type UsageMemoryCache = Arc<RwLock<HashMap<String, CachedBucketUsage>>>;
type LiveBucketUsageCache = moka::future::Cache<String, BucketUsageInfo>;

struct ActiveUsageRefresh {
    rx: watch::Receiver<u64>,
    started_at: tokio::time::Instant,
}

static USAGE_MEMORY_CACHE: OnceLock<UsageMemoryCache> = OnceLock::new();
static USAGE_CACHE_REFRESH: TokioMutex<Option<ActiveUsageRefresh>> = TokioMutex::const_new(None);
static LIVE_BUCKET_USAGE_CACHE: OnceLock<LiveBucketUsageCache> = OnceLock::new();
static USAGE_MEMORY_GENERATION: AtomicU64 = AtomicU64::new(0);

/// Compatibility input for snapshot-protocol quota admission and capacity
/// reporting. Durable quota checks and statistics do not consult this floor.
///
/// Best-available persisted usage for `bucket` when no authoritative source
/// exists yet (issue #5716): after an upgrade from a pre-v2 release the only
/// persisted usage data is the legacy `.usage.json`, which is demoted to
/// non-authoritative, and the authoritative caches stay empty until the
/// scanner's first complete cycle lands. Quota admission degrades to the
/// pre-discard per-bucket sizes retained on the cached snapshot instead of
/// failing every write closed.
///
/// The baseline is static between snapshot loads — live writes do not advance
/// it — so hard-quota enforcement during the degraded window is advisory: the
/// overrun is bounded only by the writes issued before the next complete
/// scanner cycle replaces the baseline with authoritative usage. That is
/// strictly tighter than beta.11 (usage treated as 0) and strictly more
/// available than a blanket 503. The fallback applies to any window without
/// authoritative usage, not only pre-v2 upgrades; the values always come from
/// the last persisted scanner output — pre-discard sizes of the
/// authoritative snapshot first, backfilled per bucket from the observed
/// (nonconverged) snapshot for buckets no authoritative cycle has covered
/// yet (issue #6852). Loads go through the TTL-bounded
/// snapshot cache, so this lookup adds at most one backend read per
/// [`DATA_USAGE_CACHE_TTL_SECS`] window. Returns `None` for buckets absent
/// from every persisted snapshot — those still fail closed.
pub fn lookup_degraded_bucket_usage_baseline(store: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        let ttl = Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
        {
            let cache = data_usage_snapshot_cache().read().await;
            if let Some(cached) = cache
                .as_ref()
                .filter(|cached| tokio::time::Instant::now().duration_since(cached.loaded_at) < ttl)
            {
                return cached.degraded_baseline.get(bucket).copied();
            }
        }

        // Stale or empty cache: refresh through the TTL-bounded loader. A failed
        // refresh carries the previous baseline forward, so quota admission keeps
        // its last grounded values through a backend read outage.
        let _ = project_data_usage_from_backend_cached(store, |_| ()).await;
        let cache = data_usage_snapshot_cache().read().await;
        cache
            .as_ref()
            .and_then(|cached| cached.degraded_baseline.get(bucket).copied())
    })
}

/// Whether a cached usage snapshot can certify the current bucket's byte count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketUsageStatus {
    Certified(u64),
    Pending(BucketUsagePendingReason),
    Unavailable(BucketUsageUnavailableReason),
}

/// Why otherwise readable usage cannot yet certify this bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketUsagePendingReason {
    SnapshotNotReady,
    BucketPending,
    MissingBucketProof,
    PreviousIncarnation,
}

/// Which part of a purported certification was invalid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BucketUsageUnavailableReason {
    InvalidSnapshotProof,
    InvalidBucketIncarnation,
}

#[derive(Debug, Clone, Copy)]
enum SnapshotCertification {
    Ready,
    Pending,
    Invalid,
}

#[derive(Debug, Clone)]
struct AdminUsageCacheEntry {
    info: DataUsageInfo,
    bootstrap_certified_identity: Option<rustfs_data_usage::DataUsageSnapshotIdentity>,
    observation_only_baseline: Option<Arc<DataUsageInfo>>,
}

/// An immutable sample with its bucket certification metadata checked once.
#[derive(Debug, Clone)]
struct UsageSnapshot {
    info: DataUsageInfo,
    certification: SnapshotCertification,
    bootstrap_certified_identity: Option<rustfs_data_usage::DataUsageSnapshotIdentity>,
    observation_only_baseline: Option<Arc<DataUsageInfo>>,
}

impl UsageSnapshot {
    fn quota_sample(&self, bucket: &str, incarnation: uuid::Uuid) -> Option<(u64, Option<SystemTime>)> {
        use rustfs_data_usage::BucketUsageValueState::{Carried, Certified};
        let bytes = self.bucket_usage_certification(bucket, incarnation).certified_bytes()?;
        // Publication time can advance while a bucket's sample is carried forward.
        let usage = self.info.buckets_usage.get(bucket)?;
        let certified_at = usage
            .usage_certification
            .filter(|proof| {
                matches!(usage.usage_value_state, Some(Certified | Carried))
                    && self
                        .info
                        .scanner_epoch
                        .zip(self.info.scanner_cycle)
                        .is_some_and(|position| (proof.epoch, proof.cycle) <= position)
                    && self.info.last_update.is_some_and(|updated| proof.certified_at <= updated)
                    && !rustfs_data_usage::usage_last_update_is_untrusted_future(proof.certified_at, SystemTime::now())
            })
            .map(|proof| proof.certified_at);
        Some((bytes, certified_at))
    }

    fn new(info: DataUsageInfo, invalid_certification_claim: bool) -> Self {
        let certification = if invalid_certification_claim
            || info.usage_snapshot_admin_projection
            || (info.usage_snapshot_complete && (info.usage_snapshot_partial || info.usage_snapshot_bootstrap_pending))
        {
            SnapshotCertification::Invalid
        } else if info.usage_snapshot_bootstrap_pending || info.usage_snapshot_observational || !info.usage_snapshot_complete {
            SnapshotCertification::Pending
        } else if !info.is_complete_bucket_usage_snapshot() {
            SnapshotCertification::Invalid
        } else {
            let pending = &info.usage_snapshot_pending_buckets;
            if u64::try_from(pending.len()).ok() != Some(info.usage_snapshot_pending_bucket_count) {
                SnapshotCertification::Invalid
            } else {
                match info.usage_snapshot_converged {
                    Some(true) if pending.is_empty() => SnapshotCertification::Ready,
                    Some(false) if !pending.is_empty() && pending.windows(2).all(|pair| pair[0] < pair[1]) => {
                        SnapshotCertification::Ready
                    }
                    None if pending.is_empty() => SnapshotCertification::Pending,
                    _ => SnapshotCertification::Invalid,
                }
            }
        };
        let certification = match certification {
            SnapshotCertification::Ready if info.scanner_cycle.is_none() || info.scanner_epoch.is_none() => {
                SnapshotCertification::Pending
            }
            other => other,
        };
        Self {
            info,
            certification,
            bootstrap_certified_identity: None,
            observation_only_baseline: None,
        }
    }

    fn clone_info(&self) -> DataUsageInfo {
        self.info.clone()
    }

    fn clone_admin_entry(&self) -> AdminUsageCacheEntry {
        AdminUsageCacheEntry {
            info: self.info.clone(),
            bootstrap_certified_identity: self.bootstrap_certified_identity,
            observation_only_baseline: self.observation_only_baseline.clone(),
        }
    }

    fn bucket_usage_certification(&self, bucket: &str, incarnation: uuid::Uuid) -> BucketUsageStatus {
        use BucketUsagePendingReason::{BucketPending, MissingBucketProof, PreviousIncarnation, SnapshotNotReady};
        use BucketUsageStatus::{Certified, Pending, Unavailable};
        use BucketUsageUnavailableReason::{InvalidBucketIncarnation, InvalidSnapshotProof};

        if incarnation.is_nil() {
            return Unavailable(InvalidBucketIncarnation);
        }
        match self.certification {
            SnapshotCertification::Invalid => return Unavailable(InvalidSnapshotProof),
            SnapshotCertification::Pending => return Pending(SnapshotNotReady),
            SnapshotCertification::Ready => {}
        }
        if self
            .info
            .usage_snapshot_pending_buckets
            .binary_search_by(|pending| pending.as_str().cmp(bucket))
            .is_ok()
        {
            return Pending(BucketPending);
        }
        let Some((usage, proof)) = self
            .info
            .buckets_usage
            .get(bucket)
            .and_then(|usage| usage.bucket_incarnation.as_deref().map(|proof| (usage, proof)))
        else {
            return Pending(MissingBucketProof);
        };
        match uuid::Uuid::parse_str(proof) {
            Ok(id) if id == incarnation => Certified(usage.size),
            Ok(id) if !id.is_nil() => Pending(PreviousIncarnation),
            _ => Unavailable(InvalidBucketIncarnation),
        }
    }
}

impl BucketUsageStatus {
    fn certified_bytes(self) -> Option<u64> {
        match self {
            Self::Certified(bytes) => Some(bytes),
            Self::Pending(_) | Self::Unavailable(_) => None,
        }
    }
}

/// Cached copy of the last persisted data usage snapshot, served to admin
/// endpoints for up to `DATA_USAGE_CACHE_TTL_SECS` between backend reads.
#[derive(Debug, Clone)]
struct CachedDataUsageSnapshot {
    /// Last successful load, retained through failures for lineage comparison.
    snapshot: Option<UsageSnapshot>,
    /// Controls serving independently from the retained ordering evidence.
    last_load_failed: bool,
    loaded_at: tokio::time::Instant,
    /// Pre-discard per-bucket sizes from the same load, retained even when the
    /// snapshot is incomplete and its bucket data is discarded. Consumed only
    /// by [`lookup_degraded_bucket_usage_baseline`] for snapshot-protocol
    /// admission and capacity reporting until their compatibility windows end.
    degraded_baseline: HashMap<String, u64>,
}

impl CachedDataUsageSnapshot {
    fn result<T>(&self, project: impl FnOnce(&UsageSnapshot) -> T) -> Result<T, Error> {
        self.snapshot
            .as_ref()
            .filter(|_| !self.last_load_failed)
            .map(project)
            .ok_or_else(|| Error::other("data usage snapshot load recently failed"))
    }
}

fn fresh_cached_data_usage_snapshot<T>(
    cache: &Option<CachedDataUsageSnapshot>,
    now: tokio::time::Instant,
    ttl: Duration,
    project: impl FnOnce(&UsageSnapshot) -> T,
) -> Option<Result<T, Error>> {
    cache
        .as_ref()
        .filter(|cached| now.duration_since(cached.loaded_at) < ttl)
        .map(|cached| cached.result(project))
}

fn admin_data_usage_cache_ttl(cached: &CachedDataUsageSnapshot) -> Duration {
    match cached.snapshot.as_ref().filter(|_| !cached.last_load_failed) {
        Some(snapshot)
            if snapshot.info.is_complete_bucket_usage_snapshot() && snapshot.info.usage_snapshot_converged == Some(true) =>
        {
            Duration::from_secs(ADMIN_DATA_USAGE_CACHE_TTL_SECS)
        }
        _ => Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS),
    }
}

fn fresh_cached_admin_data_usage_snapshot<T>(
    cache: &Option<CachedDataUsageSnapshot>,
    now: tokio::time::Instant,
    project: impl FnOnce(&UsageSnapshot) -> T,
) -> Option<Result<T, Error>> {
    cache
        .as_ref()
        .filter(|cached| now.duration_since(cached.loaded_at) < admin_data_usage_cache_ttl(cached))
        .map(|cached| cached.result(project))
}

fn cache_data_usage_snapshot_result<T>(
    cache: &mut Option<CachedDataUsageSnapshot>,
    result: Result<LoadedUsageBaseline, Error>,
    loaded_at: tokio::time::Instant,
    refresh_generation: u64,
    current_generation: u64,
    project: impl FnOnce(&UsageSnapshot) -> T,
) -> Option<Result<T, Error>> {
    cache_data_usage_snapshot_result_with_admin_metadata(
        cache,
        result,
        loaded_at,
        refresh_generation,
        current_generation,
        None,
        None,
        project,
    )
}

#[allow(clippy::too_many_arguments)]
fn cache_data_usage_snapshot_result_with_admin_metadata<T>(
    cache: &mut Option<CachedDataUsageSnapshot>,
    result: Result<LoadedUsageBaseline, Error>,
    loaded_at: tokio::time::Instant,
    refresh_generation: u64,
    current_generation: u64,
    bootstrap_certified_identity: Option<rustfs_data_usage::DataUsageSnapshotIdentity>,
    observation_only_baseline: Option<Arc<DataUsageInfo>>,
    project: impl FnOnce(&UsageSnapshot) -> T,
) -> Option<Result<T, Error>> {
    if current_generation != refresh_generation {
        return None;
    }

    Some(match result {
        Ok(LoadedUsageBaseline {
            info,
            invalid_certification_claim,
            mut degraded_baseline,
            observed_unavailable,
        }) => {
            // A primary read can fall back to an older backup. Refresh the
            // retry age without replacing a newer snapshot this process has
            // already read; snapshot size itself is not an ordering signal.
            // Never attach the discarded load's admin fallback metadata onto
            // the retained newer cached snapshot.
            if let Some(previous) = cache.as_mut()
                && let Some(cached_snapshot) = previous.snapshot.as_ref()
                && snapshot_predates(&info, &cached_snapshot.info)
            {
                previous.loaded_at = loaded_at;
                previous.last_load_failed = false;
                return Some(Ok(project(cached_snapshot)));
            }
            // A flaky observed read must not shrink quota coverage for a TTL
            // window: carry the previous refresh's baseline entries forward,
            // letting the fresh (authoritative) values win where they exist.
            if observed_unavailable && let Some(previous) = cache.as_ref() {
                for (bucket, size) in &previous.degraded_baseline {
                    degraded_baseline.entry(bucket.clone()).or_insert(*size);
                }
            }
            let mut snapshot = UsageSnapshot::new(info, invalid_certification_claim);
            snapshot.bootstrap_certified_identity = bootstrap_certified_identity;
            snapshot.observation_only_baseline = observation_only_baseline;
            let projected = project(&snapshot);
            *cache = Some(CachedDataUsageSnapshot {
                snapshot: Some(snapshot),
                last_load_failed: false,
                loaded_at,
                degraded_baseline,
            });
            Ok(projected)
        }
        Err(e) => {
            // A failed load is negatively cached, but cannot erase the last
            // good snapshot's ordering proof or grounded quota baseline.
            let cached = cache.get_or_insert_with(|| CachedDataUsageSnapshot {
                snapshot: None,
                last_load_failed: true,
                loaded_at,
                degraded_baseline: HashMap::new(),
            });
            cached.loaded_at = loaded_at;
            cached.last_load_failed = true;
            Err(e)
        }
    })
}

type DataUsageSnapshotCache = Arc<RwLock<Option<CachedDataUsageSnapshot>>>;

static DATA_USAGE_SNAPSHOT_CACHE: OnceLock<DataUsageSnapshotCache> = OnceLock::new();
static DATA_USAGE_SNAPSHOT_REFRESH: OnceLock<Arc<TokioMutex<()>>> = OnceLock::new();
static DATA_USAGE_SNAPSHOT_GENERATION: AtomicU64 = AtomicU64::new(0);
static ADMIN_DATA_USAGE_SNAPSHOT_CACHE: OnceLock<DataUsageSnapshotCache> = OnceLock::new();
static ADMIN_DATA_USAGE_SNAPSHOT_REFRESH: TokioMutex<Option<(u64, tokio::time::Instant)>> = TokioMutex::const_new(None);
static ADMIN_DATA_USAGE_SNAPSHOT_GENERATION: AtomicU64 = AtomicU64::new(0);

// Always-on revert detector for rustfs/backlog#1306: one relaxed increment per
// full-bucket version listing is negligible and lets tests prove that admin
// request paths never trigger live listings.
static LIVE_BUCKET_USAGE_COMPUTATIONS: AtomicU64 = AtomicU64::new(0);

/// Number of live full-bucket usage computations performed by this process.
pub fn live_bucket_usage_computations() -> u64 {
    LIVE_BUCKET_USAGE_COMPUTATIONS.load(Ordering::Relaxed)
}

/// Deferred persist thresholds for compression totals: persist after this many
/// operations recorded, but no more often than the min interval when a prior
/// persist is already in flight or recently completed.
const COMPRESSION_PERSIST_BATCH_SIZE: u64 = 100;
const COMPRESSION_PERSIST_MIN_INTERVAL: Duration = Duration::from_secs(30);
/// Serializes background and shutdown compression total flushes using an owned
/// RAII guard so cancellation or panic can never leave persistence permanently wedged,
/// and graceful shutdown awaits any in-flight spawned flush before exiting.
///
/// Lock order: `COMPRESSION_PERSIST_SERIALIZER` -> `COMPRESSION_TOTAL_MEMORY_CACHE`.
/// Background hot-path callers only use non-blocking `try_lock_owned`.
static COMPRESSION_PERSIST_SERIALIZER: LazyLock<Arc<tokio::sync::Mutex<()>>> =
    LazyLock::new(|| Arc::new(tokio::sync::Mutex::new(())));

fn compression_info_is_zero(info: &CompressionTotalInfo) -> bool {
    info.original_bytes_total == 0 && info.compressed_bytes_total == 0 && info.compression_operations_total == 0
}

fn merge_compression_info(base: &CompressionTotalInfo, delta: &CompressionTotalInfo) -> CompressionTotalInfo {
    CompressionTotalInfo {
        original_bytes_total: base.original_bytes_total.saturating_add(delta.original_bytes_total),
        compressed_bytes_total: base.compressed_bytes_total.saturating_add(delta.compressed_bytes_total),
        compression_operations_total: base
            .compression_operations_total
            .saturating_add(delta.compression_operations_total),
    }
}

/// In-memory compression accumulator with debounced, delta-merged persistence state.
#[derive(Debug, Clone)]
struct CompressionTotalState {
    info: CompressionTotalInfo,
    /// Unpersisted local delta accumulated by this node since initialization or last flush.
    pending_delta: CompressionTotalInfo,
    /// True only when this node has unpersisted compression increments to write.
    dirty: bool,
    /// True once at least one automatic/manual persist has fired in this process.
    has_persisted_once: bool,
    /// Operations recorded since the last persist attempt.
    ops_since_persist: u64,
    /// When the last persist was attempted (used for min-interval gating).
    last_persist: tokio::time::Instant,
    /// When `false`, recording is skipped (embedded mode without observability).
    inited: bool,
}

impl Default for CompressionTotalState {
    fn default() -> Self {
        Self {
            info: CompressionTotalInfo::default(),
            pending_delta: CompressionTotalInfo::default(),
            dirty: false,
            has_persisted_once: false,
            ops_since_persist: 0,
            last_persist: tokio::time::Instant::now(),
            inited: false,
        }
    }
}

static COMPRESSION_TOTAL_MEMORY_CACHE: LazyLock<Arc<RwLock<Option<CompressionTotalState>>>> =
    LazyLock::new(|| Arc::new(RwLock::new(Some(CompressionTotalState::default()))));

fn memory_cache() -> &'static UsageMemoryCache {
    USAGE_MEMORY_CACHE.get_or_init(|| Arc::new(RwLock::new(HashMap::new())))
}

fn data_usage_snapshot_cache() -> &'static DataUsageSnapshotCache {
    DATA_USAGE_SNAPSHOT_CACHE.get_or_init(|| Arc::new(RwLock::new(None)))
}

fn data_usage_snapshot_generation() -> u64 {
    DATA_USAGE_SNAPSHOT_GENERATION.load(Ordering::Acquire)
}

fn admin_data_usage_snapshot_cache() -> &'static DataUsageSnapshotCache {
    ADMIN_DATA_USAGE_SNAPSHOT_CACHE.get_or_init(|| Arc::new(RwLock::new(None)))
}

fn admin_data_usage_snapshot_generation() -> u64 {
    ADMIN_DATA_USAGE_SNAPSHOT_GENERATION.load(Ordering::Acquire)
}

fn clear_data_usage_snapshot_cache(cache: &mut Option<CachedDataUsageSnapshot>) {
    DATA_USAGE_SNAPSHOT_GENERATION.fetch_add(1, Ordering::AcqRel);
    *cache = None;
}

fn clear_admin_data_usage_snapshot_cache(cache: &mut Option<CachedDataUsageSnapshot>) {
    ADMIN_DATA_USAGE_SNAPSHOT_GENERATION.fetch_add(1, Ordering::AcqRel);
    *cache = None;
}

fn live_bucket_usage_cache() -> &'static LiveBucketUsageCache {
    LIVE_BUCKET_USAGE_CACHE.get_or_init(|| {
        moka::future::Cache::builder()
            .max_capacity(LIVE_BUCKET_USAGE_MAX_ENTRIES)
            .build()
    })
}

fn usage_memory_generation() -> u64 {
    USAGE_MEMORY_GENERATION.load(Ordering::Acquire)
}

// Data usage storage paths
lazy_static::lazy_static! {
    pub static ref DATA_USAGE_BUCKET: String = format!("{}{}{}",
        crate::disk::RUSTFS_META_BUCKET,
        SLASH_SEPARATOR,
        crate::disk::BUCKET_META_PREFIX
    );
    pub static ref DATA_USAGE_OBJ_NAME_PATH: String = format!("{}{}{}",
        crate::disk::BUCKET_META_PREFIX,
        SLASH_SEPARATOR,
        DATA_USAGE_OBJECT_NAME
    );
    pub static ref DATA_USAGE_OBSERVED_OBJ_NAME_PATH: String = format!("{}{}{}",
        crate::disk::BUCKET_META_PREFIX,
        SLASH_SEPARATOR,
        DATA_USAGE_OBSERVED_OBJECT_NAME
    );
    static ref DATA_USAGE_OBJ_BACKUP_PATH: String = format!("{}.bkp", DATA_USAGE_OBJ_NAME_PATH.as_str());
    static ref LEGACY_DATA_USAGE_OBJ_NAME_PATH: String = format!("{}{}{}",
        crate::disk::BUCKET_META_PREFIX,
        SLASH_SEPARATOR,
        LEGACY_DATA_USAGE_OBJECT_NAME
    );
    static ref LEGACY_DATA_USAGE_OBJ_BACKUP_PATH: String = format!("{}.bkp", LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str());
    pub static ref DATA_COMPRESSION_TOTAL_NAME_PATH: String = format!("{}{}{}",
        crate::disk::BUCKET_META_PREFIX,
        SLASH_SEPARATOR,
        DATA_COMPRESSION_TOTAL_NAME
    );
}

/// Decide whether an incoming usage snapshot must be skipped as stale, given the local
/// wall clock `now`. Mirrors `stale_data_usage_update_reason` in
/// `crates/scanner/src/scanner.rs` — keep the two consistent.
///
/// If the persisted `existing.last_update` is future-dated beyond
/// [`rustfs_data_usage::USAGE_LAST_UPDATE_FUTURE_TOLERANCE`] (clock step-back or a
/// slower-clock scanner leader), it is untrustworthy: the save is allowed so usage
/// stats cannot freeze forever.
fn stale_data_usage_persist_reason(incoming: &DataUsageInfo, existing: &DataUsageInfo, now: SystemTime) -> Option<&'static str> {
    match (incoming.last_update, existing.last_update) {
        (Some(new_ts), Some(existing_ts))
            if new_ts <= existing_ts && !rustfs_data_usage::usage_last_update_is_untrusted_future(existing_ts, now) =>
        {
            Some("older_or_equal_last_update")
        }
        _ => None,
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UsageSnapshotSource {
    Primary,
    Backup,
    LegacyPrimary,
    LegacyBackup,
    Missing,
}

impl UsageSnapshotSource {
    fn is_authoritative(self) -> bool {
        matches!(self, Self::Primary | Self::Backup)
    }

    fn is_backup(self) -> bool {
        matches!(self, Self::Backup | Self::LegacyBackup)
    }
}

fn stale_data_usage_persist_reason_for_source(
    incoming: &DataUsageInfo,
    existing: &DataUsageInfo,
    source: UsageSnapshotSource,
    now: SystemTime,
) -> Option<&'static str> {
    let reason = stale_data_usage_persist_reason(incoming, existing, now);
    if source.is_backup() && incoming.last_update == existing.last_update {
        None
    } else {
        reason
    }
}

/// Store data usage info to backend storage
pub fn store_data_usage_in_backend(data_usage_info: DataUsageInfo, store: Arc<ECStore>) -> BoxFuture<'static, Result<(), Error>> {
    let span = tracing::info_span!("store_data_usage_in_backend", ?data_usage_info);
    Box::pin(
        async move {
            reject_display_only_usage(&data_usage_info)?;
            if data_usage_info.usage_snapshot_converged == Some(false) {
                return Err(Error::other(
                    "nonconverged data usage observations cannot replace the quota-authoritative snapshot",
                ));
            }
            let Some(expected_publication_epoch) = store.scanner_data_usage_publication_epoch().await else {
                return Err(Error::other("data usage publication is blocked by data movement"));
            };
            // Prevent older data from overwriting newer persisted stats
            let existing_snapshot = load_data_usage_snapshot(store.clone()).await;
            if let Ok((existing, source)) = existing_snapshot
                && source.is_authoritative()
                && let Some(reason) =
                    stale_data_usage_persist_reason_for_source(&data_usage_info, &existing, source, SystemTime::now())
            {
                info!(
                    "Skip persisting data usage ({reason}): incoming last_update {:?} <= existing {:?}",
                    data_usage_info.last_update, existing.last_update
                );
                return Ok(());
            }

            save_data_usage_in_backend(data_usage_info, store, expected_publication_epoch).await
        }
        .instrument(span),
    )
}

fn save_data_usage_in_backend(
    data_usage_info: DataUsageInfo,
    store: Arc<ECStore>,
    expected_publication_epoch: u64,
) -> BoxFuture<'static, Result<(), Error>> {
    Box::pin(async move {
        reject_display_only_usage(&data_usage_info)?;
        let data = serde_json::to_vec(&data_usage_info)
            .map_err(|e| Error::other(format!("Failed to serialize data usage info: {e}")))?;

        // Save to backend using the same mechanism as original code
        let Some((publication_guard, publication_epoch)) = store.scanner_data_usage_publication_admission_guard().await else {
            return Err(Error::other("data usage publication is blocked by data movement"));
        };
        if publication_epoch != expected_publication_epoch {
            return Err(Error::other("data usage publication epoch changed before save"));
        }
        crate::config::com::save_config(store.clone(), &DATA_USAGE_OBJ_NAME_PATH, data).await?;
        drop(publication_guard);

        cleanup_observed_data_usage_after_authoritative_save_with_publication(
            store.as_ref(),
            &data_usage_info,
            Some(store.as_ref()),
        )
        .await;

        // Invalidate the cached snapshot so readers observe the new save on their
        // next request instead of waiting out the remaining TTL. The next cached
        // read reloads through `load_data_usage_from_backend`, keeping its
        // backward-compatibility post-processing.
        invalidate_data_usage_snapshot_cache().await;

        Ok(())
    })
}

#[async_trait::async_trait]
trait ObservedDataUsageSnapshotCleanup {
    async fn delete_observed_data_usage_snapshot(&self, revision: &str) -> Result<(), Error>;
}

#[async_trait::async_trait]
impl ObservedDataUsageSnapshotCleanup for ECStore {
    async fn delete_observed_data_usage_snapshot(&self, revision: &str) -> Result<(), Error> {
        self.delete_object(
            RUSTFS_META_BUCKET,
            DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
            ObjectOptions {
                delete_prefix: true,
                delete_prefix_object: true,
                http_preconditions: Some(HTTPPreconditions {
                    if_match: Some(revision.to_string()),
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .map(|_| ())
    }
}

fn cleanup_observed_data_usage_after_authoritative_save_with_publication<'a, S>(
    store: &'a S,
    authoritative: &'a DataUsageInfo,
    publication_store: Option<&'a ECStore>,
) -> BoxFuture<'a, ()>
where
    S: EcstoreObjectIO + ObservedDataUsageSnapshotCleanup + ?Sized,
{
    Box::pin(async move {
        let observed_read_epoch = match publication_store {
            Some(publication_store) => {
                let Some(epoch) = publication_store.scanner_data_usage_publication_epoch().await else {
                    return;
                };
                Some(epoch)
            }
            None => None,
        };
        let observed_snapshot = load_data_usage_for_bucket_removal(store, DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str()).await;
        let (observed, revision) = match observed_snapshot {
            Ok(Some(snapshot)) => snapshot,
            Ok(None) => return,
            Err(err) => {
                record_usage_snapshot_failure(
                    "read_observed_before_authoritative_cleanup",
                    DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
                    &err,
                );
                return;
            }
        };
        if observed_data_usage_is_newer(&observed, authoritative) {
            return;
        }

        let publication_guard = match publication_store {
            Some(publication_store) => {
                let Some((guard, publication_epoch)) = publication_store.scanner_data_usage_publication_admission_guard().await
                else {
                    return;
                };
                if observed_read_epoch.is_some_and(|expected| expected != publication_epoch) {
                    return;
                }
                Some(guard)
            }
            None => None,
        };
        match store.delete_observed_data_usage_snapshot(&revision).await {
            Ok(())
            | Err(Error::ConfigNotFound | Error::FileNotFound | Error::ObjectNotFound(_, _) | Error::PreconditionFailed) => {}
            Err(err) => {
                record_usage_snapshot_failure(
                    "delete_observed_after_authoritative_save",
                    DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
                    &err,
                );
            }
        }
        drop(publication_guard);
    })
}

#[cfg(test)]
async fn cleanup_observed_data_usage_after_authoritative_save<S>(store: &S, authoritative: &DataUsageInfo)
where
    S: EcstoreObjectIO + ObservedDataUsageSnapshotCleanup + ?Sized,
{
    cleanup_observed_data_usage_after_authoritative_save_with_publication(store, authoritative, None).await;
}

fn set_buckets_count_from_usage(data_usage_info: &mut DataUsageInfo) {
    data_usage_info.buckets_count = u64::try_from(data_usage_info.buckets_usage.len()).unwrap_or(u64::MAX);
}

fn remove_bucket_usage_from_info(data_usage_info: &mut DataUsageInfo, bucket: &str) -> bool {
    if bucket.is_empty() {
        return false;
    }

    let removed_usage = data_usage_info.buckets_usage.remove(bucket).is_some();
    let removed_size = data_usage_info.bucket_sizes.remove(bucket).is_some();
    let removed_observation = data_usage_info.usage_snapshot_bucket_observations.remove(bucket).is_some();

    if !removed_usage && !removed_size && !removed_observation {
        return false;
    }

    set_buckets_count_from_usage(data_usage_info);
    data_usage_info.calculate_totals();
    true
}

fn clear_bucket_usage_memory<'a>(
    bucket: &'a str,
    guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
) -> BoxFuture<'a, Result<(), Error>> {
    Box::pin(async move {
        if bucket.is_empty() {
            return Ok(());
        }

        let mut cache = memory_cache().write().await;
        ensure_bucket_namespace_guard(guard, bucket, "data usage memory cleanup")?;
        cache.remove(bucket);
        Ok(())
    })
}

pub fn remove_bucket_usage_from_backend(store: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Result<(), Error>> {
    Box::pin(async move {
        prepare_bucket_usage_for_namespace_change(bucket, None).await?;
        remove_bucket_usage_with_owned_namespace(store, bucket, None).await
    })
}

pub(crate) fn prepare_bucket_usage_for_namespace_change<'a>(
    bucket: &'a str,
    guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
) -> BoxFuture<'a, Result<(), Error>> {
    Box::pin(async move {
        ensure_bucket_namespace_guard(guard, bucket, "data usage cache cleanup")?;
        let _ =
            USAGE_MEMORY_GENERATION.try_update(Ordering::AcqRel, Ordering::Acquire, |current| Some(current.saturating_add(1)));
        live_bucket_usage_cache().invalidate(bucket).await;
        clear_bucket_usage_memory(bucket, guard).await?;

        let mut snapshot_cache = data_usage_snapshot_cache().write().await;
        ensure_bucket_namespace_guard(guard, bucket, "data usage snapshot cache cleanup")?;
        clear_data_usage_snapshot_cache(&mut snapshot_cache);
        drop(snapshot_cache);

        let mut admin_snapshot_cache = admin_data_usage_snapshot_cache().write().await;
        ensure_bucket_namespace_guard(guard, bucket, "admin data usage snapshot cache cleanup")?;
        clear_admin_data_usage_snapshot_cache(&mut admin_snapshot_cache);
        Ok(())
    })
}

#[cfg(test)]
pub(crate) async fn remove_bucket_usage_from_backend_with_guard<S>(
    store: &S,
    bucket: &str,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
) -> Result<(), Error>
where
    S: EcstoreObjectIO + ?Sized,
{
    let result = remove_bucket_usage_from_backend_with_store_and_guard(store, bucket, guard).await;
    invalidate_bucket_usage_snapshot_caches(guard, bucket).await?;
    result
}

pub(crate) fn remove_bucket_usage_from_backend_with_guard_fenced<'a>(
    store: &'a ECStore,
    bucket: &'a str,
    guard: Option<&'a Arc<rustfs_lock::NamespaceLockGuard>>,
) -> BoxFuture<'a, Result<(), Error>> {
    Box::pin(async move {
        let owned_store = crate::bucket::metadata_sys::object_store_in(&store.ctx).await?;
        if !std::ptr::eq(store, owned_store.as_ref()) {
            return Err(Error::other("usage cleanup requires its own metadata store"));
        }
        remove_bucket_usage_with_owned_namespace(owned_store, bucket, guard.cloned()).await
    })
}

fn remove_bucket_usage_with_owned_namespace(
    store: Arc<ECStore>,
    bucket: &str,
    guard: Option<Arc<rustfs_lock::NamespaceLockGuard>>,
) -> BoxFuture<'_, Result<(), Error>> {
    Box::pin(async move {
        let bucket = bucket.to_owned();
        let ctx = Arc::clone(&store.ctx);
        // Retain the bucket generation and movement/object guards through every
        // physical commit even when the namespace request stops waiting.
        ctx.run_detached_mutation(async move {
            let result = remove_bucket_usage_from_backend_with_store_and_guard_and_publication(
                store.as_ref(),
                &bucket,
                guard.as_deref(),
                Some(store.as_ref()),
            )
            .await;
            invalidate_bucket_usage_snapshot_caches(guard.as_deref(), &bucket).await?;
            result
        })
        .await
        .map_err(Error::from)?
    })
}

fn invalidate_bucket_usage_snapshot_caches<'a>(
    guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    bucket: &'a str,
) -> BoxFuture<'a, Result<(), Error>> {
    Box::pin(async move {
        let mut snapshot_cache = data_usage_snapshot_cache().write().await;
        ensure_bucket_namespace_guard(guard, bucket, "data usage snapshot cache invalidation")?;
        clear_data_usage_snapshot_cache(&mut snapshot_cache);
        drop(snapshot_cache);
        let mut admin_snapshot_cache = admin_data_usage_snapshot_cache().write().await;
        ensure_bucket_namespace_guard(guard, bucket, "admin data usage snapshot cache invalidation")?;
        clear_admin_data_usage_snapshot_cache(&mut admin_snapshot_cache);
        Ok(())
    })
}

fn load_data_usage_for_bucket_removal<'a, S>(
    store: &'a S,
    object: &'a str,
) -> BoxFuture<'a, Result<Option<LoadedBucketUsageForRemoval>, Error>>
where
    S: EcstoreObjectIO + ?Sized,
{
    Box::pin(async move {
        let mut reader = match store
            .get_object_reader(RUSTFS_META_BUCKET, object, None, http::HeaderMap::new(), &ObjectOptions::default())
            .await
        {
            Ok(reader) => reader,
            Err(Error::FileNotFound | Error::ObjectNotFound(_, _) | Error::ConfigNotFound) => return Ok(None),
            Err(err) => return Err(map_data_usage_metadata_read_error(err, object)),
        };
        let revision = reader
            .object_info
            .etag
            .as_deref()
            .filter(|etag| !etag.is_empty())
            .map(str::to_owned)
            .ok_or_else(|| Error::other("data usage snapshot has no ETag"))?;
        let mut data_usage_info = parse_usage_snapshot(
            &reader
                .read_all()
                .await
                .map_err(|err| map_data_usage_metadata_read_error(err, object))?,
        )?;
        populate_backward_compatible_usage_maps(&mut data_usage_info);
        validate_complete_usage_snapshot(&mut data_usage_info);
        Ok(Some((data_usage_info, revision)))
    })
}

/// A missing usage object is harmless during bucket creation, but a missing
/// system metadata volume is a storage outage. Keep the latter retryable and
/// distinguishable from the user bucket not existing.
fn map_data_usage_metadata_read_error(err: Error, object: &str) -> Error {
    match err {
        Error::BucketNotFound(_) | Error::VolumeNotFound => {
            Error::InsufficientReadQuorum(RUSTFS_META_BUCKET.to_string(), object.to_string())
        }
        other => other,
    }
}

fn data_usage_contains_bucket(data_usage_info: &DataUsageInfo, bucket: &str) -> bool {
    data_usage_info.buckets_usage.contains_key(bucket)
        || data_usage_info.bucket_sizes.contains_key(bucket)
        || data_usage_info.usage_snapshot_bucket_observations.contains_key(bucket)
}

// Windows SystemTime rounds sub-tick additions down. Preserve the 1 ns step elsewhere.
const USAGE_REVISION_STEP: Duration = Duration::from_nanos(if cfg!(windows) { 100 } else { 1 });

fn advance_data_usage_last_update(data_usage_info: &mut DataUsageInfo) {
    let previous = data_usage_info.snapshot_identity();
    let now = SystemTime::now();
    data_usage_info.last_update = Some(match data_usage_info.last_update {
        Some(last_update) if last_update >= now => last_update.checked_add(USAGE_REVISION_STEP).unwrap_or(now),
        _ => now,
    });
    let current = data_usage_info.snapshot_identity();
    // Namespace cleanup advances the root revision without rescanning the surviving buckets.
    // Carry only observations bound to the root we read. Their sources and completion times stay intact.
    data_usage_info.usage_snapshot_bucket_observations.retain(|_, observation| {
        if observation.snapshot_identity != previous {
            return false;
        }
        observation.snapshot_identity = current;
        true
    });
}

#[cfg(test)]
async fn remove_bucket_usage_from_backend_with_store<S>(store: &S, bucket: &str) -> Result<(), Error>
where
    S: EcstoreObjectIO + ?Sized,
{
    remove_bucket_usage_from_backend_with_store_and_guard(store, bucket, None).await
}

fn ensure_bucket_namespace_guard(
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
    bucket: &str,
    operation: &'static str,
) -> Result<(), Error> {
    if guard.is_some_and(rustfs_lock::NamespaceLockGuard::is_lock_lost) {
        return Err(Error::other(format!("bucket namespace lock was lost before {operation}: {bucket}")));
    }
    Ok(())
}

#[cfg(test)]
async fn remove_bucket_usage_from_backend_with_store_and_guard<S>(
    store: &S,
    bucket: &str,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
) -> Result<(), Error>
where
    S: EcstoreObjectIO + ?Sized,
{
    remove_bucket_usage_from_backend_with_store_and_guard_and_publication(store, bucket, guard, None).await
}

#[derive(Clone, Copy)]
enum BucketUsageAbsencePolicy<'a> {
    /// Skip rewriting an existing snapshot when the target bucket is absent;
    /// when the snapshot object itself is missing, seed it only if a seed was
    /// provided.
    SkipIfAbsent(Option<&'a DataUsageInfo>),
    /// Always advance `last_update` on an existing snapshot even when `bucket`
    /// is absent (fallback when optional observed snapshot cleanup fails, or
    /// direct object-level namespace fencing).
    ForceAdvanceExisting(Option<&'a DataUsageInfo>),
}

fn remove_bucket_usage_from_backend_with_store_and_guard_and_publication<'a, S>(
    store: &'a S,
    bucket: &'a str,
    guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    publication_store: Option<&'a ECStore>,
) -> BoxFuture<'a, Result<(), Error>>
where
    S: EcstoreObjectIO + ?Sized,
{
    Box::pin(async move {
        ensure_bucket_namespace_guard(guard, bucket, "data usage primary cleanup")?;
        let primary_seed_epoch = match publication_store {
            Some(publication_store) => Some(
                publication_store
                    .data_usage_namespace_cleanup_epoch()
                    .await
                    .ok_or_else(|| Error::other("data usage namespace cleanup epoch is unavailable"))?,
            ),
            None => None,
        };
        let primary_seed = load_data_usage_seed_for_missing_primary(store)
            .await?
            .filter(|data_usage_info| data_usage_contains_bucket(data_usage_info, bucket));
        let primary_updated = remove_bucket_usage_from_object_with_retries_and_publication_inner(
            store,
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            bucket,
            DATA_USAGE_REMOVE_CAS_RETRIES,
            BucketUsageAbsencePolicy::SkipIfAbsent(primary_seed.as_ref()),
            guard,
            publication_store.map(|store| (store, primary_seed_epoch)),
        )
        .await?;

        ensure_bucket_namespace_guard(guard, bucket, "data usage backup cleanup")?;
        let backup_seed_epoch = match publication_store {
            Some(publication_store) => Some(
                publication_store
                    .data_usage_namespace_cleanup_epoch()
                    .await
                    .ok_or_else(|| Error::other("data usage namespace cleanup epoch is unavailable"))?,
            ),
            None => None,
        };
        let backup_seed = if primary_updated {
            load_data_usage_for_bucket_removal(store, DATA_USAGE_OBJ_NAME_PATH.as_str())
                .await?
                .map(|(data_usage_info, _)| data_usage_info)
                .filter(|data_usage_info| !data_usage_info.usage_snapshot_bootstrap_pending)
                .or_else(|| {
                    primary_seed
                        .clone()
                        .filter(|data_usage_info| !data_usage_info.usage_snapshot_bootstrap_pending)
                })
        } else {
            None
        };
        remove_bucket_usage_from_object_with_retries_and_publication_inner(
            store,
            DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
            bucket,
            DATA_USAGE_REMOVE_CAS_RETRIES,
            BucketUsageAbsencePolicy::SkipIfAbsent(backup_seed.as_ref()),
            guard,
            publication_store.map(|store| (store, backup_seed_epoch)),
        )
        .await?;

        ensure_bucket_namespace_guard(guard, bucket, "observed data usage cleanup")?;
        if let Err(err) = remove_bucket_usage_from_object_with_retries_and_publication_inner(
            store,
            DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
            bucket,
            DATA_USAGE_REMOVE_CAS_RETRIES,
            BucketUsageAbsencePolicy::SkipIfAbsent(None),
            guard,
            publication_store.map(|store| (store, None)),
        )
        .await
        {
            // When primary was not rewritten above (because `bucket` was absent from
            // the authoritative snapshot), best-effort advance the authoritative
            // timestamp so admin selection rejects this observation even if optional
            // cleanup fails. Never make an admin-only freshness artifact block
            // DeleteBucket.
            if !primary_updated {
                let _ = remove_bucket_usage_from_object_with_retries_and_publication_inner(
                    store,
                    DATA_USAGE_OBJ_NAME_PATH.as_str(),
                    bucket,
                    DATA_USAGE_REMOVE_CAS_RETRIES,
                    BucketUsageAbsencePolicy::ForceAdvanceExisting(None),
                    guard,
                    publication_store.map(|store| (store, None)),
                )
                .await;
            }
            record_usage_snapshot_failure("remove_bucket_from_observed", DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &err);
        }

        for object in [
            LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str(),
            LEGACY_DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
        ] {
            remove_bucket_usage_from_object_with_retries_and_publication_inner(
                store,
                object,
                bucket,
                DATA_USAGE_REMOVE_CAS_RETRIES,
                BucketUsageAbsencePolicy::SkipIfAbsent(None),
                guard,
                publication_store.map(|store| (store, None)),
            )
            .await?;
        }
        Ok(())
    })
}

fn load_data_usage_seed_for_missing_primary<S>(store: &S) -> BoxFuture<'_, Result<Option<DataUsageInfo>, Error>>
where
    S: EcstoreObjectIO + ?Sized,
{
    Box::pin(async move {
        for (object, authoritative) in [
            (DATA_USAGE_OBJ_BACKUP_PATH.as_str(), true),
            (LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str(), false),
            (LEGACY_DATA_USAGE_OBJ_BACKUP_PATH.as_str(), false),
        ] {
            if let Some((mut data_usage_info, _)) = load_data_usage_for_bucket_removal(store, object).await? {
                if !authoritative {
                    data_usage_info.usage_snapshot_complete = false;
                }
                return Ok(Some(data_usage_info));
            }
        }
        Ok(None)
    })
}

#[cfg(test)]
async fn remove_bucket_usage_from_object_with_retries<S>(
    store: &S,
    object: &str,
    bucket: &str,
    cas_retries: usize,
    missing_seed: Option<&DataUsageInfo>,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
) -> Result<(), Error>
where
    S: EcstoreObjectIO + ?Sized,
{
    remove_bucket_usage_from_object_with_retries_and_publication(store, object, bucket, cas_retries, missing_seed, guard, None)
        .await
}

#[cfg(test)]
async fn remove_bucket_usage_from_object_with_retries_and_publication<S>(
    store: &S,
    object: &str,
    bucket: &str,
    cas_retries: usize,
    missing_seed: Option<&DataUsageInfo>,
    guard: Option<&rustfs_lock::NamespaceLockGuard>,
    publication: Option<(&ECStore, Option<u64>)>,
) -> Result<(), Error>
where
    S: EcstoreObjectIO + ?Sized,
{
    remove_bucket_usage_from_object_with_retries_and_publication_inner(
        store,
        object,
        bucket,
        cas_retries,
        BucketUsageAbsencePolicy::ForceAdvanceExisting(missing_seed),
        guard,
        publication,
    )
    .await
    .map(|_| ())
}

fn remove_bucket_usage_from_object_with_retries_and_publication_inner<'a, S>(
    store: &'a S,
    object: &'a str,
    bucket: &'a str,
    cas_retries: usize,
    absence_policy: BucketUsageAbsencePolicy<'a>,
    guard: Option<&'a rustfs_lock::NamespaceLockGuard>,
    publication: Option<(&'a ECStore, Option<u64>)>,
) -> BoxFuture<'a, Result<bool, Error>>
where
    S: EcstoreObjectIO + ?Sized,
{
    Box::pin(async move {
        for attempt in 0..=cas_retries {
            ensure_bucket_namespace_guard(guard, bucket, "data usage snapshot cleanup")?;
            let read_epoch = match publication {
                Some((publication_store, expected_publication_epoch)) => {
                    let epoch = publication_store
                        .data_usage_namespace_cleanup_epoch()
                        .await
                        .ok_or_else(|| Error::other("data usage namespace cleanup epoch is unavailable"))?;
                    if expected_publication_epoch.is_some_and(|expected| expected != epoch) {
                        return Err(Error::other("data usage publication epoch changed before snapshot read"));
                    }
                    Some(epoch)
                }
                None => None,
            };
            let loaded_snapshot = load_data_usage_for_bucket_removal(store, object).await?;
            let (mut data_usage_info, revision) = match loaded_snapshot {
                Some((data_usage_info, revision)) => {
                    if matches!(absence_policy, BucketUsageAbsencePolicy::SkipIfAbsent(_))
                        && !data_usage_contains_bucket(&data_usage_info, bucket)
                    {
                        return Ok(false);
                    }
                    (data_usage_info, Some(revision))
                }
                None => match absence_policy {
                    BucketUsageAbsencePolicy::SkipIfAbsent(Some(data_usage_info))
                    | BucketUsageAbsencePolicy::ForceAdvanceExisting(Some(data_usage_info)) => (data_usage_info.clone(), None),
                    BucketUsageAbsencePolicy::SkipIfAbsent(None) | BucketUsageAbsencePolicy::ForceAdvanceExisting(None) => {
                        return Ok(false);
                    }
                },
            };
            remove_bucket_usage_from_info(&mut data_usage_info, bucket);
            advance_data_usage_last_update(&mut data_usage_info);

            let data = serde_json::to_vec(&data_usage_info)
                .map_err(|err| Error::other(format!("Failed to serialize data usage info: {err}")))?;
            let mut put_data = PutObjReader::from_vec(data);
            let http_preconditions = match revision.as_ref() {
                Some(revision) => HTTPPreconditions {
                    if_match: Some(revision.clone()),
                    ..Default::default()
                },
                None => HTTPPreconditions {
                    if_none_match: Some("*".to_string()),
                    ..Default::default()
                },
            };
            ensure_bucket_namespace_guard(guard, bucket, "data usage snapshot commit")?;
            let publication_guard = match publication {
                Some((publication_store, expected_publication_epoch)) => {
                    let Some((guard, publication_epoch)) = publication_store.data_usage_namespace_cleanup_guard().await else {
                        return Err(Error::other("data usage namespace cleanup epoch is unavailable"));
                    };
                    if expected_publication_epoch
                        .or(read_epoch)
                        .is_some_and(|expected| expected != publication_epoch)
                    {
                        return Err(Error::other("data usage publication epoch changed before snapshot commit"));
                    }
                    Some(guard)
                }
                None => None,
            };
            let save_result = match publication {
                Some((publication_store, _)) => {
                    publication_store
                        .put_usage_snapshot_for_namespace_cleanup(object, revision.as_deref(), &mut put_data, guard)
                        .await
                }
                None => {
                    store
                        .put_object(
                            RUSTFS_META_BUCKET,
                            object,
                            &mut put_data,
                            &ObjectOptions {
                                max_parity: true,
                                http_preconditions: Some(http_preconditions),
                                ..Default::default()
                            },
                        )
                        .await
                }
            };
            drop(publication_guard);
            match save_result.map_err(|err| crate::config::com::map_system_metadata_write_error(err, object)) {
                Ok(_) => return Ok(true),
                Err(err) => {
                    if let Some((observed, observed_revision)) = load_data_usage_for_bucket_removal(store, object).await? {
                        let revision_advanced = revision.as_ref().is_none_or(|revision| revision != &observed_revision);
                        if revision_advanced && !data_usage_contains_bucket(&observed, bucket) {
                            return Ok(true);
                        }
                        if attempt < cas_retries
                            && (err == Error::PreconditionFailed || revision.as_ref() != Some(&observed_revision))
                        {
                            ensure_bucket_namespace_guard(guard, bucket, "data usage snapshot retry")?;
                            continue;
                        }
                    } else if attempt < cas_retries && err == Error::PreconditionFailed {
                        continue;
                    }
                    return Err(err);
                }
            }
        }

        Err(Error::other("data usage bucket removal CAS retries exhausted"))
    })
}

fn record_usage_snapshot_failure(operation: &'static str, object: &str, e: &Error) {
    let reason = classify_system_path_failure_reason(e);
    record_system_path_failure("data_usage", operation, reason);
    error!(
        event = "data_usage_snapshot_load_failed",
        component = "ecstore",
        subsystem = "data_usage",
        state = "read_failed",
        operation,
        reason,
        object = %object,
        error = %e,
        "data usage snapshot load failed"
    );
}

fn record_usage_snapshot_decode_failure(operation: &'static str, object: &str, e: &Error) {
    const REASON: &str = "decode_error";
    record_system_path_failure("data_usage", operation, REASON);
    error!(
        event = "data_usage_snapshot_load_failed",
        component = "ecstore",
        subsystem = "data_usage",
        state = "decode_failed",
        operation,
        reason = REASON,
        object = %object,
        error = %e,
        "data usage snapshot load failed"
    );
}

fn parse_usage_snapshot(buf: &[u8]) -> Result<DataUsageInfo, Error> {
    let mut info: DataUsageInfo = serde_json::from_slice(buf).map_err(|e| {
        Error::other(format!(
            "Failed to deserialize data usage info: {:?} at line {} column {}",
            e.classify(),
            e.line(),
            e.column()
        ))
    })?;
    reject_display_only_usage(&info)?;
    for usage in info.buckets_usage.values_mut() {
        usage.normalize_usage_provenance();
    }
    Ok(info)
}

fn reject_display_only_usage(info: &DataUsageInfo) -> Result<(), Error> {
    if info.usage_snapshot_certified_buckets.is_some() {
        return Err(Error::other("completed-bucket sidecar is not a namespace baseline"));
    }
    if info.usage_snapshot_admin_projection {
        return Err(Error::other("admin usage projections cannot be persisted or used as a storage baseline"));
    }
    Ok(())
}

/// Decide which usage snapshot to serve: a primary usage object or its
/// `.bkp` backup. The backup future is polled only when the primary is unusable,
/// so the healthy path performs a single read.
///
/// `Ok(DataUsageInfo::default())` is returned only when BOTH the primary and
/// the backup are `ConfigNotFound` — a genuine "no snapshot yet". A real
/// primary failure with a missing backup propagates as an error instead of
/// being rendered as confirmed all-zero stats.
fn resolve_loaded_snapshot_pair_with_source<'a>(
    primary: Result<Vec<u8>, Error>,
    backup: impl Future<Output = Result<Vec<u8>, Error>> + Send + 'a,
    primary_path: &'a str,
    backup_path: &'a str,
) -> BoxFuture<'a, Result<(DataUsageInfo, UsageSnapshotSource), Error>> {
    Box::pin(async move {
        let primary_failure = match primary {
            Ok(buf) => match parse_usage_snapshot(&buf) {
                Ok(info) => return Ok((info, UsageSnapshotSource::Primary)),
                Err(e) => {
                    record_usage_snapshot_decode_failure("parse_primary", primary_path, &e);
                    e
                }
            },
            Err(e) => {
                if e != Error::ConfigNotFound {
                    record_usage_snapshot_failure("read_primary", primary_path, &e);
                }
                e
            }
        };
        match backup.await {
            Ok(buf) => match parse_usage_snapshot(&buf) {
                Ok(info) => Ok((info, UsageSnapshotSource::Backup)),
                Err(e) => {
                    record_usage_snapshot_decode_failure("parse_backup", backup_path, &e);
                    Err(e)
                }
            },
            Err(Error::ConfigNotFound) if primary_failure == Error::ConfigNotFound => {
                Ok((DataUsageInfo::default(), UsageSnapshotSource::Missing))
            }
            Err(Error::ConfigNotFound) => Err(primary_failure),
            Err(e) => {
                record_usage_snapshot_failure("read_backup", backup_path, &e);
                if e.is_transient_read_failure()
                    && primary_failure != Error::ConfigNotFound
                    && !primary_failure.is_transient_read_failure()
                {
                    Err(primary_failure)
                } else {
                    Err(e)
                }
            }
        }
    })
}

#[allow(
    dead_code,
    reason = "primary/backup snapshot fallback asserted by this file's tests (backlog#1823)"
)]
fn resolve_loaded_snapshot<'a>(
    primary: Result<Vec<u8>, Error>,
    backup: impl Future<Output = Result<Vec<u8>, Error>> + Send + 'a,
) -> BoxFuture<'a, Result<DataUsageInfo, Error>> {
    Box::pin(async move {
        Ok(resolve_loaded_snapshot_pair_with_source(
            primary,
            backup,
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
        )
        .await?
        .0)
    })
}

#[cfg(test)]
async fn resolve_loaded_snapshot_with_source(
    primary: Result<Vec<u8>, Error>,
    backup: impl Future<Output = Result<Vec<u8>, Error>> + Send,
) -> Result<(DataUsageInfo, UsageSnapshotSource), Error> {
    resolve_loaded_snapshot_pair_with_source(
        primary,
        backup,
        DATA_USAGE_OBJ_NAME_PATH.as_str(),
        DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
    )
    .await
}

fn load_data_usage_snapshot_from_store<S: EcstoreObjectIO>(
    store: Arc<S>,
) -> BoxFuture<'static, Result<(DataUsageInfo, UsageSnapshotSource), Error>> {
    Box::pin(async move {
        let primary = read_config_preserve_empty(store.clone(), &DATA_USAGE_OBJ_NAME_PATH).await;
        let authoritative = resolve_loaded_snapshot_pair_with_source(
            primary,
            {
                let store = store.clone();
                async move { read_config_preserve_empty(store, &DATA_USAGE_OBJ_BACKUP_PATH).await }
            },
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
        )
        .await?;
        if authoritative.1 != UsageSnapshotSource::Missing {
            return Ok(authoritative);
        }

        let legacy_primary = read_config_preserve_empty(store.clone(), &LEGACY_DATA_USAGE_OBJ_NAME_PATH).await;
        let legacy = resolve_loaded_snapshot_pair_with_source(
            legacy_primary,
            async move { read_config_preserve_empty(store, &LEGACY_DATA_USAGE_OBJ_BACKUP_PATH).await },
            LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str(),
            LEGACY_DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
        )
        .await?;
        Ok((
            legacy.0,
            match legacy.1 {
                UsageSnapshotSource::Primary => UsageSnapshotSource::LegacyPrimary,
                UsageSnapshotSource::Backup => UsageSnapshotSource::LegacyBackup,
                source => source,
            },
        ))
    })
}

fn load_data_usage_snapshot(store: Arc<ECStore>) -> BoxFuture<'static, Result<(DataUsageInfo, UsageSnapshotSource), Error>> {
    Box::pin(async move { load_data_usage_snapshot_from_store(store).await })
}

/// Load data usage info from backend storage
pub fn load_data_usage_from_backend(store: Arc<ECStore>) -> BoxFuture<'static, Result<DataUsageInfo, Error>> {
    let span = tracing::info_span!("load_data_usage_from_backend");
    Box::pin(async move { Ok(load_data_usage_from_backend_with_baseline(store).await?.info) }.instrument(span))
}

/// One refresh of the persisted usage snapshot plus the quota-admission
/// baseline derived from it.
struct LoadedUsageBaseline {
    info: DataUsageInfo,
    /// Certification failures detected before normalization can demote the sample.
    invalid_certification_claim: bool,
    degraded_baseline: HashMap<String, u64>,
    /// True when the observed snapshot could not be read (a transport error,
    /// not absence): the cached loader then carries the previous refresh's
    /// baseline entries forward instead of shrinking quota coverage for a
    /// whole TTL window over one flaky read.
    observed_unavailable: bool,
}

/// Like [`load_data_usage_from_backend`], but also returns the pre-discard
/// per-bucket sizes so the cached loader can retain them as the degraded
/// quota-admission baseline (issue #5716).
fn load_data_usage_from_backend_with_baseline(store: Arc<ECStore>) -> BoxFuture<'static, Result<LoadedUsageBaseline, Error>> {
    Box::pin(async move {
        let (loaded_snapshot, source) = load_data_usage_snapshot(store.clone()).await?;
        // The observed-newness gate below compares against the snapshot as
        // persisted, before normalization demotes or discards anything.
        let authoritative_as_persisted = loaded_snapshot.snapshot_identity();
        let (info, mut degraded_baseline, invalid_certification_claim) =
            normalize_loaded_data_usage(loaded_snapshot, source.is_authoritative()).await;

        // A bucket without a converged scanner cycle behind it — a freshly joined
        // replica whose every cycle is superseded by the sustained replication
        // write stream, or a bucket created after the last converged cycle on a
        // busy site (#6852) — has no authoritative size, and quota admission
        // fails its writes closed indefinitely. The observed (nonconverged)
        // snapshot those superseded cycles still publish is the only grounded
        // usage in that window, so it backfills buckets the loaded baseline does
        // not cover; a value already in the baseline always wins. The newness
        // gate ties the observation to this exact authoritative snapshot, so a
        // stale observed object left behind by an earlier incarnation (e.g. a
        // deleted and recreated bucket) cannot inject ghost usage. Loads sit
        // behind the same cache as the snapshot itself, so this adds one backend
        // read per snapshot refresh.
        let mut observed_unavailable = false;
        match load_observed_data_usage_snapshot(store).await {
            Ok(Some(observed)) if observed_data_usage_is_newer_than_identity(&observed, authoritative_as_persisted) => {
                backfill_degraded_baseline_from_observed(&mut degraded_baseline, &observed);
            }
            Ok(_) => {}
            Err(_) => observed_unavailable = true,
        }

        Ok(LoadedUsageBaseline {
            info,
            invalid_certification_claim,
            degraded_baseline,
            observed_unavailable,
        })
    })
}

/// Fill quota-baseline gaps from an observed (nonconverged) snapshot without
/// overriding any bucket the authoritative baseline already covers.
fn backfill_degraded_baseline_from_observed(degraded_baseline: &mut HashMap<String, u64>, observed: &DataUsageInfo) {
    if observed.usage_snapshot_admin_projection {
        return;
    }
    // A bucket can span multiple erasure sets. When a partial observation lacks
    // a bucket-usage contribution from any live (non-tombstone) set — either
    // because that set has not reported a cycle yet or only carries
    // `observation_only` provenance — `observed.buckets_usage` reflects only a
    // subset of sets and would under-report quota baselines (e.g. seeding `0`
    // bytes when all objects hash to unfinished sets).
    if (observed.usage_snapshot_partial && observed.usage_snapshot_set_states.iter().all(|state| state.tombstone))
        || observed_has_incomplete_live_set_bucket_usage(observed)
    {
        return;
    }
    for (bucket, usage) in &observed.buckets_usage {
        degraded_baseline.entry(bucket.clone()).or_insert(usage.size);
    }
}

fn observed_has_incomplete_live_set_bucket_usage(observed: &DataUsageInfo) -> bool {
    observed
        .usage_snapshot_set_states
        .iter()
        .any(|state| !state.tombstone && (state.scanner_cycle.is_none() || state.observation_only))
}

/// `Ok(None)` means the observed snapshot is absent or invalid (a settled
/// answer); `Err` means it could not be read at all, so the caller may keep
/// using what it learned from a previous read.
fn load_observed_data_usage_snapshot(store: Arc<ECStore>) -> BoxFuture<'static, Result<Option<DataUsageInfo>, Error>> {
    Box::pin(async move {
        let data = match read_config_preserve_empty(store, &DATA_USAGE_OBSERVED_OBJ_NAME_PATH).await {
            Ok(data) => data,
            Err(Error::ConfigNotFound) => return Ok(None),
            Err(err) => {
                record_usage_snapshot_failure("read_observed", DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &err);
                return Err(err);
            }
        };

        match parse_usage_snapshot(&data) {
            Ok(info)
                if info.usage_snapshot_converged == Some(false)
                    && (info.is_complete_bucket_usage_snapshot() || info.is_valid_partial_snapshot()) =>
            {
                Ok(Some(info))
            }
            Ok(_) => {
                error!(
                    event = "data_usage_snapshot_load_failed",
                    component = "ecstore",
                    subsystem = "data_usage",
                    state = "invalid_observed_snapshot",
                    object = %DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
                    "observed data usage snapshot was not a structurally complete nonconverged view"
                );
                Ok(None)
            }
            Err(err) => {
                record_usage_snapshot_decode_failure("parse_observed", DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), &err);
                Ok(None)
            }
        }
    })
}

fn select_admin_data_usage_snapshot(
    authoritative: DataUsageInfo,
    authoritative_format: bool,
    observed: Option<DataUsageInfo>,
) -> (DataUsageInfo, bool) {
    let (selected, format, _) = select_admin_data_usage_snapshot_with_fallback(authoritative, authoritative_format, observed);
    (selected, format)
}

fn select_admin_data_usage_snapshot_with_fallback(
    mut authoritative: DataUsageInfo,
    authoritative_format: bool,
    observed: Option<DataUsageInfo>,
) -> (DataUsageInfo, bool, Option<DataUsageInfo>) {
    if authoritative_format
        && authoritative.is_complete_bucket_usage_snapshot()
        && authoritative.usage_snapshot_converged.is_none()
    {
        authoritative.usage_snapshot_converged = Some(true);
    }
    match observed {
        Some(observed)
            if observed.usage_snapshot_partial
                && authoritative.is_complete_bucket_usage_snapshot()
                && observed_data_usage_is_newer(&observed, &authoritative) =>
        {
            // A bucket can span several sets. Without a current or retained
            // generation for every live set, its observed sum is only a subset,
            // not a replacement for the last complete bucket total. Keep the
            // baseline's timestamp and provenance until coverage is available.
            // Sets marked `observation_only` carry cycle/epoch provenance solely
            // for per-bucket companion observations and did not contribute to
            // `observed.buckets_usage`.
            if authoritative_format && observed_has_incomplete_live_set_bucket_usage(&observed) {
                let has_structurally_valid_observation = observed.usage_snapshot_bucket_observations.values().any(|obs| {
                    obs.usage
                        .bucket_incarnation
                        .as_deref()
                        .is_some_and(|inc| obs.matches_snapshot(&observed, inc))
                });
                if !has_structurally_valid_observation {
                    return (authoritative, authoritative_format, None);
                }
                // Incomplete or observation-only sets must never merge partial
                // `buckets_usage` over the authoritative baseline. Retain the
                // untouched canonical baseline so the live-incarnation pass can
                // restore it verbatim if zero observations survive full validation.
                let canonical_baseline = authoritative.clone();
                let mut observed_only = observed;
                observed_only.buckets_usage.clear();
                observed_only.bucket_sizes.clear();
                observed_only.buckets_count = 0;
                return (
                    merge_partial_observation_for_admin(authoritative, observed_only),
                    true,
                    Some(canonical_baseline),
                );
            }
            (merge_partial_observation_for_admin(authoritative, observed), true, None)
        }
        Some(observed) if observed_data_usage_is_newer(&observed, &authoritative) => (observed, true, None),
        Some(observed) if authoritative_format && has_observations_from_same_bootstrap(&observed, &authoritative) => {
            // An election fenced the empty root. Return only the historical
            // per-bucket proofs for the subsequent live-incarnation check.
            // Leave the authoritative baseline unset: this response cannot
            // supersede a request-side write using an old scan window.
            (
                DataUsageInfo {
                    last_update: observed.last_update,
                    scanner_epoch: observed.scanner_epoch,
                    scanner_cycle: observed.scanner_cycle,
                    usage_snapshot_set_states: observed.usage_snapshot_set_states,
                    usage_snapshot_bucket_observations: observed.usage_snapshot_bucket_observations,
                    usage_snapshot_partial: true,
                    usage_snapshot_observational: true,
                    usage_snapshot_converged: Some(false),
                    ..Default::default()
                },
                true,
                None,
            )
        }
        _ => (authoritative, authoritative_format, None),
    }
}

pub(super) fn has_observations_from_same_bootstrap(observed: &DataUsageInfo, current: &DataUsageInfo) -> bool {
    let Some(previous) = observed.usage_snapshot_authoritative_baseline else {
        return false;
    };
    current.has_usage_bootstrap_marker_shape()
        && observed.usage_snapshot_rebuild_generation == current.usage_snapshot_rebuild_generation
        && previous.last_update == current.last_update
        && previous.scanner_cycle.is_none()
        && previous
            .scanner_epoch
            .zip(current.scanner_epoch)
            .is_some_and(|(old, new)| old < new)
        && !observed.usage_snapshot_bucket_observations.is_empty()
        && observed.is_valid_partial_snapshot()
        && observed_data_usage_is_newer_than_identity(observed, previous)
}

fn merge_partial_observation_for_admin(mut authoritative: DataUsageInfo, observed: DataUsageInfo) -> DataUsageInfo {
    // The response takes the observation's cycle below. Buckets absent from
    // that observation retain their old value and original certificate.
    for usage in authoritative.buckets_usage.values_mut() {
        usage.mark_carried();
    }
    for (bucket, usage) in observed.buckets_usage {
        authoritative.buckets_usage.insert(bucket, usage);
    }

    authoritative.last_update = observed.last_update;
    authoritative.scanner_cycle = observed.scanner_cycle;
    authoritative.scanner_epoch = observed.scanner_epoch;
    authoritative.usage_snapshot_complete = false;
    authoritative.usage_snapshot_partial = true;
    authoritative.usage_snapshot_converged = Some(false);
    authoritative.usage_snapshot_authoritative_baseline = observed.usage_snapshot_authoritative_baseline;
    authoritative.usage_snapshot_set_states = observed.usage_snapshot_set_states;
    authoritative.usage_snapshot_bucket_observations = observed.usage_snapshot_bucket_observations;
    authoritative.usage_snapshot_bootstrap_pending = false;
    authoritative.buckets_count = authoritative.buckets_usage.len() as u64;
    authoritative.bucket_sizes = authoritative
        .buckets_usage
        .iter()
        .map(|(bucket, usage)| (bucket.clone(), usage.size))
        .collect();
    authoritative.replication_info.clear();
    authoritative.tier_stats = None;
    authoritative.unknown_tier_stats = None;
    authoritative.calculate_totals();
    authoritative
}

async fn load_admin_data_usage_from_backend(store: Arc<ECStore>) -> Result<AdminUsageCacheEntry, Error> {
    // Give both optional companions one deadline so a timeout cannot delay a
    // usable primary snapshot beyond the bounded admin refresh.
    let companion_deadline = tokio::time::Instant::now() + ADMIN_USAGE_COMPANION_TIMEOUT;
    let (authoritative, observed) = tokio::join!(
        load_data_usage_snapshot(store.clone()),
        tokio::time::timeout_at(companion_deadline, load_observed_data_usage_snapshot(store.clone())),
    );
    let (authoritative, source) = authoritative?;
    let observed = observed.ok().and_then(Result::ok).flatten();
    if source.is_authoritative() && authoritative.has_usage_bootstrap_marker_shape() {
        let certified = if tokio::time::Instant::now() < companion_deadline {
            tokio::time::timeout_at(companion_deadline, snapshot_view::load_certified_buckets(store, &authoritative))
                .await
                .ok()
                .and_then(Result::ok)
                .flatten()
        } else {
            None
        };
        if let Some(certified) = certified {
            let certified_identity = certified.snapshot_identity();
            let bootstrap_certified =
                snapshot_view::project_bootstrap_completed_buckets(authoritative.clone(), source, certified)?;
            let Some(observed) = observed else {
                return Ok(AdminUsageCacheEntry {
                    info: bootstrap_certified,
                    bootstrap_certified_identity: None,
                    observation_only_baseline: None,
                });
            };
            let (selected, selected_is_current_format) =
                select_admin_data_usage_snapshot(authoritative, source.is_authoritative(), Some(observed));
            if !selected.usage_snapshot_observational && selected.has_usage_bootstrap_marker_shape() {
                return Ok(AdminUsageCacheEntry {
                    info: bootstrap_certified,
                    bootstrap_certified_identity: None,
                    observation_only_baseline: None,
                });
            }
            let normalized = normalize_loaded_data_usage(selected, selected_is_current_format).await.0;
            let (info, bootstrap_certified_identity) =
                merge_bootstrap_certified_into_admin_observation(normalized, bootstrap_certified, certified_identity);
            return Ok(AdminUsageCacheEntry {
                info,
                bootstrap_certified_identity,
                observation_only_baseline: None,
            });
        }
    }
    let (selected, selected_is_current_format, observation_only_baseline_raw) =
        select_admin_data_usage_snapshot_with_fallback(authoritative, source.is_authoritative(), observed);
    let info = normalize_loaded_data_usage(selected, selected_is_current_format).await.0;
    let observation_only_baseline = match observation_only_baseline_raw {
        Some(raw) => {
            let normalized = normalize_loaded_data_usage(raw, true).await.0;
            normalized.is_complete_bucket_usage_snapshot().then(|| Arc::new(normalized))
        }
        None => None,
    };
    Ok(AdminUsageCacheEntry {
        info,
        bootstrap_certified_identity: None,
        observation_only_baseline,
    })
}

fn merge_bootstrap_certified_into_admin_observation(
    mut normalized: DataUsageInfo,
    bootstrap_certified: DataUsageInfo,
    certified_identity: rustfs_data_usage::DataUsageSnapshotIdentity,
) -> (DataUsageInfo, Option<rustfs_data_usage::DataUsageSnapshotIdentity>) {
    let incomplete_sets = normalized.usage_snapshot_partial
        && (normalized.usage_snapshot_set_states.is_empty() || observed_has_incomplete_live_set_bucket_usage(&normalized));
    if incomplete_sets {
        normalized.buckets_usage.clear();
    }
    let effective_gen = std::cmp::max(
        normalized.scanner_epoch.zip(normalized.scanner_cycle),
        certified_identity.scanner_epoch.zip(certified_identity.scanner_cycle),
    );
    for (bucket, cert_row_ref) in &bootstrap_certified.buckets_usage {
        let cert_gen = cert_row_ref
            .usage_certification
            .map(|c| (c.epoch, c.cycle))
            .unwrap_or_default();
        if !incomplete_sets
            && normalized
                .scanner_epoch
                .zip(normalized.scanner_cycle)
                .is_some_and(|g| g > cert_gen)
            && normalized.buckets_usage.contains_key(bucket)
        {
            continue;
        }
        let mut cert_row = cert_row_ref.clone();
        if effective_gen.is_some_and(|g| g > cert_gen) {
            cert_row.mark_carried();
        }
        // Always insert the certified row; `project_bucket_observations_for_admin`
        // supersedes it only if a newer companion observation passes full
        // `matches_snapshot` and incarnation validation.
        normalized.buckets_usage.insert(bucket.clone(), cert_row);
    }
    normalized.bucket_sizes = normalized
        .buckets_usage
        .iter()
        .map(|(name, row)| (name.clone(), row.size))
        .collect();
    normalized.buckets_count = u64::try_from(normalized.buckets_usage.len()).unwrap_or(u64::MAX);
    if !normalized.checked_calculate_totals() {
        return (bootstrap_certified, None);
    }
    normalized.replication_info.clear();
    normalized.tier_stats = None;
    normalized.unknown_tier_stats = None;
    if normalized.usage_snapshot_bucket_observations.is_empty() {
        normalized.usage_snapshot_admin_projection = true;
    }
    (normalized, Some(certified_identity))
}

fn local_observation_walk_starts(
    snapshot: &DataUsageInfo,
    incarnations: &HashMap<String, String>,
    overlay_authoritative: bool,
) -> HashMap<String, SystemTime> {
    if !overlay_authoritative
        || (snapshot.usage_snapshot_authoritative_baseline.is_none() && !snapshot.is_completed_usage_baseline())
    {
        return HashMap::new();
    }
    snapshot
        .usage_snapshot_bucket_observations
        .iter()
        .filter_map(|(bucket, observation)| {
            let start = observation.local_walk_started_at?;
            let incarnation = incarnations.get(bucket)?;
            observation
                .matches_snapshot(snapshot, incarnation)
                .then(|| (bucket.clone(), start))
        })
        .collect()
}

async fn project_admin_data_usage_for_current_buckets(
    store: Arc<ECStore>,
    entry: AdminUsageCacheEntry,
    with_memory_overlay: bool,
) -> DataUsageInfo {
    let AdminUsageCacheEntry {
        info: mut response,
        bootstrap_certified_identity,
        observation_only_baseline,
    } = entry;
    if !(response.is_complete_bucket_usage_snapshot()
        || response.is_valid_partial_snapshot()
        || response.usage_snapshot_admin_projection)
    {
        return DataUsageInfo::default();
    }

    let single_process_overlay = with_memory_overlay && !runtime_sources::setup_is_dist_erasure().await;
    let mut overlay_authoritative =
        single_process_overlay && !response.usage_snapshot_admin_projection && bootstrap_certified_identity.is_none();
    let fallback_overlay = single_process_overlay
        && observation_only_baseline
            .as_ref()
            .is_some_and(|baseline| !baseline.usage_snapshot_admin_projection);
    let deadline = tokio::time::Instant::now() + ADMIN_USAGE_INCARNATION_TIMEOUT;
    let mut buckets = response
        .buckets_usage
        .keys()
        .chain(response.usage_snapshot_bucket_observations.keys())
        .chain(observation_only_baseline.iter().flat_map(|baseline| {
            baseline
                .buckets_usage
                .keys()
                .chain(baseline.usage_snapshot_bucket_observations.keys())
        }))
        .cloned()
        .collect::<HashSet<_>>();
    if overlay_authoritative || fallback_overlay {
        // Copy names under the memory lock, then release it before storage I/O.
        buckets.extend(memory_cache().read().await.keys().cloned());
    }
    let incarnations = current_admin_bucket_incarnations(store, buckets.into_iter().collect(), deadline).await;
    let mut walk_starts = local_observation_walk_starts(&response, &incarnations, overlay_authoritative);
    let projected_observations = response.project_bucket_observations_for_admin(&incarnations);
    if projected_observations == 0
        && let Some(baseline) = observation_only_baseline
    {
        // Zero companion observations survived full source-coverage and live
        // incarnation validation; restore the untouched canonical baseline and
        // project any valid embedded observations and walk starts it owns.
        response = Arc::unwrap_or_clone(baseline);
        overlay_authoritative = fallback_overlay;
        walk_starts = local_observation_walk_starts(&response, &incarnations, overlay_authoritative);
        response.project_bucket_observations_for_admin(&incarnations);
    }
    if let Some(cert_id) = bootstrap_certified_identity {
        let cert_marker = DataUsageInfo {
            last_update: cert_id.last_update,
            scanner_cycle: cert_id.scanner_cycle,
            scanner_epoch: cert_id.scanner_epoch,
            ..Default::default()
        };
        if rustfs_data_usage::data_usage_snapshot_is_newer(&cert_marker, &response) {
            response.last_update = cert_id.last_update;
            response.scanner_cycle = cert_id.scanner_cycle;
            response.scanner_epoch = cert_id.scanner_epoch;
            let final_gen = response.scanner_epoch.zip(response.scanner_cycle);
            for row in response.buckets_usage.values_mut() {
                if let Some(cert) = row.usage_certification
                    && final_gen.is_some_and(|g| g > (cert.epoch, cert.cycle))
                {
                    row.mark_carried();
                }
            }
        }
        response.usage_snapshot_complete = false;
        response.usage_snapshot_partial = true;
        response.usage_snapshot_converged = Some(false);
        response.usage_snapshot_admin_projection = true;
        response.replication_info.clear();
        response.tier_stats = None;
        response.unknown_tier_stats = None;
    }
    if apply_bucket_usage_memory_overlay_with_walks(&mut response, overlay_authoritative, &walk_starts).await {
        response.usage_snapshot_complete = false;
        response.usage_snapshot_partial = true;
        response.usage_snapshot_converged = Some(false);
        response.usage_snapshot_admin_projection = true;
        response.replication_info.clear();
        response.tier_stats = None;
        response.unknown_tier_stats = None;
    }
    response.retain_current_bucket_usage_for_admin(&incarnations);
    response
}

fn discard_incomplete_bucket_usage(data_usage_info: &mut DataUsageInfo) {
    if !data_usage_info.is_complete_bucket_usage_snapshot() && !data_usage_info.usage_snapshot_partial {
        data_usage_info.usage_snapshot_complete = false;
        data_usage_info.buckets_usage.clear();
        data_usage_info.bucket_sizes.clear();
        data_usage_info.buckets_count = 0;
        data_usage_info.calculate_totals();
    }
}

fn validate_complete_usage_snapshot(data_usage_info: &mut DataUsageInfo) -> bool {
    let invalid_complete_claim = data_usage_info.usage_snapshot_complete && !data_usage_info.is_complete_bucket_usage_snapshot();
    if invalid_complete_claim {
        data_usage_info.usage_snapshot_complete = false;
    }
    invalid_complete_claim
}

fn populate_backward_compatible_usage_maps(data_usage_info: &mut DataUsageInfo) {
    if data_usage_info.buckets_usage.is_empty() {
        data_usage_info.buckets_usage = data_usage_info
            .bucket_sizes
            .iter()
            .map(|(bucket, &size)| {
                (
                    bucket.clone(),
                    BucketUsageInfo {
                        size,
                        ..Default::default()
                    },
                )
            })
            .collect();
    }

    if data_usage_info.bucket_sizes.is_empty() {
        data_usage_info.bucket_sizes = data_usage_info
            .buckets_usage
            .iter()
            .map(|(bucket, bui)| (bucket.clone(), bui.size))
            .collect();
    }
}

/// Returns the normalized snapshot plus the pre-discard per-bucket sizes: the
/// degraded quota-admission baseline captured before an incomplete snapshot
/// drops its bucket data (issue #5716).
fn normalize_loaded_data_usage(
    data_usage_info: DataUsageInfo,
    authoritative_format: bool,
) -> BoxFuture<'static, (DataUsageInfo, HashMap<String, u64>, bool)> {
    Box::pin(async move {
        let mut data_usage_info = data_usage_info;

        info!("Loaded data usage info from backend with {} buckets", data_usage_info.buckets_count);

        if !authoritative_format {
            data_usage_info.usage_snapshot_complete = false;
        }
        populate_backward_compatible_usage_maps(&mut data_usage_info);
        let invalid_complete_claim = validate_complete_usage_snapshot(&mut data_usage_info);
        let invalid_certification_claim =
            invalid_complete_claim || (authoritative_format && data_usage_info.usage_snapshot_observational);
        let degraded_baseline = data_usage_info.bucket_sizes.clone();
        discard_incomplete_bucket_usage(&mut data_usage_info);

        // Handle replication info
        for (bucket, bui) in &data_usage_info.buckets_usage {
            if (bui.replicated_size_v1 > 0
                || bui.replication_failed_count_v1 > 0
                || bui.replication_failed_size_v1 > 0
                || bui.replication_pending_count_v1 > 0)
                && let Ok((cfg, _)) = get_replication_config(bucket).await
                && !cfg.role.is_empty()
            {
                data_usage_info.replication_info.insert(
                    cfg.role,
                    BucketTargetUsageInfo {
                        replication_failed_size: bui.replication_failed_size_v1,
                        replication_failed_count: bui.replication_failed_count_v1,
                        replicated_size: bui.replicated_size_v1,
                        replication_pending_count: bui.replication_pending_count_v1,
                        replication_pending_size: bui.replication_pending_size_v1,
                        ..Default::default()
                    },
                );
            }
        }

        (data_usage_info, degraded_baseline, invalid_certification_claim)
    })
}

/// Load the persisted data usage snapshot through a small in-process cache.
///
/// Admin read endpoints call this on every request; the cache bounds backend
/// reads (and the associated JSON parse and INFO log) to once per
/// `DATA_USAGE_CACHE_TTL_SECS` per process, apart from the spaced early
/// reloads of [`reload_unknown_bucket_usage`].
/// `save_data_usage_in_backend` invalidates the cache so a fresh scanner save
/// is visible immediately in the saving process.
pub fn load_data_usage_from_backend_cached(store: Arc<ECStore>) -> BoxFuture<'static, Result<DataUsageInfo, Error>> {
    Box::pin(async move { project_data_usage_from_backend_cached(store, UsageSnapshot::clone_info).await })
}

/// Read one bucket's persisted usage without cloning the complete snapshot.
pub fn load_bucket_usage_from_backend_cached(
    store: Arc<ECStore>,
    bucket: &str,
    incarnation: uuid::Uuid,
) -> BoxFuture<'_, Result<Option<u64>, Error>> {
    Box::pin(async move {
        Ok(load_bucket_usage_certification_from_backend_cached(store, bucket, incarnation)
            .await?
            .certified_bytes())
    })
}

/// Inspect the certification for one bucket in the cached authoritative usage snapshot.
///
/// # Errors
/// Returns an error when the snapshot cannot be read or decoded.
pub fn load_bucket_usage_certification_from_backend_cached(
    store: Arc<ECStore>,
    bucket: &str,
    incarnation: uuid::Uuid,
) -> BoxFuture<'_, Result<BucketUsageStatus, Error>> {
    Box::pin(async move {
        project_data_usage_from_backend_cached(store, |snapshot| snapshot.bucket_usage_certification(bucket, incarnation)).await
    })
}

// Project under the cache guard so scalar readers never copy the snapshot's
// bucket maps. The owned API shares the same TTL, refresh and invalidation path.
fn project_data_usage_from_backend_cached<'a, T: Send + 'a>(
    store: Arc<ECStore>,
    project: impl Fn(&UsageSnapshot) -> T + Send + 'a,
) -> BoxFuture<'a, Result<T, Error>> {
    Box::pin(async move {
        let ttl = Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);

        loop {
            {
                let cache = data_usage_snapshot_cache().read().await;
                if let Some(result) = fresh_cached_data_usage_snapshot(&cache, tokio::time::Instant::now(), ttl, &project) {
                    return result;
                }
            }

            // Serialize refreshes without holding the cache lock across backend I/O.
            let refresh_guard = DATA_USAGE_SNAPSHOT_REFRESH
                .get_or_init(|| Arc::new(TokioMutex::new(())))
                .lock()
                .await;
            {
                let cache = data_usage_snapshot_cache().read().await;
                if let Some(result) = fresh_cached_data_usage_snapshot(&cache, tokio::time::Instant::now(), ttl, &project) {
                    return result;
                }
            }

            let refresh_generation = data_usage_snapshot_generation();
            let result = load_data_usage_from_backend_with_baseline(store.clone()).await;
            let loaded_at = tokio::time::Instant::now();
            let mut cache = data_usage_snapshot_cache().write().await;
            if let Some(result) = cache_data_usage_snapshot_result(
                &mut cache,
                result,
                loaded_at,
                refresh_generation,
                data_usage_snapshot_generation(),
                &project,
            ) {
                return result;
            }
            drop(cache);
            drop(refresh_guard);
        }
    })
}

fn recent_admin_snapshot_entry(
    cache: &Option<CachedDataUsageSnapshot>,
    now: tokio::time::Instant,
) -> Option<AdminUsageCacheEntry> {
    cache
        .as_ref()
        .filter(|cached| {
            !cached.last_load_failed && now.duration_since(cached.loaded_at) < Duration::from_secs(2 * DATA_USAGE_CACHE_TTL_SECS)
        })?
        .snapshot
        .as_ref()
        .map(UsageSnapshot::clone_admin_entry)
}

#[cfg(test)]
fn recent_admin_snapshot(
    cache: &Option<CachedDataUsageSnapshot>,
    now: tokio::time::Instant,
) -> Option<(DataUsageInfo, Option<rustfs_data_usage::DataUsageSnapshotIdentity>)> {
    recent_admin_snapshot_entry(cache, now).map(|entry| (entry.info, entry.bootstrap_certified_identity))
}

#[cfg(test)]
async fn load_admin_data_usage_snapshot_cached(
    store: Arc<ECStore>,
) -> Result<(DataUsageInfo, Option<rustfs_data_usage::DataUsageSnapshotIdentity>), Error> {
    load_admin_data_usage_entry_cached(store)
        .await
        .map(|entry| (entry.info, entry.bootstrap_certified_identity))
}

async fn load_admin_data_usage_entry_cached(store: Arc<ECStore>) -> Result<AdminUsageCacheEntry, Error> {
    match tokio::time::timeout(ADMIN_USAGE_REFRESH_TIMEOUT, refresh_admin_data_usage_snapshot(store)).await {
        Ok(result) => result,
        Err(_) => admin_data_usage_snapshot_cache()
            .try_read()
            .ok()
            .and_then(|cache| recent_admin_snapshot_entry(&cache, tokio::time::Instant::now()))
            .ok_or_else(|| Error::Io(std::io::Error::new(std::io::ErrorKind::TimedOut, "admin data usage refresh timed out"))),
    }
}

async fn refresh_admin_data_usage_snapshot(store: Arc<ECStore>) -> Result<AdminUsageCacheEntry, Error> {
    loop {
        {
            let cache = admin_data_usage_snapshot_cache().read().await;
            if let Some(result) =
                fresh_cached_admin_data_usage_snapshot(&cache, tokio::time::Instant::now(), UsageSnapshot::clone_admin_entry)
            {
                return result;
            }
        }

        let mut refresh_guard = ADMIN_DATA_USAGE_SNAPSHOT_REFRESH.lock().await;
        {
            let cache = admin_data_usage_snapshot_cache().read().await;
            if let Some(result) =
                fresh_cached_admin_data_usage_snapshot(&cache, tokio::time::Instant::now(), UsageSnapshot::clone_admin_entry)
            {
                return result;
            }
        }

        let refresh_generation = admin_data_usage_snapshot_generation();
        if refresh_guard
            .is_some_and(|(generation, until)| generation == refresh_generation && tokio::time::Instant::now() < until)
        {
            let cache = admin_data_usage_snapshot_cache().read().await;
            if refresh_generation != admin_data_usage_snapshot_generation() {
                continue;
            }
            return recent_admin_snapshot_entry(&cache, tokio::time::Instant::now()).ok_or(Error::ErasureReadQuorum);
        }
        let loaded = load_admin_data_usage_from_backend(store.clone()).await;
        let bootstrap_certified_identity = loaded.as_ref().ok().and_then(|entry| entry.bootstrap_certified_identity);
        let observation_only_baseline = loaded.as_ref().ok().and_then(|entry| entry.observation_only_baseline.clone());
        let result = loaded.map(|entry| LoadedUsageBaseline {
            info: entry.info,
            degraded_baseline: HashMap::new(),
            invalid_certification_claim: false,
            observed_unavailable: false,
        });
        let loaded_at = tokio::time::Instant::now();
        let mut cache = admin_data_usage_snapshot_cache().write().await;
        if refresh_generation == admin_data_usage_snapshot_generation()
            && let Err(error) = &result
            && error.is_transient_read_failure()
        {
            // Coalesce retries without extending the age of the previous measurement.
            *refresh_guard = Some((refresh_generation, loaded_at + Duration::from_secs(1)));
            if let Some(previous) = recent_admin_snapshot_entry(&cache, loaded_at) {
                return Ok(previous);
            }
            return result.map(|loaded| AdminUsageCacheEntry {
                info: loaded.info,
                bootstrap_certified_identity: None,
                observation_only_baseline: None,
            });
        }
        if let Some(result) = cache_data_usage_snapshot_result_with_admin_metadata(
            &mut cache,
            result,
            loaded_at,
            refresh_generation,
            admin_data_usage_snapshot_generation(),
            bootstrap_certified_identity,
            observation_only_baseline,
            UsageSnapshot::clone_admin_entry,
        ) {
            return result;
        }
        drop(cache);
        drop(refresh_guard);
    }
}

/// Load cached scanner statistics for authenticated admin observability.
///
/// Each response verifies bucket identities against current storage metadata,
/// including cache hits. Missing, failed, or timed-out identity reads leave that
/// bucket's usage absent (unknown). Legacy values without an incarnation stay
/// unknown until a scanner snapshot certifies their identity. Per-bucket reads
/// linearize independently; this is not an atomic namespace snapshot.
/// Identity reads have a shared deadline and do not outlive cancellation. The
/// unchanged cached baseline remains independent of quota and persistence.
/// On a stalled refresh, the preceding successful load remains eligible for at most
/// two baseline cache intervals, with its original timestamp and the same live identity checks.
///
/// # Errors
/// Returns the cached snapshot loading error when no baseline can be loaded.
pub fn load_admin_data_usage_from_backend_cached(store: Arc<ECStore>) -> BoxFuture<'static, Result<DataUsageInfo, Error>> {
    Box::pin(async move {
        let entry = load_admin_data_usage_entry_cached(store.clone()).await?;
        Ok(project_admin_data_usage_for_current_buckets(store, entry, false).await)
    })
}

/// Load the admin view with the existing authoritative single-process overlay.
///
/// Only a complete or valid partial scanner snapshot can receive memory values.
/// The final identity check excludes statistics from retired or unverified buckets.
/// Distributed nodes continue to use scanner statistics without local totals.
/// Cancellation, unknown values, and per-bucket read semantics are the same as
/// [`load_admin_data_usage_from_backend_cached`]. No overlay is persisted.
///
/// # Errors
/// Returns the cached snapshot loading error when no baseline can be loaded.
pub fn load_admin_data_usage_with_memory_overlay(store: Arc<ECStore>) -> BoxFuture<'static, Result<DataUsageInfo, Error>> {
    Box::pin(async move {
        let entry = load_admin_data_usage_entry_cached(store.clone()).await?;
        Ok(project_admin_data_usage_for_current_buckets(store, entry, true).await)
    })
}

/// Invalidate the process-local persisted usage snapshot cache after a durable
/// scanner write.
pub fn invalidate_data_usage_snapshot_cache() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let mut cache = data_usage_snapshot_cache().write().await;
        clear_data_usage_snapshot_cache(&mut cache);

        let mut admin_cache = admin_data_usage_snapshot_cache().write().await;
        clear_admin_data_usage_snapshot_cache(&mut admin_cache);
    })
}

/// Invalidate only the admin/console view after an observational save. Quota
/// admission continues to use the independently cached converged snapshot.
pub fn invalidate_admin_data_usage_snapshot_cache() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let mut cache = admin_data_usage_snapshot_cache().write().await;
        clear_admin_data_usage_snapshot_cache(&mut cache);
    })
}

/// Aggregate usage information from local disk snapshots.
#[allow(
    dead_code,
    reason = "reached only through aggregate_local_snapshots, which has no caller (backlog#1823)"
)]
fn merge_snapshot(aggregated: &mut DataUsageInfo, mut snapshot: LocalUsageSnapshot, latest_update: &mut Option<SystemTime>) {
    if let Some(update) = snapshot.last_update
        && latest_update.is_none_or(|current| update > current)
    {
        *latest_update = Some(update);
    }

    snapshot.recompute_totals();

    aggregated.objects_total_count = aggregated.objects_total_count.saturating_add(snapshot.objects_total_count);
    aggregated.versions_total_count = aggregated.versions_total_count.saturating_add(snapshot.versions_total_count);
    aggregated.delete_markers_total_count = aggregated
        .delete_markers_total_count
        .saturating_add(snapshot.delete_markers_total_count);
    aggregated.objects_total_size = aggregated.objects_total_size.saturating_add(snapshot.objects_total_size);

    for (bucket, usage) in snapshot.buckets_usage.into_iter() {
        let bucket_size = usage.size;
        match aggregated.buckets_usage.entry(bucket.clone()) {
            Entry::Occupied(mut entry) => entry.get_mut().merge(&usage),
            Entry::Vacant(entry) => {
                entry.insert(usage);
            }
        }

        aggregated
            .bucket_sizes
            .entry(bucket)
            .and_modify(|size| *size = size.saturating_add(bucket_size))
            .or_insert(bucket_size);
    }
}

#[allow(
    dead_code,
    reason = "entry point of the local usage-snapshot feature, which has had no caller since it landed in #5307 (backlog#1823)"
)]
pub fn aggregate_local_snapshots(store: Arc<ECStore>) -> BoxFuture<'static, Result<LocalSnapshotsAggregate, Error>> {
    Box::pin(async move {
        let mut aggregated = DataUsageInfo::default();
        let mut latest_update: Option<SystemTime> = None;
        let mut statuses: Vec<DiskUsageStatus> = Vec::new();
        let mut processed_disks: HashSet<String> = HashSet::new();

        for (pool_idx, pool) in store.pools.iter().enumerate() {
            for set_disks in pool.disk_set.iter() {
                let disk_entries = {
                    let guard = set_disks.disks.read().await;
                    guard.clone()
                };

                for (disk_index, disk_opt) in disk_entries.into_iter().enumerate() {
                    let Some(disk) = disk_opt else {
                        continue;
                    };

                    if !disk.is_local() {
                        continue;
                    }

                    let disk_id = match disk.get_disk_id().await.map_err(Error::from)? {
                        Some(id) => id.to_string(),
                        None => continue,
                    };

                    let root = disk.path();
                    let disk_key = format!("{}|{}", disk.endpoint(), root.display());

                    // Skip if we've already processed this physical disk
                    if !processed_disks.insert(disk_key.clone()) {
                        continue;
                    }

                    let mut status = DiskUsageStatus {
                        disk_id: disk_id.clone(),
                        pool_index: Some(pool_idx),
                        set_index: Some(set_disks.set_index),
                        disk_index: Some(disk_index),
                        last_update: None,
                        snapshot_exists: false,
                    };

                    let snapshot_result = read_local_snapshot(root.as_path(), &disk_id).await;

                    // If a snapshot is corrupted or unreadable, skip it but keep processing others
                    if let Err(err) = &snapshot_result {
                        info!(
                            "Failed to read data usage snapshot for disk {} (pool {}, set {}, disk {}): {}",
                            disk_id, pool_idx, set_disks.set_index, disk_index, err
                        );
                        // Best-effort cleanup so next scan can rebuild a fresh snapshot instead of repeatedly failing
                        let snapshot_file = snapshot_path(root.as_path(), &disk_id);
                        if let Err(remove_err) = fs::remove_file(&snapshot_file).await
                            && remove_err.kind() != std::io::ErrorKind::NotFound
                        {
                            info!("Failed to remove corrupted snapshot {:?}: {}", snapshot_file, remove_err);
                        }
                    }

                    if let Ok(Some(mut snapshot)) = snapshot_result {
                        status.last_update = snapshot.last_update;
                        status.snapshot_exists = true;

                        if snapshot.meta.disk_id.is_empty() {
                            snapshot.meta.disk_id = disk_id.clone();
                        }
                        if snapshot.meta.pool_index.is_none() {
                            snapshot.meta.pool_index = Some(pool_idx);
                        }
                        if snapshot.meta.set_index.is_none() {
                            snapshot.meta.set_index = Some(set_disks.set_index);
                        }
                        if snapshot.meta.disk_index.is_none() {
                            snapshot.meta.disk_index = Some(disk_index);
                        }

                        merge_snapshot(&mut aggregated, snapshot, &mut latest_update);
                    }

                    statuses.push(status);
                }
            }
        }

        aggregated.buckets_count = aggregated.buckets_usage.len() as u64;
        aggregated.last_update = latest_update;
        aggregated.disk_usage_status = statuses.clone();

        Ok((statuses, aggregated))
    })
}

/// Calculate accurate bucket usage statistics by enumerating objects through the object layer.
#[derive(Default)]
struct BucketUsageAccumulator {
    current_object_name: Option<String>,
    // FileMeta caps versions per object, so replay detection remains bounded.
    current_object_versions: HashSet<Option<[u8; 16]>>,
    current_live_versions: u64,
    objects_count: u64,
    versions_count: u64,
    total_size: u64,
    delete_markers: u64,
    size_histogram: SizeHistogram,
    versions_histogram: VersionsHistogram,
}

impl BucketUsageAccumulator {
    fn record(&mut self, bucket: &str, object: &ObjectInfo) -> Result<(), Error> {
        if object.is_dir {
            return Ok(());
        }

        if self
            .current_object_name
            .as_deref()
            .is_some_and(|current_name| object.name.as_str() != current_name)
        {
            self.finish_current_object();
        }

        record_version_listing_entry(
            bucket,
            &mut self.current_object_name,
            &mut self.current_object_versions,
            &object.name,
            object.version_id.as_ref().map(|version_id| version_id.as_bytes()),
        )?;

        if object.delete_marker {
            self.delete_markers = self.delete_markers.saturating_add(1);
            return Ok(());
        }

        let object_size = quota_object_size(object)?;
        self.current_live_versions = self.current_live_versions.saturating_add(1);
        self.size_histogram.add(object_size);
        self.total_size = self.total_size.saturating_add(object_size);
        self.versions_count = self.versions_count.saturating_add(1);
        Ok(())
    }

    fn finish_current_object(&mut self) {
        if self.current_live_versions > 0 {
            self.objects_count = self.objects_count.saturating_add(1);
            self.versions_histogram.add(self.current_live_versions);
        }
        self.current_live_versions = 0;
    }

    fn finish(mut self) -> BucketUsageInfo {
        self.finish_current_object();
        BucketUsageInfo {
            size: self.total_size,
            objects_count: self.objects_count,
            versions_count: self.versions_count,
            delete_markers_count: self.delete_markers,
            object_size_histogram: self.size_histogram.to_map(),
            object_versions_histogram: self.versions_histogram.to_map(),
            ..Default::default()
        }
    }
}

pub fn quota_object_size(object: &ObjectInfo) -> Result<u64, Error> {
    if crate::bucket::metadata::is_vector_pagination_session(&object.bucket, &object.name) {
        return Ok(0);
    }
    // A compressed object may carry -1 while the transformed size is unknown
    // (legacy streaming sentinel). In that case the persisted physical size
    // is still a valid accounting floor; every other negative value is corrupt.
    // An explicit negative `actual-size` metadata value is corrupt, however:
    // the sentinel is only valid in the in-memory/object-part field written by
    // the legacy streaming path, not as a persisted declared size.
    let compressed = object.is_compressed();
    if object.actual_size < -1 || (object.actual_size == -1 && !compressed) {
        return Err(Error::PartMissingOrCorrupt);
    }
    if object
        .parts
        .iter()
        .any(|part| part.actual_size < -1 || (part.actual_size < 0 && !compressed))
    {
        return Err(Error::PartMissingOrCorrupt);
    }
    let declared_actual_size = rustfs_utils::http::get_str(&object.user_defined, rustfs_utils::http::SUFFIX_ACTUAL_SIZE)
        .filter(|value| !value.is_empty());
    if declared_actual_size
        .as_deref()
        .and_then(|value| value.parse::<i64>().ok())
        .is_some_and(|size| size < 0)
    {
        return Err(Error::PartMissingOrCorrupt);
    }
    let logical_size = match object.get_actual_size().map_err(Error::other)? {
        size if size == -1 && compressed && declared_actual_size.is_none() => None,
        size if size >= 0 => Some(u64::try_from(size).map_err(|_| Error::PartMissingOrCorrupt)?),
        _ => return Err(Error::PartMissingOrCorrupt),
    };
    let persisted_part_size = if object.parts.is_empty() {
        u64::try_from(object.size).map_err(|_| Error::PartMissingOrCorrupt)?
    } else {
        object.parts.iter().try_fold(0_u64, |total, part| {
            // Compressed streaming objects persist -1 when the transformed
            // part size is unknown. The physical part size remains a valid
            // quota floor; reject only non-negative values that overflow.
            let actual_size = if part.actual_size == -1 {
                0
            } else {
                u64::try_from(part.actual_size).map_err(|_| Error::PartMissingOrCorrupt)?
            };
            let part_size = actual_size.max(u64::try_from(part.size).map_err(|_| Error::PartMissingOrCorrupt)?);
            total.checked_add(part_size).ok_or(Error::PartMissingOrCorrupt)
        })?
    };
    Ok(logical_size.unwrap_or(0).max(persisted_part_size))
}

type UsageVersionPage = StorageListObjectVersionsInfo<ObjectInfo>;

pub fn compute_bucket_usage(store: Arc<ECStore>, bucket_name: &str) -> BoxFuture<'_, Result<BucketUsageInfo, Error>> {
    Box::pin(async move {
        LIVE_BUCKET_USAGE_COMPUTATIONS.fetch_add(1, Ordering::Relaxed);
        let bucket = bucket_name.to_string();
        compute_bucket_usage_with_pages(bucket_name, move |marker, version_marker| {
            let store = Arc::clone(&store);
            let bucket = bucket.clone();
            async move {
                store
                    .list_object_versions(&bucket, "", marker, version_marker, None, 1000)
                    .await
            }
        })
        .await
    })
}

fn compute_bucket_usage_with_pages<'a, F, Fut>(
    bucket_name: &'a str,
    fetch_page: F,
) -> BoxFuture<'a, Result<BucketUsageInfo, Error>>
where
    F: FnMut(Option<String>, Option<String>) -> Fut + Send + 'a,
    Fut: Future<Output = Result<UsageVersionPage, Error>> + Send + 'a,
{
    Box::pin(async move {
        let mut fetch_page = fetch_page;

        let mut marker: Option<String> = None;
        let mut version_marker: Option<String> = None;
        let mut usage = BucketUsageAccumulator::default();

        loop {
            let result = fetch_page(marker.clone(), version_marker.clone()).await?;

            let page_entries = result.objects.len();
            for object in result.objects.iter() {
                usage.record(bucket_name, object)?;
            }

            if !result.is_truncated {
                break;
            }
            ensure_truncated_version_page_has_entries(bucket_name, page_entries)?;

            advance_version_listing_cursor(
                bucket_name,
                &mut marker,
                &mut version_marker,
                result.next_marker,
                result.next_version_idmarker,
            )?;
        }

        Ok(usage.finish())
    })
}

fn ensure_truncated_version_page_has_entries(bucket: &str, page_entries: usize) -> Result<(), Error> {
    if page_entries == 0 {
        return Err(Error::other(format!("bucket {bucket} version listing returned an empty truncated page")));
    }
    Ok(())
}

fn record_version_listing_entry(
    bucket: &str,
    current_object_name: &mut Option<String>,
    current_object_versions: &mut HashSet<Option<[u8; 16]>>,
    object_name: &str,
    version_id: Option<&[u8; 16]>,
) -> Result<(), Error> {
    match current_object_name.as_deref() {
        Some(current_name) if object_name < current_name => {
            return Err(Error::other(format!("bucket {bucket} version listing returned an out-of-order object")));
        }
        Some(current_name) if object_name > current_name => {
            current_object_versions.clear();
            *current_object_name = Some(object_name.to_string());
        }
        None => *current_object_name = Some(object_name.to_string()),
        Some(_) => {}
    }

    if !current_object_versions.insert(version_id.copied()) {
        return Err(Error::other(format!(
            "bucket {bucket} version listing returned a repeated object version"
        )));
    }
    Ok(())
}

fn advance_version_listing_cursor(
    bucket: &str,
    marker: &mut Option<String>,
    version_marker: &mut Option<String>,
    next_marker: Option<String>,
    next_version_marker: Option<String>,
) -> Result<(), Error> {
    let next_marker = next_marker
        .filter(|next_marker| !next_marker.is_empty())
        .ok_or_else(|| Error::other(format!("bucket {bucket} version listing was truncated without a key marker")))?;
    let next_version_marker = next_version_marker
        .filter(|next_version_marker| !next_version_marker.is_empty())
        .ok_or_else(|| Error::other(format!("bucket {bucket} version listing was truncated without a version marker")))?;
    let current_key_marker = marker.as_deref();
    let next_key_marker = next_marker.as_str();
    if current_key_marker == Some(next_key_marker) && version_marker.as_deref() == Some(next_version_marker.as_str()) {
        return Err(Error::other(format!(
            "bucket {bucket} version listing returned a repeated continuation marker"
        )));
    }
    if current_key_marker.is_some_and(|marker| next_key_marker < marker) {
        return Err(Error::other(format!("bucket {bucket} version listing returned a regressing key marker")));
    }
    *marker = Some(next_marker);
    *version_marker = Some(next_version_marker);
    Ok(())
}

fn coalesce_live_bucket_usage<F>(bucket: String, init: F) -> BoxFuture<'static, Result<BucketUsageInfo, Error>>
where
    F: Future<Output = Result<BucketUsageInfo, Error>> + Send + 'static,
{
    Box::pin(async move {
        let result = live_bucket_usage_cache().try_get_with(bucket.clone(), init).await;
        live_bucket_usage_cache().invalidate(&bucket).await;
        result.map_err(|err| Error::other(err.to_string()))
    })
}

fn apply_live_bucket_usage_to_response(data_usage_info: &mut DataUsageInfo, bucket: &str, usage: &BucketUsageInfo) {
    let inserted_bucket = !data_usage_info.buckets_usage.contains_key(bucket);
    data_usage_info.bucket_sizes.insert(bucket.to_string(), usage.size);
    let mut observed = usage.clone();
    observed.mark_observed();
    data_usage_info.buckets_usage.insert(bucket.to_string(), observed);
    if inserted_bucket {
        data_usage_info.usage_snapshot_complete = false;
    }
    set_buckets_count_from_usage(data_usage_info);
    data_usage_info.calculate_totals();
}

pub fn refresh_bucket_usage_from_object_layer<'a>(
    store: Arc<ECStore>,
    data_usage_info: &'a mut DataUsageInfo,
    bucket: &'a str,
) -> BoxFuture<'a, Result<BucketUsageInfo, Error>> {
    Box::pin(async move {
        let bucket_name = bucket.to_string();
        let usage =
            coalesce_live_bucket_usage(bucket_name.clone(), async move { compute_bucket_usage(store, &bucket_name).await })
                .await?;
        // Request-time listings are not linearizable with writes on other nodes.
        // Keep the live result response-local instead of promoting it into the quota cache.
        apply_live_bucket_usage_to_response(data_usage_info, bucket, &usage);
        Ok(usage)
    })
}

pub fn refresh_versioned_bucket_usage_from_object_layer(
    store: Arc<ECStore>,
    data_usage_info: &mut DataUsageInfo,
) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        let listed_bucket_names = match store
            .list_bucket(&BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
        {
            Ok(buckets) => buckets.into_iter().map(|bucket| bucket.name).collect::<Vec<_>>(),
            Err(err) => {
                debug!(error = %err, "failed to list buckets while refreshing versioned bucket usage");
                Vec::new()
            }
        };
        let mut buckets = data_usage_info.buckets_usage.keys().cloned().collect::<HashSet<String>>();
        buckets.extend(listed_bucket_names.into_iter().filter(|bucket| !bucket.is_empty()));
        let mut buckets = buckets.into_iter().collect::<Vec<_>>();
        buckets.sort();

        for bucket in buckets {
            let Ok(versioning) = BucketVersioningSys::get(&bucket).await else {
                continue;
            };
            if !versioning.enabled() && !versioning.suspended() {
                continue;
            }
            if let Err(err) = refresh_bucket_usage_from_object_layer(store.clone(), data_usage_info, &bucket).await {
                debug!(
                    bucket = %bucket,
                    error = %err,
                    "failed to refresh versioned bucket usage from object layer"
                );
            }
        }
    })
}

fn ensure_bucket_usage_cached(bucket: &str) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        let cache = memory_cache().read().await;
        if cache.contains_key(bucket) {
            return;
        }
        drop(cache);

        update_usage_cache_if_needed().await;
    })
}

fn cached_bucket_usage_from_backend(usage: BucketUsageInfo, updated_at: SystemTime, authoritative: bool) -> CachedBucketUsage {
    CachedBucketUsage {
        usage,
        authoritative,
        refreshed_at: SystemTime::now(),
        usage_updated_at: updated_at,
        dirty: false,
        stale_snapshot_pending: false,
        pending_scanner_position: None,
        scanner_position: None,
        pending_negative_delta: 0,
        pending_negative_updated_at: None,
        pending_negative_reconciliation: None,
        in_flight_expirations: Arc::new(AtomicUsize::new(0)),
    }
}

fn cached_bucket_usage_now(usage: BucketUsageInfo) -> CachedBucketUsage {
    let now = SystemTime::now();
    CachedBucketUsage {
        usage,
        authoritative: false,
        refreshed_at: now,
        usage_updated_at: now,
        dirty: false,
        stale_snapshot_pending: false,
        pending_scanner_position: None,
        scanner_position: None,
        pending_negative_delta: 0,
        pending_negative_updated_at: None,
        pending_negative_reconciliation: None,
        in_flight_expirations: Arc::new(AtomicUsize::new(0)),
    }
}

fn data_usage_info_updated_at(data_usage_info: &DataUsageInfo) -> SystemTime {
    data_usage_info.last_update.unwrap_or(SystemTime::UNIX_EPOCH)
}

fn bucket_usage_counts_match(left: &BucketUsageInfo, right: &BucketUsageInfo) -> bool {
    left.size == right.size
        && left.objects_count == right.objects_count
        && left.versions_count == right.versions_count
        && left.delete_markers_count == right.delete_markers_count
}

fn preserve_unknown_dirty_usage(
    existing: &mut CachedBucketUsage,
    snapshot_position: Option<(u64, u64)>,
    snapshot_update: SystemTime,
) -> bool {
    if existing.authoritative || !existing.dirty {
        return false;
    }
    if existing
        .pending_scanner_position
        .zip(snapshot_position)
        .is_some_and(|(previous, current)| current.0 > previous.0 || (current.0 == previous.0 && current.1 > previous.1))
    {
        return false;
    }

    existing.stale_snapshot_pending = true;
    if existing.pending_scanner_position.is_none() && snapshot_update >= existing.usage_updated_at {
        existing.pending_scanner_position = snapshot_position;
    }
    true
}

#[cfg(any(test, feature = "test-util"))]
fn replace_bucket_usage_memory_from_authoritative(
    bucket: &str,
    usage: BucketUsageInfo,
    refresh_started_at: SystemTime,
) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        let mut cache = memory_cache().write().await;
        if let Some(existing) = cache.get(bucket)
            && existing.usage_updated_at > refresh_started_at
        {
            return;
        }

        cache.insert(bucket.to_string(), cached_bucket_usage_from_backend(usage, refresh_started_at, true));
    })
}

#[cfg(feature = "test-util")]
pub fn seed_bucket_usage_memory_for_test(bucket: &str, size: u64) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        replace_bucket_usage_memory_from_authoritative(
            bucket,
            BucketUsageInfo {
                size,
                ..Default::default()
            },
            SystemTime::now(),
        )
        .await;
    })
}

/// A successful PUT's change to logical bucket usage.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PutUsageReceipt {
    had_live_version: bool,
    replaced: ReplacedVersion,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplacedVersion {
    Absent,
    DeleteMarker,
    Data(u64),
}

impl PutUsageReceipt {
    pub(crate) fn from_predecessors(had_live_version: bool, replaced: Option<&ObjectInfo>) -> Result<Self, Error> {
        let replaced = match replaced {
            None => ReplacedVersion::Absent,
            Some(info) if info.delete_marker => ReplacedVersion::DeleteMarker,
            Some(info) => ReplacedVersion::Data(quota_object_size(info)?),
        };
        Ok(Self {
            had_live_version,
            replaced,
        })
    }

    pub(crate) fn replaced_size(&self) -> u64 {
        match self.replaced {
            ReplacedVersion::Data(size) => size,
            ReplacedVersion::Absent | ReplacedVersion::DeleteMarker => 0,
        }
    }

    /// Apply this committed version change to the bucket's immediate usage counters.
    pub fn record(self, bucket: &str, new_size: u64) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            ensure_bucket_usage_cached(bucket).await;
            let mut cache = memory_cache().write().await;
            let entry = cache
                .entry(bucket.to_owned())
                .or_insert_with(|| cached_bucket_usage_now(BucketUsageInfo::default()));
            entry.usage.size = entry.usage.size.saturating_sub(self.replaced_size()).saturating_add(new_size);
            if !self.had_live_version {
                entry.usage.objects_count = entry.usage.objects_count.saturating_add(1);
            }
            if !matches!(self.replaced, ReplacedVersion::Data(_)) {
                entry.usage.versions_count = entry.usage.versions_count.saturating_add(1);
            }
            if self.replaced == ReplacedVersion::DeleteMarker {
                entry.usage.delete_markers_count = entry.usage.delete_markers_count.saturating_sub(1);
            }
            let now = SystemTime::now();
            entry.refreshed_at = now;
            entry.usage_updated_at = now;
            entry.dirty = true;
            entry.stale_snapshot_pending = false;
            entry.pending_scanner_position = None;
        })
    }
}

/// Fast in-memory update for immediate quota and admin usage consistency.
pub fn record_bucket_object_write_memory(bucket: &str, previous_current_size: Option<u64>, new_size: u64) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        PutUsageReceipt {
            had_live_version: previous_current_size.is_some(),
            replaced: previous_current_size.map_or(ReplacedVersion::Absent, ReplacedVersion::Data),
        }
        .record(bucket, new_size)
        .await;
    })
}

/// Fast in-memory update for versioned object writes.
pub fn record_bucket_object_version_write_memory(
    bucket: &str,
    previous_current_size: Option<u64>,
    new_size: u64,
) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        PutUsageReceipt {
            had_live_version: previous_current_size.is_some(),
            replaced: ReplacedVersion::Absent,
        }
        .record(bucket, new_size)
        .await;
    })
}

/// Degraded in-memory update for an object write whose previous current size
/// could not be determined (rustfs/backlog#1009: the pre-PUT lookup was
/// skipped and the rename_data backfill came back unknown — mixed-version
/// peers or sub-quorum metadata divergence). Applies only the components that
/// are correct regardless of the previous state: the new bytes always count,
/// and a versioned write always adds a version. objects_count (and the
/// non-versioned overwrite's old-size subtraction) are left to the next
/// scanner refresh, which replaces this cache with authoritative numbers.
pub fn record_bucket_object_write_unknown_previous_memory(
    bucket: &str,
    new_size: u64,
    creates_new_version: bool,
) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        ensure_bucket_usage_cached(bucket).await;

        let mut cache = memory_cache().write().await;
        let entry = cache
            .entry(bucket.to_string())
            .or_insert_with(|| cached_bucket_usage_now(BucketUsageInfo::default()));

        entry.usage.size = entry.usage.size.saturating_add(new_size);
        if creates_new_version {
            entry.usage.versions_count = entry.usage.versions_count.saturating_add(1);
        }

        let now = SystemTime::now();
        entry.refreshed_at = now;
        entry.usage_updated_at = now;
        entry.dirty = true;
        entry.stale_snapshot_pending = false;
        entry.pending_scanner_position = None;
    })
}

/// Fast in-memory update for successful object deletes.
pub fn record_bucket_object_delete_memory(bucket: &str, deleted_size: u64, removed_current_object: bool) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        ensure_bucket_usage_cached(bucket).await;

        let mut cache = memory_cache().write().await;
        let entry = cache
            .entry(bucket.to_string())
            .or_insert_with(|| cached_bucket_usage_now(BucketUsageInfo::default()));

        apply_bucket_object_delete_memory(entry, deleted_size, removed_current_object);
    })
}

fn apply_bucket_object_delete_memory(entry: &mut CachedBucketUsage, deleted_size: u64, removed_current_object: bool) {
    entry.usage.size = entry.usage.size.saturating_sub(deleted_size);
    entry.pending_negative_delta = entry.pending_negative_delta.saturating_add(deleted_size);
    if removed_current_object {
        entry.usage.objects_count = entry.usage.objects_count.saturating_sub(1);
        entry.usage.versions_count = entry.usage.versions_count.saturating_sub(1);
    }

    let now = SystemTime::now();
    entry.pending_negative_updated_at = Some(now);
    // Freeze this tranche even before its first observation. Later deletes
    // must not keep moving the timestamp that the scanner needs to catch up to.
    if entry.pending_negative_reconciliation.is_none() && entry.pending_negative_delta > 0 {
        entry.pending_negative_reconciliation = Some(PendingDeleteReconciliation {
            bytes: entry.pending_negative_delta,
            deleted_at: now,
            observed: None,
        });
    }
    entry.refreshed_at = now;
    entry.usage_updated_at = now;
    entry.dirty = true;
    entry.stale_snapshot_pending = false;
    entry.pending_scanner_position = None;
}

/// Fast in-memory update for successful delete marker creation.
pub fn record_bucket_delete_marker_memory(bucket: &str) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        ensure_bucket_usage_cached(bucket).await;

        let mut cache = memory_cache().write().await;
        let entry = cache
            .entry(bucket.to_string())
            .or_insert_with(|| cached_bucket_usage_now(BucketUsageInfo::default()));

        entry.usage.delete_markers_count = entry.usage.delete_markers_count.saturating_add(1);

        let now = SystemTime::now();
        entry.refreshed_at = now;
        entry.usage_updated_at = now;
        entry.dirty = true;
        entry.stale_snapshot_pending = false;
        entry.pending_scanner_position = None;
    })
}

/// Get bucket usage from the authoritative cache for this topology.
fn get_persisted_bucket_usage(bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        let store = runtime_sources::object_store_handle()?;
        persisted_bucket_usage(store, bucket).await
    })
}

fn persisted_bucket_usage(store: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        let (size, recorded_incarnation) = project_data_usage_from_backend_cached(Arc::clone(&store), |snapshot| {
            snapshot
                .info
                .buckets_usage
                .get(bucket)
                .map(|usage| (usage.size, usage.bucket_incarnation.clone()))
        })
        .await
        .ok()
        .flatten()?;

        // Legacy snapshots have no stamp. A stamped row requires a matching
        // sidecar even if the peer still caches a previous bucket generation.
        if let Some(recorded) = recorded_incarnation {
            let recorded = uuid::Uuid::parse_str(&recorded).ok()?;
            if recorded.is_nil() || store.bucket_incarnation_id_from_disk(bucket).await.ok()? != recorded {
                return None;
            }
        }

        Some(size)
    })
}

fn reload_persisted_bucket_usage(store: Arc<ECStore>, bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        let loader_store = Arc::clone(&store);
        if !reload_snapshot_for_unknown_bucket(bucket, move || load_data_usage_from_backend_with_baseline(loader_store)).await {
            return None;
        }
        persisted_bucket_usage(store, bucket).await
    })
}

/// Last early snapshot reload attempted for a bucket the cached snapshot did
/// not cover. Attempts are spaced whatever their outcome, so a failing backend
/// or a bucket the scanner never reaches costs at most one load per interval.
static UNKNOWN_BUCKET_RELOAD_ATTEMPTED_AT: std::sync::Mutex<Option<tokio::time::Instant>> = std::sync::Mutex::new(None);

fn unknown_bucket_reload_due(cache: &Option<CachedDataUsageSnapshot>, bucket: &str, now: tokio::time::Instant) -> bool {
    let refresh_age = Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS);
    // A cached failure keeps its TTL backoff. A bucket the degraded baseline
    // covers is served from it; reloading would only re-read a snapshot whose
    // bucket data is still incomplete.
    let Some(cached) = cache.as_ref() else {
        return false;
    };
    if cached.last_load_failed {
        return false;
    }
    let Some(snapshot) = cached.snapshot.as_ref() else {
        return false;
    };
    let info = &snapshot.info;
    if info.buckets_usage.contains_key(bucket)
        || cached.degraded_baseline.contains_key(bucket)
        || now.duration_since(cached.loaded_at) < refresh_age
    {
        return false;
    }
    UNKNOWN_BUCKET_RELOAD_ATTEMPTED_AT
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .is_none_or(|attempted_at| now.duration_since(attempted_at) >= refresh_age)
}

/// Compare authoritative lineage by the writer's epoch, cycle, then timestamp
/// order. Within one lineage, compare the observation's coordinated position
/// before its timestamp; a later observation cannot revive an older lineage.
fn snapshot_predates(loaded: &DataUsageInfo, cached: &DataUsageInfo) -> bool {
    let loaded_baseline = loaded
        .usage_snapshot_authoritative_baseline
        .unwrap_or_else(|| loaded.snapshot_identity());
    let cached_baseline = cached
        .usage_snapshot_authoritative_baseline
        .unwrap_or_else(|| cached.snapshot_identity());
    let loaded_position = (loaded_baseline.scanner_epoch, loaded_baseline.scanner_cycle);
    let cached_position = (cached_baseline.scanner_epoch, cached_baseline.scanner_cycle);
    if loaded_position != cached_position {
        return loaded_position < cached_position;
    }
    let (loaded, cached) = if loaded_baseline == cached_baseline {
        let loaded_observation_position = loaded.scanner_epoch.zip(loaded.scanner_cycle);
        let cached_observation_position = cached.scanner_epoch.zip(cached.scanner_cycle);
        if loaded_observation_position != cached_observation_position {
            return loaded_observation_position < cached_observation_position;
        }
        (loaded.last_update, cached.last_update)
    } else {
        (loaded_baseline.last_update, cached_baseline.last_update)
    };
    match (loaded, cached) {
        (Some(loaded), Some(cached)) => {
            loaded < cached && !rustfs_data_usage::usage_last_update_is_untrusted_future(cached, SystemTime::now())
        }
        (None, Some(_)) => true,
        _ => false,
    }
}

/// Reload the cached persisted snapshot ahead of its TTL when it does not
/// cover `bucket` at all. Only the scanner leader's own save invalidates its
/// cache, so on every other node a bucket created after the last load would
/// otherwise stay unknown for the rest of the TTL. A failed load, or one older
/// than the cached snapshot, never replaces it. Returns whether the cache may
/// now cover `bucket`.
///
/// Lock order: `DATA_USAGE_SNAPSHOT_REFRESH`, then the snapshot cache, then the
/// attempt stamp, which is never held across an await.
fn reload_snapshot_for_unknown_bucket<'a, F, Fut>(bucket: &'a str, load: F) -> BoxFuture<'a, bool>
where
    F: FnOnce() -> Fut + Send + 'a,
    Fut: Future<Output = Result<LoadedUsageBaseline, Error>> + Send + 'a,
{
    Box::pin(async move {
        if !unknown_bucket_reload_due(&*data_usage_snapshot_cache().read().await, bucket, tokio::time::Instant::now()) {
            return false;
        }
        let _refresh_guard = DATA_USAGE_SNAPSHOT_REFRESH
            .get_or_init(|| Arc::new(TokioMutex::new(())))
            .lock()
            .await;
        let now = tokio::time::Instant::now();
        if !unknown_bucket_reload_due(&*data_usage_snapshot_cache().read().await, bucket, now) {
            // Another caller reloaded, or attempted to, while this one waited.
            return true;
        }
        *UNKNOWN_BUCKET_RELOAD_ATTEMPTED_AT
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(now);

        let refresh_generation = data_usage_snapshot_generation();
        let Ok(loaded) = load().await else {
            return false;
        };
        let mut cache = data_usage_snapshot_cache().write().await;
        cache_data_usage_snapshot_result(
            &mut cache,
            Ok(loaded),
            tokio::time::Instant::now(),
            refresh_generation,
            data_usage_snapshot_generation(),
            |snapshot| snapshot.info.buckets_usage.contains_key(bucket),
        )
        .is_some_and(|result| matches!(result, Ok(true)))
    })
}

// Calls of `reload_unknown_bucket_usage` per bucket. Unit tests do not run in
// a distributed deployment, where the reload itself happens, so this is how
// they tell which lookup a quota caller took.
#[cfg(test)]
static RELOAD_UNKNOWN_BUCKET_USAGE_CALLS: LazyLock<std::sync::Mutex<HashMap<String, usize>>> = LazyLock::new(Default::default);

#[cfg(test)]
pub(crate) fn reload_unknown_bucket_usage_calls_for_test(bucket: &str) -> usize {
    RELOAD_UNKNOWN_BUCKET_USAGE_CALLS
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(bucket)
        .copied()
        .unwrap_or(0)
}

/// Second lookup for a caller that fails closed after [`get_bucket_usage_memory`]
/// found no usage: in a distributed deployment, reload the cached persisted
/// snapshot early when it does not cover `bucket` at all, then look the bucket
/// up again. The reload is awaited and is a full snapshot load, so reporting
/// paths do not use this.
pub fn reload_unknown_bucket_usage(bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        #[cfg(test)]
        {
            *RELOAD_UNKNOWN_BUCKET_USAGE_CALLS
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .entry(bucket.to_string())
                .or_default() += 1;
        }
        if !runtime_sources::setup_is_dist_erasure().await {
            return None;
        }
        let store = runtime_sources::object_store_handle()?;
        reload_persisted_bucket_usage(store, bucket).await
    })
}

pub fn get_bucket_usage_memory(bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move {
        cached_bucket_usage_size(bucket, |cached| cached.usage.size.saturating_add(cached.pending_negative_delta)).await
    })
}

/// A single-node PUT can commit after the last certified scanner sample. Only
/// the published store owns the process-local usage caches, and a name alone
/// cannot bind a mutation to the requested bucket generation.
pub(crate) async fn quota_usage_sample(
    store: &Arc<ECStore>,
    bucket: &str,
    incarnation: uuid::Uuid,
) -> Option<(u64, Option<SystemTime>)> {
    if incarnation.is_nil() {
        return None;
    }
    let topology = store.ctx.bucket_topology_gate().read_owned().await;
    if runtime_sources::object_store_handle().is_none_or(|active| !Arc::ptr_eq(&active, store)) {
        // Embedded stores must neither consume nor populate the shared scanner cache.
        drop(topology);
        let loaded = load_data_usage_from_backend_with_baseline(Arc::clone(store)).await.ok()?;
        return UsageSnapshot::new(loaded.info, loaded.invalid_certification_claim).quota_sample(bucket, incarnation);
    }

    let single_node = store.ctx.is_erasure_sd().await || (store.ctx.is_erasure().await && !store.ctx.is_dist_erasure().await);
    if single_node
        && let Some(cached) = memory_cache().read().await.get(bucket)
        && cached.authoritative
        && cached.dirty
        && cached
            .usage
            .bucket_incarnation
            .as_deref()
            .and_then(|id| uuid::Uuid::parse_str(id).ok())
            == Some(incarnation)
    {
        // Pending deletes remain charged for admission, not for usage reporting.
        return Some((cached.usage.size, Some(cached.usage_updated_at)));
    }
    drop(topology);
    project_data_usage_from_backend_cached(Arc::clone(store), |snapshot| snapshot.quota_sample(bucket, incarnation))
        .await
        .ok()
        .flatten()
}

/// Read-only statistics show the post-delete value. The local hold on deleted
/// bytes is an admission precaution, not part of the bucket's measured size.
pub(crate) fn get_bucket_usage_for_statistics(bucket: &str) -> BoxFuture<'_, Option<u64>> {
    Box::pin(async move { cached_bucket_usage_size(bucket, |cached| cached.usage.size).await })
}

fn cached_bucket_usage_size<'a>(
    bucket: &'a str,
    local_size: impl FnOnce(&CachedBucketUsage) -> u64 + Send + 'a,
) -> BoxFuture<'a, Option<u64>> {
    Box::pin(async move {
        // A process-local mutation cache is authoritative only when every request
        // is handled by this process. In a distributed deployment it contains an
        // absolute count derived from one node's requests, so applying it as the
        // cluster total can replace a complete snapshot with roughly one node's
        // share of the bucket.
        if runtime_sources::setup_is_dist_erasure().await {
            return get_persisted_bucket_usage(bucket).await;
        }

        update_usage_cache_if_needed().await;

        let cache = memory_cache().read().await;
        cache.get(bucket).filter(|cached| cached.authoritative).map(local_size)
    })
}

fn update_usage_cache_if_needed() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let ttl = Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
        let double_ttl = ttl * 2;
        let now = SystemTime::now();

        let cache = memory_cache().read().await;
        let earliest_timestamp = cache.values().map(|cached| cached.refreshed_at).min();
        drop(cache);

        let age = match earliest_timestamp {
            Some(ts) => now.duration_since(ts).unwrap_or_default(),
            None => double_ttl,
        };

        if age < ttl {
            return;
        }

        refresh_usage_cache(age < double_ttl, || async {
            let store = runtime_sources::object_store_handle()?;
            load_data_usage_from_backend(store).await.ok()
        })
        .await;
    })
}

async fn refresh_usage_cache<F>(background: bool, mut load: impl FnMut() -> F + Send + 'static)
where
    F: Future<Output = Option<DataUsageInfo>> + Send,
{
    // Never hold the refresh slot while waiting, doing I/O or locking the usage map.
    // Only cancellation drops the sole sender without publishing a generation.
    let wait_deadline = tokio::time::Instant::now() + USAGE_CACHE_REFRESH_WAIT;
    let completion = loop {
        let mut slot = USAGE_CACHE_REFRESH.lock().await;
        if let Some(current) = slot.as_ref().filter(|active| !active.rx.is_closed()) {
            if background {
                return;
            }
            let mut pending = current.rx.clone();
            drop(slot);
            match tokio::time::timeout_at(wait_deadline, pending.changed()).await {
                Ok(Ok(())) if *pending.borrow() == usage_memory_generation() => return,
                Ok(_) => continue,
                Err(_) => {
                    // Take over a stalled refresh without displacing a newer or younger loader.
                    slot = USAGE_CACHE_REFRESH.lock().await;
                    if slot.as_ref().filter(|active| !active.rx.is_closed()).is_some_and(|active| {
                        !active.rx.same_channel(&pending) || active.started_at.elapsed() < USAGE_CACHE_REFRESH_WAIT
                    }) {
                        break None;
                    }
                }
            }
        }
        let (tx, rx) = watch::channel(0);
        *slot = Some(ActiveUsageRefresh {
            rx,
            started_at: tokio::time::Instant::now(),
        });
        break Some(tx);
    };

    let load_deadline = tokio::time::Instant::now() + USAGE_CACHE_REFRESH_WAIT;
    let refresh = async move {
        let mut retried_failure = false;
        loop {
            let generation = usage_memory_generation();
            if let Some(info) = load().await {
                replace_bucket_usage_memory_from_info_if_generation(&info, Some(generation)).await;
                // A discarded snapshot must not let the first writer record a receipt
                // against an unknown baseline while its peers reload the same bucket.
                if !background && generation != usage_memory_generation() && tokio::time::Instant::now() < load_deadline {
                    continue;
                }
            } else if !retried_failure
                && completion.as_ref().is_some_and(|tx| tx.receiver_count() > 1)
                && tokio::time::Instant::now() < load_deadline
            {
                // One receiver belongs to the slot. Share one retry with actual
                // waiters instead of making each of them retry a persistent error.
                retried_failure = true;
                continue;
            }
            // Completion covers this batch only, including a failed read.
            if let Some(tx) = completion {
                let _ = tx.send(generation);
            }
            break;
        }
    };
    if background {
        tokio::spawn(refresh);
    } else {
        refresh.await;
    }
}

pub fn replace_bucket_usage_memory_from_info(data_usage_info: &DataUsageInfo) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        replace_bucket_usage_memory_from_info_if_generation(data_usage_info, None).await;
    })
}

fn replace_bucket_usage_memory_from_info_if_generation(
    data_usage_info: &DataUsageInfo,
    expected_generation: Option<u64>,
) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        if !data_usage_info.is_complete_bucket_usage_snapshot() {
            return;
        }

        let usage_updated_at = data_usage_info_updated_at(data_usage_info);
        let snapshot_position = data_usage_info.scanner_epoch.zip(data_usage_info.scanner_cycle);
        let snapshot_converged =
            data_usage_info.usage_snapshot_converged == Some(true) && !data_usage_info.usage_snapshot_partial;
        let mut next_cache = HashMap::with_capacity(data_usage_info.buckets_usage.len());
        for (bucket, bucket_usage) in data_usage_info.buckets_usage.iter() {
            let mut entry = cached_bucket_usage_from_backend(bucket_usage.clone(), usage_updated_at, true);
            entry.scanner_position = snapshot_position;
            next_cache.insert(bucket.clone(), entry);
        }

        let mut cache = memory_cache().write().await;
        if expected_generation.is_some_and(|expected| usage_memory_generation() != expected) {
            return;
        }
        // Move preserved entries instead of cloning their histograms under the lock.
        for (bucket, mut existing) in std::mem::take(&mut *cache) {
            let advances_baseline = match (existing.scanner_position, snapshot_position) {
                (Some(previous), Some(current)) if current.0 >= previous.0 && current.1 >= previous.1 => current.1 > previous.1,
                (None, _) => true,
                _ => {
                    existing.stale_snapshot_pending = true;
                    next_cache.insert(bucket, existing);
                    continue;
                }
            };
            existing.reconcile_pending_deletes(snapshot_position, usage_updated_at);
            if existing.in_flight_expirations.load(Ordering::Acquire) > 0 {
                next_cache.insert(bucket, existing);
                continue;
            }
            // Both convergence and the two-observation fallback must advance the
            // baseline's cycle. Epoch-only changes cannot prove a new scan, and
            // the timestamp check below still protects post-scan mutations.
            let reconciled_dirty_usage = advances_baseline
                && snapshot_position.is_some_and(|current| {
                    snapshot_converged
                        || existing
                            .pending_scanner_position
                            .is_some_and(|previous| current.0 >= previous.0 && current.1 > previous.1)
                });
            match next_cache.entry(bucket) {
                Entry::Occupied(mut candidate) => {
                    if preserve_unknown_dirty_usage(&mut existing, snapshot_position, usage_updated_at) {
                        candidate.insert(existing);
                        continue;
                    }
                    if existing.authoritative
                        && existing.dirty
                        && bucket_usage_counts_match(&existing.usage, &candidate.get().usage)
                    {
                        // Matching core counts make the complete scanner snapshot
                        // equivalent for every field tracked by process-local
                        // mutations, even when its timestamp predates the request.
                        continue;
                    }
                    if existing.authoritative && existing.usage_updated_at > usage_updated_at {
                        candidate.insert(existing);
                        continue;
                    }
                    if existing.authoritative
                        && existing.dirty
                        && !reconciled_dirty_usage
                        && !bucket_usage_counts_match(&existing.usage, &candidate.get().usage)
                    {
                        // A scanner snapshot can be saved after newer writes but still miss them if it listed the bucket earlier.
                        let mut preserved = existing;
                        if preserved.pending_negative_delta > 0 && preserved.usage.size == candidate.get().usage.size {
                            // The complete scanner snapshot has reconciled the
                            // post-delete byte total. Keep the request-path object
                            // counts until they also converge, but release the
                            // conservative quota hold.
                            preserved.pending_negative_delta = 0;
                            preserved.pending_negative_reconciliation = None;
                        }
                        preserved.stale_snapshot_pending = true;
                        preserved.pending_scanner_position = preserved.pending_scanner_position.or(snapshot_position);
                        candidate.insert(preserved);
                    }
                }
                Entry::Vacant(candidate) => {
                    if preserve_unknown_dirty_usage(&mut existing, snapshot_position, usage_updated_at)
                        || (existing.authoritative && existing.usage_updated_at > usage_updated_at)
                    {
                        candidate.insert(existing);
                    } else if existing.authoritative && existing.dirty && !reconciled_dirty_usage {
                        let mut preserved = existing;
                        if preserved.pending_negative_delta > 0 && preserved.usage.size == 0 {
                            // Omitting the bucket from a complete snapshot confirms
                            // that its post-delete byte total is zero.
                            preserved.pending_negative_delta = 0;
                            preserved.pending_negative_reconciliation = None;
                        }
                        preserved.stale_snapshot_pending = true;
                        preserved.pending_scanner_position = preserved.pending_scanner_position.or(snapshot_position);
                        candidate.insert(preserved);
                    }
                }
            }
        }

        *cache = next_cache;
    })
}

async fn apply_bucket_usage_memory_overlay_if_authoritative(data_usage_info: &mut DataUsageInfo, authoritative: bool) -> bool {
    apply_bucket_usage_memory_overlay_with_walks(data_usage_info, authoritative, &HashMap::new()).await
}

async fn apply_bucket_usage_memory_overlay_with_walks(
    data_usage_info: &mut DataUsageInfo,
    authoritative: bool,
    walk_starts: &HashMap<String, SystemTime>,
) -> bool {
    if !authoritative {
        return false;
    }

    let cache = memory_cache().read().await;
    if cache.is_empty() {
        return false;
    }

    let was_complete = data_usage_info.usage_snapshot_complete;
    let persisted_update = data_usage_info.last_update;
    let mut changed = false;
    let mut added_bucket = false;

    for (bucket, cached) in cache.iter() {
        if !cached.authoritative {
            if cached.dirty {
                data_usage_info.usage_snapshot_complete = false;
            }
            continue;
        }
        if walk_starts.get(bucket).is_some_and(|start| cached.usage_updated_at < *start)
            && cached.in_flight_expirations.load(Ordering::Acquire) == 0
            && data_usage_info
                .usage_snapshot_bucket_observations
                .get(bucket)
                .is_some_and(|observation| data_usage_info.buckets_usage.get(bucket) == Some(&observation.usage))
        {
            continue;
        }
        // An observed scan can finish after mutations it never enumerated. Its
        // completion time cannot supersede unreconciled single-process counts.
        let observed_dirty_usage = data_usage_info.usage_snapshot_converged == Some(false) && cached.dirty;
        if !cached.stale_snapshot_pending
            && !observed_dirty_usage
            && persisted_update.is_some_and(|persisted| cached.usage_updated_at <= persisted)
        {
            continue;
        }

        added_bucket |= !data_usage_info.buckets_usage.contains_key(bucket);
        let mut observed = cached.usage.clone();
        observed.mark_observed();
        data_usage_info.buckets_usage.insert(bucket.clone(), observed);
        data_usage_info.bucket_sizes.insert(bucket.clone(), cached.usage.size);
        changed = true;
    }

    if changed {
        if added_bucket {
            data_usage_info.usage_snapshot_complete = false;
        }
        data_usage_info.buckets_count = data_usage_info.buckets_usage.len() as u64;
        data_usage_info.calculate_totals();
    }
    changed || was_complete != data_usage_info.usage_snapshot_complete
}

pub fn apply_bucket_usage_memory_overlay(data_usage_info: &mut DataUsageInfo) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        let authoritative = !runtime_sources::setup_is_dist_erasure().await;
        apply_bucket_usage_memory_overlay_if_authoritative(data_usage_info, authoritative).await;
    })
}

// Helper functions for DataUsageCache operations

/// How many times `load_data_usage_cache` tries a read that failed for a
/// transient reason before giving up.
const DATA_USAGE_CACHE_LOAD_ATTEMPTS: usize = 5;
const DATA_USAGE_CACHE_LOAD_BASE_DELAY: std::time::Duration = std::time::Duration::from_millis(100);
const DATA_USAGE_CACHE_LOAD_MAX_DELAY: std::time::Duration = std::time::Duration::from_millis(1_000);

/// Result of one attempt at reading a data-usage cache object.
enum DataUsageCacheRead {
    Loaded(DataUsageCache),
    /// The object is definitively not there, so retrying cannot turn the read
    /// into a hit.
    Absent,
}

/// True when the error means the cache object does not exist, as opposed to a
/// transient failure that is worth another attempt.
///
/// `SetDisks::get_object_reader` runs its failures through `to_object_err`,
/// which rewrites `FileNotFound` to `ObjectNotFound` and `VolumeNotFound` to
/// `BucketNotFound`, so those are the variants that actually arrive here. The
/// raw pair is matched too because callers reading through a different layer
/// can still surface it.
fn is_data_usage_cache_absent(err: &Error) -> bool {
    matches!(
        err,
        Error::FileNotFound | Error::VolumeNotFound | Error::ObjectNotFound(..) | Error::BucketNotFound(..)
    )
}

fn read_data_usage_cache_object<'a, S>(store: &'a S, key: &'a str) -> BoxFuture<'a, crate::error::Result<DataUsageCacheRead>>
where
    S: EcstoreObjectIO,
{
    Box::pin(async move {
        use crate::disk::RUSTFS_META_BUCKET;
        use crate::object_api::ObjectOptions;
        use http::HeaderMap;

        let opts = ObjectOptions {
            no_lock: true,
            ..Default::default()
        };
        let read = store.get_object_reader(RUSTFS_META_BUCKET, key, None, HeaderMap::new(), &opts);
        #[cfg(feature = "diagnostic-read-version-caller")]
        let read = crate::cluster::rpc::runtime_sources::with_read_version_entry(
            rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::DataUsageCacheRead,
            read,
        );
        match read.await {
            // A cache object that fails to decode is treated as absent rather than
            // as an error: a corrupt cache should not stall the caller, and the
            // next scanner pass rewrites it.
            Ok(mut reader) => Ok(DataUsageCache::unmarshal(&reader.read_all().await?)
                .map(DataUsageCacheRead::Loaded)
                .unwrap_or(DataUsageCacheRead::Absent)),
            Err(err) if is_data_usage_cache_absent(&err) => Ok(DataUsageCacheRead::Absent),
            Err(err) => Err(err),
        }
    })
}

/// Load a data-usage cache, preferring the prefixed key and falling back to the
/// legacy unprefixed one.
///
/// A cache that is absent under both keys yields an empty cache; a transient
/// read failure is retried with capped, jittered backoff and surfaces as an
/// error once the attempts are exhausted.
pub(crate) fn load_data_usage_cache<'a, S>(store: &'a S, name: &'a str) -> BoxFuture<'a, crate::error::Result<DataUsageCache>>
where
    S: EcstoreObjectIO,
{
    Box::pin(async move {
        use crate::disk::BUCKET_META_PREFIX;
        use std::path::Path;

        let prefixed = Path::new(BUCKET_META_PREFIX).join(name);
        let prefixed = prefixed
            .to_str()
            .ok_or_else(|| Error::other("data usage cache path is not valid UTF-8"))?
            .to_owned();

        rustfs_utils::retry::retry_with_backoff(
            || async {
                match read_data_usage_cache_object(store, &prefixed).await? {
                    DataUsageCacheRead::Loaded(cache) => Ok(cache),
                    DataUsageCacheRead::Absent => match read_data_usage_cache_object(store, name).await? {
                        DataUsageCacheRead::Loaded(cache) => Ok(cache),
                        DataUsageCacheRead::Absent => Ok(DataUsageCache::default()),
                    },
                }
            },
            DATA_USAGE_CACHE_LOAD_ATTEMPTS,
            DATA_USAGE_CACHE_LOAD_BASE_DELAY,
            DATA_USAGE_CACHE_LOAD_MAX_DELAY,
        )
        .await
    })
}

/// Persist any dirty in-memory compression delta to the backend.
///
/// Awaits and serializes with any in-flight background flush first so graceful
/// shutdown neither races a background write nor drops its restored delta.
/// Nodes that recorded zero compression operations since initialization or
/// their last flush exit immediately with zero distributed lock or storage I/O,
/// avoiding multi-node shutdown stampedes on `.rustfs.sys/buckets/.compression.json`.
pub fn store_compression_total_in_backend() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let _persist_guard = COMPRESSION_PERSIST_SERIALIZER.lock().await;
        let Some(delta) = take_pending_compression_delta_for_flush(true).await else {
            return;
        };
        flush_compression_delta(&delta, true).await;
    })
}

async fn take_pending_compression_delta_for_flush(force: bool) -> Option<CompressionTotalInfo> {
    let mut guard = COMPRESSION_TOTAL_MEMORY_CACHE.write().await;
    let state = guard.as_mut()?;
    if !state.inited || !state.dirty || compression_info_is_zero(&state.pending_delta) {
        state.dirty = false;
        return None;
    }
    if !force {
        let elapsed = state.last_persist.elapsed();
        let first_full_batch = !state.has_persisted_once && state.ops_since_persist >= COMPRESSION_PERSIST_BATCH_SIZE;
        let interval_ready = elapsed >= COMPRESSION_PERSIST_MIN_INTERVAL;
        if !(first_full_batch || interval_ready) {
            return None;
        }
    }
    let delta = std::mem::take(&mut state.pending_delta);
    state.dirty = false;
    state.has_persisted_once = true;
    state.ops_since_persist = 0;
    state.last_persist = tokio::time::Instant::now();
    Some(delta)
}

async fn restore_unflushed_compression_delta(delta: &CompressionTotalInfo) {
    if compression_info_is_zero(delta) {
        return;
    }
    let mut guard = COMPRESSION_TOTAL_MEMORY_CACHE.write().await;
    if let Some(state) = guard.as_mut()
        && state.inited
    {
        state.pending_delta = merge_compression_info(&state.pending_delta, delta);
        state.dirty = true;
    }
}

/// Atomically read-modify-write `delta` into `.rustfs.sys/buckets/.compression.json`
/// under a single held distributed exclusive write lock so concurrent writers
/// across a multi-node cluster accumulate rather than clobbering one another's totals.
pub fn flush_compression_delta_to_store(
    store: Arc<ECStore>,
    delta: &CompressionTotalInfo,
) -> BoxFuture<'_, Result<CompressionTotalInfo, Error>> {
    Box::pin(async move {
        let delta_copy = delta.clone();
        let store_for_lock = store.clone();
        let merged = crate::config::com::with_config_object_write_lock(
            store,
            DATA_COMPRESSION_TOTAL_NAME_PATH.to_string(),
            move |write_guard| async move {
                let existing = match crate::config::com::read_config_no_lock(
                    store_for_lock.clone(),
                    &DATA_COMPRESSION_TOTAL_NAME_PATH,
                )
                .await
                {
                    Ok(data) => serde_json::from_slice::<CompressionTotalInfo>(&data)
                        .map_err(|e| Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?,
                    Err(Error::ConfigNotFound) => CompressionTotalInfo::default(),
                    Err(e) => return Err(e),
                };
                let merged = merge_compression_info(&existing, &delta_copy);
                let data = serde_json::to_vec(&merged)
                    .map_err(|e| Error::Io(std::io::Error::new(std::io::ErrorKind::InvalidData, e)))?;
                let mut opts = ObjectOptions {
                    max_parity: true,
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                };
                opts.add_write_commit_guard(&write_guard);
                crate::config::com::save_config_with_opts_quiet(store_for_lock, &DATA_COMPRESSION_TOTAL_NAME_PATH, data, &opts)
                    .await?;
                Ok::<CompressionTotalInfo, Error>(merged)
            },
        )
        .await??;

        let mut guard = COMPRESSION_TOTAL_MEMORY_CACHE.write().await;
        if let Some(state) = guard.as_mut()
            && state.inited
        {
            // Bring our local view up to at least the durable backend total plus any newer in-memory delta.
            let with_pending = merge_compression_info(&merged, &state.pending_delta);
            state.info.original_bytes_total = state.info.original_bytes_total.max(with_pending.original_bytes_total);
            state.info.compressed_bytes_total = state.info.compressed_bytes_total.max(with_pending.compressed_bytes_total);
            state.info.compression_operations_total = state
                .info
                .compression_operations_total
                .max(with_pending.compression_operations_total);
        }
        Ok(merged)
    })
}

/// Load compression total info from backend storage
pub fn load_compression_total_from_backend(store: Arc<ECStore>) -> BoxFuture<'static, Result<CompressionTotalInfo, Error>> {
    let span = tracing::info_span!("load_compression_total_from_backend");
    Box::pin(
        async move {
            let buf: Vec<u8> = match read_config(store.clone(), &DATA_COMPRESSION_TOTAL_NAME_PATH).await {
                Ok(data) => data,
                Err(e) => {
                    if e == Error::ConfigNotFound {
                        return Ok(CompressionTotalInfo::default());
                    }
                    let reason = classify_system_path_failure_reason(&e);
                    record_system_path_failure("compression_total", "read_primary", reason);
                    error!(
                        path_kind = "compression_total",
                        operation = "read_primary",
                        reason,
                        object = %DATA_COMPRESSION_TOTAL_NAME_PATH.as_str(),
                        error = %e,
                        "system path read failed"
                    );
                    return Err(Error::other(e));
                }
            };
            let compression_total: CompressionTotalInfo = serde_json::from_slice(&buf)
                .map_err(|e| Error::other(format!("Failed to deserialize compression total info: {e}")))?;

            info!(
                "Loaded compression total info: original={}, compressed={}, operations={}",
                compression_total.original_bytes_total,
                compression_total.compressed_bytes_total,
                compression_total.compression_operations_total
            );

            Ok(compression_total)
        }
        .instrument(span),
    )
}

pub fn load_compression_total_from_memory() -> BoxFuture<'static, Option<CompressionTotalInfo>> {
    Box::pin(async move { COMPRESSION_TOTAL_MEMORY_CACHE.read().await.as_ref().map(|s| s.info.clone()) })
}

/// Record a compression operation. Accumulates totals in memory and triggers a
/// single-flight background delta persist to backend after `COMPRESSION_PERSIST_BATCH_SIZE`
/// operations, gated by `COMPRESSION_PERSIST_MIN_INTERVAL` after the initial flush
/// to avoid excessive distributed lock IO under high throughput.
pub fn record_compression_total_memory(original_size: u64, compressed_size: u64) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let flush_work = {
            let mut guard = COMPRESSION_TOTAL_MEMORY_CACHE.write().await;
            let Some(state) = guard.as_mut() else {
                error!("compression total memory cache not initialized, discarding record");
                return;
            };
            // Compression totals are only recorded while this cache is initialized.
            if !state.inited {
                return;
            }
            state.info.original_bytes_total = state.info.original_bytes_total.saturating_add(original_size);
            state.info.compressed_bytes_total = state.info.compressed_bytes_total.saturating_add(compressed_size);
            state.info.compression_operations_total = state.info.compression_operations_total.saturating_add(1);
            state.pending_delta.original_bytes_total = state.pending_delta.original_bytes_total.saturating_add(original_size);
            state.pending_delta.compressed_bytes_total =
                state.pending_delta.compressed_bytes_total.saturating_add(compressed_size);
            state.pending_delta.compression_operations_total = state.pending_delta.compression_operations_total.saturating_add(1);
            state.dirty = true;
            state.ops_since_persist = state.ops_since_persist.saturating_add(1);

            let first_full_batch = !state.has_persisted_once && state.ops_since_persist >= COMPRESSION_PERSIST_BATCH_SIZE;
            let interval_ready = state.last_persist.elapsed() >= COMPRESSION_PERSIST_MIN_INTERVAL;
            if first_full_batch || interval_ready {
                if let Ok(persist_guard) = Arc::clone(&COMPRESSION_PERSIST_SERIALIZER).try_lock_owned() {
                    let delta = std::mem::take(&mut state.pending_delta);
                    state.dirty = false;
                    state.has_persisted_once = true;
                    state.ops_since_persist = 0;
                    state.last_persist = tokio::time::Instant::now();
                    Some((delta, persist_guard))
                } else {
                    None
                }
            } else {
                None
            }
        };

        if let Some((delta, persist_guard)) = flush_work {
            tokio::spawn(async move {
                let _persist_guard = persist_guard;
                flush_compression_delta(&delta, false).await;
            });
        }
    })
}

fn is_retryable_shutdown_lock_error(err: &Error) -> bool {
    matches!(err, Error::Lock(_))
}

/// Persist `delta` into backend storage, folding `delta` back into memory on transient errors.
///
/// During graceful shutdown, transient lock-contention errors are retried with bounded
/// backoff so concurrent shutdowns converge instead of dropping dirty deltas.
fn flush_compression_delta(delta: &CompressionTotalInfo, is_shutdown: bool) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        if compression_info_is_zero(delta) {
            return;
        }
        let Some(store) = runtime_sources::object_store_handle() else {
            restore_unflushed_compression_delta(delta).await;
            debug!("object store not initialized, deferring compression total persist");
            return;
        };
        let max_attempts: usize = if is_shutdown { 3 } else { 1 };
        let mut last_err: Option<Error> = None;
        for attempt in 0..max_attempts {
            match flush_compression_delta_to_store(store.clone(), delta).await {
                Ok(_) => return,
                Err(e) => {
                    let retryable = is_shutdown && attempt + 1 < max_attempts && is_retryable_shutdown_lock_error(&e);
                    last_err = Some(e);
                    if retryable {
                        tokio::time::sleep(Duration::from_millis(50 * (attempt as u64 + 1))).await;
                        continue;
                    }
                    break;
                }
            }
        }
        if let Some(e) = last_err {
            restore_unflushed_compression_delta(delta).await;
            if is_shutdown {
                tracing::warn!("Skipping compression total persist during cluster shutdown contention: {}", e);
            } else {
                error!("Failed to persist compression total to backend: {}", e);
            }
        }
    })
}

/// Initialize the compression total memory cache from backend storage.
/// Should be called at startup after the store is available if compression is enabled.
/// Compression totals are only recorded while this cache is initialized, so this must
/// be called before any compression operations are recorded.
pub fn init_compression_total_memory_from_backend(store: Arc<ECStore>) -> BoxFuture<'static, ()> {
    let span = tracing::info_span!("init_compression_total_memory_from_backend");
    Box::pin(
        async move {
            let info = match load_compression_total_from_backend(store).await {
                Ok(info) => info,
                Err(e) => {
                    // If load fails (e.g. ConfigNotFound or corrupt backup), start from zero.
                    info!("Failed to init compression total from backend, starting from zero: {}", e);
                    CompressionTotalInfo::default()
                }
            };
            *COMPRESSION_TOTAL_MEMORY_CACHE.write().await = Some(CompressionTotalState {
                info,
                pending_delta: CompressionTotalInfo::default(),
                dirty: false,
                has_persisted_once: false,
                ops_since_persist: 0,
                last_persist: tokio::time::Instant::now(),
                inited: true,
            });
        }
        .instrument(span),
    )
}

#[cfg(test)]
mod tests {
    mod companion_projection;
    mod snapshot_projection;

    use super::*;
    use crate::layout::endpoints::EndpointServerPools;
    use crate::runtime::instance::InstanceContext;
    use crate::storage_api_contracts::object::ObjectIO as _;
    use rustfs_data_usage::BucketUsageInfo;
    use rustfs_lock::{LocalClient, LockRequest, LockType, NamespaceLock, ObjectKey};
    use serial_test::serial;
    use std::io::Cursor;
    use std::sync::Arc;
    use tokio::{io::AsyncReadExt, sync::Mutex};

    #[test]
    fn observed_snapshot_only_backfills_baseline_gaps() {
        let mut baseline = HashMap::from([("covered".to_string(), 111_u64)]);
        let observed = DataUsageInfo {
            buckets_usage: HashMap::from([
                (
                    "covered".to_string(),
                    BucketUsageInfo {
                        size: 999,
                        ..Default::default()
                    },
                ),
                (
                    "replica-only".to_string(),
                    BucketUsageInfo {
                        size: 42,
                        ..Default::default()
                    },
                ),
            ]),
            ..Default::default()
        };

        backfill_degraded_baseline_from_observed(&mut baseline, &observed);

        // The authoritative value must win; only the uncovered bucket (#6852:
        // a replica that never landed a converged cycle) is filled in.
        assert_eq!(baseline.get("covered"), Some(&111));
        assert_eq!(baseline.get("replica-only"), Some(&42));
    }

    #[test]
    fn partial_observed_snapshot_without_full_live_set_coverage_does_not_seed_degraded_quota_baseline() {
        let mut baseline = HashMap::new();
        let incomplete_sets = DataUsageInfo {
            usage_snapshot_partial: true,
            usage_snapshot_set_states: vec![
                rustfs_data_usage::DataUsageSnapshotSetState {
                    pool_index: 0,
                    set_index: 0,
                    scanner_cycle: Some(3),
                    ..Default::default()
                },
                rustfs_data_usage::DataUsageSnapshotSetState {
                    pool_index: 0,
                    set_index: 1,
                    scanner_cycle: None,
                    ..Default::default()
                },
            ],
            buckets_usage: HashMap::from([(
                "quota-bucket".to_string(),
                BucketUsageInfo {
                    size: 0,
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        backfill_degraded_baseline_from_observed(&mut baseline, &incomplete_sets);
        assert!(
            !baseline.contains_key("quota-bucket"),
            "partial set coverage must never seed a 0-byte quota baseline"
        );

        let observation_only_set = DataUsageInfo {
            usage_snapshot_partial: true,
            usage_snapshot_set_states: vec![rustfs_data_usage::DataUsageSnapshotSetState {
                pool_index: 0,
                set_index: 0,
                scanner_cycle: Some(3),
                observation_only: true,
                ..Default::default()
            }],
            buckets_usage: HashMap::from([(
                "quota-bucket".to_string(),
                BucketUsageInfo {
                    size: 128,
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        backfill_degraded_baseline_from_observed(&mut baseline, &observation_only_set);
        assert!(!baseline.contains_key("quota-bucket"));

        let complete_live_sets = DataUsageInfo {
            usage_snapshot_partial: true,
            usage_snapshot_set_states: vec![
                rustfs_data_usage::DataUsageSnapshotSetState {
                    pool_index: 0,
                    set_index: 0,
                    scanner_cycle: Some(3),
                    ..Default::default()
                },
                rustfs_data_usage::DataUsageSnapshotSetState {
                    pool_index: 1,
                    set_index: 0,
                    tombstone: true,
                    scanner_cycle: None,
                    ..Default::default()
                },
            ],
            buckets_usage: HashMap::from([(
                "quota-bucket".to_string(),
                BucketUsageInfo {
                    size: 512,
                    ..Default::default()
                },
            )]),
            ..Default::default()
        };
        backfill_degraded_baseline_from_observed(&mut baseline, &complete_live_sets);
        assert_eq!(baseline.get("quota-bucket"), Some(&512));
    }

    #[derive(Debug, Default)]
    struct UsageCasState {
        object: Option<(Vec<u8>, u64)>,
        backup_object: Option<(Vec<u8>, u64)>,
        observed_object: Option<(Vec<u8>, u64)>,
        legacy_object: Option<(Vec<u8>, u64)>,
        legacy_backup_object: Option<(Vec<u8>, u64)>,
        interleaving_snapshot: Option<Vec<u8>>,
        interleaving_backup_snapshot: Option<Vec<u8>>,
        interleaving_legacy_snapshot: Option<Vec<u8>>,
        interleaving_legacy_backup_snapshot: Option<Vec<u8>>,
        error_after_commit_put: Option<usize>,
        advance_time_on_put: Option<Duration>,
        advance_time_after_get: Option<(UsageObjectSlot, Duration)>,
        advance_publication_epoch_after_get: Option<(UsageObjectSlot, Arc<InstanceContext>)>,
        advance_time_before_put: Option<(usize, Duration)>,
        advance_time_after_put: Option<(usize, Duration)>,
        put_count: usize,
    }

    #[derive(Debug, Default)]
    struct UsageCasStore {
        state: Mutex<UsageCasState>,
    }

    #[async_trait::async_trait]
    impl ObservedDataUsageSnapshotCleanup for UsageCasStore {
        async fn delete_observed_data_usage_snapshot(&self, revision: &str) -> Result<(), Error> {
            let mut state = self.state.lock().await;
            let current = state.observed_object.as_ref().ok_or(Error::FileNotFound)?.1;
            if revision != format!("usage-{current}") {
                return Err(Error::PreconditionFailed);
            }
            state.observed_object = None;
            Ok(())
        }
    }

    #[derive(Clone, Copy, Debug, PartialEq, Eq)]
    enum UsageObjectSlot {
        Primary,
        Backup,
        Observed,
        LegacyPrimary,
        LegacyBackup,
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::object::ObjectIO for UsageCasStore {
        type Error = Error;
        type RangeSpec = crate::storage_api_contracts::range::HTTPRangeSpec;
        type HeaderMap = http::HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = crate::object_api::GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            bucket: &str,
            object: &str,
            _range: Option<Self::RangeSpec>,
            _h: Self::HeaderMap,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::GetObjectReader, Self::Error> {
            if bucket != RUSTFS_META_BUCKET {
                return Err(Error::FileNotFound);
            }
            let slot = match object {
                object if object == DATA_USAGE_OBJ_NAME_PATH.as_str() => UsageObjectSlot::Primary,
                object if object == DATA_USAGE_OBJ_BACKUP_PATH.as_str() => UsageObjectSlot::Backup,
                object if object == DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str() => UsageObjectSlot::Observed,
                object if object == LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str() => UsageObjectSlot::LegacyPrimary,
                object if object == LEGACY_DATA_USAGE_OBJ_BACKUP_PATH.as_str() => UsageObjectSlot::LegacyBackup,
                _ => return Err(Error::FileNotFound),
            };
            let mut state = self.state.lock().await;
            let stored = match slot {
                UsageObjectSlot::Primary => &state.object,
                UsageObjectSlot::Backup => &state.backup_object,
                UsageObjectSlot::Observed => &state.observed_object,
                UsageObjectSlot::LegacyPrimary => &state.legacy_object,
                UsageObjectSlot::LegacyBackup => &state.legacy_backup_object,
            };
            let (data, revision) = stored.clone().ok_or(Error::FileNotFound)?;
            let advance = match state.advance_time_after_get {
                Some((expected_slot, duration)) if expected_slot == slot => {
                    state.advance_time_after_get = None;
                    Some(duration)
                }
                _ => None,
            };
            let advance_publication_epoch = match state.advance_publication_epoch_after_get {
                Some((expected_slot, ref ctx)) if expected_slot == slot => {
                    let ctx = Arc::clone(ctx);
                    state.advance_publication_epoch_after_get = None;
                    Some(ctx)
                }
                _ => None,
            };
            drop(state);
            if let Some(duration) = advance {
                tokio::time::advance(duration).await;
            }
            if let Some(ctx) = advance_publication_epoch {
                ctx.advance_data_movement_operation_epoch();
            }
            Ok(crate::object_api::GetObjectReader {
                stream: Box::new(Cursor::new(data)),
                object_info: ObjectInfo {
                    etag: Some(format!("usage-{revision}")),
                    ..Default::default()
                },
                buffered_body: None,
                body_source: Default::default(),
            })
        }

        async fn put_object(
            &self,
            bucket: &str,
            object: &str,
            data: &mut Self::PutObjectReader,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            if bucket != RUSTFS_META_BUCKET {
                return Err(Error::FileNotFound);
            }
            let slot = match object {
                object if object == DATA_USAGE_OBJ_NAME_PATH.as_str() => UsageObjectSlot::Primary,
                object if object == DATA_USAGE_OBJ_BACKUP_PATH.as_str() => UsageObjectSlot::Backup,
                object if object == DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str() => UsageObjectSlot::Observed,
                object if object == LEGACY_DATA_USAGE_OBJ_NAME_PATH.as_str() => UsageObjectSlot::LegacyPrimary,
                object if object == LEGACY_DATA_USAGE_OBJ_BACKUP_PATH.as_str() => UsageObjectSlot::LegacyBackup,
                _ => return Err(Error::FileNotFound),
            };
            let mut buf = Vec::new();
            data.stream.read_to_end(&mut buf).await?;

            let mut state = self.state.lock().await;
            state.put_count += 1;
            let put_count = state.put_count;
            if let Some(duration) = state.advance_time_on_put.take() {
                drop(state);
                tokio::time::advance(duration).await;
                state = self.state.lock().await;
            }
            if let Some((expected_put, duration)) = state.advance_time_before_put
                && expected_put == put_count
            {
                state.advance_time_before_put = None;
                drop(state);
                tokio::time::advance(duration).await;
                state = self.state.lock().await;
            }
            if slot == UsageObjectSlot::Primary
                && let Some(interleaving) = state.interleaving_snapshot.take()
            {
                let revision = state.object.as_ref().map_or(1, |(_, revision)| revision + 1);
                state.object = Some((interleaving, revision));
            }
            if slot == UsageObjectSlot::Backup
                && let Some(interleaving) = state.interleaving_backup_snapshot.take()
            {
                let revision = state.backup_object.as_ref().map_or(1, |(_, revision)| revision + 1);
                state.backup_object = Some((interleaving, revision));
            }
            if slot == UsageObjectSlot::LegacyPrimary
                && let Some(interleaving) = state.interleaving_legacy_snapshot.take()
            {
                let revision = state.legacy_object.as_ref().map_or(1, |(_, revision)| revision + 1);
                state.legacy_object = Some((interleaving, revision));
            }
            if slot == UsageObjectSlot::LegacyBackup
                && let Some(interleaving) = state.interleaving_legacy_backup_snapshot.take()
            {
                let revision = state.legacy_backup_object.as_ref().map_or(1, |(_, revision)| revision + 1);
                state.legacy_backup_object = Some((interleaving, revision));
            }
            let current_revision = match slot {
                UsageObjectSlot::Primary => state.object.as_ref(),
                UsageObjectSlot::Backup => state.backup_object.as_ref(),
                UsageObjectSlot::Observed => state.observed_object.as_ref(),
                UsageObjectSlot::LegacyPrimary => state.legacy_object.as_ref(),
                UsageObjectSlot::LegacyBackup => state.legacy_backup_object.as_ref(),
            }
            .map(|(_, revision)| *revision);
            if let Some(preconditions) = &opts.http_preconditions {
                if preconditions
                    .if_none_match
                    .as_deref()
                    .is_some_and(|value| !value.trim().is_empty())
                    && current_revision.is_some()
                {
                    return Err(Error::PreconditionFailed);
                }
                if let Some(expected) = preconditions
                    .if_match
                    .as_deref()
                    .map(str::trim)
                    .filter(|value| !value.is_empty())
                {
                    let actual = current_revision.map(|revision| format!("usage-{revision}"));
                    if actual.as_deref() != Some(expected.trim_matches('"')) {
                        return Err(Error::PreconditionFailed);
                    }
                }
            }

            let revision = current_revision.unwrap_or_default() + 1;
            match slot {
                UsageObjectSlot::Primary => state.object = Some((buf, revision)),
                UsageObjectSlot::Backup => state.backup_object = Some((buf, revision)),
                UsageObjectSlot::Observed => state.observed_object = Some((buf, revision)),
                UsageObjectSlot::LegacyPrimary => state.legacy_object = Some((buf, revision)),
                UsageObjectSlot::LegacyBackup => state.legacy_backup_object = Some((buf, revision)),
            }
            if state.error_after_commit_put == Some(put_count) {
                return Err(Error::other("injected post-commit failure"));
            }
            if let Some((expected_put, duration)) = state.advance_time_after_put
                && expected_put == put_count
            {
                state.advance_time_after_put = None;
                drop(state);
                tokio::time::advance(duration).await;
            }
            Ok(ObjectInfo {
                etag: Some(format!("usage-{revision}")),
                ..Default::default()
            })
        }
    }

    #[derive(Debug)]
    struct UsageSnapshotReadFailureStore;

    struct UsageSnapshotFailureReader;

    impl tokio::io::AsyncRead for UsageSnapshotFailureReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            std::task::Poll::Ready(Err(std::io::Error::other(Error::VolumeNotFound)))
        }
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::object::ObjectIO for UsageSnapshotReadFailureStore {
        type Error = Error;
        type RangeSpec = crate::storage_api_contracts::range::HTTPRangeSpec;
        type HeaderMap = http::HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = crate::object_api::GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            _bucket: &str,
            _object: &str,
            _range: Option<Self::RangeSpec>,
            _headers: Self::HeaderMap,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::GetObjectReader, Self::Error> {
            Ok(crate::object_api::GetObjectReader {
                stream: Box::new(UsageSnapshotFailureReader),
                object_info: ObjectInfo {
                    etag: Some("usage-revision".to_string()),
                    ..Default::default()
                },
                buffered_body: None,
                body_source: Default::default(),
            })
        }

        async fn put_object(
            &self,
            _bucket: &str,
            _object: &str,
            _data: &mut Self::PutObjectReader,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            unimplemented!("the read-failure fixture does not write")
        }
    }

    /// Minimal ObjectIO backing `load_data_usage_cache` tests: records the keys
    /// read and fails the first N reads with a transient (non-absence) error.
    #[derive(Debug, Default)]
    struct UsageCacheReadStore {
        transient_failures: Mutex<usize>,
        reads: Mutex<Vec<String>>,
        terminal_error: Mutex<Option<Error>>,
        #[cfg(feature = "diagnostic-read-version-caller")]
        record_context: bool,
    }

    impl UsageCacheReadStore {
        fn failing_first(n: usize) -> Self {
            Self {
                transient_failures: Mutex::new(n),
                reads: Mutex::new(Vec::new()),
                terminal_error: Mutex::new(None),
                #[cfg(feature = "diagnostic-read-version-caller")]
                record_context: false,
            }
        }

        fn with_terminal_error(error: Error) -> Self {
            Self {
                transient_failures: Mutex::new(0),
                reads: Mutex::new(Vec::new()),
                terminal_error: Mutex::new(Some(error)),
                #[cfg(feature = "diagnostic-read-version-caller")]
                record_context: false,
            }
        }

        async fn read_keys(&self) -> Vec<String> {
            self.reads.lock().await.clone()
        }
    }

    #[async_trait::async_trait]
    impl crate::storage_api_contracts::object::ObjectIO for UsageCacheReadStore {
        type Error = Error;
        type RangeSpec = crate::storage_api_contracts::range::HTTPRangeSpec;
        type HeaderMap = http::HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = crate::object_api::GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            _bucket: &str,
            object: &str,
            _range: Option<Self::RangeSpec>,
            _h: Self::HeaderMap,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::GetObjectReader, Self::Error> {
            #[cfg(feature = "diagnostic-read-version-caller")]
            if self.record_context {
                crate::cluster::rpc::runtime_sources::record_remote_disk_grpc_read_version_request(
                    &crate::disk::ReadOptions::default(),
                );
            }
            self.reads.lock().await.push(object.to_string());
            if let Some(error) = self.terminal_error.lock().await.clone() {
                return Err(error);
            }
            let mut remaining = self.transient_failures.lock().await;
            if *remaining > 0 {
                *remaining -= 1;
                return Err(Error::other("transient read failure"));
            }
            // `SetDisks::get_object_reader` reports a missing object through
            // `to_object_err`, so the absence that reaches the caller is
            // `ObjectNotFound`, not the raw `FileNotFound`.
            Err(Error::ObjectNotFound(RUSTFS_META_BUCKET.to_string(), object.to_string()))
        }

        async fn put_object(
            &self,
            _bucket: &str,
            _object: &str,
            _data: &mut Self::PutObjectReader,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            unimplemented!("load_data_usage_cache never writes")
        }
    }

    fn prefixed_usage_key(name: &str) -> String {
        std::path::Path::new(crate::disk::BUCKET_META_PREFIX)
            .join(name)
            .to_str()
            .expect("utf-8 path")
            .to_string()
    }

    fn build_publication_store(ctx: Arc<InstanceContext>) -> Arc<ECStore> {
        let endpoint_pools = EndpointServerPools::default();
        Arc::new(ECStore {
            id: uuid::Uuid::new_v4(),
            disk_map: HashMap::new(),
            pools: Vec::new(),
            peer_sys: crate::cluster::rpc::S3PeerSys::new_with_instance_ctx(&endpoint_pools, ctx.clone()),
            pool_meta: RwLock::new(crate::core::pools::PoolMeta::default()),
            rebalance_meta: RwLock::new(None),
            decommission_cancelers: RwLock::new(Vec::new()),
            start_gate: TokioMutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::default(),
            ctx,
            bucket_fence_registry: Arc::default(),
            bucket_validation: Default::default(),
        })
    }

    #[test]
    fn data_usage_cache_absence_covers_the_variants_that_actually_arrive() {
        // `to_object_err` rewrites the raw storage variants before they reach
        // `load_data_usage_cache`; classifying only the raw pair would treat a
        // missing cache as a transient failure and retry it.
        assert!(is_data_usage_cache_absent(&Error::ObjectNotFound(
            "bucket".to_string(),
            "object".to_string()
        )));
        assert!(is_data_usage_cache_absent(&Error::BucketNotFound("bucket".to_string())));
        assert!(is_data_usage_cache_absent(&Error::FileNotFound));
        assert!(is_data_usage_cache_absent(&Error::VolumeNotFound));

        assert!(!is_data_usage_cache_absent(&Error::other("transient read failure")));
        assert!(!is_data_usage_cache_absent(&Error::DiskNotFound));
    }

    #[test]
    fn data_usage_removal_maps_missing_system_volume_to_read_quorum() {
        for error in [Error::VolumeNotFound, Error::BucketNotFound(RUSTFS_META_BUCKET.to_string())] {
            assert_eq!(
                map_data_usage_metadata_read_error(error, "bucket-metadata/.usage.json"),
                Error::InsufficientReadQuorum(RUSTFS_META_BUCKET.to_string(), "bucket-metadata/.usage.json".to_string())
            );
        }

        let missing_object = Error::ObjectNotFound(RUSTFS_META_BUCKET.to_string(), "bucket-metadata/.usage.json".to_string());
        assert_eq!(
            map_data_usage_metadata_read_error(missing_object.clone(), "bucket-metadata/.usage.json"),
            missing_object
        );
    }

    #[tokio::test]
    async fn load_data_usage_cache_treats_absence_as_an_empty_cache_without_retrying() {
        let name = "usage-cache";
        let store = UsageCacheReadStore::default();

        let cache = load_data_usage_cache(&store, name).await.expect("absence is not an error");

        assert!(cache.cache.is_empty());
        assert_eq!(
            store.read_keys().await,
            vec![prefixed_usage_key(name), name.to_string()],
            "the prefixed key is tried first, then the legacy one, and neither absence is retried"
        );
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[test]
    fn diagnostic_usage_cache_read_preserves_api_and_earlier_entry() {
        use crate::cluster::rpc::runtime_sources::with_read_version_entry;
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_io_metrics::internode_metrics::ReadVersionEntrySource;
        use rustfs_io_metrics::s3_http_metrics::{
            S3HttpRequestGuard, current_s3_http_operation_context, with_s3_http_operation_context,
        };

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("diagnostic usage cache runtime");
        let recorder = DebuggingRecorder::new();
        let snapshots = recorder.snapshotter();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        let mut request = S3HttpRequestGuard::new("GET");
        let get = request.in_scope(|| {
            rustfs_io_metrics::record_s3_op(rustfs_s3_ops::S3Operation::GetObject);
            current_s3_http_operation_context().expect("dispatched GET operation")
        });
        request.response(200);
        metrics::with_local_recorder(&recorder, || {
            runtime.block_on(async {
                let ambient = crate::cluster::rpc::runtime_sources::ReadVersionDiagnosticContext::capture();
                for (operation, source) in [
                    (None, None),
                    (Some(get), None),
                    (None, Some(ReadVersionEntrySource::ServerInfoPools)),
                    (Some(get), Some(ReadVersionEntrySource::StoreObjectReader)),
                ] {
                    let store = UsageCacheReadStore {
                        record_context: true,
                        ..Default::default()
                    };
                    with_s3_http_operation_context(operation, async {
                        let load = load_data_usage_cache(&store, "usage-cache");
                        let cache = match source {
                            Some(source) => with_read_version_entry(source, load).await,
                            None => load.await,
                        }
                        .expect("missing diagnostic cache is harmless");
                        assert!(cache.cache.is_empty());
                        assert_eq!(store.read_keys().await.len(), 2, "both prefixed and legacy cache reads are observed");
                    })
                    .await;
                    assert_eq!(
                        crate::cluster::rpc::runtime_sources::ReadVersionDiagnosticContext::capture(),
                        ambient,
                        "cache reads must restore the caller's complete diagnostic scope"
                    );
                }
                assert_eq!(current_s3_http_operation_context(), None);
            });
        });
        let rows = snapshots.snapshot().into_vec();
        for (source, operation, state) in [
            ("data_usage_cache_read", "unattributed", "absent"),
            ("data_usage_cache_read", "s3:GetObject", "preserved"),
            ("server_info_pools", "unattributed", "absent"),
            ("store_object_reader", "s3:GetObject", "preserved"),
        ] {
            assert!(
                rows.iter().any(|(key, _, _, value)| {
                    let labels = key
                        .key()
                        .labels()
                        .map(|label| (label.key(), label.value()))
                        .collect::<std::collections::HashMap<_, _>>();
                    key.key().name() == "rustfs_storage_diagnostic_context_transitions_total"
                        && labels.get("entry_source") == Some(&source)
                        && labels.get("boundary") == Some(&"remote_rpc")
                        && labels.get("parent_api_operation") == Some(&operation)
                        && labels.get("child_api_operation") == Some(&operation)
                        && labels.get("api_context") == Some(&state)
                        && matches!(value, DebugValue::Counter(2))
                }),
                "cache reads must retain API and the earliest observed entry: {source}/{operation}"
            );
        }
    }

    #[tokio::test]
    async fn data_usage_removal_surfaces_missing_system_volume_as_read_quorum() {
        for cause in [Error::BucketNotFound(RUSTFS_META_BUCKET.to_string()), Error::VolumeNotFound] {
            let store = UsageCacheReadStore::with_terminal_error(cause);

            let error = load_data_usage_for_bucket_removal(&store, "bucket-metadata/.usage.json")
                .await
                .expect_err("missing system metadata volume must not be treated as an absent usage object");

            assert_eq!(
                error,
                Error::InsufficientReadQuorum(RUSTFS_META_BUCKET.to_string(), "bucket-metadata/.usage.json".to_string())
            );
        }
    }

    #[tokio::test]
    async fn data_usage_removal_maps_missing_system_volume_during_snapshot_stream_read() {
        let store = UsageSnapshotReadFailureStore;

        let error = load_data_usage_for_bucket_removal(&store, "bucket-metadata/.usage.json")
            .await
            .expect_err("a system volume disappearing during body read must remain a retryable storage error");

        assert_eq!(
            error,
            Error::InsufficientReadQuorum(RUSTFS_META_BUCKET.to_string(), "bucket-metadata/.usage.json".to_string())
        );
    }

    #[tokio::test]
    async fn load_data_usage_cache_retries_a_transient_failure() {
        let name = "usage-cache";
        // Two transient failures, then the object reads as absent.
        let store = UsageCacheReadStore::failing_first(2);

        let cache = load_data_usage_cache(&store, name)
            .await
            .expect("retry should reach the absent read");

        assert!(cache.cache.is_empty());
        assert_eq!(
            store.read_keys().await,
            vec![
                prefixed_usage_key(name),
                prefixed_usage_key(name),
                prefixed_usage_key(name),
                name.to_string(),
            ],
            "a transient failure retries the prefixed read rather than falling through"
        );
    }

    #[tokio::test]
    async fn load_data_usage_cache_surfaces_a_persistent_failure() {
        let name = "usage-cache";
        let store = UsageCacheReadStore::failing_first(usize::MAX);

        let err = load_data_usage_cache(&store, name)
            .await
            .expect_err("an exhausted retry must not be reported as an empty cache");

        assert!(err.to_string().contains("transient read failure"));
        assert_eq!(
            store.read_keys().await.len(),
            DATA_USAGE_CACHE_LOAD_ATTEMPTS,
            "every attempt is used before giving up"
        );
    }

    async fn clear_usage_memory_cache_for_test() {
        memory_cache().write().await.clear();
        *USAGE_CACHE_REFRESH.lock().await = None;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn cold_usage_refresh_shares_an_empty_snapshot_only_while_loading() {
        clear_usage_memory_cache_for_test().await;
        let start = tokio::time::Instant::now();
        let leader = refresh_usage_cache(false, || async {
            tokio::task::yield_now().await;
            Some(DataUsageInfo::default())
        });
        let followers = futures::future::join_all(
            (0..16).map(|_| refresh_usage_cache(false, || async { panic!("a concurrent miss must share the snapshot read") })),
        );
        let writes = futures::future::join_all((0..16).map(|_| record_bucket_object_write_memory("new", None, 42)));
        tokio::join!(biased; leader, followers, writes);

        assert_eq!(start.elapsed(), Duration::ZERO);
        {
            let cache = memory_cache().read().await;
            let usage = &cache["new"].usage;
            assert_eq!((usage.objects_count, usage.versions_count, usage.size), (16, 16, 16 * 42));
        }
        refresh_usage_cache(false, || async { Some(data_usage_info_for_test("later", 1, 24, SystemTime::now())) }).await;
        assert_eq!(memory_cache().read().await["later"].usage.size, 24);
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn cold_usage_refresh_retries_after_cancellation_or_backend_failure() {
        for cancel in [true, false] {
            clear_usage_memory_cache_for_test().await;
            let start = tokio::time::Instant::now();
            let mut first = true;
            let mut leader = Box::pin(refresh_usage_cache(false, move || {
                let fail = std::mem::take(&mut first);
                async move {
                    tokio::task::yield_now().await;
                    (!fail).then(|| data_usage_info_for_test("retry", 1, 42, SystemTime::now()))
                }
            }));
            assert!(futures::poll!(&mut leader).is_pending());
            let mut follower = Box::pin(refresh_usage_cache(false, move || async move {
                assert!(cancel, "only cancellation should transfer the load to the follower");
                Some(data_usage_info_for_test("retry", 1, 42, SystemTime::now()))
            }));
            assert!(futures::poll!(&mut follower).is_pending());
            if cancel {
                drop(leader);
            } else {
                leader.await;
            }
            follower.await;
            assert_eq!(start.elapsed(), Duration::ZERO);
            assert_eq!(memory_cache().read().await["retry"].usage.size, 42);
        }
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test]
    #[serial]
    async fn cold_usage_refresh_preserves_the_first_write_baseline() {
        clear_usage_memory_cache_for_test().await;
        let mut first = true;
        let load = move || {
            let stale = std::mem::take(&mut first);
            async move {
                if stale {
                    prepare_bucket_usage_for_namespace_change("other", None)
                        .await
                        .expect("invalidate the first load");
                }
                Some(data_usage_info_for_test("existing", 1, if stale { 99 } else { 100 }, SystemTime::now()))
            }
        };
        refresh_usage_cache(false, load).await;
        record_bucket_object_write_memory("existing", None, 42).await;
        assert_eq!(get_bucket_usage_memory("existing").await, Some(142));
        assert_eq!(get_bucket_usage_for_statistics("existing").await, Some(142));
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn cold_usage_refresh_bounds_retries_on_persistent_failure() {
        clear_usage_memory_cache_for_test().await;
        let attempts = Arc::new(AtomicUsize::new(0));
        let callers = (0..16).map(|_| {
            let attempts = attempts.clone();
            refresh_usage_cache(false, move || {
                attempts.fetch_add(1, Ordering::Relaxed);
                async {
                    tokio::task::yield_now().await;
                    None
                }
            })
        });
        futures::future::join_all(callers).await;
        assert_eq!(attempts.load(Ordering::Relaxed), 2, "only one shared retry");
        assert!(memory_cache().read().await.is_empty());
        refresh_usage_cache(false, || async { Some(data_usage_info_for_test("later", 1, 24, SystemTime::now())) }).await;
        assert_eq!(memory_cache().read().await["later"].usage.size, 24);
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test]
    #[serial]
    async fn cold_usage_refresh_reloads_after_namespace_change() {
        clear_usage_memory_cache_for_test().await;
        let mut first = true;
        let mut leader = Box::pin(refresh_usage_cache(false, move || {
            let stale = std::mem::take(&mut first);
            async move {
                tokio::task::yield_now().await;
                Some(data_usage_info_for_test("recreated", 1, if stale { 99 } else { 12 }, SystemTime::now()))
            }
        }));
        assert!(futures::poll!(&mut leader).is_pending());
        prepare_bucket_usage_for_namespace_change("recreated", None).await.unwrap();
        let mut follower = Box::pin(refresh_usage_cache(false, || async {
            panic!("the leader should share the current generation")
        }));
        assert!(futures::poll!(&mut follower).is_pending());
        assert!(futures::poll!(&mut leader).is_pending());
        assert!(!memory_cache().read().await.contains_key("recreated"));
        leader.await;
        follower.await;
        assert_eq!(memory_cache().read().await["recreated"].usage.size, 12);
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn cold_usage_refresh_bounds_the_wait_for_a_stalled_background_load() {
        clear_usage_memory_cache_for_test().await;
        let start = tokio::time::Instant::now();
        let (release, ready) = tokio::sync::oneshot::channel();
        let mut ready = Some(ready);
        refresh_usage_cache(true, move || {
            let ready = ready.take().expect("background refresh must only run once");
            async move { ready.await.ok() }
        })
        .await;
        refresh_usage_cache(true, || async { panic!("a second background load must not start") }).await;
        assert_eq!(start.elapsed(), Duration::ZERO);
        let mut replacement = Box::pin(refresh_usage_cache(false, std::future::pending));
        assert!(futures::poll!(&mut replacement).is_pending());
        let mut fallback = Box::pin(refresh_usage_cache(false, || async {
            Some(data_usage_info_for_test("fallback", 1, 42, SystemTime::now()))
        }));
        assert!(futures::poll!(&mut fallback).is_pending());
        tokio::time::advance(USAGE_CACHE_REFRESH_WAIT).await;
        assert!(futures::poll!(&mut replacement).is_pending());
        fallback.await;
        assert_eq!(start.elapsed(), USAGE_CACHE_REFRESH_WAIT);
        assert_eq!(memory_cache().read().await["fallback"].usage.size, 42);
        drop(release);
        let mut next = Box::pin(refresh_usage_cache(false, || async { Some(DataUsageInfo::default()) }));
        assert!(
            futures::poll!(&mut next).is_pending(),
            "the second timeout must not evict the replacement"
        );
        drop(replacement);
        next.await;
        assert_eq!(
            start.elapsed(),
            USAGE_CACHE_REFRESH_WAIT,
            "the stalled loader must no longer own the slot"
        );
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn cold_usage_refresh_takeover_reloads_after_namespace_change() {
        clear_usage_memory_cache_for_test().await;
        let start = tokio::time::Instant::now();
        let (release, ready) = tokio::sync::oneshot::channel();
        let mut ready = Some(ready);
        refresh_usage_cache(true, move || {
            let ready = ready.take().expect("background refresh must only run once");
            async move { ready.await.ok() }
        })
        .await;

        let attempts = Arc::new(AtomicUsize::new(0));
        let takeover_attempts = attempts.clone();
        let mut takeover = Box::pin(refresh_usage_cache(false, move || {
            let attempt = takeover_attempts.fetch_add(1, Ordering::Relaxed);
            async move {
                if attempt == 0 {
                    prepare_bucket_usage_for_namespace_change("other", None)
                        .await
                        .expect("invalidate the first takeover load");
                    Some(data_usage_info_for_test("existing", 1, 99, SystemTime::now()))
                } else {
                    Some(data_usage_info_for_test("existing", 1, 100, SystemTime::now()))
                }
            }
        }));
        assert!(futures::poll!(&mut takeover).is_pending());

        tokio::time::advance(USAGE_CACHE_REFRESH_WAIT).await;
        takeover.await;
        drop(release);
        tokio::task::yield_now().await;

        assert_eq!(start.elapsed(), USAGE_CACHE_REFRESH_WAIT);
        assert_eq!(
            attempts.load(Ordering::Relaxed),
            2,
            "takeover leader must reload after a namespace change"
        );
        record_bucket_object_write_memory("existing", None, 42).await;
        assert_eq!(get_bucket_usage_memory("existing").await, Some(142));
        assert_eq!(get_bucket_usage_for_statistics("existing").await, Some(142));
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn cold_usage_refresh_takeover_retries_transient_failure_for_waiters() {
        clear_usage_memory_cache_for_test().await;
        let start = tokio::time::Instant::now();
        let (release, ready) = tokio::sync::oneshot::channel();
        let mut ready = Some(ready);
        refresh_usage_cache(true, move || {
            let ready = ready.take().expect("background refresh must only run once");
            async move { ready.await.ok() }
        })
        .await;

        let attempts = Arc::new(AtomicUsize::new(0));
        let takeover_attempts = attempts.clone();
        let (fail_gate_tx, fail_gate_rx) = tokio::sync::oneshot::channel();
        let mut fail_gate_rx = Some(fail_gate_rx);
        let mut takeover = Box::pin(refresh_usage_cache(false, move || {
            let attempt = takeover_attempts.fetch_add(1, Ordering::Relaxed);
            let gate = fail_gate_rx.take();
            async move {
                if attempt == 0 {
                    let _ = gate.expect("first takeover attempt waits for a co-waiter").await;
                    None
                } else {
                    Some(data_usage_info_for_test("takeover-retry", 1, 84, SystemTime::now()))
                }
            }
        }));
        assert!(futures::poll!(&mut takeover).is_pending());

        tokio::time::advance(USAGE_CACHE_REFRESH_WAIT).await;
        assert!(futures::poll!(&mut takeover).is_pending());
        assert_eq!(attempts.load(Ordering::Relaxed), 1, "takeover must have started its first load");

        let mut waiter = Box::pin(refresh_usage_cache(false, || async {
            panic!("co-waiter must share the takeover leader's retry");
        }));
        assert!(futures::poll!(&mut waiter).is_pending());

        let _ = fail_gate_tx.send(());
        takeover.await;
        waiter.await;
        drop(release);
        tokio::task::yield_now().await;

        assert_eq!(start.elapsed(), USAGE_CACHE_REFRESH_WAIT);
        assert_eq!(attempts.load(Ordering::Relaxed), 2, "takeover leader must perform one shared retry");
        assert_eq!(memory_cache().read().await["takeover-retry"].usage.size, 84);
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn cold_usage_refresh_timeout_does_not_displace_younger_loader() {
        clear_usage_memory_cache_for_test().await;
        let start = tokio::time::Instant::now();

        let mut l0 = Box::pin(refresh_usage_cache(false, std::future::pending));
        assert!(futures::poll!(&mut l0).is_pending());

        let f1_attempts = Arc::new(AtomicUsize::new(0));
        let f1_attempts_clone = f1_attempts.clone();
        let mut f1 = Box::pin(refresh_usage_cache(false, move || {
            f1_attempts_clone.fetch_add(1, Ordering::Relaxed);
            async { Some(data_usage_info_for_test("fallback-f1", 1, 11, SystemTime::now())) }
        }));
        assert!(futures::poll!(&mut f1).is_pending());

        let almost_wait = USAGE_CACHE_REFRESH_WAIT - Duration::from_millis(3);
        tokio::time::advance(almost_wait).await;
        drop(l0);

        let l1_attempts = Arc::new(AtomicUsize::new(0));
        let l1_attempts_clone = l1_attempts.clone();
        let (l1_gate_tx, l1_gate_rx) = tokio::sync::oneshot::channel();
        let mut l1_gate_rx = Some(l1_gate_rx);
        let mut l1 = Box::pin(refresh_usage_cache(false, move || {
            let attempt = l1_attempts_clone.fetch_add(1, Ordering::Relaxed);
            let gate = l1_gate_rx.take();
            async move {
                if attempt == 0 {
                    let _ = gate.expect("l1 first attempt waits on gate").await;
                    None
                } else {
                    Some(data_usage_info_for_test("healthy-l1", 1, 77, SystemTime::now()))
                }
            }
        }));
        assert!(futures::poll!(&mut l1).is_pending());
        assert_eq!(l1_attempts.load(Ordering::Relaxed), 1);

        let mut f2 = Box::pin(refresh_usage_cache(false, || async {
            panic!("co-waiter must share healthy loader l1");
        }));
        assert!(futures::poll!(&mut f2).is_pending());

        // f1 wakes from l0's cancellation and attaches to the brand-new l1 with only 3 ms left.
        assert!(futures::poll!(&mut f1).is_pending());
        assert_eq!(f1_attempts.load(Ordering::Relaxed), 0);

        tokio::time::advance(Duration::from_millis(3)).await;
        f1.await;
        assert_eq!(start.elapsed(), USAGE_CACHE_REFRESH_WAIT);
        assert_eq!(f1_attempts.load(Ordering::Relaxed), 1, "timed-out follower must run its own fallback");
        assert_eq!(memory_cache().read().await["fallback-f1"].usage.size, 11);

        // Verify l1 was NOT displaced from the slot by f1's timeout.
        let mut f3 = Box::pin(refresh_usage_cache(false, || async {
            panic!("subsequent caller must still share l1 in the slot");
        }));
        assert!(
            futures::poll!(&mut f3).is_pending(),
            "l1 must remain in the refresh slot after f1's timeout fallback"
        );
        drop(f3);

        // Verify l1's slot receiver stayed intact so f2 still triggers l1's single shared retry.
        let _ = l1_gate_tx.send(());
        l1.await;
        f2.await;
        assert_eq!(
            l1_attempts.load(Ordering::Relaxed),
            2,
            "l1 must keep its slot receiver so its co-waiter still triggers one shared retry"
        );
        assert_eq!(memory_cache().read().await["healthy-l1"].usage.size, 77);
        clear_usage_memory_cache_for_test().await;
    }

    async fn bind_admin_usage_test_identities(store: &Arc<ECStore>, snapshot: &mut DataUsageInfo) {
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        for (bucket, usage) in &mut snapshot.buckets_usage {
            store
                .make_bucket(bucket, &crate::storage_api_contracts::bucket::MakeBucketOptions::default())
                .await
                .expect("create a real bucket for current admin identity validation");
            usage.bucket_incarnation = Some(
                store
                    .bucket_incarnation_id_from_disk(bucket)
                    .await
                    .expect("read the storage-owned fixture identity")
                    .to_string(),
            );
        }
    }

    fn data_usage_info_for_test(bucket: &str, objects_count: u64, size: u64, last_update: SystemTime) -> DataUsageInfo {
        let mut info = DataUsageInfo {
            last_update: Some(last_update),
            ..Default::default()
        };
        info.buckets_usage.insert(
            bucket.to_string(),
            BucketUsageInfo {
                objects_count,
                versions_count: objects_count,
                size,
                ..Default::default()
            },
        );
        info.usage_snapshot_complete = true;
        info.bucket_sizes.insert(bucket.to_string(), size);
        info.buckets_count = info.buckets_usage.len() as u64;
        info.calculate_totals();
        info
    }

    fn usage_with_last_update(last_update: Option<SystemTime>) -> DataUsageInfo {
        DataUsageInfo {
            last_update,
            ..Default::default()
        }
    }

    #[test]
    fn stale_data_usage_persist_reason_allows_newer_incoming() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let incoming = usage_with_last_update(Some(now));
        let existing = usage_with_last_update(Some(now - Duration::from_secs(60)));
        assert_eq!(stale_data_usage_persist_reason(&incoming, &existing, now), None);
    }

    #[test]
    fn stale_data_usage_persist_reason_skips_older_or_equal_incoming() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let existing = usage_with_last_update(Some(now - Duration::from_secs(60)));

        let older = usage_with_last_update(Some(now - Duration::from_secs(120)));
        assert_eq!(
            stale_data_usage_persist_reason(&older, &existing, now),
            Some("older_or_equal_last_update")
        );

        let equal = usage_with_last_update(existing.last_update);
        assert_eq!(
            stale_data_usage_persist_reason(&equal, &existing, now),
            Some("older_or_equal_last_update")
        );
    }

    #[test]
    fn stale_data_usage_persist_reason_allows_save_when_existing_is_future_dated() {
        // Existing snapshot timestamp beyond the clock tolerance is untrustworthy
        // (clock step-back / slower-clock leader): the save must be allowed even
        // though incoming <= existing, otherwise usage stats freeze forever.
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let existing =
            usage_with_last_update(Some(now + rustfs_data_usage::USAGE_LAST_UPDATE_FUTURE_TOLERANCE + Duration::from_secs(1)));
        let incoming = usage_with_last_update(Some(now));
        assert_eq!(stale_data_usage_persist_reason(&incoming, &existing, now), None);
    }

    #[test]
    fn stale_data_usage_persist_reason_skips_at_exact_tolerance_boundary() {
        // Exactly at now + tolerance is still within the trusted window.
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let existing = usage_with_last_update(Some(now + rustfs_data_usage::USAGE_LAST_UPDATE_FUTURE_TOLERANCE));
        let incoming = usage_with_last_update(Some(now));
        assert_eq!(
            stale_data_usage_persist_reason(&incoming, &existing, now),
            Some("older_or_equal_last_update")
        );
    }

    #[test]
    fn stale_data_usage_persist_reason_preserves_none_handling() {
        // This call site (unlike the scanner sibling) allows saves when either
        // timestamp is missing — pin that behavior.
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);

        let incoming_none = usage_with_last_update(None);
        let existing_some = usage_with_last_update(Some(now - Duration::from_secs(60)));
        assert_eq!(stale_data_usage_persist_reason(&incoming_none, &existing_some, now), None);

        let incoming_some = usage_with_last_update(Some(now));
        let existing_none = usage_with_last_update(None);
        assert_eq!(stale_data_usage_persist_reason(&incoming_some, &existing_none, now), None);

        let both_none = usage_with_last_update(None);
        assert_eq!(stale_data_usage_persist_reason(&both_none, &usage_with_last_update(None), now), None);
    }

    #[test]
    fn backup_stale_guard_allows_equal_snapshot_to_repair_primary() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
        let existing = usage_with_last_update(Some(now - Duration::from_secs(60)));
        let equal = usage_with_last_update(existing.last_update);
        let older = usage_with_last_update(Some(now - Duration::from_secs(120)));

        assert_eq!(
            stale_data_usage_persist_reason_for_source(&equal, &existing, UsageSnapshotSource::Backup, now),
            None
        );
        assert_eq!(
            stale_data_usage_persist_reason_for_source(&older, &existing, UsageSnapshotSource::Backup, now),
            Some("older_or_equal_last_update")
        );
    }

    fn snapshot_bytes(bucket: &str) -> Vec<u8> {
        let info = data_usage_info_for_test(bucket, 3, 42, SystemTime::UNIX_EPOCH);
        serde_json::to_vec(&info).expect("test snapshot must serialize")
    }

    #[test]
    fn data_usage_backup_path_appends_suffix_to_primary() {
        assert_eq!(DATA_USAGE_OBJ_BACKUP_PATH.as_str(), format!("{}.bkp", DATA_USAGE_OBJ_NAME_PATH.as_str()));
    }

    fn assert_snapshot_bucket(info: &DataUsageInfo, bucket: &str) {
        assert!(
            info.buckets_usage.contains_key(bucket),
            "expected snapshot for bucket {bucket}, got buckets {:?}",
            info.buckets_usage.keys().collect::<Vec<_>>()
        );
    }

    #[test]
    fn parse_snapshot_error_does_not_include_payload_value() {
        let err =
            parse_usage_snapshot(br#"{"buckets_count":"secret-marker"}"#).expect_err("an invalid field type must fail decoding");
        assert!(!err.to_string().contains("secret-marker"));
    }

    #[tokio::test]
    async fn legacy_snapshot_bucket_usage_is_unknown_without_completeness_marker() {
        let mut legacy = data_usage_info_for_test("control", 10, 10_285, SystemTime::UNIX_EPOCH);
        legacy.usage_snapshot_complete = true;
        legacy.buckets_usage.insert("large".to_string(), BucketUsageInfo::default());
        legacy.bucket_sizes.insert("large".to_string(), 0);
        legacy.buckets_count = 2;

        let (normalized, degraded_baseline, _) = normalize_loaded_data_usage(legacy, false).await;

        assert_eq!(normalized.buckets_count, 0);
        assert!(normalized.buckets_usage.is_empty());
        assert!(normalized.bucket_sizes.is_empty());
        assert_eq!(normalized.objects_total_count, 0);
        assert_eq!(normalized.objects_total_size, 0);
        assert!(!normalized.usage_snapshot_complete);
        // Issue #5716: the discarded sizes must survive as the degraded
        // quota-admission baseline.
        assert_eq!(degraded_baseline.get("control").copied(), Some(10_285));
        assert_eq!(degraded_baseline.get("large").copied(), Some(0));
    }

    #[test]
    fn legacy_snapshot_json_defaults_completeness_to_unknown() {
        let info = data_usage_info_for_test("legacy", 1, 42, SystemTime::UNIX_EPOCH);
        let mut value = serde_json::to_value(info).expect("serialize data usage fixture");
        let object = value.as_object_mut().expect("data usage fixture should be a JSON object");
        object.remove("usage_snapshot_complete");

        let decoded: DataUsageInfo = serde_json::from_value(value).expect("deserialize legacy data usage fixture");

        assert!(!decoded.usage_snapshot_complete);
    }

    #[test]
    fn complete_snapshot_json_is_additive_for_legacy_readers() {
        #[derive(serde::Deserialize)]
        struct LegacyUsageReader {
            buckets_count: u64,
        }

        let info = data_usage_info_for_test("current", 1, 42, SystemTime::UNIX_EPOCH);
        let encoded = serde_json::to_vec(&info).expect("serialize current data usage fixture");
        let legacy: LegacyUsageReader =
            serde_json::from_slice(&encoded).expect("legacy JSON reader should ignore additive fields");

        assert_eq!(legacy.buckets_count, 1);
    }

    #[tokio::test]
    async fn complete_snapshot_preserves_confirmed_empty_bucket() {
        let mut info = data_usage_info_for_test("control", 10, 10_285, SystemTime::UNIX_EPOCH);
        info.buckets_usage.insert("empty".to_string(), BucketUsageInfo::default());
        info.buckets_count = 2;

        let (normalized, _, _) = normalize_loaded_data_usage(info, true).await;

        assert_eq!(normalized.buckets_count, 2);
        assert!(normalized.usage_snapshot_complete);
        assert_eq!(
            normalized
                .buckets_usage
                .get("control")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((10, 10_285))
        );
        assert_eq!(
            normalized
                .buckets_usage
                .get("empty")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((0, 0))
        );
    }

    #[tokio::test]
    async fn malformed_complete_snapshot_is_rejected_as_a_whole() {
        let mut info = data_usage_info_for_test("control", 10, 10_285, SystemTime::UNIX_EPOCH);
        info.buckets_usage.insert(
            "partial".to_string(),
            BucketUsageInfo {
                objects_count: 1_502,
                versions_count: 1_502,
                size: 196_870_144,
                ..Default::default()
            },
        );
        info.bucket_sizes.insert("partial".to_string(), 196_870_144);
        info.buckets_count = 1;

        let (normalized, _, _) = normalize_loaded_data_usage(info, true).await;

        assert_eq!(normalized.buckets_count, 0);
        assert!(!normalized.buckets_usage.contains_key("control"));
        assert!(!normalized.buckets_usage.contains_key("partial"));
        assert!(!normalized.bucket_sizes.contains_key("partial"));
        assert!(!normalized.usage_snapshot_complete);
    }

    #[tokio::test]
    async fn completeness_marker_does_not_fabricate_a_missing_bucket() {
        let mut info = data_usage_info_for_test("control", 10, 10_285, SystemTime::UNIX_EPOCH);
        info.buckets_count = 2;

        assert!(!data_usage_contains_bucket(&info, "missing"));
        let (normalized, _, _) = normalize_loaded_data_usage(info, true).await;

        assert!(!normalized.usage_snapshot_complete);
        assert!(normalized.buckets_usage.is_empty());
        assert!(!normalized.buckets_usage.contains_key("missing"));
    }

    #[tokio::test]
    async fn complete_empty_snapshot_remains_authoritative() {
        let (normalized, _, _) = normalize_loaded_data_usage(
            DataUsageInfo {
                last_update: Some(SystemTime::UNIX_EPOCH),
                usage_snapshot_complete: true,
                ..Default::default()
            },
            true,
        )
        .await;

        assert!(normalized.usage_snapshot_complete);
        assert_eq!(normalized.buckets_count, 0);
        assert!(normalized.buckets_usage.is_empty());
    }

    #[test]
    fn admin_snapshot_selection_requires_the_current_authoritative_baseline() {
        let authoritative = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH),
            scanner_epoch: Some(4),
            scanner_cycle: Some(10),
            usage_snapshot_complete: true,
            ..Default::default()
        };
        let observed = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
            scanner_epoch: Some(4),
            scanner_cycle: Some(11),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(false),
            usage_snapshot_authoritative_baseline: Some(authoritative.snapshot_identity()),
            ..Default::default()
        };

        let (selected, _) = select_admin_data_usage_snapshot(authoritative.clone(), true, Some(observed.clone()));
        assert_eq!(selected.usage_snapshot_converged, Some(false));

        let mut namespace_changed = authoritative;
        namespace_changed.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        let (selected, _) = select_admin_data_usage_snapshot(namespace_changed, true, Some(observed));
        assert_eq!(selected.usage_snapshot_converged, Some(true));
    }

    #[test]
    fn persisted_authoritative_stalls_but_memory_overlay_remains_visible() {
        let authoritative = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH),
            scanner_epoch: Some(4),
            scanner_cycle: Some(10),
            usage_snapshot_complete: true,
            ..Default::default()
        };
        let mut partial = authoritative.clone();
        partial.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1));
        partial.scanner_cycle = Some(11);
        partial.usage_snapshot_complete = false;
        partial.usage_snapshot_partial = true;
        partial.usage_snapshot_converged = Some(false);
        partial.usage_snapshot_authoritative_baseline = Some(authoritative.snapshot_identity());
        partial.usage_snapshot_set_states = vec![rustfs_data_usage::DataUsageSnapshotSetState {
            pool_index: 0,
            set_index: 0,
            scanner_cycle: Some(10),
            scanner_epoch: Some(4),
            scan_plan_digest: Some([1; 32]),
            complete: false,
            tombstone: false,
            observation_only: false,
            segment_invalidation_proof: None,
        }];
        partial.buckets_usage.insert(
            "bucket".to_string(),
            BucketUsageInfo {
                size: 100,
                ..Default::default()
            },
        );
        partial.buckets_count = 1;

        let (selected, _) = select_admin_data_usage_snapshot(authoritative, true, Some(partial));
        assert!(selected.usage_snapshot_partial);
        assert_eq!(selected.buckets_usage.get("bucket").map(|usage| usage.size), Some(100));
    }

    #[test]
    fn partial_admin_observation_preserves_authoritative_cold_buckets() {
        let baseline_time = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let mut authoritative = data_usage_info_for_test("cold", 152_318, 80 * 1024 * 1024 * 1024, baseline_time);
        authoritative.scanner_epoch = Some(4);
        authoritative.scanner_cycle = Some(10);
        let cold_certificate = rustfs_data_usage::BucketUsageCertification {
            epoch: 4,
            cycle: 10,
            certified_at: baseline_time,
        };
        authoritative
            .buckets_usage
            .get_mut("cold")
            .expect("cold baseline")
            .certify(cold_certificate);
        authoritative.buckets_usage.insert(
            "hot".to_string(),
            BucketUsageInfo {
                objects_count: 3_000,
                versions_count: 3_000,
                size: 400 * 1024 * 1024,
                ..Default::default()
            },
        );
        authoritative.buckets_count = 2;
        authoritative.bucket_sizes = authoritative
            .buckets_usage
            .iter()
            .map(|(bucket, usage)| (bucket.clone(), usage.size))
            .collect();
        authoritative.calculate_totals();
        authoritative.replication_info.insert(
            "stale-target".to_string(),
            BucketTargetUsageInfo {
                replicated_size: 400 * 1024 * 1024,
                replicated_count: 3_000,
                ..Default::default()
            },
        );
        authoritative.tier_stats = Some(rustfs_data_usage::AllTierStats {
            tiers: HashMap::from([(
                "WARM".to_string(),
                rustfs_data_usage::TierStats {
                    total_size: 80 * 1024 * 1024 * 1024,
                    num_versions: 152_318,
                    num_objects: 152_318,
                },
            )]),
        });

        let mut observed = DataUsageInfo {
            last_update: Some(baseline_time + Duration::from_secs(1)),
            scanner_epoch: Some(4),
            scanner_cycle: Some(11),
            usage_snapshot_complete: false,
            usage_snapshot_partial: true,
            usage_snapshot_converged: Some(false),
            usage_snapshot_authoritative_baseline: Some(authoritative.snapshot_identity()),
            usage_snapshot_set_states: vec![rustfs_data_usage::DataUsageSnapshotSetState {
                pool_index: 0,
                set_index: 0,
                scanner_cycle: Some(11),
                scanner_epoch: Some(4),
                scan_plan_digest: Some([1; 32]),
                complete: true,
                tombstone: false,
                observation_only: false,
                segment_invalidation_proof: None,
            }],
            ..Default::default()
        };
        observed.buckets_usage.insert(
            "hot".to_string(),
            BucketUsageInfo {
                objects_count: 34,
                versions_count: 34,
                size: 8 * 1024 * 1024,
                usage_value_state: Some(rustfs_data_usage::BucketUsageValueState::Observed),
                ..Default::default()
            },
        );
        observed.buckets_count = 1;
        observed.bucket_sizes.insert("hot".to_string(), 8 * 1024 * 1024);
        observed.calculate_totals();

        let (selected, current_format) = select_admin_data_usage_snapshot(authoritative, true, Some(observed));

        assert!(current_format);
        assert!(!selected.usage_snapshot_complete);
        assert!(selected.usage_snapshot_partial);
        assert!(selected.is_valid_partial_snapshot());
        assert_eq!(selected.usage_snapshot_converged, Some(false));
        assert_eq!(selected.buckets_count, 2);
        assert_eq!(selected.scanner_cycle, Some(11));
        let cold = &selected.buckets_usage["cold"];
        assert_eq!(cold.usage_value_state, Some(rustfs_data_usage::BucketUsageValueState::Carried));
        assert_eq!(cold.usage_certification, Some(cold_certificate));
        let hot = &selected.buckets_usage["hot"];
        assert_eq!(hot.usage_value_state, Some(rustfs_data_usage::BucketUsageValueState::Observed));
        assert_eq!(hot.usage_certification, None);
        assert_eq!(
            selected
                .buckets_usage
                .get("cold")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((152_318, 80 * 1024 * 1024 * 1024))
        );
        assert_eq!(
            selected
                .buckets_usage
                .get("hot")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((34, 8 * 1024 * 1024))
        );
        assert_eq!(selected.objects_total_count, 152_352);
        assert_eq!(selected.objects_total_size, 80 * 1024 * 1024 * 1024 + 8 * 1024 * 1024);
        assert!(selected.replication_info.is_empty());
        assert!(selected.tier_stats.is_none());
        assert!(selected.unknown_tier_stats.is_none());
    }

    fn usage_snapshots_with_missing_observed_set() -> (DataUsageInfo, DataUsageInfo) {
        let baseline_time = SystemTime::UNIX_EPOCH + Duration::from_secs(10);
        let mut authoritative = data_usage_info_for_test("large-bucket", 510_000, 580_000_000_000, baseline_time);
        authoritative.scanner_epoch = Some(4);
        authoritative.scanner_cycle = Some(10);
        authoritative.usage_snapshot_converged = Some(true);

        let mut observed = data_usage_info_for_test("large-bucket", 3_000, 3_000_000_000, baseline_time + Duration::from_secs(1));
        observed.scanner_epoch = Some(4);
        observed.scanner_cycle = Some(11);
        observed.usage_snapshot_complete = false;
        observed.usage_snapshot_partial = true;
        observed.usage_snapshot_converged = Some(false);
        observed.usage_snapshot_authoritative_baseline = Some(authoritative.snapshot_identity());
        observed.usage_snapshot_set_states = vec![
            rustfs_data_usage::DataUsageSnapshotSetState {
                pool_index: 0,
                set_index: 0,
                scanner_epoch: Some(4),
                scanner_cycle: Some(11),
                scan_plan_digest: Some([1; 32]),
                complete: true,
                ..Default::default()
            },
            rustfs_data_usage::DataUsageSnapshotSetState {
                pool_index: 1,
                set_index: 0,
                scan_plan_digest: Some([1; 32]),
                ..Default::default()
            },
        ];
        assert!(
            observed.is_valid_partial_snapshot(),
            "a missing set is valid diagnostic progress, not a bucket total"
        );
        (authoritative, observed)
    }

    #[test]
    fn partial_admin_observation_does_not_replace_totals_with_observation_only_set() {
        let (authoritative, mut observed) = usage_snapshots_with_missing_observed_set();
        let identity = authoritative.snapshot_identity();
        // Pool 1 has cycle/epoch provenance solely from per-bucket companion
        // observations (not from a usable current or retained LKG set snapshot).
        // `observed.buckets_usage` only holds Pool 0's subset and must not
        // overwrite the complete multi-pool authoritative baseline.
        observed.usage_snapshot_set_states[1].scanner_epoch = Some(4);
        observed.usage_snapshot_set_states[1].scanner_cycle = Some(11);
        observed.usage_snapshot_set_states[1].complete = false;
        observed.usage_snapshot_set_states[1].observation_only = true;
        assert!(observed.is_valid_partial_snapshot());

        let (selected, _) = select_admin_data_usage_snapshot(authoritative, true, Some(observed));

        assert_eq!(selected.buckets_usage["large-bucket"].objects_count, 510_000);
        assert_eq!(selected.buckets_usage["large-bucket"].size, 580_000_000_000);
        assert_eq!(selected.objects_total_count, 510_000);
        assert_eq!(selected.objects_total_size, 580_000_000_000);
        assert_eq!(selected.snapshot_identity(), identity);
        assert!(selected.is_complete_bucket_usage_snapshot());
    }

    #[test]
    fn partial_admin_observation_does_not_replace_totals_with_a_missing_set() {
        let (authoritative, observed) = usage_snapshots_with_missing_observed_set();
        let identity = authoritative.snapshot_identity();

        let (selected, _) = select_admin_data_usage_snapshot(authoritative, true, Some(observed));

        assert_eq!(selected.buckets_usage["large-bucket"].objects_count, 510_000);
        assert_eq!(selected.buckets_usage["large-bucket"].size, 580_000_000_000);
        assert_eq!(selected.objects_total_count, 510_000);
        assert_eq!(selected.objects_total_size, 580_000_000_000);
        assert_eq!(
            selected.snapshot_identity(),
            identity,
            "retained counts must not gain a newer timestamp or generation"
        );
        assert!(selected.is_complete_bucket_usage_snapshot());
    }

    #[tokio::test]
    async fn partial_admin_observation_does_not_promote_a_legacy_baseline() {
        let (legacy, observed) = usage_snapshots_with_missing_observed_set();
        let (selected, current_format) = select_admin_data_usage_snapshot(legacy, false, Some(observed));
        let (normalized, _, _) = normalize_loaded_data_usage(selected, current_format).await;

        assert!(normalized.is_valid_partial_snapshot());
        assert!(!normalized.is_complete_bucket_usage_snapshot());
        assert_eq!(normalized.usage_snapshot_converged, Some(false));
        assert_eq!(normalized.objects_total_count, 3_000);
        assert_eq!(normalized.objects_total_size, 3_000_000_000);
    }

    #[test]
    fn partial_admin_observation_accepts_decreases_when_every_set_is_covered() {
        let (authoritative, mut observed) = usage_snapshots_with_missing_observed_set();
        // A compatible retained generation is useful even when it is not a
        // completed scan of the current cycle. A tombstone explicitly removes
        // a set; neither case is the same as an unavailable live set.
        for tombstone in [false, true] {
            observed.usage_snapshot_set_states[1].tombstone = tombstone;
            observed.usage_snapshot_set_states[1].scanner_epoch = (!tombstone).then_some(4);
            observed.usage_snapshot_set_states[1].scanner_cycle = (!tombstone).then_some(10);
            let (selected, _) = select_admin_data_usage_snapshot(authoritative.clone(), true, Some(observed.clone()));

            assert_eq!(selected.objects_total_count, 3_000);
            assert_eq!(selected.objects_total_size, 3_000_000_000);
            assert!(selected.is_valid_partial_snapshot());
            assert!(!selected.is_complete_bucket_usage_snapshot());
            assert_eq!(selected.usage_snapshot_converged, Some(false));
        }
    }

    #[tokio::test]
    #[serial]
    async fn partial_admin_observation_preserves_persisted_totals_across_cache_reload() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let (mut authoritative, mut observed) = usage_snapshots_with_missing_observed_set();
        bind_admin_usage_test_identities(&store, &mut authoritative).await;
        for (bucket, usage) in &mut observed.buckets_usage {
            usage.bucket_incarnation = authoritative.buckets_usage[bucket].bucket_incarnation.clone();
        }
        let primary_bytes = serde_json::to_vec(&authoritative).expect("encode complete usage");
        let observed_bytes = serde_json::to_vec(&observed).expect("encode partial observation");
        save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), primary_bytes.clone())
            .await
            .expect("persist complete usage");
        save_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(), observed_bytes.clone())
            .await
            .expect("persist observation with a missing set");
        clear_usage_memory_cache_for_test().await;
        invalidate_data_usage_snapshot_cache().await;

        for reload in [false, false, true] {
            if reload {
                // Recreate process-local usage state, not an OS process restart.
                clear_usage_memory_cache_for_test().await;
                invalidate_data_usage_snapshot_cache().await;
            }
            let mut displayed = load_admin_data_usage_from_backend_cached(store.clone())
                .await
                .expect("load admin usage through the real snapshot cache");
            apply_bucket_usage_memory_overlay(&mut displayed).await;
            assert_eq!(displayed.objects_total_count, 510_000);
            assert_eq!(displayed.objects_total_size, 580_000_000_000);
            assert_eq!(displayed.bucket_sizes["large-bucket"], 580_000_000_000);
            assert_eq!(displayed.snapshot_identity(), authoritative.snapshot_identity());
        }
        let quota = load_data_usage_from_backend_cached(store.clone())
            .await
            .expect("load quota authority");
        assert_eq!(quota.objects_total_size, 580_000_000_000);
        assert_eq!(
            read_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str())
                .await
                .expect("read primary"),
            primary_bytes
        );
        assert_eq!(
            read_config(store.clone(), DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str())
                .await
                .expect("read diagnostic observation"),
            observed_bytes,
            "admin reads must not rewrite either persisted snapshot"
        );

        let mut reconciled = data_usage_info_for_test("large-bucket", 2, 42, SystemTime::UNIX_EPOCH + Duration::from_secs(12));
        reconciled.scanner_epoch = Some(4);
        reconciled.scanner_cycle = Some(12);
        reconciled.usage_snapshot_converged = Some(true);
        reconciled
            .buckets_usage
            .get_mut("large-bucket")
            .expect("reconciled bucket")
            .bucket_incarnation = authoritative.buckets_usage["large-bucket"].bucket_incarnation.clone();
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&reconciled).expect("encode confirmed deletion"),
        )
        .await
        .expect("persist a later complete scan after deletion");
        invalidate_data_usage_snapshot_cache().await;
        let displayed = load_admin_data_usage_from_backend_cached(store)
            .await
            .expect("load confirmed decrease");
        assert_eq!((displayed.objects_total_count, displayed.objects_total_size), (2, 42));
        assert_eq!(displayed.snapshot_identity(), reconciled.snapshot_identity());
        clear_usage_memory_cache_for_test().await;
        invalidate_data_usage_snapshot_cache().await;
    }

    async fn set_data_usage_snapshot_cache_age_for_test(age: Duration) {
        let mut cache = data_usage_snapshot_cache().write().await;
        let cached = cache.as_mut().expect("the snapshot cache must hold a load");
        cached.loaded_at = tokio::time::Instant::now()
            .checked_sub(age)
            .expect("the monotonic clock must reach back by the requested age");
    }

    async fn install_data_usage_snapshot_cache_for_test(info: DataUsageInfo, age: Duration) {
        let degraded_baseline = info.bucket_sizes.clone();
        *data_usage_snapshot_cache().write().await = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(info, false)),
            last_load_failed: false,
            loaded_at: tokio::time::Instant::now()
                .checked_sub(age)
                .expect("the monotonic clock must reach back by the requested age"),
            degraded_baseline,
        });
    }

    fn clear_unknown_bucket_reload_attempt_for_test() {
        *UNKNOWN_BUCKET_RELOAD_ATTEMPTED_AT
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = None;
    }

    fn usage_snapshot_with_new_bucket(last_update: SystemTime, existing_size: u64) -> DataUsageInfo {
        let mut info = data_usage_info_for_test("existing", 2, existing_size, last_update);
        info.buckets_usage.insert(
            "created-later".to_string(),
            BucketUsageInfo {
                objects_count: 1,
                versions_count: 1,
                size: 1024,
                ..Default::default()
            },
        );
        info.bucket_sizes.insert("created-later".to_string(), 1024);
        info.buckets_count = info.buckets_usage.len() as u64;
        info.calculate_totals();
        info
    }

    fn loaded_usage_for_test(info: DataUsageInfo) -> LoadedUsageBaseline {
        LoadedUsageBaseline {
            degraded_baseline: info.bucket_sizes.clone(),
            info,
            invalid_certification_claim: false,
            observed_unavailable: false,
        }
    }

    // The fail-closed composition the quota checker uses in a distributed deployment.
    async fn fail_closed_lookup_for_test(store: &Arc<ECStore>, bucket: &str) -> Option<u64> {
        match persisted_bucket_usage(Arc::clone(store), bucket).await {
            Some(usage) => Some(usage),
            None => reload_persisted_bucket_usage(Arc::clone(store), bucket).await,
        }
    }

    async fn cached_bucket_size_for_test(bucket: &str) -> Option<u64> {
        data_usage_snapshot_cache()
            .read()
            .await
            .as_ref()
            .and_then(|cached| cached.snapshot.as_ref())
            .and_then(|snapshot| snapshot.info.buckets_usage.get(bucket))
            .map(|usage| usage.size)
    }

    #[tokio::test]
    #[serial]
    async fn unknown_bucket_lookup_reloads_a_snapshot_another_node_published() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let before = data_usage_info_for_test("existing", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(1));
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&before).expect("encode usage"),
        )
        .await
        .expect("persist usage that predates the new bucket");
        invalidate_data_usage_snapshot_cache().await;
        clear_unknown_bucket_reload_attempt_for_test();
        assert_eq!(fail_closed_lookup_for_test(&store, "existing").await, Some(10));

        // The scanner leader on another node publishes a snapshot covering the
        // new bucket. Its save does not invalidate this process's cache.
        let after = usage_snapshot_with_new_bucket(SystemTime::UNIX_EPOCH + Duration::from_secs(2), 20);
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&after).expect("encode usage"),
        )
        .await
        .expect("persist the later snapshot");

        // A fresh copy is reused even for an unknown bucket, which bounds reloads.
        set_data_usage_snapshot_cache_age_for_test(Duration::ZERO).await;
        assert_eq!(fail_closed_lookup_for_test(&store, "created-later").await, None);

        set_data_usage_snapshot_cache_age_for_test(Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS)).await;
        assert_eq!(
            fail_closed_lookup_for_test(&store, "existing").await,
            Some(10),
            "a bucket the cached copy covers keeps the cached value for the full TTL"
        );
        assert_eq!(
            persisted_bucket_usage(store.clone(), "created-later").await,
            None,
            "a reporting lookup never reloads early"
        );
        assert_eq!(
            fail_closed_lookup_for_test(&store, "created-later").await,
            Some(1024),
            "an unknown bucket must reload an aged copy instead of waiting out the TTL"
        );
        assert_eq!(persisted_bucket_usage(store, "existing").await, Some(20));
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn degraded_baseline_bucket_lookup_does_not_reload_the_snapshot() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let mut incomplete = data_usage_info_for_test("legacy", 1, 7, SystemTime::UNIX_EPOCH + Duration::from_secs(1));
        incomplete.usage_snapshot_complete = false;
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&incomplete).expect("encode usage"),
        )
        .await
        .expect("persist an incomplete snapshot");
        invalidate_data_usage_snapshot_cache().await;
        clear_unknown_bucket_reload_attempt_for_test();
        assert_eq!(fail_closed_lookup_for_test(&store, "legacy").await, None);
        assert_eq!(lookup_degraded_bucket_usage_baseline(store.clone(), "legacy").await, Some(7));

        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&data_usage_info_for_test("legacy", 2, 9, SystemTime::UNIX_EPOCH + Duration::from_secs(2)))
                .expect("encode usage"),
        )
        .await
        .expect("persist the later complete snapshot");
        set_data_usage_snapshot_cache_age_for_test(Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS)).await;
        assert_eq!(fail_closed_lookup_for_test(&store, "legacy").await, None);
        assert_eq!(
            lookup_degraded_bucket_usage_baseline(store, "legacy").await,
            Some(7),
            "a bucket the degraded baseline covers must not reload the snapshot early"
        );
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn early_reload_keeps_the_cached_snapshot_when_the_backend_read_fails() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let current = data_usage_info_for_test("existing", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&current).expect("encode usage"),
        )
        .await
        .expect("persist the current snapshot");
        invalidate_data_usage_snapshot_cache().await;
        clear_unknown_bucket_reload_attempt_for_test();
        assert_eq!(fail_closed_lookup_for_test(&store, "existing").await, Some(10));

        // The primary becomes unreadable and there is no backup.
        save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), b"not a usage snapshot".to_vec())
            .await
            .expect("corrupt the primary snapshot");
        set_data_usage_snapshot_cache_age_for_test(Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS)).await;
        assert_eq!(fail_closed_lookup_for_test(&store, "unknown").await, None);
        let cached = load_data_usage_from_backend_cached(store)
            .await
            .expect("a failed early reload must keep the cached snapshot");
        assert_eq!(cached.buckets_usage.get("existing").map(|usage| usage.size), Some(10));
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn early_reload_keeps_the_cached_snapshot_when_the_backend_regresses_to_an_older_backup() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let current = data_usage_info_for_test("existing", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&current).expect("encode usage"),
        )
        .await
        .expect("persist the current snapshot");
        invalidate_data_usage_snapshot_cache().await;
        clear_unknown_bucket_reload_attempt_for_test();
        assert_eq!(fail_closed_lookup_for_test(&store, "existing").await, Some(10));

        // The primary becomes unreadable and the loader falls back to an older
        // backup that would otherwise expose the unknown bucket.
        save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), b"not a usage snapshot".to_vec())
            .await
            .expect("corrupt the primary snapshot");
        let older = usage_snapshot_with_new_bucket(SystemTime::UNIX_EPOCH + Duration::from_secs(1), 5);
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
            serde_json::to_vec(&older).expect("encode usage"),
        )
        .await
        .expect("persist an older backup snapshot");
        set_data_usage_snapshot_cache_age_for_test(Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS)).await;
        assert_eq!(
            fail_closed_lookup_for_test(&store, "created-later").await,
            None,
            "an older snapshot must not replace the cached one"
        );
        let cached = load_data_usage_from_backend_cached(store)
            .await
            .expect("an older early reload must keep the cached snapshot");
        assert_eq!(cached.buckets_usage.get("existing").map(|usage| usage.size), Some(10));
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn early_reload_rejects_a_snapshot_without_last_update() {
        // With both the primary and the `.bkp` copy missing, the loader returns
        // an empty snapshot without `last_update`. Installing it over a good
        // copy would make every bucket unknown and fail snapshot-protocol
        // admission closed.
        let cached = data_usage_info_for_test("existing", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        install_data_usage_snapshot_cache_for_test(cached, Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS)).await;
        clear_unknown_bucket_reload_attempt_for_test();

        assert!(
            !reload_snapshot_for_unknown_bucket("created-later", || async {
                Ok(loaded_usage_for_test(DataUsageInfo::default()))
            })
            .await
        );
        assert_eq!(
            cached_bucket_size_for_test("existing").await,
            Some(10),
            "a snapshot without last_update must not replace a dated one"
        );
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn early_reload_accepts_a_snapshot_with_the_same_last_update() {
        let last_update = SystemTime::UNIX_EPOCH + Duration::from_secs(2);
        let cached = data_usage_info_for_test("existing", 1, 10, last_update);
        install_data_usage_snapshot_cache_for_test(cached, Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS)).await;
        clear_unknown_bucket_reload_attempt_for_test();

        let same_age = usage_snapshot_with_new_bucket(last_update, 10);
        assert!(reload_snapshot_for_unknown_bucket("created-later", || async { Ok(loaded_usage_for_test(same_age)) }).await);
        assert_eq!(
            cached_bucket_size_for_test("created-later").await,
            Some(1024),
            "a snapshot as recent as the cached one must be accepted"
        );
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn early_reload_attempts_are_spaced_whatever_their_outcome() {
        let refresh_age = Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS);
        let cached = data_usage_info_for_test("existing", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        install_data_usage_snapshot_cache_for_test(cached, refresh_age).await;
        clear_unknown_bucket_reload_attempt_for_test();
        let loads = AtomicUsize::new(0);

        assert!(
            !reload_snapshot_for_unknown_bucket("created-later", || async {
                loads.fetch_add(1, Ordering::SeqCst);
                Err(Error::ErasureReadQuorum)
            })
            .await
        );
        assert_eq!(cached_bucket_size_for_test("existing").await, Some(10));

        let newer = usage_snapshot_with_new_bucket(SystemTime::UNIX_EPOCH + Duration::from_secs(3), 20);
        assert!(
            !reload_snapshot_for_unknown_bucket("created-later", || async {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok(loaded_usage_for_test(newer.clone()))
            })
            .await
        );
        assert_eq!(loads.load(Ordering::SeqCst), 1, "a failed attempt must still space the next one");

        *UNKNOWN_BUCKET_RELOAD_ATTEMPTED_AT
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = tokio::time::Instant::now().checked_sub(refresh_age);
        assert!(
            reload_snapshot_for_unknown_bucket("created-later", || async {
                loads.fetch_add(1, Ordering::SeqCst);
                Ok(loaded_usage_for_test(newer.clone()))
            })
            .await
        );
        assert_eq!(loads.load(Ordering::SeqCst), 2);
        assert_eq!(cached_bucket_size_for_test("created-later").await, Some(1024));
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn concurrent_unknown_and_known_lookups_load_the_snapshot_once() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;

        // Nothing is persisted, so any real backend load would replace the
        // installed snapshot with an empty one and fail the final assertions.
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let cached = data_usage_info_for_test("existing", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        install_data_usage_snapshot_cache_for_test(cached, Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS)).await;
        clear_unknown_bucket_reload_attempt_for_test();
        let loads = Arc::new(AtomicUsize::new(0));
        let newer = usage_snapshot_with_new_bucket(SystemTime::UNIX_EPOCH + Duration::from_secs(3), 10);

        let start = Arc::new(tokio::sync::Barrier::new(16));
        let mut unknown_lookups = Vec::new();
        let mut known_lookups = Vec::new();
        for _ in 0..8 {
            let (unknown_start, loads, newer) = (Arc::clone(&start), Arc::clone(&loads), newer.clone());
            unknown_lookups.push(tokio::spawn(async move {
                unknown_start.wait().await;
                reload_snapshot_for_unknown_bucket("created-later", move || async move {
                    loads.fetch_add(1, Ordering::SeqCst);
                    // Hold the refresh lock long enough for the other lookups to queue.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    Ok(loaded_usage_for_test(newer))
                })
                .await
            }));
            let (known_start, store) = (Arc::clone(&start), Arc::clone(&store));
            known_lookups.push(tokio::spawn(async move {
                known_start.wait().await;
                fail_closed_lookup_for_test(&store, "existing").await
            }));
        }
        for lookup in unknown_lookups {
            lookup.await.expect("unknown-bucket lookup task");
        }
        for lookup in known_lookups {
            assert_eq!(lookup.await.expect("known-bucket lookup task"), Some(10));
        }
        assert_eq!(loads.load(Ordering::SeqCst), 1, "concurrent lookups must share one backend load");
        assert_eq!(persisted_bucket_usage(store, "created-later").await, Some(1024));
        clear_unknown_bucket_reload_attempt_for_test();
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    async fn authoritative_save_cleanup_removes_observed_snapshot_best_effort() {
        let store = UsageCasStore::default();
        let authoritative = data_usage_info_for_test("bucket", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        let stale_observed = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
            scanner_epoch: Some(4),
            scanner_cycle: Some(10),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(false),
            ..Default::default()
        };
        store.state.lock().await.observed_object =
            Some((serde_json::to_vec(&stale_observed).expect("observed snapshot should encode"), 1));

        cleanup_observed_data_usage_after_authoritative_save(&store, &authoritative).await;
        assert!(store.state.lock().await.observed_object.is_none());

        cleanup_observed_data_usage_after_authoritative_save(&store, &authoritative).await;
        assert!(store.state.lock().await.observed_object.is_none());

        let newer_observed = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(3)),
            scanner_epoch: Some(4),
            scanner_cycle: Some(11),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(false),
            usage_snapshot_authoritative_baseline: Some(authoritative.snapshot_identity()),
            ..Default::default()
        };
        store.state.lock().await.observed_object =
            Some((serde_json::to_vec(&newer_observed).expect("observed snapshot should encode"), 2));

        cleanup_observed_data_usage_after_authoritative_save(&store, &authoritative).await;
        assert!(store.state.lock().await.observed_object.is_some());
    }

    #[test]
    #[serial]
    fn cached_snapshot_failure_is_reused_until_ttl_expires() {
        let loaded_at = tokio::time::Instant::now();
        let mut cache = None;
        let refresh_generation = data_usage_snapshot_generation();

        let first = cache_data_usage_snapshot_result(
            &mut cache,
            Err(Error::ErasureReadQuorum),
            loaded_at,
            refresh_generation,
            data_usage_snapshot_generation(),
            UsageSnapshot::clone_info,
        )
        .expect("an uninterrupted refresh should populate the cache");
        assert!(matches!(first, Err(Error::ErasureReadQuorum)));

        let cached = fresh_cached_data_usage_snapshot(
            &cache,
            loaded_at + Duration::from_secs(1),
            Duration::from_secs(30),
            UsageSnapshot::clone_info,
        )
        .expect("the failed load must remain cached within the TTL");
        assert!(cached.is_err());

        assert!(
            fresh_cached_data_usage_snapshot(
                &cache,
                loaded_at + Duration::from_secs(30),
                Duration::from_secs(30),
                UsageSnapshot::clone_info
            )
            .is_none()
        );
    }

    #[test]
    #[serial]
    fn cached_snapshot_success_is_reused_until_ttl_expires() {
        let loaded_at = tokio::time::Instant::now();
        let expected = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH);
        let mut cache = None;
        let refresh_generation = data_usage_snapshot_generation();

        let first = cache_data_usage_snapshot_result(
            &mut cache,
            Ok(LoadedUsageBaseline {
                info: expected,
                degraded_baseline: HashMap::new(),
                invalid_certification_claim: false,
                observed_unavailable: false,
            }),
            loaded_at,
            refresh_generation,
            data_usage_snapshot_generation(),
            UsageSnapshot::clone_info,
        )
        .expect("an uninterrupted refresh should populate the cache")
        .expect("successful load must be returned");
        assert_snapshot_bucket(&first, "bucket");

        let cached = fresh_cached_data_usage_snapshot(
            &cache,
            loaded_at + Duration::from_secs(1),
            Duration::from_secs(30),
            UsageSnapshot::clone_info,
        )
        .expect("successful load must remain cached within the TTL")
        .expect("cached success must remain successful");
        assert_snapshot_bucket(&cached, "bucket");
    }

    #[test]
    fn admin_cached_snapshot_uses_short_ttl_for_complete_and_unconverged_views() {
        let loaded_at = tokio::time::Instant::now();

        let mut complete_converged = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH);
        complete_converged.usage_snapshot_converged = Some(true);
        let converged_cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(complete_converged, false)),
            last_load_failed: false,
            loaded_at,
            degraded_baseline: HashMap::new(),
        });
        assert_eq!(
            admin_data_usage_cache_ttl(converged_cache.as_ref().expect("converged cache")),
            Duration::from_secs(ADMIN_DATA_USAGE_CACHE_TTL_SECS)
        );
        let hit = fresh_cached_admin_data_usage_snapshot(
            &converged_cache,
            loaded_at + Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS),
            UsageSnapshot::clone_info,
        )
        .expect("complete converged admin snapshot must remain cached for 2s")
        .expect("cached snapshot must succeed");
        assert_snapshot_bucket(&hit, "bucket");
        assert!(
            fresh_cached_admin_data_usage_snapshot(
                &converged_cache,
                loaded_at + Duration::from_secs(ADMIN_DATA_USAGE_CACHE_TTL_SECS),
                UsageSnapshot::clone_info,
            )
            .is_none(),
            "complete converged admin snapshot must expire after ADMIN_DATA_USAGE_CACHE_TTL_SECS"
        );

        for converged_flag in [Some(false), None] {
            let mut unconverged = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH);
            unconverged.usage_snapshot_converged = converged_flag;
            let cache = Some(CachedDataUsageSnapshot {
                snapshot: Some(UsageSnapshot::new(unconverged, false)),
                last_load_failed: false,
                loaded_at,
                degraded_baseline: HashMap::new(),
            });
            assert_eq!(
                admin_data_usage_cache_ttl(cache.as_ref().expect("unconverged cache")),
                Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS)
            );
            assert!(
                fresh_cached_admin_data_usage_snapshot(
                    &cache,
                    loaded_at + Duration::from_millis(500),
                    UsageSnapshot::clone_info,
                )
                .is_some(),
                "unconverged admin snapshot must stay cached within 1s"
            );
            assert!(
                fresh_cached_admin_data_usage_snapshot(
                    &cache,
                    loaded_at + Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS),
                    UsageSnapshot::clone_info,
                )
                .is_none(),
                "unconverged admin snapshot must expire after 1s"
            );
        }

        let mut incomplete = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH);
        incomplete.usage_snapshot_complete = false;
        incomplete.usage_snapshot_partial = true;
        incomplete.usage_snapshot_converged = Some(true);
        let incomplete_cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(incomplete, false)),
            last_load_failed: false,
            loaded_at,
            degraded_baseline: HashMap::new(),
        });
        assert_eq!(
            admin_data_usage_cache_ttl(incomplete_cache.as_ref().expect("incomplete cache")),
            Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS)
        );
        assert!(
            fresh_cached_admin_data_usage_snapshot(
                &incomplete_cache,
                loaded_at + Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS),
                UsageSnapshot::clone_info,
            )
            .is_none()
        );

        let failed_cache = Some(CachedDataUsageSnapshot {
            snapshot: None,
            last_load_failed: true,
            loaded_at,
            degraded_baseline: HashMap::new(),
        });
        assert_eq!(
            admin_data_usage_cache_ttl(failed_cache.as_ref().expect("failed cache")),
            Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS)
        );
        assert!(
            fresh_cached_admin_data_usage_snapshot(
                &failed_cache,
                loaded_at + Duration::from_millis(500),
                UsageSnapshot::clone_info,
            )
            .expect("failed admin load stays negatively cached within 1s")
            .is_err()
        );
        assert!(
            fresh_cached_admin_data_usage_snapshot(
                &failed_cache,
                loaded_at + Duration::from_secs(ADMIN_DATA_USAGE_UNCONVERGED_CACHE_TTL_SECS),
                UsageSnapshot::clone_info,
            )
            .is_none()
        );
    }

    #[tokio::test]
    #[serial]
    async fn expired_usage_snapshot_refresh_keeps_newer_counts_over_an_older_backup() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let mut current = usage_snapshot_with_new_bucket(SystemTime::UNIX_EPOCH + Duration::from_secs(2), 100);
        current.scanner_epoch = Some(4);
        current.scanner_cycle = Some(11);
        current.usage_snapshot_converged = Some(true);
        let mut backup = data_usage_info_for_test("existing", 1, 5, SystemTime::UNIX_EPOCH + Duration::from_secs(1));
        backup.scanner_epoch = Some(4);
        backup.scanner_cycle = Some(10);
        backup.usage_snapshot_converged = Some(true);
        bind_admin_usage_test_identities(&store, &mut current).await;
        backup
            .buckets_usage
            .get_mut("existing")
            .expect("backup bucket")
            .bucket_incarnation = current.buckets_usage["existing"].bucket_incarnation.clone();
        for (path, info) in [
            (DATA_USAGE_OBJ_NAME_PATH.as_str(), &current),
            (DATA_USAGE_OBJ_BACKUP_PATH.as_str(), &backup),
        ] {
            save_config(store.clone(), path, serde_json::to_vec(info).expect("encode usage snapshot"))
                .await
                .expect("persist initial usage snapshot");
        }
        invalidate_data_usage_snapshot_cache().await;
        for loaded in [
            load_data_usage_from_backend_cached(store.clone()).await,
            load_admin_data_usage_from_backend_cached(store.clone()).await,
        ] {
            assert_eq!(loaded.expect("prime usage cache"), current);
        }

        // Bucket cleanup can reduce usage without advancing the scanner
        // position. Only its publication timestamp advances.
        let mut after_delete = data_usage_info_for_test("existing", 1, 3, SystemTime::UNIX_EPOCH + Duration::from_secs(3));
        after_delete.scanner_epoch = current.scanner_epoch;
        after_delete.scanner_cycle = current.scanner_cycle;
        after_delete.usage_snapshot_converged = Some(true);
        after_delete
            .buckets_usage
            .get_mut("existing")
            .expect("post-delete bucket")
            .bucket_incarnation = current.buckets_usage["existing"].bucket_incarnation.clone();
        let mut stale_observation =
            data_usage_info_for_test("retired-incarnation", 99, 999, SystemTime::UNIX_EPOCH + Duration::from_secs(4));
        stale_observation.scanner_epoch = Some(4);
        stale_observation.scanner_cycle = Some(12);
        stale_observation.usage_snapshot_converged = Some(false);
        stale_observation.usage_snapshot_authoritative_baseline = Some(backup.snapshot_identity());
        assert!(observed_data_usage_is_newer(&stale_observation, &backup));
        assert!(!observed_data_usage_is_newer(&stale_observation, &current));
        save_config(
            store.clone(),
            DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&stale_observation).expect("encode observation of an older namespace"),
        )
        .await
        .expect("persist an observation anchored to the old backup");
        for (payload, expected) in [
            (b"not a usage snapshot".to_vec(), &current),
            (serde_json::to_vec(&after_delete).expect("encode post-delete usage"), &after_delete),
        ] {
            save_config(store.clone(), DATA_USAGE_OBJ_NAME_PATH.as_str(), payload)
                .await
                .expect("replace primary usage snapshot");
            for cache in [data_usage_snapshot_cache(), admin_data_usage_snapshot_cache()] {
                cache
                    .write()
                    .await
                    .as_mut()
                    .expect("usage cache should be populated")
                    .loaded_at = tokio::time::Instant::now() - Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
            }
            for loaded in [
                load_data_usage_from_backend_cached(store.clone()).await,
                load_admin_data_usage_from_backend_cached(store.clone()).await,
            ] {
                assert_eq!(loaded.expect("refresh an expired usage cache"), *expected);
            }
            assert!(
                !data_usage_snapshot_cache()
                    .read()
                    .await
                    .as_ref()
                    .expect("quota cache should remain populated")
                    .degraded_baseline
                    .contains_key("retired-incarnation"),
                "a newer observation anchored to an older namespace must not backfill ghost usage"
            );
        }
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn expired_admin_usage_refresh_orders_observations_by_generation_before_time() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let mut authoritative = data_usage_info_for_test("bucket", 1, 10, SystemTime::UNIX_EPOCH + Duration::from_secs(100));
        authoritative.scanner_epoch = Some(7);
        authoritative.scanner_cycle = Some(10);
        authoritative.usage_snapshot_converged = Some(true);
        bind_admin_usage_test_identities(&store, &mut authoritative).await;
        save_config(
            store.clone(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&authoritative).expect("encode authoritative usage"),
        )
        .await
        .expect("persist the common authoritative baseline");
        let observation = |epoch, cycle, seconds, objects, size| {
            let mut info =
                data_usage_info_for_test("bucket", objects, size, SystemTime::UNIX_EPOCH + Duration::from_secs(seconds));
            info.scanner_epoch = Some(epoch);
            info.scanner_cycle = Some(cycle);
            info.usage_snapshot_converged = Some(false);
            info.usage_snapshot_authoritative_baseline = Some(authoritative.snapshot_identity());
            info.buckets_usage
                .get_mut("bucket")
                .expect("observed bucket")
                .bucket_incarnation = authoritative.buckets_usage["bucket"].bucket_incarnation.clone();
            info
        };
        let first = observation(7, 11, 200, 11, 1_100);
        let newer_cycle = observation(7, 12, 150, 12, 1_200);
        let older_cycle = observation(7, 11, 300, 99, 9_900);
        let newer_epoch = observation(8, 1, 50, 1, 100);
        invalidate_data_usage_snapshot_cache().await;

        for (observed, expected) in [
            (&first, &first),
            (&newer_cycle, &newer_cycle),
            (&older_cycle, &newer_cycle),
            (&newer_epoch, &newer_epoch),
        ] {
            assert!(
                observed_data_usage_is_newer(observed, &authoritative),
                "the persisted observation must pass the real loader's selection gate"
            );
            save_config(
                store.clone(),
                DATA_USAGE_OBSERVED_OBJ_NAME_PATH.as_str(),
                serde_json::to_vec(observed).expect("encode scanner observation"),
            )
            .await
            .expect("persist scanner observation");
            if let Some(cached) = admin_data_usage_snapshot_cache().write().await.as_mut() {
                cached.loaded_at = tokio::time::Instant::now() - Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
            }
            let loaded = load_admin_data_usage_from_backend_cached(store.clone())
                .await
                .expect("refresh admin usage through the real backend loader");
            assert_eq!(
                &loaded,
                expected,
                "same-baseline observation ordering must follow epoch/cycle before wall clock: incoming={:?}",
                observed.snapshot_identity()
            );
        }
        invalidate_data_usage_snapshot_cache().await;
    }

    #[test]
    fn expired_usage_snapshot_refresh_accepts_new_authority_over_a_later_old_observation() {
        let loaded_at = tokio::time::Instant::now();
        let baseline = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH + Duration::from_secs(1));
        let mut observed = data_usage_info_for_test("bucket", 5, 60, SystemTime::UNIX_EPOCH + Duration::from_secs(4));
        observed.usage_snapshot_converged = Some(false);
        observed.usage_snapshot_authoritative_baseline = Some(baseline.snapshot_identity());
        let mut cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(observed, false)),
            last_load_failed: false,
            loaded_at,
            degraded_baseline: HashMap::new(),
        });
        let after_delete = data_usage_info_for_test("bucket", 1, 7, SystemTime::UNIX_EPOCH + Duration::from_secs(3));
        let refreshed = cache_data_usage_snapshot_result(
            &mut cache,
            Ok(loaded_usage_for_test(after_delete.clone())),
            loaded_at,
            1,
            1,
            UsageSnapshot::clone_info,
        )
        .expect("matching refresh generation")
        .expect("a newer authority must retire observations of its predecessor");
        assert_eq!(refreshed, after_delete);
    }

    #[test]
    fn expired_usage_snapshot_refresh_orders_lineage_by_epoch_cycle_then_time() {
        let loaded_at = tokio::time::Instant::now();
        for (cached_position, loaded_position, loaded_time, accept) in [
            ((Some(2), Some(10)), (Some(1), Some(99)), 110, false),
            ((Some(2), Some(10)), (Some(2), Some(9)), 110, false),
            ((Some(2), Some(10)), (Some(3), Some(1)), 90, true),
            ((Some(2), Some(10)), (Some(2), Some(11)), 90, true),
            ((Some(2), Some(10)), (Some(2), Some(10)), 110, true),
            ((Some(3), None), (Some(2), Some(10)), 110, false),
            ((Some(2), Some(10)), (Some(3), None), 90, true),
            ((None, None), (None, None), 110, true),
            ((None, None), (None, None), 90, false),
        ] {
            let mut previous = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH + Duration::from_secs(100));
            (previous.scanner_epoch, previous.scanner_cycle) = cached_position;
            let mut loaded = data_usage_info_for_test("bucket", 1, 7, SystemTime::UNIX_EPOCH + Duration::from_secs(loaded_time));
            (loaded.scanner_epoch, loaded.scanner_cycle) = loaded_position;
            let expected = if accept { &loaded } else { &previous };
            let mut cache = Some(CachedDataUsageSnapshot {
                snapshot: Some(UsageSnapshot::new(previous.clone(), false)),
                last_load_failed: false,
                loaded_at,
                degraded_baseline: HashMap::new(),
            });
            let refreshed = cache_data_usage_snapshot_result(
                &mut cache,
                Ok(loaded_usage_for_test(loaded.clone())),
                loaded_at,
                1,
                1,
                UsageSnapshot::clone_info,
            )
            .expect("matching refresh generation")
            .expect("a valid usage snapshot remains available");
            assert_eq!(
                &refreshed, expected,
                "lineage ordering must match scanner publication: cached={cached_position:?}, loaded={loaded_position:?}, loaded_time={loaded_time}"
            );
        }
    }

    #[test]
    fn expired_usage_snapshot_refresh_preserves_rejection_backoff_and_baseline() {
        let loaded_at = tokio::time::Instant::now();
        let expected = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        let mut cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(expected.clone(), false)),
            last_load_failed: false,
            loaded_at,
            degraded_baseline: HashMap::from([("bucket".to_string(), 42)]),
        });
        let refreshed_at = loaded_at + Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
        let refreshed = cache_data_usage_snapshot_result(
            &mut cache,
            Ok(loaded_usage_for_test(data_usage_info_for_test("bucket", 1, 7, SystemTime::UNIX_EPOCH))),
            refreshed_at,
            1,
            1,
            UsageSnapshot::clone_info,
        )
        .expect("matching refresh generation")
        .expect("the newer cached snapshot remains available");
        assert_eq!(refreshed, expected);
        let retained = cache.as_ref().expect("cache should remain populated");
        assert_eq!(retained.degraded_baseline.get("bucket"), Some(&42));
        assert_eq!(retained.loaded_at, refreshed_at, "an older fallback must retain the TTL backoff");

        let result = cache_data_usage_snapshot_result(
            &mut cache,
            Err(Error::ErasureReadQuorum),
            refreshed_at,
            1,
            1,
            UsageSnapshot::clone_info,
        )
        .expect("matching refresh generation");
        assert!(matches!(result, Err(Error::ErasureReadQuorum)));
        let failed = cache.as_ref().expect("negative cache should be populated");
        assert!(failed.last_load_failed);
        assert_eq!(
            failed.snapshot.as_ref().map(|snapshot| &snapshot.info),
            Some(&expected),
            "failure must retain the last good ordering proof"
        );
    }

    #[test]
    fn expired_usage_snapshot_refresh_accepts_clock_recovery() {
        let loaded_at = tokio::time::Instant::now();
        let now = SystemTime::now();
        let future = now + rustfs_data_usage::USAGE_LAST_UPDATE_FUTURE_TOLERANCE + Duration::from_secs(60);
        let mut cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(data_usage_info_for_test("bucket", 3, 42, future), false)),
            last_load_failed: false,
            loaded_at,
            degraded_baseline: HashMap::new(),
        });
        let recovered = data_usage_info_for_test("bucket", 1, 7, now);
        let refreshed = cache_data_usage_snapshot_result(
            &mut cache,
            Ok(loaded_usage_for_test(recovered.clone())),
            loaded_at,
            1,
            1,
            UsageSnapshot::clone_info,
        )
        .expect("matching refresh generation")
        .expect("a clock recovery snapshot must not be frozen behind an untrusted timestamp");
        assert_eq!(refreshed, recovered);
    }

    #[test]
    fn expired_usage_snapshot_refresh_keeps_last_good_lineage_across_a_failed_load() {
        let loaded_at = tokio::time::Instant::now();
        let current = data_usage_info_for_test("bucket", 3, 42, SystemTime::UNIX_EPOCH + Duration::from_secs(2));
        let mut cache = None;
        let first = cache_data_usage_snapshot_result(
            &mut cache,
            Ok(loaded_usage_for_test(current.clone())),
            loaded_at,
            1,
            1,
            UsageSnapshot::clone_info,
        )
        .expect("matching refresh generation")
        .expect("prime the last successful snapshot");
        assert_eq!(first, current);

        let failed_at = loaded_at + Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
        let failure = cache_data_usage_snapshot_result(
            &mut cache,
            Err(Error::ErasureReadQuorum),
            failed_at,
            1,
            1,
            UsageSnapshot::clone_info,
        )
        .expect("matching refresh generation");
        assert!(matches!(failure, Err(Error::ErasureReadQuorum)));
        assert!(
            fresh_cached_data_usage_snapshot(
                &cache,
                failed_at + Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS),
                Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS),
                |_| panic!("a failed load must not serve its retained snapshot as a success"),
            )
            .expect("the failed load remains inside its negative TTL")
            .is_err()
        );
        assert!(
            !unknown_bucket_reload_due(
                &cache,
                "unknown",
                failed_at + Duration::from_secs(DATA_USAGE_UNKNOWN_BUCKET_REFRESH_SECS),
            ),
            "an unknown bucket must not bypass the failed load's TTL"
        );

        let recovered_at = failed_at + Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS);
        let recovered = cache_data_usage_snapshot_result(
            &mut cache,
            Ok(loaded_usage_for_test(data_usage_info_for_test("bucket", 1, 7, SystemTime::UNIX_EPOCH))),
            recovered_at,
            1,
            1,
            UsageSnapshot::clone_info,
        )
        .expect("matching refresh generation")
        .expect("a readable older backup must preserve the last good lineage");
        assert_eq!(recovered, current);
        assert_eq!(
            cache.as_ref().expect("recovered cache").degraded_baseline.get("bucket"),
            Some(&42),
            "a failed load must not erase the baseline's ordering proof"
        );
        assert_eq!(
            fresh_cached_data_usage_snapshot(&cache, recovered_at, Duration::from_secs(DATA_USAGE_CACHE_TTL_SECS), |snapshot| {
                snapshot.info.objects_total_size
            },)
            .expect("the recovered load starts a fresh TTL")
            .expect("the last successful snapshot is available again"),
            42
        );
    }

    #[test]
    #[serial]
    fn unavailable_observed_read_keeps_previous_baseline_coverage() {
        let loaded_at = tokio::time::Instant::now();
        let refresh_generation = data_usage_snapshot_generation();
        let mut cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(
                data_usage_info_for_test("bucket", 1, 42, SystemTime::UNIX_EPOCH),
                false,
            )),
            last_load_failed: false,
            loaded_at,
            degraded_baseline: HashMap::from([("observed-only".to_string(), 7_u64), ("covered".to_string(), 1)]),
        });

        cache_data_usage_snapshot_result(
            &mut cache,
            Ok(LoadedUsageBaseline {
                info: data_usage_info_for_test("bucket", 1, 42, SystemTime::UNIX_EPOCH),
                degraded_baseline: HashMap::from([("covered".to_string(), 2_u64)]),
                invalid_certification_claim: false,
                observed_unavailable: true,
            }),
            loaded_at,
            refresh_generation,
            data_usage_snapshot_generation(),
            UsageSnapshot::clone_info,
        )
        .expect("an uninterrupted refresh should populate the cache")
        .expect("successful load must be returned");

        let baseline = &cache.as_ref().expect("cache must be populated").degraded_baseline;
        // The bucket only the (now unreadable) observed snapshot covered must
        // survive the refresh; the freshly loaded value wins where it exists.
        assert_eq!(baseline.get("observed-only"), Some(&7));
        assert_eq!(baseline.get("covered"), Some(&2));
    }

    #[test]
    #[serial]
    fn cache_invalidation_during_refresh_prevents_stale_snapshot_resurrection() {
        let loaded_at = tokio::time::Instant::now();
        let refresh_generation = data_usage_snapshot_generation();
        let mut cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(
                data_usage_info_for_test("stale", 1, 42, SystemTime::UNIX_EPOCH),
                false,
            )),
            last_load_failed: false,
            loaded_at,
            degraded_baseline: HashMap::new(),
        });
        clear_data_usage_snapshot_cache(&mut cache);

        let stale_result = cache_data_usage_snapshot_result(
            &mut cache,
            Ok(LoadedUsageBaseline {
                info: data_usage_info_for_test("stale", 1, 42, SystemTime::UNIX_EPOCH),
                degraded_baseline: HashMap::new(),
                invalid_certification_claim: false,
                observed_unavailable: false,
            }),
            loaded_at,
            refresh_generation,
            data_usage_snapshot_generation(),
            UsageSnapshot::clone_info,
        );

        assert!(stale_result.is_none());
        assert!(
            cache.is_none(),
            "an in-flight load must not repopulate a cache invalidated after it started"
        );
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_ok_is_used_without_backup_read() {
        let backup_read = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let backup_read_probe = Arc::clone(&backup_read);

        let info = resolve_loaded_snapshot(Ok(snapshot_bytes("primary-bucket")), async move {
            backup_read_probe.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(snapshot_bytes("backup-bucket"))
        })
        .await
        .expect("healthy primary snapshot must load");

        assert_snapshot_bucket(&info, "primary-bucket");
        assert!(
            !backup_read.load(std::sync::atomic::Ordering::SeqCst),
            "backup must not be read when the primary parses"
        );
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_corrupt_falls_back_to_backup() {
        let (info, source) =
            resolve_loaded_snapshot_with_source(Ok(b"{not json".to_vec()), async { Ok(snapshot_bytes("backup-bucket")) })
                .await
                .expect("backup snapshot must be served when the primary is corrupt");

        assert_snapshot_bucket(&info, "backup-bucket");
        assert_eq!(source, UsageSnapshotSource::Backup);
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_corrupt_backup_corrupt_is_error() {
        let err = resolve_loaded_snapshot(Ok(b"{not json".to_vec()), async { Ok(b"also not json".to_vec()) })
            .await
            .expect_err("two corrupt snapshots must not produce stats");
        assert!(err.to_string().contains("deserialize"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn corrupt_primary_is_not_hidden_by_a_transient_backup_failure() {
        let error = resolve_loaded_snapshot(Ok(b"broken".to_vec()), async { Err(Error::ErasureReadQuorum) })
            .await
            .expect_err("corrupt authoritative metadata");
        assert!(!error.is_transient_read_failure());
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_corrupt_backup_missing_is_error() {
        let err = resolve_loaded_snapshot(Ok(b"{not json".to_vec()), async { Err(Error::ConfigNotFound) })
            .await
            .expect_err("a corrupt primary without a backup must not produce stats");
        assert!(err.to_string().contains("deserialize"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_empty_backup_missing_is_error() {
        let err = resolve_loaded_snapshot(Ok(Vec::new()), async { Err(Error::ConfigNotFound) })
            .await
            .expect_err("an empty primary object is corrupt, not an absent snapshot");
        assert!(err.to_string().contains("deserialize"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_read_error_falls_back_to_backup() {
        let info = resolve_loaded_snapshot(Err(Error::ErasureReadQuorum), async { Ok(snapshot_bytes("backup-bucket")) })
            .await
            .expect("backup snapshot must be served when the primary read fails");

        assert_snapshot_bucket(&info, "backup-bucket");
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_real_error_backup_missing_is_error_not_zeros() {
        let err = resolve_loaded_snapshot(Err(Error::ErasureReadQuorum), async { Err(Error::ConfigNotFound) })
            .await
            .expect_err("primary corruption must not be rendered as all-zero stats");
        assert!(matches!(err, Error::ErasureReadQuorum), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn resolve_snapshot_primary_missing_uses_backup() {
        let info = resolve_loaded_snapshot(Err(Error::ConfigNotFound), async { Ok(snapshot_bytes("backup-bucket")) })
            .await
            .expect("an existing backup must be used when the primary is missing");
        assert_snapshot_bucket(&info, "backup-bucket");
    }

    #[tokio::test]
    async fn resolve_snapshot_backup_read_error_is_preserved() {
        let err = resolve_loaded_snapshot(Err(Error::ConfigNotFound), async { Err(Error::ErasureReadQuorum) })
            .await
            .expect_err("a backup read failure must be returned");
        assert!(matches!(err, Error::ErasureReadQuorum), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn resolve_snapshot_both_missing_is_default() {
        let info = resolve_loaded_snapshot(Err(Error::ConfigNotFound), async { Err(Error::ConfigNotFound) })
            .await
            .expect("no snapshot yet must resolve to empty stats");
        assert_eq!(info.buckets_count, 0);
        assert!(info.buckets_usage.is_empty());
    }

    #[tokio::test]
    async fn authoritative_usage_loader_prefers_v2_over_legacy_input() {
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                legacy_object: Some((snapshot_bytes("legacy-bucket"), 1)),
                ..Default::default()
            }),
        });

        let (legacy, source) = load_data_usage_snapshot_from_store(store.clone())
            .await
            .expect("a legacy snapshot should seed an upgrade when newer formats are absent");
        assert_snapshot_bucket(&legacy, "legacy-bucket");
        assert_eq!(source, UsageSnapshotSource::LegacyPrimary);

        store.state.lock().await.object = Some((snapshot_bytes("v2-bucket"), 2));
        let (authoritative, source) = load_data_usage_snapshot_from_store(store.clone())
            .await
            .expect("a v2 snapshot should supersede the legacy migration input");
        assert_snapshot_bucket(&authoritative, "v2-bucket");
        assert_eq!(source, UsageSnapshotSource::Primary);

        store.state.lock().await.object = Some((b"corrupt-v2".to_vec(), 3));
        let err = load_data_usage_snapshot_from_store(store)
            .await
            .expect_err("corrupt v2 state must not fall back to a legacy writer");
        assert!(err.to_string().contains("deserialize"));
    }

    #[tokio::test]
    async fn compute_usage_preserves_same_object_across_1000_entry_page_boundary() {
        let first_page = UsageVersionPage {
            is_truncated: true,
            next_marker: Some("object-a".to_string()),
            next_version_idmarker: Some(uuid::Uuid::from_u128(1000).to_string()),
            objects: (1..=1000_u128)
                .map(|version| ObjectInfo {
                    name: "object-a".to_string(),
                    size: 1,
                    version_id: Some(uuid::Uuid::from_u128(version)),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let second_page = UsageVersionPage {
            objects: vec![
                ObjectInfo {
                    name: "object-a".to_string(),
                    size: 1,
                    version_id: Some(uuid::Uuid::from_u128(1001)),
                    ..Default::default()
                },
                ObjectInfo {
                    name: "object-a".to_string(),
                    version_id: Some(uuid::Uuid::from_u128(1002)),
                    delete_marker: true,
                    ..Default::default()
                },
                ObjectInfo {
                    name: "object-b".to_string(),
                    size: 2,
                    version_id: Some(uuid::Uuid::from_u128(1003)),
                    ..Default::default()
                },
            ],
            ..Default::default()
        };
        let pages = Arc::new(std::sync::Mutex::new(std::collections::VecDeque::from([first_page, second_page])));
        let fetch_pages = Arc::clone(&pages);

        let usage = compute_bucket_usage_with_pages("bucket-a", move |marker, version_marker| {
            let page = fetch_pages
                .lock()
                .expect("page queue lock should not be poisoned")
                .pop_front()
                .expect("pagination must not request an unexpected page");
            if page.is_truncated {
                assert_eq!((marker, version_marker), (None, None));
            } else {
                let expected_version_marker = uuid::Uuid::from_u128(1000).to_string();
                assert_eq!(marker.as_deref(), Some("object-a"));
                assert_eq!(version_marker.as_deref(), Some(expected_version_marker.as_str()));
            }
            async move { Ok(page) }
        })
        .await
        .expect("two-page usage aggregation should succeed");

        assert!(pages.lock().expect("page queue lock should not be poisoned").is_empty());
        assert_eq!(usage.objects_count, 2);
        assert_eq!(usage.versions_count, 1002);
        assert_eq!(usage.delete_markers_count, 1);
        assert_eq!(usage.size, 1003);
        assert_eq!(usage.object_versions_histogram.get("SINGLE_VERSION"), Some(&1));
        assert_eq!(usage.object_versions_histogram.get("BETWEEN_1000_AND_10000"), Some(&1));
    }

    #[test]
    fn bucket_usage_uses_the_larger_of_logical_and_physical_size() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "4096".to_string());
        let object = ObjectInfo {
            name: "compressed".to_string(),
            size: 128,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };
        let mut usage = BucketUsageAccumulator::default();
        usage
            .record("bucket", &object)
            .expect("valid compressed metadata should be counted");
        assert_eq!(usage.finish().size, 4096);

        let mut framed_metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut framed_metadata,
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        rustfs_utils::http::insert_str(&mut framed_metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "1".to_string());
        let framed = ObjectInfo {
            name: "framed".to_string(),
            size: 17,
            user_defined: Arc::new(framed_metadata),
            ..Default::default()
        };
        assert_eq!(quota_object_size(&framed).expect("physical framing must remain quota-accounted"), 17);

        let legacy_compressed_part = ObjectInfo {
            name: "legacy-compressed-part".to_string(),
            size: 1,
            user_defined: Arc::new((*framed.user_defined).clone()),
            parts: Arc::new(vec![rustfs_filemeta::ObjectPartInfo {
                size: 1,
                actual_size: -1,
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert_eq!(
            quota_object_size(&legacy_compressed_part).expect("unknown compressed part size is a valid sentinel"),
            1
        );

        let uncompressed_negative_part = ObjectInfo {
            name: "uncompressed-negative-part".to_string(),
            size: 1,
            parts: Arc::new(vec![rustfs_filemeta::ObjectPartInfo {
                size: 1,
                actual_size: -1,
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert!(matches!(quota_object_size(&uncompressed_negative_part), Err(Error::PartMissingOrCorrupt)));

        let mut corrupt_metadata = (*object.user_defined).clone();
        rustfs_utils::http::insert_str(&mut corrupt_metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "-1".to_string());
        let corrupt = ObjectInfo {
            user_defined: Arc::new(corrupt_metadata),
            ..object
        };
        assert!(matches!(quota_object_size(&corrupt), Err(Error::PartMissingOrCorrupt)));

        let mut poisoned_metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut poisoned_metadata,
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        rustfs_utils::http::insert_str(&mut poisoned_metadata, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "1".to_string());
        let poisoned = ObjectInfo {
            name: "legacy-swift-metadata".to_string(),
            size: 4096,
            user_defined: Arc::new(poisoned_metadata),
            parts: Arc::new(vec![rustfs_filemeta::ObjectPartInfo {
                size: 4096,
                actual_size: 4096,
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert_eq!(
            quota_object_size(&poisoned).expect("persisted part accounting must bound legacy user metadata"),
            4096
        );
    }

    #[test]
    fn quota_exempt_sessions_require_the_vector_storage_bucket_and_session_key() {
        let canonical = "rustfs-v-0123456789abcdef0123456789abcdef";
        let table = uuid::Uuid::new_v4();
        let session = "b".repeat(64);
        let key = format!(".rustfs-table/{table}/query-results/{session}.session");
        let size = |bucket: &str, name: &str| {
            quota_object_size(&ObjectInfo {
                bucket: bucket.to_owned(),
                name: name.to_owned(),
                size: 17,
                ..Default::default()
            })
            .expect("quota size")
        };
        assert_eq!(size(canonical, &key), 0);
        assert_eq!(size("rustfs-v-abc", &key), 17);
        assert_eq!(size("general-bucket", &key), 17);
        assert_eq!(size(canonical, &key.replace("/query-results/", "/dataset/")), 17);
        assert_eq!(size(canonical, &key.replace(&session, "other")), 17);
    }

    #[test]
    fn quota_object_size_accepts_compressed_unknown_actual_size_sentinel() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        let object = ObjectInfo {
            size: 400,
            actual_size: -1,
            user_defined: Arc::new(metadata),
            ..Default::default()
        };

        assert_eq!(quota_object_size(&object).expect("compressed sentinel is valid"), 400);
    }

    #[test]
    fn quota_object_size_rejects_compressed_part_sum_overflow() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        let object = ObjectInfo {
            size: 1,
            user_defined: Arc::new(metadata),
            parts: Arc::new(vec![
                rustfs_filemeta::ObjectPartInfo {
                    actual_size: i64::MAX,
                    ..Default::default()
                },
                rustfs_filemeta::ObjectPartInfo {
                    actual_size: 1,
                    ..Default::default()
                },
            ]),
            ..Default::default()
        };

        assert!(matches!(quota_object_size(&object), Err(Error::Io(_))));
    }

    #[test]
    fn quota_object_size_rejects_negative_values_other_than_the_compressed_sentinel() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut metadata,
            rustfs_utils::http::SUFFIX_COMPRESSION,
            "klauspost/compress/s2".to_string(),
        );
        let corrupt_object = ObjectInfo {
            size: 400,
            actual_size: -2,
            user_defined: Arc::new(metadata.clone()),
            ..Default::default()
        };
        assert!(matches!(quota_object_size(&corrupt_object), Err(Error::PartMissingOrCorrupt)));

        let corrupt_part = ObjectInfo {
            size: 400,
            user_defined: Arc::new(metadata),
            parts: Arc::new(vec![rustfs_filemeta::ObjectPartInfo {
                size: 400,
                actual_size: -2,
                ..Default::default()
            }]),
            ..Default::default()
        };
        assert!(matches!(quota_object_size(&corrupt_part), Err(Error::PartMissingOrCorrupt)));
    }

    #[tokio::test]
    #[serial]
    async fn live_bucket_usage_refreshes_are_coalesced_only_while_in_flight() {
        const BUCKET: &str = "coalesced-live-usage-test";
        live_bucket_usage_cache().invalidate(BUCKET).await;
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut tasks = Vec::new();

        for _ in 0..8 {
            let calls = Arc::clone(&calls);
            tasks.push(tokio::spawn(coalesce_live_bucket_usage(BUCKET.to_string(), async move {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(25)).await;
                Ok(BucketUsageInfo {
                    objects_count: 7,
                    size: 42,
                    ..Default::default()
                })
            })));
        }

        for task in tasks {
            let usage = task
                .await
                .expect("coalesced refresh task should not panic")
                .expect("coalesced refresh should succeed");
            assert_eq!((usage.objects_count, usage.size), (7, 42));
        }
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        let calls_after_batch = Arc::clone(&calls);
        coalesce_live_bucket_usage(BUCKET.to_string(), async move {
            calls_after_batch.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(BucketUsageInfo::default())
        })
        .await
        .expect("a later refresh should run after the in-flight entry is removed");
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 2);
        live_bucket_usage_cache().invalidate(BUCKET).await;
    }

    #[tokio::test]
    #[serial]
    async fn live_usage_updates_response_without_replacing_quota_memory() {
        clear_usage_memory_cache_for_test().await;
        let persisted = data_usage_info_for_test("bucket-a", 100, 1_000, SystemTime::now());
        replace_bucket_usage_memory_from_info(&persisted).await;
        let mut response = persisted.clone();

        apply_live_bucket_usage_to_response(&mut response, "bucket-a", &BucketUsageInfo::default());

        assert_eq!(response.buckets_usage.get("bucket-a").map(|usage| usage.objects_count), Some(0));
        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(1_000));
    }

    #[test]
    fn version_listing_cursor_rejects_incomplete_or_non_advancing_pages() {
        let mut marker = Some("object-a".to_string());
        let mut version_marker = Some("version-a".to_string());

        assert!(
            advance_version_listing_cursor("bucket-a", &mut marker, &mut version_marker, None, Some("version-b".to_string()),)
                .is_err()
        );
        assert!(
            advance_version_listing_cursor("bucket-a", &mut marker, &mut version_marker, Some("object-a".to_string()), None,)
                .is_err()
        );
        assert!(
            advance_version_listing_cursor(
                "bucket-a",
                &mut marker,
                &mut version_marker,
                Some("object-a".to_string()),
                Some("version-a".to_string()),
            )
            .is_err()
        );
        assert!(ensure_truncated_version_page_has_entries("bucket-a", 0).is_err());
        ensure_truncated_version_page_has_entries("bucket-a", 1).expect("a truncated page with an entry can advance");
    }

    #[test]
    fn version_listing_cursor_compares_literal_cache_shaped_keys() {
        let mut marker = Some("object-a".to_string());
        let mut version_marker = Some("version-a".to_string());
        advance_version_listing_cursor(
            "bucket-a",
            &mut marker,
            &mut version_marker,
            Some("object-a[rustfs_cache:v2,id:old]".to_string()),
            Some("version-a".to_string()),
        )
        .expect("a distinct literal key advances the cursor");
    }

    #[test]
    fn version_listing_rejects_replayed_and_out_of_order_entries() {
        let version_a = uuid::Uuid::from_u128(1);
        let version_b = uuid::Uuid::from_u128(2);
        let mut current_object = None;
        let mut current_versions = HashSet::new();

        record_version_listing_entry(
            "bucket-a",
            &mut current_object,
            &mut current_versions,
            "object-b",
            Some(version_a.as_bytes()),
        )
        .expect("first version should be accepted");
        assert!(
            record_version_listing_entry(
                "bucket-a",
                &mut current_object,
                &mut current_versions,
                "object-b",
                Some(version_a.as_bytes()),
            )
            .is_err()
        );
        record_version_listing_entry(
            "bucket-a",
            &mut current_object,
            &mut current_versions,
            "object-c",
            Some(version_b.as_bytes()),
        )
        .expect("a lexicographically later object should reset version history");
        assert!(
            record_version_listing_entry(
                "bucket-a",
                &mut current_object,
                &mut current_versions,
                "object-a",
                Some(version_a.as_bytes()),
            )
            .is_err()
        );
    }

    fn aggregate_for_test(
        inputs: Vec<(DiskUsageStatus, Result<Option<LocalUsageSnapshot>, Error>)>,
    ) -> (Vec<DiskUsageStatus>, DataUsageInfo) {
        let mut aggregated = DataUsageInfo::default();
        let mut latest_update: Option<SystemTime> = None;
        let mut statuses = Vec::new();

        for (mut status, snapshot_result) in inputs {
            if let Ok(Some(snapshot)) = snapshot_result {
                status.snapshot_exists = true;
                status.last_update = snapshot.last_update;
                merge_snapshot(&mut aggregated, snapshot, &mut latest_update);
            }
            statuses.push(status);
        }

        aggregated.buckets_count = aggregated.buckets_usage.len() as u64;
        aggregated.last_update = latest_update;
        aggregated.disk_usage_status = statuses.clone();

        (statuses, aggregated)
    }

    #[test]
    fn aggregate_skips_corrupted_snapshot_and_preserves_other_disks() {
        let mut good_snapshot = LocalUsageSnapshot::new(local_snapshot::LocalUsageSnapshotMeta {
            disk_id: "good-disk".to_string(),
            pool_index: Some(0),
            set_index: Some(0),
            disk_index: Some(0),
        });
        good_snapshot.last_update = Some(SystemTime::now());
        good_snapshot.buckets_usage.insert(
            "bucket-a".to_string(),
            BucketUsageInfo {
                objects_count: 3,
                versions_count: 3,
                size: 42,
                ..Default::default()
            },
        );
        good_snapshot.recompute_totals();

        let bad_snapshot_err: Result<Option<LocalUsageSnapshot>, Error> = Err(Error::other("corrupted snapshot payload"));

        let inputs = vec![
            (
                DiskUsageStatus {
                    disk_id: "bad-disk".to_string(),
                    pool_index: Some(0),
                    set_index: Some(0),
                    disk_index: Some(1),
                    last_update: None,
                    snapshot_exists: false,
                },
                bad_snapshot_err,
            ),
            (
                DiskUsageStatus {
                    disk_id: "good-disk".to_string(),
                    pool_index: Some(0),
                    set_index: Some(0),
                    disk_index: Some(0),
                    last_update: None,
                    snapshot_exists: false,
                },
                Ok(Some(good_snapshot)),
            ),
        ];

        let (statuses, aggregated) = aggregate_for_test(inputs);

        // Bad disk stays non-existent, good disk is marked present
        let bad_status = statuses.iter().find(|s| s.disk_id == "bad-disk").unwrap();
        assert!(!bad_status.snapshot_exists);
        let good_status = statuses.iter().find(|s| s.disk_id == "good-disk").unwrap();
        assert!(good_status.snapshot_exists);

        // Aggregated data is from good snapshot only
        assert_eq!(aggregated.objects_total_count, 3);
        assert_eq!(aggregated.objects_total_size, 42);
        assert_eq!(aggregated.buckets_count, 1);
        assert_eq!(aggregated.buckets_usage.get("bucket-a").map(|b| (b.objects_count, b.size)), Some((3, 42)));
    }

    #[tokio::test]
    #[serial]
    async fn memory_overlay_reflects_recent_delete_before_scanner_persists() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 1, 42, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_object_delete_memory("bucket-a", 42, true).await;

        let mut response = persisted.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 0);
        assert_eq!(response.objects_total_size, 0);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((0, 0))
        );
    }

    #[tokio::test]
    #[serial]
    async fn distributed_usage_does_not_apply_a_process_local_absolute_count() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 100, 1_000, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_object_delete_memory("bucket-a", 42, true).await;

        let mut distributed_response = persisted.clone();
        apply_bucket_usage_memory_overlay_if_authoritative(&mut distributed_response, false).await;
        assert_eq!(
            distributed_response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((100, 1_000))
        );

        let mut single_process_response = persisted;
        apply_bucket_usage_memory_overlay_if_authoritative(&mut single_process_response, true).await;
        assert_eq!(
            single_process_response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((99, 958))
        );
    }

    #[tokio::test]
    #[serial]
    async fn memory_overlay_does_not_publish_delta_from_unknown_baseline() {
        clear_usage_memory_cache_for_test().await;

        let bucket = "unknown-baseline";
        memory_cache().write().await.insert(
            bucket.to_string(),
            cached_bucket_usage_from_backend(BucketUsageInfo::default(), SystemTime::UNIX_EPOCH, false),
        );
        record_bucket_object_write_memory(bucket, None, 42).await;

        let mut response = DataUsageInfo::default();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert!(!response.buckets_usage.contains_key(bucket));
        assert_eq!(get_bucket_usage_memory(bucket).await, None);
    }

    #[tokio::test]
    #[serial]
    async fn unknown_dirty_usage_requires_a_followup_scanner_generation() {
        clear_usage_memory_cache_for_test().await;

        let bucket = "unknown-baseline";
        memory_cache().write().await.insert(
            bucket.to_string(),
            cached_bucket_usage_from_backend(BucketUsageInfo::default(), SystemTime::UNIX_EPOCH, false),
        );
        record_bucket_object_write_memory(bucket, None, 42).await;
        let mutation_update = memory_cache()
            .read()
            .await
            .get(bucket)
            .expect("unknown usage mutation should remain cached")
            .usage_updated_at;

        let mut first_snapshot = data_usage_info_for_test(bucket, 10, 420, mutation_update + Duration::from_micros(1));
        first_snapshot.scanner_epoch = Some(7);
        first_snapshot.scanner_cycle = Some(10);
        first_snapshot.usage_snapshot_converged = Some(true);
        replace_bucket_usage_memory_from_info(&first_snapshot).await;

        let mut first_response = first_snapshot.clone();
        apply_bucket_usage_memory_overlay_if_authoritative(&mut first_response, true).await;
        assert!(
            !first_response.usage_snapshot_complete,
            "the first scanner generation after an unknown mutation cannot prove that it observed the mutation"
        );
        assert_eq!(
            first_response
                .buckets_usage
                .get(bucket)
                .map(|usage| (usage.objects_count, usage.size)),
            Some((10, 420)),
            "unknown memory deltas must not be overlaid as absolute usage"
        );

        replace_bucket_usage_memory_from_info(&first_snapshot).await;
        let mut repeated_response = first_snapshot.clone();
        apply_bucket_usage_memory_overlay_if_authoritative(&mut repeated_response, true).await;
        assert!(
            !repeated_response.usage_snapshot_complete,
            "reloading the same scanner generation must not clear unknown mutation evidence"
        );

        let mut successor = data_usage_info_for_test(bucket, 11, 462, mutation_update + Duration::from_micros(2));
        successor.scanner_epoch = Some(7);
        successor.scanner_cycle = Some(11);
        replace_bucket_usage_memory_from_info(&successor).await;

        let mut successor_response = successor;
        apply_bucket_usage_memory_overlay_if_authoritative(&mut successor_response, true).await;
        assert!(successor_response.is_complete_bucket_usage_snapshot());
        assert_eq!(
            successor_response
                .buckets_usage
                .get(bucket)
                .map(|usage| (usage.objects_count, usage.size)),
            Some((11, 462))
        );
    }

    #[tokio::test]
    #[serial]
    async fn a_new_unknown_mutation_restarts_the_scanner_generation_fence() {
        clear_usage_memory_cache_for_test().await;

        let bucket = "unknown-baseline";
        memory_cache().write().await.insert(
            bucket.to_string(),
            cached_bucket_usage_from_backend(BucketUsageInfo::default(), SystemTime::UNIX_EPOCH, false),
        );
        record_bucket_object_write_memory(bucket, None, 42).await;
        let first_mutation_update = memory_cache()
            .read()
            .await
            .get(bucket)
            .expect("unknown usage mutation should remain cached")
            .usage_updated_at;

        let mut first_snapshot = data_usage_info_for_test(bucket, 10, 420, first_mutation_update + Duration::from_micros(1));
        first_snapshot.scanner_epoch = Some(7);
        first_snapshot.scanner_cycle = Some(10);
        replace_bucket_usage_memory_from_info(&first_snapshot).await;

        record_bucket_object_write_memory(bucket, None, 42).await;
        let second_mutation_update = memory_cache()
            .read()
            .await
            .get(bucket)
            .expect("second unknown usage mutation should remain cached")
            .usage_updated_at;
        let mut next_snapshot = data_usage_info_for_test(bucket, 11, 462, second_mutation_update + Duration::from_micros(1));
        next_snapshot.scanner_epoch = Some(7);
        next_snapshot.scanner_cycle = Some(11);
        replace_bucket_usage_memory_from_info(&next_snapshot).await;

        let mut next_response = next_snapshot.clone();
        apply_bucket_usage_memory_overlay_if_authoritative(&mut next_response, true).await;
        assert!(
            !next_response.usage_snapshot_complete,
            "a mutation after the first observation must require another scanner generation"
        );

        let mut final_snapshot = data_usage_info_for_test(bucket, 12, 504, second_mutation_update + Duration::from_micros(2));
        final_snapshot.scanner_epoch = Some(7);
        final_snapshot.scanner_cycle = Some(12);
        replace_bucket_usage_memory_from_info(&final_snapshot).await;

        let mut final_response = final_snapshot;
        apply_bucket_usage_memory_overlay_if_authoritative(&mut final_response, true).await;
        assert!(final_response.is_complete_bucket_usage_snapshot());
    }

    #[test]
    fn remove_bucket_usage_from_info_drops_bucket_and_recomputes_totals() {
        let last_update = SystemTime::now();
        let mut info = data_usage_info_for_test("bucket-a", 2, 84, last_update);
        info.buckets_usage.insert(
            "bucket-b".to_string(),
            BucketUsageInfo {
                objects_count: 3,
                versions_count: 3,
                size: 126,
                ..Default::default()
            },
        );
        info.bucket_sizes.insert("bucket-b".to_string(), 126);
        info.buckets_count = 2;
        info.calculate_totals();

        assert!(remove_bucket_usage_from_info(&mut info, "bucket-a"));

        assert_eq!(info.buckets_count, 1);
        assert_eq!(info.objects_total_count, 3);
        assert_eq!(info.objects_total_size, 126);
        assert_eq!(info.last_update, Some(last_update));
        assert!(!info.buckets_usage.contains_key("bucket-a"));
        assert!(!info.bucket_sizes.contains_key("bucket-a"));
        assert_eq!(
            info.buckets_usage
                .get("bucket-b")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((3, 126))
        );
    }

    #[tokio::test]
    async fn remove_bucket_usage_retries_against_newer_scanner_snapshot() {
        let now = SystemTime::now();
        let mut initial = data_usage_info_for_test("bucket-a", 2, 84, now - Duration::from_secs(10));
        initial.scanner_epoch = Some(8);
        initial.scanner_cycle = Some(12);
        let mut scanner_winner = data_usage_info_for_test("bucket-a", 4, 168, now);
        scanner_winner.scanner_epoch = Some(9);
        scanner_winner.scanner_cycle = Some(13);
        scanner_winner.buckets_usage.insert(
            "bucket-c".to_string(),
            BucketUsageInfo {
                objects_count: 5,
                versions_count: 5,
                size: 210,
                ..Default::default()
            },
        );
        scanner_winner.bucket_sizes.insert("bucket-c".to_string(), 210);
        scanner_winner.buckets_count = 2;
        scanner_winner.calculate_totals();
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((serde_json::to_vec(&initial).expect("initial usage snapshot should encode"), 1)),
                interleaving_snapshot: Some(serde_json::to_vec(&scanner_winner).expect("scanner winner snapshot should encode")),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("bucket removal should reconcile the scanner CAS winner");

        let state = store.state.lock().await;
        let saved = serde_json::from_slice::<DataUsageInfo>(&state.object.as_ref().expect("usage snapshot should remain").0)
            .expect("saved usage snapshot should decode");
        assert_eq!(state.put_count, 3);
        assert!(saved.last_update.is_some_and(|last_update| last_update > now));
        assert_eq!(saved.scanner_epoch, Some(9));
        assert_eq!(saved.scanner_cycle, Some(13));
        assert_eq!(saved.buckets_count, 1);
        assert_eq!(saved.objects_total_count, 5);
        assert_eq!(saved.objects_total_size, 210);
        assert!(!saved.buckets_usage.contains_key("bucket-a"));
        assert_eq!(
            saved
                .buckets_usage
                .get("bucket-c")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((5, 210))
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remove_bucket_usage_stops_retry_after_namespace_lock_loss() {
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("usage-cleanup-lock-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new("bucket-a", ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not fail")
            .expect("namespace lock should be acquired");

        let now = SystemTime::now();
        let initial = data_usage_info_for_test("bucket-a", 2, 84, now - Duration::from_secs(10));
        let scanner_winner = data_usage_info_for_test("bucket-a", 4, 168, now);
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((serde_json::to_vec(&initial).expect("initial usage snapshot should encode"), 1)),
                interleaving_snapshot: Some(serde_json::to_vec(&scanner_winner).expect("scanner winner should encode")),
                advance_time_on_put: Some(ttl + Duration::from_millis(1)),
                ..Default::default()
            }),
        });

        let err = remove_bucket_usage_from_backend_with_store_and_guard(store.as_ref(), "bucket-a", Some(&guard))
            .await
            .expect_err("namespace lock loss must stop the cleanup CAS retry");
        assert!(err.to_string().contains("namespace lock was lost"));

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 1, "the stale cleanup must not issue a second CAS write");
        let saved = serde_json::from_slice::<DataUsageInfo>(&state.object.as_ref().expect("scanner winner should remain").0)
            .expect("scanner winner should decode");
        assert_eq!(saved.buckets_usage.get("bucket-a").map(|usage| usage.objects_count), Some(4));
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remove_bucket_usage_stops_before_put_after_namespace_lock_loss() {
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("usage-pre-put-lock-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new("bucket-a", ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not fail")
            .expect("namespace lock should be acquired");

        let initial = data_usage_info_for_test("bucket-a", 2, 84, SystemTime::now());
        let encoded = serde_json::to_vec(&initial).expect("initial usage snapshot should encode");
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((encoded, 1)),
                advance_time_after_get: Some((UsageObjectSlot::Primary, ttl + Duration::from_millis(1))),
                ..Default::default()
            }),
        });

        let err = remove_bucket_usage_from_backend_with_store_and_guard(store.as_ref(), "bucket-a", Some(&guard))
            .await
            .expect_err("namespace lock loss after the snapshot read must fence the write");
        assert!(err.to_string().contains("namespace lock was lost"));

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 0, "a cleanup that lost its lease must not start a snapshot write");
        let saved = serde_json::from_slice::<DataUsageInfo>(&state.object.as_ref().expect("usage snapshot should remain").0)
            .expect("usage snapshot should decode");
        assert!(saved.buckets_usage.contains_key("bucket-a"));
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remove_bucket_usage_stops_before_backup_after_namespace_lock_loss() {
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("usage-backup-lock-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new("bucket-a", ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not fail")
            .expect("namespace lock should be acquired");

        let snapshot = data_usage_info_for_test("bucket-a", 2, 84, SystemTime::now());
        let encoded = serde_json::to_vec(&snapshot).expect("usage snapshot should encode");
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((encoded.clone(), 1)),
                backup_object: Some((encoded, 1)),
                advance_time_after_put: Some((1, ttl + Duration::from_millis(1))),
                ..Default::default()
            }),
        });

        let err = remove_bucket_usage_from_backend_with_store_and_guard(store.as_ref(), "bucket-a", Some(&guard))
            .await
            .expect_err("namespace lock loss must stop cleanup before the backup write");
        assert!(err.to_string().contains("namespace lock was lost"));

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 1, "the cleanup must not write the backup after lock loss");
        let backup = serde_json::from_slice::<DataUsageInfo>(
            &state.backup_object.as_ref().expect("new-generation backup should remain").0,
        )
        .expect("backup should decode");
        assert_eq!(backup.buckets_usage.get("bucket-a").map(|usage| usage.objects_count), Some(2));
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remove_bucket_usage_stops_backup_retry_after_namespace_lock_loss() {
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("usage-backup-retry-lock-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new("bucket-a", ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not fail")
            .expect("namespace lock should be acquired");

        let now = SystemTime::now();
        let initial = data_usage_info_for_test("bucket-a", 2, 84, now - Duration::from_secs(10));
        let scanner_winner = data_usage_info_for_test("bucket-a", 4, 168, now);
        let encoded = serde_json::to_vec(&initial).expect("initial usage snapshot should encode");
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((encoded.clone(), 1)),
                backup_object: Some((encoded, 1)),
                interleaving_backup_snapshot: Some(serde_json::to_vec(&scanner_winner).expect("scanner winner should encode")),
                advance_time_before_put: Some((2, ttl + Duration::from_millis(1))),
                ..Default::default()
            }),
        });

        let err = remove_bucket_usage_from_backend_with_store_and_guard(store.as_ref(), "bucket-a", Some(&guard))
            .await
            .expect_err("namespace lock loss must stop the backup CAS retry");
        assert!(err.to_string().contains("namespace lock was lost"));

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 2, "the stale cleanup must not issue a second backup CAS write");
        let backup = serde_json::from_slice::<DataUsageInfo>(
            &state.backup_object.as_ref().expect("scanner winner backup should remain").0,
        )
        .expect("backup should decode");
        assert_eq!(backup.buckets_usage.get("bucket-a").map(|usage| usage.objects_count), Some(4));
    }

    async fn assert_legacy_cleanup_stops_retry_after_lock_loss(backup: bool) {
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new(
            format!("usage-legacy-{}-retry-lock-loss-test", if backup { "backup" } else { "primary" }),
            Arc::new(LocalClient::new()),
        );
        let request = LockRequest::new(ObjectKey::new("bucket-a", ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not fail")
            .expect("namespace lock should be acquired");

        let now = SystemTime::now();
        let initial = data_usage_info_for_test("bucket-a", 2, 84, now - Duration::from_secs(10));
        let scanner_winner = data_usage_info_for_test("bucket-a", 4, 168, now);
        let encoded = serde_json::to_vec(&initial).expect("initial usage snapshot should encode");
        let winner = serde_json::to_vec(&scanner_winner).expect("scanner winner should encode");
        let conflict_put = if backup { 4 } else { 3 };
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((encoded.clone(), 1)),
                backup_object: Some((encoded.clone(), 1)),
                legacy_object: Some((encoded.clone(), 1)),
                legacy_backup_object: Some((encoded, 1)),
                interleaving_legacy_snapshot: (!backup).then_some(winner.clone()),
                interleaving_legacy_backup_snapshot: backup.then_some(winner),
                advance_time_before_put: Some((conflict_put, ttl + Duration::from_millis(1))),
                ..Default::default()
            }),
        });

        let err = remove_bucket_usage_from_backend_with_store_and_guard(store.as_ref(), "bucket-a", Some(&guard))
            .await
            .expect_err("namespace lock loss must stop the legacy snapshot CAS retry");
        assert!(err.to_string().contains("namespace lock was lost"));

        let state = store.state.lock().await;
        assert_eq!(
            state.put_count, conflict_put,
            "the stale cleanup must not retry the conflicted legacy snapshot"
        );
        let saved = if backup {
            &state
                .legacy_backup_object
                .as_ref()
                .expect("scanner winner legacy backup should remain")
                .0
        } else {
            &state
                .legacy_object
                .as_ref()
                .expect("scanner winner legacy primary should remain")
                .0
        };
        let saved = serde_json::from_slice::<DataUsageInfo>(saved).expect("scanner winner should decode");
        assert_eq!(saved.buckets_usage.get("bucket-a").map(|usage| usage.objects_count), Some(4));
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remove_bucket_usage_stops_legacy_retries_after_namespace_lock_loss() {
        assert_legacy_cleanup_stops_retry_after_lock_loss(false).await;
        assert_legacy_cleanup_stops_retry_after_lock_loss(true).await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn prepare_bucket_usage_preserves_successor_memory_after_lock_loss() {
        const BUCKET: &str = "successor-bucket";
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("usage-memory-lock-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new(BUCKET, ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = Arc::new(
            lock.acquire_guard(&request)
                .await
                .expect("namespace lock acquisition should not fail")
                .expect("namespace lock should be acquired"),
        );

        let mut cache = memory_cache().write().await;
        cache.insert(
            BUCKET.to_string(),
            cached_bucket_usage_now(BucketUsageInfo {
                objects_count: 7,
                versions_count: 7,
                size: 294,
                ..Default::default()
            }),
        );
        let guard_for_prepare = guard.clone();
        let prepare =
            tokio::spawn(
                async move { prepare_bucket_usage_for_namespace_change(BUCKET, Some(guard_for_prepare.as_ref())).await },
            );
        tokio::task::yield_now().await;

        tokio::time::advance(ttl + Duration::from_millis(1)).await;
        drop(cache);
        let err = prepare
            .await
            .expect("prepare task should join")
            .expect_err("lock loss while waiting for the cache must stop cleanup");
        assert!(err.to_string().contains("namespace lock was lost"));

        let mut cache = memory_cache().write().await;
        assert_eq!(
            cache.get(BUCKET).map(|entry| entry.usage.objects_count),
            Some(7),
            "fresh successor memory usage must not be erased after namespace lock loss"
        );
        cache.remove(BUCKET);
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn prepare_bucket_usage_preserves_successor_snapshot_cache_after_lock_loss() {
        const BUCKET: &str = "successor-snapshot-bucket";
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("usage-snapshot-lock-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new(BUCKET, ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = Arc::new(
            lock.acquire_guard(&request)
                .await
                .expect("namespace lock acquisition should not fail")
                .expect("namespace lock should be acquired"),
        );
        let successor = data_usage_info_for_test(BUCKET, 7, 294, SystemTime::now());
        let mut snapshot_cache = data_usage_snapshot_cache().write().await;
        *snapshot_cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(successor, false)),
            last_load_failed: false,
            loaded_at: tokio::time::Instant::now(),
            degraded_baseline: HashMap::new(),
        });
        memory_cache()
            .write()
            .await
            .insert(BUCKET.to_string(), cached_bucket_usage_now(BucketUsageInfo::default()));

        let guard_for_prepare = guard.clone();
        let prepare =
            tokio::spawn(
                async move { prepare_bucket_usage_for_namespace_change(BUCKET, Some(guard_for_prepare.as_ref())).await },
            );
        loop {
            if !memory_cache().read().await.contains_key(BUCKET) {
                break;
            }
            tokio::task::yield_now().await;
        }

        tokio::time::advance(ttl + Duration::from_millis(1)).await;
        drop(snapshot_cache);
        let err = prepare
            .await
            .expect("prepare task should join")
            .expect_err("lock loss while waiting for the snapshot cache must stop cleanup");
        assert!(err.to_string().contains("namespace lock was lost"));

        let snapshot_cache = data_usage_snapshot_cache().read().await;
        assert_eq!(
            snapshot_cache
                .as_ref()
                .and_then(|cached| cached.snapshot.as_ref())
                .and_then(|snapshot| snapshot.info.buckets_usage.get(BUCKET))
                .map(|usage| usage.objects_count),
            Some(7),
            "fresh successor snapshot cache must not be erased after namespace lock loss"
        );
        drop(snapshot_cache);
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn remove_bucket_usage_preserves_successor_snapshot_cache_after_lock_loss() {
        const BUCKET: &str = "successor-final-snapshot-bucket";
        let ttl = Duration::from_millis(20);
        let lock = NamespaceLock::new("usage-final-snapshot-lock-loss-test".to_string(), Arc::new(LocalClient::new()));
        let request = LockRequest::new(ObjectKey::new(BUCKET, ""), LockType::Exclusive, "cleanup-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(ttl)
            .with_refresh_interval(ttl);
        let guard = Arc::new(
            lock.acquire_guard(&request)
                .await
                .expect("namespace lock acquisition should not fail")
                .expect("namespace lock should be acquired"),
        );
        let snapshot = data_usage_info_for_test(BUCKET, 2, 84, SystemTime::now());
        let encoded = serde_json::to_vec(&snapshot).expect("usage snapshot should encode");
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((encoded.clone(), 1)),
                backup_object: Some((encoded, 1)),
                ..Default::default()
            }),
        });
        let successor = data_usage_info_for_test(BUCKET, 7, 294, SystemTime::now());
        let mut snapshot_cache = data_usage_snapshot_cache().write().await;
        *snapshot_cache = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(successor, false)),
            last_load_failed: false,
            loaded_at: tokio::time::Instant::now(),
            degraded_baseline: HashMap::new(),
        });

        let store_for_cleanup = store.clone();
        let guard_for_cleanup = guard.clone();
        let cleanup = tokio::spawn(async move {
            remove_bucket_usage_from_backend_with_guard(store_for_cleanup.as_ref(), BUCKET, Some(guard_for_cleanup.as_ref()))
                .await
        });
        loop {
            if store.state.lock().await.put_count >= 2 {
                break;
            }
            tokio::task::yield_now().await;
        }

        tokio::time::advance(ttl + Duration::from_millis(1)).await;
        drop(snapshot_cache);
        let err = cleanup
            .await
            .expect("cleanup task should join")
            .expect_err("lock loss while waiting for final cache invalidation must stop cleanup");
        assert!(err.to_string().contains("namespace lock was lost"));

        let snapshot_cache = data_usage_snapshot_cache().read().await;
        assert_eq!(
            snapshot_cache
                .as_ref()
                .and_then(|cached| cached.snapshot.as_ref())
                .and_then(|snapshot| snapshot.info.buckets_usage.get(BUCKET))
                .map(|usage| usage.objects_count),
            Some(7),
            "fresh successor snapshot cache must not be erased by final invalidation after lock loss"
        );
        drop(snapshot_cache);
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn remove_bucket_usage_invalidates_snapshot_cache_after_backend_error() {
        const BUCKET: &str = "backend-error-cache-bucket";
        let store = UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((b"{".to_vec(), 1)),
                ..Default::default()
            }),
        };
        let stale = data_usage_info_for_test(BUCKET, 7, 294, SystemTime::now());
        *data_usage_snapshot_cache().write().await = Some(CachedDataUsageSnapshot {
            snapshot: Some(UsageSnapshot::new(stale, false)),
            last_load_failed: false,
            loaded_at: tokio::time::Instant::now(),
            degraded_baseline: HashMap::new(),
        });

        remove_bucket_usage_from_backend_with_guard(&store, BUCKET, None)
            .await
            .expect_err("the malformed backend snapshot should be reported");

        assert!(
            data_usage_snapshot_cache().read().await.is_none(),
            "a failed cleanup must still invalidate cached predecessor usage"
        );
    }

    #[tokio::test]
    async fn remove_bucket_usage_skips_noop_rewrite_when_bucket_absent() {
        // Force cleanup to advance all three persisted revisions despite clock skew.
        let last_update = SystemTime::now() + Duration::from_secs(10);
        let snapshot = data_usage_info_for_test("bucket-b", 3, 126, last_update);
        let encoded = serde_json::to_vec(&snapshot).expect("usage snapshot should encode");
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((encoded.clone(), 1)),
                backup_object: Some((encoded.clone(), 1)),
                observed_object: Some((encoded, 1)),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("absent bucket cleanup must succeed without rewriting snapshots");

        {
            let state = store.state.lock().await;
            assert_eq!(state.put_count, 0, "absent bucket must trigger zero snapshot PUTs");
            assert_eq!(state.object.as_ref().map(|(_, revision)| *revision), Some(1));
            assert_eq!(state.backup_object.as_ref().map(|(_, revision)| *revision), Some(1));
            assert_eq!(state.observed_object.as_ref().map(|(_, revision)| *revision), Some(1));
            for (data, _) in [
                state.object.as_ref(),
                state.backup_object.as_ref(),
                state.observed_object.as_ref(),
            ]
            .into_iter()
            .flatten()
            {
                let saved = serde_json::from_slice::<DataUsageInfo>(data).expect("usage snapshot should decode");
                assert_eq!(saved.last_update, Some(last_update));
                assert_eq!(saved.buckets_usage.get("bucket-b").map(|usage| usage.objects_count), Some(3));
            }
        }

        // Removing a bucket that IS present must still rewrite all matching snapshots
        // and advance `last_update`.
        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-b")
            .await
            .expect("present bucket cleanup must remove bucket and advance last_update");

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 3);
        assert_eq!(state.object.as_ref().map(|(_, revision)| *revision), Some(2));
        assert_eq!(state.backup_object.as_ref().map(|(_, revision)| *revision), Some(2));
        assert_eq!(state.observed_object.as_ref().map(|(_, revision)| *revision), Some(2));
        for (data, _) in [
            state.object.as_ref(),
            state.backup_object.as_ref(),
            state.observed_object.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            let saved = serde_json::from_slice::<DataUsageInfo>(data).expect("saved usage snapshot should decode");
            assert!(!data_usage_contains_bucket(&saved, "bucket-b"));
            assert!(saved.last_update.is_some_and(|updated| updated > last_update));
        }
    }

    #[tokio::test]
    async fn remove_bucket_usage_does_not_synthesize_authoritative_snapshot_when_all_missing() {
        let store = Arc::new(UsageCasStore::default());

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("bucket removal should remain a no-op without a usage baseline");

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 0);
        assert!(state.object.is_none());
        assert!(state.backup_object.is_none());
    }

    #[tokio::test]
    async fn remove_bucket_usage_does_not_seed_backup_from_pristine_bootstrap_marker() {
        let marker = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            usage_snapshot_converged: Some(false),
            usage_snapshot_bootstrap_pending: true,
            ..Default::default()
        };
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((serde_json::to_vec(&marker).expect("bootstrap marker should encode"), 1)),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("bucket removal should preserve the pending primary without creating a backup");

        let state = store.state.lock().await;
        assert!(state.backup_object.is_none());
        let saved = serde_json::from_slice::<DataUsageInfo>(&state.object.as_ref().expect("pending primary should remain").0)
            .expect("pending primary should decode");
        assert!(saved.usage_snapshot_bootstrap_pending);
    }

    #[tokio::test]
    async fn remove_bucket_usage_migrates_legacy_snapshot_without_hiding_other_buckets() {
        let mut legacy = data_usage_info_for_test("bucket-a", 2, 84, SystemTime::now());
        legacy.buckets_usage.insert(
            "bucket-b".to_string(),
            BucketUsageInfo {
                objects_count: 3,
                versions_count: 3,
                size: 126,
                ..Default::default()
            },
        );
        legacy.bucket_sizes.insert("bucket-b".to_string(), 126);
        legacy.usage_snapshot_complete = false;
        legacy.buckets_count = 2;
        legacy.calculate_totals();
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                legacy_object: Some((serde_json::to_vec(&legacy).expect("legacy usage snapshot should encode"), 1)),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("bucket removal should migrate the legacy usage baseline");

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 3);
        for (data, _) in [
            state.object.as_ref(),
            state.backup_object.as_ref(),
            state.legacy_object.as_ref(),
        ]
        .into_iter()
        .flatten()
        {
            let saved = serde_json::from_slice::<DataUsageInfo>(data).expect("saved usage snapshot should decode");
            assert!(!data_usage_contains_bucket(&saved, "bucket-a"));
            assert_eq!(
                saved
                    .buckets_usage
                    .get("bucket-b")
                    .map(|usage| (usage.objects_count, usage.size)),
                Some((3, 126))
            );
        }
        for (data, _) in [state.object.as_ref(), state.backup_object.as_ref()].into_iter().flatten() {
            let saved = serde_json::from_slice::<DataUsageInfo>(data).expect("migrated usage snapshot should decode");
            assert!(
                !saved.usage_snapshot_complete,
                "legacy usage must not be promoted to an authoritative snapshot"
            );
        }
    }

    #[tokio::test]
    async fn remove_bucket_usage_seeds_missing_backup_from_updated_primary() {
        let mut primary = data_usage_info_for_test("bucket-a", 2, 84, SystemTime::now());
        primary.buckets_usage.insert(
            "bucket-b".to_string(),
            BucketUsageInfo {
                objects_count: 3,
                versions_count: 3,
                size: 126,
                ..Default::default()
            },
        );
        primary.bucket_sizes.insert("bucket-b".to_string(), 126);
        primary.buckets_count = 2;
        primary.calculate_totals();
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((serde_json::to_vec(&primary).expect("primary usage snapshot should encode"), 1)),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("bucket removal should seed a missing backup from the updated primary");

        let state = store.state.lock().await;
        assert_eq!(state.put_count, 2);
        for (data, _) in [state.object.as_ref(), state.backup_object.as_ref()].into_iter().flatten() {
            let saved = serde_json::from_slice::<DataUsageInfo>(data).expect("saved usage snapshot should decode");
            assert!(!data_usage_contains_bucket(&saved, "bucket-a"));
            assert_eq!(
                saved
                    .buckets_usage
                    .get("bucket-b")
                    .map(|usage| (usage.objects_count, usage.size)),
                Some((3, 126))
            );
        }
    }

    #[tokio::test]
    async fn remove_bucket_usage_fences_reject_stale_primary_and_backup_writes() {
        let stale = data_usage_info_for_test("bucket-a", 2, 84, SystemTime::now() - Duration::from_secs(10));
        let stale_data = serde_json::to_vec(&stale).expect("stale usage snapshot should encode");
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((stale_data.clone(), 1)),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("bucket removal should write both usage fences");

        let mut stale_primary = PutObjReader::from_vec(stale_data.clone());
        let primary_err = store
            .put_object(
                RUSTFS_META_BUCKET,
                DATA_USAGE_OBJ_NAME_PATH.as_str(),
                &mut stale_primary,
                &ObjectOptions {
                    http_preconditions: Some(HTTPPreconditions {
                        if_match: Some("usage-1".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect_err("the pre-delete primary baseline must be fenced");
        assert_eq!(primary_err, Error::PreconditionFailed);

        let mut stale_backup = PutObjReader::from_vec(stale_data);
        let backup_err = store
            .put_object(
                RUSTFS_META_BUCKET,
                DATA_USAGE_OBJ_BACKUP_PATH.as_str(),
                &mut stale_backup,
                &ObjectOptions {
                    http_preconditions: Some(HTTPPreconditions {
                        if_none_match: Some("*".to_string()),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
            )
            .await
            .expect_err("the missing pre-delete backup baseline must be fenced");
        assert_eq!(backup_err, Error::PreconditionFailed);
    }

    #[tokio::test]
    async fn remove_bucket_usage_rejects_movement_epoch_flip_between_read_and_commit() {
        let ctx = Arc::new(InstanceContext::new());
        let publication_store = build_publication_store(ctx.clone());
        let snapshot = data_usage_info_for_test("bucket-a", 2, 84, SystemTime::now());
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((serde_json::to_vec(&snapshot).expect("usage snapshot should encode"), 1)),
                advance_publication_epoch_after_get: Some((UsageObjectSlot::Primary, ctx)),
                ..Default::default()
            }),
        });
        let expected_epoch = publication_store
            .scanner_data_usage_publication_epoch()
            .await
            .expect("idle publication store should admit the initial read");

        let err = remove_bucket_usage_from_object_with_retries_and_publication(
            store.as_ref(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            "bucket-a",
            0,
            None,
            None,
            Some((publication_store.as_ref(), Some(expected_epoch))),
        )
        .await
        .expect_err("a movement epoch flip during the read must fence the commit");

        assert!(err.to_string().contains("epoch changed"));
        assert_eq!(store.state.lock().await.put_count, 0);
    }

    #[tokio::test]
    async fn remove_bucket_usage_confirms_ambiguous_committed_final_attempt() {
        let initial = data_usage_info_for_test("bucket-a", 2, 84, SystemTime::now());
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((serde_json::to_vec(&initial).expect("initial usage snapshot should encode"), 1)),
                error_after_commit_put: Some(1),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_object_with_retries(
            store.as_ref(),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            "bucket-a",
            0,
            None,
            None,
        )
        .await
        .expect("final-attempt read-back should confirm the ambiguous committed removal");

        let state = store.state.lock().await;
        let saved = serde_json::from_slice::<DataUsageInfo>(&state.object.as_ref().expect("usage snapshot should remain").0)
            .expect("saved usage snapshot should decode");
        assert_eq!(state.put_count, 1);
        assert!(!saved.buckets_usage.contains_key("bucket-a"));
        assert!(!saved.bucket_sizes.contains_key("bucket-a"));
    }

    #[tokio::test]
    async fn remove_bucket_usage_updates_primary_and_backup_snapshots() {
        let now = SystemTime::now();
        let primary = data_usage_info_for_test("bucket-a", 2, 84, now);
        let mut backup = primary.clone();
        backup.buckets_usage.insert(
            "bucket-b".to_string(),
            BucketUsageInfo {
                objects_count: 3,
                versions_count: 3,
                size: 126,
                ..Default::default()
            },
        );
        backup.bucket_sizes.insert("bucket-b".to_string(), 126);
        backup.buckets_count = 2;
        backup.calculate_totals();
        let store = Arc::new(UsageCasStore {
            state: Mutex::new(UsageCasState {
                object: Some((serde_json::to_vec(&primary).expect("primary usage snapshot should encode"), 1)),
                backup_object: Some((serde_json::to_vec(&backup).expect("backup usage snapshot should encode"), 1)),
                ..Default::default()
            }),
        });

        remove_bucket_usage_from_backend_with_store(store.as_ref(), "bucket-a")
            .await
            .expect("bucket removal should update both usage snapshots");

        let state = store.state.lock().await;
        let primary = serde_json::from_slice::<DataUsageInfo>(&state.object.as_ref().expect("primary snapshot should remain").0)
            .expect("primary snapshot should decode");
        let backup =
            serde_json::from_slice::<DataUsageInfo>(&state.backup_object.as_ref().expect("backup snapshot should remain").0)
                .expect("backup snapshot should decode");
        assert_eq!(state.put_count, 2);
        assert!(!data_usage_contains_bucket(&primary, "bucket-a"));
        assert!(!data_usage_contains_bucket(&backup, "bucket-a"));
        assert_eq!(
            backup
                .buckets_usage
                .get("bucket-b")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((3, 126))
        );
    }

    #[tokio::test]
    #[serial]
    async fn clear_bucket_usage_memory_prevents_deleted_bucket_overlay() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 1, 42, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_object_delete_memory("bucket-a", 42, true).await;
        clear_bucket_usage_memory("bucket-a", None)
            .await
            .expect("bucket usage memory cleanup should succeed");

        let mut response = DataUsageInfo {
            last_update: Some(SystemTime::now()),
            ..Default::default()
        };
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.buckets_count, 0);
        assert_eq!(response.objects_total_count, 0);
        assert!(!response.buckets_usage.contains_key("bucket-a"));
        assert!(!response.bucket_sizes.contains_key("bucket-a"));
    }

    #[tokio::test]
    #[serial]
    async fn memory_overlay_preserves_object_count_for_overwrite() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 1, 10, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_object_write_memory("bucket-a", Some(10), 20).await;

        let mut response = persisted.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 1);
        assert_eq!(response.objects_total_size, 20);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((1, 20))
        );
    }

    #[tokio::test]
    #[serial]
    async fn partial_usage_is_observational_not_authoritative_for_quota() {
        clear_usage_memory_cache_for_test().await;

        let mut partial = data_usage_info_for_test("bucket-a", 10, 100, SystemTime::now());
        partial.usage_snapshot_complete = false;
        partial.usage_snapshot_partial = true;
        replace_bucket_usage_memory_from_info(&partial).await;

        assert_eq!(get_bucket_usage_memory("bucket-a").await, None);
    }

    #[tokio::test]
    #[serial]
    async fn complete_scanner_cycle_with_carried_bucket_preserves_legacy_quota_floor() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "partial-carried-quota";
        let mut baseline = data_usage_info_for_test(bucket, 2, 100, SystemTime::UNIX_EPOCH + Duration::from_secs(100));
        baseline.scanner_epoch = Some(7);
        baseline.scanner_cycle = Some(10);
        baseline.usage_snapshot_converged = Some(true);
        replace_bucket_usage_memory_from_info(&baseline).await;
        record_bucket_object_write_memory(bucket, None, 25).await;
        record_bucket_object_delete_memory(bucket, 20, true).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(125));
        let mutation_time = memory_cache().read().await[bucket].usage_updated_at;

        let mut carried = baseline;
        carried.last_update = Some(mutation_time + Duration::from_secs(1));
        carried.scanner_cycle = Some(11);
        carried.usage_snapshot_converged = Some(false);
        carried.usage_snapshot_pending_buckets = vec![bucket.to_string()];
        assert!(carried.usage_snapshot_complete);
        replace_bucket_usage_memory_from_info(&carried).await;
        assert_eq!(
            get_bucket_usage_memory(bucket).await,
            Some(125),
            "Complete with a carried certified value must retain positive deltas and the delete hold"
        );

        let mut reconciled = data_usage_info_for_test(bucket, 2, 105, mutation_time + Duration::from_secs(2));
        reconciled.scanner_epoch = Some(7);
        reconciled.scanner_cycle = Some(12);
        reconciled.usage_snapshot_converged = Some(true);
        replace_bucket_usage_memory_from_info(&reconciled).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(105));
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test]
    #[serial]
    async fn stale_quota_uses_complete_baseline_plus_positive_deltas() {
        clear_usage_memory_cache_for_test().await;

        let baseline = data_usage_info_for_test("bucket-a", 1, 100, SystemTime::now());
        replace_bucket_usage_memory_from_info(&baseline).await;
        record_bucket_object_write_memory("bucket-a", None, 25).await;

        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(125));
    }

    #[tokio::test]
    #[serial]
    async fn negative_delta_waits_for_set_reconciliation() {
        clear_usage_memory_cache_for_test().await;

        let baseline = data_usage_info_for_test("bucket-a", 1, 100, SystemTime::UNIX_EPOCH + Duration::from_secs(100));
        replace_bucket_usage_memory_from_info(&baseline).await;
        record_bucket_object_delete_memory("bucket-a", 25, true).await;

        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(100));

        // Simulate a process restart: the request-path overlay is gone, but
        // the persisted authoritative snapshot is still the pre-reconciliation
        // baseline. Quota must remain conservative until a complete scanner
        // result proves the delete.
        clear_usage_memory_cache_for_test().await;
        replace_bucket_usage_memory_from_info(&baseline).await;
        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(100));

        let reconciled = data_usage_info_for_test("bucket-a", 0, 75, SystemTime::UNIX_EPOCH + Duration::from_secs(101));
        replace_bucket_usage_memory_from_info(&reconciled).await;
        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(75));
    }

    #[tokio::test]
    #[serial]
    async fn negative_delta_releases_when_scanner_confirms_bytes_before_counts() {
        clear_usage_memory_cache_for_test().await;

        let baseline = data_usage_info_for_test("bucket-a", 2, 768, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&baseline).await;
        record_bucket_object_delete_memory("bucket-a", 512, true).await;
        let mutation_update = memory_cache()
            .read()
            .await
            .get("bucket-a")
            .expect("delete usage should remain cached")
            .usage_updated_at;

        // Windows SystemTime has 100 ns resolution; retain strict ordering there.
        let stale = data_usage_info_for_test("bucket-a", 2, 768, mutation_update + Duration::from_micros(1));
        replace_bucket_usage_memory_from_info(&stale).await;
        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(768));

        let mut too_old_matching = data_usage_info_for_test("bucket-a", 1, 256, mutation_update - Duration::from_micros(1));
        too_old_matching
            .buckets_usage
            .get_mut("bucket-a")
            .expect("matching bucket usage should exist")
            .versions_count = 2;
        too_old_matching.calculate_totals();
        replace_bucket_usage_memory_from_info(&too_old_matching).await;
        assert_eq!(
            get_bucket_usage_memory("bucket-a").await,
            Some(768),
            "a matching byte total from before the delete cannot release the hold"
        );

        let mut reconciled = data_usage_info_for_test("bucket-a", 1, 256, mutation_update + Duration::from_micros(2));
        reconciled
            .buckets_usage
            .get_mut("bucket-a")
            .expect("reconciled bucket usage should exist")
            .versions_count = 2;
        reconciled.calculate_totals();
        replace_bucket_usage_memory_from_info(&reconciled).await;

        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(256));
        let cached = memory_cache().read().await;
        let usage = cached.get("bucket-a").expect("reconciled usage should remain cached");
        assert_eq!((usage.usage.objects_count, usage.usage.versions_count), (1, 1));
        assert!(usage.stale_snapshot_pending);
        assert_eq!(usage.pending_negative_delta, 0);
    }

    #[tokio::test]
    #[serial]
    async fn negative_delta_releases_when_complete_snapshot_omits_empty_bucket() {
        clear_usage_memory_cache_for_test().await;

        let baseline = data_usage_info_for_test("bucket-a", 1, 512, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&baseline).await;
        record_bucket_object_delete_memory("bucket-a", 512, true).await;
        let mutation_update = memory_cache()
            .read()
            .await
            .get("bucket-a")
            .expect("delete usage should remain cached")
            .usage_updated_at;

        let complete_empty = DataUsageInfo {
            last_update: Some(mutation_update + Duration::from_micros(1)),
            usage_snapshot_complete: true,
            ..Default::default()
        };
        replace_bucket_usage_memory_from_info(&complete_empty).await;

        assert_eq!(get_bucket_usage_memory("bucket-a").await, Some(0));
    }

    #[tokio::test]
    #[serial]
    async fn memory_overlay_counts_versioned_overwrite_as_new_version() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 1, 10, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_object_version_write_memory("bucket-a", Some(10), 20).await;

        let mut response = persisted.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 1);
        assert_eq!(response.versions_total_count, 2);
        assert_eq!(response.objects_total_size, 30);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.versions_count, usage.size)),
            Some((1, 2, 30))
        );
    }

    /// rustfs/backlog#1009: with an unknown previous state, only the
    /// always-correct components are recorded — bytes are added and a
    /// versioned write adds a version, but objects_count never moves.
    #[tokio::test]
    #[serial]
    async fn memory_overlay_unknown_previous_adds_size_only_for_unversioned_write() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 1, 10, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_object_write_unknown_previous_memory("bucket-a", 20, false).await;

        let mut response = persisted.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 1);
        assert_eq!(response.versions_total_count, 1);
        assert_eq!(response.objects_total_size, 30);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.versions_count, usage.size)),
            Some((1, 1, 30))
        );
    }

    #[tokio::test]
    #[serial]
    async fn memory_overlay_unknown_previous_adds_size_and_version_for_versioned_write() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 1, 10, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_object_write_unknown_previous_memory("bucket-a", 20, true).await;

        let mut response = persisted.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 1);
        assert_eq!(response.versions_total_count, 2);
        assert_eq!(response.objects_total_size, 30);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.versions_count, usage.size)),
            Some((1, 2, 30))
        );
    }

    #[tokio::test]
    #[serial]
    async fn memory_overlay_records_delete_marker_without_removing_versions() {
        clear_usage_memory_cache_for_test().await;

        let persisted = data_usage_info_for_test("bucket-a", 2, 30, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&persisted).await;
        record_bucket_delete_marker_memory("bucket-a").await;

        let mut response = persisted.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 2);
        assert_eq!(response.versions_total_count, 2);
        assert_eq!(response.delete_markers_total_count, 1);
        assert_eq!(response.objects_total_size, 30);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| { (usage.objects_count, usage.versions_count, usage.delete_markers_count, usage.size,) }),
            Some((2, 2, 1, 30))
        );
    }

    #[tokio::test]
    #[serial]
    async fn put_usage_charges_the_replaced_version_and_counts_markers_separately() {
        let bucket = "put-usage-versions";
        let baseline = BucketUsageInfo {
            objects_count: 1,
            versions_count: 2,
            size: 90,
            ..Default::default()
        };
        let null = ObjectInfo {
            size: 20,
            actual_size: 20,
            ..Default::default()
        };
        let marker = ObjectInfo {
            delete_marker: true,
            ..Default::default()
        };
        for (mut initial, had_live, replaced, expected) in [
            (baseline.clone(), true, Some(&null), (100, 1, 2, 0)),
            (baseline.clone(), true, None, (120, 1, 3, 0)),
            (baseline, true, Some(&marker), (120, 1, 3, 0)),
            (BucketUsageInfo::default(), false, Some(&marker), (30, 1, 1, 0)),
        ] {
            initial.delete_markers_count = u64::from(replaced.is_some_and(|version| version.delete_marker));
            clear_usage_memory_cache_for_test().await;
            replace_bucket_usage_memory_from_authoritative(bucket, initial, SystemTime::now()).await;
            let receipt = PutUsageReceipt::from_predecessors(had_live, replaced).expect("valid version sizes");
            receipt.record(bucket, 30).await;
            let cache = memory_cache().read().await;
            let usage = &cache[bucket].usage;
            assert_eq!(
                (usage.size, usage.objects_count, usage.versions_count, usage.delete_markers_count),
                expected
            );
        }
        clear_usage_memory_cache_for_test().await;
    }

    #[tokio::test]
    #[serial]
    async fn authoritative_versioned_refresh_replaces_stale_dirty_memory() {
        clear_usage_memory_cache_for_test().await;

        let old_persisted = data_usage_info_for_test("bucket-a", 0, 0, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&old_persisted).await;
        record_bucket_object_write_memory("bucket-a", None, 15).await;

        let authoritative = BucketUsageInfo {
            objects_count: 1,
            versions_count: 1,
            delete_markers_count: 1,
            size: 10,
            ..Default::default()
        };
        replace_bucket_usage_memory_from_authoritative("bucket-a", authoritative.clone(), SystemTime::now()).await;

        let mut response = old_persisted.clone();
        response.buckets_usage.insert("bucket-a".to_string(), authoritative);
        response.bucket_sizes.insert("bucket-a".to_string(), 10);
        response.calculate_totals();

        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 1);
        assert_eq!(response.versions_total_count, 1);
        assert_eq!(response.delete_markers_total_count, 1);
        assert_eq!(response.objects_total_size, 10);
        assert_eq!(
            response.buckets_usage.get("bucket-a").map(|usage| (
                usage.objects_count,
                usage.versions_count,
                usage.delete_markers_count,
                usage.size
            )),
            Some((1, 1, 1, 10))
        );
    }

    #[tokio::test]
    #[serial]
    async fn authoritative_versioned_refresh_preserves_newer_dirty_memory() {
        clear_usage_memory_cache_for_test().await;

        let old_persisted = data_usage_info_for_test("bucket-a", 0, 0, SystemTime::now() - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&old_persisted).await;
        let refresh_started = SystemTime::now() - Duration::from_secs(1);
        record_bucket_object_write_memory("bucket-a", None, 15).await;

        replace_bucket_usage_memory_from_authoritative(
            "bucket-a",
            BucketUsageInfo {
                objects_count: 1,
                versions_count: 1,
                delete_markers_count: 1,
                size: 10,
                ..Default::default()
            },
            refresh_started,
        )
        .await;

        let mut response = old_persisted.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 1);
        assert_eq!(response.versions_total_count, 1);
        assert_eq!(response.delete_markers_total_count, 0);
        assert_eq!(response.objects_total_size, 15);
        assert_eq!(
            response.buckets_usage.get("bucket-a").map(|usage| (
                usage.objects_count,
                usage.versions_count,
                usage.delete_markers_count,
                usage.size
            )),
            Some((1, 1, 0, 15))
        );
    }

    #[tokio::test]
    #[serial]
    async fn scanner_sync_preserves_dirty_delete_marker_with_later_snapshot() {
        clear_usage_memory_cache_for_test().await;

        let now = SystemTime::now();
        let old_persisted = data_usage_info_for_test("bucket-a", 2, 30, now - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&old_persisted).await;
        record_bucket_delete_marker_memory("bucket-a").await;

        let scanner_without_marker = data_usage_info_for_test("bucket-a", 2, 30, now + Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&scanner_without_marker).await;

        let mut response = scanner_without_marker.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 2);
        assert_eq!(response.versions_total_count, 2);
        assert_eq!(response.delete_markers_total_count, 1);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| { (usage.objects_count, usage.versions_count, usage.delete_markers_count, usage.size,) }),
            Some((2, 2, 1, 30))
        );
    }

    #[tokio::test]
    #[serial]
    async fn memory_overlay_does_not_replace_newer_persisted_usage() {
        clear_usage_memory_cache_for_test().await;

        let now = SystemTime::now();
        let old_persisted = data_usage_info_for_test("bucket-a", 1, 42, now - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&old_persisted).await;
        record_bucket_object_delete_memory("bucket-a", 42, true).await;

        let mut newer_persisted = data_usage_info_for_test("bucket-a", 2, 84, now + Duration::from_secs(10));
        apply_bucket_usage_memory_overlay(&mut newer_persisted).await;

        assert_eq!(newer_persisted.objects_total_count, 2);
        assert_eq!(newer_persisted.objects_total_size, 84);
        assert_eq!(
            newer_persisted
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((2, 84))
        );
    }

    #[tokio::test]
    #[serial]
    async fn scanner_snapshot_can_reduce_object_layer_refreshed_memory_usage() {
        clear_usage_memory_cache_for_test().await;

        let now = SystemTime::now();
        replace_bucket_usage_memory_from_authoritative(
            "bucket-a",
            BucketUsageInfo {
                objects_count: 100,
                versions_count: 100,
                size: 1_000,
                ..Default::default()
            },
            now,
        )
        .await;

        let scanner_decrease = data_usage_info_for_test("bucket-a", 60, 600, now + Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&scanner_decrease).await;

        let mut response = scanner_decrease.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 60);
        assert_eq!(response.objects_total_size, 600);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((60, 600))
        );
    }

    #[tokio::test]
    #[serial]
    async fn scanner_backend_snapshot_can_reduce_backend_memory_usage() {
        clear_usage_memory_cache_for_test().await;

        let now = SystemTime::now();
        let complete_snapshot = data_usage_info_for_test("bucket-a", 100, 1_000, now);
        replace_bucket_usage_memory_from_info(&complete_snapshot).await;

        let scanner_decrease = data_usage_info_for_test("bucket-a", 60, 600, now + Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&scanner_decrease).await;

        let mut response = scanner_decrease.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 60);
        assert_eq!(response.objects_total_size, 600);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((60, 600))
        );
    }

    #[tokio::test]
    #[serial]
    async fn complete_scanner_cycles_reconcile_expired_dirty_usage() {
        for (remaining_objects, omit_bucket) in [(0, false), (1, false), (0, true)] {
            clear_usage_memory_cache_for_test().await;
            let bucket = "expired-dirty-usage";
            let baseline = data_usage_info_for_test(bucket, 0, 0, SystemTime::now());
            replace_bucket_usage_memory_from_info(&baseline).await;
            record_bucket_object_write_memory(bucket, None, 42).await;
            record_bucket_object_write_memory(bucket, None, 42).await;

            // Lifecycle deletion bypasses request-layer memory accounting.
            // Repeated complete scans must eventually replace that dirty overlay.
            for cycle in 1..=3 {
                let mut snapshot = data_usage_info_for_test(bucket, remaining_objects, remaining_objects * 42, SystemTime::now());
                snapshot.scanner_epoch = Some(7);
                snapshot.scanner_cycle = Some(cycle);
                if omit_bucket {
                    snapshot.buckets_usage.clear();
                    snapshot.bucket_sizes.clear();
                    snapshot.buckets_count = 0;
                    snapshot.calculate_totals();
                }
                replace_bucket_usage_memory_from_info(&snapshot).await;
                if cycle == 3 {
                    apply_bucket_usage_memory_overlay_if_authoritative(&mut snapshot, true).await;
                    assert_eq!(snapshot.objects_total_count, remaining_objects);
                    assert_eq!(snapshot.objects_total_size, remaining_objects * 42);
                    if omit_bucket {
                        assert!(!snapshot.buckets_usage.contains_key(bucket));
                    } else {
                        assert_eq!(snapshot.buckets_usage[bucket].objects_count, remaining_objects);
                        assert_eq!(snapshot.buckets_usage[bucket].size, remaining_objects * 42);
                    }
                }
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn expiry_receipts_exclude_refresh_until_committed_or_cancelled() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "expiry-receipt";
        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 2, 84, SystemTime::now())).await;
        let first = begin_expiry_usage_accounting(bucket).await;
        let cancelled = begin_expiry_usage_accounting(bucket).await;
        let mut after_delete = data_usage_info_for_test(bucket, 1, 42, SystemTime::now());
        after_delete.scanner_epoch = Some(7);
        after_delete.scanner_cycle = Some(10);
        after_delete.usage_snapshot_converged = Some(true);
        replace_bucket_usage_memory_from_info(&after_delete).await;
        assert_eq!(memory_cache().read().await[bucket].usage.size, 84);
        first.commit(42).await;
        assert_eq!(memory_cache().read().await[bucket].usage.size, 42);

        let mut omitted = data_usage_info_for_test(bucket, 0, 0, SystemTime::now());
        omitted.buckets_usage.clear();
        omitted.bucket_sizes.clear();
        omitted.buckets_count = 0;
        omitted.calculate_totals();
        replace_bucket_usage_memory_from_info(&omitted).await;
        assert_eq!(memory_cache().read().await[bucket].usage.size, 42);
        drop(cancelled);
        assert_eq!(
            memory_cache().read().await[bucket]
                .in_flight_expirations
                .load(Ordering::Acquire),
            0
        );

        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 1, 42, SystemTime::now())).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(42));
    }

    #[tokio::test]
    #[serial]
    async fn cancelled_expiry_receipt_reconciles_without_another_mutation() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "expiry-cancelled-after-delete";
        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 0, 0, SystemTime::now())).await;
        record_bucket_object_write_memory(bucket, None, 42).await;
        record_bucket_object_write_memory(bucket, None, 42).await;
        let receipt = begin_expiry_usage_accounting(bucket).await;

        // Storage has deleted one object, but the task has not committed its
        // memory receipt. Even two complete scans must not replace its baseline.
        let mut scanned = data_usage_info_for_test(bucket, 1, 42, SystemTime::now());
        scanned.scanner_epoch = Some(7);
        for cycle in [10, 11] {
            scanned.scanner_cycle = Some(cycle);
            replace_bucket_usage_memory_from_info(&scanned).await;
            assert_eq!(get_bucket_usage_memory(bucket).await, Some(84));
        }
        drop(receipt);

        for (cycle, expected) in [(12, 84), (13, 42)] {
            scanned.scanner_cycle = Some(cycle);
            replace_bucket_usage_memory_from_info(&scanned).await;
            assert_eq!(get_bucket_usage_memory(bucket).await, Some(expected));
            let mut displayed = scanned.clone();
            apply_bucket_usage_memory_overlay(&mut displayed).await;
            assert_eq!(displayed.buckets_usage[bucket].size, expected);
            assert_eq!(displayed.buckets_usage[bucket].objects_count, expected / 42);
        }
    }

    #[tokio::test]
    #[serial]
    async fn expiry_restart_reloads_durable_usage_without_persisting_the_overlay() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let bucket = "expiry-restart";
        clear_usage_memory_cache_for_test().await;
        let baseline = data_usage_info_for_test(bucket, 2, 84, SystemTime::now());
        store_data_usage_in_backend(baseline.clone(), store.clone())
            .await
            .expect("persist the pre-expiration scanner snapshot");
        replace_bucket_usage_memory_from_info(&baseline).await;
        begin_expiry_usage_accounting(bucket).await.commit(42).await;
        let mut displayed = baseline.clone();
        apply_bucket_usage_memory_overlay(&mut displayed).await;
        assert_eq!(displayed.buckets_usage[bucket].size, 42);
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(84));

        // Recreate only process-local usage state, then use the real backend
        // loader. This is a restart-state regression, not a process restart E2E.
        clear_usage_memory_cache_for_test().await;
        invalidate_data_usage_snapshot_cache().await;
        let recovered = load_data_usage_from_backend_cached(store.clone())
            .await
            .expect("reload the durable pre-expiration snapshot");
        assert_eq!(recovered.buckets_usage[bucket].size, 84);
        replace_bucket_usage_memory_from_info(&recovered).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(84));

        let confirmed = data_usage_info_for_test(bucket, 1, 42, SystemTime::now());
        store_data_usage_in_backend(confirmed, store.clone())
            .await
            .expect("persist scanner confirmation without another object mutation");
        let recovered = load_data_usage_from_backend_cached(store.clone())
            .await
            .expect("reload the confirmed snapshot");
        replace_bucket_usage_memory_from_info(&recovered).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(42));

        // Historical overlay drift must not contaminate the persisted scan.
        record_bucket_object_write_memory(bucket, None, 42).await;
        clear_usage_memory_cache_for_test().await;
        invalidate_data_usage_snapshot_cache().await;
        let mut recovered = load_data_usage_from_backend_cached(store)
            .await
            .expect("reload the confirmed snapshot after losing the stale overlay");
        replace_bucket_usage_memory_from_info(&recovered).await;
        apply_bucket_usage_memory_overlay(&mut recovered).await;
        assert_eq!(recovered.buckets_usage[bucket].objects_count, 1);
        assert_eq!(recovered.buckets_usage[bucket].size, 42);
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(42));
        clear_usage_memory_cache_for_test().await;
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn expiry_receipt_cannot_credit_a_replaced_bucket_cache() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "expiry-recreated";
        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 1, 42, SystemTime::now())).await;
        let receipt = begin_expiry_usage_accounting(bucket).await;
        clear_usage_memory_cache_for_test().await;
        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 2, 84, SystemTime::now())).await;
        receipt.commit(42).await;
        assert_eq!(memory_cache().read().await[bucket].usage.objects_count, 2);
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(84));
    }

    #[tokio::test]
    #[serial]
    async fn quota_delete_tranches_advance_despite_newer_mutations() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "expiry-busy-quota";
        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 10, 420, SystemTime::now())).await;
        record_bucket_object_delete_memory(bucket, 42, true).await;
        let mut observation = data_usage_info_for_test(bucket, 9, 378, SystemTime::now());
        observation.scanner_epoch = Some(7);
        observation.scanner_cycle = Some(10);
        record_bucket_object_write_memory(bucket, None, 42).await;
        replace_bucket_usage_memory_from_info(&observation).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(462));

        for (epoch, cycle, partial, old_time) in [
            (8, 10, false, false),
            (6, 11, false, false),
            (7, 11, true, false),
            (7, 11, false, true),
        ] {
            let mut rejected = observation.clone();
            rejected.scanner_epoch = Some(epoch);
            rejected.scanner_cycle = Some(cycle);
            rejected.usage_snapshot_complete = !partial;
            rejected.usage_snapshot_partial = partial;
            if old_time {
                rejected.last_update = Some(SystemTime::UNIX_EPOCH);
            }
            replace_bucket_usage_memory_from_info(&rejected).await;
            assert_eq!(memory_cache().read().await[bucket].pending_negative_delta, 42);
        }

        observation.last_update = Some(SystemTime::now());
        observation.scanner_cycle = Some(11);
        // A newer delete must stay charged, without delaying the older receipt.
        record_bucket_object_delete_memory(bucket, 42, true).await;
        record_bucket_object_write_memory(bucket, None, 42).await;
        replace_bucket_usage_memory_from_info(&observation).await;
        assert_eq!(memory_cache().read().await[bucket].pending_negative_delta, 42);
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(462));

        for cycle in [12, 13] {
            observation.last_update = Some(SystemTime::now());
            observation.scanner_cycle = Some(cycle);
            record_bucket_object_write_memory(bucket, None, 42).await;
            replace_bucket_usage_memory_from_info(&observation).await;
        }
        assert_eq!(memory_cache().read().await[bucket].pending_negative_delta, 0);
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(504));
    }

    #[tokio::test]
    #[serial]
    async fn quota_delete_hold_stays_bounded_with_deletes_after_every_observation() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "expiry-continuous-quota";
        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 10, 420, SystemTime::now())).await;
        record_bucket_object_delete_memory(bucket, 42, true).await;
        for cycle in 1..=12 {
            let mut observed = data_usage_info_for_test(bucket, 9, 378, SystemTime::now());
            observed.scanner_epoch = Some(7);
            observed.scanner_cycle = Some(cycle);
            record_bucket_object_write_memory(bucket, None, 42).await;
            record_bucket_object_delete_memory(bucket, 42, true).await;
            replace_bucket_usage_memory_from_info(&observed).await;
            let cache = memory_cache().read().await;
            assert_eq!(cache[bucket].usage.size, 378);
            assert!(
                cache[bucket].pending_negative_delta <= 126,
                "confirmed older deletes must leave the quota hold"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn dirty_usage_reconciliation_requires_a_later_complete_observation() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "dirty-observation-fence";
        let baseline = data_usage_info_for_test(bucket, 0, 0, SystemTime::now());
        replace_bucket_usage_memory_from_info(&baseline).await;
        record_bucket_object_write_memory(bucket, None, 42).await;
        let mutation_at = memory_cache().read().await[bucket].usage_updated_at;
        let mut first = data_usage_info_for_test(bucket, 0, 0, mutation_at);
        first.scanner_epoch = Some(7);
        first.scanner_cycle = Some(10);
        let mut partial = first.clone();
        partial.usage_snapshot_partial = true;
        partial.usage_snapshot_complete = false;
        replace_bucket_usage_memory_from_info(&partial).await;
        assert_eq!(memory_cache().read().await[bucket].pending_scanner_position, None);
        replace_bucket_usage_memory_from_info(&first).await;

        for (epoch, cycle, partial, update) in [
            (Some(7), Some(10), false, mutation_at),
            (Some(8), Some(10), false, mutation_at),
            (Some(6), Some(11), false, mutation_at),
            (Some(7), Some(9), false, mutation_at),
            (Some(7), Some(11), true, mutation_at),
            (None, Some(11), false, mutation_at),
            (Some(7), None, false, mutation_at),
            // Windows `SystemTime` stores 100 ns intervals, so a 1 ns offset is a no-op there.
            (Some(7), Some(11), false, mutation_at - Duration::from_micros(1)),
        ] {
            let mut snapshot = first.clone();
            snapshot.scanner_epoch = epoch;
            snapshot.scanner_cycle = cycle;
            snapshot.usage_snapshot_partial = partial;
            snapshot.usage_snapshot_complete = !partial;
            snapshot.last_update = Some(update);
            replace_bucket_usage_memory_from_info(&snapshot).await;
            apply_bucket_usage_memory_overlay_if_authoritative(&mut snapshot, true).await;
            assert_eq!(snapshot.objects_total_count, 1, "epoch={epoch:?}, cycle={cycle:?}, partial={partial}");
            assert_eq!(snapshot.objects_total_size, 42);
        }

        let mut successor = first;
        successor.scanner_epoch = Some(8);
        successor.scanner_cycle = Some(11);
        replace_bucket_usage_memory_from_info(&successor).await;
        apply_bucket_usage_memory_overlay_if_authoritative(&mut successor, true).await;
        assert_eq!(successor.objects_total_count, 0);
        assert_eq!(successor.objects_total_size, 0);
    }

    #[tokio::test]
    #[serial]
    async fn a_new_authoritative_mutation_restarts_reconciliation() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "dirty-mutation-fence";
        replace_bucket_usage_memory_from_info(&data_usage_info_for_test(bucket, 0, 0, SystemTime::now())).await;
        record_bucket_object_write_memory(bucket, None, 42).await;
        let mut snapshot = data_usage_info_for_test(bucket, 0, 0, SystemTime::now());
        snapshot.scanner_epoch = Some(7);
        snapshot.scanner_cycle = Some(10);
        replace_bucket_usage_memory_from_info(&snapshot).await;

        record_bucket_object_write_memory(bucket, None, 42).await;
        snapshot.last_update = Some(SystemTime::now());
        snapshot.scanner_cycle = Some(11);
        replace_bucket_usage_memory_from_info(&snapshot).await;
        let mut response = snapshot.clone();
        apply_bucket_usage_memory_overlay_if_authoritative(&mut response, true).await;
        assert_eq!(response.objects_total_count, 2);
        assert_eq!(response.objects_total_size, 84);

        snapshot.scanner_cycle = Some(12);
        replace_bucket_usage_memory_from_info(&snapshot).await;
        apply_bucket_usage_memory_overlay_if_authoritative(&mut snapshot, true).await;
        assert_eq!(snapshot.objects_total_count, 0);
        assert_eq!(snapshot.objects_total_size, 0);
    }

    #[tokio::test]
    #[serial]
    async fn converged_scans_repair_historical_usage_during_continuing_writes() {
        let bucket = "historical-busy";
        for position in [None, Some((7, 10))] {
            clear_usage_memory_cache_for_test().await;
            let mut baseline = data_usage_info_for_test(bucket, 436, 4_587_688_512, SystemTime::now());
            baseline.scanner_epoch = position.map(|value| value.0);
            baseline.scanner_cycle = position.map(|value| value.1);
            replace_bucket_usage_memory_from_info(&baseline).await;
            for objects in 1..=6 {
                record_bucket_object_write_memory(bucket, None, 42).await;
                let mut scanned = data_usage_info_for_test(bucket, objects, objects * 42, SystemTime::now());
                scanned.scanner_epoch = Some(7);
                scanned.scanner_cycle = Some(10 + objects);
                scanned.usage_snapshot_converged = Some(true);
                replace_bucket_usage_memory_from_info(&scanned).await;
                assert_eq!(get_bucket_usage_memory(bucket).await, Some(objects * 42));
                apply_bucket_usage_memory_overlay_if_authoritative(&mut scanned, true).await;
                assert_eq!(scanned.objects_total_count, objects);
                assert_eq!(scanned.objects_total_size, objects * 42);
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn converged_usage_refresh_requires_a_new_valid_scanner_generation() {
        let bucket = "converged-generation";
        for (converged, epoch, cycle, partial) in [
            (None, Some(7), Some(11), false),
            (Some(false), Some(7), Some(11), false),
            (Some(true), None, Some(11), false),
            (Some(true), Some(7), None, false),
            (Some(true), Some(7), Some(10), false),
            (Some(true), Some(8), Some(10), false),
            (Some(true), Some(6), Some(11), false),
            (Some(true), Some(7), Some(9), false),
            (Some(true), Some(7), Some(11), true),
        ] {
            clear_usage_memory_cache_for_test().await;
            let mut baseline = data_usage_info_for_test(bucket, 436, 4_587_688_512, SystemTime::now());
            baseline.scanner_epoch = Some(7);
            baseline.scanner_cycle = Some(10);
            replace_bucket_usage_memory_from_info(&baseline).await;
            record_bucket_object_write_memory(bucket, None, 42).await;
            let mut scanned = data_usage_info_for_test(bucket, 1, 42, SystemTime::now());
            scanned.usage_snapshot_converged = converged;
            scanned.scanner_epoch = epoch;
            scanned.scanner_cycle = cycle;
            scanned.usage_snapshot_partial = partial;
            replace_bucket_usage_memory_from_info(&scanned).await;
            assert_eq!(
                get_bucket_usage_memory(bucket).await,
                Some(4_587_688_554),
                "converged={converged:?}, epoch={epoch:?}, cycle={cycle:?}, partial={partial}"
            );
            scanned.usage_snapshot_converged = Some(true);
            scanned.scanner_epoch = Some(8);
            scanned.scanner_cycle = Some(11);
            scanned.usage_snapshot_partial = false;
            replace_bucket_usage_memory_from_info(&scanned).await;
            assert_eq!(get_bucket_usage_memory(bucket).await, Some(42));
        }
    }

    #[tokio::test]
    #[serial]
    async fn converged_usage_refresh_preserves_mutations_after_the_scan() {
        clear_usage_memory_cache_for_test().await;
        let bucket = "converged-write-race";
        let mut baseline = data_usage_info_for_test(bucket, 0, 0, SystemTime::now());
        baseline.scanner_epoch = Some(7);
        baseline.scanner_cycle = Some(10);
        replace_bucket_usage_memory_from_info(&baseline).await;
        record_bucket_object_write_memory(bucket, None, 42).await;
        let mut scanned = data_usage_info_for_test(bucket, 1, 42, SystemTime::now());
        scanned.scanner_epoch = Some(7);
        scanned.scanner_cycle = Some(11);
        scanned.usage_snapshot_converged = Some(true);
        record_bucket_object_write_memory(bucket, None, 42).await;
        let after_scan = scanned.last_update.expect("scanner timestamp") + Duration::from_secs(1);
        memory_cache()
            .write()
            .await
            .get_mut(bucket)
            .expect("dirty cache")
            .usage_updated_at = after_scan;
        replace_bucket_usage_memory_from_info(&scanned).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(84));
        apply_bucket_usage_memory_overlay_if_authoritative(&mut scanned, true).await;
        assert_eq!(scanned.objects_total_count, 2);
        assert_eq!(scanned.objects_total_size, 84);
        let mut successor = data_usage_info_for_test(bucket, 2, 84, after_scan);
        successor.scanner_epoch = Some(7);
        successor.scanner_cycle = Some(12);
        successor.usage_snapshot_converged = Some(true);
        replace_bucket_usage_memory_from_info(&successor).await;
        assert_eq!(get_bucket_usage_memory(bucket).await, Some(84));
    }

    #[tokio::test]
    #[serial]
    async fn fallback_observations_cannot_bypass_the_cached_scanner_generation() {
        let bucket = "historical-generation-floor";
        for (converged, epoch, first_cycle) in [(None, 7, 10), (Some(true), 7, 10), (None, 6, 21), (Some(true), 6, 21)] {
            clear_usage_memory_cache_for_test().await;
            let mut baseline = data_usage_info_for_test(bucket, 436, 4_587_688_512, SystemTime::now());
            baseline.scanner_epoch = Some(7);
            baseline.scanner_cycle = Some(20);
            replace_bucket_usage_memory_from_info(&baseline).await;
            record_bucket_object_write_memory(bucket, None, 42).await;
            // Wall clocks may step back; a timestamp alone cannot establish
            // that an asynchronously loaded generation includes this write.
            let update = memory_cache().read().await[bucket].usage_updated_at + Duration::from_secs(1);
            for cycle in first_cycle..first_cycle + 3 {
                let mut scanned = data_usage_info_for_test(bucket, 0, 0, update);
                scanned.scanner_epoch = Some(epoch);
                scanned.scanner_cycle = Some(cycle);
                scanned.usage_snapshot_converged = converged;
                replace_bucket_usage_memory_from_info(&scanned).await;
                assert_eq!(
                    get_bucket_usage_memory(bucket).await,
                    Some(4_587_688_554),
                    "older epoch/cycle cannot release quota: converged={converged:?}, epoch={epoch}, cycle={cycle}"
                );
                apply_bucket_usage_memory_overlay_if_authoritative(&mut scanned, true).await;
                assert_eq!(scanned.objects_total_count, 437);
                assert_eq!(scanned.objects_total_size, 4_587_688_554);
            }
            let mut successor = data_usage_info_for_test(bucket, 1, 42, update);
            successor.scanner_epoch = Some(8);
            successor.scanner_cycle = Some(21);
            successor.usage_snapshot_converged = Some(true);
            replace_bucket_usage_memory_from_info(&successor).await;
            assert_eq!(get_bucket_usage_memory(bucket).await, Some(42));
        }
    }

    #[tokio::test]
    #[serial]
    async fn matching_counts_cannot_discard_the_cached_scanner_generation() {
        let bucket = "matching-generation-floor";
        for position in [None, Some((7, 10))] {
            clear_usage_memory_cache_for_test().await;
            let mut baseline = data_usage_info_for_test(bucket, 2, 84, SystemTime::now());
            baseline.scanner_epoch = Some(7);
            baseline.scanner_cycle = Some(20);
            replace_bucket_usage_memory_from_info(&baseline).await;
            let mut matching = baseline.clone();
            matching.scanner_epoch = position.map(|value| value.0);
            matching.scanner_cycle = position.map(|value| value.1);
            replace_bucket_usage_memory_from_info(&matching).await;
            record_bucket_object_write_memory(bucket, None, 42).await;
            let update = memory_cache().read().await[bucket].usage_updated_at + Duration::from_secs(1);
            let mut older = data_usage_info_for_test(bucket, 0, 0, update);
            older.scanner_epoch = Some(7);
            older.scanner_cycle = Some(12);
            older.usage_snapshot_converged = Some(true);
            replace_bucket_usage_memory_from_info(&older).await;
            assert_eq!(get_bucket_usage_memory(bucket).await, Some(126));
            apply_bucket_usage_memory_overlay_if_authoritative(&mut older, true).await;
            assert_eq!(older.objects_total_count, 3);
            assert_eq!(older.objects_total_size, 126);
        }
    }

    #[tokio::test]
    #[serial]
    async fn authoritative_refresh_can_reduce_memory_usage() {
        clear_usage_memory_cache_for_test().await;

        let now = SystemTime::now();
        let complete_snapshot = data_usage_info_for_test("bucket-a", 100, 1_000, now);
        replace_bucket_usage_memory_from_info(&complete_snapshot).await;

        replace_bucket_usage_memory_from_authoritative(
            "bucket-a",
            BucketUsageInfo {
                objects_count: 60,
                versions_count: 60,
                size: 600,
                ..Default::default()
            },
            now + Duration::from_secs(10),
        )
        .await;

        let mut response = data_usage_info_for_test("bucket-a", 60, 600, now + Duration::from_secs(10));
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 60);
        assert_eq!(response.objects_total_size, 600);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((60, 600))
        );
    }

    #[tokio::test]
    #[serial]
    async fn scanner_sync_preserves_newer_memory_update() {
        clear_usage_memory_cache_for_test().await;

        let now = SystemTime::now();
        let old_persisted = data_usage_info_for_test("bucket-a", 1, 42, now - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&old_persisted).await;
        record_bucket_object_delete_memory("bucket-a", 42, true).await;

        let scanner_snapshot = data_usage_info_for_test("bucket-a", 1, 42, now - Duration::from_secs(5));
        replace_bucket_usage_memory_from_info(&scanner_snapshot).await;

        let mut response = scanner_snapshot.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 0);
        assert_eq!(response.objects_total_size, 0);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((0, 0))
        );
    }

    #[tokio::test]
    #[serial]
    async fn observed_admin_snapshot_preserves_unreconciled_mutations() {
        let bucket = "observed-mutations";
        for partial in [false, true] {
            for delete in [false, true] {
                for timestamp_offset in [0, 10] {
                    clear_usage_memory_cache_for_test().await;
                    let mut baseline = data_usage_info_for_test(bucket, 2, 20, SystemTime::now() - Duration::from_secs(10));
                    baseline.scanner_epoch = Some(4);
                    baseline.scanner_cycle = Some(10);
                    baseline.usage_snapshot_converged = Some(true);
                    replace_bucket_usage_memory_from_info(&baseline).await;
                    let (expected_count, expected_size) = if delete {
                        record_bucket_object_delete_memory(bucket, 10, true).await;
                        (1, 10)
                    } else {
                        record_bucket_object_write_memory(bucket, None, 10).await;
                        (3, 30)
                    };
                    let mutation_time = memory_cache().read().await[bucket].usage_updated_at;
                    let mut observed = baseline.clone();
                    observed.last_update = Some(mutation_time + Duration::from_secs(timestamp_offset));
                    observed.scanner_cycle = Some(11);
                    observed.usage_snapshot_complete = !partial;
                    observed.usage_snapshot_partial = partial;
                    observed.usage_snapshot_converged = Some(false);
                    observed.usage_snapshot_authoritative_baseline = Some(baseline.snapshot_identity());
                    if partial {
                        observed.usage_snapshot_set_states = vec![rustfs_data_usage::DataUsageSnapshotSetState {
                            pool_index: 0,
                            set_index: 0,
                            scanner_cycle: Some(11),
                            scanner_epoch: Some(4),
                            scan_plan_digest: Some([1; 32]),
                            complete: false,
                            tombstone: false,
                            observation_only: false,
                            segment_invalidation_proof: None,
                        }];
                        assert!(observed.is_valid_partial_snapshot());
                    }

                    // Observational saves invalidate the admin cache without reconciling
                    // memory. Selecting that newer view must not erase local mutations.
                    let (selected, current_format) = select_admin_data_usage_snapshot(baseline, true, Some(observed));
                    assert_eq!(selected.scanner_cycle, Some(11));
                    let (selected, _, _) = normalize_loaded_data_usage(selected, current_format).await;
                    let mut distributed = selected.clone();
                    apply_bucket_usage_memory_overlay_if_authoritative(&mut distributed, false).await;
                    assert_eq!((distributed.objects_total_count, distributed.objects_total_size), (2, 20));

                    let mut response = selected;
                    apply_bucket_usage_memory_overlay_if_authoritative(&mut response, true).await;
                    assert_eq!(
                        (response.objects_total_count, response.objects_total_size),
                        (expected_count, expected_size),
                        "partial={partial}, delete={delete}, timestamp_offset={timestamp_offset}"
                    );
                    assert_eq!(response.versions_total_count, expected_count);
                    assert_eq!(response.bucket_sizes[bucket], expected_size);
                    assert_eq!(response.buckets_usage[bucket].objects_count, expected_count);
                    assert_eq!(response.usage_snapshot_converged, Some(false));
                    assert_eq!(response.usage_snapshot_partial, partial);
                    let cache = memory_cache().read().await;
                    assert!(cache[bucket].dirty, "an admin read cannot acknowledge mutations");
                    assert!(!cache[bucket].stale_snapshot_pending);
                    assert_eq!(cache[bucket].pending_scanner_position, None);
                    drop(cache);

                    // A later converged scan can legitimately correct the count downward;
                    // the display fix must not retain dirty counts or a historical maximum.
                    let mut converged = data_usage_info_for_test(bucket, 0, 0, mutation_time + Duration::from_secs(20));
                    converged.scanner_epoch = Some(4);
                    converged.scanner_cycle = Some(12);
                    converged.usage_snapshot_converged = Some(true);
                    replace_bucket_usage_memory_from_info(&converged).await;
                    apply_bucket_usage_memory_overlay_if_authoritative(&mut converged, true).await;
                    assert_eq!((converged.objects_total_count, converged.objects_total_size), (0, 0));
                    assert!(!memory_cache().read().await[bucket].dirty);
                }
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn observed_admin_snapshot_does_not_overlay_clean_or_unknown_usage() {
        let bucket = "observed-baseline";
        for unknown in [false, true] {
            clear_usage_memory_cache_for_test().await;
            let baseline = data_usage_info_for_test(bucket, 2, 20, SystemTime::now() - Duration::from_secs(10));
            replace_bucket_usage_memory_from_info(&baseline).await;
            if unknown {
                memory_cache().write().await.insert(
                    bucket.to_string(),
                    cached_bucket_usage_from_backend(BucketUsageInfo::default(), SystemTime::UNIX_EPOCH, false),
                );
                record_bucket_object_write_memory(bucket, None, 10).await;
            }
            let mutation_time = memory_cache().read().await[bucket].usage_updated_at;
            let mut observed = data_usage_info_for_test(bucket, 100, 1_000, mutation_time + Duration::from_secs(10));
            observed.usage_snapshot_converged = Some(false);
            observed.usage_snapshot_authoritative_baseline = Some(baseline.snapshot_identity());
            let (mut response, _) = select_admin_data_usage_snapshot(baseline, true, Some(observed));
            apply_bucket_usage_memory_overlay_if_authoritative(&mut response, true).await;
            assert_eq!((response.objects_total_count, response.objects_total_size), (100, 1_000));
            assert_eq!(response.usage_snapshot_complete, !unknown);
            assert_eq!(response.usage_snapshot_converged, Some(false));
        }
    }

    #[tokio::test]
    #[serial]
    async fn scanner_sync_preserves_dirty_memory_update_with_later_partial_snapshot() {
        clear_usage_memory_cache_for_test().await;

        let now = SystemTime::now();
        let old_persisted = data_usage_info_for_test("bucket-a", 900, 9_000, now - Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&old_persisted).await;

        for _ in 0..100 {
            record_bucket_object_write_memory("bucket-a", None, 10).await;
        }

        let scanner_partial = data_usage_info_for_test("bucket-a", 950, 9_500, now + Duration::from_secs(10));
        replace_bucket_usage_memory_from_info(&scanner_partial).await;

        let mut response = scanner_partial.clone();
        apply_bucket_usage_memory_overlay(&mut response).await;

        assert_eq!(response.objects_total_count, 1000);
        assert_eq!(response.objects_total_size, 10_000);
        assert_eq!(
            response
                .buckets_usage
                .get("bucket-a")
                .map(|usage| (usage.objects_count, usage.size)),
            Some((1000, 10_000))
        );
    }

    // --- CompressionTotalState tests ---

    /// Reset the compression total cache to a known state for isolated tests.
    async fn reset_compression_cache(state: CompressionTotalState) {
        *COMPRESSION_TOTAL_MEMORY_CACHE.write().await = Some(state);
    }

    #[test]
    fn compression_state_default_values() {
        let state = CompressionTotalState::default();
        assert!(!state.inited, "default state should not be inited");
        assert_eq!(state.ops_since_persist, 0);
        assert_eq!(state.info.original_bytes_total, 0);
        assert_eq!(state.info.compressed_bytes_total, 0);
        assert_eq!(state.info.compression_operations_total, 0);
    }

    #[tokio::test]
    #[serial]
    async fn record_compression_skips_when_not_inited() {
        let mut pre_state = CompressionTotalState::default();
        // Set known values that should remain unchanged when inited=false
        pre_state.info.original_bytes_total = 42;
        pre_state.info.compressed_bytes_total = 21;
        pre_state.info.compression_operations_total = 7;
        pre_state.ops_since_persist = 5;
        // inited is already false from default()

        reset_compression_cache(pre_state.clone()).await;

        // Call with sizes that would be accumulated if inited were true
        record_compression_total_memory(100, 50).await;

        let guard = COMPRESSION_TOTAL_MEMORY_CACHE.read().await;
        let state = guard.as_ref().expect("cache should contain a state");
        assert!(!state.inited);
        assert_eq!(state.info.original_bytes_total, 42, "original should be unchanged");
        assert_eq!(state.info.compressed_bytes_total, 21, "compressed should be unchanged");
        assert_eq!(state.info.compression_operations_total, 7, "operations should be unchanged");
        assert_eq!(state.ops_since_persist, 5, "ops_since_persist should be unchanged");
    }

    #[tokio::test]
    #[serial]
    async fn record_compression_accumulates_totals() {
        let state = CompressionTotalState {
            info: CompressionTotalInfo::default(),
            ops_since_persist: 0,
            last_persist: tokio::time::Instant::now(),
            inited: true,
            ..CompressionTotalState::default()
        };

        reset_compression_cache(state).await;

        for _ in 0..3 {
            record_compression_total_memory(100, 50).await;
        }

        let guard = COMPRESSION_TOTAL_MEMORY_CACHE.read().await;
        let state = guard.as_ref().expect("cache should contain a state");
        assert!(state.inited);
        assert!(state.dirty);
        assert_eq!(state.info.original_bytes_total, 300);
        assert_eq!(state.info.compressed_bytes_total, 150);
        assert_eq!(state.info.compression_operations_total, 3);
        assert_eq!(state.pending_delta.original_bytes_total, 300);
        assert_eq!(state.pending_delta.compressed_bytes_total, 150);
        assert_eq!(state.pending_delta.compression_operations_total, 3);
        assert_eq!(state.ops_since_persist, 3);
    }

    #[tokio::test]
    #[serial]
    async fn record_compression_triggers_persist_on_batch_full() {
        let _drain = COMPRESSION_PERSIST_SERIALIZER.lock().await;
        drop(_drain);
        // Simulate 99 previous records, so the next (100th) hits the batch threshold.
        let state = CompressionTotalState {
            info: CompressionTotalInfo {
                original_bytes_total: 9900,
                compressed_bytes_total: 4950,
                compression_operations_total: 99,
            },
            pending_delta: CompressionTotalInfo {
                original_bytes_total: 9900,
                compressed_bytes_total: 4950,
                compression_operations_total: 99,
            },
            dirty: true,
            has_persisted_once: false,
            ops_since_persist: 99,
            last_persist: tokio::time::Instant::now(),
            inited: true,
        };

        reset_compression_cache(state).await;

        // 100th record — should trigger the debounce flush.
        record_compression_total_memory(100, 50).await;

        let guard = COMPRESSION_TOTAL_MEMORY_CACHE.read().await;
        let state = guard.as_ref().expect("cache should contain a state");

        // Totals are correctly accumulated (not reset by the flush).
        assert_eq!(state.info.original_bytes_total, 10_000); // 9900 + 100
        assert_eq!(state.info.compressed_bytes_total, 5_000); // 4950 + 50
        assert_eq!(state.info.compression_operations_total, 100); // 99 + 1

        // Debounce counter is reset after the persist trigger.
        assert_eq!(state.ops_since_persist, 0);

        // last_persist was refreshed; it should be very recent.
        assert!(
            state.last_persist.elapsed() < Duration::from_secs(3),
            "last_persist should have been refreshed to now"
        );
    }

    #[tokio::test]
    #[serial]
    async fn clean_shutdown_skips_compression_persist_and_second_burst_is_interval_gated() {
        let _drain = COMPRESSION_PERSIST_SERIALIZER.lock().await;
        drop(_drain);
        let initial_last = tokio::time::Instant::now() - Duration::from_secs(5);
        let clean_state = CompressionTotalState {
            info: CompressionTotalInfo {
                original_bytes_total: 500,
                compressed_bytes_total: 250,
                compression_operations_total: 5,
            },
            pending_delta: CompressionTotalInfo::default(),
            dirty: false,
            has_persisted_once: false,
            ops_since_persist: 0,
            last_persist: initial_last,
            inited: true,
        };
        reset_compression_cache(clean_state).await;

        // Clean state (e.g. OTLP metrics enabled on 128 nodes with 0 local compression writes)
        // must take the zero-IO fast path without touching last_persist or backend locks.
        assert!(take_pending_compression_delta_for_flush(true).await.is_none());
        store_compression_total_in_backend().await;
        {
            let guard = COMPRESSION_TOTAL_MEMORY_CACHE.read().await;
            let state = guard.as_ref().expect("cache state");
            assert!(!state.dirty);
            assert_eq!(state.last_persist, initial_last);
        }

        // After has_persisted_once = true, another 100 ops within < 30s must stay buffered in memory
        // rather than hammering `.compression.json` every 100 PUTs.
        reset_compression_cache(CompressionTotalState {
            info: CompressionTotalInfo::default(),
            pending_delta: CompressionTotalInfo::default(),
            dirty: false,
            has_persisted_once: true,
            ops_since_persist: 99,
            last_persist: tokio::time::Instant::now(),
            inited: true,
        })
        .await;
        record_compression_total_memory(200, 100).await;
        let guard = COMPRESSION_TOTAL_MEMORY_CACHE.read().await;
        let state = guard.as_ref().expect("cache state");
        assert!(state.dirty, "within min interval, second burst must remain buffered");
        assert_eq!(state.ops_since_persist, 100);
        assert_eq!(state.pending_delta.original_bytes_total, 200);
    }

    #[tokio::test]
    #[serial]
    async fn compression_persist_raii_guard_releases_on_panic_and_shutdown_awaits_in_flight() {
        // 1. A panicked in-flight flush must automatically release the serializer lock via RAII Drop.
        let panic_task = tokio::spawn(async {
            let _guard = Arc::clone(&COMPRESSION_PERSIST_SERIALIZER)
                .try_lock_owned()
                .expect("serializer should be unlocked");
            panic!("simulated panic during background compression flush");
        });
        assert!(panic_task.await.is_err(), "simulated flush task must panic");
        assert!(
            Arc::clone(&COMPRESSION_PERSIST_SERIALIZER).try_lock_owned().is_ok(),
            "RAII guard must release serializer on panic"
        );

        // 2. Shutdown (`store_compression_total_in_backend`) must wait for an in-flight flush guard
        // before observing cache state and exiting.
        reset_compression_cache(CompressionTotalState {
            info: CompressionTotalInfo::default(),
            pending_delta: CompressionTotalInfo::default(),
            dirty: false,
            has_persisted_once: false,
            ops_since_persist: 0,
            last_persist: tokio::time::Instant::now(),
            inited: true,
        })
        .await;
        let in_flight_guard = Arc::clone(&COMPRESSION_PERSIST_SERIALIZER)
            .try_lock_owned()
            .expect("serializer should be free before shutdown test");
        let finished = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finished_flag = Arc::clone(&finished);
        let shutdown_task = tokio::spawn(async move {
            store_compression_total_in_backend().await;
            finished_flag.store(true, std::sync::atomic::Ordering::Release);
        });
        tokio::time::sleep(Duration::from_millis(30)).await;
        assert!(
            !finished.load(std::sync::atomic::Ordering::Acquire),
            "shutdown must await in-flight compression flush guard"
        );
        drop(in_flight_guard);
        tokio::time::timeout(Duration::from_secs(2), shutdown_task)
            .await
            .expect("shutdown should complete once in-flight guard drops")
            .expect("shutdown task must not panic");
        assert!(finished.load(std::sync::atomic::Ordering::Acquire));
    }

    #[test]
    fn backfill_degraded_baseline_rejects_incomplete_or_empty_partial_set_states() {
        let mut base_partial = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
            scanner_epoch: Some(4),
            scanner_cycle: Some(11),
            buckets_count: 1,
            buckets_usage: HashMap::from([(
                "quota-bucket".to_string(),
                BucketUsageInfo {
                    size: 0,
                    ..Default::default()
                },
            )]),
            bucket_sizes: HashMap::from([("quota-bucket".to_string(), 0)]),
            usage_snapshot_complete: false,
            usage_snapshot_partial: true,
            usage_snapshot_converged: Some(false),
            ..Default::default()
        };

        // Case 1: Empty set states on a partial snapshot must not inject a 0-byte baseline.
        let mut baseline = HashMap::new();
        backfill_degraded_baseline_from_observed(&mut baseline, &base_partial);
        assert!(
            baseline.is_empty(),
            "partial snapshot with empty set states must not backfill 0-byte quota baseline"
        );

        base_partial
            .usage_snapshot_set_states
            .push(rustfs_data_usage::DataUsageSnapshotSetState {
                tombstone: true,
                ..Default::default()
            });
        backfill_degraded_baseline_from_observed(&mut baseline, &base_partial);
        assert!(baseline.is_empty(), "tombstones alone cannot establish quota usage");

        // Case 2: Missing live set (scanner_cycle = None) must not backfill a partial 0-byte baseline.
        base_partial.usage_snapshot_set_states = vec![
            rustfs_data_usage::DataUsageSnapshotSetState {
                pool_index: 0,
                set_index: 0,
                scanner_epoch: Some(4),
                scanner_cycle: Some(11),
                scan_plan_digest: Some([1; 32]),
                complete: true,
                ..Default::default()
            },
            rustfs_data_usage::DataUsageSnapshotSetState {
                pool_index: 1,
                set_index: 0,
                scan_plan_digest: Some([1; 32]),
                ..Default::default()
            },
        ];
        let mut baseline = HashMap::new();
        backfill_degraded_baseline_from_observed(&mut baseline, &base_partial);
        assert!(
            baseline.is_empty(),
            "partial snapshot with an uncontributed live set must not backfill 0-byte quota baseline"
        );

        // Case 3: observation_only live set must not backfill a partial 0-byte baseline.
        base_partial.usage_snapshot_set_states[1].scanner_epoch = Some(4);
        base_partial.usage_snapshot_set_states[1].scanner_cycle = Some(11);
        base_partial.usage_snapshot_set_states[1].observation_only = true;
        let mut baseline = HashMap::new();
        backfill_degraded_baseline_from_observed(&mut baseline, &base_partial);
        assert!(
            baseline.is_empty(),
            "partial snapshot with an observation_only live set must not backfill 0-byte quota baseline"
        );

        base_partial.usage_snapshot_partial = false;
        backfill_degraded_baseline_from_observed(&mut baseline, &base_partial);
        assert!(baseline.is_empty(), "a complete flag cannot override missing live usage");
        base_partial.usage_snapshot_partial = true;

        // Control: when every live set has a usable scanned or retained generation, backfill is permitted.
        base_partial.usage_snapshot_set_states[1].observation_only = false;
        let mut baseline = HashMap::new();
        backfill_degraded_baseline_from_observed(&mut baseline, &base_partial);
        assert_eq!(baseline.get("quota-bucket"), Some(&0));
    }

    #[test]
    fn quota_sample_time_uses_only_the_matching_bucket_certificate() {
        let published = SystemTime::UNIX_EPOCH + Duration::from_secs(100);
        let measured = published - Duration::from_secs(40);
        let mut info = data_usage_info_for_test("sample", 1, 200, published);
        info.scanner_epoch = Some(2);
        info.scanner_cycle = Some(10);
        info.usage_snapshot_converged = Some(true);
        let id = uuid::Uuid::new_v4();
        let usage = info.buckets_usage.get_mut("sample").unwrap();
        usage.bucket_incarnation = Some(id.to_string());
        usage.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 2,
            cycle: 9,
            certified_at: measured,
        });
        usage.usage_value_state = Some(rustfs_data_usage::BucketUsageValueState::Carried);
        let mut snapshot = UsageSnapshot::new(info, false);
        assert_eq!(snapshot.quota_sample("sample", id), Some((200, Some(measured))));
        assert_eq!(snapshot.quota_sample("sample", uuid::Uuid::new_v4()), None);
        snapshot
            .info
            .buckets_usage
            .get_mut("sample")
            .unwrap()
            .usage_certification
            .as_mut()
            .unwrap()
            .cycle = 11;
        assert_eq!(snapshot.quota_sample("sample", id), Some((200, None)));
        snapshot.info.buckets_usage.get_mut("sample").unwrap().usage_certification = None;
        assert_eq!(snapshot.quota_sample("sample", id), Some((200, None)));
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_uses_only_local_committed_usage_for_the_current_incarnation() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::bucket::quota::checker::BucketQuotaSnapshot;
        use crate::config::com::save_config;
        use crate::layout::endpoints::SetupType;
        use crate::runtime::global::GLOBAL_OBJECT_API;

        struct RestoreStore(Option<Arc<ECStore>>);
        impl Drop for RestoreStore {
            fn drop(&mut self) {
                GLOBAL_OBJECT_API.store(self.0.take());
            }
        }

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        let (_other_dirs, other) = isolated_store_over_temp_disks().await;
        let bucket = format!("quota-usage-{}", uuid::Uuid::new_v4().simple());
        let mut baseline = data_usage_info_for_test(&bucket, 0, 0, SystemTime::now());
        baseline.scanner_epoch = Some(1);
        baseline.scanner_cycle = Some(1);
        baseline.usage_snapshot_converged = Some(true);
        bind_admin_usage_test_identities(&store, &mut baseline).await;
        store.ctx.update_erasure_type(SetupType::Erasure).await;
        other.ctx.update_erasure_type(SetupType::Erasure).await;
        let _restore = RestoreStore(GLOBAL_OBJECT_API.swap(Some(Arc::clone(&store))));
        save_config(
            Arc::clone(&store),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&baseline).expect("encode empty scanner baseline"),
        )
        .await
        .expect("save scanner baseline");
        invalidate_data_usage_snapshot_cache().await;
        replace_bucket_usage_memory_from_authoritative(&bucket, baseline.buckets_usage[&bucket].clone(), SystemTime::now()).await;
        let before = BucketQuotaSnapshot::read(Arc::clone(&store), &bucket, true)
            .await
            .expect("empty quota");
        let incarnation = before.bucket_incarnation;
        assert_eq!(before.used_bytes, Some(0));

        let mut payload = PutObjReader::from_vec(vec![1; 4096]);
        store
            .put_object(&bucket, "sample.bin", &mut payload, &ObjectOptions::default())
            .await
            .expect("commit PUT");
        // Apply the successful PUT receipt exactly as the S3 request path does.
        record_bucket_object_write_memory(&bucket, None, 4096).await;
        let after = BucketQuotaSnapshot::read(Arc::clone(&store), &bucket, true)
            .await
            .expect("updated usage");
        assert_eq!(after.used_bytes, Some(4096));
        assert_eq!(after.quota_revision, before.quota_revision);
        assert_eq!(
            load_bucket_usage_from_backend_cached(Arc::clone(&store), &bucket, incarnation)
                .await
                .expect("unchanged scanner"),
            Some(0)
        );

        // Even a caller passing the published bucket's exact UUID cannot read
        // its process-local counters or cached scanner result through another store.
        assert_eq!(quota_usage_sample(&other, &bucket, incarnation).await, None);
        for setup in [SetupType::DistErasure, SetupType::Unknown] {
            store.ctx.update_erasure_type(setup).await;
            assert_eq!(quota_usage_sample(&store, &bucket, incarnation).await, Some((0, None)));
        }
        store.ctx.update_erasure_type(SetupType::ErasureSD).await;
        let updated = memory_cache().read().await[&bucket].usage_updated_at;
        assert_eq!(quota_usage_sample(&store, &bucket, incarnation).await, Some((4096, Some(updated))));
        record_bucket_object_delete_memory(&bucket, 4096, true).await;
        let deleted = memory_cache().read().await[&bucket].usage_updated_at;
        assert_eq!(quota_usage_sample(&store, &bucket, incarnation).await, Some((0, Some(deleted))));

        for (authoritative, stamp) in [
            (false, Some(incarnation.to_string())),
            (true, None),
            (true, Some("invalid".to_owned())),
            (true, Some(uuid::Uuid::new_v4().to_string())),
        ] {
            {
                let mut cache = memory_cache().write().await;
                let entry = cache.get_mut(&bucket).expect("local bucket statistics");
                entry.authoritative = authoritative;
                entry.usage.bucket_incarnation = stamp;
                entry.usage.size = 9999;
            }
            assert_eq!(quota_usage_sample(&store, &bucket, incarnation).await, Some((0, None)));
        }
        memory_cache().write().await.remove(&bucket);
        invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn persisted_bucket_usage_rejects_stale_bucket_incarnation() {
        use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
        use crate::config::com::save_config;
        use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};

        let (dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;

        let bucket = format!("fenced-usage-{}", uuid::Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let live_incarnation = store.bucket_incarnation_id(&bucket).await.expect("live bucket incarnation");
        assert!(!live_incarnation.is_nil());

        let stale_incarnation = uuid::Uuid::new_v4();
        assert_ne!(stale_incarnation, live_incarnation);

        let mut stale_snapshot = data_usage_info_for_test(&bucket, 2, 4096, SystemTime::UNIX_EPOCH + Duration::from_secs(10));
        stale_snapshot.scanner_epoch = Some(1);
        stale_snapshot.scanner_cycle = Some(5);
        stale_snapshot.buckets_usage.get_mut(&bucket).unwrap().bucket_incarnation = Some(stale_incarnation.to_string());
        save_config(
            Arc::clone(&store),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&stale_snapshot).expect("encode stale snapshot"),
        )
        .await
        .expect("persist stale snapshot");
        invalidate_data_usage_snapshot_cache().await;

        let stale = persisted_bucket_usage(Arc::clone(&store), &bucket).await;
        assert_eq!(
            stale, None,
            "persisted_bucket_usage must reject usage stamped with a previous bucket incarnation"
        );

        let mut matching_snapshot = stale_snapshot;
        matching_snapshot.last_update = Some(SystemTime::UNIX_EPOCH + Duration::from_secs(20));
        matching_snapshot.scanner_cycle = Some(6);
        matching_snapshot.buckets_usage.get_mut(&bucket).unwrap().bucket_incarnation = Some(live_incarnation.to_string());
        save_config(
            Arc::clone(&store),
            DATA_USAGE_OBJ_NAME_PATH.as_str(),
            serde_json::to_vec(&matching_snapshot).expect("encode matching snapshot"),
        )
        .await
        .expect("persist matching snapshot");
        invalidate_data_usage_snapshot_cache().await;

        let matching = persisted_bucket_usage(Arc::clone(&store), &bucket).await;
        assert_eq!(
            matching,
            Some(4096),
            "persisted_bucket_usage must accept usage matching the current bucket incarnation"
        );

        save_config(
            Arc::clone(&store),
            &format!(
                "{}/{bucket}/{}",
                crate::disk::BUCKET_META_PREFIX,
                crate::bucket::metadata::BUCKET_INCARNATION_FILE
            ),
            vec![0_u8; 15],
        )
        .await
        .expect("corrupt the sidecar while the matching identity is cached");
        let after_corruption = persisted_bucket_usage(Arc::clone(&store), &bucket).await;
        assert_eq!(
            after_corruption, None,
            "cached identity must not authorize stamped usage when the sidecar is unreadable"
        );
        let unreadable = store.bucket_incarnation_id_from_disk(&bucket).await.is_err();
        assert!(unreadable, "the damaged sidecar must fail a disk lookup");
        invalidate_data_usage_snapshot_cache().await;
        drop(store);
        for dir in dirs {
            dir.close().expect("remove quota usage fixture");
        }
        println!(
            "usage_assertion: {}",
            serde_json::json!({
                "case_id": "USAGE-11", "assertion_id": "USAGE-11-A03", "status": "PASS",
                "evidence": {
                    "stale_bytes": stale, "matching_bytes": matching,
                    "disk_lookup_failed": unreadable, "after_corruption_bytes": after_corruption
                }
            })
        );
        println!("usage_cleanup: {}", serde_json::json!({"case_id": "USAGE-11", "status": "PASS"}));
    }
}
