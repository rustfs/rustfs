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
/// process-wide dirty-usage invalidation state, its acknowledgment protocol, and snapshot helpers.
use super::*;
use std::collections::BTreeSet;
use std::sync::RwLock as StdRwLock;

pub(super) static DIRTY_USAGE_BUCKET_GENERATION: AtomicU64 = AtomicU64::new(0);
// Advances, under the `DIRTY_USAGE_BUCKETS` lock, whenever an entry leaves the
// dirty map or is overwritten by durable replay. Records only insert or raise
// generations; this counter is what lets a scanner cycle tell the two apart
// across its bucket-listing window (`covers_listed_pending`).
static DIRTY_USAGE_REMOVAL_GENERATION: AtomicU64 = AtomicU64::new(0);
pub(super) static DIRTY_USAGE_BUCKETS: LazyLock<StdMutex<DirtyUsageBuckets>> = LazyLock::new(|| StdMutex::new(HashMap::new()));
// Lock order when dirty usage state is updated is `DIRTY_USAGE_BUCKETS`,
// `DIRTY_USAGE_BUCKET_SCOPES`, then `DIRTY_USAGE_PRODUCER_IDENTITIES`. All
// guards are held only for synchronous map updates, so no scanner task can
// observe a bucket generation without its matching scope and producer evidence.
pub(super) static DIRTY_USAGE_BUCKET_SCOPES: LazyLock<StdMutex<DirtyUsageBucketScopes>> =
    LazyLock::new(|| StdMutex::new(HashMap::new()));
// Non-authoritative process-local producer coverage. Segment reuse binds this
// per-bucket suffix to an earlier durable proof from the same process epoch.
pub(super) static DIRTY_USAGE_PRODUCER_IDENTITIES: LazyLock<StdMutex<DirtyUsageProducerIdentities>> =
    LazyLock::new(|| StdMutex::new(BTreeMap::new()));
static DIRTY_USAGE_CLEAR_OBSERVER: LazyLock<StdRwLock<Option<ScannerDirtyUsageClearObserver>>> =
    LazyLock::new(|| StdRwLock::new(None));
static DIRTY_USAGE_MUTATION_OBSERVER: LazyLock<StdRwLock<Option<ScannerDirtyUsageMutationObserver>>> =
    LazyLock::new(|| StdRwLock::new(None));
pub(super) static DIRTY_USAGE_PRODUCER_COVERAGE: AtomicU64 = AtomicU64::new(0);
pub(super) static DIRTY_USAGE_BUCKET_NOTIFY: LazyLock<Notify> = LazyLock::new(Notify::new);
pub(super) static SCANNER_ACTIVITY_EPOCH: LazyLock<String> = LazyLock::new(|| format!("{:032x}", rand::random::<u128>()));
static SCANNER_CHECKPOINT_INSTANCE: std::sync::OnceLock<String> = std::sync::OnceLock::new();
static SCANNER_PROCESS_MUTATED: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);
pub(super) static SCANNER_MAINTENANCE_GENERATION: AtomicU64 = AtomicU64::new(0);
pub(super) static SCANNER_MAINTENANCE_NOTIFY: LazyLock<Notify> = LazyLock::new(Notify::new);
const SCANNER_DURABLE_DIRTY_USAGE_REPLAY_SCHEMA: u16 = 1;
const SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES: usize = 64 * 1024;
const SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_ENTRIES: usize = 1024;
const SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScannerDirtyUsageState {
    pub generation: u64,
    pub pending: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScannerDirtyUsageBucket {
    pub bucket: String,
    pub generation: u64,
}

pub type ScannerDirtyUsageClearObserver = Arc<dyn Fn(Vec<ScannerDirtyUsageBucket>) + Send + Sync + 'static>;
pub type ScannerDirtyUsageMutationObserver =
    Arc<dyn Fn(&str, &str, crate::segment_invalidation::SegmentInvalidationProducerIdentity) + Send + Sync + 'static>;

/// A non-durable optimization hint for a dirty bucket.
///
/// A whole-bucket marker always wins over narrow path hints. The scanner never
/// publishes a prefix-only result as authoritative usage; this only controls
/// whether a complete per-bucket cache can reuse known-clean direct children.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum DirtyUsageBucketScope {
    WholeBucket,
    TopLevelEntries(HashSet<String>),
}

pub(super) type DirtyUsageBucketScopes = HashMap<String, DirtyUsageBucketScope>;

pub(super) const MAX_DIRTY_USAGE_TOP_LEVEL_ENTRIES_PER_BUCKET: usize = 128;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DirtyUsageProducerIdentityState {
    first_generation: u64,
    last_generation: u64,
    fully_identified: bool,
    durable_replayed: bool,
}

pub(super) type DirtyUsageProducerIdentities = BTreeMap<String, DirtyUsageProducerIdentityState>;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct DirtyUsageProducerEvidence {
    pub(super) producer_identity_coverage_complete: bool,
    pub(super) durable_producer_identity: bool,
    pub(super) durable_dirty_producer_journal: bool,
    pub(super) restart_gap_absent: bool,
    pub(super) generation_window_bound: bool,
    pub(super) generation_start: u64,
    pub(super) generation_end: u64,
}

impl DirtyUsageProducerEvidence {
    pub(super) fn segment_invalidation_proof(self) -> Option<crate::DataUsageSegmentInvalidationProof> {
        (self.generation_window_bound && self.producer_identity_coverage_complete).then(|| {
            crate::DataUsageSegmentInvalidationProof {
                process_epoch: scanner_activity_epoch().to_string(),
                generation_start: self.generation_start,
                generation_end: self.generation_end,
                producer_identity_coverage_complete: true,
                cold_zero_walk_oracle: false,
            }
        })
    }
}

pub fn set_scanner_dirty_usage_clear_observer(
    observer: Option<ScannerDirtyUsageClearObserver>,
) -> Option<ScannerDirtyUsageClearObserver> {
    let mut slot = DIRTY_USAGE_CLEAR_OBSERVER
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    std::mem::replace(&mut *slot, observer)
}

pub fn set_scanner_dirty_usage_mutation_observer(
    observer: Option<ScannerDirtyUsageMutationObserver>,
) -> Option<ScannerDirtyUsageMutationObserver> {
    let mut slot = DIRTY_USAGE_MUTATION_OBSERVER
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    std::mem::replace(&mut *slot, observer)
}

fn notify_dirty_usage_clear(cleared: Vec<ScannerDirtyUsageBucket>) {
    if cleared.is_empty() {
        return;
    }
    let observer = DIRTY_USAGE_CLEAR_OBSERVER
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    if let Some(observer) = observer {
        observer(cleared);
    }
}

fn notify_dirty_usage_mutation(
    bucket: &str,
    object: &str,
    producers: &[crate::segment_invalidation::SegmentInvalidationProducerIdentity],
) {
    if bucket.is_empty() {
        return;
    }
    SCANNER_PROCESS_MUTATED.store(true, Ordering::Release);
    if crate::resolve_scanner_object_store_handle().is_some()
        && producers.iter().any(|producer| {
            matches!(
                producer,
                crate::segment_invalidation::SegmentInvalidationProducerIdentity::PutObject
                    | crate::segment_invalidation::SegmentInvalidationProducerIdentity::DeleteObject
                    | crate::segment_invalidation::SegmentInvalidationProducerIdentity::DeleteMarker
                    | crate::segment_invalidation::SegmentInvalidationProducerIdentity::CompleteMultipartUpload
                    | crate::segment_invalidation::SegmentInvalidationProducerIdentity::AbortMultipartUpload
                    | crate::segment_invalidation::SegmentInvalidationProducerIdentity::ObjectMetadata
                    | crate::segment_invalidation::SegmentInvalidationProducerIdentity::DirectoryObject
            )
        })
    {
        crate::workload_admission::record_foreground_activity_observed();
    }
    let observer = DIRTY_USAGE_MUTATION_OBSERVER
        .read()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .clone();
    let Some(observer) = observer else {
        return;
    };
    if producers.is_empty() {
        observer(bucket, object, crate::segment_invalidation::SegmentInvalidationProducerIdentity::Unknown);
    } else {
        for producer in producers {
            observer(bucket, object, *producer);
        }
    }
}

/// A point-in-time view of the local dirty bucket generations.
///
/// `complete == false` is an all-or-nothing overflow signal: `buckets` is
/// empty and callers must fall back to the global dirty generation rather than
/// treating a bounded prefix as authoritative.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScannerDirtyUsageSnapshot {
    pub generation: u64,
    pub pending_bucket_count: u64,
    pub complete: bool,
    pub buckets: Vec<ScannerDirtyUsageBucket>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ScannerDirtyUsageAckError {
    #[error("scanner process instance changed before dirty usage acknowledgement")]
    ProcessChanged,
    #[error("scanner dirty usage generation cannot be acknowledged")]
    InvalidGeneration,
    #[error("scanner dirty usage bucket incarnation fence is unavailable")]
    IncarnationUnavailable,
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ScannerDurableDirtyUsageReplayError {
    #[error("scanner durable dirty usage replay record exceeds size limit")]
    ByteLimit,
    #[error("scanner durable dirty usage replay record cannot be decoded")]
    InvalidJson,
    #[error("scanner durable dirty usage replay schema is unsupported")]
    UnsupportedSchema,
    #[error("scanner durable dirty usage replay record is empty or over entry limit")]
    EntryLimit,
    #[error("scanner durable dirty usage replay record contains invalid generation")]
    InvalidGeneration,
    #[error("scanner durable dirty usage replay record contains an invalid bucket or scope")]
    InvalidScope,
    #[error("scanner durable dirty usage replay record contains an invalid producer identity")]
    InvalidProducer,
    #[error("scanner durable dirty usage replay record contains duplicate buckets")]
    DuplicateBucket,
    #[error("scanner durable dirty usage replay record belongs to a different cache key format")]
    MixedVersion,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScannerDurableDirtyUsageReplayRecord {
    pub schema: u16,
    pub cache_key_format: u16,
    pub writer_epoch: String,
    pub entries: Vec<ScannerDurableDirtyUsageReplayEntry>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ScannerDurableDirtyUsageReplayEntry {
    pub bucket: String,
    pub generation: u64,
    pub scope: ScannerDurableDirtyUsageReplayScope,
    pub producers: BTreeSet<crate::segment_invalidation::SegmentInvalidationProducerIdentity>,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ScannerDurableDirtyUsageReplayScope {
    WholeBucket,
    TopLevelEntries { entries: BTreeSet<String> },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScannerDurableDirtyUsageReplayOutcome {
    pub state: ScannerDirtyUsageState,
    pub bucket_generations: BTreeMap<String, u64>,
}

impl ScannerDurableDirtyUsageReplayRecord {
    /// Replays decoded producer hints with the canonical byte limit and semantic checks.
    ///
    /// Callers must retain their framing and owner checks. This performs the same
    /// state update as [`replay_durable_dirty_usage_producer_record`]; it does not
    /// establish storage-verified source authority.
    pub fn replay(self) -> std::result::Result<ScannerDirtyUsageState, ScannerDurableDirtyUsageReplayError> {
        check_durable_dirty_usage_replay_bytes(&self)?;
        replay_decoded_dirty_usage_record(&self, false).map(|outcome| outcome.state)
    }

    /// Replays decoded producer hints and returns the effective per-bucket
    /// generations installed in memory. When `deferred` is `true` (background
    /// recovery after a transient startup read error), replayed bucket
    /// generations always advance strictly past `DIRTY_USAGE_BUCKET_GENERATION`
    /// even if prior live buckets were already scanned and cleared, and
    /// pre-existing un-flushed in-memory live producer entries are never marked
    /// `durable_replayed`.
    pub fn replay_with_generations(
        self,
        deferred: bool,
    ) -> std::result::Result<ScannerDurableDirtyUsageReplayOutcome, ScannerDurableDirtyUsageReplayError> {
        check_durable_dirty_usage_replay_bytes(&self)?;
        replay_decoded_dirty_usage_record(&self, deferred)
    }
}

struct ReplayByteLimit {
    remaining: usize,
}

impl std::io::Write for ReplayByteLimit {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.remaining = self
            .remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| std::io::Error::other("dirty replay byte limit"))?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn check_durable_dirty_usage_replay_bytes(
    record: &ScannerDurableDirtyUsageReplayRecord,
) -> std::result::Result<(), ScannerDurableDirtyUsageReplayError> {
    // Bound structure traversal and string scanning before counting escaped JSON.
    // Each entry or prefix contributes at least one additional serialized byte.
    let mut remaining = SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES;
    let mut charge = |size: usize| -> std::result::Result<(), ScannerDurableDirtyUsageReplayError> {
        remaining = remaining
            .checked_sub(size)
            .ok_or(ScannerDurableDirtyUsageReplayError::ByteLimit)?;
        Ok(())
    };
    charge(record.writer_epoch.len())?;
    charge(record.entries.len())?;
    for entry in &record.entries {
        charge(entry.bucket.len())?;
        if let ScannerDurableDirtyUsageReplayScope::TopLevelEntries { entries } = &entry.scope {
            charge(entries.len())?;
            for entry in entries {
                charge(entry.len())?;
            }
        }
    }
    let mut limit = ReplayByteLimit {
        remaining: SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES,
    };
    serde_json::to_writer(&mut limit, record).map_err(|error| {
        if error.is_io() {
            ScannerDurableDirtyUsageReplayError::ByteLimit
        } else {
            ScannerDurableDirtyUsageReplayError::InvalidJson
        }
    })
}

pub fn encode_durable_dirty_usage_producer_replay_record(
    entries: Vec<ScannerDurableDirtyUsageReplayEntry>,
) -> std::result::Result<Vec<u8>, ScannerDurableDirtyUsageReplayError> {
    let record = ScannerDurableDirtyUsageReplayRecord {
        schema: SCANNER_DURABLE_DIRTY_USAGE_REPLAY_SCHEMA,
        cache_key_format: crate::DATA_USAGE_CACHE_KEY_FORMAT,
        writer_epoch: scanner_activity_epoch().to_string(),
        entries,
    };
    validate_durable_dirty_usage_replay_record(&record)?;
    let bytes = serde_json::to_vec(&record).map_err(|_| ScannerDurableDirtyUsageReplayError::InvalidJson)?;
    if bytes.len() > SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
        return Err(ScannerDurableDirtyUsageReplayError::ByteLimit);
    }
    Ok(bytes)
}

pub fn replay_durable_dirty_usage_producer_record(
    bytes: &[u8],
) -> std::result::Result<ScannerDirtyUsageState, ScannerDurableDirtyUsageReplayError> {
    if bytes.len() > SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
        return Err(ScannerDurableDirtyUsageReplayError::ByteLimit);
    }
    let record: ScannerDurableDirtyUsageReplayRecord =
        serde_json::from_slice(bytes).map_err(|_| ScannerDurableDirtyUsageReplayError::InvalidJson)?;
    replay_decoded_dirty_usage_record(&record, false).map(|outcome| outcome.state)
}

fn merge_replayed_dirty_usage_scope(target: &mut DirtyUsageBucketScope, incoming: DirtyUsageBucketScope) {
    let escalate = match (&mut *target, incoming) {
        (DirtyUsageBucketScope::WholeBucket, _) => false,
        (slot, DirtyUsageBucketScope::WholeBucket) => {
            *slot = DirtyUsageBucketScope::WholeBucket;
            false
        }
        (DirtyUsageBucketScope::TopLevelEntries(existing), DirtyUsageBucketScope::TopLevelEntries(more)) => {
            existing.extend(more);
            existing.len() > MAX_DIRTY_USAGE_TOP_LEVEL_ENTRIES_PER_BUCKET
        }
    };
    if escalate {
        *target = DirtyUsageBucketScope::WholeBucket;
    }
}

fn replay_decoded_dirty_usage_record(
    record: &ScannerDurableDirtyUsageReplayRecord,
    deferred: bool,
) -> std::result::Result<ScannerDurableDirtyUsageReplayOutcome, ScannerDurableDirtyUsageReplayError> {
    let replay = validate_durable_dirty_usage_replay_record(record)?;
    let max_generation = replay.iter().map(|entry| entry.generation).max().unwrap_or(0);
    let mut bucket_generations = BTreeMap::new();
    let pending = {
        let mut dirty_buckets = dirty_usage_buckets();
        let mut dirty_scopes = dirty_usage_bucket_scopes();
        let mut producer_identities = dirty_usage_producer_identities();
        // Sample `prior_global_generation` and raise the generation floor under
        // `DIRTY_USAGE_BUCKETS` so no concurrent live mutation can interleave
        // between sampling the cutoff and inserting replayed entries.
        let prior_global_generation = DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire);
        set_dirty_usage_generation_floor(max_generation)?;
        let mut coverage = 0_u64;
        let has_live_buckets = !dirty_buckets.is_empty();
        for entry in replay {
            let needs_monotonic_bump = if deferred {
                dirty_buckets.contains_key(&entry.bucket) || entry.generation <= prior_global_generation
            } else {
                has_live_buckets && entry.generation < prior_global_generation
            };
            let effective_generation = if needs_monotonic_bump {
                advance_generation(&DIRTY_USAGE_BUCKET_GENERATION)
            } else {
                entry.generation
            };
            let final_generation = *dirty_buckets
                .entry(entry.bucket.clone())
                .and_modify(|current_gen| *current_gen = (*current_gen).max(effective_generation))
                .or_insert(effective_generation);
            bucket_generations.insert(entry.bucket.clone(), final_generation);
            match dirty_scopes.get_mut(&entry.bucket) {
                Some(existing_scope) => merge_replayed_dirty_usage_scope(existing_scope, entry.scope),
                None => {
                    dirty_scopes.insert(entry.bucket.clone(), entry.scope);
                }
            }
            coverage |= entry.coverage;
            match producer_identities.get_mut(&entry.bucket) {
                Some(existing_id) => {
                    let record_covers_existing = !deferred && entry.generation >= existing_id.last_generation;
                    existing_id.first_generation = existing_id.first_generation.min(entry.generation);
                    existing_id.last_generation = existing_id.last_generation.max(final_generation);
                    existing_id.durable_replayed = existing_id.fully_identified && record_covers_existing;
                }
                None => {
                    producer_identities.insert(
                        entry.bucket,
                        DirtyUsageProducerIdentityState {
                            first_generation: entry.generation,
                            last_generation: final_generation,
                            fully_identified: true,
                            durable_replayed: true,
                        },
                    );
                }
            }
        }
        DIRTY_USAGE_PRODUCER_COVERAGE.fetch_or(coverage, Ordering::AcqRel);
        advance_generation(&DIRTY_USAGE_REMOVAL_GENERATION);
        dirty_buckets.len()
    };
    global_metrics().record_scanner_dirty_usage_pending(usize_to_u64_saturated(pending));
    DIRTY_USAGE_BUCKET_NOTIFY.notify_one();
    Ok(ScannerDurableDirtyUsageReplayOutcome {
        state: scanner_dirty_usage_state(),
        bucket_generations,
    })
}

#[derive(Debug)]
struct ValidatedDurableDirtyUsageReplayEntry {
    bucket: String,
    generation: u64,
    scope: DirtyUsageBucketScope,
    coverage: u64,
}

fn validate_durable_dirty_usage_replay_record(
    record: &ScannerDurableDirtyUsageReplayRecord,
) -> std::result::Result<Vec<ValidatedDurableDirtyUsageReplayEntry>, ScannerDurableDirtyUsageReplayError> {
    if record.schema != SCANNER_DURABLE_DIRTY_USAGE_REPLAY_SCHEMA {
        return Err(ScannerDurableDirtyUsageReplayError::UnsupportedSchema);
    }
    if record.cache_key_format != crate::DATA_USAGE_CACHE_KEY_FORMAT {
        return Err(ScannerDurableDirtyUsageReplayError::MixedVersion);
    }
    if record.writer_epoch.is_empty() || record.writer_epoch.contains('\0') {
        return Err(ScannerDurableDirtyUsageReplayError::InvalidScope);
    }
    if record.entries.is_empty() || record.entries.len() > SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_ENTRIES {
        return Err(ScannerDurableDirtyUsageReplayError::EntryLimit);
    }
    let mut buckets = HashSet::with_capacity(record.entries.len());
    let mut replay = Vec::with_capacity(record.entries.len());
    for entry in &record.entries {
        if !valid_bucket_for_durable_dirty_usage_replay(&entry.bucket) {
            return Err(ScannerDurableDirtyUsageReplayError::InvalidScope);
        }
        if !buckets.insert(entry.bucket.clone()) {
            return Err(ScannerDurableDirtyUsageReplayError::DuplicateBucket);
        }
        if entry.generation == 0 || entry.generation == u64::MAX {
            return Err(ScannerDurableDirtyUsageReplayError::InvalidGeneration);
        }
        let scope = validate_durable_dirty_usage_replay_scope(&entry.scope)?;
        let mut coverage = 0_u64;
        for producer in &entry.producers {
            let Some(bit) = producer.production_coverage_bit() else {
                return Err(ScannerDurableDirtyUsageReplayError::InvalidProducer);
            };
            coverage |= bit;
        }
        if coverage == 0 {
            return Err(ScannerDurableDirtyUsageReplayError::InvalidProducer);
        }
        replay.push(ValidatedDurableDirtyUsageReplayEntry {
            bucket: entry.bucket.clone(),
            generation: entry.generation,
            scope,
            coverage,
        });
    }
    Ok(replay)
}

fn valid_bucket_for_durable_dirty_usage_replay(bucket: &str) -> bool {
    !bucket.is_empty() && !bucket.contains(['/', '\\', '\0']) && bucket != "." && bucket != ".."
}

fn validate_durable_dirty_usage_replay_scope(
    scope: &ScannerDurableDirtyUsageReplayScope,
) -> std::result::Result<DirtyUsageBucketScope, ScannerDurableDirtyUsageReplayError> {
    match scope {
        ScannerDurableDirtyUsageReplayScope::WholeBucket => Ok(DirtyUsageBucketScope::WholeBucket),
        ScannerDurableDirtyUsageReplayScope::TopLevelEntries { entries } => {
            if entries.is_empty() || entries.len() > SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_TOP_LEVEL_ENTRIES {
                return Err(ScannerDurableDirtyUsageReplayError::InvalidScope);
            }
            let mut validated = HashSet::with_capacity(entries.len());
            for entry in entries {
                if dirty_usage_top_level_entry(entry).as_deref() != Some(entry.as_str()) {
                    return Err(ScannerDurableDirtyUsageReplayError::InvalidScope);
                }
                validated.insert(entry.clone());
            }
            Ok(DirtyUsageBucketScope::TopLevelEntries(validated))
        }
    }
}

/// Validate scoped ACK capability without clearing dirty work or taking a
/// metadata mutation fence. Storage owns the read-only incarnation guards.
/// A successful probe returns zero cleared records and retains no guards.
///
/// # Errors
/// Rejects lost incarnation fences, a changed process epoch, or zero,
/// saturated, or future generations.
pub fn probe_scoped_dirty_usage(
    instance_id: &str,
    entries: &[(&crate::storage_api::EcstoreScannerBucketIncarnationReadGuard, u64)],
) -> std::result::Result<u64, ScannerDirtyUsageAckError> {
    // Keep the generation observation ordered with dirty mutations. The probe
    // neither changes this map nor acquires its scope/producer companion maps.
    let _dirty = dirty_usage_buckets();
    let checked = entries
        .iter()
        .map(|(guard, generation)| {
            guard
                .checked_bucket_incarnation()
                .map(|(bucket, _)| (bucket, *generation))
                .map_err(|_| ScannerDirtyUsageAckError::IncarnationUnavailable)
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    validate_scoped_dirty_usage_generation(
        instance_id,
        scanner_activity_epoch(),
        DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire),
        &checked,
    )?;
    Ok(0)
}

/// A scoped ACK requires storage-owned lifecycle and incarnation fences.
/// Callers must only send ACKs backed by durable per-bucket publication.
pub fn acknowledge_scoped_dirty_usage(
    instance_id: &str,
    entries: &[(&crate::storage_api::EcstoreBucketMetadataMutationGuard, u64)],
    probe_only: bool,
) -> std::result::Result<u64, ScannerDirtyUsageAckError> {
    // Lock order: sorted bucket lifecycle/metadata fences (caller), then dirty map.
    // No await or storage operation occurs while the dirty map is locked.
    let (cleared, pending, cleared_buckets) = {
        let mut dirty = dirty_usage_buckets();
        let mut dirty_scopes = dirty_usage_bucket_scopes();
        let mut producer_identities = dirty_usage_producer_identities();
        let checked = entries
            .iter()
            .map(|(guard, generation)| {
                guard
                    .checked_bucket_incarnation()
                    .map(|(bucket, _)| (bucket, *generation))
                    .map_err(|_| ScannerDirtyUsageAckError::IncarnationUnavailable)
            })
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let cleared_buckets = if probe_only {
            Vec::new()
        } else {
            checked
                .iter()
                .filter(|(bucket, generation)| dirty.get(*bucket) == Some(generation))
                .map(|(bucket, generation)| ScannerDirtyUsageBucket {
                    bucket: (*bucket).to_string(),
                    generation: *generation,
                })
                .collect::<Vec<_>>()
        };
        let cleared = apply_scoped_dirty_usage_ack(
            instance_id,
            scanner_activity_epoch(),
            DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire),
            &mut dirty,
            &mut dirty_scopes,
            &checked,
            probe_only,
        )?;
        if cleared > 0 {
            producer_identities.retain(|bucket, _| dirty.contains_key(bucket));
            advance_generation(&DIRTY_USAGE_BUCKET_GENERATION);
            advance_generation(&DIRTY_USAGE_REMOVAL_GENERATION);
        }
        (cleared, dirty.len(), cleared_buckets)
    };
    notify_dirty_usage_clear(cleared_buckets);
    if !probe_only {
        global_metrics().record_scanner_dirty_usage_cycle_clear(usize_to_u64_saturated(cleared), usize_to_u64_saturated(pending));
    }
    Ok(usize_to_u64_saturated(cleared))
}

fn apply_scoped_dirty_usage_ack(
    instance_id: &str,
    current_instance: &str,
    current_generation: u64,
    dirty: &mut DirtyUsageBuckets,
    dirty_scopes: &mut DirtyUsageBucketScopes,
    entries: &[(&str, u64)],
    probe_only: bool,
) -> std::result::Result<usize, ScannerDirtyUsageAckError> {
    validate_scoped_dirty_usage_generation(instance_id, current_instance, current_generation, entries)?;
    let mut cleared = 0;
    if !probe_only {
        for (bucket, generation) in entries {
            if dirty.get(*bucket) == Some(generation) {
                dirty.remove(*bucket);
                dirty_scopes.remove(*bucket);
                cleared += 1;
            }
        }
    }
    Ok(cleared)
}

fn validate_scoped_dirty_usage_generation(
    instance_id: &str,
    current_instance: &str,
    current_generation: u64,
    entries: &[(&str, u64)],
) -> std::result::Result<(), ScannerDirtyUsageAckError> {
    if instance_id != current_instance {
        return Err(ScannerDirtyUsageAckError::ProcessChanged);
    }
    if current_generation == u64::MAX
        || entries
            .iter()
            .any(|(_, generation)| *generation == 0 || *generation == u64::MAX || *generation > current_generation)
    {
        return Err(ScannerDirtyUsageAckError::InvalidGeneration);
    }
    Ok(())
}

#[cfg(test)]
mod status_class_mutation_tests {
    use super::*;
    use crate::segment_invalidation::SegmentInvalidationProducerIdentity;
    use serial_test::serial;

    fn bucket(name: &str) -> BucketInfo {
        BucketInfo {
            name: name.to_string(),
            created: None,
            deleted: None,
            versioning: false,
            object_locking: false,
        }
    }

    #[test]
    #[serial]
    fn status_class_mutation_is_not_namespace_activity() {
        clear_dirty_usage_buckets_for_tests();
        let generation_before = dirty_usage_generation();
        let snapshot = snapshot_dirty_usage_buckets(&[bucket("photos")], generation_before);
        assert_eq!(dirty_usage_snapshot_status(&snapshot), DirtyUsageSnapshotStatus::Current);

        record_status_class_mutation("photos", "2026/image.jpg", SegmentInvalidationProducerIdentity::Replication);

        assert_eq!(
            dirty_usage_generation(),
            generation_before,
            "a status-class writeback must not advance the dirty generation"
        );
        assert!(
            !dirty_usage_buckets_pending(),
            "a status-class writeback must not count as pending dirty usage"
        );
        assert!(
            dirty_usage_buckets_for_tests().is_empty(),
            "a status-class writeback must not enter the dirty map"
        );
        assert_eq!(
            dirty_usage_snapshot_status(&snapshot),
            DirtyUsageSnapshotStatus::Current,
            "a status-class writeback during a walk must not supersede the cycle"
        );
        assert_ne!(
            DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire)
                & SegmentInvalidationProducerIdentity::Replication
                    .production_coverage_bit()
                    .expect("replication has a coverage bit"),
            0,
            "producer coverage keeps recording the reclassified producer"
        );
        clear_dirty_usage_buckets_for_tests();
    }

    #[test]
    #[serial]
    fn status_class_mutation_does_not_reach_the_mutation_observer() {
        use std::sync::{Arc, Mutex};

        clear_dirty_usage_buckets_for_tests();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let sink = observed.clone();
        let previous = set_scanner_dirty_usage_mutation_observer(Some(Arc::new(move |bucket, object, producer| {
            sink.lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .push((bucket.to_string(), object.to_string(), producer));
        })));

        record_status_class_mutation("photos", "2026/image.jpg", SegmentInvalidationProducerIdentity::Replication);
        record_status_class_mutation("", "2026/image.jpg", SegmentInvalidationProducerIdentity::Replication);
        record_status_class_mutation("photos", "", SegmentInvalidationProducerIdentity::Replication);

        set_scanner_dirty_usage_mutation_observer(previous);
        assert!(
            observed.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).is_empty(),
            "the durable dirty journal must never see a status-class writeback"
        );
        clear_dirty_usage_buckets_for_tests();
    }
}

#[cfg(test)]
mod scoped_dirty_usage_tests {
    use super::*;
    use crate::segment_invalidation::SegmentInvalidationProducerIdentity;
    use serial_test::serial;

    #[test]
    fn scoped_dirty_usage_probe_rejects_invalid_epoch_and_generation() {
        assert_eq!(validate_scoped_dirty_usage_generation("p", "p", 8, &[("cold", 8)]), Ok(()));
        assert_eq!(
            validate_scoped_dirty_usage_generation("old", "new", 8, &[("cold", 8)]),
            Err(ScannerDirtyUsageAckError::ProcessChanged)
        );
        for generation in [0, 9, u64::MAX] {
            assert_eq!(
                validate_scoped_dirty_usage_generation("p", "p", 8, &[("cold", 8), ("hot", generation)]),
                Err(ScannerDirtyUsageAckError::InvalidGeneration)
            );
        }
        assert_eq!(
            validate_scoped_dirty_usage_generation("p", "p", u64::MAX, &[("cold", 8)]),
            Err(ScannerDirtyUsageAckError::InvalidGeneration)
        );
    }

    #[test]
    fn scoped_dirty_usage_preserves_uncovered_newer_and_replayed_generations() {
        let mut dirty = HashMap::from([("hot".to_string(), 7), ("cold".to_string(), 8)]);
        let mut scopes = HashMap::from([
            ("hot".to_string(), DirtyUsageBucketScope::WholeBucket),
            (
                "cold".to_string(),
                DirtyUsageBucketScope::TopLevelEntries(HashSet::from(["first".to_string()])),
            ),
        ]);
        assert_eq!(
            apply_scoped_dirty_usage_ack("p", "p", 8, &mut dirty, &mut scopes, &[("cold", 8)], true),
            Ok(0)
        );
        assert_eq!(dirty.len(), 2);
        assert!(scopes.contains_key("cold"));
        assert_eq!(
            apply_scoped_dirty_usage_ack("p", "p", 8, &mut dirty, &mut scopes, &[("cold", 8)], false),
            Ok(1)
        );
        assert_eq!(dirty.get("hot"), Some(&7));
        assert!(!scopes.contains_key("cold"));
        assert_eq!(
            apply_scoped_dirty_usage_ack("p", "p", 8, &mut dirty, &mut scopes, &[("cold", 8)], false),
            Ok(0)
        );
        dirty.insert("cold".to_string(), 9);
        scopes.insert("cold".to_string(), DirtyUsageBucketScope::WholeBucket);
        assert_eq!(
            apply_scoped_dirty_usage_ack("p", "p", 9, &mut dirty, &mut scopes, &[("cold", 8)], false),
            Ok(0)
        );
        assert_eq!(dirty.get("cold"), Some(&9));
        assert!(scopes.contains_key("cold"));
    }

    #[test]
    fn scoped_dirty_usage_rejects_restart_and_invalid_batch_before_clearing() {
        let original = HashMap::from([("hot".to_string(), 7), ("cold".to_string(), 8)]);
        let mut dirty = original.clone();
        let original_scopes = HashMap::from([
            ("hot".to_string(), DirtyUsageBucketScope::WholeBucket),
            ("cold".to_string(), DirtyUsageBucketScope::WholeBucket),
        ]);
        let mut scopes = original_scopes.clone();
        assert_eq!(
            apply_scoped_dirty_usage_ack("old", "new", 8, &mut dirty, &mut scopes, &[("cold", 8)], false),
            Err(ScannerDirtyUsageAckError::ProcessChanged)
        );
        assert_eq!(scopes, original_scopes);
        for generation in [0, 9, u64::MAX] {
            assert_eq!(
                apply_scoped_dirty_usage_ack("p", "p", 8, &mut dirty, &mut scopes, &[("cold", 8), ("hot", generation)], false,),
                Err(ScannerDirtyUsageAckError::InvalidGeneration)
            );
            assert_eq!(dirty, original);
            assert_eq!(scopes, original_scopes);
        }
    }

    #[test]
    #[serial]
    fn dirty_usage_tracks_known_segment_producer_identities_without_authorizing_unknown_sources() {
        clear_dirty_usage_buckets_for_tests();
        record_dirty_usage_object_from_producer("photos", "hot/object", SegmentInvalidationProducerIdentity::PutObject);
        record_dirty_usage_object_from_producer("photos", "archive/object", SegmentInvalidationProducerIdentity::DeleteObject);
        record_dirty_usage_bucket_from_producer("photos", SegmentInvalidationProducerIdentity::Unknown);
        record_dirty_usage_bucket_from_producers(
            "photos",
            [
                SegmentInvalidationProducerIdentity::DeleteMarker,
                SegmentInvalidationProducerIdentity::AbortMultipartUpload,
            ],
        );

        assert_eq!(
            dirty_usage_producer_identities_for_tests(),
            BTreeSet::from([
                SegmentInvalidationProducerIdentity::PutObject,
                SegmentInvalidationProducerIdentity::DeleteObject,
                SegmentInvalidationProducerIdentity::DeleteMarker,
                SegmentInvalidationProducerIdentity::AbortMultipartUpload
            ])
        );
        assert_eq!(
            dirty_usage_bucket_scopes_for_tests().get("photos"),
            Some(&DirtyUsageBucketScope::WholeBucket),
            "an unknown producer keeps the bucket dirty but must not count as producer coverage"
        );
        let snapshot = snapshot_dirty_usage_buckets(
            &[BucketInfo {
                name: "photos".to_string(),
                created: None,
                deleted: None,
                versioning: false,
                object_locking: false,
            }],
            dirty_usage_generation(),
        );
        let evidence = dirty_usage_producer_evidence(&snapshot);
        assert!(!evidence.producer_identity_coverage_complete);
        assert!(!evidence.generation_window_bound);

        clear_dirty_usage_buckets_for_tests();
        assert!(dirty_usage_producer_identities_for_tests().is_empty());
    }

    #[test]
    #[serial]
    fn durable_dirty_usage_replay_restores_producer_identity_authority() {
        clear_dirty_usage_buckets_for_tests();
        let bytes = encode_durable_dirty_usage_producer_replay_record(vec![ScannerDurableDirtyUsageReplayEntry {
            bucket: "photos".to_string(),
            generation: 7,
            scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                entries: BTreeSet::from(["2026".to_string(), "archive".to_string()]),
            },
            producers: SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION.into_iter().collect(),
        }])
        .expect("durable replay record should encode");

        let state = replay_durable_dirty_usage_producer_record(&bytes).expect("durable replay should be accepted");
        assert!(state.pending);
        assert!(state.generation >= 7);
        assert_eq!(
            dirty_usage_bucket_scopes_for_tests().get("photos"),
            Some(&DirtyUsageBucketScope::TopLevelEntries(HashSet::from([
                "2026".to_string(),
                "archive".to_string()
            ])))
        );

        let snapshot = snapshot_dirty_usage_buckets(
            &[BucketInfo {
                name: "photos".to_string(),
                created: None,
                deleted: None,
                versioning: false,
                object_locking: false,
            }],
            dirty_usage_generation(),
        );
        let evidence = dirty_usage_producer_evidence(&snapshot);
        assert!(evidence.producer_identity_coverage_complete);
        assert!(evidence.durable_producer_identity);
        assert!(evidence.durable_dirty_producer_journal);
        assert!(evidence.restart_gap_absent);
        assert_eq!(evidence.generation_start, 7);
        assert_eq!(evidence.generation_end, 7);

        record_dirty_usage_object_from_producer("photos", "new/object", SegmentInvalidationProducerIdentity::PutObject);
        let changed = snapshot_dirty_usage_buckets(
            &[BucketInfo {
                name: "photos".to_string(),
                created: None,
                deleted: None,
                versioning: false,
                object_locking: false,
            }],
            dirty_usage_generation(),
        );
        let changed_evidence = dirty_usage_producer_evidence(&changed);
        assert!(!changed_evidence.durable_producer_identity);
        assert!(!changed_evidence.durable_dirty_producer_journal);
        assert!(!changed_evidence.restart_gap_absent);
        clear_dirty_usage_buckets_for_tests();
    }

    #[test]
    #[serial]
    fn deferred_durable_replay_merges_live_mutations_and_fences_prior_cycle_ack() {
        clear_dirty_usage_buckets_for_tests();
        for producer in SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION {
            record_dirty_usage_object_from_producer("shared", "live/object", producer);
        }
        record_dirty_usage_object_from_producer(
            "scanned-live",
            "only-live/object",
            SegmentInvalidationProducerIdentity::PutObject,
        );
        let in_flight_cycle_generation = dirty_usage_generation();

        let bytes = encode_durable_dirty_usage_producer_replay_record(vec![
            ScannerDurableDirtyUsageReplayEntry {
                bucket: "shared".to_string(),
                generation: 1,
                scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                    entries: BTreeSet::from(["replayed".to_string()]),
                },
                producers: BTreeSet::from([SegmentInvalidationProducerIdentity::PutObject]),
            },
            ScannerDurableDirtyUsageReplayEntry {
                bucket: "persisted-only".to_string(),
                generation: 1,
                scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                    entries: BTreeSet::from(["cold".to_string()]),
                },
                producers: BTreeSet::from([SegmentInvalidationProducerIdentity::PutObject]),
            },
        ])
        .expect("deferred replay record should encode");

        replay_durable_dirty_usage_producer_record(&bytes).expect("deferred replay should merge cleanly");
        assert_eq!(
            dirty_usage_bucket_scopes_for_tests().get("shared"),
            Some(&DirtyUsageBucketScope::TopLevelEntries(HashSet::from([
                "live".to_string(),
                "replayed".to_string(),
            ])))
        );

        acknowledge_dirty_usage_generation(scanner_activity_epoch(), in_flight_cycle_generation)
            .expect("in-flight cycle ack should succeed without dropping deferred replay buckets");
        let remaining = dirty_usage_buckets_for_tests();
        assert!(!remaining.contains_key("scanned-live"));
        assert!(remaining.contains_key("shared"));
        assert!(remaining.contains_key("persisted-only"));

        let bucket = |name: &str| BucketInfo {
            name: name.to_string(),
            created: None,
            deleted: None,
            versioning: false,
            object_locking: false,
        };
        let snapshot = snapshot_dirty_usage_buckets(&[bucket("shared"), bucket("persisted-only")], dirty_usage_generation());
        let evidence = dirty_usage_producer_evidence(&snapshot);
        assert!(evidence.producer_identity_coverage_complete);
        assert!(
            !evidence.durable_dirty_producer_journal,
            "un-flushed live mutations in `shared` must not be mislabeled as durable_replayed"
        );

        // Fail-closed: an Unknown live mutation before replay must never regain durable authority.
        clear_dirty_usage_buckets_for_tests();
        record_dirty_usage_bucket("tainted");
        let tainted_bytes = encode_durable_dirty_usage_producer_replay_record(vec![ScannerDurableDirtyUsageReplayEntry {
            bucket: "tainted".to_string(),
            generation: 1,
            scope: ScannerDurableDirtyUsageReplayScope::WholeBucket,
            producers: SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION.into_iter().collect(),
        }])
        .expect("tainted replay record should encode");
        replay_durable_dirty_usage_producer_record(&tainted_bytes).expect("tainted replay should merge conservatively");
        let tainted_snapshot = snapshot_dirty_usage_buckets(&[bucket("tainted")], dirty_usage_generation());
        let tainted_evidence = dirty_usage_producer_evidence(&tainted_snapshot);
        assert!(!tainted_evidence.producer_identity_coverage_complete);
        assert!(!tainted_evidence.durable_dirty_producer_journal);
        clear_dirty_usage_buckets_for_tests();
    }

    #[test]
    #[serial]
    fn dirty_usage_mutation_observer_tracks_typed_and_conservative_events() {
        use std::sync::{Arc, Mutex};

        clear_dirty_usage_buckets_for_tests();
        let observed = Arc::new(Mutex::new(Vec::new()));
        let observed_clone = observed.clone();
        let previous = set_scanner_dirty_usage_mutation_observer(Some(Arc::new(move |bucket, object, producer| {
            observed_clone.lock().expect("observer lock should not be poisoned").push((
                bucket.to_string(),
                object.to_string(),
                producer,
            ));
        })));

        record_dirty_usage_object_from_producer("photos", "2026/image.jpg", SegmentInvalidationProducerIdentity::PutObject);
        record_dirty_usage_bucket("archive");
        set_scanner_dirty_usage_mutation_observer(previous);

        assert_eq!(
            *observed.lock().expect("observer lock should not be poisoned"),
            vec![
                (
                    "photos".to_string(),
                    "2026/image.jpg".to_string(),
                    SegmentInvalidationProducerIdentity::PutObject,
                ),
                ("archive".to_string(), String::new(), SegmentInvalidationProducerIdentity::Unknown,),
            ]
        );
        clear_dirty_usage_buckets_for_tests();
    }

    #[test]
    fn durable_dirty_usage_encoder_rejects_unreplayable_byte_size() {
        let entries = (0..3)
            .map(|bucket| ScannerDurableDirtyUsageReplayEntry {
                bucket: format!("bucket-{bucket}"),
                generation: 7,
                scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                    entries: (0..128).map(|entry| format!("{entry:03}{}", "x".repeat(197))).collect(),
                },
                producers: BTreeSet::from([SegmentInvalidationProducerIdentity::PutObject]),
            })
            .collect();
        assert_eq!(
            encode_durable_dirty_usage_producer_replay_record(entries),
            Err(ScannerDurableDirtyUsageReplayError::ByteLimit)
        );
    }

    fn decoded_replay_fixture() -> ScannerDurableDirtyUsageReplayRecord {
        ScannerDurableDirtyUsageReplayRecord {
            schema: SCANNER_DURABLE_DIRTY_USAGE_REPLAY_SCHEMA,
            cache_key_format: crate::DATA_USAGE_CACHE_KEY_FORMAT,
            writer_epoch: "writer".to_string(),
            entries: vec![ScannerDurableDirtyUsageReplayEntry {
                bucket: "photos".to_string(),
                generation: 7,
                scope: ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                    entries: BTreeSet::from(["2026".to_string(), "archive".to_string()]),
                },
                producers: SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION.into_iter().collect(),
            }],
        }
    }

    #[test]
    #[serial]
    fn durable_dirty_usage_decoded_replay_matches_byte_replay_at_size_boundary() {
        let record = decoded_replay_fixture();
        let fixed_bytes = serde_json::to_vec(&record).expect("fixture encoding").len() - record.writer_epoch.len();
        for size in [
            SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES - 1,
            SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES,
            SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES + 1,
        ] {
            clear_dirty_usage_buckets_for_tests();
            let mut record = record.clone();
            record.writer_epoch = "x".repeat(size - fixed_bytes);
            let bytes = serde_json::to_vec(&record).expect("bounded fixture encoding");
            assert_eq!(bytes.len(), size);
            let expected = replay_durable_dirty_usage_producer_record(&bytes);
            let buckets = dirty_usage_buckets_for_tests();
            let scopes = dirty_usage_bucket_scopes_for_tests();
            let identities = dirty_usage_producer_identities().clone();
            let coverage = DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire);

            clear_dirty_usage_buckets_for_tests();
            assert_eq!(record.replay(), expected, "canonical size {size}");
            assert_eq!(dirty_usage_buckets_for_tests(), buckets);
            assert_eq!(dirty_usage_bucket_scopes_for_tests(), scopes);
            assert_eq!(*dirty_usage_producer_identities(), identities);
            assert_eq!(DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire), coverage);
        }
        clear_dirty_usage_buckets_for_tests();
    }

    #[test]
    fn durable_dirty_usage_decoded_size_counts_escaped_utf8() {
        for repeats in [6000, 8000] {
            let mut record = decoded_replay_fixture();
            record.writer_epoch = "\"\n雪\\".repeat(repeats);
            let bytes = serde_json::to_vec(&record).expect("escaped fixture encoding");
            let expected = if bytes.len() > SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES {
                Err(ScannerDurableDirtyUsageReplayError::ByteLimit)
            } else {
                Ok(())
            };
            assert_eq!(check_durable_dirty_usage_replay_bytes(&record), expected);
        }
    }

    #[test]
    #[serial]
    fn durable_dirty_usage_decoded_replay_rejects_large_values_before_state_changes() {
        for field in ["epoch", "prefix", "entries"] {
            clear_dirty_usage_buckets_for_tests();
            let before = scanner_dirty_usage_state();
            let mut record = decoded_replay_fixture();
            match field {
                "epoch" => record.writer_epoch = "x".repeat(1024 * 1024),
                "prefix" => {
                    record.entries[0].scope = ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                        entries: BTreeSet::from(["x".repeat(1024 * 1024)]),
                    };
                }
                _ => record.entries = vec![record.entries[0].clone(); SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES + 1],
            }
            assert_eq!(record.replay(), Err(ScannerDurableDirtyUsageReplayError::ByteLimit), "{field}");
            assert_eq!(scanner_dirty_usage_state(), before);
            assert!(dirty_usage_buckets_for_tests().is_empty());
            assert!(dirty_usage_bucket_scopes_for_tests().is_empty());
            assert!(dirty_usage_producer_identities().is_empty());
            assert_eq!(DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire), 0);
        }
        clear_dirty_usage_buckets_for_tests();
    }

    #[test]
    #[serial]
    fn durable_dirty_usage_decoded_replay_preserves_generation_exhaustion() {
        clear_dirty_usage_buckets_for_tests();
        let generation = DIRTY_USAGE_BUCKET_GENERATION.swap(u64::MAX, Ordering::AcqRel);
        let result = decoded_replay_fixture().replay();
        DIRTY_USAGE_BUCKET_GENERATION.store(generation, Ordering::Release);
        assert_eq!(result, Err(ScannerDurableDirtyUsageReplayError::InvalidGeneration));
        assert!(dirty_usage_buckets_for_tests().is_empty());
        assert!(dirty_usage_bucket_scopes_for_tests().is_empty());
        assert!(dirty_usage_producer_identities().is_empty());
        assert_eq!(DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire), 0);
        clear_dirty_usage_buckets_for_tests();
    }

    #[test]
    #[serial]
    fn durable_dirty_usage_replay_rejects_invalid_records_without_partial_state() {
        let valid_entry = ScannerDurableDirtyUsageReplayEntry {
            bucket: "photos".to_string(),
            generation: 7,
            scope: ScannerDurableDirtyUsageReplayScope::WholeBucket,
            producers: BTreeSet::from([SegmentInvalidationProducerIdentity::PutObject]),
        };
        let valid_record = || ScannerDurableDirtyUsageReplayRecord {
            schema: SCANNER_DURABLE_DIRTY_USAGE_REPLAY_SCHEMA,
            cache_key_format: crate::DATA_USAGE_CACHE_KEY_FORMAT,
            writer_epoch: "writer".to_string(),
            entries: vec![valid_entry.clone()],
        };

        let invalid_cases = [
            {
                let mut record = valid_record();
                record.schema = SCANNER_DURABLE_DIRTY_USAGE_REPLAY_SCHEMA + 1;
                (
                    serde_json::to_vec(&record).expect("invalid schema record should encode"),
                    ScannerDurableDirtyUsageReplayError::UnsupportedSchema,
                )
            },
            {
                let mut record = valid_record();
                record.cache_key_format = crate::DATA_USAGE_CACHE_KEY_FORMAT + 1;
                (
                    serde_json::to_vec(&record).expect("mixed key format record should encode"),
                    ScannerDurableDirtyUsageReplayError::MixedVersion,
                )
            },
            {
                let mut record = valid_record();
                record.entries[0].producers = BTreeSet::from([SegmentInvalidationProducerIdentity::Unknown]);
                (
                    serde_json::to_vec(&record).expect("unknown producer record should encode"),
                    ScannerDurableDirtyUsageReplayError::InvalidProducer,
                )
            },
            {
                let mut record = valid_record();
                record.entries.push(valid_entry.clone());
                (
                    serde_json::to_vec(&record).expect("duplicate bucket record should encode"),
                    ScannerDurableDirtyUsageReplayError::DuplicateBucket,
                )
            },
            {
                let mut record = valid_record();
                record.entries[0].scope = ScannerDurableDirtyUsageReplayScope::TopLevelEntries {
                    entries: BTreeSet::from(["bad/child".to_string()]),
                };
                (
                    serde_json::to_vec(&record).expect("invalid scope record should encode"),
                    ScannerDurableDirtyUsageReplayError::InvalidScope,
                )
            },
            {
                let mut record = valid_record();
                record.entries[0].generation = u64::MAX;
                (
                    serde_json::to_vec(&record).expect("invalid generation record should encode"),
                    ScannerDurableDirtyUsageReplayError::InvalidGeneration,
                )
            },
        ];

        for (bytes, expected_error) in invalid_cases {
            clear_dirty_usage_buckets_for_tests();
            let before = scanner_dirty_usage_state();
            assert_eq!(replay_durable_dirty_usage_producer_record(&bytes), Err(expected_error.clone()));
            assert!(dirty_usage_buckets_for_tests().is_empty());
            assert!(dirty_usage_bucket_scopes_for_tests().is_empty());
            let record: ScannerDurableDirtyUsageReplayRecord = serde_json::from_slice(&bytes).expect("typed invalid record");
            assert_eq!(record.replay(), Err(expected_error));
            assert_eq!(scanner_dirty_usage_state(), before);
            assert!(dirty_usage_buckets_for_tests().is_empty());
            assert!(dirty_usage_bucket_scopes_for_tests().is_empty());
            assert!(dirty_usage_producer_identities().is_empty());
            assert_eq!(DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire), 0);
        }

        clear_dirty_usage_buckets_for_tests();
        let oversized = vec![b' '; SCANNER_DURABLE_DIRTY_USAGE_REPLAY_MAX_BYTES + 1];
        assert_eq!(
            replay_durable_dirty_usage_producer_record(&oversized),
            Err(ScannerDurableDirtyUsageReplayError::ByteLimit)
        );
        assert!(dirty_usage_buckets_for_tests().is_empty());
    }
}

pub(super) fn dirty_usage_buckets() -> MutexGuard<'static, DirtyUsageBuckets> {
    DIRTY_USAGE_BUCKETS.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn dirty_usage_bucket_scopes() -> MutexGuard<'static, DirtyUsageBucketScopes> {
    DIRTY_USAGE_BUCKET_SCOPES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn dirty_usage_producer_identities() -> MutexGuard<'static, DirtyUsageProducerIdentities> {
    DIRTY_USAGE_PRODUCER_IDENTITIES
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

pub(super) fn usize_to_u64_saturated(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

pub(super) fn advance_generation(generation: &AtomicU64) -> u64 {
    generation
        .try_update(Ordering::AcqRel, Ordering::Acquire, |current| Some(current.saturating_add(1)))
        .map_or_else(|current| current, |previous| previous.saturating_add(1))
}

fn set_dirty_usage_generation_floor(floor: u64) -> std::result::Result<(), ScannerDurableDirtyUsageReplayError> {
    if floor == 0 || floor == u64::MAX {
        return Err(ScannerDurableDirtyUsageReplayError::InvalidGeneration);
    }
    DIRTY_USAGE_BUCKET_GENERATION
        .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
            (current != u64::MAX).then_some(current.max(floor))
        })
        .map(|_| ())
        .map_err(|_| ScannerDurableDirtyUsageReplayError::InvalidGeneration)
}

pub fn record_dirty_usage_bucket(bucket: &str) {
    if bucket.is_empty() {
        return;
    }

    record_dirty_usage_bucket_inner(bucket, std::iter::empty());
}

pub fn record_dirty_usage_bucket_from_producer(
    bucket: &str,
    producer: crate::segment_invalidation::SegmentInvalidationProducerIdentity,
) {
    if bucket.is_empty() {
        return;
    }

    record_dirty_usage_bucket_inner(bucket, [producer]);
}

pub fn record_dirty_usage_bucket_from_producers<I>(bucket: &str, producers: I)
where
    I: IntoIterator<Item = crate::segment_invalidation::SegmentInvalidationProducerIdentity>,
{
    if bucket.is_empty() {
        return;
    }

    record_dirty_usage_bucket_inner(bucket, producers);
}

fn record_dirty_usage_bucket_inner<I>(bucket: &str, producers: I)
where
    I: IntoIterator<Item = crate::segment_invalidation::SegmentInvalidationProducerIdentity>,
{
    let producers = producers.into_iter().collect::<Vec<_>>();
    let pending_buckets = {
        let mut dirty_buckets = dirty_usage_buckets();
        let mut dirty_scopes = dirty_usage_bucket_scopes();
        let mut producer_identities = dirty_usage_producer_identities();
        let generation = advance_generation(&DIRTY_USAGE_BUCKET_GENERATION);
        dirty_buckets.insert(bucket.to_string(), generation);
        dirty_scopes.insert(bucket.to_string(), DirtyUsageBucketScope::WholeBucket);
        record_segment_invalidation_producer_identities_for_generation(
            &mut producer_identities,
            bucket,
            generation,
            producers.iter().copied(),
        );
        dirty_buckets.len()
    };
    global_metrics().record_scanner_dirty_usage_pending(usize_to_u64_saturated(pending_buckets));
    // A write invalidates this bucket's prefix-usage answers on the spot so
    // admin/console consumers never ride the full TTL after a change
    // (rustfs/backlog#1872).
    crate::prefix_usage::invalidate_prefix_usage_cache(bucket);
    notify_dirty_usage_mutation(bucket, "", &producers);
    DIRTY_USAGE_BUCKET_NOTIFY.notify_one();
}

/// Record a mutation whose affected top-level namespace entry is known.
///
/// Object names that cannot be represented as one safe direct child retain the
/// conservative whole-bucket marker. This journal is intentionally process
/// local: after restart or any unverified distributed path the scanner falls
/// back to its ordinary bucket scan.
pub fn record_dirty_usage_object(bucket: &str, object: &str) {
    record_dirty_usage_object_inner(bucket, object, std::iter::empty());
}

pub fn record_dirty_usage_object_from_producer(
    bucket: &str,
    object: &str,
    producer: crate::segment_invalidation::SegmentInvalidationProducerIdentity,
) {
    if bucket.is_empty() {
        return;
    }

    record_dirty_usage_object_inner(bucket, object, [producer]);
}

fn record_dirty_usage_object_inner<I>(bucket: &str, object: &str, producers: I)
where
    I: IntoIterator<Item = crate::segment_invalidation::SegmentInvalidationProducerIdentity>,
{
    let producers = producers.into_iter().collect::<Vec<_>>();
    let Some(top_level_entry) = dirty_usage_top_level_entry(object) else {
        record_dirty_usage_bucket_inner(bucket, producers);
        return;
    };
    if bucket.is_empty() {
        return;
    }

    let pending_buckets = {
        let mut dirty_buckets = dirty_usage_buckets();
        let mut dirty_scopes = dirty_usage_bucket_scopes();
        let mut producer_identities = dirty_usage_producer_identities();
        let generation = advance_generation(&DIRTY_USAGE_BUCKET_GENERATION);
        dirty_buckets.insert(bucket.to_string(), generation);
        let scope = dirty_scopes
            .entry(bucket.to_string())
            .or_insert_with(|| DirtyUsageBucketScope::TopLevelEntries(HashSet::new()));
        let overflowed = match scope {
            DirtyUsageBucketScope::WholeBucket => false,
            DirtyUsageBucketScope::TopLevelEntries(entries) => {
                entries.insert(top_level_entry);
                entries.len() > MAX_DIRTY_USAGE_TOP_LEVEL_ENTRIES_PER_BUCKET
            }
        };
        if overflowed {
            *scope = DirtyUsageBucketScope::WholeBucket;
        }
        record_segment_invalidation_producer_identities_for_generation(
            &mut producer_identities,
            bucket,
            generation,
            producers.iter().copied(),
        );
        dirty_buckets.len()
    };
    global_metrics().record_scanner_dirty_usage_pending(usize_to_u64_saturated(pending_buckets));
    crate::prefix_usage::invalidate_prefix_usage_cache(bucket);
    notify_dirty_usage_mutation(bucket, object, &producers);
    DIRTY_USAGE_BUCKET_NOTIFY.notify_one();
}

/// Record a status-class barrier hit: a committed writeback that changed only
/// replication or restore state on an existing version.
///
/// Such a writeback changes no size, version count or delete marker, so it is
/// not namespace activity: it must not advance the dirty-usage generation,
/// enter the activity snapshot, wake the scanner or reach the durable dirty
/// journal, because any of those makes a cycle `Superseded` for as long as
/// replication runs. It needs no rescan queue either: a deployment with an
/// active replication rule walks every bucket on every cycle
/// (`ScannerMaintenanceFeatures::needs_regular_cycle`), and that walk is what
/// refreshes `replication_stats`. Only the process-local producer coverage is
/// recorded so segment-reuse evidence keeps its meaning.
pub fn record_status_class_mutation(
    bucket: &str,
    object: &str,
    producer: crate::segment_invalidation::SegmentInvalidationProducerIdentity,
) {
    if bucket.is_empty() || object.is_empty() {
        return;
    }
    if let Some(coverage_bit) = producer.production_coverage_bit() {
        DIRTY_USAGE_PRODUCER_COVERAGE.fetch_or(coverage_bit, Ordering::AcqRel);
    }
}

fn record_segment_invalidation_producer_identities_for_generation<I>(
    identities: &mut DirtyUsageProducerIdentities,
    bucket: &str,
    generation: u64,
    producers: I,
) where
    I: IntoIterator<Item = crate::segment_invalidation::SegmentInvalidationProducerIdentity>,
{
    let mut event_coverage = 0_u64;
    let mut fully_identified = true;
    for producer in producers {
        if let Some(coverage_bit) = producer.production_coverage_bit() {
            event_coverage |= coverage_bit;
        } else {
            fully_identified = false;
        }
    }
    fully_identified &= event_coverage != 0;
    DIRTY_USAGE_PRODUCER_COVERAGE.fetch_or(event_coverage, Ordering::AcqRel);

    match identities.get_mut(bucket) {
        Some(state) => {
            state.last_generation = state.last_generation.max(generation);
            state.fully_identified &= fully_identified;
            state.durable_replayed = false;
        }
        None => {
            identities.insert(
                bucket.to_string(),
                DirtyUsageProducerIdentityState {
                    first_generation: generation,
                    last_generation: generation,
                    fully_identified,
                    durable_replayed: false,
                },
            );
        }
    }
}

#[cfg(test)]
fn dirty_usage_producer_identities_for_tests() -> BTreeSet<crate::segment_invalidation::SegmentInvalidationProducerIdentity> {
    let coverage = DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire);
    crate::segment_invalidation::SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION
        .into_iter()
        .filter(|identity| identity.production_coverage_bit().is_some_and(|bit| coverage & bit != 0))
        .collect()
}

fn dirty_usage_top_level_entry(object: &str) -> Option<String> {
    let (top_level_entry, _) = object.split_once('/').unwrap_or((object, ""));
    (!top_level_entry.is_empty()
        && top_level_entry != "."
        && top_level_entry != ".."
        && !object.starts_with('/')
        && !top_level_entry.contains(['\\', '\0']))
    .then(|| top_level_entry.to_string())
}

pub fn record_scanner_maintenance_change(bucket: &str) {
    if bucket.is_empty() {
        return;
    }

    advance_generation(&SCANNER_MAINTENANCE_GENERATION);
    SCANNER_MAINTENANCE_NOTIFY.notify_one();
    record_dirty_usage_bucket_from_producer(
        bucket,
        crate::segment_invalidation::SegmentInvalidationProducerIdentity::BucketMetadata,
    );
}

pub fn scanner_maintenance_generation() -> u64 {
    SCANNER_MAINTENANCE_GENERATION.load(Ordering::Acquire)
}

pub(crate) async fn scanner_maintenance_changed() {
    SCANNER_MAINTENANCE_NOTIFY.notified().await;
}

pub fn scanner_activity_epoch() -> &'static str {
    SCANNER_ACTIVITY_EPOCH.as_str()
}

/// Identity used only for checkpoint continuity, never for RPC or dirty ACKs.
/// Without a consumed clean-shutdown receipt it is the fresh process identity.
pub fn scanner_checkpoint_instance_id() -> &'static str {
    SCANNER_CHECKPOINT_INSTANCE.get_or_init(|| scanner_activity_epoch().to_owned())
}

/// Dirty replay is not a new mutation. Live invalidations prevent handing
/// checkpoint authority to another process even after their dirty ACKs drain.
pub fn scanner_process_was_read_only() -> bool {
    !SCANNER_PROCESS_MUTATED.load(Ordering::Acquire) && scanner_maintenance_generation() == 0
}

/// Restore continuity before starting any scanner or mutation producer.
/// The caller must first consume matching, durable, read-only shutdown receipts
/// on every local disk. Returns false for invalid or already initialized state.
pub fn restore_scanner_checkpoint_instance_id(instance: &str) -> bool {
    instance.len() == 32
        && instance
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        && instance.bytes().any(|byte| byte != b'0')
        && SCANNER_CHECKPOINT_INSTANCE.set(instance.to_owned()).is_ok()
}

pub fn scanner_dirty_usage_state() -> ScannerDirtyUsageState {
    let dirty_buckets = dirty_usage_buckets();
    ScannerDirtyUsageState {
        generation: DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire),
        pending: !dirty_buckets.is_empty(),
    }
}

/// Read one bucket generation without allocating a cluster-wide snapshot.
pub fn scanner_dirty_usage_bucket_generation(bucket: &str) -> Option<u64> {
    dirty_usage_buckets().get(bucket).copied()
}

pub fn scanner_dirty_usage_snapshot(max_entries: usize) -> ScannerDirtyUsageSnapshot {
    let (generation, pending_bucket_count, complete, mut buckets) = {
        let dirty_buckets = dirty_usage_buckets();
        let generation = DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire);
        let pending_bucket_count = usize_to_u64_saturated(dirty_buckets.len());
        let complete = dirty_buckets.len() <= max_entries;
        let buckets = if complete {
            dirty_buckets
                .iter()
                .map(|(bucket, generation)| ScannerDirtyUsageBucket {
                    bucket: bucket.clone(),
                    generation: *generation,
                })
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        (generation, pending_bucket_count, complete, buckets)
    };
    buckets.sort_unstable_by(|left, right| left.bucket.cmp(&right.bucket));

    ScannerDirtyUsageSnapshot {
        generation,
        pending_bucket_count,
        complete,
        buckets,
    }
}

pub fn acknowledge_dirty_usage_generation(
    instance_id: &str,
    generation: u64,
) -> std::result::Result<(), ScannerDirtyUsageAckError> {
    if instance_id != scanner_activity_epoch() {
        return Err(ScannerDirtyUsageAckError::ProcessChanged);
    }

    let (cleared_buckets, pending_buckets, cleared) = {
        let mut dirty_buckets = dirty_usage_buckets();
        let mut dirty_scopes = dirty_usage_bucket_scopes();
        let mut producer_identities = dirty_usage_producer_identities();
        let current_generation = DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire);
        if generation == 0 || generation == u64::MAX || current_generation == u64::MAX || generation > current_generation {
            return Err(ScannerDirtyUsageAckError::InvalidGeneration);
        }

        let before = dirty_buckets.len();
        let cleared = dirty_buckets
            .iter()
            .filter(|(_, dirty_generation)| **dirty_generation <= generation)
            .map(|(bucket, dirty_generation)| ScannerDirtyUsageBucket {
                bucket: bucket.clone(),
                generation: *dirty_generation,
            })
            .collect::<Vec<_>>();
        dirty_buckets.retain(|_, dirty_generation| *dirty_generation > generation);
        dirty_scopes.retain(|bucket, _| dirty_buckets.contains_key(bucket));
        producer_identities.retain(|bucket, _| dirty_buckets.contains_key(bucket));
        let cleared_buckets = before.saturating_sub(dirty_buckets.len());
        if cleared_buckets > 0 {
            advance_generation(&DIRTY_USAGE_BUCKET_GENERATION);
            advance_generation(&DIRTY_USAGE_REMOVAL_GENERATION);
        }
        (cleared_buckets, dirty_buckets.len(), cleared)
    };
    notify_dirty_usage_clear(cleared);
    global_metrics()
        .record_scanner_dirty_usage_cycle_clear(usize_to_u64_saturated(cleared_buckets), usize_to_u64_saturated(pending_buckets));
    Ok(())
}

pub(crate) fn dirty_usage_generation() -> u64 {
    DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire)
}

pub fn clear_dirty_usage_bucket(bucket: &str) {
    if bucket.is_empty() {
        return;
    }

    let (pending_buckets, cleared) = {
        let mut dirty_buckets = dirty_usage_buckets();
        let mut dirty_scopes = dirty_usage_bucket_scopes();
        let mut producer_identities = dirty_usage_producer_identities();
        let cleared = dirty_buckets.remove(bucket).map(|generation| ScannerDirtyUsageBucket {
            bucket: bucket.to_string(),
            generation,
        });
        dirty_scopes.remove(bucket);
        producer_identities.remove(bucket);
        DIRTY_USAGE_PRODUCER_COVERAGE.store(0, Ordering::Release);
        advance_generation(&DIRTY_USAGE_BUCKET_GENERATION);
        if cleared.is_some() {
            advance_generation(&DIRTY_USAGE_REMOVAL_GENERATION);
        }
        (dirty_buckets.len(), cleared)
    };
    if let Some(cleared) = cleared {
        notify_dirty_usage_clear(vec![cleared]);
    }
    global_metrics().record_scanner_dirty_usage_clear(usize_to_u64_saturated(pending_buckets));
}

/// Dirty-usage state captured immediately before a cycle lists its buckets.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct DirtyUsageListingCutoff {
    pub(super) generation: u64,
    /// `None` when the caller did not capture removals; the snapshot then
    /// admits scoping only under the strict `covers_all_pending` rule.
    removal_generation: Option<u64>,
}

pub(super) fn dirty_usage_listing_cutoff() -> DirtyUsageListingCutoff {
    // Removals advance both counters under this lock, so reading them under
    // it pairs the generation with every removal that precedes it.
    let _dirty_buckets = dirty_usage_buckets();
    DirtyUsageListingCutoff {
        generation: DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire),
        removal_generation: Some(DIRTY_USAGE_REMOVAL_GENERATION.load(Ordering::Acquire)),
    }
}

#[cfg(test)]
pub(super) fn snapshot_dirty_usage_buckets(buckets: &[BucketInfo], absent_generation_cutoff: u64) -> DirtyUsageSnapshot {
    snapshot_dirty_usage_buckets_after_listing(
        buckets,
        DirtyUsageListingCutoff {
            generation: absent_generation_cutoff,
            removal_generation: None,
        },
    )
}

/// Snapshot the dirty map after the bucket listing taken at `cutoff`.
///
/// The snapshot holds every entry recorded at or before the cutoff and every
/// later entry for a listed bucket. The only entries it leaves out are
/// buckets this cycle did not list that became dirty after the cutoff: the
/// walk cannot visit them, certification never clears them, and
/// `pending_dirty_usage_buckets` reports them, so the next cycle selects them.
///
/// `covers_all_pending` keeps its strict meaning (nothing moved during the
/// listing) because segment-reuse evidence and `DirtyUsageSnapshotStatus`
/// bind to an unchanged generation window. `covers_listed_pending` is the
/// weaker property a bucket-scoped walk needs: no entry was removed or
/// replaced during the listing, so every bucket changed since the baseline
/// that this cycle can walk is still in the snapshot. A removal in the window
/// may be a certification against a publication newer than the baseline the
/// cycle loaded, and scoping would then reuse a stale baseline value for that
/// bucket, so any removal keeps the strict rule.
pub(super) fn snapshot_dirty_usage_buckets_after_listing(
    buckets: &[BucketInfo],
    cutoff: DirtyUsageListingCutoff,
) -> DirtyUsageSnapshot {
    let absent_generation_cutoff = cutoff.generation;
    let (snapshot, scopes, generation, covers_all_pending, covers_listed_pending) = {
        let dirty_buckets = dirty_usage_buckets();
        let dirty_scopes = dirty_usage_bucket_scopes();
        let listed_buckets = dirty_buckets
            .values()
            .any(|generation| *generation > absent_generation_cutoff)
            .then(|| buckets.iter().map(|bucket| bucket.name.as_str()).collect::<HashSet<_>>());
        let snapshot = dirty_buckets
            .iter()
            .filter(|(bucket, generation)| {
                **generation <= absent_generation_cutoff
                    || listed_buckets
                        .as_ref()
                        .is_some_and(|listed_buckets| listed_buckets.contains(bucket.as_str()))
            })
            .map(|(bucket, generation)| (bucket.clone(), *generation))
            .collect::<DirtyUsageBuckets>();
        let scopes = snapshot
            .keys()
            .map(|bucket| {
                (
                    bucket.clone(),
                    dirty_scopes
                        .get(bucket)
                        .cloned()
                        .unwrap_or(DirtyUsageBucketScope::WholeBucket),
                )
            })
            .collect::<DirtyUsageBucketScopes>();
        let generation = DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire);
        let covers_all_pending = generation == absent_generation_cutoff && snapshot.len() == dirty_buckets.len();
        let removal_generation = DIRTY_USAGE_REMOVAL_GENERATION.load(Ordering::Acquire);
        let no_removal_since_cutoff = cutoff
            .removal_generation
            .is_some_and(|before| before == removal_generation && removal_generation != u64::MAX);
        // The filter above already guarantees the second clause; it is
        // restated so a change to the filter cannot silently drop a listed
        // bucket from a scoped walk.
        let covers_listed_pending = covers_all_pending
            || (generation != u64::MAX
                && no_removal_since_cutoff
                && dirty_buckets.iter().all(|(bucket, dirty_generation)| {
                    snapshot.contains_key(bucket)
                        || (*dirty_generation > absent_generation_cutoff
                            && listed_buckets
                                .as_ref()
                                .is_some_and(|listed_buckets| !listed_buckets.contains(bucket.as_str())))
                }));
        (snapshot, scopes, generation, covers_all_pending, covers_listed_pending)
    };
    global_metrics().record_scanner_dirty_usage_cycle_snapshot(usize_to_u64_saturated(snapshot.len()));
    DirtyUsageSnapshot {
        buckets: Arc::new(snapshot),
        scopes: Arc::new(scopes),
        generation,
        covers_all_pending,
        covers_listed_pending,
    }
}

pub(crate) fn dirty_usage_buckets_pending() -> bool {
    !dirty_usage_buckets().is_empty()
}

pub(crate) async fn dirty_usage_bucket_notified() {
    DIRTY_USAGE_BUCKET_NOTIFY.notified().await;
}

pub(super) fn clear_dirty_usage_buckets(snapshot: &DirtyUsageBuckets) {
    let (cleared_buckets, pending_buckets, cleared) = {
        let mut dirty_buckets = dirty_usage_buckets();
        let mut dirty_scopes = dirty_usage_bucket_scopes();
        let mut producer_identities = dirty_usage_producer_identities();
        let mut cleared_buckets = 0usize;
        let mut cleared = Vec::new();
        for (bucket, generation) in snapshot {
            if dirty_buckets.get(bucket).is_some_and(|current| current == generation) {
                dirty_buckets.remove(bucket);
                dirty_scopes.remove(bucket);
                cleared_buckets += 1;
                cleared.push(ScannerDirtyUsageBucket {
                    bucket: bucket.clone(),
                    generation: *generation,
                });
            }
        }
        if cleared_buckets > 0 {
            producer_identities.retain(|bucket, _| dirty_buckets.contains_key(bucket));
            advance_generation(&DIRTY_USAGE_BUCKET_GENERATION);
            advance_generation(&DIRTY_USAGE_REMOVAL_GENERATION);
        }
        (cleared_buckets, dirty_buckets.len(), cleared)
    };
    notify_dirty_usage_clear(cleared);
    global_metrics()
        .record_scanner_dirty_usage_cycle_clear(usize_to_u64_saturated(cleared_buckets), usize_to_u64_saturated(pending_buckets));
}

pub(super) fn dirty_usage_buckets_excluding_failed(
    snapshot: &DirtyUsageBuckets,
    failed_buckets: &HashSet<String>,
) -> DirtyUsageBuckets {
    snapshot
        .iter()
        .filter(|(bucket, _)| !failed_buckets.contains(*bucket))
        .map(|(bucket, generation)| (bucket.clone(), *generation))
        .collect()
}

/// Plan the per-bucket certification of a walk. The returned snapshot is
/// applied by `clear_dirty_usage_buckets`, which removes only the buckets
/// whose generation still equals the start snapshot: a bucket written during
/// the walk keeps its newer generation and stays pending. The dirty-usage
/// generation therefore does not need to be unchanged; only the guardrail
/// must have passed.
pub(super) fn should_clear_dirty_usage_snapshot(
    result_ok: bool,
    completed_all_sets: bool,
    guardrail_passed: bool,
    dirty_buckets: &DirtyUsageBuckets,
    failed_buckets: &HashSet<String>,
) -> Option<DirtyUsageBuckets> {
    if result_ok && completed_all_sets && guardrail_passed {
        return Some(dirty_usage_buckets_excluding_failed(dirty_buckets, failed_buckets));
    }

    None
}

/// Buckets the walk cannot certify against its start snapshot: every dirty
/// bucket whose generation differs from the snapshot's, including buckets
/// dirtied after the snapshot was taken. Only a `Complete` cycle reads this,
/// and a failed bucket never reaches `Complete`, so the failed set that
/// `dirty_usage_buckets_excluding_failed` removes is empty here. The caller
/// adds the buckets whose walk stopped early behind a certified value; they
/// are pending whether or not the dirty map names them.
pub(super) fn pending_dirty_usage_buckets(snapshot: &DirtyUsageBuckets) -> BTreeSet<String> {
    let dirty_buckets = dirty_usage_buckets();
    dirty_buckets
        .iter()
        .filter(|(bucket, generation)| snapshot.get(bucket.as_str()) != Some(*generation))
        .map(|(bucket, _)| bucket.clone())
        .collect()
}

pub(super) async fn record_failed_dirty_bucket(failed_buckets: &Arc<Mutex<HashSet<String>>>, bucket: &str) {
    failed_buckets.lock().await.insert(bucket.to_string());
}

pub(super) async fn record_partial_dirty_bucket(partial_buckets: &Arc<Mutex<HashSet<String>>>, bucket: &str) {
    partial_buckets.lock().await.insert(bucket.to_string());
}

pub(super) async fn requeue_bucket_work(
    bucket_tx: &mpsc::Sender<BucketInfo>,
    bucket: &BucketInfo,
    work_guard: &mut BucketWorkGuard,
) -> bool {
    work_guard.settle_service_for_requeue();
    if bucket_tx.send(bucket.clone()).await.is_err() {
        return false;
    }

    work_guard.mark_requeued();
    true
}

pub(super) async fn mark_unprocessed_bucket_work_failed(
    bucket_rx: &Mutex<mpsc::Receiver<BucketInfo>>,
    remaining: &Arc<AtomicUsize>,
    complete: &CancellationToken,
    failed_buckets: &Arc<Mutex<HashSet<String>>>,
) -> usize {
    let mut failed_count = 0;
    let mut receiver = bucket_rx.lock().await;
    while let Some(bucket) = receiver.recv().await {
        record_failed_dirty_bucket(failed_buckets, &bucket.name).await;
        drop(BucketWorkGuard::new(remaining.clone(), complete.clone()));
        failed_count += 1;
    }
    failed_count
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum DirtyUsageSnapshotStatus {
    Current,
    Changed,
    Unverified,
}

pub(super) fn dirty_usage_snapshot_status(snapshot: &DirtyUsageSnapshot) -> DirtyUsageSnapshotStatus {
    let generation = DIRTY_USAGE_BUCKET_GENERATION.load(Ordering::Acquire);
    if generation == u64::MAX {
        DirtyUsageSnapshotStatus::Unverified
    } else if snapshot.covers_all_pending && generation == snapshot.generation {
        DirtyUsageSnapshotStatus::Current
    } else {
        DirtyUsageSnapshotStatus::Changed
    }
}

pub(super) fn dirty_usage_producer_evidence(snapshot: &DirtyUsageSnapshot) -> DirtyUsageProducerEvidence {
    let snapshot_current = dirty_usage_snapshot_status(snapshot) == DirtyUsageSnapshotStatus::Current
        && snapshot.generation != 0
        && snapshot.generation != u64::MAX
        && !snapshot.buckets.is_empty();
    let producer_identities = dirty_usage_producer_identities();
    let mut generation_start = u64::MAX;
    let mut generation_end = 0;
    let producer_identity_coverage_complete = snapshot_current
        && snapshot.buckets.iter().all(|(bucket, generation)| {
            producer_identities.get(bucket).is_some_and(|state| {
                generation_start = generation_start.min(state.first_generation);
                generation_end = generation_end.max(state.last_generation);
                state.fully_identified && state.last_generation == *generation
            })
        })
        && DIRTY_USAGE_PRODUCER_COVERAGE.load(Ordering::Acquire)
            & crate::segment_invalidation::SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION_COVERAGE_MASK
            == crate::segment_invalidation::SegmentInvalidationProducerIdentity::REQUIRED_PRODUCTION_COVERAGE_MASK;
    let durable_dirty_producer_journal = producer_identity_coverage_complete
        && snapshot
            .buckets
            .keys()
            .all(|bucket| producer_identities.get(bucket).is_some_and(|state| state.durable_replayed));
    let generation_window_bound = producer_identity_coverage_complete
        && generation_start != u64::MAX
        && generation_end >= generation_start
        && generation_end <= snapshot.generation;

    DirtyUsageProducerEvidence {
        producer_identity_coverage_complete,
        durable_producer_identity: durable_dirty_producer_journal,
        durable_dirty_producer_journal,
        restart_gap_absent: durable_dirty_producer_journal,
        generation_window_bound,
        generation_start: if generation_window_bound { generation_start } else { 0 },
        generation_end: if generation_window_bound { generation_end } else { 0 },
    }
}

#[cfg(test)]
pub(super) fn dirty_usage_bucket_count() -> usize {
    dirty_usage_buckets().len()
}

#[cfg(test)]
pub(crate) fn clear_dirty_usage_buckets_for_tests() {
    dirty_usage_buckets().clear();
    advance_generation(&DIRTY_USAGE_REMOVAL_GENERATION);
    dirty_usage_bucket_scopes().clear();
    dirty_usage_producer_identities().clear();
    DIRTY_USAGE_PRODUCER_COVERAGE.store(0, Ordering::Release);
}

#[cfg(test)]
pub(crate) fn dirty_usage_buckets_for_tests() -> DirtyUsageBuckets {
    dirty_usage_buckets().clone()
}

#[cfg(test)]
pub(crate) fn dirty_usage_bucket_scopes_for_tests() -> DirtyUsageBucketScopes {
    dirty_usage_bucket_scopes().clone()
}
