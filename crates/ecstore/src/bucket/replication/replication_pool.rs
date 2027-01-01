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

use super::replication_config_store::ReplicationConfigStore;
use super::replication_delete_retry;
use super::replication_error_boundary::{Error as EcstoreError, is_err_object_not_found, is_err_version_not_found};
use super::replication_filemeta_boundary::{
    MrfOpKind, MrfReplicateEntry, PendingReplicationStatusWriteback, REPLICATE_HEAL_DELETE, ReplicateDecision,
    ReplicateObjectInfo, ReplicatedTargetInfo, ReplicationGenerationSnapshot, ReplicationState, ReplicationStatusType,
    ReplicationType, ReplicationWorkerOperation, ResyncDecision, replicate_decision_for_admitted_targets,
};
use super::replication_lock_boundary::ReplicationLockTiming;
use super::replication_logging::{EVENT_REPLICATION_CONFIG_LOOKUP_SKIPPED, LOG_COMPONENT_ECSTORE, LOG_SUBSYSTEM_REPLICATION};
use super::replication_metadata_boundary::ReplicationMetadataStore;
use super::replication_object_config::{ReplicationConfig, check_replicate_delete_strict, must_replicate};
use super::replication_object_decision_boundary::MustReplicateOptions;
use super::replication_queue_boundary::{
    DeletedObjectReplicationInfo, LARGE_WORKER_COUNT, ReplicationBackpressureRecommendation, ReplicationBackpressureState,
    ReplicationBatchAdmission, ReplicationHealQueueAction, ReplicationHealQueueResult, ReplicationHealResyncDeletes,
    ReplicationOperation, ReplicationPoolOpts, ReplicationPriority, ReplicationQueueAdmission, ReplicationWorkerQueue,
    WORKER_MAX_LIMIT, initial_worker_counts, large_worker_backpressure_resize, mrf_worker_size_to_count,
    replication_backpressure_recommendation, replication_heal_queue_action, resized_worker_counts, should_queue_large_object,
    worker_queue_for_replication_type,
};
use super::replication_resync_boundary::ResyncStatusType;
use super::replication_resync_boundary::{
    BucketReplicationResyncStatus, RESYNC_FILE_MAX_BYTES, ResyncOpts, TargetReplicationResyncStatus, decode_mrf_file,
    decode_resync_file, encode_mrf_file, encode_resync_file, should_auto_resume_resync,
};
use super::replication_resyncer::{
    DeleteReplicationAttempt, ReplicationAttemptDisposition, ReplicationAttemptOrigin, ReplicationResyncer,
    get_heal_replicate_object_info, owed_replication_arns, persist_pending_replication_status_writeback,
    replicate_delete_attempt, replicate_delete_with_outcome, replicate_object_with_claims, replicate_object_with_outcome,
    update_resync_status_cas,
};
use super::replication_state::ReplicationStats;
use super::replication_storage_boundary::{
    HTTPPreconditions, ObjectInfo, ObjectOptions, ObjectToDelete, ReplicationDeletedObject, ReplicationObjectIO,
    ReplicationStorage, WriteCommitGuard,
};
use super::replication_target_boundary::{BucketTargetError, ReplicationTargetStore, replication_object_is_ssec_encrypted};
use super::replication_upload_lanes::{Admission, LaneOperation, ObjectKey, UploadLanes};
use super::replication_versioning_boundary::ReplicationVersioningStore;
use super::runtime_boundary as runtime_sources;
use crate::bucket::endpoint_upload_slots::{EndpointUploadSlots, UploadClaims};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use futures_util::stream::{self, StreamExt};
use metrics::{counter, histogram};
use rustfs_utils::hash::HashAlgorithm;
use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;
use std::collections::hash_map::Entry;
use std::sync::Arc;
use std::sync::LazyLock;
use std::sync::RwLock as StdRwLock;
use std::sync::atomic::AtomicI32;
use std::sync::atomic::Ordering;
use std::time::Instant;
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tokio::sync::mpsc;
use tokio::sync::mpsc::Receiver;
use tokio::sync::mpsc::Sender;
use tokio::task::JoinHandle;
use tokio::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::Instrument as _;
use tracing::{debug, info, warn};

type ForceDeleteIntentsRead = (Vec<MrfReplicateEntry>, HTTPPreconditions, bool);

const EVENT_REPLICATION_DELETE_RETRY_JOURNAL: &str = "replication_delete_retry_journal";
const EVENT_REPLICATION_WORKER_RESIZE_SKIPPED: &str = "replication_worker_resize_skipped";
const EVENT_REPLICATION_WORKER_RESIZED: &str = "replication_worker_resized";
const EVENT_REPLICATION_BACKPRESSURE: &str = "replication_backpressure";
const EVENT_REPLICATION_IN_FLIGHT_SKIPPED: &str = "replication_in_flight_skipped";
const EVENT_REPLICATION_RESYNC_LOAD_SKIPPED: &str = "replication_resync_load_skipped";
const EVENT_REPLICATION_RESYNC_RECOVERED: &str = "replication_resync_recovered";
const EVENT_REPLICATION_MRF_QUEUE_UNAVAILABLE: &str = "replication_mrf_queue_unavailable";
const EVENT_REPLICATION_MRF_SOURCE_LOOKUP_FAILED: &str = "replication_mrf_source_lookup_failed";
const DELETE_BATCH_ADMISSION_CONCURRENCY: usize = 16;
const METRIC_DELETE_BATCH_ITEMS_TOTAL: &str = "rustfs_replication_delete_batch_items_total";
const METRIC_DELETE_BATCH_SIZE: &str = "rustfs_replication_delete_batch_size";
const MRF_CORRUPT_FILE_PREFIX: &str = "config/replication/mrf.corrupt";
const MRF_PENDING_CAP: usize = 200_000;
const MRF_RETRY_INITIAL_DELAY: Duration = Duration::from_millis(100);
const MRF_RETRY_MAX_DELAY: Duration = Duration::from_secs(5);
/// Interval between runtime replays of the MRF journal, cluster-wide. A pass
/// re-attempts every retained entry, so a target that stays down costs one
/// attempt per entry per interval.
const MRF_REPLAY_INTERVAL: Duration = Duration::from_secs(300);
/// Debounce interval for wake-on-flush MRF journal replays so newly flushed
/// entries (such as lock-deferred deletes) replay promptly while preventing
/// tight loops when a target is offline.
const MRF_WAKE_REPLAY_DEBOUNCE: Duration = Duration::from_secs(5);
/// Maximum exponential retry backoff when an MRF replay pass retains pending
/// entries (e.g., while a replication target is offline), avoiding a fallback
/// to the 300s idle `MRF_REPLAY_INTERVAL`.
const MRF_RETAINED_RETRY_MAX_INTERVAL: Duration = Duration::from_secs(30);
const SOURCE_DEFERRED_FAST_RETRY_MAX: u8 = 3;
const SOURCE_DEFERRED_FAST_RETRY_BASE_DELAY: Duration = Duration::from_millis(250);
const SOURCE_DEFERRED_FAST_RETRY_CONCURRENCY: usize = 1024;

#[derive(Debug, Default)]
pub struct DurableMrfBacklog {
    pub available: bool,
    pub entries: Vec<MrfReplicateEntry>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DurableMrfBucketBacklog {
    pub bucket: String,
    pub count: u64,
    pub bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DurableMrfTargetBacklog {
    pub bucket: String,
    pub target_arn: String,
    pub count: u64,
    pub bytes: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DurableMrfBacklogSummary {
    pub available: bool,
    pub buckets: Vec<DurableMrfBucketBacklog>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct DurableMrfBacklogSnapshot {
    summary: DurableMrfBacklogSummary,
    targets: Vec<DurableMrfTargetBacklog>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MrfBucketBacklogObservability {
    pub bucket: String,
    pub pending_count: u64,
    pub pending_bytes: u64,
    pub dropped_count: u64,
    pub missed_count: u64,
    pub flush_failure_count: u64,
    pub last_flush_duration_millis: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MrfBacklogObservabilitySummary {
    pub buckets: Vec<MrfBucketBacklogObservability>,
}

static DURABLE_MRF_BACKLOG_SUMMARY: LazyLock<StdRwLock<DurableMrfBacklogSummary>> =
    LazyLock::new(|| StdRwLock::new(DurableMrfBacklogSummary::default()));
static DURABLE_MRF_TARGET_BACKLOG: LazyLock<StdRwLock<Vec<DurableMrfTargetBacklog>>> =
    LazyLock::new(|| StdRwLock::new(Vec::new()));
static MRF_BACKLOG_OBSERVABILITY: LazyLock<StdRwLock<MrfBacklogObservabilityTracker>> =
    LazyLock::new(|| StdRwLock::new(MrfBacklogObservabilityTracker::default()));

fn should_replay_force_delete_intent(entry: &MrfReplicateEntry) -> bool {
    entry.force_delete_id.is_some() && entry.force_delete_local_commit && !entry.target_arns.is_empty()
}

#[derive(Debug, Clone, Default)]
struct DurableMrfBacklogTracker {
    available: bool,
    buckets: HashMap<String, DurableMrfBucketBacklog>,
    targets: HashMap<(String, String), DurableMrfTargetBacklog>,
}

impl DurableMrfBacklogTracker {
    fn add_entry(&mut self, entry: &MrfReplicateEntry) {
        let Ok(size) = u64::try_from(entry.size) else {
            self.available = false;
            self.buckets.clear();
            self.targets.clear();
            return;
        };

        if !self.available {
            return;
        }

        let bucket_name = entry.bucket.clone();
        let bucket = match self.buckets.entry(bucket_name) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let bucket = entry.key().clone();
                entry.insert(DurableMrfBucketBacklog {
                    bucket,
                    ..Default::default()
                })
            }
        };
        bucket.count = bucket.count.saturating_add(1);
        bucket.bytes = bucket.bytes.saturating_add(size);

        for target_arn in &entry.target_arns {
            if target_arn.is_empty() {
                continue;
            }
            let key = (entry.bucket.clone(), target_arn.clone());
            let target = match self.targets.entry(key) {
                Entry::Occupied(entry) => entry.into_mut(),
                Entry::Vacant(entry) => {
                    let (bucket, target_arn) = entry.key().clone();
                    entry.insert(DurableMrfTargetBacklog {
                        bucket,
                        target_arn,
                        ..Default::default()
                    })
                }
            };
            target.count = target.count.saturating_add(1);
            target.bytes = target.bytes.saturating_add(size);
        }
    }

    fn into_snapshot(self) -> DurableMrfBacklogSnapshot {
        if !self.available {
            return DurableMrfBacklogSnapshot::default();
        }

        DurableMrfBacklogSnapshot {
            summary: DurableMrfBacklogSummary {
                available: true,
                buckets: self.buckets.into_values().collect(),
            },
            targets: self.targets.into_values().collect(),
        }
    }
}

#[allow(dead_code, reason = "backlog metrics reconstructed from MRF entries (backlog#1823)")]
fn durable_mrf_backlog_tracker_from_entries(entries: &[MrfReplicateEntry]) -> DurableMrfBacklogTracker {
    let mut tracker = DurableMrfBacklogTracker {
        available: true,
        ..Default::default()
    };
    for entry in entries {
        tracker.add_entry(entry);
    }
    tracker
}

#[derive(Debug)]
struct PendingMrfAppend {
    digest: [u8; 32],
    entry_count: usize,
}

#[derive(Debug)]
struct MrfAppendResult {
    duration_millis: u64,
    backlog: DurableMrfBacklogSnapshot,
}

fn mrf_payload_digest(data: &[u8]) -> [u8; 32] {
    let encoded = HashAlgorithm::SHA256.hash_encode(data);
    let mut digest = [0; 32];
    digest.copy_from_slice(encoded.as_ref());
    digest
}

#[derive(Debug, Clone, Default)]
struct MrfBacklogObservabilityTracker {
    buckets: HashMap<String, MrfBucketBacklogObservability>,
}

impl MrfBacklogObservabilityTracker {
    fn bucket_mut(&mut self, bucket_name: &str) -> &mut MrfBucketBacklogObservability {
        match self.buckets.entry(bucket_name.to_string()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => entry.insert(MrfBucketBacklogObservability {
                bucket: bucket_name.to_string(),
                ..Default::default()
            }),
        }
    }

    fn add_pending(&mut self, entry: &MrfReplicateEntry) {
        let Ok(size) = u64::try_from(entry.size) else {
            return;
        };
        let bucket = self.bucket_mut(&entry.bucket);
        bucket.pending_count = bucket.pending_count.saturating_add(1);
        bucket.pending_bytes = bucket.pending_bytes.saturating_add(size);
    }

    fn flush_pending_entries<'a>(&mut self, entries: impl IntoIterator<Item = &'a MrfReplicateEntry>, duration_millis: u64) {
        for entry in entries {
            let Ok(size) = u64::try_from(entry.size) else {
                continue;
            };
            let bucket = self.bucket_mut(&entry.bucket);
            bucket.pending_count = bucket.pending_count.saturating_sub(1);
            bucket.pending_bytes = bucket.pending_bytes.saturating_sub(size);
            bucket.last_flush_duration_millis = duration_millis;
        }
    }

    #[cfg(test)]
    fn record_drop(&mut self, entry: &MrfReplicateEntry) {
        let bucket = self.bucket_mut(&entry.bucket);
        bucket.dropped_count = bucket.dropped_count.saturating_add(1);
    }

    fn record_missed(&mut self, bucket_name: &str) {
        let bucket = self.bucket_mut(bucket_name);
        bucket.missed_count = bucket.missed_count.saturating_add(1);
    }

    fn record_flush_failure(&mut self, duration_millis: u64) {
        for bucket in self.buckets.values_mut().filter(|bucket| bucket.pending_count > 0) {
            bucket.flush_failure_count = bucket.flush_failure_count.saturating_add(1);
            bucket.last_flush_duration_millis = duration_millis;
        }
    }

    fn snapshot(&self) -> MrfBacklogObservabilitySummary {
        MrfBacklogObservabilitySummary {
            buckets: self.buckets.values().cloned().collect(),
        }
    }
}

fn durable_mrf_backlog_summary_from_entries<'a>(
    entries: impl IntoIterator<Item = &'a MrfReplicateEntry>,
) -> DurableMrfBacklogSnapshot {
    let mut tracker = DurableMrfBacklogTracker {
        available: true,
        ..Default::default()
    };
    for entry in entries {
        tracker.add_entry(entry);
    }
    tracker.into_snapshot()
}

#[cfg(test)]
fn durable_mrf_backlog_summary_from_sizes<I>(entries: I) -> DurableMrfBacklogSnapshot
where
    I: IntoIterator<Item = (String, i64)>,
{
    let mut tracker = DurableMrfBacklogTracker {
        available: true,
        ..Default::default()
    };
    for (bucket_name, entry_size) in entries {
        tracker.add_entry(&MrfReplicateEntry {
            bucket: bucket_name,
            object: String::new(),
            version_id: None,
            retry_count: 0,
            size: entry_size,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        });
    }
    tracker.into_snapshot()
}

fn set_durable_mrf_backlog_snapshot(snapshot: DurableMrfBacklogSnapshot) {
    match DURABLE_MRF_BACKLOG_SUMMARY.write() {
        Ok(mut guard) => *guard = snapshot.summary,
        Err(poisoned) => *poisoned.into_inner() = snapshot.summary,
    }
    match DURABLE_MRF_TARGET_BACKLOG.write() {
        Ok(mut guard) => *guard = snapshot.targets,
        Err(poisoned) => *poisoned.into_inner() = snapshot.targets,
    }
}

fn set_durable_mrf_backlog_summary(summary: DurableMrfBacklogSummary) {
    set_durable_mrf_backlog_snapshot(DurableMrfBacklogSnapshot {
        summary,
        targets: Vec::new(),
    });
}

pub fn durable_mrf_backlog_summary_snapshot() -> DurableMrfBacklogSummary {
    match DURABLE_MRF_BACKLOG_SUMMARY.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    }
}

pub fn durable_mrf_target_backlog_snapshot() -> Vec<DurableMrfTargetBacklog> {
    match DURABLE_MRF_TARGET_BACKLOG.read() {
        Ok(guard) => guard.clone(),
        Err(poisoned) => poisoned.into_inner().clone(),
    }
}

pub fn mrf_backlog_observability_snapshot() -> MrfBacklogObservabilitySummary {
    match MRF_BACKLOG_OBSERVABILITY.read() {
        Ok(guard) => guard.snapshot(),
        Err(poisoned) => poisoned.into_inner().snapshot(),
    }
}

fn update_mrf_backlog_observability(mut update: impl FnMut(&mut MrfBacklogObservabilityTracker)) {
    match MRF_BACKLOG_OBSERVABILITY.write() {
        Ok(mut guard) => update(&mut guard),
        Err(poisoned) => update(&mut poisoned.into_inner()),
    }
}

fn observe_mrf_pending(entry: &MrfReplicateEntry) {
    update_mrf_backlog_observability(|tracker| tracker.add_pending(entry));
}

fn observe_mrf_pending_flushed(entries: &[MrfReplicateEntry], duration_millis: u64) {
    update_mrf_backlog_observability(|tracker| tracker.flush_pending_entries(entries, duration_millis));
}

fn observe_mrf_missed(bucket: &str) {
    update_mrf_backlog_observability(|tracker| tracker.record_missed(bucket));
}

fn observe_mrf_flush_failure(duration_millis: u64) {
    update_mrf_backlog_observability(|tracker| tracker.record_flush_failure(duration_millis));
}

fn durable_mrf_backlog_from_read(result: Result<Vec<u8>, EcstoreError>) -> DurableMrfBacklog {
    match result {
        Ok(data) => match decode_mrf_file(&data) {
            Ok(entries) if entries.iter().all(|entry| entry.size >= 0) => DurableMrfBacklog {
                available: true,
                entries,
            },
            Ok(_) | Err(_) => DurableMrfBacklog::default(),
        },
        Err(EcstoreError::ConfigNotFound) => DurableMrfBacklog {
            available: true,
            entries: Vec::new(),
        },
        Err(_) => DurableMrfBacklog::default(),
    }
}

pub fn read_durable_mrf_backlog<S: ReplicationObjectIO>(storage: Arc<S>) -> BoxFuture<'static, DurableMrfBacklog> {
    Box::pin(async move {
        durable_mrf_backlog_from_read(ReplicationConfigStore::read(storage, ReplicationMetadataStore::MRF_REPLICATION_FILE).await)
    })
}

pub fn persist_force_delete_intent<S: ReplicationStorage>(
    storage: Arc<S>,
    entry: MrfReplicateEntry,
) -> BoxFuture<'static, Result<(), EcstoreError>> {
    Box::pin(async move {
        let mut entry = entry;

        entry.force_delete_local_commit = false;
        update_force_delete_intents(storage, move |entries, _exists| {
            if entries
                .iter()
                .any(|existing| existing.force_delete_id == entry.force_delete_id)
            {
                return Ok(false);
            }
            entries.push(entry.clone());
            Ok(true)
        })
        .await
    })
}

pub fn commit_force_delete_intent<S: ReplicationStorage>(
    storage: Arc<S>,
    operation_id: uuid::Uuid,
) -> BoxFuture<'static, Result<(), EcstoreError>> {
    Box::pin(async move {
        update_force_delete_intents(storage, move |entries, exists| {
            if !exists {
                return Err(EcstoreError::ConfigNotFound);
            }
            let Some(entry) = entries.iter_mut().find(|entry| entry.force_delete_id == Some(operation_id)) else {
                return Err(EcstoreError::ConfigNotFound);
            };
            if entry.force_delete_local_commit {
                return Ok(false);
            }
            entry.force_delete_local_commit = true;
            Ok(true)
        })
        .await
    })
}

pub fn complete_force_delete_intent<S: ReplicationStorage>(
    storage: Arc<S>,
    operation_id: uuid::Uuid,
) -> BoxFuture<'static, Result<(), EcstoreError>> {
    Box::pin(async move {
        update_force_delete_intents(storage, move |entries, exists| {
            if !exists {
                return Ok(false);
            }
            let original_len = entries.len();
            entries.retain(|entry| entry.force_delete_id != Some(operation_id));
            Ok(entries.len() != original_len)
        })
        .await
    })
}

const FORCE_DELETE_INTENT_CAS_RETRIES: usize = 3;

/// How many runs a node checks for a missing leader in one pass.
const RESYNC_TAKEOVER_CHECKS_PER_PASS: usize = 64;
const RESYNC_LEADER_PROBE_TIMEOUT: Duration = Duration::from_millis(200);

fn is_retryable_force_delete_error(error: &EcstoreError) -> bool {
    matches!(error, EcstoreError::PreconditionFailed) || error.to_string().contains("force-delete journal lock lost")
}

fn update_force_delete_intents<'a, S, F>(storage: Arc<S>, update: F) -> BoxFuture<'a, Result<(), EcstoreError>>
where
    S: ReplicationStorage,
    F: FnMut(&mut Vec<MrfReplicateEntry>, bool) -> Result<bool, EcstoreError> + Send + 'a,
{
    Box::pin(async move {
        let mut update = update;

        let file = ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE;
        for attempt in 0..=FORCE_DELETE_INTENT_CAS_RETRIES {
            let result = {
                let lock = storage
                    .new_ns_lock(
                        ReplicationMetadataStore::rustfs_meta_bucket(),
                        ReplicationMetadataStore::FORCE_DELETE_REPLICATION_TRANSACTION_LOCK,
                    )
                    .await?;
                // Lock order is transaction namespace lock -> force-delete journal object lock.
                // Keep the transaction guard alive through the conditional write so legacy
                // writers cannot interleave a read-modify-write transition within this process.
                let guard = WriteCommitGuard::acquire(&lock, ReplicationLockTiming::acquire_timeout()).await?;
                let (mut entries, preconditions, exists) = read_force_delete_intents(storage.clone(), file).await?;
                if !update(&mut entries, exists)? {
                    return Ok(());
                }
                save_force_delete_intents(storage.clone(), file, &guard, entries, preconditions).await
            };

            match result {
                Err(error) if is_retryable_force_delete_error(&error) && attempt < FORCE_DELETE_INTENT_CAS_RETRIES => {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                result => return result,
            }
        }
        Err(EcstoreError::other("force-delete journal update retries exhausted"))
    })
}

fn read_force_delete_intents<S: ReplicationObjectIO>(
    storage: Arc<S>,
    file: &str,
) -> BoxFuture<'_, Result<ForceDeleteIntentsRead, EcstoreError>> {
    Box::pin(async move {
        match ReplicationConfigStore::read_no_lock_with_metadata(storage, file).await {
            Ok((data, object_info)) => {
                let etag = object_info
                    .etag
                    .filter(|etag| !etag.trim().is_empty())
                    .ok_or_else(|| EcstoreError::other("force-delete journal has no ETag for conditional update"))?;
                Ok((
                    decode_mrf_file(&data)?,
                    HTTPPreconditions {
                        if_match: Some(etag),
                        ..Default::default()
                    },
                    true,
                ))
            }
            Err(EcstoreError::ConfigNotFound) => Ok((
                Vec::new(),
                HTTPPreconditions {
                    if_none_match: Some("*".to_string()),
                    ..Default::default()
                },
                false,
            )),
            Err(err) => Err(err),
        }
    })
}

fn save_force_delete_intents<'a, S: ReplicationStorage>(
    storage: Arc<S>,
    file: &'a str,
    guard: &'a WriteCommitGuard,
    entries: Vec<MrfReplicateEntry>,
    preconditions: HTTPPreconditions,
) -> BoxFuture<'a, Result<(), EcstoreError>> {
    Box::pin(async move {
        ensure_force_delete_journal_lock_held(guard.is_lock_lost())?;
        ReplicationConfigStore::save_conditional(storage, file, encode_mrf_file(&entries)?, preconditions).await
    })
}

fn ensure_force_delete_journal_lock_held(lock_lost: bool) -> Result<(), EcstoreError> {
    if lock_lost {
        return Err(EcstoreError::other("force-delete journal lock lost before conditional update"));
    }
    Ok(())
}

fn ensure_mrf_journal_lock_held(lock_lost: bool) -> Result<(), EcstoreError> {
    if lock_lost {
        return Err(EcstoreError::other("MRF journal lock lost before conditional update"));
    }
    Ok(())
}

fn mrf_journal_preconditions(etag: Option<&str>, exists: bool) -> Option<HTTPPreconditions> {
    if exists {
        etag.filter(|value| !value.trim().is_empty()).map(|etag| HTTPPreconditions {
            if_match: Some(etag.to_string()),
            ..Default::default()
        })
    } else {
        Some(HTTPPreconditions {
            if_none_match: Some("*".to_string()),
            ..Default::default()
        })
    }
}

fn mrf_prefix_matches(current: &[MrfReplicateEntry], prefix: &[MrfReplicateEntry]) -> bool {
    current.starts_with(prefix)
}

fn read_mrf_entries<S: ReplicationObjectIO>(storage: Arc<S>) -> BoxFuture<'static, Result<Vec<MrfReplicateEntry>, EcstoreError>> {
    Box::pin(async move {
        match ReplicationConfigStore::read(storage, ReplicationMetadataStore::MRF_REPLICATION_FILE).await {
            Ok(data) if data.is_empty() => Ok(Vec::new()),
            Ok(data) => decode_mrf_file(&data),
            Err(EcstoreError::ConfigNotFound) => Ok(Vec::new()),
            Err(error) => Err(error),
        }
    })
}

/// Acknowledge only the generation read by the recovery leader. Entries appended
/// after that generation are retained as a suffix and replayed on the next pass.
/// Lock order: recovery leader lock -> MRF journal object lock.
fn acknowledge_mrf_recovery<'a, S: ReplicationStorage>(
    storage: Arc<S>,
    recovery_guard: &'a rustfs_lock::NamespaceLockGuard,
    replayed_prefix: &'a [MrfReplicateEntry],
    retry_entries: &'a [MrfReplicateEntry],
) -> BoxFuture<'a, Result<Vec<MrfReplicateEntry>, EcstoreError>> {
    Box::pin(async move {
        let file = ReplicationMetadataStore::MRF_REPLICATION_FILE;
        for _attempt in 0..=FORCE_DELETE_INTENT_CAS_RETRIES {
            let lock = storage
                .new_ns_lock(ReplicationMetadataStore::rustfs_meta_bucket(), file)
                .await?;
            let guard = WriteCommitGuard::acquire(&lock, ReplicationLockTiming::acquire_timeout()).await?;
            let current = ReplicationConfigStore::read_no_lock_with_metadata_preserve_empty(storage.clone(), file).await;
            let (current_data, current_etag, current_exists) = match current {
                Ok((data, object_info)) => (data, object_info.etag, true),
                Err(EcstoreError::ConfigNotFound) => (Vec::new(), None, false),
                Err(error) => return Err(error),
            };
            let current_entries = if current_data.is_empty() {
                Vec::new()
            } else {
                decode_mrf_file(&current_data)?
            };
            if !mrf_prefix_matches(&current_entries, replayed_prefix) {
                return Err(EcstoreError::other("MRF recovery prefix changed before acknowledgement"));
            }

            let mut retained =
                Vec::with_capacity(retry_entries.len() + current_entries.len().saturating_sub(replayed_prefix.len()));
            retained.extend_from_slice(retry_entries);
            retained.extend_from_slice(&current_entries[replayed_prefix.len()..]);
            if recovery_guard.is_lock_lost() || guard.is_lock_lost() {
                return Err(EcstoreError::other("MRF recovery lock lost before acknowledgement"));
            }
            let Some(preconditions) = mrf_journal_preconditions(current_etag.as_deref(), current_exists) else {
                return Err(EcstoreError::other("MRF journal has no ETag for recovery acknowledgement"));
            };
            let data = if retained.is_empty() {
                Vec::new()
            } else {
                encode_mrf_file(&retained)?
            };
            match ReplicationConfigStore::save_conditional_no_lock(storage.clone(), file, data, preconditions, &guard).await {
                Ok(()) => return Ok(retained),
                Err(EcstoreError::PreconditionFailed) => continue,
                Err(error) => return Err(error),
            }
        }
        Err(EcstoreError::PreconditionFailed)
    })
}

/// Acquires the MRF recovery leader lock for one journal replay pass.
/// Returns `None` (after logging) when the lock cannot be created or another
/// node is already processing the backlog.
fn acquire_mrf_recovery_guard<S: ReplicationStorage>(storage: &Arc<S>) -> BoxFuture<'_, Option<rustfs_lock::NamespaceLockGuard>> {
    Box::pin(async move {
        let recovery_lock = match storage
            .new_ns_lock(
                ReplicationMetadataStore::rustfs_meta_bucket(),
                ReplicationMetadataStore::MRF_REPLICATION_RECOVERY_LOCK,
            )
            .await
        {
            Ok(lock) => lock,
            Err(error) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %error,
                    "Failed to create the MRF recovery leader lock"
                );
                return None;
            }
        };
        match recovery_lock
            .get_write_lock_quiet(ReplicationLockTiming::acquire_timeout())
            .await
        {
            Ok(guard) => Some(guard),
            Err(_) => {
                debug!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    "Another node is already processing the MRF recovery backlog"
                );
                None
            }
        }
    })
}

/// Reads and decodes the on-disk MRF recovery file.
/// Returns `None` when there is nothing to replay: missing file (publishes an
/// empty available summary), read failure, or corrupt data (quarantined).
fn load_mrf_recovery_entries<S: ReplicationStorage>(storage: &Arc<S>) -> BoxFuture<'_, Option<Vec<MrfReplicateEntry>>> {
    Box::pin(async move {
        let data = match ReplicationConfigStore::read(storage.clone(), ReplicationMetadataStore::MRF_REPLICATION_FILE).await {
            Ok(d) => d,
            Err(EcstoreError::ConfigNotFound) => {
                set_durable_mrf_backlog_summary(DurableMrfBacklogSummary {
                    available: true,
                    buckets: Vec::new(),
                });
                return None;
            }
            Err(e) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %e,
                    "Failed to load MRF recovery file"
                );
                return None;
            }
        };

        match decode_mrf_file(&data) {
            Ok(v) => Some(v),
            Err(e) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %e,
                    "Failed to decode MRF recovery file — preserving corrupt data"
                );
                quarantine_mrf_file(storage, &data).await;
                None
            }
        }
    })
}

/// Replays one MRF recovery entry by operation kind.
/// Returns `None` when the entry is skipped entirely (no admission outcome);
/// entries that must be retried later are pushed onto `retry_entries`.
fn replay_mrf_entry<'a, S: ReplicationStorage>(
    entry: &'a MrfReplicateEntry,
    storage: &'a Arc<S>,
    retry_entries: &'a mut Vec<MrfReplicateEntry>,
) -> BoxFuture<'a, Option<ReplicationQueueAdmission>> {
    Box::pin(async move {
        match entry.op {
            MrfOpKind::Delete => replay_mrf_delete_entry(entry, storage, retry_entries).await,
            MrfOpKind::Object | MrfOpKind::Heal | MrfOpKind::ExistingObject | MrfOpKind::Metadata => {
                replay_mrf_object_entry(entry, storage, retry_entries).await
            }
        }
    })
}

/// Replays a delete-kind MRF entry: force-delete intents replay directly,
/// stale force-delete generations are skipped, and plain deletes are
/// reconstructed as heal deletes.
fn replay_mrf_delete_entry<'a, S: ReplicationStorage>(
    entry: &'a MrfReplicateEntry,
    storage: &'a Arc<S>,
    retry_entries: &'a mut Vec<MrfReplicateEntry>,
) -> BoxFuture<'a, Option<ReplicationQueueAdmission>> {
    Box::pin(async move {
        if should_replay_force_delete_intent(entry) {
            let operation_id = entry.force_delete_id?;
            let delete = force_delete_heal_replication_info(entry, operation_id);
            if replicate_delete_with_outcome(delete, storage.clone()).await {
                Some(ReplicationQueueAdmission::Queued)
            } else {
                Some(ReplicationQueueAdmission::Missed)
            }
        } else if entry.force_delete_id.is_some() {
            Some(ReplicationQueueAdmission::Skipped)
        } else {
            replay_mrf_reconstructed_delete(entry, storage, retry_entries).await
        }
    })
}

/// Pure DTO construction: heal replication info for a replayed force-delete intent.
fn force_delete_heal_replication_info(entry: &MrfReplicateEntry, operation_id: uuid::Uuid) -> DeletedObjectReplicationInfo {
    DeletedObjectReplicationInfo {
        delete_object: ReplicationDeletedObject {
            object_name: entry.object.clone(),
            force_delete: true,
            force_delete_id: Some(operation_id),
            force_delete_target_arns: entry.target_arns.clone(),
            force_delete_generation: entry.force_delete_generation,
            ..Default::default()
        },
        bucket: entry.bucket.clone(),
        op_type: ReplicationType::Heal,
        event_type: REPLICATE_HEAL_DELETE.to_string(),
        ..Default::default()
    }
}

/// Reconstruct a heal delete and re-queue it.  We do NOT call
/// get_object_info here because the delete-marker or version may
/// already be absent from the local store — that is expected.
pub(super) fn replay_mrf_reconstructed_delete<'a, S: ReplicationStorage>(
    entry: &'a MrfReplicateEntry,
    storage: &'a Arc<S>,
    retry_entries: &'a mut Vec<MrfReplicateEntry>,
) -> BoxFuture<'a, Option<ReplicationQueueAdmission>> {
    Box::pin(async move {
        // The delete worker decides under the replication lock which of the
        // recorded targets are still owed the delete.
        let versioned = ReplicationVersioningStore::prefix_enabled(&entry.bucket, &entry.object).await;
        let oi = ObjectInfo {
            bucket: entry.bucket.clone(),
            name: entry.object.clone(),
            version_id: entry.version_id,
            delete_marker: entry.delete_marker,
            ..Default::default()
        };
        let dsc = resolve_mrf_delete_replicate_decision(entry, &oi, versioned, retry_entries).await?;
        let dv = reconstructed_heal_delete_info(entry, &oi, &dsc);
        if replicate_delete_with_outcome(dv, storage.clone()).await {
            Some(ReplicationQueueAdmission::Queued)
        } else {
            Some(ReplicationQueueAdmission::Missed)
        }
    })
}

/// The MRF entry does not persist the replication decision and the
/// source object is gone, so re-derive the decision from the live
/// bucket config (mirroring get_heal_replicate_object_info) and set
/// it on the reconstructed delete. Without this the decision string
/// is empty and the delete replicates to zero targets — a silent
/// no-op that leaves replicas diverged (backlog#858 / #799 B9).
fn resolve_mrf_delete_replicate_decision<'a>(
    entry: &'a MrfReplicateEntry,
    oi: &'a ObjectInfo,
    versioned: bool,
    retry_entries: &'a mut Vec<MrfReplicateEntry>,
) -> BoxFuture<'a, Option<ReplicateDecision>> {
    Box::pin(async move {
        if entry.target_arns.is_empty() {
            match ReplicationMetadataStore::optional_replication_config(&entry.bucket).await {
                Ok(None) => None,
                Err(_) => {
                    retry_entries.push(entry.clone());
                    None
                }
                Ok(Some(_)) => match check_replicate_delete_strict(
                    &entry.bucket,
                    &ObjectToDelete {
                        object_name: entry.object.clone(),
                        version_id: entry.version_id,
                        ..Default::default()
                    },
                    oi,
                    &ObjectOptions {
                        versioned,
                        ..Default::default()
                    },
                    None,
                )
                .await
                {
                    Ok(dsc) => Some(dsc),
                    Err(_) => {
                        retry_entries.push(entry.clone());
                        None
                    }
                },
            }
        } else {
            Some(replicate_decision_for_admitted_targets(&entry.target_arns))
        }
    })
}

/// Pure DTO construction: reconstructed heal delete carrying the re-derived
/// replication decision.
fn reconstructed_heal_delete_info(
    entry: &MrfReplicateEntry,
    oi: &ObjectInfo,
    dsc: &ReplicateDecision,
) -> DeletedObjectReplicationInfo {
    let mut rstate = oi.replication_state();
    rstate.replicate_decision_str = dsc.to_string();
    // The caller hands us a blank ObjectInfo (the source marker may already be
    // gone), so the state above carries no target-assigned marker version ids.
    // Restore them from the journal: `delete_marker_purge_version_id` must hit
    // the id the target reported, not fall back to the source marker id, which
    // a target that mints its own ids answers with an idempotent 204 that would
    // acknowledge the intent while the real marker stays behind (backlog#2290).
    // The corrupt flag rides along so a refusal stays a refusal after restart.
    for (arn, version_id) in &entry.target_delete_marker_version_ids {
        rstate
            .target_delete_marker_version_ids
            .entry(arn.clone())
            .or_insert_with(|| version_id.clone());
    }
    rstate.target_delete_marker_version_ids_corrupt |= entry.target_delete_marker_version_ids_corrupt;

    let delete_marker_mtime = entry
        .delete_marker_mtime
        .and_then(|nanos| OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos)).ok());

    DeletedObjectReplicationInfo {
        delete_object: ReplicationDeletedObject {
            object_name: entry.object.clone(),
            version_id: entry.version_id,
            delete_marker_version_id: entry.delete_marker_version_id,
            delete_marker: entry.delete_marker,
            delete_marker_mtime,
            force_delete: entry.force_delete,
            replication_state: Some(rstate),
            ..Default::default()
        },
        bucket: entry.bucket.clone(),
        op_type: ReplicationType::Heal,
        event_type: REPLICATE_HEAL_DELETE.to_string(),
        ..Default::default()
    }
}

fn clear_object_carried_writeback(object: &mut ReplicateObjectInfo) {
    object.carried_target_statuses.clear();
    object.carried_target_version_ledger.clear();
    object.carried_resync_stamps.clear();
    object.carried_expired_retention_rejections.clear();
    object.carried_expected_target_statuses.clear();
    object.carried_expected_resync_stamps.clear();
    object.carried_expected_target_version_ledger.clear();
    object.carried_expected_expired_retention_rejections.clear();
}

fn clear_mrf_carried_writeback(entry: &mut MrfReplicateEntry) {
    entry.carried_target_statuses.clear();
    entry.carried_target_version_ledger.clear();
    entry.carried_resync_stamps.clear();
    entry.carried_expired_retention_rejections.clear();
    entry.carried_expected_target_statuses.clear();
    entry.carried_expected_resync_stamps.clear();
    entry.carried_expected_target_version_ledger.clear();
    entry.carried_expected_expired_retention_rejections.clear();
    entry.carried_replication_generation = None;
}

fn mrf_carried_generation_matches(entry: &MrfReplicateEntry, oi: &ObjectInfo) -> bool {
    entry
        .carried_replication_generation
        .as_ref()
        .is_some_and(|generation| oi.is_replication_generation(generation, entry.carried_expected_target_statuses.keys()))
}

/// Replays an object or metadata MRF entry against the live source object.
pub(super) fn replay_mrf_object_entry<'a, S: ReplicationStorage>(
    entry: &'a MrfReplicateEntry,
    storage: &'a Arc<S>,
    retry_entries: &'a mut Vec<MrfReplicateEntry>,
) -> BoxFuture<'a, Option<ReplicationQueueAdmission>> {
    Box::pin(async move {
        // Replay is serial and holds the cluster-wide recovery lock, so waiting
        // here for an upload slot would hold up every other entry's target. A
        // later pass finds the slot free once the endpoint's queue drains.
        let claims = if entry.pending_replication_status_writeback.is_none() {
            let endpoints = capped_upload_endpoints(&entry.bucket, &entry.target_arns).await;
            let Some(claims) = UploadClaims::try_new(&endpoints) else {
                retry_entries.push(entry.clone());
                return None;
            };
            claims
        } else {
            UploadClaims::default()
        };
        let opts = ObjectOptions {
            version_id: entry.version_id.map(|u| u.to_string()),
            ..Default::default()
        };
        let oi = match storage.get_object_info(&entry.bucket, &entry.object, &opts).await {
            Ok(oi) => oi,
            Err(e) => {
                debug!(
                    event = EVENT_REPLICATION_MRF_SOURCE_LOOKUP_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    operation = ?entry.op,
                    bucket = %entry.bucket,
                    object = %entry.object,
                    error = %e,
                    "MRF recovery: source object lookup failed"
                );
                if should_retry_mrf_source_lookup(&e) {
                    retry_entries.push(entry.clone());
                }
                return None;
            }
        };
        if let Some(pending) = entry.pending_replication_status_writeback.as_ref() {
            let disposition = persist_pending_replication_status_writeback(
                &entry.bucket,
                &entry.object,
                entry.version_id,
                entry.op.replication_type(),
                pending,
                storage.clone(),
                &oi,
            )
            .await;
            return Some(if disposition.consumes_mrf_entry() {
                ReplicationQueueAdmission::Queued
            } else {
                ReplicationQueueAdmission::Missed
            });
        }
        if entry.target_arns.is_empty() {
            // Legacy entries predate target admission persistence. They cannot
            // be safely attributed, so retain the old live-config fallback.
            let retry_count = entry.retry_count.max(0) as u32;
            Some(match entry.op {
                MrfOpKind::Metadata => queue_replication_metadata(&entry.bucket, oi, retry_count).await,
                _ => queue_replication_heal(&entry.bucket, oi, retry_count).await,
            })
        } else {
            let recorded = entry;
            let owed = owed_replication_arns(&entry.bucket).await;
            // The entry does not say which targets the version recorded when it
            // was queued. One that the version does not record may have been
            // given up since, and the attempt could not tell it from a target
            // that is new to the version: its result would put it back.
            if owed.is_none() {
                let listed = oi.replication_state().targets;
                let lost_carried = entry
                    .carried_expected_target_statuses
                    .keys()
                    .filter(|arn| entry.carried_target_statuses.contains_key(*arn));
                if !listed.is_empty()
                    && entry
                        .target_arns
                        .iter()
                        .chain(lost_carried)
                        .any(|arn| !listed.contains_key(arn))
                {
                    retry_entries.push(entry.clone());
                    return None;
                }
            }
            // With every recorded target given up no target is contacted, but
            // the attempt still drops their statuses from the version.
            let entry = mrf_entry_for_owed_targets(recorded, owed.as_ref());
            let entry = entry.as_ref();
            let carried_generation_matches = mrf_carried_generation_matches(entry, &oi);
            let roi = admitted_mrf_replicate_object(oi, entry, entry.op.replication_type()).await;
            let (_, disposition, pending_status_writeback) =
                replicate_object_with_claims(&roi, storage.clone(), ReplicationAttemptOrigin::MrfReplay, claims).await;
            if let Some(pending) = pending_status_writeback {
                let mut pending_entry = entry.clone();
                pending_entry.pending_replication_status_writeback = Some(pending);
                clear_mrf_carried_writeback(&mut pending_entry);
                retry_entries.push(pending_entry);
                return None;
            }
            match disposition {
                ReplicationAttemptDisposition::PersistedTargetNeedsRetry => {
                    let mut retry_entry = entry.clone();
                    clear_mrf_carried_writeback(&mut retry_entry);
                    retry_entries.push(retry_entry);
                    return None;
                }
                ReplicationAttemptDisposition::Retry | ReplicationAttemptDisposition::LockBusy => {
                    // Keep the entry as recorded: limited to the owed targets
                    // it may name none, which would make the next replay take
                    // it for a legacy entry and drop its carried results.
                    let mut retry_entry = recorded.clone();
                    if !carried_generation_matches {
                        clear_mrf_carried_writeback(&mut retry_entry);
                    }
                    retry_entries.push(retry_entry);
                    return None;
                }
                ReplicationAttemptDisposition::Persisted | ReplicationAttemptDisposition::Superseded => {}
            }
            if disposition.consumes_mrf_entry() {
                Some(ReplicationQueueAdmission::Queued)
            } else {
                Some(ReplicationQueueAdmission::Missed)
            }
        }
    })
}

/// The entry limited to the recorded targets the bucket still owes (the
/// `owed_target_arns` rule of the target configuration bridge). It names no
/// target when all of them have been given up.
///
/// A journal entry outlives the configuration that admitted it, and it is
/// replayed for as long as its target keeps failing. A target whose rule was
/// removed still has a client while its definition is kept, so replaying to
/// it would write its failure back onto a version the bucket no longer
/// replicates there, on every replay. `owed` is `None` when the
/// configuration cannot be read right now, which keeps every target.
///
/// The carried results belong to the synchronous targets of the same write,
/// which are never among `target_arns`. They stay whatever becomes of those:
/// the attempt decides under the version's lock which of them it records.
fn mrf_entry_for_owed_targets<'a>(entry: &'a MrfReplicateEntry, owed: Option<&HashSet<String>>) -> Cow<'a, MrfReplicateEntry> {
    let Some(owed) = owed else {
        return Cow::Borrowed(entry);
    };
    if entry.target_arns.iter().all(|arn| owed.contains(arn)) {
        return Cow::Borrowed(entry);
    }
    let mut limited = entry.clone();
    limited.target_arns.retain(|arn| owed.contains(arn));
    Cow::Owned(limited)
}

/// Rebuild admitted object work with its original retry count.
pub(super) async fn admitted_mrf_replicate_object(
    oi: ObjectInfo,
    entry: &MrfReplicateEntry,
    op_type: ReplicationType,
) -> ReplicateObjectInfo {
    let dsc = replicate_decision_for_admitted_targets(&entry.target_arns);
    // The journal does not bind this task to a bucket instance. Keep external
    // notifications unbound instead of attaching an old task to a reused name.
    let carried_generation_matches = mrf_carried_generation_matches(entry, &oi);
    let mut roi = replicate_object_info_from_object_info(oi, dsc, op_type, None).await;
    roi.retry_count = entry.retry_count.max(0) as u32;
    if carried_generation_matches {
        roi.carried_target_statuses = entry.carried_target_statuses.clone();
        roi.carried_target_version_ledger = entry.carried_target_version_ledger.clone();
        roi.carried_resync_stamps = entry.carried_resync_stamps.clone();
        roi.carried_expired_retention_rejections = entry.carried_expired_retention_rejections.clone();
        roi.carried_expected_target_statuses = entry.carried_expected_target_statuses.clone();
        roi.carried_expected_resync_stamps = entry.carried_expected_resync_stamps.clone();
        roi.carried_expected_target_version_ledger = entry.carried_expected_target_version_ledger.clone();
        roi.carried_expected_expired_retention_rejections = entry.carried_expected_expired_retention_rejections.clone();
    }
    roi
}

/// Acknowledges the replayed MRF prefix and returns the retained backlog.
/// On acknowledgement failure the backlog is preserved for the next replay pass and
/// re-read (falling back to the replayed snapshot) so the published summary stays accurate.
fn resolve_retained_mrf_entries<'a, S: ReplicationStorage>(
    storage: &'a Arc<S>,
    recovery_guard: &'a rustfs_lock::NamespaceLockGuard,
    entries: &'a [MrfReplicateEntry],
    retry_entries: &'a [MrfReplicateEntry],
) -> BoxFuture<'a, Vec<MrfReplicateEntry>> {
    Box::pin(async move {
        match acknowledge_mrf_recovery(storage.clone(), recovery_guard, entries, retry_entries).await {
            Ok(retained) => retained,
            Err(error) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %error,
                    "Failed to acknowledge the MRF recovery prefix; preserving it for the next replay pass"
                );
                match read_mrf_entries(storage.clone()).await {
                    Ok(current) => current,
                    Err(read_error) => {
                        warn!(
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            error = %read_error,
                            "Failed to refresh the MRF backlog after acknowledgement failure"
                        );
                        entries.to_vec()
                    }
                }
            }
        }
    })
}

fn unix_millis_now() -> i64 {
    i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos() / 1_000_000).unwrap_or(i64::MAX)
}

/// Whether a periodic pass may run, given the start time of the last pass on
/// any node. A stamp more than one interval ahead of this node's clock is skew
/// or a bad value, so it does not suppress replay.
fn mrf_replay_due(last_started_ms: Option<i64>, now_ms: i64, interval: Duration) -> bool {
    let Some(last_started_ms) = last_started_ms else {
        return true;
    };
    let interval_ms = i64::try_from(interval.as_millis()).unwrap_or(i64::MAX);
    now_ms.saturating_sub(last_started_ms) >= interval_ms || last_started_ms.saturating_sub(now_ms) >= interval_ms
}

fn read_mrf_replay_stamp<S: ReplicationStorage>(storage: &Arc<S>) -> BoxFuture<'_, Option<i64>> {
    Box::pin(async move {
        let data = ReplicationConfigStore::read(storage.clone(), ReplicationMetadataStore::MRF_REPLICATION_REPLAY_STAMP)
            .await
            .ok()?;
        std::str::from_utf8(&data).ok()?.trim().parse().ok()
    })
}

fn write_mrf_replay_stamp<S: ReplicationStorage>(storage: &Arc<S>, started_ms: i64) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        if let Err(error) = ReplicationConfigStore::save(
            storage.clone(),
            ReplicationMetadataStore::MRF_REPLICATION_REPLAY_STAMP,
            started_ms.to_string().into_bytes(),
        )
        .await
        {
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                error = %error,
                "Failed to record the MRF replay start time"
            );
        }
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MrfReplayOutcome {
    SkippedOrLocked,
    Drained,
    RetainedPending,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MrfReplayTrigger {
    Periodic,
    DirectWake,
    DeferredWake,
}

/// One MRF journal replay pass. The recovery leader reads the journal,
/// re-drives every entry, and acknowledges the replayed prefix; entries that
/// could not be admitted, and entries appended meanwhile, stay for the next pass.
///
/// Every node runs the periodic loop, and the leader lock only serializes
/// passes. With `min_interval`, a pass is skipped when a pass on any node
/// started within that interval, read from the shared replay stamp, so a
/// cluster replays once per interval rather than once per node. The startup
/// pass passes `None` and always runs. A pass that finds entries records its
/// start time. Returns whether the pass was skipped/locked, drained the
/// journal, or retained pending entries for retry.
/// Lock order: recovery leader lock -> replay stamp object lock.
fn replay_mrf_journal<S: ReplicationStorage>(
    storage: &Arc<S>,
    min_interval: Option<Duration>,
) -> BoxFuture<'_, MrfReplayOutcome> {
    Box::pin(async move {
        let Some(recovery_guard) = acquire_mrf_recovery_guard(storage).await else {
            return MrfReplayOutcome::SkippedOrLocked;
        };
        let started_ms = unix_millis_now();
        if let Some(interval) = min_interval
            && !mrf_replay_due(read_mrf_replay_stamp(storage).await, started_ms, interval)
        {
            return MrfReplayOutcome::SkippedOrLocked;
        }

        let entries = load_mrf_recovery_entries(storage).await;
        if let Some(entries) = entries.as_ref() {
            set_durable_mrf_backlog_snapshot(durable_mrf_backlog_summary_from_entries(entries));
        }
        let entries = entries.unwrap_or_default();
        // A guarded delete row can exist even when the legacy journal is absent.
        // The leader lock gates both readers.
        let guarded_pending = match replication_delete_retry::replay(&recovery_guard).await {
            Ok(pending) => pending,
            Err(error) => {
                warn!(
                    event = EVENT_REPLICATION_DELETE_RETRY_JOURNAL,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    operation = "replay",
                    error = %error,
                    "Replication delete retry journal could not be replayed"
                );
                true
            }
        };
        if guarded_pending || !entries.is_empty() {
            write_mrf_replay_stamp(storage, started_ms).await;
        }
        if entries.is_empty() {
            return if guarded_pending {
                MrfReplayOutcome::RetainedPending
            } else {
                MrfReplayOutcome::Drained
            };
        }
        let total = entries.len();
        let mut queued_count = 0usize;
        let mut retry_entries = Vec::new();

        for entry in entries.iter() {
            let Some(admission) = replay_mrf_entry(entry, storage, &mut retry_entries).await else {
                continue;
            };

            if admission == ReplicationQueueAdmission::Missed {
                let mut retained_entry = entry.clone();
                if retained_entry.pending_replication_status_writeback.is_some() {
                    clear_mrf_carried_writeback(&mut retained_entry);
                }
                retry_entries.push(retained_entry);
            } else if admission == ReplicationQueueAdmission::Queued {
                queued_count += 1;
            }
        }

        let retained = resolve_retained_mrf_entries(storage, &recovery_guard, &entries, &retry_entries).await;
        let retained_count = retained.len();
        set_durable_mrf_backlog_snapshot(durable_mrf_backlog_summary_from_entries(&retained));

        if queued_count > 0 {
            info!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                recovered = queued_count,
                total,
                retained = retained_count,
                "Replayed MRF entries admitted for retry"
            );
        }
        if retained.is_empty() && !guarded_pending {
            MrfReplayOutcome::Drained
        } else {
            MrfReplayOutcome::RetainedPending
        }
    })
}

/// Re-runs [`replay_mrf_journal`] every `period`. The recovery leader lock keeps
/// one pass at a time across the cluster, including the startup pass, and the
/// shared replay stamp spaces passes from different nodes by `period`.
#[cfg(test)]
fn spawn_mrf_replay_loop<S: ReplicationStorage>(storage: Arc<S>, period: Duration) -> JoinHandle<()> {
    spawn_mrf_replay_loop_with_notify(storage, period, None, MRF_WAKE_REPLAY_DEBOUNCE)
}

/// Re-runs [`replay_mrf_journal`] periodically on `period` and also wakes early
/// when `wake_notify` signals newly flushed MRF entries or target recovery,
/// debounced by `wake_min_interval` so an offline target cannot cause a tight
/// replay loop. When entries remain retained after a pass, retries use bounded
/// exponential backoff (`debounce` -> 2x -> ... -> `MRF_RETAINED_RETRY_MAX_INTERVAL`)
/// instead of falling back to `period`.
fn spawn_mrf_replay_loop_with_notify<S: ReplicationStorage>(
    storage: Arc<S>,
    period: Duration,
    wake_notify: Option<Arc<tokio::sync::Notify>>,
    wake_min_interval: Duration,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let debounce = wake_min_interval.min(period);
        let max_retained_backoff = MRF_RETAINED_RETRY_MAX_INTERVAL.clamp(debounce, period);
        let mut pending_wake_deadline: Option<tokio::time::Instant> = None;
        let mut retained_retry_backoff: Option<Duration> = None;
        // Spread the initial periodic replay across large clusters so hundreds of nodes
        // do not race on `.rustfs.sys/config/replication/mrf.bin` in lockstep at `period`.
        // Short test periods (< 60s) stay completely deterministic without jitter.
        let mut first_periodic_jitter = if period >= Duration::from_secs(60) {
            Duration::from_secs((uuid::Uuid::new_v4().as_u128() as u64) % 60)
        } else {
            Duration::ZERO
        };
        loop {
            let sleep_period = period.saturating_add(std::mem::take(&mut first_periodic_jitter));
            let (trigger, min_interval) = match (&wake_notify, pending_wake_deadline) {
                (Some(notify), Some(deadline)) => {
                    tokio::select! {
                        _ = tokio::time::sleep(sleep_period) => {
                            pending_wake_deadline = None;
                            (MrfReplayTrigger::Periodic, period)
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            pending_wake_deadline = None;
                            (MrfReplayTrigger::DeferredWake, debounce)
                        }
                        _ = notify.notified() => {
                            // If a retained-entry backoff is farther out than
                            // `debounce` (e.g. 10s-30s while a target was
                            // offline), wake promptly on target recovery or new
                            // flushes; otherwise absorb coalesced notifications
                            // already scheduled within `debounce`.
                            if deadline > tokio::time::Instant::now() + debounce {
                                pending_wake_deadline = None;
                                (MrfReplayTrigger::DirectWake, debounce)
                            } else {
                                continue;
                            }
                        }
                    }
                }
                (Some(notify), None) => {
                    tokio::select! {
                        _ = tokio::time::sleep(sleep_period) => (MrfReplayTrigger::Periodic, period),
                        _ = notify.notified() => (MrfReplayTrigger::DirectWake, debounce),
                    }
                }
                (None, Some(deadline)) => {
                    tokio::select! {
                        _ = tokio::time::sleep(sleep_period) => {
                            pending_wake_deadline = None;
                            (MrfReplayTrigger::Periodic, period)
                        }
                        _ = tokio::time::sleep_until(deadline) => {
                            pending_wake_deadline = None;
                            (MrfReplayTrigger::DeferredWake, debounce)
                        }
                    }
                }
                (None, None) => {
                    tokio::time::sleep(sleep_period).await;
                    (MrfReplayTrigger::Periodic, period)
                }
            };
            match replay_mrf_journal(&storage, Some(min_interval)).await {
                MrfReplayOutcome::Drained => {
                    pending_wake_deadline = None;
                    retained_retry_backoff = None;
                }
                MrfReplayOutcome::RetainedPending => {
                    let next_delay = match retained_retry_backoff {
                        Some(current) => current.saturating_mul(2).min(max_retained_backoff),
                        None => debounce,
                    };
                    retained_retry_backoff = Some(next_delay);
                    pending_wake_deadline = Some(tokio::time::Instant::now() + next_delay);
                }
                MrfReplayOutcome::SkippedOrLocked => {
                    if matches!(trigger, MrfReplayTrigger::DirectWake | MrfReplayTrigger::DeferredWake) {
                        // A recent replay pass or leader lock suppressed the
                        // wake; keep one deferred pass armed after `debounce`
                        // so a single lock collision never drops back to the
                        // full `period`.
                        pending_wake_deadline = Some(tokio::time::Instant::now() + debounce);
                    }
                }
            }
        }
    })
}

#[derive(Debug, thiserror::Error)]
#[error("replication resync {active_resync_id} is already active for {bucket}/{arn}")]
struct ResyncActiveConflictError {
    bucket: String,
    arn: String,
    active_resync_id: String,
}

pub fn resync_start_conflict_id(error: &EcstoreError) -> Option<&str> {
    match error {
        EcstoreError::Io(io_error) => io_error
            .get_ref()?
            .downcast_ref::<ResyncActiveConflictError>()
            .map(|conflict| conflict.active_resync_id.as_str()),
        _ => None,
    }
}

/// Main replication pool structure
pub struct ReplicationPool<S: ReplicationStorage> {
    // Atomic counters for active workers
    active_workers: Arc<AtomicI32>,
    active_lrg_workers: Arc<AtomicI32>,
    active_mrf_workers: Arc<AtomicI32>,

    storage: Arc<S>,

    // Configuration
    priority: RwLock<ReplicationPriority>,
    max_workers: RwLock<usize>,
    max_l_workers: RwLock<usize>,

    // Statistics
    stats: Arc<ReplicationStats>,

    // Worker channels
    workers: RwLock<Vec<Sender<ReplicationOperation>>>,
    lrg_workers: RwLock<Vec<Sender<ReplicationOperation>>>,

    /// Object versions queued or being replicated right now (backlog#2362).
    in_flight: Arc<ReplicationInFlight>,

    // MRF (Most Recent Failures) channels
    mrf_replica_tx: Sender<ReplicationOperation>,
    // Shared among N MRF workers; Arc allows spawning more than one worker.
    mrf_replica_rx: Arc<Mutex<Receiver<ReplicationOperation>>>,
    mrf_save_tx: Sender<MrfReplicateEntry>,
    mrf_save_rx: Mutex<Option<Receiver<MrfReplicateEntry>>>,
    /// Fast bounded in-memory retry path for lock-contended SourceDeferred/Retry ops.
    fast_retry: FastRetryContext,
    /// Wakes the runtime MRF replayer promptly after new entries flush to disk.
    mrf_replay_notify: Arc<tokio::sync::Notify>,

    // MRF worker lifecycle
    mrf_worker_cancellations: Mutex<Vec<CancellationToken>>,
    #[allow(dead_code, reason = "stop signal for the MRF worker (backlog#1823)")]
    mrf_stop_tx: Sender<()>,

    // Worker size tracking
    mrf_worker_size: AtomicI32,

    /// Operations waiting for an upload slot, off the workers.
    upload_lanes: Arc<UploadLanes<ReplicationOperation>>,

    // Task handles for cleanup
    task_handles: Mutex<Vec<JoinHandle<()>>>,
    shutdown_token: CancellationToken,

    // Replication resyncer for handling bucket resync operations
    resyncer: Arc<ReplicationResyncer>,
    pending_resync_buckets: std::sync::Mutex<Vec<String>>,
    resync_routine_active: std::sync::atomic::AtomicBool,
    resync_wake: tokio::sync::Notify,
    local_resync_load_gate: Mutex<()>,
    resync_takeover_started: std::sync::atomic::AtomicBool,
}

impl<S: ReplicationStorage> Drop for ReplicationPool<S> {
    fn drop(&mut self) {
        self.shutdown_token.cancel();
    }
}

impl<S: ReplicationStorage> std::fmt::Debug for ReplicationPool<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplicationPool")
            .field("active_workers", &self.active_workers.load(Ordering::Relaxed))
            .field("active_lrg_workers", &self.active_lrg_workers.load(Ordering::Relaxed))
            .field("active_mrf_workers", &self.active_mrf_workers.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl<S: ReplicationStorage> ReplicationPool<S> {
    /// Creates a new replication pool with specified options
    pub fn new(opts: ReplicationPoolOpts, stats: Arc<ReplicationStats>, storage: Arc<S>) -> BoxFuture<'static, Arc<Self>> {
        let parent_cancel = crate::runtime::global::current_ctx().background_cancel_token();
        Self::new_with_cancel(opts, stats, storage, parent_cancel)
    }

    pub(crate) fn new_with_cancel(
        opts: ReplicationPoolOpts,
        stats: Arc<ReplicationStats>,
        storage: Arc<S>,
        parent_cancel: Option<CancellationToken>,
    ) -> BoxFuture<'static, Arc<Self>> {
        Box::pin(async move {
            let worker_counts = initial_worker_counts(&opts);
            let max_workers = opts.max_workers.unwrap_or(WORKER_MAX_LIMIT);
            let max_l_workers = opts.max_l_workers.unwrap_or(LARGE_WORKER_COUNT);

            // Create MRF channels
            let (mrf_replica_tx, mrf_replica_rx) = mpsc::channel(100000);
            let (mrf_save_tx, mrf_save_rx) = mpsc::channel(100000);
            let (mrf_stop_tx, _mrf_stop_rx) = mpsc::channel(1);

            let fast_retry = FastRetryContext::new(mrf_replica_tx.clone());
            let mrf_replay_notify = Arc::new(tokio::sync::Notify::new());

            let in_flight = Arc::new(ReplicationInFlight::default());
            let upload_lanes = replication_upload_lanes(ReplicationTaskContext {
                stats: stats.clone(),
                storage: storage.clone(),
                in_flight: in_flight.clone(),
                mrf_save_tx: mrf_save_tx.clone(),
                fast_retry: fast_retry.clone(),
            });

            let pool = Arc::new(Self {
                active_workers: Arc::new(AtomicI32::new(0)),
                active_lrg_workers: Arc::new(AtomicI32::new(0)),
                active_mrf_workers: Arc::new(AtomicI32::new(0)),
                priority: RwLock::new(opts.priority),
                max_workers: RwLock::new(max_workers),
                max_l_workers: RwLock::new(max_l_workers),
                stats,
                storage,
                workers: RwLock::new(Vec::new()),
                lrg_workers: RwLock::new(Vec::new()),
                in_flight,
                mrf_replica_tx,
                mrf_replica_rx: Arc::new(Mutex::new(mrf_replica_rx)),
                mrf_save_tx,
                mrf_save_rx: Mutex::new(Some(mrf_save_rx)),
                fast_retry,
                mrf_replay_notify,
                mrf_worker_cancellations: Mutex::new(Vec::with_capacity(worker_counts.mrf_workers)),
                mrf_stop_tx,
                mrf_worker_size: AtomicI32::new(0),
                upload_lanes,
                task_handles: Mutex::new(Vec::new()),
                shutdown_token: parent_cancel.map_or_else(CancellationToken::new, |token| token.child_token()),
                resyncer: Arc::new(ReplicationResyncer::new().await),
                pending_resync_buckets: std::sync::Mutex::new(Vec::new()),
                resync_routine_active: std::sync::atomic::AtomicBool::new(false),
                resync_wake: tokio::sync::Notify::new(),
                local_resync_load_gate: Mutex::new(()),
                resync_takeover_started: std::sync::atomic::AtomicBool::new(false),
            });

            // Initialize workers
            pool.resize_lrg_workers(max_l_workers, 0).await;
            pool.resize_workers(worker_counts.workers, 0).await;
            pool.resize_failed_workers(worker_counts.mrf_workers_i32()).await;

            // Start background tasks
            pool.start_mrf_persister().await;
            pool.start_mrf_processor().await;
            pool.start_mrf_replayer().await;
            pool.start_force_delete_processor().await;

            pool
        })
    }

    /// Returns the number of active workers handling replication traffic
    pub fn active_workers(&self) -> i32 {
        self.active_workers.load(Ordering::SeqCst)
    }

    /// Returns the number of active workers handling replication failures
    pub fn active_mrf_workers(&self) -> i32 {
        self.active_mrf_workers.load(Ordering::SeqCst)
    }

    /// Returns the number of active workers handling traffic > 128MiB object size
    pub fn active_lrg_workers(&self) -> i32 {
        self.active_lrg_workers.load(Ordering::SeqCst)
    }

    fn worker_context(&self) -> ReplicationWorkerContext<S> {
        ReplicationWorkerContext {
            task: ReplicationTaskContext {
                stats: self.stats.clone(),
                storage: self.storage.clone(),
                in_flight: self.in_flight.clone(),
                mrf_save_tx: self.mrf_save_tx.clone(),
                fast_retry: self.fast_retry.clone(),
            },
            upload_lanes: self.upload_lanes.clone(),
        }
    }

    fn spawn_queue_worker(&self, rx: Receiver<ReplicationOperation>, active_counter: Arc<AtomicI32>) -> JoinHandle<()> {
        let worker = self.worker_context();
        tokio::spawn(async move {
            let mut rx = rx;
            while let Some(operation) = rx.recv().await {
                let _active = ActiveWorkerGuard::new(active_counter.clone());
                worker.run(operation).await;
            }
        })
    }

    /// Resizes the large workers pool
    pub fn resize_lrg_workers(&self, n: usize, check_old: usize) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut lrg_workers = self.lrg_workers.write().await;

            if (check_old > 0 && lrg_workers.len() != check_old) || n == lrg_workers.len() || n < 1 {
                return;
            }

            // Add workers if needed
            while lrg_workers.len() < n {
                let (tx, rx) = mpsc::channel(100000);
                lrg_workers.push(tx);

                let handle = self.spawn_queue_worker(rx, self.active_lrg_workers.clone());
                self.task_handles.lock().await.push(handle);
            }

            // Remove workers if needed
            while lrg_workers.len() > n {
                if let Some(worker) = lrg_workers.pop() {
                    drop(worker); // Closing the channel will terminate the worker
                }
            }
        })
    }

    /// Resizes the regular workers pool
    pub fn resize_workers(&self, n: usize, check_old: usize) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut workers = self.workers.write().await;

            if (check_old > 0 && workers.len() != check_old) || n == workers.len() || n < 1 {
                debug!(
                    event = EVENT_REPLICATION_WORKER_RESIZE_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    check_old_mismatch = check_old > 0 && workers.len() != check_old,
                    same_size = n == workers.len(),
                    invalid_target_size = n < 1,
                    current_workers = workers.len(),
                    target_workers = n,
                    "Skipped replication worker resize"
                );
                return;
            }

            // Add workers if needed
            if workers.len() < n {
                info!(
                    event = EVENT_REPLICATION_WORKER_RESIZED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    action = "increase",
                    from_workers = workers.len(),
                    to_workers = n,
                    "Resized replication workers"
                );
            }

            while workers.len() < n {
                let (tx, rx) = mpsc::channel(10000);
                workers.push(tx);

                let handle = self.spawn_queue_worker(rx, self.active_workers.clone());
                self.task_handles.lock().await.push(handle);
            }

            // Remove workers if needed
            if workers.len() > n {
                info!(
                    event = EVENT_REPLICATION_WORKER_RESIZED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    action = "decrease",
                    from_workers = workers.len(),
                    to_workers = n,
                    "Resized replication workers"
                );
            }

            while workers.len() > n {
                if let Some(worker) = workers.pop() {
                    drop(worker); // Closing the channel will terminate the worker
                }
            }
        })
    }

    /// Resizes the failed workers pool
    pub fn resize_failed_workers(&self, n: i32) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let target = mrf_worker_size_to_count(n);
            let mut cancellations = self.mrf_worker_cancellations.lock().await;

            while cancellations.len() < target {
                let cancellation = CancellationToken::new();
                cancellations.push(cancellation.clone());

                let active_counter = self.active_mrf_workers.clone();
                let worker = self.worker_context();
                let mrf_rx = Arc::clone(&self.mrf_replica_rx);

                let handle = tokio::spawn(async move {
                    loop {
                        let operation = tokio::select! {
                            biased;
                            operation = async {
                                let mut receiver = mrf_rx.lock().await;
                                tokio::select! {
                                    biased;
                                    operation = receiver.recv() => operation,
                                    _ = cancellation.cancelled() => None,
                                }
                            } => operation,
                            _ = cancellation.cancelled() => break,
                        };
                        let Some(operation) = operation else { break };

                        let _active = ActiveWorkerGuard::new(active_counter.clone());
                        worker.run(operation).await;
                    }
                });
                self.task_handles.lock().await.push(handle);
            }

            while cancellations.len() > target {
                if let Some(cancellation) = cancellations.pop() {
                    cancellation.cancel();
                }
            }

            self.mrf_worker_size.store(n.max(0), Ordering::SeqCst);
        })
    }

    /// Resizes worker priority and counts
    #[allow(dead_code, reason = "worker sizing by replication priority (backlog#1823)")]
    pub fn resize_worker_priority(
        &self,
        pri: ReplicationPriority,
        max_workers: Option<usize>,
        max_l_workers: Option<usize>,
    ) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let current_workers = self.workers.read().await.len();
            let current_mrf = mrf_worker_size_to_count(self.mrf_worker_size.load(Ordering::SeqCst));
            let worker_counts = resized_worker_counts(&pri, max_workers, current_workers, current_mrf);

            if let Some(max_w) = max_workers {
                *self.max_workers.write().await = max_w;
            }

            let max_l_workers_val = max_l_workers.unwrap_or(LARGE_WORKER_COUNT);
            *self.max_l_workers.write().await = max_l_workers_val;
            *self.priority.write().await = pri;

            self.resize_workers(worker_counts.workers, 0).await;
            self.resize_failed_workers(worker_counts.mrf_workers_i32()).await;
            self.resize_lrg_workers(max_l_workers_val, 0).await;
        })
    }

    /// Gets a worker channel deterministically based on bucket and object names
    fn get_worker_ch<'a>(
        &'a self,
        bucket: &'a str,
        object: &'a str,
        _size: i64,
    ) -> BoxFuture<'a, Option<Sender<ReplicationOperation>>> {
        Box::pin(async move {
            use std::collections::hash_map::DefaultHasher;
            use std::hash::{Hash, Hasher};

            let mut hasher = DefaultHasher::new();
            format!("{bucket}{object}").hash(&mut hasher);
            let hash = hasher.finish();

            let workers = self.workers.read().await;
            if workers.is_empty() {
                return None;
            }

            let index = (hash as usize) % workers.len();
            workers.get(index).cloned()
        })
    }

    fn worker_queue_channel<'a>(
        &'a self,
        op_type: &'a ReplicationType,
        bucket: &'a str,
        object: &'a str,
        size: i64,
    ) -> BoxFuture<'a, Option<Sender<ReplicationOperation>>> {
        Box::pin(async move {
            match worker_queue_for_replication_type(op_type) {
                ReplicationWorkerQueue::Mrf => Some(self.mrf_replica_tx.clone()),
                ReplicationWorkerQueue::Regular => self.get_worker_ch(bucket, object, size).await,
            }
        })
    }

    fn apply_queue_backpressure<'a>(
        &'a self,
        queue_type: &'static str,
        include_mrf_workers: bool,
        message: &'static str,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let priority = self.priority.read().await.clone();
            let max_workers = *self.max_workers.read().await;
            let current_workers = self.workers.read().await.len();
            let current_mrf_workers = self.mrf_worker_size.load(Ordering::SeqCst);
            let recommendation = replication_backpressure_recommendation(
                &priority,
                ReplicationBackpressureState {
                    current_workers,
                    active_workers: self.active_workers(),
                    current_mrf_workers,
                    active_mrf_workers: self.active_mrf_workers(),
                    max_workers,
                    include_mrf_workers,
                },
            );

            match recommendation {
                ReplicationBackpressureRecommendation::KeepFast => {
                    debug!(
                        event = EVENT_REPLICATION_BACKPRESSURE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        queue_type,
                        priority = "fast",
                        recommendation = "none",
                        "{message}"
                    );
                }
                ReplicationBackpressureRecommendation::SetPriorityAuto => {
                    debug!(
                        event = EVENT_REPLICATION_BACKPRESSURE,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        queue_type,
                        priority = "slow",
                        recommendation = "set_priority_auto",
                        "{message}"
                    );
                }
                ReplicationBackpressureRecommendation::Resize(resize) => {
                    if let Some(regular_workers) = resize.regular_workers {
                        self.resize_workers(regular_workers.new_count, regular_workers.existing_count)
                            .await;
                    }

                    if let Some(mrf_workers) = resize.mrf_workers {
                        self.resize_failed_workers(mrf_workers).await;
                    }
                }
                ReplicationBackpressureRecommendation::Noop => {}
            }
        })
    }

    /// Queues a replica task
    pub fn queue_replica_task(&self, ri: ReplicateObjectInfo) -> BoxFuture<'_, ReplicationQueueAdmission> {
        Box::pin(async move {
            let target_arns = ri.admitted_target_arns();
            if target_arns.is_empty() {
                return ReplicationQueueAdmission::Skipped;
            }
            // A source generation already queued or being uploaded is not driven a
            // second time: the scanner heal pass sees it as PENDING until the
            // first upload lands and would otherwise re-queue it every cycle
            // (backlog#2362). The key is released when the worker finishes, or
            // below when no worker accepts the task.
            if !self.in_flight.try_begin(&ri) {
                debug!(
                    event = EVENT_REPLICATION_IN_FLIGHT_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket = %ri.bucket,
                    object = %ri.name,
                    version_id = ?ri.version_id,
                    op_type = ?ri.op_type,
                    "Replication task already in flight; not queued again"
                );
                return ReplicationQueueAdmission::Skipped;
            }
            // If object is large, queue it to a static set of large workers
            if should_queue_large_object(ri.size) {
                use std::collections::hash_map::DefaultHasher;
                use std::hash::{Hash, Hasher};

                let mut hasher = DefaultHasher::new();
                format!("{}{}", ri.bucket, ri.name).hash(&mut hasher);
                let hash = hasher.finish();

                let lrg_workers = self.lrg_workers.read().await;

                if !lrg_workers.is_empty() {
                    let index = (hash as usize) % lrg_workers.len();

                    if let Some(worker) = lrg_workers.get(index) {
                        self.stats.inc_q(&ri.bucket, ri.size, ri.delete_marker, ri.op_type);
                        self.stats.inc_target_q(&ri.bucket, &target_arns, ri.size);
                        if worker.try_send(ReplicationOperation::Object(Box::new(ri.clone()))).is_ok() {
                            return ReplicationQueueAdmission::Queued;
                        }
                        self.stats.dec_q(&ri.bucket, ri.size, ri.delete_marker, ri.op_type);
                        self.stats.dec_target_q(&ri.bucket, &target_arns, ri.size);

                        // Try to add more workers if possible
                        let max_l_workers = *self.max_l_workers.read().await;
                        let existing = lrg_workers.len();
                        let resize = large_worker_backpressure_resize(existing, self.active_lrg_workers(), max_l_workers);
                        drop(lrg_workers);

                        // Queue to MRF if worker is busy. The MRF replay re-enters
                        // this function, so the version is no longer in flight.
                        self.in_flight.finish(&ri);
                        let admission = self.queue_mrf_save_admission(ri.to_mrf_entry(), "large_object").await;

                        if let Some(resize) = resize {
                            self.resize_lrg_workers(resize.new_count, resize.existing_count).await;
                        }
                        return admission;
                    }
                }
                self.in_flight.finish(&ri);
                return ReplicationQueueAdmission::Missed;
            }

            // Handle regular sized objects

            let ch = self.worker_queue_channel(&ri.op_type, &ri.bucket, &ri.name, ri.size).await;

            let Some(channel) = ch else {
                self.in_flight.finish(&ri);
                return ReplicationQueueAdmission::Missed;
            };

            self.stats.inc_q(&ri.bucket, ri.size, ri.delete_marker, ri.op_type);
            self.stats.inc_target_q(&ri.bucket, &target_arns, ri.size);
            if channel.try_send(ReplicationOperation::Object(Box::new(ri.clone()))).is_ok() {
                return ReplicationQueueAdmission::Queued;
            }
            self.stats.dec_q(&ri.bucket, ri.size, ri.delete_marker, ri.op_type);
            self.stats.dec_target_q(&ri.bucket, &target_arns, ri.size);

            // Queue to MRF if all workers are busy. The MRF replay re-enters this
            // function, so the version is no longer in flight.
            self.in_flight.finish(&ri);
            let admission = self.queue_mrf_save_admission(ri.to_mrf_entry(), "object").await;

            // Try to scale up workers based on priority
            self.apply_queue_backpressure("object", true, "Replication queue is backpressured")
                .await;

            admission
        })
    }

    /// Queues a replica delete task
    pub fn queue_replica_delete_task(&self, mut doi: DeletedObjectReplicationInfo) -> BoxFuture<'_, ReplicationQueueAdmission> {
        Box::pin(async move {
            let guarded = if replication_delete_retry::is_live_client_delete(&doi) {
                replication_delete_retry::admit(&self.storage, &doi).await
            } else if doi.op_type == ReplicationType::Heal {
                replication_delete_retry::held_targets(&self.storage, &doi)
                    .await
                    .map(|held| match held {
                        Some(held) => {
                            // The journal holds its recorded targets, not the
                            // whole delete: the heal keeps the rest.
                            doi.heal_target_arns = replication_delete_retry::heal_targets_outside_journal(&doi, &held);
                            let left_to_journal = doi.heal_target_arns.is_empty();
                            if !left_to_journal {
                                self.mrf_replay_notify.notify_one();
                            }
                            left_to_journal
                        }
                        None => false,
                    })
            } else {
                Ok(false)
            };
            match guarded {
                Ok(true) => {
                    self.mrf_replay_notify.notify_one();
                    return if doi.op_type == ReplicationType::Heal {
                        ReplicationQueueAdmission::Skipped
                    } else {
                        ReplicationQueueAdmission::Queued
                    };
                }
                Ok(false) => {}
                Err(error) => {
                    warn!(
                        event = EVENT_REPLICATION_DELETE_RETRY_JOURNAL,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        operation = "admit",
                        bucket = %doi.bucket,
                        object = %doi.delete_object.object_name,
                        error = %error,
                        "Replication delete retry journal state could not be verified"
                    );
                    // A healer cannot prove exclusive ownership of this delete.
                    if doi.op_type == ReplicationType::Heal {
                        return ReplicationQueueAdmission::Skipped;
                    }
                }
            }
            // A cancelled wait for the worker list has no worker to release an in-flight key.
            let Some(channel) = self
                .worker_queue_channel(&doi.op_type, &doi.bucket, &doi.delete_object.object_name, 0)
                .await
            else {
                return ReplicationQueueAdmission::Missed;
            };

            if !self.in_flight.try_begin_delete(&doi) {
                debug!(
                    event = EVENT_REPLICATION_IN_FLIGHT_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket = %doi.bucket,
                    object = %doi.delete_object.object_name,
                    version_id = ?doi.delete_object.version_id,
                    delete_marker_version_id = ?doi.delete_object.delete_marker_version_id,
                    op_type = ?doi.op_type,
                    "Replication delete task already in flight; not queued again"
                );
                return ReplicationQueueAdmission::Skipped;
            }
            let target_arns = doi.admitted_target_arns();

            self.stats.inc_q(&doi.bucket, 0, true, doi.op_type);
            self.stats.inc_target_q(&doi.bucket, &target_arns, 0);
            if channel.try_send(ReplicationOperation::Delete(Box::new(doi.clone()))).is_ok() {
                return ReplicationQueueAdmission::Queued;
            }
            self.stats.dec_q(&doi.bucket, 0, true, doi.op_type);
            self.stats.dec_target_q(&doi.bucket, &target_arns, 0);

            self.in_flight.finish_delete(&doi);
            let admission = self.queue_mrf_save_admission(doi.to_mrf_entry(), "delete").await;

            self.apply_queue_backpressure("delete", false, "Replication delete queue is backpressured")
                .await;

            admission
        })
    }

    /// Queues a DeleteObjects replication tail with a fixed concurrency window.
    /// Each item retains the existing regular-worker to MRF fallback contract.
    pub fn queue_replica_delete_batch<'a>(
        &'a self,
        deletes: &'a [DeletedObjectReplicationInfo],
    ) -> BoxFuture<'a, ReplicationBatchAdmission> {
        Box::pin(async move {
            let mut summary = ReplicationBatchAdmission::default();
            let mut admissions = stream::iter(
                deletes
                    .iter()
                    .cloned()
                    .map(|delete| async move { self.queue_replica_delete_task(delete).await }),
            )
            .buffer_unordered(DELETE_BATCH_ADMISSION_CONCURRENCY);

            while let Some(admission) = admissions.next().await {
                summary.record(admission);
            }

            let outcome = summary.outcome();
            let total = u64::try_from(summary.total).unwrap_or(u64::MAX);
            let queued = u64::try_from(summary.queued).unwrap_or(u64::MAX);
            let missed = u64::try_from(summary.missed).unwrap_or(u64::MAX);
            histogram!(METRIC_DELETE_BATCH_SIZE).record(total as f64);
            counter!(METRIC_DELETE_BATCH_ITEMS_TOTAL, "outcome" => outcome, "state" => "queued").increment(queued);
            counter!(METRIC_DELETE_BATCH_ITEMS_TOTAL, "outcome" => outcome, "state" => "missed").increment(missed);
            debug!(
                event = "replication_delete_batch_admission",
                batch_size = summary.total,
                queued = summary.queued,
                missed = summary.missed,
                outcome,
                "Admitted DeleteObjects replication batch"
            );
            summary
        })
    }

    fn queue_mrf_save_admission<'a>(
        &'a self,
        entry: MrfReplicateEntry,
        queue_type: &'static str,
    ) -> BoxFuture<'a, ReplicationQueueAdmission> {
        Box::pin(async move {
            let bucket = entry.bucket.clone();
            let size = entry.size;
            let is_delete = matches!(entry.op, MrfOpKind::Delete);
            let target_arns = entry.target_arns.clone();
            let admission = queue_mrf_save_entry(&self.mrf_save_tx, entry, queue_type).await;
            if admission == ReplicationQueueAdmission::Queued {
                self.stats.inc_q(&bucket, size, is_delete, ReplicationType::Heal);
                self.stats.inc_target_q(&bucket, &target_arns, size);
            }
            admission
        })
    }

    /// Starts the MRF processor — one-shot at startup.
    ///
    /// Replays the on-disk MRF journal once; [`Self::start_mrf_replayer`] repeats
    /// the pass while the server runs.
    fn start_mrf_processor(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let storage = self.storage.clone();
            let mrf_replay_notify = Arc::clone(&self.mrf_replay_notify);
            let handle = tokio::spawn(async move {
                if replay_mrf_journal(&storage, None).await == MrfReplayOutcome::RetainedPending {
                    mrf_replay_notify.notify_one();
                }
            });
            self.task_handles.lock().await.push(handle);
        })
    }

    /// Starts the runtime MRF replayer — ongoing background task.
    ///
    /// Entries reach the journal while the server runs (worker-queue overflow,
    /// delete-marker purge intents whose watch window drained with targets still
    /// dirty). Replaying only at startup left them waiting for a restart.
    fn start_mrf_replayer(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let handle = spawn_mrf_replay_loop_with_notify(
                self.storage.clone(),
                MRF_REPLAY_INTERVAL,
                Some(Arc::clone(&self.mrf_replay_notify)),
                MRF_WAKE_REPLAY_DEBOUNCE,
            );
            self.task_handles.lock().await.push(handle);
        })
    }

    fn start_force_delete_processor(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let storage = self.storage.clone();
            let cancel = self.shutdown_token.clone();
            let handle = tokio::spawn(async move {
                let _ = run_force_delete_replay_with_retry(
                    storage,
                    cancel,
                    Duration::from_millis(500),
                    Duration::from_secs(30),
                    |info| {
                        Box::pin(async move {
                            let _ = schedule_replication_delete(info).await;
                        })
                    },
                )
                .await;
            });
            self.task_handles.lock().await.push(handle);
        })
    }

    /// Starts the MRF persister — ongoing background task.
    ///
    /// Drains `mrf_save_rx` (entries that overflowed the normal worker channels) and
    /// writes them to the on-disk MRF file every flush interval (default 10s,
    /// overridable via `RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS`) or when 1 000 new
    /// entries accumulate. Runtime writers append under the journal lock; only the
    /// recovery leader of a replay pass may remove an acknowledged prefix.
    fn start_mrf_persister(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let Some(mut rx) = self.mrf_save_rx.lock().await.take() else {
                return;
            };
            let storage = self.storage.clone();
            let stats = self.stats.clone();
            let mrf_replay_notify = Arc::clone(&self.mrf_replay_notify);

            // Flush interval: `RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS` (default 10000ms,
            // clamped to >=10ms), read once when the persister task starts.
            let flush_interval = super::replication_timing::mrf_flush_interval();
            let handle = tokio::spawn(async move {
                let mut pending = Vec::new();
                let mut pending_payload = None;
                let mut channel_closed = false;
                let mut capped = false;
                let mut flush_retry_backoff: Option<Duration> = None;
                let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + flush_interval, flush_interval);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

                loop {
                    if !channel_closed && rx.is_closed() && rx.is_empty() {
                        channel_closed = true;
                    }
                    if channel_closed && pending.is_empty() {
                        break;
                    }
                    let flush_requested = if let Some(delay) = flush_retry_backoff {
                        let retry_deadline = tokio::time::Instant::now() + delay;
                        loop {
                            // Do not mutate `pending` while `pending_payload` is set: the next
                            // flush reconciles `pending` against the ambiguous prior write digest.
                            if channel_closed || pending.len() >= MRF_PENDING_CAP || pending_payload.is_some() {
                                tokio::time::sleep_until(retry_deadline).await;
                                break true;
                            }
                            tokio::select! {
                                _ = tokio::time::sleep_until(retry_deadline) => break true,
                                entry = rx.recv() => match entry {
                                    Some(entry) => {
                                        observe_mrf_pending(&entry);
                                        pending.push(entry);
                                    }
                                    None => {
                                        channel_closed = true;
                                        break true;
                                    }
                                },
                            }
                        }
                    } else if channel_closed || pending.len() >= MRF_PENDING_CAP || pending_payload.is_some() {
                        true
                    } else {
                        tokio::select! {
                            entry = rx.recv() => match entry {
                                Some(entry) => {
                                    observe_mrf_pending(&entry);
                                    pending.push(entry);
                                    pending.len() >= 1000
                                }
                                None => {
                                    channel_closed = true;
                                    true
                                }
                            },
                            _ = interval.tick() => !pending.is_empty(),
                        }
                    };

                    if !flush_requested || pending.is_empty() {
                        continue;
                    }
                    if pending.len() >= MRF_PENDING_CAP && !capped {
                        capped = true;
                        warn!(
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            cap = MRF_PENDING_CAP,
                            "MRF pending backlog reached capacity — applying backpressure"
                        );
                    }

                    match flush_mrf_to_disk(&pending, &storage, &mut pending_payload).await {
                        Some(result) => {
                            let flushed_count = pending.len();
                            set_durable_mrf_backlog_snapshot(result.backlog);
                            observe_mrf_pending_flushed(&pending, result.duration_millis);
                            dec_mrf_entries(stats.as_ref(), &pending);
                            pending.clear();
                            pending_payload = None;
                            capped = false;
                            flush_retry_backoff = None;
                            if flushed_count > 0 {
                                mrf_replay_notify.notify_one();
                            }
                        }
                        None => {
                            flush_retry_backoff = Some(match flush_retry_backoff {
                                Some(delay) => delay.saturating_mul(2).min(MRF_RETRY_MAX_DELAY),
                                None => MRF_RETRY_INITIAL_DELAY,
                            });
                        }
                    }
                }
            });
            self.task_handles.lock().await.push(handle);
        })
    }

    /// Delete resync metadata from replication resync state in memory
    #[allow(dead_code, reason = "per-bucket resync status cleanup (backlog#1823)")]
    pub fn delete_resync_metadata<'a>(&'a self, bucket: &'a str) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut status_map = self.resyncer.status_map.write().await;
            status_map.remove(bucket);
            // Note: global site resync metrics deletion would be handled here
            // global_site_resync_metrics.delete_bucket(bucket);
        })
    }

    /// Initialize bucket replication resync for all buckets
    pub fn init_resync_internal(
        self: Arc<Self>,
        cancellation_token: CancellationToken,
        buckets: Vec<String>,
    ) -> BoxFuture<'static, Result<(), EcstoreError>> {
        Box::pin(async move {
            self.start_resync_takeover(cancellation_token.clone());
            if buckets.is_empty() {
                return Ok(());
            }
            let mut added = false;
            {
                let mut queued = self
                    .pending_resync_buckets
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                for bucket in buckets {
                    if !queued.contains(&bucket) {
                        queued.push(bucket);
                        added = true;
                    }
                }
            }
            if self
                .resync_routine_active
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                let pool_clone = self;
                tokio::spawn(async move {
                    pool_clone.start_resync_routine(cancellation_token).await;
                });
            } else if added {
                self.resync_wake.notify_one();
            }

            Ok(())
        })
    }

    pub fn get_bucket_resync_status<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, Result<BucketReplicationResyncStatus, EcstoreError>> {
        Box::pin(async move {
            let mut status = self.read_durable_bucket_resync_status(bucket).await?;
            let status_map = self.resyncer.status_map.read().await;
            if let Some(cached) = status_map.get(bucket) {
                for (arn, current) in &mut status.targets_map {
                    // Only a durable record can report a terminal state or establish the current generation.
                    if should_auto_resume_resync(current.resync_status)
                        && let Some(local) = cached.targets_map.get(arn)
                        && local.resync_id == current.resync_id
                        && should_auto_resume_resync(local.resync_status)
                        && local.last_update > current.last_update
                    {
                        current.clone_from(local);
                        status.last_update = status.last_update.max(local.last_update);
                    }
                }
            }
            Ok(status)
        })
    }

    /// Read `resync.bin` directly without consulting or replacing this node's
    /// progress cache when the persisted cross-node intent is authoritative.
    pub fn read_durable_bucket_resync_status<'a>(
        &'a self,
        bucket: &'a str,
    ) -> BoxFuture<'a, Result<BucketReplicationResyncStatus, EcstoreError>> {
        Box::pin(async move { load_bucket_resync_metadata(bucket, self.storage.clone()).await })
    }

    /// Cancels the run `opts`, wherever it runs. The saved state decides: this node may only know an earlier run.
    ///
    /// # Errors
    /// Fails if the target has another run by now, or if the state cannot be saved.
    pub fn cancel_bucket_resync(&self, opts: ResyncOpts) -> BoxFuture<'_, Result<(), EcstoreError>> {
        Box::pin(async move {
            let (saved, _) = update_resync_status_cas(&opts.bucket, self.storage.clone(), |persisted| {
                let Some(run) = persisted.targets_map.get_mut(&opts.arn) else {
                    return Ok(false);
                };
                if run.resync_id != opts.resync_id {
                    return Err(EcstoreError::other(ResyncActiveConflictError {
                        bucket: opts.bucket.clone(),
                        arn: opts.arn.clone(),
                        active_resync_id: run.resync_id.clone(),
                    }));
                }
                if !should_auto_resume_resync(run.resync_status) {
                    return Ok(false);
                }
                let now = Some(OffsetDateTime::now_utc());
                run.resync_status = ResyncStatusType::ResyncCanceled;
                run.last_update = now;
                persisted.last_update = now;
                Ok(true)
            })
            .await?;
            if let Some(run) = saved.targets_map.get(&opts.arn) {
                let mut status_map = self.resyncer.status_map.write().await;
                let cached = status_map
                    .entry(opts.bucket.clone())
                    .or_insert_with(BucketReplicationResyncStatus::new);
                cached.targets_map.insert(opts.arn.clone(), run.clone());
                cached.last_update = saved.last_update.or(cached.last_update);
            }
            self.resyncer.cancel(&opts).await;
            Ok(())
        })
    }

    pub fn start_bucket_resync(self: Arc<Self>, opts: ResyncOpts) -> BoxFuture<'static, Result<(), EcstoreError>> {
        Box::pin(async move {
            let new_run = self.clone().admit_bucket_resync(opts.clone()).await?;
            self.activate_bucket_resync(opts, !new_run).await
        })
    }

    pub fn admit_bucket_resync(self: Arc<Self>, opts: ResyncOpts) -> BoxFuture<'static, Result<bool, EcstoreError>> {
        Box::pin(async move {
            tokio::spawn(async move { self.admit_bucket_resync_transaction(opts).await })
                .await
                .map_err(|error| EcstoreError::other(format!("replication resync admission task failed: {error}")))?
        })
    }

    fn admit_bucket_resync_transaction(self: Arc<Self>, opts: ResyncOpts) -> BoxFuture<'static, Result<bool, EcstoreError>> {
        Box::pin(async move {
            let admission_lock_key = ReplicationMetadataStore::resync_admission_lock_key(&opts.bucket);
            let admission_lock = self
                .storage
                .new_ns_lock(ReplicationMetadataStore::rustfs_meta_bucket(), &admission_lock_key)
                .await?;
            // Lock order: bucket resync admission lock -> resync status config-object lock.
            let _admission_guard = match admission_lock.get_write_lock(ReplicationLockTiming::acquire_timeout()).await {
                Ok(guard) => guard,
                Err(lock_error) => {
                    if let Ok(status) = load_bucket_resync_metadata(&opts.bucket, self.storage.clone()).await {
                        self.resyncer.status_map.write().await.insert(opts.bucket.clone(), status);
                    }
                    return Err(EcstoreError::from(lock_error));
                }
            };

            let bucket_status = load_bucket_resync_metadata(&opts.bucket, self.storage.clone()).await?;
            if let Some(active) = bucket_status.targets_map.get(&opts.arn) {
                if active.resync_id == opts.resync_id {
                    self.resyncer
                        .status_map
                        .write()
                        .await
                        .insert(opts.bucket.clone(), bucket_status);
                    return Ok(false);
                }
                if should_auto_resume_resync(active.resync_status) {
                    let active_resync_id = active.resync_id.clone();
                    self.resyncer
                        .status_map
                        .write()
                        .await
                        .insert(opts.bucket.clone(), bucket_status);
                    return Err(EcstoreError::other(ResyncActiveConflictError {
                        bucket: opts.bucket.clone(),
                        arn: opts.arn.clone(),
                        active_resync_id,
                    }));
                }
                // The admission lock keeps the previous terminal run stable until
                // its result is durable, even if the successor is a legacy reset.
                if let Some(path) =
                    ReplicationMetadataStore::batch_result_path(&opts.bucket, &active.resync_id, active.resync_before_date)
                {
                    let result = batch_result(&opts.arn, active);
                    let create = HTTPPreconditions {
                        if_none_match: Some("*".into()),
                        ..Default::default()
                    };
                    match ReplicationConfigStore::save_conditional(
                        self.storage.clone(),
                        &path,
                        encode_resync_file(&result)?,
                        create,
                    )
                    .await
                    {
                        Ok(()) | Err(EcstoreError::PreconditionFailed) => {}
                        Err(error) => return Err(error),
                    }
                }
            }

            let now = OffsetDateTime::now_utc();
            let admitted = TargetReplicationResyncStatus {
                start_time: Some(now),
                last_update: Some(now),
                resync_id: opts.resync_id.clone(),
                resync_before_date: opts.resync_before,
                resync_status: ResyncStatusType::ResyncPending,
                failed_size: 0,
                failed_count: 0,
                replicated_size: 0,
                replicated_count: 0,
                bucket: opts.bucket.clone(),
                object: String::new(),
                error: None,
            };

            // The admission lock serializes competing admissions, but status
            // writers (mark_status, the periodic saver) do not take it — write
            // through the CAS so their concurrent updates to other targets are
            // never lost, re-checking the conflict gate on each retry.
            let (bucket_status, _) = update_resync_status_cas(&opts.bucket, self.storage.clone(), |persisted| {
                if let Some(active) = persisted.targets_map.get(&opts.arn) {
                    if active.resync_id == opts.resync_id {
                        return Ok(false);
                    }
                    if should_auto_resume_resync(active.resync_status) {
                        return Err(EcstoreError::other(ResyncActiveConflictError {
                            bucket: opts.bucket.clone(),
                            arn: opts.arn.clone(),
                            active_resync_id: active.resync_id.clone(),
                        }));
                    }
                }
                persisted.last_update = Some(now);
                persisted.targets_map.insert(opts.arn.clone(), admitted.clone());
                Ok(true)
            })
            .await?;
            self.resyncer
                .status_map
                .write()
                .await
                .insert(opts.bucket.clone(), bucket_status);

            Ok(true)
        })
    }

    /// Cancel the pending/started resync intent recorded for `arn`, if any,
    /// because its remote target is being removed. Returns the canceled run.
    ///
    /// Runs under the bucket admission lock and reloads `resync.bin` from disk
    /// before writing, like admission does: this node's `status_map` entry may
    /// be stale relative to intents admitted by other nodes, and persisting it
    /// would silently drop their durable restart intents.
    pub fn cancel_bucket_resync_for_removed_target<'a>(
        self: Arc<Self>,
        bucket: &'a str,
        arn: &'a str,
    ) -> BoxFuture<'a, Result<Option<ResyncOpts>, EcstoreError>> {
        self.cancel_target_resync(bucket, arn, None)
    }

    fn cancel_target_resync<'a>(
        self: Arc<Self>,
        bucket: &'a str,
        arn: &'a str,
        expected_run: Option<(ResyncOpts, OffsetDateTime)>,
    ) -> BoxFuture<'a, Result<Option<ResyncOpts>, EcstoreError>> {
        Box::pin(async move {
            let bucket = bucket.to_string();
            let arn = arn.to_string();
            tokio::spawn(self.cancel_target_resync_transaction(bucket, arn, expected_run))
                .await
                .map_err(|error| EcstoreError::other(format!("replication resync cancellation task failed: {error}")))?
        })
    }

    fn cancel_target_resync_transaction(
        self: Arc<Self>,
        bucket: String,
        arn: String,
        expected_run: Option<(ResyncOpts, OffsetDateTime)>,
    ) -> BoxFuture<'static, Result<Option<ResyncOpts>, EcstoreError>> {
        Box::pin(async move {
            let admission_lock_key = ReplicationMetadataStore::resync_admission_lock_key(&bucket);
            let admission_lock = self
                .storage
                .new_ns_lock(ReplicationMetadataStore::rustfs_meta_bucket(), &admission_lock_key)
                .await?;
            // Lock order: bucket resync admission lock -> resync status config-object lock.
            let _admission_guard = admission_lock
                .get_write_lock(ReplicationLockTiming::acquire_timeout())
                .await
                .map_err(EcstoreError::from)?;

            let mut canceled: Option<ResyncOpts> = None;
            let (final_map, _) = update_resync_status_cas(&bucket, self.storage.clone(), |persisted| {
                canceled = None;
                let Some(intent) = persisted.targets_map.get_mut(&arn) else {
                    return Ok(false);
                };
                if !should_auto_resume_resync(intent.resync_status)
                    || expected_run.as_ref().is_some_and(|(opts, started)| {
                        opts.resync_id.is_empty()
                            || opts.resync_id != intent.resync_id
                            || opts.resync_before != intent.resync_before_date
                            || Some(*started) != intent.start_time
                    })
                {
                    return Ok(false);
                }
                let now = OffsetDateTime::now_utc();
                canceled = Some(ResyncOpts {
                    bucket: bucket.clone(),
                    arn: arn.clone(),
                    resync_id: intent.resync_id.clone(),
                    resync_before: intent.resync_before_date,
                });
                intent.resync_status = ResyncStatusType::ResyncCanceled;
                intent.last_update = Some(now);
                persisted.last_update = Some(now);
                Ok(true)
            })
            .await?;

            if expected_run.is_some() && canceled.is_none() {
                return Ok(None);
            }
            // Converge only the selected target's cached entry: cached progress
            // counters for this node's other running targets stay authoritative.
            {
                let mut status_map = self.resyncer.status_map.write().await;
                let cached = status_map
                    .entry(bucket.clone())
                    .or_insert_with(BucketReplicationResyncStatus::new);
                if let Some(final_target) = final_map.targets_map.get(&arn) {
                    cached.targets_map.insert(arn.clone(), final_target.clone());
                    cached.last_update = final_map.last_update.or(cached.last_update);
                }
            }

            if let Some(opts) = &canceled {
                self.resyncer.cancel(opts).await;
            }
            Ok(canceled)
        })
    }

    pub fn activate_bucket_resync(
        self: Arc<Self>,
        opts: ResyncOpts,
        recovering: bool,
    ) -> BoxFuture<'static, Result<(), EcstoreError>> {
        Box::pin(async move {
            let bucket_status = load_bucket_resync_metadata(&opts.bucket, self.storage.clone()).await?;
            let Some(target_status) = bucket_status.targets_map.get(&opts.arn) else {
                return Err(EcstoreError::other("replication resync admission is missing"));
            };
            if target_status.resync_id != opts.resync_id {
                return Err(EcstoreError::other(ResyncActiveConflictError {
                    bucket: opts.bucket.clone(),
                    arn: opts.arn.clone(),
                    active_resync_id: target_status.resync_id.clone(),
                }));
            }
            if !should_auto_resume_resync(target_status.resync_status) {
                return Ok(());
            }
            self.resyncer
                .status_map
                .write()
                .await
                .insert(opts.bucket.clone(), bucket_status);

            let resyncer = self.resyncer.clone();
            let storage = self.storage.clone();
            let cancel_token = CancellationToken::new();
            if resyncer.register_cancel_token(&opts, cancel_token.clone()).await {
                tokio::spawn(async move {
                    resyncer
                        .clone()
                        .resync_bucket(cancel_token, storage, recovering, opts.clone())
                        .boxed()
                        .await;
                    resyncer.clear_cancel_token(&opts).await;
                });
            }

            Ok(())
        })
    }

    /// Start the resync routine that runs in a loop, coalescing split/late
    /// `init_resync` batches onto one per-pool worker so same-node batches never
    /// self-contend on `"replication/resync/load-resync.lock"`.
    fn start_resync_routine(self: Arc<Self>, cancellation_token: CancellationToken) -> BoxFuture<'static, ()> {
        Box::pin(async move {
            struct ActiveGuard<'a>(&'a std::sync::atomic::AtomicBool);
            impl Drop for ActiveGuard<'_> {
                fn drop(&mut self) {
                    self.0.store(false, Ordering::Release);
                }
            }

            // Retry-poll sleep upper bound: `RUSTFS_REPL_RESYNC_POLL_MAX_MS`
            // (default 60000ms, clamped to >=10ms), read once when this routine
            // starts. The anti-busy-spin floor is min(1s, max) so the default
            // keeps the historical "sleep at least one second" behavior while
            // short test overrides stay short.
            let max_sleep = super::replication_timing::resync_poll_max_sleep();
            let max_sleep_ms = u64::try_from(max_sleep.as_millis()).unwrap_or(u64::MAX).max(1);
            let floor_sleep = Duration::from_secs(1).min(max_sleep);
            let mut pending_buckets: Vec<String> = Vec::new();
            let shutdown = self.shutdown_token.clone();

            loop {
                let active_guard = ActiveGuard(&self.resync_routine_active);
                loop {
                    {
                        let mut queued = self
                            .pending_resync_buckets
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner);
                        for bucket in queued.drain(..) {
                            if !pending_buckets.contains(&bucket) {
                                pending_buckets.push(bucket);
                            }
                        }
                    }
                    if pending_buckets.is_empty() {
                        break;
                    }

                    let self_clone = self.clone();
                    let ctx = cancellation_token.clone();
                    tokio::select! {
                        biased;
                        _ = cancellation_token.cancelled() => return,
                        _ = shutdown.cancelled() => return,
                        result = self_clone.load_resync_buckets(&pending_buckets, ctx) => {
                            if let Ok(remaining) = result {
                                pending_buckets = remaining;
                                if pending_buckets.is_empty() {
                                    let has_more_queued = !self
                                        .pending_resync_buckets
                                        .lock()
                                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                                        .is_empty();
                                    if has_more_queued {
                                        continue;
                                    }
                                    break;
                                }
                            }
                        }
                    }

                    // Generate a random duration between 0 and `max_sleep` (default 1 minute)
                    use rand::RngExt;
                    let duration_millis = rand::rng().random_range(0..max_sleep_ms);
                    let mut duration = Duration::from_millis(duration_millis);

                    // Make sure to sleep at least `floor_sleep` to avoid high CPU ticks
                    if duration < floor_sleep {
                        duration = floor_sleep;
                    }

                    tokio::select! {
                        biased;
                        _ = cancellation_token.cancelled() => return,
                        _ = shutdown.cancelled() => return,
                        _ = self.resync_wake.notified() => {}
                        _ = tokio::time::sleep(duration) => {}
                    }
                }
                drop(active_guard);

                // Double-check after clearing `resync_routine_active` so a batch
                // enqueued right as the inner loop exited is never stranded.
                let still_queued = !self
                    .pending_resync_buckets
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .is_empty();
                if !still_queued
                    || self
                        .resync_routine_active
                        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                        .is_err()
                {
                    return;
                }
            }
        })
    }

    /// Has this node look for runs without a node, once for each pool. It does not wait for the buckets that
    /// `init_resync` loads: the runs of a stopped node can be in buckets that this node did not know at its start.
    fn start_resync_takeover(self: &Arc<Self>, cancellation_token: CancellationToken) {
        if self.resync_takeover_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let poll_interval = super::replication_timing::resync_poll_max_sleep();
        let shutdown = self.shutdown_token.clone();
        // Dropping the last handle of a pool stops its tasks, so this one must not be that handle while it waits.
        let pool = Arc::downgrade(self);
        tokio::spawn(async move {
            let passes = async {
                let mut settled = HashMap::new();
                loop {
                    tokio::time::sleep(poll_interval).await;
                    let Some(pool) = pool.upgrade() else {
                        return;
                    };
                    pool.take_over_orphaned_resyncs(poll_interval * 2, &mut settled).await;
                }
            };
            tokio::select! {
                biased;
                _ = cancellation_token.cancelled() => {}
                _ = shutdown.cancelled() => {}
                () = passes => {}
            }
        });
    }

    /// Resumes runs that no node works on. The node that ran one stopped, or the run was started while the lock was
    /// still held by the one before it. The lock of a run keeps all but one node from resuming it.
    ///
    /// `settled` holds the last finished run of each target, so that its status is not read again.
    fn take_over_orphaned_resyncs<'a>(
        self: &'a Arc<Self>,
        silent_for: Duration,
        settled: &'a mut HashMap<(String, String), String>,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let runs = ReplicationTargetStore::targets_with_resync().await;
            settled.retain(|target, _| runs.contains_key(target));
            // A resync of a whole site starts one run for each bucket, and they wait for their turn for a long time. The
            // order of the map changes from pass to pass, so each run is looked at sooner or later.
            let open = runs
                .into_iter()
                .filter(|(target, resync_id)| settled.get(target) != Some(resync_id))
                .take(RESYNC_TAKEOVER_CHECKS_PER_PASS)
                .collect::<Vec<_>>();
            for (target, resync_id) in open {
                let (bucket, arn) = &target;
                let Ok(status) = load_bucket_resync_metadata(bucket, self.storage.clone()).await else {
                    continue;
                };
                let Some(run) = status.targets_map.get(arn).filter(|run| run.resync_id == resync_id) else {
                    continue;
                };
                if !should_auto_resume_resync(run.resync_status) {
                    settled.insert(target, resync_id);
                    continue;
                }
                // Its node may only just have started it.
                if run
                    .last_update
                    .is_some_and(|updated| updated + silent_for > OffsetDateTime::now_utc())
                {
                    continue;
                }
                let opts = ResyncOpts {
                    bucket: bucket.clone(),
                    arn: arn.clone(),
                    resync_id,
                    resync_before: run.resync_before_date,
                };
                // Nothing records the progress of a run, so a healthy one looks like this as well.
                if !self.resync_has_no_leader(&opts).await {
                    continue;
                }
                let run = run.clone();
                let cancel_token = CancellationToken::new();
                if !self.resyncer.register_cancel_token(&opts, cancel_token.clone()).await {
                    // It runs here.
                    continue;
                }
                self.resyncer
                    .status_map
                    .write()
                    .await
                    .entry(bucket.clone())
                    .or_insert_with(BucketReplicationResyncStatus::new)
                    .targets_map
                    .insert(arn.clone(), run);
                let resyncer = self.resyncer.clone();
                let storage = self.storage.clone();
                tokio::spawn(async move {
                    resyncer
                        .clone()
                        .resync_bucket(cancel_token, storage, true, opts.clone())
                        .boxed()
                        .await;
                    resyncer.clear_cancel_token(&opts).await;
                });
            }
        })
    }

    fn resync_has_no_leader<'a>(&'a self, opts: &'a ResyncOpts) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let key = ReplicationMetadataStore::resync_lock_key(&opts.bucket, &opts.arn);
            match self
                .storage
                .new_ns_lock(ReplicationMetadataStore::rustfs_meta_bucket(), &key)
                .await
            {
                Ok(lock) => lock.get_write_lock_quiet(RESYNC_LEADER_PROBE_TIMEOUT).await.is_ok(),
                Err(_) => false,
            }
        })
    }

    /// Load bucket replication resync statuses into memory, returning any buckets
    /// whose metadata failed transiently so the caller can retry only those buckets.
    fn load_resync_buckets(
        self: Arc<Self>,
        buckets: &[String],
        _cancellation_token: CancellationToken,
    ) -> BoxFuture<'_, Result<Vec<String>, EcstoreError>> {
        let span = tracing::info_span!("load_resync", bucket_count = buckets.len());
        Box::pin(
            async move {
                let _local_gate = self.local_resync_load_gate.lock().await;
                let load_resync_lock = match self
                    .storage
                    .new_ns_lock(ReplicationMetadataStore::rustfs_meta_bucket(), "replication/resync/load-resync.lock")
                    .await
                {
                    Ok(lock) => lock,
                    Err(err) => {
                        warn!(
                            event = EVENT_REPLICATION_RESYNC_LOAD_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            error = ?err,
                            reason = "leader_lock_create_failed",
                            "Replication resync leader lock creation failed; will retry"
                        );
                        return Err(err);
                    }
                };
                let _load_resync_guard = match load_resync_lock
                    .try_get_write_lock_leader(ReplicationLockTiming::acquire_timeout())
                    .await
                {
                    Ok(guard) => guard,
                    Err(rustfs_lock::LockError::AlreadyLocked { .. }) => {
                        debug!(
                            event = EVENT_REPLICATION_RESYNC_LOAD_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            reason = "leader_lock_held_by_another_node",
                            "Another node is already loading replication resync metadata"
                        );
                        return Ok(Vec::new());
                    }
                    Err(err) => {
                        warn!(
                            event = EVENT_REPLICATION_RESYNC_LOAD_SKIPPED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            error = ?err,
                            reason = "leader_lock_transient_error",
                            "Replication resync leader lock acquisition failed transiently; will retry"
                        );
                        return Err(EcstoreError::Lock(err));
                    }
                };

                let mut recovered_statuses = Vec::new();
                let mut restart_opts = Vec::new();
                let mut retry_buckets = Vec::new();
                let mut recovered_bucket_count = 0usize;
                let mut skipped_failed_target_count = 0usize;

                for bucket in buckets {
                    let meta = match load_bucket_resync_metadata(bucket, self.storage.clone()).await {
                        Ok(meta) => meta,
                        Err(
                            EcstoreError::VolumeNotFound
                            | EcstoreError::ConfigNotFound
                            | EcstoreError::FileNotFound
                            | EcstoreError::BucketNotFound(_)
                            | EcstoreError::ObjectNotFound(_, _)
                            | EcstoreError::FileVersionNotFound,
                        ) => {
                            continue;
                        }
                        Err(err) if is_permanent_resync_metadata_error(&err) => {
                            warn!(
                                event = EVENT_REPLICATION_RESYNC_LOAD_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REPLICATION,
                                bucket,
                                error = ?err,
                                reason = "metadata_corrupt_or_invalid",
                                "Replication resync metadata is permanently invalid; skipping retry"
                            );
                            continue;
                        }
                        Err(err) => {
                            warn!(
                                event = EVENT_REPLICATION_RESYNC_LOAD_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_REPLICATION,
                                bucket,
                                error = ?err,
                                reason = "metadata_load_failed",
                                "Replication resync metadata load failed transiently; scheduling retry"
                            );
                            retry_buckets.push(bucket.clone());
                            continue;
                        }
                    };

                    if meta.targets_map.is_empty() {
                        continue;
                    }

                    recovered_bucket_count += 1;
                    for (arn, stats) in &meta.targets_map {
                        if should_auto_resume_resync(stats.resync_status) {
                            restart_opts.push(ResyncOpts {
                                bucket: bucket.clone(),
                                arn: arn.clone(),
                                resync_id: stats.resync_id.clone(),
                                resync_before: stats.resync_before_date,
                            });
                        } else if stats.resync_status == ResyncStatusType::ResyncFailed {
                            skipped_failed_target_count += 1;
                        }
                    }

                    recovered_statuses.push((bucket.clone(), meta));
                }

                if !recovered_statuses.is_empty() {
                    let mut status_map = self.resyncer.status_map.write().await;
                    status_map.extend(recovered_statuses);
                }

                if !restart_opts.is_empty() || skipped_failed_target_count > 0 {
                    info!(
                        event = EVENT_REPLICATION_RESYNC_RECOVERED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        recovered_buckets = recovered_bucket_count,
                        resumed_targets = restart_opts.len(),
                        skipped_failed_targets = skipped_failed_target_count,
                        "Recovered replication resync state from persisted metadata; failed targets require manual resync restart"
                    );
                }

                for opts in restart_opts {
                    let ctx = CancellationToken::new();
                    let resync = self.resyncer.clone();
                    let storage = self.storage.clone();
                    tokio::spawn(async move {
                        if resync.register_cancel_token(&opts, ctx.clone()).await {
                            resync.clone().resync_bucket(ctx, storage, true, opts.clone()).boxed().await;
                            resync.clear_cancel_token(&opts).await;
                        }
                    });
                }

                Ok(retry_buckets)
            }
            .instrument(span),
        )
    }

    /// Load bucket replication resync statuses into memory
    #[cfg_attr(not(test), allow(dead_code))]
    fn load_resync(
        self: Arc<Self>,
        buckets: &[String],
        cancellation_token: CancellationToken,
    ) -> BoxFuture<'_, Result<(), EcstoreError>> {
        Box::pin(async move {
            let remaining = self.load_resync_buckets(buckets, cancellation_token).await?;
            if !remaining.is_empty() {
                return Err(EcstoreError::Io(std::io::Error::new(
                    std::io::ErrorKind::WouldBlock,
                    "replication resync metadata load deferred",
                )));
            }
            Ok(())
        })
    }
}

/// Object versions currently queued or being uploaded, keyed by bucket,
/// object name, version and source generation. `queue_replica_task` admits a generation only once
/// while it is in flight; the scanner heal pass and MRF replays that arrive
/// in the meantime are `Skipped` instead of driving a second complete upload
/// (backlog#2362). Entries are removed when the worker finishes the task or
/// when no worker accepted it.
#[derive(Debug, Default)]
pub(crate) struct ReplicationInFlight {
    keys: std::sync::Mutex<std::collections::HashSet<ReplicationInFlightKey>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
enum ReplicationInFlightKey {
    Object {
        bucket: String,
        object: String,
        version_id: Option<uuid::Uuid>,
        generation: ReplicationGenerationSnapshot,
    },
    Delete {
        bucket: String,
        object: String,
        version_id: Option<uuid::Uuid>,
        delete_marker_version_id: Option<uuid::Uuid>,
        delete_marker: bool,
        force_delete: bool,
        force_delete_id: Option<uuid::Uuid>,
        target_arns: Vec<String>,
    },
}

impl From<&ReplicateObjectInfo> for ReplicationInFlightKey {
    fn from(info: &ReplicateObjectInfo) -> Self {
        Self::Object {
            bucket: info.bucket.clone(),
            object: info.name.clone(),
            version_id: info.version_id,
            generation: info.replication_generation.clone(),
        }
    }
}

impl ReplicationInFlightKey {
    fn from_delete(info: &DeletedObjectReplicationInfo) -> Option<Self> {
        let del = &info.delete_object;
        if del.version_id.is_none() && del.delete_marker_version_id.is_none() && del.force_delete_id.is_none() {
            return None;
        }
        Some(Self::retry_key_for_delete(info))
    }

    fn retry_key_for_delete(info: &DeletedObjectReplicationInfo) -> Self {
        let del = &info.delete_object;
        Self::Delete {
            bucket: info.bucket.clone(),
            object: del.object_name.clone(),
            version_id: del.version_id,
            delete_marker_version_id: del.delete_marker_version_id,
            delete_marker: del.delete_marker,
            force_delete: del.force_delete,
            force_delete_id: del.force_delete_id,
            target_arns: info.admitted_target_arns(),
        }
    }
}

impl ReplicationInFlight {
    fn lock(&self) -> std::sync::MutexGuard<'_, std::collections::HashSet<ReplicationInFlightKey>> {
        self.keys.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Claim `ri`; a metadata mutation is independent of its earlier generation.
    fn try_begin(&self, ri: &ReplicateObjectInfo) -> bool {
        self.lock().insert(ReplicationInFlightKey::from(ri))
    }

    fn finish(&self, ri: &ReplicateObjectInfo) {
        self.lock().remove(&ReplicationInFlightKey::from(ri));
    }

    fn try_begin_delete(&self, doi: &DeletedObjectReplicationInfo) -> bool {
        let Some(key) = ReplicationInFlightKey::from_delete(doi) else {
            return true;
        };
        self.lock().insert(key)
    }

    fn finish_delete(&self, doi: &DeletedObjectReplicationInfo) {
        if let Some(key) = ReplicationInFlightKey::from_delete(doi) {
            self.lock().remove(&key);
        }
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().len()
    }
}

/// Releases the in-flight claim when the worker is done with the task,
/// including when replication panics.
struct ReplicationInFlightGuard {
    in_flight: Arc<ReplicationInFlight>,
    key: Option<ReplicationInFlightKey>,
}

impl ReplicationInFlightGuard {
    fn new(in_flight: Arc<ReplicationInFlight>, ri: &ReplicateObjectInfo) -> Self {
        Self {
            in_flight,
            key: Some(ReplicationInFlightKey::from(ri)),
        }
    }

    fn for_delete(in_flight: Arc<ReplicationInFlight>, doi: &DeletedObjectReplicationInfo) -> Self {
        Self {
            in_flight,
            key: ReplicationInFlightKey::from_delete(doi),
        }
    }
}

impl Drop for ReplicationInFlightGuard {
    fn drop(&mut self) {
        if let Some(key) = self.key.take() {
            self.in_flight.lock().remove(&key);
        }
    }
}

struct ActiveWorkerGuard {
    counter: Arc<AtomicI32>,
}

impl ActiveWorkerGuard {
    fn new(counter: Arc<AtomicI32>) -> Self {
        counter.fetch_add(1, Ordering::SeqCst);
        Self { counter }
    }
}

impl Drop for ActiveWorkerGuard {
    fn drop(&mut self) {
        self.counter.fetch_sub(1, Ordering::SeqCst);
    }
}

struct ReplicationBacklogGuard {
    stats: Arc<ReplicationStats>,
    bucket: String,
    size: i64,
    is_delete_marker: bool,
    op_type: ReplicationType,
    target_arns: Vec<String>,
}

impl ReplicationBacklogGuard {
    fn for_object(stats: Arc<ReplicationStats>, object: &ReplicateObjectInfo) -> Self {
        Self {
            stats,
            bucket: object.bucket.clone(),
            size: object.size,
            is_delete_marker: object.delete_marker,
            op_type: object.op_type,
            target_arns: object.admitted_target_arns(),
        }
    }

    fn for_delete(stats: Arc<ReplicationStats>, delete: &DeletedObjectReplicationInfo) -> Self {
        Self {
            stats,
            bucket: delete.bucket.clone(),
            size: 0,
            is_delete_marker: true,
            op_type: delete.op_type,
            target_arns: delete.admitted_target_arns(),
        }
    }
}

impl Drop for ReplicationBacklogGuard {
    fn drop(&mut self) {
        self.stats.dec_q(&self.bucket, self.size, self.is_delete_marker, self.op_type);
        self.stats.dec_target_q(&self.bucket, &self.target_arns, self.size);
    }
}

#[derive(Clone)]
struct FastRetryContext {
    retry_tx: Sender<ReplicationOperation>,
    permits: Arc<tokio::sync::Semaphore>,
    attempts: Arc<std::sync::Mutex<HashMap<ReplicationInFlightKey, u8>>>,
    base_delay: Duration,
}

impl FastRetryContext {
    fn new(retry_tx: Sender<ReplicationOperation>) -> Self {
        Self::with_config(retry_tx, SOURCE_DEFERRED_FAST_RETRY_CONCURRENCY, SOURCE_DEFERRED_FAST_RETRY_BASE_DELAY)
    }

    fn with_config(retry_tx: Sender<ReplicationOperation>, max_concurrency: usize, base_delay: Duration) -> Self {
        Self {
            retry_tx,
            permits: Arc::new(tokio::sync::Semaphore::new(max_concurrency)),
            attempts: Arc::new(std::sync::Mutex::new(HashMap::new())),
            base_delay,
        }
    }

    fn clear_attempts(&self, key: &ReplicationInFlightKey) {
        self.attempts
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .remove(key);
    }

    fn try_reserve_retry(&self, key: &ReplicationInFlightKey) -> Option<(Duration, tokio::sync::OwnedSemaphorePermit)> {
        let mut attempts = self.attempts.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let retries = attempts.get(key).copied().unwrap_or(0);
        if retries >= SOURCE_DEFERRED_FAST_RETRY_MAX {
            attempts.remove(key);
            return None;
        }
        let Ok(permit) = Arc::clone(&self.permits).try_acquire_owned() else {
            attempts.remove(key);
            return None;
        };
        attempts.insert(key.clone(), retries.saturating_add(1));
        let factor = 1u32 << u32::from(retries);
        Some((self.base_delay.saturating_mul(factor), permit))
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_fast_object_retry(
    obj_info: Box<ReplicateObjectInfo>,
    retry_key: ReplicationInFlightKey,
    stats: Arc<ReplicationStats>,
    in_flight: Arc<ReplicationInFlight>,
    mrf_save_tx: Sender<MrfReplicateEntry>,
    fast_retry: FastRetryContext,
    delay: Duration,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    tokio::spawn(async move {
        let _permit = permit;
        tokio::time::sleep(delay).await;

        if !in_flight.try_begin(&obj_info) {
            fast_retry.clear_attempts(&retry_key);
            queue_mrf_save_entry(&mrf_save_tx, obj_info.to_mrf_entry(), "object_source_deferred").await;
            return;
        }
        let target_arns = obj_info.admitted_target_arns();
        stats.inc_q(&obj_info.bucket, obj_info.size, obj_info.delete_marker, obj_info.op_type);
        stats.inc_target_q(&obj_info.bucket, &target_arns, obj_info.size);
        if let Err(err) = fast_retry.retry_tx.try_send(ReplicationOperation::Object(obj_info)) {
            let ReplicationOperation::Object(obj_info) = err.into_inner() else {
                unreachable!("object fast retry must preserve object operation");
            };
            stats.dec_q(&obj_info.bucket, obj_info.size, obj_info.delete_marker, obj_info.op_type);
            stats.dec_target_q(&obj_info.bucket, &target_arns, obj_info.size);
            in_flight.finish(&obj_info);
            fast_retry.clear_attempts(&retry_key);
            queue_mrf_save_entry(&mrf_save_tx, obj_info.to_mrf_entry(), "object_source_deferred").await;
        }
    });
}

/// Run `object` through a queue worker and return what it journals.
#[cfg(test)]
pub(super) async fn journaled_by_object_worker_for_test<S: ReplicationStorage>(
    object: ReplicateObjectInfo,
    storage: Arc<S>,
) -> Vec<MrfReplicateEntry> {
    let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(4);
    process_replication_operation(
        ReplicationOperation::Object(Box::new(object)),
        Arc::new(ReplicationStats::new()),
        storage,
        Arc::new(ReplicationInFlight::default()),
        &mrf_save_tx,
    )
    .await;
    std::iter::from_fn(|| mrf_save_rx.try_recv().ok()).collect()
}

#[cfg(test)]
pub(super) async fn fast_retry_requeued_object_for_test(object: ReplicateObjectInfo) -> ReplicateObjectInfo {
    let (retry_tx, mut retry_rx) = mpsc::channel(1);
    let (mrf_save_tx, _mrf_save_rx) = mpsc::channel(1);
    let fast_retry = FastRetryContext::with_config(retry_tx, 1, Duration::ZERO);
    let stats = Arc::new(ReplicationStats::new());
    let in_flight = Arc::new(ReplicationInFlight::default());
    let backlog = ReplicationBacklogGuard::for_object(stats.clone(), &object);
    let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), &object);
    handle_object_replication_disposition(
        ReplicationAttemptDisposition::Retry,
        None,
        ObjectRetryDispositionContext {
            object: Box::new(object),
            stats,
            in_flight,
            mrf_save_tx: &mrf_save_tx,
            fast_retry: Some(&fast_retry),
            backlog,
            in_flight_guard,
        },
    )
    .await;
    match tokio::time::timeout(Duration::from_secs(2), retry_rx.recv())
        .await
        .expect("fast retry should be queued")
        .expect("retry channel should stay open")
    {
        ReplicationOperation::Object(object) => *object,
        _ => panic!("object fast retry must enqueue an object operation"),
    }
}

#[allow(clippy::too_many_arguments)]
fn spawn_fast_delete_retry(
    del_info: DeletedObjectReplicationInfo,
    retry_entry: MrfReplicateEntry,
    retry_key: ReplicationInFlightKey,
    already_journaled: bool,
    stats: Arc<ReplicationStats>,
    in_flight: Arc<ReplicationInFlight>,
    mrf_save_tx: Sender<MrfReplicateEntry>,
    fast_retry: FastRetryContext,
    delay: Duration,
    permit: tokio::sync::OwnedSemaphorePermit,
) {
    tokio::spawn(async move {
        let _permit = permit;
        tokio::time::sleep(delay).await;

        if !in_flight.try_begin_delete(&del_info) {
            fast_retry.clear_attempts(&retry_key);
            return;
        }
        let target_arns = del_info.admitted_target_arns();
        stats.inc_q(&del_info.bucket, 0, true, del_info.op_type);
        stats.inc_target_q(&del_info.bucket, &target_arns, 0);
        if let Err(err) = fast_retry.retry_tx.try_send(ReplicationOperation::Delete(Box::new(del_info))) {
            let ReplicationOperation::Delete(del_info) = err.into_inner() else {
                unreachable!("delete fast retry must preserve delete operation");
            };
            stats.dec_q(&del_info.bucket, 0, true, del_info.op_type);
            stats.dec_target_q(&del_info.bucket, &target_arns, 0);
            in_flight.finish_delete(&del_info);
            fast_retry.clear_attempts(&retry_key);
            if !already_journaled {
                queue_mrf_save_entry(&mrf_save_tx, retry_entry, "delete_source_deferred").await;
            }
        }
    });
}

/// What one replication operation needs to run, on a worker or in a lane.
struct ReplicationTaskContext<S> {
    stats: Arc<ReplicationStats>,
    storage: Arc<S>,
    in_flight: Arc<ReplicationInFlight>,
    mrf_save_tx: Sender<MrfReplicateEntry>,
    fast_retry: FastRetryContext,
}

impl<S: ReplicationStorage> ReplicationTaskContext<S> {
    fn run(&self, operation: ReplicationOperation, claims: UploadClaims) -> BoxFuture<'_, ()> {
        process_replication_operation_with_retry(
            operation,
            claims,
            self.stats.clone(),
            self.storage.clone(),
            self.in_flight.clone(),
            &self.mrf_save_tx,
            Some(&self.fast_retry),
        )
    }
}

struct ReplicationWorkerContext<S> {
    task: ReplicationTaskContext<S>,
    upload_lanes: Arc<UploadLanes<ReplicationOperation>>,
}

impl<S: ReplicationStorage> ReplicationWorkerContext<S> {
    /// Run `operation`, or leave it to a lane when it would have to wait for an
    /// upload slot.
    async fn run(&self, operation: ReplicationOperation) {
        if let Some((operation, claims)) = self.upload_lanes.submit(operation).await {
            self.task.run(operation, claims).await;
        }
    }
}

fn replication_upload_lanes<S: ReplicationStorage>(task: ReplicationTaskContext<S>) -> Arc<UploadLanes<ReplicationOperation>> {
    let task = Arc::new(task);
    UploadLanes::new(move |operation| {
        let task = Arc::clone(&task);
        Box::pin(async move {
            let claims = UploadClaims::new(&operation_upload_endpoints(&operation).await);
            task.run(operation, claims).await;
        })
    })
}

/// The capped endpoints `target_arns` of `bucket` upload to, each once and in a
/// fixed order. An offline target is left out: its upload is skipped, not sent.
/// So is one without a client. Looking for it is up to the attempt, since that
/// reloads all targets of the bucket and forgets which ones are offline.
async fn capped_upload_endpoints(bucket: &str, target_arns: &[String]) -> Vec<Arc<EndpointUploadSlots>> {
    let mut endpoints: Vec<Arc<EndpointUploadSlots>> = Vec::new();
    for arn in target_arns {
        let Some(target) = ReplicationTargetStore::published_target_client(bucket, arn).await else {
            continue;
        };
        let Some(slots) = target.upload_slots.as_ref() else {
            continue;
        };
        if endpoints.iter().any(|known| Arc::ptr_eq(known, slots)) || ReplicationTargetStore::target_is_offline(&target).await {
            continue;
        }
        endpoints.push(Arc::clone(slots));
    }
    endpoints.sort_by(|a, b| a.endpoint().cmp(b.endpoint()));
    endpoints
}

/// Deletes send no object data and take no upload slot.
async fn operation_upload_endpoints(operation: &ReplicationOperation) -> Vec<Arc<EndpointUploadSlots>> {
    match operation {
        ReplicationOperation::Object(object) => capped_upload_endpoints(&object.bucket, &object.admitted_target_arns()).await,
        ReplicationOperation::Delete(_) => Vec::new(),
    }
}

impl LaneOperation for ReplicationOperation {
    fn key(&self) -> ObjectKey {
        match self {
            Self::Object(object) => (object.bucket.clone(), object.name.clone()),
            Self::Delete(delete) => (delete.bucket.clone(), delete.delete_object.object_name.clone()),
        }
    }

    fn admission(&self) -> BoxFuture<'_, Admission> {
        Box::pin(async move {
            let endpoints = operation_upload_endpoints(self).await;
            match UploadClaims::try_new(&endpoints) {
                Some(claims) => Admission::Run(claims),
                None => Admission::Park(endpoints),
            }
        })
    }
}

#[cfg(test)]
fn process_replication_operation<S: ReplicationStorage>(
    operation: ReplicationOperation,
    stats: Arc<ReplicationStats>,
    storage: Arc<S>,
    in_flight: Arc<ReplicationInFlight>,
    mrf_save_tx: &Sender<MrfReplicateEntry>,
) -> BoxFuture<'_, ()> {
    Box::pin(async move {
        let claims = UploadClaims::default();
        process_replication_operation_with_retry(operation, claims, stats, storage, in_flight, mrf_save_tx, None).await;
    })
}

struct ObjectRetryDispositionContext<'a> {
    object: Box<ReplicateObjectInfo>,
    stats: Arc<ReplicationStats>,
    in_flight: Arc<ReplicationInFlight>,
    mrf_save_tx: &'a Sender<MrfReplicateEntry>,
    fast_retry: Option<&'a FastRetryContext>,
    backlog: ReplicationBacklogGuard,
    in_flight_guard: ReplicationInFlightGuard,
}

async fn handle_object_replication_disposition(
    disposition: ReplicationAttemptDisposition,
    pending_status_writeback: Option<PendingReplicationStatusWriteback>,
    mut ctx: ObjectRetryDispositionContext<'_>,
) {
    if let Some(pending) = pending_status_writeback {
        if let (Some(fast_retry), Some(retry_key)) = (ctx.fast_retry, ctx.in_flight_guard.key.as_ref()) {
            fast_retry.clear_attempts(retry_key);
        }
        clear_object_carried_writeback(&mut ctx.object);
        let mut entry = ctx.object.to_mrf_entry();
        entry.pending_replication_status_writeback = Some(pending);
        queue_mrf_save_entry(ctx.mrf_save_tx, entry, "object_status_writeback_retry").await;
        return;
    }
    let journal_reason = match disposition {
        ReplicationAttemptDisposition::Retry | ReplicationAttemptDisposition::LockBusy => Some("object_source_deferred"),
        ReplicationAttemptDisposition::PersistedTargetNeedsRetry => Some("object_target_retry"),
        ReplicationAttemptDisposition::Persisted | ReplicationAttemptDisposition::Superseded => None,
    };
    if let (Some(fast_retry), Some(retry_key)) = (ctx.fast_retry, ctx.in_flight_guard.key.as_ref()) {
        if matches!(
            disposition,
            ReplicationAttemptDisposition::Retry | ReplicationAttemptDisposition::LockBusy
        ) && let Some((delay, permit)) = fast_retry.try_reserve_retry(retry_key)
        {
            let retry_key = retry_key.clone();
            drop(ctx.in_flight_guard);
            drop(ctx.backlog);
            spawn_fast_object_retry(
                ctx.object,
                retry_key,
                ctx.stats,
                ctx.in_flight,
                ctx.mrf_save_tx.clone(),
                fast_retry.clone(),
                delay,
                permit,
            );
            return;
        }
        fast_retry.clear_attempts(retry_key);
    }

    if let Some(reason) = journal_reason {
        if disposition == ReplicationAttemptDisposition::PersistedTargetNeedsRetry {
            clear_object_carried_writeback(&mut ctx.object);
        }
        queue_mrf_save_entry(ctx.mrf_save_tx, ctx.object.to_mrf_entry(), reason).await;
    }
}

fn process_replication_operation_with_retry<'a, S: ReplicationStorage>(
    operation: ReplicationOperation,
    claims: UploadClaims,
    stats: Arc<ReplicationStats>,
    storage: Arc<S>,
    in_flight: Arc<ReplicationInFlight>,
    mrf_save_tx: &'a Sender<MrfReplicateEntry>,
    fast_retry: Option<&'a FastRetryContext>,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        match operation {
            ReplicationOperation::Object(obj_info) => {
                let backlog = ReplicationBacklogGuard::for_object(stats.clone(), obj_info.as_ref());
                let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), obj_info.as_ref());
                let (_, disposition, pending_status_writeback) =
                    replicate_object_with_claims(obj_info.as_ref(), storage, ReplicationAttemptOrigin::Live, claims).await;
                handle_object_replication_disposition(
                    disposition,
                    pending_status_writeback,
                    ObjectRetryDispositionContext {
                        object: obj_info,
                        stats,
                        in_flight,
                        mrf_save_tx,
                        fast_retry,
                        backlog,
                        in_flight_guard,
                    },
                )
                .await;
            }
            ReplicationOperation::Delete(del_info) => {
                let backlog = ReplicationBacklogGuard::for_delete(stats.clone(), del_info.as_ref());
                let mut in_flight_guard = ReplicationInFlightGuard::for_delete(in_flight.clone(), del_info.as_ref());
                let mut retry_key = ReplicationInFlightKey::retry_key_for_delete(del_info.as_ref());
                let is_version_purge =
                    super::replication_object_decision_boundary::is_version_delete_replication(&del_info.delete_object);
                // The delete request already succeeded, so a source lock that is
                // still held (a bulk delete keeps its key locks until the whole
                // batch commits) must not cost the replication: retry briefly in
                // memory when possible and journal it for MRF replay otherwise.
                let mut del_for_retry = *del_info;
                if let Ok(Some(held)) = replication_delete_retry::held_targets(&storage, &del_for_retry).await {
                    let remaining = replication_delete_retry::heal_targets_outside_journal(&del_for_retry, &held);
                    if remaining.is_empty() {
                        if let Some(pool) = runtime_sources::replication_pool() {
                            pool.notify_mrf_replay();
                        }
                        if let Some(fast_retry) = fast_retry {
                            fast_retry.clear_attempts(&retry_key);
                        }
                        return;
                    }
                    del_for_retry.heal_target_arns = remaining;
                    if !move_delete_claim(&del_for_retry, &mut retry_key, &mut in_flight_guard, &in_flight, fast_retry) {
                        return;
                    }
                }
                let retry_entry = del_for_retry.to_mrf_entry();
                if replicate_delete_attempt(&del_for_retry, storage, true).await == DeleteReplicationAttempt::SourceDeferred {
                    if is_version_purge {
                        // Always journal version purges immediately for crash durability.
                        queue_mrf_save_entry(mrf_save_tx, retry_entry.clone(), "delete_source_deferred").await;
                    }
                    if let Some(fast_retry) = fast_retry
                        && let Some((delay, permit)) = fast_retry.try_reserve_retry(&retry_key)
                    {
                        drop(in_flight_guard);
                        drop(backlog);
                        spawn_fast_delete_retry(
                            del_for_retry,
                            retry_entry,
                            retry_key,
                            is_version_purge,
                            stats,
                            in_flight,
                            mrf_save_tx.clone(),
                            fast_retry.clone(),
                            delay,
                            permit,
                        );
                    } else {
                        if let Some(fast_retry) = fast_retry {
                            fast_retry.clear_attempts(&retry_key);
                        }
                        if !is_version_purge {
                            queue_mrf_save_entry(mrf_save_tx, retry_entry, "delete_source_deferred").await;
                        }
                    }
                } else if let Some(fast_retry) = fast_retry {
                    fast_retry.clear_attempts(&retry_key);
                }
            }
        }
    })
}

/// Moves a delete's in-flight claim and fast-retry count to `narrowed`, the
/// same delete cut down to the targets the journal does not hold.
///
/// The old key would otherwise keep its retry count forever, and the in-flight
/// set would not stop a heal queued for the narrowed targets from driving
/// them alongside this worker. Returns false when another worker already
/// drives exactly these targets: the delete is theirs.
fn move_delete_claim(
    narrowed: &DeletedObjectReplicationInfo,
    retry_key: &mut ReplicationInFlightKey,
    in_flight_guard: &mut ReplicationInFlightGuard,
    in_flight: &Arc<ReplicationInFlight>,
    fast_retry: Option<&FastRetryContext>,
) -> bool {
    let narrowed_key = ReplicationInFlightKey::retry_key_for_delete(narrowed);
    if narrowed_key == *retry_key {
        return true;
    }
    if let Some(fast_retry) = fast_retry {
        fast_retry.clear_attempts(retry_key);
    }
    *retry_key = narrowed_key;
    if !in_flight.try_begin_delete(narrowed) {
        return false;
    }
    // Replacing the guard releases the old claim.
    *in_flight_guard = ReplicationInFlightGuard::for_delete(in_flight.clone(), narrowed);
    true
}

fn queue_mrf_save_entry<'a>(
    tx: &'a Sender<MrfReplicateEntry>,
    entry: MrfReplicateEntry,
    queue_type: &'static str,
) -> BoxFuture<'a, ReplicationQueueAdmission> {
    Box::pin(async move {
        let Err(error) = tx.send(entry).await else {
            return ReplicationQueueAdmission::Queued;
        };
        let entry = error.0;

        warn!(
            event = EVENT_REPLICATION_MRF_QUEUE_UNAVAILABLE,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION,
            bucket = %entry.bucket,
            object = %entry.object,
            queue_type = queue_type,
            "MRF save channel unavailable — replication failure entry could not be persisted for retry"
        );
        observe_mrf_missed(&entry.bucket);
        ReplicationQueueAdmission::Missed
    })
}

fn quarantine_mrf_file<'a, S: ReplicationStorage>(storage: &'a Arc<S>, data: &'a [u8]) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let quarantine_file = format!("{MRF_CORRUPT_FILE_PREFIX}.{}.bin", OffsetDateTime::now_utc().unix_timestamp_nanos());
        let payload = data.to_vec();
        let mut retry_delay = MRF_RETRY_INITIAL_DELAY;
        loop {
            match ReplicationConfigStore::save(storage.clone(), &quarantine_file, payload.clone()).await {
                Ok(()) => {
                    warn!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        file = %quarantine_file,
                        "Quarantined corrupt MRF recovery file"
                    );
                    break;
                }
                Err(error) => warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    file = %quarantine_file,
                    error = %error,
                    "Failed to quarantine corrupt MRF recovery file; retrying without overwriting it"
                ),
            }
            tokio::time::sleep(retry_delay).await;
            retry_delay = retry_delay.saturating_mul(2).min(MRF_RETRY_MAX_DELAY);
        }

        // Clear the active path only if it still contains the bytes that were
        // quarantined. The write lock closes the read/clear race with another node
        // replacing the active generation while this node retries quarantine.
        retry_delay = MRF_RETRY_INITIAL_DELAY;
        loop {
            let lock = match storage
                .new_ns_lock(
                    ReplicationMetadataStore::rustfs_meta_bucket(),
                    ReplicationMetadataStore::MRF_REPLICATION_FILE,
                )
                .await
            {
                Ok(lock) => lock,
                Err(error) => {
                    warn!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        error = %error,
                        "Failed to acquire the MRF recovery lock before clearing quarantine source; retrying"
                    );
                    tokio::time::sleep(retry_delay).await;
                    retry_delay = retry_delay.saturating_mul(2).min(MRF_RETRY_MAX_DELAY);
                    continue;
                }
            };
            let guard = match WriteCommitGuard::acquire(&lock, ReplicationLockTiming::acquire_timeout()).await {
                Ok(guard) => guard,
                Err(error) => {
                    warn!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        error = %error,
                        "Failed to acquire the MRF recovery lock before clearing quarantine source; retrying"
                    );
                    tokio::time::sleep(retry_delay).await;
                    retry_delay = retry_delay.saturating_mul(2).min(MRF_RETRY_MAX_DELAY);
                    continue;
                }
            };
            match ReplicationConfigStore::read_no_lock_with_metadata_preserve_empty(
                storage.clone(),
                ReplicationMetadataStore::MRF_REPLICATION_FILE,
            )
            .await
            {
                Err(EcstoreError::ConfigNotFound) => return,
                Ok((current, _)) if current != data => return,
                Ok((_, object_info)) => {
                    let Some(preconditions) = mrf_journal_preconditions(object_info.etag.as_deref(), true) else {
                        warn!(
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            "Cannot clear the corrupt MRF recovery path without an ETag; retrying"
                        );
                        drop(guard);
                        tokio::time::sleep(retry_delay).await;
                        retry_delay = retry_delay.saturating_mul(2).min(MRF_RETRY_MAX_DELAY);
                        continue;
                    };
                    if let Err(error) = ensure_mrf_journal_lock_held(guard.is_lock_lost()) {
                        warn!(
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            error = %error,
                            "MRF journal lock was lost before clearing the corrupt recovery path; retrying"
                        );
                        drop(guard);
                        tokio::time::sleep(retry_delay).await;
                        retry_delay = retry_delay.saturating_mul(2).min(MRF_RETRY_MAX_DELAY);
                        continue;
                    }
                    match ReplicationConfigStore::save_conditional_no_lock(
                        storage.clone(),
                        ReplicationMetadataStore::MRF_REPLICATION_FILE,
                        Vec::new(),
                        preconditions,
                        &guard,
                    )
                    .await
                    {
                        Ok(()) => return,
                        Err(error) => warn!(
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REPLICATION,
                            error = %error,
                            "Failed to clear the corrupt MRF recovery path after quarantine; retrying"
                        ),
                    }
                }
                Err(error) => warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %error,
                    "Failed to verify the corrupt MRF recovery path before clearing; retrying"
                ),
            }
            drop(guard);
            tokio::time::sleep(retry_delay).await;
            retry_delay = retry_delay.saturating_mul(2).min(MRF_RETRY_MAX_DELAY);
        }
    })
}

fn should_retry_mrf_source_lookup(error: &EcstoreError) -> bool {
    !is_err_object_not_found(error) && !is_err_version_not_found(error)
}

fn dec_mrf_entries(stats: &ReplicationStats, entries: &[MrfReplicateEntry]) {
    for entry in entries {
        stats.dec_q(&entry.bucket, entry.size, matches!(entry.op, MrfOpKind::Delete), ReplicationType::Heal);
        stats.dec_target_q(&entry.bucket, &entry.target_arns, entry.size);
    }
}

/// Appends `entries` to the MRF persistence file.
/// Returns the committed backlog and flush duration on success; on failure logs
/// the error and returns `None`.
/// Callers must NOT clear their in-memory buffer on `None` so the next tick
/// can retry — otherwise a transient storage error permanently drops the batch.
fn flush_mrf_to_disk<'a, S: ReplicationStorage>(
    entries: &'a [MrfReplicateEntry],
    storage: &'a Arc<S>,
    pending_payload: &'a mut Option<PendingMrfAppend>,
) -> BoxFuture<'a, Option<MrfAppendResult>> {
    Box::pin(async move { append_mrf_entries_to_disk(entries, storage, pending_payload, &[]).await })
}

fn recover_corrupt_mrf_generation<'a, S: ReplicationStorage>(
    corrupt_generation: &'a [u8],
    entries: &'a [MrfReplicateEntry],
    preconditions: Option<HTTPPreconditions>,
    storage: &'a Arc<S>,
    guard: &'a WriteCommitGuard,
    pending_payload: &'a mut Option<PendingMrfAppend>,
    started: Instant,
) -> BoxFuture<'a, Option<MrfAppendResult>> {
    Box::pin(async move {
        let quarantine_file = format!("{MRF_CORRUPT_FILE_PREFIX}.{}.bin", OffsetDateTime::now_utc().unix_timestamp_nanos());
        if let Err(error) = ReplicationConfigStore::save(storage.clone(), &quarantine_file, corrupt_generation.to_vec()).await {
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                file = %quarantine_file,
                error = %error,
                "Failed to quarantine a corrupt active MRF generation before rebuilding it"
            );
            return None;
        }

        let data = match encode_mrf_file(entries) {
            Ok(data) => data,
            Err(error) => {
                observe_mrf_flush_failure(0);
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    count = entries.len(),
                    error = %error,
                    "Failed to rebuild the active MRF generation after quarantining corruption"
                );
                return None;
            }
        };
        *pending_payload = Some(PendingMrfAppend {
            digest: mrf_payload_digest(&data),
            entry_count: entries.len(),
        });
        let Some(preconditions) = preconditions else {
            observe_mrf_flush_failure(duration_millis_u64(started.elapsed()));
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                count = entries.len(),
                "Failed to rebuild the active MRF generation because its ETag is unavailable"
            );
            return None;
        };
        if let Err(error) = ensure_mrf_journal_lock_held(guard.is_lock_lost()) {
            observe_mrf_flush_failure(duration_millis_u64(started.elapsed()));
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                count = entries.len(),
                error = %error,
                "Failed to replace the active MRF generation after losing its namespace lock"
            );
            return None;
        }
        if let Err(error) = ReplicationConfigStore::save_conditional_no_lock(
            storage.clone(),
            ReplicationMetadataStore::MRF_REPLICATION_FILE,
            data,
            preconditions,
            guard,
        )
        .await
        {
            observe_mrf_flush_failure(duration_millis_u64(started.elapsed()));
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                count = entries.len(),
                error = %error,
                "Failed to replace the active MRF generation after quarantining corruption"
            );
            return None;
        }
        Some(MrfAppendResult {
            duration_millis: duration_millis_u64(started.elapsed()),
            backlog: durable_mrf_backlog_summary_from_entries(entries),
        })
    })
}

fn append_mrf_entries_to_disk<'a, S: ReplicationStorage>(
    entries_to_append: &'a [MrfReplicateEntry],
    storage: &'a Arc<S>,
    pending_payload: &'a mut Option<PendingMrfAppend>,
    known_pending: &'a [MrfReplicateEntry],
) -> BoxFuture<'a, Option<MrfAppendResult>> {
    Box::pin(async move {
        if entries_to_append.is_empty() {
            return None;
        }
        let started = Instant::now();
        let lock = match storage
            .new_ns_lock(
                ReplicationMetadataStore::rustfs_meta_bucket(),
                ReplicationMetadataStore::MRF_REPLICATION_FILE,
            )
            .await
        {
            Ok(lock) => lock,
            Err(error) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %error,
                    "Failed to acquire the MRF lock before appending entries"
                );
                return None;
            }
        };
        let guard = match WriteCommitGuard::acquire(&lock, ReplicationLockTiming::acquire_timeout()).await {
            Ok(guard) => guard,
            Err(error) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %error,
                    "Failed to acquire the MRF write lock before appending entries"
                );
                return None;
            }
        };

        let (current, current_etag, current_exists) = match ReplicationConfigStore::read_no_lock_with_metadata_preserve_empty(
            storage.clone(),
            ReplicationMetadataStore::MRF_REPLICATION_FILE,
        )
        .await
        {
            Ok((data, object_info)) => (data, object_info.etag, true),
            Err(EcstoreError::ConfigNotFound) => (Vec::new(), None, false),
            Err(error) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %error,
                    "Failed to read MRF backlog before appending entries"
                );
                return None;
            }
        };

        let mut entries = match decode_mrf_file(&current) {
            Ok(entries) => entries,
            Err(_) if current.is_empty() => Vec::new(),
            Err(error) => {
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    error = %error,
                    "Failed to decode MRF backlog before appending entries"
                );
                let mut recovery_entries = Vec::with_capacity(known_pending.len().saturating_add(entries_to_append.len()));
                recovery_entries.extend_from_slice(known_pending);
                recovery_entries.extend_from_slice(entries_to_append);
                return recover_corrupt_mrf_generation(
                    &current,
                    &recovery_entries,
                    mrf_journal_preconditions(current_etag.as_deref(), current_exists),
                    storage,
                    &guard,
                    pending_payload,
                    started,
                )
                .await;
            }
        };
        if let Some(pending) = pending_payload.as_ref()
            && entries.len() >= pending.entry_count
        {
            match encode_mrf_file(&entries[..pending.entry_count]) {
                Ok(prefix) if mrf_payload_digest(&prefix) == pending.digest => {
                    return Some(MrfAppendResult {
                        duration_millis: duration_millis_u64(started.elapsed()),
                        backlog: durable_mrf_backlog_summary_from_entries(&entries),
                    });
                }
                Ok(_) => {}
                Err(error) => {
                    observe_mrf_flush_failure(0);
                    warn!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        error = %error,
                        "Failed to verify an MRF append after an ambiguous save error"
                    );
                    return None;
                }
            }
        }
        entries.extend_from_slice(entries_to_append);
        let data = match encode_mrf_file(&entries) {
            Ok(data) => data,
            Err(error) => {
                observe_mrf_flush_failure(0);
                warn!(
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    count = entries.len(),
                    error = %error,
                    "Failed to encode MRF entries for disk append"
                );
                return None;
            }
        };
        *pending_payload = Some(PendingMrfAppend {
            digest: mrf_payload_digest(&data),
            entry_count: entries.len(),
        });
        let Some(preconditions) = mrf_journal_preconditions(current_etag.as_deref(), current_exists) else {
            let duration_millis = duration_millis_u64(started.elapsed());
            observe_mrf_flush_failure(duration_millis);
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                count = entries.len(),
                "Failed to append MRF entries because the current generation has no ETag"
            );
            return None;
        };
        if let Err(error) = ensure_mrf_journal_lock_held(guard.is_lock_lost()) {
            let duration_millis = duration_millis_u64(started.elapsed());
            observe_mrf_flush_failure(duration_millis);
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                count = entries.len(),
                error = %error,
                "Failed to append MRF entries after losing the namespace lock"
            );
            return None;
        }
        if let Err(error) = ReplicationConfigStore::save_conditional_no_lock(
            storage.clone(),
            ReplicationMetadataStore::MRF_REPLICATION_FILE,
            data,
            preconditions,
            &guard,
        )
        .await
        {
            let duration_millis = duration_millis_u64(started.elapsed());
            observe_mrf_flush_failure(duration_millis);
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                count = entries.len(),
                error = %error,
                "Failed to append MRF entries to disk"
            );
            return None;
        }
        Some(MrfAppendResult {
            duration_millis: duration_millis_u64(started.elapsed()),
            backlog: durable_mrf_backlog_summary_from_entries(&entries),
        })
    })
}

fn duration_millis_u64(duration: std::time::Duration) -> u64 {
    u64::try_from(duration.as_millis()).unwrap_or(u64::MAX)
}

fn is_permanent_resync_metadata_error(error: &EcstoreError) -> bool {
    match error {
        EcstoreError::CorruptedFormat
        | EcstoreError::CorruptedBackend
        | EcstoreError::FileCorrupt
        | EcstoreError::BucketNameInvalid(_)
        | EcstoreError::InvalidArgument(_, _, _) => true,
        EcstoreError::Io(io_err) => matches!(
            io_err.kind(),
            std::io::ErrorKind::InvalidData | std::io::ErrorKind::InvalidInput | std::io::ErrorKind::UnexpectedEof
        ),
        _ => false,
    }
}

/// Replay durable force-delete intents from `config/replication/force-delete.bin`,
/// retrying with bounded exponential backoff on transient storage read errors so a
/// startup glitch never silently abandons remote orphan cleanups.
async fn run_force_delete_replay_with_retry<S, ScheduleFn>(
    storage: Arc<S>,
    cancel: CancellationToken,
    initial_backoff: Duration,
    max_backoff: Duration,
    mut schedule: ScheduleFn,
) -> usize
where
    S: ReplicationObjectIO,
    ScheduleFn: FnMut(DeletedObjectReplicationInfo) -> BoxFuture<'static, ()>,
{
    let mut backoff = initial_backoff.max(Duration::from_millis(1));
    let max_backoff = max_backoff.max(backoff);
    let mut attempts: u32 = 0;
    let mut last_error: Option<String> = None;

    let data = loop {
        if cancel.is_cancelled() {
            return 0;
        }
        match ReplicationConfigStore::read(storage.clone(), ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE).await {
            Ok(data) => break data,
            Err(EcstoreError::ConfigNotFound | EcstoreError::FileNotFound | EcstoreError::VolumeNotFound) => return 0,
            Err(error) => {
                attempts = attempts.saturating_add(1);
                let err_text = error.to_string();
                if last_error.as_deref() != Some(err_text.as_str()) {
                    warn!(
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_REPLICATION,
                        attempts,
                        error = %error,
                        "Failed to load durable force-delete intents; retrying with backoff"
                    );
                    last_error = Some(err_text);
                }
                tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return 0,
                    _ = tokio::time::sleep(backoff) => {}
                }
                backoff = backoff.saturating_mul(2).min(max_backoff);
            }
        }
    };

    let entries = match decode_mrf_file(&data) {
        Ok(entries) => entries,
        Err(error) => {
            warn!(
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                error = %error,
                "Failed to decode durable force-delete intents"
            );
            return 0;
        }
    };

    let mut replayed = 0usize;
    for entry in entries {
        if !should_replay_force_delete_intent(&entry) {
            continue;
        }
        let Some(operation_id) = entry.force_delete_id else {
            continue;
        };
        schedule(DeletedObjectReplicationInfo {
            delete_object: ReplicationDeletedObject {
                object_name: entry.object,
                force_delete: true,
                force_delete_id: Some(operation_id),
                force_delete_target_arns: entry.target_arns,
                force_delete_generation: entry.force_delete_generation,
                ..Default::default()
            },
            bucket: entry.bucket,
            op_type: ReplicationType::Heal,
            event_type: REPLICATE_HEAL_DELETE.to_string(),
            ..Default::default()
        })
        .await;
        replayed = replayed.saturating_add(1);
    }

    if attempts > 0 {
        info!(
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REPLICATION,
            attempts,
            replayed,
            "Durable force-delete intents recovered after startup read retry"
        );
    }

    replayed
}

// Retain counters and a failure indicator, never a raw object key or backend error.
fn batch_result(arn: &str, previous: &TargetReplicationResyncStatus) -> BucketReplicationResyncStatus {
    let mut history = BucketReplicationResyncStatus::new();
    let mut result = previous.clone();
    result.object.clear();
    result.error = result.error.map(|_| "REPLICATION_FAILED".to_owned());
    history.targets_map.insert(arn.to_owned(), result);
    history
}

/// Load bucket resync metadata from disk
pub(super) fn load_bucket_resync_metadata<S: ReplicationObjectIO>(
    bucket: &str,
    obj_api: Arc<S>,
) -> BoxFuture<'_, Result<BucketReplicationResyncStatus, EcstoreError>> {
    Box::pin(async move {
        let mut brs = BucketReplicationResyncStatus::new();

        let resync_file_path = ReplicationMetadataStore::bucket_resync_file_path(bucket);

        let data = match ReplicationConfigStore::read_limited(obj_api, &resync_file_path, RESYNC_FILE_MAX_BYTES).await {
            Ok(data) => data,
            Err(EcstoreError::ConfigNotFound) => return Ok(brs),
            Err(err) => return Err(err),
        };

        if data.is_empty() {
            // Seems to be empty
            return Ok(brs);
        }

        brs = decode_resync_file(&data)?;

        Ok(brs)
    })
}

// Define a trait object type for the replication pool
pub type DynReplicationPool = dyn ReplicationPoolTrait + Send + Sync;

/// Trait that abstracts the replication pool operations
#[async_trait::async_trait]
pub trait ReplicationPoolTrait: std::fmt::Debug {
    fn active_workers(&self) -> i32;
    fn active_mrf_workers(&self) -> i32;
    fn active_lrg_workers(&self) -> i32;
    async fn queue_replica_task(&self, ri: ReplicateObjectInfo) -> ReplicationQueueAdmission;
    async fn queue_replica_delete_task(&self, ri: DeletedObjectReplicationInfo) -> ReplicationQueueAdmission;
    async fn queue_replica_delete_batch(&self, deletes: &[DeletedObjectReplicationInfo]) -> ReplicationBatchAdmission;
    /// Persist one entry straight to the durable MRF journal, bypassing the
    /// live worker queues. For failures whose source state is already gone —
    /// e.g. exhausted delete-marker purges — where only a startup replay can
    /// retry, and live re-dispatch would loop unboundedly against a down
    /// target.
    async fn persist_mrf_entry(&self, entry: MrfReplicateEntry) -> ReplicationQueueAdmission;
    /// Wakes the runtime MRF journal replay loop promptly (e.g., when a
    /// replication target transitions from offline back to online).
    fn notify_mrf_replay(&self) {}
    async fn resize(&self, priority: ReplicationPriority, max_workers: usize, max_l_workers: usize);
    async fn get_bucket_resync_status(&self, bucket: &str) -> Result<BucketReplicationResyncStatus, EcstoreError>;
    async fn read_durable_bucket_resync_status(&self, bucket: &str) -> Result<BucketReplicationResyncStatus, EcstoreError>;
    async fn cancel_bucket_resync(&self, opts: ResyncOpts) -> Result<(), EcstoreError>;
    /// Cancel only a matching, still active durable run. A different or terminal run is left untouched.
    async fn cancel_bucket_resync_run(
        self: Arc<Self>,
        _opts: ResyncOpts,
        _started: OffsetDateTime,
    ) -> Result<bool, EcstoreError> {
        Err(EcstoreError::other("conditional resync cancellation is unavailable"))
    }
    async fn read_batch_result(&self, _opts: &ResyncOpts) -> Result<BucketReplicationResyncStatus, EcstoreError> {
        Err(EcstoreError::other("batch result storage is unavailable"))
    }
    async fn cancel_bucket_resync_for_removed_target(
        self: Arc<Self>,
        bucket: &str,
        arn: &str,
    ) -> Result<Option<ResyncOpts>, EcstoreError>;
    async fn admit_bucket_resync(self: Arc<Self>, opts: ResyncOpts) -> Result<bool, EcstoreError>;
    async fn activate_bucket_resync(self: Arc<Self>, opts: ResyncOpts, recovering: bool) -> Result<(), EcstoreError>;
    async fn start_bucket_resync(self: Arc<Self>, opts: ResyncOpts) -> Result<(), EcstoreError>;
    async fn init_resync(
        self: Arc<Self>,
        cancellation_token: CancellationToken,
        buckets: Vec<String>,
    ) -> Result<(), EcstoreError>;
}

// Implement the trait for ReplicationPool
#[async_trait::async_trait]
impl<S: ReplicationStorage> ReplicationPoolTrait for ReplicationPool<S> {
    fn active_workers(&self) -> i32 {
        ReplicationPool::<S>::active_workers(self)
    }

    fn active_mrf_workers(&self) -> i32 {
        ReplicationPool::<S>::active_mrf_workers(self)
    }

    fn active_lrg_workers(&self) -> i32 {
        ReplicationPool::<S>::active_lrg_workers(self)
    }

    async fn queue_replica_task(&self, ri: ReplicateObjectInfo) -> ReplicationQueueAdmission {
        self.queue_replica_task(ri).await
    }

    async fn queue_replica_delete_task(&self, ri: DeletedObjectReplicationInfo) -> ReplicationQueueAdmission {
        self.queue_replica_delete_task(ri).await
    }

    async fn queue_replica_delete_batch(&self, deletes: &[DeletedObjectReplicationInfo]) -> ReplicationBatchAdmission {
        self.queue_replica_delete_batch(deletes).await
    }

    async fn persist_mrf_entry(&self, entry: MrfReplicateEntry) -> ReplicationQueueAdmission {
        self.queue_mrf_save_admission(entry, "delete_marker_purge").await
    }

    fn notify_mrf_replay(&self) {
        self.mrf_replay_notify.notify_one();
    }

    async fn resize(&self, priority: ReplicationPriority, max_workers: usize, max_l_workers: usize) {
        self.resize(priority, max_workers, max_l_workers).await;
    }

    async fn get_bucket_resync_status(&self, bucket: &str) -> Result<BucketReplicationResyncStatus, EcstoreError> {
        self.get_bucket_resync_status(bucket).await
    }

    async fn read_durable_bucket_resync_status(&self, bucket: &str) -> Result<BucketReplicationResyncStatus, EcstoreError> {
        self.read_durable_bucket_resync_status(bucket).await
    }

    async fn cancel_bucket_resync(&self, opts: ResyncOpts) -> Result<(), EcstoreError> {
        self.cancel_bucket_resync(opts).await
    }

    async fn cancel_bucket_resync_run(self: Arc<Self>, opts: ResyncOpts, started: OffsetDateTime) -> Result<bool, EcstoreError> {
        Ok(self
            .cancel_target_resync(&opts.bucket, &opts.arn, Some((opts.clone(), started)))
            .await?
            .is_some())
    }

    async fn read_batch_result(&self, opts: &ResyncOpts) -> Result<BucketReplicationResyncStatus, EcstoreError> {
        let path = ReplicationMetadataStore::batch_result_path(&opts.bucket, &opts.resync_id, opts.resync_before)
            .ok_or_else(|| EcstoreError::other("invalid batch result identity"))?;
        match ReplicationConfigStore::read_limited(self.storage.clone(), &path, RESYNC_FILE_MAX_BYTES).await {
            Ok(bytes) => decode_resync_file(&bytes),
            Err(EcstoreError::ConfigNotFound) => Ok(BucketReplicationResyncStatus::new()),
            Err(error) => Err(error),
        }
    }

    async fn cancel_bucket_resync_for_removed_target(
        self: Arc<Self>,
        bucket: &str,
        arn: &str,
    ) -> Result<Option<ResyncOpts>, EcstoreError> {
        ReplicationPool::<S>::cancel_bucket_resync_for_removed_target(self, bucket, arn).await
    }

    async fn admit_bucket_resync(self: Arc<Self>, opts: ResyncOpts) -> Result<bool, EcstoreError> {
        self.admit_bucket_resync(opts).await
    }

    async fn activate_bucket_resync(self: Arc<Self>, opts: ResyncOpts, recovering: bool) -> Result<(), EcstoreError> {
        self.activate_bucket_resync(opts, recovering).await
    }

    async fn start_bucket_resync(self: Arc<Self>, opts: ResyncOpts) -> Result<(), EcstoreError> {
        self.start_bucket_resync(opts).await
    }

    async fn init_resync(
        self: Arc<Self>,
        cancellation_token: CancellationToken,
        buckets: Vec<String>,
    ) -> Result<(), EcstoreError> {
        self.init_resync_internal(cancellation_token, buckets).await
    }
}

/// Initializes background replication with the given options.
///
/// Phase 5 (backlog#939): the replication stats/pool moved into the per-instance
/// `InstanceContext`; this owner initializes the current instance's cells
/// (lazily, once — single-instance behavior is unchanged).
pub fn init_background_replication<S: ReplicationStorage>(storage: Arc<S>) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let ctx = crate::runtime::global::current_ctx();

        let stats = ctx
            .replication_stats_cell()
            .get_or_init(|| async {
                let stats = Arc::new(ReplicationStats::new());
                stats.start_background_tasks().await;
                stats
            })
            .await;

        let _pool = ctx
            .replication_pool_cell()
            .get_or_init(|| async {
                let pool = ReplicationPool::new(ReplicationPoolOpts::default(), stats.clone(), storage).await;
                pool as Arc<DynReplicationPool>
            })
            .await;

        assert!(runtime_sources::replication_runtime_initialized());
    })
}

pub fn get_global_replication_pool() -> Option<Arc<DynReplicationPool>> {
    runtime_sources::replication_pool()
}

pub fn get_global_replication_stats() -> Option<Arc<ReplicationStats>> {
    runtime_sources::replication_stats()
}

pub(crate) fn journal_pending_status_writeback(
    object: &ReplicateObjectInfo,
    pending: &PendingReplicationStatusWriteback,
) -> BoxFuture<'static, ReplicationQueueAdmission> {
    let mut entry = object.to_mrf_entry();
    entry.pending_replication_status_writeback = Some(pending.clone());
    Box::pin(async move {
        let Some(pool) = runtime_sources::replication_pool() else {
            return ReplicationQueueAdmission::Missed;
        };
        let admission = pool.persist_mrf_entry(entry).await;
        if admission == ReplicationQueueAdmission::Queued {
            pool.notify_mrf_replay();
        }
        admission
    })
}

/// The entry for the work of an attempt that no queue worker will repeat: when
/// the attempt cannot tell what the version records, or the version does not
/// record a target that needs another attempt. Any other such target is found
/// by the scanner, by its status.
pub(crate) fn unrecorded_targets_entry(
    object: &ReplicateObjectInfo,
    state: &ReplicationState,
    disposition: ReplicationAttemptDisposition,
    pending: Option<&PendingReplicationStatusWriteback>,
) -> Option<MrfReplicateEntry> {
    // A pending result is journaled itself. A busy version has no result yet,
    // and one with a corrupt generation would fail every replay.
    if pending.is_some() || object.replication_generation.invalid {
        return None;
    }
    let unrecorded = match disposition {
        // The state is the one the task was queued with, or the last one
        // read; neither tells what the version records now.
        ReplicationAttemptDisposition::Retry => true,
        ReplicationAttemptDisposition::PersistedTargetNeedsRetry => object
            .admitted_target_arns()
            .iter()
            .any(|arn| !state.targets.contains_key(arn)),
        ReplicationAttemptDisposition::Persisted
        | ReplicationAttemptDisposition::Superseded
        | ReplicationAttemptDisposition::LockBusy => false,
    };
    unrecorded.then(|| object.to_mrf_entry())
}

/// Journal that entry; see [`unrecorded_targets_entry`].
pub(crate) fn journal_unrecorded_targets(
    object: &ReplicateObjectInfo,
    state: &ReplicationState,
    disposition: ReplicationAttemptDisposition,
    pending: Option<&PendingReplicationStatusWriteback>,
) -> BoxFuture<'static, ()> {
    let entry = unrecorded_targets_entry(object, state, disposition, pending);
    Box::pin(async move {
        if let Some(entry) = entry
            && let Some(pool) = runtime_sources::replication_pool()
            && pool.persist_mrf_entry(entry).await == ReplicationQueueAdmission::Queued
        {
            pool.notify_mrf_replay();
        }
    })
}

fn apply_sync_replication_continuation(
    async_oi: &mut ObjectInfo,
    synchronous_target_arns: &[String],
    state: &ReplicationState,
    disposition: ReplicationAttemptDisposition,
    pending: Option<&PendingReplicationStatusWriteback>,
) -> HashMap<String, ReplicationStatusType> {
    async_oi.version_purge_status_internal = state.version_purge_status_internal.clone();
    if pending.is_some() {
        // The synchronous state is not durable yet. Carry only its target
        // statuses as writeback values; keep the async request's prior state
        // durable so its compare-and-set does not expect an unpersisted sync
        // state.
        let mut carried = HashMap::new();
        for arn in synchronous_target_arns {
            if let Some(status) = state.targets.get(arn) {
                carried.insert(arn.clone(), status.clone());
            }
        }
        return carried;
    }
    if matches!(
        disposition,
        ReplicationAttemptDisposition::Persisted | ReplicationAttemptDisposition::PersistedTargetNeedsRetry
    ) {
        async_oi.replication_status_internal = state.replication_status_internal.clone();
    }
    HashMap::new()
}

pub(crate) fn schedule_replication<S: ReplicationStorage>(
    oi: ObjectInfo,
    o: Arc<S>,
    dsc: ReplicateDecision,
    op_type: ReplicationType,
    notification_bucket_incarnation: Option<uuid::Uuid>,
) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let (synchronous, asynchronous) = dsc.partition_by_sync();
        let synchronous_target_arns = synchronous.replicate_target_arns();
        let mut async_oi = oi;
        let mut pending_status_writeback = None;
        let mut carried_target_statuses = HashMap::new();

        if synchronous.replicate_any() {
            let ri =
                replicate_object_info_from_object_info(async_oi.clone(), synchronous, op_type, notification_bucket_incarnation)
                    .await;
            let (state, disposition, pending) =
                replicate_object_with_outcome(&ri, o.clone(), ReplicationAttemptOrigin::Live).await;
            journal_unrecorded_targets(&ri, &state, disposition, pending.as_ref()).await;
            if let Some(pending) = pending.as_ref()
                && journal_pending_status_writeback(&ri, pending).await != ReplicationQueueAdmission::Queued
            {
                let _ = persist_pending_replication_status_writeback(
                    &ri.bucket,
                    &ri.name,
                    ri.version_id,
                    ri.op_type,
                    pending,
                    o.clone(),
                    &async_oi,
                )
                .await;
            }
            carried_target_statuses = apply_sync_replication_continuation(
                &mut async_oi,
                &synchronous_target_arns,
                &state,
                disposition,
                pending.as_ref(),
            );
            pending_status_writeback = pending;
        }

        if asynchronous.replicate_any()
            && let Some(pool) = runtime_sources::replication_pool()
        {
            let ri = build_async_replication_info(
                async_oi,
                asynchronous,
                op_type,
                notification_bucket_incarnation,
                pending_status_writeback.as_ref(),
                carried_target_statuses,
            )
            .await;
            let _ = pool.queue_replica_task(ri).await;
        }
    })
}

pub(super) async fn build_async_replication_info(
    async_oi: ObjectInfo,
    asynchronous: ReplicateDecision,
    op_type: ReplicationType,
    notification_bucket_incarnation: Option<uuid::Uuid>,
    pending_status_writeback: Option<&PendingReplicationStatusWriteback>,
    carried_target_statuses: HashMap<String, ReplicationStatusType>,
) -> ReplicateObjectInfo {
    let mut ri = replicate_object_info_from_object_info(async_oi, asynchronous, op_type, notification_bucket_incarnation).await;
    ri.carried_target_statuses = carried_target_statuses;
    if let Some(pending) = pending_status_writeback {
        // Every status the source recorded, not only those of the carried
        // targets: the carried generation covers that whole set.
        ri.carried_expected_target_statuses = pending.expected_target_statuses.clone();
        ri.carried_target_version_ledger = pending.target_version_ledger.clone();
        ri.carried_resync_stamps = pending.resync_stamps.clone();
        ri.carried_expired_retention_rejections = pending.expired_retention_rejections.clone();
        ri.carried_expected_resync_stamps = pending.expected_resync_stamps.clone();
        ri.carried_expected_target_version_ledger = pending.expected_target_version_ledger.clone();
        ri.carried_expected_expired_retention_rejections = pending.expected_expired_retention_rejections.clone();
    }
    ri
}

pub(super) async fn replicate_object_info_from_object_info(
    oi: ObjectInfo,
    mut dsc: ReplicateDecision,
    op_type: ReplicationType,
    notification_bucket_incarnation: Option<uuid::Uuid>,
) -> ReplicateObjectInfo {
    let mut rstate = oi.replication_state();
    super::replication_resyncer::filter_expired_retention_retries(&oi, &rstate.targets, &mut dsc, None).await;
    let target_statuses = rstate.targets.clone();
    let target_purge_statuses = rstate.purge_targets.clone();
    let replication_generation = oi.replication_generation_snapshot();
    let tm = replication_generation
        .timestamp
        .as_deref()
        .map(|value| OffsetDateTime::parse(value, &Rfc3339).unwrap_or(OffsetDateTime::UNIX_EPOCH));
    rstate.replicate_decision_str = dsc.to_string();
    let asz = oi.get_actual_size_or_physical();
    let ssec = replication_object_is_ssec_encrypted(&oi.user_defined);
    let checksum = if ssec { oi.checksum.clone() } else { None };
    let (baseline_target_version_ledger, baseline_expired_retention_rejections) =
        super::replication_resyncer::replication_writeback_baselines(&oi.user_defined);

    ReplicateObjectInfo {
        notification_bucket_incarnation,
        name: oi.name,
        size: oi.size,
        actual_size: asz,
        bucket: oi.bucket,
        version_id: oi.version_id,
        etag: oi.etag,
        mod_time: oi.mod_time,
        replication_status: oi.replication_status,
        replication_status_internal: oi.replication_status_internal,
        delete_marker: oi.delete_marker,
        version_purge_status_internal: oi.version_purge_status_internal,
        version_purge_status: oi.version_purge_status,

        replication_state: Some(rstate),
        op_type,
        dsc,
        target_statuses: target_statuses.clone(),
        target_purge_statuses,
        replication_timestamp: tm,
        replication_generation,
        baseline_target_statuses: Some(target_statuses),
        baseline_target_version_ledger,
        baseline_expired_retention_rejections,
        user_tags: (*oi.user_tags).clone(),
        checksum,
        retry_count: 0,
        event_type: "".to_string(),
        existing_obj_resync: ResyncDecision::default(),
        ssec,
        ..Default::default()
    }
}

pub(crate) fn schedule_replication_delete(dv: DeletedObjectReplicationInfo) -> BoxFuture<'static, ReplicationQueueAdmission> {
    Box::pin(async move {
        let admission = if let Some(pool) = runtime_sources::replication_pool() {
            pool.queue_replica_delete_task(dv.clone()).await
        } else {
            ReplicationQueueAdmission::Missed
        };

        if let Some(stats) = runtime_sources::replication_stats() {
            let target_arns = dv.admitted_target_arns();
            if let Some(rs) = dv.delete_object.replication_state.as_ref() {
                for k in target_arns
                    .iter()
                    .filter(|target_arn| rs.targets.contains_key(*target_arn) || rs.purge_targets.contains_key(*target_arn))
                {
                    let ri = ReplicatedTargetInfo {
                        arn: k.clone(),
                        size: 0,
                        duration: Duration::default(),
                        op_type: ReplicationType::Delete,
                        ..Default::default()
                    };
                    stats
                        .update(&dv.bucket, &ri, ReplicationStatusType::Pending, ReplicationStatusType::Empty)
                        .await;
                }
            }
        }

        admission
    })
}

/// QueueReplicationHeal is a wrapper for queue_replication_heal_internal
pub fn queue_replication_heal(bucket: &str, oi: ObjectInfo, retry_count: u32) -> BoxFuture<'_, ReplicationQueueAdmission> {
    Box::pin(async move {
        // ignore modtime zero objects
        if oi.mod_time.is_none() || oi.mod_time == Some(OffsetDateTime::UNIX_EPOCH) {
            return ReplicationQueueAdmission::Skipped;
        }

        let rcfg = match ReplicationMetadataStore::optional_replication_config(bucket).await {
            Ok(Some(config)) => Some(config),
            // A bucket without a configuration still owes its pending purges an
            // answer: the delete worker finishes them locally as abandoned, which
            // is what makes the bucket deletable again (rustfs/backlog#2340).
            Ok(None) if owes_version_purge(&oi) => None,
            Ok(None) => return ReplicationQueueAdmission::Skipped,
            Err(err) => {
                debug!(
                    event = EVENT_REPLICATION_CONFIG_LOOKUP_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket,
                    error = %err,
                    reason = "config_lookup_failed",
                    "Skipped replication heal queue due to missing replication config"
                );

                return ReplicationQueueAdmission::Missed;
            }
        };

        let tgts = match ReplicationTargetStore::list_bucket_targets(bucket).await {
            Ok(targets) => Some(targets),
            // A bucket whose persisted target configuration cannot be decoded has
            // an unknown target set, not an empty one: scheduling against `None`
            // here would drop every heal for it without a trace
            // (rustfs/backlog#2282). Report it missed so the object is retried
            // once the configuration is readable again.
            Err(BucketTargetError::BucketRemoteTargetsUnreadable { .. }) => {
                warn!(
                    event = EVENT_REPLICATION_CONFIG_LOOKUP_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket,
                    reason = "target_config_unreadable",
                    "Bucket replication targets are unreadable; replication heal queue fails closed"
                );

                return ReplicationQueueAdmission::Missed;
            }
            Err(err) => {
                debug!(
                    event = EVENT_REPLICATION_CONFIG_LOOKUP_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket,
                    error = %err,
                    reason = "target_list_failed",
                    "Skipped bucket target list during replication heal queue setup"
                );
                None
            }
        };

        let rcfg_wrapper = ReplicationConfig::new(rcfg, tgts);
        queue_replication_heal_internal(bucket, oi, rcfg_wrapper, retry_count)
            .await
            .admission
    })
}

pub fn queue_replication_metadata(bucket: &str, oi: ObjectInfo, retry_count: u32) -> BoxFuture<'_, ReplicationQueueAdmission> {
    Box::pin(async move {
        let dsc = must_replicate(
            bucket,
            &oi.name,
            MustReplicateOptions::new(&oi.user_defined, (*oi.user_tags).clone(), ReplicationType::Metadata, false)
                .with_replication_status(oi.replication_status.clone()),
        )
        .await;

        if !dsc.replicate_any() {
            return ReplicationQueueAdmission::Skipped;
        }

        let mut roi = replicate_object_info_from_object_info(oi, dsc, ReplicationType::Metadata, None).await;
        roi.retry_count = retry_count;
        if !roi.dsc.replicate_any() {
            return ReplicationQueueAdmission::Skipped;
        }
        if let Some(pool) = runtime_sources::replication_pool() {
            pool.queue_replica_task(roi).await
        } else {
            ReplicationQueueAdmission::Missed
        }
    })
}

/// A version purge the persisted state still owes to named targets. Without
/// the target list nothing can be settled, so such a version keeps the
/// ordinary "no configuration, nothing to heal" skip.
fn owes_version_purge(oi: &ObjectInfo) -> bool {
    !oi.version_purge_status.is_empty()
        && oi
            .version_purge_status_internal
            .as_deref()
            .is_some_and(|statuses| !statuses.trim().is_empty())
}

/// queue_replication_heal_internal enqueues objects that failed replication OR eligible for resyncing through
/// an ongoing resync operation or via existing objects replication configuration setting.
pub(crate) fn queue_replication_heal_internal(
    _bucket: &str,
    oi: ObjectInfo,
    rcfg: ReplicationConfig,
    retry_count: u32,
) -> BoxFuture<'_, ReplicationHealQueueResult> {
    Box::pin(async move {
        let mut roi = ReplicateObjectInfo::default();

        // ignore modtime zero objects
        if oi.mod_time.is_none() || oi.mod_time == Some(OffsetDateTime::UNIX_EPOCH) {
            return ReplicationHealQueueResult {
                object_info: roi,
                admission: ReplicationQueueAdmission::Skipped,
            };
        }

        // Without a configuration or targets there is nothing to replicate —
        // except a version purge the bucket still owes: its purge state names
        // the targets, and the delete worker settles the ones no longer
        // configured as abandoned (rustfs/backlog#2340).
        if (rcfg.config.is_none() || rcfg.remotes.is_none()) && !owes_version_purge(&oi) {
            return ReplicationHealQueueResult {
                object_info: roi,
                admission: ReplicationQueueAdmission::Skipped,
            };
        }

        roi = match get_heal_replicate_object_info(&oi, &rcfg).await {
            Ok(roi) => roi,
            Err(err) => {
                warn!(
                    event = EVENT_REPLICATION_CONFIG_LOOKUP_SKIPPED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    bucket = %oi.bucket,
                    object = %oi.name,
                    error = %err,
                    "Failed to classify object for replication heal"
                );
                return ReplicationHealQueueResult {
                    object_info: roi,
                    admission: ReplicationQueueAdmission::Missed,
                };
            }
        };
        roi.retry_count = retry_count;
        super::replication_resyncer::filter_expired_retention_retries(
            &oi,
            &roi.target_statuses,
            &mut roi.dsc,
            Some(&mut roi.existing_obj_resync),
        )
        .await;

        match replication_heal_queue_action(&mut roi) {
            ReplicationHealQueueAction::Skip => ReplicationHealQueueResult {
                object_info: roi,
                admission: ReplicationQueueAdmission::Skipped,
            },
            ReplicationHealQueueAction::QueueObject => {
                let admission = if let Some(pool) = runtime_sources::replication_pool() {
                    pool.queue_replica_task(roi.clone()).await
                } else {
                    ReplicationQueueAdmission::Missed
                };
                ReplicationHealQueueResult {
                    object_info: roi,
                    admission,
                }
            }
            ReplicationHealQueueAction::QueueDelete(dv) => {
                // A purge the peer denied under object lock cannot succeed until
                // the lock lapses (#6850), and one whose replica cannot be told
                // apart on a target that mints its own version ids cannot
                // succeed until the ledger or an operator resolves it
                // (rustfs/backlog#2340); requeuing either every heal cycle only
                // burns bandwidth and failure counters. The backoff expires on
                // its own, so the purge is probed again — and converges — once
                // the condition has a chance of being over.
                if super::replication_object_decision_boundary::is_version_delete_replication(&dv.delete_object)
                    && super::replication_resyncer::purge_backoff_active(&dv)
                {
                    return ReplicationHealQueueResult {
                        object_info: roi,
                        admission: ReplicationQueueAdmission::Skipped,
                    };
                }
                let admission = if let Some(pool) = runtime_sources::replication_pool() {
                    pool.queue_replica_delete_task(dv).await
                } else {
                    ReplicationQueueAdmission::Missed
                };
                ReplicationHealQueueResult {
                    object_info: roi,
                    admission,
                }
            }
            ReplicationHealQueueAction::QueueResyncDeletes(batch) => {
                let admission = queue_replicate_deletes(batch).await;
                ReplicationHealQueueResult {
                    object_info: roi,
                    admission,
                }
            }
        }
    })
}

fn queue_replicate_deletes(batch: ReplicationHealResyncDeletes) -> BoxFuture<'static, ReplicationQueueAdmission> {
    Box::pin(async move {
        let mut admission = ReplicationQueueAdmission::Skipped;
        for dv in batch.target_delete_infos() {
            let target_admission = if let Some(pool) = runtime_sources::replication_pool() {
                pool.queue_replica_delete_task(dv).await
            } else {
                ReplicationQueueAdmission::Missed
            };
            admission.merge(target_admission);
        }
        admission
    })
}

#[cfg(test)]
mod tests {
    use super::super::replication_filemeta_boundary::{ReplicateTargetDecision, ReplicationState, VersionPurgeStatusType};
    use super::super::replication_resync_boundary::{decode_mrf_file, encode_mrf_file, encode_resync_file};
    use super::super::replication_storage_boundary::{
        DeletedObject, FileInfo, GetObjectReader, HTTPRangeSpec, ListOperations, NamespaceLockFence, ObjectIO, ObjectOperations,
        PutObjReader, StorageListObjectVersionsInfo, StorageListObjectsV2Info, StorageNamespaceLocking, StorageObjectInfoOrErr,
        WalkOptions,
    };
    use super::super::replication_target_boundary::TargetClient;
    use super::*;
    use rustfs_lock::LockClient;
    use std::collections::{HashMap, VecDeque};
    use std::fmt::{Debug, Formatter};
    use std::io::{self, Cursor};
    use std::pin::Pin;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicBool, AtomicUsize};
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
    use tokio::sync::Notify;
    use uuid::Uuid;

    type TestListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>;
    type TestListObjectVersionsInfo = StorageListObjectVersionsInfo<ObjectInfo>;
    type TestObjectInfoOrErr = StorageObjectInfoOrErr<ObjectInfo, EcstoreError>;

    struct LoadResyncSharedState {
        data: StdMutex<Vec<u8>>,
        empty_object_exists: AtomicBool,
        etag_revision: AtomicUsize,
        last_put_preconditions: StdMutex<Option<HTTPPreconditions>>,
        last_put_no_lock: AtomicBool,
        omit_etag: AtomicBool,
        conditional_write_replacements: StdMutex<VecDeque<Vec<u8>>>,
        writes: StdMutex<Vec<(String, Vec<u8>)>>,
        lock_manager: Arc<rustfs_lock::GlobalLockManager>,
        first_read_started: Notify,
        delay_first_read: AtomicBool,
        hold_first_read: AtomicBool,
        allow_first_read: Notify,
        read_count: AtomicUsize,
        delete_storage_calls: AtomicUsize,
        replication_lock_failures: AtomicUsize,
        delete_error: StdMutex<EcstoreError>,
        current_object_info: StdMutex<Option<ObjectInfo>>,
        put_metadata_result: StdMutex<Option<EcstoreError>>,
        last_put_eval: StdMutex<Option<HashMap<String, String>>>,
        last_put_generation: StdMutex<Option<ReplicationGenerationSnapshot>>,
        replay_stamp: StdMutex<Option<Vec<u8>>>,
        reported_size: StdMutex<Option<i64>>,
        stream_read_bytes: Arc<AtomicUsize>,
        write_count: AtomicUsize,
        fail_next_write: AtomicBool,
        fail_after_write: AtomicBool,
        block_next_write: AtomicBool,
        write_started: Notify,
        allow_write: Notify,
    }

    struct LoadResyncNodeStore {
        owner: String,
        shared: Arc<LoadResyncSharedState>,
        /// Grants the locks of this node as leases that can be lost. A node without one holds its locks for good.
        leases: Option<Arc<LeaseClient>>,
    }

    /// A lock server that grants leases until it stops hearing from its node, and frees what it granted then.
    #[derive(Debug)]
    struct LeaseClient {
        inner: rustfs_lock::LocalClient,
        disconnected: AtomicBool,
    }

    impl LeaseClient {
        const TTL: Duration = Duration::from_millis(1_500);

        fn new(shared: &LoadResyncSharedState) -> Arc<Self> {
            Arc::new(Self {
                inner: rustfs_lock::LocalClient::with_manager(shared.lock_manager.clone()),
                disconnected: AtomicBool::new(false),
            })
        }
    }

    #[async_trait::async_trait]
    impl LockClient for LeaseClient {
        async fn acquire_lock(&self, request: &rustfs_lock::LockRequest) -> rustfs_lock::Result<rustfs_lock::LockResponse> {
            self.inner.acquire_lock(request).await
        }

        async fn release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            self.inner.release(lock_id).await
        }

        async fn refresh(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            if self.disconnected.load(Ordering::SeqCst) {
                self.inner.release(lock_id).await?;
                return Ok(false);
            }
            self.inner.refresh(lock_id).await
        }

        async fn force_release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
            self.inner.force_release(lock_id).await
        }

        async fn check_status(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<Option<rustfs_lock::LockInfo>> {
            self.inner.check_status(lock_id).await
        }

        async fn get_stats(&self) -> rustfs_lock::Result<rustfs_lock::LockStats> {
            self.inner.get_stats().await
        }

        async fn close(&self) -> rustfs_lock::Result<()> {
            self.inner.close().await
        }

        async fn is_online(&self) -> bool {
            self.inner.is_online().await
        }

        async fn is_local(&self) -> bool {
            self.inner.is_local().await
        }
    }

    struct CountingReader {
        inner: Cursor<Vec<u8>>,
        bytes_read: Arc<AtomicUsize>,
    }

    impl AsyncRead for CountingReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            let filled_before = buf.filled().len();
            match Pin::new(&mut self.inner).poll_read(cx, buf) {
                Poll::Ready(Ok(())) => {
                    self.bytes_read
                        .fetch_add(buf.filled().len().saturating_sub(filled_before), Ordering::SeqCst);
                    Poll::Ready(Ok(()))
                }
                other => other,
            }
        }
    }

    impl LoadResyncNodeStore {
        fn new(owner: &str, shared: Arc<LoadResyncSharedState>) -> Self {
            Self {
                owner: owner.to_string(),
                shared,
                leases: None,
            }
        }

        fn with_leases(owner: &str, shared: Arc<LoadResyncSharedState>, leases: Arc<LeaseClient>) -> Self {
            Self {
                leases: Some(leases),
                ..Self::new(owner, shared)
            }
        }
    }

    impl Debug for LoadResyncNodeStore {
        fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
            f.debug_struct("LoadResyncNodeStore").field("owner", &self.owner).finish()
        }
    }

    #[async_trait::async_trait]
    impl ObjectIO for LoadResyncNodeStore {
        type Error = EcstoreError;
        type RangeSpec = HTTPRangeSpec;
        type HeaderMap = http::HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            _bucket: &str,
            object: &str,
            _range: Option<Self::RangeSpec>,
            _h: Self::HeaderMap,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::GetObjectReader, Self::Error> {
            if object.ends_with(ReplicationMetadataStore::MRF_REPLICATION_REPLAY_STAMP) {
                let stamp = self
                    .shared
                    .replay_stamp
                    .lock()
                    .expect("test replay stamp lock should not be poisoned")
                    .clone()
                    .ok_or(EcstoreError::FileNotFound)?;
                return Ok(Self::GetObjectReader {
                    object_info: ObjectInfo {
                        size: i64::try_from(stamp.len()).expect("test stamp length should fit i64"),
                        ..Default::default()
                    },
                    stream: Box::new(Cursor::new(stamp)),
                    buffered_body: None,
                    body_source: Default::default(),
                });
            }
            if !object.ends_with("/.replication/resync.bin")
                && !object.ends_with("config/replication/mrf.bin")
                && !object.ends_with("config/replication/force-delete.bin")
            {
                return Err(EcstoreError::FileNotFound);
            }

            let read_index = self.shared.read_count.fetch_add(1, Ordering::SeqCst);
            if read_index == 0 && self.shared.delay_first_read.load(Ordering::SeqCst) {
                self.shared.first_read_started.notify_waiters();
                if self.shared.hold_first_read.load(Ordering::SeqCst) {
                    self.shared.allow_first_read.notified().await;
                } else {
                    tokio::time::sleep(Duration::from_millis(1_500)).await;
                }
            }

            let data = self
                .shared
                .data
                .lock()
                .expect("test data lock should not be poisoned")
                .clone();
            if data.is_empty() && !self.shared.empty_object_exists.load(Ordering::SeqCst) {
                return Err(EcstoreError::FileNotFound);
            }
            let actual_size = i64::try_from(data.len()).expect("test metadata length should fit i64");
            let size = self
                .shared
                .reported_size
                .lock()
                .expect("test reported size lock should not be poisoned")
                .unwrap_or(actual_size);
            Ok(Self::GetObjectReader {
                stream: Box::new(CountingReader {
                    inner: Cursor::new(data),
                    bytes_read: self.shared.stream_read_bytes.clone(),
                }),
                object_info: ObjectInfo {
                    size,
                    actual_size,
                    etag: (!self.shared.omit_etag.load(Ordering::SeqCst))
                        .then(|| format!("mrf-{}", self.shared.etag_revision.load(Ordering::SeqCst))),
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
            let _lock_guard = if opts.no_lock {
                None
            } else {
                let lock = self.new_ns_lock(bucket, object).await?;
                Some(lock.get_write_lock(Duration::from_secs(10)).await?)
            };
            if object.ends_with(ReplicationMetadataStore::MRF_REPLICATION_REPLAY_STAMP) {
                let mut stamp = Vec::new();
                data.stream.read_to_end(&mut stamp).await.map_err(EcstoreError::from)?;
                *self
                    .shared
                    .replay_stamp
                    .lock()
                    .expect("test replay stamp lock should not be poisoned") = Some(stamp);
                return Ok(ObjectInfo::default());
            }
            if opts.http_preconditions.is_some()
                && let Some(replacement) = self
                    .shared
                    .conditional_write_replacements
                    .lock()
                    .expect("test replacement lock should not be poisoned")
                    .pop_front()
            {
                *self.shared.data.lock().expect("test data lock should not be poisoned") = replacement;
                self.shared.etag_revision.fetch_add(1, Ordering::SeqCst);
            }
            let current_etag = if self
                .shared
                .data
                .lock()
                .expect("test data lock should not be poisoned")
                .is_empty()
                && !self.shared.empty_object_exists.load(Ordering::SeqCst)
            {
                None
            } else {
                Some(format!("mrf-{}", self.shared.etag_revision.load(Ordering::SeqCst)))
            };
            if opts.http_preconditions.as_ref().is_some_and(|preconditions| {
                preconditions.if_none_match_value() == Some("*") && current_etag.is_some()
                    || preconditions
                        .if_match_value()
                        .is_some_and(|expected| current_etag.as_deref() != Some(expected))
            }) {
                return Err(EcstoreError::PreconditionFailed);
            }
            *self
                .shared
                .last_put_preconditions
                .lock()
                .expect("test preconditions lock should not be poisoned") = opts.http_preconditions.clone();
            self.shared.last_put_no_lock.store(opts.no_lock, Ordering::SeqCst);
            if self.shared.fail_next_write.swap(false, Ordering::SeqCst) {
                return Err(EcstoreError::Unexpected);
            }
            if self.shared.block_next_write.swap(false, Ordering::SeqCst) {
                self.shared.write_started.notify_one();
                self.shared.allow_write.notified().await;
            }
            // Storage asks the same before it commits.
            if opts
                .namespace_lock_fence
                .as_ref()
                .is_some_and(NamespaceLockFence::is_lock_lost)
            {
                return Err(EcstoreError::namespace_lock_unavailable("put_object_outer_lock", bucket, object));
            }
            let mut encoded = Vec::new();
            data.stream.read_to_end(&mut encoded).await.map_err(EcstoreError::from)?;
            self.shared
                .writes
                .lock()
                .expect("test writes lock should not be poisoned")
                .push((object.to_string(), encoded.clone()));
            if !object.starts_with(MRF_CORRUPT_FILE_PREFIX) {
                *self.shared.data.lock().expect("test data lock should not be poisoned") = encoded;
                self.shared.etag_revision.fetch_add(1, Ordering::SeqCst);
            }
            self.shared.write_count.fetch_add(1, Ordering::SeqCst);
            if self.shared.fail_after_write.swap(false, Ordering::SeqCst) {
                return Err(EcstoreError::Unexpected);
            }
            Ok(ObjectInfo::default())
        }
    }

    #[async_trait::async_trait]
    impl ObjectOperations for LoadResyncNodeStore {
        type Error = EcstoreError;
        type ObjectInfo = ObjectInfo;
        type ObjectOptions = ObjectOptions;
        type FileInfo = FileInfo;
        type ObjectToDelete = ObjectToDelete;
        type DeletedObject = DeletedObject;

        async fn get_object_info(
            &self,
            _bucket: &str,
            _object: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.shared.delete_storage_calls.fetch_add(1, Ordering::SeqCst);
            if let Some(info) = self.shared.current_object_info.lock().expect("object info lock").clone() {
                return Ok(info);
            }
            Err(EcstoreError::NotImplemented)
        }

        async fn verify_object_integrity(
            &self,
            _bucket: &str,
            _object: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<(), Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn copy_object(
            &self,
            _src_bucket: &str,
            _src_object: &str,
            _dst_bucket: &str,
            _dst_object: &str,
            _src_info: &mut Self::ObjectInfo,
            _src_opts: &Self::ObjectOptions,
            _dst_opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn delete_object_version(
            &self,
            _bucket: &str,
            _object: &str,
            _fi: &Self::FileInfo,
            _force_del_marker: bool,
        ) -> Result<(), Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn delete_object(
            &self,
            _bucket: &str,
            _object: &str,
            _opts: Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.shared.delete_storage_calls.fetch_add(1, Ordering::SeqCst);
            Err(self
                .shared
                .delete_error
                .lock()
                .expect("delete error lock should not be poisoned")
                .clone())
        }

        async fn delete_objects(
            &self,
            _bucket: &str,
            _objects: Vec<Self::ObjectToDelete>,
            _opts: Self::ObjectOptions,
        ) -> (Vec<Self::DeletedObject>, Vec<Option<Self::Error>>) {
            (Vec::new(), vec![Some(EcstoreError::NotImplemented)])
        }

        async fn put_object_metadata(
            &self,
            _bucket: &str,
            _object: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            *self.shared.last_put_eval.lock().expect("eval lock") = opts.eval_metadata.clone();
            *self.shared.last_put_generation.lock().expect("generation lock") = opts
                .replication_status_writeback
                .as_ref()
                .map(|condition| condition.expected_generation.clone());
            if let Some(error) = self
                .shared
                .put_metadata_result
                .lock()
                .expect("put metadata result lock")
                .clone()
            {
                return Err(error);
            }
            if let Some(info) = self.shared.current_object_info.lock().expect("object info lock").clone() {
                return Ok(info);
            }
            Err(EcstoreError::NotImplemented)
        }

        async fn get_object_tags(
            &self,
            _bucket: &str,
            _object: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<String, Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn put_object_tags(
            &self,
            _bucket: &str,
            _object: &str,
            _tags: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn delete_object_tags(
            &self,
            _bucket: &str,
            _object: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn add_partial(&self, _bucket: &str, _object: &str, _version_id: &str) -> Result<(), Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn transition_object(&self, _bucket: &str, _object: &str, _opts: &Self::ObjectOptions) -> Result<(), Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn restore_transitioned_object(
            self: Arc<Self>,
            _bucket: &str,
            _object: &str,
            _opts: &Self::ObjectOptions,
        ) -> Result<(), Self::Error> {
            Err(EcstoreError::NotImplemented)
        }
    }

    #[async_trait::async_trait]
    impl super::super::replication_storage_boundary::ReplicationVersionHistory for LoadResyncNodeStore {
        async fn object_version_history(&self, _bucket: &str, _object: &str) -> Result<Vec<ObjectInfo>, EcstoreError> {
            Err(EcstoreError::NotImplemented)
        }
    }

    #[async_trait::async_trait]
    impl ListOperations for LoadResyncNodeStore {
        type Error = EcstoreError;
        type ListObjectsV2Info = TestListObjectsV2Info;
        type ListObjectVersionsInfo = TestListObjectVersionsInfo;
        type ObjectInfoOrErr = TestObjectInfoOrErr;
        type WalkOptions = WalkOptions;
        type WalkCancellation = CancellationToken;
        type WalkResultSender = Sender<TestObjectInfoOrErr>;

        async fn list_objects_v2(
            self: Arc<Self>,
            _bucket: &str,
            _prefix: &str,
            _continuation_token: Option<String>,
            _delimiter: Option<String>,
            _max_keys: i32,
            _fetch_owner: bool,
            _start_after: Option<String>,
            _incl_deleted: bool,
        ) -> Result<Self::ListObjectsV2Info, Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn list_object_versions(
            self: Arc<Self>,
            _bucket: &str,
            _prefix: &str,
            _marker: Option<String>,
            _version_marker: Option<String>,
            _delimiter: Option<String>,
            _max_keys: i32,
        ) -> Result<Self::ListObjectVersionsInfo, Self::Error> {
            Err(EcstoreError::NotImplemented)
        }

        async fn walk(
            self: Arc<Self>,
            _rx: Self::WalkCancellation,
            _bucket: &str,
            _prefix: &str,
            _result: Self::WalkResultSender,
            _opts: Self::WalkOptions,
        ) -> Result<(), Self::Error> {
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl StorageNamespaceLocking for LoadResyncNodeStore {
        type Error = EcstoreError;
        type NamespaceLock = rustfs_lock::NamespaceLockWrapper;

        async fn new_ns_lock(&self, bucket: &str, object: &str) -> Result<Self::NamespaceLock, Self::Error> {
            self.shared.delete_storage_calls.fetch_add(1, Ordering::SeqCst);
            if object.starts_with("/[replicate]/")
                && self
                    .shared
                    .replication_lock_failures
                    .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
                    .is_ok()
            {
                return Err(EcstoreError::Lock(rustfs_lock::LockError::internal(
                    "replication lock unavailable".to_string(),
                )));
            }
            let namespace = "load-resync-test".to_string();
            let lock = match &self.leases {
                Some(client) => {
                    rustfs_lock::NamespaceLock::new(namespace, client.clone()).with_distributed_write_lease_ttl(LeaseClient::TTL)
                }
                None => rustfs_lock::NamespaceLock::with_local_manager(namespace, self.shared.lock_manager.clone()),
            };
            Ok(rustfs_lock::NamespaceLockWrapper::new(
                lock,
                rustfs_lock::ObjectKey::new(bucket.to_string(), object.to_string()),
                self.owner.clone(),
            ))
        }
    }

    async fn new_test_replication_pool(storage: Arc<LoadResyncNodeStore>) -> Arc<ReplicationPool<LoadResyncNodeStore>> {
        new_test_replication_pool_with_mrf_capacity(storage, 1).await
    }

    async fn new_test_replication_pool_with_mrf_capacity(
        storage: Arc<LoadResyncNodeStore>,
        mrf_save_capacity: usize,
    ) -> Arc<ReplicationPool<LoadResyncNodeStore>> {
        let (mrf_replica_tx, mrf_replica_rx) = mpsc::channel(1);
        let (mrf_save_tx, mrf_save_rx) = mpsc::channel(mrf_save_capacity);
        let (mrf_stop_tx, _) = mpsc::channel(1);
        let fast_retry = FastRetryContext::new(mrf_replica_tx.clone());
        let mrf_replay_notify = Arc::new(tokio::sync::Notify::new());
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        let upload_lanes = replication_upload_lanes(ReplicationTaskContext {
            stats: stats.clone(),
            storage: storage.clone(),
            in_flight: in_flight.clone(),
            mrf_save_tx: mrf_save_tx.clone(),
            fast_retry: fast_retry.clone(),
        });

        Arc::new(ReplicationPool {
            active_workers: Arc::new(AtomicI32::new(0)),
            active_lrg_workers: Arc::new(AtomicI32::new(0)),
            active_mrf_workers: Arc::new(AtomicI32::new(0)),
            storage,
            priority: RwLock::new(ReplicationPoolOpts::default().priority),
            max_workers: RwLock::new(WORKER_MAX_LIMIT),
            max_l_workers: RwLock::new(LARGE_WORKER_COUNT),
            stats,
            workers: RwLock::new(Vec::new()),
            lrg_workers: RwLock::new(Vec::new()),
            in_flight,
            mrf_replica_tx,
            mrf_replica_rx: Arc::new(Mutex::new(mrf_replica_rx)),
            mrf_save_tx,
            mrf_save_rx: Mutex::new(Some(mrf_save_rx)),
            fast_retry,
            mrf_replay_notify,
            mrf_worker_cancellations: Mutex::new(Vec::new()),
            mrf_stop_tx,
            mrf_worker_size: AtomicI32::new(0),
            upload_lanes,
            task_handles: Mutex::new(Vec::new()),
            shutdown_token: CancellationToken::new(),
            resyncer: Arc::new(ReplicationResyncer::new().await),
            pending_resync_buckets: std::sync::Mutex::new(Vec::new()),
            resync_routine_active: std::sync::atomic::AtomicBool::new(false),
            resync_wake: tokio::sync::Notify::new(),
            local_resync_load_gate: Mutex::new(()),
            resync_takeover_started: std::sync::atomic::AtomicBool::new(false),
        })
    }

    async fn current_queue(pool: &ReplicationPool<LoadResyncNodeStore>, bucket: &str) -> (i64, i64) {
        let stats = pool.stats.get_latest_replication_stats(bucket).await;
        (stats.replication_stats.q_stat.curr.count, stats.replication_stats.q_stat.curr.bytes)
    }

    fn current_target_queue(pool: &ReplicationPool<LoadResyncNodeStore>, bucket: &str, target_arn: &str) -> Option<(u64, u64)> {
        pool.stats
            .runtime_target_backlog_snapshot()
            .into_iter()
            .find(|target| target.bucket == bucket && target.target_arn == target_arn)
            .map(|target| (target.count, target.bytes))
    }

    fn test_replicate_decision(target_arns: &[&str]) -> ReplicateDecision {
        let mut decision = ReplicateDecision::default();
        for target_arn in target_arns {
            decision.set(ReplicateTargetDecision::new((*target_arn).to_string(), true, false));
        }
        decision
    }

    async fn wait_for_current_queue(pool: &ReplicationPool<LoadResyncNodeStore>, bucket: &str, expected: (i64, i64)) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if current_queue(pool, bucket).await == expected {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("replication queue should reach the expected state");
    }

    #[tokio::test]
    async fn regular_worker_admission_counts_channel_backlog_before_receive() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, _rx) = mpsc::channel(1);
        pool.workers.write().await.push(tx);

        let admission = pool
            .queue_replica_task(ReplicateObjectInfo {
                bucket: "admission-bucket".to_string(),
                name: "object".to_string(),
                size: 4096,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
                op_type: ReplicationType::Object,
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        assert_eq!(current_queue(&pool, "admission-bucket").await, (1, 4096));
    }

    #[tokio::test]
    async fn queue_replica_task_skips_empty_admission_before_worker_or_mrf() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, mut rx) = mpsc::channel(1);
        pool.workers.write().await.push(tx);
        let object = ReplicateObjectInfo {
            bucket: "empty-admission".to_owned(),
            name: "object".to_owned(),
            size: 4096,
            op_type: ReplicationType::Object,
            ..Default::default()
        };

        assert_eq!(pool.queue_replica_task(object.clone()).await, ReplicationQueueAdmission::Skipped);
        assert!(matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
        assert_eq!(pool.in_flight.len(), 0);
        assert_eq!(current_queue(&pool, &object.bucket).await, (0, 0));
    }

    #[tokio::test]
    async fn queue_replica_task_admits_a_version_once_while_it_is_in_flight() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, _rx) = mpsc::channel(4);
        pool.workers.write().await.push(tx);
        let ri = ReplicateObjectInfo {
            bucket: "in-flight-bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(uuid::Uuid::new_v4()),
            size: 4096,
            dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
            op_type: ReplicationType::Object,
            ..Default::default()
        };

        assert_eq!(pool.queue_replica_task(ri.clone()).await, ReplicationQueueAdmission::Queued);
        // backlog#2362: the scanner heal pass sees the version as PENDING
        // until the worker lands it; a second request must not drive it again.
        assert_eq!(pool.queue_replica_task(ri.clone()).await, ReplicationQueueAdmission::Skipped);
        assert_eq!(current_queue(&pool, "in-flight-bucket").await, (1, 4096));

        // Another version of the same key is independent work.
        let newer = ReplicateObjectInfo {
            version_id: Some(uuid::Uuid::new_v4()),
            ..ri.clone()
        };
        assert_eq!(pool.queue_replica_task(newer).await, ReplicationQueueAdmission::Queued);
        assert_eq!(pool.in_flight.len(), 2);

        // Once the worker finishes, the same version may be queued again
        // (for example after a FAILED status).
        pool.in_flight.finish(&ri);
        assert_eq!(pool.queue_replica_task(ri).await, ReplicationQueueAdmission::Queued);
        assert_eq!(current_queue(&pool, "in-flight-bucket").await, (3, 3 * 4096));
    }

    #[tokio::test]
    async fn queue_replica_task_admits_metadata_changes_during_an_initial_upload() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, mut rx) = mpsc::channel(4);
        pool.workers.write().await.push(tx);
        let initial = ReplicateObjectInfo {
            bucket: "pending-tags-bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(uuid::Uuid::new_v4()),
            size: 4096,
            dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
            replication_generation: ReplicationGenerationSnapshot {
                mutation_id: Some(uuid::Uuid::new_v4().to_string()),
                ..Default::default()
            },
            ..Default::default()
        };
        let metadata = ReplicateObjectInfo {
            op_type: ReplicationType::Metadata,
            user_tags: String::new(),
            replication_generation: ReplicationGenerationSnapshot {
                mutation_id: Some(uuid::Uuid::new_v4().to_string()),
                ..Default::default()
            },
            ..initial.clone()
        };
        assert_eq!(pool.queue_replica_task(initial.clone()).await, ReplicationQueueAdmission::Queued);
        assert_eq!(pool.queue_replica_task(metadata.clone()).await, ReplicationQueueAdmission::Queued);
        assert_eq!(pool.queue_replica_task(metadata.clone()).await, ReplicationQueueAdmission::Skipped);
        assert_eq!(pool.in_flight.len(), 2);
        drop(ReplicationInFlightGuard::new(pool.in_flight.clone(), &initial));
        assert_eq!(pool.in_flight.len(), 1);
        assert_eq!(pool.queue_replica_task(metadata.clone()).await, ReplicationQueueAdmission::Skipped);
        for expected in [&initial, &metadata] {
            let ReplicationOperation::Object(queued) = rx.recv().await.expect("queued operation") else {
                panic!("expected object replication");
            };
            assert_eq!(queued.replication_generation, expected.replication_generation);
        }
        drop(ReplicationInFlightGuard::new(pool.in_flight.clone(), &metadata));
        assert_eq!(pool.in_flight.len(), 0);
    }

    #[tokio::test]
    async fn queue_replica_task_releases_the_version_when_no_worker_accepts_it() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let ri = ReplicateObjectInfo {
            bucket: "no-worker-bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(uuid::Uuid::new_v4()),
            size: 4096,
            dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
            op_type: ReplicationType::Object,
            ..Default::default()
        };

        // No worker channel: the task is missed and must not stay claimed.
        assert_eq!(pool.queue_replica_task(ri.clone()).await, ReplicationQueueAdmission::Missed);
        assert_eq!(pool.in_flight.len(), 0);
        assert_eq!(pool.queue_replica_task(ri.clone()).await, ReplicationQueueAdmission::Missed);

        // A full worker channel hands the task to the MRF save path; the MRF
        // replay re-enters the queue, so the claim is released here too.
        let (tx, _rx) = mpsc::channel(1);
        pool.workers.write().await.push(tx);
        assert_eq!(pool.queue_replica_task(ri.clone()).await, ReplicationQueueAdmission::Queued);
        let overflow = ReplicateObjectInfo {
            version_id: Some(uuid::Uuid::new_v4()),
            ..ri
        };
        assert_eq!(pool.queue_replica_task(overflow).await, ReplicationQueueAdmission::Queued);
        assert_eq!(pool.in_flight.len(), 1, "only the version held by the worker channel stays in flight");
    }

    #[test]
    fn in_flight_guard_releases_the_version_on_drop() {
        let in_flight = Arc::new(ReplicationInFlight::default());
        let ri = ReplicateObjectInfo {
            bucket: "guard-bucket".to_string(),
            name: "object".to_string(),
            version_id: Some(uuid::Uuid::new_v4()),
            ..Default::default()
        };
        assert!(in_flight.try_begin(&ri));
        assert!(!in_flight.try_begin(&ri));
        {
            let _guard = ReplicationInFlightGuard::new(in_flight.clone(), &ri);
            assert_eq!(in_flight.len(), 1);
        }
        assert_eq!(in_flight.len(), 0);
        assert!(in_flight.try_begin(&ri));
    }

    #[tokio::test]
    async fn queue_replica_delete_task_deduplicates_versioned_delete_in_flight() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, _rx) = mpsc::channel(4);
        pool.workers.write().await.push(tx);

        let dm_version = uuid::Uuid::new_v4();
        let doi = DeletedObjectReplicationInfo {
            bucket: "delete-dedup-bucket".to_string(),
            op_type: ReplicationType::Heal,
            target_arn: "arn:minio:replication:us-east-1:peer-b:replica".to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "prod/dyn-0".to_string(),
                delete_marker: true,
                delete_marker_version_id: Some(dm_version),
                ..Default::default()
            },
            ..Default::default()
        };

        assert_eq!(pool.queue_replica_delete_task(doi.clone()).await, ReplicationQueueAdmission::Queued);
        assert_eq!(
            pool.queue_replica_delete_task(doi.clone()).await,
            ReplicationQueueAdmission::Skipped,
            "scanner heal must not enqueue duplicate copies of an already-queued delete marker"
        );
        assert_eq!(pool.in_flight.len(), 1);
        drop(ReplicationInFlightGuard::for_delete(pool.in_flight.clone(), &doi));
        assert_eq!(pool.in_flight.len(), 0);
        assert_eq!(pool.queue_replica_delete_task(doi).await, ReplicationQueueAdmission::Queued);
    }

    #[tokio::test]
    async fn cancelled_live_delete_admission_can_be_retried() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, mut rx) = mpsc::channel(1);
        let mut workers = pool.workers.write().await;
        workers.push(tx);
        let delete = DeletedObjectReplicationInfo {
            bucket: "cancelled-admission".into(),
            op_type: ReplicationType::Delete,
            delete_object: ReplicationDeletedObject {
                object_name: "object".into(),
                version_id: Some(uuid::Uuid::new_v4()),
                ..Default::default()
            },
            ..Default::default()
        };
        let mut waiting = Box::pin(pool.queue_replica_delete_task(delete.clone()));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);
        drop(workers);

        assert_eq!(pool.queue_replica_delete_task(delete).await, ReplicationQueueAdmission::Queued);
        assert!(matches!(rx.try_recv(), Ok(ReplicationOperation::Delete(_))));
    }

    #[tokio::test]
    async fn regular_worker_admission_counts_target_backlog_before_receive() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, _rx) = mpsc::channel(1);
        pool.workers.write().await.push(tx);

        let admission = pool
            .queue_replica_task(ReplicateObjectInfo {
                bucket: "target-admission-bucket".to_string(),
                name: "object".to_string(),
                size: 4096,
                op_type: ReplicationType::Object,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-b", "arn:rustfs:replication:target-a"]),
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        assert_eq!(current_queue(&pool, "target-admission-bucket").await, (1, 4096));
        assert_eq!(
            current_target_queue(&pool, "target-admission-bucket", "arn:rustfs:replication:target-a"),
            Some((1, 4096))
        );
        assert_eq!(
            current_target_queue(&pool, "target-admission-bucket", "arn:rustfs:replication:target-b"),
            Some((1, 4096))
        );
    }

    #[tokio::test]
    async fn large_worker_admission_counts_channel_backlog_before_receive() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, _rx) = mpsc::channel(1);
        pool.lrg_workers.write().await.push(tx);
        let size = 128 * 1024 * 1024;

        let admission = pool
            .queue_replica_task(ReplicateObjectInfo {
                bucket: "large-admission-bucket".to_string(),
                name: "large-object".to_string(),
                size,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
                op_type: ReplicationType::Object,
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        assert_eq!(current_queue(&pool, "large-admission-bucket").await, (1, size));
    }

    #[tokio::test]
    async fn delete_admission_counts_channel_backlog_before_receive() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, _rx) = mpsc::channel(1);
        pool.workers.write().await.push(tx);

        let admission = pool
            .queue_replica_delete_task(DeletedObjectReplicationInfo {
                bucket: "delete-admission-bucket".to_string(),
                delete_object: ReplicationDeletedObject {
                    object_name: "deleted-object".to_string(),
                    ..Default::default()
                },
                op_type: ReplicationType::Delete,
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        assert_eq!(current_queue(&pool, "delete-admission-bucket").await, (1, 0));
    }

    #[tokio::test]
    async fn delete_admission_counts_target_backlog_before_receive() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (tx, _rx) = mpsc::channel(1);
        pool.workers.write().await.push(tx);

        let admission = pool
            .queue_replica_delete_task(DeletedObjectReplicationInfo {
                bucket: "delete-target-admission-bucket".to_string(),
                target_arn: "arn:rustfs:replication:target-a".to_string(),
                delete_object: ReplicationDeletedObject {
                    object_name: "deleted-object".to_string(),
                    ..Default::default()
                },
                op_type: ReplicationType::Delete,
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        assert_eq!(current_queue(&pool, "delete-target-admission-bucket").await, (1, 0));
        assert_eq!(
            current_target_queue(&pool, "delete-target-admission-bucket", "arn:rustfs:replication:target-a"),
            Some((1, 0))
        );
    }

    #[tokio::test]
    async fn regular_worker_drains_current_backlog_after_processing() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        pool.resize_workers(1, 0).await;

        let admission = pool
            .queue_replica_task(ReplicateObjectInfo {
                bucket: "regular-drain-bucket".to_string(),
                name: "object".to_string(),
                size: 4096,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
                op_type: ReplicationType::Object,
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        wait_for_current_queue(&pool, "regular-drain-bucket", (0, 0)).await;
    }

    /// Publish a target of `bucket` whose endpoint is capped by `slots`.
    async fn register_capped_target(bucket: &str, slots: &Arc<EndpointUploadSlots>) -> String {
        let arn = format!("arn:rustfs:replication:us-east-1:target:{}", Uuid::new_v4());
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_sdk_s3::config::BehaviorVersion::latest())
            .build();
        ReplicationTargetStore::register_test_target(&Arc::new(TargetClient {
            source_bucket: bucket.to_string(),
            capabilities: Default::default(),
            upload_slots: Some(Arc::clone(slots)),
            endpoint: slots.endpoint().to_string(),
            credentials: None,
            bucket: "target".to_string(),
            storage_class: String::new(),
            disable_proxy: false,
            arn: arn.clone(),
            reset_id: String::new(),
            site_peer_deployment_id: String::new(),
            replica_repair_endpoint: None,
            secure: false,
            health_check_duration: Duration::from_secs(5),
            replicate_sync: false,
            client: Arc::new(aws_sdk_s3::Client::from_conf(config)),
            timeouts: Default::default(),
        }))
        .await;
        arn
    }

    #[tokio::test]
    async fn workers_serve_other_targets_while_an_endpoint_has_no_upload_slot() {
        // Room for every entry the workers journal: nothing drains the channel here.
        let storage = Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()));
        let pool = new_test_replication_pool_with_mrf_capacity(storage, 64).await;
        pool.resize_workers(1, 0).await;
        pool.resize_lrg_workers(1, 0).await;
        pool.resize_failed_workers(1).await;

        let slots = Arc::new(EndpointUploadSlots::new("http://127.0.0.1:1".to_string(), 1));
        let slot = slots.acquire().await.expect("another upload holds the only slot");
        let running = slots.try_claim().expect("and its claim");
        let arn = register_capped_target("slot-wait-slow", &slots).await;
        let object = |bucket: &str, arn: &str, size: i64, op_type: ReplicationType| ReplicateObjectInfo {
            bucket: bucket.to_string(),
            name: format!("object-{size}-{op_type:?}"),
            size,
            dsc: test_replicate_decision(&[arn]),
            op_type,
            ..Default::default()
        };

        // Each pool has one worker, and the saturated endpoint's object reaches it first.
        for (size, op_type) in [
            (4096, ReplicationType::Object),
            (128 * 1024 * 1024, ReplicationType::Object),
            (4096, ReplicationType::Heal),
        ] {
            for (bucket, arn) in [
                ("slot-wait-slow", arn.as_str()),
                ("slot-wait-other", "arn:rustfs:replication:other"),
            ] {
                assert_eq!(
                    pool.queue_replica_task(object(bucket, arn, size, op_type)).await,
                    ReplicationQueueAdmission::Queued
                );
                // The heal channel of a test pool holds one operation.
                tokio::time::timeout(Duration::from_secs(10), async {
                    while pool.mrf_replica_tx.capacity() == 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("the heal worker takes each operation");
            }
            wait_for_current_queue(&pool, "slot-wait-other", (0, 0)).await;
        }
        assert_eq!(
            current_queue(&pool, "slot-wait-slow").await.0,
            3,
            "objects waiting for a slot still count as queued"
        );
        assert_eq!(pool.in_flight.len(), 3, "and are not queued a second time meanwhile");

        drop((slot, running));
        wait_for_current_queue(&pool, "slot-wait-slow", (0, 0)).await;
        assert_eq!(pool.in_flight.len(), 0);
    }

    #[tokio::test]
    async fn an_operation_waiting_for_a_slow_target_leaves_its_other_endpoints_free() {
        let storage = Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()));
        let pool = new_test_replication_pool_with_mrf_capacity(storage, 64).await;
        pool.resize_workers(1, 0).await;
        let fast = Arc::new(EndpointUploadSlots::new("http://127.0.0.1:2".to_string(), 1));
        let slow = Arc::new(EndpointUploadSlots::new("http://127.0.0.1:1".to_string(), 2));
        let fast_arn = register_capped_target("slot-wait-both", &fast).await;
        let slow_arn = register_capped_target("slot-wait-both", &slow).await;
        let object = |name: &str| ReplicateObjectInfo {
            bucket: "slot-wait-both".to_string(),
            name: name.to_string(),
            size: 4096,
            dsc: test_replicate_decision(&[&fast_arn, &slow_arn]),
            op_type: ReplicationType::Object,
            ..Default::default()
        };

        // Other uploads hold the slow slots, and at first the claims as well.
        let slot = (slow.acquire().await, slow.acquire().await);
        let mut running = Some((slow.claim(), slow.claim()));
        for (name, claimed) in [("lane", 1), ("worker", 2)] {
            assert_eq!(pool.queue_replica_task(object(name)).await, ReplicationQueueAdmission::Queued);
            let others = if running.is_some() { 2 } else { 0 };
            tokio::time::timeout(Duration::from_secs(10), async {
                while slow.claimed() != claimed + others || fast.claimed() != 0 {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{name}: slow is claimed {} times, fast {}", slow.claimed(), fast.claimed()));
            running = None;
        }
        drop(slot);
        wait_for_current_queue(&pool, "slot-wait-both", (0, 0)).await;
        assert_eq!(slow.claimed(), 0);
    }

    #[tokio::test]
    async fn mrf_replay_keeps_an_entry_instead_of_waiting_for_an_upload_slot() {
        let storage = Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()));
        let slots = Arc::new(EndpointUploadSlots::new("http://127.0.0.1:1".to_string(), 1));
        let slot = slots.acquire().await.expect("another upload holds the only slot");
        let running = slots.try_claim().expect("and its claim");
        let arn = register_capped_target("slot-replay", &slots).await;
        let entry = MrfReplicateEntry {
            bucket: "slot-replay".to_string(),
            object: "object".to_string(),
            op: MrfOpKind::Object,
            target_arns: vec![arn],
            ..Default::default()
        };

        let mut retained = Vec::new();
        let admission = tokio::time::timeout(Duration::from_secs(10), replay_mrf_object_entry(&entry, &storage, &mut retained))
            .await
            .expect("replay must not wait for the slot");
        assert!(admission.is_none());
        assert_eq!(retained, vec![entry.clone()], "the entry stays in the journal for a later pass");
        assert_eq!(
            storage.shared.delete_storage_calls.load(Ordering::SeqCst),
            0,
            "a pass over a long journal reads no source metadata for entries it cannot send"
        );

        drop((slot, running));
        let mut retained = Vec::new();
        replay_mrf_object_entry(&entry, &storage, &mut retained).await;
        assert_eq!(
            storage.shared.delete_storage_calls.load(Ordering::SeqCst),
            1,
            "the entry is attempted once the endpoint has a slot"
        );
    }

    #[tokio::test]
    async fn large_worker_drains_current_backlog_after_processing() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        pool.resize_lrg_workers(1, 0).await;
        let size = 128 * 1024 * 1024;

        let admission = pool
            .queue_replica_task(ReplicateObjectInfo {
                bucket: "large-drain-bucket".to_string(),
                name: "large-object".to_string(),
                size,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
                op_type: ReplicationType::Object,
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        wait_for_current_queue(&pool, "large-drain-bucket", (0, 0)).await;
    }

    #[tokio::test]
    async fn regular_delete_worker_drains_current_backlog_after_processing() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        pool.resize_workers(1, 0).await;

        let admission = pool
            .queue_replica_delete_task(DeletedObjectReplicationInfo {
                bucket: "delete-drain-bucket".to_string(),
                delete_object: ReplicationDeletedObject {
                    object_name: "deleted-object".to_string(),
                    ..Default::default()
                },
                op_type: ReplicationType::Delete,
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        wait_for_current_queue(&pool, "delete-drain-bucket", (0, 0)).await;
    }

    /// The state file of a bucket with the run `run` of the target `arn:test`.
    fn saved_resync_run(bucket: &str, resync_status: ResyncStatusType, last_update: OffsetDateTime) -> Vec<u8> {
        let mut status = BucketReplicationResyncStatus::new();
        let run = TargetReplicationResyncStatus {
            bucket: bucket.to_string(),
            resync_id: "run".to_string(),
            resync_status,
            last_update: Some(last_update),
            ..Default::default()
        };
        status.targets_map.insert("arn:test".to_string(), run);
        encode_resync_file(&status).expect("test resync metadata should encode")
    }

    /// The node that ran a resync stopped. Another one has to go on with it, but not with a run that has just been
    /// started or that has ended.
    #[tokio::test]
    async fn a_run_without_a_node_is_taken_over() {
        let bucket = "orphaned-resync";
        let now = OffsetDateTime::now_utc();
        let saved = |resync_status, last_update| saved_resync_run(bucket, resync_status, last_update);
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-b", shared.clone()))).await;
        ReplicationTargetStore::record_resync_for_test(bucket, "arn:test", "run").await;
        let silent_for = Duration::from_secs(60);
        let mut settled = HashMap::new();
        let running = async || pool.resyncer.status_map.read().await.contains_key(bucket);

        *shared.data.lock().expect("test data lock") = saved(ResyncStatusType::ResyncStarted, now);
        pool.take_over_orphaned_resyncs(silent_for, &mut settled).await;
        assert!(!running().await, "its node may still be at work");

        *shared.data.lock().expect("test data lock") = saved(ResyncStatusType::ResyncStarted, now - silent_for * 2);
        pool.take_over_orphaned_resyncs(silent_for, &mut settled).await;
        assert!(running().await);

        pool.resyncer.status_map.write().await.clear();
        *shared.data.lock().expect("test data lock") = saved(ResyncStatusType::ResyncCompleted, now - silent_for * 2);
        pool.take_over_orphaned_resyncs(silent_for, &mut settled).await;
        assert!(!running().await);
        let target = (bucket.to_string(), "arn:test".to_string());
        assert_eq!(settled.get(&target).map(String::as_str), Some("run"));
    }

    /// A node that starts before the first bucket is made has no state to load. It still takes over the runs of nodes
    /// that stop later, and the search does not keep its pool alive.
    #[tokio::test(start_paused = true)]
    async fn a_node_that_starts_without_buckets_takes_over_runs() {
        let bucket = "orphaned-resync-of-a-later-bucket";
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-b", shared.clone()))).await;
        pool.clone()
            .init_resync_internal(CancellationToken::new(), Vec::new())
            .await
            .expect("a node without buckets should start");

        let long_ago = OffsetDateTime::now_utc() - time::Duration::hours(1);
        *shared.data.lock().expect("test data lock") = saved_resync_run(bucket, ResyncStatusType::ResyncStarted, long_ago);
        ReplicationTargetStore::record_resync_for_test(bucket, "arn:test", "run").await;
        tokio::time::timeout(Duration::from_secs(600), async {
            while !pool.resyncer.status_map.read().await.contains_key(bucket) {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .expect("the run should be taken over");

        let handle = Arc::downgrade(&pool);
        drop(pool);
        tokio::time::timeout(Duration::from_secs(600), async {
            while handle.strong_count() > 0 {
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
        .await
        .expect("the search should not hold the pool between its passes");
    }

    /// Looking up the target can take longer than the lease of its node lasts. Another node goes on with the run then, and
    /// the lookup that fails at last must not end it there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn a_lookup_that_fails_after_a_takeover_does_not_end_the_run() {
        use super::super::replication_metadata_boundary::{
            get_global_bucket_metadata_sys, init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks,
        };

        let bucket = "lookup-outlasts-lease";
        let (_dirs, metadata_store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(metadata_store.clone(), Vec::new()).await;
        runtime_sources::set_test_object_layer(metadata_store).await;
        let metadata = get_global_bucket_metadata_sys().expect("bucket metadata system");

        let shared = empty_resync_shared_state();
        let saved = saved_resync_run(bucket, ResyncStatusType::ResyncStarted, OffsetDateTime::now_utc());
        *shared.data.lock().expect("test data lock") = saved.clone();
        let leases = LeaseClient::new(&shared);
        let node_a = Arc::new(LoadResyncNodeStore::with_leases("node-a", shared.clone(), leases.clone()));
        let resyncer = Arc::new(ReplicationResyncer::new().await);
        let known = decode_resync_file(&saved).expect("decode the saved run");
        resyncer.status_map.write().await.insert(bucket.to_string(), known.clone());

        let blocked_lookup = metadata.write().await;
        let metadata_users = Arc::strong_count(&metadata);
        let stopped = CancellationToken::new();
        let run = tokio::spawn(resyncer.clone().resync_bucket(
            stopped.clone(),
            node_a,
            true,
            test_resync_opts(bucket, "arn:test", "run"),
        ));
        tokio::time::timeout(Duration::from_secs(10), async {
            while Arc::strong_count(&metadata) == metadata_users {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the run should look up its target");

        leases.disconnected.store(true, Ordering::SeqCst);
        tokio::time::timeout(Duration::from_secs(10), stopped.cancelled())
            .await
            .expect("node A should notice that its lease has ended");
        let _node_b = hold_resync_runtime_lock(&shared, bucket, "arn:test").await;
        drop(blocked_lookup);
        tokio::time::timeout(Duration::from_secs(10), run)
            .await
            .expect("the run should end on node A")
            .expect("the run should not panic");

        assert_eq!(shared.write_count.load(Ordering::SeqCst), 0);
        assert_eq!(*shared.data.lock().expect("test data lock"), saved, "the run goes on at node B");
        assert_eq!(resyncer.status_map.read().await[bucket].targets_map, known.targets_map);
    }

    /// The lease can also end while a status is on its way to storage. Whatever the status is, it is not saved then, and
    /// the node keeps to the saved one.
    #[tokio::test]
    async fn a_node_that_loses_the_lock_of_a_run_saves_no_status() {
        #[derive(Debug)]
        enum LostWhile {
            Waiting,
            Reading,
            Writing,
        }
        let bucket = "status-without-the-lock";
        for (status, lost_while) in [
            (ResyncStatusType::ResyncStarted, LostWhile::Waiting),
            (ResyncStatusType::ResyncFailed, LostWhile::Reading),
            (ResyncStatusType::ResyncCompleted, LostWhile::Writing),
        ] {
            let shared = empty_resync_shared_state();
            let saved = saved_resync_run(bucket, ResyncStatusType::ResyncPending, OffsetDateTime::now_utc());
            *shared.data.lock().expect("test data lock") = saved.clone();
            let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
            let known = decode_resync_file(&saved).expect("decode the saved run");
            pool.resyncer
                .status_map
                .write()
                .await
                .insert(bucket.to_string(), known.clone());
            let hold_read = matches!(lost_while, LostWhile::Reading);
            shared.delay_first_read.store(hold_read, Ordering::SeqCst);
            shared.hold_first_read.store(hold_read, Ordering::SeqCst);
            shared
                .block_next_write
                .store(matches!(lost_while, LostWhile::Writing), Ordering::SeqCst);

            let (leader, lost) = NamespaceLockFence::loss_handle_for_test();
            let lose_the_lock = async {
                match lost_while {
                    LostWhile::Waiting => {}
                    LostWhile::Reading => shared.first_read_started.notified().await,
                    LostWhile::Writing => shared.write_started.notified().await,
                }
                lost.store(true, Ordering::SeqCst);
                shared.allow_first_read.notify_one();
                shared.allow_write.notify_one();
            };
            let mark =
                pool.resyncer
                    .mark_status(status, test_resync_opts(bucket, "arn:test", "run"), pool.storage.clone(), &leader);
            // Polls the loss first, so that it is registered before the write begins.
            let ((), marked) = tokio::time::timeout(Duration::from_secs(10), futures::future::join(lose_the_lock, mark))
                .await
                .expect("the status update should end");
            marked.expect("an update without the lock should be skipped");

            assert_eq!(shared.write_count.load(Ordering::SeqCst), 0, "{status} {lost_while:?}");
            assert_eq!(*shared.data.lock().expect("test data lock"), saved, "{status} {lost_while:?}");
            let cached = pool.resyncer.status_map.read().await[bucket].targets_map.clone();
            assert_eq!(cached, known.targets_map, "{status} {lost_while:?}");
        }
    }

    fn load_resync_test_metadata() -> Vec<u8> {
        resync_test_metadata_with_status("load-resync-lock", ResyncStatusType::ResyncCompleted)
    }

    fn resync_test_metadata_with_status(bucket: &str, resync_status: ResyncStatusType) -> Vec<u8> {
        let mut status = BucketReplicationResyncStatus::new();
        status.targets_map.insert(
            "arn:test".to_string(),
            TargetReplicationResyncStatus {
                bucket: bucket.to_string(),
                resync_status,
                ..Default::default()
            },
        );
        encode_resync_file(&status).expect("test resync metadata should encode")
    }

    fn empty_resync_shared_state() -> Arc<LoadResyncSharedState> {
        Arc::new(LoadResyncSharedState {
            data: StdMutex::new(Vec::new()),
            empty_object_exists: AtomicBool::new(false),
            etag_revision: AtomicUsize::new(0),
            last_put_preconditions: StdMutex::new(None),
            last_put_no_lock: AtomicBool::new(false),
            omit_etag: AtomicBool::new(false),
            conditional_write_replacements: StdMutex::new(VecDeque::new()),
            writes: StdMutex::new(Vec::new()),
            lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
            first_read_started: Notify::new(),
            delay_first_read: AtomicBool::new(false),
            hold_first_read: AtomicBool::new(false),
            allow_first_read: Notify::new(),
            read_count: AtomicUsize::new(0),
            delete_storage_calls: AtomicUsize::new(0),
            replication_lock_failures: AtomicUsize::new(0),
            delete_error: StdMutex::new(EcstoreError::NotImplemented),
            current_object_info: StdMutex::new(None),
            put_metadata_result: StdMutex::new(None),
            last_put_eval: StdMutex::new(None),
            last_put_generation: StdMutex::new(None),
            replay_stamp: StdMutex::new(None),
            reported_size: StdMutex::new(None),
            stream_read_bytes: Arc::new(AtomicUsize::new(0)),
            write_count: AtomicUsize::new(0),
            fail_next_write: AtomicBool::new(false),
            fail_after_write: AtomicBool::new(false),
            block_next_write: AtomicBool::new(false),
            write_started: Notify::new(),
            allow_write: Notify::new(),
        })
    }

    #[tokio::test]
    async fn delete_worker_empty_admission_skips_storage() {
        let mut declined = ReplicateDecision::default();
        declined.set(ReplicateTargetDecision::new("arn:test".to_string(), false, false));
        for state in [
            None,
            Some(ReplicationState::default()),
            Some(ReplicationState {
                replicate_decision_str: declined.to_string(),
                ..Default::default()
            }),
        ] {
            for delete_marker in [false, true] {
                let shared = empty_resync_shared_state();
                let storage = Arc::new(LoadResyncNodeStore::new("empty-delete", shared.clone()));
                let version_id = Uuid::new_v4();
                let delete = DeletedObjectReplicationInfo {
                    bucket: "no-replication".to_string(),
                    delete_object: ReplicationDeletedObject {
                        object_name: "expired-version".to_string(),
                        version_id: (!delete_marker).then_some(version_id),
                        delete_marker_version_id: delete_marker.then_some(version_id),
                        delete_marker,
                        replication_state: state.clone(),
                        ..Default::default()
                    },
                    ..Default::default()
                };
                let completed = replicate_delete_with_outcome(delete, storage).await;
                assert_eq!(
                    shared.delete_storage_calls.load(Ordering::SeqCst),
                    0,
                    "empty admission must not lock, read, or write storage (marker={delete_marker}, state={state:?})"
                );
                assert!(completed, "an empty delete is a completed no-op");
            }
        }
    }

    #[tokio::test]
    async fn delete_worker_already_purged_source_completes_without_retry() {
        let arn = "arn:test";
        for delete_marker_version in [false, true] {
            for version_id in [Uuid::new_v4(), Uuid::nil()] {
                for error in [
                    EcstoreError::VersionNotFound("source".to_string(), "purged".to_string(), version_id.to_string()),
                    EcstoreError::ObjectNotFound("source".to_string(), "purged".to_string()),
                    EcstoreError::FileVersionNotFound,
                    EcstoreError::FileNotFound,
                ] {
                    let shared = empty_resync_shared_state();
                    *shared.delete_error.lock().expect("delete error lock should not be poisoned") = error;
                    let storage = Arc::new(LoadResyncNodeStore::new("purged-source", shared.clone()));
                    let delete = DeletedObjectReplicationInfo {
                        bucket: "source".to_string(),
                        delete_object: ReplicationDeletedObject {
                            object_name: "purged".to_string(),
                            version_id: (!delete_marker_version).then_some(version_id),
                            delete_marker_version_id: delete_marker_version.then_some(version_id),
                            replication_state: Some(ReplicationState {
                                replicate_decision_str: test_replicate_decision(&[arn]).to_string(),
                                purge_targets: HashMap::from([(arn.to_string(), VersionPurgeStatusType::Complete)]),
                                ..Default::default()
                            }),
                            ..Default::default()
                        },
                        op_type: ReplicationType::Delete,
                        ..Default::default()
                    };

                    assert!(
                        replicate_delete_with_outcome(delete, storage).await,
                        "a confirmed target purge must complete when the source is already absent (marker={delete_marker_version}, version={version_id})"
                    );
                    assert_eq!(
                        shared.delete_storage_calls.load(Ordering::SeqCst),
                        2 + usize::from(!delete_marker_version && !version_id.is_nil()),
                        "the worker must lock and attempt writeback, reading a non-null data version first"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn delete_worker_missing_source_does_not_hide_unfinished_replication() {
        let arn = "arn:test";
        for (version_purge, target_status, error) in [
            (
                true,
                VersionPurgeStatusType::Pending,
                EcstoreError::ObjectNotFound("source".to_string(), "purged".to_string()),
            ),
            (true, VersionPurgeStatusType::Complete, EcstoreError::ErasureWriteQuorum),
            (
                false,
                VersionPurgeStatusType::Empty,
                EcstoreError::ObjectNotFound("source".to_string(), "purged".to_string()),
            ),
        ] {
            let shared = empty_resync_shared_state();
            *shared.delete_error.lock().expect("delete error lock should not be poisoned") = error;
            let storage = Arc::new(LoadResyncNodeStore::new("unfinished-delete", shared));
            let delete = DeletedObjectReplicationInfo {
                bucket: "source".to_string(),
                delete_object: ReplicationDeletedObject {
                    object_name: "purged".to_string(),
                    version_id: version_purge.then(Uuid::new_v4),
                    delete_marker: !version_purge,
                    replication_state: Some(ReplicationState {
                        replicate_decision_str: test_replicate_decision(&[arn]).to_string(),
                        targets: if version_purge {
                            HashMap::new()
                        } else {
                            HashMap::from([(arn.to_string(), ReplicationStatusType::Completed)])
                        },
                        purge_targets: if version_purge {
                            HashMap::from([(arn.to_string(), target_status)])
                        } else {
                            HashMap::new()
                        },
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                op_type: ReplicationType::Delete,
                ..Default::default()
            };

            assert!(
                !replicate_delete_with_outcome(delete, storage).await,
                "unfinished target work, source I/O failures, and marker creation must remain retryable"
            );
        }
    }

    /// Runs one live delete through the worker and returns what it journaled for MRF replay.
    async fn delete_worker_journal(
        delete: DeletedObjectReplicationInfo,
        writeback_error: EcstoreError,
    ) -> Vec<MrfReplicateEntry> {
        let shared = empty_resync_shared_state();
        *shared.delete_error.lock().expect("delete error lock should not be poisoned") = writeback_error;
        run_delete_worker_and_collect_mrf(delete, shared).await
    }

    async fn run_delete_worker_and_collect_mrf(
        delete: DeletedObjectReplicationInfo,
        shared: Arc<LoadResyncSharedState>,
    ) -> Vec<MrfReplicateEntry> {
        let storage = Arc::new(LoadResyncNodeStore::new("delete-worker-journal", shared));
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(4);

        process_replication_operation(
            ReplicationOperation::Delete(Box::new(delete)),
            Arc::new(ReplicationStats::new()),
            storage,
            Arc::new(ReplicationInFlight::default()),
            &mrf_save_tx,
        )
        .await;

        drop(mrf_save_tx);
        let mut journaled = Vec::new();
        while let Some(entry) = mrf_save_rx.recv().await {
            journaled.push(entry);
        }
        journaled
    }

    #[tokio::test]
    async fn delete_worker_retries_the_replication_lock_once_before_journaling() {
        use super::super::replication_event_sink::test_recorder;
        use rustfs_s3_types::EventName;

        test_recorder::install();
        let arn = "arn:test";
        for (failed_locks, expect_mrf) in [(1, false), (3, true)] {
            let shared = empty_resync_shared_state();
            shared.replication_lock_failures.store(failed_locks, Ordering::SeqCst);
            *shared.delete_error.lock().expect("delete error lock should not be poisoned") =
                EcstoreError::ObjectNotFound("source".to_string(), "purged".to_string());
            let version_id = Uuid::new_v4();
            let mut delete = purged_on_target_delete(arn, version_id, VersionPurgeStatusType::Complete);
            let bucket = format!("delete-lock-retry-{failed_locks}");
            delete.bucket.clone_from(&bucket);
            let journaled = run_delete_worker_and_collect_mrf(delete, shared.clone()).await;

            assert_eq!(journaled.len(), usize::from(expect_mrf));
            assert_eq!(shared.replication_lock_failures.load(Ordering::SeqCst), failed_locks.saturating_sub(2));
            let events = test_recorder::recorded_for_bucket(&bucket);
            let not_tracked_name = EventName::ObjectReplicationNotTracked.to_string();
            let not_tracked = events
                .iter()
                .filter(|event| event.event_name == not_tracked_name && event.version_id == Some(version_id));
            assert_eq!(not_tracked.count(), usize::from(expect_mrf));
            if let Some(entry) = journaled.first() {
                assert_eq!(entry.version_id, Some(version_id));
                assert_eq!(entry.target_arns, [arn]);
            }
        }
    }

    #[tokio::test]
    async fn delete_worker_reports_contention_only_if_the_retry_also_expires() {
        use super::super::replication_event_sink::test_recorder;
        use rustfs_s3_types::EventName;

        test_recorder::install();
        let arn = "arn:test";
        let lock_timeout = ReplicationLockTiming::acquire_timeout();
        for recover in [true, false] {
            let shared = empty_resync_shared_state();
            let manager = shared
                .lock_manager
                .as_fast_lock_manager()
                .expect("lock manager must be enabled");
            let bucket = format!("delete-lock-contention-{recover}");
            *shared.delete_error.lock().expect("delete error lock should not be poisoned") =
                EcstoreError::ObjectNotFound(bucket.clone(), "purged".to_string());
            let version_id = Uuid::new_v4();
            let mut delete = purged_on_target_delete(arn, version_id, VersionPurgeStatusType::Complete);
            delete.bucket.clone_from(&bucket);

            let holder = LoadResyncNodeStore::new("replication-lock-holder", shared.clone());
            let lock = holder
                .new_ns_lock(&bucket, &format!("/[replicate]/purged/{version_id}"))
                .await
                .expect("construct competing lock");
            let guard = lock.get_write_lock(lock_timeout).await.expect("acquire competing lock");
            let worker = run_delete_worker_and_collect_mrf(delete, shared);
            let journaled = tokio::time::timeout(lock_timeout * 3 + Duration::from_secs(2), async {
                if recover {
                    let (journaled, ()) = tokio::join!(worker, async {
                        let mut observe = tokio::time::interval(Duration::from_millis(10));
                        while manager.get_metrics().shard_metrics.timeouts == 0 {
                            observe.tick().await;
                        }
                        let events = test_recorder::recorded_for_bucket(&bucket);
                        assert!(events.is_empty(), "the expired first attempt must not emit an event");
                        drop(guard);
                    });
                    journaled
                } else {
                    let journaled = worker.await;
                    drop(guard);
                    journaled
                }
            })
            .await
            .expect("lock contention must have a bounded outcome");

            assert_eq!(manager.get_metrics().shard_metrics.timeouts, if recover { 1 } else { 2 });
            assert_eq!(journaled.len(), usize::from(!recover));
            let not_tracked = EventName::ObjectReplicationNotTracked.to_string();
            assert_eq!(
                test_recorder::recorded_for_bucket(&bucket)
                    .iter()
                    .filter(|event| event.event_name == not_tracked && event.version_id == Some(version_id))
                    .count(),
                usize::from(!recover)
            );
        }
    }

    #[tokio::test]
    async fn object_worker_journals_retryable_attempt_with_original_admission() {
        let storage = Arc::new(LoadResyncNodeStore::new("object-worker-journal", empty_resync_shared_state()));
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(4);
        let version_id = Uuid::new_v4();
        let arn = "arn:rustfs:replication:admitted-target";
        let request = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version_id),
            dsc: test_replicate_decision(&[arn]),
            op_type: ReplicationType::Metadata,
            replication_generation: ReplicationGenerationSnapshot {
                invalid: true,
                ..Default::default()
            },
            ..Default::default()
        };

        process_replication_operation(
            ReplicationOperation::Object(Box::new(request)),
            Arc::new(ReplicationStats::new()),
            storage,
            Arc::new(ReplicationInFlight::default()),
            &mrf_save_tx,
        )
        .await;

        let entry = mrf_save_rx
            .try_recv()
            .expect("retryable metadata work must be kept for MRF replay");
        assert_eq!((entry.bucket.as_str(), entry.object.as_str()), ("source", "object"));
        assert_eq!(entry.op, MrfOpKind::Metadata);
        assert_eq!(entry.version_id, Some(version_id));
        assert_eq!(entry.target_arns, [arn]);
        assert!(mrf_save_rx.try_recv().is_err());
    }

    fn pending_status_writeback_fixture(
        arn: &str,
        version_id: Uuid,
    ) -> (PendingReplicationStatusWriteback, ReplicationGenerationSnapshot, ObjectInfo) {
        let generation = ReplicationGenerationSnapshot {
            timestamp: Some("2026-12-18T00:00:00Z".to_string()),
            mutation_id: Some(Uuid::new_v4().to_string()),
            payload_fingerprint: Some([7_u8; 32]),
            invalid: false,
        };
        let source = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version_id),
            replication_status_internal: Some(format!("{arn}=PENDING;")),
            etag: Some("9a0364b9e99bb480dd25e1f0284c8555".to_string()),
            size: 4,
            actual_size: 4,
            ..Default::default()
        };
        let pending = PendingReplicationStatusWriteback {
            replication_generation: generation.clone(),
            replication_status_internal: Some(format!("{arn}=COMPLETED;")),
            expected_target_statuses: HashMap::from([(arn.to_string(), ReplicationStatusType::Pending)]),
            expected_resync_stamps: HashMap::new(),
            expected_target_version_ledger: HashMap::new(),
            expected_expired_retention_rejections: HashMap::new(),
            target_version_ledger: vec![(arn.to_string(), "target-assigned".to_string())],
            resync_stamps: Vec::new(),
            expired_retention_rejections: Vec::new(),
            target_statuses: HashMap::from([(arn.to_string(), ReplicationStatusType::Completed)]),
            replication_status: ReplicationStatusType::Completed,
        };
        (pending, generation, source)
    }

    #[tokio::test]
    async fn object_worker_journals_pending_status_writeback_without_fast_retry() {
        let arn = "arn:rustfs:replication:us-east-1:target:pending-writeback";
        let version_id = Uuid::new_v4();
        let (pending, _, _) = pending_status_writeback_fixture(arn, version_id);
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        let (retry_tx, mut retry_rx) = mpsc::channel(16);
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(16);
        let fast_retry = FastRetryContext::with_config(retry_tx, 16, Duration::from_millis(5));
        let obj = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version_id),
            op_type: ReplicationType::Object,
            dsc: test_replicate_decision(&[arn]),
            ..Default::default()
        };
        let retry_key = ReplicationInFlightKey::from(&obj);
        let (_, permit) = fast_retry.try_reserve_retry(&retry_key).expect("seed an in-process retry");
        drop(permit);
        let backlog = ReplicationBacklogGuard::for_object(stats.clone(), &obj);
        let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), &obj);

        handle_object_replication_disposition(
            ReplicationAttemptDisposition::Retry,
            Some(pending.clone()),
            ObjectRetryDispositionContext {
                object: Box::new(obj),
                stats,
                in_flight,
                mrf_save_tx: &mrf_save_tx,
                fast_retry: Some(&fast_retry),
                backlog,
                in_flight_guard,
            },
        )
        .await;

        let journaled = mrf_save_rx
            .try_recv()
            .expect("the failed status write must journal its kept target verdict");
        assert_eq!((journaled.bucket.as_str(), journaled.object.as_str()), ("source", "object"));
        assert_eq!(journaled.version_id, Some(version_id));
        assert_eq!(journaled.target_arns, [arn]);
        assert_eq!(journaled.pending_replication_status_writeback, Some(pending));
        assert!(fast_retry.attempts.lock().expect("fast retry attempts").is_empty());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), retry_rx.recv())
                .await
                .is_err(),
            "a pending status writeback must not hot-loop via fast_retry"
        );
    }

    #[tokio::test]
    async fn mrf_replay_persists_pending_status_writeback_without_target_io() {
        use rustfs_utils::http::metadata_compat::get_str;
        use rustfs_utils::http::{SUFFIX_REPLICATION_STATUS, SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX};

        let arn = "arn:rustfs:replication:us-east-1:target:replayed-writeback";
        let version_id = Uuid::new_v4();
        let (pending, generation, source) = pending_status_writeback_fixture(arn, version_id);
        let shared = empty_resync_shared_state();
        *shared.current_object_info.lock().expect("object info lock") = Some(source);
        let storage = Arc::new(LoadResyncNodeStore::new("pending-writeback-replay", shared.clone()));
        let entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "object".to_string(),
            version_id: Some(version_id),
            op: MrfOpKind::Object,
            target_arns: vec![arn.to_string()],
            retry_count: 2,
            pending_replication_status_writeback: Some(pending.clone()),
            ..Default::default()
        };
        let mut retained = Vec::new();

        let admission = replay_mrf_entry(&entry, &storage, &mut retained).await;
        assert_eq!(admission, Some(ReplicationQueueAdmission::Queued));
        assert!(retained.is_empty(), "a persisted verdict consumes the MRF entry");
        let eval = shared
            .last_put_eval
            .lock()
            .expect("eval lock")
            .clone()
            .expect("metadata write");
        assert_eq!(get_str(&eval, SUFFIX_REPLICATION_STATUS), pending.replication_status_internal.clone());
        let ledger_key = format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{arn}");
        assert_eq!(get_str(&eval, &ledger_key).as_deref(), Some("target-assigned"));
        assert_eq!(*shared.last_put_generation.lock().expect("generation lock"), Some(generation));

        *shared.put_metadata_result.lock().expect("put metadata result lock") = Some(EcstoreError::ErasureReadQuorum);
        let admission = replay_mrf_entry(&entry, &storage, &mut retained).await;
        assert_eq!(
            admission,
            Some(ReplicationQueueAdmission::Missed),
            "a failed replay must keep the pending entry for another attempt"
        );
    }

    fn purged_on_target_delete(
        arn: &str,
        version_id: Uuid,
        target_status: VersionPurgeStatusType,
    ) -> DeletedObjectReplicationInfo {
        DeletedObjectReplicationInfo {
            bucket: "source".to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "purged".to_string(),
                version_id: Some(version_id),
                replication_state: Some(ReplicationState {
                    replicate_decision_str: test_replicate_decision(&[arn]).to_string(),
                    purge_targets: HashMap::from([(arn.to_string(), target_status)]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            op_type: ReplicationType::Delete,
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn delete_worker_journals_a_delete_whose_source_writeback_lost_the_object_lock() {
        let arn = "arn:test";
        let version_id = Uuid::new_v4();
        // A bulk delete of the same key still holds the object lock.
        let lock_timeout = EcstoreError::Lock(rustfs_lock::LockError::internal(
            "Lock acquisition timeout for resource 'source/purged@latest' after 5s".to_string(),
        ));

        let journaled =
            delete_worker_journal(purged_on_target_delete(arn, version_id, VersionPurgeStatusType::Complete), lock_timeout).await;

        assert_eq!(
            journaled.len(),
            1,
            "a delete whose result never reached the source must be kept for replay"
        );
        let entry = &journaled[0];
        assert_eq!((entry.bucket.as_str(), entry.object.as_str()), ("source", "purged"));
        assert_eq!(entry.version_id, Some(version_id));
        assert_eq!(entry.op, MrfOpKind::Delete);
        assert_eq!(entry.target_arns, vec![arn.to_string()]);
    }

    #[tokio::test]
    async fn delete_worker_does_not_journal_deletes_other_paths_own() {
        let arn = "arn:test";
        let source_gone = || EcstoreError::ObjectNotFound("source".to_string(), "purged".to_string());

        let completed = delete_worker_journal(
            purged_on_target_delete(arn, Uuid::new_v4(), VersionPurgeStatusType::Complete),
            source_gone(),
        )
        .await;
        assert!(completed.is_empty(), "a completed delete must not be replayed");

        let target_pending = delete_worker_journal(
            purged_on_target_delete(arn, Uuid::new_v4(), VersionPurgeStatusType::Pending),
            source_gone(),
        )
        .await;
        assert!(
            target_pending.is_empty(),
            "unfinished target work is recorded in the source state for the scanner, not journaled per delete"
        );
    }

    #[tokio::test]
    async fn delete_worker_preserves_persisted_admission_without_live_config() {
        let arn = "arn:test";
        for state in [
            ReplicationState {
                replicate_decision_str: test_replicate_decision(&[arn]).to_string(),
                ..Default::default()
            },
            ReplicationState {
                targets: HashMap::from([(arn.to_string(), ReplicationStatusType::Pending)]),
                ..Default::default()
            },
            ReplicationState {
                purge_targets: HashMap::from([(arn.to_string(), VersionPurgeStatusType::Pending)]),
                ..Default::default()
            },
        ] {
            let shared = empty_resync_shared_state();
            let storage = Arc::new(LoadResyncNodeStore::new("pending-delete", shared.clone()));
            let delete = DeletedObjectReplicationInfo {
                bucket: "no-live-config".to_string(),
                delete_object: ReplicationDeletedObject {
                    object_name: "pending-version".to_string(),
                    version_id: Some(Uuid::new_v4()),
                    replication_state: Some(state),
                    ..Default::default()
                },
                ..Default::default()
            };
            assert!(
                !replicate_delete_with_outcome(delete, storage).await,
                "the injected storage failure must retain admitted work for retry"
            );
            assert!(shared.delete_storage_calls.load(Ordering::SeqCst) > 0);
        }
    }

    #[tokio::test]
    async fn delete_worker_rejects_malformed_empty_admission() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("invalid-delete", shared.clone()));
        let delete = DeletedObjectReplicationInfo {
            bucket: "no-replication".to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "invalid-decision".to_string(),
                version_id: Some(Uuid::new_v4()),
                replication_state: Some(ReplicationState {
                    replicate_decision_str: "invalid".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ..Default::default()
        };
        assert!(
            !replicate_delete_with_outcome(delete, storage).await,
            "malformed decisions must not be acknowledged as empty work"
        );
        assert_eq!(shared.delete_storage_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn resync_status_observes_peer_cancellation_after_cached_pending_intent() {
        let bucket = "startup-cancel-race";
        let shared = empty_resync_shared_state();
        *shared.data.lock().expect("test data lock should not be poisoned") =
            resync_test_metadata_with_status(bucket, ResyncStatusType::ResyncPending);
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;

        let cached = pool
            .get_bucket_resync_status(bucket)
            .await
            .expect("read the pending intent before peer cancellation");
        assert_eq!(cached.targets_map["arn:test"].resync_status, ResyncStatusType::ResyncPending);
        pool.resyncer.status_map.write().await.insert(bucket.to_string(), cached);

        *shared.data.lock().expect("test data lock should not be poisoned") =
            resync_test_metadata_with_status(bucket, ResyncStatusType::ResyncCanceled);
        let visible = pool
            .get_bucket_resync_status(bucket)
            .await
            .expect("status queries should observe a peer's durable cancellation");
        assert_eq!(visible.targets_map["arn:test"].resync_status, ResyncStatusType::ResyncCanceled);

        let durable = pool
            .read_durable_bucket_resync_status(bucket)
            .await
            .expect("the lock-protected status read should bypass the stale cache");
        assert_eq!(durable.targets_map["arn:test"].resync_status, ResyncStatusType::ResyncCanceled);
        assert_eq!(shared.read_count.load(Ordering::SeqCst), 3);
    }

    async fn hold_resync_runtime_lock(
        shared: &Arc<LoadResyncSharedState>,
        bucket: &str,
        arn: &str,
    ) -> rustfs_lock::NamespaceLockGuard {
        let lock =
            rustfs_lock::NamespaceLock::with_local_manager("resync-start-blocker".to_string(), shared.lock_manager.clone());
        let lock = rustfs_lock::NamespaceLockWrapper::new(
            lock,
            rustfs_lock::ObjectKey::new(
                ReplicationMetadataStore::rustfs_meta_bucket().to_string(),
                ReplicationMetadataStore::resync_lock_key(bucket, arn),
            ),
            "blocker".to_string(),
        );
        lock.get_write_lock(Duration::from_secs(1))
            .await
            .expect("test should hold the runtime resync lock")
    }

    fn test_resync_opts(bucket: &str, arn: &str, id: &str) -> ResyncOpts {
        ResyncOpts {
            bucket: bucket.to_string(),
            arn: arn.to_string(),
            resync_id: id.to_string(),
            resync_before: Some(OffsetDateTime::UNIX_EPOCH),
        }
    }

    #[tokio::test]
    async fn concurrent_resync_starts_accept_one_id_and_reject_the_other() {
        let shared = empty_resync_shared_state();
        let first_pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let second_pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-b", shared.clone()))).await;
        let _runtime_guard = hold_resync_runtime_lock(&shared, "atomic-start", "arn:test").await;

        let first = first_pool
            .clone()
            .start_bucket_resync(test_resync_opts("atomic-start", "arn:test", "run-a"));
        let second = second_pool
            .clone()
            .start_bucket_resync(test_resync_opts("atomic-start", "arn:test", "run-b"));
        let (first, second) = tokio::join!(first, second);

        let (accepted_id, conflict) = match (first, second) {
            (Ok(()), Err(conflict)) => ("run-a", conflict),
            (Err(conflict), Ok(())) => ("run-b", conflict),
            outcome => panic!("exactly one concurrent start should be accepted: {outcome:?}"),
        };
        assert_eq!(resync_start_conflict_id(&conflict), Some(accepted_id));

        let persisted = decode_resync_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("accepted status should be persisted");
        assert_eq!(persisted.targets_map["arn:test"].resync_id, accepted_id);
        assert_eq!(persisted.targets_map["arn:test"].resync_status, ResyncStatusType::ResyncPending);
        assert_eq!(
            first_pool.resyncer.status_map.read().await["atomic-start"].targets_map["arn:test"].resync_id,
            accepted_id
        );
        assert_eq!(
            second_pool.resyncer.status_map.read().await["atomic-start"].targets_map["arn:test"].resync_id,
            accepted_id
        );
    }

    #[tokio::test]
    async fn same_resync_id_retry_is_idempotent_without_rewriting_status() {
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let _runtime_guard = hold_resync_runtime_lock(&shared, "same-id", "arn:test").await;
        let opts = test_resync_opts("same-id", "arn:test", "run-a");

        pool.clone()
            .start_bucket_resync(opts.clone())
            .await
            .expect("first start should be accepted");
        let first_status = pool
            .resyncer
            .status_map
            .read()
            .await
            .get("same-id")
            .expect("accepted status should be published")
            .targets_map["arn:test"]
            .clone();

        pool.clone()
            .start_bucket_resync(opts)
            .await
            .expect("same ID retry should be accepted idempotently");
        let retried_status = pool
            .resyncer
            .status_map
            .read()
            .await
            .get("same-id")
            .expect("retried status should remain published")
            .targets_map["arn:test"]
            .clone();

        assert_eq!(shared.write_count.load(Ordering::SeqCst), 1);
        assert_eq!(retried_status.resync_id, first_status.resync_id);
        assert_eq!(retried_status.start_time, first_status.start_time);
        assert_eq!(retried_status.resync_status, ResyncStatusType::ResyncPending);
        assert_eq!(pool.resyncer.cancel_tokens.read().await.len(), 1);
    }

    #[tokio::test]
    async fn batch_cancel_only_stops_the_matching_active_resync_run() {
        let shared = empty_resync_shared_state();
        let first = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let peer = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-b", shared))).await;
        let bucket = "batch-conditional-cancel";
        let arn = "arn:target";
        // The wire format maps the Unix epoch to an absent cutoff. Use a
        // real cutoff so dropping it actually changes the cancellation key.
        let cutoff = Some(OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap());
        let mut old = test_resync_opts(bucket, arn, "old");
        old.resync_before = cutoff;
        let mut next = test_resync_opts(bucket, arn, "next");
        next.resync_before = cutoff;
        assert!(first.clone().admit_bucket_resync(old.clone()).await.expect("admit old run"));
        first
            .resyncer
            .mark_status(
                ResyncStatusType::ResyncCompleted,
                old.clone(),
                first.storage.clone(),
                &NamespaceLockFence::new(),
            )
            .await
            .expect("complete old run");
        let completed = peer
            .read_durable_bucket_resync_status(bucket)
            .await
            .expect("read completed run");
        assert_eq!(completed.targets_map[arn].resync_status, ResyncStatusType::ResyncCompleted);
        let started = completed.targets_map[arn].start_time.unwrap();
        assert!(
            !peer
                .clone()
                .cancel_bucket_resync_run(old.clone(), started)
                .await
                .expect("late cancel")
        );
        assert!(peer.clone().admit_bucket_resync(next.clone()).await.expect("admit next run"));
        assert!(
            !first
                .clone()
                .cancel_bucket_resync_run(old.clone(), started)
                .await
                .expect("stale cancel")
        );
        let active = first.read_durable_bucket_resync_status(bucket).await.expect("read successor");
        assert_eq!(active.targets_map[arn].resync_id, "next");
        assert_eq!(active.targets_map[arn].resync_before_date, cutoff);
        assert_eq!(active.targets_map[arn].resync_status, ResyncStatusType::ResyncPending);
        let successor = active.targets_map[arn].start_time.unwrap();
        let mut mismatched = next.clone();
        mismatched.resync_before = None;
        assert!(!peer.clone().cancel_bucket_resync_run(mismatched, successor).await.unwrap());
        assert!(
            first
                .clone()
                .cancel_bucket_resync_run(next.clone(), successor)
                .await
                .expect("cancel successor")
        );
        assert!(
            !peer
                .clone()
                .cancel_bucket_resync_run(next, successor)
                .await
                .expect("repeat cancel")
        );
        let canceled = peer
            .read_durable_bucket_resync_status(bucket)
            .await
            .expect("read canceled run");
        assert_eq!(canceled.targets_map[arn].resync_status, ResyncStatusType::ResyncCanceled);
        // A legacy reset can reuse A's ID and cutoff after B. It must not
        // become cancelable with the first A's receipt.
        assert!(peer.clone().admit_bucket_resync(old.clone()).await.unwrap());
        assert!(!first.clone().cancel_bucket_resync_run(old, started).await.unwrap());
        let reused = peer.read_durable_bucket_resync_status(bucket).await.unwrap();
        assert_eq!(reused.targets_map[arn].resync_status, ResyncStatusType::ResyncPending);
        assert_ne!(reused.targets_map[arn].start_time, Some(started));
    }

    #[test]
    fn batch_result_keeps_progress_without_recording_object_names_or_backend_errors() {
        let run = format!("batch-{}", Uuid::new_v4());
        let cutoff = OffsetDateTime::now_utc();
        let target = TargetReplicationResyncStatus {
            resync_id: run.clone(),
            resync_before_date: Some(cutoff),
            start_time: Some(cutoff),
            bucket: "batch-source".into(),
            object: "private-object".into(),
            error: Some("private-backend".into()),
            replicated_count: 17,
            failed_count: 1,
            resync_status: ResyncStatusType::ResyncFailed,
            ..Default::default()
        };
        let bytes = encode_resync_file(&super::batch_result("arn:target", &target)).unwrap();
        assert!(!String::from_utf8_lossy(&bytes).contains("private-"));
        let saved = decode_resync_file(&bytes).unwrap();
        let archived = &saved.targets_map["arn:target"];
        assert_eq!((archived.replicated_count, archived.failed_count), (17, 1));
        assert_eq!(archived.resync_status, ResyncStatusType::ResyncFailed);
        assert_eq!(archived.start_time, Some(cutoff));
        assert_eq!(archived.resync_before_date, Some(cutoff));
        let key = |id, date| super::ReplicationMetadataStore::batch_result_path("batch-source", id, date);
        assert_ne!(key(&run, Some(cutoff)), key(&run, Some(OffsetDateTime::UNIX_EPOCH)));
        assert!(key("batch-../../result", Some(cutoff)).is_none());
        assert!(key(&run, None).is_none());
    }

    /// Removing a target on node A must cancel only A's intent. Node A's cached
    /// status map predates node B's admission, so a cancel that persisted the
    /// cache would erase B's durable restart intent for `arn:second`.
    #[tokio::test]
    async fn removed_target_cancel_preserves_intents_admitted_on_other_nodes() {
        let shared = empty_resync_shared_state();
        let node_a = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let node_b = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-b", shared.clone()))).await;
        let bucket = "removed-target-cancel";

        assert!(
            node_a
                .clone()
                .admit_bucket_resync(test_resync_opts(bucket, "arn:first", "run-a"))
                .await
                .expect("node A admission should persist")
        );
        assert!(
            node_b
                .clone()
                .admit_bucket_resync(test_resync_opts(bucket, "arn:second", "run-b"))
                .await
                .expect("node B admission should persist")
        );
        assert!(
            !node_a.resyncer.status_map.read().await[bucket]
                .targets_map
                .contains_key("arn:second"),
            "precondition: node A's cache must be stale relative to node B's admission"
        );

        let canceled = node_a
            .clone()
            .cancel_bucket_resync_for_removed_target(bucket, "arn:first")
            .await
            .expect("cancel should succeed");
        assert_eq!(canceled.map(|opts| opts.resync_id), Some("run-a".to_string()));

        let persisted = decode_resync_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("persisted status should decode");
        assert_eq!(persisted.targets_map["arn:first"].resync_status, ResyncStatusType::ResyncCanceled);
        assert_eq!(persisted.targets_map["arn:second"].resync_status, ResyncStatusType::ResyncPending);
        assert_eq!(persisted.targets_map["arn:second"].resync_id, "run-b");
        // Cache convergence is per-target: only the removed ARN is written
        // back (a running target's cached progress counters stay
        // authoritative), so node A's cache reflects the cancel while the
        // persisted document remains the authority for `arn:second`.
        assert_eq!(
            node_a.resyncer.status_map.read().await[bucket].targets_map["arn:first"].resync_status,
            ResyncStatusType::ResyncCanceled
        );

        let untouched = node_a
            .clone()
            .cancel_bucket_resync_for_removed_target(bucket, "arn:first")
            .await
            .expect("cancel of a terminal intent should be a no-op");
        assert!(untouched.is_none());
        assert!(
            node_a
                .clone()
                .cancel_bucket_resync_for_removed_target(bucket, "arn:missing")
                .await
                .expect("cancel of an unknown arn should be a no-op")
                .is_none()
        );
    }

    /// The reviewer's resurrect scenario: after node A cancels `arn:first`, a
    /// status write from node B — whose cache still holds the pre-cancel map —
    /// must not flip `arn:first` back to `Pending` on disk. `mark_status` now
    /// persists through the CAS with per-target guards instead of blind-saving
    /// its cached whole-bucket map.
    #[tokio::test]
    async fn stale_peer_status_write_cannot_resurrect_canceled_intent() {
        let shared = empty_resync_shared_state();
        let node_a = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let node_b = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-b", shared.clone()))).await;
        let bucket = "stale-peer-write";

        assert!(
            node_a
                .clone()
                .admit_bucket_resync(test_resync_opts(bucket, "arn:first", "run-a"))
                .await
                .expect("node A admission should persist")
        );
        assert!(
            node_b
                .clone()
                .admit_bucket_resync(test_resync_opts(bucket, "arn:second", "run-b"))
                .await
                .expect("node B admission should persist")
        );
        // Seed node B's stale cache: it saw the map before A's cancel.
        let pre_cancel = decode_resync_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("pre-cancel status should decode");
        node_b
            .resyncer
            .status_map
            .write()
            .await
            .insert(bucket.to_string(), pre_cancel);

        node_a
            .clone()
            .cancel_bucket_resync_for_removed_target(bucket, "arn:first")
            .await
            .expect("cancel should succeed")
            .expect("cancel should report the canceled run");

        node_b
            .resyncer
            .mark_status(
                ResyncStatusType::ResyncStarted,
                test_resync_opts(bucket, "arn:second", "run-b"),
                node_b.storage.clone(),
                &NamespaceLockFence::new(),
            )
            .await
            .expect("peer status write should succeed");

        let persisted = decode_resync_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("persisted status should decode");
        assert_eq!(
            persisted.targets_map["arn:first"].resync_status,
            ResyncStatusType::ResyncCanceled,
            "peer's stale cache must not resurrect the canceled intent"
        );
        assert_eq!(persisted.targets_map["arn:second"].resync_status, ResyncStatusType::ResyncStarted);

        // And the reverse guard: a stale write for the canceled target itself
        // is refused outright.
        node_b
            .resyncer
            .mark_status(
                ResyncStatusType::ResyncStarted,
                test_resync_opts(bucket, "arn:first", "run-a"),
                node_b.storage.clone(),
                &NamespaceLockFence::new(),
            )
            .await
            .expect("guarded status write should be skipped, not fail");
        let persisted = decode_resync_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("persisted status should decode");
        assert_eq!(persisted.targets_map["arn:first"].resync_status, ResyncStatusType::ResyncCanceled);
        assert_eq!(
            node_b.resyncer.status_map.read().await[bucket].targets_map["arn:first"].resync_status,
            ResyncStatusType::ResyncCanceled,
            "the refused writer's cache must converge to the persisted terminal state"
        );
    }

    #[tokio::test]
    async fn admitted_resync_waits_for_target_metadata_commit_before_activation() {
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let _runtime_guard = hold_resync_runtime_lock(&shared, "two-phase-start", "arn:test").await;
        let opts = test_resync_opts("two-phase-start", "arn:test", "run-a");

        let new_run = pool
            .clone()
            .admit_bucket_resync(opts.clone())
            .await
            .expect("admission should persist the intent");
        assert!(new_run);
        assert!(pool.resyncer.cancel_tokens.read().await.is_empty());
        assert_eq!(shared.write_count.load(Ordering::SeqCst), 1);

        pool.clone()
            .activate_bucket_resync(opts, false)
            .await
            .expect("activation should start the admitted run");
        assert_eq!(pool.resyncer.cancel_tokens.read().await.len(), 1);
    }

    #[tokio::test]
    async fn same_id_retry_after_restart_recreates_missing_runtime_task() {
        let shared = empty_resync_shared_state();
        let mut persisted = BucketReplicationResyncStatus::new();
        persisted.targets_map.insert(
            "arn:test".to_string(),
            TargetReplicationResyncStatus {
                bucket: "restart-retry".to_string(),
                resync_id: "run-a".to_string(),
                resync_status: ResyncStatusType::ResyncPending,
                ..Default::default()
            },
        );
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_resync_file(&persisted).expect("restart status should encode");
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let _runtime_guard = hold_resync_runtime_lock(&shared, "restart-retry", "arn:test").await;

        pool.clone()
            .start_bucket_resync(test_resync_opts("restart-retry", "arn:test", "run-a"))
            .await
            .expect("same ID retry should recover an accepted run");

        assert_eq!(shared.write_count.load(Ordering::SeqCst), 0);
        assert_eq!(pool.resyncer.cancel_tokens.read().await.len(), 1);
        assert_eq!(
            pool.resyncer.status_map.read().await["restart-retry"].targets_map["arn:test"].resync_id,
            "run-a"
        );
    }

    #[tokio::test]
    async fn same_completed_resync_id_retry_does_not_restart_work() {
        let shared = empty_resync_shared_state();
        let mut persisted = BucketReplicationResyncStatus::new();
        persisted.targets_map.insert(
            "arn:test".to_string(),
            TargetReplicationResyncStatus {
                bucket: "completed-retry".to_string(),
                resync_id: "run-a".to_string(),
                resync_status: ResyncStatusType::ResyncCompleted,
                ..Default::default()
            },
        );
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_resync_file(&persisted).expect("completed status should encode");
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;

        pool.clone()
            .start_bucket_resync(test_resync_opts("completed-retry", "arn:test", "run-a"))
            .await
            .expect("completed same ID retry should remain idempotent");

        assert_eq!(shared.write_count.load(Ordering::SeqCst), 0);
        assert!(pool.resyncer.cancel_tokens.read().await.is_empty());
        assert_eq!(
            pool.resyncer.status_map.read().await["completed-retry"].targets_map["arn:test"].resync_status,
            ResyncStatusType::ResyncCompleted
        );
    }

    #[tokio::test]
    async fn start_failure_does_not_publish_or_persist_requested_id() {
        let shared = empty_resync_shared_state();
        shared.fail_next_write.store(true, Ordering::SeqCst);
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;

        let error = pool
            .clone()
            .start_bucket_resync(test_resync_opts("failed-start", "arn:test", "run-a"))
            .await
            .expect_err("metadata save failure should reject the start");

        assert!(matches!(error, EcstoreError::Unexpected));
        assert!(shared.data.lock().expect("test data lock should not be poisoned").is_empty());
        assert!(!pool.resyncer.status_map.read().await.contains_key("failed-start"));
        assert_eq!(shared.write_count.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn canceled_start_request_finishes_accepted_transaction() {
        let shared = empty_resync_shared_state();
        shared.block_next_write.store(true, Ordering::SeqCst);
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
        let _runtime_guard = hold_resync_runtime_lock(&shared, "canceled-start", "arn:test").await;

        let start_pool = pool.clone();
        let start = tokio::spawn(async move {
            start_pool
                .start_bucket_resync(test_resync_opts("canceled-start", "arn:test", "run-a"))
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), shared.write_started.notified())
            .await
            .expect("start transaction should reach the durable write");
        start.abort();
        assert!(start.await.expect_err("caller task should be canceled").is_cancelled());
        shared.allow_write.notify_one();

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if pool.resyncer.status_map.read().await.contains_key("canceled-start") {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("detached admission transaction should finish after caller cancellation");
        assert_eq!(shared.write_count.load(Ordering::SeqCst), 1);
        assert_eq!(
            pool.resyncer.status_map.read().await["canceled-start"].targets_map["arn:test"].resync_id,
            "run-a"
        );
    }

    #[tokio::test]
    async fn resync_recount_old_worker_cas_preserves_newer_cached_progress() {
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node", shared.clone()))).await;
        let bucket = "late-resync-status";
        let arn = "arn:test";
        let old_opts = test_resync_opts(bucket, arn, "old");
        pool.clone()
            .admit_bucket_resync(old_opts.clone())
            .await
            .expect("admit old run");
        pool.resyncer
            .mark_status(
                ResyncStatusType::ResyncCompleted,
                old_opts.clone(),
                pool.storage.clone(),
                &NamespaceLockFence::new(),
            )
            .await
            .expect("complete old run");

        shared.read_count.store(0, Ordering::SeqCst);
        shared.delay_first_read.store(true, Ordering::SeqCst);
        shared.hold_first_read.store(true, Ordering::SeqCst);
        let read_started = shared.first_read_started.notified();
        tokio::pin!(read_started);
        read_started.as_mut().enable();
        let old_pool = pool.clone();
        let old_writer = tokio::spawn(async move {
            old_pool
                .resyncer
                .mark_status(
                    ResyncStatusType::ResyncCompleted,
                    old_opts,
                    old_pool.storage.clone(),
                    &NamespaceLockFence::new(),
                )
                .await
        });
        tokio::time::timeout(Duration::from_secs(10), read_started)
            .await
            .expect("old writer should pause before reading durable status");

        let new_opts = test_resync_opts(bucket, arn, "new");
        pool.clone()
            .admit_bucket_resync(new_opts.clone())
            .await
            .expect("admit new run");
        let progress = TargetReplicationResyncStatus {
            replicated_count: 3,
            replicated_size: 12,
            ..Default::default()
        };
        pool.resyncer.record_progress(&new_opts, [progress]).await;
        shared.allow_first_read.notify_one();
        old_writer
            .await
            .expect("old writer should finish")
            .expect("stale write should be skipped");

        let persisted = pool
            .read_durable_bucket_resync_status(bucket)
            .await
            .expect("read durable new intent");
        assert_eq!(persisted.targets_map[arn].resync_id, "new");
        assert_eq!(persisted.targets_map[arn].replicated_count, 0);
        let cached = pool
            .get_bucket_resync_status(bucket)
            .await
            .expect("read new run's cached progress");
        assert_eq!(cached.targets_map[arn].resync_id, "new");
        assert_eq!(
            (cached.targets_map[arn].replicated_count, cached.targets_map[arn].replicated_size),
            (3, 12)
        );
    }

    #[tokio::test]
    async fn concurrent_resync_status_cas_preserves_both_mutations() {
        let shared = empty_resync_shared_state();
        let mut seeded = BucketReplicationResyncStatus::new();
        for arn in ["arn:a", "arn:b"] {
            seeded.targets_map.insert(
                arn.to_string(),
                TargetReplicationResyncStatus {
                    bucket: "cas-race".to_string(),
                    resync_id: format!("run-{arn}"),
                    resync_status: ResyncStatusType::ResyncPending,
                    ..Default::default()
                },
            );
        }
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_resync_file(&seeded).expect("seeded resync status should encode");
        shared.empty_object_exists.store(true, Ordering::SeqCst);
        shared.etag_revision.store(1, Ordering::SeqCst);
        shared.block_next_write.store(true, Ordering::SeqCst);
        let node_a = Arc::new(LoadResyncNodeStore::new("cas-node-a", shared.clone()));
        let node_b = Arc::new(LoadResyncNodeStore::new("cas-node-b", shared.clone()));

        let writer_a = tokio::spawn(async move {
            update_resync_status_cas("cas-race", node_a, |status| {
                status
                    .targets_map
                    .get_mut("arn:a")
                    .expect("seeded target A should exist")
                    .resync_status = ResyncStatusType::ResyncCanceled;
                Ok(true)
            })
            .await
        });

        tokio::time::timeout(Duration::from_secs(10), shared.write_started.notified())
            .await
            .expect("writer A should pause after its precondition check");

        let mut writer_b = tokio::spawn(async move {
            update_resync_status_cas("cas-race", node_b, |status| {
                status
                    .targets_map
                    .get_mut("arn:b")
                    .expect("seeded target B should exist")
                    .resync_status = ResyncStatusType::ResyncCompleted;
                Ok(true)
            })
            .await
        });
        let writer_b_before_release = tokio::time::timeout(Duration::from_millis(250), &mut writer_b).await.ok();

        shared.allow_write.notify_one();
        writer_a
            .await
            .expect("writer A task should finish")
            .expect("writer A should report a successful conditional save");
        match writer_b_before_release {
            Some(result) => result,
            None => writer_b.await,
        }
        .expect("writer B task should finish")
        .expect("writer B should retry and save its mutation");

        let persisted = decode_resync_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("persisted resync status should decode");
        assert_eq!(persisted.targets_map["arn:a"].resync_status, ResyncStatusType::ResyncCanceled);
        assert_eq!(persisted.targets_map["arn:b"].resync_status, ResyncStatusType::ResyncCompleted);
        assert!(!shared.last_put_no_lock.load(Ordering::SeqCst));
    }

    #[test]
    fn replication_queue_admission_combines_target_results() {
        let mut admission = ReplicationQueueAdmission::Skipped;

        admission.merge(ReplicationQueueAdmission::Queued);
        assert_eq!(admission, ReplicationQueueAdmission::Queued);

        admission.merge(ReplicationQueueAdmission::Missed);
        assert_eq!(admission, ReplicationQueueAdmission::Missed);
    }

    #[tokio::test]
    async fn heal_queue_marks_missing_versioning_state_as_missed() {
        use super::super::replication_target_boundary::BucketTargets;
        use rustfs_gateway_types::dto::Status;
        use rustfs_gateway_types::persistence::{
            PersistedReplicationConfiguration, PersistedReplicationDestination, PersistedReplicationRule,
            PersistedReplicationStatus,
        };

        let arn = "arn:rustfs:replication:us-east-1:target:bucket";
        let result = queue_replication_heal_internal(
            "missing-versioning-state",
            ObjectInfo {
                bucket: "missing-versioning-state".to_string(),
                name: "object".to_string(),
                version_id: Some(Uuid::new_v4()),
                version_purge_status: super::super::replication_filemeta_boundary::VersionPurgeStatusType::Pending,
                mod_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            },
            ReplicationConfig::new(
                Some(PersistedReplicationConfiguration {
                    role: String::new(),
                    rules: vec![PersistedReplicationRule {
                        delete_marker_replication: None,
                        delete_replication: Some(PersistedReplicationStatus {
                            status: Status::ENABLED.to_string(),
                        }),
                        destination: PersistedReplicationDestination {
                            bucket: arn.to_string(),
                            ..Default::default()
                        },
                        existing_object_replication: None,
                        filter: None,
                        id: Some("delete".to_string()),
                        prefix: Some(String::new()),
                        priority: Some(1),
                        source_selection_criteria: None,
                        status: Status::ENABLED.to_string(),
                    }],
                }),
                Some(BucketTargets::default()),
            ),
            0,
        )
        .await;

        assert_eq!(result.admission, ReplicationQueueAdmission::Missed);
    }

    #[tokio::test]
    async fn queue_replica_task_counts_mrf_pending_backlog_when_worker_queue_is_full() {
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared))).await;
        let (tx, _rx) = mpsc::channel(1);
        tx.try_send(ReplicationOperation::Object(Box::new(ReplicateObjectInfo {
            bucket: "runtime-backlog".to_string(),
            name: "already-buffered".to_string(),
            size: 1,
            op_type: ReplicationType::Object,
            ..Default::default()
        })))
        .expect("test setup should fill the worker queue");
        pool.workers.write().await.push(tx);

        let admission = pool
            .queue_replica_task(ReplicateObjectInfo {
                bucket: "runtime-backlog".to_string(),
                name: "fallback-object".to_string(),
                size: 2048,
                op_type: ReplicationType::Object,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
                ..Default::default()
            })
            .await;

        assert_eq!(admission, ReplicationQueueAdmission::Queued);
        let queued = pool.stats.get_latest_replication_stats("runtime-backlog").await;
        assert_eq!(queued.replication_stats.q_stat.curr.count, 1);
        assert_eq!(queued.replication_stats.q_stat.curr.bytes, 2048);
        assert_eq!(
            current_target_queue(&pool, "runtime-backlog", "arn:rustfs:replication:target-a"),
            Some((1, 2048))
        );
    }

    #[tokio::test]
    async fn resize_failed_workers_cancels_idle_workers() {
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-resize", shared))).await;

        pool.resize_failed_workers(4).await;
        assert_eq!(pool.mrf_worker_cancellations.lock().await.len(), 4);
        assert_eq!(pool.mrf_worker_size.load(Ordering::SeqCst), 4);

        pool.resize_failed_workers(1).await;

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let finished = pool
                    .task_handles
                    .lock()
                    .await
                    .iter()
                    .filter(|handle| handle.is_finished())
                    .count();
                if finished == 3 {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("canceled MRF workers should exit while the shared queue is idle");

        assert_eq!(pool.mrf_worker_cancellations.lock().await.len(), 1);
        assert_eq!(pool.mrf_worker_size.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn resize_failed_workers_is_idempotent_across_growth_and_shrink() {
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-resize-repeat", shared))).await;

        for target in [2, 4, 1, 4, 4] {
            pool.resize_failed_workers(target).await;
            assert_eq!(
                pool.mrf_worker_cancellations.lock().await.len(),
                usize::try_from(target).expect("test worker count should fit usize")
            );
            assert_eq!(pool.mrf_worker_size.load(Ordering::SeqCst), target);
        }
    }

    #[tokio::test]
    async fn replication_admission_keeps_original_incarnation_and_mrf_replay_does_not_guess() {
        let incarnation = Uuid::new_v4();
        let target = "arn:rustfs:replication:target-a";
        for op_type in [ReplicationType::Object, ReplicationType::Metadata] {
            let object = ObjectInfo {
                bucket: "source".to_string(),
                name: "object".to_string(),
                version_id: Some(Uuid::new_v4()),
                ..Default::default()
            };
            let admitted = replicate_object_info_from_object_info(
                object.clone(),
                test_replicate_decision(&[target]),
                op_type,
                Some(incarnation),
            )
            .await;
            assert_eq!(admitted.notification_bucket_incarnation, Some(incarnation));
            let encoded = encode_mrf_file(&[admitted.to_mrf_entry()]).expect("encode queued replication");
            let entries = decode_mrf_file(&encoded).expect("decode queued replication");
            let replayed = admitted_mrf_replicate_object(object, &entries[0], op_type).await;
            assert_eq!(
                replayed.notification_bucket_incarnation, None,
                "MRF replay must not infer a bucket instance from a reused name"
            );
        }
    }

    /// A heal the journal partly holds is cut down to the other targets. Its
    /// claim and retry count move with it: the old key must not keep a retry
    /// count nobody clears, nor leave the narrowed targets unclaimed.
    #[test]
    fn a_narrowed_delete_moves_its_claim_and_retry_count() {
        let (first, later) = ("arn:rustfs:replication::first:dst", "arn:rustfs:replication::later:dst");
        let whole = DeletedObjectReplicationInfo {
            bucket: "source".to_owned(),
            delete_object: ReplicationDeletedObject {
                object_name: "held".to_owned(),
                delete_marker: true,
                delete_marker_version_id: Some(Uuid::new_v4()),
                ..Default::default()
            },
            op_type: ReplicationType::Heal,
            heal_target_arns: vec![first.to_owned(), later.to_owned()],
            ..Default::default()
        };
        let mut narrowed = whole.clone();
        narrowed.heal_target_arns = vec![later.to_owned()];
        let whole_key = ReplicationInFlightKey::retry_key_for_delete(&whole);
        let narrowed_key = ReplicationInFlightKey::retry_key_for_delete(&narrowed);
        let (retry_tx, _retry_rx) = mpsc::channel(1);
        let fast_retry = FastRetryContext::with_config(retry_tx, 4, Duration::ZERO);
        let in_flight = Arc::new(ReplicationInFlight::default());
        let attempts = |key: &ReplicationInFlightKey| {
            fast_retry
                .attempts
                .lock()
                .expect("attempts lock should not be poisoned")
                .contains_key(key)
        };

        // Claimed: the worker now holds the narrowed key alone.
        assert!(in_flight.try_begin_delete(&whole));
        let mut guard = ReplicationInFlightGuard::for_delete(in_flight.clone(), &whole);
        let mut retry_key = whole_key.clone();
        drop(fast_retry.try_reserve_retry(&retry_key).expect("first fast retry"));
        assert!(move_delete_claim(&narrowed, &mut retry_key, &mut guard, &in_flight, Some(&fast_retry)));
        assert_eq!(retry_key, narrowed_key);
        assert!(!attempts(&whole_key), "the old key's retry count must be cleared");
        assert_eq!(*in_flight.lock(), HashSet::from([narrowed_key.clone()]));
        drop(guard);
        assert!(in_flight.lock().is_empty(), "dropping the moved guard releases the narrowed claim");

        // Another worker already drives the narrowed targets: this one stops
        // and gives up its own claim.
        assert!(in_flight.try_begin_delete(&narrowed));
        assert!(in_flight.try_begin_delete(&whole));
        let mut guard = ReplicationInFlightGuard::for_delete(in_flight.clone(), &whole);
        let mut retry_key = whole_key.clone();
        drop(fast_retry.try_reserve_retry(&retry_key).expect("first fast retry"));
        assert!(!move_delete_claim(&narrowed, &mut retry_key, &mut guard, &in_flight, Some(&fast_retry)));
        assert!(!attempts(&whole_key));
        drop(guard);
        assert_eq!(*in_flight.lock(), HashSet::from([narrowed_key]), "the other worker keeps its claim");
    }

    /// An attempt that covers only some of a marker's targets leaves what the
    /// source records for the others alone. The item's own copy of the state is
    /// no base for that: an MRF replay starts from a blank one, and a heal from
    /// a scanner snapshot taken before the replication lock. Losing the first
    /// target's FAILED would retire its retry record undelivered.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn a_partial_marker_attempt_keeps_the_other_targets_recorded_status() {
        use super::super::replication_metadata_boundary::{
            bucket_metadata_sys_of, init_bucket_metadata_sys, set_bucket_metadata_in,
            test_support::isolated_store_over_temp_disks,
        };
        use super::super::replication_resyncer::read_source_delete_marker;
        use super::super::replication_storage_boundary::{BucketOperations as _, MakeBucketOptions, ObjectOperations as _};
        use ReplicationStatusType::{Completed, Failed};

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        runtime_sources::set_test_object_layer(store.clone()).await;
        let bucket = "partial-marker-attempt";
        let (first, later) = ("arn:rustfs:replication::first:dst", "arn:rustfs:replication::later:dst");
        store
            .make_bucket(
                bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create source bucket");
        let rule = |arn: &str, priority: u8| {
            format!(
                "<Rule><ID>rule-{priority}</ID><Priority>{priority}</Priority><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><DeleteMarkerReplication><Status>Enabled</Status></DeleteMarkerReplication><Destination><Bucket>{arn}</Bucket></Destination></Rule>"
            )
        };
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let mut metadata = (*sys.read().await.get(bucket).await.expect("bucket metadata")).clone();
        metadata.replication_config_xml = format!(
            "<ReplicationConfiguration><Role></Role>{}{}</ReplicationConfiguration>",
            rule(first, 1),
            rule(later, 2)
        )
        .into_bytes();
        set_bucket_metadata_in(&store.ctx, metadata)
            .await
            .expect("install replication configuration");
        assert_eq!(
            owed_replication_arns(bucket).await,
            Some(HashSet::from([first.to_owned(), later.to_owned()]))
        );

        // (object, the first target's status on the source, replayed from the MRF journal)
        for (object, recorded, from_mrf) in [
            ("replayed", Failed, true),
            ("replayed-beside-completed", Completed, true),
            ("healed", Completed, false),
        ] {
            let marker = store
                .delete_object(
                    bucket,
                    object,
                    ObjectOptions {
                        versioned: true,
                        delete_replication: Some(ReplicationState {
                            replication_status_internal: Some(format!("{first}={};", recorded.as_str())),
                            targets: HashMap::from([(first.to_owned(), recorded.clone())]),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("create source marker");
            let version = marker.version_id.expect("marker version");
            let mut heal = DeletedObjectReplicationInfo {
                bucket: bucket.to_owned(),
                delete_object: ReplicationDeletedObject {
                    object_name: object.to_owned(),
                    delete_marker: true,
                    delete_marker_version_id: Some(version),
                    delete_marker_mtime: marker.mod_time,
                    // Read before the first target completed.
                    replication_state: Some(ReplicationState {
                        replicate_decision_str: test_replicate_decision(&[first, later]).to_string(),
                        replication_status_internal: Some(format!("{first}=FAILED;")),
                        targets: HashMap::from([(first.to_owned(), Failed)]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                op_type: ReplicationType::Heal,
                ..Default::default()
            };
            heal.heal_target_arns = vec![later.to_owned()];

            // The later target has no client, so the attempt records FAILED for it.
            if from_mrf {
                let entry = heal.to_mrf_entry();
                assert_eq!(entry.target_arns, [later]);
                let admission = replay_mrf_reconstructed_delete(&entry, &store, &mut Vec::new()).await;
                assert_eq!(admission, Some(ReplicationQueueAdmission::Missed));
            } else {
                assert_eq!(
                    replicate_delete_attempt(&heal, store.clone(), false).await,
                    DeleteReplicationAttempt::Unfinished
                );
            }

            let source = read_source_delete_marker(&*store, bucket, object, version)
                .await
                .expect("the source marker survives the writeback");
            assert!(source.delete_marker);
            assert_eq!(
                source.replication_state().targets,
                HashMap::from([(first.to_owned(), recorded), (later.to_owned(), Failed)]),
                "{object}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial]
    async fn queued_delete_notifications_keep_origin_across_bucket_recreation() {
        use super::super::replication_event_sink::test_recorder;
        use super::super::replication_metadata_boundary::{
            bucket_metadata_sys_of, init_bucket_metadata_sys, set_bucket_metadata_in,
            test_support::isolated_store_over_temp_disks,
        };
        use super::super::replication_storage_boundary::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let (_dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        runtime_sources::set_test_object_layer(store.clone()).await;
        test_recorder::install();
        let bucket = "queued-delete-notification-origin";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create original bucket");
        let original = store.bucket_incarnation_id(bucket).await.expect("original incarnation");
        let queued = DeletedObjectReplicationInfo {
            notification_bucket_incarnation: Some(original),
            bucket: bucket.to_string(),
            target_arn: "arn:rustfs:replication:target-a".to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "original-object".to_string(),
                version_id: Some(Uuid::new_v4()),
                replication_state: Some(ReplicationState {
                    replicate_decision_str: "malformed-decision".to_string(),
                    ..Default::default()
                }),
                ..Default::default()
            },
            ..Default::default()
        };
        let encoded = encode_mrf_file(&[queued.to_mrf_entry()]).expect("persist old delete task");
        let entries = decode_mrf_file(&encoded).expect("recover old delete task");
        let mut replayed = reconstructed_heal_delete_info(
            &entries[0],
            &ObjectInfo::default(),
            &replicate_decision_for_admitted_targets(&entries[0].target_arns),
        );
        replayed
            .delete_object
            .replication_state
            .as_mut()
            .expect("reconstructed replication state")
            .replicate_decision_str = "malformed-decision".to_string();

        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete original bucket");
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create replacement bucket");
        let replacement = store.bucket_incarnation_id(bucket).await.expect("replacement incarnation");
        assert_ne!(original, replacement);
        let sys = bucket_metadata_sys_of(&store.ctx).expect("metadata owner");
        let mut metadata = (*sys.read().await.get(bucket).await.expect("replacement metadata")).clone();
        metadata.notification_config_xml = br#"<NotificationConfiguration><QueueConfiguration><Id>replacement</Id><Queue>arn:rustfs:sqs:us-east-1:replacement:webhook</Queue><Event>s3:Replication:*</Event></QueueConfiguration></NotificationConfiguration>"#.to_vec();
        set_bucket_metadata_in(&store.ctx, metadata)
            .await
            .expect("install replacement notification configuration");

        assert!(!replicate_delete_with_outcome(queued, store.clone()).await);
        assert!(!replicate_delete_with_outcome(replayed, store).await);
        let events = test_recorder::recorded_for_bucket(bucket);
        assert_eq!(events.len(), 2, "both worker failures must emit an observable local event");
        assert!(
            events
                .iter()
                .all(|event| event.object == "original-object" && event.event_name == "s3:Replication:OperationNotTracked")
        );
        assert_eq!(events[0].bucket_incarnation_id, Some(original));
        assert_eq!(
            events[1].bucket_incarnation_id, None,
            "a replay without provenance must not acquire the replacement bucket's identity"
        );
        assert!(events.iter().all(|event| event.bucket_incarnation_id != Some(replacement)));
    }

    #[tokio::test]
    async fn replicate_object_info_from_object_info_preserves_ssec_checksum() {
        let checksum = bytes::Bytes::from_static(b"ssec-checksum");
        let oi = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            user_defined: Arc::new(HashMap::from([(
                rustfs_utils::http::SSEC_ALGORITHM_HEADER.to_string(),
                "AES256".to_string(),
            )])),
            checksum: Some(checksum.clone()),
            ..Default::default()
        };

        let ri = replicate_object_info_from_object_info(oi, ReplicateDecision::default(), ReplicationType::Object, None).await;

        assert!(ri.ssec);
        assert_eq!(ri.checksum, Some(checksum));
    }

    #[tokio::test]
    async fn mixed_sync_async_schedule_carries_pending_status_metadata() {
        let arn_sync = "arn:rustfs:replication:us-east-1:target:sync";
        let arn_async = "arn:rustfs:replication:us-east-1:target:async";
        let mut dsc = ReplicateDecision::default();
        dsc.set(ReplicateTargetDecision::new(arn_sync.to_string(), true, true));
        dsc.set(ReplicateTargetDecision::new(arn_async.to_string(), true, false));
        let (_, asynchronous) = dsc.partition_by_sync();
        let expected_async = asynchronous.clone();
        let version = Uuid::new_v4();
        let async_oi = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(version),
            replication_status_internal: Some(format!("{arn_sync}=PENDING;{arn_async}=PENDING;")),
            etag: Some("9a0364b9e99bb480dd25e1f0284c8555".to_string()),
            size: 4,
            actual_size: 4,
            ..Default::default()
        };
        let completed_async_pending = format!("{arn_sync}=COMPLETED;{arn_async}=PENDING;");
        let pending = PendingReplicationStatusWriteback {
            replication_generation: async_oi.replication_generation_snapshot(),
            replication_status_internal: Some(completed_async_pending.clone()),
            expected_target_statuses: HashMap::from([
                (arn_sync.to_string(), ReplicationStatusType::Pending),
                (arn_async.to_string(), ReplicationStatusType::Pending),
            ]),
            expected_resync_stamps: HashMap::new(),
            expected_target_version_ledger: HashMap::new(),
            expected_expired_retention_rejections: HashMap::new(),
            target_version_ledger: vec![(arn_sync.to_string(), "sync-assigned".to_string())],
            resync_stamps: vec![(arn_sync.to_string(), "2026-12-18T00:00:00Z;run-1".to_string())],
            expired_retention_rejections: vec![(arn_sync.to_string(), "2026-12-19T00:00:00Z".to_string())],
            target_statuses: HashMap::from([
                (arn_sync.to_string(), ReplicationStatusType::Completed),
                (arn_async.to_string(), ReplicationStatusType::Pending),
            ]),
            replication_status: ReplicationStatusType::Completed,
        };
        let carried_target_statuses = HashMap::from([(arn_sync.to_string(), ReplicationStatusType::Completed)]);

        let ri = build_async_replication_info(
            async_oi,
            asynchronous,
            ReplicationType::Object,
            None,
            Some(&pending),
            carried_target_statuses.clone(),
        )
        .await;

        assert_eq!(
            ri.replication_status_internal.as_deref(),
            Some(format!("{arn_sync}=PENDING;{arn_async}=PENDING;").as_str()),
            "the async request keeps durable expected state instead of unpersisted sync status"
        );
        assert_eq!(ri.carried_target_statuses, carried_target_statuses);
        assert_eq!(ri.carried_target_version_ledger, pending.target_version_ledger);
        assert_eq!(ri.carried_resync_stamps, pending.resync_stamps);
        assert_eq!(ri.carried_expired_retention_rejections, pending.expired_retention_rejections);
        assert_eq!(ri.dsc.to_string(), expected_async.to_string());
    }

    #[test]
    fn sync_retry_without_pending_keeps_durable_async_state() {
        let arn_sync = "arn:rustfs:replication:us-east-1:target:sync";
        let arn_async = "arn:rustfs:replication:us-east-1:target:async";
        let durable = format!("{arn_sync}=PENDING;{arn_async}=PENDING;");
        let source = || ObjectInfo {
            replication_status_internal: Some(durable.clone()),
            ..Default::default()
        };
        let failed_state = ReplicationState {
            replication_status_internal: Some(format!("{arn_sync}=FAILED;{arn_async}=PENDING;")),
            targets: HashMap::from([
                (arn_sync.to_string(), ReplicationStatusType::Failed),
                (arn_async.to_string(), ReplicationStatusType::Pending),
            ]),
            ..Default::default()
        };
        let sync_arns = vec![arn_sync.to_string()];

        let mut retry_oi = source();
        let carried = apply_sync_replication_continuation(
            &mut retry_oi,
            &sync_arns,
            &failed_state,
            ReplicationAttemptDisposition::Retry,
            None,
        );
        assert!(carried.is_empty());
        assert_eq!(
            retry_oi.replication_status_internal.as_deref(),
            Some(durable.as_str()),
            "an unpersisted sync retry result must not poison the async request's expected state"
        );

        let mut persisted_oi = source();
        let carried = apply_sync_replication_continuation(
            &mut persisted_oi,
            &sync_arns,
            &failed_state,
            ReplicationAttemptDisposition::PersistedTargetNeedsRetry,
            None,
        );
        assert!(carried.is_empty());
        assert_eq!(persisted_oi.replication_status_internal, failed_state.replication_status_internal);

        let pending = PendingReplicationStatusWriteback {
            replication_status_internal: Some(format!("{arn_sync}=COMPLETED;{arn_async}=PENDING;")),
            target_statuses: HashMap::from([
                (arn_sync.to_string(), ReplicationStatusType::Completed),
                (arn_async.to_string(), ReplicationStatusType::Pending),
            ]),
            ..Default::default()
        };
        let completed_state = ReplicationState {
            replication_status_internal: pending.replication_status_internal.clone(),
            targets: pending.target_statuses.clone(),
            ..Default::default()
        };
        let mut pending_oi = source();
        let carried = apply_sync_replication_continuation(
            &mut pending_oi,
            &sync_arns,
            &completed_state,
            ReplicationAttemptDisposition::Retry,
            Some(&pending),
        );
        assert_eq!(carried, HashMap::from([(arn_sync.to_string(), ReplicationStatusType::Completed)]));
        assert_eq!(
            pending_oi.replication_status_internal.as_deref(),
            Some(durable.as_str()),
            "pending sync state is carried as writeback values, not expected state"
        );
    }

    #[tokio::test]
    async fn metadata_mrf_roundtrip_preserves_tags_and_admitted_targets() {
        let target = "arn:rustfs:replication:target-a";
        let object = ObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            version_id: Some(Uuid::new_v4()),
            user_tags: Arc::new("owner=a3".to_string()),
            ..Default::default()
        };
        let live = replicate_object_info_from_object_info(
            object.clone(),
            test_replicate_decision(&[target]),
            ReplicationType::Metadata,
            None,
        )
        .await;
        let persisted = live.to_mrf_entry();
        let encoded = encode_mrf_file(std::slice::from_ref(&persisted)).expect("metadata MRF entry should encode");
        let decoded = decode_mrf_file(&encoded).expect("metadata MRF entry should decode");

        assert_eq!(decoded[0].op, MrfOpKind::Metadata);
        assert_eq!(decoded[0].target_arns, vec![target.to_string()]);
        let replayed = admitted_mrf_replicate_object(object, &decoded[0], ReplicationType::Metadata).await;
        assert_eq!(replayed.op_type, ReplicationType::Metadata);
        assert_eq!(replayed.user_tags, "owner=a3");
        assert_eq!(replayed.admitted_target_arns(), vec![target.to_string()]);
    }

    #[tokio::test]
    async fn mrf_save_admission_waits_for_capacity_instead_of_dropping() {
        let (tx, mut rx) = mpsc::channel(1);
        let first = MrfReplicateEntry {
            bucket: "bucket".to_string(),
            object: "first".to_string(),
            version_id: None,
            retry_count: 1,
            size: 1,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };
        let second = MrfReplicateEntry {
            object: "second".to_string(),
            ..first.clone()
        };

        tx.try_send(first).expect("first MRF entry should fill the test channel");

        let admission = queue_mrf_save_entry(&tx, second, "test");
        tokio::pin!(admission);

        assert!(
            tokio::time::timeout(Duration::from_millis(25), &mut admission).await.is_err(),
            "full MRF channel should apply backpressure instead of returning Missed"
        );

        let received = rx.recv().await.expect("first MRF entry should still be queued");
        assert_eq!(received.object, "first");

        let admission = tokio::time::timeout(Duration::from_secs(1), &mut admission)
            .await
            .expect("MRF admission should finish once capacity is available");
        assert_eq!(admission, ReplicationQueueAdmission::Queued);

        let received = rx
            .recv()
            .await
            .expect("second MRF entry should be queued after capacity opens");
        assert_eq!(received.object, "second");
    }

    #[tokio::test]
    async fn delete_batch_admission_reports_mrf_fallback_items() {
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", empty_resync_shared_state()))).await;
        let (worker_tx, worker_rx) = mpsc::channel(1);
        worker_tx
            .try_send(ReplicationOperation::Delete(Box::new(DeletedObjectReplicationInfo {
                bucket: "batch-backpressure".to_string(),
                delete_object: ReplicationDeletedObject {
                    object_name: "already-queued".to_string(),
                    ..Default::default()
                },
                op_type: ReplicationType::Delete,
                ..Default::default()
            })))
            .expect("test worker channel should be full");
        pool.workers.write().await.push(worker_tx);

        let mut mrf_rx = pool
            .mrf_save_rx
            .lock()
            .await
            .take()
            .expect("test should own the MRF save receiver");
        let deletes = (0..1)
            .map(|index| DeletedObjectReplicationInfo {
                bucket: "batch-backpressure".to_string(),
                delete_object: ReplicationDeletedObject {
                    object_name: format!("object-{index}"),
                    ..Default::default()
                },
                op_type: ReplicationType::Delete,
                ..Default::default()
            })
            .collect::<Vec<_>>();
        let summary = pool.queue_replica_delete_batch(&deletes).await;
        let entry = mrf_rx
            .recv()
            .await
            .expect("MRF fallback entry should be queued after batch admission");
        assert_eq!(entry.object, "object-0");
        assert_eq!(summary.total, 1);
        assert_eq!(summary.queued, 1);
        assert_eq!(summary.missed, 0);
        assert_eq!(summary.outcome(), "all_queued");
        drop(worker_rx);
    }

    #[tokio::test]
    async fn mrf_save_admission_records_missed_when_channel_is_closed() {
        let (tx, rx) = mpsc::channel(1);
        drop(rx);
        let bucket = "mrf-missed-hook-bucket";

        let admission = queue_mrf_save_entry(
            &tx,
            MrfReplicateEntry {
                bucket: bucket.to_string(),
                object: "missed".to_string(),
                version_id: None,
                retry_count: 1,
                size: 1,
                op: MrfOpKind::Object,
                force_delete: false,
                delete_marker_version_id: None,
                delete_marker: false,
                delete_marker_mtime: None,
                target_arns: Vec::new(),
                ..Default::default()
            },
            "test",
        )
        .await;

        assert_eq!(admission, ReplicationQueueAdmission::Missed);
        let snapshot = mrf_backlog_observability_snapshot();
        let bucket = snapshot
            .buckets
            .iter()
            .find(|stats| stats.bucket == "mrf-missed-hook-bucket")
            .expect("missed MRF admission should be observable");
        assert_eq!(bucket.missed_count, 1);
    }

    #[tokio::test]
    async fn mrf_flush_failure_keeps_pending_backlog_observable() {
        let shared = empty_resync_shared_state();
        shared.fail_next_write.store(true, Ordering::SeqCst);
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-flush-failure", shared));
        let entry = MrfReplicateEntry {
            bucket: "mrf-flush-failure-bucket".to_string(),
            object: "pending".to_string(),
            version_id: None,
            retry_count: 1,
            size: 2048,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };
        observe_mrf_pending(&entry);
        let mut pending_payload = None;

        let result = flush_mrf_to_disk(std::slice::from_ref(&entry), &storage, &mut pending_payload).await;

        assert!(result.is_none());
        let snapshot = mrf_backlog_observability_snapshot();
        let bucket = snapshot
            .buckets
            .iter()
            .find(|stats| stats.bucket == "mrf-flush-failure-bucket")
            .expect("failed MRF flush should keep the bucket observable");
        assert_eq!(bucket.pending_count, 1);
        assert_eq!(bucket.pending_bytes, 2048);
        assert_eq!(bucket.flush_failure_count, 1);
    }

    #[tokio::test]
    async fn replication_backlog_guard_decrements_on_drop() {
        let stats = Arc::new(ReplicationStats::new());
        stats.inc_q("guard-bucket", 256, false, ReplicationType::Object);
        stats.inc_target_q("guard-bucket", &["arn:rustfs:replication:target-a".to_string()], 256);

        {
            let object = ReplicateObjectInfo {
                bucket: "guard-bucket".to_string(),
                size: 256,
                op_type: ReplicationType::Object,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
                ..Default::default()
            };
            let _guard = ReplicationBacklogGuard::for_object(stats.clone(), &object);
        }

        let queued = stats.get_latest_replication_stats("guard-bucket").await;
        assert_eq!(queued.replication_stats.q_stat.curr.count, 0);
        assert_eq!(queued.replication_stats.q_stat.curr.bytes, 0);
        assert!(stats.runtime_target_backlog_snapshot().is_empty());
    }

    #[test]
    fn dec_mrf_entries_decrements_target_backlog() {
        let stats = ReplicationStats::new();
        let entry = MrfReplicateEntry {
            bucket: "mrf-target-drain-bucket".to_string(),
            object: "object".to_string(),
            version_id: None,
            retry_count: 1,
            size: 1024,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
            ..Default::default()
        };

        stats.inc_q(&entry.bucket, entry.size, false, ReplicationType::Heal);
        stats.inc_target_q(&entry.bucket, &entry.target_arns, entry.size);
        dec_mrf_entries(&stats, std::slice::from_ref(&entry));

        assert!(stats.runtime_target_backlog_snapshot().is_empty());
    }

    /// A synchronous attempt has no queue behind it. Its work is journaled when
    /// it cannot tell what the version records, or the version does not even
    /// name the target that needs it.
    #[test]
    fn a_synchronous_attempt_journals_a_target_the_version_does_not_record() {
        use ReplicationAttemptDisposition::{LockBusy, Persisted, PersistedTargetNeedsRetry, Retry, Superseded};

        let mut object = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "object".to_string(),
            dsc: replicate_decision_for_admitted_targets(&["arn:sync".to_string()]),
            ..Default::default()
        };
        let pending = PendingReplicationStatusWriteback::default();
        for (recorded, disposition, pending, journaled) in [
            (false, PersistedTargetNeedsRetry, None, true),
            (false, Retry, None, true),
            (true, Retry, None, true),
            (true, PersistedTargetNeedsRetry, None, false),
            (false, Persisted, None, false),
            (false, Superseded, None, false),
            (false, LockBusy, None, false),
            // The pending result is journaled itself.
            (false, Retry, Some(&pending), false),
        ] {
            let mut state = ReplicationState::default();
            state
                .targets
                .insert("arn:other".to_string(), ReplicationStatusType::Completed);
            if recorded {
                state.targets.insert("arn:sync".to_string(), ReplicationStatusType::Failed);
            }
            let entry = unrecorded_targets_entry(&object, &state, disposition, pending);
            let expected = journaled.then(|| object.to_mrf_entry());
            assert_eq!(entry, expected, "recorded {recorded}, {disposition:?}, pending {}", pending.is_some());
        }
        object.replication_generation.invalid = true;
        assert_eq!(unrecorded_targets_entry(&object, &ReplicationState::default(), Retry, None), None);
    }

    /// A journal entry is replayed only to the recorded targets the bucket
    /// still owes. The results it carries belong to the synchronous targets of
    /// the same write, never to a recorded one, and stay whole: which of them
    /// are recorded is decided under the version's lock.
    #[test]
    fn mrf_replay_keeps_only_the_targets_still_owed() {
        let arn = |name: &str| format!("arn:{name}");
        let both = || vec![(arn("sync-a"), "a".to_string()), (arn("sync-b"), "b".to_string())];
        let entry = MrfReplicateEntry {
            bucket: "mrf-owed-bucket".to_string(),
            object: "object".to_string(),
            op: MrfOpKind::Object,
            target_arns: vec![arn("async-a"), arn("async-b")],
            carried_target_statuses: HashMap::from([
                (arn("sync-a"), ReplicationStatusType::Completed),
                (arn("sync-b"), ReplicationStatusType::Failed),
            ]),
            carried_target_version_ledger: both(),
            carried_resync_stamps: both(),
            ..Default::default()
        };
        // (owed targets, the targets replayed)
        for (owed_names, replayed) in [
            (None, ["async-a", "async-b"].as_slice()),
            (Some(["async-a", "async-b", "sync-a", "sync-b"].as_slice()), &["async-a", "async-b"]),
            (Some(&["async-b", "sync-a", "sync-b"]), &["async-b"]),
            (Some(&["async-a", "async-b", "sync-a"]), &["async-a", "async-b"]),
            (Some(&["sync-a"]), &[]),
            (Some(&["other"]), &[]),
            (Some(&[]), &[]),
        ] {
            let owed = owed_names.map(|names| names.iter().copied().map(arn).collect::<HashSet<_>>());
            let expected = MrfReplicateEntry {
                target_arns: replayed.iter().copied().map(arn).collect(),
                ..entry.clone()
            };
            assert_eq!(*mrf_entry_for_owed_targets(&entry, owed.as_ref()), expected, "owed {owed_names:?}");
        }
    }

    #[test]
    fn mrf_observability_tracker_separates_pending_drop_miss_and_flush_failure() {
        let first = MrfReplicateEntry {
            bucket: "tracker-bucket".to_string(),
            object: "first".to_string(),
            version_id: None,
            retry_count: 1,
            size: 1024,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };
        let second = MrfReplicateEntry {
            object: "second".to_string(),
            size: 512,
            ..first.clone()
        };
        let mut tracker = MrfBacklogObservabilityTracker::default();

        tracker.add_pending(&first);
        tracker.add_pending(&second);
        tracker.record_drop(&second);
        tracker.record_missed("tracker-bucket");
        tracker.record_flush_failure(7);
        tracker.flush_pending_entries([&first], 11);

        let snapshot = tracker.snapshot();
        let bucket = snapshot
            .buckets
            .iter()
            .find(|stats| stats.bucket == "tracker-bucket")
            .expect("tracker bucket should be present");
        assert_eq!(bucket.pending_count, 1);
        assert_eq!(bucket.pending_bytes, 512);
        assert_eq!(bucket.dropped_count, 1);
        assert_eq!(bucket.missed_count, 1);
        assert_eq!(bucket.flush_failure_count, 1);
        assert_eq!(bucket.last_flush_duration_millis, 11);
    }

    #[test]
    fn auto_resume_resync_only_for_inflight_states() {
        assert!(should_auto_resume_resync(ResyncStatusType::ResyncPending));
        assert!(should_auto_resume_resync(ResyncStatusType::ResyncStarted));
        assert!(!should_auto_resume_resync(ResyncStatusType::NoResync));
        assert!(!should_auto_resume_resync(ResyncStatusType::ResyncCanceled));
        assert!(!should_auto_resume_resync(ResyncStatusType::ResyncCompleted));
        assert!(!should_auto_resume_resync(ResyncStatusType::ResyncFailed));
    }

    #[tokio::test]
    async fn bounded_replication_config_read_accepts_exact_limit_and_caps_underreported_stream() {
        const TEST_LIMIT: usize = 32;

        let shared = empty_resync_shared_state();
        *shared.data.lock().expect("test data lock should not be poisoned") = vec![0xaa; TEST_LIMIT];
        let storage = Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()));
        let file = ReplicationMetadataStore::bucket_resync_file_path("bounded-read");

        let data = ReplicationConfigStore::read_limited(storage.clone(), &file, TEST_LIMIT)
            .await
            .expect("payload ending at the read limit should succeed");
        assert_eq!(data.len(), TEST_LIMIT);
        assert_eq!(shared.stream_read_bytes.load(Ordering::SeqCst), TEST_LIMIT);

        *shared.data.lock().expect("test data lock should not be poisoned") = vec![0xbb; TEST_LIMIT * 2];
        *shared
            .reported_size
            .lock()
            .expect("test reported size lock should not be poisoned") =
            Some(i64::try_from(TEST_LIMIT).expect("test limit should fit i64"));
        shared.stream_read_bytes.store(0, Ordering::SeqCst);

        let error = ReplicationConfigStore::read_limited(storage, &file, TEST_LIMIT)
            .await
            .expect_err("an underreported oversized payload should fail");
        assert!(matches!(error, EcstoreError::CorruptedFormat));
        assert_eq!(shared.stream_read_bytes.load(Ordering::SeqCst), TEST_LIMIT + 1);
    }

    #[tokio::test]
    async fn load_bucket_resync_metadata_rejects_declared_oversize_before_body_read() {
        let shared = empty_resync_shared_state();
        *shared.data.lock().expect("test data lock should not be poisoned") = load_resync_test_metadata();
        *shared
            .reported_size
            .lock()
            .expect("test reported size lock should not be poisoned") =
            Some(i64::try_from(RESYNC_FILE_MAX_BYTES + 1).expect("resync limit should fit i64"));
        let storage = Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()));

        let error = load_bucket_resync_metadata("bounded-read", storage)
            .await
            .expect_err("declared oversized resync metadata should fail");

        assert!(matches!(error, EcstoreError::CorruptedFormat));
        assert_eq!(shared.stream_read_bytes.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn load_resync_leader_lock_allows_only_one_startup_recovery() {
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], async {
            let shared = Arc::new(LoadResyncSharedState {
                data: StdMutex::new(load_resync_test_metadata()),
                empty_object_exists: AtomicBool::new(false),
                etag_revision: AtomicUsize::new(1),
                last_put_preconditions: StdMutex::new(None),
                last_put_no_lock: AtomicBool::new(false),
                omit_etag: AtomicBool::new(false),
                conditional_write_replacements: StdMutex::new(VecDeque::new()),
                writes: StdMutex::new(Vec::new()),
                lock_manager: Arc::new(rustfs_lock::GlobalLockManager::new()),
                first_read_started: Notify::new(),
                delay_first_read: AtomicBool::new(true),
                hold_first_read: AtomicBool::new(false),
                allow_first_read: Notify::new(),
                read_count: AtomicUsize::new(0),
                delete_storage_calls: AtomicUsize::new(0),
                replication_lock_failures: AtomicUsize::new(0),
                delete_error: StdMutex::new(EcstoreError::NotImplemented),
                current_object_info: StdMutex::new(None),
                put_metadata_result: StdMutex::new(None),
                last_put_eval: StdMutex::new(None),
                last_put_generation: StdMutex::new(None),
                replay_stamp: StdMutex::new(None),
                reported_size: StdMutex::new(None),
                stream_read_bytes: Arc::new(AtomicUsize::new(0)),
                write_count: AtomicUsize::new(0),
                fail_next_write: AtomicBool::new(false),
                fail_after_write: AtomicBool::new(false),
                block_next_write: AtomicBool::new(false),
                write_started: Notify::new(),
                allow_write: Notify::new(),
            });
            let leader_pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-a", shared.clone()))).await;
            let skipped_pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("node-b", shared.clone()))).await;

            let leader = leader_pool.clone();
            let leader_task = tokio::spawn(async move {
                let buckets = vec!["load-resync-lock".to_string()];
                leader.load_resync(&buckets, CancellationToken::new()).await
            });

            tokio::time::timeout(Duration::from_secs(1), shared.first_read_started.notified())
                .await
                .expect("leader should start reading persisted resync metadata");

            let buckets = vec!["load-resync-lock".to_string()];
            skipped_pool
                .clone()
                .load_resync(&buckets, CancellationToken::new())
                .await
                .expect("contended load_resync should skip without failing startup");

            leader_task
                .await
                .expect("leader load_resync task should not panic")
                .expect("leader load_resync should succeed");

            assert_eq!(
                shared.read_count.load(Ordering::SeqCst),
                1,
                "only the leader node should read persisted resync metadata"
            );
            assert!(
                leader_pool.resyncer.status_map.read().await.contains_key("load-resync-lock"),
                "leader node should recover persisted resync status"
            );
            assert!(
                skipped_pool.resyncer.status_map.read().await.is_empty(),
                "node that does not hold the leader lock must not populate status_map"
            );
        })
        .await;
    }

    #[derive(Debug)]
    struct TransientFaultReplicationStore {
        inner: Arc<LoadResyncNodeStore>,
        remaining_lock_failures: AtomicUsize,
        remaining_read_failures: StdMutex<HashMap<String, usize>>,
        only_resync_metadata: bool,
    }

    #[async_trait::async_trait]
    impl ObjectIO for TransientFaultReplicationStore {
        type Error = EcstoreError;
        type RangeSpec = HTTPRangeSpec;
        type HeaderMap = http::HeaderMap;
        type ObjectOptions = ObjectOptions;
        type ObjectInfo = ObjectInfo;
        type GetObjectReader = GetObjectReader;
        type PutObjectReader = PutObjReader;

        async fn get_object_reader(
            &self,
            bucket: &str,
            object: &str,
            range: Option<Self::RangeSpec>,
            h: Self::HeaderMap,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::GetObjectReader, Self::Error> {
            if self.only_resync_metadata && !object.ends_with("/.replication/resync.bin") {
                return Err(EcstoreError::FileNotFound);
            }
            {
                let mut failures = self
                    .remaining_read_failures
                    .lock()
                    .expect("read failure map lock should not be poisoned");
                for (needle, remaining) in failures.iter_mut() {
                    if object.contains(needle.as_str()) && *remaining > 0 {
                        *remaining -= 1;
                        return Err(EcstoreError::Timeout);
                    }
                }
            }
            self.inner.get_object_reader(bucket, object, range, h, opts).await
        }

        async fn put_object(
            &self,
            bucket: &str,
            object: &str,
            data: &mut Self::PutObjectReader,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.inner.put_object(bucket, object, data, opts).await
        }
    }

    #[async_trait::async_trait]
    impl ObjectOperations for TransientFaultReplicationStore {
        type Error = EcstoreError;
        type ObjectInfo = ObjectInfo;
        type ObjectOptions = ObjectOptions;
        type FileInfo = FileInfo;
        type ObjectToDelete = ObjectToDelete;
        type DeletedObject = DeletedObject;

        async fn get_object_info(
            &self,
            bucket: &str,
            object: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.inner.get_object_info(bucket, object, opts).await
        }

        async fn verify_object_integrity(
            &self,
            bucket: &str,
            object: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<(), Self::Error> {
            self.inner.verify_object_integrity(bucket, object, opts).await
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
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.inner
                .copy_object(src_bucket, src_object, dst_bucket, dst_object, src_info, src_opts, dst_opts)
                .await
        }

        async fn delete_object_version(
            &self,
            bucket: &str,
            object: &str,
            fi: &Self::FileInfo,
            force_del_marker: bool,
        ) -> Result<(), Self::Error> {
            self.inner.delete_object_version(bucket, object, fi, force_del_marker).await
        }

        async fn delete_object(
            &self,
            bucket: &str,
            object: &str,
            opts: Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.inner.delete_object(bucket, object, opts).await
        }

        async fn delete_objects(
            &self,
            bucket: &str,
            objects: Vec<Self::ObjectToDelete>,
            opts: Self::ObjectOptions,
        ) -> (Vec<Self::DeletedObject>, Vec<Option<Self::Error>>) {
            self.inner.delete_objects(bucket, objects, opts).await
        }

        async fn put_object_metadata(
            &self,
            bucket: &str,
            object: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.inner.put_object_metadata(bucket, object, opts).await
        }

        async fn get_object_tags(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<String, Self::Error> {
            self.inner.get_object_tags(bucket, object, opts).await
        }

        async fn put_object_tags(
            &self,
            bucket: &str,
            object: &str,
            tags: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.inner.put_object_tags(bucket, object, tags, opts).await
        }

        async fn delete_object_tags(
            &self,
            bucket: &str,
            object: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<Self::ObjectInfo, Self::Error> {
            self.inner.delete_object_tags(bucket, object, opts).await
        }

        async fn add_partial(&self, bucket: &str, object: &str, version_id: &str) -> Result<(), Self::Error> {
            self.inner.add_partial(bucket, object, version_id).await
        }

        async fn transition_object(&self, bucket: &str, object: &str, opts: &Self::ObjectOptions) -> Result<(), Self::Error> {
            self.inner.transition_object(bucket, object, opts).await
        }

        async fn restore_transitioned_object(
            self: Arc<Self>,
            bucket: &str,
            object: &str,
            opts: &Self::ObjectOptions,
        ) -> Result<(), Self::Error> {
            self.inner.clone().restore_transitioned_object(bucket, object, opts).await
        }
    }

    #[async_trait::async_trait]
    impl super::super::replication_storage_boundary::ReplicationVersionHistory for TransientFaultReplicationStore {
        async fn object_version_history(&self, bucket: &str, object: &str) -> Result<Vec<ObjectInfo>, EcstoreError> {
            self.inner.object_version_history(bucket, object).await
        }
    }

    #[async_trait::async_trait]
    impl ListOperations for TransientFaultReplicationStore {
        type Error = EcstoreError;
        type ListObjectsV2Info = TestListObjectsV2Info;
        type ListObjectVersionsInfo = TestListObjectVersionsInfo;
        type ObjectInfoOrErr = TestObjectInfoOrErr;
        type WalkOptions = WalkOptions;
        type WalkCancellation = CancellationToken;
        type WalkResultSender = Sender<TestObjectInfoOrErr>;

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
        ) -> Result<Self::ListObjectsV2Info, Self::Error> {
            self.inner
                .clone()
                .list_objects_v2(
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
        ) -> Result<Self::ListObjectVersionsInfo, Self::Error> {
            self.inner
                .clone()
                .list_object_versions(bucket, prefix, marker, version_marker, delimiter, max_keys)
                .await
        }

        async fn walk(
            self: Arc<Self>,
            rx: Self::WalkCancellation,
            bucket: &str,
            prefix: &str,
            result: Self::WalkResultSender,
            opts: Self::WalkOptions,
        ) -> Result<(), Self::Error> {
            self.inner.clone().walk(rx, bucket, prefix, result, opts).await
        }
    }

    #[async_trait::async_trait]
    impl StorageNamespaceLocking for TransientFaultReplicationStore {
        type Error = EcstoreError;
        type NamespaceLock = rustfs_lock::NamespaceLockWrapper;

        async fn new_ns_lock(&self, bucket: &str, object: &str) -> Result<Self::NamespaceLock, Self::Error> {
            if self
                .remaining_lock_failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |rem| rem.checked_sub(1))
                .is_ok()
            {
                return Err(EcstoreError::Lock(rustfs_lock::LockError::QuorumNotReached {
                    required: 3,
                    achieved: 1,
                }));
            }
            self.inner.new_ns_lock(bucket, object).await
        }
    }

    #[tokio::test]
    async fn load_resync_transient_lock_and_bucket_read_errors_retry_and_recover() {
        let shared = empty_resync_shared_state();
        *shared.data.lock().expect("data lock") = load_resync_test_metadata();
        let store = Arc::new(TransientFaultReplicationStore {
            inner: Arc::new(LoadResyncNodeStore::new("node-retry", shared.clone())),
            remaining_lock_failures: AtomicUsize::new(1),
            remaining_read_failures: StdMutex::new(HashMap::from([("transient-bucket".to_string(), 1)])),
            only_resync_metadata: true,
        });
        let pool = ReplicationPool::new(ReplicationPoolOpts::default(), Arc::new(ReplicationStats::new()), store).await;

        let buckets = vec!["healthy-bucket".to_string(), "transient-bucket".to_string()];

        // Attempt 1: transient lock creation/quorum error must return Err (never Ok(())) so retry loop runs.
        assert!(
            pool.clone()
                .load_resync_buckets(&buckets, CancellationToken::new())
                .await
                .is_err(),
            "transient new_ns_lock failure must return Err so start_resync_routine retries"
        );

        // Attempt 2: lock succeeds; healthy-bucket recovers immediately while transient-bucket is returned for retry.
        let remaining = pool
            .clone()
            .load_resync_buckets(&buckets, CancellationToken::new())
            .await
            .expect("partial bucket read failure returns remaining buckets for targeted retry");
        assert_eq!(remaining, vec!["transient-bucket".to_string()]);
        assert!(
            pool.resyncer.status_map.read().await.contains_key("healthy-bucket"),
            "healthy bucket must recover immediately on first readable pass"
        );
        assert!(
            !pool.resyncer.status_map.read().await.contains_key("transient-bucket"),
            "transiently failing bucket must not be marked loaded yet"
        );

        // Attempt 3: retrying remaining bucket succeeds and recovers its resync state.
        let remaining_after = pool
            .clone()
            .load_resync_buckets(&remaining, CancellationToken::new())
            .await
            .expect("retry of transient bucket succeeds");
        assert!(remaining_after.is_empty());
        assert!(
            pool.resyncer.status_map.read().await.contains_key("transient-bucket"),
            "transiently failing bucket must recover once storage read succeeds"
        );
    }

    #[tokio::test]
    async fn force_delete_replay_transient_read_error_retries_and_recovers() {
        let op_id = Uuid::new_v4();
        let entry = MrfReplicateEntry {
            bucket: "force-del-bucket".to_string(),
            object: "orphan-key".to_string(),
            force_delete: true,
            force_delete_id: Some(op_id),
            force_delete_local_commit: true,
            target_arns: vec!["arn:rustfs:replication:remote-a".to_string()],
            ..Default::default()
        };
        let encoded = encode_mrf_file(&[entry]).expect("encode force-delete intent");

        let shared = empty_resync_shared_state();
        *shared.data.lock().expect("data lock") = encoded;
        let store = Arc::new(TransientFaultReplicationStore {
            inner: Arc::new(LoadResyncNodeStore::new("node-force-del", shared.clone())),
            remaining_lock_failures: AtomicUsize::new(0),
            remaining_read_failures: StdMutex::new(HashMap::from([("force-delete.bin".to_string(), 2)])),
            only_resync_metadata: false,
        });

        let scheduled = Arc::new(StdMutex::new(Vec::<DeletedObjectReplicationInfo>::new()));
        let scheduled_cb = Arc::clone(&scheduled);
        let replayed = run_force_delete_replay_with_retry(
            store,
            CancellationToken::new(),
            Duration::from_millis(5),
            Duration::from_millis(20),
            move |info| {
                let scheduled = Arc::clone(&scheduled_cb);
                Box::pin(async move {
                    scheduled.lock().expect("scheduled lock").push(info);
                })
            },
        )
        .await;

        assert_eq!(replayed, 1, "force-delete intent must replay after transient read errors clear");
        let items = scheduled.lock().expect("scheduled lock");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].bucket, "force-del-bucket");
        assert_eq!(items[0].delete_object.object_name, "orphan-key");
        assert_eq!(items[0].delete_object.force_delete_id, Some(op_id));
    }

    #[tokio::test]
    async fn load_resync_retries_lock_timeout_and_skips_corrupt_metadata_without_looping() {
        // 1. LockError::Timeout on leader lock acquisition MUST return Err (retryable),
        // never Ok(Vec::new()) (which would re-introduce the startup latch on transient RPC timeouts).
        let shared = empty_resync_shared_state();
        *shared.data.lock().expect("data lock") = load_resync_test_metadata();
        let timeout_store = Arc::new(TransientFaultReplicationStore {
            inner: Arc::new(LoadResyncNodeStore::new("node-lock-timeout", shared.clone())),
            remaining_lock_failures: AtomicUsize::new(0),
            remaining_read_failures: StdMutex::new(HashMap::new()),
            only_resync_metadata: true,
        });
        let pool = ReplicationPool::new(ReplicationPoolOpts::default(), Arc::new(ReplicationStats::new()), timeout_store).await;
        // Corrupt the on-disk resync payload and verify permanent CorruptedFormat is skipped (not retried endlessly).
        *shared.data.lock().expect("data lock") = vec![0xff, 0x00, 0xfe, 0x01];
        let remaining = pool
            .clone()
            .load_resync_buckets(&["corrupt-bucket".to_string()], CancellationToken::new())
            .await
            .expect("corrupt bucket metadata must be skipped cleanly without infinite retry");
        assert!(
            remaining.is_empty(),
            "permanently corrupt bucket resync metadata must not stay in retry_buckets"
        );
    }

    #[tokio::test]
    async fn split_init_resync_batches_coalesce_without_self_contention_and_respect_ctx_shutdown() {
        let shared = empty_resync_shared_state();
        *shared.data.lock().expect("data lock") = load_resync_test_metadata();
        shared.delay_first_read.store(true, Ordering::SeqCst);
        shared.hold_first_read.store(true, Ordering::SeqCst);
        let store = Arc::new(TransientFaultReplicationStore {
            inner: Arc::new(LoadResyncNodeStore::new("node-split-batches", shared.clone())),
            remaining_lock_failures: AtomicUsize::new(0),
            remaining_read_failures: StdMutex::new(HashMap::new()),
            only_resync_metadata: true,
        });

        let instance_ctx = crate::runtime::instance::InstanceContext::new();
        let instance_shutdown = CancellationToken::new();
        instance_ctx.bind_background_cancel_token(instance_shutdown.clone());

        let pool = ReplicationPool::new_with_cancel(
            ReplicationPoolOpts::default(),
            Arc::new(ReplicationStats::new()),
            store,
            instance_ctx.background_cancel_token(),
        )
        .await;

        // Fire batch 1 and hold it while holding `"replication/resync/load-resync.lock"`,
        // then fire batch 2 on the SAME node: batch 2 must coalesce onto the running worker
        // instead of hitting `AlreadyLocked` and permanently dropping its bucket (`@overtrue` P1 #6).
        let cancel = CancellationToken::new();
        pool.clone()
            .init_resync_internal(cancel.clone(), vec!["split-batch-bucket-1".to_string()])
            .await
            .expect("batch 1 init_resync");
        tokio::time::timeout(Duration::from_secs(2), shared.first_read_started.notified())
            .await
            .expect("batch 1 should enter load_resync_buckets while holding load-resync.lock");

        pool.clone()
            .init_resync_internal(cancel, vec!["split-batch-bucket-2".to_string()])
            .await
            .expect("batch 2 init_resync while batch 1 holds load-resync.lock");
        shared.allow_first_read.notify_waiters();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let map = pool.resyncer.status_map.read().await;
                if map.contains_key("split-batch-bucket-1") && map.contains_key("split-batch-bucket-2") {
                    break;
                }
                drop(map);
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("both split init_resync batches must recover without self-contention drop");

        // Cancelling `InstanceContext::background_cancel_token()` cancels `pool.shutdown_token`
        // even while `pool` `Arc` remains alive (`A1-10990-03`).
        assert!(!pool.shutdown_token.is_cancelled());
        instance_shutdown.cancel();
        assert!(
            pool.shutdown_token.is_cancelled(),
            "ReplicationPool::shutdown_token must link to InstanceContext::background_cancel_token"
        );
    }

    // ── MrfReplicateEntry encode/decode roundtrips ────────────────────────────

    #[test]
    fn mrf_entry_object_roundtrip() {
        let vid = Uuid::new_v4();
        let entry = MrfReplicateEntry {
            bucket: "my-bucket".to_string(),
            object: "path/to/obj".to_string(),
            version_id: Some(vid),
            retry_count: 3,
            size: 1024,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };

        let encoded = encode_mrf_file(std::slice::from_ref(&entry)).expect("encode");
        let decoded = decode_mrf_file(&encoded).expect("decode");

        assert_eq!(decoded.len(), 1);
        let got = &decoded[0];
        assert_eq!(got.bucket, "my-bucket");
        assert_eq!(got.object, "path/to/obj");
        assert_eq!(got.version_id, Some(vid));
        assert_eq!(got.retry_count, 3);
        assert_eq!(got.size, 1024);
        assert_eq!(got.op, MrfOpKind::Object);
        assert_eq!(got.delete_marker_version_id, None);
        assert!(!got.delete_marker);
    }

    #[test]
    fn mrf_object_replay_source_lookup_discards_missing_objects_and_retries_transient_errors() {
        assert!(!should_retry_mrf_source_lookup(&EcstoreError::FileNotFound));
        assert!(!should_retry_mrf_source_lookup(&EcstoreError::FileVersionNotFound));
        assert!(!should_retry_mrf_source_lookup(&EcstoreError::VersionNotFound(
            "bucket".to_string(),
            "object".to_string(),
            "version".to_string(),
        )));
        assert!(should_retry_mrf_source_lookup(&EcstoreError::Unexpected));
    }

    #[tokio::test]
    async fn mrf_object_and_metadata_replay_preserve_admission_on_source_lookup_failure() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("object-and-metadata-replay", shared.clone()));
        for op in [
            MrfOpKind::Object,
            MrfOpKind::Heal,
            MrfOpKind::ExistingObject,
            MrfOpKind::Metadata,
        ] {
            let entry = MrfReplicateEntry {
                bucket: "source".to_string(),
                object: "object".to_string(),
                version_id: Some(Uuid::new_v4()),
                op,
                target_arns: vec!["arn:rustfs:replication:admitted-target".to_string()],
                ..Default::default()
            };
            let mut retained = Vec::new();
            assert_eq!(replay_mrf_entry(&entry, &storage, &mut retained).await, None);
            assert_eq!(retained, [entry]);
        }
        assert_eq!(
            shared.delete_storage_calls.load(Ordering::SeqCst),
            4,
            "one source lookup per replay operation"
        );
    }

    #[tokio::test]
    async fn corrupt_mrf_file_is_quarantined_without_overwriting_recovery_data() {
        let shared = empty_resync_shared_state();
        let corrupt = vec![0xde, 0xad, 0xbe, 0xef];
        *shared.data.lock().expect("test data lock should not be poisoned") = corrupt.clone();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-corrupt", shared.clone()))).await;

        pool.start_mrf_processor().await;
        let handle = pool
            .task_handles
            .lock()
            .await
            .pop()
            .expect("MRF processor task should be registered");
        handle.await.expect("MRF processor should not panic");

        let writes = shared.writes.lock().expect("test writes lock should not be poisoned");
        let (file, data) = writes.first().expect("corrupt MRF data should be quarantined");
        assert!(file.starts_with(MRF_CORRUPT_FILE_PREFIX));
        assert_eq!(data, &corrupt);
        let marker = writes
            .iter()
            .find(|(file, _)| file == ReplicationMetadataStore::MRF_REPLICATION_FILE)
            .expect("active MRF path should be cleared after quarantine");
        assert!(marker.1.is_empty(), "the active MRF path should be marked absent");
        let preconditions = shared
            .last_put_preconditions
            .lock()
            .expect("test preconditions lock should not be poisoned")
            .clone()
            .expect("active MRF cleanup should be conditional");
        assert_eq!(preconditions.if_match_value(), Some("mrf-0"));
        assert_eq!(preconditions.if_none_match_value(), None);
        assert!(shared.last_put_no_lock.load(Ordering::SeqCst));
    }

    #[tokio::test]
    async fn corrupt_mrf_quarantine_preserves_a_concurrently_replaced_generation() {
        let shared = empty_resync_shared_state();
        let corrupt = vec![0xde, 0xad, 0xbe, 0xef];
        let replacement = encode_mrf_file(&[MrfReplicateEntry {
            bucket: "mrf-replacement".to_string(),
            object: "new-generation".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        }])
        .expect("replacement MRF generation should encode");
        *shared.data.lock().expect("test data lock should not be poisoned") = corrupt;
        shared.block_next_write.store(true, Ordering::SeqCst);
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-corrupt-race", shared.clone()))).await;
        let write_started = shared.write_started.notified();

        pool.start_mrf_processor().await;
        tokio::time::timeout(Duration::from_secs(2), write_started)
            .await
            .expect("quarantine write should block before its payload is persisted");
        *shared.data.lock().expect("test data lock should not be poisoned") = replacement.clone();
        shared.allow_write.notify_one();

        let handle = pool
            .task_handles
            .lock()
            .await
            .pop()
            .expect("MRF processor task should be registered");
        handle.await.expect("MRF processor should not panic");

        assert_eq!(
            *shared.data.lock().expect("test data lock should not be poisoned"),
            replacement,
            "quarantine cleanup must not clear a newer active MRF generation"
        );
        assert!(
            !shared
                .writes
                .lock()
                .expect("test writes lock should not be poisoned")
                .iter()
                .any(|(file, data)| file == ReplicationMetadataStore::MRF_REPLICATION_FILE && data.is_empty()),
            "the newer active generation must not be replaced with the empty marker"
        );
    }

    #[tokio::test]
    async fn corrupt_mrf_quarantine_retries_without_blocking_new_failures() {
        temp_env::async_with_vars([("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", Some("10"))], async {
            let shared = empty_resync_shared_state();
            shared.fail_next_write.store(true, Ordering::SeqCst);
            *shared.data.lock().expect("test data lock should not be poisoned") = vec![0xde, 0xad, 0xbe, 0xef];
            let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-corrupt-retry", shared.clone()))).await;

            pool.start_mrf_persister().await;
            pool.start_mrf_processor().await;
            pool.mrf_save_tx
                .send(MrfReplicateEntry {
                    bucket: "mrf-corrupt-retry".to_string(),
                    object: "new-failure".to_string(),
                    op: MrfOpKind::Object,
                    ..Default::default()
                })
                .await
                .expect("new failure should be staged during corrupt-file recovery");

            pool.mrf_save_tx
                .send(MrfReplicateEntry {
                    bucket: "mrf-corrupt-retry".to_string(),
                    object: "second-failure".to_string(),
                    op: MrfOpKind::Object,
                    ..Default::default()
                })
                .await
                .expect("persister should drain the first staged failure before recovery completes");
            let processor_handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF processor task should be registered");
            processor_handle.await.expect("MRF processor should retry quarantine writes");

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let quarantined = {
                        let writes = shared.writes.lock().expect("test writes lock should not be poisoned");
                        writes
                            .iter()
                            .any(|(file, data)| file.starts_with(MRF_CORRUPT_FILE_PREFIX) && data == &[0xde, 0xad, 0xbe, 0xef])
                    };
                    if quarantined {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("quarantine should retry after the injected write failure");

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let data = shared.data.lock().expect("test data lock should not be poisoned").clone();
                    if decode_mrf_file(&data).is_ok_and(|entries| {
                        ["new-failure", "second-failure"]
                            .iter()
                            .all(|object| entries.iter().any(|entry| entry.object == *object))
                    }) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("staged failures should flush after quarantine recovery");

            let persister_handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF persister task should be registered");
            persister_handle.abort();
        })
        .await;
    }

    #[tokio::test]
    async fn mrf_persister_appends_without_waiting_for_recovery() {
        temp_env::async_with_vars([("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", Some("10"))], async {
            let shared = empty_resync_shared_state();
            let seed = MrfReplicateEntry {
                bucket: "mrf-append-only".to_string(),
                object: "seed".to_string(),
                op: MrfOpKind::Object,
                ..Default::default()
            };
            *shared.data.lock().expect("test data lock should not be poisoned") =
                encode_mrf_file(std::slice::from_ref(&seed)).expect("seed MRF backlog should encode");
            let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-append-only", shared.clone()))).await;

            pool.start_mrf_persister().await;
            pool.mrf_save_tx
                .send(MrfReplicateEntry {
                    bucket: seed.bucket.clone(),
                    object: "new-failure".to_string(),
                    op: MrfOpKind::Object,
                    ..Default::default()
                })
                .await
                .expect("new MRF failure should be accepted");
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let data = shared.data.lock().expect("test data lock should not be poisoned").clone();
                    if decode_mrf_file(&data).is_ok_and(|entries| {
                        entries.len() == 2 && entries[0].object == seed.object && entries[1].object == "new-failure"
                    }) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("persister should append without a recovery handoff");
            assert!(shared.last_put_no_lock.load(Ordering::SeqCst));

            let handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF persister task should be registered");
            handle.abort();
        })
        .await;
    }

    #[tokio::test]
    async fn mrf_recovery_acknowledgement_preserves_concurrent_suffix() {
        let shared = empty_resync_shared_state();
        let completed = MrfReplicateEntry {
            bucket: "mrf-recovery-prefix".to_string(),
            object: "completed".to_string(),
            op: MrfOpKind::Delete,
            force_delete_id: Some(Uuid::new_v4()),
            ..Default::default()
        };
        let retry = MrfReplicateEntry {
            object: "retry".to_string(),
            ..completed.clone()
        };
        let suffix = MrfReplicateEntry {
            object: "concurrent-suffix".to_string(),
            ..completed.clone()
        };
        let prefix = vec![completed, retry.clone()];
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&prefix).expect("MRF recovery prefix should encode");
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-recovery-prefix", shared.clone()));
        let recovery_lock = storage
            .new_ns_lock(
                ReplicationMetadataStore::rustfs_meta_bucket(),
                ReplicationMetadataStore::MRF_REPLICATION_RECOVERY_LOCK,
            )
            .await
            .expect("recovery leader lock should be created");
        let recovery_guard = recovery_lock
            .get_write_lock(Duration::from_secs(1))
            .await
            .expect("recovery leader lock should be acquired");
        let mut pending_payload = None;
        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&suffix), &storage, &mut pending_payload, &[])
                .await
                .is_some()
        );

        let retained = acknowledge_mrf_recovery(storage, &recovery_guard, &prefix, std::slice::from_ref(&retry))
            .await
            .expect("recovery acknowledgement should preserve the suffix");

        assert_eq!(retained.len(), 2);
        assert_eq!(retained[0].object, retry.object);
        assert_eq!(retained[1].object, suffix.object);
    }

    #[tokio::test]
    async fn mrf_persister_seeds_retained_startup_entries() {
        assert!(
            runtime_sources::replication_pool().is_none(),
            "test requires the runtime replication pool to be unavailable"
        );
        temp_env::async_with_vars([("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", Some("10"))], async {
            let shared = empty_resync_shared_state();
            let retained = MrfReplicateEntry {
                bucket: "mrf-replay-seed".to_string(),
                object: "retained-delete".to_string(),
                op: MrfOpKind::Delete,
                target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
                ..Default::default()
            };
            *shared.data.lock().expect("test data lock should not be poisoned") =
                encode_mrf_file(std::slice::from_ref(&retained)).expect("MRF entry should encode");
            let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-seed", shared.clone()))).await;

            pool.start_mrf_persister().await;
            pool.start_mrf_processor().await;
            let processor_handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF processor task should be registered");
            processor_handle.await.expect("MRF processor should not panic");
            pool.mrf_save_tx
                .send(MrfReplicateEntry {
                    bucket: "mrf-replay-seed".to_string(),
                    object: "new-failure".to_string(),
                    op: MrfOpKind::Object,
                    ..Default::default()
                })
                .await
                .expect("new MRF failure should be accepted");

            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let persisted = {
                        let writes = shared.writes.lock().expect("test writes lock should not be poisoned");
                        writes
                            .iter()
                            .rev()
                            .find(|(file, _)| file == ReplicationMetadataStore::MRF_REPLICATION_FILE)
                            .map(|(_, data)| decode_mrf_file(data).expect("persisted MRF data should decode"))
                    };
                    if let Some(entries) = persisted
                        && entries.iter().any(|entry| entry.object == retained.object)
                        && entries.iter().any(|entry| entry.object == "new-failure")
                    {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("persister flush should retain startup entries");

            let persister_handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF persister task should be registered");
            persister_handle.abort();
        })
        .await;
    }

    #[tokio::test]
    async fn mrf_capped_append_retries_and_retains_existing_backlog() {
        assert!(
            runtime_sources::replication_pool().is_none(),
            "test requires the runtime replication pool to be unavailable"
        );
        temp_env::async_with_vars([("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", Some("10"))], async {
            let shared = empty_resync_shared_state();
            let retained = (0..MRF_PENDING_CAP)
                .map(|index| MrfReplicateEntry {
                    bucket: "mrf-capped-retry".to_string(),
                    object: format!("retained-{index}"),
                    op: MrfOpKind::Object,
                    ..Default::default()
                })
                .collect::<Vec<_>>();
            *shared.data.lock().expect("test data lock should not be poisoned") =
                encode_mrf_file(&retained).expect("MRF backlog should encode");
            let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-capped-retry", shared.clone()))).await;

            pool.start_mrf_persister().await;
            pool.start_mrf_processor().await;
            let processor_handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF processor task should be registered");
            processor_handle.await.expect("MRF processor should not panic");

            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    if shared.write_count.load(Ordering::SeqCst) > 0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("startup backlog should be flushed before appending a capped batch");
            shared.fail_next_write.store(true, Ordering::SeqCst);
            pool.mrf_save_tx
                .send(MrfReplicateEntry {
                    bucket: "mrf-capped-retry".to_string(),
                    object: "new-capped-failure".to_string(),
                    op: MrfOpKind::Object,
                    ..Default::default()
                })
                .await
                .expect("new capped failure should be accepted");

            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let data = shared.data.lock().expect("test data lock should not be poisoned").clone();
                    if decode_mrf_file(&data).is_ok_and(|entries| {
                        entries.len() == MRF_PENDING_CAP + 1
                            && entries.first().is_some_and(|entry| entry.object == "retained-0")
                            && entries.last().is_some_and(|entry| entry.object == "new-capped-failure")
                    }) {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("a failed capped append should be retried without dropping either batch");

            let persister_handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF persister task should be registered");
            persister_handle.abort();
        })
        .await;
    }

    #[tokio::test]
    async fn mrf_capped_append_recognizes_a_post_commit_error_after_a_concurrent_append() {
        let shared = empty_resync_shared_state();
        let initial = MrfReplicateEntry {
            bucket: "mrf-append-idempotency".to_string(),
            object: "retained".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let appended = MrfReplicateEntry {
            object: "new-failure".to_string(),
            ..initial.clone()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(std::slice::from_ref(&initial)).expect("initial MRF backlog should encode");
        shared.fail_after_write.store(true, Ordering::SeqCst);
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-append-idempotency", shared.clone()));
        let mut pending_payload = None;

        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&appended), &storage, &mut pending_payload, &[])
                .await
                .is_none(),
            "the injected post-commit error should leave the capped batch pending"
        );
        let concurrent = MrfReplicateEntry {
            object: "concurrent-failure".to_string(),
            ..initial.clone()
        };
        let mut concurrent_payload = None;
        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&concurrent), &storage, &mut concurrent_payload, &[])
                .await
                .is_some(),
            "a concurrent node should be able to append after the ambiguous save"
        );
        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&appended), &storage, &mut pending_payload, &[])
                .await
                .is_some(),
            "retry should recognize the already-committed payload"
        );

        let entries = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("persisted MRF backlog should decode");
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].bucket, initial.bucket);
        assert_eq!(entries[0].object, initial.object);
        assert_eq!(entries[1].bucket, appended.bucket);
        assert_eq!(entries[1].object, appended.object);
        assert_eq!(entries[2].bucket, concurrent.bucket);
        assert_eq!(entries[2].object, concurrent.object);
        assert_eq!(
            shared.write_count.load(Ordering::SeqCst),
            2,
            "retry must not write the appended MRF batch twice"
        );
    }

    #[tokio::test]
    async fn mrf_capped_append_retries_after_a_conditional_generation_conflict() {
        let shared = empty_resync_shared_state();
        let initial = MrfReplicateEntry {
            bucket: "mrf-append-cas".to_string(),
            object: "retained".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let concurrent = MrfReplicateEntry {
            object: "concurrent".to_string(),
            ..initial.clone()
        };
        let appended = MrfReplicateEntry {
            object: "new-failure".to_string(),
            ..initial.clone()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(std::slice::from_ref(&initial)).expect("initial MRF backlog should encode");
        shared
            .conditional_write_replacements
            .lock()
            .expect("test replacement lock should not be poisoned")
            .push_back(encode_mrf_file(&[initial.clone(), concurrent.clone()]).expect("replacement should encode"));
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-append-cas", shared.clone()));
        let mut pending_payload = None;

        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&appended), &storage, &mut pending_payload, &[])
                .await
                .is_none(),
            "a stale capped append must not overwrite a concurrent generation"
        );
        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&appended), &storage, &mut pending_payload, &[])
                .await
                .is_some(),
            "the capped append should retry against the concurrent generation"
        );

        let entries = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("persisted MRF backlog should decode");
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].object, initial.object);
        assert_eq!(entries[1].object, concurrent.object);
        assert_eq!(entries[2].object, appended.object);
    }

    #[tokio::test]
    async fn mrf_capped_append_rejects_an_existing_generation_without_an_etag() {
        let shared = empty_resync_shared_state();
        let initial = MrfReplicateEntry {
            bucket: "mrf-append-no-etag".to_string(),
            object: "retained".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(std::slice::from_ref(&initial)).expect("initial MRF backlog should encode");
        shared.omit_etag.store(true, Ordering::SeqCst);
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-append-no-etag", shared.clone()));
        let appended = MrfReplicateEntry {
            object: "new-failure".to_string(),
            ..initial.clone()
        };
        let mut pending_payload = None;

        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&appended), &storage, &mut pending_payload, &[])
                .await
                .is_none(),
            "an existing MRF generation without an ETag must fail closed"
        );
        assert!(
            shared
                .writes
                .lock()
                .expect("test writes lock should not be poisoned")
                .is_empty(),
            "the un-fenced capped append must not write"
        );
        let entries = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("the original MRF backlog should remain readable");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].object, initial.object);
    }

    #[tokio::test]
    async fn mrf_capped_append_replaces_an_existing_empty_generation_conditionally() {
        let shared = empty_resync_shared_state();
        shared.empty_object_exists.store(true, Ordering::SeqCst);
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-append-empty", shared.clone()));
        let appended = MrfReplicateEntry {
            bucket: "mrf-append-empty".to_string(),
            object: "new-failure".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let mut pending_payload = None;

        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&appended), &storage, &mut pending_payload, &[])
                .await
                .is_some(),
            "an existing empty MRF generation should be replaced"
        );
        let preconditions = shared
            .last_put_preconditions
            .lock()
            .expect("test preconditions lock should not be poisoned")
            .clone()
            .expect("the empty generation replacement should be conditional");
        assert_eq!(preconditions.if_match_value(), Some("mrf-0"));
        assert_eq!(preconditions.if_none_match_value(), None);
        assert!(shared.last_put_no_lock.load(Ordering::SeqCst));
        let entries = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("the replaced MRF backlog should decode");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].object, appended.object);
    }

    #[tokio::test]
    async fn mrf_capped_append_recovers_a_late_corrupt_generation() {
        let shared = empty_resync_shared_state();
        let retained = MrfReplicateEntry {
            bucket: "mrf-late-corruption".to_string(),
            object: "retained".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let appended = MrfReplicateEntry {
            bucket: retained.bucket.clone(),
            object: "appended-after-corruption".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") = vec![0xde, 0xad, 0xbe, 0xef];
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-late-corruption", shared.clone()));
        let mut pending_payload = None;

        assert!(
            append_mrf_entries_to_disk(
                std::slice::from_ref(&appended),
                &storage,
                &mut pending_payload,
                std::slice::from_ref(&retained),
            )
            .await
            .is_some(),
            "a corrupt active generation should be quarantined and rebuilt"
        );

        let writes = shared.writes.lock().expect("test writes lock should not be poisoned");
        assert!(
            writes
                .iter()
                .any(|(file, data)| file.starts_with(MRF_CORRUPT_FILE_PREFIX) && data == &[0xde, 0xad, 0xbe, 0xef]),
            "the corrupt active generation should be retained in quarantine"
        );
        let recovered = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("the active MRF generation should be rebuilt");
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].object, retained.object);
        assert_eq!(recovered[1].object, appended.object);
    }

    #[tokio::test]
    async fn mrf_recovery_leader_lock_allows_only_one_processor() {
        assert!(
            runtime_sources::replication_pool().is_none(),
            "test requires the runtime replication pool to be unavailable"
        );
        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], async {
            let shared = empty_resync_shared_state();
            let entry = MrfReplicateEntry {
                bucket: "mrf-recovery-leader".to_string(),
                object: "pending".to_string(),
                op: MrfOpKind::Object,
                ..Default::default()
            };
            *shared.data.lock().expect("test data lock should not be poisoned") =
                encode_mrf_file(std::slice::from_ref(&entry)).expect("MRF entry should encode");
            shared.delay_first_read.store(true, Ordering::SeqCst);
            let leader_pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-leader-a", shared.clone()))).await;
            let skipped_pool =
                new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-leader-b", shared.clone()))).await;

            leader_pool.start_mrf_processor().await;
            tokio::time::timeout(Duration::from_secs(2), shared.first_read_started.notified())
                .await
                .expect("the leader should start reading the MRF backlog");
            skipped_pool.start_mrf_processor().await;

            let skipped_handle = skipped_pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF processor task should be registered for skipped node");
            skipped_handle.await.expect("skipped MRF processor should not panic");

            let leader_handle = leader_pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF processor task should be registered for leader");
            leader_handle.await.expect("leader MRF processor should not panic");

            assert_eq!(
                shared.read_count.load(Ordering::SeqCst),
                2,
                "only the leader should read the backlog: once for replay and once for acknowledgement"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn mrf_recovery_acknowledgement_rejects_changed_prefix() {
        let shared = empty_resync_shared_state();
        let completed = MrfReplicateEntry {
            bucket: "mrf-prefix-changed".to_string(),
            object: "completed".to_string(),
            retry_count: 1,
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let retry = MrfReplicateEntry {
            object: "retry".to_string(),
            ..completed.clone()
        };
        let mut changed = completed.clone();
        changed.retry_count = 2;
        let prefix = vec![completed, retry.clone()];
        let current = vec![changed, retry];
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&current).expect("changed MRF prefix should encode");
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-prefix-changed", shared.clone()));
        let recovery_lock = storage
            .new_ns_lock(
                ReplicationMetadataStore::rustfs_meta_bucket(),
                ReplicationMetadataStore::MRF_REPLICATION_RECOVERY_LOCK,
            )
            .await
            .expect("recovery leader lock should be created");
        let recovery_guard = recovery_lock
            .get_write_lock(Duration::from_secs(1))
            .await
            .expect("recovery leader lock should be acquired");

        let error = acknowledge_mrf_recovery(storage.clone(), &recovery_guard, &prefix, &[])
            .await
            .expect_err("acknowledgement must reject a changed recovery prefix");

        assert!(error.to_string().contains("prefix changed"));
        let persisted = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("changed MRF prefix should remain readable");
        assert_eq!(persisted, current);
    }

    #[tokio::test]
    async fn mrf_recovery_acknowledgement_write_failure_preserves_prefix() {
        let shared = empty_resync_shared_state();
        let entry = MrfReplicateEntry {
            bucket: "mrf-ack-write-failure".to_string(),
            object: "completed".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let prefix = vec![entry.clone()];
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&prefix).expect("MRF prefix should encode");
        shared.fail_next_write.store(true, Ordering::SeqCst);
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-ack-write-failure", shared.clone()));
        let recovery_lock = storage
            .new_ns_lock(
                ReplicationMetadataStore::rustfs_meta_bucket(),
                ReplicationMetadataStore::MRF_REPLICATION_RECOVERY_LOCK,
            )
            .await
            .expect("recovery leader lock should be created");
        let recovery_guard = recovery_lock
            .get_write_lock(Duration::from_secs(1))
            .await
            .expect("recovery leader lock should be acquired");

        assert!(
            acknowledge_mrf_recovery(storage, &recovery_guard, &prefix, &[])
                .await
                .is_err(),
            "acknowledgement must fail closed when the conditional save fails"
        );
        let persisted = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("the original MRF prefix should remain readable");
        assert_eq!(persisted, prefix);
    }

    #[tokio::test]
    async fn mrf_appenders_accumulate_without_overwriting_each_other() {
        let shared = empty_resync_shared_state();
        let first = MrfReplicateEntry {
            bucket: "mrf-multi-writer".to_string(),
            object: "first".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let second = MrfReplicateEntry {
            object: "second".to_string(),
            ..first.clone()
        };
        let first_storage = Arc::new(LoadResyncNodeStore::new("mrf-writer-a", shared.clone()));
        let second_storage = Arc::new(LoadResyncNodeStore::new("mrf-writer-b", shared.clone()));
        let mut first_payload = None;
        let mut second_payload = None;

        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&first), &first_storage, &mut first_payload, &[])
                .await
                .is_some()
        );
        assert!(
            append_mrf_entries_to_disk(std::slice::from_ref(&second), &second_storage, &mut second_payload, &[])
                .await
                .is_some()
        );

        let persisted = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("combined MRF backlog should decode");
        assert_eq!(persisted, vec![first, second]);
    }

    #[test]
    fn mrf_recovery_prefix_matching_checks_all_persisted_fields() {
        let original = MrfReplicateEntry {
            bucket: "mrf-prefix".to_string(),
            object: "object".to_string(),
            retry_count: 1,
            size: 10,
            op: MrfOpKind::Object,
            ..Default::default()
        };
        let mut changed = original.clone();
        changed.retry_count = 2;
        assert!(!mrf_prefix_matches(&[changed], std::slice::from_ref(&original)));

        let mut suffix = original.clone();
        suffix.object = "suffix".to_string();
        assert!(mrf_prefix_matches(&[original.clone(), suffix], &[original]));
    }

    #[tokio::test]
    async fn mrf_delete_replay_retry_is_retained_on_disk_when_runtime_pool_is_unavailable() {
        assert!(
            runtime_sources::replication_pool().is_none(),
            "test requires the runtime replication pool to be unavailable"
        );
        let shared = empty_resync_shared_state();
        let entry = MrfReplicateEntry {
            bucket: "mrf-replay-retry".to_string(),
            object: "destructive-delete".to_string(),
            op: MrfOpKind::Delete,
            target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(std::slice::from_ref(&entry)).expect("MRF entry should encode");
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-retry", shared.clone()))).await;

        pool.start_mrf_processor().await;
        let handle = pool
            .task_handles
            .lock()
            .await
            .pop()
            .expect("MRF processor task should be registered");
        handle.await.expect("MRF processor should not panic");
        let retained = decode_mrf_file(&shared.data.lock().expect("test data lock should not be poisoned"))
            .expect("processor should keep retry entries readable")
            .pop()
            .expect("the unavailable runtime pool should retain the entry on disk");
        assert_eq!(retained.bucket, entry.bucket);
        assert_eq!(retained.object, entry.object);
        assert_eq!(retained.version_id, entry.version_id);
        assert_eq!(retained.target_arns, entry.target_arns);
        tokio::time::timeout(Duration::from_secs(1), pool.mrf_replay_notify.notified())
            .await
            .expect("a retained startup replay must wake the runtime retry loop before its periodic interval");
    }

    #[tokio::test]
    async fn mrf_replay_loop_drains_entries_persisted_after_startup() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-runtime-replay", shared.clone()));
        // A force-delete intent from a superseded generation replays as
        // Skipped, so a pass that reaches it acknowledges it off the journal.
        let stale_intent = |object: &str| MrfReplicateEntry {
            bucket: "mrf-runtime-replay".to_string(),
            object: object.to_string(),
            op: MrfOpKind::Delete,
            force_delete_id: Some(uuid::Uuid::new_v4()),
            force_delete_local_commit: false,
            target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
            ..Default::default()
        };
        let journal_drained = || async {
            tokio::time::timeout(Duration::from_secs(5), async {
                while !shared.data.lock().expect("test data lock should not be poisoned").is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .is_ok()
        };

        let handle = spawn_mrf_replay_loop(storage, Duration::from_millis(20));
        for object in ["first", "second"] {
            *shared.data.lock().expect("test data lock should not be poisoned") =
                encode_mrf_file(&[stale_intent(object)]).expect("MRF entry should encode");
            assert!(
                journal_drained().await,
                "an MRF entry persisted while the server runs must be replayed without a restart ({object})"
            );
        }
        handle.abort();
    }

    #[tokio::test]
    async fn mrf_periodic_replay_runs_once_per_interval_across_nodes() {
        let shared = empty_resync_shared_state();
        let node_a = Arc::new(LoadResyncNodeStore::new("mrf-node-a", shared.clone()));
        let node_b = Arc::new(LoadResyncNodeStore::new("mrf-node-b", shared.clone()));
        let interval = Duration::from_secs(1);
        let persist_backlog = |object: &str| {
            let entry = MrfReplicateEntry {
                bucket: "mrf-node-replay".to_string(),
                object: object.to_string(),
                op: MrfOpKind::Delete,
                force_delete_id: Some(uuid::Uuid::new_v4()),
                force_delete_local_commit: false,
                target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
                ..Default::default()
            };
            *shared.data.lock().expect("test data lock should not be poisoned") =
                encode_mrf_file(&[entry]).expect("MRF entry should encode");
        };
        let journal_is_empty = || shared.data.lock().expect("test data lock should not be poisoned").is_empty();

        persist_backlog("first");
        assert_eq!(
            replay_mrf_journal(&node_a, Some(interval)).await,
            MrfReplayOutcome::Drained,
            "node A's periodic pass should replay and drain"
        );
        assert!(journal_is_empty(), "node A's pass should acknowledge the replayed entry");

        // Node B's timer fires within the same interval with a backlog present.
        persist_backlog("second");
        assert_eq!(
            replay_mrf_journal(&node_b, Some(interval)).await,
            MrfReplayOutcome::SkippedOrLocked,
            "a node must not replay within one interval of another node's pass"
        );
        assert!(!journal_is_empty(), "the backlog should wait for the next interval");

        assert_eq!(
            replay_mrf_journal(&node_b, None).await,
            MrfReplayOutcome::Drained,
            "the startup pass should replay regardless of the shared stamp"
        );
        assert!(journal_is_empty(), "the startup pass should acknowledge the replayed entry");

        persist_backlog("third");
        tokio::time::sleep(interval).await;
        assert_eq!(
            replay_mrf_journal(&node_a, Some(interval)).await,
            MrfReplayOutcome::Drained,
            "a periodic pass should replay once the interval has elapsed"
        );
        assert!(journal_is_empty(), "the due pass should acknowledge the replayed entry");
    }

    #[tokio::test]
    async fn source_deferred_delete_and_object_retry_fast_before_mrf_journal() {
        let arn = "arn:test";
        let shared = empty_resync_shared_state();
        *shared.delete_error.lock().expect("delete error lock should not be poisoned") = EcstoreError::Lock(
            rustfs_lock::LockError::internal("Lock acquisition timeout for resource 'source/dm-key@latest' after 5s".to_string()),
        );
        let storage = Arc::new(LoadResyncNodeStore::new("fast-retry-test", shared));
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        let (retry_tx, mut retry_rx) = mpsc::channel(16);
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(16);
        let fast_retry = FastRetryContext::with_config(retry_tx, 16, Duration::from_millis(5));

        // 1. Delete marker hitting SourceDeferred should perform 3 bounded in-memory retries
        //    before falling back to mrf_save_tx on the 4th failure.
        let delete_marker = DeletedObjectReplicationInfo {
            bucket: "source".to_string(),
            delete_object: ReplicationDeletedObject {
                object_name: "dm-key".to_string(),
                delete_marker: true,
                replication_state: Some(ReplicationState {
                    replicate_decision_str: test_replicate_decision(&[arn]).to_string(),
                    targets: HashMap::from([(arn.to_string(), ReplicationStatusType::Pending)]),
                    ..Default::default()
                }),
                ..Default::default()
            },
            op_type: ReplicationType::Delete,
            ..Default::default()
        };

        let mut current = ReplicationOperation::Delete(Box::new(delete_marker));
        for attempt in 0..SOURCE_DEFERRED_FAST_RETRY_MAX {
            process_replication_operation_with_retry(
                current,
                UploadClaims::default(),
                stats.clone(),
                storage.clone(),
                in_flight.clone(),
                &mrf_save_tx,
                Some(&fast_retry),
            )
            .await;
            assert!(
                mrf_save_rx.try_recv().is_err(),
                "delete marker should not journal before fast retries are exhausted (attempt {attempt})"
            );
            current = tokio::time::timeout(Duration::from_secs(2), retry_rx.recv())
                .await
                .expect("fast retry should arrive promptly")
                .expect("retry channel should stay open");
        }
        // Exhausted attempt: journals to MRF and schedules no further fast retry.
        process_replication_operation_with_retry(
            current,
            UploadClaims::default(),
            stats.clone(),
            storage.clone(),
            in_flight.clone(),
            &mrf_save_tx,
            Some(&fast_retry),
        )
        .await;
        let journaled = mrf_save_rx
            .try_recv()
            .expect("exhausted delete marker should fall back to MRF journal");
        assert_eq!((journaled.bucket.as_str(), journaled.object.as_str()), ("source", "dm-key"));
        assert!(
            tokio::time::timeout(Duration::from_millis(50), retry_rx.recv())
                .await
                .is_err(),
            "no additional fast retry should be scheduled after exhaustion"
        );

        // 2. Version purge hitting SourceDeferred MUST always journal immediately for crash durability.
        let version_purge = purged_on_target_delete(arn, Uuid::new_v4(), VersionPurgeStatusType::Complete);
        process_replication_operation_with_retry(
            ReplicationOperation::Delete(Box::new(version_purge)),
            UploadClaims::default(),
            stats.clone(),
            storage.clone(),
            in_flight.clone(),
            &mrf_save_tx,
            Some(&fast_retry),
        )
        .await;
        let purge_journaled = mrf_save_rx
            .try_recv()
            .expect("version purge must journal immediately on SourceDeferred");
        assert_eq!(purge_journaled.object, "purged");
        // Drain the concurrent fast retry scheduled for the version purge.
        let _ = tokio::time::timeout(Duration::from_secs(2), retry_rx.recv())
            .await
            .expect("version purge fast retry should also arrive");

        // 3. Object returning ReplicationAttemptDisposition::Retry performs 3 fast retries then journals.
        let mut obj = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "obj-retry".to_string(),
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::Object,
            dsc: test_replicate_decision(&[arn]),
            ..Default::default()
        };
        obj.replication_generation.invalid = true;
        let mut current_obj = ReplicationOperation::Object(Box::new(obj));
        for attempt in 0..SOURCE_DEFERRED_FAST_RETRY_MAX {
            process_replication_operation_with_retry(
                current_obj,
                UploadClaims::default(),
                stats.clone(),
                storage.clone(),
                in_flight.clone(),
                &mrf_save_tx,
                Some(&fast_retry),
            )
            .await;
            assert!(
                mrf_save_rx.try_recv().is_err(),
                "object retry should not journal before exhaustion (attempt {attempt})"
            );
            current_obj = tokio::time::timeout(Duration::from_secs(2), retry_rx.recv())
                .await
                .expect("object fast retry should arrive promptly")
                .expect("retry channel should stay open");
        }
        process_replication_operation_with_retry(
            current_obj,
            UploadClaims::default(),
            stats.clone(),
            storage.clone(),
            in_flight.clone(),
            &mrf_save_tx,
            Some(&fast_retry),
        )
        .await;
        let obj_journaled = mrf_save_rx
            .try_recv()
            .expect("exhausted object retry should fall back to MRF journal");
        assert_eq!(obj_journaled.object, "obj-retry");
    }

    #[tokio::test]
    async fn mrf_replay_loop_wakes_promptly_on_flush_notify() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-wake-replay", shared.clone()));
        let wake_notify = Arc::new(Notify::new());
        let stale_intent = |object: &str| MrfReplicateEntry {
            bucket: "mrf-wake-bucket".to_string(),
            object: object.to_string(),
            op: MrfOpKind::Delete,
            force_delete_id: Some(Uuid::new_v4()),
            force_delete_local_commit: false,
            target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
            ..Default::default()
        };
        let journal_drained = || async {
            tokio::time::timeout(Duration::from_secs(2), async {
                while !shared.data.lock().expect("test data lock should not be poisoned").is_empty() {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .is_ok()
        };

        // Long periodic interval (300s), short wake debounce (30ms).
        let handle = spawn_mrf_replay_loop_with_notify(
            storage,
            MRF_REPLAY_INTERVAL,
            Some(Arc::clone(&wake_notify)),
            Duration::from_millis(30),
        );
        for object in ["wake-first", "wake-second-within-debounce"] {
            *shared.data.lock().expect("test data lock should not be poisoned") =
                encode_mrf_file(&[stale_intent(object)]).expect("MRF entry should encode");
            wake_notify.notify_one();
            assert!(
                journal_drained().await,
                "flush notification must wake MRF replay promptly without waiting 300s ({object})"
            );
        }
        handle.abort();
    }

    #[tokio::test]
    async fn mrf_replay_loop_retries_retained_pending_with_backoff_and_resets_on_drain() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-retained-backoff", shared.clone()));
        let wake_notify = Arc::new(Notify::new());
        // An Object entry hits `LoadResyncNodeStore::get_object_info` -> `NotImplemented`
        // (retryable), so every pass retains it and returns `MrfReplayOutcome::RetainedPending`.
        let retained_entry = MrfReplicateEntry {
            bucket: "mrf-retained-bucket".to_string(),
            object: "retained-obj".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&[retained_entry]).expect("MRF entry should encode");

        let handle = spawn_mrf_replay_loop_with_notify(
            storage,
            MRF_REPLAY_INTERVAL,
            Some(Arc::clone(&wake_notify)),
            Duration::from_millis(30),
        );
        // Single wake: passes 2 and 3 must run automatically via retained backoff
        // (30ms -> 60ms) without waiting 300s or requiring additional notifications.
        wake_notify.notify_one();
        tokio::time::timeout(Duration::from_secs(2), async {
            while shared.write_count.load(Ordering::SeqCst) < 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("retained MRF entries must keep retrying with bounded backoff instead of falling back to 300s");
        assert!(shared.delete_storage_calls.load(Ordering::SeqCst) >= 3);

        // Replace with an entry that drains cleanly (`Drained`) so the next backoff
        // tick clears the armed deadline and returns the loop to the 300s idle interval.
        let draining_entry = MrfReplicateEntry {
            bucket: "mrf-retained-bucket".to_string(),
            object: "draining-intent".to_string(),
            op: MrfOpKind::Delete,
            force_delete_id: Some(Uuid::new_v4()),
            force_delete_local_commit: false,
            target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&[draining_entry]).expect("MRF entry should encode");
        tokio::time::timeout(Duration::from_secs(2), async {
            while !shared.data.lock().expect("test data lock should not be poisoned").is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("next backoff retry should drain the journal");

        // After `Drained`, no further reads should occur during an idle window > debounce.
        let reads_after_drain = shared.read_count.load(Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(150)).await;
        assert_eq!(
            shared.read_count.load(Ordering::SeqCst),
            reads_after_drain,
            "Drained outcome must clear backoff and return to the idle MRF_REPLAY_INTERVAL"
        );
        handle.abort();
    }

    #[tokio::test]
    async fn mrf_replay_loop_keeps_deferred_wake_armed_across_skipped_or_locked() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-deferred-stay-armed", shared.clone()));
        let wake_notify = Arc::new(Notify::new());
        let draining_entry = MrfReplicateEntry {
            bucket: "mrf-deferred-bucket".to_string(),
            object: "stay-armed".to_string(),
            op: MrfOpKind::Delete,
            force_delete_id: Some(Uuid::new_v4()),
            force_delete_local_commit: false,
            target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&[draining_entry]).expect("MRF entry should encode");

        // Stamp 50ms ahead with 100ms debounce:
        // - t=0ms (DirectWake): |0 - 50| = 50 < 100 -> SkippedOrLocked, arms DeferredWake #1 (+100ms).
        // - t=100ms (DeferredWake #1): |100 - 50| = 50 < 100 -> SkippedOrLocked again!
        //   Must stay armed for DeferredWake #2 (+100ms) instead of falling back to 300s.
        // - t=200ms (DeferredWake #2): |200 - 50| = 150 >= 100 -> Drained.
        *shared
            .replay_stamp
            .lock()
            .expect("test replay stamp lock should not be poisoned") = Some((unix_millis_now() + 50).to_string().into_bytes());

        let handle = spawn_mrf_replay_loop_with_notify(
            storage,
            MRF_REPLAY_INTERVAL,
            Some(Arc::clone(&wake_notify)),
            Duration::from_millis(100),
        );
        wake_notify.notify_one();

        tokio::time::timeout(Duration::from_secs(2), async {
            while !shared.data.lock().expect("test data lock should not be poisoned").is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("DeferredWake returning SkippedOrLocked must stay armed instead of dropping to 300s");
        handle.abort();
    }

    #[tokio::test]
    async fn mrf_replay_loop_wakes_promptly_on_notify_during_long_retained_backoff() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("mrf-wake-during-backoff", shared.clone()));
        let wake_notify = Arc::new(Notify::new());
        let retained_entry = MrfReplicateEntry {
            bucket: "mrf-backoff-wake".to_string(),
            object: "retained-obj".to_string(),
            op: MrfOpKind::Object,
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&[retained_entry]).expect("MRF entry should encode");

        // Backoff progression with 40ms debounce: 40 -> 80 -> 160 -> 320 -> 640 -> 1280ms.
        let handle = spawn_mrf_replay_loop_with_notify(
            storage,
            MRF_REPLAY_INTERVAL,
            Some(Arc::clone(&wake_notify)),
            Duration::from_millis(40),
        );
        wake_notify.notify_one();
        tokio::time::timeout(Duration::from_secs(4), async {
            while shared.write_count.load(Ordering::SeqCst) < 6 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("loop should reach the 1280ms backoff tier");

        // Wait past the 40ms debounce window while ~1220ms of retained backoff remains,
        // swap to a drainable entry, and fire a target-recovery notify.
        tokio::time::sleep(Duration::from_millis(60)).await;
        let draining_entry = MrfReplicateEntry {
            bucket: "mrf-backoff-wake".to_string(),
            object: "recovered-intent".to_string(),
            op: MrfOpKind::Delete,
            force_delete_id: Some(Uuid::new_v4()),
            force_delete_local_commit: false,
            target_arns: vec!["arn:rustfs:replication:target-a".to_string()],
            ..Default::default()
        };
        *shared.data.lock().expect("test data lock should not be poisoned") =
            encode_mrf_file(&[draining_entry]).expect("MRF entry should encode");
        wake_notify.notify_one();

        tokio::time::timeout(Duration::from_millis(500), async {
            while !shared.data.lock().expect("test data lock should not be poisoned").is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("target recovery notify must wake replay immediately instead of waiting out the long retained backoff");
        handle.abort();
    }

    #[tokio::test]
    async fn replication_pool_trait_notify_mrf_replay_wakes_replayer() {
        let shared = empty_resync_shared_state();
        let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-trait-notify", shared))).await;
        let notified = pool.mrf_replay_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let trait_pool: &DynReplicationPool = pool.as_ref();
        trait_pool.notify_mrf_replay();

        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("ReplicationPoolTrait::notify_mrf_replay must wake mrf_replay_notify");
    }

    #[tokio::test]
    async fn mrf_persister_notifies_only_after_successful_flush() {
        temp_env::async_with_vars([("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", Some("10"))], async {
            let shared = empty_resync_shared_state();
            shared.fail_next_write.store(true, Ordering::SeqCst);
            shared.block_next_write.store(true, Ordering::SeqCst);
            let pool = new_test_replication_pool(Arc::new(LoadResyncNodeStore::new("mrf-flush-notify", shared.clone()))).await;
            pool.start_mrf_persister().await;
            pool.mrf_save_tx
                .send(MrfReplicateEntry {
                    bucket: "mrf-flush-notify".to_string(),
                    object: "retry-after-commit".to_string(),
                    op: MrfOpKind::Object,
                    ..Default::default()
                })
                .await
                .expect("failure should enter the persister");

            // The first write failed; the retry stops before committing any bytes.
            tokio::time::timeout(Duration::from_secs(2), shared.write_started.notified())
                .await
                .expect("retry should block at the persistence boundary");
            let notified = pool.mrf_replay_notify.notified();
            tokio::pin!(notified);
            assert!(
                futures::poll!(notified.as_mut()).is_pending(),
                "a failed or still-uncommitted flush must not wake replay"
            );
            assert!(shared.data.lock().expect("test data lock should not be poisoned").is_empty());

            shared.allow_write.notify_one();
            tokio::time::timeout(Duration::from_secs(2), notified)
                .await
                .expect("committed entries must wake replay without waiting for its periodic interval");
            let data = shared.data.lock().expect("test data lock should not be poisoned").clone();
            let entries = decode_mrf_file(&data).expect("the notified journal must contain committed work");
            assert_eq!(entries.len(), 1);
            assert_eq!(entries[0].object, "retry-after-commit");
            let handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("persister task should be tracked");
            handle.abort();
            assert!(
                handle
                    .await
                    .expect_err("persister should stop on cancellation")
                    .is_cancelled()
            );
        })
        .await;
    }

    #[tokio::test]
    async fn mrf_persister_retries_failed_flush_with_backoff_instead_of_interval() {
        temp_env::async_with_vars([("RUSTFS_REPL_MRF_FLUSH_INTERVAL_MS", Some("60000"))], async {
            let shared = empty_resync_shared_state();
            shared.fail_next_write.store(true, Ordering::SeqCst);
            let pool = new_test_replication_pool_with_mrf_capacity(
                Arc::new(LoadResyncNodeStore::new("mrf-fast-retry", shared.clone())),
                1024,
            )
            .await;

            pool.start_mrf_persister().await;
            tokio::task::yield_now().await;
            for index in 0..1000 {
                pool.mrf_save_tx
                    .send(MrfReplicateEntry {
                        bucket: "mrf-fast-retry".to_string(),
                        object: format!("entry-{index}"),
                        op: MrfOpKind::Object,
                        ..Default::default()
                    })
                    .await
                    .expect("MRF entry should queue");
            }

            // Despite the 60s flush interval, the failed first flush must retry via
            // MRF_RETRY_INITIAL_DELAY (100ms) instead of waiting one or two full intervals.
            tokio::time::timeout(Duration::from_secs(3), async {
                loop {
                    let data = shared.data.lock().expect("test data lock should not be poisoned").clone();
                    if decode_mrf_file(&data).is_ok_and(|entries| entries.len() == 1000) {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .expect("failed MRF flush should retry quickly via backoff instead of waiting 60s");

            let persister_handle = pool
                .task_handles
                .lock()
                .await
                .pop()
                .expect("MRF persister task should be registered");
            persister_handle.abort();
        })
        .await;
    }

    #[test]
    fn mrf_replay_due_tolerates_missing_and_skewed_stamps() {
        let interval = Duration::from_secs(300);
        let now = 1_000_000_000;
        assert!(mrf_replay_due(None, now, interval));
        assert!(!mrf_replay_due(Some(now - 299_999), now, interval));
        assert!(mrf_replay_due(Some(now - 300_000), now, interval));
        assert!(
            !mrf_replay_due(Some(now + 1_000), now, interval),
            "small clock skew should still space passes"
        );
        assert!(
            mrf_replay_due(Some(now + 300_000), now, interval),
            "a stamp an interval ahead must not suppress replay"
        );
    }

    #[test]
    fn mrf_entry_delete_marker_roundtrip() {
        let dm_vid = Uuid::new_v4();
        // A specific, non-now() nanosecond timestamp: replay must preserve this exact value
        // instead of stamping the replica with the current time (backlog#867).
        let mtime_nanos = 1_705_312_200_123_456_789i64;
        let entry = MrfReplicateEntry {
            bucket: "del-bucket".to_string(),
            object: "key".to_string(),
            version_id: None,
            retry_count: 0,
            size: 0,
            op: MrfOpKind::Delete,
            force_delete: false,
            delete_marker_version_id: Some(dm_vid),
            delete_marker: true,
            delete_marker_mtime: Some(mtime_nanos),
            target_arns: Vec::new(),
            ..Default::default()
        };

        let encoded = encode_mrf_file(std::slice::from_ref(&entry)).expect("encode");
        let decoded = decode_mrf_file(&encoded).expect("decode");

        assert_eq!(decoded.len(), 1);
        let got = &decoded[0];
        assert_eq!(got.bucket, "del-bucket");
        assert_eq!(got.object, "key");
        assert_eq!(got.version_id, None);
        assert_eq!(got.op, MrfOpKind::Delete);
        assert_eq!(got.delete_marker_version_id, Some(dm_vid));
        assert!(got.delete_marker);
        assert_eq!(
            got.delete_marker_mtime,
            Some(mtime_nanos),
            "delete-marker mtime must survive the MRF disk round-trip"
        );
    }

    #[test]
    fn mrf_entry_versioned_delete_roundtrip() {
        let vid = Uuid::new_v4();
        let entry = MrfReplicateEntry {
            bucket: "ver-bucket".to_string(),
            object: "versioned-key".to_string(),
            version_id: Some(vid),
            retry_count: 0,
            size: 0,
            op: MrfOpKind::Delete,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };

        let encoded = encode_mrf_file(&[entry]).expect("encode");
        let decoded = decode_mrf_file(&encoded).expect("decode");

        assert_eq!(decoded.len(), 1);
        let got = &decoded[0];
        assert_eq!(got.op, MrfOpKind::Delete);
        assert_eq!(got.version_id, Some(vid));
        assert_eq!(got.delete_marker_version_id, None);
        assert!(!got.delete_marker);
    }

    #[test]
    fn mrf_entry_mixed_batch_roundtrip() {
        let obj_vid = Uuid::new_v4();
        let del_dm_vid = Uuid::new_v4();
        let entries = vec![
            MrfReplicateEntry {
                bucket: "b".to_string(),
                object: "obj".to_string(),
                version_id: Some(obj_vid),
                retry_count: 1,
                size: 512,
                op: MrfOpKind::Object,
                force_delete: false,
                delete_marker_version_id: None,
                delete_marker: false,
                delete_marker_mtime: None,
                target_arns: Vec::new(),
                ..Default::default()
            },
            MrfReplicateEntry {
                bucket: "b".to_string(),
                object: "del".to_string(),
                version_id: None,
                retry_count: 0,
                size: 0,
                op: MrfOpKind::Delete,
                force_delete: false,
                delete_marker_version_id: Some(del_dm_vid),
                delete_marker: true,
                delete_marker_mtime: None,
                target_arns: Vec::new(),
                ..Default::default()
            },
        ];

        let encoded = encode_mrf_file(&entries).expect("encode");
        let decoded = decode_mrf_file(&encoded).expect("decode");

        assert_eq!(decoded.len(), 2);
        assert_eq!(decoded[0].op, MrfOpKind::Object);
        assert_eq!(decoded[0].version_id, Some(obj_vid));
        assert_eq!(decoded[1].op, MrfOpKind::Delete);
        assert_eq!(decoded[1].delete_marker_version_id, Some(del_dm_vid));
        assert!(decoded[1].delete_marker);
    }

    // ── Recovery replay routing ───────────────────────────────────────────────

    #[test]
    fn mrf_entry_op_routes_correctly() {
        // Object entries must have op=Object so the processor calls get_object_info + heal.
        let obj_entry = MrfReplicateEntry {
            bucket: "b".to_string(),
            object: "o".to_string(),
            version_id: None,
            retry_count: 0,
            size: 0,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };
        assert_eq!(obj_entry.op, MrfOpKind::Object);

        // Delete entries must have op=Delete so the processor calls schedule_replication_delete.
        let del_entry = MrfReplicateEntry {
            bucket: "b".to_string(),
            object: "o".to_string(),
            version_id: None,
            retry_count: 0,
            size: 0,
            op: MrfOpKind::Delete,
            force_delete: false,
            delete_marker_version_id: Some(Uuid::new_v4()),
            delete_marker: true,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };
        assert_eq!(del_entry.op, MrfOpKind::Delete);

        // Entries written by old code (before the op field existed) must deserialise as Object
        // so existing recovery behaviour is preserved.
        let legacy_entry = MrfReplicateEntry {
            bucket: "b".to_string(),
            object: "o".to_string(),
            version_id: None,
            retry_count: 0,
            size: 0,
            op: MrfOpKind::default(),
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        };
        assert_eq!(legacy_entry.op, MrfOpKind::Object, "legacy default must be Object");
    }

    #[test]
    fn mrf_legacy_file_without_op_field_decoded_as_object() {
        // Hand-build the exact bytes a pre-MrfOpKind binary would have written to disk.
        // The old MrfReplicateEntry had only 4 persisted keys (versionID is omitted when
        // None due to skip_serializing_if): bucket, object, retryCount, size.
        // There is no "op", "deleteMarker", or "deleteMarkerVersionID" key.
        //
        // This proves that #[serde(default)] on the `op` field carries real weight:
        // if you remove that attribute, rmp_serde will return an error on this payload
        // and the test will fail.
        let mut msgpack = Vec::new();
        // Outer: array of 1 (the Vec<MrfReplicateEntry>)
        rmp::encode::write_array_len(&mut msgpack, 1).unwrap();
        // Inner: named map with the 4 original fields only — no "op", no "deleteMarker*"
        rmp::encode::write_map_len(&mut msgpack, 4).unwrap();
        rmp::encode::write_str(&mut msgpack, "bucket").unwrap();
        rmp::encode::write_str(&mut msgpack, "old-bucket").unwrap();
        rmp::encode::write_str(&mut msgpack, "object").unwrap();
        rmp::encode::write_str(&mut msgpack, "old-key").unwrap();
        rmp::encode::write_str(&mut msgpack, "retryCount").unwrap();
        rmp::encode::write_i32(&mut msgpack, 2).unwrap();
        rmp::encode::write_str(&mut msgpack, "size").unwrap();
        rmp::encode::write_i64(&mut msgpack, 100).unwrap();

        // Prepend the MRF file header: format=1 (LE u16) || version=1 (LE u16)
        let mut data = Vec::with_capacity(4 + msgpack.len());
        data.extend_from_slice(&1u16.to_le_bytes()); // MRF_META_FORMAT
        data.extend_from_slice(&1u16.to_le_bytes()); // MRF_META_VERSION
        data.extend_from_slice(&msgpack);

        let decoded = decode_mrf_file(&data).expect("legacy payload must decode without error");
        assert_eq!(decoded.len(), 1);
        let entry = &decoded[0];
        assert_eq!(entry.bucket, "old-bucket");
        assert_eq!(entry.object, "old-key");
        assert_eq!(entry.retry_count, 2);
        assert_eq!(entry.size, 100);
        assert_eq!(entry.version_id, None);
        // The "op" key was absent — #[serde(default)] must fill in MrfOpKind::Object.
        assert_eq!(entry.op, MrfOpKind::Object, "missing op key must default to Object");
        assert!(!entry.delete_marker);
        assert_eq!(entry.delete_marker_version_id, None);
        // The "deleteMarkerMtime" key was absent in old files — #[serde(default)] must fill in
        // None so replay falls back to the current time (backlog#867 backward compatibility).
        assert_eq!(entry.delete_marker_mtime, None, "missing deleteMarkerMtime key must default to None");
        assert!(entry.target_arns.is_empty(), "old MRF entries must not be attributed to a target");
    }

    #[test]
    fn durable_mrf_snapshot_reads_restart_backlog_and_valid_empty_state() {
        let entries = vec![MrfReplicateEntry {
            bucket: "restart-bucket".to_string(),
            object: "object".to_string(),
            version_id: None,
            retry_count: 1,
            size: 512,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        }];
        let encoded = encode_mrf_file(&entries).expect("durable MRF backlog should encode");

        let recovered = durable_mrf_backlog_from_read(Ok(encoded));
        assert!(recovered.available);
        assert_eq!(recovered.entries.len(), 1);
        assert_eq!(recovered.entries[0].bucket, "restart-bucket");
        assert_eq!(recovered.entries[0].size, 512);

        let missing_file = durable_mrf_backlog_from_read(Err(EcstoreError::ConfigNotFound));
        assert!(missing_file.available);
        assert!(missing_file.entries.is_empty());
    }

    #[test]
    fn durable_mrf_summary_aggregates_entries_by_bucket_for_obs() {
        let snapshot =
            durable_mrf_backlog_summary_from_sizes([("b1".to_string(), 1024), ("b1".to_string(), 512), ("b2".to_string(), 0)]);

        let summary = snapshot.summary;
        assert!(summary.available);
        let buckets = summary
            .buckets
            .into_iter()
            .map(|bucket| (bucket.bucket.clone(), bucket))
            .collect::<HashMap<_, _>>();
        assert_eq!(buckets["b1"].count, 2);
        assert_eq!(buckets["b1"].bytes, 1536);
        assert_eq!(buckets["b2"].count, 1);
        assert_eq!(buckets["b2"].bytes, 0);
        assert!(snapshot.targets.is_empty());
    }

    #[test]
    fn durable_mrf_summary_aggregates_target_backlog_without_attributing_legacy_entries() {
        let entries = vec![
            MrfReplicateEntry {
                bucket: "b1".to_string(),
                object: "object-a".to_string(),
                version_id: None,
                retry_count: 0,
                size: 1024,
                op: MrfOpKind::Object,
                force_delete: false,
                delete_marker_version_id: None,
                delete_marker: false,
                delete_marker_mtime: None,
                target_arns: vec!["arn:target-a".to_string(), "arn:target-b".to_string()],
                ..Default::default()
            },
            MrfReplicateEntry {
                bucket: "b1".to_string(),
                object: "object-b".to_string(),
                version_id: None,
                retry_count: 0,
                size: 512,
                op: MrfOpKind::Object,
                force_delete: false,
                delete_marker_version_id: None,
                delete_marker: false,
                delete_marker_mtime: None,
                target_arns: vec!["arn:target-a".to_string()],
                ..Default::default()
            },
            MrfReplicateEntry {
                bucket: "b1".to_string(),
                object: "legacy-object".to_string(),
                version_id: None,
                retry_count: 0,
                size: 256,
                op: MrfOpKind::Object,
                force_delete: false,
                delete_marker_version_id: None,
                delete_marker: false,
                delete_marker_mtime: None,
                target_arns: Vec::new(),
                ..Default::default()
            },
        ];

        let snapshot = durable_mrf_backlog_summary_from_entries(&entries);

        let summary = snapshot.summary;
        assert!(summary.available);
        let buckets = summary
            .buckets
            .into_iter()
            .map(|bucket| (bucket.bucket.clone(), bucket))
            .collect::<HashMap<_, _>>();
        assert_eq!(buckets["b1"].count, 3);
        assert_eq!(buckets["b1"].bytes, 1792);

        let targets = snapshot
            .targets
            .into_iter()
            .map(|target| ((target.bucket.clone(), target.target_arn.clone()), target))
            .collect::<HashMap<_, _>>();
        let target_a = &targets[&("b1".to_string(), "arn:target-a".to_string())];
        assert_eq!(target_a.count, 2);
        assert_eq!(target_a.bytes, 1536);
        let target_b = &targets[&("b1".to_string(), "arn:target-b".to_string())];
        assert_eq!(target_b.count, 1);
        assert_eq!(target_b.bytes, 1024);
    }

    #[test]
    fn durable_mrf_summary_marks_invalid_sizes_unavailable() {
        let invalid = durable_mrf_backlog_summary_from_sizes([("bucket".to_string(), -1)]);
        let summary = invalid.summary;
        assert!(!summary.available);
        assert!(summary.buckets.is_empty());
        assert!(invalid.targets.is_empty());
    }

    #[test]
    fn durable_mrf_snapshot_marks_corrupt_or_invalid_data_unavailable() {
        let corrupt = durable_mrf_backlog_from_read(Ok(vec![0, 1, 2]));
        assert!(!corrupt.available);
        assert!(corrupt.entries.is_empty());

        let negative = encode_mrf_file(&[MrfReplicateEntry {
            bucket: "bucket".to_string(),
            object: "object".to_string(),
            version_id: None,
            retry_count: 0,
            size: -1,
            op: MrfOpKind::Object,
            force_delete: false,
            delete_marker_version_id: None,
            delete_marker: false,
            delete_marker_mtime: None,
            target_arns: Vec::new(),
            ..Default::default()
        }])
        .expect("invalid persisted entry should still encode for boundary testing");
        let invalid = durable_mrf_backlog_from_read(Ok(negative));
        assert!(!invalid.available);
        assert!(invalid.entries.is_empty());
    }

    #[test]
    fn force_delete_replay_requires_local_commit_and_keeps_persisted_targets() {
        let operation_id = Uuid::new_v4();
        let pending = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "logs/".to_string(),
            target_arns: vec!["arn:target:old-generation".to_string()],
            force_delete_id: Some(operation_id),
            force_delete_generation: Some(11),
            force_delete_local_commit: false,
            op: MrfOpKind::Delete,
            ..Default::default()
        };
        assert!(!should_replay_force_delete_intent(&pending));

        let mut committed = pending;
        committed.force_delete_local_commit = true;
        let recovered = decode_mrf_file(&encode_mrf_file(&[committed.clone()]).expect("force-delete intent should encode"))
            .expect("force-delete intent should decode");
        assert!(should_replay_force_delete_intent(&recovered[0]));
        assert_eq!(recovered[0].target_arns, vec!["arn:target:old-generation"]);
        assert_eq!(recovered[0].force_delete_generation, Some(11));

        committed.target_arns.clear();
        assert!(!should_replay_force_delete_intent(&committed));
    }

    #[tokio::test]
    async fn force_delete_intent_append_commit_and_cleanup_are_idempotent() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("force-delete-journal", shared.clone()));
        let operation_id = Uuid::new_v4();
        let entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "logs/".to_string(),
            target_arns: vec!["arn:target:stable".to_string()],
            force_delete_id: Some(operation_id),
            force_delete_generation: Some(12),
            op: MrfOpKind::Delete,
            ..Default::default()
        };

        persist_force_delete_intent(storage.clone(), entry.clone())
            .await
            .expect("first journal append should succeed");
        let preconditions = shared
            .last_put_preconditions
            .lock()
            .expect("test preconditions lock should not be poisoned")
            .clone()
            .expect("first journal append should be conditional");
        assert_eq!(preconditions.if_none_match_value(), Some("*"));
        assert_eq!(preconditions.if_match_value(), None);
        assert!(!shared.last_put_no_lock.load(Ordering::SeqCst));
        persist_force_delete_intent(storage.clone(), entry)
            .await
            .expect("duplicate journal append should be a no-op");

        let data = ReplicationConfigStore::read(storage.clone(), ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE)
            .await
            .expect("journal should be readable");
        let entries = decode_mrf_file(&data).expect("journal should decode");
        assert_eq!(entries.len(), 1);
        assert!(!entries[0].force_delete_local_commit);
        assert!(!should_replay_force_delete_intent(&entries[0]));

        commit_force_delete_intent(storage.clone(), operation_id)
            .await
            .expect("commit marker should persist");
        let preconditions = shared
            .last_put_preconditions
            .lock()
            .expect("test preconditions lock should not be poisoned")
            .clone()
            .expect("commit marker should be conditional");
        assert_eq!(preconditions.if_none_match_value(), None);
        assert_eq!(preconditions.if_match_value(), Some("mrf-1"));
        assert!(!shared.last_put_no_lock.load(Ordering::SeqCst));
        commit_force_delete_intent(storage.clone(), operation_id)
            .await
            .expect("duplicate commit marker should be a no-op");
        let data = ReplicationConfigStore::read(storage.clone(), ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE)
            .await
            .expect("committed journal should be readable");
        let entries = decode_mrf_file(&data).expect("committed journal should decode");
        assert!(should_replay_force_delete_intent(&entries[0]));
        assert_eq!(entries[0].target_arns, vec!["arn:target:stable"]);

        complete_force_delete_intent(storage.clone(), operation_id)
            .await
            .expect("journal cleanup should succeed");
        complete_force_delete_intent(storage, operation_id)
            .await
            .expect("duplicate journal cleanup should be a no-op");
    }

    #[tokio::test]
    async fn force_delete_intent_cleanup_retries_after_a_stale_journal_snapshot() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("force-delete-journal", shared.clone()));
        let operation_id = Uuid::new_v4();
        let mut entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "original".to_string(),
            force_delete_id: Some(operation_id),
            op: MrfOpKind::Delete,
            ..Default::default()
        };
        persist_force_delete_intent(storage.clone(), entry.clone())
            .await
            .expect("journal append should succeed");
        commit_force_delete_intent(storage.clone(), operation_id)
            .await
            .expect("journal commit should succeed");
        entry.force_delete_local_commit = true;
        let concurrent = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "concurrent".to_string(),
            force_delete_id: Some(Uuid::new_v4()),
            op: MrfOpKind::Delete,
            ..Default::default()
        };
        shared
            .conditional_write_replacements
            .lock()
            .expect("test replacement lock should not be poisoned")
            .push_back(encode_mrf_file(&[entry, concurrent.clone()]).expect("concurrent journal entries should encode"));

        complete_force_delete_intent(storage.clone(), operation_id)
            .await
            .expect("cleanup should retry after a concurrent journal update");

        let data = ReplicationConfigStore::read(storage, ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE)
            .await
            .expect("journal should remain readable");
        let entries = decode_mrf_file(&data).expect("journal should decode");
        assert_eq!(entries.len(), 1, "cleanup must preserve only the concurrent journal entry");
        assert_eq!(entries[0].force_delete_id, concurrent.force_delete_id);
        assert_eq!(entries[0].object, concurrent.object);
    }

    #[tokio::test]
    async fn force_delete_intent_commit_retries_past_the_bounded_cas_conflict_limit() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("force-delete-journal", shared.clone()));
        let operation_id = Uuid::new_v4();
        let entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "original".to_string(),
            force_delete_id: Some(operation_id),
            op: MrfOpKind::Delete,
            ..Default::default()
        };
        persist_force_delete_intent(storage.clone(), entry.clone())
            .await
            .expect("journal append should succeed");
        {
            let mut replacements = shared
                .conditional_write_replacements
                .lock()
                .expect("test replacement lock should not be poisoned");
            for object in ["first", "second", "third"] {
                let mut replacement = entry.clone();
                replacement.object = object.to_string();
                replacements.push_back(encode_mrf_file(&[replacement]).expect("concurrent journal entry should encode"));
            }
        }

        commit_force_delete_intent(storage.clone(), operation_id)
            .await
            .expect("commit marker must retry until it is durable");

        let data = ReplicationConfigStore::read(storage, ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE)
            .await
            .expect("journal should remain readable");
        let entries = decode_mrf_file(&data).expect("journal should decode");
        assert_eq!(entries.len(), 1);
        assert!(entries[0].force_delete_local_commit);
        assert_eq!(entries[0].force_delete_id, Some(operation_id));
    }

    #[tokio::test]
    async fn force_delete_intent_rejects_existing_journal_without_an_etag() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("force-delete-journal", shared.clone()));
        let operation_id = Uuid::new_v4();
        let entry = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "original".to_string(),
            force_delete_id: Some(operation_id),
            op: MrfOpKind::Delete,
            ..Default::default()
        };
        persist_force_delete_intent(storage.clone(), entry)
            .await
            .expect("journal append should succeed");
        let writes_before = shared.write_count.load(Ordering::SeqCst);
        shared.omit_etag.store(true, Ordering::SeqCst);

        let err = commit_force_delete_intent(storage.clone(), operation_id)
            .await
            .expect_err("missing ETag must reject journal mutation");
        assert!(err.to_string().contains("no ETag"));
        assert_eq!(shared.write_count.load(Ordering::SeqCst), writes_before);
        let data = ReplicationConfigStore::read(storage, ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE)
            .await
            .expect("journal should remain readable");
        let entries = decode_mrf_file(&data).expect("journal should decode");
        assert!(!entries[0].force_delete_local_commit);
    }

    #[test]
    fn force_delete_journal_rejects_a_lost_transaction_lease() {
        let err = ensure_force_delete_journal_lock_held(true).expect_err("lost transaction lease must fence the journal write");

        assert!(err.to_string().contains("lock lost"));
    }

    #[test]
    fn mrf_journal_rejects_a_lost_transaction_lease() {
        let err = ensure_mrf_journal_lock_held(true).expect_err("lost MRF lease must fence the journal write");

        assert!(err.to_string().contains("lock lost"));
    }

    #[tokio::test]
    async fn force_delete_journal_rejects_a_stale_conditional_write() {
        let shared = empty_resync_shared_state();
        let storage = Arc::new(LoadResyncNodeStore::new("force-delete-journal", shared));
        let file = ReplicationMetadataStore::FORCE_DELETE_REPLICATION_FILE;
        let original = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "original".to_string(),
            force_delete_id: Some(Uuid::new_v4()),
            op: MrfOpKind::Delete,
            ..Default::default()
        };
        ReplicationConfigStore::save(
            storage.clone(),
            file,
            encode_mrf_file(&[original]).expect("initial journal entry should encode"),
        )
        .await
        .expect("initial journal write should succeed");

        let (_, object_info) = ReplicationConfigStore::read_no_lock_with_metadata(storage.clone(), file)
            .await
            .expect("journal snapshot should include an ETag");
        let stale_preconditions = HTTPPreconditions {
            if_match: object_info.etag,
            ..Default::default()
        };
        let replacement = MrfReplicateEntry {
            bucket: "source".to_string(),
            object: "replacement".to_string(),
            force_delete_id: Some(Uuid::new_v4()),
            op: MrfOpKind::Delete,
            ..Default::default()
        };
        let replacement_data = encode_mrf_file(&[replacement]).expect("replacement journal entry should encode");
        ReplicationConfigStore::save(storage.clone(), file, replacement_data.clone())
            .await
            .expect("concurrent journal write should succeed");

        let err = ReplicationConfigStore::save_conditional(
            storage.clone(),
            file,
            encode_mrf_file(&[]).expect("empty journal should encode"),
            stale_preconditions,
        )
        .await
        .expect_err("stale journal snapshot must not overwrite newer data");
        assert_eq!(err, EcstoreError::PreconditionFailed);
        assert_eq!(
            ReplicationConfigStore::read(storage, file)
                .await
                .expect("newer journal data should remain readable"),
            replacement_data
        );
    }

    /// backlog#2290: a delete-marker purge intent that survives a restart
    /// through the MRF journal addresses the marker version the TARGET
    /// assigned, exactly as the live watcher does (see the
    /// `requires_delayed_purge` spawn). The journal carries the per-ARN ids
    /// (`targetDeleteMarkerVersionIDs`) and replay restores them into the
    /// reconstructed replication state; without that the replay would fall
    /// back to the source marker id, which a target that mints its own ids
    /// answers with an idempotent 204 — the entry would be acknowledged while
    /// the real marker stayed behind.
    #[test]
    fn mrf_delete_marker_purge_replay_preserves_target_assigned_marker_version() {
        use super::super::replication_object_decision_boundary::{delete_marker_purge_mrf_entry, delete_marker_purge_version_id};

        let arn = "arn:minio:replication::generic-target:photos".to_string();
        let source_marker = uuid::Uuid::new_v4();
        let remote_marker = "remote-assigned-marker-version".to_string();

        let live_oi = ObjectInfo {
            bucket: "photos".to_string(),
            name: "obj".to_string(),
            version_id: Some(source_marker),
            delete_marker: true,
            ..Default::default()
        };
        let mut live_state = live_oi.replication_state();
        live_state.replicate_decision_str = replicate_decision_for_admitted_targets(std::slice::from_ref(&arn)).to_string();
        live_state
            .target_delete_marker_version_ids
            .insert(arn.clone(), remote_marker.clone());
        let live = DeletedObjectReplicationInfo {
            delete_object: ReplicationDeletedObject {
                object_name: "obj".to_string(),
                delete_marker: true,
                delete_marker_version_id: Some(source_marker),
                replication_state: Some(live_state),
                ..Default::default()
            },
            bucket: "photos".to_string(),
            ..Default::default()
        };
        assert_eq!(
            delete_marker_purge_version_id(live.delete_object.replication_state.as_ref(), &arn, source_marker),
            Some(Some(remote_marker.clone())),
            "the live purge addresses the recorded target version"
        );

        // Watch window exhausted: persist the intent, restart, replay it.
        let entry = delete_marker_purge_mrf_entry(&live, vec![arn.clone()]);
        let replay_oi = ObjectInfo {
            bucket: entry.bucket.clone(),
            name: entry.object.clone(),
            version_id: entry.version_id,
            delete_marker: entry.delete_marker,
            ..Default::default()
        };
        let dsc = replicate_decision_for_admitted_targets(&entry.target_arns);
        let replayed = reconstructed_heal_delete_info(&entry, &replay_oi, &dsc);

        assert_eq!(
            delete_marker_purge_version_id(replayed.delete_object.replication_state.as_ref(), &arn, source_marker),
            Some(Some(remote_marker)),
            "the MRF replay must address the target-assigned marker version, not source marker {source_marker}"
        );

        // A refusal (inconsistent recorded ids) must stay a refusal across the
        // journal round trip instead of degrading into the source-id fallback.
        let mut refused = live;
        refused
            .delete_object
            .replication_state
            .as_mut()
            .expect("state was set above")
            .target_delete_marker_version_ids_corrupt = true;
        let entry = delete_marker_purge_mrf_entry(&refused, vec![arn.clone()]);
        assert!(entry.target_delete_marker_version_ids_corrupt);
        let replayed = reconstructed_heal_delete_info(&entry, &replay_oi, &dsc);
        assert_eq!(
            delete_marker_purge_version_id(replayed.delete_object.replication_state.as_ref(), &arn, source_marker),
            None,
            "the MRF replay must keep refusing to guess when the recorded ids were inconsistent"
        );
    }

    #[tokio::test]
    async fn object_target_offline_disposition_journals_to_mrf_without_fast_retry_loop() {
        let arn = "arn:rustfs:replication::offline-target:replica";
        let version_id = Uuid::new_v4();
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        let (retry_tx, mut retry_rx) = mpsc::channel(16);
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(16);
        let fast_retry = FastRetryContext::with_config(retry_tx, 16, Duration::from_millis(5));

        let obj = ReplicateObjectInfo {
            bucket: "source".to_string(),
            name: "offline-key".to_string(),
            version_id: Some(version_id),
            op_type: ReplicationType::Object,
            dsc: test_replicate_decision(&[arn]),
            carried_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Completed)]),
            carried_target_version_ledger: vec![("arn:sync".to_string(), "stale-version".to_string())],
            carried_resync_stamps: vec![("arn:sync".to_string(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![("arn:sync".to_string(), "stale-deadline".to_string())],
            carried_expected_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Pending)]),
            carried_expected_resync_stamps: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_target_version_ledger: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([("arn:sync".to_string(), None)]),
            ..Default::default()
        };
        let retry_key = ReplicationInFlightKey::from(&obj);
        let backlog = ReplicationBacklogGuard::for_object(stats.clone(), &obj);
        let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), &obj);

        assert!(!ReplicationAttemptDisposition::PersistedTargetNeedsRetry.consumes_mrf_entry());
        handle_object_replication_disposition(
            ReplicationAttemptDisposition::PersistedTargetNeedsRetry,
            None,
            ObjectRetryDispositionContext {
                object: Box::new(obj.clone()),
                stats: stats.clone(),
                in_flight: in_flight.clone(),
                mrf_save_tx: &mrf_save_tx,
                fast_retry: Some(&fast_retry),
                backlog,
                in_flight_guard,
            },
        )
        .await;

        let journaled = mrf_save_rx
            .try_recv()
            .expect("PersistedTargetNeedsRetry must journal immediately to MRF");
        assert_eq!((journaled.bucket.as_str(), journaled.object.as_str()), ("source", "offline-key"));
        assert_eq!(journaled.version_id, Some(version_id));
        assert_eq!(journaled.target_arns, vec![arn.to_string()]);
        assert!(journaled.carried_target_statuses.is_empty());
        assert!(journaled.carried_target_version_ledger.is_empty());
        assert!(journaled.carried_resync_stamps.is_empty());
        assert!(journaled.carried_expired_retention_rejections.is_empty());
        assert!(journaled.carried_expected_target_statuses.is_empty());
        assert!(journaled.carried_expected_resync_stamps.is_empty());
        assert!(journaled.carried_expected_target_version_ledger.is_empty());
        assert!(journaled.carried_expected_expired_retention_rejections.is_empty());
        assert!(
            tokio::time::timeout(Duration::from_millis(50), retry_rx.recv())
                .await
                .is_err(),
            "PersistedTargetNeedsRetry must not hot-loop via fast_retry"
        );

        // Persisted and Superseded dispositions clear fast_retry without journaling.
        for disposition in [
            ReplicationAttemptDisposition::Persisted,
            ReplicationAttemptDisposition::Superseded,
        ] {
            let (_, permit) = fast_retry.try_reserve_retry(&retry_key).expect("seed an in-process retry");
            drop(permit);
            let backlog = ReplicationBacklogGuard::for_object(stats.clone(), &obj);
            let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), &obj);
            handle_object_replication_disposition(
                disposition,
                None,
                ObjectRetryDispositionContext {
                    object: Box::new(obj.clone()),
                    stats: stats.clone(),
                    in_flight: in_flight.clone(),
                    mrf_save_tx: &mrf_save_tx,
                    fast_retry: Some(&fast_retry),
                    backlog,
                    in_flight_guard,
                },
            )
            .await;
            assert!(mrf_save_rx.try_recv().is_err());
            assert!(retry_rx.try_recv().is_err());
            assert!(fast_retry.attempts.lock().expect("fast retry attempts").is_empty());
        }
    }

    #[tokio::test]
    async fn object_fast_retry_with_closed_queue_journals_carried_admission() {
        let (retry_tx, retry_rx) = mpsc::channel(1);
        drop(retry_rx);
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(1);
        let fast_retry = FastRetryContext::with_config(retry_tx, 1, Duration::ZERO);
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        let object = ReplicateObjectInfo {
            bucket: "source".to_owned(),
            name: "closed-worker".to_owned(),
            size: 4096,
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::Metadata,
            retry_count: 2,
            dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
            carried_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Completed)]),
            carried_target_version_ledger: vec![("arn:sync".to_string(), "stale-version".to_string())],
            carried_resync_stamps: vec![("arn:sync".to_string(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![("arn:sync".to_string(), "stale-deadline".to_string())],
            carried_expected_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Pending)]),
            carried_expected_resync_stamps: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_target_version_ledger: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([("arn:sync".to_string(), None)]),
            ..Default::default()
        };
        let expected = object.to_mrf_entry();
        stats.inc_q(&object.bucket, object.size, object.delete_marker, object.op_type);
        stats.inc_target_q(&object.bucket, &expected.target_arns, object.size);
        assert!(in_flight.try_begin(&object));
        let backlog = ReplicationBacklogGuard::for_object(stats.clone(), &object);
        let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), &object);

        handle_object_replication_disposition(
            ReplicationAttemptDisposition::Retry,
            None,
            ObjectRetryDispositionContext {
                object: Box::new(object),
                stats,
                in_flight: in_flight.clone(),
                mrf_save_tx: &mrf_save_tx,
                fast_retry: Some(&fast_retry),
                backlog,
                in_flight_guard,
            },
        )
        .await;
        let entry = tokio::time::timeout(Duration::from_secs(2), mrf_save_rx.recv())
            .await
            .expect("fast retry should fall back to the journal")
            .expect("journal channel should contain the original admission");
        assert_eq!(entry, expected);
        assert_eq!(
            entry.carried_target_statuses,
            HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Completed)])
        );
        assert_eq!(
            entry.carried_target_version_ledger,
            vec![("arn:sync".to_string(), "stale-version".to_string())]
        );
        assert_eq!(entry.carried_resync_stamps, vec![("arn:sync".to_string(), "stale-stamp".to_string())]);
        assert_eq!(
            entry.carried_expired_retention_rejections,
            vec![("arn:sync".to_string(), "stale-deadline".to_string())]
        );
        assert_eq!(
            entry.carried_expected_target_statuses,
            HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Pending)])
        );
        assert_eq!(entry.carried_expected_resync_stamps, HashMap::from([("arn:sync".to_string(), None)]));
        assert_eq!(
            entry.carried_expected_target_version_ledger,
            HashMap::from([("arn:sync".to_string(), None)])
        );
        assert_eq!(
            entry.carried_expected_expired_retention_rejections,
            HashMap::from([("arn:sync".to_string(), None)])
        );
        assert_eq!(in_flight.len(), 0);
        assert!(fast_retry.attempts.lock().expect("fast retry attempts").is_empty());
    }

    #[tokio::test]
    async fn object_fast_retry_preserves_carried_writeback_before_requeue() {
        let (retry_tx, mut retry_rx) = mpsc::channel(1);
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(1);
        let fast_retry = FastRetryContext::with_config(retry_tx, 1, Duration::from_millis(5));
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        let object = ReplicateObjectInfo {
            bucket: "source".to_owned(),
            name: "fast-retry-carried".to_owned(),
            size: 4096,
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::Object,
            dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
            carried_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Completed)]),
            carried_target_version_ledger: vec![("arn:sync".to_string(), "stale-version".to_string())],
            carried_resync_stamps: vec![("arn:sync".to_string(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![("arn:sync".to_string(), "stale-deadline".to_string())],
            carried_expected_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Pending)]),
            carried_expected_resync_stamps: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_target_version_ledger: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([("arn:sync".to_string(), None)]),
            ..Default::default()
        };
        let backlog = ReplicationBacklogGuard::for_object(stats.clone(), &object);
        let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), &object);
        handle_object_replication_disposition(
            ReplicationAttemptDisposition::Retry,
            None,
            ObjectRetryDispositionContext {
                object: Box::new(object),
                stats,
                in_flight,
                mrf_save_tx: &mrf_save_tx,
                fast_retry: Some(&fast_retry),
                backlog,
                in_flight_guard,
            },
        )
        .await;
        let operation = tokio::time::timeout(Duration::from_secs(2), retry_rx.recv())
            .await
            .expect("fast retry should be queued")
            .expect("retry channel should stay open");
        let ReplicationOperation::Object(object) = operation else {
            panic!("object retry must enqueue an object operation");
        };
        assert_eq!(
            object.carried_target_statuses,
            HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Completed)])
        );
        assert_eq!(
            object.carried_target_version_ledger,
            vec![("arn:sync".to_string(), "stale-version".to_string())]
        );
        assert_eq!(object.carried_resync_stamps, vec![("arn:sync".to_string(), "stale-stamp".to_string())]);
        assert_eq!(
            object.carried_expired_retention_rejections,
            vec![("arn:sync".to_string(), "stale-deadline".to_string())]
        );
        assert_eq!(
            object.carried_expected_target_statuses,
            HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Pending)])
        );
        assert_eq!(object.carried_expected_resync_stamps, HashMap::from([("arn:sync".to_string(), None)]));
        assert_eq!(
            object.carried_expected_target_version_ledger,
            HashMap::from([("arn:sync".to_string(), None)])
        );
        assert_eq!(
            object.carried_expected_expired_retention_rejections,
            HashMap::from([("arn:sync".to_string(), None)])
        );
        assert!(mrf_save_rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn object_journal_retry_and_lock_busy_preserve_carried_writeback() {
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(4);
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        for disposition in [ReplicationAttemptDisposition::Retry, ReplicationAttemptDisposition::LockBusy] {
            let object = ReplicateObjectInfo {
                bucket: "source".to_owned(),
                name: "journal-carried".to_owned(),
                size: 4096,
                version_id: Some(Uuid::new_v4()),
                op_type: ReplicationType::Object,
                dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
                carried_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Completed)]),
                carried_target_version_ledger: vec![("arn:sync".to_string(), "stale-version".to_string())],
                carried_resync_stamps: vec![("arn:sync".to_string(), "stale-stamp".to_string())],
                carried_expired_retention_rejections: vec![("arn:sync".to_string(), "stale-deadline".to_string())],
                carried_expected_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Pending)]),
                carried_expected_resync_stamps: HashMap::from([("arn:sync".to_string(), None)]),
                carried_expected_target_version_ledger: HashMap::from([("arn:sync".to_string(), None)]),
                carried_expected_expired_retention_rejections: HashMap::from([("arn:sync".to_string(), None)]),
                ..Default::default()
            };
            let backlog = ReplicationBacklogGuard::for_object(stats.clone(), &object);
            let in_flight_guard = ReplicationInFlightGuard::new(in_flight.clone(), &object);
            handle_object_replication_disposition(
                disposition,
                None,
                ObjectRetryDispositionContext {
                    object: Box::new(object.clone()),
                    stats: stats.clone(),
                    in_flight: in_flight.clone(),
                    mrf_save_tx: &mrf_save_tx,
                    fast_retry: None,
                    backlog,
                    in_flight_guard,
                },
            )
            .await;
            let entry = tokio::time::timeout(Duration::from_secs(2), mrf_save_rx.recv())
                .await
                .expect("journal admission deadline")
                .expect("journal entry");
            assert_eq!(entry.carried_target_statuses, object.carried_target_statuses);
            assert_eq!(entry.carried_target_version_ledger, object.carried_target_version_ledger);
            assert_eq!(entry.carried_resync_stamps, object.carried_resync_stamps);
            assert_eq!(entry.carried_expired_retention_rejections, object.carried_expired_retention_rejections);
            assert_eq!(entry.carried_expected_target_statuses, object.carried_expected_target_statuses);
            assert_eq!(entry.carried_expected_resync_stamps, object.carried_expected_resync_stamps);
            assert_eq!(
                entry.carried_expected_target_version_ledger,
                object.carried_expected_target_version_ledger
            );
            assert_eq!(
                entry.carried_expected_expired_retention_rejections,
                object.carried_expected_expired_retention_rejections
            );
        }
    }

    #[tokio::test]
    async fn object_fast_retry_in_flight_conflict_journals_carried_writeback() {
        let (retry_tx, _retry_rx) = mpsc::channel(1);
        let (mrf_save_tx, mut mrf_save_rx) = mpsc::channel(1);
        let fast_retry = FastRetryContext::with_config(retry_tx, 1, Duration::ZERO);
        let stats = Arc::new(ReplicationStats::new());
        let in_flight = Arc::new(ReplicationInFlight::default());
        let object = ReplicateObjectInfo {
            bucket: "source".to_owned(),
            name: "in-flight-carried".to_owned(),
            size: 4096,
            version_id: Some(Uuid::new_v4()),
            op_type: ReplicationType::Object,
            dsc: test_replicate_decision(&["arn:rustfs:replication:target-a"]),
            carried_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Completed)]),
            carried_target_version_ledger: vec![("arn:sync".to_string(), "stale-version".to_string())],
            carried_resync_stamps: vec![("arn:sync".to_string(), "stale-stamp".to_string())],
            carried_expired_retention_rejections: vec![("arn:sync".to_string(), "stale-deadline".to_string())],
            carried_expected_target_statuses: HashMap::from([("arn:sync".to_string(), ReplicationStatusType::Pending)]),
            carried_expected_resync_stamps: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_target_version_ledger: HashMap::from([("arn:sync".to_string(), None)]),
            carried_expected_expired_retention_rejections: HashMap::from([("arn:sync".to_string(), None)]),
            ..Default::default()
        };
        let retry_key = ReplicationInFlightKey::from(&object);
        let (_, permit) = fast_retry.try_reserve_retry(&retry_key).expect("seed an in-process retry");
        assert!(in_flight.try_begin(&object));
        let _held = ReplicationInFlightGuard::new(in_flight.clone(), &object);
        spawn_fast_object_retry(
            Box::new(object.clone()),
            retry_key,
            stats,
            in_flight,
            mrf_save_tx,
            fast_retry.clone(),
            Duration::ZERO,
            permit,
        );
        let entry = tokio::time::timeout(Duration::from_secs(2), mrf_save_rx.recv())
            .await
            .expect("in-flight conflict must journal the carried admission")
            .expect("journal channel should stay open");
        assert_eq!(entry.carried_target_statuses, object.carried_target_statuses);
        assert_eq!(entry.carried_target_version_ledger, object.carried_target_version_ledger);
        assert_eq!(entry.carried_resync_stamps, object.carried_resync_stamps);
        assert_eq!(entry.carried_expired_retention_rejections, object.carried_expired_retention_rejections);
        assert_eq!(entry.carried_expected_target_statuses, object.carried_expected_target_statuses);
        assert_eq!(entry.carried_expected_resync_stamps, object.carried_expected_resync_stamps);
        assert_eq!(
            entry.carried_expected_target_version_ledger,
            object.carried_expected_target_version_ledger
        );
        assert_eq!(
            entry.carried_expected_expired_retention_rejections,
            object.carried_expected_expired_retention_rejections
        );
        assert!(fast_retry.attempts.lock().expect("fast retry attempts").is_empty());
    }
}
