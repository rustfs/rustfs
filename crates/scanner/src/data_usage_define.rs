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

use rustfs_gateway_types::persistence::PersistedLifecycleConfiguration as BucketLifecycleConfiguration;
use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration as ObjectLockConfiguration;
use serde::{Deserialize, Serialize, ser::SerializeMap};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet},
    future::Future,
    sync::{Arc, LazyLock, Once},
    time::SystemTime,
};

use http::HeaderMap;
use metrics::{counter, describe_counter, describe_histogram, histogram};
#[cfg(test)]
use rustfs_config::ENV_SCANNER_CACHE_SAVE_TIMEOUT_SECS;
pub use rustfs_data_usage::{
    AllTierStats, BucketTargetUsageInfo, BucketUsageInfo, DATA_USAGE_CERTIFIED_BUCKETS_OBJECT_NAME, DATA_USAGE_OBJECT_NAME,
    DATA_USAGE_OBSERVED_OBJECT_NAME, DataUsageEntry, DataUsageHash, DataUsageHashMap, DataUsageInfo,
    DataUsageSegmentInvalidationProof, DataUsageSnapshotSetState, LEGACY_DATA_USAGE_OBJECT_NAME, PrefixUsageEntry,
    PrefixUsageQuery, PrefixUsageSummary, ReplTargetSizeSummary, SizeReconciliationEntry, SizeReconciliationScope, SizeSummary,
    TierAccountingProof, TierStats, UNKNOWN_TIER, UNKNOWN_TIER_DIAGNOSTIC_BYTE_CAP, UNKNOWN_TIER_DIAGNOSTIC_ENTRY_CAP,
    UnknownTierStats, clone_cache_value, hash_path, prefix_usage_in_cache,
};
use rustfs_heal_contracts::heal_channel::HealScanMode;
use rustfs_utils::path::{SLASH_SEPARATOR, path_join_buf};
use tokio::time::{Duration, Instant, sleep, timeout};
use tracing::{debug, warn};

use crate::raw_page_index::RawEnumerationPageIndex;
use crate::storage_api::owner::HTTPPreconditions;
use crate::{
    BUCKET_META_PREFIX, EcstoreError as Error, EcstoreResult as StorageResult, RUSTFS_META_BUCKET, ReplicationConfig,
    SCANNER_PUBLICATION_EPOCH_CHANGED, ScannerObjectInfo as ObjectInfo, ScannerObjectOptions as ObjectOptions, StorageError,
    TRANSITION_COMPLETE, save_config, scanner_publication_admission_for_epoch, storageclass,
};
use crate::{ScannerConfigObjectDelete, ScannerObjectIO};

// Data usage constants
pub const DATA_USAGE_ROOT: &str = SLASH_SEPARATOR;

const DATA_USAGE_BLOOM_NAME: &str = ".bloomcycle.bin";

pub const DATA_USAGE_CACHE_NAME: &str = ".usage-cache.bin";
pub(crate) const DATA_USAGE_CACHE_KEY_FORMAT: u16 = 1;

const DATA_USAGE_CACHE_SAVE_RETRIES: u32 = 2;
const DATA_USAGE_CACHE_BACKUP_SAVE_TIMEOUT_SECS_BASE: u64 = 5;
const DATA_USAGE_CACHE_BACKUP_SAVE_RETRIES: u32 = 0;
const DATA_USAGE_CACHE_SAVE_RETRY_BACKOFF_MAX: Duration = Duration::from_millis(350);
const DATA_USAGE_CACHE_RECONCILE_BACKOFF_MAX: Duration = Duration::from_millis(150);
const DATA_USAGE_CACHE_PERSISTENCE_MARGIN: Duration = Duration::from_secs(5);
const METRIC_CACHE_SAVE_ATTEMPT_TOTAL: &str = "rustfs_scanner_cache_save_attempt_total";
const METRIC_CACHE_SAVE_TIMEOUT_TOTAL: &str = "rustfs_scanner_cache_save_timeout_total";
const METRIC_CACHE_SAVE_RETRY_TOTAL: &str = "rustfs_scanner_cache_save_retry_total";
const METRIC_CACHE_SAVE_PAYLOAD_BYTES_TOTAL: &str = "rustfs_scanner_cache_save_payload_bytes_total";
const METRIC_CACHE_SAVE_DURATION_SECONDS: &str = "rustfs_scanner_cache_save_duration_seconds";
const METRIC_CACHE_BACKUP_REVISION_FAILURE_TOTAL: &str = "rustfs_scanner_cache_backup_revision_failure_total";
const LOG_COMPONENT_SCANNER: &str = "scanner";
const LOG_SUBSYSTEM_CACHE: &str = "cache";
const EVENT_SCANNER_CACHE_LOAD_STATE: &str = "scanner_cache_load_state";
const EVENT_SCANNER_CACHE_SAVE_STATE: &str = "scanner_cache_save_state";
static CACHE_SAVE_METRICS_ONCE: Once = Once::new();

pub const DATA_USAGE_SCAN_CHECKPOINT_VERSION: u16 = 1;
pub const DATA_USAGE_RAW_ENUMERATION_CURSOR_VERSION: u16 = 1;
const DATA_USAGE_SCAN_CURSOR_MAX_BYTES: usize = 16 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum DataUsageCacheRevision {
    Missing,
    Etag(String),
}

impl DataUsageCacheRevision {
    fn from_etag(etag: Option<String>) -> Option<Self> {
        etag.filter(|etag| !etag.is_empty()).map(Self::Etag)
    }

    pub(crate) fn preconditions(&self) -> HTTPPreconditions {
        match self {
            Self::Missing => HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            },
            Self::Etag(etag) => HTTPPreconditions {
                if_match: Some(etag.clone()),
                ..Default::default()
            },
        }
    }
}

pub(crate) async fn read_config_with_revision<S: ScannerObjectIO>(
    store: Arc<S>,
    path: &str,
) -> StorageResult<(Option<Vec<u8>>, DataUsageCacheRevision)> {
    let opts = ObjectOptions {
        no_lock: true,
        ..Default::default()
    };
    let read = store.get_object_reader(RUSTFS_META_BUCKET, path, None, HeaderMap::new(), &opts);
    #[cfg(feature = "diagnostic-read-version-caller")]
    let read = crate::storage_api::ecstore_diagnostic::with_read_version_entry(
        crate::storage_api::ecstore_diagnostic::ReadVersionEntrySource::ScannerRevisionRead,
        read,
    );
    match read.await {
        Ok(mut reader) => {
            let revision = reader
                .object_info
                .etag
                .as_ref()
                .filter(|etag| !etag.is_empty())
                .cloned()
                .map(DataUsageCacheRevision::Etag)
                .ok_or_else(|| StorageError::other(format!("scanner config object {path} has no ETag")))?;
            Ok((Some(reader.read_all().await?), revision))
        }
        Err(
            Error::ConfigNotFound
            | Error::FileNotFound
            | Error::VolumeNotFound
            | Error::ObjectNotFound(_, _)
            | Error::BucketNotFound(_),
        ) => Ok((None, DataUsageCacheRevision::Missing)),
        Err(err) => Err(err),
    }
}

pub(crate) fn usage_floor_primary_read_error_allows_backup(err: &Error) -> bool {
    match err {
        Error::FileCorrupt
        | Error::CorruptedFormat
        | Error::CorruptedBackend
        | Error::PartMissingOrCorrupt
        | Error::LessData
        | Error::MoreData => true,
        Error::Io(io_error) => {
            matches!(io_error.kind(), std::io::ErrorKind::InvalidData | std::io::ErrorKind::UnexpectedEof)
                || error_chain_has_usage_floor_corruption_signature(io_error)
        }
        _ => false,
    }
}

fn error_chain_has_usage_floor_corruption_signature(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(error);
    while let Some(err) = current {
        let message = err.to_string();
        if message.contains("InlineData value out of range")
            || message.contains("InlineData key out of range")
            || message.contains("insufficient data for metadata")
            || message.contains("insufficient data for meta length")
            || message.contains("insufficient data for CRC")
        {
            return true;
        }
        current = err.source();
    }
    false
}

/// Read only the object revision without materializing its body.
pub(crate) async fn read_config_revision<S: ScannerObjectIO>(store: Arc<S>, path: &str) -> StorageResult<DataUsageCacheRevision> {
    let opts = ObjectOptions {
        no_lock: true,
        ..Default::default()
    };
    let read = store.get_object_reader(RUSTFS_META_BUCKET, path, None, HeaderMap::new(), &opts);
    #[cfg(feature = "diagnostic-read-version-caller")]
    let read = crate::storage_api::ecstore_diagnostic::with_read_version_entry(
        crate::storage_api::ecstore_diagnostic::ReadVersionEntrySource::ScannerRevisionRead,
        read,
    );
    match read.await {
        Ok(reader) => DataUsageCacheRevision::from_etag(reader.object_info.etag)
            .ok_or_else(|| StorageError::other(format!("scanner config object {path} has no ETag"))),
        Err(
            Error::ConfigNotFound
            | Error::FileNotFound
            | Error::VolumeNotFound
            | Error::ObjectNotFound(_, _)
            | Error::BucketNotFound(_),
        ) => Ok(DataUsageCacheRevision::Missing),
        Err(err) => Err(err),
    }
}

/// Walk-scoped receipts of backup bundle pages already verified or written during
/// the current `DataUsageCacheRevisions` lineage. A fresh `load_with_revisions`
/// starts empty so cold backup damage is still verified and repaired once, while
/// repeated periodic checkpoints on an active walk stage only delta pages.
type VerifiedBundleSet = Option<(uuid::Uuid, HashSet<[u8; 32]>)>;

#[derive(Clone, Debug, Default)]
pub(crate) struct VerifiedBackupPages(Arc<std::sync::Mutex<VerifiedBundleSet>>);

impl Eq for VerifiedBackupPages {}

impl PartialEq for VerifiedBackupPages {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl VerifiedBackupPages {
    pub(crate) fn contains(&self, bundle: uuid::Uuid, key: &[u8; 32]) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .is_some_and(|(active_bundle, keys)| *active_bundle == bundle && keys.contains(key))
    }

    pub(crate) fn record(&self, bundle: uuid::Uuid, key: [u8; 32]) {
        let mut guard = self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        match guard.as_mut() {
            Some((active_bundle, keys)) if *active_bundle == bundle => {
                keys.insert(key);
            }
            _ => {
                *guard = Some((bundle, HashSet::from([key])));
            }
        }
    }
}

#[derive(Clone, Debug, Eq)]
pub(crate) struct DataUsageCacheRevisions {
    main: DataUsageCacheRevision,
    backup: Option<DataUsageCacheRevision>,
    damaged_pages: DamagedPages,
    verified_backup_pages: VerifiedBackupPages,
    backup_retry_not_before: Option<Instant>,
}

// Admissions compare CAS tokens. A reader's local repair hint does not
// indicate that either committed object changed while its locks were released.
impl PartialEq for DataUsageCacheRevisions {
    fn eq(&self, other: &Self) -> bool {
        self.main == other.main && self.backup == other.backup
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct DamagedPages {
    main: bool,
    backup: bool,
}

/// In-memory provenance of the decoded cache and the revisions observed by its loader.
#[derive(Clone, Debug)]
pub(crate) struct DataUsageCacheBaselineRevisions {
    revisions: DataUsageCacheRevisions,
    loaded_from_main: bool,
}

impl DataUsageCacheBaselineRevisions {
    pub(crate) fn revisions(&self) -> &DataUsageCacheRevisions {
        &self.revisions
    }

    /// A backup may catch up to an unchanged primary without changing the decoded baseline.
    /// Both reads must have decoded that primary; an ETag on a corrupt primary is insufficient.
    pub(crate) fn permits_unchanged_baseline_since(&self, initial: &Self) -> bool {
        if self.revisions == initial.revisions {
            return true;
        }
        self.loaded_from_main
            && initial.loaded_from_main
            && matches!(&initial.revisions.main, DataUsageCacheRevision::Etag(etag) if !etag.is_empty())
            && self.revisions.main == initial.revisions.main
            && self.revisions.backup.as_ref() == Some(&self.revisions.main)
    }
}

pub static DATA_USAGE_BUCKET: LazyLock<String> =
    LazyLock::new(|| format!("{RUSTFS_META_BUCKET}{SLASH_SEPARATOR}{BUCKET_META_PREFIX}"));

pub static DATA_USAGE_OBJ_NAME_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}{DATA_USAGE_OBJECT_NAME}"));

/// Durable evidence for recovery of the exact empty usage fence written by
/// rc.2/rc.3 bucket cleanup before the first authoritative scanner snapshot.
pub static DATA_USAGE_RECOVERY_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{}.recovery-pending.json", DATA_USAGE_OBJ_NAME_PATH.as_str()));

pub static DATA_USAGE_OBSERVED_OBJ_NAME_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}{DATA_USAGE_OBSERVED_OBJECT_NAME}"));

pub static DATA_USAGE_CERTIFIED_BUCKETS_OBJ_NAME_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}{DATA_USAGE_CERTIFIED_BUCKETS_OBJECT_NAME}"));

pub static LEGACY_DATA_USAGE_OBJ_NAME_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}{LEGACY_DATA_USAGE_OBJECT_NAME}"));

pub static DATA_USAGE_BLOOM_NAME_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}{DATA_USAGE_BLOOM_NAME}"));

/// Durable companion object for a cycle-state object which cannot be decoded.
/// The primary object is deliberately never replaced or deleted by recovery.
pub static DATA_USAGE_BLOOM_RECOVERY_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{}.recovery-required.json", DATA_USAGE_BLOOM_NAME_PATH.as_str()));

pub static BACKGROUND_HEAL_INFO_PATH: LazyLock<String> =
    LazyLock::new(|| format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}.background-heal.json"));

pub(crate) const MAX_DATA_USAGE_CACHE_DEPTH: usize = 1024;

/// Scanner-side accounting on the shared [`SizeSummary`].
///
/// The type itself lives in `rustfs-data-usage`, which sits below the storage
/// layer and cannot see `ObjectInfo`, so this stays an extension trait rather
/// than an inherent method (backlog#1828).
pub trait ScannerSizeSummaryExt {
    /// Fold one object's contribution into the summary, including its tier.
    fn actions_accounting(&mut self, oi: &ObjectInfo, size: i64, actual_size: i64);
    /// Fold counters and physical tier usage for an object whose metadata is
    /// valid but whose logical size is currently unavailable. Logical totals
    /// stay unchanged.
    fn actions_accounting_unknown(&mut self, oi: &ObjectInfo);
}

impl ScannerSizeSummaryExt for SizeSummary {
    fn actions_accounting(&mut self, oi: &ObjectInfo, size: i64, actual_size: i64) {
        if oi.delete_marker {
            self.delete_markers = self.delete_markers.saturating_add(1);
            return;
        }

        if oi.version_id.is_some_and(|v| !v.is_nil()) && size == actual_size {
            self.versions = self.versions.saturating_add(1);
        }

        let logical_size = if crate::storage_api::is_vector_pagination_session(&oi.bucket, &oi.name) {
            0
        } else {
            size.max(0)
        };
        let size = usize::try_from(logical_size).unwrap_or(usize::MAX);
        self.total_size = self.total_size.saturating_add(size);
        let logical_bytes = u64::try_from(logical_size).unwrap_or(u64::MAX);
        let physical_bytes = u64::try_from(oi.size.max(0)).unwrap_or(0);
        let mut proof = TierAccountingProof {
            logical_total: logical_bytes,
            logical_known: 0,
            physical_total: physical_bytes,
            physical_known: 0,
            overflowed: false,
        };

        if oi.transitioned_object.free_version {
            proof.logical_known = logical_bytes;
            proof.physical_known = physical_bytes;
            self.tier_accounting_proof.saturating_add(proof);
            return;
        }

        let tier = if oi.transitioned_object.status == TRANSITION_COMPLETE {
            oi.transitioned_object.tier.as_str()
        } else {
            oi.storage_class.as_deref().unwrap_or(storageclass::STANDARD)
        };

        let builtin_tier = tier == storageclass::STANDARD || tier == storageclass::RRS;
        let tier_registry_is_empty =
            self.tier_stats.is_empty() || (self.tier_stats.len() == 1 && self.tier_stats.contains_key(UNKNOWN_TIER));
        let known_tier = tier != UNKNOWN_TIER && (builtin_tier || self.tier_stats.contains_key(tier));

        // With no configured tier, retain the historical empty-map shape for
        // ordinary STANDARD/RRS objects. A non-built-in key is still an
        // observable unknown and must create only the fixed bucket.
        if tier_registry_is_empty && known_tier {
            proof.logical_known = logical_bytes;
            proof.physical_known = physical_bytes;
            self.tier_accounting_proof.saturating_add(proof);
            return;
        }

        // Configured tiers and the fixed bucket are normally seeded, so the
        // hot path can mutate them without allocating a key for every object.
        // The fallback inserts only when a legacy/no-config summary sees its
        // first unknown key.
        let tier_stats = if known_tier {
            if let Some(stats) = self.tier_stats.get_mut(tier) {
                stats
            } else {
                self.tier_stats.entry(tier.to_owned()).or_default()
            }
        } else if let Some(stats) = self.tier_stats.get_mut(UNKNOWN_TIER) {
            stats
        } else {
            self.tier_stats.entry(UNKNOWN_TIER.to_string()).or_default()
        };
        *tier_stats = tier_stats.add(&TierStats {
            total_size: physical_bytes,
            num_versions: 1,
            num_objects: u64::from(oi.is_latest),
        });
        if known_tier {
            proof.logical_known = logical_bytes;
            proof.physical_known = physical_bytes;
        }
        if !known_tier {
            self.unknown_tier_stats
                .record_dimensions(tier, logical_bytes, physical_bytes, 1, u64::from(oi.is_latest));
            if self.unknown_tier_stats.counter_overflowed {
                proof.overflowed = true;
            }
        }
        self.tier_accounting_proof.saturating_add(proof);
    }

    fn actions_accounting_unknown(&mut self, oi: &ObjectInfo) {
        if oi.delete_marker {
            self.delete_markers = self.delete_markers.saturating_add(1);
            return;
        }

        if oi.version_id.is_some_and(|v| !v.is_nil()) {
            self.versions = self.versions.saturating_add(1);
        }

        if oi.transitioned_object.free_version {
            return;
        }

        let tier = if oi.transitioned_object.status == TRANSITION_COMPLETE {
            oi.transitioned_object.tier.clone()
        } else {
            oi.storage_class.clone().unwrap_or_else(|| storageclass::STANDARD.to_string())
        };
        if let Some(tier_stats) = self.tier_stats.get_mut(&tier) {
            *tier_stats = tier_stats.add(&TierStats {
                total_size: u64::try_from(oi.size).unwrap_or(0),
                num_versions: 1,
                num_objects: u64::from(oi.is_latest),
            });
        }
    }
}

// ===== Cache-related data structures =====

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum DataUsageScanCheckpointReason {
    Runtime,
    Objects,
    Directories,
    Unknown,
}

impl DataUsageScanCheckpointReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Runtime => "runtime",
            Self::Objects => "objects",
            Self::Directories => "directories",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataUsageScanCheckpoint {
    pub version: u16,
    pub resume_after: String,
    pub reason: DataUsageScanCheckpointReason,
}

impl DataUsageScanCheckpoint {
    pub fn new(resume_after: String, reason: DataUsageScanCheckpointReason) -> Self {
        Self {
            version: DATA_USAGE_SCAN_CHECKPOINT_VERSION,
            resume_after,
            reason,
        }
    }
}

/// Durable raw directory-page cursor for a bucket scan.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DataUsageRawEnumerationCursor {
    pub version: u16,
    pub parent: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_entry: Option<String>,
    pub entries_seen: u64,
    pub page_digest: [u8; 32],
}

impl DataUsageRawEnumerationCursor {
    pub fn new(parent: String, last_entry: Option<String>, entries_seen: u64, page_digest: [u8; 32]) -> Self {
        Self {
            version: DATA_USAGE_RAW_ENUMERATION_CURSOR_VERSION,
            parent,
            last_entry,
            entries_seen,
            page_digest,
        }
    }

    fn is_valid_for_bucket(&self, bucket: &str) -> bool {
        self.version == DATA_USAGE_RAW_ENUMERATION_CURSOR_VERSION
            && bucket != DATA_USAGE_ROOT
            && path_is_in_bucket_scope(bucket, &self.parent)
            && self.parent.len() <= DATA_USAGE_SCAN_CURSOR_MAX_BYTES
            && self.page_digest != [0; 32]
            && match &self.last_entry {
                Some(last_entry) => {
                    !last_entry.is_empty()
                        && self.entries_seen > 0
                        && last_entry.len() <= DATA_USAGE_SCAN_CURSOR_MAX_BYTES
                        && !last_entry.contains(SLASH_SEPARATOR)
                }
                None => self.entries_seen == 0,
            }
    }
}

fn path_is_in_bucket_scope(bucket: &str, path: &str) -> bool {
    path == bucket
        || path
            .strip_prefix(bucket)
            .is_some_and(|suffix| suffix.starts_with(SLASH_SEPARATOR))
}

/// Durable scope of a bucket checkpoint, independent of namespace mutation counters.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DataUsageScanIdentity {
    pub version: u16,
    pub bucket_incarnation: uuid::Uuid,
    pub set_layout: DataUsageScanPlanDigest,
    pub publication_epoch: u64,
    pub tier_registry_generation: u64,
    pub scan_mode: HealScanMode,
}

impl Serialize for DataUsageScanIdentity {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(6))?;
        map.serialize_entry("version", &self.version)?;
        map.serialize_entry("bucket_incarnation", &self.bucket_incarnation)?;
        map.serialize_entry("set_layout", &self.set_layout)?;
        map.serialize_entry("publication_epoch", &self.publication_epoch)?;
        map.serialize_entry("tier_registry_generation", &self.tier_registry_generation)?;
        map.serialize_entry("scan_mode", &self.scan_mode)?;
        map.end()
    }
}

impl DataUsageScanIdentity {
    pub(crate) fn is_valid(&self) -> bool {
        self.version == 1
            && !self.bucket_incarnation.is_nil()
            && matches!(self.scan_mode, HealScanMode::Normal | HealScanMode::Deep)
    }

    /// Whether two identities fence the same bucket checkpoint scope.
    ///
    /// `publication_epoch` is a process-local data-movement counter. It moves
    /// on leader handoff and cold restart without changing the namespace a
    /// checkpoint traverses, so it must not decide whether a durable cursor is
    /// adoptable. The bucket incarnation, set layout, tier generation and scan
    /// mode all describe the namespace or the way it is walked and still fence
    /// a checkpoint exactly.
    pub(crate) fn same_checkpoint_scope(&self, other: &Self) -> bool {
        self.version == other.version
            && self.bucket_incarnation == other.bucket_incarnation
            && self.set_layout == other.set_layout
            && self.tier_registry_generation == other.tier_registry_generation
            && self.scan_mode == other.scan_mode
    }
}

/// A forward coverage sweep may span budgets, but not authorize mixed mutation generations.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DataUsageScanProgress {
    pub started_plan: DataUsageScanPlanDigest,
    pub requested_plan: DataUsageScanPlanDigest,
}

impl DataUsageScanProgress {
    /// Derive both the active sweep and its receipts from the plan on entry.
    /// The requested plan can change across cycles while this walk continues.
    pub(crate) fn downgrade_after_mutation(mut self, origin: Option<DataUsageScanPlanDigest>) -> Self {
        // A second change may arrive on another replica under a newer request.
        // Only a matching origin can identify an already downgraded sweep.
        if origin.is_some_and(|plan| plan.unverified_after_mutation() == self.started_plan)
            || self.requested_plan.unverified_after_mutation() == self.started_plan
        {
            return self;
        }
        self.started_plan = self.started_plan.unverified_after_mutation();
        self
    }
}

impl Serialize for DataUsageScanProgress {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("started_plan", &self.started_plan)?;
        map.serialize_entry("requested_plan", &self.requested_plan)?;
        map.end()
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct DataUsageScanCoverageReceipt {
    pub through: String,
    pub digest: [u8; 32],
}

pub(crate) fn scan_measurement_time_millis(time: SystemTime) -> Option<u64> {
    u64::try_from(time.duration_since(SystemTime::UNIX_EPOCH).ok()?.as_millis()).ok()
}

impl Serialize for DataUsageScanCoverageReceipt {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(2))?;
        map.serialize_entry("through", &self.through)?;
        map.serialize_entry("digest", &self.digest)?;
        map.end()
    }
}

/// Coverage follows depth-first directory traversal, rather than raw path order.
/// A completed subtree includes its descendants but never an unfinished ancestor.
pub(crate) fn scan_frontier_covers_path(path: &str, frontier: &str) -> bool {
    let ancestor = frontier.strip_prefix(path).is_some_and(|suffix| suffix.starts_with('/'));
    let descendant = path.strip_prefix(frontier).is_some_and(|suffix| suffix.starts_with('/'));
    (path.split('/').cmp(frontier.split('/')).is_le() && !ancestor) || descendant
}

struct CheckpointDigestWriter(Sha256);

impl std::io::Write for CheckpointDigestWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DataUsageEntryInfo {
    pub name: String,
    pub parent: String,
    pub entry: DataUsageEntry,
    /// Durable bucket incarnation that produced this bucket root. Missing
    /// values are legacy/unproven and must not authorize cold-bucket reuse.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bucket_incarnation: Option<uuid::Uuid>,
    /// Registry generation used to classify this root entry. Older remote
    /// workers omit it; callers must reject that result when a frozen cycle
    /// requires generation fencing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier_registry_generation: Option<u64>,
    /// Per-source provenance; absence is a readable legacy value, not a certificate.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value_origin: Option<DataUsageBucketValueOrigin>,
}

/// Diagnostic provenance of a canonical bucket contribution on one set.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct DataUsageBucketValueOrigin {
    pub epoch: u64,
    pub cycle: u64,
    pub completed_at: SystemTime,
    pub carried: bool,
}

/// Evidence of forward motion within one admitted bucket sweep. This never
/// proves completed coverage and is used only to schedule another service turn.
#[derive(Clone, Debug)]
pub(crate) struct DataUsageDurableProgress {
    bucket: String,
    source: Option<DataUsageCacheSource>,
    identity: Option<DataUsageScanIdentity>,
    started_plan: Option<DataUsageScanPlanDigest>,
    frontier: Option<String>,
    dormant: HashMap<String, String>,
    raw: HashMap<String, crate::raw_page_index::RawEnumerationDurableProgress>,
    compacted: Vec<crate::scanner_folder::DirectoryProgress>,
    listings: Vec<crate::scanner_folder::DirectoryReadProgress>,
    active_source: Option<String>,
    maintenance_rewinds: HashMap<String, u64>,
}

fn directory_progress_for<'a, T>(
    progress: &'a [T],
    parent: &'a str,
    path: impl Fn(&T) -> &str + 'a,
) -> impl Iterator<Item = &'a T> {
    let start = if progress.len() > 1 {
        progress.partition_point(|entry| path(entry) < parent)
    } else {
        0
    };
    progress[start..].iter().take_while(move |entry| path(entry) == parent)
}

impl DataUsageDurableProgress {
    fn source_frontier(&self, source: Option<&str>) -> Option<&str> {
        if source == self.active_source.as_deref() {
            self.frontier.as_deref()
        } else {
            source.and_then(|source| self.dormant.get(source)).map(String::as_str)
        }
    }

    fn covers_on(&self, source: Option<&str>, path: &str) -> bool {
        if self
            .source_frontier(source)
            .is_some_and(|frontier| scan_frontier_covers_path(path, frontier))
        {
            return true;
        }
        let covers = |done: &crate::scanner_folder::DirectoryProgress| {
            Some(done.physical.endpoint.as_str()) == source && done.covers(path)
        };
        if self.compacted.len() <= 1 {
            return self.compacted.iter().any(covers);
        }
        path.match_indices('/')
            .any(|(separator, _)| directory_progress_for(&self.compacted, &path[..separator], |entry| &entry.parent).any(covers))
    }

    pub(crate) fn enumeration_advanced_from(&self, previous: &Self) -> bool {
        let Some(source) = self.active_source.as_deref() else {
            return false;
        };
        self.listings.iter().any(|after| {
            after.physical.endpoint == source
                && !directory_progress_for(&previous.listings, &after.parent, |entry| &entry.parent)
                    .any(|before| before.extends(after))
        }) || (previous.active_source.as_deref() == Some(source)
            && self.raw.iter().any(|(parent, after)| {
                after.committed_entries() > previous.raw.get(parent).map_or(0, |before| before.committed_entries())
            }))
    }

    pub(crate) fn counted_maintenance_rewind_from(&self, previous: &Self) -> bool {
        previous.compacted.iter().any(|before| {
            Some(before.physical.endpoint.as_str()) == self.active_source.as_deref()
                && directory_progress_for(&self.compacted, &before.parent, |entry| &entry.parent)
                    .any(|after| after.restarted_maintenance(before))
        })
    }

    pub(crate) fn advanced_from(&self, previous: &Self) -> bool {
        if self.bucket != previous.bucket
            || self.source.is_none()
            || self.source != previous.source
            || !self.identity.is_some_and(|identity| identity.is_valid())
            // A leader handoff or cold restart changes only the process-local
            // publication epoch. Cursor movement remains durable progress under
            // the same bucket scope, so compare the stable checkpoint fields.
            || !self
                .identity
                .zip(previous.identity)
                .is_some_and(|(current, previous)| current.same_checkpoint_scope(&previous))
            || self.started_plan.is_none()
            // A live mutation downgrades this same walk. The downgrade alone
            // earns no turn: the position must still advance below.
            || (self.started_plan != previous.started_plan
                && self.started_plan != previous.started_plan.map(DataUsageScanPlanDigest::unverified_after_mutation))
        {
            return false;
        }
        let active = self.active_source.as_deref();
        let old = previous.active_source.as_deref();
        let switched = old.is_some() && active != old;
        // An intentional rewind installs a new scheduling baseline. Accept
        // that transition only on its physical source and with saved work;
        // coverage proofs and display ordering still use the actual positions.
        let rewinds_on = |receipt: &Self, source: &str| receipt.maintenance_rewinds.get(source).copied().unwrap_or_default();
        if active.is_some_and(|source| rewinds_on(self, source) < rewinds_on(previous, source)) {
            return false;
        }
        let linked_rewind_started = active.is_some_and(|source| {
            rewinds_on(self, source) > rewinds_on(previous, source)
                && (previous.source_frontier(active).is_some()
                    || (active == old && previous.raw.values().any(|page| page.committed_entries() > 0)))
        });
        let linked_rewound = linked_rewind_started
            && (self
                .frontier
                .as_deref()
                .is_some_and(|now| previous.source_frontier(active) != Some(now))
                || self.enumeration_advanced_from(previous));
        // A newly counted child may supersede the linked frontier without
        // authorizing loss of raw positions outside that child's subtree.
        let rewound_frontier = linked_rewound || (linked_rewind_started && self.counted_maintenance_rewind_from(previous));
        // A frontier can move from active to dormant without earning a turn.
        // Retention and forward movement are compared only on the same source.
        if previous
            .frontier
            .as_deref()
            .is_some_and(|path| !(rewound_frontier && old == active) && !self.covers_on(old, path))
            || previous.dormant.iter().any(|(source, path)| {
                !(rewound_frontier && Some(source.as_str()) == active) && !self.covers_on(Some(source), path)
            })
        {
            return false;
        }
        let mut advanced = rewound_frontier
            || self.frontier.as_deref().is_some_and(|now| {
                previous
                    .source_frontier(active)
                    .is_none_or(|before| before != now && scan_frontier_covers_path(before, now))
            });
        let restarted_directory = |before: &crate::scanner_folder::DirectoryProgress| {
            Some(before.physical.endpoint.as_str()) == active
                && directory_progress_for(&self.compacted, &before.parent, |entry| &entry.parent)
                    .any(|after| after.restarted_maintenance(before))
        };
        if switched {
            // Legacy raw-name pages are local to their writer. The physical
            // root position must still exist for that writer across rotation.
            if !previous.raw.is_empty()
                && !directory_progress_for(&previous.listings, &self.bucket, |entry| &entry.parent).any(|before| {
                    Some(before.physical.endpoint.as_str()) == old
                        && directory_progress_for(&self.listings, &before.parent, |entry| &entry.parent)
                            .any(|after| after.extends(before))
                })
            {
                return false;
            }
        } else if !linked_rewound {
            for (parent, before) in &previous.raw {
                match self.raw.get(parent) {
                    Some(after) if after.extends(before) => {}
                    None if self.covers_on(active, parent) => {}
                    // A compacted rewind returns to an earlier child. The
                    // former in-flight child's raw cursor no longer belongs
                    // to the active walk, but sibling directories still do.
                    _ if parent.match_indices('/').any(|(separator, _)| {
                        directory_progress_for(&previous.compacted, &parent[..separator], |entry| &entry.parent)
                            .any(restarted_directory)
                    }) => {}
                    _ => return false,
                }
            }
            advanced = advanced
                || self.raw.iter().any(|(parent, after)| {
                    after.committed_entries() > previous.raw.get(parent).map_or(0, |before| before.committed_entries())
                });
        }
        for before in &previous.listings {
            let mut after = directory_progress_for(&self.listings, &before.parent, |entry| &entry.parent);
            // A pending linked revisit can reopen a changed root from
            // scratch. A fresh receipt for that root replaces its listing,
            // but says nothing about compacted accounting or another replica.
            let relisted_root = linked_rewound
                && before.parent == self.bucket
                && Some(before.physical.endpoint.as_str()) == active
                && directory_progress_for(&self.listings, &before.parent, |entry| &entry.parent)
                    .any(|entry| entry.physical.endpoint == before.physical.endpoint && !entry.same_source(before));
            if !relisted_root
                && !after.any(|entry| entry.extends(before))
                && !self.covers_on(Some(&before.physical.endpoint), &before.parent)
            {
                return false;
            }
        }
        for before in &previous.compacted {
            if restarted_directory(before) {
                advanced = true;
            } else if !directory_progress_for(&self.compacted, &before.parent, |entry| &entry.parent)
                .any(|after| after.retains_scheduling_position(before))
                && !self.covers_on(Some(&before.physical.endpoint), &before.parent)
            {
                return false;
            }
        }
        advanced
            || self.listings.iter().any(|after| {
                Some(after.physical.endpoint.as_str()) == active
                    && !directory_progress_for(&previous.listings, &after.parent, |entry| &entry.parent)
                        .any(|before| before.extends(after))
            })
            || self.compacted.iter().any(|after| {
                Some(after.physical.endpoint.as_str()) == active
                    && !directory_progress_for(&previous.compacted, &after.parent, |entry| &entry.parent)
                        .any(|before| before.extends(after))
            })
    }
}

/// Latest complete cross-cycle observation, never a canonical cache value.
/// Keeping the flattened value separate lets subsequent partial walks retain it.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct DataUsageBucketObservation {
    pub version: u16,
    pub source: DataUsageCacheSource,
    pub identity: DataUsageScanIdentity,
    pub started_plan: DataUsageScanPlanDigest,
    pub requested_plan: DataUsageScanPlanDigest,
    pub completed_epoch: u64,
    pub completed_cycle: u64,
    pub completed_at: SystemTime,
    pub entry: DataUsageEntry,
}

impl DataUsageBucketObservation {
    pub(crate) fn matches(&self, source: DataUsageCacheSource, identity: DataUsageScanIdentity) -> bool {
        self.version == 1
            && self.source == source
            && self.identity == identity
            && identity.is_valid()
            && self.started_plan != self.requested_plan
            && self.entry.children.is_empty()
            && self.entry.failed_objects == 0
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(deny_unknown_fields)]
pub struct DataUsageCacheSource {
    pub pool_index: usize,
    pub set_index: usize,
}

impl DataUsageCacheSource {
    pub const fn new(pool_index: usize, set_index: usize) -> Self {
        Self { pool_index, set_index }
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(transparent)]
pub struct DataUsageScanPlanDigest(pub [u8; 32]);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum MaintenancePolicy {
    #[default]
    Inactive,
    Unavailable,
    Active(DataUsageScanPlanDigest),
}

impl MaintenancePolicy {
    pub(crate) fn read<E>(unavailable: bool, config: Option<Result<Vec<u8>, E>>) -> Self {
        match (unavailable, config) {
            (true, _) | (_, Some(Err(_))) => Self::Unavailable,
            (false, None) => Self::Inactive,
            (false, Some(Ok(bytes))) => Self::Active(DataUsageScanPlanDigest(Sha256::digest(bytes).into())),
        }
    }

    pub(crate) fn for_prefix(self, applies: bool) -> Self {
        match self {
            Self::Active(_) if !applies => Self::Inactive,
            state => state,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct MaintenancePolicies {
    pub(crate) lifecycle: MaintenancePolicy,
    pub(crate) hourly: MaintenancePolicy,
    pub(crate) replication: MaintenancePolicy,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
enum MaintenanceRecovery {
    #[default]
    Ready,
    AwaitingRead,
    Used,
}

impl MaintenanceRecovery {
    fn observe(&mut self, last: &mut MaintenancePolicy, current: MaintenancePolicy) -> bool {
        if current == MaintenancePolicy::Unavailable {
            if *self == Self::Ready {
                *self = Self::AwaitingRead;
            }
            return false;
        }

        let active = matches!(current, MaintenancePolicy::Active(_));
        let changed = active && current != *last;
        let same_policy_recovery = active && !changed && *self == Self::AwaitingRead;
        if *self == Self::AwaitingRead {
            *self = if same_policy_recovery { Self::Used } else { Self::Ready };
        }
        *last = current;
        changed || same_policy_recovery
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct MaintenanceUnavailable {
    pub(crate) lifecycle: bool,
    pub(crate) hourly: bool,
    pub(crate) replication: bool,
}

/// Policy state and rewind order associated with a saved mixed-sweep position.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MaintenanceRevisit {
    policies: MaintenancePolicies,
    rewinds: u64,
    #[serde(default)]
    recovery: [MaintenanceRecovery; 3],
}

impl MaintenanceRevisit {
    pub(crate) fn is_empty(self) -> bool {
        self == Self::default()
    }

    pub(crate) fn needs_revisit(mut self, current: MaintenancePolicies) -> bool {
        self.record(current)
    }

    pub(crate) fn record(&mut self, current: MaintenancePolicies) -> bool {
        // An unavailable rule leaves unchecked coverage, but only one
        // recovery of the same policy can restart this position per sweep.
        let policies = [
            (&mut self.policies.lifecycle, current.lifecycle),
            (&mut self.policies.hourly, current.hourly),
            (&mut self.policies.replication, current.replication),
        ];
        let mut rewind = false;
        for ((last, observed), recovery) in policies.into_iter().zip(&mut self.recovery) {
            rewind |= recovery.observe(last, observed);
        }
        if rewind {
            self.rewinds = self.rewinds.saturating_add(1);
        }
        rewind
    }

    pub(crate) fn rewinds(self) -> u64 {
        self.rewinds
    }
}

impl DataUsageScanPlanDigest {
    pub(crate) fn unverified_after_mutation(self) -> Self {
        let mut hash = Sha256::new();
        hash.update(b"scanner-live-directory-mutation-v1");
        hash.update(self.0);
        Self(hash.finalize().into())
    }
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PendingScannerHealKind {
    Bucket,
    Object,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PendingScannerHeal {
    pub kind: PendingScannerHealKind,
    pub bucket: String,
    #[serde(default)]
    pub object: Option<String>,
    #[serde(default)]
    pub version_id: Option<String>,
    pub scan_mode: HealScanMode,
    pub first_seen: u64,
    pub last_attempt: u64,
    pub attempts: u32,
    #[serde(default)]
    pub last_admission_result: String,
    #[serde(default)]
    pub last_admission_reason: String,
}

/// One bucket's standing in its set's service order. The wait position, the
/// quanta granted and the last certification are separate quantities: a bucket
/// that keeps failing moves to the tail like any other and only adds debt.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
pub struct DataUsageBucketService {
    #[serde(default)]
    pub waiting_since: u64,
    #[serde(default)]
    pub service_quanta: u64,
    #[serde(default)]
    pub last_certified: Option<u64>,
    #[serde(default)]
    pub failure_debt: u64,
    #[serde(default)]
    pub incarnation: Option<uuid::Uuid>,
}

// Nested derives encode positionally; a map lets later fields stay optional.
impl Serialize for DataUsageBucketService {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let field_count = 2
            + usize::from(self.last_certified.is_some())
            + usize::from(self.failure_debt != 0)
            + usize::from(self.incarnation.is_some());
        let mut map = serializer.serialize_map(Some(field_count))?;
        map.serialize_entry("waiting_since", &self.waiting_since)?;
        map.serialize_entry("service_quanta", &self.service_quanta)?;
        if let Some(last_certified) = self.last_certified {
            map.serialize_entry("last_certified", &last_certified)?;
        }
        if self.failure_debt != 0 {
            map.serialize_entry("failure_debt", &self.failure_debt)?;
        }
        if let Some(incarnation) = self.incarnation {
            map.serialize_entry("incarnation", &incarnation)?;
        }
        map.end()
    }
}

/// Durable first-in-first-out service order of one set, in generations: every
/// bucket at or below `generation_floor` still waits for its turn and everything
/// above it was served, so a new bucket queues behind waiters but ahead of
/// buckets that already had a turn. It only orders work:
/// no entry proves coverage, authorizes a skip or releases a responsibility,
/// so losing it restarts fairness and nothing else. Like the set cache's bucket
/// entries and incarnations, it holds one record per bucket of the inventory.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
pub struct DataUsageBucketServiceLedger {
    /// Movement epoch the order was built under; another epoch invalidates it.
    #[serde(default)]
    pub publication_epoch: u64,
    /// Leader that saved the order; an incomplete save stamps nothing else.
    #[serde(default)]
    pub leader_epoch: u64,
    #[serde(default)]
    pub next_sequence: u64,
    #[serde(default)]
    pub generation_floor: u64,
    #[serde(default)]
    pub buckets: HashMap<String, DataUsageBucketService>,
}

impl Serialize for DataUsageBucketServiceLedger {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(5))?;
        map.serialize_entry("publication_epoch", &self.publication_epoch)?;
        map.serialize_entry("leader_epoch", &self.leader_epoch)?;
        map.serialize_entry("next_sequence", &self.next_sequence)?;
        map.serialize_entry("generation_floor", &self.generation_floor)?;
        map.serialize_entry("buckets", &self.buckets)?;
        map.end()
    }
}

impl DataUsageBucketServiceLedger {
    /// Rebuilds the order for this cycle's inventory. Decoded state that fails
    /// validation or belongs to another movement epoch starts a new order;
    /// a bucket whose incarnation changed is a new arrival behind all waiters.
    pub(crate) fn restore<'a>(
        persisted: Option<Self>,
        publication_epoch: u64,
        inventory: impl Iterator<Item = &'a str>,
        incarnations: Option<&HashMap<String, uuid::Uuid>>,
    ) -> Self {
        let mut ledger = persisted
            .filter(|ledger| ledger.publication_epoch == publication_epoch && ledger.is_valid())
            .unwrap_or_else(|| Self {
                publication_epoch,
                ..Default::default()
            });
        let previous = std::mem::take(&mut ledger.buckets);
        let mut arrivals = Vec::new();
        for bucket in inventory {
            let incarnation = incarnations.and_then(|current| current.get(bucket)).copied();
            match previous.get(bucket) {
                Some(service) if service.incarnation.is_none() || incarnation.is_none() || service.incarnation == incarnation => {
                    ledger.buckets.insert(
                        bucket.to_owned(),
                        DataUsageBucketService {
                            incarnation: incarnation.or(service.incarnation),
                            ..*service
                        },
                    );
                }
                _ => arrivals.push((bucket, incarnation)),
            }
        }
        if arrivals.is_empty() {
            let floor = ledger.generation_floor;
            if ledger.buckets.values().all(|service| service.waiting_since > floor) {
                ledger.generation_floor = ledger.next_sequence;
            }
            return ledger;
        }
        // Open one position between the waiters and the served buckets.
        let floor = ledger.generation_floor;
        ledger.generation_floor = floor.saturating_add(1);
        ledger.next_sequence = ledger.next_sequence.saturating_add(1);
        for service in ledger.buckets.values_mut().filter(|service| service.waiting_since > floor) {
            service.waiting_since = service.waiting_since.saturating_add(1);
        }
        for (bucket, incarnation) in arrivals {
            ledger.buckets.insert(
                bucket.to_owned(),
                DataUsageBucketService {
                    waiting_since: ledger.generation_floor,
                    incarnation,
                    ..Default::default()
                },
            );
        }
        ledger
    }

    fn is_valid(&self) -> bool {
        self.generation_floor <= self.next_sequence
            && self
                .buckets
                .iter()
                .all(|(bucket, service)| !bucket.is_empty() && service.waiting_since <= self.next_sequence)
    }

    /// Smaller positions have waited longer; an untracked bucket queues last.
    pub(crate) fn wait_position(&self, bucket: &str) -> u64 {
        self.buckets.get(bucket).map_or(u64::MAX, |service| service.waiting_since)
    }

    /// Moves a bucket to the tail and returns its previous wait position.
    pub(crate) fn record_service(&mut self, bucket: &str) -> Option<u64> {
        let service = self.buckets.get_mut(bucket)?;
        self.next_sequence = self.next_sequence.saturating_add(1);
        let previous = std::mem::replace(&mut service.waiting_since, self.next_sequence);
        service.service_quanta = service.service_quanta.saturating_add(1);
        Some(previous)
    }

    /// Undoes `record_service` for an admission a resource veto turned back.
    pub(crate) fn return_service(&mut self, bucket: &str, waiting_since: u64) {
        if let Some(service) = self.buckets.get_mut(bucket) {
            service.waiting_since = waiting_since;
            service.service_quanta = service.service_quanta.saturating_sub(1);
        }
    }

    pub(crate) fn record_certified(&mut self, bucket: &str) {
        if let Some(service) = self.buckets.get_mut(bucket) {
            service.last_certified = Some(service.waiting_since);
            service.failure_debt = 0;
        }
    }

    pub(crate) fn record_failure(&mut self, bucket: &str) {
        if let Some(service) = self.buckets.get_mut(bucket) {
            service.failure_debt = service.failure_debt.saturating_add(1);
        }
    }

    /// Buckets holding unpaid failures and the first of them by name.
    pub(crate) fn failure_debt(&self) -> (usize, Option<&str>) {
        let mut debtors = self
            .buckets
            .iter()
            .filter(|(_, service)| service.failure_debt > 0)
            .map(|(bucket, _)| bucket.as_str());
        let first = debtors.next();
        let (count, first) = debtors.fold((usize::from(first.is_some()), first), |(count, first), bucket| {
            (count + 1, first.min(Some(bucket)))
        });
        (count, first)
    }
}

/// Data usage cache info
#[derive(Clone, Debug, Default, Deserialize)]
pub struct DataUsageCacheInfo {
    /// In-memory only: this partial stopped on admission pressure, not a failure.
    #[serde(skip)]
    pub scan_resource_deferred: bool,
    /// In-memory only: this turn completed an EOF walk and recorded a fresh uncertified observation.
    #[serde(skip)]
    pub scan_observation_recorded_this_turn: bool,
    pub name: String,
    pub next_cycle: u64,
    pub last_update: Option<SystemTime>,
    pub skip_healing: bool,
    #[serde(default, deserialize_with = "crate::lifecycle_cache::deserialize")]
    pub lifecycle: Option<Arc<BucketLifecycleConfiguration>>,
    /// Loaded for each scan from bucket metadata. Old usage snapshots cannot authorize deletion.
    #[serde(skip)]
    pub hourly_lifecycle: Option<Arc<rustfs_lifecycle::HourlyLifecycleConfiguration>>,
    pub replication: Option<Arc<ReplicationConfig>>,
    #[serde(default)]
    pub failed_objects: HashMap<String, u64>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub orphan_erasure_objects: HashMap<String, u64>,
    #[serde(default)]
    pub scan_resume_after: Option<String>,
    #[serde(default)]
    pub scan_checkpoint: Option<DataUsageScanCheckpoint>,
    #[serde(default)]
    pub scan_raw_enumeration_cursor: Option<DataUsageRawEnumerationCursor>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_raw_enumeration_page_index: Option<RawEnumerationPageIndex>,
    /// Source-bound native listing positions and fully committed compacted work.
    #[serde(default)]
    pub scan_directory_work: Vec<crate::scanner_folder::DirectoryCheckpoint>,
    /// Physical source of the regular linked tree and its frontier.
    #[serde(default)]
    pub scan_directory_source: Option<String>,
    #[serde(default)]
    pub scan_source_trees: std::collections::BTreeMap<String, Arc<source_tree::SourceTree>>,
    /// Indexes of the other directories on the active walk path. A restart
    /// must replay every wide ancestor before it reaches the selected one, and
    /// recharging those replays would stop a fixed budget from ever advancing.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub scan_raw_enumeration_path_page_indexes: Vec<RawEnumerationPageIndex>,
    #[serde(default)]
    pub scan_identity: Option<DataUsageScanIdentity>,
    #[serde(default)]
    pub scan_progress: Option<DataUsageScanProgress>,
    /// Original per-owner mutation witness for the complete sweep. Absent on
    /// legacy/global coverage plans; renewal never rewrites its start revision.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_usage_watch: Option<crate::scanner_io::ScannerUsageWatchProof>,
    #[serde(default)]
    pub scan_coverage_receipt: Option<DataUsageScanCoverageReceipt>,
    #[serde(default)]
    pub pending_heals: Vec<PendingScannerHeal>,
    #[serde(default, deserialize_with = "crate::object_lock_cache::deserialize")]
    pub object_lock: Option<Arc<ObjectLockConfiguration>>,
    #[serde(default)]
    pub leader_epoch: u64,
    #[serde(default)]
    pub source: Option<DataUsageCacheSource>,
    #[serde(default)]
    pub snapshot_complete: bool,
    #[serde(default)]
    pub scan_plan_digest: Option<DataUsageScanPlanDigest>,
    /// Full activity and inventory scope of a set scan; only a complete
    /// snapshot proves coverage. A completed bucket stores its checkpoint
    /// coverage plan here until the authoritative aggregate includes it.
    #[serde(default)]
    pub scan_coverage_digest: Option<DataUsageScanPlanDigest>,
    #[serde(default)]
    pub cache_key_format: u16,
    /// Registry generation used for the completed/partial scan. This is
    /// process-local audit data; older cache writers omit it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier_registry_generation: Option<u64>,
    /// Bounded durable debts for versions whose logical size was not trusted.
    /// The map key is an identity key, never a user-controlled metric label.
    #[serde(default)]
    pub size_reconciliation: HashMap<String, SizeReconciliationEntry>,
    /// Whether the entries retained while a set scan was incomplete come
    /// from a prior complete set snapshot.  This is observational input only.
    #[serde(default)]
    pub lkg_snapshot_complete: bool,
    #[serde(default)]
    pub lkg_next_cycle: Option<u64>,
    #[serde(default)]
    pub lkg_last_update: Option<SystemTime>,
    #[serde(default)]
    pub lkg_leader_epoch: Option<u64>,
    #[serde(default)]
    pub lkg_scan_plan_digest: Option<DataUsageScanPlanDigest>,
    /// Activity-sensitive identity for same-cycle set snapshot reuse. The
    /// structural plan remains reusable across ordinary bucket writes.
    #[serde(default)]
    pub scan_execution_digest: Option<DataUsageScanPlanDigest>,
    /// Process-epoch and generation window that produced a complete set cache
    /// with all known segment invalidation producers wired. This proof is
    /// additive compatibility metadata; absence keeps segment reuse disabled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub segment_invalidation_proof: Option<DataUsageSegmentInvalidationProof>,
    /// Durable bucket incarnations captured for a complete set aggregate.
    /// Missing or nil entries are legacy/unproven and cannot authorize
    /// skipping an unselected bucket in a later scoped set scan.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub scan_bucket_incarnations: HashMap<String, uuid::Uuid>,
    /// Bucket service order of a set cache; absent from bucket caches.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scan_bucket_service: Option<DataUsageBucketServiceLedger>,
    /// One immutable completed observation per bucket on this source. Older readers ignore it.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub scan_bucket_observations: HashMap<String, DataUsageBucketObservation>,
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub scan_bucket_value_origins: HashMap<String, DataUsageBucketValueOrigin>,
    /// Original accepted-frontier measurement time; absent on legacy checkpoints.
    #[serde(default)]
    pub scan_coverage_measured_at: Option<u64>,
    /// Original plan for recognizing repeated directory mutations across requests.
    /// Older readers can ignore this hint: the mixed plan still prevents certification.
    #[serde(default)]
    pub scan_mutation_origin: Option<DataUsageScanPlanDigest>,
    /// The linked coverage of the active source was restarted for active
    /// maintenance rules after this sweep became mixed. A dormant source and a
    /// compacted directory keep their own marker next to their own position.
    #[serde(default)]
    pub scan_maintenance_revisit: MaintenanceRevisit,
}

impl Serialize for DataUsageCacheInfo {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        // Keep this metadata map-encoded so older readers can ignore fields
        // appended by newer scanner versions during rolling upgrades.
        let field_count = 16
            + usize::from(self.scan_raw_enumeration_cursor.is_some())
            + usize::from(self.scan_raw_enumeration_page_index.is_some())
            + usize::from(!self.scan_raw_enumeration_path_page_indexes.is_empty())
            + usize::from(!self.scan_directory_work.is_empty())
            + usize::from(self.scan_directory_source.is_some())
            + usize::from(!self.scan_source_trees.is_empty())
            + usize::from(self.scan_identity.is_some())
            + usize::from(self.scan_progress.is_some())
            + usize::from(self.scan_usage_watch.is_some())
            + usize::from(self.scan_coverage_receipt.is_some())
            + usize::from(self.scan_coverage_measured_at.is_some())
            + usize::from(self.scan_mutation_origin.is_some())
            + usize::from(!self.scan_maintenance_revisit.is_empty())
            + usize::from(self.scan_coverage_digest.is_some())
            + usize::from(self.tier_registry_generation.is_some())
            + usize::from(!self.size_reconciliation.is_empty())
            + usize::from(self.lkg_snapshot_complete)
            + usize::from(self.lkg_next_cycle.is_some())
            + usize::from(self.lkg_last_update.is_some())
            + usize::from(self.lkg_leader_epoch.is_some())
            + usize::from(self.lkg_scan_plan_digest.is_some())
            + usize::from(self.scan_execution_digest.is_some())
            + usize::from(self.segment_invalidation_proof.is_some())
            + usize::from(!self.scan_bucket_incarnations.is_empty())
            + usize::from(self.scan_bucket_service.is_some())
            + usize::from(!self.scan_bucket_observations.is_empty())
            + usize::from(!self.scan_bucket_value_origins.is_empty())
            + usize::from(!self.orphan_erasure_objects.is_empty());
        let mut state = serializer.serialize_map(Some(field_count))?;
        state.serialize_entry("name", &self.name)?;
        state.serialize_entry("next_cycle", &self.next_cycle)?;
        state.serialize_entry("leader_epoch", &self.leader_epoch)?;
        state.serialize_entry("last_update", &self.last_update)?;
        state.serialize_entry("skip_healing", &self.skip_healing)?;
        state.serialize_entry("lifecycle", &crate::lifecycle_cache::LifecycleCache(&self.lifecycle))?;
        state.serialize_entry("replication", &self.replication)?;
        state.serialize_entry("failed_objects", &self.failed_objects)?;
        state.serialize_entry("scan_resume_after", &self.scan_resume_after)?;
        state.serialize_entry("scan_checkpoint", &self.scan_checkpoint)?;
        if let Some(cursor) = &self.scan_raw_enumeration_cursor {
            state.serialize_entry("scan_raw_enumeration_cursor", cursor)?;
        }
        if let Some(index) = &self.scan_raw_enumeration_page_index {
            state.serialize_entry("scan_raw_enumeration_page_index", index)?;
        }
        if !self.scan_source_trees.is_empty() {
            state.serialize_entry("scan_source_trees", &self.scan_source_trees)?;
        }
        if let Some(source) = &self.scan_directory_source {
            state.serialize_entry("scan_directory_source", source)?;
        }
        if !self.scan_directory_work.is_empty() {
            state.serialize_entry("scan_directory_work", &self.scan_directory_work)?;
        }
        if !self.scan_raw_enumeration_path_page_indexes.is_empty() {
            state.serialize_entry("scan_raw_enumeration_path_page_indexes", &self.scan_raw_enumeration_path_page_indexes)?;
        }
        if let Some(identity) = self.scan_identity {
            state.serialize_entry("scan_identity", &identity)?;
        }
        if let Some(progress) = self.scan_progress {
            state.serialize_entry("scan_progress", &progress)?;
        }
        if let Some(watch) = &self.scan_usage_watch {
            state.serialize_entry("scan_usage_watch", watch)?;
        }
        if let Some(receipt) = &self.scan_coverage_receipt {
            state.serialize_entry("scan_coverage_receipt", receipt)?;
        }
        if let Some(measured_at) = self.scan_coverage_measured_at {
            state.serialize_entry("scan_coverage_measured_at", &measured_at)?;
        }
        state.serialize_entry("pending_heals", &self.pending_heals)?;
        state.serialize_entry("object_lock", &crate::object_lock_cache::ObjectLockCache(&self.object_lock))?;
        state.serialize_entry("source", &self.source)?;
        state.serialize_entry("snapshot_complete", &self.snapshot_complete)?;
        state.serialize_entry("scan_plan_digest", &self.scan_plan_digest)?;
        if let Some(coverage) = self.scan_coverage_digest {
            state.serialize_entry("scan_coverage_digest", &coverage)?;
        }
        state.serialize_entry("cache_key_format", &self.cache_key_format)?;
        if let Some(generation) = self.tier_registry_generation {
            state.serialize_entry("tier_registry_generation", &generation)?;
        }
        if !self.size_reconciliation.is_empty() {
            state.serialize_entry("size_reconciliation", &self.size_reconciliation)?;
        }
        if self.lkg_snapshot_complete {
            state.serialize_entry("lkg_snapshot_complete", &true)?;
        }
        if let Some(next_cycle) = self.lkg_next_cycle {
            state.serialize_entry("lkg_next_cycle", &next_cycle)?;
        }
        if let Some(last_update) = self.lkg_last_update {
            state.serialize_entry("lkg_last_update", &last_update)?;
        }
        if let Some(leader_epoch) = self.lkg_leader_epoch {
            state.serialize_entry("lkg_leader_epoch", &leader_epoch)?;
        }
        if let Some(scan_plan_digest) = self.lkg_scan_plan_digest {
            state.serialize_entry("lkg_scan_plan_digest", &scan_plan_digest)?;
        }
        if let Some(scan_execution_digest) = self.scan_execution_digest {
            state.serialize_entry("scan_execution_digest", &scan_execution_digest)?;
        }
        if let Some(proof) = &self.segment_invalidation_proof {
            state.serialize_entry("segment_invalidation_proof", proof)?;
        }
        if !self.scan_bucket_incarnations.is_empty() {
            state.serialize_entry("scan_bucket_incarnations", &self.scan_bucket_incarnations)?;
        }
        if let Some(ledger) = &self.scan_bucket_service {
            state.serialize_entry("scan_bucket_service", ledger)?;
        }
        if !self.scan_bucket_observations.is_empty() {
            state.serialize_entry("scan_bucket_observations", &self.scan_bucket_observations)?;
        }
        if !self.scan_bucket_value_origins.is_empty() {
            state.serialize_entry("scan_bucket_value_origins", &self.scan_bucket_value_origins)?;
        }
        if let Some(origin) = self.scan_mutation_origin {
            state.serialize_entry("scan_mutation_origin", &origin)?;
        }
        if !self.scan_maintenance_revisit.is_empty() {
            state.serialize_entry("scan_maintenance_revisit", &self.scan_maintenance_revisit)?;
        }
        if !self.orphan_erasure_objects.is_empty() {
            state.serialize_entry("orphan_erasure_objects", &self.orphan_erasure_objects)?;
        }
        state.end()
    }
}

/// Data usage cache
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct DataUsageCache {
    pub info: DataUsageCacheInfo,
    pub cache: HashMap<String, DataUsageEntry>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DataUsageCachePrepareOutcome {
    Reused,
    Reset,
    RejectedNewerCycle,
    RejectedNewerLeader,
}

impl DataUsageCache {
    /// Reconcile tier keys loaded from an older cache against the registry
    /// frozen for this scan. New metadata is already routed through
    /// `UNKNOWN_TIER`; this pass handles retired keys that predate that rule.
    /// Legacy `TierStats` carries physical bytes only, so this migration does
    /// not manufacture a logical unknown-byte value from that physical total.
    pub(crate) fn fold_retired_tiers(&mut self, tier_names: &[String]) {
        let known_tiers = tier_names.iter().map(String::as_str).collect::<HashSet<_>>();
        for entry in self.cache.values_mut() {
            let Some(tiers) = entry.all_tier_stats.as_mut() else { continue };
            let existing_unknown = tiers.tiers.get(UNKNOWN_TIER).map(clone_cache_value).unwrap_or_default();
            let companion_present = entry.unknown_tier_stats.as_ref().is_some_and(|stats| !stats.is_empty());
            let migrate_existing_unknown = !companion_present;
            let mut retired = TierStats::default();
            let mut retired_key_found = false;
            if migrate_existing_unknown {
                retired = retired.add(&existing_unknown);
            }
            for (tier, stats) in &tiers.tiers {
                if tier != UNKNOWN_TIER
                    && tier != storageclass::STANDARD
                    && tier != storageclass::RRS
                    && !known_tiers.contains(tier.as_str())
                {
                    retired_key_found = true;
                    retired = retired.add(stats);
                }
            }
            tiers.fold_unknown_tiers(tier_names.iter().map(String::as_str));
            if !retired.is_empty() && !companion_present {
                entry.add_unknown_tier_stats(&UnknownTierStats {
                    // The legacy map stores physical bytes only. Logical
                    // bytes remain zero until a fresh object scan observes
                    // them under the current metadata format.
                    unknown_physical_bytes: retired.total_size,
                    unknown_objects: retired.num_objects,
                    unknown_versions: retired.num_versions,
                    ..Default::default()
                });
                // The legacy tier map has no logical-byte dimension, so a
                // proof that classified this retired key as known cannot be
                // repaired safely. Mark it unvalidated and require a fresh
                // scan rather than guessing a logical subtraction.
                entry.tier_accounting_proof = None;
            } else if retired_key_found {
                // A nonempty companion has no provenance tying it to the
                // retired map keys. Reject the mixed cache until a fresh scan
                // reconciles the dimensions instead of double-counting them.
                entry.tier_accounting_proof = None;
            }
        }
    }

    /// Prefix-level usage query over this (writer-side) cache; see
    /// [`prefix_usage_in_cache`] for the semantics
    /// (rustfs/backlog#1872).
    pub fn prefix_usage(&self, bucket: &str, prefix: &str, max_entries: usize) -> Option<PrefixUsageQuery> {
        prefix_usage_in_cache(&self.cache, bucket, prefix, max_entries)
    }

    pub(crate) fn prepare_for_scan(
        &mut self,
        name: &str,
        next_cycle: u64,
        leader_epoch: u64,
        source: DataUsageCacheSource,
        scan_plan_digest: DataUsageScanPlanDigest,
        require_source: bool,
    ) -> DataUsageCachePrepareOutcome {
        if self.info.next_cycle > next_cycle {
            return DataUsageCachePrepareOutcome::RejectedNewerCycle;
        }
        if self.info.leader_epoch > leader_epoch {
            return DataUsageCachePrepareOutcome::RejectedNewerLeader;
        }

        let source_matches = self.info.source == Some(source);
        let plan_matches = self.info.scan_plan_digest == Some(scan_plan_digest);
        let metadata_is_reusable = self.info.name == name
            && self.info.leader_epoch == leader_epoch
            && plan_matches
            && (source_matches || (!require_source && self.info.source.is_none()))
            && self.info.cache_key_format == DATA_USAGE_CACHE_KEY_FORMAT;
        let reusable = metadata_is_reusable
            && (self.cache.is_empty()
                || if name == DATA_USAGE_ROOT || self.info.snapshot_complete {
                    self.checked_flatten_complete_scope(name).is_some()
                } else {
                    self.checked_flatten(name).is_some()
                });
        if !reusable {
            let (pending_heals, size_reconciliation) = if self.info.name == name {
                (
                    std::mem::take(&mut self.info.pending_heals),
                    std::mem::take(&mut self.info.size_reconciliation),
                )
            } else {
                (Vec::new(), HashMap::new())
            };
            *self = Self::default();
            self.info.name = name.to_string();
            self.info.pending_heals = pending_heals;
            self.info.size_reconciliation = size_reconciliation;
        }

        self.info.next_cycle = next_cycle;
        self.info.leader_epoch = leader_epoch;
        self.info.source = Some(source);
        self.info.scan_plan_digest = Some(scan_plan_digest);
        self.info.cache_key_format = DATA_USAGE_CACHE_KEY_FORMAT;
        self.info.snapshot_complete = false;
        self.info.scan_observation_recorded_this_turn = false;
        if reusable {
            DataUsageCachePrepareOutcome::Reused
        } else {
            DataUsageCachePrepareOutcome::Reset
        }
    }

    pub(crate) fn durable_scan_progress(&self) -> DataUsageDurableProgress {
        let mut listings = Vec::new();
        let mut compacted = Vec::new();
        for directory in &self.info.scan_directory_work {
            let (listing, aggregate) = directory.scheduling_progress(&self.info);
            listings.extend(listing);
            compacted.extend(aggregate);
        }
        // Cache readers can restore receipts in a different order from the producer.
        if self.info.scan_directory_work.len() > 1 {
            listings.sort_unstable_by(|left, right| left.parent.cmp(&right.parent));
            compacted.sort_unstable_by(|left, right| left.parent.cmp(&right.parent));
        }
        let mut dormant = HashMap::new();
        let mut maintenance_rewinds = HashMap::new();
        for (source, tree) in &self.info.scan_source_trees {
            if let Some(last) = tree.frontier(&self.info) {
                dormant.insert(source.clone(), last.to_owned());
                let rewinds = tree.maintenance_revisit().rewinds();
                if rewinds > 0 {
                    maintenance_rewinds.insert(source.clone(), rewinds);
                }
            }
        }
        let rewinds = self.info.scan_maintenance_revisit.rewinds();
        if rewinds > 0
            && let Some(source) = &self.info.scan_directory_source
        {
            maintenance_rewinds.insert(source.clone(), rewinds);
        }
        DataUsageDurableProgress {
            bucket: self.info.name.clone(),
            source: self.info.source,
            identity: self.info.scan_identity,
            started_plan: self.info.scan_progress.map(|progress| progress.started_plan),
            frontier: self.validated_scan_frontier().map(str::to_owned),
            dormant,
            active_source: self.info.scan_directory_source.clone(),
            maintenance_rewinds,
            listings,
            compacted,
            raw: self
                .info
                .scan_raw_enumeration_page_index
                .iter()
                .chain(&self.info.scan_raw_enumeration_path_page_indexes)
                .filter_map(|index| index.durable_progress())
                .filter(|progress| path_is_in_bucket_scope(&self.info.name, &progress.parent))
                .map(|progress| (progress.parent.clone(), progress))
                .collect(),
        }
    }

    pub(crate) fn has_scan_position(&self) -> bool {
        !self.info.scan_directory_work.is_empty()
            || self.info.scan_resume_after.is_some()
            || self.info.scan_checkpoint.is_some()
            || self.info.scan_raw_enumeration_cursor.is_some()
            || self.info.scan_raw_enumeration_page_index.is_some()
            || self.info.scan_coverage_receipt.is_some()
    }

    /// Resume and reuse under one plan; fixtures that model a single digest.
    #[cfg(test)]
    pub(crate) fn prepare_bucket_checkpoint(
        &mut self,
        name: &str,
        next_cycle: u64,
        leader_epoch: u64,
        source: DataUsageCacheSource,
        scan_plan_digest: DataUsageScanPlanDigest,
        identity: DataUsageScanIdentity,
    ) -> DataUsageCachePrepareOutcome {
        self.prepare_bucket_checkpoint_with_coverage(
            name,
            next_cycle,
            leader_epoch,
            source,
            scan_plan_digest,
            scan_plan_digest,
            identity,
        )
    }

    /// `scan_plan_digest` is the reuse plan a complete cache is current under;
    /// `checkpoint_plan_digest` is the coverage plan a sweep is started and
    /// resumed under (`scanner_activity_coverage_digest`). The two differ by
    /// the inputs that force a new walk without changing the namespace a
    /// walk traverses, so a coordinator restart invalidates finished results
    /// but not a sweep in progress.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn prepare_bucket_checkpoint_with_coverage(
        &mut self,
        name: &str,
        next_cycle: u64,
        leader_epoch: u64,
        source: DataUsageCacheSource,
        scan_plan_digest: DataUsageScanPlanDigest,
        checkpoint_plan_digest: DataUsageScanPlanDigest,
        identity: DataUsageScanIdentity,
    ) -> DataUsageCachePrepareOutcome {
        if self.info.next_cycle > next_cycle {
            return DataUsageCachePrepareOutcome::RejectedNewerCycle;
        }
        if self.info.leader_epoch > leader_epoch {
            return DataUsageCachePrepareOutcome::RejectedNewerLeader;
        }
        let previous_cycle = self.info.next_cycle;
        let previous_leader_epoch = self.info.leader_epoch;
        let retained_observations = std::mem::take(&mut self.info.scan_bucket_observations)
            .into_iter()
            .filter(|(bucket, observation)| bucket == name && observation.matches(source, identity))
            .collect();
        // The durable cursor is scoped to the bucket and its layout. The
        // local publication epoch still fences writes, but can change on restart.
        let saved_identity = self.info.scan_identity;
        let checkpoint_identity_matches =
            saved_identity.is_some_and(|saved| saved.is_valid() && saved.same_checkpoint_scope(&identity));
        let frontier_receipt = checkpoint_identity_matches
            .then(|| self.validated_scan_frontier_receipt())
            .flatten()
            .map(|(path, digest)| (clone_cache_value(path), digest));
        let bare_cursor = self.validated_bare_scan_cursor().is_some();
        let valid_cursor = frontier_receipt.is_some() || bare_cursor;
        let cross_epoch_checkpoint = self.info.leader_epoch < leader_epoch
            && checkpoint_identity_matches
            && (valid_cursor || self.has_validated_directory_position());
        let reusable = identity.is_valid()
            && name != DATA_USAGE_ROOT
            && self.info.name == name
            && self.info.source == Some(source)
            && (self.info.leader_epoch == leader_epoch || cross_epoch_checkpoint)
            && self.info.cache_key_format == DATA_USAGE_CACHE_KEY_FORMAT
            && checkpoint_identity_matches
            && self.info.tier_registry_generation == Some(identity.tier_registry_generation)
            && (self.cache.is_empty() || self.checked_flatten_complete_scope(name).is_some());
        if reusable
            && saved_identity == Some(identity)
            && self.info.snapshot_complete
            && self.info.scan_progress.is_none()
            && !self.has_scan_position()
            && self.info.scan_plan_digest == Some(scan_plan_digest)
        {
            return self.prepare_for_scan(name, next_cycle, leader_epoch, source, scan_plan_digest, true);
        }
        if reusable && (valid_cursor || self.has_validated_directory_position()) {
            let reason = if self.info.scan_progress.is_some_and(|progress| {
                progress.started_plan != progress.requested_plan || progress.started_plan != checkpoint_plan_digest
            }) {
                "plan_changed"
            } else if bare_cursor {
                "cursor_without_receipt"
            } else if cross_epoch_checkpoint || saved_identity != Some(identity) {
                "cross_epoch"
            } else {
                "same_epoch"
            };
            counter!("rustfs_scanner_checkpoint_decisions_total", "decision" => "adopted", "reason" => reason).increment(1);
        }
        if !reusable {
            if self.has_scan_position() {
                let reason = if name == DATA_USAGE_ROOT {
                    "invalid_bucket_scope"
                } else if !identity.is_valid() {
                    "invalid_identity"
                } else if self.info.name != name {
                    "bucket_mismatch"
                } else if self.info.source != Some(source) {
                    "source_mismatch"
                } else if self.info.cache_key_format != DATA_USAGE_CACHE_KEY_FORMAT {
                    "key_format_mismatch"
                } else if self.info.tier_registry_generation != Some(identity.tier_registry_generation) {
                    "tier_generation_mismatch"
                } else if !checkpoint_identity_matches {
                    "identity_mismatch"
                } else if self.info.leader_epoch != leader_epoch && !cross_epoch_checkpoint {
                    "unvalidated_handoff"
                } else if !valid_cursor && !self.has_validated_directory_position() {
                    "invalid_cursor"
                } else {
                    "incomplete_cache_scope"
                };
                counter!(
                    "rustfs_scanner_checkpoint_decisions_total",
                    "decision" => "reset",
                    "reason" => reason
                )
                .increment(1);
                warn!(
                    target: "rustfs::scanner::data_usage",
                    event = EVENT_SCANNER_CACHE_LOAD_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_CACHE,
                    state = "checkpoint_reset",
                    bucket = %name,
                    reason,
                    "Scanner bucket checkpoint cannot be adopted"
                );
            }
            let keep_debts = self.info.name == name
                && self
                    .info
                    .scan_identity
                    .is_none_or(|previous| previous.bucket_incarnation == identity.bucket_incarnation);
            let (pending_heals, size_reconciliation) = if keep_debts {
                (
                    std::mem::take(&mut self.info.pending_heals),
                    std::mem::take(&mut self.info.size_reconciliation),
                )
            } else {
                (Vec::new(), HashMap::new())
            };
            *self = Self::default();
            self.info.pending_heals = pending_heals;
            self.info.size_reconciliation = size_reconciliation;
        }
        if self.validated_raw_enumeration_cursor().is_none() {
            self.info.scan_raw_enumeration_cursor = None;
        }
        self.info.scan_bucket_observations = retained_observations;
        self.info.scan_bucket_value_origins.clear();
        if self.validated_raw_enumeration_page_index().is_none() {
            self.info.scan_raw_enumeration_page_index = None;
            self.info.scan_raw_enumeration_path_page_indexes.clear();
        }
        let path_indexes = std::mem::take(&mut self.info.scan_raw_enumeration_path_page_indexes);
        self.info.scan_raw_enumeration_path_page_indexes = path_indexes
            .into_iter()
            .take(MAX_DATA_USAGE_CACHE_DEPTH)
            .filter(|index| self.raw_enumeration_page_index_is_valid(index))
            .collect();
        let directory_work = std::mem::take(&mut self.info.scan_directory_work);
        self.info.scan_directory_work = directory_work.into_iter().filter(|d| d.is_bound_to(&self.info)).collect();
        let cursor_is_valid = !self.has_scan_position()
            || !self.info.scan_directory_work.is_empty()
            || self.info.scan_raw_enumeration_cursor.is_some()
            || self.info.scan_raw_enumeration_page_index.is_some()
            || (reusable && valid_cursor);
        if !cursor_is_valid {
            self.info.scan_progress = None;
        }
        self.info.name = name.to_owned();
        self.info.next_cycle = next_cycle;
        self.info.leader_epoch = leader_epoch;
        self.info.source = Some(source);
        self.info.cache_key_format = DATA_USAGE_CACHE_KEY_FORMAT;
        self.info.tier_registry_generation = Some(identity.tier_registry_generation);
        self.info.scan_identity = Some(identity);
        self.info.snapshot_complete = false;
        self.info.scan_observation_recorded_this_turn = false;
        if reusable && let Some((frontier, digest)) = frontier_receipt {
            if saved_identity != Some(identity) {
                if self.seal_scan_frontier(Some(&frontier)).is_err() {
                    self.info.scan_progress = None;
                }
            } else if cross_epoch_checkpoint && let Some(receipt) = self.info.scan_coverage_receipt.as_mut() {
                receipt.digest = digest;
            }
        }
        // A sweep without a durable position restarts from the first entry,
        // so it observes nothing under the plan that finished the previous
        // sweep. Keeping that plan would mark every sweep of a bucket written
        // between cycles as mixed, and the bucket could never certify.
        let has_position = self.has_scan_position();
        if let Some(progress) = &mut self.info.scan_progress
            && has_position
        {
            // Once a resumed sweep becomes mixed, a later cycle returning to
            // the starting plan digest (for example, re-acquiring a usage
            // watch after a mutated cycle fell back to a dirty-generation
            // plan) must keep the sweep mixed so persisted mixed directory
            // checkpoints remain adoptable and EOF cannot certify an
            // unverified span.
            if progress.started_plan == progress.requested_plan || checkpoint_plan_digest != progress.started_plan {
                progress.requested_plan = checkpoint_plan_digest;
            }
        } else {
            self.info.scan_progress = Some(DataUsageScanProgress {
                started_plan: checkpoint_plan_digest,
                requested_plan: checkpoint_plan_digest,
            });
            self.info.scan_mutation_origin = None;
            self.info.scan_maintenance_revisit = MaintenanceRevisit::default();
            self.info.scan_resume_after = None;
            self.info.scan_checkpoint = None;
            self.info.scan_raw_enumeration_cursor = None;
            self.info.scan_raw_enumeration_page_index = None;
            self.info.scan_raw_enumeration_path_page_indexes.clear();
            self.info.scan_directory_work.clear();
            self.info.scan_directory_source = None;
            self.info.scan_source_trees.clear();
            self.info.scan_coverage_receipt = None;
            self.info.scan_coverage_measured_at = None;
        }
        // Old readers do not understand coverage sweeps. An absent plan makes
        // their existing prepare path rebuild instead of promoting mixed data.
        self.info.scan_plan_digest = None;
        debug!(
            target: "rustfs::scanner::data_usage",
            event = EVENT_SCANNER_CACHE_LOAD_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_CACHE,
            state = "bucket_checkpoint_prepared",
            bucket = %name,
            pool = source.pool_index,
            set = source.set_index,
            cycle = next_cycle,
            leader_epoch,
            previous_cycle,
            previous_leader_epoch,
            resume_position = self.has_scan_position(),
            mixed_coverage = self.info.scan_progress.is_some_and(|progress| progress.started_plan != progress.requested_plan),
            "Scanner bucket checkpoint prepared for a coverage sweep"
        );
        if reusable {
            DataUsageCachePrepareOutcome::Reused
        } else {
            DataUsageCachePrepareOutcome::Reset
        }
    }

    fn coverage_prefix_digest(&self, through: &str) -> Result<[u8; 32], serde_json::Error> {
        self.coverage_prefix_digest_with_epoch(through, None, 3)
    }

    fn v2_coverage_prefix_digest(&self, through: &str) -> Result<[u8; 32], serde_json::Error> {
        self.coverage_prefix_digest_with_epoch(through, None, 2)
    }

    fn legacy_coverage_prefix_digest(&self, through: &str) -> Result<[u8; 32], serde_json::Error> {
        self.coverage_prefix_digest_with_epoch(through, Some(self.info.leader_epoch), 0)
    }

    fn coverage_prefix_digest_with_epoch(
        &self,
        through: &str,
        legacy_leader_epoch: Option<u64>,
        domain_version: u8,
    ) -> Result<[u8; 32], serde_json::Error> {
        let mut writer = CheckpointDigestWriter(Sha256::new());
        if let Some(leader_epoch) = legacy_leader_epoch {
            // Keep the old tuple available for one-way migration of caches
            // written before leader handoff recovery was introduced.
            serde_json::to_writer(
                &mut writer,
                &(
                    &self.info.name,
                    self.info.scan_identity,
                    self.info.source,
                    leader_epoch,
                    self.info.cache_key_format,
                    self.info.scan_progress.map(|progress| progress.started_plan),
                    through,
                ),
            )?;
        } else {
            // The receipt must survive a scanner leader handoff.  The bucket
            // identity and publication epoch below fence the namespace; the
            // process-local leader epoch is intentionally excluded because it
            // changes during a safe handoff.  The domain version also keeps
            // old epoch-bound receipts from colliding with this digest.
            // Domain 3 permits object-health debt behind the frontier. Older
            // readers must reject it because they skip covered failures.
            serde_json::to_writer(
                &mut writer,
                &(
                    domain_version,
                    &self.info.name,
                    self.info.scan_identity,
                    self.info.source,
                    self.info.cache_key_format,
                    self.info.scan_progress.map(|progress| progress.started_plan),
                    through,
                ),
            )?;
        }
        let mut prefix = self
            .cache
            .iter()
            .filter(|(key, _)| {
                // Sign exactly the subtrees the reader can reuse, including
                // descendants whose raw path order differs from traversal order.
                if legacy_leader_epoch.is_none() && domain_version >= 3 {
                    return scan_frontier_covers_path(key, through);
                }
                let ancestor = through
                    .strip_prefix(key.as_str())
                    .is_some_and(|suffix| suffix.starts_with('/'));
                let descendant = key.strip_prefix(through).is_some_and(|suffix| suffix.starts_with('/'));
                (key.as_str() <= through && !ancestor) || descendant
            })
            .collect::<Vec<_>>();
        prefix.sort_unstable_by_key(|(key, _)| *key);
        for (key, entry) in prefix {
            let mut value = serde_json::to_value(entry)?;
            value.sort_all_objects();
            if let Some(children) = value.get_mut("children").and_then(serde_json::Value::as_array_mut) {
                children.sort_unstable_by(|left, right| left.as_str().cmp(&right.as_str()));
            }
            serde_json::to_writer(&mut writer, &(key, value))?;
        }
        Ok(writer.0.finalize().into())
    }

    pub(crate) fn validated_scan_frontier(&self) -> Option<&str> {
        self.validated_scan_frontier_receipt().map(|(frontier, _)| frontier)
    }

    /// Verify the saved frontier and return the digest to retain at handoff.
    fn validated_scan_frontier_receipt(&self) -> Option<(&str, [u8; 32])> {
        let receipt = self.info.scan_coverage_receipt.as_ref()?;
        let checkpoint = self.info.scan_checkpoint.as_ref()?;
        let through = receipt.through.as_str();
        if self.info.scan_progress.is_none()
            || self.info.scan_identity.is_none_or(|identity| !identity.is_valid())
            || self.info.source.is_none()
            || through.len() > 16 * 1024
            || checkpoint.version != DATA_USAGE_SCAN_CHECKPOINT_VERSION
            || checkpoint.resume_after != through
            || self.info.scan_resume_after.as_deref() != Some(through)
            || through
                .strip_prefix(&self.info.name)
                .is_none_or(|suffix| !suffix.starts_with('/'))
            || self.find(through).is_none()
        {
            return None;
        }
        let current = self.coverage_prefix_digest(through).ok();
        // If a legacy proof validates but cannot be migrated, retain its bytes.
        (current == Some(receipt.digest)
            || self.v2_coverage_prefix_digest(through).ok() == Some(receipt.digest)
            || self.legacy_coverage_prefix_digest(through).ok() == Some(receipt.digest))
        .then_some((through, current.unwrap_or(receipt.digest)))
    }

    /// A legacy cursor can preserve a scheduling position. Only a validated
    /// coverage receipt can authorize skipping a prefix.
    pub(crate) fn validated_bare_scan_cursor(&self) -> Option<&str> {
        let cursor = self.info.scan_resume_after.as_deref()?;
        (self.info.scan_coverage_receipt.is_none()
            && self.info.scan_progress.is_some()
            && self.info.scan_identity.is_some_and(|identity| identity.is_valid())
            && self.info.source.is_some()
            && self.info.name != DATA_USAGE_ROOT
            && cursor.len() <= DATA_USAGE_SCAN_CURSOR_MAX_BYTES
            && !cursor.is_empty()
            && path_is_in_bucket_scope(&self.info.name, cursor)
            && self.find(cursor).is_some()
            && self.info.scan_checkpoint.as_ref().is_none_or(|checkpoint| {
                checkpoint.version == DATA_USAGE_SCAN_CHECKPOINT_VERSION && checkpoint.resume_after == cursor
            }))
        .then_some(cursor)
    }

    pub(crate) fn has_validated_directory_position(&self) -> bool {
        self.validated_bare_scan_cursor().is_some()
            || self.validated_raw_enumeration_cursor().is_some()
            || self.validated_raw_enumeration_page_index().is_some()
            || self
                .info
                .scan_directory_work
                .iter()
                .any(|receipt| receipt.is_bound_to(&self.info))
    }

    pub(crate) fn validated_raw_enumeration_cursor(&self) -> Option<&DataUsageRawEnumerationCursor> {
        let cursor = self.info.scan_raw_enumeration_cursor.as_ref()?;
        (self.info.scan_progress.is_some()
            && self.info.scan_identity.is_some_and(|identity| identity.is_valid())
            && self.info.source.is_some()
            && cursor.is_valid_for_bucket(&self.info.name))
        .then_some(cursor)
    }

    pub(crate) fn validated_raw_enumeration_page_index(&self) -> Option<&RawEnumerationPageIndex> {
        self.info
            .scan_raw_enumeration_page_index
            .as_ref()
            .filter(|index| self.raw_enumeration_page_index_is_valid(index))
    }

    /// The live writer validates the pages while building its membership table.
    pub(crate) fn raw_enumeration_page_index_for_parent(&self, parent: &str) -> Option<&RawEnumerationPageIndex> {
        self.info
            .scan_raw_enumeration_page_index
            .iter()
            .chain(&self.info.scan_raw_enumeration_path_page_indexes)
            .find(|index| index.parent() == Some(parent) && self.raw_enumeration_owner_matches(index))
    }

    fn raw_enumeration_owner_matches(&self, index: &RawEnumerationPageIndex) -> bool {
        self.info.scan_progress.is_some()
            && self.info.scan_identity.is_some_and(|identity| identity.is_valid())
            && self.info.source.is_some()
            && index
                .parent()
                .is_some_and(|parent| path_is_in_bucket_scope(&self.info.name, parent))
    }

    fn raw_enumeration_page_index_is_valid(&self, index: &RawEnumerationPageIndex) -> bool {
        self.raw_enumeration_owner_matches(index) && index.is_valid_for_restore()
    }

    /// Seal only the frontier supplied by completed traversal, never a restored cursor.
    pub(crate) fn seal_scan_frontier(&mut self, frontier: Option<&str>) -> Result<(), serde_json::Error> {
        if self.info.scan_progress.is_none() {
            self.info.scan_coverage_receipt = None;
            self.info.scan_coverage_measured_at = None;
            return Ok(());
        }
        let frontier = frontier.filter(|path| path.len() <= 16 * 1024 && self.find(path).is_some());
        let measured_at = frontier.and_then(|through| {
            if self
                .info
                .scan_coverage_receipt
                .as_ref()
                .is_some_and(|previous| previous.through == through)
            {
                self.info.scan_coverage_measured_at
            } else {
                scan_measurement_time_millis(SystemTime::now())
            }
        });
        self.info.scan_coverage_receipt = match frontier {
            Some(through) => Some(DataUsageScanCoverageReceipt {
                through: clone_cache_value(through),
                digest: self.coverage_prefix_digest(through)?,
            }),
            None => None,
        };
        self.info.scan_coverage_measured_at = measured_at;
        self.info.scan_resume_after = frontier.map(clone_cache_value);
        let reason = self
            .info
            .scan_checkpoint
            .as_ref()
            .map_or(DataUsageScanCheckpointReason::Unknown, |checkpoint| checkpoint.reason);
        self.info.scan_checkpoint = frontier.map(|through| DataUsageScanCheckpoint::new(clone_cache_value(through), reason));
        Ok(())
    }

    /// Record only a fully traversed, healthy mixed sweep. Persistence callers
    /// save this companion together with terminal cursor cleanup and retry debt.
    pub(crate) fn record_completed_bucket_observation(&mut self) {
        let (Some(source), Some(identity), Some(progress), Some(completed_at)) =
            (self.info.source, self.info.scan_identity, self.info.scan_progress, self.info.last_update)
        else {
            return;
        };
        if !identity.is_valid() || progress.started_plan == progress.requested_plan {
            return;
        }
        let Some(mut entry) = self.checked_flatten_complete_scope(&self.info.name) else {
            return;
        };
        if entry.failed_objects != 0 || !self.info.failed_objects.is_empty() || !self.info.size_reconciliation.is_empty() {
            return;
        }
        entry.children.clear();
        self.info.scan_bucket_observations.insert(
            self.info.name.clone(),
            DataUsageBucketObservation {
                version: 1,
                source,
                identity,
                started_plan: progress.started_plan,
                requested_plan: progress.requested_plan,
                completed_epoch: self.info.leader_epoch,
                completed_cycle: self.info.next_cycle,
                completed_at,
                entry,
            },
        );
        self.info.scan_observation_recorded_this_turn = true;
    }

    pub(crate) fn completed_bucket_observation(&self) -> Option<&DataUsageBucketObservation> {
        let observation = self.info.scan_bucket_observations.get(&self.info.name)?;
        (observation.matches(self.info.source?, self.info.scan_identity?)
            && observation.completed_epoch <= self.info.leader_epoch
            && observation.completed_cycle <= self.info.next_cycle)
            .then_some(observation)
    }

    fn ensure_cache_save_metrics_registered() {
        CACHE_SAVE_METRICS_ONCE.call_once(|| {
            describe_counter!(
                METRIC_CACHE_SAVE_ATTEMPT_TOTAL,
                "Total scanner data usage cache save attempts by result and cache type."
            );
            describe_counter!(
                METRIC_CACHE_SAVE_TIMEOUT_TOTAL,
                "Total scanner data usage cache save timeouts by cache type."
            );
            describe_counter!(
                METRIC_CACHE_SAVE_RETRY_TOTAL,
                "Total scanner data usage cache save retries by cache type."
            );
            describe_counter!(
                METRIC_CACHE_SAVE_PAYLOAD_BYTES_TOTAL,
                metrics::Unit::Bytes,
                "Payload bytes submitted to scanner cache saves, including failed attempts, by cache type."
            );
            describe_histogram!(
                METRIC_CACHE_SAVE_DURATION_SECONDS,
                "Duration of scanner data usage cache save attempts in seconds."
            );
        });
    }

    fn cache_path_type(path: &str) -> &'static str {
        if path.ends_with(".bkp") { "backup" } else { "main" }
    }

    pub fn replace(&mut self, path: &str, parent: &str, e: DataUsageEntry) {
        let hash = hash_path(path);
        self.cache.insert(clone_cache_value(&hash.0), e);
        if !parent.is_empty() {
            let parent_hash = hash_path(parent);
            self.cache
                .entry(clone_cache_value(&parent_hash.0))
                .or_default()
                .add_child(&hash);
        }
    }

    pub fn replace_hashed(&mut self, hash: &DataUsageHash, parent: &Option<DataUsageHash>, e: &DataUsageEntry) {
        self.cache.insert(clone_cache_value(&hash.0), clone_cache_value(e));
        if let Some(parent) = parent {
            self.cache.entry(clone_cache_value(&parent.0)).or_default().add_child(hash);
        }
    }

    pub fn find(&self, path: &str) -> Option<&DataUsageEntry> {
        self.cache.get(&clone_cache_value(&hash_path(path).0))
    }

    pub fn find_children_copy(&self, h: &DataUsageHash) -> DataUsageHashMap {
        self.cache
            .get(&h.0)
            .map(|entry| clone_cache_value(&entry.children))
            .unwrap_or_default()
    }

    pub fn flatten(&self, root: &DataUsageEntry) -> DataUsageEntry {
        let mut visited = HashSet::new();
        self.flatten_with_guard(root, &mut visited, 0)
    }

    pub(crate) fn checked_flatten(&self, path: &str) -> Option<DataUsageEntry> {
        self.checked_flatten_inner(path).map(|(entry, _)| entry)
    }

    pub(crate) fn checked_flatten_complete(&self, path: &str) -> Option<DataUsageEntry> {
        self.checked_flatten_inner(path)
            .filter(|(_, visited)| *visited == self.cache.len())
            .map(|(entry, _)| entry)
    }

    pub(crate) fn checked_flatten_complete_scope(&self, path: &str) -> Option<DataUsageEntry> {
        if path == DATA_USAGE_ROOT {
            return self.checked_flatten_complete(path);
        }
        let (entry, visited) = self.checked_flatten_inner(path)?;
        let root_parent_only = {
            let path_key = clone_cache_value(&hash_path(path).0);
            self.cache
                .get(DATA_USAGE_ROOT)
                .is_some_and(|root| root_is_parent_only(root, &path_key))
        };
        let expected_entries = self.cache.len().saturating_sub(usize::from(root_parent_only));
        (visited == expected_entries).then_some(entry)
    }

    pub(crate) fn has_complete_root_inventory(&self, bucket_keys: &HashSet<String>) -> bool {
        let Some(root) = self.find(DATA_USAGE_ROOT) else {
            return false;
        };
        // Set roots only connect bucket entries. Scalar data at the root, an
        // extra bucket, or an orphan must not disappear during bucket folding.
        root.children.len() == bucket_keys.len()
            && bucket_keys.iter().all(|key| root.children.contains(key))
            && root.size == 0
            && root.objects == 0
            && root.versions == 0
            && root.delete_markers == 0
            && root.failed_objects == 0
            && !root.compacted
            && root.obj_sizes.is_empty()
            && root.obj_versions.is_empty()
            && root.replication_stats.is_none()
            && root.all_tier_stats.is_none()
            && root.unknown_tier_stats.is_none()
            && root.tier_accounting_proof.is_none()
            && self.checked_flatten_complete(DATA_USAGE_ROOT).is_some()
    }

    fn checked_flatten_inner(&self, path: &str) -> Option<(DataUsageEntry, usize)> {
        let root_key = clone_cache_value(&hash_path(path).0);
        let (root_key, root) = self.cache.get_key_value(&root_key)?;
        if root.compacted && !root.children.is_empty() {
            return None;
        }
        let mut visited = HashSet::from([root_key.as_str()]);
        let mut pending = root.children.iter().map(|child| (child.as_str(), 1usize)).collect::<Vec<_>>();
        let mut flattened = DataUsageEntry::default();
        if !flattened.checked_merge(root) {
            return None;
        }
        flattened.compacted = root.compacted;

        while let Some((key, depth)) = pending.pop() {
            if depth > MAX_DATA_USAGE_CACHE_DEPTH || !visited.insert(key) {
                return None;
            }
            let entry = self.cache.get(key)?;
            if (entry.compacted || depth == MAX_DATA_USAGE_CACHE_DEPTH) && !entry.children.is_empty() {
                return None;
            }
            pending.extend(entry.children.iter().map(|child| (child.as_str(), depth + 1)));

            if !flattened.checked_merge(entry) {
                return None;
            }
        }

        Some((flattened, visited.len()))
    }

    fn flatten_with_guard<'a>(
        &'a self,
        root: &'a DataUsageEntry,
        visited: &mut HashSet<&'a str>,
        depth: usize,
    ) -> DataUsageEntry {
        // A summary never owns child links. Cloning and clearing the set
        // retains its allocation in every completed subtree and update.
        let mut flat = DataUsageEntry {
            children: HashSet::new(),
            size: root.size,
            objects: root.objects,
            versions: root.versions,
            delete_markers: root.delete_markers,
            obj_sizes: root.obj_sizes.clone(),
            obj_versions: root.obj_versions.clone(),
            replication_stats: root.replication_stats.clone(),
            compacted: root.compacted,
            failed_objects: root.failed_objects,
            all_tier_stats: root.all_tier_stats.clone(),
            unknown_tier_stats: root.unknown_tier_stats.clone(),
            tier_accounting_proof: root.tier_accounting_proof,
        };
        if depth >= MAX_DATA_USAGE_CACHE_DEPTH {
            return flat;
        }

        for id in &root.children {
            if !visited.insert(id.as_str()) {
                continue;
            }
            if let Some(e) = self.cache.get(id) {
                if e.children.is_empty() {
                    flat.merge(e);
                } else {
                    flat.merge(&self.flatten_with_guard(e, visited, depth + 1));
                }
            }
        }
        flat
    }

    pub fn copy_with_children(&mut self, src: &DataUsageCache, hash: &DataUsageHash, parent: &Option<DataUsageHash>) {
        let mut visited = HashSet::new();
        self.copy_with_children_guard(src, hash, parent, &mut visited, 0);
    }

    fn copy_with_children_guard(
        &mut self,
        src: &DataUsageCache,
        hash: &DataUsageHash,
        parent: &Option<DataUsageHash>,
        visited: &mut HashSet<String>,
        depth: usize,
    ) {
        if !visited.insert(clone_cache_value(&hash.0)) {
            return;
        }

        if let Some(e) = src.cache.get(&clone_cache_value(&hash.0)) {
            self.cache.insert(clone_cache_value(&hash.0), clone_cache_value(e));
            if depth < MAX_DATA_USAGE_CACHE_DEPTH {
                for ch in e.children.iter() {
                    if *ch == clone_cache_value(&hash.0) {
                        continue;
                    }
                    self.copy_with_children_guard(
                        src,
                        &DataUsageHash(clone_cache_value(ch)),
                        &Some(clone_cache_value(hash)),
                        visited,
                        depth + 1,
                    );
                }
            }
            if let Some(parent) = parent {
                self.cache.entry(clone_cache_value(&parent.0)).or_default().add_child(hash);
            }
        }
    }

    pub fn delete_recursive(&mut self, hash: &DataUsageHash) {
        self.delete_recursive_guard(&hash.0, 0);
    }

    fn delete_recursive_guard(&mut self, path: &str, depth: usize) {
        // Removal transfers child ownership and makes cyclic/shared references
        // no-ops, without cloning paths or maintaining a second visited set.
        let Some(children) = self.cache.remove(path).map(|entry| entry.children) else {
            return;
        };
        if depth >= MAX_DATA_USAGE_CACHE_DEPTH {
            return;
        }
        for child in children {
            self.delete_recursive_guard(&child, depth + 1);
        }
    }

    pub fn size_recursive(&self, path: &str) -> Option<DataUsageEntry> {
        match self.cache.get_key_value(&hash_path(path).key()) {
            Some((key, root)) => {
                if root.children.is_empty() {
                    return Some(clone_cache_value(root));
                }
                let mut visited = HashSet::new();
                visited.insert(key.as_str());
                let mut flat = self.flatten_with_guard(root, &mut visited, 0);
                if flat.replication_stats.as_ref().is_some_and(|stats| stats.is_empty()) {
                    flat.replication_stats = None;
                }
                Some(flat)
            }
            None => None,
        }
    }

    pub fn search_parent(&self, hash: &DataUsageHash) -> Option<DataUsageHash> {
        let want = clone_cache_value(&hash.0);
        if let Some(last_index) = want.rfind('/')
            && let Some(v) = self.find(&want[0..last_index])
            && v.children.contains(&want)
        {
            return Some(hash_path(&want[0..last_index]));
        }

        for (k, v) in self.cache.iter() {
            if v.children.contains(&want) {
                return Some(DataUsageHash(clone_cache_value(k)));
            }
        }
        None
    }

    pub fn is_compacted(&self, hash: &DataUsageHash) -> bool {
        self.cache.get(&clone_cache_value(&hash.0)).is_some_and(|due| due.compacted)
    }

    pub fn force_compact(&mut self, limit: usize) {
        if self.cache.len() < limit {
            return;
        }
        let top = clone_cache_value(&hash_path(&self.info.name).0);
        let Some(top_e) = self.find(&top).map(clone_cache_value) else {
            return;
        };

        // Wide bucket roots previously only flattened above a hardcoded 250k
        // fanout, so caches with 10k–250k direct children (common with many
        // top-level prefixes) never shrank and retained one entry per prefix
        // after #8971's non-root compaction. Honor `limit` here so completed
        // sweeps and emergency compaction actually bound root fanout (#8961).
        if top_e.children.len() > limit {
            self.reduce_children_of(&hash_path(&self.info.name), limit, true);
        }
        if self.cache.len() <= limit {
            return;
        }

        let mut found = HashSet::new();
        found.insert(top);
        mark(self, &top_e, &mut found);
        self.cache.retain(|k, _| found.contains(k));
    }

    pub fn reduce_children_of(&mut self, path: &DataUsageHash, limit: usize, compact_self: bool) {
        let Some(e) = self.cache.get(&path.0) else {
            return;
        };

        if e.compacted {
            return;
        }

        if e.children.len() > limit && compact_self {
            let mut flat = self.size_recursive(&clone_cache_value(&path.0)).unwrap_or_default();
            flat.compacted = true;
            self.delete_recursive(path);
            self.replace_hashed(path, &None, &flat);
            return;
        }

        let total = self.total_children_rec(&clone_cache_value(&path.0));
        if total < limit {
            return;
        }

        let mut candidates = Vec::new();
        let mut remove = total - limit;
        add(self, path, &mut candidates);
        candidates.sort_by_key(|a| a.objects);

        let mut candidate_index = 0;
        while remove > 0 && candidate_index < candidates.len() {
            let e = &candidates[candidate_index];
            let candidate = clone_cache_value(&e.path);
            if candidate == *path && !compact_self {
                break;
            }
            let removing = self.total_children_rec(&clone_cache_value(&candidate.0));
            let mut flat = match self.size_recursive(&clone_cache_value(&candidate.0)) {
                Some(flat) => flat,
                None => {
                    candidate_index += 1;
                    continue;
                }
            };

            flat.compacted = true;
            self.delete_recursive(&candidate);
            self.replace_hashed(&candidate, &None, &flat);

            remove = remove.saturating_sub(removing);
            candidate_index += 1;
        }
    }

    pub fn total_children_rec(&self, path: &str) -> usize {
        let root = hash_path(path);
        let mut visited = HashSet::new();
        visited.insert(root.0.as_str());
        self.total_children_rec_guard(path, &mut visited, 0)
    }

    fn total_children_rec_guard<'a>(&'a self, path: &str, visited: &mut HashSet<&'a str>, depth: usize) -> usize {
        let Some(root) = self.find(path) else {
            return 0;
        };
        if root.children.is_empty() || depth >= MAX_DATA_USAGE_CACHE_DEPTH {
            return 0;
        }

        let mut n = 0;
        for ch in root.children.iter() {
            if visited.insert(ch.as_str()) {
                n += 1 + self.total_children_rec_guard(ch, visited, depth + 1);
            }
        }
        n
    }

    pub fn merge(&mut self, o: &DataUsageCache) {
        let Some(mut existing_root) = self.root() else {
            if o.root().is_none() {
                return;
            }
            *self = clone_cache_value(o);
            return;
        };

        let Some(other_root) = o.root() else {
            return;
        };

        if o.info.last_update > self.info.last_update {
            self.info.last_update = o.info.last_update;
        }

        existing_root.merge(&other_root);
        self.cache
            .insert(clone_cache_value(&hash_path(&self.info.name).0), existing_root);

        let root_hash = self.root_hash();
        for key in other_root.children.iter() {
            let Some(entry) = o.cache.get(key) else {
                continue;
            };
            let flat = o.flatten(entry);
            if let Some(existing) = self.cache.get_mut(key) {
                existing.merge(&flat);
            } else {
                self.replace_hashed(&DataUsageHash(clone_cache_value(key)), &Some(clone_cache_value(&root_hash)), &flat);
            }
        }
    }

    pub fn root_hash(&self) -> DataUsageHash {
        hash_path(&self.info.name)
    }

    pub fn root(&self) -> Option<DataUsageEntry> {
        self.find(&self.info.name).map(clone_cache_value)
    }

    /// Convert cache to DataUsageInfo for a specific path
    pub fn dui(&self, path: &str, buckets: &[String]) -> DataUsageInfo {
        let e = match self.find(path) {
            Some(e) => e,
            None => return DataUsageInfo::default(),
        };
        let flat = self.flatten(e);

        let mut buckets_usage = HashMap::new();
        for bucket_name in buckets.iter() {
            let e = match self.find(bucket_name) {
                Some(e) => e,
                None => continue,
            };
            let flat = self.flatten(e);
            let mut bui = BucketUsageInfo {
                size: flat.size as u64,
                versions_count: flat.versions as u64,
                objects_count: flat.objects as u64,
                delete_markers_count: flat.delete_markers as u64,
                object_size_histogram: flat.obj_sizes.to_map(),
                object_versions_histogram: flat.obj_versions.to_map(),
                ..Default::default()
            };

            if let Some(rs) = &flat.replication_stats {
                bui.replica_size = rs.replica_size;
                bui.replica_count = rs.replica_count;

                for (arn, stat) in rs.targets.iter() {
                    bui.replication_info.insert(
                        clone_cache_value(arn),
                        BucketTargetUsageInfo {
                            replication_pending_size: stat.pending_size,
                            replicated_size: stat.replicated_size,
                            replication_failed_size: stat.failed_size,
                            replication_pending_count: stat.pending_count,
                            replication_failed_count: stat.failed_count,
                            replicated_count: stat.replicated_count,
                            ..Default::default()
                        },
                    );
                }
            }
            buckets_usage.insert(clone_cache_value(bucket_name), bui);
        }

        DataUsageInfo {
            last_update: self.info.last_update,
            objects_total_count: flat.objects as u64,
            versions_total_count: flat.versions as u64,
            delete_markers_total_count: flat.delete_markers as u64,
            objects_total_size: flat.size as u64,
            tier_stats: flat.all_tier_stats.filter(|tiers| !tiers.is_empty()),
            unknown_tier_stats: flat.unknown_tier_stats.filter(|stats| !stats.is_empty()),
            buckets_count: u64::try_from(buckets.len()).unwrap_or(u64::MAX),
            buckets_usage,
            ..Default::default()
        }
    }

    pub fn marshal_msg(&self) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        let mut buf = Vec::new();
        self.serialize(&mut rmp_serde::Serializer::new(&mut buf))?;
        Ok(buf)
    }

    pub fn unmarshal(buf: &[u8]) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let t: Self = rmp_serde::from_slice(buf)?;
        Ok(t)
    }
}

mod display_progress;
mod persistence;
#[cfg(feature = "fuzzing")]
pub(crate) use persistence::fuzz_usage_cache_pages;
mod source_tree;

#[derive(Default, Clone)]
struct Inner {
    objects: usize,
    path: DataUsageHash,
}

fn add(data_usage_cache: &DataUsageCache, path: &DataUsageHash, candidates: &mut Vec<Inner>) -> usize {
    let mut visited = HashSet::new();
    visited.insert(clone_cache_value(&path.0));
    add_with_guard(data_usage_cache, path, candidates, &mut visited, 0)
}

fn add_with_guard(
    data_usage_cache: &DataUsageCache,
    path: &DataUsageHash,
    candidates: &mut Vec<Inner>,
    visited: &mut HashSet<String>,
    depth: usize,
) -> usize {
    let e = match data_usage_cache.cache.get(&clone_cache_value(&path.0)) {
        Some(e) => e,
        None => return 0,
    };
    let mut objects = e.objects;
    if depth < MAX_DATA_USAGE_CACHE_DEPTH {
        for ch in e.children.iter() {
            if visited.insert(clone_cache_value(ch)) {
                objects +=
                    add_with_guard(data_usage_cache, &DataUsageHash(clone_cache_value(ch)), candidates, visited, depth + 1);
            }
        }
    }
    // Collect internal nodes (with children) as compaction candidates.
    // Leaf nodes have no children to remove, so compacting them is a no-op —
    // total_children_rec returns 0 for leaves, so `remove` would never decrement.
    if !e.children.is_empty() {
        candidates.push(Inner {
            objects,
            path: clone_cache_value(path),
        });
    }
    objects
}

fn mark(duc: &DataUsageCache, entry: &DataUsageEntry, found: &mut HashSet<String>) {
    mark_with_depth(duc, entry, found, 0);
}

fn mark_with_depth(duc: &DataUsageCache, entry: &DataUsageEntry, found: &mut HashSet<String>, depth: usize) {
    if depth >= MAX_DATA_USAGE_CACHE_DEPTH {
        return;
    }

    for k in entry.children.iter() {
        if !found.insert(clone_cache_value(k)) {
            continue;
        }
        if let Some(ch) = duc.cache.get(k) {
            mark_with_depth(duc, ch, found, depth + 1);
        }
    }
}

fn root_is_parent_only(root: &DataUsageEntry, child: &str) -> bool {
    root.children.len() == 1
        && root.children.contains(child)
        && root.size == 0
        && root.objects == 0
        && root.versions == 0
        && root.delete_markers == 0
        && root.replication_stats.is_none()
        && !root.compacted
        && root.failed_objects == 0
}

/// Trait for storage-specific operations on DataUsageCache
#[async_trait::async_trait]
pub trait DataUsageCacheStorage {
    /// Load data usage cache from backend storage
    async fn load(store: &dyn std::any::Any, name: &str) -> Result<Self, Box<dyn std::error::Error + Send + Sync>>
    where
        Self: Sized;

    /// Save data usage cache to backend storage
    async fn save(&self, name: &str) -> Result<(), Box<dyn std::error::Error + Send + Sync>>;
}

#[cfg(test)]
mod tests;
