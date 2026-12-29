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

use crate::last_minute::{AccElem, LastMinuteLatency};
use crate::scan_observation::{
    ScannerMetadataReadGuard, ScannerMetadataReadOutcome, ScannerScanObservation, ScannerScanObservationSnapshot,
};
use crate::usage_candidate::{
    ScannerUsageCandidateCount, ScannerUsageCandidateKind, ScannerUsageCandidateOutcome, USAGE_CANDIDATE_COUNTER_SLOTS,
};
use jiff::Timestamp;
use rustfs_heal_contracts::heal_channel::HealScanMode;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt::Display,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering},
    },
    time::{Duration, SystemTime},
};
use tokio::sync::RwLock;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IlmAction {
    NoneAction = 0,
    DeleteAction,
    DeleteVersionAction,
    TransitionAction,
    TransitionVersionAction,
    DeleteRestoredAction,
    DeleteRestoredVersionAction,
    DeleteAllVersionsAction,
    DelMarkerDeleteAllVersionsAction,
    ActionCount,
}

impl IlmAction {
    pub fn delete_restored(&self) -> bool {
        *self == Self::DeleteRestoredAction || *self == Self::DeleteRestoredVersionAction
    }

    pub fn delete_versioned(&self) -> bool {
        *self == Self::DeleteVersionAction || *self == Self::DeleteRestoredVersionAction
    }

    pub fn delete_all(&self) -> bool {
        *self == Self::DeleteAllVersionsAction || *self == Self::DelMarkerDeleteAllVersionsAction
    }

    pub fn delete(&self) -> bool {
        if self.delete_restored() {
            return true;
        }
        *self == Self::DeleteVersionAction
            || *self == Self::DeleteAction
            || *self == Self::DeleteAllVersionsAction
            || *self == Self::DelMarkerDeleteAllVersionsAction
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::NoneAction => "none",
            Self::DeleteAction => "delete",
            Self::DeleteVersionAction => "delete_version",
            Self::TransitionAction => "transition",
            Self::TransitionVersionAction => "transition_version",
            Self::DeleteRestoredAction => "delete_restored",
            Self::DeleteRestoredVersionAction => "delete_restored_version",
            Self::DeleteAllVersionsAction => "delete_all_versions",
            Self::DelMarkerDeleteAllVersionsAction => "del_marker_delete_all_versions",
            Self::ActionCount => "action_count",
        }
    }

    pub fn from_index(i: usize) -> Option<Self> {
        match i {
            0 => Some(Self::NoneAction),
            1 => Some(Self::DeleteAction),
            2 => Some(Self::DeleteVersionAction),
            3 => Some(Self::TransitionAction),
            4 => Some(Self::TransitionVersionAction),
            5 => Some(Self::DeleteRestoredAction),
            6 => Some(Self::DeleteRestoredVersionAction),
            7 => Some(Self::DeleteAllVersionsAction),
            8 => Some(Self::DelMarkerDeleteAllVersionsAction),
            9 => Some(Self::ActionCount),
            _ => None,
        }
    }
}

impl Display for IlmAction {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

pub static GLOBAL_METRICS: OnceLock<Arc<Metrics>> = OnceLock::new();

pub fn global_metrics() -> &'static Arc<Metrics> {
    GLOBAL_METRICS.get_or_init(|| Arc::new(Metrics::new()))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metric {
    // START Realtime metrics, that only records
    // last minute latencies and total operation count.
    ReadMetadata = 0,
    CheckMissing,
    SaveUsage,
    ApplyAll,
    ApplyVersion,
    TierObjSweep,
    HealCheck,
    Ilm,
    CheckReplication,
    Yield,
    ThrottleSleep,
    CleanAbandoned,
    ApplyNonCurrent,
    HealAbandonedVersion,

    // Quota metrics:
    QuotaCheck,
    QuotaViolation,
    QuotaSync,

    // START Trace metrics:
    StartTrace,
    ScanObject, // Scan object. All operations included.
    HealAbandonedObject,

    // END realtime metrics:
    LastRealtime,

    // Trace only metrics:
    ScanFolder,      // Scan a folder on disk, recursively.
    ScanCycle,       // Full cycle, cluster global.
    ScanBucketDrive, // Single bucket on one drive.
    CompactFolder,   // Folder compacted.
    ScanBucketDriveStart,
    ScanBucketDriveFailure,

    // Must be last:
    Last,
}

impl Metric {
    /// Convert to string representation for metrics
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::ReadMetadata => "read_metadata",
            Self::CheckMissing => "check_missing",
            Self::SaveUsage => "save_usage",
            Self::ApplyAll => "apply_all",
            Self::ApplyVersion => "apply_version",
            Self::TierObjSweep => "tier_obj_sweep",
            Self::HealCheck => "heal_check",
            Self::Ilm => "ilm",
            Self::CheckReplication => "check_replication",
            Self::Yield => "yield",
            Self::ThrottleSleep => "throttle_sleep",
            Self::CleanAbandoned => "clean_abandoned",
            Self::ApplyNonCurrent => "apply_non_current",
            Self::HealAbandonedVersion => "heal_abandoned_version",
            Self::QuotaCheck => "quota_check",
            Self::QuotaViolation => "quota_violation",
            Self::QuotaSync => "quota_sync",
            Self::StartTrace => "start_trace",
            Self::ScanObject => "scan_object",
            Self::HealAbandonedObject => "heal_abandoned_object",
            Self::LastRealtime => "last_realtime",
            Self::ScanFolder => "scan_folder",
            Self::ScanCycle => "scan_cycle",
            Self::ScanBucketDrive => "scan_bucket_drive",
            Self::CompactFolder => "compact_folder",
            Self::ScanBucketDriveStart => "scan_bucket_drive_start",
            Self::ScanBucketDriveFailure => "scan_bucket_drive_failure",
            Self::Last => "last",
        }
    }

    /// Convert from index back to enum (safe version)
    pub fn from_index(index: usize) -> Option<Self> {
        if index >= Self::Last as usize {
            return None;
        }
        match index {
            0 => Some(Self::ReadMetadata),
            1 => Some(Self::CheckMissing),
            2 => Some(Self::SaveUsage),
            3 => Some(Self::ApplyAll),
            4 => Some(Self::ApplyVersion),
            5 => Some(Self::TierObjSweep),
            6 => Some(Self::HealCheck),
            7 => Some(Self::Ilm),
            8 => Some(Self::CheckReplication),
            9 => Some(Self::Yield),
            10 => Some(Self::ThrottleSleep),
            11 => Some(Self::CleanAbandoned),
            12 => Some(Self::ApplyNonCurrent),
            13 => Some(Self::HealAbandonedVersion),
            14 => Some(Self::QuotaCheck),
            15 => Some(Self::QuotaViolation),
            16 => Some(Self::QuotaSync),
            17 => Some(Self::StartTrace),
            18 => Some(Self::ScanObject),
            19 => Some(Self::HealAbandonedObject),
            20 => Some(Self::LastRealtime),
            21 => Some(Self::ScanFolder),
            22 => Some(Self::ScanCycle),
            23 => Some(Self::ScanBucketDrive),
            24 => Some(Self::CompactFolder),
            25 => Some(Self::ScanBucketDriveStart),
            26 => Some(Self::ScanBucketDriveFailure),
            27 => Some(Self::Last),
            _ => None,
        }
    }
}

const SCANNER_CHECKPOINT_EVENT_SET: &str = "set";
const SCANNER_CHECKPOINT_EVENT_USED: &str = "used";
const SCANNER_CHECKPOINT_EVENT_IGNORED: &str = "ignored";
const SCANNER_CHECKPOINT_EVENT_STALE: &str = "stale";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScannerWorkSource {
    Usage,
    Lifecycle,
    BucketReplication,
    SiteReplication,
    Heal,
    Bitrot,
    Alerts,
}

impl ScannerWorkSource {
    const ALL: [Self; 7] = [
        Self::Usage,
        Self::Lifecycle,
        Self::BucketReplication,
        Self::SiteReplication,
        Self::Heal,
        Self::Bitrot,
        Self::Alerts,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Usage => "usage",
            Self::Lifecycle => "lifecycle",
            Self::BucketReplication => "bucket_replication",
            Self::SiteReplication => "site_replication",
            Self::Heal => "heal",
            Self::Bitrot => "bitrot",
            Self::Alerts => "alerts",
        }
    }

    fn code(self) -> u8 {
        match self {
            Self::Usage => 1,
            Self::Lifecycle => 2,
            Self::BucketReplication => 3,
            Self::SiteReplication => 4,
            Self::Heal => 5,
            Self::Bitrot => 6,
            Self::Alerts => 7,
        }
    }

    fn all() -> &'static [Self] {
        &Self::ALL
    }

    fn index(self) -> usize {
        match self {
            Self::Usage => 0,
            Self::Lifecycle => 1,
            Self::BucketReplication => 2,
            Self::SiteReplication => 3,
            Self::Heal => 4,
            Self::Bitrot => 5,
            Self::Alerts => 6,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScannerReplicationRepairKind {
    BucketObject,
    BucketDeleteMarker,
    BucketVersionPurge,
    BucketExistingObject,
    SitePassiveRequeue,
    SiteActiveResync,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScannerReplicationRepairRole {
    RepairAdmission,
    BoundarySignal,
}

impl ScannerReplicationRepairRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::RepairAdmission => "repair_admission",
            Self::BoundarySignal => "boundary_signal",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScannerReplicationExecutionOwner {
    BucketReplicationQueue,
    SiteReplicationRuntime,
}

impl ScannerReplicationExecutionOwner {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BucketReplicationQueue => "bucket_replication_queue",
            Self::SiteReplicationRuntime => "site_replication_runtime",
        }
    }
}

impl ScannerReplicationRepairKind {
    const ALL: [Self; 6] = [
        Self::BucketObject,
        Self::BucketDeleteMarker,
        Self::BucketVersionPurge,
        Self::BucketExistingObject,
        Self::SitePassiveRequeue,
        Self::SiteActiveResync,
    ];

    pub fn source(self) -> ScannerWorkSource {
        match self {
            Self::BucketObject | Self::BucketDeleteMarker | Self::BucketVersionPurge | Self::BucketExistingObject => {
                ScannerWorkSource::BucketReplication
            }
            Self::SitePassiveRequeue | Self::SiteActiveResync => ScannerWorkSource::SiteReplication,
        }
    }

    pub fn scanner_role(self) -> ScannerReplicationRepairRole {
        match self {
            Self::BucketObject | Self::BucketDeleteMarker | Self::BucketVersionPurge | Self::BucketExistingObject => {
                ScannerReplicationRepairRole::RepairAdmission
            }
            Self::SitePassiveRequeue | Self::SiteActiveResync => ScannerReplicationRepairRole::BoundarySignal,
        }
    }

    pub fn execution_owner(self) -> ScannerReplicationExecutionOwner {
        match self {
            Self::BucketObject | Self::BucketDeleteMarker | Self::BucketVersionPurge | Self::BucketExistingObject => {
                ScannerReplicationExecutionOwner::BucketReplicationQueue
            }
            Self::SitePassiveRequeue | Self::SiteActiveResync => ScannerReplicationExecutionOwner::SiteReplicationRuntime,
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::BucketObject => "object",
            Self::BucketDeleteMarker => "delete_marker",
            Self::BucketVersionPurge => "version_purge",
            Self::BucketExistingObject => "existing_object",
            Self::SitePassiveRequeue => "passive_requeue",
            Self::SiteActiveResync => "active_resync",
        }
    }

    fn all() -> &'static [Self] {
        &Self::ALL
    }

    fn index(self) -> usize {
        match self {
            Self::BucketObject => 0,
            Self::BucketDeleteMarker => 1,
            Self::BucketVersionPurge => 2,
            Self::BucketExistingObject => 3,
            Self::SitePassiveRequeue => 4,
            Self::SiteActiveResync => 5,
        }
    }
}

#[derive(Debug, Default)]
struct ScannerSourceWorkCounters {
    checked: AtomicU64,
    queued: AtomicU64,
    executed: AtomicU64,
    failed: AtomicU64,
    skipped: AtomicU64,
    missed: AtomicU64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScannerSourceWorkUpdate {
    pub checked: u64,
    pub queued: u64,
    pub executed: u64,
    pub failed: u64,
    pub skipped: u64,
    pub missed: u64,
}

impl ScannerSourceWorkUpdate {
    pub const fn checked(count: u64) -> Self {
        Self {
            checked: count,
            queued: 0,
            executed: 0,
            failed: 0,
            skipped: 0,
            missed: 0,
        }
    }

    pub const fn queued(count: u64) -> Self {
        Self {
            checked: 0,
            queued: count,
            executed: 0,
            failed: 0,
            skipped: 0,
            missed: 0,
        }
    }

    pub const fn executed(count: u64) -> Self {
        Self {
            checked: 0,
            queued: 0,
            executed: count,
            failed: 0,
            skipped: 0,
            missed: 0,
        }
    }

    pub const fn failed(count: u64) -> Self {
        Self {
            checked: 0,
            queued: 0,
            executed: 0,
            failed: count,
            skipped: 0,
            missed: 0,
        }
    }

    pub const fn missed(count: u64) -> Self {
        Self {
            checked: 0,
            queued: 0,
            executed: 0,
            failed: 0,
            skipped: 0,
            missed: count,
        }
    }
}

impl ScannerSourceWorkCounters {
    fn add(&self, work: ScannerSourceWorkUpdate) {
        self.checked.fetch_add(work.checked, Ordering::Relaxed);
        self.queued.fetch_add(work.queued, Ordering::Relaxed);
        self.executed.fetch_add(work.executed, Ordering::Relaxed);
        self.failed.fetch_add(work.failed, Ordering::Relaxed);
        self.skipped.fetch_add(work.skipped, Ordering::Relaxed);
        self.missed.fetch_add(work.missed, Ordering::Relaxed);
    }

    fn store(&self, values: ScannerSourceWorkValues) {
        self.checked.store(values.checked, Ordering::Relaxed);
        self.queued.store(values.queued, Ordering::Relaxed);
        self.executed.store(values.executed, Ordering::Relaxed);
        self.failed.store(values.failed, Ordering::Relaxed);
        self.skipped.store(values.skipped, Ordering::Relaxed);
        self.missed.store(values.missed, Ordering::Relaxed);
    }

    fn values(&self) -> ScannerSourceWorkValues {
        ScannerSourceWorkValues {
            checked: self.checked.load(Ordering::Relaxed),
            queued: self.queued.load(Ordering::Relaxed),
            executed: self.executed.load(Ordering::Relaxed),
            failed: self.failed.load(Ordering::Relaxed),
            skipped: self.skipped.load(Ordering::Relaxed),
            missed: self.missed.load(Ordering::Relaxed),
        }
    }

    fn snapshot(&self, source: ScannerWorkSource) -> ScannerSourceWorkSnapshot {
        self.values().snapshot(source)
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct ScannerSourceWorkValues {
    checked: u64,
    queued: u64,
    executed: u64,
    failed: u64,
    skipped: u64,
    missed: u64,
}

impl ScannerSourceWorkValues {
    fn saturating_sub(self, start: Self) -> Self {
        Self {
            checked: self.checked.saturating_sub(start.checked),
            queued: self.queued.saturating_sub(start.queued),
            executed: self.executed.saturating_sub(start.executed),
            failed: self.failed.saturating_sub(start.failed),
            skipped: self.skipped.saturating_sub(start.skipped),
            missed: self.missed.saturating_sub(start.missed),
        }
    }

    fn snapshot(self, source: ScannerWorkSource) -> ScannerSourceWorkSnapshot {
        ScannerSourceWorkSnapshot {
            source: source.as_str().to_string(),
            checked: self.checked,
            queued: self.queued,
            executed: self.executed,
            failed: self.failed,
            skipped: self.skipped,
            missed: self.missed,
        }
    }

    fn replication_repair_snapshot(self, kind: ScannerReplicationRepairKind) -> ScannerReplicationRepairSnapshot {
        ScannerReplicationRepairSnapshot {
            source: kind.source().as_str().to_string(),
            kind: kind.as_str().to_string(),
            scanner_role: kind.scanner_role().as_str().to_string(),
            execution_owner: kind.execution_owner().as_str().to_string(),
            checked: self.checked,
            queued: self.queued,
            executed: self.executed,
            failed: self.failed,
            skipped: self.skipped,
            missed: self.missed,
        }
    }
}

// ---------------------------------------------------------------------------
// LockedLastMinuteLatency
// ---------------------------------------------------------------------------
//
// Uses std::sync::Mutex instead of tokio::sync::Mutex.
//
// Rationale: the critical section is a handful of integer additions inside
// LastMinuteLatency::add_all / get_total — no I/O, no blocking syscalls, no
// awaiting.  A std blocking mutex is cheaper (no task-wakeup overhead) and,
// crucially, lets every caller be *synchronous*.  That eliminates the need to
// spawn a background task just to record a duration, which was the only reason
// tokio::spawn appeared in log/time/time_size/time_n/time_ilm.
//
// Note: vec![LockedLastMinuteLatency::default(); N] with the old Arc-based
// Clone made every element share the *same* inner mutex — a latent bug where
// all metrics slots wrote to one counter.  The new Clone creates a fresh
// independent Mutex per element, matching the intent.

/// Thread-safe wrapper for LastMinuteLatency backed by a std blocking mutex.
pub struct LockedLastMinuteLatency {
    latency: Mutex<LastMinuteLatency>,
}

impl Default for LockedLastMinuteLatency {
    fn default() -> Self {
        Self::new()
    }
}

// Produce a fresh, independent slot — *not* a shared alias.  This is what
// vec![val; N] and #[derive(Clone)] on the parent struct both need.
impl Clone for LockedLastMinuteLatency {
    fn clone(&self) -> Self {
        let inner = match self.latency.lock() {
            Ok(guard) => guard.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        Self {
            latency: Mutex::new(inner),
        }
    }
}

impl LockedLastMinuteLatency {
    pub fn new() -> Self {
        Self {
            latency: Mutex::new(LastMinuteLatency::default()),
        }
    }

    /// Record a duration sample (no size).
    pub fn add(&self, duration: Duration) {
        self.add_size(duration, 0);
    }

    /// Record a duration sample with an associated byte count.
    pub fn add_size(&self, duration: Duration, size: u64) {
        let now = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let elem = AccElem {
            n: 1,
            total: u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX),
            size,
        };

        match self.latency.lock() {
            Ok(mut guard) => guard.add_all(now, &elem),
            Err(poisoned) => poisoned.into_inner().add_all(now, &elem),
        }
    }

    /// Return accumulated totals for the last minute window.
    pub fn total(&self) -> AccElem {
        match self.latency.lock() {
            Ok(mut latency) => latency.get_total(),
            Err(poisoned) => poisoned.into_inner().get_total(),
        }
    }
}

// ---------------------------------------------------------------------------
// CurrentPathTracker — unchanged, still uses tokio::sync::RwLock because it
// lives inside async path-update callbacks.
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct CurrentPathState {
    path: String,
    updated_at: Timestamp,
}

struct CurrentPathTracker {
    state: Arc<RwLock<CurrentPathState>>,
}

impl CurrentPathTracker {
    fn new(initial_path: String) -> Self {
        Self::new_at(initial_path, Timestamp::now())
    }

    fn new_at(initial_path: String, updated_at: Timestamp) -> Self {
        Self {
            state: Arc::new(RwLock::new(CurrentPathState {
                path: initial_path,
                updated_at,
            })),
        }
    }

    async fn update_path(&self, path: String) {
        let mut state = self.state.write().await;
        state.path = path;
        state.updated_at = Timestamp::now();
    }

    async fn get_state(&self) -> CurrentPathState {
        self.state.read().await.clone()
    }
}

fn timestamp_elapsed_seconds_since(now: Timestamp, earlier: Timestamp) -> u64 {
    let duration = now.duration_since(earlier);
    if duration.is_negative() {
        return 0;
    }

    u64::try_from(duration.as_secs()).unwrap_or(u64::MAX)
}

#[derive(Clone, Copy, Debug, Default)]
struct ScannerDiskBucketScanState {
    concurrency_limit: u64,
    queued: u64,
    active: u64,
}

type ScannerDiskBucketScanKey = (String, String);

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerDiskBucketScanSnapshot {
    pub pool: String,
    pub set: String,
    pub concurrency_limit: u64,
    pub queued: u64,
    pub active: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
struct ScannerBucketDriveResultKey {
    bucket: String,
    drive: String,
    result: String,
}

impl ScannerBucketDriveResultKey {
    fn new(bucket: impl Into<String>, drive: impl Into<String>, result: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            drive: drive.into(),
            result: result.into(),
        }
    }
}

const MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS: usize = 4096;

#[derive(Debug, Default)]
struct ScannerBucketDriveResults {
    counts: HashMap<ScannerBucketDriveResultKey, ScannerBucketDriveResultValue>,
    eviction_index: BTreeSet<(u64, ScannerBucketDriveResultKey)>,
}

#[derive(Clone, Copy, Debug)]
struct ScannerBucketDriveResultValue {
    count: u64,
    last_seen: u64,
}

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct ScannerActiveBucketDriveKey {
    source: String,
    bucket: String,
    drive: String,
}

#[derive(Clone, Copy, Debug)]
struct ScannerActiveBucketDriveValue {
    count: u64,
    started_at: Timestamp,
}

// ---------------------------------------------------------------------------
// Metrics
// ---------------------------------------------------------------------------

/// A remote-tier request a warm backend issues on the cluster's behalf.
///
/// The set is closed on purpose: these values become metric labels, so a new
/// operation is a deliberate schema change rather than something a call site
/// can invent.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TierRequestOperation {
    Put,
    Get,
    Remove,
    Probe,
    InUse,
}

impl TierRequestOperation {
    pub const ALL: [Self; 5] = [Self::Put, Self::Get, Self::Remove, Self::Probe, Self::InUse];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Put => "put",
            Self::Get => "get",
            Self::Remove => "remove",
            Self::Probe => "probe",
            Self::InUse => "in_use",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }
}

/// How a remote-tier request ended.
///
/// This classifies the request only. A transition whose remote PUT succeeded
/// and whose local commit then failed is a `Success` here: the remote service
/// did perform the request, and reporting it as a tier failure would hide a
/// leaked remote object behind an apparent backend outage.
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub enum TierRequestOutcome {
    Success,
    BackendError,
    Timeout,
    Cancelled,
}

impl TierRequestOutcome {
    pub const ALL: [Self; 4] = [Self::Success, Self::BackendError, Self::Timeout, Self::Cancelled];

    pub const fn as_label(self) -> &'static str {
        match self {
            Self::Success => "success",
            Self::BackendError => "backend_error",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
        }
    }

    const fn index(self) -> usize {
        self as usize
    }

    /// Classify a warm backend error without letting its message into a label.
    pub fn from_error(err: &std::io::Error) -> Self {
        match err.kind() {
            std::io::ErrorKind::TimedOut => Self::Timeout,
            std::io::ErrorKind::Interrupted => Self::Cancelled,
            _ => Self::BackendError,
        }
    }
}

/// One fixed operation/outcome cell of the tier request counters.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TierRequestCount {
    pub operation: TierRequestOperation,
    pub outcome: TierRequestOutcome,
    pub count: u64,
}

const TIER_REQUEST_COUNTER_SLOTS: usize = TierRequestOperation::ALL.len() * TierRequestOutcome::ALL.len();

/// Remote work belongs to one cycle; retained worker handles cannot update a later cycle.
#[derive(Default)]
pub struct RemoteScanProgress {
    objects: AtomicU64,
    directories: AtomicU64,
}

impl RemoteScanProgress {
    /// Record authenticated per-walk deltas without changing process-local operation counters.
    pub fn record(&self, objects: u64, directories: u64) {
        for (counter, delta) in [(&self.objects, objects), (&self.directories, directories)] {
            if delta != 0 {
                let _ = counter.try_update(Ordering::Relaxed, Ordering::Relaxed, |value| Some(value.saturating_add(delta)));
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScannerUsagePublicationClass {
    #[default]
    Unknown,
    ProgressOnly,
    Observational,
    CompletePending,
    CompleteConverged,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScannerUsagePublicationOutcome {
    #[default]
    Unknown,
    Running,
    NoUpdate,
    Saved,
    AlreadyDurable,
    PriorCycleDurable,
    Current,
    Deferred,
    Failed,
    Interrupted,
}

/// One node-local publication attempt, independent of cycle completion and heal integrity.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScannerUsagePublicationStatus {
    pub scanner_epoch: Option<u64>,
    pub cycle: Option<u64>,
    pub class: ScannerUsagePublicationClass,
    pub outcome: ScannerUsagePublicationOutcome,
    /// Count from the confirmed authoritative snapshot, never the live dirty map.
    pub pending_bucket_count: Option<u64>,
    pub snapshot_updated_at_unix_secs: Option<u64>,
    pub observed_at_unix_secs: Option<u64>,
}

/// Replacing this handle fences late updates from an earlier attempt, including retries of the same cycle.
#[derive(Default)]
pub struct ScannerUsagePublicationObservation {
    status: Mutex<ScannerUsagePublicationStatus>,
}

impl ScannerUsagePublicationObservation {
    pub fn new(scanner_epoch: u64, cycle: u64) -> Self {
        Self {
            status: Mutex::new(ScannerUsagePublicationStatus {
                scanner_epoch: Some(scanner_epoch),
                cycle: Some(cycle),
                outcome: ScannerUsagePublicationOutcome::Running,
                observed_at_unix_secs: Some(unix_now_secs()),
                ..Default::default()
            }),
        }
    }

    pub fn record(&self, mut status: ScannerUsagePublicationStatus) {
        let mut current = self.status.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if status.scanner_epoch != current.scanner_epoch || status.cycle != current.cycle {
            status = ScannerUsagePublicationStatus {
                scanner_epoch: current.scanner_epoch,
                cycle: current.cycle,
                ..Default::default()
            };
        }
        status.observed_at_unix_secs = Some(unix_now_secs());
        *current = status;
    }

    pub fn finish(&self) {
        let mut status = self.status.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if status.outcome == ScannerUsagePublicationOutcome::Running {
            status.outcome = ScannerUsagePublicationOutcome::Unknown;
            status.observed_at_unix_secs = Some(unix_now_secs());
        }
    }

    pub fn interrupt(&self) {
        let mut status = self.status.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        *status = ScannerUsagePublicationStatus {
            scanner_epoch: status.scanner_epoch,
            cycle: status.cycle,
            outcome: ScannerUsagePublicationOutcome::Interrupted,
            observed_at_unix_secs: Some(unix_now_secs()),
            ..Default::default()
        };
    }

    fn snapshot(&self) -> ScannerUsagePublicationStatus {
        self.status.lock().unwrap_or_else(|poisoned| poisoned.into_inner()).clone()
    }
}

#[derive(Clone, Copy, Default)]
struct LastScanCycle {
    sequence: u64,
    result: u8,
    partial_reason: ScanCyclePartialReason,
    partial_source: Option<ScannerWorkSource>,
    partial_stage: Option<&'static str>,
    duration_millis: u64,
}

/// Updates only this observation if a later state write fails. A supervisor
/// cancellation leaves the already recorded partial result and budget visible.
pub struct PartialCycleObservation<'a> {
    latest: &'a Mutex<LastScanCycle>,
    sequence: u64,
}

impl PartialCycleObservation<'_> {
    pub fn observe_state_write(self, persisted: bool) {
        if !persisted {
            let mut last = self.latest.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if last.sequence == self.sequence {
                last.partial_stage = Some("cycle_state_not_durable");
            }
        }
    }
}

pub struct Metrics {
    startup: crate::startup::ScannerStartupObservation,
    scan_observation: ScannerScanObservation,
    operations: Vec<AtomicU64>,
    latency: Vec<LockedLastMinuteLatency>,
    actions: Vec<AtomicU64>,
    actions_latency: Vec<LockedLastMinuteLatency>,
    current_paths: Arc<RwLock<HashMap<String, Arc<CurrentPathTracker>>>>,
    cycle_info: Arc<RwLock<Option<CurrentCycle>>>,
    last_cluster_attempt: Mutex<Option<ScannerAttemptRecord>>,
    // Lock order: cycle_info, usage_publication, then the observation's status. No awaits under either mutex.
    usage_publication: Mutex<Arc<ScannerUsagePublicationObservation>>,
    current_scan_mode: AtomicU8,
    current_scan_cycle_work_active: AtomicBool,
    // Cycle transitions and reports lock cycle_info before remote_scan_progress.
    // Cycle transitions take cycle_info before this lock; never hold it across awaits
    // or while acquiring another metrics lock. Workers update their own handle directly.
    remote_scan_progress: Mutex<Arc<RemoteScanProgress>>,
    current_scan_cycle_objects_start: AtomicU64,
    current_scan_cycle_directories_start: AtomicU64,
    current_scan_cycle_bucket_drive_scans_start: AtomicU64,
    current_scan_cycle_bucket_drive_failures_start: AtomicU64,
    current_scan_cycle_yield_events_start: AtomicU64,
    current_scan_cycle_yield_duration_millis_start: AtomicU64,
    current_scan_cycle_throttle_sleep_events_start: AtomicU64,
    current_scan_cycle_throttle_sleep_duration_millis_start: AtomicU64,
    current_scan_cycle_disk_io_budget_wait_events_start: AtomicU64,
    current_scan_cycle_disk_io_budget_wait_duration_millis_start: AtomicU64,
    current_scan_cycle_ilm_actions_start: AtomicU64,
    current_scan_cycle_lifecycle_expiry_actions_start: AtomicU64,
    current_scan_cycle_lifecycle_transition_actions_start: AtomicU64,
    current_scan_cycle_heal_objects_start: AtomicU64,
    current_scan_cycle_replication_checks_start: AtomicU64,
    current_scan_cycle_usage_saves_start: AtomicU64,
    scanner_set_scan_concurrency_limit: AtomicU64,
    last_scan_cycle_set_scan_concurrency_limit: AtomicU64,
    scanner_set_scans_queued: AtomicU64,
    scanner_set_scans_active: AtomicU64,
    scanner_disk_bucket_scan_states: Mutex<HashMap<ScannerDiskBucketScanKey, ScannerDiskBucketScanState>>,
    scanner_bucket_drive_results: Mutex<ScannerBucketDriveResults>,
    scanner_active_bucket_drive_scans: Mutex<HashMap<ScannerActiveBucketDriveKey, ScannerActiveBucketDriveValue>>,
    scanner_bucket_drive_result_clock: AtomicU64,
    current_scan_cycle_bucket_drive_results_start: Mutex<HashMap<ScannerBucketDriveResultKey, u64>>,
    last_scan_cycle_bucket_drive_results: Mutex<Vec<ScannerBucketDriveResultSnapshot>>,
    scanner_leader_lock_state: RwLock<String>,
    scanner_leader_lock_held: AtomicBool,
    scanner_leader_lock_last_error: RwLock<String>,
    scanner_leader_lock_last_update_unix_secs: AtomicU64,
    last_scan_cycle: Mutex<LastScanCycle>,
    last_scan_cycle_end_unix_secs: AtomicU64,
    last_scan_cycle_objects_scanned: AtomicU64,
    last_scan_cycle_directories_scanned: AtomicU64,
    /// Lifetime count of object versions walked by the data scanner, counted
    /// for every version regardless of whether any lifecycle rule applies.
    /// This is the honest source for `rustfs_scanner_versions_scanned_total`;
    /// ILM-checked versions are tracked separately on the `Lifecycle` source.
    lifetime_versions_scanned: AtomicU64,
    last_scan_cycle_bucket_drive_scans: AtomicU64,
    last_scan_cycle_bucket_drive_failures: AtomicU64,
    last_scan_cycle_yield_events: AtomicU64,
    last_scan_cycle_yield_duration_millis: AtomicU64,
    last_scan_cycle_throttle_sleep_events: AtomicU64,
    last_scan_cycle_throttle_sleep_duration_millis: AtomicU64,
    last_scan_cycle_disk_io_budget_wait_events: AtomicU64,
    last_scan_cycle_disk_io_budget_wait_duration_millis: AtomicU64,
    last_scan_cycle_ilm_actions: AtomicU64,
    last_scan_cycle_lifecycle_expiry_actions: AtomicU64,
    last_scan_cycle_lifecycle_transition_actions: AtomicU64,
    last_scan_cycle_heal_objects: AtomicU64,
    last_scan_cycle_replication_checks: AtomicU64,
    last_scan_cycle_usage_saves: AtomicU64,
    completed_scan_cycles: AtomicU64,
    failed_scan_cycles: AtomicU64,
    superseded_scan_cycles: AtomicU64,
    partial_scan_cycles_unknown: AtomicU64,
    partial_scan_cycles_runtime: AtomicU64,
    partial_scan_cycles_objects: AtomicU64,
    partial_scan_cycles_directories: AtomicU64,
    partial_scan_cycles_cache_cycle_ahead: AtomicU64,
    partial_scan_cycles_activity_unverified: AtomicU64,
    partial_scan_cycles_incomplete_coverage: AtomicU64,
    partial_scan_cycles_cancelled: AtomicU64,
    partial_scan_cycles_by_source: Vec<AtomicU64>,
    scanner_yield_duration_millis: AtomicU64,
    scanner_throttle_sleep_duration_millis: AtomicU64,
    scanner_disk_io_budget_wait_events: AtomicU64,
    scanner_disk_io_budget_wait_duration_millis: AtomicU64,
    scanner_disk_io_budget_last_wait_unix_secs: AtomicU64,
    scanner_ilm_actions: AtomicU64,
    scanner_lifecycle_expiry_actions: AtomicU64,
    scanner_lifecycle_transition_actions: AtomicU64,
    scanner_expiry_queue_capacity: AtomicU64,
    scanner_expiry_queued: AtomicU64,
    scanner_expiry_active: AtomicU64,
    scanner_expiry_workers: AtomicU64,
    scanner_expiry_queue_missed: AtomicU64,
    scanner_expiry_queued_total: AtomicU64,
    scanner_expiry_missed_total: AtomicU64,
    scanner_expiry_blocked_total: AtomicU64,
    scanner_expiry_not_enqueued_total: AtomicU64,
    scanner_expiry_delete_failed_total: AtomicU64,
    scanner_transition_queue_capacity: AtomicU64,
    scanner_transition_queued: AtomicU64,
    scanner_transition_active: AtomicU64,
    scanner_transition_workers: AtomicU64,
    scanner_transition_queue_full: AtomicU64,
    scanner_transition_queue_send_timeout: AtomicU64,
    scanner_transition_compensation_scheduled: AtomicU64,
    scanner_transition_compensation_pending: AtomicU64,
    scanner_transition_compensation_running: AtomicU64,
    scanner_transition_queued_total: AtomicU64,
    scanner_transition_missed_total: AtomicU64,
    scanner_transition_completed: AtomicU64,
    /// Remote tier requests by operation and outcome. The width is fixed by
    /// the two label enums, so the series count cannot grow with tier names,
    /// endpoints or object keys.
    tier_requests: [AtomicU64; TIER_REQUEST_COUNTER_SLOTS],
    scanner_transition_failed: AtomicU64,
    scanner_throttle_idle_mode_enabled: AtomicBool,
    scanner_throttle_sleep_factor_micros: AtomicU64,
    scanner_throttle_max_sleep_millis: AtomicU64,
    scanner_yield_every_n_objects: AtomicU64,
    scanner_cycle_interval_millis: AtomicU64,
    scanner_cycle_max_duration_millis: AtomicU64,
    scanner_cycle_max_objects: AtomicU64,
    scanner_cycle_max_directories: AtomicU64,
    scanner_cycle_timeout_total: AtomicU64,
    scanner_cycle_recovery_required_total: AtomicU64,
    scanner_cycle_last_progress_age_seconds: AtomicU64,
    scanner_leader_lease_without_progress: AtomicBool,
    scanner_bitrot_cycle_enabled: AtomicBool,
    scanner_bitrot_cycle_millis: AtomicU64,
    scanner_env_managed_config: Mutex<Option<Vec<String>>>,
    scanner_node_enabled: Mutex<Option<bool>>,
    scanner_checkpoint: Mutex<Option<ScannerCheckpointReport>>,
    scanner_checkpoints_persisted: Mutex<BTreeMap<(usize, usize), ScannerPersistedCheckpointReport>>,
    scanner_checkpoint_save_failures: AtomicU64,
    scanner_progress_prepare_timeouts: AtomicU64,
    scanner_progress_writes: AtomicU64,
    scanner_progress_write_failures: AtomicU64,
    scanner_checkpoint_used: AtomicU64,
    scanner_checkpoint_cleared: AtomicU64,
    scanner_checkpoint_ignored: AtomicU64,
    scanner_checkpoint_stale: AtomicU64,
    scanner_dirty_usage_pending_buckets: AtomicU64,
    scanner_dirty_usage_last_mark_unix_secs: AtomicU64,
    scanner_dirty_usage_last_clear_unix_secs: AtomicU64,
    scanner_dirty_usage_last_cycle_dirty_buckets: AtomicU64,
    scanner_dirty_usage_last_cycle_cleared_buckets: AtomicU64,
    usage_candidates: [AtomicU64; USAGE_CANDIDATE_COUNTER_SLOTS],
    scanner_usage_last_save_unix_secs: AtomicU64,
    scanner_usage_last_durable_success_unix_secs: AtomicU64,
    scanner_usage_last_publication_unix_secs: AtomicU64,
    scanner_usage_last_publication_state: Mutex<String>,
    scanner_usage_last_publication_reason: Mutex<String>,
    scanner_guardrail_veto_total: AtomicU64,
    scanner_guardrail_last_veto_unix_secs: AtomicU64,
    scanner_guardrail_last_veto_reason: Mutex<String>,
    scanner_scope_fallback_total: AtomicU64,
    scanner_scope_fallback_last_unix_secs: AtomicU64,
    scanner_scope_fallback_last_reason: Mutex<String>,
    scanner_usage_last_save_result: AtomicU8,
    scanner_usage_deferred_pending: AtomicBool,
    scanner_usage_deferred_total: AtomicU64,
    scanner_usage_last_deferred_unix_secs: AtomicU64,
    scanner_usage_last_deferred_reason: Mutex<String>,
    scanner_source_work: Vec<ScannerSourceWorkCounters>,
    current_scan_cycle_source_work_start: Vec<ScannerSourceWorkCounters>,
    last_scan_cycle_source_work: Vec<ScannerSourceWorkCounters>,
    scanner_replication_repair_work: Vec<ScannerSourceWorkCounters>,
    current_scan_cycle_replication_repair_work_start: Vec<ScannerSourceWorkCounters>,
    last_scan_cycle_replication_repair_work: Vec<ScannerSourceWorkCounters>,
    partial_scan_cycles: AtomicU64,
}

const SCAN_CYCLE_RESULT_SUCCESS: u8 = 1;
const SCAN_CYCLE_RESULT_ERROR: u8 = 2;
const SCAN_CYCLE_RESULT_PARTIAL: u8 = 3;
const SCAN_CYCLE_RESULT_SUPERSEDED: u8 = 4;
const SCAN_CYCLE_RESULT_DEFERRED: u8 = 5;
const SCAN_CYCLE_RESULT_UNKNOWN_LABEL: &str = "unknown";
const SCAN_CYCLE_RESULT_SUCCESS_LABEL: &str = "success";
const SCAN_CYCLE_RESULT_ERROR_LABEL: &str = "error";
const SCAN_CYCLE_RESULT_PARTIAL_LABEL: &str = "partial";
const SCAN_CYCLE_RESULT_SUPERSEDED_LABEL: &str = "superseded";
const SCAN_CYCLE_RESULT_DEFERRED_LABEL: &str = "deferred";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ScanCyclePartialReason {
    #[default]
    Unknown = 0,
    Runtime = 1,
    Objects = 2,
    Directories = 3,
    CacheCycleAhead = 4,
    ActivityUnverified = 5,
    IncompleteCoverage = 6,
    Cancelled = 7,
}

impl ScanCyclePartialReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => SCAN_CYCLE_RESULT_UNKNOWN_LABEL,
            Self::Runtime => "runtime",
            Self::Objects => "objects",
            Self::Directories => "directories",
            Self::CacheCycleAhead => "cache_cycle_ahead",
            Self::ActivityUnverified => "activity_unverified",
            Self::IncompleteCoverage => "incomplete_coverage",
            Self::Cancelled => "cancelled",
        }
    }

    fn budget_stage(self) -> Option<&'static str> {
        match self {
            Self::Runtime => Some("runtime_budget"),
            Self::Objects => Some("object_budget"),
            Self::Directories => Some("directory_budget"),
            Self::CacheCycleAhead => Some("cache_cycle_ahead"),
            Self::ActivityUnverified => Some("activity_baseline_unverified"),
            Self::IncompleteCoverage => Some("root_coverage_incomplete"),
            Self::Cancelled => Some("owner_cancelled"),
            Self::Unknown => None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ScannerUsageSaveResult {
    #[default]
    Unknown = 0,
    Success = 1,
    Failed = 2,
    SkippedStale = 3,
    EncodeFailed = 4,
}

impl ScannerUsageSaveResult {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Unknown => SCAN_CYCLE_RESULT_UNKNOWN_LABEL,
            Self::Success => SCAN_CYCLE_RESULT_SUCCESS_LABEL,
            Self::Failed => "failed",
            Self::SkippedStale => "skipped_stale",
            Self::EncodeFailed => "encode_failed",
        }
    }

    fn from_code(code: u8) -> Self {
        match code {
            1 => Self::Success,
            2 => Self::Failed,
            3 => Self::SkippedStale,
            4 => Self::EncodeFailed,
            _ => Self::Unknown,
        }
    }
}

/// Completed coordinator attempt, retained with the generation of its originating worker.
#[derive(Clone, Copy, Debug)]
pub struct ScannerAttemptRecord {
    pub epoch: u64,
    pub cycle: u64,
    pub result: &'static str,
    pub partial_reason: Option<&'static str>,
    pub duration: Duration,
}

/// Compact process-local state for a cluster status probe.
pub struct ScannerNodeObservation {
    pub active: bool,
    pub leader: bool,
    pub epoch: Option<u64>,
    pub cycle: u64,
    pub started_at: Option<Timestamp>,
    pub objects_scanned: u64,
    pub last_attempt: Option<ScannerAttemptRecord>,
    pub checkpoint: Option<ScannerCheckpointReport>,
    pub checkpoints_persisted: u64,
    pub checkpoint_used: u64,
    pub checkpoint_ignored: u64,
    pub checkpoint_stale: u64,
    pub checkpoint_cleared: u64,
    pub checkpoint_save_failures: u64,
    /// Scanner config keys whose effective source on this node is an environment variable.
    pub env_managed_config: Option<Vec<String>>,
    /// Whether the scanner module was started on this node.
    pub scanner_enabled: Option<bool>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct CurrentCycle {
    pub current: u64,
    pub next: u64,
    pub cycle_completed: Vec<Timestamp>,
    pub started: Timestamp,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScanCycleWorkSnapshot {
    objects_scanned: u64,
    directories_scanned: u64,
    bucket_drive_scans: u64,
    bucket_drive_failures: u64,
    yield_events: u64,
    yield_duration_millis: u64,
    throttle_sleep_events: u64,
    throttle_sleep_duration_millis: u64,
    disk_io_budget_wait_events: u64,
    disk_io_budget_wait_duration_millis: u64,
    ilm_actions: u64,
    lifecycle_expiry_actions: u64,
    lifecycle_transition_actions: u64,
    heal_objects: u64,
    replication_checks: u64,
    usage_saves: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerTimedAction {
    pub count: u64,
    pub acc_time: u64,
    pub bytes: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerCheckpointReport {
    pub version: u16,
    pub resume_after: String,
    pub reason: String,
    pub last_event: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerPersistedCheckpointReport {
    pub pool_index: usize,
    pub set_index: usize,
    pub bucket: String,
    pub saved_unix_secs: u64,
    pub checkpoint: Option<ScannerCheckpointReport>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerSourceWorkSnapshot {
    pub source: String,
    pub checked: u64,
    pub queued: u64,
    pub executed: u64,
    pub failed: u64,
    pub skipped: u64,
    #[serde(default)]
    pub missed: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerBucketDriveResultSnapshot {
    pub bucket: String,
    pub drive: String,
    pub result: String,
    pub count: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerActiveBucketDriveSnapshot {
    pub source: String,
    pub bucket: String,
    pub drive: String,
    pub count: u64,
    pub age_seconds: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerReplicationRepairSnapshot {
    pub source: String,
    pub kind: String,
    #[serde(default)]
    pub scanner_role: String,
    #[serde(default)]
    pub execution_owner: String,
    pub checked: u64,
    pub queued: u64,
    pub executed: u64,
    pub failed: u64,
    pub skipped: u64,
    #[serde(default)]
    pub missed: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerMaintenanceSourceSnapshot {
    pub source: String,
    pub state: String,
    pub reason: String,
    pub backlog: u64,
    pub current_checked: u64,
    pub current_queued: u64,
    pub current_missed: u64,
    pub lifetime_missed: u64,
    pub partial_cycles: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerMaintenanceControlSnapshot {
    pub primary_control: String,
    pub sources: Vec<ScannerMaintenanceSourceSnapshot>,
}

impl Default for ScannerMaintenanceControlSnapshot {
    fn default() -> Self {
        Self {
            primary_control: SCANNER_MAINTENANCE_CONTROL_NONE.to_string(),
            sources: Vec::new(),
        }
    }
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerSourceCycleSnapshot {
    pub source: String,
    pub cycles: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
pub struct ScannerPacingPressureSnapshot {
    pub primary_pressure: String,
    pub current_queued_scans: u64,
    pub current_active_scans: u64,
    pub last_cycle_budget_limited: bool,
    pub last_cycle_pause_observed: bool,
    pub last_cycle_throttle_sleep_ratio: f64,
    #[serde(default)]
    pub last_cycle_disk_io_budget_wait_ratio: f64,
    pub last_cycle_yield_ratio: f64,
    pub last_cycle_total_pause_ratio: f64,
}

impl Default for ScannerPacingPressureSnapshot {
    fn default() -> Self {
        Self {
            primary_pressure: "none".to_string(),
            current_queued_scans: 0,
            current_active_scans: 0,
            last_cycle_budget_limited: false,
            last_cycle_pause_observed: false,
            last_cycle_throttle_sleep_ratio: 0.0,
            last_cycle_disk_io_budget_wait_ratio: 0.0,
            last_cycle_yield_ratio: 0.0,
            last_cycle_total_pause_ratio: 0.0,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScannerLifecycleExpiryStateUpdate {
    pub queue_capacity: u64,
    pub queued: u64,
    pub active: u64,
    pub workers: u64,
    pub queue_missed: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerLifecycleExpirySnapshot {
    pub current_queue_capacity: u64,
    pub current_queued: u64,
    pub current_active: u64,
    pub current_workers: u64,
    pub queue_missed: u64,
    pub scanner_queued: u64,
    pub scanner_missed: u64,
    #[serde(default)]
    pub scanner_blocked: u64,
    #[serde(default)]
    pub scanner_not_enqueued: u64,
    #[serde(default)]
    pub delete_failed: u64,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ScannerLifecycleTransitionStateUpdate {
    pub queue_capacity: u64,
    pub queued: u64,
    pub active: u64,
    pub workers: u64,
    pub queue_full: u64,
    pub queue_send_timeout: u64,
    pub compensation_scheduled: u64,
    pub compensation_pending: u64,
    pub compensation_running: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerLifecycleTransitionSnapshot {
    pub current_queue_capacity: u64,
    pub current_queued: u64,
    pub current_active: u64,
    pub current_workers: u64,
    pub queue_full: u64,
    pub queue_send_timeout: u64,
    pub compensation_scheduled: u64,
    pub compensation_pending: u64,
    pub compensation_running: u64,
    pub scanner_queued: u64,
    pub scanner_missed: u64,
    pub completed: u64,
    pub failed: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct ScannerUsageFreshnessSnapshot {
    pub dirty_pending_buckets: u64,
    pub last_dirty_mark_unix_secs: u64,
    pub last_dirty_clear_unix_secs: u64,
    pub last_cycle_dirty_buckets: u64,
    pub last_cycle_cleared_dirty_buckets: u64,
    pub last_usage_save_unix_secs: u64,
    pub last_usage_save_result: String,
    pub last_usage_save_result_code: u64,
    #[serde(default)]
    pub last_durable_success_unix_secs: u64,
    #[serde(default)]
    pub last_publication_unix_secs: u64,
    #[serde(default)]
    pub last_publication_state: String,
    #[serde(default)]
    pub last_publication_reason: String,
    #[serde(default)]
    pub deferred_pending: bool,
    #[serde(default)]
    pub deferred_total: u64,
    #[serde(default)]
    pub last_deferred_unix_secs: u64,
    #[serde(default)]
    pub last_deferred_reason: String,
    /// Guardrail vetoes attributed as `<field>@<host>`; a phase-2 peer
    /// dirty-usage fallback is reported through the same fields.
    #[serde(default)]
    pub guardrail_veto_total: u64,
    #[serde(default)]
    pub last_guardrail_veto_unix_secs: u64,
    #[serde(default)]
    pub last_guardrail_veto_reason: String,
    /// Cycles eligible for a dirty-bucket scope that walked the whole
    /// namespace instead, with the reason of the last one.
    #[serde(default)]
    pub scope_fallback_total: u64,
    #[serde(default)]
    pub last_scope_fallback_unix_secs: u64,
    #[serde(default)]
    pub last_scope_fallback_reason: String,
    /// Waits imposed by the per-disk background I/O budget; sustained waits
    /// explain slow usage freshness on a budgeted disk.
    #[serde(default)]
    pub disk_io_budget_wait_events: u64,
    #[serde(default)]
    pub disk_io_budget_wait_millis: u64,
    #[serde(default)]
    pub last_disk_io_budget_wait_unix_secs: u64,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScannerLastMinute {
    pub actions: HashMap<String, ScannerTimedAction>,
    pub ilm: HashMap<String, ScannerTimedAction>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScannerMetricsReport {
    pub collected_at: Timestamp,
    pub current_cycle: u64,
    #[serde(default)]
    pub usage_publication: ScannerUsagePublicationStatus,
    #[serde(default)]
    pub current_cycle_active: bool,
    pub current_started: Timestamp,
    pub cycles_completed_at: Vec<Timestamp>,
    #[serde(default)]
    pub cycles_completed: u64,
    pub ongoing_buckets: usize,
    #[serde(default)]
    pub active_scan_paths: usize,
    #[serde(default)]
    pub oldest_active_path_age_seconds: u64,
    pub life_time_ops: HashMap<String, u64>,
    pub life_time_ilm: HashMap<String, u64>,
    /// Lifetime object versions scanned, independent of ILM configuration.
    #[serde(default)]
    pub versions_scanned: u64,
    pub last_minute: ScannerLastMinute,
    pub active_paths: Vec<String>,
    pub current_scan_mode: String,
    #[serde(default)]
    pub leader_lock_state: String,
    #[serde(default)]
    pub leader_lock_held_by_this_process: bool,
    #[serde(default)]
    pub leader_lock_last_error: String,
    #[serde(default)]
    pub leader_lock_last_update_unix_secs: u64,
    #[serde(default)]
    pub last_cycle_end_unix_secs: u64,
    #[serde(default)]
    pub current_set_scan_concurrency_limit: u64,
    #[serde(default)]
    pub last_cycle_set_scan_concurrency_limit: u64,
    #[serde(default)]
    pub current_set_scans_queued: u64,
    #[serde(default)]
    pub current_set_scans_active: u64,
    #[serde(default)]
    pub current_disk_scan_concurrency_limit: u64,
    #[serde(default)]
    pub current_disk_bucket_scans_queued: u64,
    #[serde(default)]
    pub current_disk_bucket_scans_active: u64,
    #[serde(default)]
    pub current_cycle_objects_scanned: u64,
    #[serde(default)]
    pub current_cycle_directories_scanned: u64,
    #[serde(default)]
    pub current_cycle_bucket_drive_scans: u64,
    #[serde(default)]
    pub current_cycle_bucket_drive_failures: u64,
    #[serde(default)]
    pub current_cycle_yield_events: u64,
    #[serde(default)]
    pub current_cycle_yield_duration_seconds: f64,
    #[serde(default)]
    pub current_cycle_throttle_sleep_events: u64,
    #[serde(default)]
    pub current_cycle_throttle_sleep_duration_seconds: f64,
    #[serde(default)]
    pub current_cycle_disk_io_budget_wait_events: u64,
    #[serde(default)]
    pub current_cycle_disk_io_budget_wait_duration_seconds: f64,
    #[serde(default)]
    pub current_cycle_ilm_actions: u64,
    #[serde(default)]
    pub current_cycle_lifecycle_expiry_actions: u64,
    #[serde(default)]
    pub current_cycle_lifecycle_transition_actions: u64,
    #[serde(default)]
    pub current_cycle_heal_objects: u64,
    #[serde(default)]
    pub current_cycle_replication_checks: u64,
    #[serde(default)]
    pub current_cycle_usage_saves: u64,
    pub last_cycle_result: String,
    pub last_cycle_result_code: u64,
    #[serde(default)]
    pub last_cycle_partial_reason: String,
    #[serde(default)]
    pub last_cycle_partial_reason_code: u64,
    #[serde(default)]
    pub last_cycle_partial_source: String,
    #[serde(default)]
    pub last_cycle_partial_source_code: u64,
    /// First observed blocker for this partial cycle, including the exact budget when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_cycle_partial_stage: Option<String>,
    pub last_cycle_duration_seconds: f64,
    #[serde(default)]
    pub last_cycle_objects_scanned: u64,
    #[serde(default)]
    pub last_cycle_directories_scanned: u64,
    #[serde(default)]
    pub last_cycle_bucket_drive_scans: u64,
    #[serde(default)]
    pub last_cycle_bucket_drive_failures: u64,
    #[serde(default)]
    pub last_cycle_yield_events: u64,
    #[serde(default)]
    pub last_cycle_yield_duration_seconds: f64,
    #[serde(default)]
    pub last_cycle_throttle_sleep_events: u64,
    #[serde(default)]
    pub last_cycle_throttle_sleep_duration_seconds: f64,
    #[serde(default)]
    pub last_cycle_disk_io_budget_wait_events: u64,
    #[serde(default)]
    pub last_cycle_disk_io_budget_wait_duration_seconds: f64,
    #[serde(default)]
    pub last_cycle_ilm_actions: u64,
    #[serde(default)]
    pub last_cycle_lifecycle_expiry_actions: u64,
    #[serde(default)]
    pub last_cycle_lifecycle_transition_actions: u64,
    #[serde(default)]
    pub last_cycle_heal_objects: u64,
    #[serde(default)]
    pub last_cycle_replication_checks: u64,
    #[serde(default)]
    pub last_cycle_usage_saves: u64,
    pub failed_cycles: u64,
    #[serde(default)]
    pub superseded_cycles: u64,
    #[serde(default)]
    pub partial_cycles_unknown: u64,
    #[serde(default)]
    pub partial_cycles_runtime: u64,
    #[serde(default)]
    pub partial_cycles_objects: u64,
    #[serde(default)]
    pub partial_cycles_directories: u64,
    #[serde(default)]
    pub partial_cycles_cache_cycle_ahead: u64,
    #[serde(default)]
    pub partial_cycles_activity_unverified: u64,
    #[serde(default)]
    pub partial_cycles_incomplete_coverage: u64,
    #[serde(default)]
    pub partial_cycles_cancelled: u64,
    #[serde(default)]
    pub partial_cycles_by_source: Vec<ScannerSourceCycleSnapshot>,
    #[serde(default)]
    pub pacing_pressure: ScannerPacingPressureSnapshot,
    #[serde(default)]
    pub lifecycle_expiry: ScannerLifecycleExpirySnapshot,
    #[serde(default)]
    pub lifecycle_transition: ScannerLifecycleTransitionSnapshot,
    #[serde(default)]
    pub usage_freshness: ScannerUsageFreshnessSnapshot,
    /// Node-local, process-lifetime work observations. Older nodes have no evidence.
    #[serde(default)]
    pub scan_observation: ScannerScanObservationSnapshot,
    /// Process-lifetime candidate-construction results. Missing on older reports
    /// means unobserved, not accepted or healthy. Publication is tracked separately.
    #[serde(default)]
    pub usage_candidates: Vec<ScannerUsageCandidateCount>,
    #[serde(default)]
    pub maintenance_control: ScannerMaintenanceControlSnapshot,
    #[serde(default)]
    pub throttle_idle_mode_enabled: bool,
    #[serde(default)]
    pub throttle_sleep_factor: f64,
    #[serde(default)]
    pub throttle_max_sleep_seconds: f64,
    #[serde(default)]
    pub yield_every_n_objects: u64,
    #[serde(default)]
    pub cycle_interval_seconds: f64,
    #[serde(default)]
    pub cycle_max_duration_seconds: f64,
    #[serde(default)]
    pub cycle_max_objects: u64,
    #[serde(default)]
    pub cycle_max_directories: u64,
    #[serde(default)]
    pub cycle_timeout_total: u64,
    #[serde(default)]
    pub cycle_recovery_required_total: u64,
    #[serde(default)]
    pub cycle_last_progress_age: u64,
    #[serde(default)]
    pub leader_lease_without_progress: bool,
    #[serde(default)]
    pub bitrot_cycle_enabled: bool,
    #[serde(default)]
    pub bitrot_cycle_seconds: f64,
    #[serde(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scan_checkpoint: Option<ScannerCheckpointReport>,
    #[serde(default)]
    pub scan_checkpoints_persisted: Vec<ScannerPersistedCheckpointReport>,
    #[serde(default)]
    pub scan_checkpoint_save_failures: u64,
    #[serde(default)]
    pub scan_checkpoint_used: u64,
    /// Initial/display progress failures do not invalidate a saved checkpoint.
    #[serde(default)]
    pub scan_progress_prepare_timeouts: u64,
    #[serde(default)]
    pub scan_progress_writes: u64,
    #[serde(default)]
    pub scan_progress_write_failures: u64,
    #[serde(default)]
    pub scan_checkpoint_cleared: u64,
    #[serde(default)]
    pub scan_checkpoint_ignored: u64,
    #[serde(default)]
    pub scan_checkpoint_stale: u64,
    #[serde(default)]
    pub source_work: Vec<ScannerSourceWorkSnapshot>,
    #[serde(default)]
    pub current_cycle_source_work: Vec<ScannerSourceWorkSnapshot>,
    #[serde(default)]
    pub last_cycle_source_work: Vec<ScannerSourceWorkSnapshot>,
    #[serde(default)]
    pub replication_repair: Vec<ScannerReplicationRepairSnapshot>,
    #[serde(default)]
    pub current_cycle_replication_repair: Vec<ScannerReplicationRepairSnapshot>,
    #[serde(default)]
    pub last_cycle_replication_repair: Vec<ScannerReplicationRepairSnapshot>,
    #[serde(default)]
    pub partial_cycles: u64,
    #[serde(default)]
    pub startup: crate::startup::ScannerStartupStatus,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct ScannerRuntimeDetailsReport {
    #[serde(default)]
    pub disk_bucket_scan_states: Vec<ScannerDiskBucketScanSnapshot>,
    #[serde(default)]
    pub bucket_drive_results: Vec<ScannerBucketDriveResultSnapshot>,
    #[serde(default)]
    pub current_cycle_bucket_drive_results: Vec<ScannerBucketDriveResultSnapshot>,
    #[serde(default)]
    pub last_cycle_bucket_drive_results: Vec<ScannerBucketDriveResultSnapshot>,
    #[serde(default)]
    pub active_bucket_drive_scans: Vec<ScannerActiveBucketDriveSnapshot>,
}

impl CurrentCycle {
    /// Last successful completion recorded in the persisted cycle history.
    pub fn last_success_at(&self) -> Option<Timestamp> {
        self.cycle_completed.last().copied()
    }

    pub fn unmarshal(&mut self, buf: &[u8]) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
        *self = rmp_serde::from_slice(buf)?;
        Ok(())
    }

    pub fn marshal(&self) -> Result<Vec<u8>, Box<dyn std::error::Error + Send + Sync>> {
        Ok(rmp_serde::to_vec(self)?)
    }
}

/// OTEL metric name constants for scanner metrics
const OTEL_SCANNER_BUCKETS_SCANNED: &str = "rustfs_scanner_buckets_scanned_total";
const OTEL_SCANNER_CYCLES: &str = "rustfs_scanner_cycles_total";
const OTEL_SCANNER_CYCLE_DURATION_SECONDS: &str = "rustfs_scanner_cycle_duration_seconds";
const OTEL_SCANNER_BUCKET_DRIVE_DURATION_SECONDS: &str = "rustfs_scanner_bucket_drive_duration_seconds";
const OTEL_SCANNER_CYCLE_TIMEOUT_TOTAL: &str = "rustfs_scanner_cycle_timeout_total";
const OTEL_SCANNER_CYCLE_LAST_PROGRESS_AGE: &str = "rustfs_scanner_cycle_last_progress_age";
const OTEL_SCANNER_LEADER_LEASE_WITHOUT_PROGRESS: &str = "rustfs_scanner_leader_lease_without_progress";

fn scan_cycle_result_label(result: u8) -> &'static str {
    match result {
        SCAN_CYCLE_RESULT_SUCCESS => SCAN_CYCLE_RESULT_SUCCESS_LABEL,
        SCAN_CYCLE_RESULT_ERROR => SCAN_CYCLE_RESULT_ERROR_LABEL,
        SCAN_CYCLE_RESULT_PARTIAL => SCAN_CYCLE_RESULT_PARTIAL_LABEL,
        SCAN_CYCLE_RESULT_SUPERSEDED => SCAN_CYCLE_RESULT_SUPERSEDED_LABEL,
        SCAN_CYCLE_RESULT_DEFERRED => SCAN_CYCLE_RESULT_DEFERRED_LABEL,
        _ => SCAN_CYCLE_RESULT_UNKNOWN_LABEL,
    }
}

fn scanner_ratio(numerator: f64, denominator: f64) -> f64 {
    if denominator <= 0.0 {
        0.0
    } else {
        (numerator / denominator).clamp(0.0, 1.0)
    }
}

pub(crate) fn unix_now_secs() -> u64 {
    SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

fn scanner_last_cycle_budget_limited(result_code: u64, partial_reason: &str) -> bool {
    result_code == u64::from(SCAN_CYCLE_RESULT_PARTIAL) && matches!(partial_reason, "runtime" | "objects" | "directories")
}

fn scanner_primary_pressure(
    current_queued_scans: u64,
    current_active_scans: u64,
    last_cycle_budget_limited: bool,
    last_cycle_disk_io_budget_wait_events: u64,
    last_cycle_throttle_sleep_events: u64,
    last_cycle_yield_events: u64,
) -> &'static str {
    if current_queued_scans > 0 {
        "queued_scans"
    } else if last_cycle_budget_limited {
        "cycle_budget"
    } else if last_cycle_disk_io_budget_wait_events > 0 {
        "disk_io_budget"
    } else if last_cycle_throttle_sleep_events > 0 || last_cycle_yield_events > 0 {
        "throttle_pause"
    } else if current_active_scans > 0 {
        "active_scans"
    } else {
        "none"
    }
}

fn scanner_pacing_pressure(metrics: &ScannerMetricsReport) -> ScannerPacingPressureSnapshot {
    let current_queued_scans = metrics
        .current_set_scans_queued
        .saturating_add(metrics.current_disk_bucket_scans_queued);
    let current_active_scans = metrics
        .current_set_scans_active
        .saturating_add(metrics.current_disk_bucket_scans_active)
        .max(usize_to_u64_saturated(metrics.active_scan_paths));
    let last_cycle_budget_limited =
        scanner_last_cycle_budget_limited(metrics.last_cycle_result_code, metrics.last_cycle_partial_reason.as_str());
    let last_cycle_pause_observed = metrics.last_cycle_throttle_sleep_events > 0
        || metrics.last_cycle_disk_io_budget_wait_events > 0
        || metrics.last_cycle_yield_events > 0;
    let last_cycle_throttle_sleep_ratio =
        scanner_ratio(metrics.last_cycle_throttle_sleep_duration_seconds, metrics.last_cycle_duration_seconds);
    let last_cycle_disk_io_budget_wait_ratio = scanner_ratio(
        metrics.last_cycle_disk_io_budget_wait_duration_seconds,
        metrics.last_cycle_duration_seconds,
    );
    let last_cycle_yield_ratio = scanner_ratio(metrics.last_cycle_yield_duration_seconds, metrics.last_cycle_duration_seconds);
    let last_cycle_total_pause_ratio = scanner_ratio(
        metrics.last_cycle_throttle_sleep_duration_seconds.max(0.0)
            + metrics.last_cycle_disk_io_budget_wait_duration_seconds.max(0.0)
            + metrics.last_cycle_yield_duration_seconds.max(0.0),
        metrics.last_cycle_duration_seconds,
    );

    ScannerPacingPressureSnapshot {
        primary_pressure: scanner_primary_pressure(
            current_queued_scans,
            current_active_scans,
            last_cycle_budget_limited,
            metrics.last_cycle_disk_io_budget_wait_events,
            metrics.last_cycle_throttle_sleep_events,
            metrics.last_cycle_yield_events,
        )
        .to_string(),
        current_queued_scans,
        current_active_scans,
        last_cycle_budget_limited,
        last_cycle_pause_observed,
        last_cycle_throttle_sleep_ratio,
        last_cycle_disk_io_budget_wait_ratio,
        last_cycle_yield_ratio,
        last_cycle_total_pause_ratio,
    }
}

const SCANNER_MAINTENANCE_CONTROL_NONE: &str = "none";
const SCANNER_MAINTENANCE_CONTROL_BLOCKED_SOURCE: &str = "blocked_source";
const SCANNER_MAINTENANCE_CONTROL_DEFERRED_SOURCE: &str = "deferred_source";
const SCANNER_MAINTENANCE_CONTROL_ACTIVE_SOURCE: &str = "active_source";
const SCANNER_MAINTENANCE_CONTROL_PACING_PRESSURE: &str = "pacing_pressure";

const SCANNER_MAINTENANCE_STATE_IDLE: &str = "idle";
const SCANNER_MAINTENANCE_STATE_ACTIVE: &str = "active";
const SCANNER_MAINTENANCE_STATE_DEFERRED: &str = "deferred";
const SCANNER_MAINTENANCE_STATE_BLOCKED: &str = "blocked";

const SCANNER_MAINTENANCE_REASON_IDLE: &str = "idle";
const SCANNER_MAINTENANCE_REASON_ACTIVE_WORK: &str = "active_work";
const SCANNER_MAINTENANCE_REASON_QUEUED_WORK: &str = "queued_work";
const SCANNER_MAINTENANCE_REASON_PARTIAL_CYCLE: &str = "partial_cycle";
const SCANNER_MAINTENANCE_REASON_MISSED_WORK: &str = "missed_work";
const SCANNER_MAINTENANCE_REASON_EXPIRY_QUEUE_BACKLOG: &str = "expiry_queue_backlog";
const SCANNER_MAINTENANCE_REASON_TRANSITION_FAILED: &str = "transition_failed";
const SCANNER_MAINTENANCE_REASON_TRANSITION_COMPENSATION_BACKLOG: &str = "transition_compensation_backlog";
const SCANNER_MAINTENANCE_REASON_TRANSITION_QUEUE_BACKLOG: &str = "transition_queue_backlog";
const SCANNER_MAINTENANCE_REASON_TRANSITION_QUEUE_FULL: &str = "transition_queue_full";

fn scanner_source_work_snapshot(work: &[ScannerSourceWorkSnapshot], source: ScannerWorkSource) -> ScannerSourceWorkSnapshot {
    work.iter()
        .find(|snapshot| snapshot.source == source.as_str())
        .cloned()
        .unwrap_or_else(|| ScannerSourceWorkSnapshot {
            source: source.as_str().to_string(),
            ..Default::default()
        })
}

fn scanner_source_partial_cycles(metrics: &ScannerMetricsReport, source: ScannerWorkSource) -> u64 {
    metrics
        .partial_cycles_by_source
        .iter()
        .find(|snapshot| snapshot.source == source.as_str())
        .map(|snapshot| snapshot.cycles)
        .unwrap_or_default()
}

fn scanner_source_has_current_work(work: &ScannerSourceWorkSnapshot) -> bool {
    work.checked > 0 || work.queued > 0 || work.executed > 0 || work.failed > 0 || work.skipped > 0 || work.missed > 0
}

fn scanner_lifecycle_transition_backlog(metrics: &ScannerMetricsReport) -> u64 {
    metrics
        .lifecycle_transition
        .current_queued
        .saturating_add(metrics.lifecycle_transition.current_active)
        .saturating_add(metrics.lifecycle_transition.compensation_pending)
        .saturating_add(metrics.lifecycle_transition.compensation_running)
}

fn scanner_lifecycle_expiry_backlog(metrics: &ScannerMetricsReport) -> u64 {
    metrics
        .lifecycle_expiry
        .current_queued
        .saturating_add(metrics.lifecycle_expiry.current_active)
}

fn scanner_source_maintenance_state(
    source: ScannerWorkSource,
    current: &ScannerSourceWorkSnapshot,
    metrics: &ScannerMetricsReport,
) -> (&'static str, &'static str, u64) {
    if current.missed > 0 {
        return (SCANNER_MAINTENANCE_STATE_BLOCKED, SCANNER_MAINTENANCE_REASON_MISSED_WORK, current.missed);
    }

    if source == ScannerWorkSource::Lifecycle && current.failed > 0 {
        return (
            SCANNER_MAINTENANCE_STATE_BLOCKED,
            SCANNER_MAINTENANCE_REASON_TRANSITION_FAILED,
            current.failed,
        );
    }

    if source == ScannerWorkSource::Lifecycle {
        let transition_backlog = scanner_lifecycle_transition_backlog(metrics);
        if metrics.lifecycle_transition.current_queue_capacity > 0
            && metrics.lifecycle_transition.current_queued >= metrics.lifecycle_transition.current_queue_capacity
        {
            return (
                SCANNER_MAINTENANCE_STATE_BLOCKED,
                SCANNER_MAINTENANCE_REASON_TRANSITION_QUEUE_FULL,
                transition_backlog,
            );
        }
    }

    if metrics.last_cycle_partial_source == source.as_str() && metrics.pacing_pressure.last_cycle_budget_limited {
        return (SCANNER_MAINTENANCE_STATE_DEFERRED, SCANNER_MAINTENANCE_REASON_PARTIAL_CYCLE, 0);
    }

    if current.queued > 0 {
        return (SCANNER_MAINTENANCE_STATE_ACTIVE, SCANNER_MAINTENANCE_REASON_QUEUED_WORK, current.queued);
    }

    if source == ScannerWorkSource::Lifecycle {
        let expiry_backlog = scanner_lifecycle_expiry_backlog(metrics);
        if expiry_backlog > 0 {
            return (
                SCANNER_MAINTENANCE_STATE_ACTIVE,
                SCANNER_MAINTENANCE_REASON_EXPIRY_QUEUE_BACKLOG,
                expiry_backlog,
            );
        }

        let compensation_backlog = metrics
            .lifecycle_transition
            .compensation_pending
            .saturating_add(metrics.lifecycle_transition.compensation_running);
        if compensation_backlog > 0 {
            return (
                SCANNER_MAINTENANCE_STATE_ACTIVE,
                SCANNER_MAINTENANCE_REASON_TRANSITION_COMPENSATION_BACKLOG,
                compensation_backlog,
            );
        }

        let transition_backlog = scanner_lifecycle_transition_backlog(metrics);
        if transition_backlog > 0 {
            return (
                SCANNER_MAINTENANCE_STATE_ACTIVE,
                SCANNER_MAINTENANCE_REASON_TRANSITION_QUEUE_BACKLOG,
                transition_backlog,
            );
        }
    }

    if scanner_source_has_current_work(current) {
        return (SCANNER_MAINTENANCE_STATE_ACTIVE, SCANNER_MAINTENANCE_REASON_ACTIVE_WORK, 0);
    }

    (SCANNER_MAINTENANCE_STATE_IDLE, SCANNER_MAINTENANCE_REASON_IDLE, 0)
}

fn scanner_maintenance_source_work(metrics: &ScannerMetricsReport) -> &[ScannerSourceWorkSnapshot] {
    if metrics.current_cycle_source_work.is_empty() {
        &metrics.last_cycle_source_work
    } else {
        &metrics.current_cycle_source_work
    }
}

fn scanner_maintenance_control(metrics: &ScannerMetricsReport) -> ScannerMaintenanceControlSnapshot {
    let mut has_blocked = false;
    let mut has_deferred = false;
    let mut has_active = false;
    let current_source_work = scanner_maintenance_source_work(metrics);

    let sources = ScannerWorkSource::all()
        .iter()
        .map(|source| {
            let current = scanner_source_work_snapshot(current_source_work, *source);
            let lifetime = scanner_source_work_snapshot(&metrics.source_work, *source);
            let partial_cycles = scanner_source_partial_cycles(metrics, *source);
            let (state, reason, backlog) = scanner_source_maintenance_state(*source, &current, metrics);

            match state {
                SCANNER_MAINTENANCE_STATE_BLOCKED => has_blocked = true,
                SCANNER_MAINTENANCE_STATE_DEFERRED => has_deferred = true,
                SCANNER_MAINTENANCE_STATE_ACTIVE => has_active = true,
                _ => {}
            }

            ScannerMaintenanceSourceSnapshot {
                source: source.as_str().to_string(),
                state: state.to_string(),
                reason: reason.to_string(),
                backlog,
                current_checked: current.checked,
                current_queued: current.queued,
                current_missed: current.missed,
                lifetime_missed: lifetime.missed,
                partial_cycles,
            }
        })
        .collect();

    let primary_control = if has_blocked {
        SCANNER_MAINTENANCE_CONTROL_BLOCKED_SOURCE
    } else if has_deferred {
        SCANNER_MAINTENANCE_CONTROL_DEFERRED_SOURCE
    } else if has_active {
        SCANNER_MAINTENANCE_CONTROL_ACTIVE_SOURCE
    } else if metrics.pacing_pressure.primary_pressure != SCANNER_MAINTENANCE_CONTROL_NONE {
        SCANNER_MAINTENANCE_CONTROL_PACING_PRESSURE
    } else {
        SCANNER_MAINTENANCE_CONTROL_NONE
    };

    ScannerMaintenanceControlSnapshot {
        primary_control: primary_control.to_string(),
        sources,
    }
}

fn duration_millis_saturated(duration: Duration) -> u64 {
    duration.as_millis().min(u64::MAX as u128) as u64
}

fn usize_to_u64_saturated(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn scaled_f64_to_u64_saturated(value: f64, scale: f64) -> u64 {
    if !value.is_finite() || value <= 0.0 {
        return 0;
    }

    (value * scale).round().clamp(0.0, u64::MAX as f64) as u64
}

pub fn emit_scan_cycle_complete(success: bool, duration: Duration) {
    let result = if success {
        SCAN_CYCLE_RESULT_SUCCESS_LABEL
    } else {
        SCAN_CYCLE_RESULT_ERROR_LABEL
    };
    global_metrics().record_scan_cycle_complete(success, duration);
    metrics::counter!(OTEL_SCANNER_CYCLES, "result" => result).increment(1);
    if success {
        metrics::gauge!(OTEL_SCANNER_CYCLE_DURATION_SECONDS).set(duration.as_secs_f64());
    }
}

pub fn emit_scan_cycle_partial(duration: Duration, reason: ScanCyclePartialReason) {
    global_metrics().record_scan_cycle_partial(duration, reason);
    metrics::counter!(OTEL_SCANNER_CYCLES, "result" => SCAN_CYCLE_RESULT_PARTIAL_LABEL).increment(1);
}

pub fn emit_scan_cycle_partial_with_source(
    duration: Duration,
    reason: ScanCyclePartialReason,
    source: Option<ScannerWorkSource>,
) {
    emit_scan_cycle_partial_with_stage(duration, reason, source, reason.budget_stage());
}

pub fn emit_scan_cycle_partial_with_stage(
    duration: Duration,
    reason: ScanCyclePartialReason,
    source: Option<ScannerWorkSource>,
    stage: Option<&'static str>,
) -> PartialCycleObservation<'static> {
    let observation = global_metrics().record_scan_cycle_partial_with_stage(duration, reason, source, stage);
    metrics::counter!(OTEL_SCANNER_CYCLES, "result" => SCAN_CYCLE_RESULT_PARTIAL_LABEL).increment(1);
    observation
}

pub fn emit_scan_cycle_superseded(duration: Duration) {
    global_metrics().record_scan_cycle_superseded(duration);
    metrics::counter!(OTEL_SCANNER_CYCLES, "result" => SCAN_CYCLE_RESULT_SUPERSEDED_LABEL).increment(1);
}

pub fn emit_scan_cycle_deferred(duration: Duration) {
    global_metrics().record_scan_cycle_deferred(duration);
    metrics::counter!(OTEL_SCANNER_CYCLES, "result" => SCAN_CYCLE_RESULT_DEFERRED_LABEL).increment(1);
}

pub fn emit_scan_bucket_drive_complete(_source: ScannerWorkSource, success: bool, bucket: &str, disk: &str, duration: Duration) {
    let result = if success { "success" } else { "error" };
    global_metrics().record_scanner_bucket_drive_result(bucket, disk, result);
    metrics::counter!(
        OTEL_SCANNER_BUCKETS_SCANNED,
        "result" => result,
        "bucket" => bucket.to_owned(),
        "disk" => disk.to_owned()
    )
    .increment(1);
    metrics::histogram!(
        OTEL_SCANNER_BUCKET_DRIVE_DURATION_SECONDS,
        "bucket" => bucket.to_owned(),
        "disk" => disk.to_owned()
    )
    .record(duration.as_secs_f64());
}

pub fn emit_scan_bucket_drive_partial(_source: ScannerWorkSource, bucket: &str, disk: &str, duration: Duration) {
    global_metrics().record_scanner_bucket_drive_result(bucket, disk, SCAN_CYCLE_RESULT_PARTIAL_LABEL);
    metrics::counter!(
        OTEL_SCANNER_BUCKETS_SCANNED,
        "result" => SCAN_CYCLE_RESULT_PARTIAL_LABEL,
        "bucket" => bucket.to_owned(),
        "disk" => disk.to_owned()
    )
    .increment(1);
    metrics::histogram!(
        OTEL_SCANNER_BUCKET_DRIVE_DURATION_SECONDS,
        "bucket" => bucket.to_owned(),
        "disk" => disk.to_owned()
    )
    .record(duration.as_secs_f64());
}

impl Metrics {
    pub fn startup(&self) -> &crate::startup::ScannerStartupObservation {
        &self.startup
    }

    pub fn scan_observation(&self) -> &ScannerScanObservation {
        &self.scan_observation
    }

    /// Start after scanner node admission, before polling the disk read future.
    /// Disk-permit and RPC waits remain included; decoding is excluded. Dropping
    /// an unfinished guard observes cancellation, not physical I/O completion.
    pub fn start_scanner_metadata_read(&self) -> ScannerMetadataReadGuard<'_> {
        self.scan_observation.start_metadata_read();
        ScannerMetadataReadGuard {
            metrics: self,
            started: std::time::Instant::now(),
            outcome: ScannerMetadataReadOutcome::Cancelled,
            bytes: 0,
        }
    }

    pub(crate) fn finish_scanner_metadata_read(&self, outcome: ScannerMetadataReadOutcome, bytes: u64, elapsed: Duration) {
        let bytes = if outcome == ScannerMetadataReadOutcome::Success {
            bytes
        } else {
            0
        };
        self.scan_observation.finish_metadata_read(outcome, bytes, elapsed);
        self.operations[Metric::ReadMetadata as usize].fetch_add(1, Ordering::Relaxed);
        self.latency[Metric::ReadMetadata as usize].add_size(elapsed, bytes);
    }

    pub fn new() -> Self {
        Self {
            startup: crate::startup::ScannerStartupObservation::default(),
            scan_observation: ScannerScanObservation::default(),
            operations: (0..Metric::Last as usize).map(|_| AtomicU64::new(0)).collect(),
            // Each slot gets its own fresh LockedLastMinuteLatency so that
            // different metrics never accidentally share state.
            latency: (0..Metric::LastRealtime as usize)
                .map(|_| LockedLastMinuteLatency::new())
                .collect(),
            actions: (0..IlmAction::ActionCount as usize).map(|_| AtomicU64::new(0)).collect(),
            actions_latency: (0..IlmAction::ActionCount as usize)
                .map(|_| LockedLastMinuteLatency::new())
                .collect(),
            current_paths: Arc::new(RwLock::new(HashMap::new())),
            cycle_info: Arc::new(RwLock::new(None)),
            last_cluster_attempt: Mutex::new(None),
            usage_publication: Mutex::new(Arc::new(ScannerUsagePublicationObservation::default())),
            current_scan_mode: AtomicU8::new(HealScanMode::Unknown as u8),
            current_scan_cycle_work_active: AtomicBool::new(false),
            remote_scan_progress: Mutex::new(Arc::new(RemoteScanProgress::default())),
            current_scan_cycle_objects_start: AtomicU64::new(0),
            current_scan_cycle_directories_start: AtomicU64::new(0),
            current_scan_cycle_bucket_drive_scans_start: AtomicU64::new(0),
            current_scan_cycle_bucket_drive_failures_start: AtomicU64::new(0),
            current_scan_cycle_yield_events_start: AtomicU64::new(0),
            current_scan_cycle_yield_duration_millis_start: AtomicU64::new(0),
            current_scan_cycle_throttle_sleep_events_start: AtomicU64::new(0),
            current_scan_cycle_throttle_sleep_duration_millis_start: AtomicU64::new(0),
            current_scan_cycle_disk_io_budget_wait_events_start: AtomicU64::new(0),
            current_scan_cycle_disk_io_budget_wait_duration_millis_start: AtomicU64::new(0),
            current_scan_cycle_ilm_actions_start: AtomicU64::new(0),
            current_scan_cycle_lifecycle_expiry_actions_start: AtomicU64::new(0),
            current_scan_cycle_lifecycle_transition_actions_start: AtomicU64::new(0),
            current_scan_cycle_heal_objects_start: AtomicU64::new(0),
            current_scan_cycle_replication_checks_start: AtomicU64::new(0),
            current_scan_cycle_usage_saves_start: AtomicU64::new(0),
            scanner_set_scan_concurrency_limit: AtomicU64::new(0),
            last_scan_cycle_set_scan_concurrency_limit: AtomicU64::new(0),
            scanner_set_scans_queued: AtomicU64::new(0),
            scanner_set_scans_active: AtomicU64::new(0),
            scanner_disk_bucket_scan_states: Mutex::new(HashMap::new()),
            scanner_bucket_drive_results: Mutex::new(ScannerBucketDriveResults::default()),
            scanner_active_bucket_drive_scans: Mutex::new(HashMap::new()),
            scanner_bucket_drive_result_clock: AtomicU64::new(0),
            current_scan_cycle_bucket_drive_results_start: Mutex::new(HashMap::new()),
            last_scan_cycle_bucket_drive_results: Mutex::new(Vec::new()),
            scanner_leader_lock_state: RwLock::new("unknown".to_string()),
            scanner_leader_lock_held: AtomicBool::new(false),
            scanner_leader_lock_last_error: RwLock::new(String::new()),
            scanner_leader_lock_last_update_unix_secs: AtomicU64::new(0),
            last_scan_cycle: Mutex::new(LastScanCycle::default()),
            last_scan_cycle_end_unix_secs: AtomicU64::new(0),
            last_scan_cycle_objects_scanned: AtomicU64::new(0),
            last_scan_cycle_directories_scanned: AtomicU64::new(0),
            lifetime_versions_scanned: AtomicU64::new(0),
            last_scan_cycle_bucket_drive_scans: AtomicU64::new(0),
            last_scan_cycle_bucket_drive_failures: AtomicU64::new(0),
            last_scan_cycle_yield_events: AtomicU64::new(0),
            last_scan_cycle_yield_duration_millis: AtomicU64::new(0),
            last_scan_cycle_throttle_sleep_events: AtomicU64::new(0),
            last_scan_cycle_throttle_sleep_duration_millis: AtomicU64::new(0),
            last_scan_cycle_disk_io_budget_wait_events: AtomicU64::new(0),
            last_scan_cycle_disk_io_budget_wait_duration_millis: AtomicU64::new(0),
            last_scan_cycle_ilm_actions: AtomicU64::new(0),
            last_scan_cycle_lifecycle_expiry_actions: AtomicU64::new(0),
            last_scan_cycle_lifecycle_transition_actions: AtomicU64::new(0),
            last_scan_cycle_heal_objects: AtomicU64::new(0),
            last_scan_cycle_replication_checks: AtomicU64::new(0),
            last_scan_cycle_usage_saves: AtomicU64::new(0),
            completed_scan_cycles: AtomicU64::new(0),
            failed_scan_cycles: AtomicU64::new(0),
            superseded_scan_cycles: AtomicU64::new(0),
            partial_scan_cycles_unknown: AtomicU64::new(0),
            partial_scan_cycles_runtime: AtomicU64::new(0),
            partial_scan_cycles_objects: AtomicU64::new(0),
            partial_scan_cycles_directories: AtomicU64::new(0),
            partial_scan_cycles_cache_cycle_ahead: AtomicU64::new(0),
            partial_scan_cycles_activity_unverified: AtomicU64::new(0),
            partial_scan_cycles_incomplete_coverage: AtomicU64::new(0),
            partial_scan_cycles_cancelled: AtomicU64::new(0),
            partial_scan_cycles_by_source: ScannerWorkSource::all().iter().map(|_| AtomicU64::new(0)).collect(),
            scanner_yield_duration_millis: AtomicU64::new(0),
            scanner_throttle_sleep_duration_millis: AtomicU64::new(0),
            scanner_disk_io_budget_wait_events: AtomicU64::new(0),
            scanner_disk_io_budget_wait_duration_millis: AtomicU64::new(0),
            scanner_disk_io_budget_last_wait_unix_secs: AtomicU64::new(0),
            scanner_ilm_actions: AtomicU64::new(0),
            scanner_lifecycle_expiry_actions: AtomicU64::new(0),
            scanner_lifecycle_transition_actions: AtomicU64::new(0),
            scanner_expiry_queue_capacity: AtomicU64::new(0),
            scanner_expiry_queued: AtomicU64::new(0),
            scanner_expiry_active: AtomicU64::new(0),
            scanner_expiry_workers: AtomicU64::new(0),
            scanner_expiry_queue_missed: AtomicU64::new(0),
            scanner_expiry_queued_total: AtomicU64::new(0),
            scanner_expiry_missed_total: AtomicU64::new(0),
            scanner_expiry_blocked_total: AtomicU64::new(0),
            scanner_expiry_not_enqueued_total: AtomicU64::new(0),
            scanner_expiry_delete_failed_total: AtomicU64::new(0),
            scanner_transition_queue_capacity: AtomicU64::new(0),
            scanner_transition_queued: AtomicU64::new(0),
            scanner_transition_active: AtomicU64::new(0),
            scanner_transition_workers: AtomicU64::new(0),
            scanner_transition_queue_full: AtomicU64::new(0),
            scanner_transition_queue_send_timeout: AtomicU64::new(0),
            scanner_transition_compensation_scheduled: AtomicU64::new(0),
            scanner_transition_compensation_pending: AtomicU64::new(0),
            scanner_transition_compensation_running: AtomicU64::new(0),
            scanner_transition_queued_total: AtomicU64::new(0),
            scanner_transition_missed_total: AtomicU64::new(0),
            scanner_transition_completed: AtomicU64::new(0),
            tier_requests: std::array::from_fn(|_| AtomicU64::new(0)),
            scanner_transition_failed: AtomicU64::new(0),
            scanner_throttle_idle_mode_enabled: AtomicBool::new(false),
            scanner_throttle_sleep_factor_micros: AtomicU64::new(0),
            scanner_throttle_max_sleep_millis: AtomicU64::new(0),
            scanner_yield_every_n_objects: AtomicU64::new(0),
            scanner_cycle_interval_millis: AtomicU64::new(0),
            scanner_cycle_max_duration_millis: AtomicU64::new(0),
            scanner_cycle_max_objects: AtomicU64::new(0),
            scanner_cycle_max_directories: AtomicU64::new(0),
            scanner_cycle_timeout_total: AtomicU64::new(0),
            scanner_cycle_recovery_required_total: AtomicU64::new(0),
            scanner_cycle_last_progress_age_seconds: AtomicU64::new(0),
            scanner_leader_lease_without_progress: AtomicBool::new(false),
            scanner_bitrot_cycle_enabled: AtomicBool::new(false),
            scanner_bitrot_cycle_millis: AtomicU64::new(0),
            scanner_env_managed_config: Mutex::new(None),
            scanner_node_enabled: Mutex::new(None),
            scanner_checkpoint: Mutex::new(None),
            scanner_checkpoints_persisted: Mutex::new(BTreeMap::new()),
            scanner_checkpoint_save_failures: AtomicU64::new(0),
            scanner_progress_prepare_timeouts: AtomicU64::new(0),
            scanner_progress_writes: AtomicU64::new(0),
            scanner_progress_write_failures: AtomicU64::new(0),
            scanner_checkpoint_used: AtomicU64::new(0),
            scanner_checkpoint_cleared: AtomicU64::new(0),
            scanner_checkpoint_ignored: AtomicU64::new(0),
            scanner_checkpoint_stale: AtomicU64::new(0),
            scanner_dirty_usage_pending_buckets: AtomicU64::new(0),
            scanner_dirty_usage_last_mark_unix_secs: AtomicU64::new(0),
            scanner_dirty_usage_last_clear_unix_secs: AtomicU64::new(0),
            scanner_dirty_usage_last_cycle_dirty_buckets: AtomicU64::new(0),
            scanner_dirty_usage_last_cycle_cleared_buckets: AtomicU64::new(0),
            usage_candidates: std::array::from_fn(|_| AtomicU64::new(0)),
            scanner_usage_last_save_unix_secs: AtomicU64::new(0),
            scanner_usage_last_durable_success_unix_secs: AtomicU64::new(0),
            scanner_usage_last_publication_unix_secs: AtomicU64::new(0),
            scanner_usage_last_publication_state: Mutex::new(String::new()),
            scanner_usage_last_publication_reason: Mutex::new(String::new()),
            scanner_guardrail_veto_total: AtomicU64::new(0),
            scanner_guardrail_last_veto_unix_secs: AtomicU64::new(0),
            scanner_guardrail_last_veto_reason: Mutex::new(String::new()),
            scanner_scope_fallback_total: AtomicU64::new(0),
            scanner_scope_fallback_last_unix_secs: AtomicU64::new(0),
            scanner_scope_fallback_last_reason: Mutex::new(String::new()),
            scanner_usage_last_save_result: AtomicU8::new(ScannerUsageSaveResult::Unknown as u8),
            scanner_usage_deferred_pending: AtomicBool::new(false),
            scanner_usage_deferred_total: AtomicU64::new(0),
            scanner_usage_last_deferred_unix_secs: AtomicU64::new(0),
            scanner_usage_last_deferred_reason: Mutex::new(String::new()),
            scanner_source_work: ScannerWorkSource::all()
                .iter()
                .map(|_| ScannerSourceWorkCounters::default())
                .collect(),
            current_scan_cycle_source_work_start: ScannerWorkSource::all()
                .iter()
                .map(|_| ScannerSourceWorkCounters::default())
                .collect(),
            last_scan_cycle_source_work: ScannerWorkSource::all()
                .iter()
                .map(|_| ScannerSourceWorkCounters::default())
                .collect(),
            scanner_replication_repair_work: ScannerReplicationRepairKind::all()
                .iter()
                .map(|_| ScannerSourceWorkCounters::default())
                .collect(),
            current_scan_cycle_replication_repair_work_start: ScannerReplicationRepairKind::all()
                .iter()
                .map(|_| ScannerSourceWorkCounters::default())
                .collect(),
            last_scan_cycle_replication_repair_work: ScannerReplicationRepairKind::all()
                .iter()
                .map(|_| ScannerSourceWorkCounters::default())
                .collect(),
            partial_scan_cycles: AtomicU64::new(0),
        }
    }

    // -----------------------------------------------------------------------
    // Metric recording helpers
    //
    // All of these are now pure sync closures.  No tokio::spawn, no heap-
    // allocated future, no scheduler overhead — just an atomic increment and a
    // std-mutex lock for fewer than ~10 ns of work.
    // -----------------------------------------------------------------------

    /// Return a closure that records one observation of `metric` (with
    /// optional caller-supplied metadata).  Call it once the operation ends.
    pub fn log(metric: Metric) -> impl Fn(&HashMap<String, String>) {
        let metric_idx = metric as usize;
        let start = SystemTime::now();
        move |_custom: &HashMap<String, String>| {
            let duration = SystemTime::now().duration_since(start).unwrap_or_default();
            let m = global_metrics();
            m.operations[metric_idx].fetch_add(1, Ordering::Relaxed);
            m.record_source_work_for_metric(metric, 1);
            if metric_idx < Metric::LastRealtime as usize {
                m.latency[metric_idx].add(duration);
            }
        }
    }

    /// Return a closure that records one observation of `metric` together with
    /// a byte count.  Call `done(size_bytes)` when the operation ends.
    pub fn time_size(metric: Metric) -> impl Fn(u64) {
        let metric_idx = metric as usize;
        let start = SystemTime::now();
        move |size: u64| {
            let duration = SystemTime::now().duration_since(start).unwrap_or_default();
            let m = global_metrics();
            m.operations[metric_idx].fetch_add(1, Ordering::Relaxed);
            m.record_source_work_for_metric(metric, 1);
            if metric_idx < Metric::LastRealtime as usize {
                m.latency[metric_idx].add_size(duration, size);
            }
        }
    }

    /// Return a closure that records one observation of `metric`.
    /// Call `done()` when the operation ends.
    pub fn time(metric: Metric) -> impl Fn() {
        let metric_idx = metric as usize;
        let start = SystemTime::now();
        move || {
            let duration = SystemTime::now().duration_since(start).unwrap_or_default();
            let m = global_metrics();
            m.operations[metric_idx].fetch_add(1, Ordering::Relaxed);
            m.record_source_work_for_metric(metric, 1);
            if metric_idx < Metric::LastRealtime as usize {
                m.latency[metric_idx].add(duration);
            }
        }
    }

    /// Return a two-stage closure: first call takes an item count, second call
    /// (returned closure) fires when the batch of `count` operations ends.
    pub fn time_n(metric: Metric) -> Box<dyn Fn(usize) -> Box<dyn Fn() + Send + Sync> + Send + Sync> {
        let metric_idx = metric as usize;
        let start = SystemTime::now();
        Box::new(move |count: usize| {
            Box::new(move || {
                let duration = SystemTime::now().duration_since(start).unwrap_or_default();
                let count = usize_to_u64_saturated(count);
                let m = global_metrics();
                m.operations[metric_idx].fetch_add(count, Ordering::Relaxed);
                m.record_source_work_for_metric(metric, count);
                if metric_idx < Metric::LastRealtime as usize {
                    m.latency[metric_idx].add(duration);
                }
            })
        })
    }

    /// Return a two-stage closure for ILM actions: first call takes a version
    /// count, second call fires when the action completes.
    pub fn time_ilm(a: IlmAction) -> Box<dyn Fn(u64) -> Box<dyn Fn() + Send + Sync> + Send + Sync> {
        let a_idx = a as usize;
        if a_idx == IlmAction::NoneAction as usize || a_idx >= IlmAction::ActionCount as usize {
            return Box::new(|_| Box::new(|| {}));
        }
        let start = SystemTime::now();
        Box::new(move |versions: u64| {
            Box::new(move || {
                let duration = SystemTime::now().duration_since(start).unwrap_or_default();
                let metric_idx = Metric::Ilm as usize;
                let m = global_metrics();
                m.operations[metric_idx].fetch_add(versions, Ordering::Relaxed);
                m.actions[a_idx].fetch_add(versions, Ordering::Relaxed);
                m.actions_latency[a_idx].add(duration);
            })
        })
    }

    /// Record a single observation of `metric` with a caller-supplied duration.
    /// No longer async — nothing inside requires it.
    pub fn inc_time(metric: Metric, duration: Duration) {
        let metric_idx = metric as usize;
        let m = global_metrics();
        m.operations[metric_idx].fetch_add(1, Ordering::Relaxed);
        m.record_source_work_for_metric(metric, 1);
        if metric_idx < Metric::LastRealtime as usize {
            m.latency[metric_idx].add(duration);
        }
    }

    pub fn record_scanner_yield(&self, duration: Duration) {
        let metric_idx = Metric::Yield as usize;
        self.operations[metric_idx].fetch_add(1, Ordering::Relaxed);
        if metric_idx < Metric::LastRealtime as usize {
            self.latency[metric_idx].add(duration);
        }
        let duration_millis = duration_millis_saturated(duration);
        let _ = self
            .scanner_yield_duration_millis
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(duration_millis))
            });
    }

    pub fn record_scanner_throttle_sleep(&self, duration: Duration) {
        let metric_idx = Metric::ThrottleSleep as usize;
        self.operations[metric_idx].fetch_add(1, Ordering::Relaxed);
        if metric_idx < Metric::LastRealtime as usize {
            self.latency[metric_idx].add(duration);
        }
        let duration_millis = duration_millis_saturated(duration);
        let _ = self
            .scanner_throttle_sleep_duration_millis
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(duration_millis))
            });
    }

    /// Record one wait imposed by a per-disk background I/O budget.
    pub fn record_scanner_disk_io_budget_wait(&self, duration: Duration) {
        self.scanner_disk_io_budget_wait_events.fetch_add(1, Ordering::Relaxed);
        let duration_millis = duration_millis_saturated(duration);
        let _ = self
            .scanner_disk_io_budget_wait_duration_millis
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
                Some(current.saturating_add(duration_millis))
            });
        self.scanner_disk_io_budget_last_wait_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
    }

    pub fn record_scanner_ilm_action(&self, count: u64) {
        self.scanner_ilm_actions.fetch_add(count, Ordering::Relaxed);
        self.record_scanner_source_executed(ScannerWorkSource::Lifecycle, count);
    }

    pub fn record_scanner_lifecycle_action(&self, action: IlmAction, count: u64) {
        self.record_scanner_ilm_action(count);
        match action {
            IlmAction::TransitionAction | IlmAction::TransitionVersionAction => {
                self.scanner_lifecycle_transition_actions.fetch_add(count, Ordering::Relaxed);
            }
            _ if action.delete() => {
                self.scanner_lifecycle_expiry_actions.fetch_add(count, Ordering::Relaxed);
            }
            _ => {}
        }
    }

    pub fn record_scanner_ilm_enqueue_result(&self, count: u64, queued: bool) {
        if queued {
            self.record_scanner_source_queued(ScannerWorkSource::Lifecycle, count);
        } else {
            self.record_scanner_source_missed(ScannerWorkSource::Lifecycle, count);
        }
    }

    pub fn record_scanner_expiry_enqueue_result(&self, count: u64, queued: bool) {
        self.record_scanner_ilm_enqueue_result(count, queued);
        if queued {
            self.scanner_expiry_queued_total.fetch_add(count, Ordering::Relaxed);
        } else {
            self.scanner_expiry_missed_total.fetch_add(count, Ordering::Relaxed);
            self.scanner_expiry_not_enqueued_total.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub fn record_scanner_expiry_blocked(&self, count: u64) {
        self.scanner_expiry_blocked_total.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_scanner_expiry_delete_failed(&self, count: u64) {
        self.scanner_expiry_delete_failed_total.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_scanner_transition_enqueue_result(&self, count: u64, queued: bool) {
        self.record_scanner_ilm_enqueue_result(count, queued);
        if queued {
            self.scanner_transition_queued_total.fetch_add(count, Ordering::Relaxed);
        } else {
            self.scanner_transition_missed_total.fetch_add(count, Ordering::Relaxed);
        }
    }

    pub fn record_scanner_lifecycle_expiry_state(&self, state: ScannerLifecycleExpiryStateUpdate) {
        self.scanner_expiry_queue_capacity
            .store(state.queue_capacity, Ordering::Relaxed);
        self.scanner_expiry_queued.store(state.queued, Ordering::Relaxed);
        self.scanner_expiry_active.store(state.active, Ordering::Relaxed);
        self.scanner_expiry_workers.store(state.workers, Ordering::Relaxed);
        self.scanner_expiry_queue_missed.store(state.queue_missed, Ordering::Relaxed);
    }

    pub fn record_scanner_lifecycle_transition_state(&self, state: ScannerLifecycleTransitionStateUpdate) {
        self.scanner_transition_queue_capacity
            .store(state.queue_capacity, Ordering::Relaxed);
        self.scanner_transition_queued.store(state.queued, Ordering::Relaxed);
        self.scanner_transition_active.store(state.active, Ordering::Relaxed);
        self.scanner_transition_workers.store(state.workers, Ordering::Relaxed);
        self.scanner_transition_queue_full.store(state.queue_full, Ordering::Relaxed);
        self.scanner_transition_queue_send_timeout
            .store(state.queue_send_timeout, Ordering::Relaxed);
        self.scanner_transition_compensation_scheduled
            .store(state.compensation_scheduled, Ordering::Relaxed);
        self.scanner_transition_compensation_pending
            .store(state.compensation_pending, Ordering::Relaxed);
        self.scanner_transition_compensation_running
            .store(state.compensation_running, Ordering::Relaxed);
    }

    /// Count one completed remote tier request.
    ///
    /// Called once per request at the single point where every warm backend
    /// call returns, so a retried request is counted once per attempt and a
    /// successful attempt is never also counted as a failure.
    pub fn record_tier_request(&self, operation: TierRequestOperation, outcome: TierRequestOutcome) {
        let slot = operation.index() * TierRequestOutcome::ALL.len() + outcome.index();
        self.tier_requests[slot].fetch_add(1, Ordering::Relaxed);
    }

    /// Every operation/outcome cell, including the zero ones, so a scrape has
    /// a stable series set from the first request onward.
    pub fn tier_request_counts(&self) -> Vec<TierRequestCount> {
        let mut counts = Vec::with_capacity(TIER_REQUEST_COUNTER_SLOTS);
        for operation in TierRequestOperation::ALL {
            for outcome in TierRequestOutcome::ALL {
                let slot = operation.index() * TierRequestOutcome::ALL.len() + outcome.index();
                counts.push(TierRequestCount {
                    operation,
                    outcome,
                    count: self.tier_requests[slot].load(Ordering::Relaxed),
                });
            }
        }
        counts
    }

    pub fn record_scanner_transition_completed(&self, count: u64) {
        self.scanner_transition_completed.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_scanner_transition_failed(&self, count: u64) {
        self.scanner_transition_failed.fetch_add(count, Ordering::Relaxed);
        self.record_scanner_source_failed(ScannerWorkSource::Lifecycle, count);
        if !self.current_scan_cycle_work_active.load(Ordering::Acquire) {
            self.record_last_cycle_scanner_source_work(ScannerWorkSource::Lifecycle, ScannerSourceWorkUpdate::failed(count));
        }
    }

    pub fn record_scanner_env_managed_config(&self, keys: Vec<String>) {
        *self
            .scanner_env_managed_config
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(keys);
    }

    pub fn record_scanner_enabled(&self, enabled: bool) {
        *self
            .scanner_node_enabled
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(enabled);
    }

    pub fn record_scanner_checkpoint_set(&self, version: u16, resume_after: impl Into<String>, reason: impl Into<String>) {
        let checkpoint = ScannerCheckpointReport {
            version,
            resume_after: resume_after.into(),
            reason: reason.into(),
            last_event: SCANNER_CHECKPOINT_EVENT_SET.to_string(),
        };
        match self.scanner_checkpoint.lock() {
            Ok(mut current) => *current = Some(checkpoint),
            Err(poisoned) => *poisoned.into_inner() = Some(checkpoint),
        }
    }

    /// Keep only the latest confirmed periodic save per set on this process.
    pub fn record_scanner_checkpoint_saved(
        &self,
        pool_index: usize,
        set_index: usize,
        bucket: &str,
        checkpoint: Option<ScannerCheckpointReport>,
    ) {
        let mut saved = self
            .scanner_checkpoints_persisted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        saved.insert(
            (pool_index, set_index),
            ScannerPersistedCheckpointReport {
                pool_index,
                set_index,
                bucket: bucket.to_string(),
                saved_unix_secs: unix_now_secs(),
                checkpoint,
            },
        );
    }

    pub fn record_scanner_checkpoint_save_failed(&self) {
        self.scanner_checkpoint_save_failures.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_scanner_checkpoint_used(&self) {
        self.scanner_checkpoint_used.fetch_add(1, Ordering::Relaxed);
        self.update_scanner_checkpoint_event(SCANNER_CHECKPOINT_EVENT_USED);
    }

    pub fn record_scanner_progress_prepare_timeout(&self) {
        self.scanner_progress_prepare_timeouts.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_scanner_progress_write(&self, success: bool) {
        if success {
            self.scanner_progress_writes.fetch_add(1, Ordering::Relaxed);
        } else {
            self.scanner_progress_write_failures.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_scanner_checkpoint_cleared(&self) {
        self.scanner_checkpoint_cleared.fetch_add(1, Ordering::Relaxed);
        match self.scanner_checkpoint.lock() {
            Ok(mut current) => *current = None,
            Err(poisoned) => *poisoned.into_inner() = None,
        }
    }

    pub fn record_scanner_checkpoint_ignored(&self) {
        self.scanner_checkpoint_ignored.fetch_add(1, Ordering::Relaxed);
        self.update_scanner_checkpoint_event(SCANNER_CHECKPOINT_EVENT_IGNORED);
    }

    pub fn record_scanner_checkpoint_stale(&self) {
        self.scanner_checkpoint_stale.fetch_add(1, Ordering::Relaxed);
        self.update_scanner_checkpoint_event(SCANNER_CHECKPOINT_EVENT_STALE);
    }

    pub fn record_scanner_dirty_usage_pending(&self, pending_buckets: u64) {
        self.scanner_dirty_usage_pending_buckets
            .store(pending_buckets, Ordering::Relaxed);
        if pending_buckets > 0 {
            self.scanner_dirty_usage_last_mark_unix_secs
                .store(unix_now_secs(), Ordering::Relaxed);
        }
    }

    pub fn record_scanner_dirty_usage_clear(&self, pending_buckets: u64) {
        self.scanner_dirty_usage_pending_buckets
            .store(pending_buckets, Ordering::Relaxed);
        self.scanner_dirty_usage_last_clear_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
    }

    pub fn record_scanner_dirty_usage_cycle_snapshot(&self, dirty_buckets: u64) {
        self.scanner_dirty_usage_last_cycle_dirty_buckets
            .store(dirty_buckets, Ordering::Relaxed);
        self.scanner_dirty_usage_last_cycle_cleared_buckets
            .store(0, Ordering::Relaxed);
    }

    pub fn record_scanner_dirty_usage_cycle_clear(&self, cleared_buckets: u64, pending_buckets: u64) {
        self.scanner_dirty_usage_last_cycle_cleared_buckets
            .store(cleared_buckets, Ordering::Relaxed);
        self.scanner_dirty_usage_pending_buckets
            .store(pending_buckets, Ordering::Relaxed);
        if cleared_buckets > 0 {
            self.scanner_dirty_usage_last_clear_unix_secs
                .store(unix_now_secs(), Ordering::Relaxed);
        }
    }

    /// Record exactly one normal return from a candidate builder. Accepted does
    /// not mean published or durable. Like other scanner metrics, the local
    /// report remains available when no OTEL recorder is installed.
    pub fn record_usage_candidate(&self, kind: ScannerUsageCandidateKind, outcome: ScannerUsageCandidateOutcome) {
        let slot = kind.index() * ScannerUsageCandidateOutcome::ALL.len() + outcome.index();
        self.usage_candidates[slot].fetch_add(1, Ordering::Relaxed);
        metrics::counter!(
            "rustfs_scanner_usage_candidates_total",
            "kind" => kind.as_label(),
            "outcome" => outcome.as_label()
        )
        .increment(1);
    }

    /// Read the bounded counters without resetting them. Cells are loaded
    /// independently and do not form a transactional snapshot.
    pub fn usage_candidate_counts(&self) -> Vec<ScannerUsageCandidateCount> {
        let mut counts = Vec::with_capacity(USAGE_CANDIDATE_COUNTER_SLOTS);
        for kind in ScannerUsageCandidateKind::ALL {
            for outcome in ScannerUsageCandidateOutcome::ALL {
                let slot = kind.index() * ScannerUsageCandidateOutcome::ALL.len() + outcome.index();
                counts.push(ScannerUsageCandidateCount {
                    kind,
                    outcome,
                    count: self.usage_candidates[slot].load(Ordering::Relaxed),
                });
            }
        }
        counts
    }

    pub fn record_scanner_usage_save_result(&self, result: ScannerUsageSaveResult) {
        self.scanner_usage_last_save_result.store(result as u8, Ordering::Relaxed);
        self.scanner_usage_last_save_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
    }

    /// Record an intentional retryable usage publication deferral separately
    /// from the last durable save result.
    pub fn record_scanner_usage_deferred(&self, reason: impl Into<String>) {
        let reason = reason.into();
        self.record_scanner_usage_publication("deferred", reason.clone());
        self.scanner_usage_deferred_pending.store(true, Ordering::Release);
        self.scanner_usage_deferred_total.fetch_add(1, Ordering::Relaxed);
        self.scanner_usage_last_deferred_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
        let mut last_reason = match self.scanner_usage_last_deferred_reason.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *last_reason = reason;
    }

    /// Record an attributed cluster-activity guardrail veto (`<field>@<host>`)
    /// so an operator can tell a rebalance or a PUT tail from a broken probe.
    pub fn record_scanner_guardrail_veto(&self, reason: impl Into<String>) {
        self.scanner_guardrail_veto_total.fetch_add(1, Ordering::Relaxed);
        self.scanner_guardrail_last_veto_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
        let mut last_reason = match self.scanner_guardrail_last_veto_reason.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *last_reason = reason.into();
    }

    /// Record a cycle that could have been scoped to its dirty buckets but
    /// walked the whole namespace, so an operator can tell why scoped
    /// convergence is not happening.
    pub fn record_scanner_scope_fallback(&self, reason: impl Into<String>) {
        let reason = reason.into();
        self.scan_observation.record_scope_fallback(&reason);
        self.scanner_scope_fallback_total.fetch_add(1, Ordering::Relaxed);
        self.scanner_scope_fallback_last_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
        let mut last_reason = match self.scanner_scope_fallback_last_reason.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *last_reason = reason;
    }

    pub fn record_scanner_usage_durable_success(&self) {
        self.record_scanner_usage_publication("success", "");
        self.scanner_usage_last_durable_success_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
        self.scanner_usage_deferred_pending.store(false, Ordering::Release);
    }

    pub fn record_scanner_usage_publication(&self, state: &str, reason: impl Into<String>) {
        self.scanner_usage_last_publication_unix_secs
            .store(unix_now_secs(), Ordering::Relaxed);
        let mut publication_state = match self.scanner_usage_last_publication_state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *publication_state = state.to_string();
        let mut publication_reason = match self.scanner_usage_last_publication_reason.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        *publication_reason = reason.into();
    }

    pub fn record_scanner_source_work(&self, source: ScannerWorkSource, work: ScannerSourceWorkUpdate) {
        if let Some(counters) = self.scanner_source_work.get(source.index()) {
            counters.add(work);
        }
    }

    pub fn record_scanner_replication_repair_work(&self, kind: ScannerReplicationRepairKind, work: ScannerSourceWorkUpdate) {
        if let Some(counters) = self.scanner_replication_repair_work.get(kind.index()) {
            counters.add(work);
        }
    }

    /// Record the site runtime's durable admission decision. Replaying an existing operation does not queue a new run.
    pub fn record_site_resync_admission<E>(&self, result: &Result<bool, E>) {
        let work = ScannerSourceWorkUpdate {
            checked: 1,
            queued: u64::from(matches!(result, Ok(true))),
            skipped: u64::from(matches!(result, Ok(false))),
            missed: u64::from(result.is_err()),
            ..Default::default()
        };
        self.record_scanner_source_work(ScannerWorkSource::SiteReplication, work);
        self.record_scanner_replication_repair_work(ScannerReplicationRepairKind::SiteActiveResync, work);
    }

    fn record_last_cycle_scanner_source_work(&self, source: ScannerWorkSource, work: ScannerSourceWorkUpdate) {
        if let Some(counters) = self.last_scan_cycle_source_work.get(source.index()) {
            counters.add(work);
        }
    }

    pub fn record_scanner_source_checked(&self, source: ScannerWorkSource, count: u64) {
        self.record_scanner_source_work(source, ScannerSourceWorkUpdate::checked(count));
    }

    /// Record `count` object versions walked by the data scanner.
    ///
    /// Every version the scanner visits is counted here, independent of
    /// lifecycle configuration, so `rustfs_scanner_versions_scanned_total`
    /// reflects real scan coverage even on clusters with no ILM rules. ILM
    /// evaluation coverage is recorded separately via the `Lifecycle` source's
    /// `checked` counter and surfaces as `rustfs_ilm_versions_scanned_total`.
    pub fn record_scanner_versions_scanned(&self, count: u64) {
        self.lifetime_versions_scanned.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_scanner_source_queued(&self, source: ScannerWorkSource, count: u64) {
        self.record_scanner_source_work(source, ScannerSourceWorkUpdate::queued(count));
    }

    pub fn record_scanner_source_executed(&self, source: ScannerWorkSource, count: u64) {
        self.record_scanner_source_work(source, ScannerSourceWorkUpdate::executed(count));
    }

    pub fn record_scanner_source_failed(&self, source: ScannerWorkSource, count: u64) {
        self.record_scanner_source_work(source, ScannerSourceWorkUpdate::failed(count));
    }

    pub fn record_scanner_source_missed(&self, source: ScannerWorkSource, count: u64) {
        self.record_scanner_source_work(source, ScannerSourceWorkUpdate::missed(count));
    }

    fn update_scanner_checkpoint_event(&self, event: &str) {
        match self.scanner_checkpoint.lock() {
            Ok(mut current) => {
                if let Some(checkpoint) = current.as_mut() {
                    checkpoint.last_event = event.to_string();
                }
            }
            Err(poisoned) => {
                let mut current = poisoned.into_inner();
                if let Some(checkpoint) = current.as_mut() {
                    checkpoint.last_event = event.to_string();
                }
            }
        }
    }

    fn record_source_work_for_metric(&self, metric: Metric, count: u64) {
        match metric {
            Metric::ScanObject | Metric::ScanFolder => {
                self.record_scanner_source_checked(ScannerWorkSource::Usage, count);
            }
            Metric::SaveUsage => {
                self.record_scanner_source_executed(ScannerWorkSource::Usage, count);
            }
            Metric::CheckReplication => {
                self.record_scanner_source_checked(ScannerWorkSource::BucketReplication, count);
            }
            Metric::HealCheck => {
                self.record_scanner_source_checked(ScannerWorkSource::Heal, count);
            }
            _ => {}
        }
    }

    pub fn record_scan_bucket_drive_start(&self, source: ScannerWorkSource, bucket: &str, drive: &str) {
        self.operations[Metric::ScanBucketDriveStart as usize].fetch_add(1, Ordering::Relaxed);
        if bucket.is_empty() || drive.is_empty() {
            return;
        }
        let key = ScannerActiveBucketDriveKey {
            source: source.as_str().to_string(),
            bucket: bucket.to_string(),
            drive: drive.to_string(),
        };
        let mut active = self
            .scanner_active_bucket_drive_scans
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        active
            .entry(key)
            .and_modify(|value| value.count = value.count.saturating_add(1))
            .or_insert(ScannerActiveBucketDriveValue {
                count: 1,
                started_at: Timestamp::now(),
            });
    }

    pub fn record_scan_bucket_drive_end(&self, source: ScannerWorkSource, bucket: &str, drive: &str) {
        let key = ScannerActiveBucketDriveKey {
            source: source.as_str().to_string(),
            bucket: bucket.to_string(),
            drive: drive.to_string(),
        };
        let mut active = self
            .scanner_active_bucket_drive_scans
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(value) = active.get_mut(&key) {
            value.count = value.count.saturating_sub(1);
            if value.count == 0 {
                active.remove(&key);
            }
        }
    }

    pub fn record_scan_bucket_drive_failure(&self) {
        self.operations[Metric::ScanBucketDriveFailure as usize].fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_scanner_throttle_config(
        &self,
        idle_mode_enabled: bool,
        sleep_factor: f64,
        max_sleep: Duration,
        yield_every_n_objects: u64,
    ) {
        self.scanner_throttle_idle_mode_enabled
            .store(idle_mode_enabled, Ordering::Relaxed);
        self.scanner_throttle_sleep_factor_micros
            .store(scaled_f64_to_u64_saturated(sleep_factor, 1_000_000.0), Ordering::Relaxed);
        self.scanner_throttle_max_sleep_millis
            .store(duration_millis_saturated(max_sleep), Ordering::Relaxed);
        self.scanner_yield_every_n_objects
            .store(yield_every_n_objects, Ordering::Relaxed);
    }

    pub fn record_scanner_cycle_config(
        &self,
        cycle_interval: Duration,
        bitrot_cycle: Option<Duration>,
        cycle_max_duration: Option<Duration>,
        cycle_max_objects: Option<u64>,
        cycle_max_directories: Option<u64>,
    ) {
        self.scanner_cycle_interval_millis
            .store(duration_millis_saturated(cycle_interval), Ordering::Relaxed);
        self.scanner_cycle_max_duration_millis
            .store(cycle_max_duration.map(duration_millis_saturated).unwrap_or_default(), Ordering::Relaxed);
        self.scanner_cycle_max_objects
            .store(cycle_max_objects.unwrap_or_default(), Ordering::Relaxed);
        self.scanner_cycle_max_directories
            .store(cycle_max_directories.unwrap_or_default(), Ordering::Relaxed);
        self.scanner_bitrot_cycle_enabled
            .store(bitrot_cycle.is_some(), Ordering::Relaxed);
        self.scanner_bitrot_cycle_millis
            .store(bitrot_cycle.map(duration_millis_saturated).unwrap_or_default(), Ordering::Relaxed);
    }

    pub fn record_scanner_cycle_timeout(&self, recovery_required: bool, progress_age: Duration) {
        self.scanner_cycle_timeout_total.fetch_add(1, Ordering::Relaxed);
        if recovery_required {
            self.scanner_cycle_recovery_required_total.fetch_add(1, Ordering::Relaxed);
        }
        self.scanner_cycle_last_progress_age_seconds
            .store(progress_age.as_secs(), Ordering::Relaxed);
        self.scanner_leader_lease_without_progress.store(true, Ordering::Relaxed);
        metrics::counter!(OTEL_SCANNER_CYCLE_TIMEOUT_TOTAL).increment(1);
        metrics::gauge!(OTEL_SCANNER_CYCLE_LAST_PROGRESS_AGE).set(progress_age.as_secs_f64());
        metrics::gauge!(OTEL_SCANNER_LEADER_LEASE_WITHOUT_PROGRESS).set(1.0);
    }

    pub fn record_scanner_set_scan_state(&self, concurrency_limit: Option<usize>, queued: Option<usize>, active: Option<usize>) {
        if let Some(concurrency_limit) = concurrency_limit {
            self.scanner_set_scan_concurrency_limit
                .store(concurrency_limit as u64, Ordering::Relaxed);
            if concurrency_limit > 0 {
                self.last_scan_cycle_set_scan_concurrency_limit
                    .store(concurrency_limit as u64, Ordering::Relaxed);
            }
        }
        if let Some(queued) = queued {
            self.scanner_set_scans_queued.store(queued as u64, Ordering::Relaxed);
        }
        if let Some(active) = active {
            self.scanner_set_scans_active.store(active as u64, Ordering::Relaxed);
        }
    }

    pub fn reset_scanner_set_scan_state(&self) {
        self.record_scanner_set_scan_state(Some(0), Some(0), Some(0));
        match self.scanner_disk_bucket_scan_states.lock() {
            Ok(mut states) => states.clear(),
            Err(poisoned) => poisoned.into_inner().clear(),
        }
    }

    pub fn record_scanner_disk_bucket_scan_state(
        &self,
        pool: &str,
        set: &str,
        concurrency_limit: Option<usize>,
        queued: Option<usize>,
        active: Option<usize>,
    ) {
        let key = (pool.to_string(), set.to_string());
        let mut states = self
            .scanner_disk_bucket_scan_states
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let state = states.entry(key).or_default();
        if let Some(concurrency_limit) = concurrency_limit {
            state.concurrency_limit = concurrency_limit as u64;
        }
        if let Some(queued) = queued {
            state.queued = queued as u64;
        }
        if let Some(active) = active {
            state.active = active as u64;
        }
    }

    pub fn record_scanner_bucket_drive_result(&self, bucket: &str, drive: &str, result: &str) {
        if bucket.is_empty() || drive.is_empty() || result.is_empty() {
            return;
        }
        let key = ScannerBucketDriveResultKey::new(bucket, drive, result);
        let mut results = self
            .scanner_bucket_drive_results
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let last_seen = self.scanner_bucket_drive_result_clock.fetch_add(1, Ordering::Relaxed);
        if let Some(previous_last_seen) = results.counts.get_mut(&key).map(|value| {
            let previous_last_seen = value.last_seen;
            value.count = value.count.saturating_add(1);
            value.last_seen = last_seen;
            previous_last_seen
        }) {
            let mut probe = (previous_last_seen, key);
            results.eviction_index.remove(&probe);
            probe.0 = last_seen;
            results.eviction_index.insert(probe);
            return;
        }

        if results.counts.len() >= MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS
            && let Some((_, stale_key)) = results.eviction_index.pop_first()
        {
            results.counts.remove(&stale_key);
        }

        if results.counts.len() < MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS {
            results
                .counts
                .insert(key.clone(), ScannerBucketDriveResultValue { count: 1, last_seen });
            results.eviction_index.insert((last_seen, key));
        }
    }

    // -----------------------------------------------------------------------
    // Read-side helpers
    // -----------------------------------------------------------------------

    /// Lifetime operation count for `metric`.
    pub fn lifetime(&self, metric: Metric) -> u64 {
        let idx = metric as usize;
        if idx >= Metric::Last as usize {
            return 0;
        }
        self.operations[idx].load(Ordering::Relaxed)
    }

    /// Last-minute accumulated stats for a realtime metric.
    /// No longer async — LockedLastMinuteLatency::total() is now synchronous.
    pub fn last_minute(&self, metric: Metric) -> AccElem {
        let idx = metric as usize;
        if idx >= Metric::LastRealtime as usize {
            return AccElem::default();
        }
        self.latency[idx].total()
    }

    /// Replace the current cycle record.
    pub async fn set_cycle(&self, cycle: Option<CurrentCycle>) {
        let mut current_cycle = self.cycle_info.write().await;
        if cycle.is_none() {
            self.invalidate_usage_publication();
        }
        *current_cycle = cycle;
    }

    /// Reset/recovery changed the persisted baseline; an old attempt cannot restore its observation.
    /// This takes only the observation pointer lock, so storage ownership checks need no intervening await.
    pub fn invalidate_usage_publication(&self) {
        *self.usage_publication.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) =
            Arc::new(ScannerUsagePublicationObservation::default());
    }

    /// Publish a scanner cycle and its work-accounting baseline as one state transition.
    pub async fn start_scan_cycle_work_with_cycle(&self, cycle: CurrentCycle) -> ScanCycleWorkSnapshot {
        self.start_scan_cycle_work_with_cycle_and_remote_progress(cycle, Arc::new(RemoteScanProgress::default()))
            .await
    }

    /// Install the cycle's remote work handle together with its cycle identity.
    pub async fn start_scan_cycle_work_with_cycle_and_remote_progress(
        &self,
        cycle: CurrentCycle,
        remote_progress: Arc<RemoteScanProgress>,
    ) -> ScanCycleWorkSnapshot {
        self.start_scan_cycle_work_with_publication(
            cycle,
            remote_progress,
            Arc::new(ScannerUsagePublicationObservation::default()),
        )
        .await
    }

    /// Install publication and work observations under the same cycle transition.
    pub async fn start_scan_cycle_work_with_publication(
        &self,
        cycle: CurrentCycle,
        remote_progress: Arc<RemoteScanProgress>,
        publication: Arc<ScannerUsagePublicationObservation>,
    ) -> ScanCycleWorkSnapshot {
        let mut current_cycle = self.cycle_info.write().await;
        let snapshot = self.begin_scan_cycle_work(remote_progress);
        *self.usage_publication.lock().unwrap_or_else(|poisoned| poisoned.into_inner()) = publication;
        *current_cycle = Some(cycle);
        snapshot
    }

    /// Publish the completed work snapshot and idle cycle state as one state transition.
    pub async fn finish_scan_cycle_work_with_cycle(&self, start: ScanCycleWorkSnapshot, cycle: CurrentCycle) {
        let mut current_cycle = self.cycle_info.write().await;
        self.finish_scan_cycle_work(start);
        *current_cycle = Some(cycle);
    }

    /// Keep delayed results from an older coordinator from replacing a newer attempt.
    pub fn record_cluster_attempt(&self, attempt: ScannerAttemptRecord) {
        let mut latest = self.last_cluster_attempt.lock().unwrap_or_else(|err| err.into_inner());
        if latest.is_none_or(|old| (old.epoch, old.cycle) <= (attempt.epoch, attempt.cycle)) {
            *latest = Some(attempt);
        }
    }

    /// Sample only the fields required by the admin cluster status API. The cycle read
    /// lock also protects installation of the publication and per-cycle work baseline.
    pub async fn scanner_node_observation(&self) -> ScannerNodeObservation {
        let (active, leader, cycle, epoch, started_at, objects_scanned, last_attempt) = {
            let cycle = self.cycle_info.read().await;
            let active = self.current_scan_cycle_work_active.load(Ordering::Acquire);
            let generation = self
                .usage_publication
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .snapshot();
            let cycle_id = cycle.as_ref().map_or(0, |c| c.current);
            let epoch = generation
                .scanner_epoch
                .filter(|_| !active || generation.cycle == Some(cycle_id));
            let last_attempt = *self.last_cluster_attempt.lock().unwrap_or_else(|err| err.into_inner());
            let started_at = cycle.as_ref().filter(|_| active).map(|c| c.started);
            let objects_scanned = if active {
                self.scan_cycle_work_since(self.current_scan_cycle_work_start())
                    .objects_scanned
            } else {
                0
            };
            (
                active,
                self.scanner_leader_lock_held.load(Ordering::Acquire),
                cycle_id,
                epoch,
                started_at,
                objects_scanned,
                last_attempt,
            )
        };
        let env_managed_config = self
            .scanner_env_managed_config
            .lock()
            .map(|keys| keys.clone())
            .unwrap_or_else(|poisoned| poisoned.into_inner().clone());
        let scanner_enabled = *self
            .scanner_node_enabled
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let checkpoint = self
            .scanner_checkpoint
            .lock()
            .map(|checkpoint| checkpoint.clone())
            .unwrap_or_else(|poisoned| poisoned.into_inner().clone());
        let checkpoints_persisted = self
            .scanner_checkpoints_persisted
            .lock()
            .map(|checkpoints| u64::try_from(checkpoints.len()).unwrap_or(u64::MAX))
            .unwrap_or_else(|poisoned| u64::try_from(poisoned.into_inner().len()).unwrap_or(u64::MAX));
        ScannerNodeObservation {
            active,
            leader,
            cycle,
            epoch,
            started_at,
            objects_scanned,
            last_attempt,
            checkpoint,
            checkpoints_persisted,
            checkpoint_used: self.scanner_checkpoint_used.load(Ordering::Relaxed),
            checkpoint_ignored: self.scanner_checkpoint_ignored.load(Ordering::Relaxed),
            checkpoint_stale: self.scanner_checkpoint_stale.load(Ordering::Relaxed),
            checkpoint_cleared: self.scanner_checkpoint_cleared.load(Ordering::Relaxed),
            checkpoint_save_failures: self.scanner_checkpoint_save_failures.load(Ordering::Relaxed),
            env_managed_config,
            scanner_enabled,
        }
    }

    /// Read the current cycle record.
    pub async fn get_cycle(&self) -> Option<CurrentCycle> {
        self.cycle_info.read().await.clone()
    }

    pub fn set_current_scan_mode(&self, scan_mode: HealScanMode) {
        self.current_scan_mode.store(scan_mode as u8, Ordering::Relaxed);
    }

    pub fn clear_current_scan_mode(&self) {
        self.set_current_scan_mode(HealScanMode::Unknown);
    }

    pub fn current_scan_mode(&self) -> HealScanMode {
        HealScanMode::from_u8(self.current_scan_mode.load(Ordering::Relaxed)).unwrap_or(HealScanMode::Unknown)
    }

    pub async fn record_scanner_leader_liveness(&self, state: impl Into<String>, held: bool, error: impl Into<String>) {
        *self.scanner_leader_lock_state.write().await = state.into();
        *self.scanner_leader_lock_last_error.write().await = error.into();
        self.scanner_leader_lock_held.store(held, Ordering::Relaxed);
        self.scanner_leader_lock_last_update_unix_secs
            .store(Timestamp::now().as_second().max(0) as u64, Ordering::Relaxed);
    }

    pub fn record_scanner_cycle_end_time(&self) {
        self.last_scan_cycle_end_unix_secs
            .store(Timestamp::now().as_second().max(0) as u64, Ordering::Relaxed);
    }

    pub fn record_scan_cycle_complete(&self, success: bool, duration: Duration) {
        let result = if success {
            self.completed_scan_cycles.fetch_add(1, Ordering::Relaxed);
            SCAN_CYCLE_RESULT_SUCCESS
        } else {
            self.failed_scan_cycles.fetch_add(1, Ordering::Relaxed);
            SCAN_CYCLE_RESULT_ERROR
        };
        self.record_last_cycle(
            duration,
            LastScanCycle {
                result,
                ..Default::default()
            },
        );
    }

    pub fn record_scan_cycle_superseded(&self, duration: Duration) {
        self.superseded_scan_cycles.fetch_add(1, Ordering::Relaxed);
        self.record_last_cycle(
            duration,
            LastScanCycle {
                result: SCAN_CYCLE_RESULT_SUPERSEDED,
                ..Default::default()
            },
        );
    }

    pub fn record_scan_cycle_deferred(&self, duration: Duration) {
        self.record_last_cycle(
            duration,
            LastScanCycle {
                result: SCAN_CYCLE_RESULT_DEFERRED,
                ..Default::default()
            },
        );
    }

    fn record_last_cycle(&self, duration: Duration, mut cycle: LastScanCycle) -> u64 {
        self.record_scanner_cycle_end_time();
        cycle.duration_millis = duration_millis_saturated(duration);
        let mut latest = self.last_scan_cycle.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        cycle.sequence = latest.sequence.wrapping_add(1);
        *latest = cycle;
        cycle.sequence
    }

    pub fn record_scan_cycle_partial(&self, duration: Duration, reason: ScanCyclePartialReason) {
        self.record_scan_cycle_partial_with_source(duration, reason, None);
    }

    pub fn record_scan_cycle_partial_with_source(
        &self,
        duration: Duration,
        reason: ScanCyclePartialReason,
        source: Option<ScannerWorkSource>,
    ) {
        self.record_scan_cycle_partial_with_stage(duration, reason, source, reason.budget_stage());
    }

    fn record_scan_cycle_partial_with_stage(
        &self,
        duration: Duration,
        reason: ScanCyclePartialReason,
        source: Option<ScannerWorkSource>,
        stage: Option<&'static str>,
    ) -> PartialCycleObservation<'_> {
        self.partial_scan_cycles.fetch_add(1, Ordering::Relaxed);
        match reason {
            ScanCyclePartialReason::Unknown => &self.partial_scan_cycles_unknown,
            ScanCyclePartialReason::Runtime => &self.partial_scan_cycles_runtime,
            ScanCyclePartialReason::Objects => &self.partial_scan_cycles_objects,
            ScanCyclePartialReason::Directories => &self.partial_scan_cycles_directories,
            ScanCyclePartialReason::CacheCycleAhead => &self.partial_scan_cycles_cache_cycle_ahead,
            ScanCyclePartialReason::ActivityUnverified => &self.partial_scan_cycles_activity_unverified,
            ScanCyclePartialReason::IncompleteCoverage => &self.partial_scan_cycles_incomplete_coverage,
            ScanCyclePartialReason::Cancelled => &self.partial_scan_cycles_cancelled,
        }
        .fetch_add(1, Ordering::Relaxed);
        if let Some(source) = source
            && let Some(cycles) = self.partial_scan_cycles_by_source.get(source.index())
        {
            cycles.fetch_add(1, Ordering::Relaxed);
        }
        let sequence = self.record_last_cycle(
            duration,
            LastScanCycle {
                result: SCAN_CYCLE_RESULT_PARTIAL,
                partial_reason: reason,
                partial_source: source,
                partial_stage: stage,
                ..Default::default()
            },
        );
        PartialCycleObservation {
            latest: &self.last_scan_cycle,
            sequence,
        }
    }

    /// Return the classified partial-reason label of the latest cycle when it
    /// ended partial with a known reason. Used by cluster attempt summaries so
    /// non-budget partial cycles surface their concrete reason rather than `None`.
    pub fn last_cycle_partial_reason_if_partial(&self) -> Option<&'static str> {
        let last = *self.last_scan_cycle.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if last.result == SCAN_CYCLE_RESULT_PARTIAL && last.partial_reason != ScanCyclePartialReason::Unknown {
            Some(last.partial_reason.as_str())
        } else {
            None
        }
    }

    pub fn start_scan_cycle_work(&self) -> ScanCycleWorkSnapshot {
        self.begin_scan_cycle_work(Arc::new(RemoteScanProgress::default()))
    }

    fn begin_scan_cycle_work(&self, remote_progress: Arc<RemoteScanProgress>) -> ScanCycleWorkSnapshot {
        self.scanner_leader_lease_without_progress.store(false, Ordering::Relaxed);
        self.scanner_cycle_last_progress_age_seconds.store(0, Ordering::Relaxed);
        metrics::gauge!(OTEL_SCANNER_LEADER_LEASE_WITHOUT_PROGRESS).set(0.0);
        metrics::gauge!(OTEL_SCANNER_CYCLE_LAST_PROGRESS_AGE).set(0.0);
        // The cycle transition serializes replacement; workers keep their own Arc.
        *self
            .remote_scan_progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = remote_progress;
        let snapshot = self.scan_cycle_work_snapshot();
        let source_snapshot = self.scanner_source_work_values();
        let replication_repair_snapshot = self.scanner_replication_repair_work_values();
        self.current_scan_cycle_objects_start
            .store(snapshot.objects_scanned, Ordering::Relaxed);
        self.current_scan_cycle_directories_start
            .store(snapshot.directories_scanned, Ordering::Relaxed);
        self.current_scan_cycle_bucket_drive_scans_start
            .store(snapshot.bucket_drive_scans, Ordering::Relaxed);
        self.current_scan_cycle_bucket_drive_failures_start
            .store(snapshot.bucket_drive_failures, Ordering::Relaxed);
        self.current_scan_cycle_yield_events_start
            .store(snapshot.yield_events, Ordering::Relaxed);
        self.current_scan_cycle_yield_duration_millis_start
            .store(snapshot.yield_duration_millis, Ordering::Relaxed);
        self.current_scan_cycle_throttle_sleep_events_start
            .store(snapshot.throttle_sleep_events, Ordering::Relaxed);
        self.current_scan_cycle_throttle_sleep_duration_millis_start
            .store(snapshot.throttle_sleep_duration_millis, Ordering::Relaxed);
        self.current_scan_cycle_disk_io_budget_wait_events_start
            .store(snapshot.disk_io_budget_wait_events, Ordering::Relaxed);
        self.current_scan_cycle_disk_io_budget_wait_duration_millis_start
            .store(snapshot.disk_io_budget_wait_duration_millis, Ordering::Relaxed);
        self.current_scan_cycle_ilm_actions_start
            .store(snapshot.ilm_actions, Ordering::Relaxed);
        self.current_scan_cycle_lifecycle_expiry_actions_start
            .store(snapshot.lifecycle_expiry_actions, Ordering::Relaxed);
        self.current_scan_cycle_lifecycle_transition_actions_start
            .store(snapshot.lifecycle_transition_actions, Ordering::Relaxed);
        self.current_scan_cycle_heal_objects_start
            .store(snapshot.heal_objects, Ordering::Relaxed);
        self.current_scan_cycle_replication_checks_start
            .store(snapshot.replication_checks, Ordering::Relaxed);
        self.current_scan_cycle_usage_saves_start
            .store(snapshot.usage_saves, Ordering::Relaxed);
        self.store_scanner_source_work_values(&self.current_scan_cycle_source_work_start, &source_snapshot);
        self.store_scanner_replication_repair_work_values(
            &self.current_scan_cycle_replication_repair_work_start,
            &replication_repair_snapshot,
        );
        let bucket_drive_results = self.scanner_bucket_drive_result_counts();
        match self.current_scan_cycle_bucket_drive_results_start.lock() {
            Ok(mut start) => *start = bucket_drive_results,
            Err(poisoned) => *poisoned.into_inner() = bucket_drive_results,
        }
        self.current_scan_cycle_work_active.store(true, Ordering::Release);
        snapshot
    }

    pub fn finish_scan_cycle_work(&self, start: ScanCycleWorkSnapshot) {
        let work = self.scan_cycle_work_since(start);
        let source_work = self.scanner_source_work_since(&self.current_scan_cycle_source_work_start_values());
        let replication_repair_work =
            self.scanner_replication_repair_work_since(&self.current_scan_cycle_replication_repair_work_start_values());
        self.record_scan_cycle_work(work);
        self.record_scan_cycle_source_work(&source_work);
        self.record_scan_cycle_replication_repair_work(&replication_repair_work);
        let bucket_drive_results = self.current_cycle_bucket_drive_result_snapshots();
        match self.last_scan_cycle_bucket_drive_results.lock() {
            Ok(mut last) => *last = bucket_drive_results,
            Err(poisoned) => *poisoned.into_inner() = bucket_drive_results,
        }
        self.current_scan_cycle_work_active.store(false, Ordering::Release);
    }

    pub fn current_scan_cycle_has_unresolved_heal_work(&self) -> bool {
        if !self.current_scan_cycle_work_active.load(Ordering::Acquire) {
            return false;
        }

        let source_work = self.scanner_source_work_since(&self.current_scan_cycle_source_work_start_values());
        [ScannerWorkSource::Heal, ScannerWorkSource::Bitrot]
            .into_iter()
            .filter_map(|source| source_work.get(source.index()))
            .any(|work| work.queued > 0 || work.skipped > 0 || work.failed > 0 || work.missed > 0)
    }

    fn scan_cycle_work_snapshot(&self) -> ScanCycleWorkSnapshot {
        ScanCycleWorkSnapshot {
            objects_scanned: self.lifetime(Metric::ScanObject),
            directories_scanned: self.lifetime(Metric::ScanFolder),
            bucket_drive_scans: self.lifetime(Metric::ScanBucketDrive),
            bucket_drive_failures: self.lifetime(Metric::ScanBucketDriveFailure),
            yield_events: self.lifetime(Metric::Yield),
            yield_duration_millis: self.scanner_yield_duration_millis.load(Ordering::Relaxed),
            throttle_sleep_events: self.lifetime(Metric::ThrottleSleep),
            throttle_sleep_duration_millis: self.scanner_throttle_sleep_duration_millis.load(Ordering::Relaxed),
            disk_io_budget_wait_events: self.scanner_disk_io_budget_wait_events.load(Ordering::Relaxed),
            disk_io_budget_wait_duration_millis: self.scanner_disk_io_budget_wait_duration_millis.load(Ordering::Relaxed),
            ilm_actions: self.scanner_ilm_actions.load(Ordering::Relaxed),
            lifecycle_expiry_actions: self.scanner_lifecycle_expiry_actions.load(Ordering::Relaxed),
            lifecycle_transition_actions: self.scanner_lifecycle_transition_actions.load(Ordering::Relaxed),
            heal_objects: self.lifetime(Metric::HealAbandonedObject),
            replication_checks: self.lifetime(Metric::CheckReplication),
            usage_saves: self.lifetime(Metric::SaveUsage),
        }
    }

    fn current_scan_cycle_work_start(&self) -> ScanCycleWorkSnapshot {
        ScanCycleWorkSnapshot {
            objects_scanned: self.current_scan_cycle_objects_start.load(Ordering::Relaxed),
            directories_scanned: self.current_scan_cycle_directories_start.load(Ordering::Relaxed),
            bucket_drive_scans: self.current_scan_cycle_bucket_drive_scans_start.load(Ordering::Relaxed),
            bucket_drive_failures: self.current_scan_cycle_bucket_drive_failures_start.load(Ordering::Relaxed),
            yield_events: self.current_scan_cycle_yield_events_start.load(Ordering::Relaxed),
            yield_duration_millis: self.current_scan_cycle_yield_duration_millis_start.load(Ordering::Relaxed),
            throttle_sleep_events: self.current_scan_cycle_throttle_sleep_events_start.load(Ordering::Relaxed),
            throttle_sleep_duration_millis: self
                .current_scan_cycle_throttle_sleep_duration_millis_start
                .load(Ordering::Relaxed),
            disk_io_budget_wait_events: self
                .current_scan_cycle_disk_io_budget_wait_events_start
                .load(Ordering::Relaxed),
            disk_io_budget_wait_duration_millis: self
                .current_scan_cycle_disk_io_budget_wait_duration_millis_start
                .load(Ordering::Relaxed),
            ilm_actions: self.current_scan_cycle_ilm_actions_start.load(Ordering::Relaxed),
            lifecycle_expiry_actions: self.current_scan_cycle_lifecycle_expiry_actions_start.load(Ordering::Relaxed),
            lifecycle_transition_actions: self
                .current_scan_cycle_lifecycle_transition_actions_start
                .load(Ordering::Relaxed),
            heal_objects: self.current_scan_cycle_heal_objects_start.load(Ordering::Relaxed),
            replication_checks: self.current_scan_cycle_replication_checks_start.load(Ordering::Relaxed),
            usage_saves: self.current_scan_cycle_usage_saves_start.load(Ordering::Relaxed),
        }
    }

    fn scan_cycle_work_since(&self, start: ScanCycleWorkSnapshot) -> ScanCycleWorkSnapshot {
        let current = self.scan_cycle_work_snapshot();
        let (remote_objects, remote_directories) = {
            let remote = self
                .remote_scan_progress
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            (remote.objects.load(Ordering::Relaxed), remote.directories.load(Ordering::Relaxed))
        };
        ScanCycleWorkSnapshot {
            objects_scanned: current
                .objects_scanned
                .saturating_sub(start.objects_scanned)
                .saturating_add(remote_objects),
            directories_scanned: current
                .directories_scanned
                .saturating_sub(start.directories_scanned)
                .saturating_add(remote_directories),
            bucket_drive_scans: current.bucket_drive_scans.saturating_sub(start.bucket_drive_scans),
            bucket_drive_failures: current.bucket_drive_failures.saturating_sub(start.bucket_drive_failures),
            yield_events: current.yield_events.saturating_sub(start.yield_events),
            yield_duration_millis: current.yield_duration_millis.saturating_sub(start.yield_duration_millis),
            throttle_sleep_events: current.throttle_sleep_events.saturating_sub(start.throttle_sleep_events),
            throttle_sleep_duration_millis: current
                .throttle_sleep_duration_millis
                .saturating_sub(start.throttle_sleep_duration_millis),
            disk_io_budget_wait_events: current
                .disk_io_budget_wait_events
                .saturating_sub(start.disk_io_budget_wait_events),
            disk_io_budget_wait_duration_millis: current
                .disk_io_budget_wait_duration_millis
                .saturating_sub(start.disk_io_budget_wait_duration_millis),
            ilm_actions: current.ilm_actions.saturating_sub(start.ilm_actions),
            lifecycle_expiry_actions: current
                .lifecycle_expiry_actions
                .saturating_sub(start.lifecycle_expiry_actions),
            lifecycle_transition_actions: current
                .lifecycle_transition_actions
                .saturating_sub(start.lifecycle_transition_actions),
            heal_objects: current.heal_objects.saturating_sub(start.heal_objects),
            replication_checks: current.replication_checks.saturating_sub(start.replication_checks),
            usage_saves: current.usage_saves.saturating_sub(start.usage_saves),
        }
    }

    fn scanner_bucket_drive_result_counts(&self) -> HashMap<ScannerBucketDriveResultKey, u64> {
        self.scanner_bucket_drive_results
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .counts
            .iter()
            .map(|(key, value)| (key.clone(), value.count))
            .collect()
    }

    fn scanner_bucket_drive_result_snapshots(
        counts: impl IntoIterator<Item = (ScannerBucketDriveResultKey, u64)>,
    ) -> Vec<ScannerBucketDriveResultSnapshot> {
        let mut snapshots = counts
            .into_iter()
            .filter(|(_, count)| *count > 0)
            .map(|(key, count)| ScannerBucketDriveResultSnapshot {
                bucket: key.bucket,
                drive: key.drive,
                result: key.result,
                count,
            })
            .collect::<Vec<_>>();
        snapshots.sort_by(|left, right| {
            left.bucket
                .cmp(&right.bucket)
                .then_with(|| left.drive.cmp(&right.drive))
                .then_with(|| left.result.cmp(&right.result))
        });
        snapshots
    }

    fn scanner_bucket_drive_result_counter_snapshots(&self) -> Vec<ScannerBucketDriveResultSnapshot> {
        Self::scanner_bucket_drive_result_snapshots(self.scanner_bucket_drive_result_counts())
    }

    fn current_cycle_bucket_drive_result_snapshots(&self) -> Vec<ScannerBucketDriveResultSnapshot> {
        let current = self.scanner_bucket_drive_result_counts();
        let start = self
            .current_scan_cycle_bucket_drive_results_start
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone();
        Self::scanner_bucket_drive_result_snapshots(current.into_iter().filter_map(|(key, count)| {
            let delta = count.saturating_sub(start.get(&key).copied().unwrap_or_default());
            (delta > 0).then_some((key, delta))
        }))
    }

    pub fn scanner_runtime_details_report(&self) -> ScannerRuntimeDetailsReport {
        self.scanner_runtime_details_report_for_active(self.current_scan_cycle_work_active.load(Ordering::Acquire))
    }

    fn scanner_runtime_details_report_for_active(&self, current_cycle_active: bool) -> ScannerRuntimeDetailsReport {
        let current_cycle_bucket_drive_results = if current_cycle_active {
            self.current_cycle_bucket_drive_result_snapshots()
        } else {
            Vec::new()
        };
        let now = Timestamp::now();
        let mut active_bucket_drive_scans = self
            .scanner_active_bucket_drive_scans
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .iter()
            .map(|(key, value)| ScannerActiveBucketDriveSnapshot {
                source: key.source.clone(),
                bucket: key.bucket.clone(),
                drive: key.drive.clone(),
                count: value.count,
                age_seconds: timestamp_elapsed_seconds_since(now, value.started_at),
            })
            .collect::<Vec<_>>();
        active_bucket_drive_scans.sort_by(|left, right| {
            left.source
                .cmp(&right.source)
                .then_with(|| left.bucket.cmp(&right.bucket))
                .then_with(|| left.drive.cmp(&right.drive))
        });
        ScannerRuntimeDetailsReport {
            disk_bucket_scan_states: self.scanner_disk_bucket_scan_state_snapshots(),
            bucket_drive_results: self.scanner_bucket_drive_result_counter_snapshots(),
            current_cycle_bucket_drive_results,
            last_cycle_bucket_drive_results: self
                .last_scan_cycle_bucket_drive_results
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .clone(),
            active_bucket_drive_scans,
        }
    }

    fn scanner_disk_bucket_scan_state_snapshots(&self) -> Vec<ScannerDiskBucketScanSnapshot> {
        let mut disk_bucket_scan_states = match self.scanner_disk_bucket_scan_states.lock() {
            Ok(states) => states
                .iter()
                .map(|((pool, set), state)| ScannerDiskBucketScanSnapshot {
                    pool: pool.clone(),
                    set: set.clone(),
                    concurrency_limit: state.concurrency_limit,
                    queued: state.queued,
                    active: state.active,
                })
                .collect::<Vec<_>>(),
            Err(poisoned) => poisoned
                .into_inner()
                .iter()
                .map(|((pool, set), state)| ScannerDiskBucketScanSnapshot {
                    pool: pool.clone(),
                    set: set.clone(),
                    concurrency_limit: state.concurrency_limit,
                    queued: state.queued,
                    active: state.active,
                })
                .collect::<Vec<_>>(),
        };
        disk_bucket_scan_states.sort_by(|left, right| left.pool.cmp(&right.pool).then_with(|| left.set.cmp(&right.set)));
        disk_bucket_scan_states
    }

    fn scanner_source_work_values(&self) -> Vec<ScannerSourceWorkValues> {
        ScannerWorkSource::all()
            .iter()
            .filter_map(|source| {
                self.scanner_source_work
                    .get(source.index())
                    .map(ScannerSourceWorkCounters::values)
            })
            .collect()
    }

    fn current_scan_cycle_source_work_start_values(&self) -> Vec<ScannerSourceWorkValues> {
        ScannerWorkSource::all()
            .iter()
            .filter_map(|source| {
                self.current_scan_cycle_source_work_start
                    .get(source.index())
                    .map(ScannerSourceWorkCounters::values)
            })
            .collect()
    }

    fn scanner_source_work_since(&self, start: &[ScannerSourceWorkValues]) -> Vec<ScannerSourceWorkValues> {
        self.scanner_source_work_values()
            .into_iter()
            .enumerate()
            .map(|(index, current)| current.saturating_sub(start.get(index).copied().unwrap_or_default()))
            .collect()
    }

    fn scanner_source_work_snapshots(&self, values: &[ScannerSourceWorkValues]) -> Vec<ScannerSourceWorkSnapshot> {
        ScannerWorkSource::all()
            .iter()
            .filter_map(|source| values.get(source.index()).map(|values| values.snapshot(*source)))
            .collect()
    }

    fn scanner_source_work_counter_snapshots(&self, counters: &[ScannerSourceWorkCounters]) -> Vec<ScannerSourceWorkSnapshot> {
        ScannerWorkSource::all()
            .iter()
            .filter_map(|source| counters.get(source.index()).map(|counters| counters.snapshot(*source)))
            .collect()
    }

    fn scanner_replication_repair_work_values(&self) -> Vec<ScannerSourceWorkValues> {
        ScannerReplicationRepairKind::all()
            .iter()
            .filter_map(|kind| {
                self.scanner_replication_repair_work
                    .get(kind.index())
                    .map(ScannerSourceWorkCounters::values)
            })
            .collect()
    }

    fn current_scan_cycle_replication_repair_work_start_values(&self) -> Vec<ScannerSourceWorkValues> {
        ScannerReplicationRepairKind::all()
            .iter()
            .filter_map(|kind| {
                self.current_scan_cycle_replication_repair_work_start
                    .get(kind.index())
                    .map(ScannerSourceWorkCounters::values)
            })
            .collect()
    }

    fn scanner_replication_repair_work_since(&self, start: &[ScannerSourceWorkValues]) -> Vec<ScannerSourceWorkValues> {
        self.scanner_replication_repair_work_values()
            .into_iter()
            .enumerate()
            .map(|(index, current)| current.saturating_sub(start.get(index).copied().unwrap_or_default()))
            .collect()
    }

    fn scanner_replication_repair_work_snapshots(
        &self,
        values: &[ScannerSourceWorkValues],
    ) -> Vec<ScannerReplicationRepairSnapshot> {
        ScannerReplicationRepairKind::all()
            .iter()
            .filter_map(|kind| {
                values
                    .get(kind.index())
                    .map(|values| values.replication_repair_snapshot(*kind))
            })
            .collect()
    }

    fn scanner_replication_repair_work_counter_snapshots(
        &self,
        counters: &[ScannerSourceWorkCounters],
    ) -> Vec<ScannerReplicationRepairSnapshot> {
        ScannerReplicationRepairKind::all()
            .iter()
            .filter_map(|kind| {
                counters
                    .get(kind.index())
                    .map(|counters| counters.values().replication_repair_snapshot(*kind))
            })
            .collect()
    }

    fn store_scanner_source_work_values(&self, counters: &[ScannerSourceWorkCounters], values: &[ScannerSourceWorkValues]) {
        for source in ScannerWorkSource::all() {
            if let (Some(counter), Some(values)) = (counters.get(source.index()), values.get(source.index())) {
                counter.store(*values);
            }
        }
    }

    fn store_scanner_replication_repair_work_values(
        &self,
        counters: &[ScannerSourceWorkCounters],
        values: &[ScannerSourceWorkValues],
    ) {
        for kind in ScannerReplicationRepairKind::all() {
            if let (Some(counter), Some(values)) = (counters.get(kind.index()), values.get(kind.index())) {
                counter.store(*values);
            }
        }
    }

    pub fn record_scan_cycle_work(&self, work: ScanCycleWorkSnapshot) {
        // Telemetry-only gauges: readers may observe a transient mixed snapshot
        // while these independent atomic fields are updated.
        self.last_scan_cycle_objects_scanned
            .store(work.objects_scanned, Ordering::Relaxed);
        self.last_scan_cycle_directories_scanned
            .store(work.directories_scanned, Ordering::Relaxed);
        self.last_scan_cycle_bucket_drive_scans
            .store(work.bucket_drive_scans, Ordering::Relaxed);
        self.last_scan_cycle_bucket_drive_failures
            .store(work.bucket_drive_failures, Ordering::Relaxed);
        self.last_scan_cycle_yield_events.store(work.yield_events, Ordering::Relaxed);
        self.last_scan_cycle_yield_duration_millis
            .store(work.yield_duration_millis, Ordering::Relaxed);
        self.last_scan_cycle_throttle_sleep_events
            .store(work.throttle_sleep_events, Ordering::Relaxed);
        self.last_scan_cycle_throttle_sleep_duration_millis
            .store(work.throttle_sleep_duration_millis, Ordering::Relaxed);
        self.last_scan_cycle_disk_io_budget_wait_events
            .store(work.disk_io_budget_wait_events, Ordering::Relaxed);
        self.last_scan_cycle_disk_io_budget_wait_duration_millis
            .store(work.disk_io_budget_wait_duration_millis, Ordering::Relaxed);
        self.last_scan_cycle_ilm_actions.store(work.ilm_actions, Ordering::Relaxed);
        self.last_scan_cycle_lifecycle_expiry_actions
            .store(work.lifecycle_expiry_actions, Ordering::Relaxed);
        self.last_scan_cycle_lifecycle_transition_actions
            .store(work.lifecycle_transition_actions, Ordering::Relaxed);
        self.last_scan_cycle_heal_objects.store(work.heal_objects, Ordering::Relaxed);
        self.last_scan_cycle_replication_checks
            .store(work.replication_checks, Ordering::Relaxed);
        self.last_scan_cycle_usage_saves.store(work.usage_saves, Ordering::Relaxed);
    }

    fn record_scan_cycle_source_work(&self, work: &[ScannerSourceWorkValues]) {
        self.store_scanner_source_work_values(&self.last_scan_cycle_source_work, work);
    }

    fn record_scan_cycle_replication_repair_work(&self, work: &[ScannerSourceWorkValues]) {
        self.store_scanner_replication_repair_work_values(&self.last_scan_cycle_replication_repair_work, work);
    }

    /// Snapshot of every path currently being scanned.
    pub async fn get_current_paths(&self) -> Vec<String> {
        self.current_path_snapshots()
            .await
            .into_iter()
            .map(|(disk, state)| format!("{disk}/{}", state.path))
            .collect()
    }

    async fn current_path_snapshots(&self) -> Vec<(String, CurrentPathState)> {
        let paths = self.current_paths.read().await;
        let mut result = Vec::with_capacity(paths.len());
        for (disk, tracker) in paths.iter() {
            result.push((disk.clone(), tracker.get_state().await));
        }
        result.sort_by(|(left, _), (right, _)| left.cmp(right));
        result
    }

    /// Number of drives with an active scan in progress.
    pub async fn active_drives(&self) -> usize {
        self.current_paths.read().await.len()
    }

    /// Build a full metrics report snapshot.
    pub async fn report(&self) -> ScannerMetricsReport {
        self.report_with_runtime_details().await.0
    }

    pub async fn report_with_runtime_details(&self) -> (ScannerMetricsReport, ScannerRuntimeDetailsReport) {
        let mut m = ScannerMetricsReport {
            startup: self.startup.snapshot(),
            ..Default::default()
        };
        let runtime_details;

        let has_cycle = {
            let cycle = self.cycle_info.read().await;
            m.usage_publication = self
                .usage_publication
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .snapshot();
            let has_cycle = if let Some(cycle) = cycle.as_ref() {
                m.current_cycle = cycle.current;
                m.cycles_completed_at = cycle.cycle_completed.clone();
                if !cycle.cycle_completed.is_empty() {
                    m.cycles_completed = cycle.next.max(cycle.cycle_completed.len() as u64);
                }
                m.current_started = cycle.started;
                true
            } else {
                false
            };
            m.cycles_completed = m
                .cycles_completed
                .max(self.completed_scan_cycles.load(Ordering::Relaxed))
                .max(m.cycles_completed_at.len() as u64);
            m.current_cycle_active = self.current_scan_cycle_work_active.load(Ordering::Acquire);
            if m.current_cycle_active {
                // Keep cycle_info before cycle-baseline locks so active scrapes cannot mix two cycle identities.
                let current_work = self.scan_cycle_work_since(self.current_scan_cycle_work_start());
                let current_source_work = self.scanner_source_work_since(&self.current_scan_cycle_source_work_start_values());
                let current_replication_repair_work =
                    self.scanner_replication_repair_work_since(&self.current_scan_cycle_replication_repair_work_start_values());
                m.current_cycle_objects_scanned = current_work.objects_scanned;
                m.current_cycle_directories_scanned = current_work.directories_scanned;
                m.current_cycle_bucket_drive_scans = current_work.bucket_drive_scans;
                m.current_cycle_bucket_drive_failures = current_work.bucket_drive_failures;
                m.current_cycle_yield_events = current_work.yield_events;
                m.current_cycle_yield_duration_seconds = current_work.yield_duration_millis as f64 / 1000.0;
                m.current_cycle_throttle_sleep_events = current_work.throttle_sleep_events;
                m.current_cycle_throttle_sleep_duration_seconds = current_work.throttle_sleep_duration_millis as f64 / 1000.0;
                m.current_cycle_disk_io_budget_wait_events = current_work.disk_io_budget_wait_events;
                m.current_cycle_disk_io_budget_wait_duration_seconds =
                    current_work.disk_io_budget_wait_duration_millis as f64 / 1000.0;
                m.current_cycle_ilm_actions = current_work.ilm_actions;
                m.current_cycle_lifecycle_expiry_actions = current_work.lifecycle_expiry_actions;
                m.current_cycle_lifecycle_transition_actions = current_work.lifecycle_transition_actions;
                m.current_cycle_heal_objects = current_work.heal_objects;
                m.current_cycle_replication_checks = current_work.replication_checks;
                m.current_cycle_usage_saves = current_work.usage_saves;
                m.current_cycle_source_work = self.scanner_source_work_snapshots(&current_source_work);
                m.current_cycle_replication_repair =
                    self.scanner_replication_repair_work_snapshots(&current_replication_repair_work);
            }
            runtime_details = self.scanner_runtime_details_report_for_active(m.current_cycle_active);
            has_cycle
        };

        if !has_cycle && let Some(init_time) = crate::init_time::get_global_init_time().await {
            m.current_started = init_time;
        }

        m.collected_at = Timestamp::now();
        let current_path_snapshots = self.current_path_snapshots().await;
        m.active_scan_paths = current_path_snapshots.len();
        m.oldest_active_path_age_seconds = current_path_snapshots
            .iter()
            .map(|(_, state)| timestamp_elapsed_seconds_since(m.collected_at, state.updated_at))
            .max()
            .unwrap_or_default();
        m.active_paths = current_path_snapshots
            .into_iter()
            .map(|(disk, state)| format!("{disk}/{}", state.path))
            .collect();
        m.current_scan_mode = self.current_scan_mode().as_str().to_string();
        m.versions_scanned = self.lifetime_versions_scanned.load(Ordering::Relaxed);
        m.leader_lock_state = self.scanner_leader_lock_state.read().await.clone();
        m.leader_lock_held_by_this_process = self.scanner_leader_lock_held.load(Ordering::Relaxed);
        m.leader_lock_last_error = self.scanner_leader_lock_last_error.read().await.clone();
        m.leader_lock_last_update_unix_secs = self.scanner_leader_lock_last_update_unix_secs.load(Ordering::Relaxed);
        m.last_cycle_end_unix_secs = self.last_scan_cycle_end_unix_secs.load(Ordering::Relaxed);
        m.current_set_scan_concurrency_limit = self.scanner_set_scan_concurrency_limit.load(Ordering::Relaxed);
        m.last_cycle_set_scan_concurrency_limit = self.last_scan_cycle_set_scan_concurrency_limit.load(Ordering::Relaxed);
        m.current_set_scans_queued = self.scanner_set_scans_queued.load(Ordering::Relaxed);
        m.current_set_scans_active = self.scanner_set_scans_active.load(Ordering::Relaxed);
        let disk_bucket_scan_states = self.scanner_disk_bucket_scan_state_snapshots();
        let (disk_scan_concurrency_limit, disk_bucket_scans_queued, disk_bucket_scans_active) =
            disk_bucket_scan_states.iter().fold((0, 0, 0), |acc, state| {
                (acc.0 + state.concurrency_limit, acc.1 + state.queued, acc.2 + state.active)
            });
        m.current_disk_scan_concurrency_limit = disk_scan_concurrency_limit;
        m.current_disk_bucket_scans_queued = disk_bucket_scans_queued;
        m.current_disk_bucket_scans_active = disk_bucket_scans_active;
        let last = *self.last_scan_cycle.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        m.last_cycle_result = scan_cycle_result_label(last.result).to_string();
        m.last_cycle_result_code = last.result.into();
        m.last_cycle_partial_reason = last.partial_reason.as_str().to_string();
        m.last_cycle_partial_reason_code = last.partial_reason as u64;
        m.last_cycle_partial_source = last
            .partial_source
            .map(ScannerWorkSource::as_str)
            .unwrap_or(SCAN_CYCLE_RESULT_UNKNOWN_LABEL)
            .to_string();
        m.last_cycle_partial_source_code = last.partial_source.map(|source| source.code().into()).unwrap_or_default();
        m.last_cycle_partial_stage = last.partial_stage.map(str::to_owned);
        m.last_cycle_duration_seconds = last.duration_millis as f64 / 1000.0;
        m.last_cycle_objects_scanned = self.last_scan_cycle_objects_scanned.load(Ordering::Relaxed);
        m.last_cycle_directories_scanned = self.last_scan_cycle_directories_scanned.load(Ordering::Relaxed);
        m.last_cycle_bucket_drive_scans = self.last_scan_cycle_bucket_drive_scans.load(Ordering::Relaxed);
        m.last_cycle_bucket_drive_failures = self.last_scan_cycle_bucket_drive_failures.load(Ordering::Relaxed);
        m.last_cycle_yield_events = self.last_scan_cycle_yield_events.load(Ordering::Relaxed);
        m.last_cycle_yield_duration_seconds = self.last_scan_cycle_yield_duration_millis.load(Ordering::Relaxed) as f64 / 1000.0;
        m.last_cycle_throttle_sleep_events = self.last_scan_cycle_throttle_sleep_events.load(Ordering::Relaxed);
        m.last_cycle_throttle_sleep_duration_seconds =
            self.last_scan_cycle_throttle_sleep_duration_millis.load(Ordering::Relaxed) as f64 / 1000.0;
        m.last_cycle_disk_io_budget_wait_events = self.last_scan_cycle_disk_io_budget_wait_events.load(Ordering::Relaxed);
        m.last_cycle_disk_io_budget_wait_duration_seconds = self
            .last_scan_cycle_disk_io_budget_wait_duration_millis
            .load(Ordering::Relaxed) as f64
            / 1000.0;
        m.last_cycle_ilm_actions = self.last_scan_cycle_ilm_actions.load(Ordering::Relaxed);
        m.last_cycle_lifecycle_expiry_actions = self.last_scan_cycle_lifecycle_expiry_actions.load(Ordering::Relaxed);
        m.last_cycle_lifecycle_transition_actions = self.last_scan_cycle_lifecycle_transition_actions.load(Ordering::Relaxed);
        m.last_cycle_heal_objects = self.last_scan_cycle_heal_objects.load(Ordering::Relaxed);
        m.last_cycle_replication_checks = self.last_scan_cycle_replication_checks.load(Ordering::Relaxed);
        m.last_cycle_usage_saves = self.last_scan_cycle_usage_saves.load(Ordering::Relaxed);
        m.last_cycle_source_work = self.scanner_source_work_counter_snapshots(&self.last_scan_cycle_source_work);
        m.last_cycle_replication_repair =
            self.scanner_replication_repair_work_counter_snapshots(&self.last_scan_cycle_replication_repair_work);
        m.failed_cycles = self.failed_scan_cycles.load(Ordering::Relaxed);
        m.superseded_cycles = self.superseded_scan_cycles.load(Ordering::Relaxed);
        m.partial_cycles_unknown = self.partial_scan_cycles_unknown.load(Ordering::Relaxed);
        m.partial_cycles_runtime = self.partial_scan_cycles_runtime.load(Ordering::Relaxed);
        m.partial_cycles_objects = self.partial_scan_cycles_objects.load(Ordering::Relaxed);
        m.partial_cycles_directories = self.partial_scan_cycles_directories.load(Ordering::Relaxed);
        m.partial_cycles_cache_cycle_ahead = self.partial_scan_cycles_cache_cycle_ahead.load(Ordering::Relaxed);
        m.partial_cycles_activity_unverified = self.partial_scan_cycles_activity_unverified.load(Ordering::Relaxed);
        m.partial_cycles_incomplete_coverage = self.partial_scan_cycles_incomplete_coverage.load(Ordering::Relaxed);
        m.partial_cycles_cancelled = self.partial_scan_cycles_cancelled.load(Ordering::Relaxed);
        m.partial_cycles_by_source = ScannerWorkSource::all()
            .iter()
            .filter_map(|source| {
                self.partial_scan_cycles_by_source
                    .get(source.index())
                    .map(|cycles| ScannerSourceCycleSnapshot {
                        source: source.as_str().to_string(),
                        cycles: cycles.load(Ordering::Relaxed),
                    })
            })
            .collect();
        m.lifecycle_expiry = ScannerLifecycleExpirySnapshot {
            current_queue_capacity: self.scanner_expiry_queue_capacity.load(Ordering::Relaxed),
            current_queued: self.scanner_expiry_queued.load(Ordering::Relaxed),
            current_active: self.scanner_expiry_active.load(Ordering::Relaxed),
            current_workers: self.scanner_expiry_workers.load(Ordering::Relaxed),
            queue_missed: self.scanner_expiry_queue_missed.load(Ordering::Relaxed),
            scanner_queued: self.scanner_expiry_queued_total.load(Ordering::Relaxed),
            scanner_missed: self.scanner_expiry_missed_total.load(Ordering::Relaxed),
            scanner_blocked: self.scanner_expiry_blocked_total.load(Ordering::Relaxed),
            scanner_not_enqueued: self.scanner_expiry_not_enqueued_total.load(Ordering::Relaxed),
            delete_failed: self.scanner_expiry_delete_failed_total.load(Ordering::Relaxed),
        };
        m.lifecycle_transition = ScannerLifecycleTransitionSnapshot {
            current_queue_capacity: self.scanner_transition_queue_capacity.load(Ordering::Relaxed),
            current_queued: self.scanner_transition_queued.load(Ordering::Relaxed),
            current_active: self.scanner_transition_active.load(Ordering::Relaxed),
            current_workers: self.scanner_transition_workers.load(Ordering::Relaxed),
            queue_full: self.scanner_transition_queue_full.load(Ordering::Relaxed),
            queue_send_timeout: self.scanner_transition_queue_send_timeout.load(Ordering::Relaxed),
            compensation_scheduled: self.scanner_transition_compensation_scheduled.load(Ordering::Relaxed),
            compensation_pending: self.scanner_transition_compensation_pending.load(Ordering::Relaxed),
            compensation_running: self.scanner_transition_compensation_running.load(Ordering::Relaxed),
            scanner_queued: self.scanner_transition_queued_total.load(Ordering::Relaxed),
            scanner_missed: self.scanner_transition_missed_total.load(Ordering::Relaxed),
            completed: self.scanner_transition_completed.load(Ordering::Relaxed),
            failed: self.scanner_transition_failed.load(Ordering::Relaxed),
        };
        m.usage_candidates = self.usage_candidate_counts();
        m.scan_observation = self.scan_observation.snapshot();
        let usage_save_result = ScannerUsageSaveResult::from_code(self.scanner_usage_last_save_result.load(Ordering::Relaxed));
        m.usage_freshness = ScannerUsageFreshnessSnapshot {
            dirty_pending_buckets: self.scanner_dirty_usage_pending_buckets.load(Ordering::Relaxed),
            last_dirty_mark_unix_secs: self.scanner_dirty_usage_last_mark_unix_secs.load(Ordering::Relaxed),
            last_dirty_clear_unix_secs: self.scanner_dirty_usage_last_clear_unix_secs.load(Ordering::Relaxed),
            last_cycle_dirty_buckets: self.scanner_dirty_usage_last_cycle_dirty_buckets.load(Ordering::Relaxed),
            last_cycle_cleared_dirty_buckets: self.scanner_dirty_usage_last_cycle_cleared_buckets.load(Ordering::Relaxed),
            last_usage_save_unix_secs: self.scanner_usage_last_save_unix_secs.load(Ordering::Relaxed),
            last_usage_save_result: usage_save_result.as_str().to_string(),
            last_usage_save_result_code: usage_save_result as u8 as u64,
            last_durable_success_unix_secs: self.scanner_usage_last_durable_success_unix_secs.load(Ordering::Relaxed),
            last_publication_unix_secs: self.scanner_usage_last_publication_unix_secs.load(Ordering::Relaxed),
            last_publication_state: match self.scanner_usage_last_publication_state.lock() {
                Ok(state) => state.clone(),
                Err(poisoned) => poisoned.into_inner().clone(),
            },
            last_publication_reason: match self.scanner_usage_last_publication_reason.lock() {
                Ok(reason) => reason.clone(),
                Err(poisoned) => poisoned.into_inner().clone(),
            },
            deferred_pending: self.scanner_usage_deferred_pending.load(Ordering::Acquire),
            deferred_total: self.scanner_usage_deferred_total.load(Ordering::Relaxed),
            last_deferred_unix_secs: self.scanner_usage_last_deferred_unix_secs.load(Ordering::Relaxed),
            last_deferred_reason: match self.scanner_usage_last_deferred_reason.lock() {
                Ok(reason) => reason.clone(),
                Err(poisoned) => poisoned.into_inner().clone(),
            },
            guardrail_veto_total: self.scanner_guardrail_veto_total.load(Ordering::Relaxed),
            disk_io_budget_wait_events: self.scanner_disk_io_budget_wait_events.load(Ordering::Relaxed),
            disk_io_budget_wait_millis: self.scanner_disk_io_budget_wait_duration_millis.load(Ordering::Relaxed),
            last_disk_io_budget_wait_unix_secs: self.scanner_disk_io_budget_last_wait_unix_secs.load(Ordering::Relaxed),
            last_guardrail_veto_unix_secs: self.scanner_guardrail_last_veto_unix_secs.load(Ordering::Relaxed),
            last_guardrail_veto_reason: match self.scanner_guardrail_last_veto_reason.lock() {
                Ok(reason) => reason.clone(),
                Err(poisoned) => poisoned.into_inner().clone(),
            },
            scope_fallback_total: self.scanner_scope_fallback_total.load(Ordering::Relaxed),
            last_scope_fallback_unix_secs: self.scanner_scope_fallback_last_unix_secs.load(Ordering::Relaxed),
            last_scope_fallback_reason: match self.scanner_scope_fallback_last_reason.lock() {
                Ok(reason) => reason.clone(),
                Err(poisoned) => poisoned.into_inner().clone(),
            },
        };
        m.throttle_idle_mode_enabled = self.scanner_throttle_idle_mode_enabled.load(Ordering::Relaxed);
        m.throttle_sleep_factor = self.scanner_throttle_sleep_factor_micros.load(Ordering::Relaxed) as f64 / 1_000_000.0;
        m.throttle_max_sleep_seconds = self.scanner_throttle_max_sleep_millis.load(Ordering::Relaxed) as f64 / 1000.0;
        m.yield_every_n_objects = self.scanner_yield_every_n_objects.load(Ordering::Relaxed);
        m.cycle_interval_seconds = self.scanner_cycle_interval_millis.load(Ordering::Relaxed) as f64 / 1000.0;
        m.cycle_max_duration_seconds = self.scanner_cycle_max_duration_millis.load(Ordering::Relaxed) as f64 / 1000.0;
        m.cycle_max_objects = self.scanner_cycle_max_objects.load(Ordering::Relaxed);
        m.cycle_max_directories = self.scanner_cycle_max_directories.load(Ordering::Relaxed);
        m.cycle_timeout_total = self.scanner_cycle_timeout_total.load(Ordering::Relaxed);
        m.cycle_recovery_required_total = self.scanner_cycle_recovery_required_total.load(Ordering::Relaxed);
        m.cycle_last_progress_age = self.scanner_cycle_last_progress_age_seconds.load(Ordering::Relaxed);
        m.leader_lease_without_progress = self.scanner_leader_lease_without_progress.load(Ordering::Relaxed);
        m.bitrot_cycle_enabled = self.scanner_bitrot_cycle_enabled.load(Ordering::Relaxed);
        m.bitrot_cycle_seconds = self.scanner_bitrot_cycle_millis.load(Ordering::Relaxed) as f64 / 1000.0;
        m.scan_checkpoint = match self.scanner_checkpoint.lock() {
            Ok(checkpoint) => checkpoint.clone(),
            Err(poisoned) => poisoned.into_inner().clone(),
        };
        m.scan_checkpoints_persisted = self
            .scanner_checkpoints_persisted
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .values()
            .cloned()
            .collect();
        m.scan_checkpoint_save_failures = self.scanner_checkpoint_save_failures.load(Ordering::Relaxed);
        m.scan_checkpoint_used = self.scanner_checkpoint_used.load(Ordering::Relaxed);
        m.scan_progress_prepare_timeouts = self.scanner_progress_prepare_timeouts.load(Ordering::Relaxed);
        m.scan_progress_writes = self.scanner_progress_writes.load(Ordering::Relaxed);
        m.scan_progress_write_failures = self.scanner_progress_write_failures.load(Ordering::Relaxed);
        m.scan_checkpoint_cleared = self.scanner_checkpoint_cleared.load(Ordering::Relaxed);
        m.scan_checkpoint_ignored = self.scanner_checkpoint_ignored.load(Ordering::Relaxed);
        m.scan_checkpoint_stale = self.scanner_checkpoint_stale.load(Ordering::Relaxed);
        m.source_work = self.scanner_source_work_counter_snapshots(&self.scanner_source_work);
        m.replication_repair = self.scanner_replication_repair_work_counter_snapshots(&self.scanner_replication_repair_work);
        m.partial_cycles = self.partial_scan_cycles.load(Ordering::Relaxed);

        // Lifetime operation counts
        for (i, operation) in self.operations.iter().enumerate().take(Metric::Last as usize) {
            let count = operation.load(Ordering::Relaxed);
            if count > 0
                && let Some(metric) = Metric::from_index(i)
            {
                m.life_time_ops.insert(metric.as_str().to_string(), count);
            }
        }

        // Last-minute stats for realtime metrics — now plain sync calls
        for (i, latency) in self.latency.iter().enumerate().take(Metric::LastRealtime as usize) {
            let last_min = latency.total();
            if last_min.n > 0
                && let Some(metric) = Metric::from_index(i)
            {
                m.last_minute.actions.insert(
                    metric.as_str().to_string(),
                    ScannerTimedAction {
                        count: last_min.n,
                        acc_time: last_min.total,
                        bytes: last_min.size,
                    },
                );
            }
        }

        // Lifetime ILM counts
        for (i, action_count) in self.actions.iter().enumerate().take(IlmAction::ActionCount as usize) {
            let count = action_count.load(Ordering::Relaxed);
            if count > 0
                && let Some(action) = IlmAction::from_index(i)
            {
                m.life_time_ilm.insert(action.as_str().to_string(), count);
            }
        }

        // Last-minute ILM latency — plain sync calls
        for (i, action_latency) in self.actions_latency.iter().enumerate().take(IlmAction::ActionCount as usize) {
            let last_min = action_latency.total();
            if last_min.n > 0
                && let Some(action) = IlmAction::from_index(i)
            {
                m.last_minute.ilm.insert(
                    action.as_str().to_string(),
                    ScannerTimedAction {
                        count: last_min.n,
                        acc_time: last_min.total,
                        bytes: last_min.size,
                    },
                );
            }
        }

        m.pacing_pressure = scanner_pacing_pressure(&m);
        m.maintenance_control = scanner_maintenance_control(&m);

        (m, runtime_details)
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Path tracking helpers
// ---------------------------------------------------------------------------

pub type UpdateCurrentPathFn = Arc<dyn Fn(&str) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;
pub type CloseDiskFn = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// Register a new disk in the global path tracker and return two callbacks:
/// one to update the current path and one to deregister the disk when done.
pub async fn current_path_updater(disk: &str, initial: &str) -> (UpdateCurrentPathFn, CloseDiskFn) {
    register_current_path(&global_metrics().current_paths, disk, initial).await
}

async fn register_current_path(
    current_paths: &Arc<RwLock<HashMap<String, Arc<CurrentPathTracker>>>>,
    disk: &str,
    initial: &str,
) -> (UpdateCurrentPathFn, CloseDiskFn) {
    let tracker = Arc::new(CurrentPathTracker::new(initial.to_string()));
    let disk_name = disk.to_string();

    current_paths.write().await.insert(disk_name.clone(), Arc::clone(&tracker));

    let update_fn: UpdateCurrentPathFn = {
        let tracker = Arc::clone(&tracker);
        Arc::new(move |path: &str| {
            let tracker = Arc::clone(&tracker);
            let path = path.to_string();
            Box::pin(async move { tracker.update_path(path).await })
        })
    };

    let done_fn: CloseDiskFn = {
        let disk = disk_name;
        let current_paths = Arc::clone(current_paths);
        let tracker = Arc::clone(&tracker);
        Arc::new(move || {
            let disk = disk.clone();
            let current_paths = Arc::clone(&current_paths);
            let tracker = Arc::clone(&tracker);
            Box::pin(async move {
                let mut paths = current_paths.write().await;
                if paths.get(&disk).is_some_and(|current| Arc::ptr_eq(current, &tracker)) {
                    paths.remove(&disk);
                }
            })
        })
    };

    (update_fn, done_fn)
}

// ---------------------------------------------------------------------------
// CloseDiskGuard
// ---------------------------------------------------------------------------

pub struct CloseDiskGuard(Option<CloseDiskFn>);

impl CloseDiskGuard {
    pub fn new(close_disk: CloseDiskFn) -> Self {
        Self(Some(close_disk))
    }

    pub async fn close(&mut self) {
        let Some(close_disk) = self.0.clone() else {
            return;
        };
        close_disk().await;
        self.0 = None;
    }
}

impl Drop for CloseDiskGuard {
    fn drop(&mut self) {
        if let Some(close_disk) = self.0.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(close_disk());
        }
        // If there is no runtime we are in a test or shutdown path; skip cleanup.
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tier_cell(metrics: &Metrics, operation: TierRequestOperation, outcome: TierRequestOutcome) -> u64 {
        metrics
            .tier_request_counts()
            .into_iter()
            .find(|count| count.operation == operation && count.outcome == outcome)
            .map(|count| count.count)
            .expect("every operation/outcome cell must be reported")
    }

    #[test]
    fn a_tier_request_lands_in_exactly_one_operation_outcome_cell() {
        let metrics = Metrics::default();
        metrics.record_tier_request(TierRequestOperation::Put, TierRequestOutcome::Success);

        assert_eq!(tier_cell(&metrics, TierRequestOperation::Put, TierRequestOutcome::Success), 1);
        assert_eq!(
            metrics
                .tier_request_counts()
                .into_iter()
                .map(|count| count.count)
                .sum::<u64>(),
            1,
            "one request must not increment a second cell"
        );
    }

    #[test]
    fn every_operation_outcome_pair_has_its_own_cell() {
        let metrics = Metrics::default();
        for operation in TierRequestOperation::ALL {
            for outcome in TierRequestOutcome::ALL {
                metrics.record_tier_request(operation, outcome);
            }
        }

        let counts = metrics.tier_request_counts();
        assert_eq!(
            counts.len(),
            TierRequestOperation::ALL.len() * TierRequestOutcome::ALL.len(),
            "the series set is fixed by the two label enums"
        );
        assert!(
            counts.iter().all(|count| count.count == 1),
            "two different pairs must not share a counter slot"
        );
    }

    #[test]
    fn a_backend_error_is_classified_without_reading_its_message() {
        assert_eq!(
            TierRequestOutcome::from_error(&std::io::Error::new(std::io::ErrorKind::TimedOut, "s3.example.com:9000 timed out")),
            TierRequestOutcome::Timeout
        );
        assert_eq!(
            TierRequestOutcome::from_error(&std::io::Error::new(std::io::ErrorKind::Interrupted, "cancelled")),
            TierRequestOutcome::Cancelled
        );
        assert_eq!(
            TierRequestOutcome::from_error(&std::io::Error::other("AccessDenied")),
            TierRequestOutcome::BackendError
        );
    }

    #[test]
    fn tier_request_labels_are_stable_identifiers() {
        assert_eq!(TierRequestOperation::Put.as_label(), "put");
        assert_eq!(TierRequestOperation::InUse.as_label(), "in_use");
        assert_eq!(TierRequestOutcome::BackendError.as_label(), "backend_error");
    }

    #[test]
    fn scanner_metrics_report_timestamps_serialize_as_rfc3339_utc() {
        let report = ScannerMetricsReport {
            collected_at: Timestamp::constant(1_700_000_000, 123_456_000),
            current_started: Timestamp::constant(1_699_999_940, 0),
            cycles_completed_at: vec![Timestamp::constant(1_700_000_060, 987_654_000)],
            ..Default::default()
        };

        let value = serde_json::to_value(&report).expect("scanner metrics report should serialize");

        assert_eq!(value["collected_at"].as_str(), Some("2023-11-14T22:13:20.123456Z"));
        assert_eq!(value["current_started"].as_str(), Some("2023-11-14T22:12:20Z"));
        assert_eq!(value["cycles_completed_at"][0].as_str(), Some("2023-11-14T22:14:20.987654Z"));
    }

    #[tokio::test]
    async fn site_resync_admission_distinguishes_new_work_replays_and_rejections() {
        let metrics = Metrics::new();
        for admission in [Ok(true), Ok(false), Err(())] {
            metrics.record_site_resync_admission(&admission);
        }
        let report = metrics.report().await;
        let site = report
            .source_work
            .iter()
            .find(|work| work.source == "site_replication")
            .unwrap();
        let active = report
            .replication_repair
            .iter()
            .find(|work| work.kind == "active_resync")
            .unwrap();
        assert_eq!((site.checked, site.queued, site.skipped, site.missed, site.executed), (3, 1, 1, 1, 0));
        assert_eq!(
            (active.checked, active.queued, active.skipped, active.missed, active.executed),
            (3, 1, 1, 1, 0)
        );
        let bucket = report
            .source_work
            .iter()
            .find(|work| work.source == "bucket_replication")
            .unwrap();
        assert_eq!((bucket.checked, bucket.queued), (0, 0));
    }

    #[tokio::test]
    async fn close_disk_guard_runs_cleanup_when_an_early_return_drops_it() {
        let (closed_tx, closed_rx) = tokio::sync::oneshot::channel();
        let closed_tx = Arc::new(std::sync::Mutex::new(Some(closed_tx)));
        let close_disk: CloseDiskFn = {
            let closed_tx = Arc::clone(&closed_tx);
            Arc::new(move || {
                let closed_tx = closed_tx.lock().expect("close callback lock").take();
                Box::pin(async move {
                    if let Some(closed_tx) = closed_tx {
                        let _ = closed_tx.send(());
                    }
                })
            })
        };

        let guard = CloseDiskGuard::new(close_disk);
        drop(guard);

        tokio::time::timeout(std::time::Duration::from_secs(1), closed_rx)
            .await
            .expect("drop cleanup should run")
            .expect("drop cleanup should signal");
    }

    #[tokio::test]
    async fn close_disk_guard_runs_explicit_cleanup_once() {
        let close_count = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let close_disk: CloseDiskFn = {
            let close_count = Arc::clone(&close_count);
            Arc::new(move || {
                close_count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                Box::pin(std::future::ready(()))
            })
        };

        let mut guard = CloseDiskGuard::new(close_disk);
        guard.close().await;
        drop(guard);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;

        assert_eq!(close_count.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn current_path_updater_registers_before_return() {
        let disk = format!("test-disk-{}", uuid::Uuid::new_v4());
        let (_update_path, close_disk) = current_path_updater(&disk, "bucket-a").await;

        assert!(global_metrics().current_paths.read().await.contains_key(&disk));

        close_disk().await;
        assert!(!global_metrics().current_paths.read().await.contains_key(&disk));
    }

    #[tokio::test]
    async fn stale_path_cleanup_preserves_a_replacement_scan() {
        let metrics = Metrics::new();
        let (_, close_first) = register_current_path(&metrics.current_paths, "remote-node/disk", "first-bucket").await;
        let (_, close_second) = register_current_path(&metrics.current_paths, "remote-node/disk", "second-bucket").await;
        close_first().await;
        assert_eq!(metrics.get_current_paths().await, vec!["remote-node/disk/second-bucket"]);
        close_second().await;
        assert!(metrics.get_current_paths().await.is_empty());
    }

    #[tokio::test]
    async fn cancelled_path_guard_cleans_up_its_remote_scan() {
        let metrics = Metrics::new();
        let (_, close_path) = register_current_path(&metrics.current_paths, "remote-node/disk", "bucket").await;
        let guard = CloseDiskGuard::new(close_path);
        assert_eq!(metrics.report().await.active_paths, vec!["remote-node/disk/bucket"]);
        drop(guard);
        tokio::time::timeout(Duration::from_secs(1), async {
            while !metrics.get_current_paths().await.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled remote path guard must remove its registration");
    }

    #[tokio::test]
    async fn report_counts_active_scan_paths() {
        let metrics = Metrics::new();
        let updated_at = Timestamp::now() - jiff::SignedDuration::from_secs(12);
        metrics.current_paths.write().await.insert(
            "disk-a".to_string(),
            Arc::new(CurrentPathTracker::new_at("bucket-a".to_string(), updated_at)),
        );

        let report = metrics.report().await;

        assert_eq!(report.active_scan_paths, 1);
        assert!(
            report.oldest_active_path_age_seconds >= 12,
            "expected active path age to reflect last path update"
        );
        assert_eq!(report.ongoing_buckets, 0);
        assert_eq!(report.active_paths, vec!["disk-a/bucket-a".to_string()]);
    }

    #[tokio::test]
    async fn report_active_path_age_uses_last_path_update() {
        let metrics = Metrics::new();
        let tracker = Arc::new(CurrentPathTracker::new_at(
            "bucket-a".to_string(),
            Timestamp::now() - jiff::SignedDuration::from_secs(60 * 60),
        ));
        metrics
            .current_paths
            .write()
            .await
            .insert("disk-a".to_string(), Arc::clone(&tracker));

        tracker.update_path("bucket-a/prefix".to_string()).await;

        let report = metrics.report().await;

        assert_eq!(report.active_paths, vec!["disk-a/bucket-a/prefix".to_string()]);
        assert!(
            report.oldest_active_path_age_seconds < 5,
            "expected active path age to reset after path update"
        );
    }

    #[tokio::test]
    async fn report_includes_scanner_queue_state() {
        let metrics = Metrics::new();
        metrics.record_scanner_set_scan_state(Some(3), Some(5), Some(2));
        metrics.record_scanner_disk_bucket_scan_state("0", "0", Some(2), Some(7), Some(1));
        metrics.record_scanner_disk_bucket_scan_state("0", "1", Some(4), Some(11), Some(3));

        let report = metrics.report().await;

        assert_eq!(report.current_set_scan_concurrency_limit, 3);
        assert_eq!(report.last_cycle_set_scan_concurrency_limit, 3);
        assert_eq!(report.current_set_scans_queued, 5);
        assert_eq!(report.current_set_scans_active, 2);
        assert_eq!(report.current_disk_scan_concurrency_limit, 6);
        assert_eq!(report.current_disk_bucket_scans_queued, 18);
        assert_eq!(report.current_disk_bucket_scans_active, 4);

        metrics.reset_scanner_set_scan_state();
        let report = metrics.report().await;

        assert_eq!(report.current_set_scan_concurrency_limit, 0);
        assert_eq!(report.last_cycle_set_scan_concurrency_limit, 3);
        assert_eq!(report.current_set_scans_queued, 0);
        assert_eq!(report.current_set_scans_active, 0);
        assert_eq!(report.current_disk_scan_concurrency_limit, 0);
        assert_eq!(report.current_disk_bucket_scans_queued, 0);
        assert_eq!(report.current_disk_bucket_scans_active, 0);
    }

    #[tokio::test]
    async fn report_counts_scanned_versions_independent_of_lifecycle() {
        let metrics = Metrics::new();

        // No ILM configuration touched: scanned versions must still accrue so
        // rustfs_scanner_versions_scanned_total reflects real coverage.
        metrics.record_scanner_versions_scanned(3);
        metrics.record_scanner_versions_scanned(5);

        let report = metrics.report().await;

        assert_eq!(report.versions_scanned, 8);
        // ILM-checked versions live on the Lifecycle source and stay zero when
        // no lifecycle evaluation ran.
        let lifecycle_checked = report
            .source_work
            .iter()
            .find(|s| s.source == "lifecycle")
            .map(|s| s.checked)
            .unwrap_or_default();
        assert_eq!(lifecycle_checked, 0);
    }

    #[tokio::test]
    async fn report_tracks_lifecycle_checked_versions_separately() {
        let metrics = Metrics::new();

        // Simulate the scanner walking versions and, on a lifecycle-configured
        // bucket, handing a subset to the ILM evaluator.
        metrics.record_scanner_versions_scanned(10);
        metrics.record_scanner_source_checked(ScannerWorkSource::Lifecycle, 4);

        let report = metrics.report().await;

        assert_eq!(report.versions_scanned, 10, "total scanned versions independent of ILM");
        let lifecycle_checked = report
            .source_work
            .iter()
            .find(|s| s.source == "lifecycle")
            .map(|s| s.checked)
            .unwrap_or_default();
        assert_eq!(lifecycle_checked, 4, "ILM-checked versions tracked on the Lifecycle source");
    }

    #[tokio::test]
    async fn report_includes_disk_io_budget_waits_in_pacing_and_freshness() {
        let metrics = Metrics::new();
        metrics.record_scanner_disk_io_budget_wait(Duration::from_millis(250));
        metrics.record_scanner_disk_io_budget_wait(Duration::from_millis(750));
        metrics.record_scan_cycle_complete(true, Duration::from_secs(10));
        metrics.record_scan_cycle_work(ScanCycleWorkSnapshot {
            disk_io_budget_wait_events: 2,
            disk_io_budget_wait_duration_millis: 1_000,
            ..Default::default()
        });

        let report = metrics.report().await;

        assert_eq!(report.usage_freshness.disk_io_budget_wait_events, 2);
        assert_eq!(report.usage_freshness.disk_io_budget_wait_millis, 1_000);
        assert!(report.usage_freshness.last_disk_io_budget_wait_unix_secs > 0);
        assert_eq!(report.last_cycle_disk_io_budget_wait_events, 2);
        assert_eq!(report.last_cycle_disk_io_budget_wait_duration_seconds, 1.0);
        assert_eq!(report.pacing_pressure.primary_pressure, "disk_io_budget");
        assert!(report.pacing_pressure.last_cycle_pause_observed);
        assert_eq!(report.pacing_pressure.last_cycle_disk_io_budget_wait_ratio, 0.1);
        assert_eq!(report.pacing_pressure.last_cycle_total_pause_ratio, 0.1);
        assert_eq!(report.pacing_pressure.last_cycle_throttle_sleep_ratio, 0.0);
    }

    #[tokio::test]
    async fn report_derives_scanner_pacing_pressure() {
        let metrics = Metrics::new();
        metrics.record_scanner_set_scan_state(Some(2), Some(3), Some(1));
        metrics.record_scanner_disk_bucket_scan_state("0", "0", Some(1), Some(4), Some(1));
        metrics.record_scan_cycle_partial_with_source(
            Duration::from_secs(10),
            ScanCyclePartialReason::Runtime,
            Some(ScannerWorkSource::Usage),
        );
        metrics.record_scan_cycle_work(ScanCycleWorkSnapshot {
            yield_events: 2,
            yield_duration_millis: 500,
            throttle_sleep_events: 4,
            throttle_sleep_duration_millis: 2500,
            ..Default::default()
        });

        let report = metrics.report().await;

        assert_eq!(report.pacing_pressure.primary_pressure, "queued_scans");
        assert_eq!(report.pacing_pressure.current_queued_scans, 7);
        assert_eq!(report.pacing_pressure.current_active_scans, 2);
        assert!(report.pacing_pressure.last_cycle_budget_limited);
        assert!(report.pacing_pressure.last_cycle_pause_observed);
        assert_eq!(report.pacing_pressure.last_cycle_throttle_sleep_ratio, 0.25);
        assert_eq!(report.pacing_pressure.last_cycle_yield_ratio, 0.05);
        assert_eq!(report.pacing_pressure.last_cycle_total_pause_ratio, 0.3);
    }

    #[tokio::test]
    async fn report_includes_scanner_checkpoint_status() {
        let metrics = Metrics::new();
        metrics.record_scanner_checkpoint_set(1, "bucket/child-a", "directories");
        metrics.record_scanner_checkpoint_used();

        let report = metrics.report().await;

        let checkpoint = report.scan_checkpoint.as_ref().expect("scanner checkpoint should be visible");
        assert_eq!(checkpoint.version, 1);
        assert_eq!(checkpoint.resume_after, "bucket/child-a");
        assert_eq!(checkpoint.reason, "directories");
        assert_eq!(checkpoint.last_event, "used");
        assert_eq!(report.scan_checkpoint_used, 1);
        assert_eq!(report.scan_checkpoint_cleared, 0);

        metrics.record_scanner_checkpoint_stale();
        metrics.record_scanner_checkpoint_cleared();
        let report = metrics.report().await;

        assert!(report.scan_checkpoint.is_none());
        assert_eq!(report.scan_checkpoint_used, 1);
        assert_eq!(report.scan_checkpoint_stale, 1);
        assert_eq!(report.scan_checkpoint_cleared, 1);
    }

    #[tokio::test]
    async fn report_distinguishes_persisted_checkpoints_from_memory_and_failures() {
        let metrics = Metrics::new();
        let saved = ScannerCheckpointReport {
            version: 1,
            resume_after: "bucket/first".to_string(),
            reason: "objects".to_string(),
            last_event: "saved".to_string(),
        };
        metrics.record_scanner_checkpoint_saved(0, 1, "bucket", Some(saved.clone()));
        metrics.record_scanner_checkpoint_set(1, "bucket/second", "objects");
        metrics.record_scanner_checkpoint_save_failed();
        let report = metrics.report().await;
        assert_eq!(report.scan_checkpoint_save_failures, 1);
        assert_eq!(report.scan_checkpoint.expect("in-memory cursor").resume_after, "bucket/second");
        assert_eq!(report.scan_checkpoints_persisted.len(), 1);
        assert_eq!(report.scan_checkpoints_persisted[0].checkpoint, Some(saved));
        assert_eq!(report.scan_checkpoints_persisted[0].set_index, 1);
        assert!(report.scan_checkpoints_persisted[0].saved_unix_secs > 0);
        metrics.record_scanner_checkpoint_saved(0, 1, "other-bucket", None);
        metrics.record_scanner_checkpoint_saved(0, 2, "bucket", None);
        let report = metrics.report().await;
        assert_eq!(
            report.scan_checkpoints_persisted.len(),
            2,
            "retain at most one save per set, not per bucket"
        );
        assert_eq!(report.scan_checkpoints_persisted[0].bucket, "other-bucket");
        assert!(report.scan_checkpoints_persisted[0].checkpoint.is_none());
    }

    #[tokio::test]
    async fn report_includes_scanner_source_work() {
        let metrics = Metrics::new();
        metrics.record_scanner_source_work(
            ScannerWorkSource::Usage,
            ScannerSourceWorkUpdate {
                checked: 3,
                executed: 1,
                ..Default::default()
            },
        );
        metrics.record_scanner_source_work(
            ScannerWorkSource::Lifecycle,
            ScannerSourceWorkUpdate {
                queued: 2,
                executed: 1,
                failed: 1,
                missed: 3,
                ..Default::default()
            },
        );
        metrics.record_scanner_ilm_enqueue_result(4, true);
        metrics.record_scanner_ilm_enqueue_result(5, false);

        let report = metrics.report().await;

        let usage = report
            .source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Usage.as_str())
            .expect("usage source work should be visible");
        assert_eq!(usage.checked, 3);
        assert_eq!(usage.executed, 1);

        let lifecycle = report
            .source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source work should be visible");
        assert_eq!(lifecycle.queued, 6);
        assert_eq!(lifecycle.executed, 1);
        assert_eq!(lifecycle.failed, 1);
        assert_eq!(lifecycle.missed, 8);
    }

    #[tokio::test]
    async fn report_splits_scanner_lifecycle_actions_by_expiry_and_transition() {
        let metrics = Metrics::new();
        let start = metrics.start_scan_cycle_work();

        metrics.record_scanner_lifecycle_action(IlmAction::DeleteAction, 2);
        metrics.record_scanner_lifecycle_action(IlmAction::DeleteRestoredVersionAction, 3);
        metrics.record_scanner_lifecycle_action(IlmAction::TransitionAction, 5);
        metrics.record_scanner_lifecycle_action(IlmAction::TransitionVersionAction, 7);

        let report = metrics.report().await;

        assert_eq!(report.current_cycle_ilm_actions, 17);
        assert_eq!(report.current_cycle_lifecycle_expiry_actions, 5);
        assert_eq!(report.current_cycle_lifecycle_transition_actions, 12);

        metrics.finish_scan_cycle_work(start);
        let report = metrics.report().await;

        assert_eq!(report.last_cycle_ilm_actions, 17);
        assert_eq!(report.last_cycle_lifecycle_expiry_actions, 5);
        assert_eq!(report.last_cycle_lifecycle_transition_actions, 12);
    }

    #[tokio::test]
    async fn report_includes_scanner_lifecycle_transition_status() {
        let metrics = Metrics::new();
        metrics.record_scanner_lifecycle_transition_state(ScannerLifecycleTransitionStateUpdate {
            queue_capacity: 16,
            queued: 5,
            active: 2,
            workers: 4,
            queue_full: 3,
            queue_send_timeout: 1,
            compensation_scheduled: 2,
            compensation_pending: 3,
            compensation_running: 1,
        });
        metrics.record_scanner_transition_enqueue_result(6, true);
        metrics.record_scanner_transition_enqueue_result(2, false);
        metrics.record_scanner_transition_completed(4);
        metrics.record_scanner_transition_failed(1);

        let report = metrics.report().await;

        assert_eq!(report.lifecycle_transition.current_queue_capacity, 16);
        assert_eq!(report.lifecycle_transition.current_queued, 5);
        assert_eq!(report.lifecycle_transition.current_active, 2);
        assert_eq!(report.lifecycle_transition.current_workers, 4);
        assert_eq!(report.lifecycle_transition.queue_full, 3);
        assert_eq!(report.lifecycle_transition.queue_send_timeout, 1);
        assert_eq!(report.lifecycle_transition.compensation_scheduled, 2);
        assert_eq!(report.lifecycle_transition.compensation_pending, 3);
        assert_eq!(report.lifecycle_transition.compensation_running, 1);
        assert_eq!(report.lifecycle_transition.scanner_queued, 6);
        assert_eq!(report.lifecycle_transition.scanner_missed, 2);
        assert_eq!(report.lifecycle_transition.completed, 4);
        assert_eq!(report.lifecycle_transition.failed, 1);
    }

    #[tokio::test]
    async fn report_includes_scanner_lifecycle_expiry_status() {
        let metrics = Metrics::new();
        metrics.record_scanner_lifecycle_expiry_state(ScannerLifecycleExpiryStateUpdate {
            queue_capacity: 16,
            queued: 5,
            active: 2,
            workers: 4,
            queue_missed: 3,
        });
        metrics.record_scanner_expiry_enqueue_result(6, true);
        metrics.record_scanner_expiry_enqueue_result(2, false);
        metrics.record_scanner_expiry_blocked(4);
        metrics.record_scanner_expiry_delete_failed(1);

        let report = metrics.report().await;

        assert_eq!(report.lifecycle_expiry.current_queue_capacity, 16);
        assert_eq!(report.lifecycle_expiry.current_queued, 5);
        assert_eq!(report.lifecycle_expiry.current_active, 2);
        assert_eq!(report.lifecycle_expiry.current_workers, 4);
        assert_eq!(report.lifecycle_expiry.queue_missed, 3);
        assert_eq!(report.lifecycle_expiry.scanner_queued, 6);
        assert_eq!(report.lifecycle_expiry.scanner_missed, 2);
        assert_eq!(report.lifecycle_expiry.scanner_blocked, 4);
        assert_eq!(report.lifecycle_expiry.scanner_not_enqueued, 2);
        assert_eq!(report.lifecycle_expiry.delete_failed, 1);
    }

    #[tokio::test]
    async fn report_derives_scanner_maintenance_control_status() {
        let metrics = Metrics::new();
        let start = metrics.start_scan_cycle_work();
        metrics.record_scanner_source_checked(ScannerWorkSource::Usage, 3);
        metrics.record_scanner_source_missed(ScannerWorkSource::Lifecycle, 2);
        metrics.record_scanner_source_queued(ScannerWorkSource::BucketReplication, 1);
        metrics.record_scan_cycle_partial_with_source(
            Duration::from_secs(5),
            ScanCyclePartialReason::Objects,
            Some(ScannerWorkSource::Usage),
        );
        metrics.record_scanner_lifecycle_transition_state(ScannerLifecycleTransitionStateUpdate {
            queue_capacity: 4,
            queued: 2,
            queue_full: 1,
            ..Default::default()
        });

        let report = metrics.report().await;

        assert_eq!(report.maintenance_control.primary_control, "blocked_source");
        let usage = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Usage.as_str())
            .expect("usage source control should be visible");
        assert_eq!(usage.state, "deferred");
        assert_eq!(usage.reason, "partial_cycle");
        assert_eq!(usage.current_checked, 3);
        assert_eq!(usage.partial_cycles, 1);

        let lifecycle = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source control should be visible");
        assert_eq!(lifecycle.state, "blocked");
        assert_eq!(lifecycle.reason, "missed_work");
        assert_eq!(lifecycle.current_missed, 2);
        assert_eq!(lifecycle.backlog, 2);

        let bucket_replication = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::BucketReplication.as_str())
            .expect("bucket replication source control should be visible");
        assert_eq!(bucket_replication.state, "active");
        assert_eq!(bucket_replication.reason, "queued_work");
        assert_eq!(bucket_replication.current_queued, 1);

        metrics.finish_scan_cycle_work(start);
    }

    #[test]
    fn unresolved_heal_work_only_reflects_the_active_cycle() {
        let metrics = Metrics::new();
        assert!(!metrics.current_scan_cycle_has_unresolved_heal_work());

        let start = metrics.start_scan_cycle_work();
        metrics.record_scanner_source_missed(ScannerWorkSource::Heal, 1);
        assert!(metrics.current_scan_cycle_has_unresolved_heal_work());

        metrics.finish_scan_cycle_work(start);
        assert!(!metrics.current_scan_cycle_has_unresolved_heal_work());

        let start = metrics.start_scan_cycle_work();
        metrics.record_scanner_source_queued(ScannerWorkSource::Heal, 1);
        assert!(metrics.current_scan_cycle_has_unresolved_heal_work());
        metrics.finish_scan_cycle_work(start);

        let start = metrics.start_scan_cycle_work();
        metrics.record_scanner_source_work(
            ScannerWorkSource::Bitrot,
            ScannerSourceWorkUpdate {
                skipped: 1,
                ..Default::default()
            },
        );
        assert!(metrics.current_scan_cycle_has_unresolved_heal_work());
        metrics.finish_scan_cycle_work(start);

        let start = metrics.start_scan_cycle_work();
        metrics.record_scanner_source_failed(ScannerWorkSource::Bitrot, 1);
        assert!(metrics.current_scan_cycle_has_unresolved_heal_work());
        metrics.finish_scan_cycle_work(start);
    }

    #[tokio::test]
    async fn report_marks_transition_failures_as_blocked_lifecycle_control() {
        let metrics = Metrics::new();
        let _start = metrics.start_scan_cycle_work();

        metrics.record_scanner_transition_failed(2);
        let report = metrics.report().await;

        let lifecycle_work = report
            .current_cycle_source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("current lifecycle source work should be visible");
        assert_eq!(lifecycle_work.failed, 2);

        let lifecycle = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source control should be visible");
        assert_eq!(report.maintenance_control.primary_control, "blocked_source");
        assert_eq!(lifecycle.state, "blocked");
        assert_eq!(lifecycle.reason, "transition_failed");
        assert_eq!(lifecycle.backlog, 2);
    }

    #[tokio::test]
    async fn report_marks_off_cycle_transition_failures_as_blocked_lifecycle_control() {
        let metrics = Metrics::new();
        let start = metrics.start_scan_cycle_work();
        metrics.finish_scan_cycle_work(start);

        metrics.record_scanner_transition_failed(1);
        let report = metrics.report().await;

        assert!(report.current_cycle_source_work.is_empty());
        let lifecycle_work = report
            .last_cycle_source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("last-cycle lifecycle source work should be visible");
        assert_eq!(lifecycle_work.failed, 1);

        let lifecycle = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source control should be visible");
        assert_eq!(report.maintenance_control.primary_control, "blocked_source");
        assert_eq!(lifecycle.state, "blocked");
        assert_eq!(lifecycle.reason, "transition_failed");
        assert_eq!(lifecycle.backlog, 1);
    }

    #[tokio::test]
    async fn report_marks_expiry_queue_backlog_as_lifecycle_control() {
        let metrics = Metrics::new();
        metrics.record_scanner_lifecycle_expiry_state(ScannerLifecycleExpiryStateUpdate {
            queued: 2,
            active: 1,
            ..Default::default()
        });

        let report = metrics.report().await;

        let lifecycle = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source control should be visible");
        assert_eq!(report.maintenance_control.primary_control, "active_source");
        assert_eq!(lifecycle.state, "active");
        assert_eq!(lifecycle.reason, "expiry_queue_backlog");
        assert_eq!(lifecycle.backlog, 3);
    }

    #[tokio::test]
    async fn report_marks_running_transition_compensation_as_lifecycle_backlog() {
        let metrics = Metrics::new();
        metrics.record_scanner_lifecycle_transition_state(ScannerLifecycleTransitionStateUpdate {
            compensation_running: 1,
            ..Default::default()
        });

        let report = metrics.report().await;

        let lifecycle = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source control should be visible");
        assert_eq!(report.maintenance_control.primary_control, "active_source");
        assert_eq!(lifecycle.state, "active");
        assert_eq!(lifecycle.reason, "transition_compensation_backlog");
        assert_eq!(lifecycle.backlog, 1);
    }

    #[tokio::test]
    async fn report_marks_pending_transition_compensation_as_lifecycle_backlog() {
        let metrics = Metrics::new();
        metrics.record_scanner_lifecycle_transition_state(ScannerLifecycleTransitionStateUpdate {
            compensation_pending: 2,
            ..Default::default()
        });

        let report = metrics.report().await;

        let lifecycle = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source control should be visible");
        assert_eq!(report.maintenance_control.primary_control, "active_source");
        assert_eq!(lifecycle.state, "active");
        assert_eq!(lifecycle.reason, "transition_compensation_backlog");
        assert_eq!(lifecycle.backlog, 2);
    }

    #[tokio::test]
    async fn report_uses_last_cycle_source_work_for_maintenance_control_between_cycles() {
        let metrics = Metrics::new();
        let start = metrics.start_scan_cycle_work();
        metrics.record_scanner_source_missed(ScannerWorkSource::Lifecycle, 2);

        metrics.finish_scan_cycle_work(start);
        let report = metrics.report().await;

        assert!(report.current_cycle_source_work.is_empty());
        let lifecycle = report
            .maintenance_control
            .sources
            .iter()
            .find(|source| source.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("lifecycle source control should be visible");
        assert_eq!(report.maintenance_control.primary_control, "blocked_source");
        assert_eq!(lifecycle.state, "blocked");
        assert_eq!(lifecycle.reason, "missed_work");
        assert_eq!(lifecycle.current_missed, 2);
        assert_eq!(lifecycle.backlog, 2);
    }

    #[tokio::test]
    async fn scanner_metrics_update_source_work() {
        let metrics = Metrics::new();
        metrics.record_source_work_for_metric(Metric::ScanObject, 3);
        metrics.record_source_work_for_metric(Metric::ScanFolder, 2);
        metrics.record_source_work_for_metric(Metric::SaveUsage, 1);
        metrics.record_source_work_for_metric(Metric::CheckReplication, 4);
        metrics.record_source_work_for_metric(Metric::HealCheck, 5);
        metrics.record_source_work_for_metric(Metric::HealAbandonedObject, 6);

        let report = metrics.report().await;

        let usage = report
            .source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Usage.as_str())
            .expect("usage source work should be visible");
        assert_eq!(usage.checked, 5);
        assert_eq!(usage.executed, 1);

        let bucket_replication = report
            .source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::BucketReplication.as_str())
            .expect("bucket replication source work should be visible");
        assert_eq!(bucket_replication.checked, 4);

        let heal = report
            .source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Heal.as_str())
            .expect("heal source work should be visible");
        assert_eq!(heal.checked, 5);
        assert_eq!(heal.executed, 0);
    }

    #[tokio::test]
    async fn report_includes_scanner_replication_repair_work() {
        let metrics = Metrics::new();

        metrics.record_scanner_replication_repair_work(
            ScannerReplicationRepairKind::BucketObject,
            ScannerSourceWorkUpdate::queued(2),
        );
        metrics.record_scanner_replication_repair_work(
            ScannerReplicationRepairKind::BucketDeleteMarker,
            ScannerSourceWorkUpdate::missed(1),
        );
        metrics.record_scanner_replication_repair_work(
            ScannerReplicationRepairKind::BucketVersionPurge,
            ScannerSourceWorkUpdate {
                skipped: 3,
                ..Default::default()
            },
        );
        metrics.record_scanner_replication_repair_work(
            ScannerReplicationRepairKind::BucketExistingObject,
            ScannerSourceWorkUpdate::queued(4),
        );
        metrics.record_scanner_replication_repair_work(
            ScannerReplicationRepairKind::SitePassiveRequeue,
            ScannerSourceWorkUpdate::missed(5),
        );
        metrics.record_scanner_replication_repair_work(
            ScannerReplicationRepairKind::SiteActiveResync,
            ScannerSourceWorkUpdate::queued(6),
        );

        let report = metrics.report().await;
        let object = report
            .replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "object")
            .expect("bucket object repair work should be visible");
        assert_eq!(object.scanner_role, "repair_admission");
        assert_eq!(object.execution_owner, "bucket_replication_queue");
        assert_eq!(object.queued, 2);

        let delete_marker = report
            .replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "delete_marker")
            .expect("bucket delete-marker repair work should be visible");
        assert_eq!(delete_marker.scanner_role, "repair_admission");
        assert_eq!(delete_marker.execution_owner, "bucket_replication_queue");
        assert_eq!(delete_marker.missed, 1);

        let version_purge = report
            .replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "version_purge")
            .expect("bucket version purge repair work should be visible");
        assert_eq!(version_purge.scanner_role, "repair_admission");
        assert_eq!(version_purge.execution_owner, "bucket_replication_queue");
        assert_eq!(version_purge.skipped, 3);

        let existing_object = report
            .replication_repair
            .iter()
            .find(|repair| repair.source == "bucket_replication" && repair.kind == "existing_object")
            .expect("bucket existing object repair work should be visible");
        assert_eq!(existing_object.scanner_role, "repair_admission");
        assert_eq!(existing_object.execution_owner, "bucket_replication_queue");
        assert_eq!(existing_object.queued, 4);

        let passive_requeue = report
            .replication_repair
            .iter()
            .find(|repair| repair.source == "site_replication" && repair.kind == "passive_requeue")
            .expect("site passive requeue boundary work should be visible");
        assert_eq!(passive_requeue.scanner_role, "boundary_signal");
        assert_eq!(passive_requeue.execution_owner, "site_replication_runtime");
        assert_eq!(passive_requeue.missed, 5);

        let active_resync = report
            .replication_repair
            .iter()
            .find(|repair| repair.source == "site_replication" && repair.kind == "active_resync")
            .expect("site active resync boundary work should be visible");
        assert_eq!(active_resync.scanner_role, "boundary_signal");
        assert_eq!(active_resync.execution_owner, "site_replication_runtime");
        assert_eq!(active_resync.queued, 6);
    }

    #[test]
    fn scanner_replication_repair_kind_sources_are_stable() {
        let bucket_kinds = [
            ScannerReplicationRepairKind::BucketObject,
            ScannerReplicationRepairKind::BucketDeleteMarker,
            ScannerReplicationRepairKind::BucketVersionPurge,
            ScannerReplicationRepairKind::BucketExistingObject,
        ];
        for kind in bucket_kinds {
            assert_eq!(kind.source(), ScannerWorkSource::BucketReplication);
            assert_eq!(kind.scanner_role(), ScannerReplicationRepairRole::RepairAdmission);
            assert_eq!(kind.execution_owner(), ScannerReplicationExecutionOwner::BucketReplicationQueue);
        }

        assert_eq!(
            ScannerReplicationRepairKind::SitePassiveRequeue.source(),
            ScannerWorkSource::SiteReplication
        );
        assert_eq!(
            ScannerReplicationRepairKind::SiteActiveResync.source(),
            ScannerWorkSource::SiteReplication
        );
        assert_eq!(
            ScannerReplicationRepairKind::SitePassiveRequeue.scanner_role(),
            ScannerReplicationRepairRole::BoundarySignal
        );
        assert_eq!(
            ScannerReplicationRepairKind::SiteActiveResync.scanner_role(),
            ScannerReplicationRepairRole::BoundarySignal
        );
        assert_eq!(
            ScannerReplicationRepairKind::SitePassiveRequeue.execution_owner(),
            ScannerReplicationExecutionOwner::SiteReplicationRuntime
        );
        assert_eq!(
            ScannerReplicationRepairKind::SiteActiveResync.execution_owner(),
            ScannerReplicationExecutionOwner::SiteReplicationRuntime
        );
        assert_eq!(ScannerReplicationRepairKind::SitePassiveRequeue.as_str(), "passive_requeue");
        assert_eq!(ScannerReplicationRepairKind::SiteActiveResync.as_str(), "active_resync");
    }

    #[tokio::test]
    async fn report_includes_scan_cycle_source_work() {
        let metrics = Metrics::new();
        metrics.record_scanner_source_work(
            ScannerWorkSource::Usage,
            ScannerSourceWorkUpdate {
                checked: 10,
                executed: 1,
                ..Default::default()
            },
        );

        let start = metrics.start_scan_cycle_work();
        metrics.record_scanner_source_work(
            ScannerWorkSource::Usage,
            ScannerSourceWorkUpdate {
                checked: 3,
                executed: 2,
                ..Default::default()
            },
        );
        metrics.record_scanner_source_work(
            ScannerWorkSource::Lifecycle,
            ScannerSourceWorkUpdate {
                queued: 1,
                executed: 1,
                missed: 2,
                ..Default::default()
            },
        );

        let report = metrics.report().await;
        let usage = report
            .current_cycle_source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Usage.as_str())
            .expect("current cycle usage source work should be visible");
        assert_eq!(usage.checked, 3);
        assert_eq!(usage.executed, 2);

        let lifecycle = report
            .current_cycle_source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("current cycle lifecycle source work should be visible");
        assert_eq!(lifecycle.queued, 1);
        assert_eq!(lifecycle.executed, 1);
        assert_eq!(lifecycle.missed, 2);

        metrics.finish_scan_cycle_work(start);
        let report = metrics.report().await;
        assert!(report.current_cycle_source_work.is_empty());

        let usage = report
            .last_cycle_source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Usage.as_str())
            .expect("last cycle usage source work should be visible");
        assert_eq!(usage.checked, 3);
        assert_eq!(usage.executed, 2);

        let lifecycle = report
            .last_cycle_source_work
            .iter()
            .find(|work| work.source == ScannerWorkSource::Lifecycle.as_str())
            .expect("last cycle lifecycle source work should be visible");
        assert_eq!(lifecycle.queued, 1);
        assert_eq!(lifecycle.executed, 1);
        assert_eq!(lifecycle.missed, 2);
    }

    #[tokio::test]
    async fn report_preserves_current_cycle_started_time() {
        let previous_init_time = *crate::init_time::GLOBAL_INIT_TIME.read().await;
        let init_time = Timestamp::now() - jiff::SignedDuration::from_hours(1);
        let cycle_started = Timestamp::now();
        *crate::init_time::GLOBAL_INIT_TIME.write().await = Some(init_time);

        let metrics = Metrics::new();
        metrics
            .set_cycle(Some(CurrentCycle {
                current: 7,
                started: cycle_started,
                ..Default::default()
            }))
            .await;

        let report = metrics.report().await;
        *crate::init_time::GLOBAL_INIT_TIME.write().await = previous_init_time;

        assert_eq!(report.current_started, cycle_started);
    }

    #[tokio::test]
    async fn report_includes_current_scan_mode() {
        let metrics = Metrics::new();
        metrics.set_current_scan_mode(HealScanMode::Deep);

        let report = metrics.report().await;

        assert_eq!(report.current_scan_mode, HealScanMode::Deep.as_str());
    }

    #[tokio::test]
    async fn report_includes_scanner_leader_liveness() {
        let metrics = Metrics::new();

        metrics.record_scanner_leader_liveness("contended", false, "lock busy").await;
        metrics.record_scanner_cycle_end_time();
        let report = metrics.report().await;

        assert_eq!(report.leader_lock_state, "contended");
        assert!(!report.leader_lock_held_by_this_process);
        assert_eq!(report.leader_lock_last_error, "lock busy");
        assert!(report.leader_lock_last_update_unix_secs > 0);
        assert!(report.last_cycle_end_unix_secs > 0);
    }

    #[tokio::test]
    async fn report_includes_last_scan_cycle_result() {
        let metrics = Metrics::new();
        metrics.record_scan_cycle_complete(false, Duration::from_millis(1500));

        let report = metrics.report().await;

        assert_eq!(report.last_cycle_result, SCAN_CYCLE_RESULT_ERROR_LABEL);
        assert_eq!(report.last_cycle_result_code, SCAN_CYCLE_RESULT_ERROR as u64);
        assert_eq!(report.last_cycle_duration_seconds, 1.5);
        assert_eq!(report.failed_cycles, 1);
    }

    #[tokio::test]
    async fn report_tracks_superseded_cycle_without_failed_increment() {
        let metrics = Metrics::new();
        metrics.record_scan_cycle_superseded(Duration::from_millis(750));

        let report = metrics.report().await;

        assert_eq!(report.last_cycle_result, SCAN_CYCLE_RESULT_SUPERSEDED_LABEL);
        assert_eq!(report.last_cycle_result_code, u64::from(SCAN_CYCLE_RESULT_SUPERSEDED));
        assert_eq!(report.last_cycle_duration_seconds, 0.75);
        assert_eq!(report.failed_cycles, 0);
        assert_eq!(report.superseded_cycles, 1);
        assert_eq!(report.partial_cycles, 0);
    }

    #[tokio::test]
    async fn report_tracks_deferred_cycle_without_failed_increment() {
        let metrics = Metrics::new();
        metrics.record_scan_cycle_deferred(Duration::from_millis(250));

        let report = metrics.report().await;

        assert_eq!(report.last_cycle_result, SCAN_CYCLE_RESULT_DEFERRED_LABEL);
        assert_eq!(report.last_cycle_result_code, u64::from(SCAN_CYCLE_RESULT_DEFERRED));
        assert_eq!(report.last_cycle_duration_seconds, 0.25);
        assert_eq!(report.failed_cycles, 0);
        assert_eq!(report.superseded_cycles, 0);
        assert_eq!(report.partial_cycles, 0);
    }

    #[tokio::test]
    async fn report_tracks_successful_scan_cycle_without_failed_increment() {
        let metrics = Metrics::new();
        metrics.record_scan_cycle_partial_with_source(
            Duration::from_millis(500),
            ScanCyclePartialReason::Runtime,
            Some(ScannerWorkSource::Heal),
        );
        metrics.record_scan_cycle_complete(true, Duration::from_secs(2));

        let report = metrics.report().await;

        assert_eq!(report.last_cycle_result, SCAN_CYCLE_RESULT_SUCCESS_LABEL);
        assert_eq!(report.last_cycle_result_code, SCAN_CYCLE_RESULT_SUCCESS as u64);
        assert_eq!(report.last_cycle_partial_reason, SCAN_CYCLE_RESULT_UNKNOWN_LABEL);
        assert_eq!(report.last_cycle_partial_reason_code, ScanCyclePartialReason::Unknown as u8 as u64);
        assert_eq!(report.last_cycle_partial_source, SCAN_CYCLE_RESULT_UNKNOWN_LABEL);
        assert_eq!(report.last_cycle_partial_source_code, 0);
        assert_eq!(report.last_cycle_duration_seconds, 2.0);
        assert_eq!(report.failed_cycles, 0);
        assert_eq!(report.partial_cycles, 1);
    }

    #[tokio::test]
    async fn delayed_partial_state_write_can_only_update_its_own_observation() {
        let metrics = Metrics::new();
        let record = || {
            metrics.record_scan_cycle_partial_with_stage(
                Duration::from_secs(1),
                ScanCyclePartialReason::Runtime,
                None,
                Some("runtime_budget"),
            )
        };
        let old = record();
        let current = record();
        assert_eq!(
            metrics.report().await.partial_cycles,
            2,
            "both stops are visible before either state write finishes"
        );
        old.observe_state_write(false);
        assert_eq!(metrics.report().await.last_cycle_partial_stage.as_deref(), Some("runtime_budget"));
        current.observe_state_write(false);
        let failed = metrics.report().await;
        assert_eq!(failed.last_cycle_partial_stage.as_deref(), Some("cycle_state_not_durable"));
        assert_eq!(failed.partial_cycles, 2);
        assert_eq!(failed.last_cycle_partial_reason, "runtime");
        let superseded = record();
        metrics.record_scan_cycle_complete(true, Duration::ZERO);
        superseded.observe_state_write(false);
        assert!(metrics.report().await.last_cycle_partial_stage.is_none());
    }

    #[tokio::test]
    async fn partial_stage_is_reported_with_the_last_result_and_cleared_on_completion() {
        let metrics = Metrics::new();
        metrics.record_scan_cycle_partial(Duration::from_secs(1), ScanCyclePartialReason::Directories);
        let partial = serde_json::to_value(metrics.report().await).unwrap();
        assert_eq!(partial["last_cycle_partial_reason"], "directories");
        assert_eq!(partial["last_cycle_partial_stage"], "directory_budget");
        metrics.record_scan_cycle_complete(true, Duration::from_secs(1));
        let finished = serde_json::to_value(metrics.report().await).unwrap();
        assert!(
            !finished
                .as_object()
                .expect("serialized report")
                .contains_key("last_cycle_partial_stage")
        );
        let legacy: ScannerMetricsReport = serde_json::from_value(finished).expect("older reports omit the stage");
        assert_eq!(legacy.last_cycle_partial_stage, None);
    }

    #[tokio::test]
    async fn report_tracks_partial_scan_cycle_without_failed_increment() {
        let metrics = Metrics::new();
        metrics.record_scan_cycle_partial_with_source(
            Duration::from_millis(2500),
            ScanCyclePartialReason::Directories,
            Some(ScannerWorkSource::Usage),
        );

        let report = metrics.report().await;

        assert_eq!(report.last_cycle_result, SCAN_CYCLE_RESULT_PARTIAL_LABEL);
        assert_eq!(report.last_cycle_result_code, SCAN_CYCLE_RESULT_PARTIAL as u64);
        assert_eq!(report.last_cycle_partial_reason, "directories");
        assert_eq!(report.last_cycle_partial_reason_code, ScanCyclePartialReason::Directories as u8 as u64);
        assert_eq!(report.last_cycle_partial_source, ScannerWorkSource::Usage.as_str());
        assert_eq!(report.last_cycle_partial_source_code, 1);
        assert_eq!(report.last_cycle_duration_seconds, 2.5);
        assert_eq!(report.failed_cycles, 0);
        assert_eq!(report.partial_cycles, 1);
        assert_eq!(report.partial_cycles_directories, 1);
        assert_eq!(report.partial_cycles_runtime, 0);
        assert_eq!(report.partial_cycles_objects, 0);
        assert_eq!(report.partial_cycles_unknown, 0);
        let usage = report
            .partial_cycles_by_source
            .iter()
            .find(|source| source.source == ScannerWorkSource::Usage.as_str())
            .expect("usage partial source count should be visible");
        assert_eq!(usage.cycles, 1);
    }

    #[tokio::test]
    async fn issue_9629_non_budget_partial_reasons_report_specific_labels_without_budget_pressure() {
        let metrics = Metrics::new();
        for (reason, expected_label, expected_code, expected_source) in [
            (
                ScanCyclePartialReason::CacheCycleAhead,
                "cache_cycle_ahead",
                4u64,
                Some(ScannerWorkSource::Usage),
            ),
            (
                ScanCyclePartialReason::ActivityUnverified,
                "activity_unverified",
                5u64,
                Some(ScannerWorkSource::Usage),
            ),
            (
                ScanCyclePartialReason::IncompleteCoverage,
                "incomplete_coverage",
                6u64,
                Some(ScannerWorkSource::Usage),
            ),
            (ScanCyclePartialReason::Cancelled, "cancelled", 7u64, None),
        ] {
            metrics.record_scan_cycle_partial_with_source(Duration::from_secs(1), reason, expected_source);
            assert_eq!(metrics.last_cycle_partial_reason_if_partial(), Some(expected_label));
            let report = metrics.report().await;
            assert_eq!(report.last_cycle_result, SCAN_CYCLE_RESULT_PARTIAL_LABEL);
            assert_eq!(report.last_cycle_partial_reason, expected_label);
            assert_eq!(report.last_cycle_partial_reason_code, expected_code);
            assert_eq!(
                report.last_cycle_partial_source,
                expected_source
                    .map(ScannerWorkSource::as_str)
                    .unwrap_or(SCAN_CYCLE_RESULT_UNKNOWN_LABEL)
            );
            assert!(
                !report.pacing_pressure.last_cycle_budget_limited,
                "non-budget partial reason {expected_label} must not trigger cycle_budget pacing pressure"
            );
        }

        let report = metrics.report().await;
        assert_eq!(report.partial_cycles, 4);
        assert_eq!(report.partial_cycles_unknown, 0);
        assert_eq!(report.partial_cycles_cache_cycle_ahead, 1);
        assert_eq!(report.partial_cycles_activity_unverified, 1);
        assert_eq!(report.partial_cycles_incomplete_coverage, 1);
        assert_eq!(report.partial_cycles_cancelled, 1);

        metrics.record_scan_cycle_complete(true, Duration::from_secs(1));
        assert_eq!(metrics.last_cycle_partial_reason_if_partial(), None);
    }

    #[tokio::test]
    async fn report_includes_last_scan_cycle_work() {
        let metrics = Metrics::new();
        metrics.record_scan_cycle_work(ScanCycleWorkSnapshot {
            objects_scanned: 11,
            directories_scanned: 7,
            bucket_drive_scans: 3,
            bucket_drive_failures: 2,
            yield_events: 5,
            yield_duration_millis: 250,
            throttle_sleep_events: 7,
            throttle_sleep_duration_millis: 500,
            ilm_actions: 13,
            heal_objects: 2,
            replication_checks: 4,
            usage_saves: 6,
            ..Default::default()
        });

        let report = metrics.report().await;

        assert_eq!(report.last_cycle_objects_scanned, 11);
        assert_eq!(report.last_cycle_directories_scanned, 7);
        assert_eq!(report.last_cycle_bucket_drive_scans, 3);
        assert_eq!(report.last_cycle_bucket_drive_failures, 2);
        assert_eq!(report.last_cycle_yield_events, 5);
        assert_eq!(report.last_cycle_yield_duration_seconds, 0.25);
        assert_eq!(report.last_cycle_throttle_sleep_events, 7);
        assert_eq!(report.last_cycle_throttle_sleep_duration_seconds, 0.5);
        assert_eq!(report.last_cycle_ilm_actions, 13);
        assert_eq!(report.last_cycle_heal_objects, 2);
        assert_eq!(report.last_cycle_replication_checks, 4);
        assert_eq!(report.last_cycle_usage_saves, 6);
    }

    #[tokio::test]
    async fn report_includes_bucket_drive_scan_starts() {
        let metrics = Metrics::new();
        metrics.record_scan_bucket_drive_start(ScannerWorkSource::Usage, "bucket-a", "/mnt/data/1");
        metrics.record_scan_bucket_drive_failure();

        let report = metrics.report().await;

        assert_eq!(report.life_time_ops.get("scan_bucket_drive_start"), Some(&1));
        assert_eq!(report.life_time_ops.get("scan_bucket_drive_failure"), Some(&1));
    }

    #[tokio::test]
    async fn report_includes_the_last_slot_of_each_realtime_and_ilm_table() {
        assert_eq!(Metric::HealAbandonedObject as usize + 1, Metric::LastRealtime as usize);
        assert_eq!(IlmAction::DelMarkerDeleteAllVersionsAction as usize + 1, IlmAction::ActionCount as usize);
        let metrics = Metrics::new();
        let last_ilm = IlmAction::DelMarkerDeleteAllVersionsAction as usize;
        metrics.latency[Metric::HealAbandonedObject as usize].add(Duration::from_millis(1));
        metrics.actions[last_ilm].fetch_add(1, Ordering::Relaxed);
        metrics.actions_latency[last_ilm].add(Duration::from_millis(1));

        let report = metrics.report().await;

        assert_eq!(
            report
                .last_minute
                .actions
                .get("heal_abandoned_object")
                .map(|action| action.count),
            Some(1)
        );
        assert_eq!(report.life_time_ilm.get("del_marker_delete_all_versions"), Some(&1));
        assert_eq!(
            report
                .last_minute
                .ilm
                .get("del_marker_delete_all_versions")
                .map(|action| action.count),
            Some(1)
        );
    }

    #[tokio::test]
    async fn active_bucket_drive_snapshot_is_structured_and_retired_on_end() {
        let metrics = Metrics::new();
        metrics.record_scan_bucket_drive_start(ScannerWorkSource::Usage, "bucket-a", "/mnt/data/1");
        metrics.record_scan_bucket_drive_start(ScannerWorkSource::Usage, "bucket-a", "/mnt/data/1");
        let active = metrics.scanner_runtime_details_report().active_bucket_drive_scans;
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].source, ScannerWorkSource::Usage.as_str());
        assert_eq!(active[0].bucket, "bucket-a");
        assert_eq!(active[0].drive, "/mnt/data/1");
        assert_eq!(active[0].count, 2);

        metrics.record_scan_bucket_drive_end(ScannerWorkSource::Usage, "bucket-a", "/mnt/data/1");
        assert_eq!(metrics.scanner_runtime_details_report().active_bucket_drive_scans[0].count, 1);
        metrics.record_scan_bucket_drive_end(ScannerWorkSource::Usage, "bucket-a", "/mnt/data/1");
        assert!(metrics.scanner_runtime_details_report().active_bucket_drive_scans.is_empty());

        metrics.record_scan_bucket_drive_start(ScannerWorkSource::Usage, "", "/mnt/data/1");
        assert!(metrics.scanner_runtime_details_report().active_bucket_drive_scans.is_empty());
    }

    #[tokio::test]
    async fn report_includes_structured_bucket_drive_results() {
        let metrics = Metrics::new();
        metrics.record_scanner_bucket_drive_result("photos", "/data1", "success");

        let cycle_start = metrics.start_scan_cycle_work();
        metrics.record_scanner_bucket_drive_result("photos", "/data1", "partial");

        let active_report = metrics.scanner_runtime_details_report();
        assert_eq!(
            active_report.current_cycle_bucket_drive_results,
            vec![ScannerBucketDriveResultSnapshot {
                bucket: "photos".to_string(),
                drive: "/data1".to_string(),
                result: "partial".to_string(),
                count: 1,
            }]
        );

        metrics.finish_scan_cycle_work(cycle_start);

        let report = metrics.scanner_runtime_details_report();

        assert_eq!(
            report.bucket_drive_results,
            vec![
                ScannerBucketDriveResultSnapshot {
                    bucket: "photos".to_string(),
                    drive: "/data1".to_string(),
                    result: "partial".to_string(),
                    count: 1,
                },
                ScannerBucketDriveResultSnapshot {
                    bucket: "photos".to_string(),
                    drive: "/data1".to_string(),
                    result: "success".to_string(),
                    count: 1,
                },
            ]
        );
        assert!(report.current_cycle_bucket_drive_results.is_empty());
        assert_eq!(
            report.last_cycle_bucket_drive_results,
            vec![ScannerBucketDriveResultSnapshot {
                bucket: "photos".to_string(),
                drive: "/data1".to_string(),
                result: "partial".to_string(),
                count: 1,
            }]
        );
    }

    #[tokio::test]
    async fn scanner_bucket_drive_results_are_bounded() {
        let metrics = Metrics::new();
        for index in 0..MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS {
            metrics.record_scanner_bucket_drive_result(&format!("bucket-{index}"), "/data1", "success");
        }
        metrics.record_scanner_bucket_drive_result("overflow", "/data1", "success");

        let report = metrics.scanner_runtime_details_report();

        assert_eq!(report.bucket_drive_results.len(), MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS);
        assert!(
            report
                .bucket_drive_results
                .iter()
                .any(|snapshot| snapshot.bucket == "overflow")
        );
        assert!(
            report
                .bucket_drive_results
                .iter()
                .all(|snapshot| snapshot.bucket != "bucket-0")
        );
    }

    #[tokio::test]
    async fn scanner_bucket_drive_result_eviction_keeps_recent_keys() {
        let metrics = Metrics::new();
        for index in 0..MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS {
            metrics.record_scanner_bucket_drive_result(&format!("bucket-{index}"), "/data1", "success");
        }
        metrics.record_scanner_bucket_drive_result("bucket-0", "/data1", "success");
        metrics.record_scanner_bucket_drive_result("overflow", "/data1", "success");

        let report = metrics.scanner_runtime_details_report();

        assert_eq!(report.bucket_drive_results.len(), MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS);
        assert!(
            report
                .bucket_drive_results
                .iter()
                .any(|snapshot| snapshot.bucket == "bucket-0" && snapshot.count == 2)
        );
        assert!(
            report
                .bucket_drive_results
                .iter()
                .all(|snapshot| snapshot.bucket != "bucket-1")
        );
    }

    #[tokio::test]
    async fn scanner_bucket_drive_result_eviction_survives_full_refresh() {
        let metrics = Metrics::new();
        for index in 0..MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS {
            metrics.record_scanner_bucket_drive_result(&format!("bucket-{index}"), "/data1", "success");
        }
        for index in 0..MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS {
            metrics.record_scanner_bucket_drive_result(&format!("bucket-{index}"), "/data1", "success");
        }
        metrics.record_scanner_bucket_drive_result("overflow", "/data1", "success");

        let report = metrics.scanner_runtime_details_report();

        assert_eq!(report.bucket_drive_results.len(), MAX_SCANNER_BUCKET_DRIVE_RESULT_KEYS);
        assert!(
            report
                .bucket_drive_results
                .iter()
                .any(|snapshot| snapshot.bucket == "overflow")
        );
        assert!(
            report
                .bucket_drive_results
                .iter()
                .all(|snapshot| snapshot.bucket != "bucket-0")
        );
    }

    #[tokio::test]
    async fn report_includes_usage_freshness_status() {
        let metrics = Metrics::new();
        metrics.record_scanner_dirty_usage_pending(2);
        metrics.record_scanner_dirty_usage_cycle_snapshot(1);
        metrics.record_scanner_dirty_usage_cycle_clear(1, 1);
        metrics.record_scanner_usage_save_result(ScannerUsageSaveResult::Success);
        metrics.record_scanner_usage_deferred("data_movement");

        let report = metrics.report().await;

        assert_eq!(report.usage_freshness.dirty_pending_buckets, 1);
        assert!(report.usage_freshness.last_dirty_mark_unix_secs > 0);
        assert!(report.usage_freshness.last_dirty_clear_unix_secs > 0);
        assert_eq!(report.usage_freshness.last_cycle_dirty_buckets, 1);
        assert_eq!(report.usage_freshness.last_cycle_cleared_dirty_buckets, 1);
        assert!(report.usage_freshness.last_usage_save_unix_secs > 0);
        assert_eq!(report.usage_freshness.last_usage_save_result, "success");
        assert_eq!(report.usage_freshness.last_usage_save_result_code, 1);
        assert!(report.usage_freshness.deferred_pending);
        assert_eq!(report.usage_freshness.deferred_total, 1);
        assert!(report.usage_freshness.last_deferred_unix_secs > 0);
        assert_eq!(report.usage_freshness.last_deferred_reason, "data_movement");

        metrics.record_scanner_usage_durable_success();
        let report = metrics.report().await;
        assert!(!report.usage_freshness.deferred_pending);
        assert_eq!(report.usage_freshness.deferred_total, 1);
        assert!(report.usage_freshness.last_durable_success_unix_secs > 0);
        assert_eq!(report.usage_freshness.last_publication_state, "success");

        metrics.record_scanner_usage_publication("no_update", "no_update");
        let report = metrics.report().await;
        assert_eq!(report.usage_freshness.last_publication_state, "no_update");
        assert_eq!(report.usage_freshness.last_publication_reason, "no_update");
    }

    #[tokio::test]
    async fn dirty_usage_cycle_snapshot_resets_stale_cleared_count() {
        let metrics = Metrics::new();
        metrics.record_scanner_dirty_usage_cycle_snapshot(2);
        metrics.record_scanner_dirty_usage_cycle_clear(2, 0);
        metrics.record_scanner_dirty_usage_cycle_snapshot(1);

        let report = metrics.report().await;

        assert_eq!(report.usage_freshness.last_cycle_dirty_buckets, 1);
        assert_eq!(report.usage_freshness.last_cycle_cleared_dirty_buckets, 0);
    }

    #[test]
    fn remote_scan_progress_saturates_instead_of_wrapping() {
        let remote = RemoteScanProgress::default();
        remote.record(u64::MAX - 1, u64::MAX - 2);
        remote.record(3, 4);
        remote.record(0, 0);
        assert_eq!(remote.objects.load(Ordering::Relaxed), u64::MAX);
        assert_eq!(remote.directories.load(Ordering::Relaxed), u64::MAX);
    }

    #[tokio::test]
    async fn saturated_remote_cycle_does_not_hide_later_remote_and_local_work() {
        let metrics = Metrics::new();
        let old_remote = Arc::new(RemoteScanProgress::default());
        let previous = metrics
            .start_scan_cycle_work_with_cycle_and_remote_progress(CurrentCycle::default(), old_remote.clone())
            .await;
        old_remote.record(u64::MAX, u64::MAX);
        metrics.finish_scan_cycle_work(previous);

        let remote = Arc::new(RemoteScanProgress::default());
        let next = metrics
            .start_scan_cycle_work_with_cycle_and_remote_progress(CurrentCycle::default(), remote.clone())
            .await;
        old_remote.record(9, 7);
        let empty = metrics.report().await;
        assert_eq!(empty.current_cycle_objects_scanned, 0);
        assert_eq!(empty.current_cycle_directories_scanned, 0);
        remote.record(2, 1);
        metrics.operations[Metric::ScanObject as usize].fetch_add(3, Ordering::Relaxed);
        metrics.operations[Metric::ScanFolder as usize].fetch_add(2, Ordering::Relaxed);
        let active = metrics.report().await;
        assert_eq!(active.current_cycle_objects_scanned, 5);
        assert_eq!(active.current_cycle_directories_scanned, 3);
        metrics.finish_scan_cycle_work(next);
        let finished = metrics.report().await;
        assert_eq!(finished.last_cycle_objects_scanned, 5);
        assert_eq!(finished.last_cycle_directories_scanned, 3);
    }

    #[tokio::test]
    async fn cycle_work_combines_local_and_remote_progress_without_changing_local_operations() {
        let metrics = Metrics::new();
        metrics.operations[Metric::ScanObject as usize].store(10, Ordering::Relaxed);
        metrics.operations[Metric::ScanFolder as usize].store(5, Ordering::Relaxed);
        let remote = Arc::new(RemoteScanProgress::default());
        let start = metrics
            .start_scan_cycle_work_with_cycle_and_remote_progress(CurrentCycle::default(), remote.clone())
            .await;
        metrics.operations[Metric::ScanObject as usize].fetch_add(3, Ordering::Relaxed);
        metrics.operations[Metric::ScanFolder as usize].fetch_add(2, Ordering::Relaxed);
        remote.record(7, 4);
        let active = metrics.report().await;
        assert_eq!(active.current_cycle_objects_scanned, 10);
        assert_eq!(active.current_cycle_directories_scanned, 6);
        assert_eq!(metrics.lifetime(Metric::ScanObject), 13);
        assert_eq!(metrics.lifetime(Metric::ScanFolder), 7);
        metrics.finish_scan_cycle_work(start);
        let finished = metrics.report().await;
        assert_eq!(finished.current_cycle_objects_scanned, 0);
        assert_eq!(finished.current_cycle_directories_scanned, 0);
        assert_eq!(finished.last_cycle_objects_scanned, 10);
        assert_eq!(finished.last_cycle_directories_scanned, 6);

        remote.record(9, 3);
        let next_remote = Arc::new(RemoteScanProgress::default());
        let next = metrics
            .start_scan_cycle_work_with_cycle_and_remote_progress(CurrentCycle::default(), next_remote.clone())
            .await;
        let empty = metrics.report().await;
        assert_eq!(empty.current_cycle_objects_scanned, 0);
        assert_eq!(empty.current_cycle_directories_scanned, 0);
        remote.record(11, 5);
        next_remote.record(2, 1);
        metrics.finish_scan_cycle_work(next);
        let finished = metrics.report().await;
        assert_eq!(finished.last_cycle_objects_scanned, 2);
        assert_eq!(finished.last_cycle_directories_scanned, 1);
    }

    #[tokio::test]
    async fn report_includes_active_scan_cycle_work() {
        let metrics = Metrics::new();
        metrics.operations[Metric::ScanObject as usize].store(10, Ordering::Relaxed);
        metrics.operations[Metric::ScanFolder as usize].store(5, Ordering::Relaxed);
        metrics.operations[Metric::ScanBucketDrive as usize].store(1, Ordering::Relaxed);
        metrics.operations[Metric::ScanBucketDriveFailure as usize].store(1, Ordering::Relaxed);
        metrics.operations[Metric::Yield as usize].store(2, Ordering::Relaxed);
        metrics.operations[Metric::ThrottleSleep as usize].store(3, Ordering::Relaxed);
        metrics.operations[Metric::Ilm as usize].store(6, Ordering::Relaxed);
        metrics.record_scanner_ilm_action(6);
        metrics.operations[Metric::HealAbandonedObject as usize].store(4, Ordering::Relaxed);
        metrics.operations[Metric::CheckReplication as usize].store(5, Ordering::Relaxed);
        metrics.operations[Metric::SaveUsage as usize].store(3, Ordering::Relaxed);
        metrics.scanner_yield_duration_millis.store(100, Ordering::Relaxed);
        metrics.scanner_throttle_sleep_duration_millis.store(200, Ordering::Relaxed);

        let start = metrics.start_scan_cycle_work();
        metrics.operations[Metric::ScanObject as usize].store(17, Ordering::Relaxed);
        metrics.operations[Metric::ScanFolder as usize].store(8, Ordering::Relaxed);
        metrics.operations[Metric::ScanBucketDrive as usize].store(3, Ordering::Relaxed);
        metrics.operations[Metric::ScanBucketDriveFailure as usize].store(4, Ordering::Relaxed);
        metrics.operations[Metric::Ilm as usize].store(15, Ordering::Relaxed);
        metrics.record_scanner_ilm_action(9);
        metrics.operations[Metric::HealAbandonedObject as usize].store(7, Ordering::Relaxed);
        metrics.operations[Metric::CheckReplication as usize].store(11, Ordering::Relaxed);
        metrics.operations[Metric::SaveUsage as usize].store(5, Ordering::Relaxed);
        metrics.record_scanner_yield(Duration::from_millis(150));
        metrics.record_scanner_throttle_sleep(Duration::from_millis(250));

        let report = metrics.report().await;

        assert!(report.current_cycle_active);
        assert_eq!(report.current_cycle, 0);
        assert_eq!(report.current_cycle_objects_scanned, 7);
        assert_eq!(report.current_cycle_directories_scanned, 3);
        assert_eq!(report.current_cycle_bucket_drive_scans, 2);
        assert_eq!(report.current_cycle_bucket_drive_failures, 3);
        assert_eq!(report.current_cycle_yield_events, 1);
        assert_eq!(report.current_cycle_yield_duration_seconds, 0.15);
        assert_eq!(report.current_cycle_throttle_sleep_events, 1);
        assert_eq!(report.current_cycle_throttle_sleep_duration_seconds, 0.25);
        assert_eq!(report.current_cycle_ilm_actions, 9);
        assert_eq!(report.current_cycle_heal_objects, 3);
        assert_eq!(report.current_cycle_replication_checks, 6);
        assert_eq!(report.current_cycle_usage_saves, 2);

        metrics.finish_scan_cycle_work(start);
        let report = metrics.report().await;

        assert!(!report.current_cycle_active);
        assert_eq!(report.current_cycle, 0);
        assert_eq!(report.current_cycle_objects_scanned, 0);
        assert_eq!(report.current_cycle_directories_scanned, 0);
        assert_eq!(report.current_cycle_bucket_drive_scans, 0);
        assert_eq!(report.current_cycle_bucket_drive_failures, 0);
        assert_eq!(report.current_cycle_yield_events, 0);
        assert_eq!(report.current_cycle_yield_duration_seconds, 0.0);
        assert_eq!(report.current_cycle_throttle_sleep_events, 0);
        assert_eq!(report.current_cycle_throttle_sleep_duration_seconds, 0.0);
        assert_eq!(report.current_cycle_ilm_actions, 0);
        assert_eq!(report.current_cycle_heal_objects, 0);
        assert_eq!(report.current_cycle_replication_checks, 0);
        assert_eq!(report.current_cycle_usage_saves, 0);
        assert_eq!(report.last_cycle_objects_scanned, 7);
        assert_eq!(report.last_cycle_directories_scanned, 3);
        assert_eq!(report.last_cycle_bucket_drive_scans, 2);
        assert_eq!(report.last_cycle_bucket_drive_failures, 3);
        assert_eq!(report.last_cycle_yield_events, 1);
        assert_eq!(report.last_cycle_yield_duration_seconds, 0.15);
        assert_eq!(report.last_cycle_throttle_sleep_events, 1);
        assert_eq!(report.last_cycle_throttle_sleep_duration_seconds, 0.25);
        assert_eq!(report.last_cycle_ilm_actions, 9);
        assert_eq!(report.last_cycle_heal_objects, 3);
        assert_eq!(report.last_cycle_replication_checks, 6);
        assert_eq!(report.last_cycle_usage_saves, 2);
    }

    #[tokio::test]
    async fn cluster_scanner_keeps_last_attempt_when_leadership_moves() {
        let metrics = Metrics::new();
        let previous = ScannerAttemptRecord {
            epoch: 7,
            cycle: 40,
            result: "partial",
            partial_reason: Some("runtime"),
            duration: Duration::from_secs(1801),
        };
        metrics.record_cluster_attempt(previous);
        metrics.record_cluster_attempt(ScannerAttemptRecord {
            epoch: 6,
            cycle: 100,
            ..previous
        });
        metrics.set_cycle(None).await;
        let follower = metrics.scanner_node_observation().await;
        assert!(!follower.active);
        let history = follower.last_attempt.expect("previous leader's terminal record");
        assert_eq!(
            (history.epoch, history.cycle, history.result, history.partial_reason),
            (7, 40, "partial", Some("runtime"))
        );
        let cycle = CurrentCycle {
            current: 41,
            ..Default::default()
        };
        let remote = Arc::new(RemoteScanProgress::default());
        metrics
            .start_scan_cycle_work_with_publication(
                cycle,
                remote.clone(),
                Arc::new(ScannerUsagePublicationObservation::new(8, 41)),
            )
            .await;
        metrics.record_scanner_leader_liveness("acquired", true, "").await;
        remote.record(814, 1);
        let active = metrics.scanner_node_observation().await;
        assert!(active.active && active.leader);
        assert_eq!((active.epoch, active.cycle, active.objects_scanned), (Some(8), 41, 814));
        assert_eq!(active.last_attempt.expect("prior cycle").cycle, 40);
    }

    #[tokio::test]
    async fn scanner_node_observation_reports_checkpoint_progress_and_reuse() {
        let metrics = Metrics::new();
        let saved = ScannerCheckpointReport {
            version: 1,
            resume_after: "bucket/first".to_string(),
            reason: "objects".to_string(),
            last_event: "saved".to_string(),
        };
        metrics.record_scanner_checkpoint_saved(0, 1, "bucket", Some(saved));
        metrics.record_scanner_checkpoint_set(1, "bucket/second", "directories");
        metrics.record_scanner_checkpoint_used();
        metrics.record_scanner_checkpoint_ignored();
        metrics.record_scanner_checkpoint_stale();
        metrics.record_scanner_checkpoint_save_failed();
        metrics.record_scanner_env_managed_config(vec!["speed".to_string(), "walkers_per_disk".to_string()]);
        metrics.record_scanner_enabled(true);

        let active = metrics.scanner_node_observation().await;
        assert_eq!(active.env_managed_config.expect("reported overrides"), ["speed", "walkers_per_disk"]);
        assert_eq!(active.scanner_enabled, Some(true));
        let checkpoint = active.checkpoint.expect("current checkpoint observation");
        assert_eq!((checkpoint.version, checkpoint.resume_after.as_str()), (1, "bucket/second"));
        assert_eq!((checkpoint.reason.as_str(), checkpoint.last_event.as_str()), ("directories", "stale"));
        assert_eq!(active.checkpoints_persisted, 1);
        assert_eq!(active.checkpoint_used, 1);
        assert_eq!(active.checkpoint_ignored, 1);
        assert_eq!(active.checkpoint_stale, 1);
        assert_eq!(active.checkpoint_cleared, 0);
        assert_eq!(active.checkpoint_save_failures, 1);

        metrics.record_scanner_checkpoint_cleared();
        metrics.record_scanner_env_managed_config(Vec::new());
        metrics.record_scanner_enabled(false);
        let cleared = metrics.scanner_node_observation().await;
        assert!(cleared.checkpoint.is_none());
        assert_eq!(cleared.env_managed_config, Some(Vec::new()));
        assert_eq!(cleared.scanner_enabled, Some(false));
        assert_eq!(cleared.checkpoint_cleared, 1);
    }

    #[tokio::test]
    async fn scan_cycle_activity_and_cycle_state_publish_together() {
        let metrics = Metrics::new();
        let cycle_started = Timestamp::now() - jiff::SignedDuration::from_secs(5);
        let active_cycle = CurrentCycle {
            current: 12,
            next: 13,
            started: cycle_started,
            ..Default::default()
        };

        let cycle_state = metrics.cycle_info.read().await;
        let mut start_transition = Box::pin(metrics.start_scan_cycle_work_with_cycle(active_cycle));
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        assert!(start_transition.as_mut().poll(&mut context).is_pending());
        assert!(!metrics.current_scan_cycle_work_active.load(Ordering::Acquire));
        drop(cycle_state);

        let start = start_transition.await;
        let active = metrics.report().await;
        assert!(active.current_cycle_active);
        assert_eq!(active.current_cycle, 12);
        assert_eq!(active.current_started, cycle_started);

        let idle_cycle = CurrentCycle {
            current: 0,
            next: 13,
            started: cycle_started,
            ..Default::default()
        };
        let cycle_state = metrics.cycle_info.read().await;
        let mut finish_transition = Box::pin(metrics.finish_scan_cycle_work_with_cycle(start, idle_cycle));
        assert!(finish_transition.as_mut().poll(&mut context).is_pending());
        assert!(metrics.current_scan_cycle_work_active.load(Ordering::Acquire));
        drop(cycle_state);

        finish_transition.await;
        let idle = metrics.report().await;
        assert!(!idle.current_cycle_active);
        assert_eq!(idle.current_cycle, 0);
    }

    #[tokio::test]
    async fn report_keeps_cycle_identity_and_work_in_one_snapshot() {
        let metrics = Metrics::new();
        let cycle_ten = CurrentCycle {
            current: 10,
            next: 11,
            started: Timestamp::now() - jiff::SignedDuration::from_secs(10),
            ..Default::default()
        };
        let cycle_ten_start = metrics.start_scan_cycle_work_with_cycle(cycle_ten.clone()).await;
        metrics.operations[Metric::ScanObject as usize].store(1, Ordering::Relaxed);
        metrics.record_scanner_bucket_drive_result("cycle-ten", "/data1", "partial");

        let paths = metrics.current_paths.write().await;
        let mut report = Box::pin(metrics.report_with_runtime_details());
        let waker = std::task::Waker::noop();
        let mut context = std::task::Context::from_waker(waker);
        assert!(report.as_mut().poll(&mut context).is_pending());

        metrics
            .finish_scan_cycle_work_with_cycle(cycle_ten_start, CurrentCycle { current: 0, ..cycle_ten })
            .await;
        let cycle_eleven_start = metrics
            .start_scan_cycle_work_with_cycle(CurrentCycle {
                current: 11,
                next: 12,
                started: Timestamp::now(),
                ..Default::default()
            })
            .await;
        metrics.operations[Metric::ScanObject as usize].store(101, Ordering::Relaxed);
        metrics.record_scanner_bucket_drive_result("cycle-eleven", "/data1", "partial");

        drop(paths);
        let (snapshot, runtime_details) = report.await;

        assert_eq!(snapshot.current_cycle, 10);
        assert_eq!(snapshot.current_cycle_objects_scanned, 1);
        assert_eq!(
            runtime_details.current_cycle_bucket_drive_results,
            vec![ScannerBucketDriveResultSnapshot {
                bucket: "cycle-ten".to_string(),
                drive: "/data1".to_string(),
                result: "partial".to_string(),
                count: 1,
            }]
        );

        metrics
            .finish_scan_cycle_work_with_cycle(cycle_eleven_start, CurrentCycle::default())
            .await;
    }

    #[tokio::test]
    async fn scanner_cycle_ilm_actions_ignore_global_ilm_work() {
        let metrics = Metrics::new();
        metrics.operations[Metric::Ilm as usize].store(4, Ordering::Relaxed);

        let start = metrics.start_scan_cycle_work();
        metrics.operations[Metric::Ilm as usize].store(11, Ordering::Relaxed);

        let report = metrics.report().await;

        assert_eq!(report.current_cycle_ilm_actions, 0);

        metrics.record_scanner_ilm_action(3);
        let report = metrics.report().await;

        assert_eq!(report.current_cycle_ilm_actions, 3);

        metrics.finish_scan_cycle_work(start);
        let report = metrics.report().await;

        assert_eq!(report.last_cycle_ilm_actions, 3);
    }

    #[test]
    fn record_scanner_yield_tracks_count_and_duration() {
        let metrics = Metrics::new();

        metrics.record_scanner_yield(Duration::from_millis(42));

        assert_eq!(metrics.lifetime(Metric::Yield), 1);
        assert_eq!(metrics.scanner_yield_duration_millis.load(Ordering::Relaxed), 42);
        assert_eq!(metrics.last_minute(Metric::Yield).n, 1);
        assert_eq!(metrics.lifetime(Metric::ThrottleSleep), 0);
    }

    #[test]
    fn record_scanner_throttle_sleep_tracks_count_and_duration() {
        let metrics = Metrics::new();

        metrics.record_scanner_throttle_sleep(Duration::from_millis(42));

        assert_eq!(metrics.lifetime(Metric::ThrottleSleep), 1);
        assert_eq!(metrics.scanner_throttle_sleep_duration_millis.load(Ordering::Relaxed), 42);
        assert_eq!(metrics.last_minute(Metric::ThrottleSleep).n, 1);
        assert_eq!(metrics.lifetime(Metric::Yield), 0);
    }

    #[tokio::test]
    async fn report_includes_scanner_throttle_config() {
        let metrics = Metrics::new();

        metrics.record_scanner_throttle_config(true, 2.5, Duration::from_millis(1500), 128);
        let report = metrics.report().await;

        assert!(report.throttle_idle_mode_enabled);
        assert_eq!(report.throttle_sleep_factor, 2.5);
        assert_eq!(report.throttle_max_sleep_seconds, 1.5);
        assert_eq!(report.yield_every_n_objects, 128);
    }

    #[tokio::test]
    async fn scanner_throttle_config_rejects_invalid_sleep_factor() {
        let metrics = Metrics::new();

        metrics.record_scanner_throttle_config(false, f64::NAN, Duration::ZERO, 0);
        let report = metrics.report().await;

        assert!(!report.throttle_idle_mode_enabled);
        assert_eq!(report.throttle_sleep_factor, 0.0);
        assert_eq!(report.throttle_max_sleep_seconds, 0.0);
        assert_eq!(report.yield_every_n_objects, 0);
    }

    #[tokio::test]
    async fn report_includes_scanner_cycle_config() {
        let metrics = Metrics::new();

        metrics.record_scanner_cycle_config(
            Duration::from_secs(3600),
            Some(Duration::from_secs(86400)),
            Some(Duration::from_secs(1800)),
            Some(1_000_000),
            Some(100_000),
        );
        let report = metrics.report().await;

        assert_eq!(report.cycle_interval_seconds, 3600.0);
        assert_eq!(report.cycle_max_duration_seconds, 1800.0);
        assert_eq!(report.cycle_max_objects, 1_000_000);
        assert_eq!(report.cycle_max_directories, 100_000);
        assert!(report.bitrot_cycle_enabled);
        assert_eq!(report.bitrot_cycle_seconds, 86400.0);

        metrics.record_scanner_cycle_config(Duration::from_secs(60), None, None, None, None);
        let report = metrics.report().await;

        assert_eq!(report.cycle_interval_seconds, 60.0);
        assert_eq!(report.cycle_max_duration_seconds, 0.0);
        assert_eq!(report.cycle_max_objects, 0);
        assert_eq!(report.cycle_max_directories, 0);
        assert!(!report.bitrot_cycle_enabled);
        assert_eq!(report.bitrot_cycle_seconds, 0.0);
    }

    #[tokio::test]
    async fn scanner_cycle_timeout_metrics_reset_for_a_new_cycle() {
        let metrics = Metrics::new();
        metrics.record_scanner_cycle_timeout(true, Duration::from_secs(17));
        let timed_out = metrics.report().await;
        assert_eq!(timed_out.cycle_timeout_total, 1);
        assert_eq!(timed_out.cycle_last_progress_age, 17);
        assert!(timed_out.leader_lease_without_progress);

        metrics.record_scanner_cycle_config(Duration::from_secs(60), None, Some(Duration::from_secs(1)), None, None);
        let configured = metrics.report().await;
        assert_eq!(configured.cycle_last_progress_age, 17);
        assert!(configured.leader_lease_without_progress);

        metrics.start_scan_cycle_work_with_cycle(CurrentCycle::default()).await;
        let current = metrics.report().await;
        assert_eq!(current.cycle_timeout_total, 1);
        assert_eq!(current.cycle_last_progress_age, 0);
        assert!(!current.leader_lease_without_progress);
    }
    #[tokio::test]
    async fn usage_candidate_report_survives_disabled_export_and_preserves_legacy_unknown() {
        let metrics = Metrics::new();
        assert!(metrics.usage_candidate_counts().iter().all(|row| row.count == 0));
        metrics::with_local_recorder(&metrics::NoopRecorder, || {
            for kind in ScannerUsageCandidateKind::ALL {
                for outcome in ScannerUsageCandidateOutcome::ALL {
                    metrics.record_usage_candidate(kind, outcome);
                }
            }
            metrics.record_usage_candidate(
                ScannerUsageCandidateKind::Observational,
                ScannerUsageCandidateOutcome::NoUsableSnapshots,
            );
        });
        let report = metrics.report().await;
        assert_eq!(report.usage_candidates.len(), 38);
        for row in &report.usage_candidates {
            let expected = if row.kind == ScannerUsageCandidateKind::Observational
                && row.outcome == ScannerUsageCandidateOutcome::NoUsableSnapshots
            {
                2
            } else {
                1
            };
            assert_eq!(row.count, expected, "{row:?}");
        }
        let mut legacy = serde_json::to_value(&report).expect("serialize scanner report");
        legacy
            .as_object_mut()
            .expect("scanner report object")
            .remove("usage_candidates");
        let legacy: ScannerMetricsReport = serde_json::from_value(legacy).expect("read a pre-candidate-metrics report");
        assert!(
            legacy.usage_candidates.is_empty(),
            "missing telemetry must remain unknown, not a synthetic accepted bucket"
        );
        let roundtrip: ScannerMetricsReport =
            serde_json::from_slice(&serde_json::to_vec(&report).expect("encode report")).expect("decode report");
        assert_eq!(roundtrip.usage_candidates, report.usage_candidates);
    }

    #[tokio::test]
    async fn usage_publication_keeps_snapshot_pending_and_fences_retried_attempts() {
        let metrics = Metrics::new();
        assert_eq!(metrics.report().await.usage_publication, ScannerUsagePublicationStatus::default());
        let cycle = CurrentCycle {
            current: 12,
            next: 13,
            ..Default::default()
        };
        let first = Arc::new(ScannerUsagePublicationObservation::new(8, 12));
        let start = metrics
            .start_scan_cycle_work_with_publication(cycle.clone(), Arc::new(RemoteScanProgress::default()), first.clone())
            .await;
        let running = metrics.report().await.usage_publication;
        assert_eq!((running.scanner_epoch, running.cycle), (Some(8), Some(12)));
        assert_eq!(running.outcome, ScannerUsagePublicationOutcome::Running);
        assert_eq!(running.pending_bucket_count, None);

        let saved = ScannerUsagePublicationStatus {
            scanner_epoch: Some(8),
            cycle: Some(12),
            class: ScannerUsagePublicationClass::CompletePending,
            outcome: ScannerUsagePublicationOutcome::Saved,
            pending_bucket_count: Some(7),
            snapshot_updated_at_unix_secs: Some(20),
            ..Default::default()
        };
        first.record(saved.clone());
        for live_pending in [0, 99] {
            metrics.record_scanner_dirty_usage_pending(live_pending);
            let report = metrics.report().await;
            assert_eq!(report.usage_publication.pending_bucket_count, Some(7));
        }
        first.finish();
        metrics
            .finish_scan_cycle_work_with_cycle(
                start,
                CurrentCycle {
                    current: 0,
                    ..cycle.clone()
                },
            )
            .await;
        let idle = metrics.report().await;
        assert_eq!(idle.current_cycle, 0);
        assert_eq!(idle.usage_publication.cycle, Some(12));

        let retry = Arc::new(ScannerUsagePublicationObservation::new(8, 12));
        metrics
            .start_scan_cycle_work_with_publication(cycle, Arc::new(RemoteScanProgress::default()), retry.clone())
            .await;
        first.record(saved.clone());
        let current = metrics.report().await.usage_publication;
        assert_eq!(current.outcome, ScannerUsagePublicationOutcome::Running);
        assert_eq!(current.class, ScannerUsagePublicationClass::Unknown);
        assert_eq!(current.pending_bucket_count, None);

        metrics.invalidate_usage_publication();
        retry.record(saved);
        assert_eq!(metrics.report().await.usage_publication, ScannerUsagePublicationStatus::default());
    }

    #[tokio::test]
    async fn usage_publication_loss_restart_and_legacy_reports_remain_unknown() {
        let metrics = Metrics::new();
        let observation = Arc::new(ScannerUsagePublicationObservation::new(8, 12));
        metrics
            .start_scan_cycle_work_with_publication(
                CurrentCycle {
                    current: 12,
                    ..Default::default()
                },
                Arc::new(RemoteScanProgress::default()),
                observation.clone(),
            )
            .await;
        observation.record(ScannerUsagePublicationStatus {
            scanner_epoch: Some(8),
            cycle: Some(12),
            class: ScannerUsagePublicationClass::CompleteConverged,
            outcome: ScannerUsagePublicationOutcome::Saved,
            pending_bucket_count: Some(0),
            ..Default::default()
        });
        observation.interrupt();
        let interrupted = metrics.report().await.usage_publication;
        assert_eq!(interrupted.outcome, ScannerUsagePublicationOutcome::Interrupted);
        assert_eq!(interrupted.class, ScannerUsagePublicationClass::Unknown);
        assert_eq!(interrupted.pending_bucket_count, None);

        metrics.set_cycle(None).await;
        observation.finish();
        assert_eq!(metrics.report().await.usage_publication, ScannerUsagePublicationStatus::default());
        let report = Metrics::new().report().await;
        assert_eq!(report.usage_publication.pending_bucket_count, None);
        let mut legacy = serde_json::to_value(report).expect("serialize scanner report");
        legacy.as_object_mut().expect("report object").remove("usage_publication");
        for field in [
            "scan_progress_prepare_timeouts",
            "scan_progress_writes",
            "scan_progress_write_failures",
        ] {
            legacy.as_object_mut().expect("report object").remove(field);
        }
        let legacy: ScannerMetricsReport = serde_json::from_value(legacy).expect("decode legacy report");
        assert_eq!(legacy.usage_publication, ScannerUsagePublicationStatus::default());
        assert_eq!(
            (
                legacy.scan_progress_prepare_timeouts,
                legacy.scan_progress_writes,
                legacy.scan_progress_write_failures
            ),
            (0, 0, 0)
        );
    }

    #[test]
    fn usage_publication_rejects_snapshot_from_another_cycle() {
        let observation = ScannerUsagePublicationObservation::new(8, 12);
        observation.record(ScannerUsagePublicationStatus {
            scanner_epoch: Some(8),
            cycle: Some(13),
            class: ScannerUsagePublicationClass::CompleteConverged,
            outcome: ScannerUsagePublicationOutcome::Saved,
            pending_bucket_count: Some(0),
            ..Default::default()
        });
        let status = observation.snapshot();
        assert_eq!((status.scanner_epoch, status.cycle), (Some(8), Some(12)));
        assert_eq!(status.class, ScannerUsagePublicationClass::Unknown);
        assert_eq!(status.pending_bucket_count, None);
        let unfinished = ScannerUsagePublicationObservation::new(8, 13);
        unfinished.finish();
        assert_eq!(unfinished.snapshot().outcome, ScannerUsagePublicationOutcome::Unknown);
    }

    #[test]
    fn usage_candidate_buckets_preserve_concurrent_updates() {
        let metrics = Arc::new(Metrics::new());
        let threads = (0..4)
            .map(|_| {
                let metrics = metrics.clone();
                std::thread::spawn(move || {
                    metrics::with_local_recorder(&metrics::NoopRecorder, || {
                        for _ in 0..1000 {
                            metrics.record_usage_candidate(
                                ScannerUsageCandidateKind::Completed,
                                ScannerUsageCandidateOutcome::Merge,
                            );
                        }
                    })
                })
            })
            .collect::<Vec<_>>();
        for thread in threads {
            thread.join().expect("candidate counter thread");
        }
        let rows = metrics.usage_candidate_counts();
        assert_eq!(rows.iter().map(|row| row.count).sum::<u64>(), 4000);
        assert_eq!(rows.iter().find(|row| row.kind == ScannerUsageCandidateKind::Completed && row.outcome == ScannerUsageCandidateOutcome::Merge).expect("merge bucket").count, 4000);
    }

    #[test]
    fn test_locked_last_minute_latency_records_nanoseconds() {
        let latency = LockedLastMinuteLatency::new();
        latency.add_size(Duration::from_micros(250), 1024);

        let total = latency.total();
        assert_eq!(total.n, 1);
        assert_eq!(total.size, 1024);
        assert_eq!(total.total, 250_000);
        assert_eq!(total.avg(), Duration::from_micros(250));
    }
}
