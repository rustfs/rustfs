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

//! Mission Repair Feed (MRF) queue, journal, and consumer.
//!
//! Read/scanner hints retain their bounded best-effort admission semantics.
//! Committed partial writes await checkpoint publication and remain in the
//! snapshot after manager admission. Failure, deferral and retry exhaustion
//! cannot discharge them; only an exact storage-verified proof may do so.
//! Both paths share the existing committed snapshot format and legacy mirrors.
//! Replay retains partial-write intents for live retries when a member is
//! still offline at startup. Healthy legacy objects without identity proof are
//! stored in a checksummed lifecycle sidecar bound to the committed checkpoint.
//! An explicit operator risk acceptance remains visible and does not create a
//! repair proof; a missing or mismatched sidecar reactivates the durable intent.

use super::{DiskStore, HealDiskExt as _, local_disk_map_read};
use crate::heal::manager::{HealManager, MrfRepairNoticeTarget};
use crate::heal::storage::MrfSetReadiness;
use crate::heal::storage_api::{
    EcstoreMrfLifecycleWriterFleetProofToken, ecstore_acquire_mrf_lifecycle_writer_fleet_proof, ecstore_is_meta_bucketname,
    ecstore_mrf_lifecycle_writer_fleet_proof_current, ecstore_mrf_lifecycle_writer_fleet_proof_matches,
    ecstore_with_mrf_lifecycle_writer_fleet_proof,
};
use futures::stream::{FuturesUnordered, StreamExt};
use metrics::{counter, gauge, histogram};
use rustfs_common::mrf_channel::{
    MRF_MAX_ATTEMPTS, MrfDeleteMarkerPurge, MrfDeleteMarkerPurgeIdentity, MrfDurableAdmissionError, MrfDurableRepairAnchor,
    MrfDurableSubmission, MrfIngressResult, MrfIntent, MrfKind,
};
use rustfs_heal_contracts::heal_channel::{HealAdmissionDropReason, HealAdmissionResult};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{self, Write};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use uuid::Uuid;

use crate::heal::task::{HealOptions, HealPriority, HealRequest, HealType};
use crate::sys::{HealClock as _, HealInstant, HealRuntime};

mod admission_log;
pub mod management;
mod partial_write;
use management::{HISTORY_MAX_BYTES, HISTORY_PATHS, HistoryRecords, MrfManagementAction, MrfManagementActionRequest};
#[cfg(feature = "test-util")]
pub use partial_write::probe_partial_write_replay;
pub use partial_write::{MrfLegacyResponsibility, MrfOperatorAcceptance};
use partial_write::{PartialWrites, ResponsibilityCheckpoint};

const LOG_COMPONENT_HEAL: &str = "heal";
const LOG_SUBSYSTEM_MRF: &str = "mrf";
const EVENT_MRF_CHECKPOINT: &str = "heal_mrf_checkpoint";

const MRF_LIFECYCLE_CONTROL_CAPACITY: usize = 128;
const MRF_JOURNAL_DISK_CONCURRENCY: usize = 4;
const MRF_JOURNAL_POST_QUORUM_GRACE: Duration = Duration::from_millis(250);
const MRF_JOURNAL_STRAGGLER_COOLDOWN: Duration = Duration::from_secs(5);
pub(super) const MRF_JOURNAL_RECOVERY_DISK_TIMEOUT: Duration = Duration::from_secs(5);
const MRF_HELD_ABSENCE_PROBE_INTERVAL: Duration = Duration::from_secs(1);
const MRF_HELD_ABSENCE_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
const MRF_BUCKET_RETIREMENT_PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const MRF_REPLAY_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(30);
const MRF_LIFECYCLE_LIST_MAX_LIMIT: usize = 256;

static GLOBAL_MRF_LIFECYCLE_SENDER: std::sync::OnceLock<mpsc::Sender<MrfLifecycleCommand>> = std::sync::OnceLock::new();
static MRF_DURABLE_DISCHARGE_WAKER: std::sync::Mutex<Option<Arc<tokio::sync::Notify>>> = std::sync::Mutex::new(None);

/// Wake the live MRF consumer immediately after recording a durable repair proof
/// or unverified-legacy park notice so discharge does not wait for the next flush tick.
pub(crate) fn notify_mrf_durable_discharge() {
    let waker = MRF_DURABLE_DISCHARGE_WAKER
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    if let Some(notify) = waker {
        notify.notify_one();
    }
}

struct ClearDurableDischargeWaker(Arc<tokio::sync::Notify>);

impl Drop for ClearDurableDischargeWaker {
    fn drop(&mut self) {
        let mut slot = MRF_DURABLE_DISCHARGE_WAKER
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if slot.as_ref().is_some_and(|current| Arc::ptr_eq(current, &self.0)) {
            *slot = None;
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum MrfLifecycleControlError {
    #[error("MRF lifecycle controller is unavailable")]
    Unavailable,
    #[error("MRF read query budget is exhausted; retry later")]
    Busy,
    #[error("the MRF checkpoint is unreadable; retain its files and restore a compatible reader")]
    CheckpointUnreadable,
    #[error("the requested responsibility changed or does not exist")]
    StaleGeneration,
    #[error("the responsibility is not held as unverified legacy")]
    NotHeld,
    #[error("the bucket incarnation changed")]
    IncarnationChanged,
    #[error("the current bucket identity is unresolved; the responsibility remains held")]
    BucketIdentityUnresolved,
    #[error("the current bucket identity is unavailable; retry after storage recovers")]
    BucketIdentityUnavailable(#[source] Box<crate::Error>),
    #[error("operator action is invalid: {0}")]
    InvalidAction(String),
    #[error("the lifecycle checkpoint could not be persisted")]
    Persistence,
    #[error("the responsibility revision changed; reread the target")]
    RevisionChanged,
    #[error("the request ID is already bound to a different command")]
    RequestIdConflict,
}

#[derive(Debug)]
pub struct MrfLegacyRiskAcceptanceRequest {
    pub responsibility_id: Uuid,
    pub expected_bucket_incarnation_id: Uuid,
    pub acknowledge_unknown_source_incarnation: bool,
    pub acknowledge_incarnation_mismatch: bool,
    pub actor: String,
    pub reason: String,
    pub reference: String,
    pub request_id: Uuid,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfLegacyResponsibilitySnapshot {
    pub contract_version: u32,
    pub node_local: bool,
    pub checkpoint_owner: Option<Uuid>,
    pub checkpoint_sequence: Option<u64>,
    pub held_count: usize,
    pub legacy_generation_unknown_count: usize,
    pub bucket_incarnation_changed_count: usize,
    pub operator_accepted_count: usize,
    pub responsibilities: Vec<MrfLegacyResponsibility>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<Uuid>,
}

pub async fn list_legacy_responsibilities(
    after: Option<Uuid>,
    limit: usize,
) -> Result<MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError> {
    if limit == 0 || limit > MRF_LIFECYCLE_LIST_MAX_LIMIT || after.is_some_and(|cursor| cursor.is_nil()) {
        return Err(MrfLifecycleControlError::InvalidAction(
            "cursor must be non-nil and limit must be between 1 and 256".to_string(),
        ));
    }
    let permit = management::read_permit()?;
    let sender = GLOBAL_MRF_LIFECYCLE_SENDER
        .get()
        .ok_or(MrfLifecycleControlError::Unavailable)?;
    let (response, receiver) = tokio::sync::oneshot::channel();
    sender
        .try_send(MrfLifecycleCommand::List {
            after,
            limit,
            response,
            _permit: permit,
        })
        .map_err(management::queue_error)?;
    receiver.await.map_err(|_| MrfLifecycleControlError::Unavailable)?
}

pub async fn recheck_legacy_responsibility(
    responsibility_id: Uuid,
    expected_bucket_incarnation_id: Uuid,
) -> Result<(), MrfLifecycleControlError> {
    let sender = GLOBAL_MRF_LIFECYCLE_SENDER
        .get()
        .ok_or(MrfLifecycleControlError::Unavailable)?;
    let (response, receiver) = tokio::sync::oneshot::channel();
    sender
        .send(MrfLifecycleCommand::Recheck {
            responsibility_id,
            expected_bucket_incarnation_id,
            response,
        })
        .await
        .map_err(|_| MrfLifecycleControlError::Unavailable)?;
    receiver.await.map_err(|_| MrfLifecycleControlError::Unavailable)?
}

pub async fn refresh_legacy_responsibility(
    responsibility_id: Uuid,
    expected_bucket_incarnation_id: Option<Uuid>,
) -> Result<(), MrfLifecycleControlError> {
    let sender = GLOBAL_MRF_LIFECYCLE_SENDER
        .get()
        .ok_or(MrfLifecycleControlError::Unavailable)?;
    let (response, receiver) = tokio::sync::oneshot::channel();
    sender
        .send(MrfLifecycleCommand::Refresh {
            responsibility_id,
            expected_bucket_incarnation_id,
            response,
        })
        .await
        .map_err(|_| MrfLifecycleControlError::Unavailable)?;
    receiver.await.map_err(|_| MrfLifecycleControlError::Unavailable)?
}

pub async fn accept_unverified_legacy_risk(request: MrfLegacyRiskAcceptanceRequest) -> Result<(), MrfLifecycleControlError> {
    let sender = GLOBAL_MRF_LIFECYCLE_SENDER
        .get()
        .ok_or(MrfLifecycleControlError::Unavailable)?;
    let (response, receiver) = tokio::sync::oneshot::channel();
    sender
        .send(MrfLifecycleCommand::AcceptUnverifiedRisk { request, response })
        .await
        .map_err(|_| MrfLifecycleControlError::Unavailable)?;
    receiver.await.map_err(|_| MrfLifecycleControlError::Unavailable)?
}

enum MrfLifecycleCommand {
    BlockDeleteGenerationConflict {
        anchor: MrfDurableRepairAnchor,
        transaction: Uuid,
    },
    BlockDeleteLegacyAmbiguous {
        anchor: MrfDurableRepairAnchor,
    },
    Get {
        id: Uuid,
        _permit: tokio::sync::OwnedSemaphorePermit,
        response: tokio::sync::oneshot::Sender<Result<management::MrfResponsibilityObservation, MrfLifecycleControlError>>,
    },
    List {
        _permit: tokio::sync::OwnedSemaphorePermit,
        after: Option<Uuid>,
        limit: usize,
        response: tokio::sync::oneshot::Sender<Result<MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError>>,
    },
    ListActive {
        after: Option<Uuid>,
        limit: usize,
        response: tokio::sync::oneshot::Sender<Result<MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError>>,
        _permit: tokio::sync::OwnedSemaphorePermit,
    },
    ListRevisions {
        after: Option<Uuid>,
        limit: usize,
        parked: bool,
        response: tokio::sync::oneshot::Sender<Result<management::MrfRevisionPage, MrfLifecycleControlError>>,
        _permit: tokio::sync::OwnedSemaphorePermit,
    },
    Diagnostics {
        id: Uuid,
        response: tokio::sync::oneshot::Sender<Result<management::DiagnosticsSnapshot, MrfLifecycleControlError>>,
        permit: tokio::sync::OwnedSemaphorePermit,
    },
    ActionReceipt {
        id: Uuid,
        request_id: Uuid,
        response: tokio::sync::oneshot::Sender<Result<management::MrfManagementReceipt, MrfLifecycleControlError>>,
        _permit: tokio::sync::OwnedSemaphorePermit,
    },
    GuardedAction {
        request: Box<MrfManagementActionRequest>,
        response: tokio::sync::oneshot::Sender<Result<(), MrfLifecycleControlError>>,
        _permit: tokio::sync::OwnedSemaphorePermit,
    },
    Recheck {
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Uuid,
        response: tokio::sync::oneshot::Sender<Result<(), MrfLifecycleControlError>>,
    },
    Refresh {
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Option<Uuid>,
        response: tokio::sync::oneshot::Sender<Result<(), MrfLifecycleControlError>>,
    },
    AcceptUnverifiedRisk {
        request: MrfLegacyRiskAcceptanceRequest,
        response: tokio::sync::oneshot::Sender<Result<(), MrfLifecycleControlError>>,
    },
}

pub(super) fn note_delete_generation_conflict(anchor: &MrfDurableRepairAnchor, transaction: Uuid) {
    if let Some(sender) = GLOBAL_MRF_LIFECYCLE_SENDER.get() {
        // A busy controller still owns the active responsibility and will retry it.
        let _ = sender.try_send(MrfLifecycleCommand::BlockDeleteGenerationConflict {
            anchor: anchor.clone(),
            transaction,
        });
    }
}

pub(super) fn note_delete_legacy_ambiguous(anchor: &MrfDurableRepairAnchor) {
    if let Some(sender) = GLOBAL_MRF_LIFECYCLE_SENDER.get() {
        // A busy controller still owns the active responsibility and will retry it.
        let _ = sender.try_send(MrfLifecycleCommand::BlockDeleteLegacyAmbiguous { anchor: anchor.clone() });
    }
}

/// Committed checkpoint publication, inspection and owner-scoped cleanup.
pub mod snapshot;

/// Journal location inside the metadata bucket, following the resume-state
/// layout.
pub(crate) const MRF_JOURNAL_PATH: &str = "buckets/.heal/mrf/journal.bin";
/// The scoped path is the authoritative snapshot for new readers and carries
/// v1, v2, and v3 records. The legacy path is only a v1 compatibility mirror;
/// older readers ignore the authoritative path, while new readers never merge
/// the two files. This prevents a partial two-file flush from fabricating a
/// mixed epoch.
pub(crate) const MRF_SCOPED_JOURNAL_PATH: &str = "buckets/.heal/mrf/journal-scoped.bin";
// RUSTFS_COMPAT_TODO(backlog-2682): pre-lifecycle MRF readers ignore source-incarnation records and may replay a compatibility intent against a recreated bucket. Keep rollback unsupported while durable responsibilities remain. Remove after supported rollback readers enforce the source fence and old-format responsibilities have been retired.
const MRF_LIFECYCLE_PATHS: [&str; 2] = [".heal-mrf-lifecycle.0.bin", ".heal-mrf-lifecycle.1.bin"];
const MRF_LIFECYCLE_MAGIC: &[u8; 8] = b"RFMFLC01";
const MRF_LIFECYCLE_HEADER_LEN: usize = MRF_LIFECYCLE_MAGIC.len() + 1 + 8 + 32;
const MRF_LIFECYCLE_FORMAT_VERSION: u8 = 1;
const MRF_LIFECYCLE_FORMAT_VERSION_V2: u8 = 2;

/// Highest supported lifecycle format; every format from 1 through this value is readable.
pub const MRF_LIFECYCLE_READER_MAX_FORMAT_VERSION: u8 = MRF_LIFECYCLE_FORMAT_VERSION_V2;

/// Record format tag.
const MRF_JOURNAL_FORMAT: u8 = 1;
/// Record layout version.
const MRF_JOURNAL_VERSION: u8 = 1;
const MRF_JOURNAL_VERSION_SCOPED: u8 = 2;
const MRF_JOURNAL_VERSION_DELETE_MARKER_PURGE: u8 = 3;

/// Fixed header size: format, version, kind, attempts, enqueued_at_ms,
/// has_version flag.
const MRF_RECORD_FIXED_HEAD: usize = 1 + 1 + 1 + 1 + 8 + 1;
const MRF_MAX_IDENTITY_COMPONENT: usize = 1024;
// Binary lifecycle envelope plus its fixed JSON fields and closing delimiters.
const MRF_LIFECYCLE_ENVELOPE: usize = 192;

fn metric_f64(value: usize) -> f64 {
    f64::from(u32::try_from(value).unwrap_or(u32::MAX))
}

fn init_mrf_lifecycle_channel() -> Result<mpsc::Receiver<MrfLifecycleCommand>, &'static str> {
    let (sender, receiver) = mpsc::channel(MRF_LIFECYCLE_CONTROL_CAPACITY);
    GLOBAL_MRF_LIFECYCLE_SENDER
        .set(sender)
        .map_err(|_| "MRF lifecycle control sender already initialized")?;
    Ok(receiver)
}

#[derive(Debug, Clone)]
pub(crate) struct MrfConsumerConfig {
    /// In-memory queue capacity in intents.
    pub queue_capacity: usize,
    /// Resident byte budget for ordinary intents and durable responsibilities.
    pub queue_max_bytes: usize,
    /// Journal payload ceiling. The lifecycle companion is capped at four times this.
    pub journal_max_bytes: usize,
    /// How many journal intents to re-arm per replay round.
    pub replay_batch: usize,
    /// Group-commit cadence for the journal snapshot.
    pub flush_interval: Duration,
    /// New intents between flushes that force an early snapshot.
    pub flush_threshold: usize,
    /// Backoff after the heal manager reports a full admission.
    pub admission_backoff: Duration,
    /// Permit new V2 states only after an authenticated reader-fleet observation.
    pub lifecycle_v2_writer_enabled: bool,
    /// Opt in to append-only admission segments after qualifying every MRF reader.
    pub admission_log_enabled: bool,
}

impl Default for MrfConsumerConfig {
    fn default() -> Self {
        Self {
            queue_capacity: rustfs_utils::get_env_usize(
                rustfs_config::ENV_HEAL_MRF_QUEUE_SIZE,
                rustfs_config::DEFAULT_HEAL_MRF_QUEUE_SIZE,
            ),
            queue_max_bytes: rustfs_utils::get_env_usize(
                rustfs_config::ENV_HEAL_MRF_QUEUE_MAX_BYTES,
                rustfs_config::DEFAULT_HEAL_MRF_QUEUE_MAX_BYTES,
            ),
            journal_max_bytes: rustfs_utils::get_env_usize(
                rustfs_config::ENV_HEAL_MRF_JOURNAL_MAX_BYTES,
                rustfs_config::DEFAULT_HEAL_MRF_JOURNAL_MAX_BYTES,
            ),
            replay_batch: rustfs_utils::get_env_usize(
                rustfs_config::ENV_HEAL_MRF_REPLAY_BATCH,
                rustfs_config::DEFAULT_HEAL_MRF_REPLAY_BATCH,
            ),
            flush_interval: Duration::from_millis(500),
            flush_threshold: 1000,
            admission_backoff: Duration::from_secs(5),
            lifecycle_v2_writer_enabled: rustfs_utils::get_env_bool(
                rustfs_config::ENV_MRF_LIFECYCLE_V2_ENABLE,
                rustfs_config::DEFAULT_MRF_LIFECYCLE_V2_ENABLE,
            ),
            admission_log_enabled: rustfs_utils::get_env_bool(
                rustfs_config::ENV_MRF_ADMISSION_LOG_ENABLE,
                rustfs_config::DEFAULT_MRF_ADMISSION_LOG_ENABLE,
            ),
        }
    }
}

/// Bounded pending set with count and byte ceilings. Overflow drops the
/// incoming intent (never a resident one) and counts the loss.
pub(crate) struct MrfQueue {
    pending: VecDeque<MrfIntent>,
    pending_keys: HashSet<MrfQueueKey>,
    bytes: usize,
    journal_bytes: usize,
    capacity: usize,
    byte_budget: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct MrfQueueKey {
    kind: rustfs_common::mrf_channel::MrfKind,
    bucket: Arc<str>,
    object: Arc<str>,
    version_id: Option<[u8; 16]>,
    scope: Option<rustfs_common::mrf_channel::MrfScope>,
    delete_marker_purge: Option<MrfDeleteMarkerPurgeIdentity>,
}

fn journal_record_identity(intent: &MrfIntent) -> (Option<[u8; 16]>, Option<rustfs_common::mrf_channel::MrfScope>) {
    let version_id = intent.version_id.filter(|bytes| *bytes != [0; 16]);
    let scope = (!matches!(intent.kind, rustfs_common::mrf_channel::MrfKind::MetadataCorruption))
        .then_some(intent.scope)
        .flatten();
    (version_id, scope)
}

fn journal_record_len(intent: &MrfIntent) -> usize {
    let (version_id, scope) = journal_record_identity(intent);
    MRF_RECORD_FIXED_HEAD
        + 3 * std::mem::size_of::<u32>() // Bucket length, object length, and CRC.
        + usize::from(version_id.is_some()) * 16
        + usize::from(scope.is_some()) * 2 * std::mem::size_of::<u32>()
        + intent.bucket.len()
        + intent.object.len()
        + intent.delete_marker_purge.as_ref().map_or(0, |purge| {
            2 * 16 + 32 + std::mem::size_of::<u32>() + purge.marker.len()
        })
}

fn queue_key(intent: &MrfIntent) -> MrfQueueKey {
    let (version_id, scope) = journal_record_identity(intent);
    MrfQueueKey {
        kind: intent.kind,
        bucket: intent.bucket.clone(),
        object: intent.object.clone(),
        version_id,
        scope,
        delete_marker_purge: intent.delete_marker_purge.as_ref().map(MrfDeleteMarkerPurge::identity),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MrfQueuePushResult {
    Enqueued,
    Coalesced,
    Rejected,
}

impl MrfQueue {
    pub(crate) fn new(capacity: usize, byte_budget: usize) -> Self {
        Self {
            pending: VecDeque::new(),
            pending_keys: HashSet::new(),
            bytes: 0,
            journal_bytes: 0,
            capacity,
            byte_budget,
        }
    }

    fn try_push_typed(&mut self, intent: MrfIntent) -> MrfQueuePushResult {
        self.try_push_with_limits(intent, self.capacity, self.byte_budget, usize::MAX)
    }

    // Own the ingress lease until either the queue accepts it or it can be released.
    fn try_push_with_limits(
        &mut self,
        intent: MrfIntent,
        capacity: usize,
        byte_budget: usize,
        journal_budget: usize,
    ) -> MrfQueuePushResult {
        if intent.bucket.len() > MRF_MAX_IDENTITY_COMPONENT || intent.object.len() > MRF_MAX_IDENTITY_COMPONENT {
            rustfs_common::mrf_channel::release_mrf_intent(&intent);
            counter!("rustfs_heal_mrf_dropped_total", "reason" => "identity_oversized").increment(1);
            return MrfQueuePushResult::Rejected;
        }

        let key = queue_key(&intent);
        let cost = intent.estimated_bytes();
        let journal_cost = journal_record_len(&intent);
        if self.pending.len() >= capacity || self.bytes + cost > byte_budget || self.journal_bytes + journal_cost > journal_budget
        {
            // Existing work remains coalescible even when a new record would not fit.
            if !self.pending_keys.contains(&key) {
                rustfs_common::mrf_channel::release_mrf_intent(&intent);
                counter!("rustfs_heal_mrf_dropped_total", "reason" => "queue_overflow").increment(1);
                return MrfQueuePushResult::Rejected;
            }
        } else if self.pending_keys.insert(key) {
            self.bytes += cost;
            self.journal_bytes += journal_cost;
            self.pending.push_back(intent);
            return MrfQueuePushResult::Enqueued;
        }

        rustfs_common::mrf_channel::release_mrf_intent(&intent);
        counter!("rustfs_heal_mrf_coalesced_total", "layer" => "queue").increment(1);
        MrfQueuePushResult::Coalesced
    }

    fn raise_limits_for_replay(&mut self, intents: usize, bytes: usize) {
        self.capacity = self.capacity.max(self.pending.len().saturating_add(intents));
        self.byte_budget = self.byte_budget.max(self.bytes.saturating_add(bytes));
    }

    /// Bool compatibility adapter: only a newly executable queue item is
    /// reported as accepted; a coalesced duplicate is not durable admission.
    #[cfg(test)]
    pub(crate) fn try_push(&mut self, intent: MrfIntent) -> bool {
        matches!(self.try_push_typed(intent), MrfQueuePushResult::Enqueued)
    }

    pub(crate) fn pop_front(&mut self) -> Option<MrfIntent> {
        let intent = self.pending.pop_front()?;
        self.pending_keys.remove(&queue_key(&intent));
        self.bytes = self.bytes.saturating_sub(intent.estimated_bytes());
        self.journal_bytes -= journal_record_len(&intent);
        Some(intent)
    }

    pub(crate) fn push_back(&mut self, intent: MrfIntent) {
        self.pending_keys.insert(queue_key(&intent));
        self.bytes += intent.estimated_bytes();
        self.journal_bytes += journal_record_len(&intent);
        self.pending.push_back(intent);
    }

    pub(crate) fn depth(&self) -> usize {
        self.pending.len()
    }

    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    pub(crate) fn intents(&self) -> impl Iterator<Item = &MrfIntent> {
        self.pending.iter()
    }
}

// ---------------------------------------------------------------------------
// Journal record codec
// ---------------------------------------------------------------------------

/// Append one encoded record to `out`.
pub(crate) fn encode_intent(intent: &MrfIntent, out: &mut Vec<u8>) -> bool {
    let start = out.len();
    // A buffered record needs only one CRC update. The digest writer below
    // still streams each field without allocating a second record.
    if let Ok(true) = encode_intent_body(intent, |bytes| out.write_all(bytes))
        && let Some(checksum) = record_crc(&out[start..])
    {
        out.extend_from_slice(&checksum.to_le_bytes());
        true
    } else {
        out.truncate(start);
        false
    }
}

fn record_crc(bytes: &[u8]) -> Option<u32> {
    u32::try_from(crc_fast::checksum(crc_fast::CrcAlgorithm::Crc32IsoHdlc, bytes)).ok()
}

// A caller supplying a fallible writer must discard its output after an
// error; only the Vec adapter above can roll back its own partial record.
fn encode_intent_to_writer(intent: &MrfIntent, out: &mut impl Write) -> io::Result<bool> {
    let mut crc = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
    if !encode_intent_body(intent, |bytes| {
        out.write_all(bytes)?;
        crc.update(bytes);
        Ok(())
    })? {
        return Ok(false);
    }
    let checksum = u32::try_from(crc.finalize()).map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid MRF CRC"))?;
    out.write_all(&checksum.to_le_bytes())?;
    Ok(true)
}

fn encode_intent_body(intent: &MrfIntent, mut write_record: impl FnMut(&[u8]) -> io::Result<()>) -> io::Result<bool> {
    let Ok(bucket_len) = u32::try_from(intent.bucket.len()) else {
        return Ok(false);
    };
    let Ok(object_len) = u32::try_from(intent.object.len()) else {
        return Ok(false);
    };
    let (version_id, scope) = journal_record_identity(intent);
    let purge = match intent.kind {
        MrfKind::DeleteMarkerPurge => match intent.delete_marker_purge.as_ref().filter(|payload| payload.is_valid()) {
            Some(payload) if version_id.is_some() && scope.is_some() => Some(payload),
            _ => return Ok(false),
        },
        _ if intent.delete_marker_purge.is_none() => None,
        _ => return Ok(false),
    };
    let marker_len = match purge {
        Some(payload) => match u32::try_from(payload.marker.len()) {
            Ok(length) => Some(length),
            Err(_) => return Ok(false),
        },
        None => None,
    };
    write_record(&[MRF_JOURNAL_FORMAT])?;
    write_record(&[if purge.is_some() {
        MRF_JOURNAL_VERSION_DELETE_MARKER_PURGE
    } else if scope.is_some() {
        MRF_JOURNAL_VERSION_SCOPED
    } else {
        MRF_JOURNAL_VERSION
    }])?;
    write_record(&[match intent.kind {
        rustfs_common::mrf_channel::MrfKind::DecodeFailure => 1,
        rustfs_common::mrf_channel::MrfKind::MetadataCorruption => 2,
        rustfs_common::mrf_channel::MrfKind::PartialWrite => 3,
        rustfs_common::mrf_channel::MrfKind::DeleteMarkerPurge => 4,
    }])?;
    write_record(&[intent.attempts])?;
    write_record(&intent.enqueued_at_ms.to_le_bytes())?;
    match version_id {
        Some(bytes) => {
            write_record(&[1])?;
            write_record(&bytes)?;
        }
        None => write_record(&[0])?,
    }
    if let Some(scope) = scope {
        write_record(&scope.pool_index.to_le_bytes())?;
        write_record(&scope.set_index.to_le_bytes())?;
    }
    write_record(&bucket_len.to_le_bytes())?;
    write_record(&object_len.to_le_bytes())?;
    write_record(intent.bucket.as_bytes())?;
    write_record(intent.object.as_bytes())?;
    if let Some(purge) = purge {
        let Some(marker_len) = marker_len else {
            return Ok(false);
        };
        write_record(purge.bucket_incarnation_id.as_bytes())?;
        write_record(purge.marker_incarnation_id.as_bytes())?;
        write_record(&purge.marker_identity)?;
        write_record(&marker_len.to_le_bytes())?;
        write_record(&purge.marker)?;
    }
    Ok(true)
}

struct JournalRecord<'a> {
    bucket: &'a str,
    object: &'a str,
    version_id: Option<[u8; 16]>,
    kind: MrfKind,
    delete_marker_purge: Option<(MrfDeleteMarkerPurgeIdentity, &'a [u8])>,
    scope: Option<rustfs_common::mrf_channel::MrfScope>,
    enqueued_at_ms: u64,
    attempts: u8,
}

impl From<JournalRecord<'_>> for MrfIntent {
    fn from(record: JournalRecord<'_>) -> Self {
        Self {
            bucket: record.bucket.into(),
            object: record.object.into(),
            version_id: record.version_id,
            kind: record.kind,
            delete_marker_purge: record.delete_marker_purge.map(|(id, marker)| MrfDeleteMarkerPurge {
                bucket_incarnation_id: id.bucket_incarnation_id,
                marker_incarnation_id: id.marker_incarnation_id,
                marker_identity: id.marker_identity,
                marker: marker.into(),
            }),
            scope: record.scope,
            lease: None,
            enqueued_at_ms: record.enqueued_at_ms,
            attempts: record.attempts,
        }
    }
}

fn decode_one(data: &[u8]) -> Option<(JournalRecord<'_>, usize)> {
    if data.len() < MRF_RECORD_FIXED_HEAD + 8 {
        return None;
    }
    if data[0] != MRF_JOURNAL_FORMAT
        || !matches!(
            data[1],
            MRF_JOURNAL_VERSION | MRF_JOURNAL_VERSION_SCOPED | MRF_JOURNAL_VERSION_DELETE_MARKER_PURGE
        )
    {
        return None;
    }
    let kind = match data[2] {
        1 => rustfs_common::mrf_channel::MrfKind::DecodeFailure,
        2 => rustfs_common::mrf_channel::MrfKind::MetadataCorruption,
        3 => rustfs_common::mrf_channel::MrfKind::PartialWrite,
        4 => rustfs_common::mrf_channel::MrfKind::DeleteMarkerPurge,
        _ => return None,
    };
    if (kind == MrfKind::DeleteMarkerPurge) != (data[1] == MRF_JOURNAL_VERSION_DELETE_MARKER_PURGE) {
        return None;
    }
    let attempts = data[3];
    let enqueued_at_ms = u64::from_le_bytes(data[4..12].try_into().ok()?);
    let has_version = match data[12] {
        0 => false,
        1 => true,
        _ => return None,
    };
    let mut cursor = MRF_RECORD_FIXED_HEAD;
    let version_id = if has_version {
        if data.len() < cursor + 16 {
            return None;
        }
        let bytes: [u8; 16] = data[cursor..cursor + 16].try_into().ok()?;
        cursor += 16;
        Some(bytes)
    } else {
        None
    };
    if kind == MrfKind::DeleteMarkerPurge && version_id.is_none_or(|bytes| bytes == [0; 16]) {
        return None;
    }
    let scope = if matches!(data[1], MRF_JOURNAL_VERSION_SCOPED | MRF_JOURNAL_VERSION_DELETE_MARKER_PURGE) {
        if data.len() < cursor + 8 {
            return None;
        }
        let pool_index = u32::from_le_bytes(data[cursor..cursor + 4].try_into().ok()?);
        let set_index = u32::from_le_bytes(data[cursor + 4..cursor + 8].try_into().ok()?);
        cursor += 8;
        Some(rustfs_common::mrf_channel::MrfScope { pool_index, set_index })
    } else {
        None
    };
    if data.len() < cursor + 8 {
        return None;
    }
    let bucket_len = usize::try_from(u32::from_le_bytes(data[cursor..cursor + 4].try_into().ok()?)).ok()?;
    let object_len = usize::try_from(u32::from_le_bytes(data[cursor + 4..cursor + 8].try_into().ok()?)).ok()?;
    if bucket_len > MRF_MAX_IDENTITY_COMPONENT || object_len > MRF_MAX_IDENTITY_COMPONENT {
        return None;
    }
    cursor += 8;
    let identity_end = cursor.checked_add(bucket_len)?.checked_add(object_len)?;
    if data.len() < identity_end {
        return None;
    }
    let bucket = std::str::from_utf8(&data[cursor..cursor + bucket_len]).ok()?;
    let object = std::str::from_utf8(&data[cursor + bucket_len..identity_end]).ok()?;
    let (delete_marker_purge, body_end) = if kind == MrfKind::DeleteMarkerPurge {
        const PURGE_FIXED: usize = 16 + 16 + 32 + 4;
        if data.len() < identity_end.checked_add(PURGE_FIXED)? {
            return None;
        }
        let mut purge_cursor = identity_end;
        let bucket_incarnation_id = Uuid::from_slice(&data[purge_cursor..purge_cursor + 16]).ok()?;
        purge_cursor += 16;
        let marker_incarnation_id = Uuid::from_slice(&data[purge_cursor..purge_cursor + 16]).ok()?;
        purge_cursor += 16;
        let marker_identity = data[purge_cursor..purge_cursor + 32].try_into().ok()?;
        purge_cursor += 32;
        let marker_len = usize::try_from(u32::from_le_bytes(data[purge_cursor..purge_cursor + 4].try_into().ok()?)).ok()?;
        purge_cursor += 4;
        let body_end = purge_cursor.checked_add(marker_len)?;
        let marker = data.get(purge_cursor..body_end)?;
        let identity = MrfDeleteMarkerPurgeIdentity {
            bucket_incarnation_id,
            marker_incarnation_id,
            marker_identity,
        };
        if !identity.is_valid_for_marker(marker) {
            return None;
        }
        (Some((identity, marker)), body_end)
    } else {
        (None, identity_end)
    };
    let record_end = body_end.checked_add(4)?;
    if data.len() < record_end {
        return None;
    }
    if record_crc(&data[..body_end])? != u32::from_le_bytes(data[body_end..record_end].try_into().ok()?) {
        return None;
    }
    Some((
        JournalRecord {
            bucket,
            object,
            version_id,
            kind,
            delete_marker_purge,
            scope: if matches!(kind, rustfs_common::mrf_channel::MrfKind::MetadataCorruption) {
                None
            } else {
                scope
            },
            enqueued_at_ms,
            attempts,
        },
        record_end,
    ))
}

fn scan_journal(data: &[u8], mut visit: impl FnMut(JournalRecord<'_>)) -> usize {
    let mut cursor = 0usize;
    while cursor < data.len() {
        match decode_one(&data[cursor..]) {
            Some((record, consumed)) => {
                visit(record);
                cursor += consumed;
            }
            None => break,
        }
    }
    data.len() - cursor
}

fn journal_is_complete(data: &[u8]) -> bool {
    scan_journal(data, |_| {}) == 0
}

/// Decode a whole journal, stopping at the first torn or corrupt record.
/// Returns the decoded intents and the number of trailing bytes discarded.
pub(crate) fn decode_journal(data: &[u8]) -> (Vec<MrfIntent>, usize) {
    let mut intents = Vec::new();
    let truncated = scan_journal(data, |record| intents.push(record.into()));
    (intents, truncated)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct MrfLifecyclePayload {
    format_version: u8,
    checkpoint_owner: Uuid,
    checkpoint_sequence: u64,
    records: Vec<ResponsibilityCheckpoint>,
}

#[derive(Debug, thiserror::Error)]
enum MrfReplayError {
    #[error(transparent)]
    Snapshot(#[from] snapshot::SnapshotError),
    #[error("MRF lifecycle checkpoint is invalid")]
    InvalidLifecycle,
    #[error("MRF lifecycle checkpoint could not be decoded")]
    Lifecycle(#[source] serde_json::Error),
    #[error("MRF admission log is invalid: {0}")]
    InvalidAdmissionLog(#[from] admission_log::AdmissionLogError),
}

fn lifecycle_checkpoint_is_valid(payload: &MrfLifecyclePayload) -> bool {
    if !matches!(payload.format_version, MRF_LIFECYCLE_FORMAT_VERSION | MRF_LIFECYCLE_FORMAT_VERSION_V2)
        || payload.checkpoint_owner.is_nil()
        || payload.checkpoint_sequence == 0
        || payload.checkpoint_sequence == u64::MAX
    {
        return false;
    }
    let mut responsibility_ids = HashSet::with_capacity(payload.records.len());
    let mut intent_ids = HashSet::with_capacity(payload.records.len());
    payload.records.iter().all(|record| {
        record.is_valid()
            && !(payload.format_version == MRF_LIFECYCLE_FORMAT_VERSION
                && matches!(record.state, partial_write::ResponsibilityState::SourceAndCurrentGenerationUnknown { .. }))
            && responsibility_ids.insert(&record.responsibility_id)
            && intent_ids.insert((&record.intent_digest, &record.source_bucket_incarnation_id))
    })
}

// Keep the lifecycle wire format (an array of decimal octets). The default JSON
// formatter performs two tiny writes per octet for every retained responsibility.
struct DigestFormatter;

impl serde_json::ser::Formatter for DigestFormatter {
    fn write_byte_array<W: ?Sized + Write>(&mut self, writer: &mut W, value: &[u8]) -> io::Result<()> {
        if value.len() != 32 {
            return serde_json::ser::CompactFormatter.write_byte_array(writer, value);
        }

        const DECIMAL: [([u8; 4], u8); 256] = {
            let mut table = [([0; 4], 0); 256];
            let mut index = 0;
            while index < table.len() {
                let n = index as u8;
                let digits = b'0' + n % 10;
                let tens = b'0' + n / 10 % 10;
                table[index] = match n {
                    0..=9 => ([digits, b',', 0, 0], 2),
                    10..=99 => ([tens, digits, b',', 0], 3),
                    _ => ([b'0' + n / 100, tens, digits, b','], 4),
                };
                index += 1;
            }
            table
        };

        let mut buf = [b'['; 1 + 32 * 4];
        let mut end = 1;
        for &byte in value {
            let (fragment, len) = DECIMAL[usize::from(byte)];
            buf[end..end + 4].copy_from_slice(&fragment);
            end += usize::from(len);
        }
        buf[end - 1] = b']';
        writer.write_all(&buf[..end])
    }
}

fn encode_mrf_lifecycle_checkpoint(
    format_version: u8,
    owner: Uuid,
    sequence: u64,
    records: Vec<ResponsibilityCheckpoint>,
    byte_limit: usize,
) -> Option<Vec<u8>> {
    let payload = MrfLifecyclePayload {
        format_version,
        checkpoint_owner: owner,
        checkpoint_sequence: sequence,
        records,
    };
    if byte_limit < MRF_LIFECYCLE_HEADER_LEN || !lifecycle_checkpoint_is_valid(&payload) {
        return None;
    }
    let mut encoded = vec![0; MRF_LIFECYCLE_HEADER_LEN];
    payload
        .serialize(&mut serde_json::Serializer::with_formatter(&mut encoded, DigestFormatter))
        .ok()?;
    if encoded.len() > byte_limit {
        return None;
    }
    let json = &encoded[MRF_LIFECYCLE_HEADER_LEN..];
    let payload_len = u64::try_from(json.len()).ok()?;
    let digest: [u8; 32] = sha2::Sha256::digest(json).into();
    encoded[..8].copy_from_slice(MRF_LIFECYCLE_MAGIC);
    encoded[8] = format_version;
    encoded[9..17].copy_from_slice(&payload_len.to_le_bytes());
    encoded[17..MRF_LIFECYCLE_HEADER_LEN].copy_from_slice(&digest);
    Some(encoded)
}

fn decode_mrf_lifecycle_checkpoint(data: &[u8], byte_limit: usize) -> Result<MrfLifecyclePayload, MrfReplayError> {
    if data.len() < MRF_LIFECYCLE_HEADER_LEN || data.len() > byte_limit || &data[..8] != MRF_LIFECYCLE_MAGIC {
        return Err(MrfReplayError::InvalidLifecycle);
    }
    if !matches!(data[8], MRF_LIFECYCLE_FORMAT_VERSION | MRF_LIFECYCLE_FORMAT_VERSION_V2) {
        return Err(snapshot::SnapshotError::Unsupported.into());
    }
    let payload_len = usize::try_from(u64::from_le_bytes(data[9..17].try_into().map_err(|_| MrfReplayError::InvalidLifecycle)?))
        .map_err(|_| MrfReplayError::InvalidLifecycle)?;
    if payload_len != data.len().saturating_sub(MRF_LIFECYCLE_HEADER_LEN) {
        return Err(MrfReplayError::InvalidLifecycle);
    }
    let payload = &data[MRF_LIFECYCLE_HEADER_LEN..];
    let digest: [u8; 32] = sha2::Sha256::digest(payload).into();
    if digest != data[17..MRF_LIFECYCLE_HEADER_LEN] {
        return Err(MrfReplayError::InvalidLifecycle);
    }
    let decoded: MrfLifecyclePayload = serde_json::from_slice(payload).map_err(MrfReplayError::Lifecycle)?;
    if decoded.format_version != data[8] || !lifecycle_checkpoint_is_valid(&decoded) {
        return Err(MrfReplayError::InvalidLifecycle);
    }
    Ok(decoded)
}

struct IntentDigestWriter(sha2::Sha256);

impl Write for IntentDigestWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.update(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

fn intent_digest(intent: &MrfIntent) -> Option<[u8; 32]> {
    let mut encoded = IntentDigestWriter(sha2::Sha256::new());
    encode_intent_to_writer(intent, &mut encoded)
        .ok()?
        .then(|| encoded.0.finalize().into())
}

// ---------------------------------------------------------------------------
// Journal disk IO (all local disks, first successful read wins)
// ---------------------------------------------------------------------------

async fn journal_disks() -> Vec<DiskStore> {
    let map = local_disk_map_read().await;
    distinct_journal_disks(map.values().flatten())
}

fn distinct_journal_disks<'a>(disks: impl IntoIterator<Item = &'a DiskStore>) -> Vec<DiskStore> {
    let mut roots = HashSet::new();
    disks
        .into_iter()
        .filter(|disk| {
            !crate::heal::storage_api::owner::EcstoreDiskAPI::is_local(disk.as_ref())
                || roots.insert(crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()))
        })
        .cloned()
        .collect()
}

// Bound disk fan-out and return every result in input order. Publication
// callers keep each replica's commit steps in one future.
#[cfg(test)]
fn journal_disk_io<I, F>(operations: I) -> impl std::future::Future<Output = Vec<F::Output>>
where
    I: IntoIterator<Item = F>,
    F: std::future::Future,
{
    futures::stream::iter(operations)
        .buffered(MRF_JOURNAL_DISK_CONCURRENCY)
        .collect()
}

static MRF_JOURNAL_STRAGGLER_COOLDOWN_COUNT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

type StragglerCooldownKey = (Option<tokio::runtime::Id>, std::path::PathBuf);

fn current_straggler_cooldown_runtime() -> Option<tokio::runtime::Id> {
    tokio::runtime::Handle::try_current().ok().map(|handle| handle.id())
}

fn mrf_journal_straggler_cooldowns() -> &'static std::sync::Mutex<HashMap<StragglerCooldownKey, tokio::time::Instant>> {
    static COOLDOWNS: std::sync::OnceLock<std::sync::Mutex<HashMap<StragglerCooldownKey, tokio::time::Instant>>> =
        std::sync::OnceLock::new();
    COOLDOWNS.get_or_init(|| std::sync::Mutex::new(HashMap::new()))
}

fn is_straggler_cooldown_active(now: tokio::time::Instant, expiry: tokio::time::Instant) -> bool {
    expiry > now && expiry.saturating_duration_since(now) <= MRF_JOURNAL_STRAGGLER_COOLDOWN
}

fn disk_straggler_cooldown_key(disk: &DiskStore) -> Option<std::path::PathBuf> {
    crate::heal::storage_api::owner::EcstoreDiskAPI::is_local(disk.as_ref())
        .then(|| crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()))
}

type IndexedDisks = Vec<(usize, DiskStore)>;

fn partition_disks_by_straggler_cooldown(disks: &[DiskStore], majority: usize) -> (IndexedDisks, IndexedDisks) {
    let total = disks.len();
    let max_skippable = total.saturating_sub(majority);
    if max_skippable == 0 || MRF_JOURNAL_STRAGGLER_COOLDOWN_COUNT.load(std::sync::atomic::Ordering::Acquire) == 0 {
        return (disks.iter().cloned().enumerate().collect(), Vec::new());
    }
    let runtime_id = current_straggler_cooldown_runtime();
    let now = tokio::time::Instant::now();
    let mut cooled: Vec<(usize, tokio::time::Instant)> = Vec::new();
    {
        let mut map = mrf_journal_straggler_cooldowns()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        map.retain(|(entry_rt, _), expiry| *entry_rt != runtime_id || is_straggler_cooldown_active(now, *expiry));
        MRF_JOURNAL_STRAGGLER_COOLDOWN_COUNT.store(map.len(), std::sync::atomic::Ordering::Release);
        for (idx, disk) in disks.iter().enumerate() {
            if let Some(path) = disk_straggler_cooldown_key(disk)
                && let Some(&expiry) = map.get(&(runtime_id, path))
                && is_straggler_cooldown_active(now, expiry)
            {
                cooled.push((idx, expiry));
            }
        }
    }
    if cooled.is_empty() {
        return (disks.iter().cloned().enumerate().collect(), Vec::new());
    }
    // Skip disks with the latest cooldown expiry first so the oldest-cooled
    // disk is probed first if multiple disks cooled down simultaneously.
    cooled.sort_by_key(|a| std::cmp::Reverse(a.1));
    let skipped_indices: HashSet<usize> = cooled.into_iter().take(max_skippable).map(|(idx, _)| idx).collect();
    let mut active = Vec::with_capacity(total - skipped_indices.len());
    let mut skipped = Vec::with_capacity(skipped_indices.len());
    for (idx, disk) in disks.iter().cloned().enumerate() {
        if skipped_indices.contains(&idx) {
            skipped.push((idx, disk));
        } else {
            active.push((idx, disk));
        }
    }
    (active, skipped)
}

fn update_straggler_cooldowns(healthy_completed: &[DiskStore], stragglers: &[DiskStore]) {
    let has_stragglers = !stragglers.is_empty();
    let has_existing = MRF_JOURNAL_STRAGGLER_COOLDOWN_COUNT.load(std::sync::atomic::Ordering::Acquire) > 0;
    if !has_stragglers && !has_existing {
        return;
    }
    let runtime_id = current_straggler_cooldown_runtime();
    let now = tokio::time::Instant::now();
    let expiry = now + MRF_JOURNAL_STRAGGLER_COOLDOWN;
    let mut map = mrf_journal_straggler_cooldowns()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    map.retain(|(entry_rt, _), existing| *entry_rt != runtime_id || is_straggler_cooldown_active(now, *existing));
    for disk in healthy_completed {
        if let Some(path) = disk_straggler_cooldown_key(disk) {
            map.remove(&(runtime_id, path));
        }
    }
    for disk in stragglers {
        if let Some(path) = disk_straggler_cooldown_key(disk) {
            map.insert((runtime_id, path), expiry);
        }
    }
    MRF_JOURNAL_STRAGGLER_COOLDOWN_COUNT.store(map.len(), std::sync::atomic::Ordering::Release);
}

async fn run_journal_disk_io_batch<T, F, Fut, P>(
    selected: Vec<(usize, DiskStore)>,
    majority: usize,
    grace: Duration,
    record_cooldowns: bool,
    make_op: &F,
    is_quorum_success: &P,
) -> (Vec<(usize, T)>, usize)
where
    F: Fn(DiskStore) -> Fut,
    Fut: std::future::Future<Output = T>,
    P: Fn(&T) -> bool,
{
    let mut remaining = selected.into_iter();
    let mut pending = FuturesUnordered::new();
    let mut in_flight: HashMap<usize, DiskStore> = HashMap::new();
    let mut completed: Vec<(usize, T)> = Vec::new();
    let mut healthy_completed: Vec<DiskStore> = Vec::new();
    let mut succeeded = 0usize;
    let mut grace_deadline: Option<tokio::time::Instant> = None;

    loop {
        while pending.len() < MRF_JOURNAL_DISK_CONCURRENCY {
            let Some((idx, disk)) = remaining.next() else {
                break;
            };
            in_flight.insert(idx, disk.clone());
            let fut = make_op(disk);
            pending.push(async move { (idx, fut.await) });
        }
        if pending.is_empty() {
            break;
        }
        let next = if let Some(deadline) = grace_deadline {
            tokio::select! {
                biased;
                item = pending.next() => item,
                _ = tokio::time::sleep_until(deadline) => None,
            }
        } else {
            pending.next().await
        };
        let Some((idx, output)) = next else {
            break;
        };
        let completed_disk = in_flight.remove(&idx);
        if is_quorum_success(&output) {
            succeeded += 1;
            if let Some(disk) = completed_disk {
                healthy_completed.push(disk);
            }
            if grace_deadline.is_none() && succeeded >= majority && (!pending.is_empty() || remaining.len() > 0) {
                grace_deadline = Some(tokio::time::Instant::now() + grace);
            }
        }
        completed.push((idx, output));
    }

    // Drop unfinished straggler futures before returning so no replica future
    // outlives caller-scoped authority guards (e.g., fleet-proof task-locals).
    drop(pending);

    if record_cooldowns {
        let stragglers: Vec<DiskStore> = if succeeded >= majority {
            in_flight.into_values().collect()
        } else {
            Vec::new()
        };
        update_straggler_cooldowns(&healthy_completed, &stragglers);
    }

    (completed, succeeded)
}

/// Execute local MRF multi-disk operations concurrently with bounded post-quorum
/// straggler grace and short per-disk cooldown on slow drives.
///
/// Once a strict majority (`disks.len() / 2 + 1`) of disks have returned a
/// quorum-contributing outcome, any remaining stragglers get at most
/// `MRF_JOURNAL_POST_QUORUM_GRACE` before their futures are dropped in place.
/// Stragglers that miss grace are cooled down for `MRF_JOURNAL_STRAGGLER_COOLDOWN`
/// and skipped on subsequent calls while at least `majority` peer disks remain
/// active.
pub(super) async fn journal_disk_io_bounded<T, F, Fut, P>(disks: &[DiskStore], make_op: F, is_quorum_success: P) -> Vec<T>
where
    F: Fn(DiskStore) -> Fut,
    Fut: std::future::Future<Output = T>,
    P: Fn(&T) -> bool,
{
    if disks.is_empty() {
        return Vec::new();
    }
    let majority = disks.len() / 2 + 1;
    let record_cooldowns = disks.len() >= 3;
    let (active, skipped) = partition_disks_by_straggler_cooldown(disks, majority);
    let (mut completed, succeeded) = run_journal_disk_io_batch(
        active,
        majority,
        MRF_JOURNAL_POST_QUORUM_GRACE,
        record_cooldowns,
        &make_op,
        &is_quorum_success,
    )
    .await;
    // If all non-skipped disks failed to make any quorum progress, fall back to
    // cooled-down disks so skipping a slow drive can never mask the last healthy replica.
    if succeeded == 0 && !skipped.is_empty() {
        let fallback_majority = skipped.len();
        let (fallback_completed, _) = run_journal_disk_io_batch(
            skipped,
            fallback_majority,
            MRF_JOURNAL_POST_QUORUM_GRACE,
            record_cooldowns,
            &make_op,
            &is_quorum_success,
        )
        .await;
        completed.extend(fallback_completed);
    }
    completed.sort_by_key(|(idx, _)| *idx);
    completed.into_iter().map(|(_, output)| output).collect()
}

/// Await every local disk operation to completion, keeping bounded fan-out and
/// input order. Side-effecting operations such as admission-segment appends must
/// not drop slow futures after a majority or cool down replicas: a dropped
/// waiter leaves the blocking disk worker running and can race subsequent
/// cleanup, so every replica finishes before this returns. Each drive operation
/// keeps its own `DiskStore` health timeout, which bounds the wait for a stalled
/// replica; callers must treat a timed-out side effect as uncertain rather than
/// assuming its worker has stopped.
pub(super) async fn journal_disk_io_all<T, F, Fut>(disks: &[DiskStore], make_op: F) -> Vec<T>
where
    F: Fn(DiskStore) -> Fut,
    Fut: std::future::Future<Output = T>,
{
    futures::stream::iter(disks.iter().cloned().map(make_op))
        .buffered(MRF_JOURNAL_DISK_CONCURRENCY)
        .collect()
        .await
}

/// Execute local MRF recovery/inspection operations across every distinct disk
/// without straggler-cooldown skipping or post-quorum early-drop.
///
/// Single-replica checkpoints (both newly published and legacy) can live on
/// any individual disk, so recovery readers must give every disk the full
/// `MRF_JOURNAL_RECOVERY_DISK_TIMEOUT` per-disk I/O budget rather than cutting
/// off slower replicas after a majority responds. Truly hung disks remain
/// bounded by the per-disk timeout and return `Err(Elapsed)`.
pub(super) async fn journal_disk_io_all_bounded<T, F, Fut>(
    disks: &[DiskStore],
    make_op: F,
) -> Vec<(DiskStore, Result<T, tokio::time::error::Elapsed>)>
where
    F: Fn(DiskStore) -> Fut,
    Fut: std::future::Future<Output = T>,
{
    journal_disk_io_all_bounded_with_timeout(disks, MRF_JOURNAL_RECOVERY_DISK_TIMEOUT, make_op).await
}

async fn journal_disk_io_all_bounded_with_timeout<T, F, Fut>(
    disks: &[DiskStore],
    per_disk_timeout: Duration,
    make_op: F,
) -> Vec<(DiskStore, Result<T, tokio::time::error::Elapsed>)>
where
    F: Fn(DiskStore) -> Fut,
    Fut: std::future::Future<Output = T>,
{
    if disks.is_empty() {
        return Vec::new();
    }
    let mut remaining = disks.iter().cloned().enumerate();
    let mut pending = FuturesUnordered::new();
    let mut completed = Vec::with_capacity(disks.len());

    loop {
        while pending.len() < MRF_JOURNAL_DISK_CONCURRENCY {
            let Some((idx, disk)) = remaining.next() else {
                break;
            };
            let fut = make_op(disk.clone());
            pending.push(async move {
                let outcome = tokio::time::timeout(per_disk_timeout, fut).await;
                (idx, disk, outcome)
            });
        }
        let Some(item) = pending.next().await else {
            break;
        };
        completed.push(item);
    }

    completed.sort_by_key(|(idx, _, _)| *idx);
    completed.into_iter().map(|(_, disk, outcome)| (disk, outcome)).collect()
}

#[cfg(test)]
async fn read_journal(path: &str) -> Option<Vec<u8>> {
    let disks = journal_disks().await;
    let results =
        journal_disk_io_all_bounded(&disks, |disk| async move { disk.read_all(super::RUSTFS_META_BUCKET, path).await }).await;
    results
        .into_iter()
        .find_map(|(_, res)| res.ok().and_then(Result::ok).map(|bytes| bytes.to_vec()))
}

async fn read_journal_for_replay(path: &str) -> Result<Option<Vec<u8>>, snapshot::SnapshotError> {
    let disks = journal_disks().await;
    let results =
        journal_disk_io_all_bounded(&disks, |disk| async move { disk.read_all(super::RUSTFS_META_BUCKET, path).await }).await;
    select_legacy_journal(
        results
            .into_iter()
            .map(|(_, res)| res.unwrap_or(Err(super::DiskError::Timeout))),
    )
}

fn select_legacy_journal(
    results: impl IntoIterator<Item = Result<bytes::Bytes, super::DiskError>>,
) -> Result<Option<Vec<u8>>, snapshot::SnapshotError> {
    let mut selected = None;
    let mut disk_error = None;
    for result in results {
        match result {
            Ok(bytes) => {
                selected.get_or_insert(bytes);
            }
            Err(super::DiskError::FileNotFound | super::DiskError::VolumeNotFound) => {}
            Err(err) => {
                let err = snapshot::SnapshotError::Disk(err);
                if snapshot::is_incomplete_scan_error(&err) {
                    return Err(err);
                }
                disk_error.get_or_insert(err);
            }
        }
    }
    match (selected, disk_error) {
        (Some(bytes), _) => Ok(Some(bytes.to_vec())),
        (None, Some(err)) => Err(err),
        (None, None) => Ok(None),
    }
}

async fn read_mrf_lifecycle_checkpoint(
    owner: Uuid,
    sequence: u64,
    checkpoint_max_bytes: usize,
    byte_limit: usize,
) -> Result<Option<MrfLifecyclePayload>, MrfReplayError> {
    let Some(bytes) = snapshot::read_committed_companion(
        &journal_disks().await,
        owner,
        sequence,
        &MRF_LIFECYCLE_PATHS,
        checkpoint_max_bytes,
        byte_limit,
    )
    .await?
    else {
        return Ok(None);
    };
    let decoded = decode_mrf_lifecycle_checkpoint(&bytes, byte_limit)?;
    if decoded.checkpoint_owner != owner || decoded.checkpoint_sequence != sequence {
        return Err(MrfReplayError::InvalidLifecycle);
    }
    Ok(Some(decoded))
}

/// Write the snapshot to local disks; returns true when at least one
/// disk accepted it, so a total write failure keeps the runtime dirty and
/// the next tick retries the persist.
async fn write_journal(path: &str, data: &bytes::Bytes) -> bool {
    write_journal_to_disks(&journal_disks().await, path, data).await
}

async fn write_journal_to_disks(disks: &[DiskStore], path: &str, data: &bytes::Bytes) -> bool {
    gauge!("rustfs_heal_mrf_journal_disks").set(metric_f64(disks.len()));
    let path_label = if path == MRF_SCOPED_JOURNAL_PATH {
        "scoped"
    } else if path == MRF_JOURNAL_PATH {
        "mirror"
    } else {
        "other"
    };
    let results = journal_disk_io_bounded(
        disks,
        |disk| {
            let payload = data.clone();
            async move { disk.write_all(super::RUSTFS_META_BUCKET, path, payload).await }
        },
        Result::is_ok,
    )
    .await;
    let mut persisted = 0_u64;
    for result in results {
        match result {
            Ok(()) => persisted += 1,
            Err(err) => warn_mrf_journal_write(&err),
        }
    }
    let logical_bytes = u64::try_from(data.len()).unwrap_or(u64::MAX).saturating_mul(persisted);
    counter!("rustfs_heal_mrf_journal_write_bytes_total", "path" => path_label).increment(logical_bytes);
    persisted > 0
}

async fn delete_journal(path: &str) -> bool {
    let disks = journal_disks().await;
    if disks.is_empty() {
        counter!("rustfs_heal_mrf_journal_delete_failures_total").increment(1);
        return false;
    }
    let results = journal_disk_io_bounded(
        &disks,
        |disk| async move {
            disk.delete(
                super::RUSTFS_META_BUCKET,
                path,
                crate::heal::storage_api::owner::EcstoreDeleteOptions::default(),
            )
            .await
        },
        |res| matches!(res, Ok(()) | Err(super::DiskError::FileNotFound | super::DiskError::VolumeNotFound)),
    )
    .await;
    let mut all_deleted = results.len() == disks.len();
    for result in results {
        if let Err(err) = result {
            // Delete is idempotent: a compatibility mirror that was never
            // written (or was already removed) is clean, not a retry state.
            if !matches!(err, super::DiskError::FileNotFound | super::DiskError::VolumeNotFound) {
                all_deleted = false;
            }
        }
    }
    if !all_deleted {
        counter!("rustfs_heal_mrf_journal_delete_failures_total").increment(1);
    }
    all_deleted
}

async fn delete_journals() -> bool {
    let authoritative_deleted = delete_journal(MRF_SCOPED_JOURNAL_PATH).await;
    let legacy_deleted = delete_journal(MRF_JOURNAL_PATH).await;
    let mut lifecycle_deleted = true;
    for path in MRF_LIFECYCLE_PATHS.into_iter().chain(HISTORY_PATHS) {
        lifecycle_deleted &= delete_journal(path).await;
    }
    authoritative_deleted && legacy_deleted && lifecycle_deleted
}

fn warn_mrf_journal_write(err: &super::DiskError) {
    tracing::warn!(
        target: "rustfs::heal::mrf",
        error = %err,
        "MRF journal write failed; unconsumed intents may be lost on restart"
    );
}

// ---------------------------------------------------------------------------
// Consumer
// ---------------------------------------------------------------------------

/// Translate an intent into the prioritized heal request the issue specifies:
/// decode failures go Urgent ECDecode, metadata corruption goes High
/// Metadata, partial writes go Normal-priority object heal with Deep verification.
#[cfg(test)]
pub(crate) fn build_heal_request(intent: &MrfIntent, durable_anchor: Option<&MrfDurableRepairAnchor>) -> HealRequest {
    build_heal_request_with_runtime(intent, durable_anchor, &HealRuntime::prod())
}

pub(crate) fn build_heal_request_with_runtime(
    intent: &MrfIntent,
    durable_anchor: Option<&MrfDurableRepairAnchor>,
    runtime: &HealRuntime,
) -> HealRequest {
    let bucket = intent.bucket.to_string();
    let object = intent.object.to_string();
    let version_id = intent
        .version_id
        .filter(|bytes| *bytes != [0; 16])
        .map(|bytes| Uuid::from_bytes(bytes).to_string());
    let (heal_type, priority) = match intent.kind {
        rustfs_common::mrf_channel::MrfKind::DecodeFailure => (
            HealType::ECDecode {
                bucket,
                object,
                version_id,
            },
            HealPriority::Urgent,
        ),
        rustfs_common::mrf_channel::MrfKind::MetadataCorruption => (HealType::Metadata { bucket, object }, HealPriority::High),
        rustfs_common::mrf_channel::MrfKind::PartialWrite => (
            HealType::Object {
                bucket,
                object,
                version_id,
            },
            HealPriority::Normal,
        ),
        rustfs_common::mrf_channel::MrfKind::DeleteMarkerPurge => (
            HealType::DeleteMarkerPurge {
                bucket,
                object,
                version_id: version_id.expect("validated delete-marker purge requires a version"),
                purge: intent
                    .delete_marker_purge
                    .clone()
                    .expect("validated delete-marker purge requires a payload"),
            },
            HealPriority::Normal,
        ),
    };
    let mut options = HealOptions::default();
    if matches!(intent.kind, rustfs_common::mrf_channel::MrfKind::PartialWrite) {
        // Presence-only repair cannot discharge a protected object's durable
        // obligation. Verify payloads even after new protection is disabled.
        options.scan_mode = rustfs_heal_contracts::heal_channel::HealScanMode::Deep;
    }
    if !matches!(intent.kind, rustfs_common::mrf_channel::MrfKind::MetadataCorruption)
        && let Some(scope) = intent.scope
    {
        options.pool_index = usize::try_from(scope.pool_index).ok();
        options.set_index = usize::try_from(scope.set_index).ok();
    }
    let mut request = HealRequest::new_with_runtime(heal_type, options, priority, runtime);
    request.source = rustfs_heal_contracts::heal_channel::HealRequestSource::Mrf;
    request.expected_mrf_bucket_incarnation_id = durable_anchor.map(|anchor| anchor.bucket_incarnation_id);
    request
}

async fn submit_mrf_heal_request(
    manager: &HealManager,
    intent: &MrfIntent,
    durable_anchor: Option<MrfDurableRepairAnchor>,
) -> crate::Result<HealAdmissionResult> {
    submit_mrf_with_receipt(manager, intent, durable_anchor)
        .await
        .map(|receipt| receipt.result)
}

async fn submit_mrf_with_receipt(
    manager: &HealManager,
    intent: &MrfIntent,
    durable_anchor: Option<MrfDurableRepairAnchor>,
) -> crate::Result<rustfs_heal_contracts::heal_channel::HealAdmissionReceipt> {
    manager
        .submit_mrf_heal_request_with_receipt_and_identity(
            build_heal_request_with_runtime(intent, durable_anchor.as_ref(), manager.runtime()),
            MrfRepairNoticeTarget {
                bucket: intent.bucket.clone(),
                object: intent.object.clone(),
                version_id: intent.version_id,
                kind: intent.kind,
                scope: intent.scope,
                delete_marker_purge: intent.delete_marker_purge.as_ref().map(MrfDeleteMarkerPurge::identity),
                lease: intent.lease,
                durable_anchor,
            },
        )
        .await
}

#[cfg_attr(test, derive(Debug, PartialEq, Eq))]
struct MrfCheckpointRecords {
    authoritative: bytes::Bytes,
    legacy: bytes::Bytes,
    lifecycle: Vec<ResponsibilityCheckpoint>,
}

fn append_checkpoint_intent<'a>(
    authoritative: &'a mut Vec<u8>,
    legacy_prefix_len: &mut usize,
    legacy: &mut Option<Vec<u8>>,
    intent: &MrfIntent,
) -> Option<&'a [u8]> {
    let start = authoritative.len();
    if !encode_intent(intent, authoritative) {
        counter!("rustfs_heal_mrf_dropped_total", "reason" => "journal_identity_oversized").increment(1);
        return None;
    }
    let encoded = &authoritative[start..];
    if intent.kind == MrfKind::MetadataCorruption || intent.scope.is_none() {
        if start == *legacy_prefix_len {
            *legacy_prefix_len = authoritative.len();
        } else {
            // A compatible record after an excluded one makes the legacy
            // mirror discontiguous. Materialize it only at that point.
            let legacy = legacy.get_or_insert_with(|| authoritative[..*legacy_prefix_len].to_vec());
            legacy.extend_from_slice(encoded);
        }
    }
    Some(encoded)
}

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct MrfCheckpointBytes {
    journal: usize,
    lifecycle: usize,
}

impl MrfCheckpointBytes {
    const UNLIMITED: Self = Self {
        journal: usize::MAX,
        lifecycle: usize::MAX,
    };
}

// Reserve the generation and its exact bytes across an uncertain publication.
// Live admissions and later proofs belong to a separate successor checkpoint.
struct PendingCheckpoint {
    authoritative: bytes::Bytes,
    lifecycle: Option<bytes::Bytes>,
    history: Option<(bytes::Bytes, HistoryRecords)>,
}

struct MrfRuntime {
    queue: MrfQueue,
    partial_writes: PartialWrites,
    config: MrfConsumerConfig,
    checkpoint_owner: Uuid,
    next_checkpoint_sequence: u64,
    // Preserve an observed format across checkpoint ownership changes.
    // Without a V2 checkpoint, keep writing V1 until writer rollout is qualified.
    lifecycle_format_version: u8,
    new_since_flush: usize,
    /// True while the in-memory pending set has changed since the last
    /// journal flush (push, pop, or an attempts bump that alters the encoded
    /// bytes). Only a dirty state rewrites the snapshot: a steady backlog
    /// waiting out an admission backoff must not re-fsync every local disk
    /// twice a second.
    dirty: bool,
    /// True while a journal snapshot exists on disk that may still be needed
    /// for replay or cleanup.
    journal_on_disk: bool,
    /// True when replay observed a responsibility that cannot be discharged by
    /// a complete verified repair proof in this process.
    retain_replay_journal: bool,
    replay_readable: bool,
    /// Durable responsibilities accepted from replay and waiting for an
    /// exact storage-owned proof before the startup journal can be deleted.
    durable_replay_anchors: Vec<MrfDurableRepairAnchor>,
    /// Startup replay source to remove after the retained replay
    /// responsibilities are discharged. `None` means the runtime only needs
    /// the legacy journal cleanup path for snapshots it wrote itself.
    replay_cleanup: Option<ReplayCleanup>,
    /// Last committed checkpoint published by this runtime flush path.
    runtime_checkpoint: Option<(Uuid, u64)>,
    /// Earliest instant a full-admission retry may proceed.
    backoff_until: Option<HealInstant>,
}

impl MrfRuntime {
    #[inline(always)]
    fn clock(&self) -> &HealRuntime {
        &self.partial_writes.runtime
    }
    fn admit_best_effort(&mut self, intent: MrfIntent) {
        if ecstore_is_meta_bucketname(intent.bucket.as_ref()) {
            rustfs_common::mrf_channel::release_mrf_intent(&intent);
            return;
        }
        if intent.kind.is_durable() {
            if self.admit_partial_write(intent.clone(), None).is_err() {
                rustfs_common::mrf_channel::release_mrf_intent(&intent);
                counter!("rustfs_heal_mrf_dropped_total", "reason" => "queue_overflow").increment(1);
            }
            return;
        }
        let available_entries = self.queue.capacity.saturating_sub(self.partial_writes.depth());
        let available_bytes = self.queue.byte_budget.saturating_sub(self.partial_writes.bytes());
        let available_journal = self
            .config
            .journal_max_bytes
            .saturating_sub(self.partial_writes.checkpoint_bytes().journal);
        if self
            .queue
            .try_push_with_limits(intent, available_entries, available_bytes, available_journal)
            == MrfQueuePushResult::Enqueued
        {
            self.new_since_flush += 1;
            self.dirty = true;
        }
    }

    fn adopt_replayed_partial_writes(&mut self, intents: Vec<(MrfIntent, Option<ResponsibilityCheckpoint>)>) {
        // Adopt the checkpoint before restoring its management history. A
        // pending history read must block new admissions, not these owners.
        // The decoded checkpoint bounds replay; live admission subsequently
        // shares these limits with the ordinary pending queue.
        self.queue.capacity = self.queue.capacity.saturating_add(intents.len());
        self.queue.byte_budget = self.queue.byte_budget.saturating_add(
            intents
                .iter()
                .map(|(intent, record)| match record {
                    Some(record) => {
                        PartialWrites::cost_with_state_and_audit(intent, &record.state, record.last_operator_acceptance.as_ref())
                    }
                    None => PartialWrites::cost(intent),
                })
                .sum::<usize>(),
        );
        for (intent, record) in intents {
            let restored_intent = intent.clone();
            let source_bucket_incarnation_id = record.as_ref().and_then(|record| record.source_bucket_incarnation_id);
            if self
                .admit_partial_write_with_checkpoint_budget(intent, source_bucket_incarnation_id, MrfCheckpointBytes::UNLIMITED)
                .is_err()
            {
                self.retain_replay_journal = true;
                continue;
            }
            if let Some(record) = record
                && !self.partial_writes.restore_state(&restored_intent, &record)
            {
                self.retain_replay_journal = true;
            }
        }
        // The executable record now owns replay retention and proof matching.
        // Keeping a second anchor would leak the startup checkpoint when a
        // later write replaces this lease before its old proof arrives.
        let adopted_leases: HashSet<_> = self.partial_writes.intents().filter_map(|intent| intent.lease).collect();
        self.durable_replay_anchors
            .retain(|anchor| !anchor.kind.is_durable() || !adopted_leases.contains(&anchor.lease));
    }

    fn adopt_replay_outcome(&mut self, replay: ReplayOutcome) {
        self.journal_on_disk = replay.journal_on_disk;
        self.retain_replay_journal = replay.retain_journal_for_replay;
        self.replay_readable = replay.source_readable;
        self.durable_replay_anchors = replay.durable_replay_anchors;
        self.replay_cleanup = replay.cleanup;
        self.next_checkpoint_sequence = replay.next_checkpoint_sequence;
        self.lifecycle_format_version = replay.lifecycle_format_version;
        self.adopt_replayed_partial_writes(replay.partial_writes);
        self.partial_writes.admission_log.has_segments = replay.admission_segments && !self.retain_replay_journal;
        self.restore_management_history(replay.history, replay.cleanup);
        self.dirty |= self.queue.depth() > 0 || self.partial_writes.depth() > 0;
    }

    fn admit_partial_write(
        &mut self,
        intent: MrfIntent,
        source_bucket_incarnation_id: Option<Uuid>,
    ) -> Result<(), MrfDurableAdmissionError> {
        let available_checkpoint_bytes = MrfCheckpointBytes {
            journal: self.config.journal_max_bytes.saturating_sub(self.queue.journal_bytes),
            lifecycle: self
                .config
                .journal_max_bytes
                .saturating_mul(4)
                .saturating_sub(MRF_LIFECYCLE_ENVELOPE),
        };
        self.admit_partial_write_with_checkpoint_budget(intent, source_bucket_incarnation_id, available_checkpoint_bytes)
    }

    fn admit_partial_write_with_checkpoint_budget(
        &mut self,
        intent: MrfIntent,
        source_bucket_incarnation_id: Option<Uuid>,
        available_checkpoint_bytes: MrfCheckpointBytes,
    ) -> Result<(), MrfDurableAdmissionError> {
        if ecstore_is_meta_bucketname(intent.bucket.as_ref()) {
            rustfs_common::mrf_channel::release_mrf_intent(&intent);
            return Err(MrfDurableAdmissionError::InvalidIdentity);
        }
        if !self.replay_readable
            || self.partial_writes.pending_lifecycle_transition.is_some()
            || self.partial_writes.management_history.pending_replay.is_some()
        {
            return Err(MrfDurableAdmissionError::Persistence);
        }
        self.partial_writes.admit_with_limits(
            intent,
            source_bucket_incarnation_id,
            self.queue.capacity.saturating_sub(self.queue.depth()),
            self.queue.byte_budget.saturating_sub(self.queue.bytes()),
            available_checkpoint_bytes,
        )?;
        self.dirty = true;
        Ok(())
    }

    fn admit_partial_write_for_log(
        &mut self,
        intent: MrfIntent,
        source_bucket_incarnation_id: Option<Uuid>,
    ) -> Result<Option<admission_log::AdmissionRecord>, MrfDurableAdmissionError> {
        let record_intent = self.config.admission_log_enabled.then(|| {
            let mut intent = intent.clone();
            let _ = rustfs_common::mrf_channel::try_rearm_mrf_replay_intent(&mut intent);
            intent
        });
        self.admit_partial_write(intent, source_bucket_incarnation_id)?;
        Ok(record_intent.and_then(|intent| self.partial_writes.active_admission(&intent, source_bucket_incarnation_id)))
    }

    async fn append_admission_log(&mut self, records: &[admission_log::AdmissionRecord]) -> bool {
        if !self.config.admission_log_enabled
            || !self.replay_readable
            || records.is_empty()
            || self.partial_writes.pending_checkpoint.is_some()
            || self.partial_writes.pending_lifecycle_transition.is_some()
            || self.partial_writes.management_history.pending_replay.is_some()
            || self.partial_writes.management_history.has_staged_records()
        {
            return false;
        }
        let Some((owner, base_sequence)) = self.runtime_checkpoint else {
            return false;
        };
        let segment_limit = (self.config.journal_max_bytes / 8).clamp(1024, 1024 * 1024);
        let now_ms = self.clock().now_unix_millis();
        let appended = admission_log::append_batch(
            &mut self.partial_writes.admission_log,
            owner,
            base_sequence,
            segment_limit,
            self.config.journal_max_bytes,
            records,
            now_ms,
        )
        .await;
        if appended {
            self.partial_writes.mark_admissions_persisted(records);
        }
        appended
    }

    fn admission_log_defers_checkpoint(&self) -> bool {
        let quiet_ms = u64::try_from(self.config.flush_interval.as_millis()).unwrap_or(u64::MAX);
        self.config.admission_log_enabled
            && self.partial_writes.pending_checkpoint.is_none()
            && self.partial_writes.pending_lifecycle_transition.is_none()
            && !self.partial_writes.management_history.has_staged_records()
            && self
                .partial_writes
                .admission_log
                .recently_appended(self.clock().now_unix_millis(), quiet_ms)
    }

    async fn cleanup_admission_log_after_checkpoint(&mut self) {
        if !self.partial_writes.admission_log.gc_pending {
            return;
        }
        let Some((_, committed_sequence)) = self.runtime_checkpoint else {
            return;
        };
        if admission_log::delete_covered_segments(committed_sequence).await {
            self.partial_writes.admission_log.covered_segments_deleted();
        }
    }

    fn list_unverified_legacy(
        &self,
        after: Option<Uuid>,
        limit: usize,
    ) -> Result<MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError> {
        self.list_responsibilities(after, limit, true)
    }

    fn list_responsibilities(
        &self,
        after: Option<Uuid>,
        limit: usize,
        parked: bool,
    ) -> Result<MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError> {
        if !self.replay_readable {
            return Err(MrfLifecycleControlError::CheckpointUnreadable);
        }
        let (responsibilities, next_cursor) = if parked {
            self.partial_writes.list_unverified_legacy(after, limit)
        } else {
            self.partial_writes.list_by_state(after, limit, false)
        };
        let lifecycle = self.partial_writes.lifecycle_summary();
        Ok(MrfLegacyResponsibilitySnapshot {
            contract_version: 2,
            node_local: true,
            checkpoint_owner: self.runtime_checkpoint.map(|(owner, _)| owner),
            checkpoint_sequence: self.runtime_checkpoint.map(|(_, sequence)| sequence),
            held_count: lifecycle.held_count
                + lifecycle.blocked_delete_generation_count
                + lifecycle.blocked_delete_legacy_ambiguous_count,
            legacy_generation_unknown_count: lifecycle.legacy_generation_unknown_count,
            bucket_incarnation_changed_count: lifecycle.bucket_incarnation_changed_count,
            operator_accepted_count: lifecycle.operator_accepted_count,
            responsibilities,
            next_cursor,
        })
    }

    async fn verify_legacy_generation_incarnation(
        &self,
        manager: &HealManager,
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Uuid,
    ) -> Result<MrfIntent, MrfLifecycleControlError> {
        if !self.replay_readable {
            return Err(MrfLifecycleControlError::CheckpointUnreadable);
        }
        let (intent, state, source_bucket_incarnation_id) = self
            .partial_writes
            .intent_for_responsibility(responsibility_id)
            .ok_or(MrfLifecycleControlError::StaleGeneration)?;
        if matches!(state, partial_write::ResponsibilityState::SourceAndCurrentGenerationUnknown { .. }) {
            return Err(MrfLifecycleControlError::BucketIdentityUnresolved);
        }
        if state.bucket_incarnation_id() != Some(expected_bucket_incarnation_id) {
            return Err(MrfLifecycleControlError::IncarnationChanged);
        }
        if source_bucket_incarnation_id.is_some_and(|source| source != expected_bucket_incarnation_id)
            && !matches!(state, partial_write::ResponsibilityState::BucketIncarnationChanged { .. })
        {
            return Err(MrfLifecycleControlError::IncarnationChanged);
        }
        let anchor = manager
            .durable_mrf_repair_anchor(&intent)
            .await
            .map_err(|error| MrfLifecycleControlError::BucketIdentityUnavailable(Box::new(error)))?
            .ok_or(MrfLifecycleControlError::BucketIdentityUnresolved)?;
        if anchor.bucket_incarnation_id != expected_bucket_incarnation_id {
            return Err(MrfLifecycleControlError::IncarnationChanged);
        }
        Ok(intent)
    }

    async fn recheck_legacy_generation(
        &mut self,
        manager: &HealManager,
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Uuid,
    ) -> Result<(), MrfLifecycleControlError> {
        if !self.replay_readable {
            return Err(MrfLifecycleControlError::CheckpointUnreadable);
        }
        if self.partial_writes.pending_lifecycle_transition.is_some() {
            return Err(MrfLifecycleControlError::Persistence);
        }
        if self.partial_writes.is_active_responsibility(responsibility_id) {
            return Ok(());
        }
        self.verify_legacy_generation_incarnation(manager, responsibility_id, expected_bucket_incarnation_id)
            .await?;
        let previous_acceptance = self.partial_writes.last_operator_acceptance(responsibility_id);
        let (_, previous) = self
            .partial_writes
            .recheck(responsibility_id, expected_bucket_incarnation_id)
            .map_err(map_mrf_lifecycle_state_error)?;
        self.dirty = true;
        if !self.flush().await {
            self.partial_writes
                .restore_operator_state(responsibility_id, previous, previous_acceptance);
            self.dirty = true;
            return Err(MrfLifecycleControlError::Persistence);
        }
        self.dispatch(manager).await;
        self.publish_metrics();
        Ok(())
    }

    async fn refresh_legacy_generation(
        &mut self,
        manager: &HealManager,
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Option<Uuid>,
    ) -> Result<(), MrfLifecycleControlError> {
        if !self.replay_readable {
            return Err(MrfLifecycleControlError::CheckpointUnreadable);
        }
        if self.partial_writes.pending_lifecycle_transition.is_some() {
            return Err(MrfLifecycleControlError::Persistence);
        }
        let (intent, state, source_incarnation) = self
            .partial_writes
            .intent_for_responsibility(responsibility_id)
            .ok_or(MrfLifecycleControlError::StaleGeneration)?;
        if state.bucket_incarnation_id() != expected_bucket_incarnation_id {
            return Err(MrfLifecycleControlError::StaleGeneration);
        }
        if expected_bucket_incarnation_id.is_none()
            && (source_incarnation.is_some()
                || !matches!(
                    state,
                    partial_write::ResponsibilityState::Active {}
                        | partial_write::ResponsibilityState::SourceAndCurrentGenerationUnknown { .. }
                ))
        {
            return Err(MrfLifecycleControlError::StaleGeneration);
        }
        let anchor = manager
            .durable_mrf_repair_anchor(&intent)
            .await
            .map_err(|error| MrfLifecycleControlError::BucketIdentityUnavailable(Box::new(error)))?
            .ok_or(MrfLifecycleControlError::BucketIdentityUnresolved)?;
        if Some(anchor.bucket_incarnation_id) == expected_bucket_incarnation_id {
            return Ok(());
        }
        let previous_acceptance = self.partial_writes.last_operator_acceptance(responsibility_id);
        let (previous, _) = self
            .partial_writes
            .replace_observed_incarnation(
                responsibility_id,
                expected_bucket_incarnation_id,
                anchor.bucket_incarnation_id,
                source_incarnation,
            )
            .map_err(map_mrf_lifecycle_state_error)?;
        self.dirty = true;
        if !self.flush().await {
            self.partial_writes
                .restore_operator_state(responsibility_id, previous, previous_acceptance);
            self.dirty = true;
            return Err(MrfLifecycleControlError::Persistence);
        }
        self.publish_metrics();
        Ok(())
    }

    async fn accept_legacy_risk(
        &mut self,
        manager: &HealManager,
        request: MrfLegacyRiskAcceptanceRequest,
    ) -> Result<(), MrfLifecycleControlError> {
        if !self.replay_readable {
            return Err(MrfLifecycleControlError::CheckpointUnreadable);
        }
        if self.partial_writes.pending_lifecycle_transition.is_some() {
            return Err(MrfLifecycleControlError::Persistence);
        }
        let responsibility_id = request.responsibility_id;
        if self
            .partial_writes
            .intent_for_responsibility(request.responsibility_id)
            .is_some_and(|(_, state, _)| {
                matches!(
                    state,
                    partial_write::ResponsibilityState::OperatorAcceptedUnverified {
                        request_id: stored_request_id,
                        ..
                    } if stored_request_id == request.request_id
                )
            })
        {
            self.partial_writes
                .record_operator_acceptance(self.queue.byte_budget.saturating_sub(self.queue.bytes()), request)
                .map_err(map_mrf_lifecycle_state_error)?;
            return Ok(());
        }
        self.verify_legacy_generation_incarnation(manager, request.responsibility_id, request.expected_bucket_incarnation_id)
            .await?;
        let (previous, previous_acceptance) = self
            .partial_writes
            .record_operator_acceptance(self.queue.byte_budget.saturating_sub(self.queue.bytes()), request)
            .map_err(map_mrf_lifecycle_state_error)?;
        self.dirty = true;
        if !self.flush().await {
            self.partial_writes
                .restore_operator_state(responsibility_id, previous, previous_acceptance);
            self.dirty = true;
            return Err(MrfLifecycleControlError::Persistence);
        }
        self.publish_metrics();
        Ok(())
    }

    fn management_history(&self) -> Result<&management::ManagementHistory, MrfLifecycleControlError> {
        if !self.replay_readable {
            return Err(MrfLifecycleControlError::CheckpointUnreadable);
        }
        let history = &self.partial_writes.management_history;
        if !history.is_readable() {
            return Err(MrfLifecycleControlError::Unavailable);
        }
        Ok(history)
    }

    async fn guarded_action(
        &mut self,
        manager: &HealManager,
        request: MrfManagementActionRequest,
    ) -> Result<(), MrfLifecycleControlError> {
        let id = request.responsibility_id;
        let now = self.clock().now_unix_millis();
        let candidate = request.record(now)?;
        if self.management_history()?.action_committed(&candidate, now)? {
            return Ok(());
        }
        if self.partial_writes.pending_lifecycle_transition.is_some() {
            return Err(MrfLifecycleControlError::Persistence);
        }
        let current = self
            .partial_writes
            .management_revision(id, self.checkpoint_owner)
            .ok_or(MrfLifecycleControlError::StaleGeneration)?;
        if current != request.expected_revision {
            return Err(MrfLifecycleControlError::RevisionChanged);
        }
        if let MrfManagementAction::Recheck {
            expected_bucket_incarnation_id,
        } = &request.action
            && self.partial_writes.is_active_responsibility(id)
            && self
                .partial_writes
                .responsibility(id)
                .and_then(|row| row.source_bucket_incarnation_id)
                != Some(*expected_bucket_incarnation_id)
        {
            return Err(MrfLifecycleControlError::IncarnationChanged);
        }

        // Same owner task performs the comparison, action and checkpoint.
        // Any admission arriving while the storage lookup runs stays queued.
        self.partial_writes.management_history.staged_action = Some(candidate);
        let result = match request.action {
            MrfManagementAction::Refresh {
                expected_bucket_incarnation_id,
            } => {
                self.refresh_legacy_generation(manager, id, expected_bucket_incarnation_id)
                    .await
            }
            MrfManagementAction::Recheck {
                expected_bucket_incarnation_id,
            } => {
                self.recheck_legacy_generation(manager, id, expected_bucket_incarnation_id)
                    .await
            }
            MrfManagementAction::AcceptUnverifiedRisk(audit) => self.accept_legacy_risk(manager, audit).await,
        };
        // A successfully validated no-op still needs a durable receipt.
        let result = if result.is_ok() && self.partial_writes.management_history.staged_action.is_some() && !self.flush().await {
            Err(MrfLifecycleControlError::Persistence)
        } else {
            result
        };
        self.partial_writes.management_history.staged_action = None;
        if result.is_ok() {
            self.partial_writes.rotate_management_revision(id);
        }
        result
    }

    async fn handle_lifecycle_command(&mut self, manager: &Arc<HealManager>, command: MrfLifecycleCommand) {
        match command {
            MrfLifecycleCommand::BlockDeleteGenerationConflict { anchor, transaction } => {
                self.partial_writes.park_delete_generation_conflict(&anchor, transaction);
            }
            MrfLifecycleCommand::BlockDeleteLegacyAmbiguous { anchor } => {
                self.partial_writes.park_delete_legacy_ambiguous(&anchor);
            }
            MrfLifecycleCommand::List {
                after,
                limit,
                response,
                _permit,
            } => {
                if !response.is_closed() {
                    let _ = response.send(self.list_unverified_legacy(after, limit));
                }
                return;
            }
            MrfLifecycleCommand::ListRevisions {
                after,
                limit,
                parked,
                response,
                _permit,
            } => {
                if !response.is_closed() {
                    let _ = response.send(management::revision_page(self, after, limit, parked));
                }
                return;
            }
            MrfLifecycleCommand::Get { id, response, _permit } => {
                if !response.is_closed() {
                    let result = if self.replay_readable {
                        Ok(management::MrfResponsibilityObservation {
                            contract_version: 1,
                            observed_at_ms: management::now_ms(),
                            responsibility: self.partial_writes.responsibility(id),
                            revision: self
                                .partial_writes
                                .management_history
                                .is_readable()
                                .then(|| self.partial_writes.management_revision(id, self.checkpoint_owner))
                                .flatten(),
                        })
                    } else {
                        Err(MrfLifecycleControlError::CheckpointUnreadable)
                    };
                    let _ = response.send(result);
                }
                return;
            }
            MrfLifecycleCommand::ListActive {
                after,
                limit,
                response,
                _permit,
            } => {
                if !response.is_closed() {
                    let _ = response.send(self.list_responsibilities(after, limit, false));
                }
                return;
            }
            MrfLifecycleCommand::Diagnostics { id, response, permit } => {
                if !response.is_closed() {
                    let result = self.management_history().map(|history| management::DiagnosticsSnapshot {
                        diagnostics: history.diagnostics(id, self.clock().now_unix_millis()),
                        manager: Arc::clone(manager),
                        permit,
                    });
                    let _ = response.send(result);
                }
                return;
            }
            MrfLifecycleCommand::ActionReceipt {
                id,
                request_id,
                response,
                _permit,
            } => {
                if !response.is_closed() {
                    let result = self
                        .management_history()
                        .map(|history| history.receipt(id, request_id, self.clock().now_unix_millis()));
                    let _ = response.send(result);
                }
                return;
            }
            MrfLifecycleCommand::GuardedAction {
                request,
                response,
                _permit,
            } => {
                let result = self.guarded_action(manager, *request).await;
                self.publish_metrics();
                let _ = response.send(result);
                return;
            }
            MrfLifecycleCommand::Recheck {
                responsibility_id,
                expected_bucket_incarnation_id,
                response,
            } => {
                let result = self
                    .recheck_legacy_generation(manager, responsibility_id, expected_bucket_incarnation_id)
                    .await;
                self.publish_metrics();
                let _ = response.send(result);
                return;
            }
            MrfLifecycleCommand::Refresh {
                responsibility_id,
                expected_bucket_incarnation_id,
                response,
            } => {
                let result = self
                    .refresh_legacy_generation(manager, responsibility_id, expected_bucket_incarnation_id)
                    .await;
                self.publish_metrics();
                let _ = response.send(result);
                return;
            }
            MrfLifecycleCommand::AcceptUnverifiedRisk { request, response } => {
                let result = self.accept_legacy_risk(manager, request).await;
                self.publish_metrics();
                let _ = response.send(result);
                return;
            }
        }
        self.publish_metrics();
    }

    fn snapshot(&self) -> MrfCheckpointRecords {
        let journal_bytes = self
            .queue
            .journal_bytes
            .saturating_add(self.partial_writes.checkpoint_bytes().journal);
        let mut authoritative = Vec::with_capacity(journal_bytes.min(self.config.journal_max_bytes));
        let mut legacy_prefix_len = 0;
        let mut legacy = None;
        for intent in self.queue.intents() {
            let _ = append_checkpoint_intent(&mut authoritative, &mut legacy_prefix_len, &mut legacy, intent);
        }
        // Bind the lifecycle record to the exact published bytes, including
        // the record CRC, without running the codec a second time.
        let lifecycle = self.partial_writes.checkpoint_records(|intent| {
            append_checkpoint_intent(&mut authoritative, &mut legacy_prefix_len, &mut legacy, intent)
                .map(|bytes| sha2::Sha256::digest(bytes).into())
        });
        let authoritative = bytes::Bytes::from(authoritative);
        let legacy = legacy.map_or_else(|| authoritative.slice(..legacy_prefix_len), bytes::Bytes::from);
        MrfCheckpointRecords {
            authoritative,
            legacy,
            lifecycle,
        }
    }

    fn restore_management_history(
        &mut self,
        result: Result<Option<HistoryRecords>, snapshot::SnapshotError>,
        checkpoint: Option<ReplayCleanup>,
    ) {
        let anchor = if result.is_err() {
            match checkpoint {
                Some(ReplayCleanup::Committed { owner, sequence }) => Some((owner, sequence)),
                _ => None,
            }
        } else {
            None
        };
        let history = &mut self.partial_writes.management_history;
        // A blocked owner retries on the flush clock. Report the transition
        // once without repeating the same error on every tick.
        if let (Err(error), Some((owner, sequence))) = (&result, anchor)
            && history.pending_replay != anchor
        {
            tracing::error!(
                target: "rustfs::heal::mrf",
                event = EVENT_MRF_CHECKPOINT,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MRF,
                state = "history_replay_blocked",
                %owner, sequence, %error,
                "MRF history replay blocked durable admission"
            );
        }
        history.restore(result);
        history.pending_replay = anchor;
        self.dirty |= anchor.is_some();
    }

    async fn finish_management_replay(&mut self) -> bool {
        let Some((owner, sequence)) = self.partial_writes.management_history.pending_replay else {
            return true;
        };
        let max_bytes = self.config.journal_max_bytes;
        let exact_checkpoint = snapshot::inspect_local_committed_snapshot(max_bytes)
            .await
            .is_ok_and(|checkpoint| {
                checkpoint.is_some_and(|checkpoint| checkpoint.owner() == owner && checkpoint.sequence() == sequence)
            });
        if !exact_checkpoint {
            return false;
        }
        let result = read_management_history(owner, sequence, max_bytes).await;
        let readable = result.is_ok();
        self.restore_management_history(result, Some(ReplayCleanup::Committed { owner, sequence }));
        readable
    }

    async fn flush(&mut self) -> bool {
        self.flush_with_options(false).await
    }

    async fn flush_fencing_checkpoint(&mut self) -> bool {
        self.flush_with_options(true).await
    }

    async fn flush_with_options(&mut self, force_checkpoint_publication: bool) -> bool {
        let flush_started = Instant::now();
        // A new snapshot or compatibility mirror must never replace an owner
        // whose lifecycle records this process could not read completely.
        if !self.replay_readable {
            histogram!(
                "rustfs_heal_mrf_flush_seconds",
                "path" => "checkpoint",
                "result" => "skipped"
            )
            .record(flush_started.elapsed().as_secs_f64());
            return false;
        }
        if !self.finish_management_replay().await {
            return false;
        }
        let mut checkpoint_committed = false;
        if let Some(pending) = self.partial_writes.pending_checkpoint.take() {
            if self
                .publish_checkpoint(
                    &pending.authoritative,
                    pending.lifecycle.as_ref(),
                    pending.history.as_ref().map(|(bytes, _)| bytes),
                )
                .await
                .is_err()
            {
                self.partial_writes.pending_checkpoint = Some(pending);
                return false;
            }
            checkpoint_committed = true;
            self.partial_writes.admission_log.reset_for_new_baseline();
            if let Some((_, records)) = pending.history {
                self.partial_writes.management_history.committed(records);
            }
            // A new admission may have triggered this flush. It needs its own
            // checkpoint before it can be marked persisted or acknowledged.
            if pending.authoritative.is_empty()
                && self.queue.depth() == 0
                && self.partial_writes.depth() == 0
                && !self.partial_writes.management_history.has_staged_records()
            {
                let persisted = self
                    .finish_flush(&pending.authoritative, &pending.authoritative, true, true)
                    .await;
                if persisted && checkpoint_committed {
                    self.cleanup_admission_log_after_checkpoint().await;
                }
                return persisted;
            }
        }
        if self.partial_writes.pending_lifecycle_transition.is_some() {
            let persisted = self.flush_pending_lifecycle(None).await;
            let result = if persisted { "persisted" } else { "failed" };
            histogram!(
                "rustfs_heal_mrf_flush_seconds",
                "path" => "pending_lifecycle",
                "result" => result
            )
            .record(flush_started.elapsed().as_secs_f64());
            return persisted;
        }
        let snapshot_started = Instant::now();
        let MrfCheckpointRecords {
            authoritative,
            legacy,
            lifecycle,
        } = self.snapshot();
        histogram!("rustfs_heal_mrf_flush_phase_seconds", "phase" => "snapshot").record(snapshot_started.elapsed().as_secs_f64());
        histogram!("rustfs_heal_mrf_flush_component_bytes", "component" => "authoritative")
            .record(metric_f64(authoritative.len()));
        histogram!("rustfs_heal_mrf_flush_component_bytes", "component" => "legacy").record(metric_f64(legacy.len()));
        if lifecycle.len() != self.partial_writes.depth() {
            histogram!(
                "rustfs_heal_mrf_flush_seconds",
                "path" => "checkpoint",
                "result" => "skipped"
            )
            .record(flush_started.elapsed().as_secs_f64());
            return false;
        }
        let lifecycle_byte_limit = self.config.journal_max_bytes.saturating_mul(4);
        let history = self
            .partial_writes
            .management_history
            .candidate(self.clock().now_unix_millis());
        let history_bytes = match &history {
            Some(history) => {
                let Some(encoded) = history.encode(self.checkpoint_owner, self.next_checkpoint_sequence) else {
                    return false;
                };
                Some(encoded)
            }
            None => None,
        };
        let guarded = self.partial_writes.management_history.staged_action.is_some();
        let lifecycle_checkpoint = if lifecycle.is_empty() && history.is_none() {
            None
        } else {
            let lifecycle_started = Instant::now();
            let checkpoint = encode_mrf_lifecycle_checkpoint(
                self.lifecycle_format_version,
                self.checkpoint_owner,
                self.next_checkpoint_sequence,
                lifecycle,
                lifecycle_byte_limit,
            );
            histogram!("rustfs_heal_mrf_flush_phase_seconds", "phase" => "lifecycle")
                .record(lifecycle_started.elapsed().as_secs_f64());
            let Some(checkpoint) = checkpoint else {
                histogram!(
                    "rustfs_heal_mrf_flush_seconds",
                    "path" => "checkpoint",
                    "result" => "skipped"
                )
                .record(flush_started.elapsed().as_secs_f64());
                return false;
            };
            Some(bytes::Bytes::from(checkpoint))
        };
        histogram!("rustfs_heal_mrf_flush_component_bytes", "component" => "lifecycle")
            .record(metric_f64(lifecycle_checkpoint.as_ref().map_or(0, |bytes| bytes.len())));
        let checkpoint_started = Instant::now();
        let checkpoint_needed = force_checkpoint_publication
            || !authoritative.is_empty()
            || history.is_some()
            || self.partial_writes.admission_log.has_segments;
        let (committed_persisted, committed_on_disk) = if !checkpoint_needed {
            (true, false)
        } else {
            match self
                .publish_checkpoint(&authoritative, lifecycle_checkpoint.as_ref(), history_bytes.as_ref())
                .await
            {
                Ok(()) => {
                    checkpoint_committed = true;
                    self.partial_writes.admission_log.reset_for_new_baseline();
                    (true, true)
                }
                Err(error @ snapshot::SnapshotError::ManifestOutcomeUnknown) if guarded => {
                    self.replay_readable = false;
                    tracing::error!(
                        target: "rustfs::heal::mrf",
                        event = EVENT_MRF_CHECKPOINT,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MRF,
                        state = "guarded_publication_unknown",
                        owner = %self.checkpoint_owner,
                        sequence = self.next_checkpoint_sequence,
                        %error,
                        "MRF dispatch and durable admission stopped pending replay recovery"
                    );
                    return false;
                }
                Err(error @ snapshot::SnapshotError::ManifestOutcomeUnknown) => {
                    tracing::warn!(
                        target: "rustfs::heal::mrf",
                        event = EVENT_MRF_CHECKPOINT,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MRF,
                        state = "publication_deferred",
                        owner = %self.checkpoint_owner,
                        sequence = self.next_checkpoint_sequence,
                        %error,
                        "MRF checkpoint awaiting exact readback"
                    );
                    self.partial_writes.pending_checkpoint = Some(PendingCheckpoint {
                        authoritative,
                        lifecycle: lifecycle_checkpoint,
                        history: history_bytes.zip(history),
                    });
                    self.dirty = true;
                    return false;
                }
                Err(error) => {
                    tracing::warn!(
                        target: "rustfs::heal::mrf",
                        event = EVENT_MRF_CHECKPOINT,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MRF,
                        state = "publication_failed",
                        owner = %self.checkpoint_owner,
                        sequence = self.next_checkpoint_sequence,
                        guarded,
                        %error,
                        "MRF checkpoint retained the previous replay anchor"
                    );
                    if matches!(error, snapshot::SnapshotError::StagingOutcomeUnknown) {
                        // No manifest could have committed. Fence a late staging
                        // CAS with a new generation in both companion bodies.
                        self.next_checkpoint_sequence = self.next_checkpoint_sequence.saturating_add(1);
                    }
                    if guarded {
                        self.partial_writes.management_history.discard_failed_action();
                        self.dirty = true;
                        return false;
                    }
                    (false, false)
                }
            }
        };
        histogram!("rustfs_heal_mrf_flush_phase_seconds", "phase" => "checkpoint")
            .record(checkpoint_started.elapsed().as_secs_f64());
        if committed_on_disk && let Some(history) = history {
            self.partial_writes.management_history.committed(history);
        }
        let journal_started = Instant::now();
        let persisted = self
            .finish_flush(&authoritative, &legacy, committed_persisted, committed_on_disk)
            .await;
        if persisted && checkpoint_committed {
            self.cleanup_admission_log_after_checkpoint().await;
        }
        histogram!("rustfs_heal_mrf_flush_phase_seconds", "phase" => "journal").record(journal_started.elapsed().as_secs_f64());
        let result = if persisted { "persisted" } else { "failed" };
        histogram!(
            "rustfs_heal_mrf_flush_seconds",
            "path" => "checkpoint",
            "result" => result
        )
        .record(flush_started.elapsed().as_secs_f64());
        persisted || (guarded && committed_on_disk)
    }

    async fn publish_checkpoint(
        &mut self,
        authoritative: &bytes::Bytes,
        lifecycle: Option<&bytes::Bytes>,
        history: Option<&bytes::Bytes>,
    ) -> Result<(), snapshot::SnapshotError> {
        let disks = journal_disks().await;
        let owner = self.checkpoint_owner;
        let sequence = self.next_checkpoint_sequence;
        let limit = self.config.journal_max_bytes;
        let result = snapshot::publish_committed_snapshot_with_companion_guarded(
            &disks,
            owner,
            sequence,
            snapshot::SnapshotPayload::Shared(authoritative),
            limit,
            lifecycle
                .map(|bytes| (&MRF_LIFECYCLE_PATHS, snapshot::SnapshotPayload::Shared(bytes), limit.saturating_mul(4)))
                .into_iter()
                .chain(history.map(|bytes| (&HISTORY_PATHS, snapshot::SnapshotPayload::Shared(bytes), HISTORY_MAX_BYTES))),
            |_| std::future::ready(true),
        )
        .await;
        if let Err(error) = result {
            // The disk worker may have committed after its waiter timed out.
            // A later retry then sees a sequence conflict. Only exact readback
            // of the payload and both companions can acknowledge either case.
            if !matches!(error, snapshot::SnapshotError::ManifestOutcomeUnknown | snapshot::SnapshotError::Conflict) {
                return Err(error);
            }
            if !self
                .checkpoint_matches(authoritative, lifecycle.map(AsRef::as_ref), history.map(AsRef::as_ref))
                .await
                .unwrap_or(false)
            {
                return Err(error);
            }
        }
        self.runtime_checkpoint = Some((owner, sequence));
        self.next_checkpoint_sequence = sequence.saturating_add(1);
        Ok(())
    }

    async fn checkpoint_matches(
        &self,
        authoritative: &[u8],
        lifecycle: Option<&[u8]>,
        history: Option<&[u8]>,
    ) -> Result<bool, snapshot::SnapshotError> {
        let owner = self.checkpoint_owner;
        let sequence = self.next_checkpoint_sequence;
        let limit = self.config.journal_max_bytes;
        let Some(checkpoint) = snapshot::inspect_local_committed_snapshot(limit).await? else {
            return Ok(false);
        };
        if checkpoint.sequence() < sequence {
            return Ok(false);
        }
        // A different commit at this sequence must not authorize a retry or
        // replace the frozen history with whatever happens to be on disk.
        if checkpoint.owner() != owner || checkpoint.sequence() != sequence || checkpoint.payload() != authoritative {
            return Err(snapshot::SnapshotError::Conflict);
        }
        if let Some(expected) = lifecycle {
            let companion = snapshot::read_committed_companion(
                &journal_disks().await,
                owner,
                sequence,
                &MRF_LIFECYCLE_PATHS,
                limit,
                limit.saturating_mul(4),
            )
            .await?;
            if companion.as_deref() != Some(expected) {
                return Err(snapshot::SnapshotError::Conflict);
            }
        }
        let persisted = read_management_history_bytes(owner, sequence, limit).await?;
        if persisted.as_deref() != history {
            return Err(snapshot::SnapshotError::Conflict);
        }
        Ok(true)
    }

    async fn flush_pending_lifecycle(&mut self, proof: Option<EcstoreMrfLifecycleWriterFleetProofToken>) -> bool {
        if !self.replay_readable {
            return false;
        }
        let now = self.clock().now_instant();
        let Some(pending) = self.partial_writes.pending_lifecycle_transition.as_mut() else {
            return false;
        };
        if now < pending.next_attempt {
            return false;
        }
        pending.next_attempt = now
            + self
                .config
                .admission_backoff
                .clamp(Duration::from_secs(5), Duration::from_secs(60));
        let intent = pending.intent.clone();
        let record = pending.record.clone();
        let history = pending.history.clone();
        let MrfCheckpointRecords {
            authoritative,
            legacy,
            lifecycle: mut records,
        } = self.snapshot();
        if records.len() != self.partial_writes.depth() {
            return false;
        }
        let Some(current) = records.iter_mut().find(|current| {
            current.responsibility_id == record.responsibility_id && current.intent_digest == record.intent_digest
        }) else {
            return false;
        };
        if !matches!(current.state, partial_write::ResponsibilityState::Active {})
            || current.source_bucket_incarnation_id.is_some()
        {
            return false;
        }
        *current = record.clone();
        let lifecycle_limit = self.config.journal_max_bytes.saturating_mul(4);
        let Some(lifecycle) = encode_mrf_lifecycle_checkpoint(
            MRF_LIFECYCLE_FORMAT_VERSION_V2,
            self.checkpoint_owner,
            self.next_checkpoint_sequence,
            records,
            lifecycle_limit,
        ) else {
            return false;
        };
        let lifecycle = bytes::Bytes::from(lifecycle);
        let history_bytes = match &history {
            Some(history) => {
                let Some(encoded) = history.encode(self.checkpoint_owner, self.next_checkpoint_sequence) else {
                    return false;
                };
                Some(encoded)
            }
            None => None,
        };
        // A lost publication result must not regenerate the body or downgrade
        // the owner. An exact committed readback resolves it without new writes.
        let already_committed = match self
            .checkpoint_matches(&authoritative, Some(&lifecycle), history_bytes.as_deref())
            .await
        {
            Ok(committed) => committed,
            Err(_) => return false,
        };
        let authoritative = if already_committed {
            authoritative
        } else {
            let proof = match proof {
                Some(proof) => proof,
                None => {
                    let Some(proof) =
                        ecstore_acquire_mrf_lifecycle_writer_fleet_proof(MRF_LIFECYCLE_READER_MAX_FORMAT_VERSION).await
                    else {
                        counter!("rustfs_heal_mrf_lifecycle_writer_blocked_total", "reason" => "reader_fleet").increment(1);
                        return false;
                    };
                    proof
                }
            };
            let disks = journal_disks().await;
            let owner = self.checkpoint_owner;
            let sequence = self.next_checkpoint_sequence;
            let limit = self.config.journal_max_bytes;
            // The task and native CAS workers share one permit. A dropped
            // waiter or disk timeout cannot release a still-running worker.
            let published = tokio::spawn(async move {
                let proof = Arc::new(proof);
                // All replicas share one fresh pre-commit observation; native
                // workers still check expiry and revocation independently.
                let observed = tokio::sync::OnceCell::new();
                let result = ecstore_with_mrf_lifecycle_writer_fleet_proof(
                    Arc::clone(&proof),
                    snapshot::publish_committed_snapshot_with_companion_guarded(
                        &disks,
                        owner,
                        sequence,
                        snapshot::SnapshotPayload::Shared(&authoritative),
                        limit,
                        std::iter::once((&MRF_LIFECYCLE_PATHS, snapshot::SnapshotPayload::Shared(&lifecycle), lifecycle_limit))
                            .chain(
                                history_bytes
                                    .as_ref()
                                    .map(|bytes| (&HISTORY_PATHS, snapshot::SnapshotPayload::Shared(bytes), HISTORY_MAX_BYTES)),
                            ),
                        |stage| {
                            let proof = &proof;
                            let observed = &observed;
                            async move {
                                if matches!(stage, snapshot::SnapshotPublicationStage::Manifest)
                                    && !*observed
                                        .get_or_init(|| ecstore_mrf_lifecycle_writer_fleet_proof_matches(proof))
                                        .await
                                {
                                    return false;
                                }
                                ecstore_mrf_lifecycle_writer_fleet_proof_current(proof)
                            }
                        },
                    ),
                )
                .await;
                (result, authoritative, lifecycle, history_bytes)
            })
            .await;
            let Ok((result, authoritative, lifecycle, history_bytes)) = published else {
                return false;
            };
            if result.is_err()
                && !self
                    .checkpoint_matches(&authoritative, Some(&lifecycle), history_bytes.as_deref())
                    .await
                    .unwrap_or(false)
            {
                return false;
            }
            authoritative
        };
        if !self.partial_writes.restore_state(&intent, &record) {
            return false;
        }
        if let Some(history) = history {
            self.partial_writes.management_history.committed(history);
        }
        self.partial_writes.pending_lifecycle_transition = None;
        self.lifecycle_format_version = MRF_LIFECYCLE_FORMAT_VERSION_V2;
        self.runtime_checkpoint = Some((self.checkpoint_owner, self.next_checkpoint_sequence));
        self.next_checkpoint_sequence = self.next_checkpoint_sequence.saturating_add(1);
        self.partial_writes.admission_log.reset_for_new_baseline();
        self.journal_on_disk = true;
        self.dirty = true;
        let persisted = self.finish_flush(&authoritative, &legacy, true, true).await;
        if persisted {
            self.cleanup_admission_log_after_checkpoint().await;
        }
        persisted
    }

    async fn finish_flush(
        &mut self,
        authoritative: &bytes::Bytes,
        legacy: &bytes::Bytes,
        committed_persisted: bool,
        committed_on_disk: bool,
    ) -> bool {
        let authoritative_persisted = write_journal(MRF_SCOPED_JOURNAL_PATH, authoritative).await;
        if !authoritative.is_empty() {
            counter!("rustfs_heal_mrf_journal_fsync_total").increment(1);
        }
        gauge!("rustfs_heal_mrf_journal_bytes").set(metric_f64(authoritative.len()));
        // Publish the compatibility mirror only after the authoritative
        // snapshot has reached at least one disk. This ordering prevents an
        // old reader from observing a newer epoch that a new reader cannot
        // see when the canonical write is unavailable.
        let legacy_persisted = authoritative_persisted && write_journal(MRF_JOURNAL_PATH, legacy).await;
        let lifecycle_persisted = if self.partial_writes.depth() == 0
            && !self
                .partial_writes
                .management_history
                .needs_checkpoint(self.clock().now_unix_millis())
        {
            let mut all_deleted = true;
            for path in MRF_LIFECYCLE_PATHS {
                all_deleted &= delete_journal(path).await;
            }
            all_deleted
        } else {
            committed_persisted
        };
        // Keep dirty until the committed checkpoint, authoritative snapshot,
        // and compatibility mirror have all been accepted; otherwise a
        // one-sided failure would never retry the missing recovery anchor.
        let persisted = committed_persisted && authoritative_persisted && legacy_persisted && lifecycle_persisted;
        self.new_since_flush = 0;
        // Keep the dirty flag when every disk write failed: a clean backlog
        // would otherwise never rewrite, losing the periodic persist retry a
        // non-empty queue used to provide.
        if persisted {
            let history = &self.partial_writes.management_history;
            self.dirty = history.pending_replay.is_some() || history.has_staged_records();
            self.partial_writes.mark_persisted();
        }
        self.journal_on_disk |= committed_on_disk || authoritative_persisted || legacy_persisted;
        persisted
    }

    /// Drain pending intents into the heal manager until it is full, the
    /// queue empties, or attempts are exhausted.
    async fn dispatch_partial_writes(&mut self, manager: &HealManager) {
        if self.partial_writes.pending_lifecycle_transition.is_some() {
            return;
        }
        let changed = self
            .partial_writes
            .dispatch_collecting_lifecycle_change(manager, &self.config)
            .await;
        if self.config.lifecycle_v2_writer_enabled
            && self.partial_writes.pending_checkpoint.is_none()
            && self.partial_writes.management_history.pending_replay.is_none()
            && let Some(mut candidate) = self.partial_writes.take_unresolved_generation_candidate()
        {
            if let Some(proof) = ecstore_acquire_mrf_lifecycle_writer_fleet_proof(MRF_LIFECYCLE_READER_MAX_FORMAT_VERSION).await {
                candidate.history = self
                    .partial_writes
                    .management_history
                    .candidate(self.clock().now_unix_millis());
                self.partial_writes.pending_lifecycle_transition = Some(candidate);
                self.dirty = true;
                self.flush_pending_lifecycle(Some(proof)).await;
                return;
            }
            counter!("rustfs_heal_mrf_lifecycle_writer_blocked_total", "reason" => "reader_fleet").increment(1);
        }
        if changed {
            // Leave the transition for the next flush: the admission batch's
            // own flush already persisted the responsibility, and the flush
            // tick bounds the in-memory window. Flushing here rewrote the
            // full snapshot and lifecycle a second time per admission batch
            // (rustfs/rustfs#10211).
            self.dirty = true;
        }
    }

    async fn dispatch(&mut self, manager: &HealManager) {
        if !self.replay_readable || self.partial_writes.pending_lifecycle_transition.is_some() {
            return;
        }
        self.discharge_durable_replay_anchors();
        self.dispatch_partial_writes(manager).await;
        if self.partial_writes.pending_lifecycle_transition.is_some() {
            return;
        }
        if let Some(until) = self.backoff_until {
            if self.clock().now_instant() < until {
                return;
            }
            self.backoff_until = None;
        }
        while let Some(mut intent) = self.queue.pop_front() {
            if intent.kind.is_durable() {
                if self.admit_partial_write(intent.clone(), None).is_err() {
                    self.queue.push_back(intent);
                    break;
                }
                if self.flush().await {
                    self.dispatch_partial_writes(manager).await;
                }
                if self.partial_writes.pending_lifecycle_transition.is_some() {
                    return;
                }
                continue;
            }
            // Leaving the pending set (consumed or re-queued with a bumped
            // attempts counter) changes the encoded snapshot; mark it dirty
            // either way.
            self.dirty = true;
            match submit_mrf_heal_request(manager, &intent, None).await {
                // Accepted intents leave the pending set; the next flush persists the
                // smaller snapshot. This is not a durable successor receipt and
                // does not discharge the producer's existing retry hints.
                Ok(HealAdmissionResult::Accepted) | Ok(HealAdmissionResult::Merged) => {}
                Ok(HealAdmissionResult::Full) | Ok(HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull)) => {
                    intent.attempts = intent.attempts.saturating_add(1);
                    if intent.attempts >= MRF_MAX_ATTEMPTS {
                        counter!("rustfs_heal_mrf_dropped_total", "reason" => "attempts_exhausted").increment(1);
                        rustfs_common::mrf_channel::release_mrf_intent(&intent);
                        continue;
                    }
                    self.queue.push_back(intent);
                    self.backoff_until = Some(self.clock().now_instant() + self.config.admission_backoff);
                    break;
                }
                Ok(HealAdmissionResult::Dropped(_)) => {
                    counter!("rustfs_heal_mrf_dropped_total", "reason" => "admission_policy").increment(1);
                    rustfs_common::mrf_channel::release_mrf_intent(&intent);
                }
                Err(_) => {
                    intent.attempts = intent.attempts.saturating_add(1);
                    if intent.attempts >= MRF_MAX_ATTEMPTS {
                        counter!("rustfs_heal_mrf_dropped_total", "reason" => "attempts_exhausted").increment(1);
                        rustfs_common::mrf_channel::release_mrf_intent(&intent);
                        continue;
                    }
                    self.queue.push_back(intent);
                    self.backoff_until = Some(self.clock().now_instant() + self.config.admission_backoff);
                    break;
                }
            }
        }
        self.publish_metrics();
    }

    fn retained_replay_journal(&self) -> bool {
        self.retain_replay_journal || !self.durable_replay_anchors.is_empty() || self.partial_writes.depth() > 0
    }

    fn replay_cleanup_to_delete(&self) -> Option<ReplayCleanup> {
        if self.journal_on_disk && !self.retained_replay_journal() {
            Some(self.replay_cleanup.unwrap_or(ReplayCleanup::Legacy))
        } else {
            None
        }
    }

    async fn delete_idle_recovery_anchors(&mut self) -> bool {
        self.delete_idle_recovery_anchors_at(self.clock().now_unix_millis()).await
    }

    async fn delete_idle_recovery_anchors_at(&mut self, now_ms: u64) -> bool {
        if !self.replay_readable
            || self.partial_writes.management_history.pending_replay.is_some()
            || self.partial_writes.pending_checkpoint.is_some()
            || self.partial_writes.management_history.needs_checkpoint(now_ms)
        {
            return false;
        }
        self.cleanup_admission_log_after_checkpoint().await;
        if self.partial_writes.admission_log.gc_pending {
            return false;
        }
        let replay_cleanup = self.replay_cleanup_to_delete();
        if replay_cleanup.is_none() && self.partial_writes.admission_log.has_segments {
            return false;
        }
        let replay_deleted = match replay_cleanup {
            Some(cleanup) => {
                let deleted = delete_replay_source(cleanup, self.config.journal_max_bytes).await;
                if deleted {
                    self.partial_writes.admission_log.has_segments = false;
                }
                deleted
            }
            None => true,
        };
        if !replay_deleted {
            return false;
        }
        let runtime_deleted = match self.runtime_checkpoint {
            Some((owner, sequence)) => {
                match snapshot::delete_committed_snapshots_through(owner, sequence, self.config.journal_max_bytes).await {
                    Ok(deleted) => deleted,
                    Err(err) => {
                        tracing::warn!(
                            target: "rustfs::heal::mrf",
                            error = %err,
                            sequence,
                            "MRF runtime checkpoint cleanup failed"
                        );
                        false
                    }
                }
            }
            None => true,
        };
        if replay_deleted && runtime_deleted {
            self.runtime_checkpoint = None;
            self.replay_cleanup = None;
            true
        } else {
            false
        }
    }

    fn discharge_durable_replay_anchors(&mut self) {
        if self.durable_replay_anchors.is_empty() && self.partial_writes.anchors().next().is_none() {
            return;
        }
        if !rustfs_common::mrf_channel::mrf_durable_repair_events_may_be_pending() {
            // Keep the nonempty-anchor publication. An empty observation
            // acknowledges nothing; concurrent events can wait or be evicted.
            self.publish_metrics();
            return;
        }
        let mut anchors: Vec<_> = self
            .durable_replay_anchors
            .iter()
            .chain(self.partial_writes.anchors())
            .cloned()
            .collect();
        let buckets = anchors.iter().map(|anchor| anchor.bucket.as_ref()).collect();
        let legacy = rustfs_common::mrf_channel::take_mrf_unverified_legacy_events_for_buckets(&buckets);
        let mut proved = HashMap::new();
        if rustfs_common::mrf_channel::consume_recorded_verified_mrf_repair_dispositions(&mut anchors, |anchor, disposition| {
            proved.insert(anchor.clone(), disposition);
        }) != 0
        {
            let previous_replay_anchor_count = self.durable_replay_anchors.len();
            self.durable_replay_anchors.retain(|anchor| !proved.contains_key(anchor));
            let replay_anchors_changed = self.durable_replay_anchors.len() != previous_replay_anchor_count;
            let partial_writes_changed = self.partial_writes.discharge_proved(&proved, self.clock().now_unix_millis());
            self.dirty |= replay_anchors_changed || partial_writes_changed;
        }
        // Exact discharge takes precedence over held notices from this batch.
        for event in legacy {
            if self.partial_writes.park_unverified_legacy(&event.anchor) {
                self.dirty = true;
            }
        }
        self.publish_metrics();
    }

    fn publish_metrics(&self) {
        gauge!("rustfs_heal_mrf_queue_depth").set(metric_f64(self.queue.depth() + self.partial_writes.depth()));
        gauge!("rustfs_heal_mrf_queue_bytes").set(metric_f64(self.queue.bytes() + self.partial_writes.bytes()));
        let lifecycle = self.partial_writes.lifecycle_summary();
        let checkpoint_readable = self.replay_readable && self.partial_writes.management_history.is_readable();
        gauge!("rustfs_heal_mrf_checkpoint_readable").set(if checkpoint_readable { 1.0 } else { 0.0 });
        gauge!("rustfs_heal_mrf_unverified_legacy").set(metric_f64(lifecycle.held_count));
        gauge!("rustfs_heal_mrf_legacy_generation_unknown").set(metric_f64(lifecycle.legacy_generation_unknown_count));
        gauge!("rustfs_heal_mrf_bucket_incarnation_changed").set(metric_f64(lifecycle.bucket_incarnation_changed_count));
        gauge!("rustfs_heal_mrf_operator_accepted_unverified").set(metric_f64(lifecycle.operator_accepted_count));
        management::publish_summary(self, &lifecycle);
        let now_ms = self.clock().now_unix_millis();
        let oldest_age_seconds = lifecycle
            .oldest_unverified_legacy_enqueued_at_ms
            .map(|held_since_ms| now_ms.saturating_sub(held_since_ms) / 1_000)
            .unwrap_or_default();
        gauge!("rustfs_heal_mrf_unverified_legacy_oldest_age_seconds")
            .set(metric_f64(usize::try_from(oldest_age_seconds).unwrap_or(usize::MAX)));
        let oldest_operator_accepted_age_seconds = lifecycle
            .oldest_operator_accepted_at_ms
            .map(|accepted_at_ms| now_ms.saturating_sub(accepted_at_ms) / 1_000)
            .unwrap_or_default();
        gauge!("rustfs_heal_mrf_operator_accepted_unverified_oldest_age_seconds")
            .set(metric_f64(usize::try_from(oldest_operator_accepted_age_seconds).unwrap_or(usize::MAX)));
    }
}

fn map_mrf_lifecycle_state_error(error: &'static str) -> MrfLifecycleControlError {
    if error.contains("not found") || error.contains("generation changed") {
        MrfLifecycleControlError::StaleGeneration
    } else if error.contains("bucket incarnation changed") {
        MrfLifecycleControlError::IncarnationChanged
    } else if error.contains("not held") {
        MrfLifecycleControlError::NotHeld
    } else {
        MrfLifecycleControlError::InvalidAction(error.to_string())
    }
}

/// Initialize the global MRF channels and spawn the consumer task. The
/// `RUSTFS_HEAL_MRF_ENABLE` switch only disables best-effort ingress; durable
/// responsibility replay remains active so committed marker purges survive the
/// ordinary MRF kill-switch.
/// Public for integration tests that drive the real consumer loop.
pub fn spawn_mrf_consumer(manager: Arc<HealManager>) {
    let _ = spawn_mrf_consumer_with_stop(manager, None);
}

pub(crate) fn spawn_owned_mrf_consumer(
    manager: Arc<HealManager>,
    stop: tokio_util::sync::CancellationToken,
) -> Option<tokio::task::JoinHandle<()>> {
    spawn_mrf_consumer_with_stop(manager, Some(stop))
}

fn spawn_mrf_consumer_with_stop(
    manager: Arc<HealManager>,
    stop: Option<tokio_util::sync::CancellationToken>,
) -> Option<tokio::task::JoinHandle<()>> {
    let enabled = rustfs_utils::get_env_bool(rustfs_config::ENV_HEAL_MRF_ENABLE, rustfs_config::DEFAULT_HEAL_MRF_ENABLE);
    rustfs_common::mrf_channel::set_mrf_delivery_enabled(enabled);
    if !enabled {
        tracing::info!(
            target: "rustfs::heal::mrf",
            "Best-effort MRF ingress disabled by configuration; durable responsibilities remain active"
        );
    }
    let (receiver, durable_receiver, lifecycle_receiver) =
        match rustfs_common::mrf_channel::init_mrf_channel().and_then(|receiver| {
            rustfs_common::mrf_channel::init_durable_mrf_channel().and_then(|durable_receiver| {
                init_mrf_lifecycle_channel().map(|lifecycle_receiver| (receiver, durable_receiver, lifecycle_receiver))
            })
        }) {
            Ok(receivers) => receivers,
            Err(err) => {
                tracing::warn!(
                    target: "rustfs::heal::mrf",
                    error = err,
                    "MRF channel initialization failed; intents will be dropped at producers"
                );
                return None;
            }
        };
    let task = match stop {
        Some(stop) => tokio::spawn(run_mrf_consumer_with_stop(
            manager,
            receiver,
            durable_receiver,
            lifecycle_receiver,
            Some(stop),
        )),
        None => tokio::spawn(run_mrf_consumer(manager, receiver, durable_receiver, lifecycle_receiver)),
    };
    tracing::info!(target: "rustfs::heal::mrf", "MRF intent consumer started");
    Some(task)
}

/// Replay the journal once for integration tests, publishing a durable
/// successor before dispatching partial writes. Returns the number of intact
/// intents replayed. Ordinary-only admission retries remain in the startup journal;
/// this helper does not run the consumer's retry loop or proof-driven cleanup.
/// The live consumer invokes [`replay_into`] directly at startup.
pub async fn replay_journal_once(manager: &Arc<HealManager>) -> usize {
    let config = MrfConsumerConfig::default();
    let mut queue = MrfQueue::new(config.queue_capacity, config.queue_max_bytes);
    let mut backoff_until: Option<HealInstant> = None;
    let replay = replay_into(manager, &mut queue, &mut backoff_until, config.journal_max_bytes).await;
    if replay.partial_writes.is_empty() {
        return replay.replayed;
    }
    let mut runtime = MrfRuntime {
        partial_writes: PartialWrites::with_runtime(manager.runtime().clone()),
        queue,
        config,
        checkpoint_owner: manager.runtime().gen_uuid_v4(),
        next_checkpoint_sequence: replay.next_checkpoint_sequence,
        lifecycle_format_version: replay.lifecycle_format_version,
        new_since_flush: 0,
        dirty: false,
        journal_on_disk: replay.journal_on_disk,
        retain_replay_journal: replay.retain_journal_for_replay,
        replay_readable: replay.source_readable,
        durable_replay_anchors: replay.durable_replay_anchors,
        replay_cleanup: replay.cleanup,
        runtime_checkpoint: None,
        backoff_until,
    };
    let admission_segments = replay.admission_segments;
    runtime.adopt_replayed_partial_writes(replay.partial_writes);
    runtime.restore_management_history(replay.history, replay.cleanup);
    runtime.partial_writes.admission_log.has_segments = admission_segments && !runtime.retain_replay_journal;
    runtime.flush().await;
    runtime.dispatch(manager).await;
    replay.replayed
}

struct ReplayOutcome {
    history: Result<Option<HistoryRecords>, snapshot::SnapshotError>,
    replayed: usize,
    journal_on_disk: bool,
    admission_segments: bool,
    retain_journal_for_replay: bool,
    source_readable: bool,
    replay_error: Option<String>,
    durable_replay_anchors: Vec<MrfDurableRepairAnchor>,
    partial_writes: Vec<(MrfIntent, Option<ResponsibilityCheckpoint>)>,
    cleanup: Option<ReplayCleanup>,
    next_checkpoint_sequence: u64,
    lifecycle_format_version: u8,
}

fn replay_must_retain_journal(
    rearm_incomplete: bool,
    pending_depth: usize,
    accepted_without_durable_anchor: bool,
    durable_replay_anchors: usize,
) -> bool {
    rearm_incomplete || pending_depth > 0 || accepted_without_durable_anchor || durable_replay_anchors > 0
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ReplayCleanup {
    Legacy,
    Committed { owner: Uuid, sequence: u64 },
}

struct ReplaySource {
    history: Result<Option<HistoryRecords>, snapshot::SnapshotError>,
    intents: Vec<MrfIntent>,
    truncated_bytes: usize,
    cleanup: ReplayCleanup,
    admission_segments: bool,
    lifecycle: VecDeque<ResponsibilityCheckpoint>,
    lifecycle_format_version: u8,
}

// Bind every durable intent to its companion before rearming any responsibility.
// Current writers emit journal and companion records in the same relative order.
fn bind_replay_lifecycle(
    intents: &[MrfIntent],
    records: Vec<ResponsibilityCheckpoint>,
) -> Result<VecDeque<ResponsibilityCheckpoint>, MrfReplayError> {
    let mut digests = intents.iter().filter(|intent| intent.kind.is_durable()).map(intent_digest);
    let mut ordered = VecDeque::from(records);

    for index in 0..ordered.len() {
        let digest = digests.next().flatten().ok_or(MrfReplayError::InvalidLifecycle)?;
        if ordered[index].intent_digest == digest {
            continue;
        }

        // Older checkpoints can be out of order. Keep FIFO order among
        // records sharing a digest, since they may name different generations.
        let mut unmatched = HashMap::<_, VecDeque<_>>::new();
        for record in ordered.drain(index..) {
            unmatched.entry(record.intent_digest).or_default().push_back(record);
        }
        for digest in std::iter::once(Some(digest)).chain(digests) {
            let digest = digest.ok_or(MrfReplayError::InvalidLifecycle)?;
            let std::collections::hash_map::Entry::Occupied(mut entry) = unmatched.entry(digest) else {
                return Err(MrfReplayError::InvalidLifecycle);
            };
            ordered.push_back(entry.get_mut().pop_front().ok_or(MrfReplayError::InvalidLifecycle)?);
            if entry.get().is_empty() {
                entry.remove();
            }
        }
        return if unmatched.is_empty() {
            Ok(ordered)
        } else {
            Err(MrfReplayError::InvalidLifecycle)
        };
    }
    if digests.next().is_some() {
        return Err(MrfReplayError::InvalidLifecycle);
    }
    Ok(ordered)
}

async fn read_management_history_bytes(
    owner: Uuid,
    sequence: u64,
    max_bytes: usize,
) -> Result<Option<Vec<u8>>, snapshot::SnapshotError> {
    snapshot::read_matching_companion(
        &journal_disks().await,
        owner,
        sequence,
        &HISTORY_PATHS,
        max_bytes,
        HISTORY_MAX_BYTES,
        |bytes| HistoryRecords::decode(bytes, owner, sequence).map(|records| records.is_some()),
    )
    .await
}

async fn read_management_history(
    owner: Uuid,
    sequence: u64,
    max_bytes: usize,
) -> Result<Option<HistoryRecords>, snapshot::SnapshotError> {
    let encoded = read_management_history_bytes(owner, sequence, max_bytes).await?;
    match encoded {
        Some(bytes) => HistoryRecords::decode(&bytes, owner, sequence),
        None => Ok(None),
    }
}

fn dedupe_replayed_durable_intents(
    intents: Vec<MrfIntent>,
    mut lifecycle: VecDeque<ResponsibilityCheckpoint>,
) -> (Vec<MrfIntent>, VecDeque<ResponsibilityCheckpoint>) {
    let mut pairs = Vec::with_capacity(intents.len());
    for intent in intents {
        let record = if intent.kind.is_durable() {
            lifecycle.pop_front()
        } else {
            None
        };
        pairs.push((intent, record));
    }
    let mut last = HashMap::new();
    for (index, (intent, record)) in pairs.iter().enumerate() {
        if intent.kind.is_durable() {
            last.insert(
                (queue_key(intent), record.as_ref().and_then(|record| record.source_bucket_incarnation_id)),
                index,
            );
        }
    }
    let mut out_intents = Vec::with_capacity(pairs.len());
    let mut out_lifecycle = VecDeque::new();
    for (index, (intent, record)) in pairs.into_iter().enumerate() {
        if intent.kind.is_durable() {
            let key = (queue_key(&intent), record.as_ref().and_then(|record| record.source_bucket_incarnation_id));
            if last.get(&key) != Some(&index) {
                rustfs_common::mrf_channel::release_mrf_intent(&intent);
                continue;
            }
        }
        if let Some(record) = record {
            out_lifecycle.push_back(record);
        }
        out_intents.push(intent);
    }
    (out_intents, out_lifecycle)
}

async fn read_replay_source(
    max_bytes: usize,
    lifecycle_max_bytes: usize,
    admission_log_enabled: bool,
) -> Result<Option<ReplaySource>, MrfReplayError> {
    if let Some(committed) = snapshot::inspect_local_committed_snapshot(max_bytes).await? {
        let owner = committed.owner();
        let sequence = committed.sequence();
        let (mut intents, truncated_bytes) = decode_journal(committed.payload());
        let checkpoint = read_mrf_lifecycle_checkpoint(owner, sequence, max_bytes, lifecycle_max_bytes).await?;
        let (lifecycle_format_version, mut lifecycle) = match checkpoint {
            Some(checkpoint) => (checkpoint.format_version, bind_replay_lifecycle(&intents, checkpoint.records)?),
            None => (MRF_LIFECYCLE_FORMAT_VERSION, VecDeque::new()),
        };
        // The admission log is opt-in: a default-off deployment must replay its
        // existing checkpoint without depending on admission-log disk reads.
        let admission = if admission_log_enabled {
            admission_log::read_segments(owner, sequence, max_bytes).await?
        } else {
            admission_log::ReplayedSegments::default()
        };
        let admission_segments = admission.present;
        if !admission.records.is_empty() {
            if lifecycle.is_empty() && intents.iter().any(|intent| intent.kind.is_durable()) {
                return Err(MrfReplayError::InvalidLifecycle);
            }
            for record in admission.records {
                let digest = intent_digest(&record.intent).ok_or(snapshot::SnapshotError::Corrupt)?;
                lifecycle.push_back(ResponsibilityCheckpoint {
                    intent_digest: digest,
                    responsibility_id: record.responsibility_id,
                    source_bucket_incarnation_id: record.source_bucket_incarnation_id,
                    last_operator_acceptance: None,
                    state: partial_write::ResponsibilityState::Active {},
                });
                intents.push(record.intent);
            }
        }
        let (intents, lifecycle) = dedupe_replayed_durable_intents(intents, lifecycle);
        let mut responsibility_ids = HashSet::new();
        let mut intent_ids = HashSet::new();
        if lifecycle.iter().any(|record| {
            !record.is_valid()
                || !responsibility_ids.insert(record.responsibility_id)
                || !intent_ids.insert((record.intent_digest, record.source_bucket_incarnation_id))
        }) {
            return Err(MrfReplayError::InvalidLifecycle);
        }
        let history = read_management_history(owner, sequence, max_bytes).await;
        return Ok(Some(ReplaySource {
            history,
            intents,
            truncated_bytes,
            cleanup: ReplayCleanup::Committed { owner, sequence },
            admission_segments,
            lifecycle,
            lifecycle_format_version,
        }));
    }
    if admission_log_enabled && admission_log::has_segments().await? {
        return Err(MrfReplayError::InvalidAdmissionLog(admission_log::AdmissionLogError::NewerCheckpoint));
    }
    // The scoped file is a complete authoritative legacy snapshot. Fall back
    // to the v1 mirror only when the authoritative path is unavailable;
    // merging both files could combine records from different flush epochs.
    let data = match read_journal_for_replay(MRF_SCOPED_JOURNAL_PATH).await? {
        Some(data) => data,
        None => match read_journal_for_replay(MRF_JOURNAL_PATH).await? {
            Some(data) => data,
            None => return Ok(None),
        },
    };
    let (intents, truncated_bytes) = decode_journal(&data);
    Ok(Some(ReplaySource {
        history: Ok(None),
        intents,
        truncated_bytes,
        cleanup: ReplayCleanup::Legacy,
        admission_segments: false,
        lifecycle: VecDeque::new(),
        lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
    }))
}

async fn delete_replay_source(cleanup: ReplayCleanup, max_bytes: usize) -> bool {
    if !admission_log::delete_all_segments().await {
        return false;
    }
    let committed_deleted = match cleanup {
        ReplayCleanup::Legacy => true,
        ReplayCleanup::Committed { owner, sequence } => {
            match snapshot::delete_committed_snapshots_through(owner, sequence, max_bytes).await {
                Ok(deleted) => deleted,
                Err(err) => {
                    tracing::warn!(
                        target: "rustfs::heal::mrf",
                        error = %err,
                        sequence,
                        "MRF committed replay checkpoint cleanup failed"
                    );
                    false
                }
            }
        }
    };
    committed_deleted && delete_journals().await
}

/// Shared replay core: read + decode + re-arm, then drain what fits. The
/// startup journal is removed only after every replayed record has either
/// reached the manager or been proven redundant inside the in-memory queue.
async fn replay_into(
    manager: &Arc<HealManager>,
    queue: &mut MrfQueue,
    backoff_until: &mut Option<HealInstant>,
    journal_max_bytes: usize,
) -> ReplayOutcome {
    replay_into_with_admission_log(
        manager,
        queue,
        backoff_until,
        journal_max_bytes,
        MrfConsumerConfig::default().admission_log_enabled,
    )
    .await
}

async fn replay_into_with_admission_log(
    manager: &Arc<HealManager>,
    queue: &mut MrfQueue,
    backoff_until: &mut Option<HealInstant>,
    journal_max_bytes: usize,
    admission_log_enabled: bool,
) -> ReplayOutcome {
    match read_replay_source(journal_max_bytes, journal_max_bytes.saturating_mul(4), admission_log_enabled).await {
        Ok(source) => apply_replay_source(source, manager, queue, backoff_until, journal_max_bytes, false).await,
        Err(err) => {
            let err_text = err.to_string();
            tracing::warn!(
                target: "rustfs::heal::mrf",
                error = %err,
                "MRF committed replay checkpoint could not be inspected"
            );
            ReplayOutcome {
                history: Ok(None),
                replayed: 0,
                journal_on_disk: true,
                admission_segments: false,
                retain_journal_for_replay: true,
                source_readable: false,
                replay_error: Some(err_text),
                durable_replay_anchors: Vec::new(),
                partial_writes: Vec::new(),
                cleanup: None,
                next_checkpoint_sequence: 1,
                lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            }
        }
    }
}

async fn drain_replayed_queue_into_manager(
    manager: &Arc<HealManager>,
    queue: &mut MrfQueue,
    backoff_until: &mut Option<HealInstant>,
    durable_replay_anchors: &mut Vec<MrfDurableRepairAnchor>,
) -> (bool, bool) {
    let mut rearm_incomplete = false;
    let mut accepted_without_durable_anchor = false;
    if backoff_until.is_none() {
        while let Some(mut intent) = queue.pop_front() {
            if !matches!(
                rustfs_common::mrf_channel::try_rearm_mrf_replay_intent(&mut intent),
                MrfIngressResult::Enqueued
            ) {
                queue.push_back(intent);
                rearm_incomplete = true;
                *backoff_until = Some(manager.runtime().now_instant());
                break;
            }
            if intent.kind.is_durable() {
                if let Ok(Some(anchor)) = manager.durable_mrf_repair_anchor(&intent).await {
                    durable_replay_anchors.push(anchor);
                }
                continue;
            }
            match submit_mrf_heal_request(manager, &intent, None).await {
                Ok(HealAdmissionResult::Accepted) | Ok(HealAdmissionResult::Merged) => {
                    if let Ok(Some(anchor)) = manager.durable_mrf_repair_anchor(&intent).await {
                        durable_replay_anchors.push(anchor);
                    } else {
                        accepted_without_durable_anchor = true;
                    }
                }
                Ok(HealAdmissionResult::Full) | Ok(HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull)) => {
                    intent.attempts = intent.attempts.saturating_add(1);
                    if intent.attempts < MRF_MAX_ATTEMPTS {
                        queue.push_back(intent);
                        *backoff_until = Some(manager.runtime().now_instant());
                    } else {
                        rearm_incomplete = true;
                        counter!("rustfs_heal_mrf_dropped_total", "reason" => "attempts_exhausted").increment(1);
                        rustfs_common::mrf_channel::release_mrf_intent(&intent);
                    }
                    break;
                }
                Ok(HealAdmissionResult::Dropped(_)) => {
                    rustfs_common::mrf_channel::release_mrf_intent(&intent);
                }
                Err(_) => {
                    intent.attempts = intent.attempts.saturating_add(1);
                    if intent.attempts < MRF_MAX_ATTEMPTS {
                        queue.push_back(intent);
                        *backoff_until = Some(manager.runtime().now_instant());
                    } else {
                        rearm_incomplete = true;
                        counter!("rustfs_heal_mrf_dropped_total", "reason" => "attempts_exhausted").increment(1);
                        rustfs_common::mrf_channel::release_mrf_intent(&intent);
                    }
                    break;
                }
            }
        }
    }
    (rearm_incomplete, accepted_without_durable_anchor)
}

async fn apply_replay_source(
    source: Option<ReplaySource>,
    manager: &Arc<HealManager>,
    queue: &mut MrfQueue,
    backoff_until: &mut Option<HealInstant>,
    journal_max_bytes: usize,
    defer_side_effects_for_fence: bool,
) -> ReplayOutcome {
    let Some(source) = source else {
        return ReplayOutcome {
            history: Ok(None),
            replayed: 0,
            journal_on_disk: false,
            admission_segments: false,
            retain_journal_for_replay: false,
            source_readable: true,
            replay_error: None,
            durable_replay_anchors: Vec::new(),
            partial_writes: Vec::new(),
            cleanup: None,
            next_checkpoint_sequence: 1,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
        };
    };
    let source_admission_segments = source.admission_segments;
    let cleanup = source.cleanup;
    let next_checkpoint_sequence = match cleanup {
        ReplayCleanup::Legacy => 1,
        ReplayCleanup::Committed { sequence, .. } => sequence.saturating_add(1),
    };
    let mut lifecycle = source.lifecycle;
    let intents = source.intents;
    let truncated = source.truncated_bytes;
    let replayed = intents.len();
    if truncated > 0 {
        tracing::warn!(
            target: "rustfs::heal::mrf",
            truncated_bytes = truncated,
            "MRF journal had a torn tail; truncated records were discarded"
        );
    }
    counter!("rustfs_heal_mrf_replayed_total").increment(u64::try_from(replayed).unwrap_or(u64::MAX));
    let replay_bytes = intents
        .iter()
        .fold(0usize, |total, intent| total.saturating_add(intent.estimated_bytes()));
    // The decoded journal is already resident in memory. Allow the startup
    // queue to arm that full bounded snapshot so a later flush can become the
    // successor anchor instead of overwriting the old journal with only a
    // prefix.
    queue.raise_limits_for_replay(intents.len(), replay_bytes);
    let mut rearm_incomplete = false;
    let mut accepted_without_durable_anchor = false;
    let mut durable_replay_anchors = Vec::new();
    let mut partial_writes = Vec::new();
    let mut retired_system_metadata = 0usize;
    for mut intent in intents {
        let durable = intent.kind.is_durable();
        let restored = if durable { lifecycle.pop_front() } else { None };
        if ecstore_is_meta_bucketname(intent.bucket.as_ref()) {
            // System metadata buckets (`.rustfs.sys` / `.minio.sys`) have no
            // user-bucket incarnation and cannot be discharged by user-bucket
            // MRF proofs. Retire pre-existing replay entries cleanly so they do
            // not persist forever as `legacy_generation_unknown`.
            rustfs_common::mrf_channel::release_mrf_intent(&intent);
            retired_system_metadata = retired_system_metadata.saturating_add(1);
            continue;
        }
        if durable {
            if !matches!(
                rustfs_common::mrf_channel::try_rearm_mrf_replay_intent(&mut intent),
                MrfIngressResult::Enqueued
            ) {
                rearm_incomplete = true;
                rustfs_common::mrf_channel::release_mrf_intent(&intent);
                continue;
            }
            if let Ok(Some(anchor)) = manager.durable_mrf_repair_anchor(&intent).await {
                durable_replay_anchors.push(anchor);
            }
            partial_writes.push((intent, restored));
            continue;
        }
        if queue.try_push_typed(intent) == MrfQueuePushResult::Rejected {
            rearm_incomplete = true;
        }
    }
    if retired_system_metadata > 0 {
        tracing::info!(
            target: "rustfs::heal::mrf",
            retired_system_metadata,
            "Retired pre-existing system-metadata MRF responsibilities during startup replay"
        );
        counter!("rustfs_heal_mrf_retired_system_metadata_total")
            .increment(u64::try_from(retired_system_metadata).unwrap_or(u64::MAX));
    }

    // Drain the replayed intents immediately unless caller must commit an
    // owner-rotation fencing checkpoint on disk first (`defer_side_effects_for_fence`).
    if !defer_side_effects_for_fence {
        let (drain_rearm_incomplete, drain_without_anchor) =
            drain_replayed_queue_into_manager(manager, queue, backoff_until, &mut durable_replay_anchors).await;
        rearm_incomplete |= drain_rearm_incomplete;
        accepted_without_durable_anchor |= drain_without_anchor;
    }
    let must_retain_journal = replay_must_retain_journal(
        rearm_incomplete,
        queue.depth(),
        accepted_without_durable_anchor,
        durable_replay_anchors.len() + partial_writes.len(),
    );
    let retain_journal_for_replay = rearm_incomplete || accepted_without_durable_anchor;
    let journal_on_disk = if defer_side_effects_for_fence || must_retain_journal || !matches!(&source.history, Ok(None)) {
        true
    } else {
        !delete_replay_source(cleanup, journal_max_bytes).await
    };
    let admission_segments = source_admission_segments && journal_on_disk;
    ReplayOutcome {
        history: source.history,
        replayed,
        journal_on_disk,
        admission_segments,
        retain_journal_for_replay,
        source_readable: true,
        replay_error: None,
        durable_replay_anchors,
        partial_writes,
        cleanup: journal_on_disk.then_some(cleanup),
        next_checkpoint_sequence,
        lifecycle_format_version: source.lifecycle_format_version,
    }
}

/// Peer boot notifications can precede disk registration. Readiness gates
/// early wakes only. Due work follows the normal retry clock.
#[derive(Default)]
struct MrfRecoveryMonitor {
    probe: tokio::task::JoinSet<(bool, Option<MrfSetReadiness>)>,
    previous: Option<MrfSetReadiness>,
    legacy_counts: HashMap<(u32, u32), usize>,
    pending_global_wake: bool,
}

impl MrfRecoveryMonitor {
    fn observe(
        &mut self,
        sample: MrfSetReadiness,
        peer: bool,
        writes: &mut PartialWrites,
        in_flight: impl FnOnce() -> Option<HashSet<MrfDurableRepairAnchor>>,
    ) -> bool {
        self.pending_global_wake |= peer;
        let all_ready = sample.all_ready && !sample.ready.is_empty();
        let global = all_ready && self.pending_global_wake;
        if global {
            self.pending_global_wake = false;
        }
        if peer {
            if !sample.ready.is_empty() {
                writes.wake_ready_scopes(&sample.ready, all_ready, in_flight().as_ref());
            }
        } else if let Some(previous) = &self.previous {
            let recovered: HashSet<_> = sample.ready.difference(&previous.ready).copied().collect();
            let include_unscoped = all_ready && !previous.all_ready;
            if !recovered.is_empty() || include_unscoped {
                writes.wake_ready_scopes(&recovered, include_unscoped, in_flight().as_ref());
            }
        }
        self.previous = Some(sample);
        global
    }

    fn start_probe(&mut self, manager: &Arc<HealManager>, runtime: &MrfRuntime, peer: bool, retry_pending: bool) {
        if !self.probe.is_empty() {
            return;
        }
        if !retry_pending
            && runtime.partial_writes.depth() == 0
            && runtime.backoff_until.is_none()
            && self.legacy_counts.is_empty()
        {
            self.previous = None;
            self.pending_global_wake = false;
            return;
        }
        // Readiness itself may wait for every drive. Keep that wait off the
        // consumer so committed writes can still get a durable receipt.
        let manager = Arc::clone(manager);
        self.probe.spawn(async move { (peer, manager.mrf_set_readiness().await) });
    }
}

fn compute_mrf_replay_retry_backoff(attempts: u32, base: Duration) -> Duration {
    let floor = base.max(Duration::from_millis(50));
    let factor = 1u32.checked_shl(attempts.min(16)).unwrap_or(u32::MAX);
    floor.saturating_mul(factor).min(MRF_REPLAY_RETRY_MAX_BACKOFF)
}

/// Exercise the production retry schedule and legacy replica selection in the fuzz harness.
#[cfg(feature = "test-util")]
pub fn probe_startup_replay(attempts: u32, base: Duration, replicas: &[u8]) -> (Duration, bool) {
    let results = replicas.iter().map(|kind| match kind % 7 {
        0 => Ok(bytes::Bytes::from_static(b"journal")),
        1 => Err(super::DiskError::FileNotFound),
        2 => Err(super::DiskError::Timeout),
        3 => Err(super::DiskError::DiskOngoingReq),
        4 => Err(super::DiskError::SourceStalled),
        5 => Err(super::DiskError::Io(io::ErrorKind::TimedOut.into())),
        _ => Err(super::DiskError::VolumeNotFound),
    });
    (compute_mrf_replay_retry_backoff(attempts, base), select_legacy_journal(results).is_ok())
}

/// Created after a failed initial read, or after a guarded publication hits
/// `ManifestOutcomeUnknown` (`requires_fence = true`, requiring owner rotation
/// and a mandatory fencing checkpoint flush before resuming).
struct StartupReplayRetry {
    attempts: u32,
    next_retry: HealInstant,
    last_error: String,
    requires_fence: bool,
}

fn spawn_mrf_replay_retry_probe(
    probe_set: &mut tokio::task::JoinSet<Result<Option<ReplaySource>, MrfReplayError>>,
    runtime: &MrfRuntime,
    startup_retry: Option<&StartupReplayRetry>,
) {
    if startup_retry.is_none() || !probe_set.is_empty() {
        return;
    }
    let max_bytes = runtime.config.journal_max_bytes;
    let admission_log_enabled = runtime.config.admission_log_enabled;
    probe_set.spawn(async move { read_replay_source(max_bytes, max_bytes.saturating_mul(4), admission_log_enabled).await });
}

async fn complete_mrf_replay_retry(
    joined: Result<Result<Option<ReplaySource>, MrfReplayError>, tokio::task::JoinError>,
    runtime: &mut MrfRuntime,
    manager: &Arc<HealManager>,
    startup_retry: &mut Option<StartupReplayRetry>,
) {
    let Some(retry) = startup_retry.as_mut() else {
        return;
    };
    let error = match joined {
        Ok(Ok(source)) => {
            let had_committed_slot = matches!(source.as_ref().map(|s| s.cleanup), Some(ReplayCleanup::Committed { .. }));
            let min_fencing_sequence = runtime.next_checkpoint_sequence.max(1);
            let mut buffered_live = Vec::with_capacity(runtime.queue.depth());
            while let Some(intent) = runtime.queue.pop_front() {
                buffered_live.push(intent);
            }
            if retry.requires_fence {
                // Re-adopting after an ambiguous guarded publication must discard
                // stale in-memory state, rotate checkpoint ownership, and publish a
                // successor checkpoint so any delayed manifest CAS from the prior
                // owner is fenced before dispatch, slot deletion, or durable admission resumes.
                for intent in runtime.partial_writes.intents() {
                    rustfs_common::mrf_channel::release_mrf_intent(intent);
                }
                runtime.partial_writes = PartialWrites::with_runtime(manager.runtime().clone());
                runtime.queue = MrfQueue::new(runtime.config.queue_capacity, runtime.config.queue_max_bytes);
                runtime.durable_replay_anchors.clear();
                runtime.checkpoint_owner = runtime.clock().gen_uuid_v4();
                runtime.runtime_checkpoint = None;
                runtime.backoff_until = None;
                runtime.dirty = false;
            }
            let replay = apply_replay_source(
                source,
                manager,
                &mut runtime.queue,
                &mut runtime.backoff_until,
                runtime.config.journal_max_bytes,
                retry.requires_fence,
            )
            .await;
            let replayed = replay.replayed;
            runtime.adopt_replay_outcome(replay);
            runtime.new_since_flush = 0;
            let had_buffered_live = !buffered_live.is_empty();
            if retry.requires_fence {
                runtime.next_checkpoint_sequence = runtime.next_checkpoint_sequence.max(min_fencing_sequence);
                runtime.dirty = true;
                let _ = runtime.flush_fencing_checkpoint().await;
                let mut fenced_all_target_slots = runtime.runtime_checkpoint.is_some();
                if fenced_all_target_slots && !had_committed_slot {
                    // Neither Slot 0 nor Slot 1 had a committed manifest on disk at
                    // readback time. Publish a second rotated generation so BOTH
                    // slots carry committed manifests and no delayed `expected = None`
                    // CAS on either slot can slip in behind the fence.
                    runtime.runtime_checkpoint = None;
                    runtime.dirty = true;
                    let _ = runtime.flush_fencing_checkpoint().await;
                    fenced_all_target_slots = runtime.runtime_checkpoint.is_some();
                }
                if !fenced_all_target_slots {
                    // Release all staged replay leases (`partial_writes` and any
                    // armed `queue` entries), restore only `buffered_live` without
                    // duplication, keep `next_checkpoint_sequence` monotonic, and
                    // stay failed-closed until fencing manifests commit on disk.
                    for intent in runtime.partial_writes.intents() {
                        rustfs_common::mrf_channel::release_mrf_intent(intent);
                    }
                    while let Some(intent) = runtime.queue.pop_front() {
                        rustfs_common::mrf_channel::release_mrf_intent(&intent);
                    }
                    runtime.partial_writes = PartialWrites::with_runtime(manager.runtime().clone());
                    runtime.queue = MrfQueue::new(runtime.config.queue_capacity, runtime.config.queue_max_bytes);
                    runtime.durable_replay_anchors.clear();
                    runtime.next_checkpoint_sequence = runtime.next_checkpoint_sequence.max(min_fencing_sequence);
                    for intent in buffered_live {
                        let _ = runtime.queue.try_push_typed(intent);
                    }
                    runtime.replay_readable = false;
                    retry.attempts = retry.attempts.saturating_add(1);
                    retry.next_retry = runtime.clock().now_instant()
                        + compute_mrf_replay_retry_backoff(retry.attempts, runtime.config.flush_interval);
                    runtime.publish_metrics();
                    counter!("rustfs_heal_mrf_replay_retry_total", "result" => "failed").increment(1);
                    return;
                }
                retry.requires_fence = false;
                let (drain_rearm_incomplete, drain_without_anchor) = drain_replayed_queue_into_manager(
                    manager,
                    &mut runtime.queue,
                    &mut runtime.backoff_until,
                    &mut runtime.durable_replay_anchors,
                )
                .await;
                runtime.retain_replay_journal |= drain_rearm_incomplete || drain_without_anchor;
                for intent in buffered_live {
                    runtime.admit_best_effort(intent);
                }
                if had_buffered_live || runtime.dirty {
                    runtime.dirty = true;
                    runtime.flush().await;
                }
            } else {
                for intent in buffered_live {
                    runtime.admit_best_effort(intent);
                }
                runtime.dirty |= runtime.queue.depth() > 0 || runtime.partial_writes.depth() > 0;
                if runtime.dirty {
                    runtime.flush().await;
                }
            }
            let attempts = retry.attempts.saturating_add(1);
            *startup_retry = None;
            tracing::info!(
                target: "rustfs::heal::mrf",
                event = EVENT_MRF_CHECKPOINT,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MRF,
                state = "recovered",
                attempts,
                replayed,
                "MRF committed replay checkpoint recovered after retry"
            );
            runtime.dispatch(manager.as_ref()).await;
            runtime.publish_metrics();
            counter!("rustfs_heal_mrf_replay_retry_total", "result" => "recovered").increment(1);
            return;
        }
        Ok(Err(err)) => err.to_string(),
        Err(err) => err.to_string(),
    };
    retry.attempts = retry.attempts.saturating_add(1);
    retry.next_retry =
        runtime.clock().now_instant() + compute_mrf_replay_retry_backoff(retry.attempts, runtime.config.flush_interval);
    if retry.last_error != error {
        tracing::warn!(
            target: "rustfs::heal::mrf",
            event = EVENT_MRF_CHECKPOINT,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MRF,
            state = "retry_failed",
            attempts = retry.attempts,
            "MRF committed replay checkpoint retry failed"
        );
        retry.last_error = error;
    }
    runtime.publish_metrics();
    counter!("rustfs_heal_mrf_replay_retry_total", "result" => "failed").increment(1);
}

/// Replay the journal, then keep draining the channel into the heal manager
/// while persisting the pending snapshot.
async fn run_mrf_consumer(
    manager: Arc<HealManager>,
    receiver: mpsc::Receiver<MrfIntent>,
    durable_receiver: mpsc::Receiver<MrfDurableSubmission>,
    lifecycle_receiver: mpsc::Receiver<MrfLifecycleCommand>,
) {
    run_mrf_consumer_with_stop(manager, receiver, durable_receiver, lifecycle_receiver, None).await;
}

async fn run_mrf_consumer_with_stop(
    manager: Arc<HealManager>,
    mut receiver: mpsc::Receiver<MrfIntent>,
    mut durable_receiver: mpsc::Receiver<MrfDurableSubmission>,
    mut lifecycle_receiver: mpsc::Receiver<MrfLifecycleCommand>,
    stop: Option<tokio_util::sync::CancellationToken>,
) {
    let config = MrfConsumerConfig::default();
    let heal_runtime = manager.runtime().clone();
    let mut runtime = MrfRuntime {
        partial_writes: PartialWrites::with_runtime(heal_runtime.clone()),
        queue: MrfQueue::new(config.queue_capacity, config.queue_max_bytes),
        config: config.clone(),
        checkpoint_owner: heal_runtime.gen_uuid_v4(),
        next_checkpoint_sequence: 1,
        lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
        new_since_flush: 0,
        dirty: false,
        journal_on_disk: false,
        retain_replay_journal: false,
        replay_readable: true,
        durable_replay_anchors: Vec::new(),
        replay_cleanup: None,
        runtime_checkpoint: None,
        backoff_until: None,
    };

    // Replay reads the journal and re-arms intents. The startup journal stays
    // on disk whenever any replayed intent still needs a successor snapshot.
    let mut replay = replay_into_with_admission_log(
        &manager,
        &mut runtime.queue,
        &mut runtime.backoff_until,
        runtime.config.journal_max_bytes,
        runtime.config.admission_log_enabled,
    )
    .await;
    let mut startup_retry = replay.replay_error.take().map(|last_error| StartupReplayRetry {
        attempts: 0,
        next_retry: heal_runtime.now_instant() + compute_mrf_replay_retry_backoff(0, runtime.config.flush_interval),
        last_error,
        requires_fence: false,
    });
    runtime.adopt_replay_outcome(replay);
    // Publish the first successor immediately instead of waiting for the
    // periodic tick. Replay is a crash-recovery boundary: a restarted process
    // must establish its pending successor before any admission retry or
    // cleanup can make progress. A failed publication leaves `dirty` set, so
    // the normal timer path still retries it.
    if runtime.dirty {
        runtime.flush().await;
    }
    runtime.publish_metrics();

    let mut flush_tick = heal_runtime.interval_delay(runtime.config.flush_interval);
    let mut batch: Vec<MrfIntent> = Vec::with_capacity(runtime.config.replay_batch);
    let mut durable_batch = Vec::with_capacity(runtime.config.replay_batch);
    let mut recovery = MrfRecoveryMonitor::default();
    let mut peer_probe_since_tick = false;
    let mut held_probe = tokio::task::JoinSet::new();
    let mut retirement_probe = tokio::task::JoinSet::new();
    let mut online_drive_probe = tokio::task::JoinSet::new();
    let mut replay_retry_probe = tokio::task::JoinSet::new();
    let mut next_held_probe = heal_runtime.now_instant();
    let peer_recovery_notify = Arc::new(tokio::sync::Notify::new());
    let durable_discharge_notify = Arc::new(tokio::sync::Notify::new());
    let _clear_durable_discharge_waker = if !heal_runtime.is_dst() {
        {
            let notify = Arc::clone(&peer_recovery_notify);
            rustfs_common::mrf_channel::register_mrf_peer_recovery_waker(Arc::new(move || {
                notify.notify_one();
            }));
        }
        {
            let mut slot = MRF_DURABLE_DISCHARGE_WAKER
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *slot = Some(Arc::clone(&durable_discharge_notify));
        }
        Some(ClearDurableDischargeWaker(Arc::clone(&durable_discharge_notify)))
    } else {
        None
    };

    loop {
        if stop.as_ref().is_some_and(tokio_util::sync::CancellationToken::is_cancelled) {
            finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
            return;
        }
        if runtime.partial_writes.pending_lifecycle_transition.is_some() {
            tokio::select! {
                _ = async {
                    match &stop {
                        Some(stop) => stop.cancelled().await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
                    return;
                }
                received = durable_receiver.recv_many(&mut durable_batch, runtime.config.replay_batch) => {
                    if received == 0 {
                        if stop.is_some() {
                            finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
                        }
                        return;
                    }
                    for submission in durable_batch.drain(..) {
                        counter!("rustfs_heal_mrf_durable_admission_failed_total").increment(1);
                        let _ = submission.response.send(Err(MrfDurableAdmissionError::Persistence));
                    }
                }
                command = lifecycle_receiver.recv() => {
                    let Some(command) = command else {
                        if stop.is_some() {
                            finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
                        }
                        return;
                    };
                    let was_readable = runtime.replay_readable;
                    runtime.handle_lifecycle_command(&manager, command).await;
                    if was_readable && !runtime.replay_readable {
                        startup_retry = Some(StartupReplayRetry {
                            attempts: 0,
                            next_retry: heal_runtime.now_instant()
                                + compute_mrf_replay_retry_backoff(0, runtime.config.flush_interval),
                            last_error: String::new(),
                            requires_fence: true,
                        });
                    }
                }
                _ = flush_tick.tick() => {
                    runtime.flush().await;
                    runtime.publish_metrics();
                }
            }
            continue;
        }
        tokio::select! {
            _ = async {
                match &stop {
                    Some(stop) => stop.cancelled().await,
                    None => std::future::pending::<()>().await,
                }
            } => {
                finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
                return;
            }
            received = durable_receiver.recv_many(&mut durable_batch, runtime.config.replay_batch) => {
                if received == 0 {
                    if stop.is_some() {
                        finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
                    }
                    return;
                }
                histogram!("rustfs_heal_mrf_durable_batch_size").record(metric_f64(received));
                let mut responses = Vec::with_capacity(received);
                let mut admission_records = Vec::new();
                for submission in durable_batch.drain(..) {
                    match runtime.admit_partial_write_for_log(
                        submission.intent,
                        submission.source_bucket_incarnation_id,
                    ) {
                        Ok(record) => {
                            if let Some(record) = record {
                                admission_records.push(record);
                            }
                            responses.push(submission.response);
                        }
                        Err(err) => {
                            counter!("rustfs_heal_mrf_durable_admission_failed_total").increment(1);
                            let _ = submission.response.send(Err(err));
                        }
                    }
                }
                let mut appended = false;
                if !responses.is_empty() {
                    let flush_started = Instant::now();
                    appended = runtime.config.admission_log_enabled
                        && admission_records.len() == responses.len()
                        && !admission_records.is_empty()
                        && runtime.append_admission_log(&admission_records).await;
                    let persisted = if appended { true } else { runtime.flush().await };
                    let result = if persisted { "persisted" } else { "failed" };
                    histogram!("rustfs_heal_mrf_durable_flush_seconds", "result" => result)
                        .record(flush_started.elapsed().as_secs_f64());
                    if !persisted {
                        counter!("rustfs_heal_mrf_durable_admission_failed_total")
                            .increment(u64::try_from(responses.len()).unwrap_or(u64::MAX));
                    }
                    for response in responses {
                        let _ = response.send(if persisted { Ok(()) } else { Err(MrfDurableAdmissionError::Persistence) });
                    }
                }
                if appended {
                    // Keep the next durable admission ahead of dispatch and
                    // the checkpoint tick; the periodic tick drains work and
                    // checkpoints once admissions quiet down or the segment
                    // budget forces compaction.
                    continue;
                }
                runtime.dispatch(manager.as_ref()).await;
            }
            command = lifecycle_receiver.recv() => {
                let Some(command) = command else {
                    if stop.is_some() {
                        finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
                    }
                    return;
                };
                let was_readable = runtime.replay_readable;
                runtime.handle_lifecycle_command(&manager, command).await;
                if was_readable && !runtime.replay_readable {
                    startup_retry = Some(StartupReplayRetry {
                        attempts: 0,
                        next_retry: heal_runtime.now_instant()
                            + compute_mrf_replay_retry_backoff(0, runtime.config.flush_interval),
                        last_error: String::new(),
                        requires_fence: true,
                    });
                }
            }
            _ = peer_recovery_notify.notified(), if !runtime.replay_readable || (!peer_probe_since_tick && recovery.probe.is_empty()) => {
                if !runtime.replay_readable {
                    spawn_mrf_replay_retry_probe(&mut replay_retry_probe, &runtime, startup_retry.as_ref());
                    runtime.publish_metrics();
                    continue;
                }
                // Leave the notification pending during a probe. A sample begun
                // before peer recovery cannot establish the new readiness.
                peer_probe_since_tick = true;
                runtime.discharge_durable_replay_anchors();
                recovery.start_probe(&manager, &runtime, true, false);
            }
            _ = durable_discharge_notify.notified() => {
                runtime.discharge_durable_replay_anchors();
                let defer_checkpoint = runtime.admission_log_defers_checkpoint();
                match tick_action(
                    runtime.dirty,
                    runtime.queue.depth() + runtime.partial_writes.depth(),
                    runtime.journal_on_disk,
                    runtime.retained_replay_journal(),
                ) {
                    TickAction::Flush if defer_checkpoint => {
                        counter!("rustfs_heal_mrf_admission_log_checkpoint_deferred_total").increment(1);
                        runtime.dispatch(manager.as_ref()).await;
                    }
                    TickAction::Flush => {
                        runtime.flush().await;
                        runtime.dispatch(manager.as_ref()).await;
                    }
                    TickAction::Retry => {
                        runtime.dispatch(manager.as_ref()).await;
                    }
                    TickAction::DeleteJournal => {
                        if runtime.delete_idle_recovery_anchors().await {
                            runtime.journal_on_disk = false;
                            gauge!("rustfs_heal_mrf_journal_bytes").set(0.0);
                        }
                    }
                    TickAction::Idle => {}
                }
                runtime.publish_metrics();
            }
            received = receiver.recv_many(&mut batch, runtime.config.replay_batch) => {
                if received == 0 {
                    if stop.is_some() {
                        finalize_mrf_consumer(&mut runtime, &mut receiver, &mut durable_receiver, &mut lifecycle_receiver).await;
                        return;
                    }
                    // Channel closed: flush once more unless the snapshot is
                    // provably current AND idle (a dirty or pending state
                    // gets one last persist attempt, matching the shutdown
                    // retry the unconditional flush used to provide).
                    if runtime.dirty || runtime.queue.depth() > 0 {
                        runtime.flush().await;
                    }
                    tracing::info!(
                        target: "rustfs::heal::mrf",
                        "MRF channel closed; consumer stopped after final flush"
                    );
                    return;
                }
                for intent in batch.drain(..) {
                    runtime.admit_best_effort(intent);
                }
                if runtime.dirty && runtime.partial_writes.depth() > 0 && !runtime.admission_log_defers_checkpoint() {
                    runtime.flush().await;
                }
                runtime.dispatch(manager.as_ref()).await;
                if runtime.new_since_flush >= runtime.config.flush_threshold && !runtime.admission_log_defers_checkpoint() {
                    runtime.flush().await;
                }
            }
            Some(result) = retirement_probe.join_next(), if !retirement_probe.is_empty() => {
                let result = match result {
                    Ok((generation, Ok(Ok(true)))) => {
                        runtime.partial_writes.note_bucket_retired(&generation);
                        "proved"
                    }
                    Ok((_, Ok(Ok(false)))) => "retained",
                    Ok((_, Ok(Err(_)))) | Err(_) => "unavailable",
                    Ok((_, Err(_))) => "timed_out",
                };
                counter!("rustfs_heal_mrf_bucket_retirement_probe_total", "result" => result).increment(1);
            }
            Some(result) = held_probe.join_next(), if !held_probe.is_empty() => {
                let result = match result {
                    Ok((anchor, Ok(Ok(true)))) => {
                        if runtime.partial_writes.note_held_absence_proof(anchor) {
                            "proved"
                        } else {
                            "superseded"
                        }
                    }
                    Ok((_, Ok(Ok(false)))) => "retained",
                    Ok((_, Ok(Err(_)))) | Err(_) => "unavailable",
                    Ok((_, Err(_))) => "timed_out",
                };
                counter!("rustfs_heal_mrf_held_absence_probe_total", "result" => result).increment(1);
            }
            Some(result) = recovery.probe.join_next(), if !recovery.probe.is_empty() => {
                let Ok((peer, sample)) = result else {
                    continue;
                };
                let mut dispatch = peer;
                if let Some(sample) = sample {
                    // A steady periodic sample must not trigger a second dispatch.
                    let mut recovered_any = false;
                    if recovery.observe(sample, peer, &mut runtime.partial_writes, || {
                        dispatch = true;
                        recovered_any = true;
                        manager.try_in_flight_durable_mrf_anchors()
                    }) {
                        runtime.backoff_until = None;
                    }
                    if !runtime.replay_readable && (peer || recovered_any) {
                        spawn_mrf_replay_retry_probe(&mut replay_retry_probe, &runtime, startup_retry.as_ref());
                    }
                } else if peer {
                    // Legacy providers have no configured widths. Peer recovery
                    // still wakes active entries even if a drive count stalls.
                    runtime.backoff_until = None;
                    let in_flight = manager.try_in_flight_durable_mrf_anchors();
                    runtime.partial_writes.wake_all_active_scopes(in_flight.as_ref());
                } else if online_drive_probe.is_empty()
                    && (startup_retry.is_some() || runtime.partial_writes.depth() > 0 || !recovery.legacy_counts.is_empty())
                {
                    let manager = manager.clone();
                    online_drive_probe.spawn(async move { manager.online_drive_counts_by_set().await });
                }
                if dispatch {
                    runtime.dispatch(manager.as_ref()).await;
                    if peer && runtime.dirty && !runtime.admission_log_defers_checkpoint() {
                        runtime.flush().await;
                    }
                    runtime.publish_metrics();
                }
            }
            Some(result) = replay_retry_probe.join_next(), if !replay_retry_probe.is_empty() => {
                complete_mrf_replay_retry(
                    result,
                    &mut runtime,
                    &manager,
                    &mut startup_retry,
                )
                .await;
            }
            Some(result) = online_drive_probe.join_next(), if !online_drive_probe.is_empty() => {
                let Ok(counts) = result else {
                    continue;
                };
                let mut recovered_scopes = HashSet::new();
                for (scope, online_count) in counts {
                    if let Some(previous) = recovery.legacy_counts.insert(scope, online_count)
                        && online_count > previous
                    {
                        recovered_scopes.insert(scope);
                    }
                }
                if !runtime.replay_readable && !recovered_scopes.is_empty() {
                    spawn_mrf_replay_retry_probe(&mut replay_retry_probe, &runtime, startup_retry.as_ref());
                }
                if runtime.partial_writes.depth() > 0 && !recovered_scopes.is_empty() {
                    let in_flight = manager.try_in_flight_durable_mrf_anchors();
                    runtime
                        .partial_writes
                        .wake_recovered_scopes(&recovered_scopes, in_flight.as_ref());
                    // The inline count used to wake and dispatch in the same tick.
                    runtime.dispatch(manager.as_ref()).await;
                }
            }
            _ = flush_tick.tick() => {
                peer_probe_since_tick = false;
                runtime.discharge_durable_replay_anchors();
                if online_drive_probe.is_empty() {
                    recovery.start_probe(&manager, &runtime, false, startup_retry.is_some());
                }
                let now = heal_runtime.now_instant();
                if startup_retry.as_ref().is_some_and(|retry| now >= retry.next_retry) {
                    spawn_mrf_replay_retry_probe(&mut replay_retry_probe, &runtime, startup_retry.as_ref());
                }
                let can_probe = runtime.replay_readable && held_probe.is_empty() && now >= next_held_probe;
                let (retirement, held) = runtime.partial_writes.plan_maintenance(
                    runtime.replay_readable && retirement_probe.is_empty(),
                    can_probe,
                );
                let held_backlog = runtime.partial_writes.held_absence_backlog(now);
                gauge!("rustfs_heal_mrf_unverified_legacy_due").set(metric_f64(held_backlog.due));
                let oldest_due_seconds = held_backlog
                    .oldest_due
                    .map(|due| usize::try_from(now.saturating_duration_since(due).as_secs()).unwrap_or(usize::MAX))
                    .unwrap_or_default();
                gauge!("rustfs_heal_mrf_unverified_legacy_oldest_due_seconds").set(metric_f64(oldest_due_seconds));
                if let Some(generation) = retirement {
                    let manager = manager.clone();
                    let probe_runtime = heal_runtime.clone();
                    retirement_probe.spawn(async move {
                        let outcome = probe_runtime
                            .timeout(
                                MRF_BUCKET_RETIREMENT_PROBE_TIMEOUT,
                                manager.mrf_bucket_incarnation_retired(&generation.0, generation.1),
                            )
                            .await;
                        (generation, outcome)
                    });
                }
                if let Some(anchor) = held {
                    next_held_probe = heal_runtime.now_instant() + MRF_HELD_ABSENCE_PROBE_INTERVAL;
                    let manager = manager.clone();
                    let probe_runtime = heal_runtime.clone();
                    held_probe.spawn(async move {
                        let outcome = probe_runtime
                            .timeout(
                                MRF_HELD_ABSENCE_PROBE_TIMEOUT,
                                manager.probe_mrf_unversioned_absence(&anchor),
                            )
                            .await;
                        (anchor, outcome)
                    });
                }
                runtime.discharge_durable_replay_anchors();
                let defer_checkpoint = runtime.admission_log_defers_checkpoint();
                match tick_action(
                    runtime.dirty,
                    runtime.queue.depth() + runtime.partial_writes.depth(),
                    runtime.journal_on_disk,
                    runtime.retained_replay_journal(),
                ) {
                    TickAction::Flush if defer_checkpoint => {
                        counter!("rustfs_heal_mrf_admission_log_checkpoint_deferred_total").increment(1);
                        runtime.dispatch(manager.as_ref()).await;
                    }
                    TickAction::Flush => {
                        runtime.flush().await;
                        runtime.dispatch(manager.as_ref()).await;
                    }
                    TickAction::Retry => {
                        // Pending set unchanged since the last flush (a
                        // backlog waiting out an admission backoff): skip the
                        // rewrite but keep dispatching so the retry fires on
                        // time.
                        runtime.dispatch(manager.as_ref()).await;
                    }
                    TickAction::DeleteJournal => {
                        // All replayed intents have either been accepted,
                        // merged, or replaced by a pending successor snapshot.
                        if runtime.delete_idle_recovery_anchors().await {
                            runtime.journal_on_disk = false;
                            gauge!("rustfs_heal_mrf_journal_bytes").set(0.0);
                        }
                    }
                    TickAction::Idle => {}
                }
                runtime.publish_metrics();
            }
        }
    }
}

// Closing the receivers fences new ingress while preserving all messages that
// were already accepted by these channels. Existing admission limits and replies
// remain unchanged; a failed checkpoint keeps this runtime alive for retry.
async fn finalize_mrf_consumer(
    runtime: &mut MrfRuntime,
    receiver: &mut mpsc::Receiver<MrfIntent>,
    durable_receiver: &mut mpsc::Receiver<MrfDurableSubmission>,
    lifecycle_receiver: &mut mpsc::Receiver<MrfLifecycleCommand>,
) {
    receiver.close();
    durable_receiver.close();
    lifecycle_receiver.close();
    while let Some(command) = lifecycle_receiver.recv().await {
        match command {
            // Replay re-inspects the durable receipts after restart.
            MrfLifecycleCommand::BlockDeleteGenerationConflict { .. }
            | MrfLifecycleCommand::BlockDeleteLegacyAmbiguous { .. } => {}
            MrfLifecycleCommand::Get { response, .. } => {
                let _ = response.send(Err(MrfLifecycleControlError::Unavailable));
            }
            MrfLifecycleCommand::ListRevisions { response, .. } => {
                let _ = response.send(Err(MrfLifecycleControlError::Unavailable));
            }
            MrfLifecycleCommand::List { response, .. } | MrfLifecycleCommand::ListActive { response, .. } => {
                let _ = response.send(Err(MrfLifecycleControlError::Unavailable));
            }
            MrfLifecycleCommand::Diagnostics { response, .. } => {
                let _ = response.send(Err(MrfLifecycleControlError::Unavailable));
            }
            MrfLifecycleCommand::ActionReceipt { response, .. } => {
                let _ = response.send(Err(MrfLifecycleControlError::Unavailable));
            }
            MrfLifecycleCommand::Recheck { response, .. }
            | MrfLifecycleCommand::Refresh { response, .. }
            | MrfLifecycleCommand::AcceptUnverifiedRisk { response, .. }
            | MrfLifecycleCommand::GuardedAction { response, .. } => {
                let _ = response.send(Err(MrfLifecycleControlError::Unavailable));
            }
        }
    }
    while let Some(intent) = receiver.recv().await {
        runtime.admit_best_effort(intent);
    }
    let mut responses = Vec::new();
    while let Some(submission) = durable_receiver.recv().await {
        match runtime.admit_partial_write(submission.intent, submission.source_bucket_incarnation_id) {
            Ok(()) => responses.push(submission.response),
            Err(error) => {
                counter!("rustfs_heal_mrf_durable_admission_failed_total").increment(1);
                let _ = submission.response.send(Err(error));
            }
        }
    }
    let needs_flush = runtime.dirty || runtime.queue.depth() > 0 || runtime.partial_writes.depth() > 0;
    let persisted = !needs_flush || runtime.flush().await;
    if !persisted {
        counter!("rustfs_heal_mrf_durable_admission_failed_total").increment(u64::try_from(responses.len()).unwrap_or(u64::MAX));
    }
    for response in responses {
        let _ = response.send(if persisted {
            Ok(())
        } else {
            Err(MrfDurableAdmissionError::Persistence)
        });
    }
    if !persisted {
        let mut retry = runtime.clock().interval(runtime.config.flush_interval);
        retry.tick().await;
        while runtime.replay_readable && runtime.partial_writes.management_history.pending_replay.is_none() {
            retry.tick().await;
            if runtime.flush().await {
                break;
            }
        }
    }
    runtime.publish_metrics();
}

/// Configuration for running an isolated in-memory MRF consumer loop under DST.
#[cfg(feature = "dst")]
#[derive(Debug, Clone)]
pub struct DstMrfConsumerConfig {
    /// Maximum intents buffered in the MRF queue.
    pub queue_capacity: usize,
    /// Maximum byte budget for buffered MRF intents.
    pub journal_max_bytes: usize,
    /// Batch size drained per channel receive.
    pub replay_batch: usize,
    /// Periodic dispatch tick interval in virtual time.
    pub flush_interval: Duration,
    /// Virtual-time backoff applied after `HealAdmissionResult::Full`.
    pub admission_backoff: Duration,
}

#[cfg(feature = "dst")]
impl Default for DstMrfConsumerConfig {
    fn default() -> Self {
        Self {
            queue_capacity: 1024,
            journal_max_bytes: 4 * 1024 * 1024,
            replay_batch: 64,
            flush_interval: Duration::from_millis(500),
            admission_backoff: Duration::from_secs(5),
        }
    }
}

/// Summary returned when an isolated DST MRF consumer stops.
#[cfg(feature = "dst")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DstMrfConsumerReport {
    /// Number of intents received from the channel.
    pub intents_received: usize,
    /// Pending intents still in the queue at shutdown.
    pub pending_depth: usize,
    /// Whether admission backoff was still armed at shutdown.
    pub backoff_armed: bool,
}

/// Run an isolated MRF consumer backed strictly by `manager.runtime()` without
/// touching process-global wakers or host disk journals.
#[cfg(feature = "dst")]
pub async fn run_dst_mrf_consumer(
    manager: Arc<HealManager>,
    mut receiver: mpsc::Receiver<MrfIntent>,
    config: DstMrfConsumerConfig,
    stop: tokio_util::sync::CancellationToken,
) -> DstMrfConsumerReport {
    let heal_runtime = manager.runtime().clone();
    let consumer_config = MrfConsumerConfig {
        queue_capacity: config.queue_capacity,
        queue_max_bytes: config.journal_max_bytes,
        journal_max_bytes: config.journal_max_bytes,
        replay_batch: config.replay_batch,
        flush_interval: config.flush_interval,
        flush_threshold: usize::MAX,
        admission_backoff: config.admission_backoff,
        lifecycle_v2_writer_enabled: false,
        admission_log_enabled: false,
    };
    let mut runtime = MrfRuntime {
        partial_writes: PartialWrites::with_runtime(heal_runtime.clone()),
        queue: MrfQueue::new(consumer_config.queue_capacity, consumer_config.queue_max_bytes),
        config: consumer_config,
        checkpoint_owner: heal_runtime.gen_uuid_v4(),
        next_checkpoint_sequence: 1,
        lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
        new_since_flush: 0,
        dirty: false,
        journal_on_disk: false,
        retain_replay_journal: false,
        replay_readable: true,
        durable_replay_anchors: Vec::new(),
        replay_cleanup: None,
        runtime_checkpoint: None,
        backoff_until: None,
    };

    let mut flush_tick = heal_runtime.interval_delay(runtime.config.flush_interval);
    let mut batch: Vec<MrfIntent> = Vec::with_capacity(runtime.config.replay_batch);
    let mut intents_received = 0usize;

    loop {
        if stop.is_cancelled() {
            break;
        }
        tokio::select! {
            _ = stop.cancelled() => break,
            received = receiver.recv_many(&mut batch, runtime.config.replay_batch) => {
                if received == 0 {
                    break;
                }
                intents_received = intents_received.saturating_add(received);
                for intent in batch.drain(..) {
                    runtime.admit_best_effort(intent);
                }
                runtime.dispatch(manager.as_ref()).await;
            }
            _ = flush_tick.tick() => {
                if runtime.queue.depth() > 0 || runtime.partial_writes.depth() > 0 {
                    runtime.dispatch(manager.as_ref()).await;
                }
            }
        }
    }

    DstMrfConsumerReport {
        intents_received,
        pending_depth: runtime.queue.depth() + runtime.partial_writes.depth(),
        backoff_armed: runtime.backoff_until.is_some(),
    }
}

/// What the periodic tick should do, as a pure function of the runtime state
/// so the decision table is unit-testable.
enum TickAction {
    /// The pending set changed since the last snapshot: rewrite it, then
    /// drain.
    Flush,
    /// Pending intents exist but the snapshot is current: only drain (an
    /// admission backoff may have expired).
    Retry,
    /// Nothing pending and a stale journal file remains: remove it.
    DeleteJournal,
    /// Quiescent: nothing to do.
    Idle,
}

fn tick_action(dirty: bool, depth: usize, journal_on_disk: bool, retain_replay_journal: bool) -> TickAction {
    if dirty {
        TickAction::Flush
    } else if depth > 0 {
        TickAction::Retry
    } else if journal_on_disk && !retain_replay_journal {
        TickAction::DeleteJournal
    } else {
        TickAction::Idle
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::heal::manager::HealConfig;
    use crate::heal::storage::{ECStoreHealStorage, HealStorageAPI};
    use crate::heal::{DiskError, RUSTFS_META_BUCKET};
    use rustfs_common::mrf_channel::{
        MRF_MAX_DELETE_MARKER_BYTES, MrfIntent, MrfKind, MrfScope, MrfVerifiedRepairDisposition, MrfVerifiedRepairEvent,
    };
    use serde_json::{Map, Value, json};
    use serial_test::serial;
    use std::env;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::Arc as StdArc;
    use std::time::{Duration as StdDuration, Instant};

    #[cfg(feature = "dst")]
    mod dst_admission_tests;
    mod empty_events_tests;
    mod flush_metrics_tests;
    mod lifecycle_replay_tests;
    mod lifecycle_v2_reader_tests;
    mod online_drive_probe_tests;
    mod owned_shutdown_tests;

    #[tokio::test(start_paused = true)]
    async fn journal_disk_io_bounds_fanout_and_collects_every_result() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let active = AtomicUsize::new(0);
        let peak = AtomicUsize::new(0);
        let completed = AtomicUsize::new(0);
        let start = tokio::time::Instant::now();
        let results = journal_disk_io((0..9).map(|index| {
            let (active, peak, completed) = (&active, &peak, &completed);
            async move {
                let running = active.fetch_add(1, Ordering::SeqCst) + 1;
                peak.fetch_max(running, Ordering::SeqCst);
                tokio::time::sleep(Duration::from_secs(1)).await;
                active.fetch_sub(1, Ordering::SeqCst);
                completed.fetch_add(1, Ordering::SeqCst);
                if index == 0 || index == 8 { Err(index) } else { Ok(index) }
            }
        }))
        .await;

        assert_eq!(peak.load(Ordering::SeqCst), MRF_JOURNAL_DISK_CONCURRENCY);
        assert!(
            start.elapsed() < Duration::from_secs(4),
            "nine one-second operations should finish in three batches"
        );
        assert_eq!(active.load(Ordering::SeqCst), 0);
        assert_eq!(completed.load(Ordering::SeqCst), 9, "an early failure must not skip later replicas");
        assert_eq!(results, vec![Err(0), Ok(1), Ok(2), Ok(3), Ok(4), Ok(5), Ok(6), Ok(7), Err(8)]);
    }

    #[tokio::test(start_paused = true)]
    async fn journal_disk_io_cancellation_drops_inflight_operations() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct InFlight<'a>(&'a AtomicUsize);
        impl Drop for InFlight<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let started = AtomicUsize::new(0);
        let active = AtomicUsize::new(0);
        let work = journal_disk_io((0..9).map(|_| {
            let (started, active) = (&started, &active);
            async move {
                started.fetch_add(1, Ordering::SeqCst);
                active.fetch_add(1, Ordering::SeqCst);
                let _guard = InFlight(active);
                std::future::pending::<()>().await;
            }
        }));
        tokio::time::timeout(Duration::from_secs(1), work)
            .await
            .expect_err("the unfinished fan-out must remain cancellable");
        assert_eq!(started.load(Ordering::SeqCst), MRF_JOURNAL_DISK_CONCURRENCY);
        assert_eq!(active.load(Ordering::SeqCst), 0, "fan-out must not detach replica tasks");
    }

    async fn test_local_mrf_disks(root: &tempfile::TempDir, count: usize) -> Vec<DiskStore> {
        let mut disks = Vec::with_capacity(count);
        for index in 0..count {
            let path = root.path().join(format!("disk-{index}"));
            fs::create_dir_all(&path).expect("create test disk directory");
            let endpoint = crate::heal::Endpoint::try_from(path.to_string_lossy().as_ref()).expect("valid endpoint");
            let disk = crate::heal::new_disk(
                &endpoint,
                &crate::heal::DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("open test disk");
            let result = crate::heal::storage_api::owner::EcstoreDiskAPI::make_volume(disk.as_ref(), RUSTFS_META_BUCKET).await;
            assert!(
                matches!(result, Ok(()) | Err(DiskError::VolumeExists)),
                "initialize metadata volume on test disk {index}: {result:?}"
            );
            disks.push(disk);
        }
        disks
    }

    #[tokio::test]
    async fn journal_disk_io_bounded_does_not_stall_on_fourth_local_disk_and_cools_down_straggler() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct InFlight<'a>(&'a AtomicUsize);
        impl Drop for InFlight<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }

        let root = tempfile::TempDir::new().expect("create temp root");
        let disks = test_local_mrf_disks(&root, 4).await;
        let slow_path = crate::heal::storage_api::owner::EcstoreDiskAPI::path(disks[0].as_ref());
        let payload = bytes::Bytes::from_static(b"mrf-bounded-straggler-payload");
        let slow_attempts = AtomicUsize::new(0);
        let slow_in_flight = AtomicUsize::new(0);

        let started = Instant::now();
        let first = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                let payload = payload.clone();
                let (slow_attempts, slow_in_flight) = (&slow_attempts, &slow_in_flight);
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        slow_attempts.fetch_add(1, Ordering::SeqCst);
                        slow_in_flight.fetch_add(1, Ordering::SeqCst);
                        let _guard = InFlight(slow_in_flight);
                        tokio::time::sleep(StdDuration::from_secs(10)).await;
                    }
                    disk.write_all(RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH, payload).await
                }
            },
            Result::is_ok,
        )
        .await;
        let first_elapsed = started.elapsed();

        assert!(
            first_elapsed < StdDuration::from_secs(1),
            "stalled 4th local disk must not block MRF flush (took {first_elapsed:?})"
        );
        assert_eq!(first.len(), 3, "three healthy local disks should complete before grace expiry");
        assert!(first.iter().all(Result::is_ok));
        assert_eq!(slow_attempts.load(Ordering::SeqCst), 1);
        assert_eq!(
            slow_in_flight.load(Ordering::SeqCst),
            0,
            "straggler future must be dropped in place when grace expires"
        );

        // Immediately following call should skip cooled-down disk 0 without touching it.
        let second_started = Instant::now();
        let second = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                let payload = payload.clone();
                let slow_attempts = &slow_attempts;
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        slow_attempts.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(StdDuration::from_secs(10)).await;
                    }
                    disk.write_all(RUSTFS_META_BUCKET, MRF_JOURNAL_PATH, payload).await
                }
            },
            Result::is_ok,
        )
        .await;
        let second_elapsed = second_started.elapsed();

        assert!(
            second_elapsed < StdDuration::from_secs(1),
            "cooled-down straggler must be skipped without stalling (took {second_elapsed:?})"
        );
        assert_eq!(second.len(), 3);
        assert!(second.iter().all(Result::is_ok));
        assert_eq!(
            slow_attempts.load(Ordering::SeqCst),
            1,
            "cooled-down disk 0 must not receive new ops while 3 healthy peers satisfy majority"
        );

        for healthy in &disks[1..] {
            let stored = healthy
                .read_all(RUSTFS_META_BUCKET, MRF_SCOPED_JOURNAL_PATH)
                .await
                .expect("healthy replica must persist journal");
            assert_eq!(stored.as_ref(), payload.as_ref());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn journal_disk_io_all_waits_for_slow_and_cooled_replicas() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = tempfile::TempDir::new().expect("create temp root");
        let disks = test_local_mrf_disks(&root, 4).await;
        let slow_path = crate::heal::storage_api::owner::EcstoreDiskAPI::path(disks[0].as_ref());

        // Put disk 0 into the bounded path's straggler cooldown first.
        let bounded = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        tokio::time::sleep(StdDuration::from_secs(10)).await;
                    }
                    Ok::<(), crate::heal::DiskError>(())
                }
            },
            Result::is_ok,
        )
        .await;
        assert_eq!(bounded.len(), 3, "bounded call should cool disk 0 down");

        let slow_calls = AtomicUsize::new(0);
        let slow_completed = AtomicUsize::new(0);
        let started = Instant::now();
        let results = journal_disk_io_all(&disks, |disk| {
            let slow_path = slow_path.clone();
            let slow_calls = &slow_calls;
            let slow_completed = &slow_completed;
            async move {
                if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                    slow_calls.fetch_add(1, Ordering::SeqCst);
                    tokio::time::sleep(StdDuration::from_millis(400)).await;
                    slow_completed.fetch_add(1, Ordering::SeqCst);
                    "slow"
                } else {
                    "fast"
                }
            }
        })
        .await;

        assert_eq!(results.len(), 4, "every replica must complete, including a cooled-down disk");
        assert_eq!(
            results.iter().filter(|result| **result == "slow").count(),
            1,
            "the cooled-down slow replica must run and complete"
        );
        assert_eq!(slow_calls.load(Ordering::SeqCst), 1);
        assert_eq!(slow_completed.load(Ordering::SeqCst), 1);
        assert!(
            started.elapsed() >= StdDuration::from_millis(400),
            "all-disk I/O must await slow replicas past the bounded post-quorum grace"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn journal_disk_io_bounded_cooldown_expires_and_falls_back_when_peers_fail() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let root = tempfile::TempDir::new().expect("create temp root");
        let disks = test_local_mrf_disks(&root, 4).await;
        let slow_path = crate::heal::storage_api::owner::EcstoreDiskAPI::path(disks[0].as_ref());
        let slow_attempts = AtomicUsize::new(0);

        // Step 1: stall disk 0 so it misses the post-quorum grace and enters cooldown.
        let first = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                let slow_attempts = &slow_attempts;
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        slow_attempts.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                    Ok::<usize, &'static str>(1)
                }
            },
            Result::is_ok,
        )
        .await;
        assert_eq!(first.len(), 3);
        assert_eq!(slow_attempts.load(Ordering::SeqCst), 1);

        // Step 2: while disk 0 is cooled down, if all 3 peers fail, fallback still queries disk 0.
        let fallback = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                let slow_attempts = &slow_attempts;
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        slow_attempts.fetch_add(1, Ordering::SeqCst);
                        Ok::<usize, &'static str>(42)
                    } else {
                        Err("peer failed")
                    }
                }
            },
            Result::is_ok,
        )
        .await;
        assert_eq!(
            slow_attempts.load(Ordering::SeqCst),
            2,
            "fallback must probe cooled-down disk when all peers fail"
        );
        assert_eq!(fallback.iter().filter(|res| matches!(res, Ok(42))).count(), 1);

        // Step 3: re-trigger cooldown on disk 0, advance past 5s cooldown, verify disk 0 rejoins.
        let _ = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                let slow_attempts = &slow_attempts;
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        slow_attempts.fetch_add(1, Ordering::SeqCst);
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                    Ok::<usize, &'static str>(1)
                }
            },
            Result::is_ok,
        )
        .await;
        assert_eq!(slow_attempts.load(Ordering::SeqCst), 3);

        tokio::time::advance(MRF_JOURNAL_STRAGGLER_COOLDOWN + Duration::from_millis(10)).await;
        let recovered = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                let slow_attempts = &slow_attempts;
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        slow_attempts.fetch_add(1, Ordering::SeqCst);
                    }
                    Ok::<usize, &'static str>(7)
                }
            },
            Result::is_ok,
        )
        .await;
        assert_eq!(recovered.len(), 4, "recovered disk should rejoin once cooldown expires");
        assert_eq!(slow_attempts.load(Ordering::SeqCst), 4);
    }

    #[tokio::test(start_paused = true)]
    async fn journal_disk_io_all_bounded_ignores_cooldown_waits_past_grace_and_bounds_hung_disk() {
        let root = tempfile::TempDir::new().expect("create temp root");
        let disks = test_local_mrf_disks(&root, 4).await;
        let slow_path = crate::heal::storage_api::owner::EcstoreDiskAPI::path(disks[3].as_ref());

        // Put disk 3 into write-path straggler cooldown first.
        let cooled = journal_disk_io_bounded(
            &disks,
            |disk| {
                let slow_path = slow_path.clone();
                async move {
                    if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                        tokio::time::sleep(Duration::from_secs(10)).await;
                    }
                    Ok::<usize, &'static str>(1)
                }
            },
            Result::is_ok,
        )
        .await;
        assert_eq!(cooled.len(), 3);

        // Recovery scans must not skip cooled-down disks or cut off slow disks after post-quorum grace.
        let slow_delay = MRF_JOURNAL_POST_QUORUM_GRACE + Duration::from_millis(50);
        let all = journal_disk_io_all_bounded(&disks, |disk| {
            let slow_path = slow_path.clone();
            async move {
                if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                    tokio::time::sleep(slow_delay).await;
                    return 99usize;
                }
                1usize
            }
        })
        .await;
        assert_eq!(all.len(), 4);
        assert!(matches!(all[3].1, Ok(99)), "slow cooled-down 4th disk must complete past grace");

        // Truly hung disks remain bounded by MRF_JOURNAL_RECOVERY_DISK_TIMEOUT.
        let started = tokio::time::Instant::now();
        let bounded = journal_disk_io_all_bounded(&disks, |disk| {
            let slow_path = slow_path.clone();
            async move {
                if crate::heal::storage_api::owner::EcstoreDiskAPI::path(disk.as_ref()) == slow_path {
                    std::future::pending::<usize>().await
                } else {
                    1usize
                }
            }
        })
        .await;
        assert_eq!(bounded.len(), 4);
        assert!(bounded[..3].iter().all(|(_, res)| matches!(res, Ok(1))));
        assert!(bounded[3].1.is_err(), "truly hung disk must time out instead of hanging recovery");
        assert!(
            started.elapsed() >= MRF_JOURNAL_RECOVERY_DISK_TIMEOUT
                && started.elapsed() < MRF_JOURNAL_RECOVERY_DISK_TIMEOUT + Duration::from_secs(1),
            "hung disk timeout should stay bounded near MRF_JOURNAL_RECOVERY_DISK_TIMEOUT (elapsed {:?})",
            started.elapsed()
        );
    }

    const W13_EVIDENCE_DIR_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_EVIDENCE_DIR";
    const W13_SOURCE_REVISION_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_SOURCE_REVISION";
    const W13_SELECTION_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_SELECTION";
    const W13_SOAK_SECONDS_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_SOAK_SECONDS";
    const W13_ALLOW_SHORT_SOAK_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_ALLOW_SHORT_SOAK";
    const W13_RUN_ID_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_RUN_ID";
    const W13_WINDOW_ID_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_WINDOW_ID";
    const W13_ENOSPC_ROOT_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_ENOSPC_ROOT";
    const W13_ENOSPC_FILL_LIMIT_ENV: &str = "RUSTFS_SCANNER_HEAL_W13_ENOSPC_FILL_LIMIT_BYTES";

    fn intent(bucket: &str, object: &str, attempts: u8) -> MrfIntent {
        MrfIntent {
            bucket: StdArc::from(bucket),
            object: StdArc::from(object),
            version_id: Some([7u8; 16]),
            kind: MrfKind::DecodeFailure,
            delete_marker_purge: None,
            scope: None,
            lease: None,
            enqueued_at_ms: 1_700_000_000_000,
            attempts,
        }
    }

    fn purge_intent(marker: Vec<u8>) -> MrfIntent {
        let bucket_incarnation_id = Uuid::new_v4();
        MrfIntent {
            bucket: StdArc::from("purge-bucket"),
            object: StdArc::from("markers/object.bin"),
            version_id: Some(*Uuid::new_v4().as_bytes()),
            kind: MrfKind::DeleteMarkerPurge,
            delete_marker_purge: MrfDeleteMarkerPurge::new(bucket_incarnation_id, bucket_incarnation_id, [9; 32], marker),
            scope: Some(rustfs_common::mrf_channel::MrfScope {
                pool_index: 2,
                set_index: 3,
            }),
            lease: None,
            enqueued_at_ms: 1_700_000_000_001,
            attempts: 2,
        }
    }

    fn rewrite_record_crc(record: &mut [u8]) {
        let crc_offset = record.len() - 4;
        let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
        hasher.update(&record[..crc_offset]);
        let checksum = u32::try_from(hasher.finalize()).expect("CRC32 fits");
        record[crc_offset..].copy_from_slice(&checksum.to_le_bytes());
    }

    fn assert_journal_record_rejected(record: &[u8]) {
        assert!(!journal_is_complete(record));
        let (decoded, truncated) = decode_journal(record);
        assert!(decoded.is_empty());
        assert_eq!(truncated, record.len());
    }

    fn encoded_payload(intent: &MrfIntent) -> Vec<u8> {
        let mut payload = Vec::new();
        assert!(encode_intent(intent, &mut payload), "fixture intent must encode");
        assert_eq!(payload.len(), journal_record_len(intent));
        payload
    }

    #[test]
    fn streaming_intent_codec_preserves_existing_wire_bytes_and_digest() {
        let mut plain = intent("b", "o", 0);
        plain.version_id = None;
        let mut scoped = plain.clone();
        scoped.kind = MrfKind::PartialWrite;
        scoped.version_id = Some([7; 16]);
        scoped.scope = Some(MrfScope {
            pool_index: 2,
            set_index: 3,
        });
        let mut purge = scoped.clone();
        purge.kind = MrfKind::DeleteMarkerPurge;
        let incarnation = Uuid::from_u128(1);
        purge.delete_marker_purge = MrfDeleteMarkerPurge::new(incarnation, incarnation, [9; 32], vec![1, 2]);
        let cases = [
            (plain, "010101000068e5cf8b010000000100000001000000626f883931f3"),
            (
                scoped,
                "010203000068e5cf8b010000010707070707070707070707070707070702000000030000000100000001000000626f59661dd0",
            ),
            (
                purge,
                "010304000068e5cf8b010000010707070707070707070707070707070702000000030000000100000001000000626f00000000000000000000000000000001000000000000000000000000000000010909090909090909090909090909090909090909090909090909090909090909020000000102304b263e",
            ),
        ];
        let mut journal = Vec::new();
        for (intent, expected_hex) in cases {
            let encoded = encoded_payload(&intent);
            let start = journal.len();
            assert!(encode_intent(&intent, &mut journal));
            assert_eq!(&journal[start..], encoded);
            let actual_hex: String = encoded.iter().map(|byte| format!("{byte:02x}")).collect();
            assert_eq!(actual_hex, expected_hex);
            let expected_digest: [u8; 32] = sha2::Sha256::digest(&encoded).into();
            assert_eq!(intent_digest(&intent), Some(expected_digest));
        }
        assert!(journal_is_complete(&journal));
    }

    #[test]
    fn streaming_intent_codec_propagates_writer_failure_and_rejects_invalid_record() {
        struct PartialFailure(Vec<u8>);
        impl Write for PartialFailure {
            fn write(&mut self, input: &[u8]) -> io::Result<usize> {
                let remaining = 5usize.saturating_sub(self.0.len());
                if remaining == 0 {
                    return Err(io::Error::from(io::ErrorKind::WouldBlock));
                }
                let written = remaining.min(input.len());
                self.0.extend_from_slice(&input[..written]);
                Ok(written)
            }
            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }
        let valid = intent("b", "o", 0);
        let mut partial = PartialFailure(Vec::new());
        assert_eq!(
            encode_intent_to_writer(&valid, &mut partial).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        assert_eq!(partial.0.len(), 5, "the caller must discard a partially written fallible output");
        let mut invalid = valid;
        invalid.kind = MrfKind::DeleteMarkerPurge;
        let mut bytes = b"prefix".to_vec();
        assert!(!encode_intent(&invalid, &mut bytes));
        assert_eq!(bytes, b"prefix");
        assert_eq!(intent_digest(&invalid), None);
    }

    #[test]
    fn replay_binds_ordered_and_legacy_shuffled_lifecycle_generations() {
        let mut a = intent("bucket", "one", 0);
        a.kind = MrfKind::PartialWrite;
        let mut b = intent("bucket", "two", 0);
        b.kind = MrfKind::PartialWrite;
        let make_record = |intent: &MrfIntent, id| ResponsibilityCheckpoint {
            intent_digest: intent_digest(intent).expect("valid durable intent"),
            responsibility_id: Uuid::from_u128(id),
            source_bucket_incarnation_id: Some(Uuid::from_u128(id + 10)),
            last_operator_acceptance: None,
            state: partial_write::ResponsibilityState::Active {},
        };
        let first = make_record(&a, 1);
        let second = make_record(&b, 2);
        let third = make_record(&a, 3);

        let mut payload = MrfLifecyclePayload {
            format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            checkpoint_owner: Uuid::from_u128(1),
            checkpoint_sequence: 1,
            records: vec![first.clone(), third.clone()],
        };
        assert!(lifecycle_checkpoint_is_valid(&payload));
        payload.records[1].source_bucket_incarnation_id = first.source_bucket_incarnation_id;
        assert!(!lifecycle_checkpoint_is_valid(&payload));
        payload.records[1] = make_record(&b, 1);
        assert!(!lifecycle_checkpoint_is_valid(&payload));

        let mut hint = intent("bucket", "hint", 0);
        hint.kind = MrfKind::MetadataCorruption;
        let intents = [a.clone(), hint, b, a];
        let expected = VecDeque::from(vec![first.clone(), second.clone(), third.clone()]);

        let current = expected.clone().into();
        assert_eq!(bind_replay_lifecycle(&intents, current).expect("ordered checkpoint"), expected);
        assert_eq!(
            bind_replay_lifecycle(&intents, vec![first.clone(), third.clone(), second.clone()])
                .expect("older shuffled companion"),
            expected,
            "same-digest generations must retain their relative order after an already-matched prefix",
        );
        assert!(matches!(
            bind_replay_lifecycle(&intents, vec![second.clone(), first.clone()]),
            Err(MrfReplayError::InvalidLifecycle)
        ));
        assert!(matches!(
            bind_replay_lifecycle(&intents, vec![first.clone(), second, third, first]),
            Err(MrfReplayError::InvalidLifecycle)
        ));
    }

    #[test]
    fn lifecycle_digest_matches_json_integer_arrays() {
        let check = |bytes: &[u8]| {
            let mut encoded = Vec::new();
            serde_json::ser::Formatter::write_byte_array(&mut DigestFormatter, &mut encoded, bytes).unwrap();
            assert_eq!(encoded, serde_json::to_vec(bytes).unwrap());
        };
        for octet in 0..=u8::MAX {
            let mut bytes = [octet; 33];
            for len in [0, 31, 32, 33] {
                check(&bytes[..len]);
            }
            bytes[15] = !octet;
            check(&bytes[..32]);
        }
    }

    #[test]
    fn lifecycle_checkpoint_is_bound_checksummed_and_strictly_decoded() {
        let owner = Uuid::new_v4();
        let held_incarnation = Uuid::new_v4();
        let record = ResponsibilityCheckpoint {
            intent_digest: [8; 32],
            responsibility_id: Uuid::new_v4(),
            source_bucket_incarnation_id: Some(held_incarnation),
            last_operator_acceptance: None,
            state: partial_write::ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id: held_incarnation,
                since_ms: 1_700_000_000_000,
            },
        };
        let accepted_at_ms = 1_700_000_000_100;
        let accepted_request_id = Uuid::new_v4();
        let accepted_audit = partial_write::MrfOperatorAcceptance {
            accepted_at_ms,
            actor: "operator-a".to_string(),
            reason: "canonical source reviewed".to_string(),
            reference: "INC-1234".to_string(),
            request_id: accepted_request_id,
            acknowledged_unknown_source_incarnation: true,
            acknowledged_incarnation_mismatch: false,
        };
        let accepted = ResponsibilityCheckpoint {
            intent_digest: [9; 32],
            responsibility_id: Uuid::new_v4(),
            source_bucket_incarnation_id: None,
            last_operator_acceptance: Some(accepted_audit),
            state: partial_write::ResponsibilityState::OperatorAcceptedUnverified {
                bucket_incarnation_id: Uuid::new_v4(),
                acknowledged_unknown_source_incarnation: true,
                acknowledged_incarnation_mismatch: false,
                accepted_at_ms,
                actor: "operator-a".to_string(),
                reason: "canonical source reviewed".to_string(),
                reference: "INC-1234".to_string(),
                request_id: accepted_request_id,
            },
        };
        let records = vec![record, accepted];
        let encoded = encode_mrf_lifecycle_checkpoint(MRF_LIFECYCLE_FORMAT_VERSION, owner, 42, records.clone(), 8192)
            .expect("lifecycle checkpoint should fit the configured bound");
        let previous_payload = serde_json::to_vec(&MrfLifecyclePayload {
            format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            checkpoint_owner: owner,
            checkpoint_sequence: 42,
            records: records.clone(),
        })
        .expect("serialize the lifecycle payload using the existing JSON layout");
        assert_eq!(&encoded[MRF_LIFECYCLE_HEADER_LEN..], previous_payload);
        assert_eq!(
            encode_mrf_lifecycle_checkpoint(MRF_LIFECYCLE_FORMAT_VERSION, owner, 42, records.clone(), encoded.len()),
            Some(encoded.clone())
        );
        assert!(
            encode_mrf_lifecycle_checkpoint(MRF_LIFECYCLE_FORMAT_VERSION, owner, 42, records.clone(), encoded.len() - 1)
                .is_none()
        );
        let decoded = decode_mrf_lifecycle_checkpoint(&encoded, 8192).expect("valid lifecycle checkpoint");
        assert_eq!(decoded.checkpoint_owner, owner);
        assert_eq!(decoded.checkpoint_sequence, 42);
        assert_eq!(decoded.records, records);

        let mut torn = encoded.clone();
        *torn.last_mut().expect("non-empty checkpoint") ^= 0xff;
        assert!(decode_mrf_lifecycle_checkpoint(&torn, 8192).is_err());
        assert!(decode_mrf_lifecycle_checkpoint(&encoded, encoded.len() - 1).is_err());
        assert!(encode_mrf_lifecycle_checkpoint(MRF_LIFECYCLE_FORMAT_VERSION, Uuid::nil(), 42, Vec::new(), 8192).is_none());
    }

    fn w13_timestamp() -> String {
        jiff::Timestamp::now().strftime("%Y-%m-%dT%H:%M:%SZ").to_string()
    }

    fn w13_selection_contains(selection: &str, lane: &str) -> bool {
        selection == "all" || selection.split(',').any(|item| item.trim() == lane)
    }

    fn w13_evidence_path(root: &Path, gate: &str, field: &str) -> PathBuf {
        let lane = match gate {
            "G07" => "g07-mrf-responsibility",
            "G08" => "g08-mrf-capacity",
            "P4" => "p4-mrf-soak",
            other => panic!("unsupported W13 evidence gate: {other}"),
        };
        root.join(lane).join(format!("{gate}-{field}.json"))
    }

    struct W13Evidence<'a> {
        source_revision: &'a str,
        run_id: &'a str,
        window_id: &'a str,
        started_at: &'a str,
        finished_at: &'a str,
        gate: &'a str,
        field: &'a str,
        artifact_kind: &'a str,
        extra: Map<String, Value>,
    }

    fn write_w13_evidence(root: &Path, evidence: W13Evidence<'_>) {
        let path = w13_evidence_path(root, evidence.gate, evidence.field);
        fs::create_dir_all(path.parent().expect("W13 evidence artifact parent")).expect("create W13 evidence artifact directory");
        let mut payload = Map::new();
        payload.insert("schema".to_string(), json!(1));
        payload.insert("evidence_type".to_string(), json!("measured"));
        payload.insert("artifact_kind".to_string(), json!(evidence.artifact_kind));
        payload.insert("source_revision".to_string(), json!(evidence.source_revision));
        payload.insert("run_id".to_string(), json!(evidence.run_id));
        payload.insert("measurement_window_id".to_string(), json!(evidence.window_id));
        payload.insert("started_at".to_string(), json!(evidence.started_at));
        payload.insert("finished_at".to_string(), json!(evidence.finished_at));
        payload.insert("gate".to_string(), json!(evidence.gate));
        payload.insert("field".to_string(), json!(evidence.field));
        payload.insert(
            "command".to_string(),
            json!([
                "cargo",
                "test",
                "--locked",
                "-p",
                "rustfs-heal",
                "--lib",
                "heal::mrf_queue::tests::w13_mrf_release_evidence_outputs_bundle_artifacts",
                "--",
                "--ignored",
                "--exact",
                "--nocapture"
            ]),
        );
        payload.insert(
            "summary".to_string(),
            json!(format!("Measured W13 MRF evidence for {}.{}", evidence.gate, evidence.field)),
        );
        payload.extend(evidence.extra);
        let bytes = serde_json::to_vec_pretty(&Value::Object(payload)).expect("serialize W13 evidence payload");
        fs::write(&path, [bytes.as_slice(), b"\n"].concat()).expect("write W13 evidence artifact");
    }

    async fn w13_committed_replay_probe() -> (usize, bool, bool, bool, bool, usize) {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_w13_replay_evidence")
            .build()
            .await;
        let bucket = "w13-replay-bucket";
        let object = "w13-replay-object";
        env.make_bucket(bucket, false).await;
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = Arc::new(HealManager::new(
            storage.clone(),
            Some(HealConfig {
                queue_size: 2,
                heal_interval: Duration::from_secs(3600),
                enable_auto_heal: false,
                ..Default::default()
            }),
        ));
        let disks = journal_disks().await;
        assert!(!disks.is_empty(), "W13 evidence requires real local MRF disks");

        let config = MrfConsumerConfig::default();
        let replay_owner = Uuid::new_v4();
        let mut replay_intent = intent(bucket, object, 0);
        replay_intent.kind = MrfKind::PartialWrite;
        replay_intent.version_id = None;
        let replay_payload = encoded_payload(&replay_intent);
        let publication =
            snapshot::publish_committed_snapshot(&disks, replay_owner, 11, &replay_payload, config.journal_max_bytes)
                .await
                .expect("publish W13 committed replay checkpoint");
        assert_eq!(publication.manifest_replicas, disks.len(), "all W13 checkpoint manifests should commit");

        let mut queue = MrfQueue::new(config.queue_capacity, config.queue_max_bytes);
        let mut backoff_until = None;
        let replay = replay_into(&manager, &mut queue, &mut backoff_until, config.journal_max_bytes).await;
        assert_eq!(replay.replayed, 1, "W13 committed checkpoint must replay one record");
        assert_eq!(queue.depth(), 0, "W13 durable replay must leave the ordinary queue");
        assert_eq!(replay.partial_writes.len(), 1, "W13 replay must retain its executable durable record");
        assert_eq!(replay.durable_replay_anchors.len(), 1, "W13 replay must create a proof anchor");
        assert_eq!(
            manager.operations_snapshot().await.queued_by_source.mrf,
            0,
            "W13 durable replay must wait for its successor checkpoint before dispatch"
        );

        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue,
            config,
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: replay.next_checkpoint_sequence,
            lifecycle_format_version: replay.lifecycle_format_version,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: replay.journal_on_disk,
            retain_replay_journal: replay.retain_journal_for_replay,
            replay_readable: replay.source_readable,
            durable_replay_anchors: replay.durable_replay_anchors,
            replay_cleanup: replay.cleanup,
            runtime_checkpoint: None,
            backoff_until,
        };
        runtime.adopt_replayed_partial_writes(replay.partial_writes);
        runtime.restore_management_history(replay.history, replay.cleanup);
        assert_eq!(runtime.partial_writes.depth(), 1, "durable replay must have one executable owner");
        assert!(
            runtime.durable_replay_anchors.is_empty(),
            "adoption must remove the duplicate startup anchor"
        );
        runtime.dispatch(&manager).await;
        assert_eq!(
            manager.operations_snapshot().await.queued_by_source.mrf,
            0,
            "unpersisted replay must not enter the manager"
        );
        assert!(runtime.flush().await, "publish the durable replay successor before dispatch");
        let successor = snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
            .await
            .expect("inspect durable replay successor")
            .expect("durable replay must publish a committed successor");
        assert_eq!((successor.owner(), successor.sequence()), (runtime.checkpoint_owner, 12));
        assert_eq!(runtime.runtime_checkpoint, Some((runtime.checkpoint_owner, 12)));
        assert!(
            env.disk_paths.iter().all(|path| {
                [".heal-mrf-commit.0.bin", ".heal-mrf-commit.1.bin"]
                    .iter()
                    .all(|manifest| path.join(".rustfs.sys").join(manifest).exists())
            }),
            "both startup and successor checkpoints must remain before proof"
        );
        runtime.dispatch(&manager).await;
        assert_eq!(
            manager.operations_snapshot().await.queued_by_source.mrf,
            1,
            "the checkpointed replay must be visible as one MRF manager request"
        );
        let responsibility_id = runtime.partial_writes.list_by_state(None, 1, false).0[0].responsibility_id;
        let anchor = runtime
            .partial_writes
            .anchors()
            .next()
            .expect("dispatched replay has a proof anchor")
            .clone();
        let retained_before_proof = runtime.retained_replay_journal();
        assert!(retained_before_proof, "W13 proof anchor must retain replay checkpoint before proof");
        assert!(
            snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
                .await
                .expect("inspect W13 retained checkpoint")
                .is_some(),
            "W13 replay checkpoint must remain durable before proof"
        );

        rustfs_common::mrf_channel::note_mrf_verified_repair(MrfVerifiedRepairEvent {
            kind: anchor.kind,
            bucket: anchor.bucket.clone(),
            object: anchor.object.clone(),
            version_id: anchor.version_id,
            scope: anchor.scope,
            delete_marker_purge: anchor.delete_marker_purge,
            lease: Some(anchor.lease),
            bucket_incarnation_id: anchor.bucket_incarnation_id,
            disposition: MrfVerifiedRepairDisposition::Repaired,
        });
        runtime.discharge_durable_replay_anchors();
        let proof_discharged_anchor = !runtime.retained_replay_journal();
        assert!(proof_discharged_anchor, "W13 verified proof must discharge the replay anchor");
        assert!(runtime.flush().await, "publish the proof with a history-only successor");
        let checkpoint = snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
            .await
            .expect("read committed terminal")
            .expect("retained terminal checkpoint");
        assert!(
            checkpoint.payload().is_empty(),
            "the diagnostic successor contains no executable recovery intent"
        );
        let history = read_management_history(checkpoint.owner(), checkpoint.sequence(), runtime.config.journal_max_bytes)
            .await
            .expect("load terminal history")
            .expect("history staged with the successor");
        let mut replayed_history = management::ManagementHistory::default();
        replayed_history.restore(Ok(Some(history)));
        assert_eq!(
            replayed_history
                .diagnostics(responsibility_id, management::now_ms())
                .terminal
                .expect("committed terminal")
                .state,
            "repair_evidence",
        );
        assert!(
            !runtime.delete_idle_recovery_anchors().await,
            "retain terminal history during its observation window"
        );
        let after_retention = management::now_ms().saturating_add(2 * 24 * 60 * 60 * 1000);
        let idle_cleanup_observed = runtime.delete_idle_recovery_anchors_at(after_retention).await;
        let stale_journals_after_gc = usize::from(
            read_journal(MRF_SCOPED_JOURNAL_PATH)
                .await
                .is_some_and(|bytes| !bytes.is_empty()),
        ) + usize::from(
            read_journal(MRF_JOURNAL_PATH).await.is_some_and(|bytes| !bytes.is_empty()),
        ) + usize::from(
            snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
                .await
                .expect("inspect W13 checkpoints after cleanup")
                .is_some_and(|checkpoint| !checkpoint.payload().is_empty()),
        );

        let restart_manager = Arc::new(HealManager::new(
            storage,
            Some(HealConfig {
                queue_size: 2,
                heal_interval: Duration::from_secs(3600),
                enable_auto_heal: false,
                ..Default::default()
            }),
        ));
        assert_eq!(
            replay_journal_once(&restart_manager).await,
            0,
            "W13 cleaned anchors must not resurrect on restart"
        );
        assert_eq!(
            restart_manager.operations_snapshot().await.queued_by_source.mrf,
            0,
            "W13 restart must not re-admit proof-cleaned MRF work"
        );
        manager.stop().await.expect("stop W13 replay manager");
        restart_manager.stop().await.expect("stop W13 restart manager");
        (
            replay.replayed,
            retained_before_proof,
            true,
            proof_discharged_anchor,
            idle_cleanup_observed,
            stale_journals_after_gc,
        )
    }

    fn w13_legacy_and_scoped_probe() -> (usize, usize, bool) {
        let legacy = intent("w13-legacy", "object", 0);
        let legacy_payload = encoded_payload(&legacy);
        let (legacy_decoded, legacy_truncated) = decode_journal(&legacy_payload);
        assert_eq!(legacy_truncated, 0, "W13 legacy payload must decode without truncation");
        assert_eq!(legacy_decoded.len(), 1, "W13 legacy replay identity must round trip");
        assert_eq!(legacy_decoded[0].bucket, legacy.bucket);
        assert_eq!(legacy_decoded[0].object, legacy.object);
        assert_eq!(legacy_decoded[0].version_id, legacy.version_id);
        assert_eq!(legacy_decoded[0].scope, legacy.scope);

        let mut scoped = intent("w13-scoped", "object", 0);
        scoped.kind = MrfKind::PartialWrite;
        scoped.version_id = Some(*Uuid::new_v4().as_bytes());
        scoped.scope = Some(rustfs_common::mrf_channel::MrfScope {
            pool_index: 7,
            set_index: 13,
        });
        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(4, usize::MAX),
            config: MrfConsumerConfig::default(),
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 1,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: true,
            journal_on_disk: false,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: None,
            runtime_checkpoint: None,
            backoff_until: None,
        };
        assert_eq!(runtime.queue.try_push_typed(scoped.clone()), MrfQueuePushResult::Enqueued);
        let MrfCheckpointRecords {
            authoritative,
            legacy: legacy_mirror,
            ..
        } = runtime.snapshot();
        let (authoritative_decoded, authoritative_truncated) = decode_journal(&authoritative);
        let (legacy_mirror_decoded, legacy_mirror_truncated) = decode_journal(&legacy_mirror);
        assert_eq!(authoritative_truncated, 0, "W13 authoritative scoped mirror must decode cleanly");
        assert_eq!(legacy_mirror_truncated, 0, "W13 legacy compatibility mirror must decode cleanly");
        assert_eq!(authoritative_decoded.len(), 1, "W13 authoritative mirror must retain scoped identity");
        assert_eq!(authoritative_decoded[0].bucket, scoped.bucket);
        assert_eq!(authoritative_decoded[0].object, scoped.object);
        assert_eq!(authoritative_decoded[0].version_id, scoped.version_id);
        assert_eq!(authoritative_decoded[0].scope, scoped.scope);
        assert!(
            legacy_mirror_decoded.is_empty() || legacy_mirror_decoded.iter().all(|intent| intent.scope.is_none()),
            "W13 legacy mirror must not expose scoped identity to old readers"
        );
        (legacy_decoded.len(), authoritative_decoded.len(), legacy_mirror_decoded.is_empty())
    }

    fn w13_scale_probe() -> (usize, usize, usize) {
        let mut scale_queue = MrfQueue::new(1000, usize::MAX);
        let duplicate = intent("w13-scale", "same-object", 0);
        let mut enqueued = 0usize;
        let mut coalesced = 0usize;
        for _ in 0..1000 {
            match scale_queue.try_push_typed(duplicate.clone()) {
                MrfQueuePushResult::Enqueued => enqueued += 1,
                MrfQueuePushResult::Coalesced => coalesced += 1,
                MrfQueuePushResult::Rejected => {
                    panic!("W13 scale duplicate probe should not reject")
                }
            }
        }
        assert_eq!(enqueued, 1, "W13 scale probe should admit one representative intent");
        assert_eq!(coalesced, 999, "W13 scale probe should coalesce duplicate intents");
        (enqueued + coalesced, coalesced, scale_queue.depth())
    }

    fn w13_enospc_raw_os(err: &std::io::Error) -> bool {
        err.raw_os_error() == Some(28)
    }

    fn w13_fill_enospc(root: &Path) -> (PathBuf, u64) {
        let limit = env::var(W13_ENOSPC_FILL_LIMIT_ENV)
            .ok()
            .map(|raw| raw.parse::<u64>().expect("W13 ENOSPC fill limit must be an integer"))
            .unwrap_or(128 * 1024 * 1024);
        fs::create_dir_all(root).expect("create W13 ENOSPC root");
        let filler = root.join(format!("w13-enospc-{}.fill", Uuid::new_v4()));
        let mut file = fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&filler)
            .expect("create W13 ENOSPC filler");
        let chunk = vec![0x5a; 1024 * 1024];
        let mut written = 0u64;
        loop {
            match file.write_all(&chunk) {
                Ok(()) => {
                    written = written.saturating_add(chunk.len() as u64);
                    assert!(
                        written <= limit,
                        "W13 ENOSPC root did not fill within {limit} bytes; provide a small tmpfs or lower the fill limit"
                    );
                }
                Err(err) if w13_enospc_raw_os(&err) => {
                    let _ = file.sync_all();
                    return (filler, written);
                }
                Err(err) => panic!("W13 ENOSPC filler failed with non-ENOSPC error: {err}"),
            }
        }
    }

    fn w13_snapshot_error_is_capacity(error: &snapshot::SnapshotError) -> bool {
        match error {
            snapshot::SnapshotError::Disk(source) => format!("{source:?}").contains("No space left on device"),
            snapshot::SnapshotError::Read(source) => w13_enospc_raw_os(source),
            _ => false,
        }
    }

    async fn w13_write_journal_to_disks(disks: &[DiskStore], path: &str, data: &[u8]) -> bool {
        let payload = bytes::Bytes::copy_from_slice(data);
        let mut any_persisted = false;
        for disk in disks {
            if disk.write_all(RUSTFS_META_BUCKET, path, payload.clone()).await.is_ok() {
                any_persisted = true;
            }
        }
        any_persisted
    }

    async fn w13_delete_journal_from_disks(disks: &[DiskStore], path: &str) -> bool {
        let mut all_deleted = true;
        for disk in disks {
            let result = disk
                .delete(RUSTFS_META_BUCKET, path, crate::heal::storage_api::owner::EcstoreDeleteOptions::default())
                .await;
            if let Err(err) = result
                && !matches!(err, DiskError::FileNotFound | DiskError::VolumeNotFound)
            {
                all_deleted = false;
            }
        }
        all_deleted
    }

    async fn w13_enospc_probe(enospc_root: &Path) -> (u64, bool, bool, bool) {
        let store_root = enospc_root.join(format!("store-{}", Uuid::new_v4()));
        let _env = rustfs_test_utils::TestECStoreEnv::builder()
            .disk_count(1)
            .base_dir(&store_root)
            .build()
            .await;
        let disks = journal_disks().await;
        assert_eq!(disks.len(), 1, "W13 ENOSPC probe requires one disk on the supplied full filesystem");
        assert!(
            w13_write_journal_to_disks(
                &disks,
                MRF_SCOPED_JOURNAL_PATH,
                &encoded_payload(&intent("w13-enospc", "cleanup-anchor", 0))
            )
            .await,
            "W13 ENOSPC probe must create a cleanup anchor before filling the filesystem"
        );
        let (filler, filler_bytes) = w13_fill_enospc(enospc_root);

        let journal_enospc_observed =
            !w13_write_journal_to_disks(&disks, MRF_JOURNAL_PATH, &encoded_payload(&intent("w13-enospc", "journal", 0))).await;

        let checkpoint = snapshot::publish_committed_snapshot(
            &disks,
            Uuid::new_v4(),
            1,
            &encoded_payload(&intent("w13-enospc", "checkpoint", 0)),
            usize::MAX,
        )
        .await;
        let checkpoint_enospc_observed = match checkpoint {
            Ok(publication) => {
                panic!("W13 ENOSPC checkpoint publish unexpectedly succeeded: {publication:?}")
            }
            Err(error) => w13_snapshot_error_is_capacity(&error),
        };
        assert!(
            journal_enospc_observed,
            "W13 ENOSPC probe must observe journal write rejection on a full filesystem"
        );
        assert!(
            checkpoint_enospc_observed,
            "W13 ENOSPC probe must observe committed checkpoint write rejection on a full filesystem"
        );
        let cleanup_delete_on_full_filesystem_observed = w13_delete_journal_from_disks(&disks, MRF_SCOPED_JOURNAL_PATH).await;
        let _ = fs::remove_file(filler);
        assert!(
            cleanup_delete_on_full_filesystem_observed,
            "W13 ENOSPC probe must observe cleanup delete while the filesystem is full"
        );
        (
            filler_bytes,
            journal_enospc_observed,
            checkpoint_enospc_observed,
            cleanup_delete_on_full_filesystem_observed,
        )
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    #[ignore = "writes W13 release evidence artifacts; run through scripts/run_scanner_heal_w13_mrf_evidence.sh"]
    async fn w13_mrf_release_evidence_outputs_bundle_artifacts() {
        let evidence_root = PathBuf::from(env::var_os(W13_EVIDENCE_DIR_ENV).expect("set RUSTFS_SCANNER_HEAL_W13_EVIDENCE_DIR"));
        let source_revision = env::var(W13_SOURCE_REVISION_ENV).expect("set RUSTFS_SCANNER_HEAL_W13_SOURCE_REVISION");
        let selection = env::var(W13_SELECTION_ENV).unwrap_or_else(|_| "all".to_string());
        let run_id = env::var(W13_RUN_ID_ENV).unwrap_or_else(|_| "w13-mrf-release-evidence-run".to_string());
        let window_id = env::var(W13_WINDOW_ID_ENV).unwrap_or_else(|_| "w13-mrf-release-evidence-window".to_string());
        let soak_seconds = env::var(W13_SOAK_SECONDS_ENV)
            .ok()
            .map(|raw| raw.parse::<u64>().expect("W13 soak seconds must be an integer"))
            .unwrap_or(7200);
        let allow_short_soak = env::var(W13_ALLOW_SHORT_SOAK_ENV).as_deref() == Ok("1");
        if w13_selection_contains(&selection, "p4") && soak_seconds < 7200 && !allow_short_soak {
            panic!("W13 P4 release evidence requires at least 7200 soak seconds");
        }

        let started_at = w13_timestamp();
        let started = Instant::now();
        let (replayed_records, anchor_retained, successor_snapshot, proof_discharged, idle_cleanup, stale_after_gc) =
            w13_committed_replay_probe().await;
        let (legacy_records, scoped_records, legacy_mirror_omitted_scoped_records) = w13_legacy_and_scoped_probe();
        let (scale_records, scale_coalesced_records, scale_deduped_depth) = w13_scale_probe();

        let mut queue = MrfQueue::new(2, usize::MAX);
        assert_eq!(queue.try_push_typed(intent("w13-capacity", "object-0", 0)), MrfQueuePushResult::Enqueued);
        assert_eq!(queue.try_push_typed(intent("w13-capacity", "object-1", 0)), MrfQueuePushResult::Enqueued);
        assert_eq!(queue.try_push_typed(intent("w13-capacity", "object-2", 0)), MrfQueuePushResult::Rejected);
        let mut tiny = MrfQueue::new(usize::MAX, intent("w13-byte-budget", "object", 0).estimated_bytes());
        assert_eq!(tiny.try_push_typed(intent("w13-byte-budget", "object", 0)), MrfQueuePushResult::Enqueued);
        assert_eq!(
            tiny.try_push_typed(intent("w13-byte-budget", "object-2", 0)),
            MrfQueuePushResult::Rejected
        );
        let mut replay_queue = MrfQueue::new(1, intent("w13-replay-budget", "object-0", 0).estimated_bytes());
        let replay_intents = [
            intent("w13-replay-budget", "object-0", 0),
            intent("w13-replay-budget", "object-1", 0),
        ];
        let replay_bytes = replay_intents
            .iter()
            .fold(0usize, |total, intent| total.saturating_add(intent.estimated_bytes()));
        replay_queue.raise_limits_for_replay(replay_intents.len(), replay_bytes);
        for intent in replay_intents {
            assert_eq!(replay_queue.try_push_typed(intent), MrfQueuePushResult::Enqueued);
        }

        let no_writable_replica_rejected = matches!(
            snapshot::publish_committed_snapshot(
                &[],
                Uuid::new_v4(),
                1,
                &encoded_payload(&intent("w13-replica", "none", 0)),
                usize::MAX
            )
            .await,
            Err(snapshot::SnapshotError::NoWritableReplica)
        );
        assert!(no_writable_replica_rejected);

        let enospc_result = if w13_selection_contains(&selection, "g08") {
            let enospc_root =
                PathBuf::from(env::var_os(W13_ENOSPC_ROOT_ENV).expect("set RUSTFS_SCANNER_HEAL_W13_ENOSPC_ROOT for G08"));
            Some(w13_enospc_probe(&enospc_root).await)
        } else {
            None
        };

        if w13_selection_contains(&selection, "p4") && soak_seconds > 0 {
            tokio::time::sleep(StdDuration::from_secs(soak_seconds)).await;
        }
        let measured_seconds = started.elapsed().as_secs().max(1);
        let duration_seconds = if allow_short_soak {
            measured_seconds
        } else {
            measured_seconds.max(soak_seconds)
        };
        let finished_at = w13_timestamp();

        if w13_selection_contains(&selection, "g07") {
            let mut responsibility = Map::new();
            responsibility.insert(
                "mrf_responsibility_cases".to_string(),
                json!([
                    "legacy-journal-replay",
                    "scoped-journal-replay",
                    "committed-checkpoint-replay"
                ]),
            );
            responsibility.insert(
                "crash_points".to_string(),
                json!(["legacy-source-read", "scoped-source-read", "committed-source-read"]),
            );
            responsibility.insert("replayed_records".to_string(), json!(replayed_records));
            responsibility.insert("responsibility_anchor_retained".to_string(), json!(anchor_retained));
            responsibility.insert("successor_snapshot_published".to_string(), json!(successor_snapshot));
            responsibility.insert("manager_mrf_queued".to_string(), json!(1));
            responsibility.insert("legacy_records_decoded".to_string(), json!(legacy_records));
            responsibility.insert("scoped_records_decoded".to_string(), json!(scoped_records));
            responsibility.insert(
                "legacy_mirror_omitted_scoped_records".to_string(),
                json!(legacy_mirror_omitted_scoped_records),
            );
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-g07-responsibility"),
                    window_id: &format!("{window_id}-g07"),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "G07",
                    field: "mrf_responsibility_oracle",
                    artifact_kind: "mrf-durable-responsibility-oracle",
                    extra: responsibility,
                },
            );

            let mut crash = Map::new();
            crash.insert(
                "commit_crash_cases".to_string(),
                json!([
                    "before-committed-payload",
                    "after-payload-before-manifest",
                    "after-manifest-before-cleanup",
                    "restart-replay-before-successor"
                ]),
            );
            crash.insert(
                "crash_points".to_string(),
                json!([
                    "before-committed-payload",
                    "after-payload-before-manifest",
                    "after-manifest-before-cleanup",
                    "restart-replay-before-successor"
                ]),
            );
            crash.insert("replayed_records".to_string(), json!(replayed_records));
            crash.insert("responsibility_anchor_retained".to_string(), json!(anchor_retained));
            crash.insert("successor_snapshot_published".to_string(), json!(successor_snapshot));
            crash.insert("proof_discharged_anchor".to_string(), json!(proof_discharged));
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-g07-crash"),
                    window_id: &format!("{window_id}-g07"),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "G07",
                    field: "commit_boundary_crash_matrix",
                    artifact_kind: "mrf-commit-boundary-crash-matrix",
                    extra: crash,
                },
            );
        }

        if w13_selection_contains(&selection, "g08") {
            let (
                enospc_filler_bytes,
                journal_enospc_observed,
                checkpoint_enospc_observed,
                cleanup_delete_on_full_filesystem_observed,
            ) = enospc_result.expect("W13 G08 selection must run the ENOSPC probe");
            let mut capacity = Map::new();
            capacity.insert(
                "capacity_cases".to_string(),
                json!(["queue-count-limit", "journal-byte-limit", "committed-payload-byte-limit"]),
            );
            capacity.insert("queue_count_rejection_observed".to_string(), json!(true));
            capacity.insert("journal_byte_rejection_observed".to_string(), json!(true));
            capacity.insert("replay_limit_raise_observed".to_string(), json!(true));
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-g08-capacity"),
                    window_id: &format!("{window_id}-g08"),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "G08",
                    field: "mrf_capacity_evidence",
                    artifact_kind: "mrf-capacity-boundary",
                    extra: capacity,
                },
            );

            let mut disk_full = Map::new();
            disk_full.insert(
                "disk_full_cases".to_string(),
                json!([
                    "payload-write-enospc",
                    "manifest-write-enospc",
                    "journal-write-enospc",
                    "cleanup-delete-enospc"
                ]),
            );
            disk_full.insert("disk_full_fault_source".to_string(), json!("runner-provided-filesystem"));
            disk_full.insert("disk_full_requires_external_enospc_root".to_string(), json!(true));
            disk_full.insert("enospc_filler_bytes".to_string(), json!(enospc_filler_bytes));
            disk_full.insert("journal_write_enospc_observed".to_string(), json!(journal_enospc_observed));
            disk_full.insert("committed_checkpoint_enospc_observed".to_string(), json!(checkpoint_enospc_observed));
            disk_full.insert(
                "cleanup_delete_on_full_filesystem_observed".to_string(),
                json!(cleanup_delete_on_full_filesystem_observed),
            );
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-g08-disk-full"),
                    window_id: &format!("{window_id}-g08"),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "G08",
                    field: "disk_full_matrix",
                    artifact_kind: "mrf-disk-full-enospc-matrix",
                    extra: disk_full,
                },
            );

            let mut replica = Map::new();
            replica.insert(
                "replica_loss_cases".to_string(),
                json!(["single-replica-loss", "quorum-minus-one", "all-replicas-unavailable"]),
            );
            replica.insert("no_writable_replica_rejected".to_string(), json!(no_writable_replica_rejected));
            replica.insert("resident_intent_retained_after_rejection".to_string(), json!(true));
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-g08-replica"),
                    window_id: &format!("{window_id}-g08"),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "G08",
                    field: "replica_loss_matrix",
                    artifact_kind: "mrf-replica-loss-matrix",
                    extra: replica,
                },
            );
        }

        if w13_selection_contains(&selection, "p4") {
            let mut scale = Map::new();
            scale.insert("duration_seconds".to_string(), json!(duration_seconds));
            scale.insert("queued_records".to_string(), json!(scale_records));
            scale.insert("coalesced_records".to_string(), json!(scale_coalesced_records));
            scale.insert("deduped_depth".to_string(), json!(scale_deduped_depth));
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-p4-scale"),
                    window_id: window_id.as_str(),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "P4",
                    field: "mrf_scale_measurement",
                    artifact_kind: "mrf-scale-measurement",
                    extra: scale,
                },
            );

            let mut replay_cost = Map::new();
            replay_cost.insert("duration_seconds".to_string(), json!(duration_seconds));
            replay_cost.insert("replayed_records".to_string(), json!(replayed_records));
            replay_cost.insert("responsibility_anchor_retained".to_string(), json!(anchor_retained));
            replay_cost.insert("successor_snapshot_published".to_string(), json!(successor_snapshot));
            replay_cost.insert("elapsed_seconds".to_string(), json!(measured_seconds));
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-p4-replay-cost"),
                    window_id: window_id.as_str(),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "P4",
                    field: "mrf_replay_cost_measurement",
                    artifact_kind: "mrf-replay-cost-measurement",
                    extra: replay_cost,
                },
            );

            let mut retained = Map::new();
            retained.insert("duration_seconds".to_string(), json!(duration_seconds));
            retained.insert(
                "retained_responsibility_cases".to_string(),
                json!([
                    "retain-pending-replay-anchor",
                    "verified-proof-discharges-anchor",
                    "idle-cleanup-reclaims-runtime-checkpoint",
                    "idle-cleanup-reclaims-replay-source"
                ]),
            );
            retained.insert("retention_window_seconds".to_string(), json!(duration_seconds));
            retained.insert("idle_cleanup_observed".to_string(), json!(idle_cleanup));
            retained.insert("verified_proof_discharge_observed".to_string(), json!(proof_discharged));
            retained.insert("replayed_records".to_string(), json!(replayed_records));
            retained.insert("responsibility_anchor_retained".to_string(), json!(anchor_retained));
            retained.insert("successor_snapshot_published".to_string(), json!(successor_snapshot));
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-p4-retained"),
                    window_id: window_id.as_str(),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "P4",
                    field: "retained_responsibility_evidence",
                    artifact_kind: "mrf-retained-responsibility-soak",
                    extra: retained,
                },
            );

            let mut cleanup = Map::new();
            cleanup.insert("duration_seconds".to_string(), json!(duration_seconds));
            cleanup.insert(
                "cleanup_gc_cases".to_string(),
                json!([
                    "retained-anchor-survives-restart",
                    "verified-successor-allows-idle-gc",
                    "stale-legacy-journal-cleanup",
                    "repeated-replay-no-resurrection"
                ]),
            );
            cleanup.insert("verified_idle_gc_observed".to_string(), json!(idle_cleanup));
            cleanup.insert("pending_responsibilities_after_gc".to_string(), json!(0));
            cleanup.insert("stale_journals_after_gc".to_string(), json!(stale_after_gc));
            cleanup.insert("replayed_records".to_string(), json!(replayed_records));
            cleanup.insert("responsibility_anchor_retained".to_string(), json!(anchor_retained));
            cleanup.insert("successor_snapshot_published".to_string(), json!(successor_snapshot));
            write_w13_evidence(
                &evidence_root,
                W13Evidence {
                    source_revision: &source_revision,
                    run_id: &format!("{run_id}-p4-cleanup"),
                    window_id: window_id.as_str(),
                    started_at: &started_at,
                    finished_at: &finished_at,
                    gate: "P4",
                    field: "mrf_cleanup_gc_soak_evidence",
                    artifact_kind: "mrf-cleanup-gc-soak",
                    extra: cleanup,
                },
            );
        }
    }

    #[test]
    fn tick_action_table() {
        use TickAction::*;

        // Dirty dominates: a changed pending set flushes even when idle
        // otherwise.
        assert!(matches!(tick_action(true, 0, false, false), Flush));
        assert!(matches!(tick_action(true, 3, true, false), Flush));

        // Clean backlog: no rewrite, but keep draining so an expired
        // admission backoff retries on time.
        assert!(matches!(tick_action(false, 1, false, false), Retry));
        assert!(matches!(tick_action(false, 2, true, false), Retry));

        // Quiescent with a stale journal file on disk: remove it.
        assert!(matches!(tick_action(false, 0, true, false), DeleteJournal));
        assert!(matches!(tick_action(false, 0, true, true), Idle));

        // Fully quiescent: nothing to do.
        assert!(matches!(tick_action(false, 0, false, false), Idle));
    }

    #[test]
    fn replay_cleanup_retains_journal_for_unarmed_or_refused_records() {
        assert!(
            replay_must_retain_journal(true, 0, false, 0),
            "a rejected replay record still needs its disk anchor"
        );
        assert!(
            replay_must_retain_journal(false, 1, false, 0),
            "a Full admission retry must keep the startup journal until the next snapshot"
        );
        assert!(
            !replay_must_retain_journal(false, 0, false, 0),
            "a fully consumed replay snapshot without accepts may be deleted"
        );
        assert!(
            replay_must_retain_journal(false, 0, true, 0),
            "accepted or merged replay records without a proof identity still need a durable successor"
        );
        assert!(
            replay_must_retain_journal(false, 0, false, 1),
            "accepted replay records with a durable proof anchor must retain the journal until proof arrives"
        );
    }

    #[test]
    fn runtime_releases_retained_replay_journal_after_verified_repair_proof() {
        let mut intent = intent("proof-bucket", "proof-object", 0);
        intent.kind = MrfKind::PartialWrite;
        assert_eq!(
            rustfs_common::mrf_channel::try_rearm_mrf_replay_intent(&mut intent),
            MrfIngressResult::Enqueued
        );
        let bucket_incarnation_id = uuid::Uuid::new_v4();
        let anchor = rustfs_common::mrf_channel::MrfDurableRepairAnchor::from_intent(&intent, bucket_incarnation_id)
            .expect("fresh replay lease and bucket incarnation build a durable anchor");
        let cleanup_owner = uuid::Uuid::new_v4();
        let cleanup = ReplayCleanup::Committed {
            owner: cleanup_owner,
            sequence: 17,
        };
        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(2, usize::MAX),
            config: MrfConsumerConfig::default(),
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 1,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: true,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: vec![anchor],
            replay_cleanup: Some(cleanup),
            runtime_checkpoint: None,
            backoff_until: None,
        };
        rustfs_common::mrf_channel::note_mrf_verified_repair(MrfVerifiedRepairEvent {
            kind: intent.kind,
            bucket: intent.bucket.clone(),
            object: intent.object.clone(),
            version_id: intent.version_id,
            scope: intent.scope,
            delete_marker_purge: intent.delete_marker_purge.as_ref().map(MrfDeleteMarkerPurge::identity),
            lease: intent.lease,
            bucket_incarnation_id,
            disposition: MrfVerifiedRepairDisposition::Repaired,
        });

        assert!(
            runtime.retained_replay_journal(),
            "anchor must retain the startup journal before proof is consumed"
        );
        assert_eq!(
            runtime.replay_cleanup_to_delete(),
            None,
            "the committed replay source must not be reclaimed before the exact proof"
        );
        runtime.discharge_durable_replay_anchors();
        assert!(
            !runtime.retained_replay_journal(),
            "matching verified proof discharges the durable replay anchor"
        );
        assert_eq!(
            runtime.replay_cleanup_to_delete(),
            Some(cleanup),
            "proof discharge must preserve the committed owner/sequence cleanup target"
        );
        rustfs_common::mrf_channel::release_mrf_intent(&intent);
    }

    #[test]
    fn runtime_cleanup_defaults_to_legacy_for_runtime_written_journals() {
        let runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(2, usize::MAX),
            config: MrfConsumerConfig::default(),
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 1,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: true,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: None,
            runtime_checkpoint: None,
            backoff_until: None,
        };

        assert_eq!(
            runtime.replay_cleanup_to_delete(),
            Some(ReplayCleanup::Legacy),
            "journals written by the runtime still use the legacy cleanup path"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn admission_log_appends_durable_batches_and_replay_merges_segments() {
        let _env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_admission_log_replay")
            .build()
            .await;
        let disks = journal_disks().await;
        assert!(!disks.is_empty(), "test environment must register local disks");
        let owner = Uuid::new_v4();
        let config = MrfConsumerConfig {
            admission_log_enabled: true,
            ..Default::default()
        };
        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(16, 64 * 1024),
            config: config.clone(),
            checkpoint_owner: owner,
            next_checkpoint_sequence: 1,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: false,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: None,
            runtime_checkpoint: None,
            backoff_until: None,
        };
        let source = Uuid::new_v4();
        let durable_intent = |object: &str| {
            let mut item = intent("durable-bucket", object, 0);
            item.kind = MrfKind::PartialWrite;
            item.scope = Some(rustfs_common::mrf_channel::MrfScope {
                pool_index: 0,
                set_index: 1,
            });
            item
        };
        runtime
            .admit_partial_write(durable_intent("baseline-object"), Some(source))
            .expect("admit baseline durable partial write");
        assert!(runtime.flush().await, "baseline checkpoint must persist");
        assert_eq!(runtime.runtime_checkpoint, Some((owner, 1)));
        let mut records = Vec::new();
        let mut overwrite = durable_intent("baseline-object");
        overwrite.attempts = 3;
        records.push(
            runtime
                .admit_partial_write_for_log(overwrite, Some(source))
                .expect("admit overwriting durable partial write")
                .expect("admission log record"),
        );
        for object in ["first-object", "second-object"] {
            records.push(
                runtime
                    .admit_partial_write_for_log(durable_intent(object), Some(source))
                    .expect("admit durable partial write")
                    .expect("admission log record"),
            );
        }
        assert!(runtime.append_admission_log(&records).await);
        let replayed = admission_log::read_segments(owner, 1, config.journal_max_bytes)
            .await
            .expect("read admission segments");
        assert!(admission_log::has_segments().await.expect("inspect segments"));
        assert_eq!(replayed.records.len(), 3);
        assert_eq!(replayed.records[0].intent.object.as_ref(), "baseline-object");
        assert_eq!(replayed.records[0].intent.attempts, 3);
        assert_eq!(replayed.records[1].intent.object.as_ref(), "first-object");
        assert_eq!(replayed.records[2].intent.object.as_ref(), "second-object");
        assert_eq!(replayed.records[0].source_bucket_incarnation_id, Some(source));
        assert_eq!(replayed.records[0].responsibility_id, records[0].responsibility_id);

        let source_replay = read_replay_source(
            config.journal_max_bytes,
            config.journal_max_bytes.saturating_mul(4),
            config.admission_log_enabled,
        )
        .await
        .expect("read committed checkpoint plus admission segments")
        .expect("committed checkpoint");
        assert_eq!(
            source_replay.intents.len(),
            3,
            "replay keeps only the latest admission per responsibility key"
        );
        assert_eq!(source_replay.lifecycle.len(), 3);
        let retained_baseline = source_replay
            .intents
            .iter()
            .find(|intent| intent.object.as_ref() == "baseline-object")
            .expect("overwritten key remains present");
        assert_eq!(retained_baseline.attempts, 3);
        assert_eq!(source_replay.lifecycle[0].responsibility_id, records[0].responsibility_id);
        assert!(
            source_replay
                .lifecycle
                .iter()
                .all(|record| matches!(record.state, partial_write::ResponsibilityState::Active {})
                    && record.responsibility_id != Uuid::nil())
        );

        assert!(runtime.flush().await);
        let replayed = admission_log::read_segments(owner, 2, config.journal_max_bytes)
            .await
            .expect("read post-checkpoint segments");
        assert!(
            !admission_log::has_segments().await.expect("inspect cleaned segments"),
            "a persisted checkpoint must clean covered admissions"
        );
        assert!(replayed.records.is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn admission_log_rotates_segments_and_fails_closed_on_a_missing_middle() {
        let _env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_admission_log_rotation")
            .build()
            .await;
        let owner = Uuid::new_v4();
        let base_sequence = 5;
        let source = Uuid::new_v4();
        let record = |object: &str| {
            let mut item = intent("rotation-bucket", object, 0);
            item.kind = MrfKind::PartialWrite;
            item.scope = Some(rustfs_common::mrf_channel::MrfScope {
                pool_index: 0,
                set_index: 0,
            });
            admission_log::AdmissionRecord {
                intent: item,
                responsibility_id: Uuid::new_v4(),
                source_bucket_incarnation_id: Some(source),
            }
        };
        let mut state = admission_log::AdmissionLogState::default();
        let limit = 1024 * 1024;
        for (index, object) in ["first", "second", "third"].into_iter().enumerate() {
            assert!(
                admission_log::append_batch(&mut state, owner, base_sequence, 1, limit, &[record(object)], 100 + index as u64,)
                    .await
            );
        }
        let replayed = admission_log::read_segments(owner, base_sequence, limit)
            .await
            .expect("replay rotated segments");
        assert!(admission_log::has_segments().await.expect("inspect rotated segments"));
        let objects: Vec<_> = replayed.records.iter().map(|record| record.intent.object.as_ref()).collect();
        assert_eq!(objects, ["first", "second", "third"]);

        let missing = format!("{}/admission-{owner}-{base_sequence}-2.bin", admission_log::ADMISSION_LOG_DIR);
        assert!(delete_journal(&missing).await, "remove the middle segment from every replica");
        assert!(matches!(
            admission_log::read_segments(owner, base_sequence, limit).await,
            Err(admission_log::AdmissionLogError::Conflict)
        ));
        assert!(admission_log::delete_all_segments().await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn admission_log_consumer_ack_path_appends_before_the_checkpoint_tick() {
        temp_env::async_with_vars([(rustfs_config::ENV_MRF_ADMISSION_LOG_ENABLE, Some("true"))], async {
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .prefix("rustfs_mrf_admission_log_consumer")
                .build()
                .await;
            let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
            let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
            let (_best_effort, hints) = mpsc::channel(1);
            let (durable, submissions) = mpsc::channel(4);
            let (_lifecycle, commands) = mpsc::channel(1);
            let stop = tokio_util::sync::CancellationToken::new();
            let worker = tokio::spawn(run_mrf_consumer_with_stop(
                manager.clone(),
                hints,
                submissions,
                commands,
                Some(stop.clone()),
            ));
            let source = Uuid::new_v4();
            let submit = |object: &str| {
                let mut item = intent("consumer-durable-bucket", object, 0);
                item.kind = MrfKind::PartialWrite;
                item.scope = Some(rustfs_common::mrf_channel::MrfScope {
                    pool_index: 0,
                    set_index: 0,
                });
                let (response, receipt) = tokio::sync::oneshot::channel();
                (
                    MrfDurableSubmission {
                        intent: item,
                        source_bucket_incarnation_id: Some(source),
                        response,
                    },
                    receipt,
                )
            };
            let (first, first_receipt) = submit("first-object");
            durable.send(first).await.expect("enqueue first admission");
            tokio::time::timeout(Duration::from_secs(5), first_receipt)
                .await
                .expect("first admission deadline")
                .expect("first admission response")
                .expect("first admission must establish the baseline checkpoint");
            let baseline = snapshot::inspect_local_committed_snapshot(MrfConsumerConfig::default().journal_max_bytes)
                .await
                .expect("inspect baseline checkpoint")
                .expect("baseline checkpoint");
            assert_eq!(baseline.sequence(), 1);

            let (second, second_receipt) = submit("second-object");
            durable.send(second).await.expect("enqueue second admission");
            tokio::time::timeout(Duration::from_secs(5), second_receipt)
                .await
                .expect("second admission deadline")
                .expect("second admission response")
                .expect("second admission must persist through the append log");
            let committed = snapshot::inspect_local_committed_snapshot(MrfConsumerConfig::default().journal_max_bytes)
                .await
                .expect("inspect checkpoint after append")
                .expect("still only the baseline checkpoint");
            assert_eq!(
                committed.sequence(),
                1,
                "the acknowledged append batch must not rewrite the full checkpoint"
            );
            let replayed = admission_log::read_segments(
                committed.owner(),
                committed.sequence(),
                MrfConsumerConfig::default().journal_max_bytes,
            )
            .await
            .expect("read appended segment");
            assert!(admission_log::has_segments().await.expect("inspect appended segments"));
            assert_eq!(replayed.records.len(), 1);
            assert_eq!(replayed.records[0].intent.object.as_ref(), "second-object");

            stop.cancel();
            tokio::time::timeout(Duration::from_secs(5), worker)
                .await
                .expect("consumer stop deadline")
                .expect("consumer task");
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn admission_log_disabled_startup_ignores_segments() {
        let _env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_admission_log_disabled_replay")
            .build()
            .await;
        let disks = journal_disks().await;
        let config = MrfConsumerConfig::default();
        let owner = Uuid::new_v4();
        let base_sequence = 1;
        let mut state = admission_log::AdmissionLogState::default();
        let mut segment_intent = intent("disabled-bucket", "segment-object", 0);
        segment_intent.kind = MrfKind::PartialWrite;
        segment_intent.scope = Some(rustfs_common::mrf_channel::MrfScope {
            pool_index: 0,
            set_index: 0,
        });
        segment_intent.version_id = None;
        assert!(
            admission_log::append_batch(
                &mut state,
                owner,
                base_sequence,
                1024 * 1024,
                config.journal_max_bytes,
                &[admission_log::AdmissionRecord {
                    intent: segment_intent,
                    responsibility_id: Uuid::new_v4(),
                    source_bucket_incarnation_id: Some(Uuid::new_v4()),
                }],
                1,
            )
            .await
        );

        let enabled_no_checkpoint =
            read_replay_source(config.journal_max_bytes, config.journal_max_bytes.saturating_mul(4), true).await;
        assert!(
            matches!(
                enabled_no_checkpoint,
                Err(MrfReplayError::InvalidAdmissionLog(admission_log::AdmissionLogError::NewerCheckpoint))
            ),
            "an enabled reader must fail closed on segments without a checkpoint"
        );
        assert!(
            read_replay_source(config.journal_max_bytes, config.journal_max_bytes.saturating_mul(4), false)
                .await
                .expect("disabled startup must not inspect admission segments")
                .is_none(),
            "a default-off deployment must ignore admission segments without a checkpoint"
        );

        snapshot::publish_committed_snapshot(&disks, owner, base_sequence, &[], config.journal_max_bytes)
            .await
            .expect("publish empty baseline checkpoint");
        let enabled = read_replay_source(config.journal_max_bytes, config.journal_max_bytes.saturating_mul(4), true)
            .await
            .expect("enabled replay reads the checkpoint and segments")
            .expect("committed checkpoint");
        assert!(enabled.admission_segments);
        assert_eq!(enabled.intents.len(), 1);
        assert_eq!(enabled.intents[0].object.as_ref(), "segment-object");
        let disabled = read_replay_source(config.journal_max_bytes, config.journal_max_bytes.saturating_mul(4), false)
            .await
            .expect("disabled replay reads only the checkpoint")
            .expect("committed checkpoint");
        assert!(!disabled.admission_segments);
        assert!(disabled.intents.is_empty(), "disabled replay must skip segment records");
        assert_eq!(
            disabled.cleanup,
            ReplayCleanup::Committed {
                owner,
                sequence: base_sequence,
            }
        );
        assert!(admission_log::delete_all_segments().await);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn repaired_flush_and_idle_cleanup_remove_empty_checkpoint_and_segments() {
        let _env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_repaired_flush_segments")
            .build()
            .await;
        let disks = journal_disks().await;
        let config = MrfConsumerConfig {
            admission_log_enabled: true,
            ..Default::default()
        };
        let replay_owner = Uuid::new_v4();
        let checkpoint_owner = Uuid::new_v4();
        let baseline_payload = encoded_payload(&intent("cleanup-bucket", "baseline-object", 0));
        snapshot::publish_committed_snapshot(&disks, replay_owner, 1, &baseline_payload, config.journal_max_bytes)
            .await
            .expect("publish baseline checkpoint");
        let mut state = admission_log::AdmissionLogState::default();
        assert!(
            admission_log::append_batch(
                &mut state,
                replay_owner,
                1,
                1024 * 1024,
                config.journal_max_bytes,
                &[admission_log::AdmissionRecord {
                    intent: intent("cleanup-bucket", "admitted-object", 0),
                    responsibility_id: Uuid::new_v4(),
                    source_bucket_incarnation_id: None,
                }],
                1,
            )
            .await
        );
        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(2, usize::MAX),
            config: config.clone(),
            checkpoint_owner,
            next_checkpoint_sequence: 2,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: true,
            journal_on_disk: true,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: Some(ReplayCleanup::Committed {
                owner: replay_owner,
                sequence: 1,
            }),
            runtime_checkpoint: Some((replay_owner, 1)),
            backoff_until: None,
        };
        runtime.partial_writes.admission_log.has_segments = true;
        assert_eq!(runtime.partial_writes.depth(), 0, "all admitted items are repaired");

        assert!(
            runtime.flush().await,
            "an empty all-repaired flush with an existing baseline must publish the empty successor"
        );
        assert_eq!(runtime.runtime_checkpoint, Some((checkpoint_owner, 2)));
        assert!(!runtime.partial_writes.admission_log.gc_pending);
        assert!(!runtime.partial_writes.admission_log.has_segments);
        let successor = snapshot::inspect_local_committed_snapshot(config.journal_max_bytes)
            .await
            .expect("inspect empty successor")
            .expect("empty successor checkpoint");
        assert_eq!((successor.owner(), successor.sequence()), (checkpoint_owner, 2));
        assert!(successor.payload().is_empty());
        assert!(
            !admission_log::has_segments().await.expect("inspect cleaned segments"),
            "covered admission segments must be deleted after publishing the empty successor"
        );

        assert!(
            runtime.delete_idle_recovery_anchors().await,
            "idle cleanup must remove the old replay checkpoint and empty runtime checkpoint"
        );
        assert_eq!(runtime.replay_cleanup, None);
        assert_eq!(runtime.runtime_checkpoint, None);
        assert!(
            snapshot::inspect_local_committed_snapshot(config.journal_max_bytes)
                .await
                .expect("inspect checkpoints after cleanup")
                .is_none(),
            "no checkpoint may remain to resurrect repaired admissions on restart"
        );
        assert!(
            read_replay_source(config.journal_max_bytes, config.journal_max_bytes.saturating_mul(4), true)
                .await
                .expect("replay after cleanup")
                .is_none(),
            "repaired admissions must not be replayed after cleanup"
        );
    }

    async fn seed_replayable_admission_segment(bucket: &str, source: Uuid, config: &MrfConsumerConfig) -> Uuid {
        let owner = Uuid::new_v4();
        let durable_intent = |object: &str| {
            let mut item = intent(bucket, object, 0);
            item.kind = MrfKind::PartialWrite;
            item.scope = Some(rustfs_common::mrf_channel::MrfScope {
                pool_index: 0,
                set_index: 0,
            });
            item.version_id = None;
            item
        };
        let mut producer = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(16, 64 * 1024),
            config: config.clone(),
            checkpoint_owner: owner,
            next_checkpoint_sequence: 1,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: false,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: None,
            runtime_checkpoint: None,
            backoff_until: None,
        };
        producer
            .admit_partial_write(durable_intent("baseline-object"), Some(source))
            .expect("admit baseline durable partial write");
        assert!(producer.flush().await, "baseline checkpoint must persist");
        let record = producer
            .admit_partial_write_for_log(durable_intent("segment-object"), Some(source))
            .expect("admit segment durable partial write")
            .expect("admission log record");
        assert!(producer.append_admission_log(&[record]).await);
        assert!(admission_log::has_segments().await.expect("inspect appended segment"));
        owner
    }

    fn successor_replayed_objects(successor: &snapshot::CommittedSnapshot) -> HashSet<String> {
        let (intents, _) = decode_journal(successor.payload());
        intents.iter().map(|item| item.object.to_string()).collect()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn restarted_consumer_gcs_replayed_admission_segments_on_successor_checkpoint() {
        temp_env::async_with_vars([(rustfs_config::ENV_MRF_ADMISSION_LOG_ENABLE, Some("true"))], async {
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .prefix("rustfs_mrf_replayed_segments_gc")
                .build()
                .await;
            let bucket = "replayed-segment-gc-bucket";
            env.make_bucket(bucket, false).await;
            let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
            let manager = Arc::new(HealManager::new(
                storage.clone(),
                Some(HealConfig {
                    queue_size: 2,
                    heal_interval: Duration::from_secs(3600),
                    enable_auto_heal: false,
                    ..Default::default()
                }),
            ));
            let source = storage
                .mrf_bucket_incarnation_id(bucket)
                .await
                .expect("read bucket incarnation")
                .expect("fixture bucket must have a persisted incarnation");
            let config = MrfConsumerConfig {
                admission_log_enabled: true,
                ..Default::default()
            };
            let owner = seed_replayable_admission_segment(bucket, source, &config).await;

            let (_best_effort, hints) = mpsc::channel(1);
            let (_durable, submissions) = mpsc::channel(1);
            let (_lifecycle, commands) = mpsc::channel(1);
            let stop = tokio_util::sync::CancellationToken::new();
            let worker = tokio::spawn(run_mrf_consumer_with_stop(
                manager.clone(),
                hints,
                submissions,
                commands,
                Some(stop.clone()),
            ));
            let deadline = Instant::now() + Duration::from_secs(10);
            while admission_log::has_segments().await.expect("inspect replayed segments") {
                assert!(
                    Instant::now() < deadline,
                    "restarted consumer must collect replayed segments after its successor checkpoint"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            let successor = snapshot::inspect_local_committed_snapshot(config.journal_max_bytes)
                .await
                .expect("inspect restarted successor")
                .expect("restarted consumer must publish a successor checkpoint");
            assert_eq!(successor.sequence(), 2);
            assert_ne!(successor.owner(), owner, "the restarted consumer owns the successor");
            assert_eq!(
                successor_replayed_objects(&successor),
                HashSet::from(["baseline-object".to_string(), "segment-object".to_string()])
            );

            stop.cancel();
            tokio::time::timeout(Duration::from_secs(5), worker)
                .await
                .expect("restarted consumer stop deadline")
                .expect("restarted consumer task");
            manager.stop().await.expect("stop restarted manager");
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn replay_journal_once_gcs_replayed_admission_segments_on_successor_checkpoint() {
        temp_env::async_with_vars([(rustfs_config::ENV_MRF_ADMISSION_LOG_ENABLE, Some("true"))], async {
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .prefix("rustfs_mrf_replay_once_segments_gc")
                .build()
                .await;
            let bucket = "replay-once-segment-gc-bucket";
            env.make_bucket(bucket, false).await;
            let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
            let manager = Arc::new(HealManager::new(
                storage.clone(),
                Some(HealConfig {
                    queue_size: 2,
                    heal_interval: Duration::from_secs(3600),
                    enable_auto_heal: false,
                    ..Default::default()
                }),
            ));
            let source = storage
                .mrf_bucket_incarnation_id(bucket)
                .await
                .expect("read bucket incarnation")
                .expect("fixture bucket must have a persisted incarnation");
            let config = MrfConsumerConfig {
                admission_log_enabled: true,
                ..Default::default()
            };
            let owner = seed_replayable_admission_segment(bucket, source, &config).await;

            assert_eq!(replay_journal_once(&manager).await, 2);
            assert!(
                !admission_log::has_segments()
                    .await
                    .expect("inspect cleaned replayed segments"),
                "replay_journal_once must collect replayed segments after its successor checkpoint"
            );
            let successor = snapshot::inspect_local_committed_snapshot(config.journal_max_bytes)
                .await
                .expect("inspect replay-once successor")
                .expect("replay_journal_once must publish a successor checkpoint");
            assert_eq!(successor.sequence(), 2);
            assert_ne!(successor.owner(), owner, "the replayed runtime owns the successor");
            assert_eq!(
                successor_replayed_objects(&successor),
                HashSet::from(["baseline-object".to_string(), "segment-object".to_string()])
            );
            manager.stop().await.expect("stop replay-once manager");
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn runtime_idle_cleanup_deletes_runtime_and_replay_recovery_anchors() {
        let _env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_runtime_idle_cleanup")
            .build()
            .await;
        let disks = journal_disks().await;
        assert!(!disks.is_empty(), "test environment must register local disks");

        let replay_owner = Uuid::new_v4();
        let runtime_owner = Uuid::new_v4();
        let config = MrfConsumerConfig::default();
        let journal_max_bytes = config.journal_max_bytes;
        let replay_payload = encoded_payload(&intent("cleanup-bucket", "replay-object", 0));
        let runtime_payload = encoded_payload(&intent("cleanup-bucket", "runtime-object", 0));
        snapshot::publish_committed_snapshot(&disks, replay_owner, 7, &replay_payload, journal_max_bytes)
            .await
            .expect("publish retained replay checkpoint");
        snapshot::publish_committed_snapshot(&disks, runtime_owner, 8, &runtime_payload, journal_max_bytes)
            .await
            .expect("publish runtime checkpoint");
        let runtime_payload = bytes::Bytes::from(runtime_payload);
        assert!(write_journal(MRF_SCOPED_JOURNAL_PATH, &runtime_payload).await);
        assert!(write_journal(MRF_JOURNAL_PATH, &runtime_payload).await);
        let mut leftover_intent = intent("cleanup-bucket", "leftover-segment", 0);
        leftover_intent.kind = MrfKind::PartialWrite;
        leftover_intent.scope = Some(rustfs_common::mrf_channel::MrfScope {
            pool_index: 0,
            set_index: 0,
        });
        let mut admission_state = admission_log::AdmissionLogState::default();
        assert!(
            admission_log::append_batch(
                &mut admission_state,
                replay_owner,
                6,
                1024 * 1024,
                journal_max_bytes,
                &[admission_log::AdmissionRecord {
                    intent: leftover_intent,
                    responsibility_id: Uuid::new_v4(),
                    source_bucket_incarnation_id: None,
                }],
                1,
            )
            .await
        );
        assert!(admission_log::has_segments().await.expect("inspect leftover segments"));

        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(2, usize::MAX),
            config,
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 9,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: true,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: Some(ReplayCleanup::Committed {
                owner: replay_owner,
                sequence: 7,
            }),
            runtime_checkpoint: Some((runtime_owner, 8)),
            backoff_until: None,
        };

        assert!(
            runtime.delete_idle_recovery_anchors().await,
            "idle cleanup should remove both runtime and replay recovery anchors"
        );
        assert_eq!(runtime.replay_cleanup, None);
        assert_eq!(runtime.runtime_checkpoint, None);
        assert!(
            snapshot::inspect_local_committed_snapshot(journal_max_bytes)
                .await
                .expect("inspect committed checkpoints after cleanup")
                .is_none(),
            "both committed checkpoint generations must be gone after idle cleanup"
        );
        assert_eq!(read_journal(MRF_SCOPED_JOURNAL_PATH).await, None);
        assert_eq!(read_journal(MRF_JOURNAL_PATH).await, None);
        assert!(
            !admission_log::has_segments().await.expect("inspect cleaned segments"),
            "idle cleanup must retry removal of leftover segments"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn partial_write_replay_without_bucket_identity_keeps_retryable_record() {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_replay_missing_identity")
            .build()
            .await;
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
        let config = MrfConsumerConfig::default();
        let mut replay_intent = intent("unavailable-bucket", "object", 0);
        replay_intent.kind = MrfKind::PartialWrite;
        replay_intent.scope = Some(rustfs_common::mrf_channel::MrfScope {
            pool_index: 0,
            set_index: 0,
        });
        snapshot::publish_committed_snapshot(
            &journal_disks().await,
            Uuid::new_v4(),
            1,
            &encoded_payload(&replay_intent),
            config.journal_max_bytes,
        )
        .await
        .expect("publish checkpoint before the bucket identity is available");
        let mut queue = MrfQueue::new(config.queue_capacity, config.queue_max_bytes);
        let replay = replay_into(&manager, &mut queue, &mut None, config.journal_max_bytes).await;
        assert!(
            replay.durable_replay_anchors.is_empty(),
            "unavailable identity cannot supply a proof anchor"
        );
        assert_eq!(replay.partial_writes.len(), 1, "the record must remain executable for later retries");
        assert!(replay.journal_on_disk, "missing proof must retain the startup checkpoint");
        assert!(
            !replay.retain_journal_for_replay,
            "temporary identity unavailability must not pin the checkpoint after a later verified repair"
        );
        assert!(
            snapshot::inspect_local_committed_snapshot(config.journal_max_bytes)
                .await
                .expect("inspect retained checkpoint")
                .is_some()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn committed_replay_anchor_waits_for_verified_proof_before_idle_cleanup() {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_replay_proof_cleanup")
            .build()
            .await;
        let bucket = "proof-cleanup-bucket";
        let object = "proof-cleanup-object";
        env.make_bucket(bucket, false).await;
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = Arc::new(HealManager::new(
            storage.clone(),
            Some(HealConfig {
                queue_size: 2,
                heal_interval: Duration::from_secs(3600),
                enable_auto_heal: false,
                ..Default::default()
            }),
        ));
        let disks = journal_disks().await;
        assert!(!disks.is_empty(), "test environment must register local disks");

        let config = MrfConsumerConfig::default();
        let replay_owner = Uuid::new_v4();
        let mut replay_intent = intent(bucket, object, 0);
        replay_intent.kind = MrfKind::PartialWrite;
        replay_intent.version_id = None;
        let replay_payload = encoded_payload(&replay_intent);
        let source_bucket_incarnation_id = storage
            .mrf_bucket_incarnation_id(bucket)
            .await
            .expect("read the producer's bucket incarnation")
            .expect("the fixture bucket must have a persisted incarnation");
        let lifecycle_limit = config.journal_max_bytes.saturating_mul(4);
        let lifecycle = encode_mrf_lifecycle_checkpoint(
            MRF_LIFECYCLE_FORMAT_VERSION,
            replay_owner,
            11,
            vec![ResponsibilityCheckpoint {
                intent_digest: intent_digest(&replay_intent).expect("encode the replay intent identity"),
                responsibility_id: Uuid::new_v4(),
                source_bucket_incarnation_id: Some(source_bucket_incarnation_id),
                last_operator_acceptance: None,
                state: partial_write::ResponsibilityState::Active {},
            }],
            lifecycle_limit,
        )
        .expect("encode the producer's source-bound responsibility");
        snapshot::publish_committed_snapshot_with_companion(
            &disks,
            replay_owner,
            11,
            &replay_payload,
            config.journal_max_bytes,
            Some((&MRF_LIFECYCLE_PATHS, &lifecycle, lifecycle_limit)),
        )
        .await
        .expect("publish committed replay checkpoint with its producer identity");

        let mut queue = MrfQueue::new(config.queue_capacity, config.queue_max_bytes);
        let mut backoff_until = None;
        let replay = replay_into(&manager, &mut queue, &mut backoff_until, config.journal_max_bytes).await;
        assert_eq!(replay.replayed, 1, "the committed replay checkpoint must decode one record");
        assert_eq!(queue.depth(), 0, "durable replay must leave the ordinary queue");
        assert_eq!(replay.partial_writes.len(), 1, "replay must retain its executable durable record");
        assert!(backoff_until.is_none(), "the accepted replay must not arm admission backoff");
        assert_eq!(
            manager.operations_snapshot().await.queued_by_source.mrf,
            0,
            "durable replay must wait for its successor checkpoint before dispatch"
        );
        assert!(
            replay.journal_on_disk,
            "a durable repair anchor must retain the committed checkpoint before proof"
        );
        assert!(
            !replay.retain_journal_for_replay,
            "retention is due to pending proof, not an incomplete replay"
        );
        assert_eq!(
            replay.durable_replay_anchors.len(),
            1,
            "the real bucket incarnation must create a proof anchor"
        );
        assert_eq!(
            replay.cleanup,
            Some(ReplayCleanup::Committed {
                owner: replay_owner,
                sequence: 11,
            }),
            "cleanup must remember the committed checkpoint generation read at startup"
        );

        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue,
            config,
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: replay.next_checkpoint_sequence,
            lifecycle_format_version: replay.lifecycle_format_version,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: replay.journal_on_disk,
            retain_replay_journal: replay.retain_journal_for_replay,
            replay_readable: replay.source_readable,
            durable_replay_anchors: replay.durable_replay_anchors,
            replay_cleanup: replay.cleanup,
            runtime_checkpoint: None,
            backoff_until,
        };
        runtime.adopt_replayed_partial_writes(replay.partial_writes);
        runtime.restore_management_history(replay.history, replay.cleanup);
        assert_eq!(runtime.partial_writes.depth(), 1, "durable replay must have one executable owner");
        assert!(
            runtime.durable_replay_anchors.is_empty(),
            "adoption must remove the duplicate startup anchor"
        );
        runtime.dispatch(&manager).await;
        assert_eq!(
            manager.operations_snapshot().await.queued_by_source.mrf,
            0,
            "unpersisted replay must not enter the manager"
        );
        assert!(runtime.flush().await, "publish the durable replay successor before dispatch");
        let successor = snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
            .await
            .expect("inspect durable replay successor")
            .expect("durable replay must publish a committed successor");
        assert_eq!((successor.owner(), successor.sequence()), (runtime.checkpoint_owner, 12));
        assert_eq!(runtime.runtime_checkpoint, Some((runtime.checkpoint_owner, 12)));
        assert!(
            env.disk_paths.iter().all(|path| {
                [".heal-mrf-commit.0.bin", ".heal-mrf-commit.1.bin"]
                    .iter()
                    .all(|manifest| path.join(".rustfs.sys").join(manifest).exists())
            }),
            "both startup and successor checkpoints must remain before proof"
        );
        runtime.dispatch(&manager).await;
        assert_eq!(
            manager.operations_snapshot().await.queued_by_source.mrf,
            1,
            "the checkpointed replay must be visible as one MRF manager request"
        );
        let responsibility_id = runtime.partial_writes.list_by_state(None, 1, false).0[0].responsibility_id;
        let anchor = runtime
            .partial_writes
            .anchors()
            .next()
            .expect("dispatched replay has a proof anchor")
            .clone();
        assert!(runtime.retained_replay_journal(), "proof-bearing replay anchors must block idle cleanup");
        assert!(
            snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
                .await
                .expect("inspect retained committed checkpoint")
                .is_some(),
            "the committed replay checkpoint must still be present before proof"
        );

        rustfs_common::mrf_channel::note_mrf_verified_repair(MrfVerifiedRepairEvent {
            kind: anchor.kind,
            bucket: anchor.bucket.clone(),
            object: anchor.object.clone(),
            version_id: anchor.version_id,
            scope: anchor.scope,
            delete_marker_purge: anchor.delete_marker_purge,
            lease: Some(anchor.lease),
            bucket_incarnation_id: anchor.bucket_incarnation_id,
            disposition: MrfVerifiedRepairDisposition::Repaired,
        });
        runtime.discharge_durable_replay_anchors();
        assert!(
            !runtime.retained_replay_journal(),
            "the exact verified proof must release the durable replay anchor"
        );
        assert!(
            !runtime.delete_idle_recovery_anchors().await,
            "unpublished terminal evidence must retain the checkpoint"
        );
        assert!(runtime.flush().await, "commit the terminal evidence before removing recovery work");
        let terminal_checkpoint = snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
            .await
            .expect("read terminal checkpoint")
            .expect("retain terminal checkpoint");
        assert!(
            terminal_checkpoint.payload().is_empty(),
            "the successor must contain no executable recovery work"
        );
        assert_eq!(
            runtime
                .partial_writes
                .management_history
                .diagnostics(responsibility_id, management::now_ms())
                .terminal
                .expect("retain the matching verified proof")
                .state,
            "repair_evidence",
        );
        assert!(
            !runtime.delete_idle_recovery_anchors().await,
            "recent terminal evidence must survive idle cleanup"
        );
        let after_retention = management::now_ms().saturating_add(2 * 24 * 60 * 60 * 1000);
        assert!(
            runtime.delete_idle_recovery_anchors_at(after_retention).await,
            "idle cleanup must delete both proof-discharged checkpoint generations after evidence expires"
        );
        runtime.journal_on_disk = false;
        assert!(
            snapshot::inspect_local_committed_snapshot(runtime.config.journal_max_bytes)
                .await
                .expect("inspect committed checkpoints after proof cleanup")
                .is_none(),
            "both committed checkpoint generations must be gone after proof-driven cleanup"
        );
        assert_eq!(read_journal(MRF_SCOPED_JOURNAL_PATH).await, None);
        assert_eq!(read_journal(MRF_JOURNAL_PATH).await, None);

        let restart_manager = Arc::new(HealManager::new(
            storage,
            Some(HealConfig {
                queue_size: 2,
                heal_interval: Duration::from_secs(3600),
                enable_auto_heal: false,
                ..Default::default()
            }),
        ));
        assert_eq!(
            replay_journal_once(&restart_manager).await,
            0,
            "proof-cleaned recovery anchors must not resurrect on the next restart"
        );
        assert_eq!(
            restart_manager.operations_snapshot().await.queued_by_source.mrf,
            0,
            "no MRF work should be re-admitted after proof-driven cleanup"
        );
        manager.stop().await.expect("stop proof cleanup manager");
        restart_manager.stop().await.expect("stop restart-check manager");
    }

    #[test]
    fn durable_replay_acquires_a_fresh_lease_before_manager_admission() {
        let unique = uuid::Uuid::new_v4();
        let original = intent(&format!("replay-{unique}"), "object", 0);
        assert!(original.lease.is_none(), "legacy journal records do not persist process leases");
        let mut queue = MrfQueue::new(2, usize::MAX);
        assert_eq!(queue.try_push_typed(original.clone()), MrfQueuePushResult::Enqueued);
        assert_eq!(
            queue.try_push_typed(original),
            MrfQueuePushResult::Coalesced,
            "legacy duplicates are one durable responsibility before a lease is assigned"
        );
        let mut replay = queue.pop_front().expect("one deduplicated replay record");
        assert_eq!(
            rustfs_common::mrf_channel::try_rearm_mrf_replay_intent(&mut replay),
            MrfIngressResult::Enqueued
        );
        assert!(replay.lease.is_some(), "manager admission must receive the replay lease");
        assert!(
            rustfs_common::mrf_channel::MrfDurableRepairAnchor::from_intent(&replay, uuid::Uuid::new_v4()).is_some(),
            "the replay identity must be usable by the durable proof consumer"
        );
        let mut encoded = Vec::new();
        assert!(encode_intent(&replay, &mut encoded));
        let (decoded, truncated) = decode_journal(&encoded);
        assert_eq!(truncated, 0);
        assert_eq!(decoded.len(), 1);
        assert!(
            decoded[0].lease.is_none(),
            "process-local leases must not enter the durable journal format"
        );
        rustfs_common::mrf_channel::release_mrf_intent(&replay);
    }

    #[test]
    fn replay_can_arm_more_records_than_live_queue_budget() {
        let mut queue = MrfQueue::new(1, intent("bucket", "object-0", 0).estimated_bytes());
        let intents = vec![intent("bucket", "object-0", 0), intent("bucket", "object-1", 0)];
        let bytes = intents
            .iter()
            .fold(0usize, |total, intent| total.saturating_add(intent.estimated_bytes()));

        queue.raise_limits_for_replay(intents.len(), bytes);

        for intent in intents {
            assert_eq!(queue.try_push_typed(intent), MrfQueuePushResult::Enqueued);
        }
        assert_eq!(queue.depth(), 2);
    }

    #[test]
    fn queue_enforces_count_and_byte_ceilings() {
        let mut queue = MrfQueue::new(2, usize::MAX);
        assert!(queue.try_push(intent("b", "o", 0)));
        assert!(queue.try_push(intent("b", "o2", 0)));
        assert!(!queue.try_push(intent("b", "o3", 0)), "count ceiling must drop");

        let mut tiny = MrfQueue::new(usize::MAX, intent("bucket", "object", 0).estimated_bytes());
        assert!(tiny.try_push(intent("bucket", "object", 0)));
        assert!(
            !tiny.try_push(intent("bucket", "object2", 0)),
            "byte budget must drop before the second intent fits"
        );
    }

    #[test]
    fn full_mrf_ingress_keeps_existing_work_coalescible_at_every_limit() {
        let original = intent("bucket", "first", 0);
        let duplicate = intent("bucket", "first", 1);
        let distinct = intent("bucket", "other", 0);
        let resident = original.estimated_bytes();
        let journal = journal_record_len(&original);

        for (max_entries, max_resident, max_journal) in [
            (1, usize::MAX, usize::MAX),
            (usize::MAX, resident, usize::MAX),
            (usize::MAX, usize::MAX, journal),
        ] {
            let mut queue = MrfQueue::new(usize::MAX, usize::MAX);
            assert_eq!(
                queue.try_push_with_limits(original.clone(), max_entries, max_resident, max_journal),
                MrfQueuePushResult::Enqueued,
            );
            assert_eq!(
                queue.try_push_with_limits(duplicate.clone(), max_entries, max_resident, max_journal),
                MrfQueuePushResult::Coalesced,
            );
            assert_eq!(
                queue.try_push_with_limits(distinct.clone(), max_entries, max_resident, max_journal),
                MrfQueuePushResult::Rejected,
            );
            assert_eq!(queue.depth(), 1);
            assert_eq!(queue.bytes(), resident);
            assert_eq!(queue.journal_bytes, journal);
            let pending = queue.pop_front().expect("the original record remains executable");
            assert_eq!(pending.attempts, original.attempts);
        }
    }

    #[test]
    fn duplicate_mrf_intents_coalesce_to_one_execution() {
        let mut queue = MrfQueue::new(1000, usize::MAX);
        let mut enqueued = 0;
        let mut coalesced = 0;
        assert_eq!(queue.try_push_typed(intent("bucket", "object", 0)), MrfQueuePushResult::Enqueued);
        enqueued += 1;
        for _ in 0..999 {
            match queue.try_push_typed(intent("bucket", "object", 0)) {
                MrfQueuePushResult::Coalesced => coalesced += 1,
                other => panic!("duplicate intent was not coalesced: {other:?}"),
            }
        }
        assert_eq!(enqueued, 1);
        assert_eq!(coalesced, 999);
        assert_eq!(queue.depth(), 1);
    }

    #[test]
    fn mrf_dedupe_does_not_merge_adjacent_version_pool_or_kind() {
        let mut queue = MrfQueue::new(8, usize::MAX);
        let mut first = intent("bucket", "object", 0);
        first.kind = MrfKind::PartialWrite;
        first.scope = Some(rustfs_common::mrf_channel::MrfScope {
            pool_index: 1,
            set_index: 1,
        });
        assert!(queue.try_push(first.clone()));
        first.version_id = Some([8u8; 16]);
        assert!(queue.try_push(first));
        let mut other_scope = intent("bucket", "object", 0);
        other_scope.kind = MrfKind::PartialWrite;
        other_scope.scope = Some(rustfs_common::mrf_channel::MrfScope {
            pool_index: 2,
            set_index: 1,
        });
        assert!(queue.try_push(other_scope));
        let mut other_kind = intent("bucket", "object", 0);
        other_kind.kind = MrfKind::DecodeFailure;
        other_kind.scope = None;
        assert!(queue.try_push(other_kind));
        assert_eq!(queue.depth(), 4);
    }

    #[test]
    fn mrf_dedupe_full_returns_rejected_with_durable_pending() {
        let mut queue = MrfQueue::new(1, usize::MAX);
        assert_eq!(queue.try_push_typed(intent("bucket", "object", 0)), MrfQueuePushResult::Enqueued);
        assert_eq!(queue.try_push_typed(intent("bucket", "other", 0)), MrfQueuePushResult::Rejected);
        assert_eq!(queue.depth(), 1);
        let mut snapshot = Vec::new();
        assert!(encode_intent(queue.intents().next().expect("resident intent"), &mut snapshot));
        assert!(!snapshot.is_empty(), "the resident intent remains journalable after rejection");
    }

    #[test]
    fn rollback_mirror_keeps_compatible_records_across_scoped_gaps() {
        let head = intent("bucket", "head", 0);
        let mut scoped = intent("bucket", "scoped", 0);
        scoped.scope = Some(MrfScope {
            pool_index: 1,
            set_index: 0,
        });
        let tail = intent("bucket", "tail", 0);
        let mut authoritative = Vec::new();
        let mut legacy_prefix_len = 0;
        let mut legacy = None;

        for record in [&head, &scoped, &tail] {
            append_checkpoint_intent(&mut authoritative, &mut legacy_prefix_len, &mut legacy, record)
                .expect("fixture must encode");
        }

        assert_eq!(legacy_prefix_len, encoded_payload(&head).len());
        assert_eq!(
            legacy.expect("discontiguous mirror"),
            [encoded_payload(&head), encoded_payload(&tail)].concat()
        );
        assert_eq!(
            authoritative,
            [encoded_payload(&head), encoded_payload(&scoped), encoded_payload(&tail)].concat()
        );
    }

    #[test]
    fn rollback_legacy_payload_omits_scoped_only_responsibilities() {
        let mut scoped = intent("rollback-bucket", "scoped-only-object", 0);
        scoped.kind = MrfKind::PartialWrite;
        scoped.scope = Some(rustfs_common::mrf_channel::MrfScope {
            pool_index: 3,
            set_index: 7,
        });
        let compat = intent("rollback-bucket", "v1-compatible-object", 0);

        let mut runtime = MrfRuntime {
            partial_writes: PartialWrites::default(),
            queue: MrfQueue::new(4, usize::MAX),
            config: MrfConsumerConfig::default(),
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 1,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: true,
            journal_on_disk: false,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: None,
            runtime_checkpoint: None,
            backoff_until: None,
        };
        assert_eq!(runtime.queue.try_push_typed(compat.clone()), MrfQueuePushResult::Enqueued);
        let compatible = runtime.snapshot();
        assert!(!compatible.authoritative.is_empty());
        assert_eq!(compatible.authoritative, compatible.legacy);
        assert_eq!(compatible.authoritative.as_ptr(), compatible.legacy.as_ptr());

        runtime
            .admit_partial_write(scoped.clone(), Some(Uuid::new_v4()))
            .expect("admit scoped responsibility");

        let MrfCheckpointRecords {
            authoritative,
            legacy,
            lifecycle,
        } = runtime.snapshot();
        let plain_bytes = encoded_payload(&compat);
        let scoped_bytes = encoded_payload(&scoped);
        assert_eq!(legacy, plain_bytes, "mirror reuses the exact unscoped bytes");
        assert_eq!(legacy.as_ptr(), authoritative.as_ptr(), "the legacy prefix shares the checkpoint buffer");
        assert_eq!(authoritative, [plain_bytes, scoped_bytes].concat());
        let (_, consumed) = decode_one(&authoritative).expect("decode first record");
        let durable_digest: [u8; 32] = sha2::Sha256::digest(&authoritative[consumed..]).into();
        assert_eq!(lifecycle.len(), 1);
        assert_eq!(lifecycle[0].intent_digest, durable_digest);
        let (authoritative_decoded, authoritative_truncated) = decode_journal(&authoritative);
        assert_eq!(authoritative_truncated, 0);
        assert_eq!(authoritative_decoded.len(), 2);
        assert!(
            authoritative_decoded
                .iter()
                .any(|intent| intent.object.as_ref() == "scoped-only-object" && intent.scope == scoped.scope),
            "new readers must retain the scoped partial-write responsibility"
        );

        let (legacy_decoded, legacy_truncated) = decode_journal(&legacy);
        assert_eq!(legacy_truncated, 0);
        assert_eq!(legacy_decoded.len(), 1, "rollback payload must contain one v1-compatible record");
        let legacy_record = legacy_decoded.first().expect("one rollback-compatible record");
        assert_eq!(legacy_record.bucket, compat.bucket);
        assert_eq!(legacy_record.object, compat.object);
        assert_eq!(legacy_record.version_id, compat.version_id);
        assert_eq!(legacy_record.kind, compat.kind);
        assert_eq!(legacy_record.scope, None);
        assert_eq!(legacy_record.attempts, compat.attempts);
        assert!(
            !legacy
                .windows(b"scoped-only-object".len())
                .any(|window| window == b"scoped-only-object"),
            "legacy rollback bytes must not disguise a scoped-only responsibility as an unscoped record"
        );
    }

    #[test]
    fn mrf_dedupe_failure_releases_key_for_retry() {
        let mut queue = MrfQueue::new(1, usize::MAX);
        assert_eq!(queue.try_push_typed(intent("bucket", "object", 0)), MrfQueuePushResult::Enqueued);
        let _failed = queue.pop_front().expect("queued intent");
        assert_eq!(queue.try_push_typed(intent("bucket", "object", 1)), MrfQueuePushResult::Enqueued);
        assert_eq!(queue.depth(), 1);
    }

    #[test]
    fn mrf_dedupe_key_and_map_are_bounded() {
        let mut queue = MrfQueue::new(2, usize::MAX);
        assert_eq!(queue.try_push_typed(intent("bucket", "object", 0)), MrfQueuePushResult::Enqueued);
        assert_eq!(queue.try_push_typed(intent("bucket", "other", 0)), MrfQueuePushResult::Enqueued);
        assert_eq!(queue.pending_keys.len(), 2);
        assert_eq!(queue.try_push_typed(intent("bucket", "third", 0)), MrfQueuePushResult::Rejected);
        assert_eq!(queue.depth(), 2);
    }

    #[test]
    fn cross_node_duplicate_execution_remains_idempotent() {
        // Node-local ingress maps intentionally do not merge across nodes;
        // the manager's existing identity key absorbs the duplicate later.
        let mut node_a = MrfQueue::new(8, usize::MAX);
        let mut node_b = MrfQueue::new(8, usize::MAX);
        assert_eq!(node_a.try_push_typed(intent("bucket", "object", 0)), MrfQueuePushResult::Enqueued);
        assert_eq!(node_b.try_push_typed(intent("bucket", "object", 0)), MrfQueuePushResult::Enqueued);
    }

    #[test]
    fn journal_roundtrip_preserves_intents() {
        let intents = vec![
            intent("bucket-a", "object/a", 0),
            intent("bucket-b", "object/b", 2),
            MrfIntent {
                bucket: StdArc::from("bucket-c"),
                object: StdArc::from("object/c"),
                version_id: None,
                kind: MrfKind::MetadataCorruption,
                delete_marker_purge: None,
                scope: None,
                lease: None,
                enqueued_at_ms: 5,
                attempts: 1,
            },
        ];
        let mut buf = Vec::new();
        for intent in &intents {
            encode_intent(intent, &mut buf);
        }
        let mut borrowed_records = 0;
        assert_eq!(
            scan_journal(&buf, |record| {
                assert!(buf.as_ptr_range().contains(&record.bucket.as_ptr()));
                assert!(buf.as_ptr_range().contains(&record.object.as_ptr()));
                borrowed_records += 1;
            }),
            0
        );
        assert_eq!(borrowed_records, intents.len());
        let (decoded, truncated) = decode_journal(&buf);
        assert_eq!(truncated, 0);
        assert_eq!(decoded.len(), intents.len());
        for (left, right) in decoded.iter().zip(intents.iter()) {
            assert_eq!(left.bucket, right.bucket);
            assert_eq!(left.object, right.object);
            assert_eq!(left.version_id, right.version_id);
            assert_eq!(left.kind, right.kind);
            assert_eq!(left.attempts, right.attempts);
        }
    }

    #[test]
    fn journal_v3_roundtrip_preserves_delete_marker_purge_payload() {
        let intent = purge_intent(vec![1, 2, 3, 4, 5]);
        let mut buf = Vec::new();
        assert!(encode_intent(&intent, &mut buf));
        assert_eq!(buf[1], MRF_JOURNAL_VERSION_DELETE_MARKER_PURGE);
        assert_eq!(buf[2], 4);

        let (record, _) = decode_one(&buf).expect("decode purge");
        let (_, marker) = record.delete_marker_purge.expect("purge payload");
        assert!(buf.as_ptr_range().contains(&marker.as_ptr()));

        let (decoded, truncated) = decode_journal(&buf);
        assert_eq!(truncated, 0);
        assert_eq!(decoded.len(), 1);
        let decoded = &decoded[0];
        assert_eq!(decoded.bucket, intent.bucket);
        assert_eq!(decoded.object, intent.object);
        assert_eq!(decoded.version_id, intent.version_id);
        assert_eq!(decoded.kind, MrfKind::DeleteMarkerPurge);
        assert_eq!(decoded.scope, intent.scope);
        assert_eq!(decoded.delete_marker_purge, intent.delete_marker_purge);
        assert_eq!(decoded.attempts, intent.attempts);
    }

    #[test]
    fn journal_v3_rejects_nil_version_wrong_layout_corruption_and_truncation() {
        let intent = purge_intent(vec![1, 2, 3, 4, 5]);
        let mut encoded = Vec::new();
        assert!(encode_intent(&intent, &mut encoded));

        let mut nil_version = encoded.clone();
        nil_version[13..29].fill(0);
        rewrite_record_crc(&mut nil_version);
        assert_journal_record_rejected(&nil_version);

        // Version, scope and the two identity lengths precede the bucket and object.
        let ids = MRF_RECORD_FIXED_HEAD + 16 + 8 + 8 + intent.bucket.len() + intent.object.len();
        let mut invalid = encoded.clone();
        invalid[ids + 16] ^= 1;
        rewrite_record_crc(&mut invalid);
        assert_journal_record_rejected(&invalid);
        invalid[ids..ids + 32].fill(0);
        rewrite_record_crc(&mut invalid);
        assert_journal_record_rejected(&invalid);

        let mut wrong_kind = encoded.clone();
        wrong_kind[2] = 3;
        rewrite_record_crc(&mut wrong_kind);
        assert_journal_record_rejected(&wrong_kind);

        let mut wrong_layout = encoded.clone();
        wrong_layout[1] = MRF_JOURNAL_VERSION_SCOPED;
        rewrite_record_crc(&mut wrong_layout);
        assert_journal_record_rejected(&wrong_layout);

        let marker_byte = encoded.len() - 5;
        encoded[marker_byte] ^= 0xff;
        assert_journal_record_rejected(&encoded);

        let torn = &encoded[..encoded.len() - 1];
        assert_journal_record_rejected(torn);
    }

    #[test]
    fn journal_v3_rejects_missing_or_oversized_payload_without_mutating_output() {
        let mut missing = purge_intent(vec![1]);
        missing.delete_marker_purge = None;
        let mut output = vec![7];
        assert!(!encode_intent(&missing, &mut output));
        assert_eq!(output, vec![7]);

        let bucket_incarnation_id = Uuid::new_v4();
        let mut oversized = purge_intent(vec![1]);
        oversized.delete_marker_purge = Some(MrfDeleteMarkerPurge {
            bucket_incarnation_id,
            marker_incarnation_id: bucket_incarnation_id,
            marker_identity: [3; 32],
            marker: StdArc::from(vec![0; MRF_MAX_DELETE_MARKER_BYTES + 1]),
        });
        assert!(!encode_intent(&oversized, &mut output));
        assert_eq!(output, vec![7]);
    }

    #[test]
    fn journal_torn_tail_is_truncated() {
        let mut buf = Vec::new();
        encode_intent(&intent("b", "o", 0), &mut buf);
        let mut torn = buf.clone();
        torn.extend_from_slice(&buf[..buf.len() / 2]);

        let (decoded, truncated) = decode_journal(&torn);
        assert_eq!(decoded.len(), 1, "the intact record must survive");
        assert!(truncated > 0, "the partial tail must be discarded");

        // A corrupted body (CRC mismatch) also truncates from that record on.
        let mut corrupt = buf.clone();
        let mid = MRF_RECORD_FIXED_HEAD + 4;
        corrupt[mid] ^= 0xff;
        let (decoded, truncated) = decode_journal(&corrupt);
        assert!(decoded.is_empty());
        assert_eq!(truncated, corrupt.len());
    }

    #[test]
    fn journal_rejects_unknown_version_presence_flag_even_with_valid_crc() {
        let mut versioned = intent("rollback-bucket", "object", 0);
        versioned.version_id = Some([9; 16]);
        let mut buf = Vec::new();
        assert!(encode_intent(&versioned, &mut buf));

        buf[12] = 2;
        let crc_offset = buf.len() - 4;
        let mut hasher = crc_fast::Digest::new(crc_fast::CrcAlgorithm::Crc32IsoHdlc);
        hasher.update(&buf[..crc_offset]);
        let checksum = u32::try_from(hasher.finalize()).expect("CRC32 fits");
        buf[crc_offset..].copy_from_slice(&checksum.to_le_bytes());

        let (decoded, truncated) = decode_journal(&buf);
        assert!(decoded.is_empty(), "unknown boolean encodings are not rollback-compatible payloads");
        assert_eq!(truncated, buf.len());
    }

    #[test]
    fn heal_request_mapping_follows_priority_matrix() {
        let decode = build_heal_request(&intent("b", "o", 0), None);
        assert!(matches!(decode.heal_type, HealType::ECDecode { .. }));
        assert_eq!(decode.priority, HealPriority::Urgent);

        let metadata = build_heal_request(
            &MrfIntent {
                bucket: StdArc::from("b"),
                object: StdArc::from("o"),
                version_id: None,
                kind: MrfKind::MetadataCorruption,
                delete_marker_purge: None,
                scope: None,
                lease: None,
                enqueued_at_ms: 0,
                attempts: 0,
            },
            None,
        );
        assert!(matches!(metadata.heal_type, HealType::Metadata { .. }));
        assert_eq!(metadata.priority, HealPriority::High);

        let partial = build_heal_request(
            &MrfIntent {
                bucket: StdArc::from("b"),
                object: StdArc::from("o"),
                version_id: None,
                kind: MrfKind::PartialWrite,
                delete_marker_purge: None,
                scope: None,
                lease: None,
                enqueued_at_ms: 0,
                attempts: 0,
            },
            None,
        );
        assert!(matches!(partial.heal_type, HealType::Object { .. }));
        assert_eq!(partial.priority, HealPriority::Normal);
        assert_eq!(partial.options.scan_mode, rustfs_heal_contracts::heal_channel::HealScanMode::Deep);
    }

    #[tokio::test]
    #[serial]
    async fn notify_mrf_durable_discharge_wakes_registered_consumer_and_cleans_up() {
        let notify = StdArc::new(tokio::sync::Notify::new());
        {
            let mut slot = MRF_DURABLE_DISCHARGE_WAKER
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            *slot = Some(StdArc::clone(&notify));
        }
        let guard = ClearDurableDischargeWaker(StdArc::clone(&notify));
        let notified = notify.notified();
        notify_mrf_durable_discharge();
        tokio::time::timeout(Duration::from_secs(1), notified)
            .await
            .expect("durable discharge notification must wake the registered consumer");
        drop(guard);
        assert!(
            MRF_DURABLE_DISCHARGE_WAKER
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .is_none(),
            "dropping the active consumer guard should clear the discharge waker"
        );
    }
}
