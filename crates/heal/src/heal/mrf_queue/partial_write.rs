// Copyright 2026 RustFS Team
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

use super::{
    HealManager, MrfCheckpointBytes, MrfConsumerConfig, MrfDurableRepairAnchor, MrfIntent, MrfKind,
    MrfLegacyRiskAcceptanceRequest, MrfQueueKey, journal_record_len, queue_key, submit_mrf_with_receipt,
};
use crate::sys::{HealClock as _, HealInstant, HealRuntime};
use rustfs_common::mrf_channel::{
    MrfDurableAdmissionError, MrfIngressResult, MrfVerifiedRepairDisposition, MrfVerifiedRepairEvent, release_mrf_intent,
    try_rearm_mrf_replay_intent,
};
use rustfs_heal_contracts::heal_channel::HealAdmissionResult;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque, hash_map::Entry};
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

const MAX_OPERATOR_REASON_BYTES: usize = 1024;
const MAX_OPERATOR_ACTOR_BYTES: usize = 256;
const MAX_OPERATOR_REFERENCE_BYTES: usize = 256;
const LIFECYCLE_CHECKPOINT_RECORD_OVERHEAD_BYTES: usize = 256;
const MAX_UNVERIFIED_RETRY_BACKOFF: Duration = Duration::from_secs(60);
const MRF_RETIREMENT_PROOF_RECHECK_INTERVAL: Duration = Duration::from_secs(5);
const MRF_HELD_ABSENCE_RECHECK_INTERVAL: Duration = Duration::from_secs(60);
const MRF_IDENTITY_PROBE_TIMEOUT: Duration = Duration::from_secs(1);
const MRF_DISPATCH_IDENTITY_START_BUDGET: Duration = Duration::from_secs(1);

pub(super) type BucketGeneration = (Arc<str>, Uuid);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PartialWriteKey {
    identity: MrfQueueKey,
    source_bucket_incarnation_id: Option<Uuid>,
}

impl PartialWriteKey {
    fn new(intent: &MrfIntent, source_bucket_incarnation_id: Option<Uuid>) -> Self {
        Self {
            identity: queue_key(intent),
            source_bucket_incarnation_id,
        }
    }

    fn from_anchor(anchor: &MrfDurableRepairAnchor) -> Self {
        Self {
            identity: MrfQueueKey {
                kind: anchor.kind,
                bucket: anchor.bucket.clone(),
                object: anchor.object.clone(),
                version_id: anchor.version_id,
                scope: anchor.scope,
                delete_marker_purge: anchor.delete_marker_purge,
            },
            source_bucket_incarnation_id: Some(anchor.bucket_incarnation_id),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
pub(super) enum ResponsibilityState {
    Active {},
    // The receipts are the durable evidence. Replay the active obligation and
    // re-inspect them on restart, including when rolling back to a V1 reader.
    #[serde(skip)]
    BlockedDeleteGenerationConflict {
        bucket_incarnation_id: Uuid,
        transaction: Uuid,
        since_ms: u64,
    },
    // Ambiguous legacy delete residue is preserved on disk for operator
    // inspection. Replay the active obligation and re-inspect on restart,
    // including when rolling back to a V1 reader.
    #[serde(skip)]
    BlockedDeleteLegacyAmbiguous {
        bucket_incarnation_id: Uuid,
        since_ms: u64,
    },
    SourceAndCurrentGenerationUnknown {
        since_ms: u64,
        next_probe_at_ms: u64,
        probe_attempts: u32,
    },
    HeldUnverifiedLegacy {
        bucket_incarnation_id: Uuid,
        since_ms: u64,
    },
    LegacyGenerationUnknown {
        observed_bucket_incarnation_id: Uuid,
        detected_at_ms: u64,
    },
    BucketIncarnationChanged {
        source_bucket_incarnation_id: Uuid,
        observed_bucket_incarnation_id: Uuid,
        detected_at_ms: u64,
    },
    OperatorAcceptedUnverified {
        bucket_incarnation_id: Uuid,
        acknowledged_unknown_source_incarnation: bool,
        acknowledged_incarnation_mismatch: bool,
        accepted_at_ms: u64,
        actor: String,
        reason: String,
        reference: String,
        request_id: Uuid,
    },
}

impl ResponsibilityState {
    fn is_parked(&self) -> bool {
        !matches!(self, Self::Active {})
    }

    fn estimated_bytes(&self) -> usize {
        match self {
            Self::Active {} | Self::BlockedDeleteGenerationConflict { .. } | Self::BlockedDeleteLegacyAmbiguous { .. } => 0,
            Self::SourceAndCurrentGenerationUnknown { .. } => 2 * std::mem::size_of::<u64>() + std::mem::size_of::<u32>(),
            Self::HeldUnverifiedLegacy { .. } => std::mem::size_of::<Uuid>() + std::mem::size_of::<u64>(),
            Self::LegacyGenerationUnknown { .. } => std::mem::size_of::<Uuid>() + std::mem::size_of::<u64>(),
            Self::BucketIncarnationChanged { .. } => 2 * std::mem::size_of::<Uuid>() + std::mem::size_of::<u64>(),
            Self::OperatorAcceptedUnverified {
                actor,
                reason,
                reference,
                ..
            } => std::mem::size_of::<Uuid>() * 2 + std::mem::size_of::<u64>() + actor.len() + reason.len() + reference.len(),
        }
    }

    pub(super) fn bucket_incarnation_id(&self) -> Option<Uuid> {
        match self {
            Self::Active {} | Self::SourceAndCurrentGenerationUnknown { .. } => None,
            Self::BlockedDeleteGenerationConflict {
                bucket_incarnation_id, ..
            }
            | Self::BlockedDeleteLegacyAmbiguous {
                bucket_incarnation_id, ..
            }
            | Self::HeldUnverifiedLegacy {
                bucket_incarnation_id, ..
            }
            | Self::OperatorAcceptedUnverified {
                bucket_incarnation_id, ..
            } => Some(*bucket_incarnation_id),
            Self::LegacyGenerationUnknown {
                observed_bucket_incarnation_id,
                ..
            } => Some(*observed_bucket_incarnation_id),
            Self::BucketIncarnationChanged {
                observed_bucket_incarnation_id,
                ..
            } => Some(*observed_bucket_incarnation_id),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ResponsibilityCheckpoint {
    #[serde(serialize_with = "serialize_intent_digest")]
    pub intent_digest: [u8; 32],
    pub responsibility_id: Uuid,
    pub source_bucket_incarnation_id: Option<Uuid>,
    pub last_operator_acceptance: Option<MrfOperatorAcceptance>,
    pub state: ResponsibilityState,
}

fn serialize_intent_digest<S: serde::Serializer>(digest: &[u8; 32], serializer: S) -> Result<S::Ok, S::Error> {
    serializer.serialize_bytes(digest)
}

impl ResponsibilityCheckpoint {
    pub(super) fn is_valid(&self) -> bool {
        if self.responsibility_id.is_nil() || self.source_bucket_incarnation_id.is_some_and(|value| value.is_nil()) {
            return false;
        }
        if self.last_operator_acceptance.as_ref().is_some_and(|audit| {
            validate_operator_audit_fields(&audit.actor, &audit.reason, &audit.reference, audit.request_id).is_err()
                || (self.source_bucket_incarnation_id.is_none() && !audit.acknowledged_unknown_source_incarnation)
        }) {
            return false;
        }
        match &self.state {
            ResponsibilityState::Active {} => true,
            ResponsibilityState::BlockedDeleteGenerationConflict { .. }
            | ResponsibilityState::BlockedDeleteLegacyAmbiguous { .. } => false,
            ResponsibilityState::SourceAndCurrentGenerationUnknown { .. } => self.source_bucket_incarnation_id.is_none(),
            ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id, ..
            } => !bucket_incarnation_id.is_nil() && self.source_bucket_incarnation_id == Some(*bucket_incarnation_id),
            ResponsibilityState::LegacyGenerationUnknown {
                observed_bucket_incarnation_id,
                ..
            } => !observed_bucket_incarnation_id.is_nil() && self.source_bucket_incarnation_id.is_none(),
            ResponsibilityState::BucketIncarnationChanged {
                source_bucket_incarnation_id,
                observed_bucket_incarnation_id,
                ..
            } => {
                !source_bucket_incarnation_id.is_nil()
                    && !observed_bucket_incarnation_id.is_nil()
                    && self.source_bucket_incarnation_id == Some(*source_bucket_incarnation_id)
            }
            ResponsibilityState::OperatorAcceptedUnverified {
                bucket_incarnation_id,
                acknowledged_unknown_source_incarnation,
                acknowledged_incarnation_mismatch,
                actor,
                reason,
                reference,
                request_id,
                ..
            } => {
                !bucket_incarnation_id.is_nil()
                    && self
                        .source_bucket_incarnation_id
                        .is_none_or(|source| source == *bucket_incarnation_id || *acknowledged_incarnation_mismatch)
                    && (self.source_bucket_incarnation_id.is_some() || *acknowledged_unknown_source_incarnation)
                    && validate_operator_audit_fields(actor, reason, reference, *request_id).is_ok()
            }
        }
    }
}

struct Responsibility {
    intent: MrfIntent,
    anchor: Option<MrfDurableRepairAnchor>,
    persisted: bool,
    responsibility_id: Uuid,
    revision: u64,
    source_bucket_incarnation_id: Option<Uuid>,
    last_operator_acceptance: Option<MrfOperatorAcceptance>,
    state: ResponsibilityState,
    retry_queued: bool,
    next_attempt: HealInstant,
    // Process-local pacing does not alter the durable proof obligation.
    attempt_in_flight: bool,
    consecutive_unverified_attempts: u32,
    delete_retry_deferred: bool,
    last_identity_probe_result: Option<&'static str>,
    last_identity_probe_at_ms: Option<u64>,
    first_unresolved_at_ms: Option<u64>,
}

impl Responsibility {
    fn generation_unobserved(&self) -> bool {
        self.source_bucket_incarnation_id.is_none()
            && matches!(
                self.state,
                ResponsibilityState::Active {} | ResponsibilityState::SourceAndCurrentGenerationUnknown { .. }
            )
    }

    fn is_parked(&self) -> bool {
        // Legacy source identity cannot be reconstructed from a bucket name.
        // Derive this hold from the existing durable fields so old checkpoints
        // need no new state tag and replay cannot restart automatic retries.
        self.state.is_parked() || self.generation_unobserved()
    }

    fn defer_unverified_attempt(&mut self, now: HealInstant, base: Duration) {
        self.attempt_in_flight = false;
        self.consecutive_unverified_attempts = self.consecutive_unverified_attempts.saturating_add(1);
        let shift = self.consecutive_unverified_attempts.saturating_sub(1).min(31);
        let ceiling = base
            .saturating_mul(1_u32 << shift)
            .min(base.max(MAX_UNVERIFIED_RETRY_BACKOFF));
        let floor = base.max(ceiling / 2);
        let bytes = self.responsibility_id.as_bytes();
        let seed = u32::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3]])
            .wrapping_add(self.consecutive_unverified_attempts.wrapping_mul(0x9e37_79b9));
        let phase = (seed ^ (seed >> 16)) & u32::from(u16::MAX);
        let ratio = f64::from(phase) / f64::from(u16::MAX);
        self.next_attempt = now + floor + (ceiling - floor).mul_f64(ratio);
    }

    /// A due retry can race a delete waiting for the same missing member.
    /// Yield one admission interval per lease. A ready set may wake it sooner.
    fn defer_delete_retry(
        &mut self,
        anchor: &MrfDurableRepairAnchor,
        now: HealInstant,
        backoff: Duration,
        waiting_for_member: impl FnOnce() -> bool,
    ) -> bool {
        if self.delete_retry_deferred
            || self.attempt_in_flight
            || self.consecutive_unverified_attempts == 0
            || anchor.kind != MrfKind::PartialWrite
            || anchor.version_id.is_some()
            || anchor.scope.is_none()
            || self.source_bucket_incarnation_id != Some(anchor.bucket_incarnation_id)
            || self.anchor.as_ref() != Some(anchor)
            || !waiting_for_member()
        {
            return false;
        }
        self.delete_retry_deferred = true;
        self.next_attempt = now + backoff;
        metrics::counter!("rustfs_heal_mrf_delete_retry_deferred_total").increment(1);
        tracing::debug!(
            target: "rustfs::heal::mrf",
            event = "mrf_delete_retry_deferred",
            responsibility_id = %self.responsibility_id,
            scope = ?anchor.scope,
            reason = "delete_waiting_for_member",
            "Deferred one partial-write retry while delete recovery waits for a member"
        );
        true
    }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct HeldAbsenceBacklog {
    pub due: usize,
    pub oldest_due: Option<HealInstant>,
}

/// The state and scope conditions shared by the probe scheduler and the
/// backlog gauge, so the two cannot drift.
fn is_held_absence_probe_candidate(entry: &Responsibility, now: HealInstant) -> bool {
    matches!(entry.state, ResponsibilityState::HeldUnverifiedLegacy { .. })
        && entry.intent.kind == MrfKind::PartialWrite
        && entry.intent.scope.is_some()
        && entry.intent.version_id.is_none_or(|version| version == [0; 16])
        && !entry.intent.object.ends_with('/')
        && entry.next_attempt <= now
}

/// The bucket generation whose retirement releases this responsibility.
///
/// A bound source is exact. Entries written before incarnations existed carry
/// no source; for them the identity probe's observed generation is the only
/// generation whose deletion can prove the object's bucket is gone. A live
/// generation still refuses retirement.
fn retirement_source(entry: &Responsibility) -> Option<Uuid> {
    entry.source_bucket_incarnation_id.or_else(|| match &entry.state {
        ResponsibilityState::LegacyGenerationUnknown {
            observed_bucket_incarnation_id,
            ..
        } => Some(*observed_bucket_incarnation_id).filter(|incarnation| !incarnation.is_nil()),
        _ => None,
    })
}

#[derive(Debug, Default, PartialEq, Eq)]
pub(super) struct PartialWriteLifecycleSummary {
    pub held_count: usize,
    pub blocked_delete_generation_count: usize,
    pub blocked_delete_legacy_ambiguous_count: usize,
    pub legacy_generation_unknown_count: usize,
    pub bucket_incarnation_changed_count: usize,
    pub operator_accepted_count: usize,
    pub oldest_unverified_legacy_enqueued_at_ms: Option<u64>,
    pub oldest_operator_accepted_at_ms: Option<u64>,
}

// The admission consumer also serves management reads. Keep one ordered
// ID entry per responsibility so even an empty page never scans the backlog.
#[derive(Default)]
struct ResponsibilityIndex {
    active: BTreeMap<Uuid, PartialWriteKey>,
    parked: BTreeMap<Uuid, PartialWriteKey>,
    // Paired with the process-local checkpoint owner. Counts alone cannot
    // detect an in-place transition or an insertion followed by a removal.
    generation: u64,
    held_since: BTreeSet<(u64, Uuid)>,
    accepted_at: BTreeSet<(u64, Uuid)>,
    blocked_generation: usize,
    blocked_legacy: usize,
    generation_unknown: usize,
    incarnation_changed: usize,
}

impl ResponsibilityIndex {
    fn get(&self, id: &Uuid) -> Option<&PartialWriteKey> {
        self.active.get(id).or_else(|| self.parked.get(id))
    }

    fn insert(&mut self, entry: &Responsibility, key: PartialWriteKey) {
        self.generation = self.generation.wrapping_add(1);
        if entry.is_parked() {
            self.parked.insert(entry.responsibility_id, key);
            self.track_parked(entry, true);
        } else {
            self.active.insert(entry.responsibility_id, key);
        }
    }

    fn remove(&mut self, entry: &Responsibility) {
        self.generation = self.generation.wrapping_add(1);
        if entry.is_parked() {
            self.parked.remove(&entry.responsibility_id);
            self.track_parked(entry, false);
        } else {
            self.active.remove(&entry.responsibility_id);
        }
    }

    fn transition(&mut self, entry: &mut Responsibility, state: ResponsibilityState) {
        self.remove(entry);
        entry.revision = entry.revision.wrapping_add(1);
        entry.state = state;
        self.insert(entry, PartialWriteKey::new(&entry.intent, entry.source_bucket_incarnation_id));
    }

    fn track_parked(&mut self, entry: &Responsibility, adding: bool) {
        let timestamp = |set: &mut BTreeSet<_>, time| {
            let key = (time, entry.responsibility_id);
            if adding {
                set.insert(key);
            } else {
                set.remove(&key);
            }
        };
        let count = match &entry.state {
            ResponsibilityState::HeldUnverifiedLegacy { since_ms, .. } => return timestamp(&mut self.held_since, *since_ms),
            ResponsibilityState::OperatorAcceptedUnverified { accepted_at_ms, .. } => {
                return timestamp(&mut self.accepted_at, *accepted_at_ms);
            }
            ResponsibilityState::BlockedDeleteGenerationConflict { .. } => &mut self.blocked_generation,
            ResponsibilityState::BlockedDeleteLegacyAmbiguous { .. } => &mut self.blocked_legacy,
            ResponsibilityState::BucketIncarnationChanged { .. } => &mut self.incarnation_changed,
            // An unbound active record is held until its generation is observed.
            ResponsibilityState::Active {}
            | ResponsibilityState::LegacyGenerationUnknown { .. }
            | ResponsibilityState::SourceAndCurrentGenerationUnknown { .. } => &mut self.generation_unknown,
        };
        if adding {
            *count += 1;
        } else {
            *count -= 1;
        }
    }

    fn summary(&self) -> PartialWriteLifecycleSummary {
        PartialWriteLifecycleSummary {
            held_count: self.held_since.len(),
            blocked_delete_generation_count: self.blocked_generation,
            blocked_delete_legacy_ambiguous_count: self.blocked_legacy,
            legacy_generation_unknown_count: self.generation_unknown,
            bucket_incarnation_changed_count: self.incarnation_changed,
            operator_accepted_count: self.accepted_at.len(),
            oldest_unverified_legacy_enqueued_at_ms: self.held_since.first().map(|(time, _)| *time),
            oldest_operator_accepted_at_ms: self.accepted_at.first().map(|(time, _)| *time),
        }
    }
}

pub(super) struct PendingLifecycleTransition {
    pub history: Option<super::management::HistoryRecords>,
    pub intent: MrfIntent,
    pub record: ResponsibilityCheckpoint,
    pub next_attempt: HealInstant,
}

#[derive(Clone, Copy, Default)]
struct ResponsibilityCost {
    resident: usize,
    checkpoint: MrfCheckpointBytes,
}

impl ResponsibilityCost {
    fn new(intent: &MrfIntent, state: &ResponsibilityState, audit: Option<&MrfOperatorAcceptance>) -> Self {
        // Largest automatic transition: BucketIncarnationChanged, including
        // source incarnation, a 32-octet all-255 digest, maximum timestamp
        // and one comma. The encoding test pins this bound for both formats.
        const LIFECYCLE_RECORD_RESERVE: usize = 536;
        const AUDIT_FIELDS_RESERVE: usize = 256;
        fn audit_bytes(actor: &str, reason: &str, reference: &str) -> usize {
            // JSON may expand one ASCII control byte to a six-byte escape.
            AUDIT_FIELDS_RESERVE + 6 * (actor.len() + reason.len() + reference.len())
        }
        let mut lifecycle = LIFECYCLE_RECORD_RESERVE;
        if let ResponsibilityState::OperatorAcceptedUnverified {
            actor,
            reason,
            reference,
            ..
        } = state
        {
            lifecycle += audit_bytes(actor, reason, reference);
        }
        if let Some(audit) = audit {
            lifecycle += audit_bytes(&audit.actor, &audit.reason, &audit.reference);
        }
        Self {
            resident: PartialWrites::cost_with_state_and_audit(intent, state, audit),
            checkpoint: MrfCheckpointBytes {
                journal: journal_record_len(intent),
                lifecycle,
            },
        }
    }

    fn replace(self, old: Self, new: Self) -> Self {
        Self {
            resident: self.resident.saturating_sub(old.resident).saturating_add(new.resident),
            checkpoint: MrfCheckpointBytes {
                journal: self
                    .checkpoint
                    .journal
                    .saturating_sub(old.checkpoint.journal)
                    .saturating_add(new.checkpoint.journal),
                lifecycle: self
                    .checkpoint
                    .lifecycle
                    .saturating_sub(old.checkpoint.lifecycle)
                    .saturating_add(new.checkpoint.lifecycle),
            },
        }
    }
}

/// Durable storage responsibilities have no guaranteed rediscovery producer.
/// Admission, task failure and retry exhaustion cannot release their records.
#[derive(Default)]
pub(super) struct PartialWrites {
    entries: HashMap<PartialWriteKey, Responsibility>,
    index: ResponsibilityIndex,
    pub(super) management_history: super::management::ManagementHistory,
    retry_order: VecDeque<PartialWriteKey>,
    retry_index: HashSet<PartialWriteKey>,
    identity_probe_order: VecDeque<PartialWriteKey>,
    identity_probe_index: HashSet<PartialWriteKey>,
    retirement_checks: HashMap<BucketGeneration, (HealInstant, bool)>,
    unresolved_generation_candidate: Option<PartialWriteKey>,
    pub(super) pending_lifecycle_transition: Option<PendingLifecycleTransition>,
    pub(super) pending_checkpoint: Option<super::PendingCheckpoint>,
    pub(super) admission_log: super::admission_log::AdmissionLogState,
    cost: ResponsibilityCost,
    pub(super) runtime: HealRuntime,
}

impl PartialWrites {
    pub(super) fn with_runtime(runtime: HealRuntime) -> Self {
        Self {
            runtime,
            ..Self::default()
        }
    }
    pub(super) fn cost(intent: &MrfIntent) -> usize {
        Self::cost_with_state(intent, &ResponsibilityState::Active {})
    }

    pub(super) fn cost_with_state(intent: &MrfIntent, state: &ResponsibilityState) -> usize {
        intent.estimated_bytes()
            + std::mem::size_of::<Responsibility>()
            + 5 * std::mem::size_of::<PartialWriteKey>()
            + std::mem::size_of::<Uuid>()
            // At most one timestamp index entry, including after parking.
            + std::mem::size_of::<(u64, Uuid)>()
            + LIFECYCLE_CHECKPOINT_RECORD_OVERHEAD_BYTES
            // Reserve the observation transition before admitting an intent.
            + state.estimated_bytes().max(std::mem::size_of::<Uuid>() + std::mem::size_of::<u64>())
    }

    pub(super) fn cost_with_state_and_audit(
        intent: &MrfIntent,
        state: &ResponsibilityState,
        audit: Option<&MrfOperatorAcceptance>,
    ) -> usize {
        Self::cost_with_state(intent, state)
            + audit.map_or(0, |audit| audit.actor.len() + audit.reason.len() + audit.reference.len())
    }

    fn entry_cost(entry: &Responsibility) -> ResponsibilityCost {
        ResponsibilityCost::new(&entry.intent, &entry.state, entry.last_operator_acceptance.as_ref())
    }

    #[cfg(test)]
    pub(super) fn admit(
        &mut self,
        intent: MrfIntent,
        capacity: usize,
        byte_budget: usize,
    ) -> Result<(), MrfDurableAdmissionError> {
        self.admit_with_source_incarnation(intent, None, capacity, byte_budget)
    }

    #[cfg(test)]
    pub(super) fn admit_with_source_incarnation(
        &mut self,
        intent: MrfIntent,
        source_bucket_incarnation_id: Option<Uuid>,
        capacity: usize,
        byte_budget: usize,
    ) -> Result<(), MrfDurableAdmissionError> {
        self.admit_with_limits(intent, source_bucket_incarnation_id, capacity, byte_budget, MrfCheckpointBytes::UNLIMITED)
    }

    pub(super) fn admit_with_limits(
        &mut self,
        mut intent: MrfIntent,
        source_bucket_incarnation_id: Option<Uuid>,
        capacity: usize,
        byte_budget: usize,
        checkpoint_budget: MrfCheckpointBytes,
    ) -> Result<(), MrfDurableAdmissionError> {
        if source_bucket_incarnation_id.is_some_and(|incarnation| incarnation.is_nil()) {
            return Err(MrfDurableAdmissionError::InvalidIdentity);
        }
        if try_rearm_mrf_replay_intent(&mut intent) != MrfIngressResult::Enqueued {
            return Err(MrfDurableAdmissionError::InvalidIdentity);
        }
        let key = PartialWriteKey::new(&intent, source_bucket_incarnation_id);
        let previous = self.entries.get(&key);
        let previous_was_held = previous.is_some_and(|entry| entry.is_parked());
        let mut retry_queued = previous.is_some_and(|entry| entry.retry_queued);
        if previous.is_some_and(|entry| entry.intent.lease == intent.lease) {
            return Ok(());
        }
        let old_cost = previous.map_or_else(ResponsibilityCost::default, Self::entry_cost);
        let next_cost = self
            .cost
            .replace(old_cost, ResponsibilityCost::new(&intent, &ResponsibilityState::Active {}, None));
        let exhausted = if previous.is_none() && self.entries.len() >= capacity {
            Some("entry_count")
        } else if next_cost.resident > byte_budget {
            Some("resident_bytes")
        } else if next_cost.checkpoint.journal > checkpoint_budget.journal {
            Some("checkpoint_bytes")
        } else if next_cost.checkpoint.lifecycle > checkpoint_budget.lifecycle {
            Some("lifecycle_bytes")
        } else {
            None
        };
        if let Some(reason) = exhausted {
            metrics::counter!("rustfs_heal_mrf_durable_capacity_rejected_total", "reason" => reason).increment(1);
            return Err(MrfDurableAdmissionError::Full);
        }
        if previous.is_none() || (previous_was_held && !retry_queued) {
            if self.retry_index.insert(key.clone()) {
                self.retry_order.push_back(key.clone());
            }
            retry_queued = true;
        }
        if source_bucket_incarnation_id.is_none() && self.identity_probe_index.insert(key.clone()) {
            self.identity_probe_order.push_back(key.clone());
        }
        if let Some(previous) = previous {
            self.index.remove(previous);
        }
        let responsibility_id = self.runtime.gen_uuid_v4();
        let entry = Responsibility {
            intent,
            anchor: None,
            persisted: false,
            responsibility_id,
            revision: 0,
            source_bucket_incarnation_id,
            last_operator_acceptance: None,
            state: ResponsibilityState::Active {},
            retry_queued,
            next_attempt: self.runtime.now_instant()
                + if source_bucket_incarnation_id.is_none() {
                    MAX_UNVERIFIED_RETRY_BACKOFF
                } else {
                    Duration::ZERO
                },
            attempt_in_flight: false,
            consecutive_unverified_attempts: 0,
            delete_retry_deferred: false,
            last_identity_probe_result: None,
            last_identity_probe_at_ms: None,
            first_unresolved_at_ms: None,
        };
        self.index.insert(&entry, key.clone());
        self.entries.insert(key, entry);
        self.cost = next_cost;
        Ok(())
    }

    pub(super) fn active_admission(
        &self,
        intent: &MrfIntent,
        source_bucket_incarnation_id: Option<Uuid>,
    ) -> Option<super::admission_log::AdmissionRecord> {
        let key = PartialWriteKey::new(intent, source_bucket_incarnation_id);
        let entry = self.entries.get(&key)?;
        matches!(entry.state, ResponsibilityState::Active {}).then(|| super::admission_log::AdmissionRecord {
            intent: entry.intent.clone(),
            responsibility_id: entry.responsibility_id,
            source_bucket_incarnation_id: entry.source_bucket_incarnation_id,
        })
    }

    pub(super) fn mark_admissions_persisted(&mut self, records: &[super::admission_log::AdmissionRecord]) {
        let ids: HashSet<Uuid> = records.iter().map(|record| record.responsibility_id).collect();
        if ids.is_empty() {
            return;
        }
        for entry in self.entries.values_mut() {
            if ids.contains(&entry.responsibility_id) {
                entry.persisted = true;
            }
        }
    }

    pub(super) fn depth(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn bytes(&self) -> usize {
        self.cost.resident
    }

    pub(super) fn checkpoint_bytes(&self) -> MrfCheckpointBytes {
        self.cost.checkpoint
    }

    pub(super) fn intents(&self) -> impl Iterator<Item = &MrfIntent> {
        self.entries.values().map(|entry| &entry.intent)
    }

    pub(super) fn anchors(&self) -> impl Iterator<Item = &MrfDurableRepairAnchor> {
        self.entries.values().filter_map(|entry| entry.anchor.as_ref())
    }

    pub(super) fn plan_maintenance(
        &mut self,
        probe_retirement: bool,
        probe_held: bool,
    ) -> (Option<BucketGeneration>, Option<MrfDurableRepairAnchor>) {
        let now = self.runtime.now_instant();
        let mut due_generation = None;
        let mut oldest_ready = now;
        let mut held = None;
        let mut generations = HashMap::new();
        for (key, entry) in &mut self.entries {
            if !entry.persisted {
                continue;
            }
            if !entry.is_parked() && !entry.attempt_in_flight && entry.intent.kind == MrfKind::PartialWrite {
                oldest_ready = oldest_ready.min(entry.next_attempt);
            }
            let Some(source) = retirement_source(entry) else {
                continue;
            };
            if !MrfDurableRepairAnchor::is_eligible_for_source(&entry.intent, source) {
                continue;
            }
            let bucket = &entry.intent.bucket;
            let retirement = match generations.entry((bucket.as_ref(), source)) {
                Entry::Occupied(previous) => previous.into_mut(),
                Entry::Vacant(generation) => {
                    let (next, retired) = *self.retirement_checks.entry((bucket.clone(), source)).or_insert((now, false));
                    if probe_retirement
                        && !retired
                        && next <= now
                        && due_generation.as_ref().is_none_or(|(_, _, due)| next < *due)
                    {
                        due_generation = Some((bucket.clone(), source, next));
                    }
                    generation.insert(retired.then(Vec::new))
                }
            };
            if let Some(anchors) = retirement {
                if let Some(anchor) = MrfDurableRepairAnchor::from_intent(&entry.intent, source) {
                    // The retirement record also covers responsibilities that
                    // never reached object-heal admission.
                    if entry.anchor.as_ref() != Some(&anchor) {
                        entry.anchor = Some(anchor.clone());
                    }
                    anchors.push(anchor);
                }
                continue;
            }

            if probe_held && is_held_absence_probe_candidate(entry, now) && held.is_none_or(|(_, due)| entry.next_attempt < due) {
                held = Some((key, entry.next_attempt));
            }
        }

        metrics::gauge!("rustfs_heal_mrf_oldest_ready_seconds").set(now.saturating_duration_since(oldest_ready).as_secs_f64());
        self.retirement_checks
            .retain(|(bucket, incarnation), _| generations.contains_key(&(bucket.as_ref(), *incarnation)));
        for anchor in generations.into_values().flatten().flatten() {
            publish_mrf_absence(anchor);
        }

        let retirement = due_generation.and_then(|(bucket, source, _)| {
            let generation = (bucket, source);
            self.retirement_checks.get_mut(&generation)?.0 = now + MRF_RETIREMENT_PROOF_RECHECK_INTERVAL;
            Some(generation)
        });
        let held_key = held.map(|(key, _)| key.clone());
        let held = held_key.and_then(|key| {
            let entry = self.entries.get_mut(&key)?;
            let anchor = MrfDurableRepairAnchor::from_intent(&entry.intent, key.source_bucket_incarnation_id?)?;
            entry.next_attempt = now + MRF_HELD_ABSENCE_RECHECK_INTERVAL;
            entry.anchor = Some(anchor.clone());
            Some(anchor)
        });
        (retirement, held)
    }

    /// Count held legacy responsibilities that are due for the bounded absence
    /// probe, and the oldest scheduled time among them. The scheduler starts at
    /// most one probe per second, so a sustained due count shows probe backlog
    /// rather than records retained by a storage or delete-history check.
    pub(super) fn held_absence_backlog(&self, now: HealInstant) -> HeldAbsenceBacklog {
        let mut backlog = HeldAbsenceBacklog::default();
        for entry in self.entries.values() {
            if !entry.persisted {
                continue;
            }
            let Some(source) = entry.source_bucket_incarnation_id else {
                continue;
            };
            if !MrfDurableRepairAnchor::is_eligible_for_source(&entry.intent, source)
                || self
                    .retirement_checks
                    .get(&(entry.intent.bucket.clone(), source))
                    .is_some_and(|(_, retired)| *retired)
            {
                continue;
            }
            if !is_held_absence_probe_candidate(entry, now) {
                continue;
            }
            backlog.due = backlog.due.saturating_add(1);
            backlog.oldest_due = Some(
                backlog
                    .oldest_due
                    .map_or(entry.next_attempt, |oldest| oldest.min(entry.next_attempt)),
            );
        }
        backlog
    }

    pub(super) fn note_bucket_retired(&mut self, generation: &BucketGeneration) {
        if let Some((_, retired)) = self.retirement_checks.get_mut(generation) {
            *retired = true;
        }
    }

    pub(super) fn note_held_absence_proof(&self, anchor: MrfDurableRepairAnchor) -> bool {
        let key = PartialWriteKey::from_anchor(&anchor);
        if self.entries.get(&key).is_some_and(|entry| {
            entry.persisted
                && matches!(entry.state, ResponsibilityState::HeldUnverifiedLegacy { .. })
                && entry.anchor.as_ref() == Some(&anchor)
        }) {
            publish_mrf_absence(anchor);
            return true;
        }
        false
    }

    pub(super) fn park_unverified_legacy(&mut self, anchor: &MrfDurableRepairAnchor) -> bool {
        let since_ms = self.runtime.now_unix_millis();
        self.park(
            anchor,
            ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id: anchor.bucket_incarnation_id,
                since_ms,
            },
        )
    }

    pub(super) fn park_delete_generation_conflict(&mut self, anchor: &MrfDurableRepairAnchor, transaction: Uuid) -> bool {
        let since_ms = self.runtime.now_unix_millis();
        self.park(
            anchor,
            ResponsibilityState::BlockedDeleteGenerationConflict {
                bucket_incarnation_id: anchor.bucket_incarnation_id,
                transaction,
                since_ms,
            },
        )
    }

    pub(super) fn park_delete_legacy_ambiguous(&mut self, anchor: &MrfDurableRepairAnchor) -> bool {
        let since_ms = self.runtime.now_unix_millis();
        self.park(
            anchor,
            ResponsibilityState::BlockedDeleteLegacyAmbiguous {
                bucket_incarnation_id: anchor.bucket_incarnation_id,
                since_ms,
            },
        )
    }

    fn park(&mut self, anchor: &MrfDurableRepairAnchor, state: ResponsibilityState) -> bool {
        let key = PartialWriteKey::from_anchor(anchor);
        let Some(entry) = self.entries.get_mut(&key) else {
            return false;
        };
        if entry.anchor.as_ref() != Some(anchor)
            || entry.is_parked()
            || anchor.bucket_incarnation_id.is_nil()
            || entry.source_bucket_incarnation_id != Some(anchor.bucket_incarnation_id)
        {
            return false;
        }
        let old_cost = Self::entry_cost(entry);
        self.index.transition(entry, state);
        self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
        true
    }

    pub(super) fn lifecycle_summary(&self) -> PartialWriteLifecycleSummary {
        self.index.summary()
    }

    pub(super) fn checkpoint_records(
        &self,
        mut digest_for: impl FnMut(&MrfIntent) -> Option<[u8; 32]>,
    ) -> Vec<ResponsibilityCheckpoint> {
        let entries = self.entries.values().filter_map(|entry| {
            Some(ResponsibilityCheckpoint {
                intent_digest: digest_for(&entry.intent)?,
                responsibility_id: entry.responsibility_id,
                source_bucket_incarnation_id: entry.source_bucket_incarnation_id,
                last_operator_acceptance: entry.last_operator_acceptance.clone(),
                state: match entry.state {
                    ResponsibilityState::BlockedDeleteGenerationConflict { .. }
                    | ResponsibilityState::BlockedDeleteLegacyAmbiguous { .. } => ResponsibilityState::Active {},
                    _ => entry.state.clone(),
                },
            })
        });
        let mut records = Vec::with_capacity(self.entries.len());
        records.extend(entries);
        records
    }

    pub(super) fn restore_state(&mut self, intent: &MrfIntent, record: &ResponsibilityCheckpoint) -> bool {
        let key = PartialWriteKey::new(intent, record.source_bucket_incarnation_id);
        let Some(entry) = self.entries.get_mut(&key) else {
            return false;
        };
        if !matches!(&entry.state, ResponsibilityState::Active {}) {
            return false;
        }
        let old_cost = Self::entry_cost(entry);
        self.index.remove(entry);
        entry.responsibility_id = record.responsibility_id;
        entry.source_bucket_incarnation_id = record.source_bucket_incarnation_id;
        entry.last_operator_acceptance = record.last_operator_acceptance.clone();
        entry.revision = entry.revision.wrapping_add(1);
        entry.state = record.state.clone();
        self.index.insert(entry, key);
        if let ResponsibilityState::SourceAndCurrentGenerationUnknown {
            next_probe_at_ms,
            probe_attempts,
            ..
        } = &entry.state
        {
            let delay = Duration::from_millis(next_probe_at_ms.saturating_sub(self.runtime.now_unix_millis()))
                .clamp(MRF_RETIREMENT_PROOF_RECHECK_INTERVAL, MAX_UNVERIFIED_RETRY_BACKOFF);
            entry.next_attempt = self.runtime.now_instant() + delay;
            entry.consecutive_unverified_attempts = *probe_attempts;
        }
        self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
        if entry.is_parked() {
            entry.retry_queued = false;
        }
        true
    }

    pub(super) fn intent_for_responsibility(
        &self,
        responsibility_id: Uuid,
    ) -> Option<(MrfIntent, ResponsibilityState, Option<Uuid>)> {
        self.index
            .get(&responsibility_id)
            .and_then(|key| self.entries.get(key))
            .map(|entry| (entry.intent.clone(), entry.state.clone(), entry.source_bucket_incarnation_id))
    }

    pub(super) fn is_active_responsibility(&self, responsibility_id: Uuid) -> bool {
        self.index
            .get(&responsibility_id)
            .and_then(|key| self.entries.get(key))
            .is_some_and(|entry| !entry.is_parked())
    }

    pub(super) fn last_operator_acceptance(&self, responsibility_id: Uuid) -> Option<MrfOperatorAcceptance> {
        self.index
            .get(&responsibility_id)
            .and_then(|key| self.entries.get(key))
            .and_then(|entry| entry.last_operator_acceptance.clone())
    }

    pub(super) fn record_operator_acceptance(
        &mut self,
        byte_budget: usize,
        request: MrfLegacyRiskAcceptanceRequest,
    ) -> Result<(ResponsibilityState, Option<MrfOperatorAcceptance>), &'static str> {
        let MrfLegacyRiskAcceptanceRequest {
            responsibility_id,
            expected_bucket_incarnation_id,
            acknowledge_unknown_source_incarnation,
            acknowledge_incarnation_mismatch,
            actor,
            reason,
            reference,
            request_id,
        } = request;
        validate_operator_audit_fields(&actor, &reason, &reference, request_id)?;
        let entry = self
            .index
            .get(&responsibility_id)
            .and_then(|key| self.entries.get_mut(key))
            .ok_or("responsibility not found or generation changed")?;
        let (current_incarnation, has_incarnation_mismatch) = match &entry.state {
            ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id, ..
            } => (*bucket_incarnation_id, false),
            ResponsibilityState::LegacyGenerationUnknown {
                observed_bucket_incarnation_id,
                ..
            } => (*observed_bucket_incarnation_id, false),
            ResponsibilityState::BucketIncarnationChanged {
                observed_bucket_incarnation_id,
                ..
            } => (*observed_bucket_incarnation_id, true),
            ResponsibilityState::OperatorAcceptedUnverified {
                bucket_incarnation_id: existing_bucket_incarnation_id,
                actor: existing_actor,
                reason: existing_reason,
                reference: existing_reference,
                request_id: existing_request_id,
                acknowledged_unknown_source_incarnation: existing_unknown_ack,
                acknowledged_incarnation_mismatch: existing_mismatch_ack,
                ..
            } if *existing_request_id == request_id
                && *existing_bucket_incarnation_id == expected_bucket_incarnation_id
                && existing_actor == &actor
                && existing_reason == &reason
                && existing_reference == &reference
                && *existing_unknown_ack == acknowledge_unknown_source_incarnation
                && *existing_mismatch_ack == acknowledge_incarnation_mismatch =>
            {
                return Ok((entry.state.clone(), entry.last_operator_acceptance.clone()));
            }
            ResponsibilityState::OperatorAcceptedUnverified {
                request_id: existing_request_id,
                ..
            } if *existing_request_id == request_id => {
                return Err("request ID was reused with different audit fields");
            }
            ResponsibilityState::OperatorAcceptedUnverified { .. } => {
                return Err("a different operator disposition already exists");
            }
            ResponsibilityState::Active {} => {
                return Err("responsibility is not held as unverified legacy");
            }
            ResponsibilityState::BlockedDeleteGenerationConflict { .. } => {
                return Err("delete generation conflict requires recheck");
            }
            ResponsibilityState::BlockedDeleteLegacyAmbiguous { .. } => {
                return Err("ambiguous delete residue requires inspection and recheck");
            }
            ResponsibilityState::SourceAndCurrentGenerationUnknown { .. } => {
                return Err("current bucket incarnation is unresolved");
            }
        };
        if current_incarnation != expected_bucket_incarnation_id {
            return Err("bucket incarnation changed; refresh the responsibility listing");
        }
        if entry.source_bucket_incarnation_id.is_none() && !acknowledge_unknown_source_incarnation {
            return Err("the original bucket incarnation is unknown; explicit acknowledgment is required");
        }
        if has_incarnation_mismatch && !acknowledge_incarnation_mismatch {
            return Err("the source and current bucket incarnations differ; explicit acknowledgment is required");
        }
        let previous = entry.state.clone();
        let previous_acceptance = entry.last_operator_acceptance.clone();
        let old_cost = Self::entry_cost(entry);
        let accepted_at_ms = self.runtime.now_unix_millis();
        let acceptance = MrfOperatorAcceptance {
            accepted_at_ms,
            actor: actor.clone(),
            reason: reason.clone(),
            reference: reference.clone(),
            request_id,
            acknowledged_unknown_source_incarnation: acknowledge_unknown_source_incarnation,
            acknowledged_incarnation_mismatch: acknowledge_incarnation_mismatch,
        };
        let next_state = ResponsibilityState::OperatorAcceptedUnverified {
            bucket_incarnation_id: current_incarnation,
            acknowledged_unknown_source_incarnation: acknowledge_unknown_source_incarnation,
            acknowledged_incarnation_mismatch: acknowledge_incarnation_mismatch,
            accepted_at_ms,
            actor,
            reason,
            reference,
            request_id,
        };
        let next_cost = self
            .cost
            .replace(old_cost, ResponsibilityCost::new(&entry.intent, &next_state, Some(&acceptance)));
        if next_cost.resident > byte_budget {
            return Err("durable responsibility byte budget is exhausted");
        }
        self.index.transition(entry, next_state);
        entry.last_operator_acceptance = Some(acceptance);
        self.cost = next_cost;
        Ok((previous, previous_acceptance))
    }

    pub(super) fn recheck(
        &mut self,
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Uuid,
    ) -> Result<(MrfIntent, ResponsibilityState), &'static str> {
        let entry = self
            .index
            .get(&responsibility_id)
            .and_then(|key| self.entries.get_mut(key))
            .ok_or("responsibility not found or generation changed")?;
        let current_incarnation = entry
            .state
            .bucket_incarnation_id()
            .ok_or("responsibility is not held as unverified legacy")?;
        if entry.source_bucket_incarnation_id.is_none()
            || matches!(&entry.state, ResponsibilityState::LegacyGenerationUnknown { .. })
        {
            return Err("the source bucket incarnation is unknown; targeted recheck is not safe");
        }
        if entry.source_bucket_incarnation_id != Some(expected_bucket_incarnation_id) {
            return Err("source and current bucket incarnations differ; targeted recheck is not safe");
        }
        if matches!(&entry.state, ResponsibilityState::BucketIncarnationChanged { .. }) {
            return Err("source and current bucket incarnations differ; recheck is not safe");
        }
        if matches!(&entry.state, ResponsibilityState::LegacyGenerationUnknown { .. }) {
            return Err("source bucket incarnation is unknown; automatic recheck is not safe");
        }
        if current_incarnation != expected_bucket_incarnation_id {
            return Err("bucket incarnation changed; refresh the responsibility listing");
        }
        let previous = entry.state.clone();
        let old_cost = Self::entry_cost(entry);
        self.index.transition(entry, ResponsibilityState::Active {});
        self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
        entry.persisted = false;
        entry.next_attempt = self.runtime.now_instant();
        entry.attempt_in_flight = false;
        entry.consecutive_unverified_attempts = 0;
        if !entry.retry_queued {
            let key = PartialWriteKey::new(&entry.intent, entry.source_bucket_incarnation_id);
            if self.retry_index.insert(key.clone()) {
                self.retry_order.push_back(key);
            }
            entry.retry_queued = true;
        }
        Ok((entry.intent.clone(), previous))
    }

    fn wake_entry(
        key: &PartialWriteKey,
        entry: &mut Responsibility,
        now: HealInstant,
        in_flight: Option<&HashSet<MrfDurableRepairAnchor>>,
        retry_index: &mut HashSet<PartialWriteKey>,
        retry_order: &mut VecDeque<PartialWriteKey>,
    ) -> bool {
        if entry.is_parked() || !entry.persisted {
            return false;
        }
        let cleared_stale_in_flight = if entry.attempt_in_flight {
            let still_in_flight =
                in_flight.is_none_or(|active| entry.anchor.as_ref().is_some_and(|anchor| active.contains(anchor)));
            if still_in_flight {
                return false;
            }
            entry.attempt_in_flight = false;
            true
        } else {
            false
        };
        if cleared_stale_in_flight || entry.next_attempt > now || entry.consecutive_unverified_attempts > 0 {
            entry.next_attempt = now;
            entry.consecutive_unverified_attempts = 0;
            if !entry.retry_queued && retry_index.insert(key.clone()) {
                retry_order.push_back(key.clone());
                entry.retry_queued = true;
            }
            return true;
        }
        false
    }

    /// Reset exponential retry backoff for active obligations in `(pool, set)`
    /// (plus unscoped obligations) whenever an offline drive returns online.
    pub(super) fn wake_recovered_scopes(
        &mut self,
        recovered_scopes: &HashSet<(u32, u32)>,
        in_flight: Option<&HashSet<MrfDurableRepairAnchor>>,
    ) -> bool {
        self.wake_ready_scopes(recovered_scopes, !recovered_scopes.is_empty(), in_flight)
    }

    pub(super) fn wake_ready_scopes(
        &mut self,
        recovered_scopes: &HashSet<(u32, u32)>,
        include_unscoped: bool,
        in_flight: Option<&HashSet<MrfDurableRepairAnchor>>,
    ) -> bool {
        if recovered_scopes.is_empty() && !include_unscoped {
            return false;
        }
        let now = self.runtime.now_instant();
        let mut woke = false;
        for (key, entry) in &mut self.entries {
            let scope_matches = entry
                .intent
                .scope
                .map_or(include_unscoped, |scope| recovered_scopes.contains(&(scope.pool_index, scope.set_index)));
            if scope_matches && Self::wake_entry(key, entry, now, in_flight, &mut self.retry_index, &mut self.retry_order) {
                woke = true;
            }
        }
        woke
    }

    pub(super) fn wake_all_active_scopes(&mut self, in_flight: Option<&HashSet<MrfDurableRepairAnchor>>) -> bool {
        let now = self.runtime.now_instant();
        let mut woke = false;
        for (key, entry) in &mut self.entries {
            if Self::wake_entry(key, entry, now, in_flight, &mut self.retry_index, &mut self.retry_order) {
                woke = true;
            }
        }
        woke
    }

    pub(super) fn restore_operator_state(
        &mut self,
        responsibility_id: Uuid,
        state: ResponsibilityState,
        last_operator_acceptance: Option<MrfOperatorAcceptance>,
    ) -> bool {
        let Some(entry) = self.index.get(&responsibility_id).and_then(|key| self.entries.get_mut(key)) else {
            return false;
        };
        let old_cost = Self::entry_cost(entry);
        self.index.transition(entry, state);
        entry.last_operator_acceptance = last_operator_acceptance;
        self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
        entry.persisted = true;
        if entry.is_parked() {
            entry.retry_queued = false;
        }
        true
    }

    pub(super) fn list_unverified_legacy(
        &self,
        after: Option<Uuid>,
        limit: usize,
    ) -> (Vec<MrfLegacyResponsibility>, Option<Uuid>) {
        self.list_by_state(after, limit, true)
    }

    pub(super) fn list_by_state(
        &self,
        after: Option<Uuid>,
        limit: usize,
        parked: bool,
    ) -> (Vec<MrfLegacyResponsibility>, Option<Uuid>) {
        use std::ops::Bound::{Excluded, Unbounded};
        let start = after.map_or(Unbounded, Excluded);
        let ids = if parked { &self.index.parked } else { &self.index.active };
        let mut entries = ids
            .range((start, Unbounded))
            .take(limit.saturating_add(1))
            .filter_map(|(_, key)| self.entries.get(key));
        let rows: Vec<_> = entries
            .by_ref()
            .take(limit)
            .map(|entry| self.responsibility_row(entry))
            .collect();
        let next = entries.next().and_then(|_| rows.last().map(|row| row.responsibility_id));
        (rows, next)
    }

    pub(super) fn responsibility(&self, id: Uuid) -> Option<MrfLegacyResponsibility> {
        let entry = self.entries.get(self.index.get(&id)?)?;
        Some(self.responsibility_row(entry))
    }

    pub(super) fn rotate_management_revision(&mut self, id: Uuid) {
        if let Some(entry) = self.index.get(&id).and_then(|key| self.entries.get_mut(key)) {
            entry.revision = entry.revision.wrapping_add(1);
            self.index.generation = self.index.generation.wrapping_add(1);
        }
    }

    pub(super) fn management_generation(&self) -> u64 {
        self.index.generation
    }

    pub(super) fn management_revision(&self, id: Uuid, owner: Uuid) -> Option<String> {
        use sha2::{Digest as _, Sha256};
        let entry = self.entries.get(self.index.get(&id)?)?;
        let row = self.responsibility_row(entry);
        let stable = (
            row.responsibility_id,
            row.bucket,
            row.object,
            row.version_id,
            row.source_bucket_incarnation_id,
            row.bucket_incarnation_id,
            row.pool_index,
            row.set_index,
            row.status,
            row.held_since_ms,
            row.delete_transaction_id,
            row.accepted,
            entry.revision,
            owner,
        );
        let encoded = serde_json::to_vec(&stable).ok()?;
        Some(super::management::format_digest(&Sha256::digest(encoded).into()))
    }

    fn responsibility_row(&self, entry: &Responsibility) -> MrfLegacyResponsibility {
        let (status, bucket_incarnation_id, held_since_ms) = match &entry.state {
            ResponsibilityState::Active {} if entry.generation_unobserved() => ("legacy_generation_unobserved", None, None),
            ResponsibilityState::Active {} => ("active", None, None),
            ResponsibilityState::BlockedDeleteGenerationConflict {
                bucket_incarnation_id,
                since_ms,
                ..
            } => ("blocked_delete_generation_conflict", Some(*bucket_incarnation_id), Some(*since_ms)),
            ResponsibilityState::BlockedDeleteLegacyAmbiguous {
                bucket_incarnation_id,
                since_ms,
            } => ("blocked_delete_legacy_ambiguous", Some(*bucket_incarnation_id), Some(*since_ms)),
            ResponsibilityState::SourceAndCurrentGenerationUnknown { since_ms, .. } => {
                ("source_and_current_generation_unknown", None, Some(*since_ms))
            }
            ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id,
                since_ms,
            } => ("held_unverified_legacy", Some(*bucket_incarnation_id), Some(*since_ms)),
            ResponsibilityState::LegacyGenerationUnknown {
                observed_bucket_incarnation_id,
                detected_at_ms,
            } => ("legacy_generation_unknown", Some(*observed_bucket_incarnation_id), Some(*detected_at_ms)),
            ResponsibilityState::BucketIncarnationChanged {
                observed_bucket_incarnation_id,
                detected_at_ms,
                ..
            } => ("bucket_incarnation_changed", Some(*observed_bucket_incarnation_id), Some(*detected_at_ms)),
            ResponsibilityState::OperatorAcceptedUnverified {
                bucket_incarnation_id, ..
            } => ("operator_accepted_unverified", Some(*bucket_incarnation_id), None),
        };
        MrfLegacyResponsibility {
            responsibility_id: entry.responsibility_id,
            bucket: entry.intent.bucket.to_string(),
            object: entry.intent.object.to_string(),
            source_bucket_incarnation_id: entry.source_bucket_incarnation_id,
            version_id: entry
                .intent
                .version_id
                .and_then(|bytes| Uuid::from_slice(&bytes).ok())
                .filter(|version| !version.is_nil())
                .map(|version| version.to_string()),
            pool_index: entry.intent.scope.map(|scope| scope.pool_index),
            set_index: entry.intent.scope.map(|scope| scope.set_index),
            bucket_incarnation_id,
            enqueued_at_ms: entry.intent.enqueued_at_ms,
            status: status.to_string(),
            held_since_ms,
            delete_transaction_id: match entry.state {
                ResponsibilityState::BlockedDeleteGenerationConflict { transaction, .. } => Some(transaction),
                _ => None,
            },
            accepted: entry.last_operator_acceptance.clone(),
            last_identity_probe_result: entry.last_identity_probe_result.map(str::to_string),
            last_identity_probe_at_ms: entry.last_identity_probe_at_ms,
            next_identity_probe_at_ms: entry.generation_unobserved().then(|| {
                self.runtime.now_unix_millis().saturating_add(
                    u64::try_from(
                        entry
                            .next_attempt
                            .saturating_duration_since(self.runtime.now_instant())
                            .as_millis(),
                    )
                    .unwrap_or(u64::MAX),
                )
            }),
        }
    }

    pub(super) fn replace_observed_incarnation(
        &mut self,
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Option<Uuid>,
        observed_bucket_incarnation_id: Uuid,
        source_bucket_incarnation_id: Option<Uuid>,
    ) -> Result<(ResponsibilityState, Option<MrfOperatorAcceptance>), &'static str> {
        let entry = self
            .index
            .get(&responsibility_id)
            .and_then(|key| self.entries.get_mut(key))
            .ok_or("responsibility not found or generation changed")?;
        if entry.state.bucket_incarnation_id() != expected_bucket_incarnation_id {
            return Err("responsibility changed; refresh the listing");
        }
        if observed_bucket_incarnation_id.is_nil()
            || expected_bucket_incarnation_id.is_some_and(|id| id.is_nil())
            || (expected_bucket_incarnation_id.is_none() && !entry.generation_unobserved())
            || entry.source_bucket_incarnation_id != source_bucket_incarnation_id
        {
            return Err("responsibility identity changed; refresh the listing");
        }
        let previous = entry.state.clone();
        let previous_acceptance = entry.last_operator_acceptance.clone();
        if source_bucket_incarnation_id.is_some_and(|source| source != observed_bucket_incarnation_id) {
            let old_cost = Self::entry_cost(entry);
            self.index.transition(
                entry,
                ResponsibilityState::BucketIncarnationChanged {
                    source_bucket_incarnation_id: match source_bucket_incarnation_id {
                        Some(source) => source,
                        None => {
                            return Err("source incarnation changed while refreshing responsibility");
                        }
                    },
                    observed_bucket_incarnation_id,
                    detected_at_ms: self.runtime.now_unix_millis(),
                },
            );
            self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
            entry.retry_queued = false;
        } else if source_bucket_incarnation_id.is_none() {
            let old_cost = Self::entry_cost(entry);
            let detected_at_ms = match entry.state {
                ResponsibilityState::SourceAndCurrentGenerationUnknown { since_ms, .. }
                | ResponsibilityState::LegacyGenerationUnknown {
                    detected_at_ms: since_ms,
                    ..
                } => since_ms,
                _ => self.runtime.now_unix_millis(),
            };
            self.index.transition(
                entry,
                ResponsibilityState::LegacyGenerationUnknown {
                    observed_bucket_incarnation_id,
                    detected_at_ms,
                },
            );
            self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
            entry.retry_queued = false;
        }
        Ok((previous, previous_acceptance))
    }

    pub(super) fn take_unresolved_generation_candidate(&mut self) -> Option<PendingLifecycleTransition> {
        let key = self.unresolved_generation_candidate.take()?;
        let entry = self.entries.get(&key)?;
        if !entry.persisted
            || entry.source_bucket_incarnation_id.is_some()
            || !matches!(entry.state, ResponsibilityState::Active {})
        {
            return None;
        }
        let since_ms = entry.first_unresolved_at_ms?;
        let now_instant = self.runtime.now_instant();
        let next_probe_at_ms = self.runtime.now_unix_millis().saturating_add(
            u64::try_from(entry.next_attempt.saturating_duration_since(now_instant).as_millis()).unwrap_or(u64::MAX),
        );
        Some(PendingLifecycleTransition {
            history: None,
            intent: entry.intent.clone(),
            record: ResponsibilityCheckpoint {
                intent_digest: super::intent_digest(&entry.intent)?,
                responsibility_id: entry.responsibility_id,
                source_bucket_incarnation_id: None,
                last_operator_acceptance: entry.last_operator_acceptance.clone(),
                state: ResponsibilityState::SourceAndCurrentGenerationUnknown {
                    since_ms,
                    next_probe_at_ms,
                    probe_attempts: entry.consecutive_unverified_attempts,
                },
            },
            next_attempt: now_instant,
        })
    }

    pub(super) fn mark_persisted(&mut self) {
        for entry in self.entries.values_mut() {
            entry.persisted = true;
        }
    }

    pub(super) async fn dispatch_collecting_lifecycle_change(
        &mut self,
        manager: &HealManager,
        config: &MrfConsumerConfig,
    ) -> bool {
        let now = self.runtime.now_instant();
        let mut lifecycle_changed = self.probe_unknown_generation(manager, config).await;
        if self.retry_order.is_empty() {
            return lifecycle_changed;
        }
        let cooling_sets = manager.read_quorum_cooling_sets(self.runtime.now_instant());
        // Exclude already-owned sets before spending a standby slot. Otherwise
        // a busy first set could take the only slot on every small replay batch.
        let mut in_flight = None;
        if !cooling_sets.is_empty() {
            in_flight = manager.try_in_flight_durable_mrf_anchors();
        }
        let ready = self.ready_keys_for_sets(now, config.replay_batch, &cooling_sets, in_flight.as_ref());
        if ready.is_empty() {
            return lifecycle_changed;
        }
        if cooling_sets.is_empty() {
            in_flight = manager.try_in_flight_durable_mrf_anchors();
        }
        let identity_cutoff = self.runtime.now_instant() + MRF_DISPATCH_IDENTITY_START_BUDGET;
        let mut observed_buckets = HashMap::new();
        for key in &ready {
            let Some(entry) = self.entries.get_mut(key) else {
                continue;
            };
            if entry.attempt_in_flight
                && let Some(in_flight) = in_flight.as_ref()
            {
                if entry.anchor.as_ref().is_some_and(|anchor| in_flight.contains(anchor)) {
                    entry.next_attempt = self.runtime.now_instant() + config.admission_backoff;
                    continue;
                }
                // A terminal attempt without proof remains owned by the journal.
                // Count that completion once, rather than once per consumer tick.
                entry.defer_unverified_attempt(self.runtime.now_instant(), config.admission_backoff);
                continue;
            }
            if in_flight.is_none() && Self::is_cooled_partial_write(entry, &cooling_sets) {
                metrics::counter!("rustfs_heal_mrf_cooldown_skips_total").increment(1);
                continue;
            }
            // The observation belongs to this batch. The storage repair
            // still acquires its own fence for the expected incarnation.
            let observed = if let Some(purge) = entry.intent.delete_marker_purge.as_ref() {
                Some(purge.bucket_incarnation_id)
            } else {
                let bucket = key.identity.bucket.as_ref();
                match observed_buckets.entry(bucket) {
                    Entry::Occupied(observation) => *observation.get(),
                    Entry::Vacant(observation) => {
                        if self.runtime.now_instant() >= identity_cutoff {
                            // Leave unexamined work due in the rotated retry queue.
                            continue;
                        }
                        let incarnation = manager.mrf_bucket_incarnation_id(bucket).await.ok().flatten();
                        *observation.insert(incarnation)
                    }
                }
            };
            if let Some(anchor) = observed.and_then(|incarnation| MrfDurableRepairAnchor::from_intent(&entry.intent, incarnation))
            {
                if let Some(source_bucket_incarnation_id) = entry.source_bucket_incarnation_id
                    && source_bucket_incarnation_id != anchor.bucket_incarnation_id
                {
                    let old_cost = Self::entry_cost(entry);
                    let detected_at_ms = self.runtime.now_unix_millis();
                    self.index.transition(
                        entry,
                        ResponsibilityState::BucketIncarnationChanged {
                            source_bucket_incarnation_id,
                            observed_bucket_incarnation_id: anchor.bucket_incarnation_id,
                            detected_at_ms,
                        },
                    );
                    self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
                    entry.retry_queued = false;
                    lifecycle_changed = true;
                    continue;
                }
                if entry.defer_delete_retry(&anchor, self.runtime.now_instant(), config.admission_backoff, || {
                    manager.mrf_delete_waiting_for_member(&anchor)
                }) {
                    continue;
                }
                entry.anchor = Some(anchor.clone());
                // Proofless legacy results stay owned by the durable journal;
                // the lifecycle checkpoint determines whether this process
                // retries or waits for an explicit operator action.
                let admission = submit_mrf_with_receipt(manager, &entry.intent, Some(anchor)).await;
                let attempt_now = self.runtime.now_instant();
                entry.next_attempt = attempt_now + config.admission_backoff;
                match admission {
                    Ok(receipt) => {
                        let admitted = receipt.result.is_admitted();
                        entry.attempt_in_flight |= admitted;
                        self.management_history.record_attempt(
                            entry.responsibility_id,
                            super::management::MrfManagementAttempt {
                                task_id: admitted.then_some(receipt.task_id),
                                source: "mrf".into(),
                                admission: receipt.result.result_label().into(),
                                observed_at_ms: self.runtime.now_unix_millis(),
                                task_source: (receipt.result == HealAdmissionResult::Accepted).then(|| "mrf".into()),
                                task_status: None,
                            },
                        );
                    }
                    Err(_) => entry.defer_unverified_attempt(attempt_now, config.admission_backoff),
                }
            } else {
                entry.defer_unverified_attempt(self.runtime.now_instant(), config.admission_backoff);
            }
        }
        lifecycle_changed
    }

    async fn probe_unknown_generation(&mut self, manager: &HealManager, config: &MrfConsumerConfig) -> bool {
        self.unresolved_generation_candidate = None;
        if config.replay_batch == 0 {
            return false;
        }
        let now = self.runtime.now_instant();
        // At most one bounded identity lookup per dispatch round. These keys
        // never enter the object-heal retry path or acquire a repair anchor.
        for _ in 0..self.identity_probe_order.len().min(config.replay_batch) {
            let Some(key) = self.identity_probe_order.pop_front() else {
                break;
            };
            self.identity_probe_index.remove(&key);
            let Some(entry) = self.entries.get_mut(&key) else {
                continue;
            };
            if !entry.generation_unobserved() {
                continue;
            }
            self.identity_probe_index.insert(key.clone());
            self.identity_probe_order.push_back(key.clone());
            if !entry.persisted || entry.next_attempt > now {
                continue;
            }
            // Advance before awaiting so cancellation cannot cause a tight
            // retry loop. V2 checkpoints also retain this pacing on restart.
            entry.defer_unverified_attempt(
                now,
                config
                    .admission_backoff
                    .clamp(MRF_RETIREMENT_PROOF_RECHECK_INTERVAL, MAX_UNVERIFIED_RETRY_BACKOFF),
            );
            let now_ms = self.runtime.now_unix_millis();
            let (lifecycle_changed, detected_at_ms) = match &mut entry.state {
                ResponsibilityState::SourceAndCurrentGenerationUnknown {
                    since_ms,
                    next_probe_at_ms,
                    probe_attempts,
                } => {
                    *next_probe_at_ms = now_ms.saturating_add(
                        u64::try_from(entry.next_attempt.saturating_duration_since(now).as_millis()).unwrap_or(u64::MAX),
                    );
                    *probe_attempts = entry.consecutive_unverified_attempts;
                    (true, *since_ms)
                }
                _ => (false, now_ms),
            };
            let result = self
                .runtime
                .timeout(
                    MRF_IDENTITY_PROBE_TIMEOUT,
                    manager.mrf_bucket_incarnation_id(entry.intent.bucket.as_ref()),
                )
                .await;
            let observed_at_ms = self.runtime.now_unix_millis();
            entry.last_identity_probe_at_ms = Some(observed_at_ms);
            match result {
                Ok(Ok(Some(observed_bucket_incarnation_id))) => {
                    let old_cost = Self::entry_cost(entry);
                    self.index.transition(
                        entry,
                        ResponsibilityState::LegacyGenerationUnknown {
                            observed_bucket_incarnation_id,
                            detected_at_ms,
                        },
                    );
                    entry.last_identity_probe_result = Some("known");
                    self.cost = self.cost.replace(old_cost, Self::entry_cost(entry));
                    return true;
                }
                Ok(Ok(None)) => {
                    entry.last_identity_probe_result = Some("unresolved");
                    if config.lifecycle_v2_writer_enabled && matches!(entry.state, ResponsibilityState::Active {}) {
                        entry.first_unresolved_at_ms.get_or_insert(observed_at_ms);
                        self.unresolved_generation_candidate = Some(key);
                    }
                }
                Ok(Err(_)) | Err(_) => entry.last_identity_probe_result = Some("unavailable"),
            }
            return lifecycle_changed;
        }
        false
    }

    fn is_cooled_partial_write(entry: &Responsibility, cooling_sets: &HashSet<(usize, usize)>) -> bool {
        !cooling_sets.is_empty()
            && entry.intent.kind == MrfKind::PartialWrite
            && entry.intent.scope.is_some_and(|scope| {
                usize::try_from(scope.pool_index)
                    .ok()
                    .zip(usize::try_from(scope.set_index).ok())
                    .is_some_and(|set| cooling_sets.contains(&set))
            })
    }

    #[cfg(test)]
    fn ready_keys(&mut self, now: HealInstant, limit: usize) -> Vec<PartialWriteKey> {
        self.ready_keys_for_sets(now, limit, &HashSet::new(), None)
    }

    fn ready_keys_for_sets(
        &mut self,
        now: HealInstant,
        limit: usize,
        cooling_sets: &HashSet<(usize, usize)>,
        in_flight: Option<&HashSet<MrfDurableRepairAnchor>>,
    ) -> Vec<PartialWriteKey> {
        let mut ready = Vec::with_capacity(limit.min(self.entries.len()));
        let mut standby = Vec::new();
        let mut seen = HashSet::new();
        if let Some(anchors) = in_flight {
            seen.extend(
                anchors
                    .iter()
                    .filter(|a| a.kind == MrfKind::PartialWrite)
                    .filter_map(|a| a.scope),
            );
        }
        let mut cooled_due = 0_u64;
        // Rotation prevents a permanently failing prefix from starving the
        // rest of a backlog larger than one retry interval's batch budget.
        for _ in 0..self.retry_order.len() {
            if ready.len() == limit {
                break;
            }
            let Some(key) = self.retry_order.pop_front() else {
                break;
            };
            let Some(entry) = self.entries.get_mut(&key) else {
                self.retry_index.remove(&key);
                continue;
            };
            if entry.is_parked() {
                // Held obligations remain durable but leave the hot retry index.
                self.retry_index.remove(&key);
                entry.retry_queued = false;
                continue;
            }
            let due = entry.persisted && entry.next_attempt <= now;
            entry.retry_queued = true;
            if due {
                // Keep journal ownership and reconcile attempts already in flight.
                let cooled = !entry.attempt_in_flight && Self::is_cooled_partial_write(entry, cooling_sets);
                if cooled {
                    cooled_due += 1;
                    if in_flight.is_some() && standby.len() < limit && entry.intent.scope.is_some_and(|scope| seen.insert(scope))
                    {
                        standby.push(key.clone());
                    }
                } else {
                    ready.push(key.clone());
                }
            }
            self.retry_order.push_back(key);
        }
        // Healthy sets get their full batch first. The scheduler still gates
        // execution until expiry, even if this poll misses the next open gap.
        let staged = standby.len().min(limit - ready.len());
        ready.extend(standby.into_iter().take(staged));
        if cooled_due > 0 {
            metrics::counter!("rustfs_heal_mrf_cooldown_skips_total")
                .increment(cooled_due.saturating_sub(u64::try_from(staged).unwrap_or(u64::MAX)));
        }
        ready
    }

    pub(super) fn discharge_proved(
        &mut self,
        proved: &HashMap<MrfDurableRepairAnchor, MrfVerifiedRepairDisposition>,
        now: u64,
    ) -> bool {
        let before = self.entries.len();
        self.entries.retain(|_, entry| {
            // The stored anchor includes the exact lease and incarnation.
            // An unbound legacy entry can have a valid retirement anchor
            // without changing its source key.
            let Some((anchor, disposition)) = entry.anchor.as_ref().and_then(|anchor| proved.get_key_value(anchor)) else {
                return true;
            };
            let state = match disposition {
                MrfVerifiedRepairDisposition::Repaired | MrfVerifiedRepairDisposition::VerifiedHealthy => "repair_evidence",
                MrfVerifiedRepairDisposition::AuthoritativelyAbsent => {
                    let generation = (entry.intent.bucket.clone(), anchor.bucket_incarnation_id);
                    if self.retirement_checks.get(&generation).is_some_and(|(_, retired)| *retired) {
                        "scope_retired"
                    } else {
                        "verified_absence"
                    }
                }
            };
            self.management_history.stage_terminal(entry.responsibility_id, state, now);
            self.index.remove(entry);
            self.cost = self.cost.replace(Self::entry_cost(entry), ResponsibilityCost::default());
            release_mrf_intent(&entry.intent);
            false
        });
        if before == self.entries.len() {
            return false;
        }
        self.retry_order.retain(|key| self.entries.contains_key(key));
        self.retry_index.retain(|key| self.entries.contains_key(key));
        self.identity_probe_order.retain(|key| self.entries.contains_key(key));
        self.identity_probe_index.retain(|key| self.entries.contains_key(key));
        true
    }
}

fn publish_mrf_absence(anchor: MrfDurableRepairAnchor) {
    rustfs_common::mrf_channel::note_mrf_verified_repair(MrfVerifiedRepairEvent {
        kind: anchor.kind,
        bucket: anchor.bucket,
        object: anchor.object,
        version_id: anchor.version_id,
        scope: anchor.scope,
        delete_marker_purge: anchor.delete_marker_purge,
        lease: Some(anchor.lease),
        bucket_incarnation_id: anchor.bucket_incarnation_id,
        disposition: MrfVerifiedRepairDisposition::AuthoritativelyAbsent,
    });
}

fn validate_operator_audit_fields(actor: &str, reason: &str, reference: &str, request_id: Uuid) -> Result<(), &'static str> {
    if request_id.is_nil() || actor.trim().is_empty() || actor.len() > MAX_OPERATOR_ACTOR_BYTES {
        return Err("operator identity or request id is invalid");
    }
    if reason.trim().is_empty() || reason.len() > MAX_OPERATOR_REASON_BYTES {
        return Err("a reason of at most 1024 bytes is required");
    }
    if reference.trim().is_empty() || reference.len() > MAX_OPERATOR_REFERENCE_BYTES {
        return Err("an audit reference of at most 256 bytes is required");
    }
    Ok(())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfLegacyResponsibility {
    pub responsibility_id: Uuid,
    pub bucket: String,
    pub object: String,
    pub source_bucket_incarnation_id: Option<Uuid>,
    pub version_id: Option<String>,
    pub pool_index: Option<u32>,
    pub set_index: Option<u32>,
    pub bucket_incarnation_id: Option<Uuid>,
    pub enqueued_at_ms: u64,
    pub status: String,
    pub held_since_ms: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delete_transaction_id: Option<Uuid>,
    pub accepted: Option<MrfOperatorAcceptance>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_identity_probe_result: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_identity_probe_at_ms: Option<u64>,
    /// Process-local schedule; replay restarts the conservative probe delay.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub next_identity_probe_at_ms: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfOperatorAcceptance {
    pub accepted_at_ms: u64,
    pub actor: String,
    pub reason: String,
    pub reference: String,
    pub request_id: Uuid,
    pub acknowledged_unknown_source_incarnation: bool,
    pub acknowledged_incarnation_mismatch: bool,
}

#[cfg(test)]
fn unix_now_ms() -> u64 {
    HealRuntime::prod().now_unix_millis()
}

/// Run the real ledger selector on a committed batch without starting storage workers.
#[cfg(feature = "test-util")]
pub fn probe_partial_write_replay(
    intents: Vec<MrfIntent>,
    limit: usize,
    cooling: &HashSet<(usize, usize)>,
    owners: Option<&HashSet<MrfDurableRepairAnchor>>,
) -> Result<(Vec<Arc<str>>, usize), MrfDurableAdmissionError> {
    let mut writes = PartialWrites::default();
    let capacity = intents.len();
    for intent in intents {
        writes.admit_with_limits(intent, Some(Uuid::from_u128(1)), capacity, usize::MAX, MrfCheckpointBytes::UNLIMITED)?;
    }
    writes.mark_persisted();
    let keys = writes.ready_keys_for_sets(writes.runtime.now_instant(), limit, cooling, owners);
    Ok((keys.into_iter().map(|key| key.identity.object).collect(), writes.depth()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::heal::mrf_queue::MrfLegacyRiskAcceptanceRequest;
    use crate::heal::storage::{ECStoreHealStorage, HealStorageAPI};
    use crate::heal::storage_api::storage::{BucketOperations as _, DeleteBucketOptions};
    use crate::sys::HealInstant as Instant;
    use rustfs_common::mrf_channel::{MrfKind, MrfScope, MrfVerifiedRepairDisposition, MrfVerifiedRepairEvent};
    use serial_test::serial;
    use std::sync::Arc;

    #[test]
    fn durable_admission_checks_each_file_limit_for_mixed_records() {
        let source = Uuid::from_u128(1);
        let short = intent("a");
        let long = intent(&"x".repeat(1024));
        let active = ResponsibilityState::Active {};
        let short_cost = ResponsibilityCost::new(&short, &active, None);
        let long_cost = ResponsibilityCost::new(&long, &active, None);
        let journal = short_cost.checkpoint.journal + long_cost.checkpoint.journal;
        let lifecycle = short_cost.checkpoint.lifecycle + long_cost.checkpoint.lifecycle;
        assert!(
            short_cost.checkpoint.lifecycle.div_ceil(4) + long_cost.checkpoint.journal > journal,
            "the previous shared charge would exhaust the journal budget"
        );

        for (journal, lifecycle) in [(journal - 1, lifecycle), (journal, lifecycle - 1), (journal, lifecycle)] {
            let mut writes = PartialWrites::default();
            let budget = MrfCheckpointBytes { journal, lifecycle };
            writes
                .admit_with_limits(short.clone(), Some(source), 10, 8192, budget)
                .expect("the first intent fits both files");
            let second = writes.admit_with_limits(long.clone(), Some(source), 10, 8192, budget);
            if budget.journal < short_cost.checkpoint.journal + long_cost.checkpoint.journal
                || budget.lifecycle < short_cost.checkpoint.lifecycle + long_cost.checkpoint.lifecycle
            {
                assert_eq!(second, Err(MrfDurableAdmissionError::Full));
                assert_eq!(writes.depth(), 1);
            } else {
                second.expect("the mixed queue fits at the exact independent limits");
                assert_eq!(writes.checkpoint_bytes(), budget);
            }
        }
    }

    #[test]
    fn durable_admission_fits_sixty_thousand_legacy_records_in_default_checkpoints() {
        use crate::heal::mrf_queue::{
            MRF_LIFECYCLE_ENVELOPE, MRF_LIFECYCLE_FORMAT_VERSION, decode_mrf_lifecycle_checkpoint,
            encode_mrf_lifecycle_checkpoint, intent_digest,
        };
        const COUNT: usize = 60_000;
        let source = Uuid::from_u128(1);
        let journal = 8 * 1024 * 1024;
        let limit = MrfCheckpointBytes {
            journal,
            lifecycle: journal * 4 - MRF_LIFECYCLE_ENVELOPE,
        };
        let mut writes = PartialWrites::default();
        for index in 0..COUNT {
            // Match the reported queue's 136-byte journal records.
            let item = intent(&format!("{index:080}"));
            let key = PartialWriteKey::new(&item, Some(source));
            let anchor = MrfDurableRepairAnchor::from_intent(&item, source).expect("scoped anchor");
            writes
                .admit_with_limits(item, Some(source), COUNT, 256 * 1024 * 1024, limit)
                .unwrap_or_else(|error| panic!("record {index} should fit both files: {error:?}"));
            writes.entries.get_mut(&key).expect("admitted").anchor = Some(anchor.clone());
            assert!(writes.park_unverified_legacy(&anchor));
        }
        assert_eq!(writes.checkpoint_bytes().journal, COUNT * 136);
        assert!(writes.checkpoint_bytes().lifecycle <= limit.lifecycle);
        let records = writes.checkpoint_records(intent_digest);
        let encoded = encode_mrf_lifecycle_checkpoint(MRF_LIFECYCLE_FORMAT_VERSION, source, 1, records, journal * 4)
            .expect("serialize all held entries within the reader limit");
        let restored = decode_mrf_lifecycle_checkpoint(&encoded, journal * 4).expect("restart can read the checkpoint");
        assert_eq!(restored.records.len(), COUNT);
        assert!(
            restored
                .records
                .iter()
                .all(|record| matches!(record.state, ResponsibilityState::HeldUnverifiedLegacy { .. }))
        );
    }

    #[test]
    fn durable_admission_reserves_both_checkpoint_encodings() {
        let owner = Uuid::from_u128(1);
        let source = Uuid::from_u128(2);
        let request_id = Uuid::from_u128(3);
        let item = intent("checkpoint-cap");
        let valid_audit = MrfOperatorAcceptance {
            accepted_at_ms: u64::MAX,
            actor: format!("a{}", "\u{001f}".repeat(MAX_OPERATOR_ACTOR_BYTES - 1)),
            reason: format!("a{}", "\u{001f}".repeat(MAX_OPERATOR_REASON_BYTES - 1)),
            reference: format!("a{}", "\u{001f}".repeat(MAX_OPERATOR_REFERENCE_BYTES - 1)),
            request_id,
            acknowledged_unknown_source_incarnation: true,
            acknowledged_incarnation_mismatch: true,
        };
        let accepted = ResponsibilityState::OperatorAcceptedUnverified {
            bucket_incarnation_id: source,
            acknowledged_unknown_source_incarnation: true,
            acknowledged_incarnation_mismatch: true,
            accepted_at_ms: u64::MAX,
            actor: valid_audit.actor.clone(),
            reason: valid_audit.reason.clone(),
            reference: valid_audit.reference.clone(),
            request_id,
        };
        let worst_states = [
            (
                ResponsibilityState::BucketIncarnationChanged {
                    source_bucket_incarnation_id: source,
                    observed_bucket_incarnation_id: owner,
                    detected_at_ms: u64::MAX,
                },
                None,
            ),
            (accepted, Some(valid_audit)),
        ];
        for (state, audit) in worst_states {
            let reserved = ResponsibilityCost::new(&item, &state, audit.as_ref()).checkpoint;
            let mut binary = Vec::new();
            assert!(crate::heal::mrf_queue::encode_intent(&item, &mut binary));
            assert_eq!(binary.len(), reserved.journal);
            let record = ResponsibilityCheckpoint {
                intent_digest: [255; 32],
                responsibility_id: owner,
                source_bucket_incarnation_id: Some(source),
                last_operator_acceptance: audit,
                state,
            };
            let encoded_len = serde_json::to_vec(&record).expect("serialize record").len();
            assert!(
                encoded_len < reserved.lifecycle,
                "reserve the record and a comma independently of the envelope"
            );
            let available = reserved.lifecycle + crate::heal::mrf_queue::MRF_LIFECYCLE_ENVELOPE;
            assert!(
                crate::heal::mrf_queue::encode_mrf_lifecycle_checkpoint(
                    crate::heal::mrf_queue::MRF_LIFECYCLE_FORMAT_VERSION,
                    owner,
                    u64::MAX - 1,
                    vec![record],
                    available,
                )
                .is_some()
            );
        }

        let mut writes = PartialWrites::default();
        let per_record = ResponsibilityCost::new(&item, &ResponsibilityState::Active {}, None);
        let tight_checkpoint = per_record.checkpoint;
        writes
            .admit_with_limits(item.clone(), Some(source), 2, 8192, tight_checkpoint)
            .expect("admit when both the resident and encoded budgets have room");
        let previous_lease = writes.intents().next().and_then(|intent| intent.lease);
        assert_eq!(
            writes.admit_with_limits(intent("checkpoint-overflow"), Some(source), 2, 8192, tight_checkpoint),
            Err(MrfDurableAdmissionError::Full)
        );
        assert_eq!(writes.checkpoint_bytes(), tight_checkpoint);
        assert_eq!(writes.intents().next().and_then(|intent| intent.lease), previous_lease);
        writes
            .admit_with_limits(item, Some(source), 2, 8192, tight_checkpoint)
            .expect("replacement charges only one record");
        assert_eq!(writes.depth(), 1);
        assert_eq!(writes.checkpoint_bytes(), tight_checkpoint);
    }
    use std::time::Duration;
    use uuid::Uuid;

    mod retirement_tests;
    mod unknown_source_tests;

    fn intent(object: &str) -> MrfIntent {
        let mut intent = MrfIntent {
            bucket: Arc::from("partial-write-retention"),
            object: Arc::from(object),
            version_id: None,
            kind: MrfKind::PartialWrite,
            delete_marker_purge: None,
            scope: Some(MrfScope {
                pool_index: 0,
                set_index: 0,
            }),
            lease: None,
            enqueued_at_ms: 1,
            attempts: 0,
        };
        assert_eq!(try_rearm_mrf_replay_intent(&mut intent), MrfIngressResult::Enqueued);
        intent
    }

    #[test]
    fn responsibility_index_tracks_rollback_replay_and_removal() {
        let mut writes = PartialWrites::default();
        let source = Uuid::new_v4();
        let mut anchors = Vec::new();
        for i in 0..1024 {
            let item = intent(&format!("index-{i}"));
            writes
                .admit_with_source_incarnation(item.clone(), Some(source), 1024, 8 * 1024 * 1024)
                .expect("active admission");
            let anchor = MrfDurableRepairAnchor::from_intent(&item, source).expect("bound anchor");
            let entry = writes
                .entries
                .get_mut(&PartialWriteKey::from_anchor(&anchor))
                .expect("active entry");
            entry.anchor = Some(anchor.clone());
            anchors.push(anchor);
        }
        writes.mark_persisted();
        assert!(writes.index.parked.is_empty());
        let (rows, next) = writes.list_by_state(None, 1, true);
        assert!(rows.is_empty() && next.is_none());
        for anchor in &anchors {
            assert!(writes.park_unverified_legacy(anchor));
        }
        assert!(writes.index.active.is_empty());
        let (rows, next) = writes.list_by_state(None, 1, false);
        assert!(rows.is_empty() && next.is_none());
        let summary = writes.lifecycle_summary();
        assert_eq!(summary.held_count, anchors.len());
        let (first, cursor) = writes.list_by_state(None, 1, true);
        let id = first[0].responsibility_id;
        assert_eq!(cursor, Some(id));
        let checkpoint = writes
            .checkpoint_records(super::super::intent_digest)
            .into_iter()
            .find(|r| r.responsibility_id == id)
            .expect("held checkpoint");
        let (item, _) = writes.recheck(id, source).expect("recheck one record");
        assert_eq!(writes.list_by_state(None, 1, false).0[0].responsibility_id, id);
        assert_eq!(writes.lifecycle_summary().held_count, anchors.len() - 1);
        assert!(writes.restore_state(&item, &checkpoint));
        assert_eq!(writes.lifecycle_summary(), summary);
        let (previous, audit) = writes
            .record_operator_acceptance(usize::MAX, risk_acceptance(id, source, false, false, "Reviewed index", "INC-42"))
            .expect("stage acceptance");
        assert_eq!(writes.lifecycle_summary().operator_accepted_count, 1);
        assert!(writes.restore_operator_state(id, previous, audit));
        assert_eq!(writes.lifecycle_summary(), summary);
        let proved = anchors
            .into_iter()
            .map(|anchor| (anchor, MrfVerifiedRepairDisposition::Repaired))
            .collect();
        assert!(writes.discharge_proved(&proved, unix_now_ms()));
        assert!(writes.index.parked.is_empty());
        assert_eq!(writes.lifecycle_summary(), PartialWriteLifecycleSummary::default());
        assert!(writes.responsibility(id).is_none());
    }

    #[test]
    fn management_query_scale_baseline_and_active_lookup() {
        for budget in [8 * 1024 * 1024, 128 * 1024 * 1024] {
            let mut writes = PartialWrites::default();
            let source = Uuid::new_v4();
            let started = std::time::Instant::now();
            for index in 0..100_000 {
                let item = MrfIntent {
                    bucket: Arc::from("management-scale"),
                    object: Arc::from(format!("key-{index:06}")),
                    version_id: None,
                    kind: MrfKind::PartialWrite,
                    scope: Some(MrfScope {
                        pool_index: 0,
                        set_index: 0,
                    }),
                    lease: None,
                    enqueued_at_ms: 1,
                    attempts: 0,
                    delete_marker_purge: None,
                };
                if writes
                    .admit_with_source_incarnation(item, if index % 10 == 0 { Some(source) } else { None }, 100_000, budget)
                    .is_err()
                {
                    break;
                }
            }
            let admission_ms = started.elapsed().as_millis();
            assert!(writes.depth() > 1000);
            let active = writes
                .entries
                .values()
                .find(|entry| !entry.is_parked())
                .unwrap()
                .responsibility_id;
            assert_eq!(writes.responsibility(active).unwrap().status, "active");
            assert!(writes.responsibility(Uuid::new_v4()).is_none());
            let mut elapsed = Vec::new();
            let mut after = None;
            for _ in 0..32 {
                let start = std::time::Instant::now();
                let (rows, next) = writes.list_unverified_legacy(after, 256);
                let _ = writes.lifecycle_summary();
                assert!(writes.responsibility(active).is_some());
                elapsed.push(start.elapsed().as_micros());
                assert!(rows.len() <= 256);
                assert!(
                    rows.iter()
                        .all(|row| row.responsibility_id != active && after.is_none_or(|id| row.responsibility_id > id))
                );
                after = next;
            }
            elapsed.sort_unstable();
            eprintln!(
                "MRF query baseline: entries={} bytes={} admission_ms={} page_summary_id_p50_us={} p99_us={}",
                writes.depth(),
                writes.bytes(),
                admission_ms,
                elapsed[16],
                elapsed[31]
            );
        }
    }

    fn risk_acceptance(
        responsibility_id: Uuid,
        expected_bucket_incarnation_id: Uuid,
        acknowledge_unknown_source_incarnation: bool,
        acknowledge_incarnation_mismatch: bool,
        reason: &str,
        reference: &str,
    ) -> MrfLegacyRiskAcceptanceRequest {
        MrfLegacyRiskAcceptanceRequest {
            responsibility_id,
            expected_bucket_incarnation_id,
            acknowledge_unknown_source_incarnation,
            acknowledge_incarnation_mismatch,
            actor: "operator-a".to_string(),
            reason: reason.to_string(),
            reference: reference.to_string(),
            request_id: Uuid::new_v4(),
        }
    }

    fn lifecycle_fixture(states: Vec<ResponsibilityState>) -> PartialWrites {
        let mut writes = PartialWrites::default();
        for (index, state) in states.into_iter().enumerate() {
            let item = intent(&format!("lifecycle-{index}"));
            let source = match &state {
                ResponsibilityState::LegacyGenerationUnknown { .. } => None,
                ResponsibilityState::BucketIncarnationChanged {
                    source_bucket_incarnation_id,
                    ..
                } => Some(*source_bucket_incarnation_id),
                _ => state.bucket_incarnation_id(),
            };
            writes
                .admit_with_source_incarnation(item.clone(), source, usize::MAX, usize::MAX)
                .expect("admit lifecycle responsibility");
            let key = PartialWriteKey::new(&item, source);
            let entry = writes.entries.get_mut(&key).expect("retained lifecycle responsibility");
            writes.index.transition(entry, state);
            entry.persisted = index % 2 == 0;
            entry.next_attempt = Instant::now() + Duration::from_secs(60);
            entry.attempt_in_flight = index % 2 != 0;
        }
        writes
    }

    fn accepted_state(incarnation: Uuid, accepted_at_ms: u64) -> ResponsibilityState {
        ResponsibilityState::OperatorAcceptedUnverified {
            bucket_incarnation_id: incarnation,
            acknowledged_unknown_source_incarnation: false,
            acknowledged_incarnation_mismatch: false,
            accepted_at_ms,
            actor: "operator".to_owned(),
            reason: "test lifecycle summary".to_owned(),
            reference: "test".to_owned(),
            request_id: Uuid::new_v4(),
        }
    }

    #[test]
    fn lifecycle_summary_distinguishes_bound_and_unobserved_active_entries() {
        let mut writes = PartialWrites::default();
        assert_eq!(writes.lifecycle_summary(), PartialWriteLifecycleSummary::default());
        writes
            .admit_with_source_incarnation(intent("bound-active"), Some(Uuid::new_v4()), usize::MAX, usize::MAX)
            .expect("admit bound active responsibility");
        assert_eq!(writes.lifecycle_summary(), PartialWriteLifecycleSummary::default());
        writes
            .admit(intent("unobserved-active"), usize::MAX, usize::MAX)
            .expect("admit unobserved legacy responsibility");
        assert_eq!(writes.depth(), 2);
        assert_eq!(
            writes.lifecycle_summary(),
            PartialWriteLifecycleSummary {
                legacy_generation_unknown_count: 1,
                ..Default::default()
            }
        );
    }

    #[test]
    fn lifecycle_summary_preserves_zero_and_maximum_timestamps() {
        for timestamp in [0, u64::MAX] {
            let incarnation = Uuid::new_v4();
            let writes = lifecycle_fixture(vec![
                ResponsibilityState::HeldUnverifiedLegacy {
                    bucket_incarnation_id: incarnation,
                    since_ms: timestamp,
                },
                accepted_state(incarnation, timestamp),
            ]);
            assert_eq!(
                writes.lifecycle_summary(),
                PartialWriteLifecycleSummary {
                    held_count: 1,
                    operator_accepted_count: 1,
                    oldest_unverified_legacy_enqueued_at_ms: Some(timestamp),
                    oldest_operator_accepted_at_ms: Some(timestamp),
                    ..Default::default()
                }
            );
        }
    }

    #[test]
    fn lifecycle_summary_counts_mixed_states_without_changing_responsibilities() {
        let incarnation = Uuid::new_v4();
        let writes = lifecycle_fixture(vec![
            ResponsibilityState::Active {},
            ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id: incarnation,
                since_ms: u64::MAX,
            },
            ResponsibilityState::HeldUnverifiedLegacy {
                bucket_incarnation_id: incarnation,
                since_ms: 17,
            },
            ResponsibilityState::LegacyGenerationUnknown {
                observed_bucket_incarnation_id: incarnation,
                detected_at_ms: 0,
            },
            ResponsibilityState::LegacyGenerationUnknown {
                observed_bucket_incarnation_id: incarnation,
                detected_at_ms: u64::MAX,
            },
            ResponsibilityState::BucketIncarnationChanged {
                source_bucket_incarnation_id: incarnation,
                observed_bucket_incarnation_id: Uuid::new_v4(),
                detected_at_ms: 0,
            },
            accepted_state(incarnation, u64::MAX),
            accepted_state(incarnation, 29),
        ]);
        let depth = writes.depth();
        let bytes = writes.bytes();
        let retry_order = writes.retry_order.clone();
        let retry_index = writes.retry_index.clone();
        let checkpoints = writes.checkpoint_records(|_| Some([3; 32]));
        let schedule = || {
            writes
                .entries
                .iter()
                .map(|(key, entry)| {
                    (
                        key.clone(),
                        (entry.persisted, entry.retry_queued, entry.next_attempt, entry.attempt_in_flight),
                    )
                })
                .collect::<HashMap<_, _>>()
        };
        let scheduling = schedule();
        let expected = PartialWriteLifecycleSummary {
            held_count: 2,
            blocked_delete_generation_count: 0,
            blocked_delete_legacy_ambiguous_count: 0,
            legacy_generation_unknown_count: 3,
            bucket_incarnation_changed_count: 1,
            operator_accepted_count: 2,
            oldest_unverified_legacy_enqueued_at_ms: Some(17),
            oldest_operator_accepted_at_ms: Some(29),
        };
        for _ in 0..2 {
            assert_eq!(writes.lifecycle_summary(), expected);
            assert_eq!(writes.depth(), depth);
            assert_eq!(writes.bytes(), bytes);
            assert_eq!(writes.retry_order, retry_order);
            assert_eq!(writes.retry_index, retry_index);
            assert_eq!(writes.checkpoint_records(|_| Some([3; 32])), checkpoints);
            assert_eq!(schedule(), scheduling);
        }
        assert_eq!(
            checkpoints
                .iter()
                .filter(|record| record.source_bucket_incarnation_id.is_none())
                .count(),
            3,
            "active and unknown source generations must remain unknown"
        );
    }

    #[test]
    fn unobserved_legacy_is_held_and_visible_after_checkpoint_replay() {
        let original = intent("deleted-bucket-legacy");
        let mut writes = PartialWrites::default();
        writes.admit(original.clone(), 1, 8192).expect("retain legacy responsibility");
        writes.mark_persisted();
        assert!(writes.ready_keys(Instant::now() + Duration::from_secs(86400), 1).is_empty());
        assert!(writes.retry_order.is_empty(), "unobserved legacy work must leave the hot retry queue");
        let record = writes.checkpoint_records(|_| Some([7; 32])).remove(0);
        assert!(record.is_valid());
        assert!(matches!(record.state, ResponsibilityState::Active {}), "keep the legacy disk encoding");
        assert_eq!(record.source_bucket_incarnation_id, None);
        let (rows, next) = writes.list_unverified_legacy(None, 1);
        assert_eq!(rows.len(), 1);
        assert!(next.is_none());
        assert_eq!(rows[0].status, "legacy_generation_unobserved");
        assert_eq!(rows[0].bucket_incarnation_id, None);
        assert_eq!(writes.lifecycle_summary().legacy_generation_unknown_count, 1);
        assert!(!writes.is_active_responsibility(record.responsibility_id));
        let json = serde_json::to_value(&rows[0]).expect("encode unknown observation");
        assert!(json["bucketIncarnationId"].is_null());

        let encoded = serde_json::to_vec(&record).expect("encode unchanged checkpoint schema");
        let decoded: ResponsibilityCheckpoint = serde_json::from_slice(&encoded).expect("decode legacy schema");
        let mut replay = PartialWrites::default();
        replay.admit(original.clone(), 1, 8192).expect("replay intent");
        assert!(replay.restore_state(&original, &decoded));
        replay.mark_persisted();
        assert!(replay.ready_keys(Instant::now() + Duration::from_secs(86400), 1).is_empty());
        assert_eq!(replay.checkpoint_records(|_| Some([7; 32])), vec![record]);
        assert_eq!(replay.list_unverified_legacy(None, 1).0[0].responsibility_id, rows[0].responsibility_id);
    }

    #[test]
    fn unobserved_legacy_refresh_preserves_unknown_source_and_rejects_stale_actions() {
        let original = intent("unobserved-refresh");
        let mut writes = PartialWrites::default();
        writes.admit(original, 1, 8192).expect("retain legacy responsibility");
        let id = writes.list_unverified_legacy(None, 1).0[0].responsibility_id;
        assert!(writes.replace_observed_incarnation(id, None, Uuid::nil(), None).is_err());
        let observed = Uuid::new_v4();
        writes
            .replace_observed_incarnation(id, None, observed, None)
            .expect("observe a current generation");
        let row = writes.list_unverified_legacy(None, 1).0.remove(0);
        assert_eq!(row.status, "legacy_generation_unknown");
        assert_eq!(row.bucket_incarnation_id, Some(observed));
        assert_eq!(row.source_bucket_incarnation_id, None);
        assert!(writes.replace_observed_incarnation(id, None, Uuid::new_v4(), None).is_err());
        assert!(
            writes.recheck(id, observed).is_err(),
            "observation cannot authorize repair of an unknown source"
        );
        assert!(writes.ready_keys(Instant::now() + Duration::from_secs(86400), 1).is_empty());
    }

    #[test]
    fn durable_retry_backoff_is_bounded_staggered_and_not_checkpointed() {
        let item = intent("retry-backoff");
        let incarnation = Uuid::new_v4();
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(item.clone(), Some(incarnation), 1, 8192)
            .expect("admit durable responsibility");
        writes.mark_persisted();
        let key = PartialWriteKey::new(&item, Some(incarnation));
        let checkpoint = writes.checkpoint_records(|_| Some([1; 32]));
        let retained_bytes = writes.bytes();
        let now = Instant::now();
        for (floor, ceiling) in [(5, 5), (5, 10), (10, 20), (20, 40), (30, 60), (30, 60), (30, 60)] {
            let entry = writes.entries.get_mut(&key).expect("retained responsibility");
            entry.attempt_in_flight = true;
            entry.defer_unverified_attempt(now, Duration::from_secs(5));
            let delay = entry.next_attempt.duration_since(now);
            assert!(delay >= Duration::from_secs(floor) && delay <= Duration::from_secs(ceiling), "{delay:?}");
            assert!(!entry.attempt_in_flight);
            assert_eq!(writes.checkpoint_records(|_| Some([1; 32])), checkpoint);
            assert_eq!(writes.bytes(), retained_bytes);
        }
        let entry = writes.entries.get_mut(&key).expect("retained responsibility");
        entry.consecutive_unverified_attempts = u32::MAX;
        entry.responsibility_id = Uuid::from_u128(1_u128 << 120);
        entry.defer_unverified_attempt(now, Duration::from_secs(5));
        assert_eq!(entry.consecutive_unverified_attempts, u32::MAX);
        assert!(entry.next_attempt.duration_since(now) <= MAX_UNVERIFIED_RETRY_BACKOFF);
        let first_phase = entry.next_attempt;
        entry.responsibility_id = Uuid::from_u128(2_u128 << 120);
        entry.defer_unverified_attempt(now, Duration::from_secs(5));
        assert_ne!(
            entry.next_attempt, first_phase,
            "independent obligations should not synchronize retry deadlines"
        );
        entry.defer_unverified_attempt(now, Duration::ZERO);
        assert_eq!(entry.next_attempt, now, "a zero test backoff remains zero");
        entry.defer_unverified_attempt(now, Duration::from_secs(120));
        assert_eq!(
            entry.next_attempt.duration_since(now),
            Duration::from_secs(120),
            "do not shorten a larger admission interval"
        );
        assert_eq!(writes.depth(), 1, "retry exhaustion cannot release durable responsibility");
    }

    #[test]
    fn durable_retry_state_resets_only_for_new_lease_or_replay() {
        let first = intent("retry-generation");
        let incarnation = Uuid::new_v4();
        let key = PartialWriteKey::new(&first, Some(incarnation));
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(first.clone(), Some(incarnation), 1, 8192)
            .expect("first generation");
        writes.mark_persisted();
        let entry = writes.entries.get_mut(&key).expect("first entry");
        entry.defer_unverified_attempt(Instant::now(), Duration::from_secs(5));
        let deadline = entry.next_attempt;
        let checkpoint = writes.checkpoint_records(|_| Some([2; 32])).remove(0);
        writes
            .admit_with_source_incarnation(first.clone(), Some(incarnation), 1, 8192)
            .expect("same-lease duplicate");
        assert_eq!(writes.entries[&key].next_attempt, deadline);
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 1);

        let mut replay = PartialWrites::default();
        replay
            .admit_with_source_incarnation(first.clone(), Some(incarnation), 1, 8192)
            .expect("replayed responsibility");
        assert!(replay.restore_state(&first, &checkpoint));
        assert_eq!(replay.entries[&key].consecutive_unverified_attempts, 0);
        assert!(!replay.entries[&key].attempt_in_flight);
        assert!(!replay.entries[&key].persisted, "replay still needs a committed successor checkpoint");

        let replacement = intent("retry-generation");
        assert_ne!(replacement.lease, first.lease, "new write has a distinct proof lease");
        writes
            .admit_with_source_incarnation(replacement, Some(incarnation), 1, 8192)
            .expect("new generation");
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 0);
        assert!(!writes.entries[&key].attempt_in_flight);
        assert!(!writes.entries[&key].persisted);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn durable_retry_skips_owned_work_and_backs_off_terminal_without_proof() {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("mrf_retry_ownership")
            .build()
            .await;
        let bucket = "partial-write-retention";
        env.make_bucket(bucket, false).await;
        let incarnation = env.ecstore.pools[0]
            .get_disks(0)
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("authoritative bucket identity");
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = HealManager::new_without_root_recovery_for_test(storage, None);
        let item = intent("retry-owned");
        let key = PartialWriteKey::new(&item, Some(incarnation));
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(item.clone(), Some(incarnation), 1, 8192)
            .expect("committed responsibility");
        writes.mark_persisted();
        let config = MrfConsumerConfig::default();
        assert!(!writes.dispatch_collecting_lifecycle_change(&manager, &config).await);
        let owned = manager
            .try_in_flight_durable_mrf_anchors()
            .expect("stable manager ownership view");
        assert_eq!(owned.len(), 1);
        for _ in 0..64 {
            writes.entries.get_mut(&key).expect("entry").next_attempt = Instant::now();
            writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        }
        let admission = manager.operations_snapshot().await.admission;
        assert_eq!(
            (admission.accepted, admission.merged, admission.dropped),
            (1, 0, 0),
            "64 due observations must reuse manager ownership without new admission/RPC work"
        );
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 0);
        assert_eq!(manager.get_queue_length().await, 1);

        let gate = manager.hold_mrf_admission_for_test().await;
        assert!(manager.try_in_flight_durable_mrf_anchors().is_none());
        writes.entries.get_mut(&key).expect("entry").next_attempt = Instant::now();
        let mut contended = Box::pin(writes.dispatch_collecting_lifecycle_change(&manager, &config));
        let polled = std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(contended.as_mut(), cx))).await;
        assert!(polled.is_pending(), "unknown ownership must retain ordinary admission progress");
        drop(gate);
        contended.await;
        assert_eq!(
            writes.entries[&key].consecutive_unverified_attempts, 0,
            "contention is not a failed repair"
        );

        let mut queued_merge = PartialWrites::default();
        queued_merge
            .admit_with_source_incarnation(item.clone(), Some(incarnation), 1, 8192)
            .expect("same exact queued responsibility");
        queued_merge.mark_persisted();
        queued_merge
            .entries
            .get_mut(&key)
            .expect("queued duplicate")
            .consecutive_unverified_attempts = 3;
        queued_merge.dispatch_collecting_lifecycle_change(&manager, &config).await;
        assert!(
            queued_merge.entries[&key].attempt_in_flight,
            "a queued merge owns this exact proof target"
        );
        for _ in 0..4 {
            queued_merge.entries.get_mut(&key).expect("queued duplicate").next_attempt = Instant::now();
            queued_merge.dispatch_collecting_lifecycle_change(&manager, &config).await;
        }
        assert_eq!(
            manager.operations_snapshot().await.admission.merged,
            2,
            "one contention fallback and one queued merge must not repeat during stable observations"
        );
        assert_eq!(
            queued_merge.entries[&key].consecutive_unverified_attempts, 3,
            "admission is not verified success"
        );

        assert_eq!(
            manager
                .cancel_tasks_for_path(&format!("{bucket}/retry-owned"))
                .await
                .expect("terminalize queued attempt"),
            1
        );
        assert!(
            manager
                .try_in_flight_durable_mrf_anchors()
                .expect("stable ownership view")
                .is_empty()
        );
        writes.entries.get_mut(&key).expect("entry").next_attempt = Instant::now();
        writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 1);
        assert!(writes.entries[&key].next_attempt > Instant::now());
        assert_eq!(manager.get_queue_length().await, 0, "terminal attempt must not be immediately recreated");
        for _ in 0..64 {
            writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        }
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 1, "one completion is counted once");
        assert_eq!(writes.depth(), 1);
        writes.entries.get_mut(&key).expect("entry").next_attempt = Instant::now();
        writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        assert_eq!(manager.get_queue_length().await, 1, "due responsibility must still retry");
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn durable_retry_identity_failure_keeps_last_anchor_and_uses_backoff() {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("mrf_retry_missing_identity")
            .build()
            .await;
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = HealManager::new_without_root_recovery_for_test(storage, None);
        let item = intent("missing-bucket");
        let source = Uuid::new_v4();
        let anchor = MrfDurableRepairAnchor::from_intent(&item, source).expect("last known proof anchor");
        let key = PartialWriteKey::new(&item, Some(source));
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(item, Some(source), 1, 8192)
            .expect("retained checkpoint");
        writes.mark_persisted();
        writes.entries.get_mut(&key).expect("entry").anchor = Some(anchor.clone());
        let before = writes.checkpoint_records(|_| Some([3; 32]));
        let config = MrfConsumerConfig::default();
        for (failure, floor) in [(1, 5), (2, 5), (3, 10), (4, 20)] {
            writes.entries.get_mut(&key).expect("entry").next_attempt = Instant::now();
            let started = Instant::now();
            writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
            let completed = Instant::now();
            let entry = &writes.entries[&key];
            assert_eq!(entry.consecutive_unverified_attempts, failure);
            assert!(entry.next_attempt >= started + Duration::from_secs(floor));
            assert!(entry.next_attempt <= completed + MAX_UNVERIFIED_RETRY_BACKOFF);
            assert_eq!(
                entry.anchor.as_ref(),
                Some(&anchor),
                "an unavailable lookup cannot erase an exact proof target"
            );
            assert!(entry.persisted);
            assert_eq!(writes.checkpoint_records(|_| Some([3; 32])), before);
            assert_eq!(manager.get_queue_length().await, 0);
        }
        writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 4);
        assert_eq!(writes.depth(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn durable_retry_submission_error_keeps_checkpoint_and_uses_backoff() {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("mrf_retry_submit_error")
            .build()
            .await;
        let bucket = "partial-write-retention";
        env.make_bucket(bucket, false).await;
        let incarnation = env.ecstore.pools[0]
            .get_disks(0)
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("authoritative bucket identity");
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = HealManager::new_without_root_recovery_for_test(storage, None);
        manager.stop().await.expect("stop admissions before dispatch");
        let item = intent("stopped-manager");
        let key = PartialWriteKey::new(&item, Some(incarnation));
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(item, Some(incarnation), 1, 8192)
            .expect("retained checkpoint");
        writes.mark_persisted();
        let before = writes.checkpoint_records(|_| Some([4; 32]));
        let config = MrfConsumerConfig::default();
        for (failure, floor) in [(1, 5), (2, 5), (3, 10), (4, 20)] {
            writes.entries.get_mut(&key).expect("entry").next_attempt = Instant::now();
            let started = Instant::now();
            writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
            let completed = Instant::now();
            let entry = &writes.entries[&key];
            assert_eq!(entry.consecutive_unverified_attempts, failure);
            assert!(!entry.attempt_in_flight);
            assert!(entry.next_attempt >= started + Duration::from_secs(floor));
            assert!(entry.next_attempt <= completed + MAX_UNVERIFIED_RETRY_BACKOFF);
            assert!(entry.persisted);
            assert!(entry.anchor.is_some(), "identity lookup must succeed so this covers submit Err");
            assert_eq!(writes.checkpoint_records(|_| Some([4; 32])), before);
            assert_eq!(manager.get_queue_length().await, 0);
        }
        writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 4);
        assert_eq!(writes.depth(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn durable_retry_full_admission_does_not_consume_failure_backoff() {
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("mrf_retry_full")
            .build()
            .await;
        let bucket = "partial-write-retention";
        env.make_bucket(bucket, false).await;
        let incarnation = env.ecstore.pools[0]
            .get_disks(0)
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("authoritative bucket identity");
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = HealManager::new_without_root_recovery_for_test(
            storage,
            Some(crate::heal::manager::HealConfig {
                queue_size: 1,
                ..crate::heal::manager::HealConfig::default()
            }),
        );
        let first = intent("full-first");
        let second = intent("full-second");
        let key = PartialWriteKey::new(&second, Some(incarnation));
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(first, Some(incarnation), 2, 16384)
            .expect("first");
        writes
            .admit_with_source_incarnation(second, Some(incarnation), 2, 16384)
            .expect("second");
        writes.mark_persisted();
        let config = MrfConsumerConfig::default();
        writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        assert_eq!(manager.get_queue_length().await, 1);
        assert!(manager.operations_snapshot().await.admission.full > 0);
        assert!(!writes.entries[&key].attempt_in_flight);
        assert_eq!(writes.entries[&key].consecutive_unverified_attempts, 0);
        assert_eq!(writes.depth(), 2);
        assert!(writes.entries[&key].persisted);
    }

    #[test]
    fn partial_write_retention_bounds_count_and_bytes_without_evicting_responsibility() {
        let first = intent("a");
        let cost = PartialWrites::cost(&first);
        let mut writes = PartialWrites::default();
        assert_eq!(writes.admit(first.clone(), 1, cost - 1), Err(MrfDurableAdmissionError::Full));
        writes
            .admit(first.clone(), 1, cost)
            .expect("exact byte and count boundary should fit");
        assert_eq!(writes.admit(intent("b"), 1, cost * 2), Err(MrfDurableAdmissionError::Full));
        assert_eq!(writes.admit(intent("b"), 2, cost), Err(MrfDurableAdmissionError::Full));
        assert_eq!(writes.depth(), 1);
        assert_eq!(writes.bytes(), cost);
        assert_eq!(writes.intents().next().expect("resident intent must remain").lease, first.lease);
    }

    #[test]
    fn partial_write_retention_retries_rotate_past_a_failing_prefix() {
        let mut writes = PartialWrites::default();
        for object in ["a", "b", "c"] {
            writes
                .admit_with_source_incarnation(intent(object), Some(Uuid::new_v4()), 3, 8192)
                .expect("bounded source-bound backlog should fit");
        }
        let now = Instant::now();
        assert!(writes.ready_keys(now, 2).is_empty(), "uncommitted responsibility must not be dispatched");
        writes.mark_persisted();
        let first: Vec<_> = writes.ready_keys(now, 2).into_iter().map(|key| key.identity.object).collect();
        assert_eq!(first, vec![Arc::<str>::from("a"), Arc::<str>::from("b")]);
        let second = writes.ready_keys(now, 2);
        assert_eq!(
            second[0].identity.object.as_ref(),
            "c",
            "the old prefix becoming due again cannot starve the next member"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn heal_quorum_cooldown_deep_timeout_preserves_mrf_until_rejoin() {
        use crate::heal::manager::{HealConfig, process_manager_queue_once};
        use crate::heal::storage_api::HEAL_READ_TIMEOUT;
        use crate::heal::task::{HealPriority, HealRequest};
        use rustfs_heal_contracts::heal_channel::{HealRequestSource, HealScanMode};
        struct ClearFault;
        impl Drop for ClearFault {
            fn drop(&mut self) {
                *HEAL_READ_TIMEOUT.lock().expect("fault lock") = None;
            }
        }
        let dir = tempfile::tempdir().expect("isolated disks");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .build()
            .await;
        let bucket = "deep-timeout-rejoin";
        env.make_bucket(bucket, false).await;
        let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let source = storage
            .mrf_bucket_incarnation_id(bucket)
            .await
            .expect("lookup")
            .expect("live bucket");
        let manager = HealManager::new_without_root_recovery_for_test(
            storage,
            Some(HealConfig {
                max_concurrent_heals: 2,
                set_bulkhead_enable: false,
                mainline_throttle_enable: false,
                ..Default::default()
            }),
        );
        let keys = ["timeout-a", "timeout-b"];
        let mut before = Vec::new();
        for key in keys {
            env.put_object_bytes(bucket, key, vec![17; 1024 * 1024]).await;
            let path = env.disk_paths[0].join(bucket).join(key).join("xl.meta");
            before.push((path.clone(), tokio::fs::read(path).await.expect("seed metadata")));
        }
        env.put_object_bytes(bucket, "repair", vec![99; 128]).await;
        let missing = env.disk_paths[3].join(bucket).join("repair/xl.meta");
        tokio::fs::remove_file(&missing).await.expect("create repairable target");
        let _clear = ClearFault;
        for count in [1, 3] {
            *HEAL_READ_TIMEOUT.lock().expect("fault lock") = Some((bucket.into(), count));
            let mut ids = Vec::new();
            for key in keys {
                let mut request = HealRequest::object(bucket.into(), key.into(), None);
                request.source = HealRequestSource::Scanner;
                request.priority = HealPriority::Low;
                request.options.pool_index = Some(0);
                request.options.set_index = Some(0);
                request.options.scan_mode = HealScanMode::Deep;
                ids.push(request.id.clone());
                assert_eq!(
                    manager.submit_heal_request(request).await.expect("admit scan"),
                    HealAdmissionResult::Accepted
                );
            }
            process_manager_queue_once(&manager).await;
            tokio::time::timeout(Duration::from_secs(2), async {
                while manager.operations_snapshot().await.active_tasks != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("paired completions");
            assert_eq!(
                manager
                    .read_quorum_cooling_sets(manager.runtime().now_instant())
                    .contains(&(0, 0)),
                count == 3
            );
            for id in ids {
                assert!(matches!(
                    manager.get_task_status(&id).await.expect("status"),
                    crate::heal::task::HealTaskStatus::Retrying { .. }
                ));
                manager.cancel_task(&id).await.expect("cancel retry");
            }
        }
        for (path, bytes) in before {
            assert_eq!(tokio::fs::read(path).await.expect("retained metadata"), bytes);
        }
        let mut item = intent("repair");
        item.bucket = bucket.into();
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(item, Some(source), 1, 8192)
            .expect("journal entry");
        writes.mark_persisted();
        writes
            .dispatch_collecting_lifecycle_change(&manager, &MrfConsumerConfig::default())
            .await;
        process_manager_queue_once(&manager).await;
        assert_eq!(manager.get_queue_length().await, 1);
        assert_eq!(writes.depth(), 1);
        assert!(!missing.exists());
        drop(_clear);
        tokio::time::timeout(Duration::from_secs(4), async {
            while !manager.read_quorum_cooling_sets(manager.runtime().now_instant()).is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("cooldown expires");
        process_manager_queue_once(&manager).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while manager.operations_snapshot().await.active_tasks != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("repair completes");
        assert!(missing.is_file());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn heal_quorum_cooldown_stages_one_durable_repair_without_discharge() {
        let dir = tempfile::tempdir().expect("isolated MRF disks");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .build()
            .await;
        let bucket = "partial-write-retention";
        env.make_bucket(bucket, false).await;
        let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let incarnation = storage
            .mrf_bucket_incarnation_id(bucket)
            .await
            .expect("bucket lookup")
            .expect("live bucket");
        let manager = HealManager::new_without_root_recovery_for_test(storage, None);
        let mut writes = PartialWrites::default();
        for key in ["waiting-a", "waiting-b", "waiting-c"] {
            writes
                .admit_with_source_incarnation(intent(key), Some(incarnation), 3, 8192)
                .expect("durable entry");
        }
        let config = MrfConsumerConfig::default();
        manager.cool_set_for_test((0, 0));
        writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
        assert_eq!(manager.get_queue_length().await, 0, "uncommitted entries must not be staged");
        writes.mark_persisted();
        for _ in 0..3 {
            writes.dispatch_collecting_lifecycle_change(&manager, &config).await;
            assert_eq!(manager.get_queue_length().await, 1, "one standby per cooling set across dispatches");
            assert_eq!(manager.try_in_flight_durable_mrf_anchors().expect("owners").len(), 1);
            assert_eq!(writes.depth(), 3);
        }
    }

    #[test]
    fn partial_write_retention_preserves_batch_capacity_for_healthy_sets() {
        let mut writes = PartialWrites::default();
        for (object, set_index) in [("cooling", 0), ("healthy", 1)] {
            let mut intent = intent(object);
            intent.scope.as_mut().expect("scoped test intent").set_index = set_index;
            writes
                .admit_with_source_incarnation(intent, Some(Uuid::new_v4()), 2, 8192)
                .expect("durable backlog should fit");
        }
        writes.mark_persisted();
        let now = Instant::now();
        let ready = writes.ready_keys_for_sets(now, 1, &HashSet::from([(0, 0)]), Some(&HashSet::new()));
        assert_eq!(ready[0].identity.object.as_ref(), "healthy");
        assert_eq!(writes.depth(), 2);
        let both = HashSet::from([(0, 0), (0, 1)]);
        assert!(writes.ready_keys_for_sets(now, 1, &both, None).is_empty());
        let occupied = MrfDurableRepairAnchor::from_intent(&intent("already-queued"), Uuid::new_v4()).expect("scoped owner");
        let ready = writes.ready_keys_for_sets(now, 1, &both, Some(&HashSet::from([occupied])));
        assert_eq!(ready[0].identity.object.as_ref(), "healthy", "the second set gets its own standby");
        let ready = writes.ready_keys_for_sets(now, 2, &HashSet::new(), None);
        assert!(ready.iter().any(|key| key.identity.object.as_ref() == "cooling"));
    }

    #[test]
    fn delete_generation_conflict_stops_dispatch_and_rechecks_the_same_responsibility_on_replay() {
        let original = intent("delete-generation");
        let source = Uuid::new_v4();
        let anchor = MrfDurableRepairAnchor::from_intent(&original, source).expect("source-bound responsibility");
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(original.clone(), Some(source), 1, 8192)
            .expect("admit responsibility");
        writes.mark_persisted();
        writes
            .entries
            .get_mut(&PartialWriteKey::from_anchor(&anchor))
            .expect("admitted entry")
            .anchor = Some(anchor.clone());
        let before = writes.checkpoint_records(super::super::intent_digest);
        let transaction = Uuid::new_v4();
        let stale = MrfDurableRepairAnchor::from_intent(&intent("delete-generation"), source).expect("another lease");
        assert!(!writes.park_delete_generation_conflict(&stale, transaction));
        assert!(writes.park_delete_generation_conflict(&anchor, transaction));
        assert!(writes.ready_keys(Instant::now() + Duration::from_secs(3600), 1).is_empty());
        let checkpoint = writes.checkpoint_records(super::super::intent_digest);
        assert_eq!(checkpoint, before, "the original obligation remains readable by older peers");
        let record = checkpoint.first().expect("retained responsibility");
        let row = writes
            .responsibility(record.responsibility_id)
            .expect("inspect blocked responsibility");
        assert_eq!(row.status, "blocked_delete_generation_conflict");
        assert_eq!(row.delete_transaction_id, Some(transaction));

        let mut replay = PartialWrites::default();
        replay
            .admit_with_source_incarnation(original.clone(), Some(source), 1, 8192)
            .expect("replay durable intent");
        assert!(replay.restore_state(&original, record));
        replay.mark_persisted();
        assert_eq!(replay.ready_keys(Instant::now(), 1), [PartialWriteKey::from_anchor(&anchor)]);
    }

    #[test]
    fn delete_legacy_ambiguous_stops_dispatch_and_rechecks_the_same_responsibility_on_replay() {
        let original = intent("delete-legacy-ambiguous");
        let source = Uuid::new_v4();
        let anchor = MrfDurableRepairAnchor::from_intent(&original, source).expect("source-bound responsibility");
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(original.clone(), Some(source), 1, 8192)
            .expect("admit responsibility");
        writes.mark_persisted();
        writes
            .entries
            .get_mut(&PartialWriteKey::from_anchor(&anchor))
            .expect("admitted entry")
            .anchor = Some(anchor.clone());
        let before = writes.checkpoint_records(super::super::intent_digest);
        let stale = MrfDurableRepairAnchor::from_intent(&intent("delete-legacy-ambiguous"), source).expect("another lease");
        assert!(!writes.park_delete_legacy_ambiguous(&stale));
        assert!(writes.park_delete_legacy_ambiguous(&anchor));
        assert!(writes.ready_keys(Instant::now() + Duration::from_secs(3600), 1).is_empty());
        let summary = writes.lifecycle_summary();
        assert_eq!(summary.blocked_delete_legacy_ambiguous_count, 1);
        let checkpoint = writes.checkpoint_records(super::super::intent_digest);
        assert_eq!(checkpoint, before, "the original obligation remains readable by older peers");
        let record = checkpoint.first().expect("retained responsibility");
        let row = writes
            .responsibility(record.responsibility_id)
            .expect("inspect blocked responsibility");
        assert_eq!(row.status, "blocked_delete_legacy_ambiguous");
        assert_eq!(row.bucket_incarnation_id, Some(source));
        assert!(row.held_since_ms.is_some());
        assert_eq!(row.delete_transaction_id, None);
        assert!(
            writes
                .record_operator_acceptance(
                    8192,
                    MrfLegacyRiskAcceptanceRequest {
                        responsibility_id: record.responsibility_id,
                        expected_bucket_incarnation_id: source,
                        acknowledge_unknown_source_incarnation: false,
                        acknowledge_incarnation_mismatch: false,
                        actor: "operator".to_owned(),
                        reason: "attempt acceptance".to_owned(),
                        reference: "TICKET-9669".to_owned(),
                        request_id: Uuid::new_v4(),
                    },
                )
                .is_err(),
            "ambiguous delete residue must require inspection and recheck instead of risk acceptance"
        );

        let mut replay = PartialWrites::default();
        replay
            .admit_with_source_incarnation(original.clone(), Some(source), 1, 8192)
            .expect("replay durable intent");
        assert!(replay.restore_state(&original, record));
        replay.mark_persisted();
        assert_eq!(replay.ready_keys(Instant::now(), 1), [PartialWriteKey::from_anchor(&anchor)]);
    }

    #[test]
    fn unverified_legacy_without_matching_lifecycle_checkpoint_rechecks_after_restart() {
        let original = intent("legacy");
        let incarnation = Uuid::new_v4();
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(original.clone(), Some(incarnation), 1, 8192)
            .expect("durable intent should be retained");
        writes.mark_persisted();
        let anchor = MrfDurableRepairAnchor::from_intent(&original, incarnation).expect("exact durable anchor");
        writes
            .entries
            .get_mut(&PartialWriteKey::new(&original, Some(incarnation)))
            .expect("resident intent")
            .anchor = Some(anchor.clone());

        assert!(writes.park_unverified_legacy(&anchor));
        assert!(!writes.park_unverified_legacy(&anchor), "duplicate notices are idempotent");
        assert_eq!(writes.lifecycle_summary().held_count, 1);
        assert_eq!(writes.depth(), 1, "holding the intent must preserve responsibility");
        assert!(writes.ready_keys(Instant::now() + Duration::from_secs(60), 1).is_empty());
        assert!(writes.retry_order.is_empty(), "held intents leave the retry index after one pass");

        let replacement = intent("legacy");
        writes
            .admit_with_source_incarnation(replacement, Some(incarnation), 1, 8192)
            .expect("a new generation should become retryable");
        writes.mark_persisted();
        assert_eq!(writes.lifecycle_summary().held_count, 0);
        assert_eq!(writes.ready_keys(Instant::now() + Duration::from_secs(60), 1).len(), 1);

        let mut restarted = PartialWrites::default();
        restarted
            .admit_with_source_incarnation(original, Some(incarnation), 1, 8192)
            .expect("the unchanged journal re-arms the same responsibility after restart");
        restarted.mark_persisted();
        assert_eq!(restarted.lifecycle_summary().held_count, 0);
        assert_eq!(restarted.ready_keys(Instant::now() + Duration::from_secs(60), 1).len(), 1);
    }

    #[test]
    fn lifecycle_checkpoint_restores_hold_and_risk_acceptance_without_claiming_proof() {
        let original = intent("legacy-lifecycle");
        let incarnation = Uuid::new_v4();
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(original.clone(), Some(incarnation), 1, 8192)
            .expect("retain durable intent");
        writes.mark_persisted();
        let responsibility_id = writes
            .entries
            .get(&PartialWriteKey::new(&original, Some(incarnation)))
            .expect("resident responsibility")
            .responsibility_id;
        let anchor = MrfDurableRepairAnchor::from_intent(&original, incarnation).expect("exact durable anchor");
        writes
            .entries
            .get_mut(&PartialWriteKey::new(&original, Some(incarnation)))
            .expect("resident responsibility")
            .anchor = Some(anchor.clone());
        assert!(writes.park_unverified_legacy(&anchor));

        let checkpoint = writes
            .checkpoint_records(|_| Some([7; 32]))
            .into_iter()
            .next()
            .expect("hold state checkpoint");
        let mut restored = PartialWrites::default();
        restored
            .admit_with_source_incarnation(original, Some(incarnation), 1, 8192)
            .expect("replay journal intent before applying lifecycle state");
        assert!(restored.restore_state(&intent("legacy-lifecycle"), &checkpoint));
        restored.mark_persisted();
        assert_eq!(restored.lifecycle_summary().held_count, 1);
        assert!(restored.ready_keys(Instant::now() + Duration::from_secs(60), 1).is_empty());

        let (previous, _) = restored
            .record_operator_acceptance(
                8192,
                risk_acceptance(
                    responsibility_id,
                    incarnation,
                    true,
                    false,
                    "Reviewed against trusted backup; accepting unresolved identity risk",
                    "INC-1234",
                ),
            )
            .expect("explicit risk acceptance");
        assert!(matches!(previous, ResponsibilityState::HeldUnverifiedLegacy { .. }));
        assert_eq!(restored.lifecycle_summary().held_count, 0);
        assert_eq!(restored.lifecycle_summary().operator_accepted_count, 1);
        let accepted_entry = restored
            .entries
            .get(&PartialWriteKey::new(&intent("legacy-lifecycle"), Some(incarnation)))
            .expect("accepted entry");
        assert_eq!(
            restored.bytes(),
            PartialWrites::cost_with_state_and_audit(
                &accepted_entry.intent,
                &accepted_entry.state,
                accepted_entry.last_operator_acceptance.as_ref(),
            )
        );
        let (mut items, next_cursor) = restored.list_unverified_legacy(None, 10);
        let item = items.pop().expect("operator state remains visible");
        assert!(next_cursor.is_none());
        assert_eq!(item.status, "operator_accepted_unverified");

        let pacing = restored
            .entries
            .values_mut()
            .find(|entry| entry.responsibility_id == responsibility_id)
            .expect("held responsibility");
        pacing.attempt_in_flight = true;
        pacing.consecutive_unverified_attempts = 4;
        pacing.next_attempt = Instant::now() + Duration::from_secs(60);
        let (_, accepted) = restored
            .recheck(responsibility_id, incarnation)
            .expect("explicit targeted recheck");
        assert!(matches!(accepted, ResponsibilityState::OperatorAcceptedUnverified { .. }));
        assert_eq!(restored.lifecycle_summary().operator_accepted_count, 0);
        let active_entry = restored
            .entries
            .get(&PartialWriteKey::new(&intent("legacy-lifecycle"), Some(incarnation)))
            .expect("active entry");
        assert!(!active_entry.attempt_in_flight);
        assert_eq!(active_entry.consecutive_unverified_attempts, 0);
        assert!(active_entry.next_attempt <= Instant::now());
        assert_eq!(
            restored.bytes(),
            PartialWrites::cost_with_state_and_audit(
                &active_entry.intent,
                &active_entry.state,
                active_entry.last_operator_acceptance.as_ref(),
            ),
            "recheck must continue accounting for the retained audit record"
        );
        assert!(
            restored.ready_keys(Instant::now(), 1).is_empty(),
            "recheck must commit its checkpoint before dispatch"
        );
        restored.mark_persisted();
        assert_eq!(restored.ready_keys(Instant::now() + Duration::from_secs(60), 1).len(), 1);
    }

    #[test]
    fn restored_held_entry_can_be_refreshed_and_retry_index_cleanup_is_linear() {
        let original = intent("refresh-after-recreate");
        let original_incarnation = Uuid::new_v4();
        let recreated_incarnation = Uuid::new_v4();
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(original.clone(), Some(original_incarnation), 1, 8192)
            .expect("durable intent should be retained");
        writes.mark_persisted();
        let anchor = MrfDurableRepairAnchor::from_intent(&original, original_incarnation).expect("anchor");
        writes
            .entries
            .get_mut(&PartialWriteKey::new(&original, Some(original_incarnation)))
            .expect("entry")
            .anchor = Some(anchor.clone());
        assert!(writes.park_unverified_legacy(&anchor));
        let checkpoint = writes.checkpoint_records(|_| Some([4; 32])).remove(0);

        let mut restored = PartialWrites::default();
        restored
            .admit_with_source_incarnation(original.clone(), Some(original_incarnation), 1, 8192)
            .expect("replay creates retry index entry");
        assert!(restored.restore_state(&original, &checkpoint));
        let (previous, _) = restored
            .replace_observed_incarnation(
                checkpoint.responsibility_id,
                Some(original_incarnation),
                recreated_incarnation,
                Some(original_incarnation),
            )
            .expect("refresh should reclassify the changed generation");
        assert!(matches!(
            restored.intent_for_responsibility(checkpoint.responsibility_id),
            Some((_, ResponsibilityState::BucketIncarnationChanged { observed_bucket_incarnation_id, .. }, _))
                if observed_bucket_incarnation_id == recreated_incarnation
        ));
        assert!(
            restored
                .retry_index
                .contains(&PartialWriteKey::new(&original, Some(original_incarnation)))
        );
        assert_eq!(restored.retry_order.len(), 1, "restoration must not scan/reinsert the full retry queue");
        restored.restore_operator_state(checkpoint.responsibility_id, previous, None);
        assert!(
            restored
                .retry_index
                .contains(&PartialWriteKey::new(&original, Some(original_incarnation)))
        );
        assert_eq!(restored.retry_order.len(), 1, "rollback leaves one lazily cleaned queue key");
    }

    #[test]
    fn lifecycle_actions_reject_stale_generation_and_incarnation() {
        let original = intent("legacy-stale");
        let incarnation = Uuid::new_v4();
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(original.clone(), Some(incarnation), 1, 8192)
            .expect("retain durable intent");
        let anchor = MrfDurableRepairAnchor::from_intent(&original, incarnation).expect("exact durable anchor");
        writes
            .entries
            .get_mut(&PartialWriteKey::new(&original, Some(incarnation)))
            .expect("resident responsibility")
            .anchor = Some(anchor.clone());
        assert!(writes.park_unverified_legacy(&anchor));
        let id = writes
            .entries
            .get(&PartialWriteKey::new(&original, Some(incarnation)))
            .expect("entry")
            .responsibility_id;

        assert!(
            writes
                .record_operator_acceptance(8192, risk_acceptance(id, Uuid::new_v4(), true, false, "reason", "INC-1234"))
                .is_err()
        );
        assert!(
            writes
                .record_operator_acceptance(8192, risk_acceptance(Uuid::new_v4(), incarnation, true, false, "reason", "INC-1234"))
                .is_err()
        );
        assert!(
            writes
                .record_operator_acceptance(8192, risk_acceptance(id, incarnation, true, false, " ", "INC-1234"))
                .is_err()
        );
        assert_eq!(writes.lifecycle_summary().held_count, 1);
    }

    #[test]
    fn source_bucket_incarnation_mismatch_is_parked_until_explicit_risk_ack() {
        let source = Uuid::new_v4();
        let observed = Uuid::new_v4();
        let item = intent("recreated-bucket");
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(item.clone(), Some(source), 1, 8192)
            .expect("retain generation-bound durable intent");
        let key = PartialWriteKey::new(&item, Some(source));
        let entry = writes.entries.get_mut(&key).expect("resident intent");
        writes.index.transition(
            entry,
            ResponsibilityState::BucketIncarnationChanged {
                source_bucket_incarnation_id: source,
                observed_bucket_incarnation_id: observed,
                detected_at_ms: unix_now_ms(),
            },
        );
        let responsibility_id = entry.responsibility_id;

        assert!(
            writes
                .record_operator_acceptance(
                    8192,
                    risk_acceptance(
                        responsibility_id,
                        observed,
                        false,
                        false,
                        "The old bucket generation is no longer available",
                        "INC-5678",
                    ),
                )
                .is_err()
        );
        let (accepted, _) = writes
            .record_operator_acceptance(
                8192,
                risk_acceptance(
                    responsibility_id,
                    observed,
                    false,
                    true,
                    "The old bucket generation is no longer available",
                    "INC-5678",
                ),
            )
            .expect("generation mismatch requires and accepts explicit acknowledgment");
        assert!(matches!(accepted, ResponsibilityState::BucketIncarnationChanged { .. }));
        let (items, _) = writes.list_unverified_legacy(None, 10);
        let item = items.into_iter().next().expect("mismatch disposition remains visible");
        assert_eq!(item.source_bucket_incarnation_id, Some(source));
        assert!(item.accepted.is_some_and(|audit| audit.acknowledged_incarnation_mismatch));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn same_key_bucket_incarnations_keep_separate_lifecycle_records_through_replay() {
        use crate::heal::mrf_queue::{MrfConsumerConfig, MrfQueue, MrfRuntime};

        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_same_key_incarnation_replay")
            .build()
            .await;
        let bucket = "partial-write-retention";
        env.make_bucket(bucket, false).await;
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
        let disks = super::super::journal_disks().await;
        assert!(!disks.is_empty(), "test environment must register local MRF disks");

        let old_incarnation = Uuid::new_v4();
        let current_incarnation = env.ecstore.pools[0]
            .get_disks(0)
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("current bucket incarnation must be available");
        assert_ne!(old_incarnation, current_incarnation);

        let old_intent = intent("same-object");
        let mut writes = PartialWrites::default();
        writes
            .admit_with_source_incarnation(old_intent.clone(), Some(old_incarnation), 2, 64 * 1024)
            .expect("retain the old bucket's partial-write responsibility");
        let old_key = PartialWriteKey::new(&old_intent, Some(old_incarnation));
        let old_entry = writes.entries.get(&old_key).expect("old responsibility should be resident");
        let old_id = old_entry.responsibility_id;
        let retained_old_intent = old_entry.intent.clone();
        let old_anchor =
            super::super::MrfDurableRepairAnchor::from_intent(&retained_old_intent, old_incarnation).expect("old proof anchor");
        writes
            .entries
            .get_mut(&old_key)
            .expect("old responsibility remains resident")
            .anchor = Some(old_anchor.clone());
        assert!(writes.park_unverified_legacy(&old_anchor));
        let old_request_id = Uuid::new_v4();
        writes
            .record_operator_acceptance(
                64 * 1024,
                MrfLegacyRiskAcceptanceRequest {
                    responsibility_id: old_id,
                    expected_bucket_incarnation_id: old_incarnation,
                    acknowledge_unknown_source_incarnation: false,
                    acknowledge_incarnation_mismatch: false,
                    actor: "integration-test-operator".to_string(),
                    reason: "Keep the old bucket generation's disposition attached to its own responsibility".to_string(),
                    reference: "TEST-ISSUE-8192-G1".to_string(),
                    request_id: old_request_id,
                },
            )
            .expect("old-generation risk disposition should be recorded");

        let current_intent = intent("same-object");
        assert_eq!(
            super::super::intent_digest(&retained_old_intent),
            super::super::intent_digest(&current_intent),
            "the two bucket incarnations must exercise the same journal identity digest"
        );
        writes
            .admit_with_source_incarnation(current_intent.clone(), Some(current_incarnation), 2, 64 * 1024)
            .expect("retain the replacement bucket's separate responsibility");
        writes.mark_persisted();
        assert_eq!(writes.depth(), 2, "different bucket incarnations are distinct responsibilities");
        let current_key = PartialWriteKey::new(&current_intent, Some(current_incarnation));
        let current_entry = writes
            .entries
            .get(&current_key)
            .expect("current responsibility should be resident");
        let current_id = current_entry.responsibility_id;
        assert_ne!(old_id, current_id);
        assert!(matches!(current_entry.state, ResponsibilityState::Active {}));
        assert!(current_entry.last_operator_acceptance.is_none());
        assert!(
            !writes.park_unverified_legacy(&old_anchor),
            "a delayed G1 hold event must not alter the G2 responsibility"
        );
        assert!(matches!(
            writes.intent_for_responsibility(current_id),
            Some((_, ResponsibilityState::Active {}, Some(source))) if source == current_incarnation
        ));

        let mut journal = Vec::new();
        for pending in writes.intents() {
            assert!(
                super::super::encode_intent(pending, &mut journal),
                "both generations must fit the journal"
            );
        }
        let (decoded_intents, truncated) = super::super::decode_journal(&journal);
        assert_eq!(truncated, 0);
        assert_eq!(decoded_intents.len(), 2, "the journal must retain both incarnations");
        assert_eq!(
            super::super::intent_digest(&decoded_intents[0]),
            super::super::intent_digest(&decoded_intents[1])
        );

        let owner = Uuid::new_v4();
        let sequence = 7;
        let config = MrfConsumerConfig::default();
        let lifecycle_limit = config.journal_max_bytes.saturating_mul(4);
        let records = writes.checkpoint_records(super::super::intent_digest);
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].intent_digest, records[1].intent_digest);
        let lifecycle = super::super::encode_mrf_lifecycle_checkpoint(
            crate::heal::mrf_queue::MRF_LIFECYCLE_FORMAT_VERSION,
            owner,
            sequence,
            records,
            lifecycle_limit,
        )
        .expect("same-key generations need distinct lifecycle records");
        super::super::snapshot::publish_committed_snapshot_with_companion(
            &disks,
            owner,
            sequence,
            &journal,
            config.journal_max_bytes,
            Some((&super::super::MRF_LIFECYCLE_PATHS, &lifecycle, lifecycle_limit)),
        )
        .await
        .expect("publish journal and both lifecycle records together");

        let mut queue = MrfQueue::new(config.queue_capacity, config.queue_max_bytes);
        let replay = super::super::replay_into(&manager, &mut queue, &mut None, config.journal_max_bytes).await;
        assert_eq!(replay.replayed, 2);
        assert_eq!(queue.depth(), 0, "durable generations bypass ordinary MRF coalescing");
        assert_eq!(replay.partial_writes.len(), 2, "replay must preserve both responsibilities");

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
            backoff_until: None,
        };
        runtime.adopt_replayed_partial_writes(replay.partial_writes);
        assert_eq!(runtime.partial_writes.depth(), 2);
        assert!(matches!(
            runtime.partial_writes.intent_for_responsibility(old_id),
            Some((_, ResponsibilityState::OperatorAcceptedUnverified { request_id, .. }, Some(source)))
                if source == old_incarnation && request_id == old_request_id
        ));
        assert!(matches!(
            runtime.partial_writes.intent_for_responsibility(current_id),
            Some((_, ResponsibilityState::Active {}, Some(source))) if source == current_incarnation
        ));
        assert!(runtime.partial_writes.last_operator_acceptance(current_id).is_none());

        let replayed_old_intent = runtime
            .partial_writes
            .intent_for_responsibility(old_id)
            .expect("old lifecycle responsibility should remain addressable")
            .0;
        let replayed_current_intent = runtime
            .partial_writes
            .intent_for_responsibility(current_id)
            .expect("current lifecycle responsibility should remain addressable")
            .0;
        let replayed_old_anchor = super::super::MrfDurableRepairAnchor::from_intent(&replayed_old_intent, old_incarnation)
            .expect("replayed old-generation proof anchor");
        let replayed_current_anchor =
            super::super::MrfDurableRepairAnchor::from_intent(&replayed_current_intent, current_incarnation)
                .expect("replayed current-generation proof anchor");
        runtime
            .partial_writes
            .entries
            .get_mut(&PartialWriteKey::new(&replayed_old_intent, Some(old_incarnation)))
            .expect("old-generation entry after replay")
            .anchor = Some(replayed_old_anchor.clone());
        runtime
            .partial_writes
            .entries
            .get_mut(&PartialWriteKey::new(&replayed_current_intent, Some(current_incarnation)))
            .expect("current-generation entry after replay")
            .anchor = Some(replayed_current_anchor.clone());

        let verified_event = |anchor: &super::super::MrfDurableRepairAnchor| MrfVerifiedRepairEvent {
            kind: anchor.kind,
            bucket: anchor.bucket.clone(),
            object: anchor.object.clone(),
            version_id: anchor.version_id,
            scope: anchor.scope,
            delete_marker_purge: anchor.delete_marker_purge,
            lease: Some(anchor.lease),
            bucket_incarnation_id: anchor.bucket_incarnation_id,
            disposition: MrfVerifiedRepairDisposition::Repaired,
        };
        rustfs_common::mrf_channel::note_mrf_verified_repair(verified_event(&replayed_old_anchor));
        runtime.discharge_durable_replay_anchors();
        assert!(runtime.partial_writes.intent_for_responsibility(old_id).is_none());
        assert!(
            runtime.partial_writes.intent_for_responsibility(current_id).is_some(),
            "a matching G1 proof must not release G2"
        );
        let current_entry = runtime
            .partial_writes
            .entries
            .get_mut(&PartialWriteKey::new(&replayed_current_intent, Some(current_incarnation)))
            .expect("current responsibility");
        current_entry.defer_unverified_attempt(Instant::now(), Duration::from_secs(60));
        assert!(current_entry.next_attempt > Instant::now());
        rustfs_common::mrf_channel::note_mrf_verified_repair(verified_event(&replayed_current_anchor));
        runtime.discharge_durable_replay_anchors();
        assert!(runtime.partial_writes.intent_for_responsibility(current_id).is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn source_bound_repair_preserves_same_key_unknown_responsibility_through_replay() {
        use crate::heal::mrf_queue::{MrfConsumerConfig, MrfQueue, MrfRuntime};

        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_unknown_and_bound_replay")
            .build()
            .await;
        let bucket = "partial-write-retention";
        env.make_bucket(bucket, false).await;
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));
        let disks = super::super::journal_disks().await;
        assert!(!disks.is_empty(), "the fixture must register real MRF journal disks");
        let incarnation = env.ecstore.pools[0]
            .get_disks(0)
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("the fixture must have an authoritative current incarnation");
        let config = MrfConsumerConfig::default();
        let mut writes = PartialWrites::default();
        let legacy = intent("same-object-unknown-source");
        writes
            .admit_with_source_incarnation(legacy.clone(), None, 2, 64 * 1024)
            .expect("retain a legacy responsibility without inventing its source");
        writes.mark_persisted();
        assert!(!writes.dispatch_collecting_lifecycle_change(&manager, &config).await);
        assert_eq!(writes.lifecycle_summary().legacy_generation_unknown_count, 1);
        let original_unknown = writes.checkpoint_records(super::super::intent_digest).remove(0);
        assert_eq!(original_unknown.source_bucket_incarnation_id, None);
        assert!(matches!(original_unknown.state, ResponsibilityState::Active {}));
        assert_eq!(writes.list_unverified_legacy(None, 10).0[0].status, "legacy_generation_unobserved");

        let current = intent("same-object-unknown-source");
        assert_eq!(super::super::intent_digest(&legacy), super::super::intent_digest(&current));
        writes
            .admit_with_source_incarnation(current.clone(), Some(incarnation), 2, 64 * 1024)
            .expect("a source-bound write must coexist with the same-key unknown responsibility");
        writes.mark_persisted();
        assert_eq!(writes.depth(), 2);
        let current_id = writes
            .entries
            .get(&PartialWriteKey::new(&current, Some(incarnation)))
            .expect("the source-bound responsibility must be distinct")
            .responsibility_id;
        assert_ne!(original_unknown.responsibility_id, current_id);

        let mut journal = Vec::new();
        for retained in writes.intents() {
            assert!(super::super::encode_intent(retained, &mut journal));
        }
        let lifecycle_limit = config.journal_max_bytes.saturating_mul(4);
        let owner = Uuid::new_v4();
        let lifecycle = super::super::encode_mrf_lifecycle_checkpoint(
            crate::heal::mrf_queue::MRF_LIFECYCLE_FORMAT_VERSION,
            owner,
            7,
            writes.checkpoint_records(super::super::intent_digest),
            lifecycle_limit,
        )
        .expect("both same-digest source identities must be representable");
        super::super::snapshot::publish_committed_snapshot_with_companion(
            &disks,
            owner,
            7,
            &journal,
            config.journal_max_bytes,
            Some((&super::super::MRF_LIFECYCLE_PATHS, &lifecycle, lifecycle_limit)),
        )
        .await
        .expect("publish the actual journal and lifecycle companion atomically");

        let mut queue = MrfQueue::new(config.queue_capacity, config.queue_max_bytes);
        let replay = super::super::replay_into(&manager, &mut queue, &mut None, config.journal_max_bytes).await;
        assert_eq!(replay.partial_writes.len(), 2);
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
            backoff_until: None,
        };
        runtime.adopt_replayed_partial_writes(replay.partial_writes);
        let current_entry = runtime
            .partial_writes
            .entries
            .get_mut(&PartialWriteKey::new(&current, Some(incarnation)))
            .expect("replay must restore the source-bound responsibility");
        assert_eq!(current_entry.responsibility_id, current_id);
        let anchor = MrfDurableRepairAnchor::from_intent(&current_entry.intent, incarnation)
            .expect("the replayed attempt must supply its own exact proof anchor");
        current_entry.anchor = Some(anchor.clone());
        let proof = |lease| MrfVerifiedRepairEvent {
            kind: anchor.kind,
            bucket: anchor.bucket.clone(),
            object: anchor.object.clone(),
            version_id: anchor.version_id,
            scope: anchor.scope,
            delete_marker_purge: anchor.delete_marker_purge,
            lease,
            bucket_incarnation_id: anchor.bucket_incarnation_id,
            disposition: MrfVerifiedRepairDisposition::Repaired,
        };
        assert_ne!(current.lease, Some(anchor.lease), "replay must rotate the live attempt lease");
        rustfs_common::mrf_channel::note_mrf_verified_repair(proof(current.lease));
        runtime.discharge_durable_replay_anchors();
        assert_eq!(
            runtime.partial_writes.depth(),
            2,
            "a pre-restart proof cannot release either responsibility"
        );
        rustfs_common::mrf_channel::note_mrf_verified_repair(proof(Some(anchor.lease)));
        runtime.discharge_durable_replay_anchors();
        assert!(runtime.partial_writes.intent_for_responsibility(current_id).is_none());
        assert_eq!(runtime.partial_writes.depth(), 1);
        assert_eq!(
            runtime.partial_writes.checkpoint_records(super::super::intent_digest),
            vec![original_unknown.clone()]
        );
        assert!(runtime.flush().await, "the retained unknown must reach a new durable checkpoint");

        let mut queue = MrfQueue::new(runtime.config.queue_capacity, runtime.config.queue_max_bytes);
        let replay = super::super::replay_into(&manager, &mut queue, &mut None, runtime.config.journal_max_bytes).await;
        assert_eq!(replay.partial_writes.len(), 1, "a second restart must retain only the unresolved unknown");
        let (_, record) = &replay.partial_writes[0];
        assert_eq!(
            record.as_ref(),
            Some(&original_unknown),
            "ID, missing source, state and detection time must survive"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn durable_mrf_anchor_retires_only_after_exact_bucket_generation_is_deleted() {
        use super::super::{MrfQueue, MrfRuntime};

        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("rustfs_mrf_retirement_proof")
            .build()
            .await;
        let bucket = "mrf-retired-generation";
        env.make_bucket(bucket, false).await;
        let incarnation = env
            .ecstore
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .expect("current generation identity");
        let storage: Arc<dyn HealStorageAPI> = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(storage, None));

        let mut item = intent("durable-object");
        item.bucket = Arc::from(bucket);
        let mut partial_writes = PartialWrites::default();
        partial_writes
            .admit_with_source_incarnation(item.clone(), Some(incarnation), 1, 8192)
            .expect("retain exact old-generation responsibility");
        partial_writes.mark_persisted();
        assert!(
            partial_writes.anchors().next().is_none(),
            "this responsibility has not reached object-heal admission"
        );

        assert!(
            !manager
                .mrf_bucket_incarnation_retired(bucket, incarnation)
                .await
                .expect("live generation is queryable"),
            "a live generation cannot retire its MRF anchors"
        );
        env.ecstore
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("normal bucket deletion publishes durable retirement evidence");

        retirement_tests::check_retirement_once(&mut partial_writes, manager.as_ref()).await;
        let config = MrfConsumerConfig::default();
        let mut runtime = MrfRuntime {
            partial_writes,
            queue: MrfQueue::new(config.queue_capacity, config.journal_max_bytes),
            config,
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 1,
            lifecycle_format_version: crate::heal::mrf_queue::MRF_LIFECYCLE_FORMAT_VERSION,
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
        runtime.discharge_durable_replay_anchors();
        assert_eq!(
            runtime.partial_writes.depth(),
            0,
            "retirement proof should discharge the exact old anchor"
        );
        assert!(runtime.dirty, "discharging durable responsibility must publish a successor checkpoint");

        let manually_removed_bucket = "mrf-manually-removed-volume";
        env.make_bucket(manually_removed_bucket, false).await;
        let manual_incarnation = env
            .ecstore
            .bucket_incarnation_id_from_disk(manually_removed_bucket)
            .await
            .expect("manual-removal bucket generation identity");
        for disk_path in &env.disk_paths {
            tokio::fs::remove_dir_all(disk_path.join(manually_removed_bucket))
                .await
                .expect("simulate out-of-band volume removal");
        }
        assert!(
            !manager
                .mrf_bucket_incarnation_retired(manually_removed_bucket, manual_incarnation)
                .await
                .expect("missing retirement proof is authoritative absence of proof"),
            "out-of-band disk removal must not be mistaken for a durable retirement record"
        );
    }

    #[test]
    fn lifecycle_listing_uses_stable_bounded_cursors() {
        let mut writes = PartialWrites::default();
        for (index, object) in ["a", "b", "c", "d"].into_iter().enumerate() {
            let item = intent(object);
            let incarnation = Uuid::from_u128(100 + u128::try_from(index).expect("small test index"));
            writes
                .admit_with_source_incarnation(item.clone(), Some(incarnation), 4, 8192)
                .expect("retain durable intent");
            let key = PartialWriteKey::new(&item, Some(incarnation));
            let entry = writes.entries.get_mut(&key).expect("resident intent");
            writes.index.remove(entry);
            entry.responsibility_id = Uuid::from_u128(u128::try_from(index + 1).expect("small test index"));
            writes.index.insert(entry, key);
            let anchor = MrfDurableRepairAnchor::from_intent(&item, incarnation).expect("exact durable anchor");
            entry.anchor = Some(anchor.clone());
            assert!(writes.park_unverified_legacy(&anchor));
        }

        let (first, cursor) = writes.list_unverified_legacy(None, 2);
        assert_eq!(first.len(), 2);
        let cursor = cursor.expect("more entries should expose a continuation cursor");
        let (second, next_cursor) = writes.list_unverified_legacy(Some(cursor), 2);
        assert_eq!(second.len(), 2);
        assert!(next_cursor.is_none(), "the last page must omit its cursor");
        assert!(first.last().expect("first page").responsibility_id < second[0].responsibility_id);
    }

    #[test]
    fn partial_write_retention_adopts_replay_anchor_before_generation_replacement() {
        use super::super::{MrfQueue, MrfRuntime};
        let old = intent("replayed");
        let anchor = MrfDurableRepairAnchor::from_intent(&old, Uuid::new_v4()).expect("replay anchor");
        let config = MrfConsumerConfig::default();
        let mut runtime = MrfRuntime {
            queue: MrfQueue::new(config.queue_capacity, config.journal_max_bytes),
            partial_writes: PartialWrites::default(),
            config,
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 1,
            lifecycle_format_version: crate::heal::mrf_queue::MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: true,
            retain_replay_journal: false,
            replay_readable: true,
            durable_replay_anchors: vec![anchor],
            replay_cleanup: None,
            runtime_checkpoint: None,
            backoff_until: None,
        };
        runtime.adopt_replayed_partial_writes(vec![(old, None)]);
        assert!(
            runtime.durable_replay_anchors.is_empty(),
            "the live record must be the single proof owner"
        );
        assert!(runtime.retained_replay_journal(), "adoption cannot release the startup checkpoint");
        runtime
            .admit_partial_write(intent("replayed"), None)
            .expect("new generation should be retained");
        assert!(
            runtime.retained_replay_journal(),
            "replacement must retain responsibility before its checkpoint"
        );
        assert_eq!(runtime.partial_writes.depth(), 1);
        assert!(runtime.dirty);
    }

    #[test]
    fn partial_write_retention_new_generation_rejects_old_proof_and_requires_checkpoint() {
        let mut writes = PartialWrites::default();
        let first = intent("same-key");
        let key = PartialWriteKey::new(&first, None);
        let incarnation = Uuid::new_v4();
        let old_anchor = MrfDurableRepairAnchor::from_intent(&first, incarnation).expect("first anchor should be complete");
        writes.admit(first, 1, 4096).expect("first write should fit");
        writes.entries.get_mut(&key).expect("first entry should exist").anchor = Some(old_anchor.clone());
        writes.mark_persisted();
        let second = intent("same-key");
        let new_anchor = MrfDurableRepairAnchor::from_intent(&second, incarnation).expect("second anchor should be complete");
        assert_ne!(old_anchor.lease, new_anchor.lease);
        writes
            .admit(second, 1, 4096)
            .expect("replacement should share the bounded slot");
        assert!(!writes.entries[&key].persisted, "a previous checkpoint does not admit the new generation");
        let stale_proof = HashMap::from([(old_anchor, MrfVerifiedRepairDisposition::Repaired)]);
        assert!(
            !writes.discharge_proved(&stale_proof, unix_now_ms()),
            "an old proof cannot remove a generation without an anchor"
        );
        writes.entries.get_mut(&key).expect("replacement should exist").anchor = Some(new_anchor.clone());
        assert!(!writes.discharge_proved(&stale_proof, unix_now_ms()));
        assert_eq!(writes.depth(), 1, "unproven replacement must remain even after exhausting hint attempts");
        assert!(
            writes.discharge_proved(&HashMap::from([(new_anchor, MrfVerifiedRepairDisposition::Repaired)]), unix_now_ms()),
            "only the replacement's matched proof releases it"
        );
        assert_eq!(writes.bytes(), 0);
    }

    #[test]
    fn mrf_delete_retry_yields_once_per_lease_without_discharge_or_starvation() {
        let source = Uuid::new_v4();
        let mut writes = PartialWrites::default();
        let first = intent("delete-waiting");
        let other = intent("ordinary-partial");
        let key = PartialWriteKey::new(&first, Some(source));
        let other_key = PartialWriteKey::new(&other, Some(source));
        let anchor = MrfDurableRepairAnchor::from_intent(&first, source).expect("anchor");
        for item in [first, other] {
            writes
                .admit_with_source_incarnation(item, Some(source), 2, 8192)
                .expect("admit");
        }
        writes.mark_persisted();
        let checkpoint = writes.checkpoint_records(|_| Some([1; 32]));
        let now = Instant::now();
        let backoff = Duration::from_secs(5);
        let entry = writes.entries.get_mut(&key).expect("pending");
        entry.anchor = Some(anchor.clone());
        assert!(
            !entry.defer_delete_retry(&anchor, now, backoff, || true),
            "first attempt is never delayed"
        );
        entry.defer_unverified_attempt(now, backoff);
        let due = entry.next_attempt;
        assert!(!entry.defer_delete_retry(&anchor, due, backoff, || false), "no deletion evidence");
        entry.attempt_in_flight = true;
        assert!(
            !entry.defer_delete_retry(&anchor, due, backoff, || true),
            "scheduler still owns this work"
        );
        entry.attempt_in_flight = false;
        assert!(entry.defer_delete_retry(&anchor, due, backoff, || true));
        assert_eq!(entry.next_attempt, due + backoff);
        assert_eq!(writes.ready_keys(due, 8), vec![other_key], "unrelated keys stay eligible");
        assert!(writes.ready_keys(due + backoff, 8).contains(&key));
        let entry = writes.entries.get_mut(&key).expect("pending");
        assert!(
            !entry.defer_delete_retry(&anchor, due + backoff, backoff, || true),
            "persistent faults must surface"
        );
        assert_eq!(entry.anchor.as_ref(), Some(&anchor));
        assert_eq!(writes.checkpoint_records(|_| Some([1; 32])), checkpoint);

        let replacement = intent("delete-waiting");
        let replacement_anchor = MrfDurableRepairAnchor::from_intent(&replacement, source).expect("new lease");
        writes
            .admit_with_source_incarnation(replacement, Some(source), 2, 8192)
            .expect("replace");
        writes.mark_persisted();
        let entry = writes.entries.get_mut(&key).expect("replacement");
        entry.anchor = Some(replacement_anchor.clone());
        entry.defer_unverified_attempt(now, backoff);
        assert!(
            !entry.defer_delete_retry(&anchor, due, backoff, || true),
            "old lease cannot delay a new write"
        );
        assert!(entry.defer_delete_retry(&replacement_anchor, due, backoff, || true));
        assert!(writes.wake_ready_scopes(&HashSet::from([(0, 0)]), false, None));
        assert!(writes.ready_keys(Instant::now(), 8).contains(&key), "member recovery expedites the retry");
    }

    #[test]
    fn mrf_recovery_wakes_only_ready_sets_and_preserves_normal_retry_deadlines() {
        use crate::heal::mrf_queue::MrfRecoveryMonitor;
        use crate::heal::storage::MrfSetReadiness;

        let mut monitor = MrfRecoveryMonitor::default();
        let mut writes = PartialWrites::default();
        let incarnation = Uuid::new_v4();
        let deadline = Instant::now() + Duration::from_secs(3600);
        let mut add = |object: &str, pool: Option<u32>| {
            let mut item = intent(object);
            item.scope = pool.map(|pool_index| MrfScope {
                pool_index,
                set_index: 0,
            });
            let key = PartialWriteKey::new(&item, Some(incarnation));
            writes
                .admit_with_source_incarnation(item, Some(incarnation), 8, 64 * 1024)
                .expect("admit");
            let entry = writes.entries.get_mut(&key).expect("admitted");
            entry.next_attempt = deadline;
            entry.anchor = MrfDurableRepairAnchor::from_intent(&entry.intent, incarnation);
            key
        };
        let waiting = add("returning-peer", Some(0));
        let healthy = add("other-pool", Some(1));
        let unknown = add("unknown-set", Some(2));
        let unscoped = add("unscoped", None);
        let parked = add("parked", Some(0));
        let active = add("in-flight", Some(0));
        writes.mark_persisted();
        let parked_anchor = writes.entries[&parked].anchor.clone().expect("parked anchor");
        assert!(writes.park_delete_legacy_ambiguous(&parked_anchor));
        let active_anchor = writes.entries[&active].anchor.clone().expect("active anchor");
        writes.entries.get_mut(&active).expect("active").attempt_in_flight = true;
        let in_flight = || Some(HashSet::from([active_anchor.clone()]));

        let snapshot = |count| MrfSetReadiness::from_counts([((0, 0), 9), ((1, 0), 4)], vec![((0, 0), count), ((1, 0), 4)]);
        assert!(!monitor.observe(snapshot(6), true, &mut writes, in_flight));
        assert_eq!(writes.ready_keys(Instant::now(), 8), vec![healthy]);
        assert!(!monitor.observe(snapshot(7), false, &mut writes, in_flight));
        assert_eq!(writes.entries[&waiting].next_attempt, deadline);
        assert_eq!(writes.entries[&unscoped].next_attempt, deadline);
        assert!(
            writes.ready_keys(deadline, 8).contains(&waiting),
            "due work remains eligible on a degraded set"
        );

        assert!(monitor.observe(snapshot(9), false, &mut writes, in_flight));
        assert!(writes.entries[&waiting].next_attempt < deadline);
        assert!(writes.entries[&unscoped].next_attempt < deadline);
        assert_eq!(writes.entries[&unknown].next_attempt, deadline);
        assert!(writes.entries[&active].attempt_in_flight);
        assert!(writes.entries[&parked].is_parked());
        writes.entries.get_mut(&waiting).expect("returning peer").next_attempt = deadline;
        assert!(!monitor.observe(snapshot(9), false, &mut writes, in_flight));
        assert_eq!(writes.entries[&waiting].next_attempt, deadline, "steady state must preserve backoff");
        assert!(monitor.observe(snapshot(9), true, &mut writes, in_flight));
        assert!(writes.entries[&waiting].next_attempt < deadline);
    }

    #[test]
    fn mrf_recovery_rejects_empty_duplicate_unknown_and_incomplete_topology() {
        use crate::heal::storage::MrfSetReadiness;

        let configured = [((0, 0), 9), ((1, 0), 4)];
        for snapshot in [
            MrfSetReadiness::from_counts([], vec![]),
            MrfSetReadiness::from_counts(configured, vec![]),
            MrfSetReadiness::from_counts(configured, vec![((0, 0), 9), ((0, 0), 9)]),
            MrfSetReadiness::from_counts(configured, vec![((2, 0), 9)]),
            MrfSetReadiness::from_counts([((0, 0), 0)], vec![((0, 0), 0)]),
        ] {
            assert!(snapshot.ready.is_empty());
            assert!(!snapshot.all_ready);
        }
        let partial = MrfSetReadiness::from_counts(configured, vec![((0, 0), 9)]);
        assert_eq!(partial.ready, HashSet::from([(0, 0)]));
        assert!(!partial.all_ready);
    }

    #[test]
    fn wake_scopes_clears_stale_attempt_in_flight_and_keeps_active_tasks() {
        let incarnation = Uuid::new_v4();
        let mut writes = PartialWrites::default();

        let stale_item = intent("stale-in-flight");
        let active_item = intent("still-in-flight");
        let parked_item = intent("parked-legacy");
        let unpersisted_item = intent("unpersisted");

        for item in [&stale_item, &active_item, &parked_item] {
            writes
                .admit_with_source_incarnation(item.clone(), Some(incarnation), 8, 64 * 1024)
                .expect("retain durable intent");
        }
        writes.mark_persisted();
        writes
            .admit_with_source_incarnation(unpersisted_item.clone(), Some(incarnation), 8, 64 * 1024)
            .expect("retain unpersisted durable intent");

        let stale_key = PartialWriteKey::new(&stale_item, Some(incarnation));
        let active_key = PartialWriteKey::new(&active_item, Some(incarnation));
        let parked_key = PartialWriteKey::new(&parked_item, Some(incarnation));
        let unpersisted_key = PartialWriteKey::new(&unpersisted_item, Some(incarnation));

        let stale_anchor = MrfDurableRepairAnchor::from_intent(&stale_item, incarnation).expect("stale anchor");
        let active_anchor = MrfDurableRepairAnchor::from_intent(&active_item, incarnation).expect("active anchor");
        let parked_anchor = MrfDurableRepairAnchor::from_intent(&parked_item, incarnation).expect("parked anchor");
        let future = Instant::now() + Duration::from_secs(20);

        {
            let entry = writes.entries.get_mut(&stale_key).expect("stale entry");
            entry.anchor = Some(stale_anchor.clone());
            entry.attempt_in_flight = true;
            entry.consecutive_unverified_attempts = 3;
            entry.next_attempt = future;
        }
        {
            let entry = writes.entries.get_mut(&active_key).expect("active entry");
            entry.anchor = Some(active_anchor.clone());
            entry.attempt_in_flight = true;
            entry.consecutive_unverified_attempts = 2;
            entry.next_attempt = future;
        }
        writes.entries.get_mut(&parked_key).expect("parked entry").anchor = Some(parked_anchor.clone());
        assert!(writes.park_unverified_legacy(&parked_anchor));
        {
            let entry = writes.entries.get_mut(&unpersisted_key).expect("unpersisted entry");
            entry.attempt_in_flight = true;
            entry.next_attempt = future;
        }

        let live_in_flight = HashSet::from([active_anchor.clone()]);
        let both_in_flight = HashSet::from([stale_anchor, active_anchor]);

        // Lock contention (`None`) or a genuinely active anchor must not clear `attempt_in_flight`.
        assert!(!writes.wake_all_active_scopes(None));
        assert!(!writes.wake_all_active_scopes(Some(&both_in_flight)));
        assert!(writes.entries[&stale_key].attempt_in_flight);
        assert!(writes.entries[&active_key].attempt_in_flight);

        // Unrelated recovered scope must not wake `(0, 0)`.
        let unrelated_scope = HashSet::from([(1, 1)]);
        assert!(!writes.wake_recovered_scopes(&unrelated_scope, Some(&live_in_flight)));
        assert!(writes.entries[&stale_key].attempt_in_flight);

        // Matching recovered scope clears stale `attempt_in_flight`, resets backoff, and makes it immediately ready.
        let matching_scope = HashSet::from([(0, 0)]);
        assert!(writes.wake_recovered_scopes(&matching_scope, Some(&live_in_flight)));
        let stale_entry = &writes.entries[&stale_key];
        assert!(!stale_entry.attempt_in_flight, "finished task must clear stale attempt_in_flight");
        assert_eq!(stale_entry.consecutive_unverified_attempts, 0);
        assert!(stale_entry.next_attempt <= Instant::now());

        // Still-active, parked, and unpersisted entries remain untouched.
        assert!(writes.entries[&active_key].attempt_in_flight);
        assert_eq!(writes.entries[&active_key].consecutive_unverified_attempts, 2);
        assert!(writes.entries[&parked_key].is_parked());
        assert!(writes.entries[&unpersisted_key].attempt_in_flight);

        let ready = writes.ready_keys(Instant::now(), 8);
        assert_eq!(ready, vec![stale_key.clone()]);

        // `wake_all_active_scopes` also clears stale `attempt_in_flight` even if `next_attempt` already elapsed.
        {
            let entry = writes.entries.get_mut(&stale_key).expect("stale entry");
            entry.attempt_in_flight = true;
            entry.next_attempt = Instant::now();
        }
        assert!(writes.wake_all_active_scopes(Some(&live_in_flight)));
        assert!(!writes.entries[&stale_key].attempt_in_flight);
        assert!(writes.entries[&active_key].attempt_in_flight);
    }
}
