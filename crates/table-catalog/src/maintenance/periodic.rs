// Copyright 2026 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::super::*;
use futures::future::BoxFuture;
use std::num::NonZeroUsize;
use std::time::Duration as StdDuration;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

fn admission_open(cancellation: &CancellationToken, deadline: Instant) -> bool {
    !cancellation.is_cancelled() && Instant::now() < deadline
}

use super::config::{
    VectorMaintenanceBudgetError, VectorMaintenanceBudgets, VectorMaintenanceDiscoveryBudget, VectorMaintenanceLane,
    VectorMaintenanceMemoryReservation, VectorMaintenanceRuntimeConfig,
};
use crate::vector_observability::{
    VectorDiagnostics, VectorMaintenanceQueueEvent, VectorMaintenanceTaskType, global_vector_diagnostics,
    publish_vector_maintenance_queue_backlog, record_vector_maintenance_queue_event, record_vector_maintenance_queue_wait,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMaintenancePreparationKind {
    Current,
    Deleted,
}

pub enum VectorMaintenanceTarget {
    /// The worker refreshes the data head under the batch lock when this checkpoint still matches.
    TextBuild {
        resource: VectorMaintenanceResourceV1,
        checkpoint: (Uuid, u64),
    },
    InspectRetirementRecovery {
        resource: VectorMaintenanceResourceV1,
        job_id: Uuid,
        expected_revision: Uuid,
    },
    ExistingJob {
        resource: VectorMaintenanceResourceV1,
        job_id: Uuid,
    },
    NewJob(Box<VectorMaintenanceSemanticSpec>),
    PrepareRecovery {
        resource: VectorMaintenanceResourceV1,
        kind: VectorMaintenanceKind,
        expected_source: VectorMaintenanceSourceV1,
    },
    PrepareGc {
        resource: VectorMaintenanceResourceV1,
        kind: VectorMaintenanceKind,
        expected_head: Box<VectorMaintenanceHeadV1>,
    },
    Preparation {
        resource: VectorMaintenanceResourceV1,
        kind: VectorMaintenancePreparationKind,
        expected: CatalogMetadataRefRecordV1,
    },
}

#[derive(Default, Clone)]
pub struct VectorMaintenanceDiscoveryCursor {
    pub bucket_cursor: Option<VectorMaintenanceBucketCursor>,
    pub active_buckets: Vec<VectorMaintenanceActiveBucketCursor>,
    pub next_bucket: usize,
    pub memory_owner: Option<Arc<VectorMaintenanceMemoryReservation>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum VectorMaintenanceResourceStage {
    #[default]
    ExistingJobs,
    Preparation,
    Recovery,
    Retirements,
    Ann,
    Compaction,
    Gc,
    OrphanGc,
}

#[derive(Clone)]
pub struct VectorMaintenanceActiveBucketCursor {
    pub bucket: BucketHandle,
    pub resources: Option<VectorMaintenanceResourceCursor>,
    pub jobs: Option<VectorMaintenanceJobCursor>,
    pub retirements: Option<VectorRetirementDiscoveryCursor>,
    pub current_resource: Option<VectorMaintenanceResourceSnapshot>,
    pub resource_stage: VectorMaintenanceResourceStage,
    pub has_succeeded_intent_recovery: bool,
}

pub struct VectorMaintenanceDiscoveryFailure {
    pub bucket: BucketHandle,
    pub category: VectorMaintenanceFailureCode,
}

pub struct VectorMaintenanceTargetPage {
    pub targets: Vec<VectorMaintenanceTarget>,
    pub failures: Vec<VectorMaintenanceDiscoveryFailure>,
    pub next_cursor: Option<VectorMaintenanceDiscoveryCursor>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum VectorMaintenanceResourceGcStage {
    History,
    HistoryPrepared,
    Orphan,
    OrphanPrepared,
    Done,
}

#[async_trait::async_trait]
pub trait VectorMaintenanceSource: Send + Sync {
    /// Release saved discovery state for this exact bucket incarnation.
    fn on_bucket_retired(&self, _bucket: &BucketHandle) {}

    /// Recheck the current descriptor after the worker acquires its batch lock.
    fn text_build_checkpoint(&self, _head: &VectorMaintenanceHeadV1) -> TableCatalogStoreResult<Option<(Uuid, u64)>> {
        Ok(None)
    }

    /// Recheck the fixed instance capability and current IAM identity, without rotating it.
    async fn check_admission(&self, identity: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()>;
    async fn authorize_preparation(
        &self,
        identity: &VectorMaintenanceExecutionIdentityV1,
        resource: &VectorMaintenanceResourceV1,
    ) -> TableCatalogStoreResult<()>;
    /// Read-only discovery. Each backend call consumes the shared pass budget.
    async fn next_targets(
        &self,
        cursor: Option<&VectorMaintenanceDiscoveryCursor>,
        limit: NonZeroUsize,
        budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage>;

    /// Read-only discovery for targeted notifications and single-resource continuation.
    /// Shutdown may drop this future while it waits for a read.
    async fn next_resource_target(
        &self,
        _resource: &VectorMaintenanceResourceV1,
        _gc_stage: VectorMaintenanceResourceGcStage,
        _budget: &VectorMaintenanceDiscoveryBudget,
    ) -> TableCatalogStoreResult<Option<(VectorMaintenanceTarget, VectorMaintenanceResourceGcStage)>> {
        Ok(None)
    }
}

#[derive(Debug)]
pub struct VectorMaintenanceQueuedTarget {
    resource: VectorMaintenanceResourceV1,
    action: VectorMaintenanceQueuedAction,
    continuation: Option<VectorMaintenanceResourceGcStage>,
}

#[derive(Debug)]
enum VectorMaintenanceQueuedAction {
    TextBuild((Uuid, u64)),
    TextRetry((Uuid, u64), OffsetDateTime),
    AdvanceResource(VectorMaintenanceResourceGcStage),
    InspectRetirementRecovery {
        job_id: Uuid,
        expected_revision: Uuid,
    },
    PrepareRecovery {
        kind: VectorMaintenanceKind,
        expected_source: VectorMaintenanceSourceV1,
    },
    PrepareGc {
        kind: VectorMaintenanceKind,
        expected_head: Box<VectorMaintenanceHeadV1>,
    },
    Job {
        job_id: Uuid,
        kind: VectorMaintenanceKind,
        not_before: Option<OffsetDateTime>,
    },
    Preparation {
        kind: VectorMaintenancePreparationKind,
        expected: CatalogMetadataRefRecordV1,
    },
}

impl VectorMaintenanceQueuedTarget {
    fn new(resource: VectorMaintenanceResourceV1, action: VectorMaintenanceQueuedAction) -> Self {
        Self {
            resource,
            action,
            continuation: None,
        }
    }

    fn with_continuation(mut self, continuation: Option<VectorMaintenanceResourceGcStage>) -> Self {
        self.continuation = continuation.filter(|stage| *stage != VectorMaintenanceResourceGcStage::Done);
        self
    }

    fn kind(&self) -> Option<VectorMaintenanceKind> {
        match &self.action {
            VectorMaintenanceQueuedAction::TextBuild(_) | VectorMaintenanceQueuedAction::TextRetry(..) => {
                Some(VectorMaintenanceKind::TextBuild)
            }
            VectorMaintenanceQueuedAction::InspectRetirementRecovery { .. } => Some(VectorMaintenanceKind::DeleteRecovery),
            VectorMaintenanceQueuedAction::Job { kind, .. }
            | VectorMaintenanceQueuedAction::PrepareRecovery { kind, .. }
            | VectorMaintenanceQueuedAction::PrepareGc { kind, .. } => Some(*kind),
            _ => None,
        }
    }

    fn lane(&self) -> VectorMaintenanceLane {
        match self.kind() {
            Some(VectorMaintenanceKind::TextBuild | VectorMaintenanceKind::AnnBuild | VectorMaintenanceKind::Compaction) => {
                VectorMaintenanceLane::Compute
            }
            _ => VectorMaintenanceLane::Control,
        }
    }

    fn priority(&self) -> u8 {
        match self.kind() {
            Some(
                VectorMaintenanceKind::CommitRecovery
                | VectorMaintenanceKind::CreateRecovery
                | VectorMaintenanceKind::DeleteRecovery,
            ) => 0,
            None => 1,
            _ => 2,
        }
    }

    fn ready(&self, now: OffsetDateTime) -> bool {
        match self.action {
            VectorMaintenanceQueuedAction::Job {
                not_before: Some(due), ..
            }
            | VectorMaintenanceQueuedAction::TextRetry(_, due) => due <= now,
            _ => true,
        }
    }

    fn same_work(&self, other: &Self) -> bool {
        self.resource == other.resource
            && match (&self.action, &other.action) {
                (
                    VectorMaintenanceQueuedAction::TextBuild((a, _)) | VectorMaintenanceQueuedAction::TextRetry((a, _), _),
                    VectorMaintenanceQueuedAction::TextBuild((b, _)) | VectorMaintenanceQueuedAction::TextRetry((b, _), _),
                ) => a == b,
                (VectorMaintenanceQueuedAction::AdvanceResource(_), VectorMaintenanceQueuedAction::AdvanceResource(_)) => true,
                (
                    VectorMaintenanceQueuedAction::InspectRetirementRecovery {
                        job_id: a,
                        expected_revision: ar,
                    },
                    VectorMaintenanceQueuedAction::InspectRetirementRecovery {
                        job_id: b,
                        expected_revision: br,
                    },
                ) => a == b && ar == br,
                (
                    VectorMaintenanceQueuedAction::PrepareRecovery {
                        kind: ka,
                        expected_source: sa,
                    },
                    VectorMaintenanceQueuedAction::PrepareRecovery {
                        kind: kb,
                        expected_source: sb,
                    },
                ) => ka == kb && sa == sb,
                (
                    VectorMaintenanceQueuedAction::PrepareGc {
                        kind: ka,
                        expected_head: ha,
                    },
                    VectorMaintenanceQueuedAction::PrepareGc {
                        kind: kb,
                        expected_head: hb,
                    },
                ) => ka == kb && ha == hb,
                (VectorMaintenanceQueuedAction::Job { job_id: a, .. }, VectorMaintenanceQueuedAction::Job { job_id: b, .. }) => {
                    a == b
                }
                (
                    VectorMaintenanceQueuedAction::Preparation { kind: a, expected: ar },
                    VectorMaintenanceQueuedAction::Preparation { kind: b, expected: br },
                ) => a == b && ar == br,
                _ => false,
            }
    }

    fn heap_bytes(&self) -> Option<usize> {
        let bucket = self.resource.bucket();
        let mut sizes = vec![
            bucket.storage_bucket_id.capacity(),
            bucket.account_namespace_id.capacity(),
            bucket.region.capacity(),
            bucket.public_name.capacity(),
            self.resource.namespace().capacity(),
            self.resource.name().capacity(),
            self.resource.table_id().capacity(),
        ];
        if let VectorMaintenanceQueuedAction::Preparation { expected, .. } = &self.action {
            sizes.extend([
                expected.object_key.capacity(),
                expected.content_sha256.capacity(),
                expected.etag.as_ref().map_or(0, String::capacity),
            ]);
        }
        match &self.action {
            VectorMaintenanceQueuedAction::PrepareRecovery { expected_source, .. } => {
                sizes.push(vector_reference_heap_bytes(expected_source.reference())?)
            }
            VectorMaintenanceQueuedAction::PrepareGc { expected_head, .. } => {
                sizes.push(std::mem::size_of::<VectorMaintenanceHeadV1>());
                sizes.push(vector_head_heap_bytes(expected_head)?);
            }
            _ => {}
        }
        sizes.into_iter().try_fold(0usize, usize::checked_add)
    }
}

struct VectorMaintenanceQueueSlot {
    target: VectorMaintenanceQueuedTarget,
    bytes: usize,
    enqueued_at: Instant,
    _memory: Arc<VectorMaintenanceMemoryReservation>,
}

/// A server-local route to the bounded maintenance queue.
/// A dropped scheduler leaves no queue or memory reservations in the server slot.
#[derive(Debug, Default)]
pub struct VectorTextBuildRequests {
    queue: parking_lot::Mutex<std::sync::Weak<SharedVectorMaintenanceQueue>>,
    overflowed: std::sync::atomic::AtomicBool,
    pub(super) ready: tokio::sync::Notify,
}

impl VectorTextBuildRequests {
    /// Submit a newly committed build using the same resource as the authorized write.
    /// Startup and periodic scans recover committed builds when the scheduler is offline
    /// or the queue is full. A worker always rechecks the checkpoint under the batch lock.
    pub fn submit(&self, entry: &VectorCatalogEntry, checkpoint: (Uuid, u64)) {
        let head = entry.head();
        if let Ok(resource) = VectorMaintenanceResourceV1::try_new(head.resource_identity(), head.namespace(), head.name()) {
            self.enqueue(resource, checkpoint);
        }
    }

    /// Submit a newly committed `DeleteIndex` by resource instance so background
    /// necessary maintenance reclaims its Catalog history, dataset files, and quota.
    pub fn submit_deleted_index(&self, entry: &VectorCatalogEntry) {
        let head = entry.head();
        if let Ok(resource) = VectorMaintenanceResourceV1::try_new(head.resource_identity(), head.namespace(), head.name()) {
            self.submit_deleted_resource(resource);
        }
    }

    /// Submit a logically deleted Vector index resource instance (for example when
    /// an index is deleted on a live bucket). Avoids downgrading an already-queued
    /// or in-flight continuation stage (such as `HistoryPrepared -> OrphanGc`) back
    /// to `History`.
    pub fn submit_deleted_resource(&self, resource: VectorMaintenanceResourceV1) {
        let Some(queue) = self.queue.lock().upgrade() else {
            return;
        };
        let target = VectorMaintenanceQueuedTarget::new(
            resource,
            VectorMaintenanceQueuedAction::AdvanceResource(VectorMaintenanceResourceGcStage::History),
        );
        match queue.push_if_idle(target) {
            Ok(true) => self.ready.notify_one(),
            Ok(false) => {}
            Err(_) => {
                self.mark_overflow();
                self.ready.notify_one();
            }
        }
    }

    /// Submit a logically deleted Vector index resource instance inside a committed
    /// retiring Vector bucket. If an earlier pre-unbind pass already advanced past
    /// `History` under the 15-minute live-bucket safety window, reset queued or
    /// in-flight continuation back to `History` so the 0-second retiring cutoff runs.
    pub fn submit_deleted_resource_for_retiring_bucket(&self, resource: VectorMaintenanceResourceV1) {
        let Some(queue) = self.queue.lock().upgrade() else {
            return;
        };
        let target = VectorMaintenanceQueuedTarget::new(
            resource,
            VectorMaintenanceQueuedAction::AdvanceResource(VectorMaintenanceResourceGcStage::History),
        );
        match queue.push_for_retiring_bucket(target) {
            Ok(true) => self.ready.notify_one(),
            Ok(false) => {}
            Err(_) => {
                self.mark_overflow();
                self.ready.notify_one();
            }
        }
    }

    fn take_retiring_history_reset(&self, resource: &VectorMaintenanceResourceV1) -> bool {
        let Some(queue) = self.queue.lock().upgrade() else {
            return false;
        };
        queue.take_retiring_history_reset(resource)
    }

    fn enqueue(&self, resource: VectorMaintenanceResourceV1, checkpoint: (Uuid, u64)) {
        let Some(queue) = self.queue.lock().upgrade() else {
            return;
        };
        let target = VectorMaintenanceQueuedTarget::new(resource, VectorMaintenanceQueuedAction::TextBuild(checkpoint));
        // A full queue can still hold ready work after node admission recovers.
        match queue.push(target) {
            Ok(true) => self.ready.notify_one(),
            Ok(false) => {}
            Err(_) => {
                self.mark_overflow();
                self.ready.notify_one();
            }
        }
    }

    pub(super) fn enqueue_resource_advance(
        &self,
        resource: VectorMaintenanceResourceV1,
        stage: VectorMaintenanceResourceGcStage,
    ) {
        if stage == VectorMaintenanceResourceGcStage::Done {
            return;
        }
        let Some(queue) = self.queue.lock().upgrade() else {
            return;
        };
        let target = VectorMaintenanceQueuedTarget::new(resource, VectorMaintenanceQueuedAction::AdvanceResource(stage));
        match queue.push(target) {
            Ok(true) => self.ready.notify_one(),
            Ok(false) => {}
            Err(_) => {
                self.mark_overflow();
                self.ready.notify_one();
            }
        }
    }

    pub(super) fn mark_overflow(&self) {
        self.overflowed.store(true, std::sync::atomic::Ordering::Release);
    }

    pub(super) fn take_overflow(&self) -> bool {
        self.overflowed.swap(false, std::sync::atomic::Ordering::AcqRel)
    }
}

struct SharedVectorMaintenanceQueue {
    slots: parking_lot::Mutex<VectorMaintenanceQueue>,
}

impl SharedVectorMaintenanceQueue {
    fn push(&self, target: VectorMaintenanceQueuedTarget) -> Result<bool, VectorMaintenanceBudgetError> {
        self.slots.lock().push(target)
    }

    fn push_if_idle(&self, target: VectorMaintenanceQueuedTarget) -> Result<bool, VectorMaintenanceBudgetError> {
        self.slots.lock().push_if_idle(target)
    }

    fn push_for_retiring_bucket(&self, target: VectorMaintenanceQueuedTarget) -> Result<bool, VectorMaintenanceBudgetError> {
        self.slots.lock().push_for_retiring_bucket(target)
    }

    fn take_retiring_history_reset(&self, resource: &VectorMaintenanceResourceV1) -> bool {
        self.slots.lock().take_retiring_history_reset(resource)
    }

    fn len(&self) -> usize {
        self.slots.lock().len()
    }

    fn available_slots(&self, text_only: bool) -> usize {
        let queue = self.slots.lock();
        let compute_free = queue.lane_capacity.saturating_sub(queue.compute.len());
        if text_only {
            compute_free
        } else {
            compute_free.min(queue.lane_capacity.saturating_sub(queue.control.len()))
        }
    }

    fn try_admit(
        &self,
        lane: VectorMaintenanceLane,
        unavailable: &mut Vec<VectorMaintenanceResourceV1>,
    ) -> TableCatalogStoreResult<Option<(VectorMaintenanceQueueSlot, VectorMaintenanceTaskPermit)>> {
        // Keep equal-priority work in order while a resource is busy. Moving
        // HistoryGc to the tail can let OrphanGc run before it.
        let mut queue = self.slots.lock();
        let Some((index, slot)) = queue.ready_slot(lane, OffsetDateTime::now_utc(), unavailable) else {
            return Ok(None);
        };
        let resource = slot.target.resource.identity()?;
        match queue.budgets.try_admit(&resource, lane) {
            Ok(permit) => Ok(Some((queue.remove_ready(lane, index), permit))),
            Err(_) => {
                unavailable.push(slot.target.resource.clone());
                Ok(None)
            }
        }
    }
}

struct VectorMaintenanceQueue {
    compute: Vec<VectorMaintenanceQueueSlot>,
    control: Vec<VectorMaintenanceQueueSlot>,
    retiring_history_resets: Vec<CatalogResourceIdentity>,
    compute_bytes: usize,
    control_bytes: usize,
    base_bytes: usize,
    lane_capacity: usize,
    lane_bytes: usize,
    next_compute: VectorMaintenanceKind,
    budgets: Arc<VectorMaintenanceBudgets>,
    _allocation: Arc<VectorMaintenanceMemoryReservation>,
}

impl Drop for VectorMaintenanceQueue {
    fn drop(&mut self) {
        if !self.compute.is_empty() {
            publish_vector_maintenance_queue_backlog(VectorMaintenanceLane::Compute, 0, 0);
        }
        if !self.control.is_empty() {
            publish_vector_maintenance_queue_backlog(VectorMaintenanceLane::Control, 0, 0);
        }
    }
}

impl VectorMaintenanceQueue {
    fn new(config: &VectorMaintenanceRuntimeConfig, budgets: Arc<VectorMaintenanceBudgets>) -> TableCatalogStoreResult<Self> {
        config.validate()?;
        let lane_capacity = config.queue_capacity.get() / 2;
        let lane_bytes = config.queue_bytes.get() / 2;
        let base_bytes = lane_capacity
            .checked_mul(std::mem::size_of::<VectorMaintenanceQueueSlot>())
            .filter(|bytes| *bytes <= lane_bytes)
            .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance queue storage exceeds its byte limit".into()))?;
        let allocation = budgets
            .try_reserve_memory(
                u64::try_from(base_bytes * 2)
                    .map_err(|_| TableCatalogStoreError::Invalid("maintenance queue size overflow".into()))?,
            )
            .map_err(|_| TableCatalogStoreError::Unavailable("maintenance queue memory is unavailable".into()))?;
        Ok(Self {
            compute: Vec::with_capacity(lane_capacity),
            control: Vec::with_capacity(lane_capacity),
            retiring_history_resets: Vec::new(),
            compute_bytes: base_bytes,
            control_bytes: base_bytes,
            base_bytes,
            lane_capacity,
            lane_bytes,
            next_compute: VectorMaintenanceKind::AnnBuild,
            budgets,
            _allocation: allocation,
        })
    }

    fn publish_lane_backlog(&self, lane: VectorMaintenanceLane) {
        let (depth, used) = match lane {
            VectorMaintenanceLane::Compute => (self.compute.len(), self.compute_bytes),
            VectorMaintenanceLane::Control => (self.control.len(), self.control_bytes),
        };
        publish_vector_maintenance_queue_backlog(lane, depth, used.saturating_sub(self.base_bytes));
    }

    fn len(&self) -> usize {
        self.compute.len() + self.control.len()
    }

    fn push_if_idle(&mut self, target: VectorMaintenanceQueuedTarget) -> Result<bool, VectorMaintenanceBudgetError> {
        if self
            .compute
            .iter()
            .chain(&self.control)
            .any(|slot| slot.target.resource == target.resource)
        {
            return Ok(false);
        }
        if let Ok(identity) = target.resource.identity()
            && self.budgets.is_resource_active(&identity)
        {
            return Ok(false);
        }
        self.push(target)
    }

    fn push_for_retiring_bucket(&mut self, target: VectorMaintenanceQueuedTarget) -> Result<bool, VectorMaintenanceBudgetError> {
        if let Some(slot) = self.control.iter_mut().find(|slot| {
            slot.target.resource == target.resource
                && matches!(slot.target.action, VectorMaintenanceQueuedAction::AdvanceResource(_))
        }) {
            slot.target.action = VectorMaintenanceQueuedAction::AdvanceResource(VectorMaintenanceResourceGcStage::History);
            if let Ok(identity) = target.resource.identity() {
                self.retiring_history_resets.retain(|item| item != &identity);
            }
            return Ok(false);
        }
        if self
            .compute
            .iter()
            .chain(&self.control)
            .any(|slot| slot.target.resource == target.resource)
        {
            if let Ok(identity) = target.resource.identity()
                && !self.retiring_history_resets.contains(&identity)
            {
                self.retiring_history_resets.push(identity);
            }
            return Ok(false);
        }
        if let Ok(identity) = target.resource.identity()
            && self.budgets.is_resource_active(&identity)
        {
            if !self.retiring_history_resets.contains(&identity) {
                self.retiring_history_resets.push(identity);
            }
            return Ok(false);
        }
        if let Ok(identity) = target.resource.identity() {
            self.retiring_history_resets.retain(|item| item != &identity);
        }
        self.push(target)
    }

    fn take_retiring_history_reset(&mut self, resource: &VectorMaintenanceResourceV1) -> bool {
        let Ok(identity) = resource.identity() else {
            return false;
        };
        let before = self.retiring_history_resets.len();
        self.retiring_history_resets.retain(|item| item != &identity);
        self.retiring_history_resets.len() != before
    }

    fn push(&mut self, target: VectorMaintenanceQueuedTarget) -> Result<bool, VectorMaintenanceBudgetError> {
        let target_lane = target.lane();
        if let Some(slot) = self
            .compute
            .iter_mut()
            .chain(&mut self.control)
            .find(|slot| slot.target.same_work(&target))
        {
            record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::Deduplicated);
            // A retry delays only its own checkpoint. Newer progress replaces it.
            if let (
                VectorMaintenanceQueuedAction::TextBuild((_, queued)) | VectorMaintenanceQueuedAction::TextRetry((_, queued), _),
                VectorMaintenanceQueuedAction::TextBuild((_, incoming))
                | VectorMaintenanceQueuedAction::TextRetry((_, incoming), _),
            ) = (&slot.target.action, &target.action)
            {
                let advanced = incoming > queued;
                if advanced || (incoming == queued && matches!(target.action, VectorMaintenanceQueuedAction::TextRetry(..))) {
                    slot.target.action = target.action;
                }
                return Ok(advanced);
            }
            if let (
                VectorMaintenanceQueuedAction::AdvanceResource(queued),
                VectorMaintenanceQueuedAction::AdvanceResource(incoming),
            ) = (&mut slot.target.action, &target.action)
            {
                *queued = (*queued).min(*incoming);
                return Ok(false);
            }
            slot.target.continuation = match (slot.target.continuation, target.continuation) {
                (Some(existing), Some(incoming)) => Some(existing.min(incoming)),
                (existing, incoming) => existing.or(incoming),
            };
            return Ok(false);
        }
        let bytes = target.heap_bytes().ok_or_else(|| {
            record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::RejectedMemory);
            VectorMaintenanceBudgetError::Exceeded {
                requested_bytes: u64::MAX,
                limit_bytes: self.lane_bytes as u64,
            }
        })?;
        let (lane, used) = match target_lane {
            VectorMaintenanceLane::Compute => (&mut self.compute, &mut self.compute_bytes),
            VectorMaintenanceLane::Control => (&mut self.control, &mut self.control_bytes),
        };
        // Retrying a failing index must not monopolize a bounded compute lane.
        // Only a future text retry may yield its slot. Its job retains the
        // deadline across rediscovery, just as it does across a restart.
        let available = self.lane_bytes - *used;
        if lane.len() == self.lane_capacity || bytes > available {
            let now = OffsetDateTime::now_utc();
            if target.ready(now)
                && let Some((_, slot)) = lane
                    .iter_mut()
                    .filter_map(|slot| match slot.target.action {
                        VectorMaintenanceQueuedAction::TextRetry(_, due) if due > now && bytes <= available + slot.bytes => {
                            Some((due, slot))
                        }
                        _ => None,
                    })
                    .max_by_key(|(due, _)| *due)
            {
                let units = |bytes: usize| (bytes as u64).div_ceil(VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES);
                if units(bytes) > units(slot.bytes) {
                    slot._memory = self.budgets.try_reserve_memory(bytes as u64).inspect_err(|_| {
                        record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::RejectedMemory);
                    })?;
                }
                *used = *used - slot.bytes + bytes;
                slot.target = target;
                slot.bytes = bytes;
                slot.enqueued_at = Instant::now();
                record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::Enqueued);
                self.publish_lane_backlog(target_lane);
                return Ok(true);
            }
            if lane.len() == self.lane_capacity {
                record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::RejectedFull);
                return Err(VectorMaintenanceBudgetError::Unavailable);
            }
        }
        let next = used
            .checked_add(bytes)
            .filter(|total| *total <= self.lane_bytes)
            .ok_or_else(|| {
                record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::RejectedMemory);
                VectorMaintenanceBudgetError::Exceeded {
                    requested_bytes: bytes as u64,
                    limit_bytes: self.lane_bytes as u64,
                }
            })?;
        let memory = self.budgets.try_reserve_memory(bytes as u64).inspect_err(|_| {
            record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::RejectedMemory);
        })?;
        lane.push(VectorMaintenanceQueueSlot {
            target,
            bytes,
            enqueued_at: Instant::now(),
            _memory: memory,
        });
        *used = next;
        record_vector_maintenance_queue_event(target_lane, VectorMaintenanceQueueEvent::Enqueued);
        self.publish_lane_backlog(target_lane);
        Ok(true)
    }

    #[cfg(test)]
    fn pop_ready(&mut self, lane: VectorMaintenanceLane, now: OffsetDateTime) -> Option<VectorMaintenanceQueueSlot> {
        let (index, _) = self.ready_slot(lane, now, &[])?;
        Some(self.remove_ready(lane, index))
    }

    fn ready_slot(
        &self,
        lane: VectorMaintenanceLane,
        now: OffsetDateTime,
        unavailable: &[VectorMaintenanceResourceV1],
    ) -> Option<(usize, &VectorMaintenanceQueueSlot)> {
        let items = match lane {
            VectorMaintenanceLane::Compute => &self.compute,
            VectorMaintenanceLane::Control => &self.control,
        };
        items
            .iter()
            .enumerate()
            .filter(|(_, slot)| slot.target.ready(now) && !unavailable.contains(&slot.target.resource))
            .min_by_key(|(_, slot)| match lane {
                VectorMaintenanceLane::Compute => u8::from(slot.target.kind() != Some(self.next_compute)),
                VectorMaintenanceLane::Control => slot.target.priority(),
            })
    }

    fn remove_ready(&mut self, lane: VectorMaintenanceLane, index: usize) -> VectorMaintenanceQueueSlot {
        let (items, used) = match lane {
            VectorMaintenanceLane::Compute => (&mut self.compute, &mut self.compute_bytes),
            VectorMaintenanceLane::Control => (&mut self.control, &mut self.control_bytes),
        };
        let slot = items.remove(index);
        *used -= slot.bytes;
        if lane == VectorMaintenanceLane::Compute {
            self.next_compute = match slot.target.kind() {
                Some(VectorMaintenanceKind::AnnBuild) => VectorMaintenanceKind::Compaction,
                Some(VectorMaintenanceKind::Compaction) => VectorMaintenanceKind::TextBuild,
                _ => VectorMaintenanceKind::AnnBuild,
            };
        }
        self.publish_lane_backlog(lane);
        slot
    }

    fn earliest_due(&self, include_overdue: bool) -> Option<OffsetDateTime> {
        let now = OffsetDateTime::now_utc();
        self.compute
            .iter()
            .chain(&self.control)
            .filter_map(|slot| match slot.target.action {
                VectorMaintenanceQueuedAction::Job { not_before, .. } => not_before,
                VectorMaintenanceQueuedAction::TextRetry(_, due) => Some(due),
                _ => None,
            })
            .filter(|due| include_overdue || *due > now)
            .min()
    }
}

fn vector_reference_heap_bytes(reference: &CatalogMetadataRefRecordV1) -> Option<usize> {
    reference
        .object_key
        .capacity()
        .checked_add(reference.content_sha256.capacity())?
        .checked_add(reference.etag.as_ref().map_or(0, String::capacity))
}

fn vector_head_heap_bytes(head: &VectorMaintenanceHeadV1) -> Option<usize> {
    let binding = head.binding();
    let bucket = &binding.bucket;
    let mut bytes = [
        head.version_token().capacity(),
        binding.table_id.capacity(),
        bucket.storage_bucket_id.capacity(),
        bucket.account_namespace_id.capacity(),
        bucket.region.capacity(),
        bucket.public_name.capacity(),
        binding.descriptor.format.capacity(),
        binding.descriptor.payload_base64.capacity(),
        vector_reference_heap_bytes(&binding.metadata)?,
        vector_reference_heap_bytes(&binding.descriptor.metadata)?,
    ]
    .into_iter()
    .try_fold(0usize, usize::checked_add)?;
    if let Some(reference) = head
        .maintenance()
        .as_ref()
        .and_then(|binding| binding.retirement_tip().as_ref())
    {
        bytes = bytes.checked_add(vector_reference_heap_bytes(reference)?)?;
    }
    Some(bytes)
}

fn vector_retirement_cursor_reference_bytes(reference: &CatalogMetadataRefRecordV1) -> TableCatalogStoreResult<usize> {
    if reference.object_key.len() > 4096
        || reference.content_sha256.len() > 4096
        || reference.etag.as_ref().is_some_and(|etag| etag.len() > 4096)
    {
        return Err(TableCatalogStoreError::Invalid("retirement cursor reference exceeds 4096 bytes".into()));
    }
    vector_reference_heap_bytes(reference)
        .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance reference size overflow".into()))
}

fn vector_discovery_cursor_bytes(cursor: &VectorMaintenanceDiscoveryCursor) -> TableCatalogStoreResult<u64> {
    // Cursor continuation strings are each limited to 4096 bytes by the Catalog reader.
    // Reserve their bounded identity storage as well as every retained descriptor capacity.
    let mut bytes = 8192usize
        .checked_add(
            cursor
                .active_buckets
                .capacity()
                .checked_mul(std::mem::size_of::<VectorMaintenanceActiveBucketCursor>())
                .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?,
        )
        .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?;
    let reference_bytes = |reference: &CatalogMetadataRefRecordV1| -> Option<usize> {
        reference
            .object_key
            .capacity()
            .checked_add(reference.content_sha256.capacity())?
            .checked_add(reference.etag.as_ref().map_or(0, String::capacity))
    };
    for active in &cursor.active_buckets {
        let mut retained = 32_768usize;
        if let Some(retirements) = &active.retirements {
            // The cursor retains another validated resource identity and two independent exact references.
            retained = retained
                .checked_add(32_768)
                .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?;
            for reference in [
                retirements.binding().and_then(|binding| binding.retirement_tip().as_ref()),
                retirements.next(),
            ]
            .into_iter()
            .flatten()
            {
                retained = retained
                    .checked_add(vector_retirement_cursor_reference_bytes(reference)?)
                    .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?;
            }
        }
        if let Some(resource) = &active.current_resource {
            // The non-serialized exact references have individually bounded keys/ETags.
            retained = retained
                .checked_add(32_768)
                .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?;
            if let Some(head) = resource.head() {
                let binding = head.binding();
                let bucket = &binding.bucket;
                for capacity in [
                    head.version_token().capacity(),
                    binding.table_id.capacity(),
                    bucket.storage_bucket_id.capacity(),
                    bucket.account_namespace_id.capacity(),
                    bucket.region.capacity(),
                    bucket.public_name.capacity(),
                    binding.descriptor.format.capacity(),
                    binding.descriptor.payload_base64.capacity(),
                    reference_bytes(&binding.metadata)
                        .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance reference size overflow".into()))?,
                    reference_bytes(&binding.descriptor.metadata)
                        .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance reference size overflow".into()))?,
                ] {
                    retained = retained
                        .checked_add(capacity)
                        .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?;
                }
            }
            for maintenance in [
                resource.maintenance(),
                resource.head().and_then(|head| head.maintenance().as_ref()),
            ]
            .into_iter()
            .flatten()
            {
                if let Some(reference) = maintenance.retirement_tip() {
                    retained = retained
                        .checked_add(
                            reference_bytes(reference)
                                .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance reference size overflow".into()))?,
                        )
                        .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?;
                }
            }
        }
        bytes = bytes
            .checked_add(retained)
            .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))?;
    }
    u64::try_from(bytes).map_err(|_| TableCatalogStoreError::Invalid("maintenance cursor size overflow".into()))
}

use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
#[cfg(any(test, not(feature = "test-support")))]
use tokio::task::JoinHandle;

#[derive(Default, Debug)]
pub struct VectorMaintenancePassReport {
    pub discovered: u64,
    pub(super) more_text_pages: bool,
    pub(super) more_catalog_pages: bool,
    pub(super) paused_on_capacity: bool,
    pub queued: u64,
    pub skipped: u64,
    pub started: u64,
    pub completed: u64,
    pub partial_recovered: u64,
    pub retry_pending: u64,
    pub manual_review: u64,
    pub failed: u64,
    pub first_error: Option<VectorMaintenanceFailureCode>,
}

#[cfg(any(test, feature = "test-support"))]
use super::fault_observation::{
    self, VectorMaintenanceCompletionObserver, VectorMaintenanceObservedOperation, VectorMaintenanceObservedTask,
};

pub struct VectorMaintenanceScheduler<B: TableCatalogObjectBackend> {
    config: VectorMaintenanceRuntimeConfig,
    backend: B,
    source: Arc<dyn VectorMaintenanceSource>,
    executor: Arc<dyn VectorMaintenanceExecutor<B>>,
    identity: VectorMaintenanceExecutionIdentityV1,
    worker: VectorMaintenanceWorker,
    policy: VectorMaintenancePolicyV1,
    budgets: Arc<VectorMaintenanceBudgets>,
    diagnostics: Arc<VectorDiagnostics>,
    queue: Arc<SharedVectorMaintenanceQueue>,
    admission_retry_at: Option<Instant>,
    cursor: Option<VectorMaintenanceDiscoveryCursor>,
    text_cursor: Option<VectorMaintenanceDiscoveryCursor>,
    #[cfg(not(any(test, feature = "test-support")))]
    in_flight: FuturesUnordered<JoinHandle<Result<VectorMaintenanceWorkerResult, VectorMaintenanceExecutionError>>>,
    #[cfg(any(test, feature = "test-support"))]
    in_flight: FuturesUnordered<VectorMaintenanceObservedTask>,
    #[cfg(any(test, feature = "test-support"))]
    completion_observer: Option<Arc<VectorMaintenanceCompletionObserver>>,
    #[cfg(any(test, feature = "test-support"))]
    observation_started: bool,
    first_failure: Option<VectorMaintenanceExecutionError>,
    fatal_failure: Option<VectorMaintenanceExecutionError>,
    next_lane: VectorMaintenanceLane,
}

impl<B: TableCatalogObjectBackend> VectorMaintenanceScheduler<B> {
    pub fn new(
        config: VectorMaintenanceRuntimeConfig,
        backend: B,
        source: Arc<dyn VectorMaintenanceSource>,
        executor: Arc<dyn VectorMaintenanceExecutor<B>>,
        identity: VectorMaintenanceExecutionIdentityV1,
        node_admission: Option<Arc<rustfs_concurrency::adaptive::NodeAdmission>>,
    ) -> TableCatalogStoreResult<Self> {
        config.validate()?;
        if (!config.enabled && config.text_build_requests.is_none())
            || !identity.matches_configured_account(&config.execution_account)
        {
            return Err(TableCatalogStoreError::Invalid(
                "Vector maintenance requires its configured execution identity".into(),
            ));
        }
        let budgets = VectorMaintenanceBudgets::new(&config, node_admission)?;
        let diagnostics = config.diagnostics.clone().unwrap_or_else(global_vector_diagnostics);
        let queue = Arc::new(SharedVectorMaintenanceQueue {
            slots: parking_lot::Mutex::new(VectorMaintenanceQueue::new(&config, budgets.clone())?),
        });
        let policy = config.job_policy()?;
        let worker =
            VectorMaintenanceWorker::try_new(format!("vector-maintenance-{}", Uuid::new_v4()), Uuid::new_v4(), identity.clone())?;
        if let Some(requests) = &config.text_build_requests {
            let mut current = requests.queue.lock();
            if current.upgrade().is_some() {
                return Err(TableCatalogStoreError::Conflict("Vector text build scheduler already installed".into()));
            }
            *current = Arc::downgrade(&queue);
        }
        Ok(Self {
            config,
            backend,
            source,
            executor,
            identity,
            worker,
            policy,
            budgets,
            diagnostics,
            queue,
            admission_retry_at: None,
            cursor: None,
            text_cursor: None,
            in_flight: FuturesUnordered::new(),
            #[cfg(any(test, feature = "test-support"))]
            completion_observer: None,
            #[cfg(any(test, feature = "test-support"))]
            observation_started: false,
            first_failure: None,
            fatal_failure: None,
            next_lane: VectorMaintenanceLane::Control,
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn diagnostics(&self) -> &Arc<VectorDiagnostics> {
        &self.diagnostics
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn budgets(&self) -> &Arc<VectorMaintenanceBudgets> {
        &self.budgets
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn install_completion_observer(
        &mut self,
        observer: Arc<VectorMaintenanceCompletionObserver>,
    ) -> TableCatalogStoreResult<()> {
        if self.observation_started || self.completion_observer.is_some() || self.has_in_flight() || self.queue.len() != 0 {
            return Err(TableCatalogStoreError::Invalid("completion observer requires a new scheduler".into()));
        }
        self.completion_observer = Some(observer);
        Ok(())
    }

    pub(super) fn text_build_requests(&self) -> Option<Arc<VectorTextBuildRequests>> {
        self.config.text_build_requests.clone()
    }

    pub fn run_pass<'a>(
        &'a mut self,
        cancellation: &'a CancellationToken,
        deadline: Instant,
    ) -> BoxFuture<'a, TableCatalogStoreResult<VectorMaintenancePassReport>> {
        self.run_discovery(cancellation, deadline, false)
    }

    pub(super) fn run_discovery<'a>(
        &'a mut self,
        cancellation: &'a CancellationToken,
        deadline: Instant,
        text_only: bool,
    ) -> BoxFuture<'a, TableCatalogStoreResult<VectorMaintenancePassReport>> {
        Box::pin(async move {
            #[cfg(any(test, feature = "test-support"))]
            {
                self.observation_started = true;
            }
            let mut report = VectorMaintenancePassReport::default();
            self.collect_ready(&mut report);
            let mut budget =
                VectorMaintenanceDiscoveryBudget::new(cancellation.clone(), deadline, self.config.discovery_calls_per_pass);
            budget.text_build_only = text_only;
            budget.include_optimizations = self.config.enabled;
            let cursor = if text_only { &self.text_cursor } else { &self.cursor };
            if budget.stopped() {
                return Ok(report);
            }
            self.source.check_admission(&self.identity).await?;
            if budget.stopped() {
                return Ok(report);
            }
            // Keep active BUILDING checkpoints on their independent text cursor so job/GC
            // history never blocks full-text build discovery, while `cursor` sweeps all
            // necessary maintenance (and performance optimizations when enabled).
            let available_slots = self.queue.available_slots(text_only);
            if available_slots == 0 && self.has_in_flight() {
                report.paused_on_capacity = true;
                return Ok(report);
            }
            let page_limit = NonZeroUsize::new(self.config.resources_per_pass.get().min(available_slots.max(1)))
                .ok_or_else(|| TableCatalogStoreError::Invalid("empty maintenance discovery page limit".into()))?;
            let page = self.source.next_targets(cursor.as_ref(), page_limit, &budget).await?;
            if page
                .targets
                .len()
                .checked_add(page.failures.len())
                .is_none_or(|count| count > self.config.resources_per_pass.get())
                || page
                    .next_cursor
                    .as_ref()
                    .is_some_and(|cursor| cursor.active_buckets.len() > 32 || cursor.next_bucket > cursor.active_buckets.len())
            {
                return Err(TableCatalogStoreError::Invalid(
                    "Vector maintenance discovery exceeded its page bounds".into(),
                ));
            }
            for failure in page.failures {
                if failure.bucket.kind() != BucketKind::Vector {
                    return Err(TableCatalogStoreError::Invalid(
                        "maintenance discovery failure belongs to another bucket scope".into(),
                    ));
                }
                report.failed = report.failed.saturating_add(1);
                report.first_error.get_or_insert(failure.category);
            }
            let mut complete_page = true;
            let mut visited = Vec::with_capacity(self.config.resources_per_pass.get());
            for target in page.targets {
                // Zero-I/O targets are ready to queue even when discovery used its final I/O call;
                // targets requiring store reads check `budget.try_start_call()` inside `prepare_target`.
                if !admission_open(cancellation, deadline) {
                    complete_page = false;
                    break;
                }
                let resource = match &target {
                    VectorMaintenanceTarget::TextBuild { resource, .. }
                    | VectorMaintenanceTarget::ExistingJob { resource, .. }
                    | VectorMaintenanceTarget::InspectRetirementRecovery { resource, .. }
                    | VectorMaintenanceTarget::Preparation { resource, .. }
                    | VectorMaintenanceTarget::PrepareRecovery { resource, .. }
                    | VectorMaintenanceTarget::PrepareGc { resource, .. } => resource,
                    VectorMaintenanceTarget::NewJob(spec) => &spec.resource,
                };
                let identity = resource.identity()?;
                if visited.contains(&identity) {
                    return Err(TableCatalogStoreError::Invalid("duplicate resource in maintenance discovery page".into()));
                }
                visited.push(identity);
                report.discovered = report.discovered.saturating_add(1);
                match self.prepare_target(target, &budget).await {
                    Ok(Some(target))
                        if !budget.include_optimizations()
                            && target.kind().is_some_and(|kind| kind.is_performance_optimization()) =>
                    {
                        return Err(TableCatalogStoreError::Invalid(
                            "disabled performance optimization emitted an optimization target".into(),
                        ));
                    }
                    Ok(Some(target)) => match self.queue.push(target) {
                        Ok(true) => report.queued = report.queued.saturating_add(1),
                        Ok(false) => report.skipped = report.skipped.saturating_add(1),
                        Err(_) => {
                            complete_page = false;
                            report.paused_on_capacity = true;
                            report.skipped = report.skipped.saturating_add(1);
                        }
                    },
                    Ok(None) => {
                        report.skipped = report.skipped.saturating_add(1);
                        if budget.stopped() {
                            complete_page = false;
                        }
                    }
                    Err(error) => {
                        let category = prepare_target_failure_code(&error);
                        tracing::warn!(
                            error = %error,
                            category = ?category,
                            "Vector maintenance target preparation failed"
                        );
                        report.failed = report.failed.saturating_add(1);
                        report.first_error.get_or_insert(category);
                    }
                }
            }
            if complete_page {
                let mut next_cursor = page.next_cursor;
                if let Some(cursor) = &mut next_cursor {
                    let bytes = vector_discovery_cursor_bytes(cursor)?;
                    cursor.memory_owner = Some(self.budgets.try_reserve_memory(bytes).map_err(|_| {
                        TableCatalogStoreError::Unavailable("Vector maintenance cursor memory is unavailable".into())
                    })?);
                }
                if text_only {
                    self.text_cursor = next_cursor;
                    report.more_text_pages = self.text_cursor.is_some();
                } else {
                    self.cursor = next_cursor;
                    report.more_catalog_pages = self.cursor.is_some();
                }
            }
            if admission_open(cancellation, deadline) {
                report.started = self.start_ready(cancellation).await?;
            }
            Ok(report)
        })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn push_test_target(&mut self, target: VectorMaintenanceQueuedTarget) -> Result<bool, VectorMaintenanceBudgetError> {
        self.queue.push(target)
    }

    pub fn prepare_target<'a>(
        &'a self,
        target: VectorMaintenanceTarget,
        budget: &'a VectorMaintenanceDiscoveryBudget,
    ) -> BoxFuture<'a, TableCatalogStoreResult<Option<VectorMaintenanceQueuedTarget>>> {
        prepare_vector_maintenance_target(
            self.backend.clone(),
            self.source.as_ref(),
            &self.identity,
            &self.policy,
            target,
            budget,
            self.config.text_build_requests.is_some(),
        )
    }

    pub fn start_ready<'a>(&'a mut self, cancellation: &'a CancellationToken) -> BoxFuture<'a, TableCatalogStoreResult<u64>> {
        Box::pin(async move {
            #[cfg(any(test, feature = "test-support"))]
            {
                self.observation_started = true;
            }
            if cancellation.is_cancelled() || self.has_fatal_failure() {
                return Ok(0);
            }
            // A direct wakeup is consumed before admission and may be the only one.
            let admission = self.source.check_admission(&self.identity).await;
            self.admission_retry_at =
                (admission.is_err() && self.queue.len() > 0).then(|| Instant::now() + self.config.retry_initial_backoff);
            admission?;
            let mut started = 0u64;
            let mut unavailable = Vec::new();
            let attempts = self.queue.len().saturating_mul(2);
            for _ in 0..attempts {
                if cancellation.is_cancelled() {
                    break;
                }
                let lane = self.next_lane;
                self.next_lane = match lane {
                    VectorMaintenanceLane::Compute => VectorMaintenanceLane::Control,
                    VectorMaintenanceLane::Control => VectorMaintenanceLane::Compute,
                };
                let Some((slot, permit)) = self.queue.try_admit(lane, &mut unavailable)? else {
                    continue;
                };
                let queue_wait = slot.enqueued_at.elapsed();
                let task_type = VectorMaintenanceTaskType::from_kind(slot.target.kind());
                record_vector_maintenance_queue_wait(lane, task_type, queue_wait.as_secs_f64());
                let backend = self.backend.clone();
                let context = VectorMaintenanceExecutionContext {
                    identity: self.identity.clone(),
                    source: self.source.clone(),
                    executor: self.executor.clone(),
                };
                let worker = self.worker.clone();
                let policy = self.policy.clone();
                let pass_admission_budget = self.config.pass_admission_budget;
                let discovery_calls_per_pass = self.config.discovery_calls_per_pass;
                let include_optimizations = self.config.enabled;
                let text_notify = self
                    .config
                    .text_build_requests
                    .clone()
                    .filter(|_| slot.target.kind() == Some(VectorMaintenanceKind::TextBuild));
                let target_kind = slot.target.kind();
                let mut control = VectorMaintenanceControl::new(
                    cancellation.child_token(),
                    Instant::now() + self.config.execution_admission_budget,
                    self.budgets.clone(),
                )
                .with_diagnostics(self.diagnostics.clone())
                .with_queue_wait(queue_wait)
                .with_text_progress(text_notify.is_some());
                if let Some(kind) = target_kind {
                    control = control.with_expected_kind(kind);
                }
                let continuation = text_notify
                    .zip(control.text_progress.clone())
                    .map(|(requests, progress)| (requests, slot.target.resource.clone(), progress));
                let resource_continuation = self
                    .config
                    .text_build_requests
                    .clone()
                    .zip(slot.target.continuation)
                    .map(|(requests, stage)| (requests, slot.target.resource.clone(), stage));
                #[cfg(any(test, feature = "test-support"))]
                let observation = self.completion_observer.as_ref().map(|observer| {
                    let (job_id, operation) = match &slot.target.action {
                        VectorMaintenanceQueuedAction::TextBuild(_) | VectorMaintenanceQueuedAction::TextRetry(..) => {
                            (None, VectorMaintenanceObservedOperation::Job)
                        }
                        VectorMaintenanceQueuedAction::AdvanceResource(_) => {
                            (None, VectorMaintenanceObservedOperation::AdvanceResource)
                        }
                        VectorMaintenanceQueuedAction::Job { job_id, .. } => {
                            (Some(*job_id), VectorMaintenanceObservedOperation::Job)
                        }
                        VectorMaintenanceQueuedAction::InspectRetirementRecovery { job_id, .. } => {
                            (Some(*job_id), VectorMaintenanceObservedOperation::InspectRetirementRecovery)
                        }
                        VectorMaintenanceQueuedAction::PrepareRecovery { .. } => {
                            (None, VectorMaintenanceObservedOperation::PrepareRecovery)
                        }
                        VectorMaintenanceQueuedAction::PrepareGc { .. } => (None, VectorMaintenanceObservedOperation::PrepareGc),
                        VectorMaintenanceQueuedAction::Preparation {
                            kind: VectorMaintenancePreparationKind::Current,
                            ..
                        } => (None, VectorMaintenanceObservedOperation::EnrollCurrent),
                        VectorMaintenanceQueuedAction::Preparation {
                            kind: VectorMaintenancePreparationKind::Deleted,
                            ..
                        } => (None, VectorMaintenanceObservedOperation::EnrollDeleted),
                    };
                    observer.begin(&slot.target.resource, job_id, slot.target.kind(), operation)
                });
                #[cfg(any(test, feature = "test-support"))]
                let task_observation = observation.clone();
                let shutdown = cancellation.clone();
                let admission_deadline = control.admission_deadline;
                let task_requests = self.config.text_build_requests.clone();
                let execution = async move {
                    let VectorMaintenanceQueueSlot { target, _memory, .. } = slot;
                    let post_permit_executor = context.executor.clone();
                    let post_permit_resource = target.resource.clone();
                    let mut deferred_job_finished: Option<(VectorMaintenanceKind, VectorMaintenanceJobState)> = None;
                    let mut deferred_resource_terminal = false;
                    let mut allow_resource_continuation = true;
                    let result = async {
                        control.check_admission()?;
                        if let VectorMaintenanceQueuedAction::AdvanceResource(stage) = target.action {
                            let budget = VectorMaintenanceDiscoveryBudget::new(
                                control.stop_new_work.clone(),
                                control.admission_deadline.min(Instant::now() + pass_admission_budget),
                                discovery_calls_per_pass,
                            )
                            .with_include_optimizations(include_optimizations);
                            context.source.check_admission(&context.identity).await?;
                            let discovery = context.source.next_resource_target(&target.resource, stage, &budget);
                            let next = control.read_catalog_input(discovery).await?;
                            let Some((next_target, next_stage)) =
                                finish_discovery_read(&backend, context.source.as_ref(), &target.resource, next).await?
                            else {
                                deferred_resource_terminal = true;
                                return Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::Terminal));
                            };
                            let existing_job = matches!(next_target, VectorMaintenanceTarget::ExistingJob { .. });
                            let queued = prepare_vector_maintenance_target(
                                backend,
                                context.source.as_ref(),
                                &context.identity,
                                &policy,
                                next_target,
                                &budget,
                                false,
                            )
                            .await?;
                            if existing_job || queued.is_none() {
                                control.check_admission()?;
                            }
                            let Some(queued) = queued else {
                                deferred_resource_terminal = true;
                                return Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::Terminal));
                            };
                            return Ok(VectorMaintenanceWorkerResult::NextTarget {
                                target: Box::new(queued.with_continuation(Some(next_stage))),
                            });
                        }
                        let store_started = std::time::Instant::now();
                        let open = async {
                            let read = open_maintenance_catalog(&backend, &target.resource);
                            let opened = control.read_catalog_input(read).await?;
                            finish_discovery_read(&backend, context.source.as_ref(), &target.resource, opened)
                                .await
                                .map_err(VectorMaintenanceExecutionError::from)
                        };
                        let store = match open.await {
                            Ok(Some(store)) => store,
                            Ok(None) => {
                                return Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::Terminal));
                            }
                            Err(exec_err) => {
                                let target_kind = target.kind();
                                let can_retry = target_kind == Some(VectorMaintenanceKind::TextBuild);
                                let (outcome, code) = super::worker::classify_unfinished_failure(exec_err.category(), can_retry);
                                let diag_resource =
                                    crate::vector_observability::VectorDiagnosticResourceRef::from_maintenance_resource(
                                        control.diagnostics().instance_id(),
                                        &target.resource,
                                    );
                                super::worker::record_worker_execution_diagnostic(
                                    &control,
                                    diag_resource,
                                    Some(worker.worker_boot_id()),
                                    VectorMaintenanceTaskType::from_kind(target_kind),
                                    target.lane(),
                                    store_started,
                                    outcome,
                                    None,
                                    Some(code),
                                );
                                return Err(exec_err);
                            }
                        };
                        match target.action {
                            VectorMaintenanceQueuedAction::TextBuild(checkpoint)
                            | VectorMaintenanceQueuedAction::TextRetry(checkpoint, _) => {
                                execute_vector_text_build(store, target.resource, checkpoint, policy, worker, context, control)
                                    .await
                            }
                            VectorMaintenanceQueuedAction::AdvanceResource(_) => {
                                Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::Terminal))
                            }
                            VectorMaintenanceQueuedAction::InspectRetirementRecovery {
                                job_id,
                                expected_revision,
                            } => {
                                let resource_identity = target.resource.identity()?;
                                let result = execute_vector_maintenance_action(
                                    store.clone(),
                                    VectorMaintenancePreparationAction::InspectRetirementRecovery {
                                        resource: target.resource,
                                        job_id,
                                        expected_revision,
                                    },
                                    context,
                                    control,
                                )
                                .await?;
                                let inspected = store
                                    .read_vector_maintenance_job(&resource_identity, job_id)
                                    .await
                                    .ok()
                                    .flatten();
                                if let Some(snapshot) = &inspected
                                    && *snapshot.job().state() == VectorMaintenanceJobState::Succeeded
                                {
                                    deferred_job_finished = Some((*snapshot.job().kind(), VectorMaintenanceJobState::Succeeded));
                                }
                                allow_resource_continuation = inspected.is_some_and(|snapshot| {
                                    matches!(
                                        snapshot.job().state(),
                                        VectorMaintenanceJobState::Succeeded | VectorMaintenanceJobState::RetryScheduled
                                    )
                                });
                                Ok(result)
                            }
                            VectorMaintenanceQueuedAction::PrepareRecovery { kind, expected_source } => {
                                execute_vector_maintenance_action(
                                    store,
                                    VectorMaintenancePreparationAction::PrepareRecovery {
                                        resource: target.resource,
                                        kind,
                                        expected_source,
                                    },
                                    context,
                                    control,
                                )
                                .await
                            }
                            VectorMaintenanceQueuedAction::PrepareGc { kind, expected_head } => {
                                execute_vector_maintenance_action(
                                    store,
                                    VectorMaintenancePreparationAction::PrepareGc {
                                        resource: target.resource,
                                        kind,
                                        expected_head,
                                    },
                                    context,
                                    control,
                                )
                                .await
                            }
                            VectorMaintenanceQueuedAction::Job { job_id, .. } => {
                                let (res, finished) = super::worker::execute_vector_maintenance_job_deferred_hook(
                                    store,
                                    target.resource,
                                    job_id,
                                    worker,
                                    context,
                                    control,
                                )
                                .await;
                                deferred_job_finished = finished;
                                res
                            }
                            VectorMaintenanceQueuedAction::Preparation { kind, expected } => {
                                execute_vector_maintenance_preparation(store, target.resource, kind, expected, context, control)
                                    .await
                            }
                        }
                    }
                    .await;
                    let completed = matches!(
                        &result,
                        Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded)
                            | VectorMaintenanceWorkerResult::Prepared
                            | VectorMaintenanceWorkerResult::NextTarget { .. })
                    );
                    let resource_changed = matches!(
                        &result,
                        Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged)
                            | VectorMaintenanceWorkerResult::Replay(VectorMaintenanceJobState::Succeeded))
                    );
                    let reset_to_history = task_requests
                        .as_ref()
                        .is_some_and(|requests| requests.take_retiring_history_reset(&post_permit_resource));
                    if reset_to_history {
                        if let Some(requests) = &task_requests {
                            requests.enqueue_resource_advance(
                                post_permit_resource.clone(),
                                VectorMaintenanceResourceGcStage::History,
                            );
                        }
                    } else if (completed || resource_changed)
                        && allow_resource_continuation
                        && let Some((requests, resource, stage)) = resource_continuation
                    {
                        requests.enqueue_resource_advance(resource, stage);
                    }
                    if completed {
                        if let Some((requests, resource, progress)) = continuation
                            && let Some(&checkpoint) = progress.get()
                        {
                            requests.enqueue(resource, checkpoint);
                        }
                        permit.complete();
                    } else {
                        drop(permit);
                    }
                    if let Some((kind, state)) = deferred_job_finished {
                        post_permit_executor.on_job_finished(&post_permit_resource, kind, state);
                    }
                    if deferred_resource_terminal && !reset_to_history {
                        post_permit_executor.on_resource_terminal(&post_permit_resource);
                    }
                    // The descriptor allocation also remains owned while dispatch uses its strings.
                    drop(_memory);
                    interrupted_on_shutdown(result, &shutdown, admission_deadline)
                };
                #[cfg(any(test, feature = "test-support"))]
                let execution = fault_observation::scope(task_observation, execution);
                let task = tokio::spawn(execution);
                #[cfg(any(test, feature = "test-support"))]
                let task = VectorMaintenanceObservedTask::new(task, observation);
                self.in_flight.push(task);
                started = started.saturating_add(1);
            }
            // Other schedulers can release node capacity without waking this one.
            if !unavailable.is_empty() {
                self.admission_retry_at = Some(Instant::now() + self.config.retry_initial_backoff);
            }
            Ok(started)
        })
    }

    pub fn has_in_flight(&self) -> bool {
        !self.in_flight.is_empty()
    }

    pub fn next_retry_delay(&self) -> Option<StdDuration> {
        let include_overdue = !self.has_in_flight() && self.admission_retry_at.is_none();
        let job_retry = self
            .queue
            .slots
            .lock()
            .earliest_due(include_overdue)
            .map(|due| StdDuration::try_from(due - OffsetDateTime::now_utc()).unwrap_or(StdDuration::ZERO));
        let admission_retry = self.admission_retry_at.map(|at| at.saturating_duration_since(Instant::now()));
        job_retry.into_iter().chain(admission_retry).min()
    }

    pub fn has_failure(&self) -> bool {
        self.first_failure.is_some() || self.fatal_failure.is_some()
    }

    pub fn has_fatal_failure(&self) -> bool {
        self.fatal_failure.is_some()
    }

    pub fn take_failure(&mut self) -> Option<VectorMaintenanceRuntimeFailure> {
        self.has_failure().then(|| VectorMaintenanceRuntimeFailure {
            task_failure: self.first_failure.take(),
            fatal_failure: self.fatal_failure.take(),
        })
    }

    pub fn join_next(&mut self) -> BoxFuture<'_, Option<VectorMaintenancePassReport>> {
        Box::pin(async move {
            let result = self.in_flight.next().await?;
            let mut report = VectorMaintenancePassReport::default();
            self.record_completion(
                &mut report,
                result
                    .map_err(VectorMaintenanceExecutionError::Join)
                    .and_then(std::convert::identity),
            );
            Some(report)
        })
    }

    pub fn drain(&mut self) -> BoxFuture<'_, VectorMaintenancePassReport> {
        Box::pin(async move {
            let mut report = VectorMaintenancePassReport::default();
            while let Some(result) = self.in_flight.next().await {
                self.record_completion(
                    &mut report,
                    result
                        .map_err(VectorMaintenanceExecutionError::Join)
                        .and_then(std::convert::identity),
                );
            }
            report
        })
    }

    fn collect_ready(&mut self, report: &mut VectorMaintenancePassReport) {
        while let Some(Some(result)) = self.in_flight.next().now_or_never() {
            self.record_completion(
                report,
                result
                    .map_err(VectorMaintenanceExecutionError::Join)
                    .and_then(std::convert::identity),
            );
        }
    }

    fn record_completion(
        &mut self,
        report: &mut VectorMaintenancePassReport,
        result: Result<VectorMaintenanceWorkerResult, VectorMaintenanceExecutionError>,
    ) {
        let result = match result {
            Ok(VectorMaintenanceWorkerResult::TextRetry {
                resource,
                checkpoint,
                not_before,
                diagnostic,
            }) => {
                let target = VectorMaintenanceQueuedTarget::new(
                    *resource,
                    VectorMaintenanceQueuedAction::TextRetry(checkpoint, not_before),
                );
                match self.queue.push(target) {
                    Ok(true) => report.queued = report.queued.saturating_add(1),
                    Ok(false) | Err(_) => report.skipped = report.skipped.saturating_add(1),
                }
                report.retry_pending = report.retry_pending.saturating_add(1);
                let Some(error) = diagnostic else { return };
                Err(*error)
            }
            Ok(VectorMaintenanceWorkerResult::NextTarget { target }) => {
                match self.queue.push(*target) {
                    Ok(true) => {
                        report.queued = report.queued.saturating_add(1);
                        if let Some(requests) = &self.config.text_build_requests {
                            requests.ready.notify_one();
                        }
                    }
                    Ok(false) => report.skipped = report.skipped.saturating_add(1),
                    Err(_) => {
                        if let Some(requests) = &self.config.text_build_requests {
                            requests.mark_overflow();
                            requests.ready.notify_one();
                        }
                        report.skipped = report.skipped.saturating_add(1);
                    }
                }
                Ok(VectorMaintenanceWorkerResult::Prepared)
            }
            result => result,
        };
        if let Some(error) = record_vector_completion(report, result) {
            let retained = if error.requires_runtime_stop() {
                &mut self.fatal_failure
            } else {
                &mut self.first_failure
            };
            if retained.is_none() {
                *retained = Some(error);
            }
        }
    }
}

fn default_target_continuation(
    kind: Option<VectorMaintenanceKind>,
    is_control_preparation: bool,
) -> Option<VectorMaintenanceResourceGcStage> {
    match kind {
        Some(
            VectorMaintenanceKind::CommitRecovery | VectorMaintenanceKind::CreateRecovery | VectorMaintenanceKind::DeleteRecovery,
        ) => Some(VectorMaintenanceResourceGcStage::History),
        Some(VectorMaintenanceKind::HistoryGc) => Some(VectorMaintenanceResourceGcStage::HistoryPrepared),
        Some(VectorMaintenanceKind::OrphanGc) => Some(VectorMaintenanceResourceGcStage::OrphanPrepared),
        None if is_control_preparation => Some(VectorMaintenanceResourceGcStage::History),
        _ => None,
    }
}

// Only pre-execution reads can become obsolete. Admission, writes and worker
// execution keep their own error handling even if retirement follows them.
async fn finish_discovery_read<B: TableCatalogObjectBackend, T>(
    backend: &B,
    source: &dyn VectorMaintenanceSource,
    resource: &VectorMaintenanceResourceV1,
    result: TableCatalogStoreResult<Option<T>>,
) -> TableCatalogStoreResult<Option<T>> {
    match result {
        Ok(value) => Ok(value),
        Err(error) => {
            ObjectTableCatalogStore::confirm_retired_vector_discovery(backend, resource, error).await?;
            source.on_bucket_retired(&resource.bucket().to_handle()?);
            Ok(None)
        }
    }
}

async fn open_maintenance_catalog<B: TableCatalogObjectBackend>(
    backend: &B,
    resource: &VectorMaintenanceResourceV1,
) -> TableCatalogStoreResult<Option<ObjectTableCatalogStore<B>>> {
    ObjectTableCatalogStore::for_vector_scope(backend.clone(), resource.bucket().to_handle()?)
        .await
        .map(Some)
}

fn prepare_vector_maintenance_target<'a, B: TableCatalogObjectBackend>(
    backend: B,
    source: &'a dyn VectorMaintenanceSource,
    identity: &'a VectorMaintenanceExecutionIdentityV1,
    policy: &'a VectorMaintenancePolicyV1,
    target: VectorMaintenanceTarget,
    budget: &'a VectorMaintenanceDiscoveryBudget,
    attach_default_continuation: bool,
) -> BoxFuture<'a, TableCatalogStoreResult<Option<VectorMaintenanceQueuedTarget>>> {
    Box::pin(async move {
        let with_default = |target: VectorMaintenanceQueuedTarget, is_control_preparation: bool| {
            if attach_default_continuation {
                let stage = default_target_continuation(target.kind(), is_control_preparation);
                target.with_continuation(stage)
            } else {
                target
            }
        };
        let (resource, job_id, spec) = match target {
            VectorMaintenanceTarget::TextBuild { resource, checkpoint } => {
                resource.validate()?;
                return Ok(Some(VectorMaintenanceQueuedTarget::new(
                    resource,
                    VectorMaintenanceQueuedAction::TextBuild(checkpoint),
                )));
            }
            VectorMaintenanceTarget::InspectRetirementRecovery {
                resource,
                job_id,
                expected_revision,
            } => {
                resource.validate()?;
                if job_id.is_nil() || expected_revision.is_nil() {
                    return Err(TableCatalogStoreError::Invalid("invalid retirement inspection identity".into()));
                }
                return Ok(Some(with_default(
                    VectorMaintenanceQueuedTarget::new(
                        resource,
                        VectorMaintenanceQueuedAction::InspectRetirementRecovery {
                            job_id,
                            expected_revision,
                        },
                    ),
                    true,
                )));
            }
            VectorMaintenanceTarget::PrepareRecovery {
                resource,
                kind,
                expected_source,
            } => {
                resource.validate()?;
                expected_source.validate()?;
                if !matches!(
                    kind,
                    VectorMaintenanceKind::CommitRecovery
                        | VectorMaintenanceKind::CreateRecovery
                        | VectorMaintenanceKind::DeleteRecovery
                ) {
                    return Err(TableCatalogStoreError::Invalid("invalid maintenance recovery preparation kind".into()));
                }
                return Ok(Some(with_default(
                    VectorMaintenanceQueuedTarget::new(
                        resource,
                        VectorMaintenanceQueuedAction::PrepareRecovery { kind, expected_source },
                    ),
                    true,
                )));
            }
            VectorMaintenanceTarget::PrepareGc {
                resource,
                kind,
                expected_head,
            } => {
                resource.validate()?;
                expected_head.validate()?;
                if !matches!(kind, VectorMaintenanceKind::HistoryGc | VectorMaintenanceKind::OrphanGc) {
                    return Err(TableCatalogStoreError::Invalid("invalid maintenance GC preparation kind".into()));
                }
                return Ok(Some(with_default(
                    VectorMaintenanceQueuedTarget::new(
                        resource,
                        VectorMaintenanceQueuedAction::PrepareGc { kind, expected_head },
                    ),
                    true,
                )));
            }
            VectorMaintenanceTarget::Preparation {
                resource,
                kind,
                expected,
            } => {
                resource.validate()?;
                let _: CatalogMetadataRef = (&expected).try_into()?;
                return Ok(Some(with_default(
                    VectorMaintenanceQueuedTarget::new(resource, VectorMaintenanceQueuedAction::Preparation { kind, expected }),
                    true,
                )));
            }
            VectorMaintenanceTarget::ExistingJob { resource, job_id } => (resource, job_id, None),
            VectorMaintenanceTarget::NewJob(spec) => {
                spec.validate()?;
                if &spec.execution_identity != identity || &spec.policy != policy {
                    return Err(TableCatalogStoreError::Conflict(
                        "maintenance plan differs from the installed identity or policy".into(),
                    ));
                }
                let spec = VectorMaintenanceJobSpec::from_semantic(*spec)?;
                (spec.resource().clone(), spec.job_id(), Some(spec))
            }
        };
        let existing_job = spec.is_none();
        let opened = budget
            .read_target_input(existing_job, open_maintenance_catalog(&backend, &resource))
            .await;
        let Some(store) = finish_discovery_read(&backend, source, &resource, opened).await? else {
            return Ok(None);
        };
        let snapshot = if let Some(spec) = spec {
            source.check_admission(identity).await?;
            if !budget.try_start_call() {
                return Ok(None);
            }
            match store
                .create_vector_maintenance_job(spec)
                .await
                .map_err(|e| store.scheduled_input_error(e))
            {
                Ok(snapshot) => snapshot,
                Err(error) => {
                    let Some(bucket) = error.retired_maintenance_bucket() else {
                        return Err(error);
                    };
                    source.on_bucket_retired(bucket);
                    return Ok(None);
                }
            }
        } else {
            let job = budget
                .read_target_input(existing_job, async {
                    store.read_vector_maintenance_job(&resource.identity()?, job_id).await
                })
                .await;
            let Some(snapshot) = finish_discovery_read(store.backend(), source, &resource, job).await? else {
                return Ok(None);
            };
            snapshot
        };
        if snapshot.job().resource() != &resource || snapshot.job().execution_identity() != identity {
            return Ok(None);
        }
        let reclaimable_recovery = *snapshot.job().state() == VectorMaintenanceJobState::RecoveryRequired
            && (*snapshot.job().kind() == VectorMaintenanceKind::TextBuild
                || (snapshot.job().is_catalog_only_recovery()
                    && snapshot.job().attempt() < snapshot.job().policy().max_attempts()));
        if matches!(
            snapshot.job().state(),
            VectorMaintenanceJobState::Succeeded
                | VectorMaintenanceJobState::Failed
                | VectorMaintenanceJobState::ManualReview
                | VectorMaintenanceJobState::PartialRecovered
        ) || (*snapshot.job().state() == VectorMaintenanceJobState::RecoveryRequired && !reclaimable_recovery)
        {
            return Ok(None);
        }
        let require_exact_base_head = !matches!(
            snapshot.job().kind(),
            VectorMaintenanceKind::DeleteRecovery | VectorMaintenanceKind::HistoryGc | VectorMaintenanceKind::OrphanGc
        );
        let superseded_retry = *snapshot.job().state() == VectorMaintenanceJobState::RetryScheduled
            && require_exact_base_head
            && if let Some(expected) = snapshot.job().input().base_head() {
                let read = async {
                    let namespace =
                        Namespace::parse(resource.namespace()).map_err(|e| TableCatalogStoreError::Invalid(e.to_string()))?;
                    let name = CatalogName::parse(resource.name().clone())
                        .map_err(|e| TableCatalogStoreError::Invalid(e.to_string()))?;
                    store
                        .read_vector_maintenance_resource(&resource.identity()?, &namespace, &name)
                        .await
                        .map(Some)
                };
                let head = budget.read_target_input(existing_job, read).await;
                let Some(observed) = finish_discovery_read(store.backend(), source, &resource, head).await? else {
                    return Ok(None);
                };
                observed.head() != Some(expected)
            } else {
                false
            };
        let not_before = if superseded_retry {
            None
        } else if let Some(value) = snapshot.job().next_retry_at() {
            Some(
                OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339)
                    .map_err(|_| TableCatalogStoreError::Invalid("invalid maintenance retry time".into()))?,
            )
        } else if *snapshot.job().state() == VectorMaintenanceJobState::RecoveryRequired
            && snapshot.job().is_catalog_only_recovery()
        {
            Some(snapshot.job().text_retry_at()?)
        } else {
            None
        };
        Ok(Some(with_default(
            VectorMaintenanceQueuedTarget::new(
                resource,
                VectorMaintenanceQueuedAction::Job {
                    job_id,
                    kind: *snapshot.job().kind(),
                    not_before,
                },
            ),
            false,
        )))
    })
}

fn interrupted_on_shutdown(
    result: Result<VectorMaintenanceWorkerResult, VectorMaintenanceExecutionError>,
    shutdown: &CancellationToken,
    admission_deadline: Instant,
) -> Result<VectorMaintenanceWorkerResult, VectorMaintenanceExecutionError> {
    let error = match &result {
        Err(error) => Some(error),
        Ok(VectorMaintenanceWorkerResult::TextRetry { diagnostic, .. }) => diagnostic.as_deref(),
        _ => None,
    };
    // The worker has drained. Discovery will resume an unfinished checkpoint or
    // reconcile a claimed job whose durable state still requires recovery.
    if shutdown.is_cancelled()
        && Instant::now() < admission_deadline
        && error.is_some_and(VectorMaintenanceExecutionError::is_admission_stop)
    {
        return Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::RecoveryRequired));
    }
    result
}

fn record_vector_completion(
    report: &mut VectorMaintenancePassReport,
    result: Result<VectorMaintenanceWorkerResult, VectorMaintenanceExecutionError>,
) -> Option<VectorMaintenanceExecutionError> {
    match result {
        Ok(
            VectorMaintenanceWorkerResult::Prepared
            | VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Succeeded),
        ) => report.completed = report.completed.saturating_add(1),
        Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::PartialRecovered)) => {
            report.partial_recovered = report.partial_recovered.saturating_add(1)
        }
        Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::ManualReview)) => {
            report.manual_review = report.manual_review.saturating_add(1)
        }
        Ok(VectorMaintenanceWorkerResult::Finished(
            VectorMaintenanceJobState::RetryScheduled | VectorMaintenanceJobState::RecoveryRequired,
        )) => report.retry_pending = report.retry_pending.saturating_add(1),
        Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Failed)) => {
            report.failed = report.failed.saturating_add(1);
            report.first_error.get_or_insert(VectorMaintenanceFailureCode::UnknownOutcome);
            return Some(VectorMaintenanceExecutionError::FailedJob);
        }
        Ok(VectorMaintenanceWorkerResult::Skipped(
            VectorMaintenanceNotEligible::NotDue | VectorMaintenanceNotEligible::RecoveryRequired,
        )) => report.retry_pending = report.retry_pending.saturating_add(1),
        Ok(VectorMaintenanceWorkerResult::Replay(state)) => {
            if matches!(
                state,
                VectorMaintenanceJobState::RecoveryRequired | VectorMaintenanceJobState::RetryScheduled
            ) {
                report.retry_pending = report.retry_pending.saturating_add(1);
            } else {
                report.skipped = report.skipped.saturating_add(1);
            }
        }
        Ok(_) => report.skipped = report.skipped.saturating_add(1),
        Err(error) => {
            report.failed = report.failed.saturating_add(1);
            report.first_error.get_or_insert(error.category());
            return Some(error);
        }
    }
    None
}

fn prepare_target_failure_code(error: &TableCatalogStoreError) -> VectorMaintenanceFailureCode {
    match error {
        TableCatalogStoreError::Io {
            classification: CatalogIoErrorKind::Denied,
            ..
        } => VectorMaintenanceFailureCode::IdentityDenied,
        TableCatalogStoreError::Conflict(_) => VectorMaintenanceFailureCode::Conflict,
        TableCatalogStoreError::Invalid(_) => VectorMaintenanceFailureCode::CorruptRecord,
        _ => VectorMaintenanceFailureCode::StorageUnavailable,
    }
}

#[cfg(test)]
mod vector_queue_tests {
    use super::*;
    use crate::storage_api::table::managed::ManagedTableId;
    use crate::vector_maintenance_model::maintenance_now;

    struct ControlledSource;
    #[async_trait::async_trait]
    impl VectorMaintenanceSource for ControlledSource {
        fn text_build_checkpoint(&self, _: &VectorMaintenanceHeadV1) -> TableCatalogStoreResult<Option<(Uuid, u64)>> {
            Ok(Some((Uuid::from_u128(1), 0)))
        }

        async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
            Ok(())
        }
        async fn authorize_preparation(
            &self,
            _: &VectorMaintenanceExecutionIdentityV1,
            _: &VectorMaintenanceResourceV1,
        ) -> TableCatalogStoreResult<()> {
            Ok(())
        }
        async fn next_targets(
            &self,
            _: Option<&VectorMaintenanceDiscoveryCursor>,
            _: NonZeroUsize,
            _: &VectorMaintenanceDiscoveryBudget,
        ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
            Ok(VectorMaintenanceTargetPage {
                targets: vec![],
                failures: vec![],
                next_cursor: None,
            })
        }
    }
    #[derive(Default)]
    struct NoExecution {
        terminal: std::sync::atomic::AtomicBool,
    }
    #[async_trait::async_trait]
    impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for NoExecution {
        fn on_resource_terminal(&self, _: &VectorMaintenanceResourceV1) {
            self.terminal.store(true, std::sync::atomic::Ordering::Relaxed);
        }

        async fn recover_native(
            &self,
            _: Arc<ObjectTableCatalogStore<B>>,
            _: VectorMaintenanceWork,
            _: VectorMaintenanceControl,
        ) -> Result<(), VectorMaintenanceExecutionError> {
            panic!("this test does not admit native recovery");
        }

        async fn execute(
            &self,
            _: Arc<ObjectTableCatalogStore<B>>,
            _: VectorMaintenanceWork,
            _: VectorMaintenanceControl,
        ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
            panic!("this test does not admit an executor");
        }
        async fn prepare(
            &self,
            store: Arc<ObjectTableCatalogStore<B>>,
            action: VectorMaintenancePreparationAction,
            _: VectorMaintenanceControl,
        ) -> Result<(), VectorMaintenanceExecutionError> {
            apply_preparation(store, action).await
        }
    }
    async fn apply_preparation<B: TableCatalogObjectBackend>(
        store: Arc<ObjectTableCatalogStore<B>>,
        action: VectorMaintenancePreparationAction,
    ) -> Result<(), VectorMaintenanceExecutionError> {
        match action {
            VectorMaintenancePreparationAction::EnrollCurrent { expected, commit_id } => {
                store.enroll_vector_maintenance(&expected, commit_id).await?;
            }
            VectorMaintenancePreparationAction::EnrollDeleted {
                resource,
                expected_intent,
                update_id,
            } => {
                store
                    .enroll_deleted_vector_maintenance(&resource, &expected_intent, update_id)
                    .await?;
            }
            VectorMaintenancePreparationAction::PrepareRecovery { .. }
            | VectorMaintenancePreparationAction::PrepareGc { .. }
            | VectorMaintenancePreparationAction::InspectRetirementRecovery { .. } => {
                panic!("this fixture only enrolls resources")
            }
        }
        Ok(())
    }
    fn enabled_config() -> VectorMaintenanceRuntimeConfig {
        VectorMaintenanceRuntimeConfig {
            enabled: true,
            execution_account: "maintenance-test".into(),
            ..Default::default()
        }
    }
    fn execution_identity() -> VectorMaintenanceExecutionIdentityV1 {
        VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [7; 16]).unwrap()
    }

    impl<B: TableCatalogObjectBackend> VectorMaintenanceScheduler<B> {
        pub(crate) fn with_queued_gc_job(backend: B, resource: VectorMaintenanceResourceV1, job_id: Uuid) -> Self {
            let scheduler = Self::new(
                enabled_config(),
                backend,
                Arc::new(ControlledSource),
                Arc::new(NoExecution::default()),
                execution_identity(),
                None,
            )
            .expect("create scheduler");
            let target = VectorMaintenanceQueuedTarget::new(
                resource,
                VectorMaintenanceQueuedAction::Job {
                    job_id,
                    kind: VectorMaintenanceKind::HistoryGc,
                    not_before: None,
                },
            );
            assert!(scheduler.queue.push(target).expect("queue GC job"));
            scheduler
        }
    }

    async fn retired_vector_scheduler(
        source: Arc<dyn VectorMaintenanceSource>,
    ) -> (
        VectorMaintenanceScheduler<crate::test_support::TestCatalogObjectBackend>,
        VectorMaintenanceQueuedTarget,
    ) {
        let (backend, bucket) = crate::test_support::TestCatalogObjectBackend::with_retired_vector_bucket().await;
        let scheduler = VectorMaintenanceScheduler::new(
            enabled_config(),
            backend,
            source,
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
        .expect("create scheduler");
        let mut target = job(1, VectorMaintenanceKind::HistoryGc);
        target.resource.bucket = bucket;
        (scheduler, target)
    }

    #[tokio::test]
    async fn retired_vector_job_stops_during_target_preparation() {
        let (scheduler, queued) = retired_vector_scheduler(Arc::new(ControlledSource)).await;
        let budget = VectorMaintenanceDiscoveryBudget::new(
            CancellationToken::new(),
            Instant::now() + StdDuration::from_secs(30),
            NonZeroUsize::MIN,
        );
        let target = VectorMaintenanceTarget::ExistingJob {
            resource: queued.resource,
            job_id: Uuid::new_v4(),
        };
        let prepared = scheduler.prepare_target(target, &budget).await.expect("retired target");
        assert!(prepared.is_none());
        assert_eq!(budget.remaining_calls(), 0);
        assert_eq!(scheduler.backend.read_call_count().await, 1);
    }

    #[tokio::test]
    async fn retired_vector_claim_stops_instead_of_retrying_a_changed_resource() {
        let (store, spec) = crate::test_support::TestCatalogObjectBackend::with_retiring_vector_job().await;
        let result = execute_vector_maintenance_job(
            store,
            spec.resource().clone(),
            spec.job_id(),
            VectorMaintenanceWorker::try_new("retired-claim".into(), Uuid::new_v4(), execution_identity()).unwrap(),
            VectorMaintenanceExecutionContext {
                identity: execution_identity(),
                source: Arc::new(ControlledSource),
                executor: Arc::new(NoExecution::default()),
            },
            VectorMaintenanceControl::new(
                CancellationToken::new(),
                Instant::now() + StdDuration::from_secs(30),
                VectorMaintenanceBudgets::new(&enabled_config(), None).unwrap(),
            ),
        )
        .await
        .expect("skip retired job");
        assert!(matches!(
            result,
            VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::Terminal)
        ));
    }

    #[tokio::test]
    async fn retired_vector_worker_preserves_missing_job_without_retirement_evidence() {
        let backend = crate::test_support::TestCatalogObjectBackend::default();
        let target = job(1, VectorMaintenanceKind::HistoryGc);
        let bucket = target.resource.bucket().to_handle().unwrap();
        backend
            .state
            .lock()
            .await
            .bucket_handles
            .insert(bucket.storage_bucket_id().as_str().to_owned(), bucket);
        let mut scheduler = VectorMaintenanceScheduler::with_queued_gc_job(backend, target.resource, Uuid::from_u128(1));
        assert_eq!(scheduler.start_ready(&CancellationToken::new()).await.unwrap(), 1);
        let report = scheduler.drain().await;
        assert_eq!((report.skipped, report.failed), (0, 1));
        assert!(matches!(
            scheduler.take_failure().expect("retained missing job").task_failure,
            Some(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::NotFound(_)))
        ));
    }

    #[tokio::test]
    async fn retired_vector_worker_skips_a_replaced_bucket_without_retaining_failure() {
        let (mut scheduler, target) = retired_vector_scheduler(Arc::new(ControlledSource)).await;
        let budgets = scheduler.budgets().clone();
        let empty_queue = budgets.reserved_memory_bytes();
        assert!(scheduler.queue.push(target).expect("queue old job"));
        assert!(budgets.reserved_memory_bytes() > empty_queue);
        assert_eq!(scheduler.start_ready(&CancellationToken::new()).await.expect("start worker"), 1);
        let report = scheduler.drain().await;
        assert_eq!((report.skipped, report.failed, report.completed), (1, 0, 0));
        assert!(!scheduler.has_failure());
        assert_eq!(scheduler.backend.read_call_count().await, 1);
        assert_eq!(budgets.reserved_memory_bytes(), empty_queue);
        drop(scheduler);
        assert_eq!(budgets.reserved_memory_bytes(), 0);
    }

    #[tokio::test]
    async fn retired_vector_worker_keeps_a_conflict_without_matching_authority() {
        let (mut scheduler, mut target) = retired_vector_scheduler(Arc::new(ControlledSource)).await;
        target.resource.bucket.bucket_incarnation = Uuid::new_v4();
        assert!(scheduler.queue.push(target).expect("queue different incarnation"));
        assert_eq!(scheduler.start_ready(&CancellationToken::new()).await.expect("start worker"), 1);
        let report = scheduler.drain().await;
        assert_eq!((report.skipped, report.failed), (0, 1));
        assert!(matches!(
            scheduler.take_failure().expect("retain conflict").task_failure,
            Some(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::Conflict(_)))
        ));
    }

    #[tokio::test(start_paused = true)]
    async fn vector_shutdown_preserves_the_retirement_check_after_a_catalog_error() {
        for replaced in [true, false] {
            let (mut scheduler, target) = retired_vector_scheduler(Arc::new(ControlledSource)).await;
            let authority = {
                let mut state = scheduler.backend.state.lock().await;
                let key = state
                    .objects
                    .keys()
                    .find(|(_, path)| path.ends_with("/authority.json"))
                    .cloned()
                    .expect("retirement authority");
                if !replaced {
                    // An active bucket with a missing job has no retirement evidence.
                    let bucket = target.resource.bucket().to_handle().expect("original bucket");
                    state
                        .bucket_handles
                        .insert(bucket.storage_bucket_id().as_str().into(), bucket);
                    state.objects.remove(&key);
                }
                key
            };
            let check = scheduler.backend.pause_before_next_read(&authority.0, &authority.1).await;
            let shutdown = CancellationToken::new();
            assert!(scheduler.queue.push(target).expect("queue GC job"));
            assert_eq!(scheduler.start_ready(&shutdown).await.expect("start worker"), 1);
            tokio::time::timeout(StdDuration::from_secs(1), check.wait_started())
                .await
                .expect("check retirement after catalog open or job lookup failed");
            shutdown.cancel();
            tokio::time::sleep(StdDuration::from_millis(1)).await;
            check.release();
            let report = scheduler.drain().await;
            if replaced {
                assert_eq!((report.skipped, report.failed), (1, 0));
                assert!(!scheduler.has_failure());
            } else {
                assert_eq!((report.skipped, report.failed), (0, 1));
                assert!(matches!(
                    scheduler.take_failure().expect("retain missing job").task_failure,
                    Some(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::NotFound(_)))
                ));
            }
        }
    }

    #[tokio::test]
    async fn retired_vector_discovery_checks_ownership_after_shutdown_during_a_lock_wait() {
        struct ShutdownDuringRead(CancellationToken);

        #[async_trait::async_trait]
        impl VectorMaintenanceSource for ShutdownDuringRead {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                Ok(())
            }
            async fn authorize_preparation(
                &self,
                _: &VectorMaintenanceExecutionIdentityV1,
                _: &VectorMaintenanceResourceV1,
            ) -> TableCatalogStoreResult<()> {
                panic!("retired job cannot enter preparation")
            }
            async fn next_targets(
                &self,
                _: Option<&VectorMaintenanceDiscoveryCursor>,
                _: NonZeroUsize,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                panic!("only targeted discovery is expected")
            }
            async fn next_resource_target(
                &self,
                resource: &VectorMaintenanceResourceV1,
                _: VectorMaintenanceResourceGcStage,
                budget: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<Option<(VectorMaintenanceTarget, VectorMaintenanceResourceGcStage)>> {
                assert!(budget.try_start_call());
                self.0.cancel();
                assert!(budget.stopped() && budget.remaining_calls() > 0);
                let key = rustfs_lock::ObjectKey::new(
                    resource.bucket().storage_bucket_id.as_str(),
                    crate::storage_api::table::managed::BUCKET_LIFECYCLE_LOCK_OBJECT,
                );
                Err(crate::store::catalog_lock_acquisition_error(
                    "read managed bucket",
                    rustfs_lock::LockError::timeout(key.to_string(), StdDuration::from_secs(5)),
                ))
            }
        }
        let shutdown = CancellationToken::new();
        let (mut scheduler, mut target) = retired_vector_scheduler(Arc::new(ShutdownDuringRead(shutdown.clone()))).await;
        target.action = VectorMaintenanceQueuedAction::AdvanceResource(VectorMaintenanceResourceGcStage::History);
        assert!(scheduler.queue.push(target).expect("queue discovery"));
        assert_eq!(scheduler.start_ready(&shutdown).await.expect("start discovery"), 1);
        let report = scheduler.drain().await;
        assert_eq!((report.skipped, report.failed, report.completed), (1, 0, 0));
        assert!(!scheduler.has_failure());
        assert_eq!(scheduler.backend.read_call_count().await, 1);
    }

    #[tokio::test]
    async fn vector_scheduler_retains_worker_failure_when_discovery_fails() {
        struct DeniedSource;
        #[async_trait::async_trait]
        impl VectorMaintenanceSource for DeniedSource {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                Err(TableCatalogStoreError::Unavailable("admission unavailable".into()))
            }
            async fn authorize_preparation(
                &self,
                _: &VectorMaintenanceExecutionIdentityV1,
                _: &VectorMaintenanceResourceV1,
            ) -> TableCatalogStoreResult<()> {
                panic!("admission rejected preparation")
            }
            async fn next_targets(
                &self,
                _: Option<&VectorMaintenanceDiscoveryCursor>,
                _: NonZeroUsize,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                panic!("admission rejected discovery")
            }
        }
        let mut scheduler = VectorMaintenanceScheduler::new(
            enabled_config(),
            crate::test_support::TestCatalogObjectBackend::default(),
            Arc::new(DeniedSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
        .unwrap();
        let worker = tokio::spawn(async {
            Err(VectorMaintenanceExecutionError::Executor {
                category: VectorMaintenanceFailureCode::StorageUnavailable,
                source: Box::new(std::io::Error::from_raw_os_error(5)),
            })
        });
        let completion = worker.abort_handle();
        scheduler.in_flight.push(worker.into());
        while !completion.is_finished() {
            tokio::task::yield_now().await;
        }
        assert!(
            scheduler
                .run_pass(&CancellationToken::new(), Instant::now() + StdDuration::from_secs(30))
                .await
                .is_err()
        );
        let failure = scheduler
            .take_failure()
            .expect("completed worker error must survive the pass error");
        assert!(failure.fatal_failure.is_none());
        let VectorMaintenanceExecutionError::Executor { source, .. } = failure.task_failure.unwrap() else {
            panic!("original worker error type")
        };
        assert_eq!(source.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), Some(5));
        assert!(scheduler.take_failure().is_none());
    }

    #[test]
    fn vector_scheduler_only_defers_shutdown_interruptions() {
        let shutdown = CancellationToken::new();
        let deadline = Instant::now() + StdDuration::from_secs(30);
        let stopped = || VectorMaintenanceExecutionError::Budget(VectorMaintenanceBudgetError::Stopped);
        let retry = |error| {
            Ok(VectorMaintenanceWorkerResult::TextRetry {
                resource: Box::new(resource(Uuid::from_u128(1))),
                checkpoint: (Uuid::from_u128(2), 0),
                not_before: OffsetDateTime::now_utc() + time::Duration::minutes(5),
                diagnostic: Some(Box::new(error)),
            })
        };
        assert!(interrupted_on_shutdown(Err(stopped()), &shutdown, deadline).is_err());
        assert!(matches!(
            interrupted_on_shutdown(retry(stopped()), &shutdown, deadline),
            Ok(VectorMaintenanceWorkerResult::TextRetry { diagnostic: Some(_), .. })
        ));
        shutdown.cancel();
        assert!(interrupted_on_shutdown(Err(stopped()), &shutdown, Instant::now()).is_err());
        assert!(matches!(
            interrupted_on_shutdown(retry(stopped()), &shutdown, deadline),
            Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::RecoveryRequired))
        ));
        assert!(matches!(
            interrupted_on_shutdown(retry(VectorMaintenanceExecutionError::FailedJob), &shutdown, deadline),
            Ok(VectorMaintenanceWorkerResult::TextRetry { diagnostic: Some(_), .. })
        ));
        for error in [
            VectorMaintenanceExecutionError::FailedJob,
            VectorMaintenanceExecutionError::Budget(VectorMaintenanceBudgetError::Unavailable),
            VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::Unavailable("lost batch lock".into())),
            VectorMaintenanceExecutionError::Executor {
                category: VectorMaintenanceFailureCode::Interrupted,
                source: Box::new(std::io::Error::other("executor stopped")),
            },
            VectorMaintenanceExecutionError::Executor {
                category: VectorMaintenanceFailureCode::UnknownOutcome,
                source: Box::new(std::io::Error::other("storage error")),
            },
        ] {
            assert!(interrupted_on_shutdown(Err(error), &shutdown, deadline).is_err());
        }
        let mut report = VectorMaintenancePassReport::default();
        let result = interrupted_on_shutdown(Err(stopped()), &shutdown, deadline);
        assert!(record_vector_completion(&mut report, result).is_none());
        assert_eq!((report.retry_pending, report.failed, report.completed), (1, 0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn vector_scheduler_checks_shutdown_before_opening_the_worker_catalog() {
        let backend = crate::test_support::TestCatalogObjectBackend::default();
        let mut scheduler = VectorMaintenanceScheduler::new(
            VectorMaintenanceRuntimeConfig {
                diagnostics: Some(Arc::default()),
                ..enabled_config()
            },
            backend.clone(),
            Arc::new(ControlledSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
        .expect("create scheduler");
        let _blocked = backend.state.lock().await;
        for started in [false, true] {
            let target = job(1, VectorMaintenanceKind::DeleteRecovery);
            assert!(scheduler.queue.push(target).expect("queue recovery"));
            let shutdown = CancellationToken::new();
            assert_eq!(scheduler.start_ready(&shutdown).await.expect("dispatch recovery"), 1);
            if started {
                // Paused time advances once the worker blocks on the bucket identity read.
                tokio::time::sleep(StdDuration::from_millis(1)).await;
            }
            shutdown.cancel();
            let report = tokio::time::timeout(StdDuration::from_secs(1), scheduler.drain())
                .await
                .expect("cancelled worker must drain while the bucket identity read is blocked");
            assert_eq!((report.failed, report.retry_pending), (0, 1));
            assert!(!scheduler.has_failure());
            let attempts = scheduler.diagnostics.snapshot().maintenance;
            assert_eq!(attempts.len(), usize::from(started));
            if started {
                assert_eq!(attempts[0].failure_code, Some(VectorMaintenanceFailureCode::Interrupted));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn vector_scheduler_interrupts_pending_resource_discovery_and_retains_ready_errors() {
        enum Read {
            Pending,
            ExistingJob,
            Empty,
            Target,
            Failed,
        }
        struct Discovery {
            started: tokio::sync::Notify,
            shutdown: CancellationToken,
            read: Read,
        }
        #[async_trait::async_trait]
        impl VectorMaintenanceSource for Discovery {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                Ok(())
            }
            async fn authorize_preparation(
                &self,
                _: &VectorMaintenanceExecutionIdentityV1,
                _: &VectorMaintenanceResourceV1,
            ) -> TableCatalogStoreResult<()> {
                panic!("discovery must not reach preparation")
            }
            async fn next_targets(
                &self,
                _: Option<&VectorMaintenanceDiscoveryCursor>,
                _: NonZeroUsize,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                panic!("expected targeted discovery")
            }
            async fn next_resource_target(
                &self,
                resource: &VectorMaintenanceResourceV1,
                stage: VectorMaintenanceResourceGcStage,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<Option<(VectorMaintenanceTarget, VectorMaintenanceResourceGcStage)>> {
                self.started.notify_one();
                if !matches!(self.read, Read::ExistingJob) {
                    // Make a finished read and the shutdown notification ready on the same poll.
                    self.shutdown.cancelled().await;
                }
                match self.read {
                    Read::Pending => std::future::pending().await,
                    Read::ExistingJob => Ok(Some((
                        VectorMaintenanceTarget::ExistingJob {
                            resource: resource.clone(),
                            job_id: Uuid::from_u128(3),
                        },
                        stage,
                    ))),
                    Read::Empty => Ok(None),
                    Read::Target => Ok(Some((
                        VectorMaintenanceTarget::TextBuild {
                            resource: resource.clone(),
                            checkpoint: (Uuid::from_u128(2), 0),
                        },
                        stage,
                    ))),
                    Read::Failed => Err(TableCatalogStoreError::Internal("bucket identity read failed".into())),
                }
            }
        }

        for read in [Read::Pending, Read::ExistingJob, Read::Empty, Read::Target, Read::Failed] {
            let backend = crate::test_support::TestCatalogObjectBackend::default();
            // An existing job needs a second read to open its catalog.
            let state = backend.state.lock().await;
            let executor = Arc::new(NoExecution::default());
            let source = Arc::new(Discovery {
                started: tokio::sync::Notify::new(),
                shutdown: CancellationToken::new(),
                read,
            });
            let mut scheduler = VectorMaintenanceScheduler::new(
                enabled_config(),
                backend.clone(),
                source.clone(),
                executor.clone(),
                execution_identity(),
                None,
            )
            .expect("create scheduler");
            let target = VectorMaintenanceQueuedTarget::new(
                resource(Uuid::from_u128(1)),
                VectorMaintenanceQueuedAction::AdvanceResource(VectorMaintenanceResourceGcStage::History),
            );
            assert!(scheduler.queue.push(target).expect("queue discovery"));
            assert_eq!(scheduler.start_ready(&source.shutdown).await.expect("dispatch discovery"), 1);
            let timeout = StdDuration::from_secs(1);
            tokio::time::timeout(timeout, source.started.notified())
                .await
                .expect("discovery started");
            source.shutdown.cancel();
            let report = tokio::time::timeout(timeout, scheduler.drain())
                .await
                .expect("drain discovery");
            assert_eq!((report.completed, report.queued, report.skipped), (0, 0, 0));
            assert!(!executor.terminal.load(std::sync::atomic::Ordering::Relaxed));
            if matches!(source.read, Read::Failed) {
                assert_eq!((report.failed, report.retry_pending), (1, 0));
                assert_eq!(report.first_error, Some(VectorMaintenanceFailureCode::StorageUnavailable));
                let failure = scheduler.take_failure().expect("retain the ready read error");
                assert!(matches!(
                    failure.task_failure,
                    Some(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::Internal(_)))
                ));
            } else {
                assert_eq!((report.failed, report.retry_pending), (0, 1));
                assert!(!scheduler.has_failure());
            }
            assert!(state.put_attempts.is_empty() && state.delete_attempts.is_empty());
        }
    }

    #[tokio::test]
    async fn vector_scheduler_retains_task_error_and_later_fatal_join() {
        let mut scheduler = VectorMaintenanceScheduler::new(
            enabled_config(),
            crate::test_support::TestCatalogObjectBackend::default(),
            Arc::new(ControlledSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
        .unwrap();
        scheduler.in_flight.push(
            tokio::spawn(async {
                Err(VectorMaintenanceExecutionError::Executor {
                    category: VectorMaintenanceFailureCode::StorageUnavailable,
                    source: Box::new(std::io::Error::from_raw_os_error(5)),
                })
            })
            .into(),
        );
        assert_eq!(scheduler.join_next().await.unwrap().failed, 1);
        assert!(!scheduler.has_fatal_failure());
        let panicking: JoinHandle<Result<VectorMaintenanceWorkerResult, VectorMaintenanceExecutionError>> =
            tokio::spawn(async { panic!("controlled fatal worker failure") });
        let original_id = panicking.id();
        scheduler.in_flight.push(panicking.into());
        assert_eq!(scheduler.join_next().await.unwrap().failed, 1);
        assert!(scheduler.has_fatal_failure());
        assert_eq!(scheduler.start_ready(&CancellationToken::new()).await.unwrap(), 0);
        let failure = scheduler.take_failure().unwrap();
        assert!(matches!(
            failure.task_failure.as_ref(),
            Some(VectorMaintenanceExecutionError::Executor { .. })
        ));
        let Some(VectorMaintenanceExecutionError::Join(join)) = &failure.fatal_failure else {
            panic!("original JoinError must be retained")
        };
        assert!(join.is_panic());
        assert_eq!(join.id(), original_id);
        assert!(matches!(
            std::error::Error::source(&failure)
                .unwrap()
                .downcast_ref::<VectorMaintenanceExecutionError>(),
            Some(VectorMaintenanceExecutionError::Join(_))
        ));
    }

    #[tokio::test]
    async fn vector_scheduler_drain_retains_failed_job_state() {
        let mut scheduler = VectorMaintenanceScheduler::new(
            enabled_config(),
            crate::test_support::TestCatalogObjectBackend::default(),
            Arc::new(ControlledSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
        .unwrap();
        let failed = tokio::spawn(async { Ok(VectorMaintenanceWorkerResult::Finished(VectorMaintenanceJobState::Failed)) });
        while !failed.is_finished() {
            tokio::task::yield_now().await;
        }
        scheduler.in_flight.push(failed.into());
        let (entered, started) = tokio::sync::oneshot::channel();
        let (release, resume) = tokio::sync::oneshot::channel();
        scheduler.in_flight.push(
            tokio::spawn(async move {
                entered.send(()).unwrap();
                resume.await.unwrap();
                Ok(VectorMaintenanceWorkerResult::Prepared)
            })
            .into(),
        );
        started.await.unwrap();
        let mut draining = Box::pin(scheduler.drain());
        tokio::select! { biased; result = draining.as_mut() => panic!("failure abandoned an accepted owner: {result:?}"), _ = tokio::task::yield_now() => {} }
        release.send(()).unwrap();
        let report = draining.await;
        assert_eq!(report.failed, 1);
        assert_eq!(report.completed, 1);
        assert!(!scheduler.has_fatal_failure());
        assert!(matches!(
            scheduler.take_failure().unwrap().task_failure,
            Some(VectorMaintenanceExecutionError::FailedJob)
        ));
        assert!(!scheduler.has_in_flight());
    }

    #[tokio::test]
    async fn vector_scheduler_inspects_retirement_recovery_without_claiming() {
        struct Inspection {
            entered: std::sync::Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
            release: std::sync::Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
            expected_state: VectorMaintenanceJobState,
        }
        #[async_trait::async_trait]
        impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for Inspection {
            async fn recover_native(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                panic!("inspection must not claim a job");
            }
            async fn execute(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                panic!("inspection must use preparation");
            }
            async fn prepare(
                &self,
                store: Arc<ObjectTableCatalogStore<B>>,
                action: VectorMaintenancePreparationAction,
                control: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                assert!(control.dispatch_guard().is_err());
                let VectorMaintenancePreparationAction::InspectRetirementRecovery {
                    resource,
                    job_id,
                    expected_revision,
                } = action
                else {
                    panic!("expected an exact retirement inspection");
                };
                let snapshot = store
                    .read_vector_maintenance_job(&resource.identity()?, job_id)
                    .await?
                    .unwrap();
                assert_eq!(snapshot.job().revision(), &expected_revision);
                assert_eq!(snapshot.job().state(), &self.expected_state);
                assert_eq!(snapshot.job().kind(), &VectorMaintenanceKind::DeleteRecovery);
                assert_eq!(
                    snapshot.job().input().source().as_ref().unwrap().kind(),
                    &VectorMaintenanceSourceKind::RetirementAuthorization
                );
                self.entered.lock().unwrap().take().unwrap().send(()).unwrap();
                let release = self.release.lock().unwrap().take().unwrap();
                release.await.unwrap();
                Ok(())
            }
        }
        let mut fixture = crate::tests::prepared_commit::prepared_v3_fixture().await;
        fixture.entry.version = 4;
        fixture.entry.vector_maintenance_binding = Some(VectorMaintenanceBindingV1::empty());
        let namespace = Namespace::parse("indexes").unwrap();
        let name = CatalogName::parse(fixture.entry.table.clone()).unwrap();
        let path = fixture
            .store
            .paths
            .table_entry_path(fixture.bucket.storage_bucket_id().as_str(), &namespace, &name);
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &path, serde_json::to_vec(&fixture.entry).unwrap())
            .await;
        let identity = CatalogHead::from_vector_entry(&fixture.entry)
            .unwrap()
            .resource_identity()
            .clone();
        let resource = VectorMaintenanceResourceV1::try_new(&identity, &namespace, &name).unwrap();
        let reference = CatalogMetadataRefRecordV1::from(&fixture.initial);
        let authorization = VectorRetirementAuthorizationV1 {
            version: 1,
            retirement_id: Uuid::new_v4(),
            retirement_revision: Uuid::new_v4(),
            created_by_job_id: Uuid::new_v4(),
            created_by_attempt: 1,
            resource: resource.clone(),
            execution_identity: execution_identity(),
            created_at: maintenance_now(),
            previous_ref: None,
            base_head: VectorMaintenanceHeadV1::from_catalog_entry(&fixture.entry).unwrap(),
            delete_intent_ref: None,
            plan_ref: reference.clone(),
            reference_evidence_ref: reference.clone(),
            targets: vec![VectorRetirementTargetV1 {
                object_key: format!("{}unused", identity.dataset_prefix()),
                body_revision: Uuid::new_v4(),
                mod_time: None,
                content_length: 1,
                etag: None,
                version_id: None,
                delete_marker: false,
            }],
        };
        let authority_path = format!(
            "{}authorizations/{}.json",
            fixture.store.paths.vector_maintenance_prefix(&identity).unwrap(),
            table_catalog_path_hash(&authorization.retirement_id().to_string())
        );
        fixture
            .backend
            .seed_object(
                RUSTFS_META_BUCKET,
                &authority_path,
                encode_vector_maintenance_record(&authorization).unwrap(),
            )
            .await;
        let object = fixture
            .backend
            .read_object(RUSTFS_META_BUCKET, &authority_path)
            .await
            .unwrap()
            .unwrap();
        let authority = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(authority_path).unwrap(), &object).unwrap();
        let spec = VectorMaintenanceJobSpec::from_semantic(
            VectorMaintenanceSemanticSpec::try_new(
                resource.clone(),
                VectorMaintenanceKind::DeleteRecovery,
                VectorMaintenanceOrigin::Recovery,
                VectorMaintenanceInputV1::try_new(
                    None,
                    Some(
                        VectorMaintenanceSourceV1::try_new(
                            VectorMaintenanceSourceKind::RetirementAuthorization,
                            (&authority).into(),
                        )
                        .unwrap(),
                    ),
                    None,
                )
                .unwrap(),
                execution_identity(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap(),
        )
        .unwrap();
        let job_id = spec.job_id();
        let queued = fixture.store.create_vector_maintenance_job(spec).await.unwrap();
        let observed = fixture
            .store
            .read_vector_maintenance_resource(&identity, &namespace, &name)
            .await
            .unwrap();
        let worker = VectorMaintenanceWorker::try_new("inspection-test".into(), Uuid::new_v4(), execution_identity()).unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(work) = fixture
            .store
            .claim_vector_maintenance_job(
                &identity,
                job_id,
                VectorMaintenanceClaimCondition::from_snapshot(&queued, observed),
                worker.clone(),
                Uuid::new_v4(),
            )
            .await
            .unwrap()
        else {
            panic!("fixture claim failed")
        };
        let job_path = fixture.store.paths.vector_maintenance_job_path(&identity, job_id).unwrap();
        for state in [
            VectorMaintenanceJobState::RecoveryRequired,
            VectorMaintenanceJobState::ManualReview,
        ] {
            let mut job = work.snapshot().job().clone();
            job.state = state;
            job.failure = Some(VectorMaintenanceFailureCode::UnknownOutcome);
            job.finished_at = (state == VectorMaintenanceJobState::ManualReview).then(maintenance_now);
            fixture
                .backend
                .seed_object(RUSTFS_META_BUCKET, &job_path, encode_vector_maintenance_record(&job).unwrap())
                .await;
            let snapshot = fixture
                .store
                .read_vector_maintenance_job(&identity, job_id)
                .await
                .unwrap()
                .unwrap();
            let observed = fixture
                .store
                .read_vector_maintenance_resource(&identity, &namespace, &name)
                .await
                .unwrap();
            let result = fixture
                .store
                .claim_vector_maintenance_job(
                    &identity,
                    job_id,
                    VectorMaintenanceClaimCondition::from_snapshot(&snapshot, observed),
                    worker.clone(),
                    Uuid::new_v4(),
                )
                .await
                .unwrap();
            assert!(matches!(
                (state, result),
                (
                    VectorMaintenanceJobState::RecoveryRequired,
                    VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::RecoveryRequired)
                ) | (
                    VectorMaintenanceJobState::ManualReview,
                    VectorMaintenanceClaimOutcome::NotEligible(VectorMaintenanceNotEligible::Terminal)
                )
            ));
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, resume) = tokio::sync::oneshot::channel();
            let config = VectorMaintenanceRuntimeConfig {
                queue_capacity: NonZeroUsize::new(2).unwrap(),
                ..enabled_config()
            };
            let mut scheduler = VectorMaintenanceScheduler::new(
                config,
                fixture.backend.clone(),
                Arc::new(ControlledSource),
                Arc::new(Inspection {
                    entered: std::sync::Mutex::new(Some(entered)),
                    release: std::sync::Mutex::new(Some(resume)),
                    expected_state: state,
                }),
                execution_identity(),
                None,
            )
            .unwrap();
            let budget = VectorMaintenanceDiscoveryBudget::new(
                CancellationToken::new(),
                Instant::now() + StdDuration::from_secs(30),
                NonZeroUsize::new(64).unwrap(),
            );
            assert!(
                scheduler
                    .prepare_target(
                        VectorMaintenanceTarget::ExistingJob {
                            resource: resource.clone(),
                            job_id
                        },
                        &budget
                    )
                    .await
                    .unwrap()
                    .is_none()
            );
            let make_target = || VectorMaintenanceTarget::InspectRetirementRecovery {
                resource: resource.clone(),
                job_id,
                expected_revision: *snapshot.job().revision(),
            };
            for (invalid_job, invalid_revision) in [(Uuid::nil(), *snapshot.job().revision()), (job_id, Uuid::nil())] {
                assert!(matches!(
                    scheduler
                        .prepare_target(
                            VectorMaintenanceTarget::InspectRetirementRecovery {
                                resource: resource.clone(),
                                job_id: invalid_job,
                                expected_revision: invalid_revision,
                            },
                            &budget
                        )
                        .await,
                    Err(TableCatalogStoreError::Invalid(_))
                ));
            }
            let target = scheduler.prepare_target(make_target(), &budget).await.unwrap().unwrap();
            assert_eq!(target.lane(), VectorMaintenanceLane::Control);
            assert_eq!(target.priority(), 0);
            let before_bytes = scheduler.queue.slots.lock().control_bytes;
            assert!(scheduler.queue.push(target).unwrap());
            assert!(scheduler.queue.slots.lock().control_bytes > before_bytes);
            let duplicate = scheduler.prepare_target(make_target(), &budget).await.unwrap().unwrap();
            assert!(!scheduler.queue.push(duplicate).unwrap());
            let next_revision = scheduler
                .prepare_target(
                    VectorMaintenanceTarget::InspectRetirementRecovery {
                        resource: resource.clone(),
                        job_id,
                        expected_revision: Uuid::new_v4(),
                    },
                    &budget,
                )
                .await
                .unwrap()
                .unwrap();
            assert!(scheduler.queue.push(next_revision).is_err());
            assert_eq!(scheduler.start_ready(&CancellationToken::new()).await.unwrap(), 1);
            tokio::time::timeout(StdDuration::from_secs(5), started)
                .await
                .unwrap()
                .unwrap();
            assert!(
                scheduler
                    .budgets
                    .try_admit(&identity, VectorMaintenanceLane::Compute)
                    .is_err()
            );
            release.send(()).unwrap();
            let result = tokio::time::timeout(StdDuration::from_secs(5), scheduler.drain())
                .await
                .unwrap();
            assert_eq!(result.completed, 1);
            assert_eq!(
                fixture
                    .store
                    .read_vector_maintenance_job(&identity, job_id)
                    .await
                    .unwrap()
                    .unwrap(),
                snapshot
            );
        }
    }

    #[test]
    fn vector_retirement_cursor_charges_capacity_and_rejects_oversized_references() {
        let mut key = String::with_capacity(16_384);
        key.push_str("retirement.json");
        let mut etag = String::with_capacity(8192);
        etag.push_str("etag");
        let mut reference = CatalogMetadataRefRecordV1 {
            object_key: key,
            content_length: 1,
            content_sha256: "a".repeat(64),
            body_revision: Some(Uuid::new_v4()),
            etag: Some(etag),
        };
        assert_eq!(
            vector_retirement_cursor_reference_bytes(&reference).unwrap(),
            reference.object_key.capacity() + reference.content_sha256.capacity() + reference.etag.as_ref().unwrap().capacity()
        );
        reference.object_key = "k".repeat(4096);
        reference.etag = Some("e".repeat(4096));
        assert!(vector_retirement_cursor_reference_bytes(&reference).is_ok());
        reference.object_key.push('k');
        assert!(matches!(
            vector_retirement_cursor_reference_bytes(&reference),
            Err(TableCatalogStoreError::Invalid(_))
        ));
        reference.object_key.pop();
        reference.etag.as_mut().unwrap().push('e');
        assert!(matches!(
            vector_retirement_cursor_reference_bytes(&reference),
            Err(TableCatalogStoreError::Invalid(_))
        ));
    }

    #[tokio::test]
    async fn vector_discovery_cursor_reserves_retirement_continuation_memory() {
        let mut fixture = crate::tests::prepared_commit::prepared_v3_fixture().await;
        fixture.entry.version = 4;
        let tip = CatalogMetadataRefRecordV1::from(&fixture.initial);
        fixture.entry.vector_maintenance_binding = Some(
            serde_json::from_value(serde_json::json!({
                "version": 1, "retirement_count": 1, "retirement_tip": tip,
            }))
            .unwrap(),
        );
        let namespace = Namespace::parse("indexes").unwrap();
        let name = CatalogName::parse(fixture.entry.table.clone()).unwrap();
        let path = fixture
            .store
            .paths
            .table_entry_path(fixture.bucket.storage_bucket_id().as_str(), &namespace, &name);
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &path, serde_json::to_vec(&fixture.entry).unwrap())
            .await;
        let resource = CatalogHead::from_vector_entry(&fixture.entry)
            .unwrap()
            .resource_identity()
            .clone();
        let budget = VectorMaintenanceDiscoveryBudget::new(
            CancellationToken::new(),
            Instant::now() + StdDuration::from_secs(30),
            NonZeroUsize::new(3).unwrap(),
        );
        let (items, continuation) = fixture
            .store
            .list_vector_retirement_authorities(
                &resource,
                &namespace,
                &name,
                None,
                std::num::NonZeroU16::new(1).unwrap(),
                &budget,
            )
            .await
            .unwrap()
            .into_parts();
        assert!(items.is_empty());
        assert_eq!(budget.remaining_calls(), 0);
        let continuation = continuation.expect("budget exhaustion must preserve the exact next authority");
        assert!(continuation.next().is_some());
        let mut cursor = VectorMaintenanceDiscoveryCursor {
            active_buckets: vec![VectorMaintenanceActiveBucketCursor {
                bucket: fixture.bucket.clone(),
                resources: None,
                jobs: None,
                retirements: None,
                current_resource: None,
                resource_stage: VectorMaintenanceResourceStage::Retirements,
                has_succeeded_intent_recovery: false,
            }],
            ..Default::default()
        };
        let before = vector_discovery_cursor_bytes(&cursor).unwrap();
        cursor.active_buckets[0].retirements = Some(continuation);
        let after = vector_discovery_cursor_bytes(&cursor).unwrap();
        assert!(before < VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES);
        assert!(after > VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES);
        let config = VectorMaintenanceRuntimeConfig::default();
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let _other_work = budgets
            .try_reserve_memory(config.memory_bytes.get() - VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES)
            .unwrap();
        assert!(budgets.try_reserve_memory(before).is_ok());
        assert!(budgets.try_reserve_memory(after).is_err());
    }

    #[tokio::test]
    async fn vector_scheduler_uses_stable_catalog_job_ids_and_preserves_terminal_state() {
        let mut fixture = crate::tests::prepared_commit::prepared_v3_fixture().await;
        fixture.entry.version = 4;
        fixture.entry.vector_maintenance_binding = Some(VectorMaintenanceBindingV1::empty());
        let namespace = Namespace::parse("indexes").unwrap();
        let name = CatalogName::parse(fixture.entry.table.clone()).unwrap();
        let path = fixture
            .store
            .paths
            .table_entry_path(fixture.bucket.storage_bucket_id().as_str(), &namespace, &name);
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &path, serde_json::to_vec(&fixture.entry).unwrap())
            .await;
        let identity = CatalogHead::from_vector_entry(&fixture.entry)
            .unwrap()
            .resource_identity()
            .clone();
        let resource = VectorMaintenanceResourceV1::try_new(&identity, &namespace, &name).unwrap();
        let observed = fixture
            .store
            .read_vector_maintenance_resource(&identity, &namespace, &name)
            .await
            .unwrap();
        let spec = VectorMaintenanceSemanticSpec::try_new(
            resource.clone(),
            VectorMaintenanceKind::AnnBuild,
            VectorMaintenanceOrigin::Periodic,
            VectorMaintenanceInputV1::try_new(observed.head().cloned(), None, None).unwrap(),
            execution_identity(),
            None,
            VectorMaintenancePolicyV1::default(),
        )
        .unwrap();
        let mut scheduler = VectorMaintenanceScheduler::new(
            enabled_config(),
            fixture.backend.clone(),
            Arc::new(ControlledSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
        .unwrap();
        let budget = VectorMaintenanceDiscoveryBudget::new(
            CancellationToken::new(),
            Instant::now() + StdDuration::from_secs(30),
            NonZeroUsize::new(64).unwrap(),
        );
        let (job_id, _) = vector_maintenance_job_ids(&spec).unwrap();
        let target = scheduler
            .prepare_target(VectorMaintenanceTarget::NewJob(Box::new(spec.clone())), &budget)
            .await
            .unwrap()
            .expect("prepare the durable job");

        // Interrupt the resource snapshot while it waits for the GC read lock.
        // The same job must remain available for the subsequent claim.
        let gc = fixture
            .store
            .paths
            .vector_gc_lock_path(identity.storage_bucket_id(), identity.table_id().as_str());
        let guard = fixture.backend.acquire_write_lock(RUSTFS_META_BUCKET, &gc).await.unwrap();
        let reads = fixture.backend.read_lock_acquisition_count(RUSTFS_META_BUCKET, &gc).await;
        let shutdown = CancellationToken::new();
        assert!(scheduler.queue.push(target).expect("queue the job"));
        assert_eq!(scheduler.start_ready(&shutdown).await.expect("dispatch the job"), 1);
        let timeout = StdDuration::from_secs(1);
        tokio::time::timeout(timeout, async {
            while fixture.backend.read_lock_acquisition_count(RUSTFS_META_BUCKET, &gc).await == reads {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the worker must request the GC read lock before claiming");
        shutdown.cancel();
        let report = tokio::time::timeout(timeout, scheduler.drain())
            .await
            .expect("drain the blocked read");
        assert_eq!((report.failed, report.retry_pending, report.completed), (0, 1, 0));
        assert!(!scheduler.has_failure());
        drop(guard);

        let target = scheduler
            .prepare_target(VectorMaintenanceTarget::NewJob(Box::new(spec.clone())), &budget)
            .await
            .unwrap()
            .expect("rediscover the same job");
        let job_path = fixture.store.paths.vector_maintenance_job_path(&identity, job_id).unwrap();
        let pause = fixture.backend.pause_next_read(RUSTFS_META_BUCKET, &job_path).await;
        let shutdown = CancellationToken::new();
        assert!(scheduler.queue.push(target).expect("queue the job again"));
        assert_eq!(scheduler.start_ready(&shutdown).await.expect("dispatch the job"), 1);
        tokio::time::timeout(timeout, pause.wait_started())
            .await
            .expect("worker started reading the job");
        shutdown.cancel();
        let report = tokio::time::timeout(timeout, scheduler.drain())
            .await
            .expect("drain the blocked job read");
        assert_eq!((report.failed, report.retry_pending), (0, 1));
        assert!(!scheduler.has_failure());
        assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &job_path).await, 1);
        let original = fixture
            .store
            .read_vector_maintenance_job(&identity, job_id)
            .await
            .unwrap()
            .unwrap();
        let observed = fixture
            .store
            .read_vector_maintenance_resource(&identity, &namespace, &name)
            .await
            .unwrap();
        let claimed = fixture
            .store
            .claim_vector_maintenance_job(
                &identity,
                job_id,
                VectorMaintenanceClaimCondition::from_snapshot(&original, observed),
                VectorMaintenanceWorker::try_new("terminal-fixture".into(), Uuid::new_v4(), execution_identity()).unwrap(),
                Uuid::new_v4(),
            )
            .await
            .unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(work) = claimed else {
            panic!("fixture claim was not acquired");
        };
        let mut terminal = work.snapshot().job().clone();
        terminal.state = VectorMaintenanceJobState::ManualReview;
        terminal.failure = Some(VectorMaintenanceFailureCode::UnknownOutcome);
        terminal.finished_at = Some(maintenance_now());
        fixture
            .backend
            .seed_object(RUSTFS_META_BUCKET, &job_path, encode_vector_maintenance_record(&terminal).unwrap())
            .await;
        assert!(
            scheduler
                .prepare_target(VectorMaintenanceTarget::NewJob(Box::new(spec)), &budget)
                .await
                .unwrap()
                .is_none()
        );
        let after = fixture
            .store
            .read_vector_maintenance_job(&identity, job_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.job().state(), &VectorMaintenanceJobState::ManualReview);
        assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &job_path).await, 2);
    }

    #[cfg(unix)]
    #[test]
    #[serial_test::serial]
    fn vector_scheduler_enrolls_then_drains_real_dispatch_owner() {
        crate::tests::prepared_commit::run_native_vector_delete_test("vector-maintenance-owned-dispatch", || async {
            use std::sync::Mutex;
            use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
            struct AdmissionSource(Arc<AtomicBool>);
            #[async_trait::async_trait]
            impl VectorMaintenanceSource for AdmissionSource {
                async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                    if !self.0.load(Ordering::SeqCst) {
                        return Err(TableCatalogStoreError::Unavailable("selected identity was revoked".into()));
                    }
                    Ok(())
                }
                async fn authorize_preparation(
                    &self,
                    identity: &VectorMaintenanceExecutionIdentityV1,
                    resource: &VectorMaintenanceResourceV1,
                ) -> TableCatalogStoreResult<()> {
                    ControlledSource.authorize_preparation(identity, resource).await
                }
                async fn next_targets(
                    &self,
                    cursor: Option<&VectorMaintenanceDiscoveryCursor>,
                    limit: NonZeroUsize,
                    budget: &VectorMaintenanceDiscoveryBudget,
                ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                    ControlledSource.next_targets(cursor, limit, budget).await
                }
            }
            struct HeldExecutor {
                observed: VectorMaintenanceResourceSnapshot,
                entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
                release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
                calls: AtomicUsize,
                recoveries: AtomicUsize,
                recovery_preparations: AtomicUsize,
                recovery_fails: AtomicBool,
                revoke_identity: AtomicBool,
                admission_valid: Arc<AtomicBool>,
            }
            #[async_trait::async_trait]
            impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for HeldExecutor {
                async fn recover_native(
                    &self,
                    store: Arc<ObjectTableCatalogStore<B>>,
                    work: VectorMaintenanceWork,
                    control: VectorMaintenanceControl,
                ) -> Result<(), VectorMaintenanceExecutionError> {
                    assert!(control.dispatch_guard().is_err());
                    self.recoveries.fetch_add(1, Ordering::SeqCst);
                    let guard = Arc::new(store.begin_vector_maintenance_dispatch(work.lease()).await?);
                    let lifecycle = Arc::downgrade(&guard.lifecycle_owner());
                    let dispatch = Arc::downgrade(&guard.dispatch_owner());
                    let scoped_control = control.with_dispatch(guard.clone());
                    let record = work.snapshot().job().resource();
                    let bucket = record.bucket().to_handle()?;
                    let namespace = Namespace::parse(record.namespace()).unwrap();
                    let name = CatalogName::parse(record.name().clone()).unwrap();
                    let proof = store
                        .begin_vector_operation_with_lifecycle(&bucket, &namespace, &name, guard.lifecycle_owner())
                        .await?;
                    store.read_vector_maintenance_resource_with_guard(&proof).await?;
                    drop(proof);
                    let current = store.read_vector_maintenance_job_with_guard(&guard).await?;
                    store
                        .heartbeat_vector_maintenance_job(&guard, *current.job().revision())
                        .await?;
                    drop(scoped_control);
                    drop(guard);
                    assert!(lifecycle.upgrade().is_none());
                    assert!(dispatch.upgrade().is_none());

                    // These actual writers also exclude independently allocated outer owners.
                    let lifecycle_writer = tokio::time::timeout(
                        StdDuration::from_secs(5),
                        store.backend.acquire_write_lock(
                            bucket.storage_bucket_id().as_str(),
                            crate::storage_api::table::test_support::BUCKET_LIFECYCLE_LOCK_OBJECT,
                        ),
                    )
                    .await
                    .expect("native recovery must have no outer lifecycle reader")?;
                    let dispatch_path = store
                        .paths
                        .vector_maintenance_dispatch_path(work.lease().resource(), work.lease().job_id())?;
                    let dispatch_writer = tokio::time::timeout(
                        StdDuration::from_secs(5),
                        store.backend.acquire_write_lock(store.catalog_bucket(), &dispatch_path),
                    )
                    .await
                    .expect("native recovery must have no outer dispatch reader")?;
                    let gc_path = store
                        .paths
                        .vector_gc_lock_path(bucket.storage_bucket_id().as_str(), work.lease().resource().table_id().as_str());
                    let gc_writer = tokio::time::timeout(
                        StdDuration::from_secs(5),
                        store.backend.acquire_write_lock(store.catalog_bucket(), &gc_path),
                    )
                    .await
                    .expect("native recovery must have no outer GC reader")?;
                    assert!(!lifecycle_writer.is_lock_lost());
                    assert!(!dispatch_writer.is_lock_lost());
                    assert!(!gc_writer.is_lock_lost());
                    drop(gc_writer);
                    drop(dispatch_writer);
                    drop(lifecycle_writer);
                    if self.recovery_fails.load(Ordering::SeqCst) {
                        return Err(TableCatalogStoreError::Unavailable("native recovery remains unresolved".into()).into());
                    }
                    if self.revoke_identity.load(Ordering::SeqCst) {
                        self.admission_valid.store(false, Ordering::SeqCst);
                    }
                    Ok(())
                }

                async fn execute(
                    &self,
                    _: Arc<ObjectTableCatalogStore<B>>,
                    _: VectorMaintenanceWork,
                    control: VectorMaintenanceControl,
                ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                    control.dispatch_guard()?.check_held()?;
                    self.calls.fetch_add(1, Ordering::SeqCst);
                    let entered = self.entered.lock().unwrap().take().unwrap();
                    let release = self.release.lock().unwrap().take().unwrap();
                    entered.send(()).unwrap();
                    release.await.unwrap();
                    control.dispatch_guard()?.check_held()?;
                    Ok(VectorMaintenanceExecutionOutcome::NoWork {
                        observed: Box::new(self.observed.clone()),
                        reason: VectorMaintenanceNoWorkReason::NoCandidates,
                    })
                }
                async fn prepare(
                    &self,
                    store: Arc<ObjectTableCatalogStore<B>>,
                    action: VectorMaintenancePreparationAction,
                    _: VectorMaintenanceControl,
                ) -> Result<(), VectorMaintenanceExecutionError> {
                    if let VectorMaintenancePreparationAction::PrepareRecovery {
                        resource,
                        kind,
                        expected_source,
                    } = &action
                    {
                        assert_eq!(kind, &VectorMaintenanceKind::CommitRecovery);
                        assert_eq!(expected_source.kind(), &VectorMaintenanceSourceKind::MaintenanceJob);
                        let object = store
                            .backend
                            .read_object(RUSTFS_META_BUCKET, &expected_source.reference().object_key)
                            .await?
                            .unwrap();
                        let job = decode_vector_maintenance_record::<VectorMaintenanceJobV1>(&object.data)?;
                        assert_eq!(job.resource(), resource);
                        assert_eq!(job.state(), &VectorMaintenanceJobState::RecoveryRequired);
                        self.recovery_preparations.fetch_add(1, Ordering::SeqCst);
                        return Ok(());
                    }
                    apply_preparation(store, action).await
                }
            }
            let (store, entry, _fixture_owner) = crate::tests::prepared_commit::native_vector_index_fixture().await;
            let identity = CatalogHead::from_vector_entry(&entry).unwrap().resource_identity().clone();
            let namespace = Namespace::parse("indexes").unwrap();
            let name = CatalogName::parse(entry.table.clone()).unwrap();
            let resource = VectorMaintenanceResourceV1::try_new(&identity, &namespace, &name).unwrap();
            let observed = store
                .read_vector_maintenance_resource(&identity, &namespace, &name)
                .await
                .unwrap();
            assert_eq!(observed.head().unwrap().entry_version(), &3);
            let config = enabled_config();
            let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
            execute_vector_maintenance_preparation(
                store.clone(),
                resource.clone(),
                VectorMaintenancePreparationKind::Current,
                CatalogMetadataRefRecordV1::from(observed.observed_object()),
                VectorMaintenanceExecutionContext {
                    identity: execution_identity(),
                    source: Arc::new(ControlledSource),
                    executor: Arc::new(NoExecution::default()),
                },
                VectorMaintenanceControl::new(CancellationToken::new(), Instant::now() + StdDuration::from_secs(900), budgets),
            )
            .await
            .unwrap();
            let observed = store
                .read_vector_maintenance_resource(&identity, &namespace, &name)
                .await
                .unwrap();
            assert_eq!(observed.head().unwrap().entry_version(), &4);
            let spec = VectorMaintenanceSemanticSpec::try_new(
                resource.clone(),
                VectorMaintenanceKind::AnnBuild,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(observed.head().cloned(), None, None).unwrap(),
                execution_identity(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap();
            let (job_id, _) = vector_maintenance_job_ids(&spec).unwrap();
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, resume) = tokio::sync::oneshot::channel();
            let admission_valid = Arc::new(AtomicBool::new(true));
            let source = Arc::new(AdmissionSource(admission_valid.clone()));
            let executor = Arc::new(HeldExecutor {
                observed,
                entered: Mutex::new(Some(entered)),
                release: Mutex::new(Some(resume)),
                calls: AtomicUsize::new(0),
                recoveries: AtomicUsize::new(0),
                recovery_preparations: AtomicUsize::new(0),
                recovery_fails: AtomicBool::new(false),
                revoke_identity: AtomicBool::new(false),
                admission_valid,
            });
            let mut scheduler = VectorMaintenanceScheduler::new(
                config,
                store.backend.clone(),
                source.clone(),
                executor.clone(),
                execution_identity(),
                None,
            )
            .unwrap();
            let observer = VectorMaintenanceCompletionObserver::new(|_| None);
            scheduler.install_completion_observer(observer.clone()).unwrap();
            let token = CancellationToken::new();
            let budget = VectorMaintenanceDiscoveryBudget::new(
                token.clone(),
                Instant::now() + StdDuration::from_secs(30),
                NonZeroUsize::new(64).unwrap(),
            );
            let target = scheduler
                .prepare_target(VectorMaintenanceTarget::NewJob(Box::new(spec)), &budget)
                .await
                .unwrap()
                .unwrap();
            scheduler.queue.push(target).unwrap();
            assert_eq!(scheduler.start_ready(&token).await.unwrap(), 1);
            tokio::time::timeout(StdDuration::from_secs(10), started)
                .await
                .unwrap()
                .unwrap();
            token.cancel();
            assert!(
                scheduler
                    .budgets
                    .try_admit(&identity, VectorMaintenanceLane::Control)
                    .is_err()
            );
            assert_eq!(scheduler.start_ready(&token).await.unwrap(), 0);
            executor.admission_valid.store(false, Ordering::SeqCst);
            assert!(scheduler.start_ready(&CancellationToken::new()).await.is_err());
            release.send(()).unwrap();
            let report = tokio::time::timeout(StdDuration::from_secs(30), scheduler.drain())
                .await
                .unwrap();
            assert_eq!(report.completed, 1);
            assert_eq!(report.failed, 0);
            assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
            assert_eq!(executor.recoveries.load(Ordering::SeqCst), 1);
            assert!(scheduler.budgets.try_admit(&identity, VectorMaintenanceLane::Control).is_ok());
            let finished = store.read_vector_maintenance_job(&identity, job_id).await.unwrap().unwrap();
            assert_eq!(finished.job().state(), &VectorMaintenanceJobState::Succeeded);
            executor.admission_valid.store(true, Ordering::SeqCst);
            assert!(
                scheduler
                    .prepare_target(
                        VectorMaintenanceTarget::ExistingJob {
                            resource: resource.clone(),
                            job_id
                        },
                        &VectorMaintenanceDiscoveryBudget::new(
                            CancellationToken::new(),
                            Instant::now() + StdDuration::from_secs(30),
                            NonZeroUsize::new(64).unwrap()
                        )
                    )
                    .await
                    .unwrap()
                    .is_none()
            );

            executor.recovery_fails.store(true, Ordering::SeqCst);
            let spec = VectorMaintenanceSemanticSpec::try_new(
                resource.clone(),
                VectorMaintenanceKind::Compaction,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(executor.observed.head().cloned(), None, None).unwrap(),
                execution_identity(),
                None,
                VectorMaintenancePolicyV1::default(),
            )
            .unwrap();
            let (failed_job_id, _) = vector_maintenance_job_ids(&spec).unwrap();
            let token = CancellationToken::new();
            let target = scheduler
                .prepare_target(
                    VectorMaintenanceTarget::NewJob(Box::new(spec)),
                    &VectorMaintenanceDiscoveryBudget::new(
                        token.clone(),
                        Instant::now() + StdDuration::from_secs(30),
                        NonZeroUsize::new(64).unwrap(),
                    ),
                )
                .await
                .unwrap()
                .unwrap();
            scheduler.queue.push(target).unwrap();
            assert_eq!(scheduler.start_ready(&token).await.unwrap(), 1);
            let report = tokio::time::timeout(StdDuration::from_secs(30), scheduler.drain())
                .await
                .unwrap();
            assert_eq!(report.failed, 1);
            assert_eq!(report.completed, 0);
            assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
            assert_eq!(executor.recoveries.load(Ordering::SeqCst), 2);
            let unresolved = store
                .read_vector_maintenance_job(&identity, failed_job_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(unresolved.job().state(), &VectorMaintenanceJobState::RecoveryRequired);
            let completion_history = observer.snapshot();
            assert!(!completion_history.overflow);
            assert_eq!(completion_history.next_sequence, 3);
            assert_eq!(completion_history.completions.len(), 2);
            let completion = &completion_history.completions[1];
            assert_eq!(completion.resource, resource);
            assert_eq!(completion.job_id, Some(failed_job_id));
            assert_eq!(completion.attempt, Some(*unresolved.job().attempt()));
            let failure = completion.error.as_ref().unwrap();
            assert!(matches!(failure.phase, fault_observation::VectorMaintenanceObservedPhase::NativeRecovery));
            assert!(matches!(
                failure.variant,
                fault_observation::VectorMaintenanceObservedErrorVariant::Catalog
            ));
            let durable = completion.durable_job.as_ref().unwrap();
            assert_eq!(durable.job_id, failed_job_id);
            assert_eq!(durable.attempt, *unresolved.job().attempt());
            assert_eq!(durable.revision, *unresolved.job().revision());
            assert_eq!(durable.state, VectorMaintenanceJobState::RecoveryRequired);
            assert_eq!(durable.failure, unresolved.job().failure);
            let prefix = serde_json::to_value(&completion_history.completions).unwrap();

            assert!(!scheduler.has_fatal_failure());
            let failed_path = store.paths.vector_maintenance_job_path(&identity, failed_job_id).unwrap();
            let failed_object = store
                .backend
                .read_object(RUSTFS_META_BUCKET, &failed_path)
                .await
                .unwrap()
                .unwrap();
            let failed_reference =
                CatalogMetadataRef::from_read(CatalogObjectKey::try_new(failed_path).unwrap(), &failed_object).unwrap();
            let recovery = scheduler
                .prepare_target(
                    VectorMaintenanceTarget::PrepareRecovery {
                        resource: resource.clone(),
                        kind: VectorMaintenanceKind::CommitRecovery,
                        expected_source: VectorMaintenanceSourceV1::try_new(
                            VectorMaintenanceSourceKind::MaintenanceJob,
                            (&failed_reference).into(),
                        )
                        .unwrap(),
                    },
                    &VectorMaintenanceDiscoveryBudget::new(
                        CancellationToken::new(),
                        Instant::now() + StdDuration::from_secs(30),
                        NonZeroUsize::new(64).unwrap(),
                    ),
                )
                .await
                .unwrap()
                .unwrap();
            scheduler.queue.push(recovery).unwrap();
            assert_eq!(scheduler.start_ready(&CancellationToken::new()).await.unwrap(), 1);
            assert_eq!(scheduler.drain().await.completed, 1);
            assert_eq!(executor.recovery_preparations.load(Ordering::SeqCst), 1);
            let later = observer.snapshot();
            assert!(!later.overflow);
            assert_eq!(later.next_sequence, 4);
            assert_eq!(serde_json::to_value(&later.completions[..2]).unwrap(), prefix);
            assert!(scheduler.has_failure());

            assert!(scheduler.has_failure());

            executor.recovery_fails.store(false, Ordering::SeqCst);
            executor.revoke_identity.store(true, Ordering::SeqCst);
            let spec = VectorMaintenanceSemanticSpec::try_new(
                resource.clone(),
                VectorMaintenanceKind::AnnBuild,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(executor.observed.head().cloned(), None, None).unwrap(),
                execution_identity(),
                None,
                VectorMaintenancePolicyV1::try_new(900, 60, 2, 5, 300).unwrap(),
            )
            .unwrap();
            let (revoked_job_id, _) = vector_maintenance_job_ids(&spec).unwrap();
            store
                .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(spec).unwrap())
                .await
                .unwrap();
            let result = execute_vector_maintenance_job(
                store.clone(),
                resource,
                revoked_job_id,
                VectorMaintenanceWorker::try_new("identity-recheck".into(), Uuid::new_v4(), execution_identity()).unwrap(),
                VectorMaintenanceExecutionContext {
                    identity: execution_identity(),
                    source,
                    executor: executor.clone(),
                },
                VectorMaintenanceControl::new(
                    CancellationToken::new(),
                    Instant::now() + StdDuration::from_secs(900),
                    scheduler.budgets.clone(),
                ),
            )
            .await;
            assert!(matches!(
                result,
                Err(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::Unavailable(_)))
            ));
            assert_eq!(executor.calls.load(Ordering::SeqCst), 1);
            assert_eq!(executor.recoveries.load(Ordering::SeqCst), 3);
            let revoked = store
                .read_vector_maintenance_job(&identity, revoked_job_id)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(revoked.job().state(), &VectorMaintenanceJobState::Running);
            executor.admission_valid.store(true, Ordering::SeqCst);
            let shutdown = CancellationToken::new();
            shutdown.cancel();
            let mut runtime = CatalogBackgroundTask::start_fallible(&shutdown, move |cancellation| {
                super::super::periodic_runtime::run_vector(
                    scheduler,
                    crate::storage_api::startup::services::ServerContextSlot::new(),
                    StdDuration::from_secs(300),
                    StdDuration::from_secs(30),
                    cancellation,
                )
            });
            let CatalogBackgroundTaskError::Worker(error) = runtime.join_result().await.unwrap().unwrap_err() else {
                panic!("expected retained task failure")
            };
            let retained = error.downcast_ref::<VectorMaintenanceRuntimeFailure>().unwrap();
            assert!(retained.fatal_failure.is_none());
            assert!(matches!(
                retained.task_failure.as_ref(),
                Some(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::Unavailable(_)))
            ));
        });
    }

    fn resource(id: uuid::Uuid) -> VectorMaintenanceResourceV1 {
        let bucket = VectorBucketBindingV1 {
            version: 1,
            storage_bucket_id: "vectors-storage".into(),
            bucket_incarnation: uuid::Uuid::from_u128(1),
            account_namespace_id: String::new(),
            region: "us-east-1".into(),
            public_name: "vectors-public".into(),
        }
        .to_handle()
        .unwrap();
        let identity =
            CatalogResourceIdentity::try_new(bucket, ManagedTableId::try_new(id.to_string()).unwrap(), CatalogFormat::Lance)
                .unwrap();
        VectorMaintenanceResourceV1::try_new(
            &identity,
            &Namespace::parse("indexes").unwrap(),
            &CatalogName::parse("index-name").unwrap(),
        )
        .unwrap()
    }

    fn job(id: u128, kind: VectorMaintenanceKind) -> VectorMaintenanceQueuedTarget {
        VectorMaintenanceQueuedTarget::new(
            resource(uuid::Uuid::from_u128(id)),
            VectorMaintenanceQueuedAction::Job {
                job_id: uuid::Uuid::from_u128(id),
                kind,
                not_before: None,
            },
        )
    }

    fn text_scheduler(
        requests: Arc<VectorTextBuildRequests>,
        queue_capacity: usize,
    ) -> TableCatalogStoreResult<VectorMaintenanceScheduler<crate::test_support::TestCatalogObjectBackend>> {
        VectorMaintenanceScheduler::new(
            VectorMaintenanceRuntimeConfig {
                enabled: false,
                queue_capacity: NonZeroUsize::new(queue_capacity).unwrap(),
                text_build_requests: Some(requests),
                ..enabled_config()
            },
            crate::test_support::TestCatalogObjectBackend::default(),
            Arc::new(ControlledSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
    }

    #[test]
    fn vector_text_build_requests_share_queue_limits_and_rotate_across_indexes() {
        let requests = Arc::new(VectorTextBuildRequests::default());
        let scheduler = || text_scheduler(requests.clone(), 4);
        let first = resource(Uuid::from_u128(1));
        let second = resource(Uuid::from_u128(2));
        let third = resource(Uuid::from_u128(3));
        let id = Uuid::from_u128(4);
        let worker = scheduler().unwrap();
        assert!(scheduler().is_err());
        requests.enqueue(first.clone(), (id, 0));
        requests.enqueue(first.clone(), (id, 0));
        requests.enqueue(second.clone(), (id, 0));
        requests.enqueue(third.clone(), (id, 0));
        assert_eq!(worker.queue.len(), 2);
        let next = || {
            worker
                .queue
                .slots
                .lock()
                .pop_ready(VectorMaintenanceLane::Compute, OffsetDateTime::now_utc())
                .unwrap()
                .target
        };
        assert_eq!(next().resource, first);
        requests.enqueue(first.clone(), (id, 1));
        assert_eq!(next().resource, second);
        let continuation = next();
        assert_eq!(continuation.resource, first);
        assert!(matches!(continuation.action, VectorMaintenanceQueuedAction::TextBuild((build, 1)) if build == id));
        assert_eq!(worker.queue.len(), 0);
        drop(worker);
        assert!(requests.queue.lock().upgrade().is_none());
        let restarted = scheduler().unwrap();
        requests.enqueue(third, (id, 0));
        assert_eq!(restarted.queue.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn vector_full_text_queue_wakes_waiting_work_after_admission_recovers() {
        let requests = Arc::new(VectorTextBuildRequests::default());
        let mut scheduler = text_scheduler(requests.clone(), 2).unwrap();
        let token = CancellationToken::new();
        let first = resource(Uuid::from_u128(1));
        let second = resource(Uuid::from_u128(2));
        // Hold the only compute permit without a worker whose completion could wake the scheduler.
        let busy = scheduler
            .budgets
            .try_admit(&second.identity().unwrap(), VectorMaintenanceLane::Compute)
            .unwrap();
        requests.enqueue(first.clone(), (Uuid::from_u128(3), 0));
        assert!(requests.ready.notified().now_or_never().is_some());
        assert_eq!(scheduler.start_ready(&token).await.unwrap(), 0);
        assert_eq!(scheduler.queue.len(), 1);
        assert_eq!(scheduler.next_retry_delay(), Some(scheduler.config.retry_initial_backoff));
        drop(busy);

        requests.enqueue(second, (Uuid::from_u128(4), 0));
        assert!(requests.ready.notified().now_or_never().is_some(), "a full queue must wake waiting work");
        let (waiting, _permit) = scheduler
            .queue
            .try_admit(VectorMaintenanceLane::Compute, &mut Vec::new())
            .unwrap()
            .expect("the original build should be ready immediately");
        assert_eq!(waiting.target.resource, first);
        assert_eq!(scheduler.queue.len(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn vector_text_build_retries_node_admission_while_control_work_is_running() {
        use rustfs_concurrency::adaptive::{FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure};
        use std::num::NonZeroU16;

        // Let the shared node admit two tasks under steady load.
        let node = NodeAdmission::new(NonZeroU16::new(2).expect("two node slots"));
        let mut controller = FeedbackController::new();
        let sample = Some(FeedbackObservation {
            generation: 1,
            max_concurrency: 2,
            pressure: ResourcePressure::Stable,
            completed_units: None,
        });
        for _ in 0..12 {
            if node.update(&mut controller, sample).limit == 2 {
                break;
            }
            node.try_acquire().expect("admit background work").complete();
            tokio::time::advance(StdDuration::from_secs(1)).await;
        }
        assert_eq!(node.snapshot().limit, 2);

        let fixture = crate::tests::prepared_commit::prepared_v3_fixture().await;
        let entry = VectorCatalogEntry::from_entry(fixture.entry).expect("load active Vector index");
        let requests = Arc::new(VectorTextBuildRequests::default());
        let mut scheduler = VectorMaintenanceScheduler::new(
            VectorMaintenanceRuntimeConfig {
                text_build_requests: Some(requests.clone()),
                ..enabled_config()
            },
            fixture.backend,
            Arc::new(ControlledSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            Some(node.clone()),
        )
        .expect("create shared-node scheduler");
        let other = resource(Uuid::from_u128(1)).identity().expect("unrelated index");
        let control = scheduler
            .budgets
            .try_admit(&other, VectorMaintenanceLane::Control)
            .expect("admit control work");
        let (release, wait) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            wait.await.expect("release control work");
            control.complete();
            Ok(VectorMaintenanceWorkerResult::Prepared)
        });
        scheduler.in_flight.push(task.into());
        let external = node.try_acquire().expect("occupy the second node slot");

        let token = CancellationToken::new();
        requests.submit(&entry, (Uuid::from_u128(2), 0));
        assert!(requests.ready.notified().now_or_never().is_some());
        assert_eq!(scheduler.start_ready(&token).await.expect("try while node is full"), 0);
        assert_eq!(scheduler.queue.len(), 1);
        let backoff = scheduler.config.retry_initial_backoff;
        assert_eq!(scheduler.next_retry_delay(), Some(backoff));

        // External completion releases capacity without waking the Vector scheduler.
        external.complete();
        for _ in 0..backoff.as_secs() {
            tokio::time::advance(StdDuration::from_secs(1)).await;
            node.update(&mut controller, sample);
        }
        assert_eq!(scheduler.next_retry_delay(), Some(StdDuration::ZERO));
        assert!(scheduler.has_in_flight());
        assert_eq!(scheduler.start_ready(&token).await.expect("retry queued build"), 1);
        assert_eq!(scheduler.next_retry_delay(), None);
        assert_eq!(scheduler.queue.len(), 0);
        release.send(()).expect("finish control work");
        assert_eq!(scheduler.drain().await.failed, 0);
    }

    #[test]
    fn vector_full_text_queue_keeps_the_latest_checkpoint_for_each_build() {
        let requests = Arc::new(VectorTextBuildRequests::default());
        let scheduler = text_scheduler(requests.clone(), 4).expect("create text scheduler");
        let index = resource(Uuid::from_u128(1));
        let build = Uuid::from_u128(2);
        let other = Uuid::from_u128(3);
        let discovered = |id, completed| {
            VectorMaintenanceQueuedTarget::new(index.clone(), VectorMaintenanceQueuedAction::TextBuild((id, completed)))
        };

        // Discovery can observe the old checkpoint while its worker is publishing the next one.
        assert!(
            scheduler
                .queue
                .push(discovered(build, 0))
                .expect("queue discovered checkpoint")
        );
        assert!(scheduler.queue.push(discovered(other, 0)).expect("fill the compute lane"));
        let retry = || {
            VectorMaintenanceQueuedTarget::new(
                index.clone(),
                VectorMaintenanceQueuedAction::TextRetry((build, 0), OffsetDateTime::now_utc() + time::Duration::minutes(5)),
            )
        };
        assert!(!scheduler.queue.push(retry()).expect("delay the queued checkpoint"));
        requests.enqueue(index.clone(), (build, 1));
        assert!(
            !scheduler
                .queue
                .push(retry())
                .expect("ignore a late retry for the previous checkpoint")
        );
        assert!(!scheduler.queue.push(discovered(build, 0)).expect("ignore stale discovery"));
        assert!(!scheduler.queue.push(discovered(build, 1)).expect("ignore duplicate progress"));
        let mut queue = scheduler.queue.slots.lock();
        let mut next = || {
            queue
                .pop_ready(VectorMaintenanceLane::Compute, OffsetDateTime::now_utc())
                .expect("pop queued checkpoint")
                .target
                .action
        };
        assert!(matches!(next(), VectorMaintenanceQueuedAction::TextBuild((id, 1)) if id == build));
        assert!(matches!(next(), VectorMaintenanceQueuedAction::TextBuild((id, 0)) if id == other));
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn busy_preferred_compute_preserves_rotation_and_lane_bytes() {
        let config = VectorMaintenanceRuntimeConfig::default();
        let budgets = VectorMaintenanceBudgets::new(&config, None).expect("budgets");
        let queue = SharedVectorMaintenanceQueue {
            slots: parking_lot::Mutex::new(VectorMaintenanceQueue::new(&config, budgets.clone()).expect("queue")),
        };
        let preferred = job(1, VectorMaintenanceKind::AnnBuild);
        let identity = preferred.resource.identity().expect("identity");
        let busy = budgets
            .try_admit(&identity, VectorMaintenanceLane::Control)
            .expect("hold resource");
        // Put compaction first so the preferred kind must win over insertion order.
        assert!(
            queue
                .push(job(2, VectorMaintenanceKind::Compaction))
                .expect("enqueue compaction")
        );
        assert!(queue.push(preferred).expect("enqueue ANN build"));
        let bytes = queue.slots.lock().compute_bytes;
        let lane = VectorMaintenanceLane::Compute;
        let mut unavailable = Vec::new();
        assert!(queue.try_admit(lane, &mut unavailable).expect("busy").is_none());
        {
            let slots = queue.slots.lock();
            assert_eq!(slots.next_compute, VectorMaintenanceKind::AnnBuild);
            assert_eq!(slots.compute_bytes, bytes);
            assert_eq!(slots.compute.len(), 2);
        }

        let (other, permit) = queue
            .try_admit(lane, &mut unavailable)
            .expect("admission")
            .expect("ready compaction");
        assert_eq!(other.target.kind(), Some(VectorMaintenanceKind::Compaction));
        {
            let slots = queue.slots.lock();
            assert_eq!(slots.next_compute, VectorMaintenanceKind::TextBuild);
            assert_eq!(slots.compute_bytes, bytes - other.bytes);
        }
        drop(permit);
        drop(busy);
        let (build, _permit) = queue
            .try_admit(lane, &mut Vec::new())
            .expect("admission")
            .expect("unblocked build");
        assert_eq!(build.target.kind(), Some(VectorMaintenanceKind::AnnBuild));
        let slots = queue.slots.lock();
        assert_eq!(slots.compute_bytes, slots.base_bytes);
    }

    #[test]
    fn busy_resource_preserves_history_before_orphan_gc() {
        let config = VectorMaintenanceRuntimeConfig::default();
        let budgets = VectorMaintenanceBudgets::new(&config, None).expect("budgets");
        let queue = SharedVectorMaintenanceQueue {
            slots: parking_lot::Mutex::new(VectorMaintenanceQueue::new(&config, budgets.clone()).expect("queue")),
        };
        let lane = VectorMaintenanceLane::Control;
        let history = job(1, VectorMaintenanceKind::HistoryGc);
        let identity = history.resource.identity().expect("identity");
        let mut orphan = job(2, VectorMaintenanceKind::OrphanGc);
        orphan.resource = history.resource.clone();
        let busy = budgets
            .try_admit(&identity, VectorMaintenanceLane::Compute)
            .expect("hold resource");
        for target in [history, orphan, job(3, VectorMaintenanceKind::HistoryGc)] {
            assert!(queue.push(target).expect("enqueue"));
        }

        let mut unavailable = Vec::new();
        assert!(queue.try_admit(lane, &mut unavailable).expect("busy").is_none());
        assert_eq!(queue.len(), 3);
        let (other, permit) = queue
            .try_admit(lane, &mut unavailable)
            .expect("admission")
            .expect("independent work");
        assert_eq!(other.target.resource, resource(uuid::Uuid::from_u128(3)));
        drop(permit);
        drop(busy);

        for kind in [VectorMaintenanceKind::HistoryGc, VectorMaintenanceKind::OrphanGc] {
            let (slot, _permit) = queue
                .try_admit(lane, &mut Vec::new())
                .expect("admission")
                .expect("queued work");
            assert_eq!(slot.target.kind(), Some(kind));
        }
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn vector_queue_enforces_count_and_deduplicates_complete_identity() {
        let config = VectorMaintenanceRuntimeConfig {
            queue_capacity: NonZeroUsize::new(4).unwrap(),
            ..Default::default()
        };
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let mut queue = VectorMaintenanceQueue::new(&config, budgets).unwrap();
        assert!(queue.push(job(1, VectorMaintenanceKind::AnnBuild)).unwrap());
        assert!(!queue.push(job(1, VectorMaintenanceKind::AnnBuild)).unwrap());
        assert!(queue.push(job(2, VectorMaintenanceKind::Compaction)).unwrap());
        assert!(queue.push(job(3, VectorMaintenanceKind::AnnBuild)).is_err());
        assert!(queue.push(job(4, VectorMaintenanceKind::CommitRecovery)).unwrap());
        assert!(queue.push(job(5, VectorMaintenanceKind::HistoryGc)).unwrap());
        assert_eq!(queue.len(), 4);
    }

    #[test]
    fn vector_queue_counts_string_capacity_and_releases_reservation() {
        let config = VectorMaintenanceRuntimeConfig {
            queue_bytes: NonZeroUsize::new(65_536).unwrap(),
            ..Default::default()
        };
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let mut queue = VectorMaintenanceQueue::new(&config, budgets).unwrap();
        let mut target = job(1, VectorMaintenanceKind::CommitRecovery);
        if let VectorMaintenanceQueuedAction::Job { .. } = target.action {
            let expected = CatalogMetadataRefRecordV1 {
                object_key: String::with_capacity(40_000),
                content_length: 1,
                content_sha256: "00".repeat(32),
                body_revision: Some(uuid::Uuid::from_u128(3)),
                etag: None,
            };
            target.action = VectorMaintenanceQueuedAction::Preparation {
                kind: VectorMaintenancePreparationKind::Current,
                expected,
            };
        }
        assert!(matches!(queue.push(target), Err(VectorMaintenanceBudgetError::Exceeded { .. })));
        assert_eq!(queue.len(), 0);
        assert!(queue.push(job(2, VectorMaintenanceKind::CommitRecovery)).unwrap());
        let slot = queue
            .pop_ready(VectorMaintenanceLane::Control, OffsetDateTime::now_utc())
            .unwrap();
        assert_eq!(queue.len(), 0);
        drop(slot);
        assert!(queue.push(job(2, VectorMaintenanceKind::CommitRecovery)).unwrap());
    }

    #[test]
    fn vector_queue_prioritizes_recovery_and_alternates_compute() {
        let config = VectorMaintenanceRuntimeConfig::default();
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let mut queue = VectorMaintenanceQueue::new(&config, budgets).unwrap();
        for (id, kind) in [
            (1, VectorMaintenanceKind::AnnBuild),
            (2, VectorMaintenanceKind::AnnBuild),
            (3, VectorMaintenanceKind::Compaction),
            (4, VectorMaintenanceKind::HistoryGc),
            (5, VectorMaintenanceKind::DeleteRecovery),
        ] {
            queue.push(job(id, kind)).unwrap();
        }
        let now = OffsetDateTime::now_utc();
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Compute, now).unwrap().target.kind(),
            Some(VectorMaintenanceKind::AnnBuild)
        );
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Compute, now).unwrap().target.kind(),
            Some(VectorMaintenanceKind::Compaction)
        );
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Control, now).unwrap().target.kind(),
            Some(VectorMaintenanceKind::DeleteRecovery)
        );
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Control, now).unwrap().target.kind(),
            Some(VectorMaintenanceKind::HistoryGc)
        );
    }

    fn text_build_spec(entry: &VectorCatalogEntry) -> VectorMaintenanceJobSpec {
        let head = entry.head();
        let spec = VectorMaintenanceSemanticSpec::try_new(
            VectorMaintenanceResourceV1::try_new(head.resource_identity(), head.namespace(), head.name()).unwrap(),
            VectorMaintenanceKind::TextBuild,
            VectorMaintenanceOrigin::MetadataUpdate,
            VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(entry).unwrap()), None, None).unwrap(),
            execution_identity(),
            None,
            enabled_config().job_policy().unwrap(),
        )
        .unwrap();
        VectorMaintenanceJobSpec::from_semantic(spec).unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn vector_text_build_shutdown_does_not_reread_an_unclaimed_job() {
        let fixture = crate::tests::prepared_commit::prepared_v3_fixture().await;
        let entry = VectorCatalogEntry::from_entry(fixture.entry).unwrap();
        let head = entry.head();
        let identity = head.resource_identity();
        let spec = text_build_spec(&entry);
        let job_path = fixture
            .store
            .paths
            .vector_maintenance_job_path(identity, spec.job_id())
            .unwrap();
        let table_path = fixture
            .store
            .paths
            .table_entry_path(identity.storage_bucket_id(), head.namespace(), head.name());
        let mut scheduler = VectorMaintenanceScheduler::new(
            enabled_config(),
            fixture.backend.clone(),
            Arc::new(ControlledSource),
            Arc::new(NoExecution::default()),
            execution_identity(),
            None,
        )
        .unwrap();
        let target = VectorMaintenanceQueuedTarget::new(
            spec.resource().clone(),
            VectorMaintenanceQueuedAction::TextBuild((Uuid::from_u128(1), 0)),
        );
        assert!(scheduler.queue.push(target).unwrap());
        let shutdown = CancellationToken::new();
        let create = fixture.backend.pause_next_put(RUSTFS_META_BUCKET, &job_path).await;
        assert_eq!(scheduler.start_ready(&shutdown).await.unwrap(), 1);
        let timeout = StdDuration::from_secs(1);
        tokio::time::timeout(timeout, create.wait_started())
            .await
            .expect("job creation");
        // The next table read belongs to the worker's pre-claim resource check.
        let snapshot = fixture.backend.pause_next_read(RUSTFS_META_BUCKET, &table_path).await;
        create.release();
        tokio::time::timeout(timeout, snapshot.wait_started())
            .await
            .expect("pre-claim read");
        let reread = fixture.backend.pause_next_read(RUSTFS_META_BUCKET, &job_path).await;
        shutdown.cancel();
        let report = tokio::select! {
            () = reread.wait_started() => panic!("cancelled text build reread its unclaimed job"),
            result = tokio::time::timeout(timeout, scheduler.drain()) => result.expect("drain the cancelled text build"),
        };
        assert_eq!((report.failed, report.retry_pending, report.completed), (0, 1, 0));
        assert!(!scheduler.has_failure());
        assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &job_path).await, 1);
        reread.release();
        let queued = fixture
            .store
            .read_vector_maintenance_job(identity, spec.job_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(*queued.job().state(), VectorMaintenanceJobState::Queued);
        assert_eq!(*queued.job().attempt(), 0);
    }

    #[tokio::test]
    async fn vector_text_batch_timeout_requires_checkpoint_progress_or_a_persisted_deadline() {
        use rustfs_lock::LockError;

        let fixture = crate::tests::prepared_commit::prepared_v3_fixture().await;
        let entry = VectorCatalogEntry::from_entry(fixture.entry).unwrap();
        let head = entry.head();
        let identity = head.resource_identity();
        let spec = text_build_spec(&entry);
        let resource = spec.resource().clone();
        let policy = enabled_config().job_policy().unwrap();
        let job_id = spec.job_id();
        let job_path = fixture.store.paths.vector_maintenance_job_path(identity, job_id).unwrap();
        let lock = format!("{}text-build.lock", fixture.store.paths.vector_maintenance_prefix(identity).unwrap());
        let timeout = || LockError::timeout(lock.clone(), StdDuration::from_secs(5));
        let shutdown = CancellationToken::new();
        let run = async |checkpoint, error| {
            fixture
                .backend
                .fail_next_write_lock(
                    lock.clone(),
                    crate::store::catalog_lock_acquisition_error("acquire catalog table lock", error),
                )
                .await;
            execute_vector_text_build(
                fixture.store.clone(),
                resource.clone(),
                checkpoint,
                policy.clone(),
                VectorMaintenanceWorker::try_new("contender".into(), Uuid::new_v4(), execution_identity()).unwrap(),
                VectorMaintenanceExecutionContext {
                    identity: execution_identity(),
                    source: Arc::new(ControlledSource),
                    executor: Arc::new(NoExecution::default()),
                },
                VectorMaintenanceControl::new(
                    shutdown.clone(),
                    Instant::now() + StdDuration::from_secs(30),
                    VectorMaintenanceBudgets::new(&enabled_config(), None).unwrap(),
                ),
            )
            .await
        };
        let assert_timeout = |result| {
            assert!(matches!(
                result,
                Err(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::LockUnavailable { source, .. }))
                    if matches!(*source, LockError::Timeout { .. })
            ));
        };
        let checkpoint = (Uuid::from_u128(1), 0);
        assert_timeout(run(checkpoint, timeout()).await);
        assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &job_path).await, 0);
        let queued = fixture.store.create_vector_maintenance_job(spec).await.unwrap();
        assert_timeout(run(checkpoint, timeout()).await);

        let observed = fixture
            .store
            .read_vector_maintenance_resource(identity, head.namespace(), head.name())
            .await
            .unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(owner) = fixture
            .store
            .claim_vector_maintenance_job(
                identity,
                job_id,
                VectorMaintenanceClaimCondition::from_snapshot(&queued, observed),
                VectorMaintenanceWorker::try_new("owner".into(), Uuid::new_v4(), execution_identity()).unwrap(),
                Uuid::new_v4(),
            )
            .await
            .unwrap()
        else {
            panic!("the peer must own this exact text build");
        };
        let lease = owner.snapshot().job().lease().as_ref().unwrap();
        assert!(matches!(
            run(checkpoint, timeout()).await,
            Ok(VectorMaintenanceWorkerResult::TextRetry { checkpoint: pending, not_before, diagnostic: None, .. })
                if pending == checkpoint && not_before == vector_maintenance_timestamp(lease.expires_at()).unwrap()
        ));
        assert!(matches!(
            run((Uuid::from_u128(2), 0), timeout()).await,
            Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged))
        ));
        assert!(matches!(
            run(checkpoint, LockError::QuorumNotReached { required: 3, achieved: 1 }).await,
            Err(VectorMaintenanceExecutionError::Catalog(TableCatalogStoreError::LockUnavailable { source, .. }))
                if matches!(*source, LockError::QuorumNotReached { .. })
        ));
        fixture.backend.fail_next_read(RUSTFS_META_BUCKET, &job_path).await;
        assert_timeout(run(checkpoint, timeout()).await);
        let pause = fixture.backend.pause_next_read(RUSTFS_META_BUCKET, &job_path).await;
        let (result, ()) = tokio::time::timeout(StdDuration::from_secs(1), async {
            tokio::join!(run(checkpoint, timeout()), async {
                pause.wait_started().await;
                shutdown.cancel();
            })
        })
        .await
        .expect("shutdown interrupts the evidence read");
        assert_timeout(result);
        assert_eq!(fixture.backend.put_attempt_count(RUSTFS_META_BUCKET, &job_path).await, 2);
        let after = fixture
            .store
            .read_vector_maintenance_job(identity, job_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after.job(), owner.snapshot().job());
    }

    #[test]
    #[serial_test::serial]
    fn vector_text_retry_restores_the_persisted_deadline_after_restart() {
        use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};

        struct Unavailable;
        #[async_trait::async_trait]
        impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for Unavailable {
            async fn recover_native(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }
            async fn execute(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                Err(TableCatalogStoreError::Unavailable("text build unavailable".into()).into())
            }
            async fn prepare(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenancePreparationAction,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                panic!("unexpected preparation");
            }
        }

        run_native_vector_delete_test("vector-text-retry", || async {
            let (store, entry, _fixture) = native_vector_index_fixture().await;
            let entry = VectorCatalogEntry::from_entry(entry).unwrap();
            let head = entry.head();
            let identity = head.resource_identity();
            let resource = VectorMaintenanceResourceV1::try_new(identity, head.namespace(), head.name()).unwrap();
            let config = VectorMaintenanceRuntimeConfig {
                diagnostics: Some(Arc::new(VectorDiagnostics::default())),
                max_attempts: std::num::NonZeroU16::new(1).unwrap(),
                retry_initial_backoff: StdDuration::from_secs(300),
                ..enabled_config()
            };
            let spec = VectorMaintenanceSemanticSpec::try_new(
                resource.clone(),
                VectorMaintenanceKind::TextBuild,
                VectorMaintenanceOrigin::MetadataUpdate,
                VectorMaintenanceInputV1::try_new(Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()), None, None)
                    .unwrap(),
                execution_identity(),
                None,
                config.job_policy().unwrap(),
            )
            .unwrap();
            let (job_id, _) = vector_maintenance_job_ids(&spec).unwrap();
            let target = || {
                VectorMaintenanceQueuedTarget::new(
                    resource.clone(),
                    VectorMaintenanceQueuedAction::TextBuild((Uuid::from_u128(1), 0)),
                )
            };
            let token = CancellationToken::new();
            let scheduler = || {
                VectorMaintenanceScheduler::new(
                    config.clone(),
                    store.backend.clone(),
                    Arc::new(ControlledSource),
                    Arc::new(Unavailable),
                    execution_identity(),
                    None,
                )
                .unwrap()
            };
            let mut initial = scheduler();
            assert!(initial.push_test_target(target()).unwrap());
            assert_eq!(initial.start_ready(&token).await.unwrap(), 1);
            let report = initial.join_next().await.unwrap();
            assert_eq!((report.failed, report.retry_pending), (1, 1));
            let snapshot = initial.diagnostics().snapshot();
            assert_eq!(snapshot.maintenance.len(), 1);
            let attempt = &snapshot.maintenance[0];
            assert_eq!(attempt.outcome, VectorMaintenanceTaskOutcome::RetryScheduled);
            assert_eq!(attempt.failure_code, Some(VectorMaintenanceFailureCode::StorageUnavailable));
            assert!(initial.next_retry_delay().is_some());
            assert!(!initial.push_test_target(target()).unwrap());
            assert_eq!(initial.start_ready(&token).await.unwrap(), 0);
            drop(initial);

            let before = store.read_vector_maintenance_job(identity, job_id).await.unwrap().unwrap();
            assert_eq!(*before.job().state(), VectorMaintenanceJobState::RecoveryRequired);
            assert_eq!(
                before.job().next_retry_at().as_deref(),
                Some(maintenance_format_time(before.job().text_retry_at().unwrap()).as_str())
            );
            let mut reopened = scheduler();
            assert!(reopened.push_test_target(target()).unwrap());
            assert_eq!(reopened.start_ready(&token).await.unwrap(), 1);
            let report = reopened.join_next().await.unwrap();
            assert_eq!((report.failed, report.retry_pending), (0, 1));
            let snapshot = reopened.diagnostics().snapshot();
            assert_eq!(snapshot.maintenance.len(), 2);
            let deferred = &snapshot.maintenance[1];
            assert_eq!(deferred.outcome, VectorMaintenanceTaskOutcome::RetryScheduled);
            assert_eq!(deferred.failure_code, None);
            assert!(!deferred.is_retry);
            assert!(reopened.next_retry_delay().is_some());
            assert_eq!(reopened.start_ready(&token).await.unwrap(), 0);
            assert_eq!(store.read_vector_maintenance_job(identity, job_id).await.unwrap().unwrap(), before);
        });
    }

    #[tokio::test(start_paused = true)]
    async fn vector_text_retry_yields_the_only_compute_slot_to_ready_work() {
        let config = VectorMaintenanceRuntimeConfig {
            queue_capacity: NonZeroUsize::new(2).unwrap(),
            ..Default::default()
        };
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let mut queue = VectorMaintenanceQueue::new(&config, budgets).unwrap();
        let base = queue.compute_bytes;
        let now = OffsetDateTime::now_utc();
        let due = now + time::Duration::minutes(5);
        let checkpoint = (Uuid::new_v4(), 1);
        let first = |action| VectorMaintenanceQueuedTarget::new(resource(Uuid::from_u128(1)), action);
        let retry = || first(VectorMaintenanceQueuedAction::TextRetry(checkpoint, due));
        let rediscovered = || first(VectorMaintenanceQueuedAction::TextBuild(checkpoint));
        let second = VectorMaintenanceQueuedTarget::new(
            resource(Uuid::from_u128(2)),
            VectorMaintenanceQueuedAction::TextBuild((Uuid::new_v4(), 0)),
        );
        assert!(queue.push(retry()).unwrap());
        assert!(!queue.push(rediscovered()).unwrap());
        assert_eq!(queue.earliest_due(false), Some(due));
        assert!(queue.pop_ready(VectorMaintenanceLane::Compute, now).is_none());
        tokio::time::advance(StdDuration::from_secs(1)).await;
        let submitted_at = Instant::now();
        assert!(queue.push(second).unwrap());
        assert!(queue.push(rediscovered()).is_err());
        assert!(queue.push(retry()).is_err());
        assert_eq!(queue.len(), 1);
        let ready = queue.pop_ready(VectorMaintenanceLane::Compute, now).unwrap();
        assert_eq!(ready.enqueued_at, submitted_at);
        assert_eq!(ready.target.resource, resource(Uuid::from_u128(2)));
        assert_eq!(queue.compute_bytes, base);
        assert!(queue.push(retry()).unwrap());
        assert!(queue.pop_ready(VectorMaintenanceLane::Compute, now).is_none());
        assert!(queue.pop_ready(VectorMaintenanceLane::Compute, due).is_some());

        // Once the deadline has passed a retry has the same protection as any ready item.
        assert!(
            queue
                .push(first(VectorMaintenanceQueuedAction::TextRetry(checkpoint, now)))
                .unwrap()
        );
        assert!(queue.push(job(2, VectorMaintenanceKind::AnnBuild)).is_err());
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Compute, now).unwrap().target.resource,
            resource(Uuid::from_u128(1))
        );
    }

    #[test]
    fn vector_text_retry_deduplicates_a_checkpoint_and_preserves_the_deadline() {
        let config = VectorMaintenanceRuntimeConfig::default();
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let mut queue = VectorMaintenanceQueue::new(&config, budgets).unwrap();
        let now = OffsetDateTime::now_utc();
        let due = now + time::Duration::minutes(5);
        let checkpoint = (Uuid::new_v4(), 10);
        let target = |action| VectorMaintenanceQueuedTarget::new(resource(Uuid::from_u128(1)), action);
        assert!(
            queue
                .push(target(VectorMaintenanceQueuedAction::TextBuild(checkpoint)))
                .unwrap()
        );
        assert!(
            !queue
                .push(target(VectorMaintenanceQueuedAction::TextRetry(checkpoint, due)))
                .unwrap()
        );
        assert!(
            !queue
                .push(target(VectorMaintenanceQueuedAction::TextBuild(checkpoint)))
                .unwrap()
        );
        assert_eq!(queue.len(), 1);
        assert_eq!(queue.earliest_due(false), Some(due));
        assert!(queue.push(job(2, VectorMaintenanceKind::AnnBuild)).unwrap());
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Compute, now).unwrap().target.kind(),
            Some(VectorMaintenanceKind::AnnBuild)
        );
        assert!(queue.pop_ready(VectorMaintenanceLane::Compute, now).is_none());
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Compute, due).unwrap().target.kind(),
            Some(VectorMaintenanceKind::TextBuild)
        );
        assert_eq!(queue.len(), 0);
    }

    #[test]
    fn vector_queue_waits_for_retry_due_without_losing_other_work() {
        let config = VectorMaintenanceRuntimeConfig::default();
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let mut queue = VectorMaintenanceQueue::new(&config, budgets).unwrap();
        let now = OffsetDateTime::now_utc();
        let mut delayed = job(1, VectorMaintenanceKind::AnnBuild);
        if let VectorMaintenanceQueuedAction::Job { not_before, .. } = &mut delayed.action {
            *not_before = Some(now + time::Duration::seconds(5));
        }
        queue.push(delayed).unwrap();
        queue.push(job(2, VectorMaintenanceKind::Compaction)).unwrap();
        assert_eq!(
            queue.pop_ready(VectorMaintenanceLane::Compute, now).unwrap().target.kind(),
            Some(VectorMaintenanceKind::Compaction)
        );
        assert!(queue.pop_ready(VectorMaintenanceLane::Compute, now).is_none());
        assert!(
            queue
                .pop_ready(VectorMaintenanceLane::Compute, now + time::Duration::seconds(5))
                .is_some()
        );
    }

    #[test]
    fn prepare_target_failure_code_preserves_specific_catalog_error_categories() {
        assert_eq!(
            prepare_target_failure_code(&TableCatalogStoreError::Invalid("bad record".into())),
            VectorMaintenanceFailureCode::CorruptRecord
        );
        assert_eq!(
            prepare_target_failure_code(&TableCatalogStoreError::Conflict("head changed".into())),
            VectorMaintenanceFailureCode::Conflict
        );
        assert_eq!(
            prepare_target_failure_code(&TableCatalogStoreError::Io {
                classification: CatalogIoErrorKind::Denied,
                context: "read",
                source: Box::new(std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied")),
            }),
            VectorMaintenanceFailureCode::IdentityDenied
        );
        assert_eq!(
            prepare_target_failure_code(&TableCatalogStoreError::Unavailable("quorum".into())),
            VectorMaintenanceFailureCode::StorageUnavailable
        );
    }

    #[test]
    #[serial_test::serial]
    fn worker_diagnostic_respects_durable_state_on_heartbeat_error_and_finish_readback() {
        use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
        use crate::vector_observability::VectorMaintenanceTaskOutcome;
        use std::sync::atomic::{AtomicBool, Ordering};

        struct ToggleHeartbeatSource {
            fail_admission: AtomicBool,
        }

        #[async_trait::async_trait]
        impl VectorMaintenanceSource for ToggleHeartbeatSource {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                if self.fail_admission.load(Ordering::SeqCst) {
                    Err(TableCatalogStoreError::Unavailable("heartbeat admission transient error".into()))
                } else {
                    Ok(())
                }
            }

            async fn authorize_preparation(
                &self,
                _: &VectorMaintenanceExecutionIdentityV1,
                _: &VectorMaintenanceResourceV1,
            ) -> TableCatalogStoreResult<()> {
                Ok(())
            }

            async fn next_targets(
                &self,
                _: Option<&VectorMaintenanceDiscoveryCursor>,
                _: NonZeroUsize,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                Ok(VectorMaintenanceTargetPage {
                    targets: vec![],
                    failures: vec![],
                    next_cursor: None,
                })
            }
        }

        struct SucceedAfterHeartbeatError {
            source: Arc<ToggleHeartbeatSource>,
        }

        #[async_trait::async_trait]
        impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for SucceedAfterHeartbeatError {
            async fn recover_native(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }

            async fn execute(
                &self,
                store: Arc<ObjectTableCatalogStore<B>>,
                work: VectorMaintenanceWork,
                control: VectorMaintenanceControl,
            ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                // Trigger a heartbeat failure, wait for coordinate_vector_execution to cancel stop_new_work,
                // then still finish with a valid outcome so finish_vector_maintenance_job persists Succeeded
                // before execute_vector_maintenance_job returns Err(heartbeat_diagnostic).
                self.source.fail_admission.store(true, Ordering::SeqCst);
                control.stop_new_work.cancelled().await;
                let res_id = work.snapshot().job().resource().identity().unwrap();
                let ns = Namespace::parse(work.snapshot().job().resource().namespace()).unwrap();
                let name = CatalogName::parse(work.snapshot().job().resource().name()).unwrap();
                let observed = store.read_vector_maintenance_resource(&res_id, &ns, &name).await.unwrap();
                Ok(VectorMaintenanceExecutionOutcome::NoWork {
                    observed: Box::new(observed),
                    reason: VectorMaintenanceNoWorkReason::NoCandidates,
                })
            }

            async fn prepare(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenancePreparationAction,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }
        }

        struct TerminalStateBeforeFinishExecutor {
            source: Arc<ToggleHeartbeatSource>,
            terminal_state: VectorMaintenanceJobState,
        }

        #[async_trait::async_trait]
        impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for TerminalStateBeforeFinishExecutor {
            async fn recover_native(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }

            async fn execute(
                &self,
                store: Arc<ObjectTableCatalogStore<B>>,
                work: VectorMaintenanceWork,
                control: VectorMaintenanceControl,
            ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                // Trigger heartbeat failure AND simulate an accepted terminal Succeeded/Failed/ManualReview record on disk
                // so finish_vector_maintenance_job errors on revision mismatch and FinishReadback observes the
                // durable terminal state while returning Err(heartbeat_diagnostic) with attempt=1 < max_attempts=3!
                self.source.fail_admission.store(true, Ordering::SeqCst);
                control.stop_new_work.cancelled().await;
                let res_id = work.snapshot().job().resource().identity().unwrap();
                let job_id = *work.snapshot().job().job_id();
                let path = store.paths.vector_maintenance_job_path(&res_id, job_id).unwrap();
                let current = store.read_vector_maintenance_job(&res_id, job_id).await.unwrap().unwrap();
                let mut raw: serde_json::Value = serde_json::to_value(current.job()).unwrap();
                raw["revision"] = serde_json::json!(Uuid::new_v4());
                raw["finished_at"] = serde_json::json!(raw["updated_at"].clone());
                match self.terminal_state {
                    VectorMaintenanceJobState::Succeeded => {
                        control.record_index_build_completed(crate::vector_observability::VectorIndexKind::IvfFlat);
                        raw["state"] = serde_json::json!("SUCCEEDED");
                        raw["failure"] = serde_json::Value::Null;
                        let sample_ref = &work.snapshot().job().input().base_head().as_ref().unwrap().binding().metadata;
                        raw["result_ref"] = serde_json::to_value(sample_ref).unwrap();
                    }
                    VectorMaintenanceJobState::Failed => {
                        raw["state"] = serde_json::json!("FAILED");
                        raw["failure"] = serde_json::json!("RETRY_EXHAUSTED");
                    }
                    VectorMaintenanceJobState::ManualReview => {
                        raw["state"] = serde_json::json!("MANUAL_REVIEW");
                        raw["failure"] = serde_json::json!("PARTIAL_PUBLICATION");
                    }
                    other => panic!("unexpected terminal test state {other:?}"),
                }
                let updated: VectorMaintenanceJobV1 = serde_json::from_value(raw).unwrap();
                let bytes = crate::vector_maintenance_model::encode_vector_maintenance_record(&updated).unwrap();
                let lock = store.backend.acquire_write_lock(store.catalog_bucket(), &path).await.unwrap();
                let fence = TableCatalogObjectMutationFence::from_signals([lock.lock_lost_signal()]);
                store
                    .backend
                    .put_object_unlocked_fenced(
                        store.catalog_bucket(),
                        &path,
                        bytes,
                        crate::store::TableCatalogPutPrecondition::Any,
                        lock.write_commit_guards(),
                        &fence,
                    )
                    .await
                    .unwrap();
                Err(TableCatalogStoreError::Unavailable("executor lost response".into()).into())
            }

            async fn prepare(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenancePreparationAction,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }
        }

        run_native_vector_delete_test("vector-worker-durable-state-precedence", || async {
            let (store, entry, _fixture) = native_vector_index_fixture().await;
            let entry = VectorCatalogEntry::from_entry(entry).unwrap();
            let head = entry.head();
            let res_id = head.resource_identity().clone();
            let head_v1 = VectorMaintenanceHeadV1::from_entry(&entry).unwrap();
            let enroll_id = vector_maintenance_enroll_commit_id(&res_id, &head_v1).unwrap();
            store.enroll_vector_maintenance(&entry, enroll_id).await.unwrap();
            let (_, enrolled) = store
                .begin_vector_operation(&head_v1.binding().bucket.to_handle().unwrap(), head.namespace(), head.name())
                .await
                .unwrap();
            let enrolled_head = VectorMaintenanceHeadV1::from_entry(&enrolled).unwrap();
            let resource = VectorMaintenanceResourceV1::try_new(&res_id, head.namespace(), head.name()).unwrap();
            let diagnostics = Arc::new(VectorDiagnostics::default());
            let budgets = VectorMaintenanceBudgets::new(&VectorMaintenanceRuntimeConfig::default(), None).unwrap();

            // 1. Durably Succeeded (NoWork) + Err(heartbeat_diagnostic) -> records NoWork (never RetryScheduled/Failed)!
            let spec_1 = VectorMaintenanceSemanticSpec::try_new(
                resource.clone(),
                VectorMaintenanceKind::AnnBuild,
                VectorMaintenanceOrigin::Periodic,
                VectorMaintenanceInputV1::try_new(Some(enrolled_head.clone()), None, None).unwrap(),
                execution_identity(),
                None,
                VectorMaintenancePolicyV1::try_new(120, 1, 2, 1, 300).unwrap(),
            )
            .unwrap();
            let job_1 = store
                .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(spec_1).unwrap())
                .await
                .unwrap();
            let source_1 = Arc::new(ToggleHeartbeatSource {
                fail_admission: AtomicBool::new(false),
            });
            let res_1 = execute_vector_maintenance_job(
                store.clone(),
                resource.clone(),
                *job_1.job().job_id(),
                VectorMaintenanceWorker::try_new("hb-succ-worker".into(), Uuid::new_v4(), execution_identity()).unwrap(),
                VectorMaintenanceExecutionContext {
                    identity: execution_identity(),
                    source: source_1.clone(),
                    executor: Arc::new(SucceedAfterHeartbeatError { source: source_1 }),
                },
                VectorMaintenanceControl::new(
                    CancellationToken::new(),
                    Instant::now() + StdDuration::from_secs(60),
                    budgets.clone(),
                )
                .with_diagnostics(diagnostics.clone())
                .with_expected_kind(VectorMaintenanceKind::AnnBuild),
            )
            .await;
            assert!(res_1.is_err(), "worker still surfaces heartbeat diagnostic error to caller");
            let snap = diagnostics.snapshot();
            let rec_1 = snap.maintenance.last().unwrap();
            assert_eq!(rec_1.durable_state, Some(VectorMaintenanceJobState::Succeeded));
            assert_eq!(rec_1.outcome, VectorMaintenanceTaskOutcome::NoWork);
            assert_eq!(rec_1.failure_code, None);

            // 2. Durably Succeeded (Completed), Failed, & ManualReview via FinishReadback + Err(heartbeat_diagnostic)
            //    while attempt=1 < max_attempts -> records Completed / Failed (NEVER RetryScheduled)!
            for (max_attempts, terminal_state, expected_outcome, expected_code) in [
                (3_u16, VectorMaintenanceJobState::Succeeded, VectorMaintenanceTaskOutcome::Completed, None),
                (
                    4_u16,
                    VectorMaintenanceJobState::Failed,
                    VectorMaintenanceTaskOutcome::Failed,
                    Some(VectorMaintenanceFailureCode::RetryExhausted),
                ),
                (
                    5_u16,
                    VectorMaintenanceJobState::ManualReview,
                    VectorMaintenanceTaskOutcome::Failed,
                    Some(VectorMaintenanceFailureCode::PartialPublication),
                ),
            ] {
                let spec = VectorMaintenanceSemanticSpec::try_new(
                    resource.clone(),
                    VectorMaintenanceKind::AnnBuild,
                    VectorMaintenanceOrigin::Periodic,
                    VectorMaintenanceInputV1::try_new(Some(enrolled_head.clone()), None, None).unwrap(),
                    execution_identity(),
                    None,
                    VectorMaintenancePolicyV1::try_new(120, 1, max_attempts, 1, 300).unwrap(),
                )
                .unwrap();
                let job = store
                    .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(spec).unwrap())
                    .await
                    .unwrap();
                let source = Arc::new(ToggleHeartbeatSource {
                    fail_admission: AtomicBool::new(false),
                });
                let res = execute_vector_maintenance_job(
                    store.clone(),
                    resource.clone(),
                    *job.job().job_id(),
                    VectorMaintenanceWorker::try_new(format!("hb-term-{max_attempts}"), Uuid::new_v4(), execution_identity())
                        .unwrap(),
                    VectorMaintenanceExecutionContext {
                        identity: execution_identity(),
                        source: source.clone(),
                        executor: Arc::new(TerminalStateBeforeFinishExecutor { source, terminal_state }),
                    },
                    VectorMaintenanceControl::new(
                        CancellationToken::new(),
                        Instant::now() + StdDuration::from_secs(60),
                        budgets.clone(),
                    )
                    .with_diagnostics(diagnostics.clone())
                    .with_expected_kind(VectorMaintenanceKind::AnnBuild),
                )
                .await;
                assert!(res.is_err());
                let snap = diagnostics.snapshot();
                let rec = snap.maintenance.last().unwrap();
                assert_eq!(rec.durable_state, Some(terminal_state));
                assert_eq!(
                    rec.outcome, expected_outcome,
                    "durable terminal {terminal_state:?} must classify as {expected_outcome:?}, never RetryScheduled"
                );
                assert_eq!(rec.failure_code, expected_code);
            }
        });
    }

    #[test]
    #[serial_test::serial]
    fn worker_pre_read_failures_attribute_actual_task_kind_lane_and_text_build_max_attempts_retry() {
        use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
        use crate::vector_observability::VectorMaintenanceTaskOutcome;

        struct AdmissionFailSource {
            calls: std::sync::atomic::AtomicUsize,
        }
        #[async_trait::async_trait]
        impl VectorMaintenanceSource for AdmissionFailSource {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                // Odd calls occur inside execute_vector_maintenance_job pre-read admission after start_ready succeeds.
                if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) % 2 == 1 {
                    Err(TableCatalogStoreError::Unavailable("pre-read admission unavailable".into()))
                } else {
                    Ok(())
                }
            }
            async fn authorize_preparation(
                &self,
                _: &VectorMaintenanceExecutionIdentityV1,
                _: &VectorMaintenanceResourceV1,
            ) -> TableCatalogStoreResult<()> {
                Ok(())
            }
            async fn next_targets(
                &self,
                _: Option<&VectorMaintenanceDiscoveryCursor>,
                _: NonZeroUsize,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                Ok(VectorMaintenanceTargetPage {
                    targets: vec![],
                    failures: vec![],
                    next_cursor: None,
                })
            }
        }

        struct FailExecutor;
        #[async_trait::async_trait]
        impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for FailExecutor {
            async fn recover_native(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Err(TableCatalogStoreError::Unavailable("transient native recovery error".into()).into())
            }
            async fn execute(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                Err(TableCatalogStoreError::Unavailable("transient execute error".into()).into())
            }
            async fn prepare(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenancePreparationAction,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }
        }

        run_native_vector_delete_test("vector-worker-preread-and-text-retry", || async {
            let (store, entry, _fixture) = native_vector_index_fixture().await;
            let entry = VectorCatalogEntry::from_entry(entry).unwrap();
            let head = entry.head();
            let res_id = head.resource_identity().clone();
            let resource = VectorMaintenanceResourceV1::try_new(&res_id, head.namespace(), head.name()).unwrap();
            let diagnostics = Arc::new(VectorDiagnostics::default());
            let config = VectorMaintenanceRuntimeConfig {
                diagnostics: Some(diagnostics.clone()),
                max_attempts: std::num::NonZeroU16::new(1).unwrap(),
                ..enabled_config()
            };

            // (a) Pre-read admission failure on queued AnnBuild and TextBuild via scheduler ->
            //     must record task_kind="ann_build" / "text_build" and lane="compute" (NEVER "preparation" / "control")!
            let mut fail_scheduler = VectorMaintenanceScheduler::new(
                config.clone(),
                store.backend.clone(),
                Arc::new(AdmissionFailSource {
                    calls: std::sync::atomic::AtomicUsize::new(0),
                }),
                Arc::new(FailExecutor),
                execution_identity(),
                None,
            )
            .unwrap();
            let ann_queued = VectorMaintenanceQueuedTarget::new(
                resource.clone(),
                VectorMaintenanceQueuedAction::Job {
                    job_id: Uuid::new_v4(),
                    kind: VectorMaintenanceKind::AnnBuild,
                    not_before: None,
                },
            );
            assert!(fail_scheduler.push_test_target(ann_queued).unwrap());
            let token = CancellationToken::new();
            assert_eq!(fail_scheduler.start_ready(&token).await.unwrap(), 1);
            let _ = fail_scheduler.drain().await;

            let ann_rec = diagnostics.snapshot().maintenance.last().cloned().unwrap();
            assert_eq!(ann_rec.task_kind, VectorMaintenanceTaskType::AnnBuild);
            assert_eq!(ann_rec.lane, "compute");

            let text_job_queued = VectorMaintenanceQueuedTarget::new(
                resource.clone(),
                VectorMaintenanceQueuedAction::Job {
                    job_id: Uuid::new_v4(),
                    kind: VectorMaintenanceKind::TextBuild,
                    not_before: None,
                },
            );
            assert!(fail_scheduler.push_test_target(text_job_queued).unwrap());
            assert_eq!(fail_scheduler.start_ready(&token).await.unwrap(), 1);
            let _ = fail_scheduler.drain().await;

            let text_preread_rec = diagnostics.snapshot().maintenance.last().cloned().unwrap();
            assert_eq!(text_preread_rec.task_kind, VectorMaintenanceTaskType::TextBuild);
            assert_eq!(text_preread_rec.lane, "compute");
            assert_eq!(text_preread_rec.outcome, VectorMaintenanceTaskOutcome::RetryScheduled);
            drop(fail_scheduler);

            // (b) TextBuild at `attempt == max_attempts` (max_attempts = 1, claimed lease attempt = 1) where
            //     post-claim admission fails BEFORE finish_vector_maintenance_job is ever reached (`durable_state == None`):
            //     `can_retry_after` must respect `text_retry_generation` rotation and classify `StorageUnavailable`
            //     as `RetryScheduled`!
            struct FailAfterClaimSource {
                calls: std::sync::atomic::AtomicUsize,
            }
            #[async_trait::async_trait]
            impl VectorMaintenanceSource for FailAfterClaimSource {
                async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                    if self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst) >= 2 {
                        Err(TableCatalogStoreError::Unavailable("post-claim admission unavailable".into()))
                    } else {
                        Ok(())
                    }
                }
                async fn authorize_preparation(
                    &self,
                    _: &VectorMaintenanceExecutionIdentityV1,
                    _: &VectorMaintenanceResourceV1,
                ) -> TableCatalogStoreResult<()> {
                    Ok(())
                }
                async fn next_targets(
                    &self,
                    _: Option<&VectorMaintenanceDiscoveryCursor>,
                    _: NonZeroUsize,
                    _: &VectorMaintenanceDiscoveryBudget,
                ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                    Ok(VectorMaintenanceTargetPage {
                        targets: vec![],
                        failures: vec![],
                        next_cursor: None,
                    })
                }
            }

            let head_v1 = VectorMaintenanceHeadV1::from_entry(&entry).unwrap();
            let text_spec = VectorMaintenanceSemanticSpec::try_new(
                resource.clone(),
                VectorMaintenanceKind::TextBuild,
                VectorMaintenanceOrigin::MetadataUpdate,
                VectorMaintenanceInputV1::try_new(Some(head_v1), None, None).unwrap(),
                execution_identity(),
                None,
                config.job_policy().unwrap(),
            )
            .unwrap();
            let text_job = store
                .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(text_spec).unwrap())
                .await
                .unwrap();
            let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
            assert!(text_job.job().can_retry_after(1));
            let batch = store.begin_vector_text_batch(&res_id).await.unwrap();
            let mut text_ctrl =
                VectorMaintenanceControl::new(CancellationToken::new(), Instant::now() + StdDuration::from_secs(60), budgets)
                    .with_diagnostics(diagnostics.clone());
            text_ctrl.text_batch_fence = Some(TableCatalogObjectMutationFence::from_signals([batch.lock_lost_signal()]));
            let res = execute_vector_maintenance_job(
                store.clone(),
                resource,
                *text_job.job().job_id(),
                VectorMaintenanceWorker::try_new("text-max-attempt".into(), Uuid::new_v4(), execution_identity()).unwrap(),
                VectorMaintenanceExecutionContext {
                    identity: execution_identity(),
                    source: Arc::new(FailAfterClaimSource {
                        calls: std::sync::atomic::AtomicUsize::new(0),
                    }),
                    executor: Arc::new(FailExecutor),
                },
                text_ctrl,
            )
            .await;
            drop(batch);
            assert!(res.is_err());
            let text_rec = diagnostics.snapshot().maintenance.last().cloned().unwrap();
            assert_eq!(text_rec.durable_state, None);
            assert_eq!(text_rec.task_kind, VectorMaintenanceTaskType::TextBuild);
            assert_eq!(text_rec.lane, "compute");
            assert_eq!(text_rec.attempt, Some(1));
            assert_eq!(
                text_rec.outcome,
                VectorMaintenanceTaskOutcome::RetryScheduled,
                "TextBuild at attempt == max_attempts must record RetryScheduled due to text_retry_generation rotation"
            );
        });
    }

    #[test]
    #[serial_test::serial]
    fn claim_finalized_superseded_retry_scheduled_job_records_no_work_succeeded_diagnostic() {
        use crate::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
        use crate::vector_observability::VectorDiagnostics;

        struct HookObserver {
            finished: parking_lot::Mutex<Vec<(VectorMaintenanceKind, VectorMaintenanceJobState)>>,
        }
        #[async_trait::async_trait]
        impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for HookObserver {
            async fn recover_native(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }
            async fn execute(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenanceWork,
                _: VectorMaintenanceControl,
            ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                panic!("superseded RetryScheduled job must finalize on claim without entering execute()");
            }
            async fn prepare(
                &self,
                _: Arc<ObjectTableCatalogStore<B>>,
                _: VectorMaintenancePreparationAction,
                _: VectorMaintenanceControl,
            ) -> Result<(), VectorMaintenanceExecutionError> {
                Ok(())
            }
            fn on_job_finished(
                &self,
                _: &VectorMaintenanceResourceV1,
                kind: VectorMaintenanceKind,
                state: VectorMaintenanceJobState,
            ) {
                self.finished.lock().push((kind, state));
            }
        }

        struct AllowAllSource;
        #[async_trait::async_trait]
        impl VectorMaintenanceSource for AllowAllSource {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
                Ok(())
            }
            async fn authorize_preparation(
                &self,
                _: &VectorMaintenanceExecutionIdentityV1,
                _: &VectorMaintenanceResourceV1,
            ) -> TableCatalogStoreResult<()> {
                Ok(())
            }
            async fn next_targets(
                &self,
                _: Option<&VectorMaintenanceDiscoveryCursor>,
                _: NonZeroUsize,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                Ok(VectorMaintenanceTargetPage {
                    targets: vec![],
                    failures: vec![],
                    next_cursor: None,
                })
            }
        }

        run_native_vector_delete_test("vector-claim-finalized-diagnostic", || async {
            let (store, entry, _fixture) = native_vector_index_fixture().await;
            let entry = VectorCatalogEntry::from_entry(entry).unwrap();
            let res_id = entry.head().resource_identity().clone();
            let entry = store
                .enroll_vector_maintenance(
                    &entry,
                    crate::vector_maintenance_enroll_commit_id(&res_id, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap())
                        .unwrap(),
                )
                .await
                .unwrap();
            let base_head = VectorMaintenanceHeadV1::from_entry(&entry).unwrap();
            let resource = VectorMaintenanceResourceV1::try_new(&res_id, entry.head().namespace(), entry.head().name()).unwrap();
            let policy = crate::VectorMaintenancePolicyV1::try_new(120, 30, 3, 300, 300).unwrap();

            let ann_spec = VectorMaintenanceJobSpec::from_semantic(
                VectorMaintenanceSemanticSpec::try_new(
                    resource.clone(),
                    VectorMaintenanceKind::AnnBuild,
                    VectorMaintenanceOrigin::Periodic,
                    VectorMaintenanceInputV1::try_new(Some(base_head.clone()), None, None).unwrap(),
                    execution_identity(),
                    None,
                    policy.clone(),
                )
                .unwrap(),
            )
            .unwrap();
            let ann_job_id = ann_spec.job_id();
            let created = store.create_vector_maintenance_job(ann_spec).await.unwrap();
            let observed = store
                .read_vector_maintenance_resource(&res_id, entry.head().namespace(), entry.head().name())
                .await
                .unwrap();
            let worker = VectorMaintenanceWorker::try_new("claim-worker".into(), Uuid::new_v4(), execution_identity()).unwrap();
            let VectorMaintenanceClaimOutcome::Acquired(ann_work) = store
                .claim_vector_maintenance_job(
                    &res_id,
                    ann_job_id,
                    crate::VectorMaintenanceClaimCondition::from_snapshot(&created, observed),
                    worker.clone(),
                    Uuid::new_v4(),
                )
                .await
                .unwrap()
            else {
                panic!("expected initial claim acquisition");
            };
            let ann_guard = store.begin_vector_maintenance_dispatch(ann_work.lease()).await.unwrap();
            let unresolved = store
                .finish_vector_maintenance_job(
                    &ann_guard,
                    *ann_work.snapshot().job().revision(),
                    VectorMaintenanceExecutionOutcome::Unknown {
                        reason: VectorMaintenanceFailureCode::Conflict,
                    },
                )
                .await
                .unwrap();
            drop(ann_guard);

            let orig_src = store
                .copy_vector_maintenance_source(&res_id, unresolved.observed_object())
                .await
                .unwrap();
            let rec_spec = VectorMaintenanceJobSpec::from_semantic(
                VectorMaintenanceSemanticSpec::try_new(
                    resource.clone(),
                    VectorMaintenanceKind::CommitRecovery,
                    VectorMaintenanceOrigin::Recovery,
                    VectorMaintenanceInputV1::try_new(
                        None,
                        Some(
                            crate::VectorMaintenanceSourceV1::try_new(
                                crate::VectorMaintenanceSourceKind::MaintenanceJob,
                                (&orig_src).into(),
                            )
                            .unwrap(),
                        ),
                        None,
                    )
                    .unwrap(),
                    execution_identity(),
                    None,
                    policy,
                )
                .unwrap(),
            )
            .unwrap();
            let rec_id = rec_spec.job_id();
            let rec_created = store.create_vector_maintenance_job(rec_spec).await.unwrap();
            let rec_obs = store
                .read_vector_maintenance_resource(&res_id, entry.head().namespace(), entry.head().name())
                .await
                .unwrap();
            let VectorMaintenanceClaimOutcome::Acquired(rec_work) = store
                .claim_vector_maintenance_job(
                    &res_id,
                    rec_id,
                    crate::VectorMaintenanceClaimCondition::from_snapshot(&rec_created, rec_obs),
                    worker.clone(),
                    Uuid::new_v4(),
                )
                .await
                .unwrap()
            else {
                panic!("expected CommitRecovery claim acquisition");
            };
            let rec_guard = store.begin_vector_maintenance_dispatch(rec_work.lease()).await.unwrap();
            let stage_id = crate::vector_maintenance_stage_commit_id(ann_job_id, 1, "ann-build").unwrap();
            let not_prepared = crate::VectorMaintenanceStageResultV1::try_new(
                "ann-build".into(),
                stage_id.clone(),
                Some(base_head),
                None,
                crate::VectorMaintenanceStageOutcome::NotPrepared,
                None,
            )
            .unwrap();
            let completion =
                crate::VectorMaintenanceOwnedCompletion::try_from_completed_operations(ann_work.lease(), Vec::new(), Vec::new())
                    .unwrap();
            let evidence = crate::PreparedVectorMaintenanceRecovery::try_from_verified_parts(
                orig_src,
                rec_work.lease().clone(),
                vec![not_prepared],
                completion,
            )
            .unwrap()
            .with_absent_candidates(vec![
                crate::VectorMaintenanceAbsentStageCandidate::try_new(
                    "ann-build".into(),
                    crate::CatalogObjectKey::try_new(format!(
                        "{}_versions/{}/2.manifest",
                        res_id.dataset_prefix(),
                        stage_id.as_str()
                    ))
                    .unwrap(),
                )
                .unwrap(),
            ])
            .unwrap();
            let retry_scheduled = store
                .recover_vector_maintenance_job(&rec_guard, &unresolved, evidence)
                .await
                .unwrap();
            assert_eq!(*retry_scheduled.job().state(), VectorMaintenanceJobState::RetryScheduled);
            let completed_ref = store
                .read_vector_maintenance_completed_original_with_guard(&rec_guard)
                .await
                .unwrap()
                .unwrap();
            store
                .finish_vector_maintenance_job(
                    &rec_guard,
                    *rec_work.snapshot().job().revision(),
                    VectorMaintenanceExecutionOutcome::Completed {
                        result: Box::new(
                            crate::VectorMaintenanceResultV1::try_for_work(
                                &rec_work,
                                crate::VectorMaintenanceResultEffect::Recovered,
                                Vec::new(),
                                Vec::new(),
                                Vec::new(),
                                vec![(&completed_ref).into()],
                                None,
                            )
                            .unwrap(),
                        ),
                    },
                )
                .await
                .unwrap();
            drop(rec_guard);

            // Delete the index so `base_head` is superseded before `next_retry_at` (300s).
            let (del_guard, cur_entry) = store
                .begin_vector_operation(res_id.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
                .await
                .unwrap();
            store
                .delete_vector_index_with_guard(
                    &del_guard,
                    &cur_entry,
                    crate::CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap(),
                )
                .await
                .unwrap();
            drop(del_guard);

            let diagnostics = Arc::new(VectorDiagnostics::default());
            let config = VectorMaintenanceRuntimeConfig {
                diagnostics: Some(diagnostics.clone()),
                ..enabled_config()
            };
            let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
            let observer = Arc::new(HookObserver {
                finished: parking_lot::Mutex::new(Vec::new()),
            });

            // 1. First worker call transitions `RetryScheduled -> Succeeded` on claim:
            //    must record `NoWork` + `durable_state = Some(Succeeded)` and fire `on_job_finished`.
            let ctrl_1 = VectorMaintenanceControl::new(
                CancellationToken::new(),
                Instant::now() + StdDuration::from_secs(60),
                budgets.clone(),
            )
            .with_diagnostics(diagnostics.clone())
            .with_expected_kind(VectorMaintenanceKind::AnnBuild);
            let res_1 = execute_vector_maintenance_job(
                store.clone(),
                resource.clone(),
                ann_job_id,
                worker.clone(),
                VectorMaintenanceExecutionContext {
                    identity: execution_identity(),
                    source: Arc::new(AllowAllSource),
                    executor: observer.clone(),
                },
                ctrl_1,
            )
            .await
            .unwrap();
            assert!(matches!(
                res_1,
                VectorMaintenanceWorkerResult::Replay(VectorMaintenanceJobState::Succeeded)
            ));
            assert_eq!(
                *observer.finished.lock(),
                vec![(VectorMaintenanceKind::AnnBuild, VectorMaintenanceJobState::Succeeded)]
            );
            let rec_1 = diagnostics.snapshot().maintenance.last().cloned().unwrap();
            assert_eq!(rec_1.job_id, Some(ann_job_id));
            assert_eq!(rec_1.attempt, Some(1));
            assert_eq!(rec_1.outcome, VectorMaintenanceTaskOutcome::NoWork);
            assert_eq!(rec_1.durable_state, Some(VectorMaintenanceJobState::Succeeded));
            assert_eq!(rec_1.failure_code, None);

            // 2. Subsequent duplicate execution on the already-terminal `Succeeded` job must record
            //    `Skipped` + `durable_state = None` and must not re-fire `on_job_finished`.
            let ctrl_2 =
                VectorMaintenanceControl::new(CancellationToken::new(), Instant::now() + StdDuration::from_secs(60), budgets)
                    .with_diagnostics(diagnostics.clone())
                    .with_expected_kind(VectorMaintenanceKind::AnnBuild);
            let res_2 = execute_vector_maintenance_job(
                store,
                resource,
                ann_job_id,
                worker,
                VectorMaintenanceExecutionContext {
                    identity: execution_identity(),
                    source: Arc::new(AllowAllSource),
                    executor: observer.clone(),
                },
                ctrl_2,
            )
            .await
            .unwrap();
            assert!(matches!(
                res_2,
                VectorMaintenanceWorkerResult::Skipped(crate::VectorMaintenanceNotEligible::Terminal)
            ));
            assert_eq!(observer.finished.lock().len(), 1);
            let rec_2 = diagnostics.snapshot().maintenance.last().cloned().unwrap();
            assert_eq!(rec_2.outcome, VectorMaintenanceTaskOutcome::Skipped);
            assert_eq!(rec_2.durable_state, None);
        });
    }
}
