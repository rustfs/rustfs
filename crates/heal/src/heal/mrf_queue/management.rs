// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Bounded runtime observations. These values never authorize lifecycle changes or prove retirement.

use super::{
    GLOBAL_MRF_LIFECYCLE_SENDER, HealManager, MrfLegacyResponsibility, MrfLifecycleCommand, MrfLifecycleControlError, MrfRuntime,
};
use rustfs_heal_contracts::heal_channel::HealRequestSource;
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, RwLock};
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use uuid::Uuid;

mod history;
pub(super) use history::{HISTORY_MAX_BYTES, HISTORY_PATHS, HistoryRecords, ManagementHistory, StoredAction};

const READ_CAPACITY: usize = 8;
static READ_BUDGET: LazyLock<Arc<Semaphore>> = LazyLock::new(|| Arc::new(Semaphore::new(READ_CAPACITY)));
static SUMMARY: RwLock<Option<MrfLifecycleSummary>> = RwLock::new(None);
static SCANNER_HEAL_EXECUTED: AtomicU64 = AtomicU64::new(0);
static READ_REPAIR_EXECUTED: AtomicU64 = AtomicU64::new(0);
static MRF_RECREATE_FAILED_LOOPS: AtomicU64 = AtomicU64::new(0);

/// Records lifetime execution of a scheduled heal task by source for MRF
/// anti-starvation and discharge telemetry.
pub(crate) fn record_heal_source_executed(source: HealRequestSource) {
    match source {
        HealRequestSource::Scanner => {
            SCANNER_HEAL_EXECUTED.fetch_add(1, Ordering::Relaxed);
        }
        HealRequestSource::ReadRepair => {
            READ_REPAIR_EXECUTED.fetch_add(1, Ordering::Relaxed);
        }
        _ => {}
    }
}

/// Records an MRF task retry/error caused by an absent-object recreate failure loop.
pub(crate) fn record_mrf_recreate_failed_loop() {
    MRF_RECREATE_FAILED_LOOPS.fetch_add(1, Ordering::Relaxed);
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfLifecycleSummary {
    pub contract_version: u32,
    pub sampled_at_ms: u64,
    pub checkpoint_readable: bool,
    pub checkpoint_owner: Option<Uuid>,
    pub checkpoint_sequence: Option<u64>,
    pub active_responsibility_count: usize,
    pub held_count: usize,
    pub legacy_generation_unknown_count: usize,
    pub bucket_incarnation_changed_count: usize,
    pub operator_accepted_count: usize,
    pub best_effort_queue_depth: usize,
    pub responsibility_bytes: usize,
    #[serde(default)]
    pub scanner_heal_executed: u64,
    #[serde(default)]
    pub read_repair_executed: u64,
    #[serde(default)]
    pub recreate_failed_loops: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfResponsibilityObservation {
    pub contract_version: u32,
    pub observed_at_ms: u64,
    /// Absence means not observed in this runtime, never verified or discharged.
    pub responsibility: Option<MrfLegacyResponsibility>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
}

/// The part of a responsibility that can be returned by the administrative list.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MrfRevisionRow {
    pub id: Uuid,
    pub state: String,
    pub revision: String,
    pub bucket_incarnation_id: Option<Uuid>,
}

impl MrfRevisionRow {
    pub fn new(row: MrfLegacyResponsibility, revision: String) -> Self {
        let bucket_incarnation_id = if row.status == "active" {
            row.source_bucket_incarnation_id
        } else {
            row.bucket_incarnation_id
        };
        Self {
            id: row.responsibility_id,
            state: row.status.to_ascii_uppercase(),
            revision,
            bucket_incarnation_id,
        }
    }
}

/// One bounded observation of a single owner. No object keys or audit details
/// cross the wire, and no per-row follow-up RPC can observe a later generation.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MrfRevisionPage {
    pub owner: Uuid,
    pub generation: u64,
    pub rows: Vec<MrfRevisionRow>,
    pub next_cursor: Option<Uuid>,
}

pub(super) fn revision_page(
    runtime: &MrfRuntime,
    after: Option<Uuid>,
    limit: usize,
    parked: bool,
) -> Result<MrfRevisionPage, MrfLifecycleControlError> {
    runtime.management_history()?;
    let owner = runtime.checkpoint_owner;
    let (rows, next_cursor) = runtime.partial_writes.list_by_state(after, limit, parked);
    let rows = rows
        .into_iter()
        .map(|row| {
            let revision = runtime
                .partial_writes
                .management_revision(row.responsibility_id, owner)
                .ok_or(MrfLifecycleControlError::Unavailable)?;
            Ok(MrfRevisionRow::new(row, revision))
        })
        .collect::<Result<_, MrfLifecycleControlError>>()?;
    Ok(MrfRevisionPage {
        owner,
        generation: runtime.partial_writes.management_generation(),
        rows,
        next_cursor,
    })
}

/// Lists one bounded page of responsibilities and their guarded-write revisions.
///
/// # Errors
/// Rejects invalid cursors, saturated admission and unavailable checkpoint history.
pub async fn list_revisions(
    after: Option<Uuid>,
    limit: usize,
    parked: bool,
) -> Result<MrfRevisionPage, MrfLifecycleControlError> {
    if limit == 0 || limit > super::MRF_LIFECYCLE_LIST_MAX_LIMIT || after.is_some_and(|id| id.is_nil()) {
        return Err(MrfLifecycleControlError::InvalidAction("invalid responsibility page".into()));
    }
    query(|permit, response| MrfLifecycleCommand::ListRevisions {
        after,
        limit,
        parked,
        response,
        _permit: permit,
    })
    .await
}

/// Returns the last published sample without scanning or queueing work.
///
/// # Errors
/// Returns unavailable until the consumer publishes a sample, or after it stops.
pub fn lifecycle_summary() -> Result<MrfLifecycleSummary, MrfLifecycleControlError> {
    if GLOBAL_MRF_LIFECYCLE_SENDER.get().is_none_or(mpsc::Sender::is_closed) {
        return Err(MrfLifecycleControlError::Unavailable);
    }
    let mut summary = SUMMARY
        .read()
        .map_err(|_| MrfLifecycleControlError::Unavailable)?
        .clone()
        .ok_or(MrfLifecycleControlError::Unavailable)?;
    summary.scanner_heal_executed = SCANNER_HEAL_EXECUTED.load(Ordering::Relaxed);
    summary.read_repair_executed = READ_REPAIR_EXECUTED.load(Ordering::Relaxed);
    summary.recreate_failed_loops = MRF_RECREATE_FAILED_LOOPS.load(Ordering::Relaxed);
    Ok(summary)
}

/// Observes one current responsibility, including Active entries excluded from legacy lists.
/// Cancellation skips work that has not started; observations are not durable success receipts.
///
/// # Errors
/// Rejects nil IDs, an exhausted read budget, or an unavailable/unreadable controller.
pub async fn responsibility(id: Uuid) -> Result<MrfResponsibilityObservation, MrfLifecycleControlError> {
    if id.is_nil() {
        return Err(MrfLifecycleControlError::InvalidAction("responsibility ID must be non-nil".into()));
    }
    let permit = read_permit()?;
    let sender = GLOBAL_MRF_LIFECYCLE_SENDER
        .get()
        .ok_or(MrfLifecycleControlError::Unavailable)?;
    let (response, receiver) = oneshot::channel();
    sender
        .try_send(MrfLifecycleCommand::Get {
            id,
            response,
            _permit: permit,
        })
        .map_err(queue_error)?;
    receiver.await.map_err(|_| MrfLifecycleControlError::Unavailable)?
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MrfManagementActionResult {
    pub responsibility_id: Uuid,
    pub state: String,
    pub data_verified: bool,
    pub durable_responsibility_retained: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfManagementReceipt {
    pub contract_version: u32,
    pub responsibility_id: Uuid,
    pub request_id: Uuid,
    pub actor: Option<String>,
    pub expected_revision: Option<String>,
    #[serde(default)]
    pub request_digest: Option<String>,
    pub action: Option<MrfManagementActionResult>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfManagementAttempt {
    pub task_id: Option<String>,
    pub source: String,
    pub admission: String,
    pub observed_at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_source: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub task_status: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MrfManagementTerminal {
    pub state: String,
    pub completed_at_ms: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MrfManagementDiagnostics {
    pub contract_version: u32,
    pub observed_at_ms: u64,
    pub process_epoch: Uuid,
    pub responsibility_id: Uuid,
    pub attempts: Vec<MrfManagementAttempt>,
    pub terminal: Option<MrfManagementTerminal>,
}

#[derive(Debug)]
pub struct MrfManagementActionRequest {
    pub responsibility_id: Uuid,
    pub request_id: Uuid,
    pub expected_revision: String,
    pub actor: String,
    pub action: MrfManagementAction,
}

#[derive(Debug)]
pub enum MrfManagementAction {
    Refresh { expected_bucket_incarnation_id: Option<Uuid> },
    Recheck { expected_bucket_incarnation_id: Uuid },
    AcceptUnverifiedRisk(super::MrfLegacyRiskAcceptanceRequest),
}

impl MrfManagementActionRequest {
    pub(super) fn record(&self, accepted_at_ms: u64) -> Result<StoredAction, MrfLifecycleControlError> {
        use sha2::{Digest as _, Sha256};
        if self.responsibility_id.is_nil()
            || self.request_id.is_nil()
            || !valid_revision(&self.expected_revision)
            || self.actor.trim().is_empty()
            || self.actor.len() > 256
        {
            return Err(MrfLifecycleControlError::InvalidAction("invalid guarded action target".into()));
        }
        let (state, incarnation, audit) = match &self.action {
            MrfManagementAction::Refresh {
                expected_bucket_incarnation_id,
            } => ("refreshed", *expected_bucket_incarnation_id, None),
            MrfManagementAction::Recheck {
                expected_bucket_incarnation_id,
            } => ("active", Some(*expected_bucket_incarnation_id), None),
            MrfManagementAction::AcceptUnverifiedRisk(audit) => {
                if audit.responsibility_id != self.responsibility_id
                    || audit.request_id != self.request_id
                    || audit.actor != self.actor
                {
                    return Err(MrfLifecycleControlError::InvalidAction("invalid guarded risk acknowledgment".into()));
                }
                (
                    "operatorAcceptedUnverified",
                    Some(audit.expected_bucket_incarnation_id),
                    Some((
                        audit.reason.as_str(),
                        audit.reference.as_str(),
                        audit.acknowledge_unknown_source_incarnation,
                        audit.acknowledge_incarnation_mismatch,
                    )),
                )
            }
        };
        if incarnation.is_some_and(|id| id.is_nil()) {
            return Err(MrfLifecycleControlError::InvalidAction("invalid bucket identity".into()));
        }
        let input = serde_json::to_vec(&(
            self.responsibility_id,
            self.request_id,
            &self.expected_revision,
            &self.actor,
            state,
            incarnation,
            audit,
        ))
        .map_err(|_| MrfLifecycleControlError::InvalidAction("invalid guarded action payload".into()))?;
        Ok(StoredAction {
            request_id: self.request_id,
            expected_revision: self.expected_revision.clone(),
            actor: self.actor.clone(),
            request_digest: Sha256::digest(input).into(),
            accepted_at_ms,
            action: MrfManagementActionResult {
                responsibility_id: self.responsibility_id,
                state: state.into(),
                data_verified: false,
                durable_responsibility_retained: true,
            },
        })
    }
}

pub(super) fn format_digest(bytes: &[u8; 32]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(64);
    for &byte in bytes {
        out.push(char::from(HEX[usize::from(byte >> 4)]));
        out.push(char::from(HEX[usize::from(byte & 0x0f)]));
    }
    out
}

pub(super) fn valid_revision(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// Lists active responsibilities on this owner, ordered by responsibility ID.
///
/// # Errors
/// Returns a typed error for an invalid cursor, a saturated queue or an unavailable owner.
pub async fn list_active_responsibilities(
    after: Option<Uuid>,
    limit: usize,
) -> Result<super::MrfLegacyResponsibilitySnapshot, MrfLifecycleControlError> {
    if limit == 0 || limit > super::MRF_LIFECYCLE_LIST_MAX_LIMIT || after.is_some_and(|id| id.is_nil()) {
        return Err(MrfLifecycleControlError::InvalidAction("invalid responsibility page".into()));
    }
    query(|permit, response| MrfLifecycleCommand::ListActive {
        after,
        limit,
        response,
        _permit: permit,
    })
    .await
}

/// Reads bounded process-local attempts and any retained terminal evidence for the exact ID.
///
/// # Errors
/// Returns a typed error for an invalid ID, a saturated queue or an unavailable owner.
pub async fn diagnostics(id: Uuid) -> Result<MrfManagementDiagnostics, MrfLifecycleControlError> {
    validate_id(id)?;
    let DiagnosticsSnapshot {
        mut diagnostics,
        manager,
        permit: _permit,
    } = query(|permit, response| MrfLifecycleCommand::Diagnostics { id, response, permit }).await?;
    // Scheduler locks are acquired by the caller after the MRF owner returns
    // its snapshot. Keep the read permit until enrichment finishes.
    for attempt in &mut diagnostics.attempts {
        if let Some(task) = &attempt.task_id
            && let Some((source, status)) = manager.mrf_task_observation(task).await
        {
            attempt.task_source = Some(source.as_str().into());
            attempt.task_status = Some(status.into());
        }
    }
    Ok(diagnostics)
}

pub(super) struct DiagnosticsSnapshot {
    pub(super) diagnostics: MrfManagementDiagnostics,
    pub(super) manager: Arc<HealManager>,
    pub(super) permit: OwnedSemaphorePermit,
}

/// Reads the receipt associated with one previously submitted guarded request.
///
/// # Errors
/// Returns a typed error for invalid IDs, a saturated queue or an unavailable owner.
pub async fn action_receipt(id: Uuid, request_id: Uuid) -> Result<MrfManagementReceipt, MrfLifecycleControlError> {
    validate_id(id)?;
    validate_id(request_id)?;
    query(|permit, response| MrfLifecycleCommand::ActionReceipt {
        id,
        request_id,
        response,
        _permit: permit,
    })
    .await
}

/// Routes a revision-guarded action to the owner. Once admitted, a dropped
/// waiter may still leave a committed receipt.
///
/// # Errors
/// Returns a typed rejection or an ambiguous persistence/transport outcome.
pub async fn guarded_action(request: MrfManagementActionRequest) -> Result<(), MrfLifecycleControlError> {
    query(|permit, response| MrfLifecycleCommand::GuardedAction {
        request: Box::new(request),
        response,
        _permit: permit,
    })
    .await
}

fn validate_id(id: Uuid) -> Result<(), MrfLifecycleControlError> {
    if id.is_nil() {
        return Err(MrfLifecycleControlError::InvalidAction("ID must be non-nil".into()));
    }
    Ok(())
}

async fn query<T>(
    command: impl FnOnce(OwnedSemaphorePermit, oneshot::Sender<Result<T, MrfLifecycleControlError>>) -> MrfLifecycleCommand,
) -> Result<T, MrfLifecycleControlError> {
    let permit = read_permit()?;
    let sender = GLOBAL_MRF_LIFECYCLE_SENDER
        .get()
        .ok_or(MrfLifecycleControlError::Unavailable)?;
    let (response, receiver) = oneshot::channel();
    sender.try_send(command(permit, response)).map_err(queue_error)?;
    receiver.await.map_err(|_| MrfLifecycleControlError::Unavailable)?
}

pub(super) fn read_permit() -> Result<OwnedSemaphorePermit, MrfLifecycleControlError> {
    READ_BUDGET
        .clone()
        .try_acquire_owned()
        .map_err(|_| MrfLifecycleControlError::Busy)
}

pub(super) fn queue_error<T>(error: mpsc::error::TrySendError<T>) -> MrfLifecycleControlError {
    match error {
        mpsc::error::TrySendError::Full(_) => MrfLifecycleControlError::Busy,
        mpsc::error::TrySendError::Closed(_) => MrfLifecycleControlError::Unavailable,
    }
}

pub(super) fn now_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |time| u64::try_from(time.as_millis()).unwrap_or(u64::MAX))
}

pub(super) fn publish_summary(runtime: &MrfRuntime, counts: &super::partial_write::PartialWriteLifecycleSummary) {
    let held_count = counts.held_count + counts.blocked_delete_generation_count + counts.blocked_delete_legacy_ambiguous_count;
    let unverified = held_count
        + counts.legacy_generation_unknown_count
        + counts.bucket_incarnation_changed_count
        + counts.operator_accepted_count;
    let history = &runtime.partial_writes.management_history;
    let checkpoint = history.pending_replay.or(runtime.runtime_checkpoint);
    let summary = MrfLifecycleSummary {
        contract_version: 1,
        sampled_at_ms: now_ms(),
        checkpoint_readable: runtime.replay_readable && history.is_readable(),
        checkpoint_owner: checkpoint.map(|(owner, _)| owner),
        checkpoint_sequence: checkpoint.map(|(_, sequence)| sequence),
        active_responsibility_count: runtime.partial_writes.depth().saturating_sub(unverified),
        held_count,
        legacy_generation_unknown_count: counts.legacy_generation_unknown_count,
        bucket_incarnation_changed_count: counts.bucket_incarnation_changed_count,
        operator_accepted_count: counts.operator_accepted_count,
        best_effort_queue_depth: runtime.queue.depth(),
        responsibility_bytes: runtime.partial_writes.bytes(),
        scanner_heal_executed: SCANNER_HEAL_EXECUTED.load(Ordering::Relaxed),
        read_repair_executed: READ_REPAIR_EXECUTED.load(Ordering::Relaxed),
        recreate_failed_loops: MRF_RECREATE_FAILED_LOOPS.load(Ordering::Relaxed),
    };
    if let Ok(mut published) = SUMMARY.write() {
        *published = Some(summary);
    }
}

#[cfg(test)]
mod tests {
    use super::super::{MRF_LIFECYCLE_FORMAT_VERSION, MrfConsumerConfig, MrfQueue, PartialWrites, intent_digest};
    use super::*;
    use crate::heal::manager::HealManager;
    use crate::heal::storage::ECStoreHealStorage;
    use rustfs_common::mrf_channel::{MrfIntent, MrfKind, MrfScope};

    #[test]
    fn cancelled_read_holds_budget_until_dequeued() {
        let budget = Arc::new(Semaphore::new(1));
        let (response, receiver) = oneshot::channel();
        let command = MrfLifecycleCommand::Get {
            id: Uuid::new_v4(),
            response,
            _permit: budget.clone().try_acquire_owned().unwrap(),
        };
        drop(receiver);
        assert!(budget.clone().try_acquire_owned().is_err());
        drop(command);
        assert!(budget.try_acquire_owned().is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn management_queries_preserve_active_records_and_unreadable_checkpoint() {
        // This fixture owns the lifecycle sender for the lifetime of the process.
        if crate::tests::run_isolated(module_path!(), "management_queries_preserve_active_records_and_unreadable_checkpoint") {
            return;
        }
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("mrf_management_queries")
            .build()
            .await;
        let manager = Arc::new(HealManager::new_without_root_recovery_for_test(
            Arc::new(ECStoreHealStorage::new(env.ecstore.clone())),
            None,
        ));
        let mut runtime = MrfRuntime {
            queue: MrfQueue::new(4, 8192),
            partial_writes: PartialWrites::default(),
            config: MrfConsumerConfig::default(),
            checkpoint_owner: Uuid::new_v4(),
            next_checkpoint_sequence: 2,
            lifecycle_format_version: MRF_LIFECYCLE_FORMAT_VERSION,
            new_since_flush: 0,
            dirty: false,
            journal_on_disk: true,
            retain_replay_journal: true,
            replay_readable: true,
            durable_replay_anchors: Vec::new(),
            replay_cleanup: None,
            runtime_checkpoint: Some((Uuid::new_v4(), 1)),
            backoff_until: None,
        };
        for (key, source) in [("active", Some(Uuid::new_v4())), ("legacy", None)] {
            runtime
                .admit_partial_write(
                    MrfIntent {
                        bucket: Arc::from("management"),
                        object: Arc::from(key),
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
                    },
                    source,
                )
                .expect("retain responsibility fixture");
        }
        let active = runtime
            .partial_writes
            .checkpoint_records(intent_digest)
            .into_iter()
            .find(|row| row.source_bucket_incarnation_id.is_some())
            .expect("source-bound responsibility")
            .responsibility_id;
        let before = runtime.snapshot();
        let (sender, mut receiver) = mpsc::channel(16);
        assert!(GLOBAL_MRF_LIFECYCLE_SENDER.set(sender).is_ok(), "query test requires an isolated process");
        assert!(matches!(lifecycle_summary(), Err(MrfLifecycleControlError::Unavailable)));
        publish_summary(&runtime, &runtime.partial_writes.lifecycle_summary());
        let mut sample = lifecycle_summary().expect("published summary");
        assert_eq!(sample.active_responsibility_count, 1);
        assert_eq!(sample.legacy_generation_unknown_count, 1);
        assert!(sample.checkpoint_readable);
        sample.sampled_at_ms = 0;
        *SUMMARY.write().expect("summary fixture") = Some(sample.clone());

        let permits: Vec<_> = (0..READ_CAPACITY).map(|_| read_permit().expect("read slot")).collect();
        assert!(matches!(responsibility(active).await, Err(MrfLifecycleControlError::Busy)));
        assert!(matches!(
            super::super::list_legacy_responsibilities(None, 1).await,
            Err(MrfLifecycleControlError::Busy)
        ));
        drop(permits);

        let mut request = crate::heal::task::HealRequest::object("management".into(), "active".into(), None);
        request.source = HealRequestSource::Mrf;
        let task_id = request.id.clone();
        manager.submit_heal_request(request).await.expect("queue the observed task");
        runtime.partial_writes.management_history.record_attempt(
            active,
            MrfManagementAttempt {
                task_id: Some(task_id.clone()),
                source: "mrf".into(),
                admission: "accepted".into(),
                observed_at_ms: now_ms(),
                task_source: None,
                task_status: None,
            },
        );
        let mut query = Box::pin(diagnostics(active));
        assert!(futures::poll!(&mut query).is_pending());
        let command = receiver.recv().await.expect("queued diagnostics");
        runtime.handle_lifecycle_command(&manager, command).await;
        assert_eq!(READ_BUDGET.available_permits(), READ_CAPACITY - 1, "the caller still owns the read slot");
        let observed = query.await.expect("enriched diagnostics");
        assert_eq!(READ_BUDGET.available_permits(), READ_CAPACITY);
        assert_eq!(observed.attempts.len(), 1);
        assert_eq!(observed.attempts[0].task_id.as_deref(), Some(task_id.as_str()));
        assert_eq!(observed.attempts[0].task_source.as_deref(), Some("mrf"));
        assert_eq!(observed.attempts[0].task_status.as_deref(), Some("pending"));

        let (observed, ()) = tokio::join!(responsibility(active), async {
            let command = receiver.recv().await.expect("queued Get");
            runtime.handle_lifecycle_command(&manager, command).await;
        });
        let row = observed
            .expect("Get succeeds")
            .responsibility
            .expect("Active responsibility remains observable");
        assert_eq!(row.responsibility_id, active);
        assert_eq!(row.status, "active");
        let (listed, ()) = tokio::join!(super::super::list_legacy_responsibilities(None, 2), async {
            let command = receiver.recv().await.expect("queued List");
            runtime.handle_lifecycle_command(&manager, command).await;
        });
        let listed = listed.expect("legacy list succeeds");
        assert_eq!(listed.responsibilities.len(), 1);
        assert_ne!(listed.responsibilities[0].responsibility_id, active);

        let active_page = runtime.list_responsibilities(None, 1, false).expect("active page");
        assert_eq!(active_page.responsibilities.len(), 1);
        assert_eq!(active_page.responsibilities[0].responsibility_id, active);

        let revision = runtime
            .partial_writes
            .management_revision(active, runtime.checkpoint_owner)
            .expect("active revision");
        let request_id = Uuid::new_v4();
        let expected_bucket_incarnation_id = row.source_bucket_incarnation_id.expect("expected source generation");
        let (listed, ()) = tokio::join!(list_revisions(None, 256, false), async {
            let command = receiver.recv().await.expect("queued revision page");
            runtime.handle_lifecycle_command(&manager, command).await;
        });
        let before_page = listed.expect("active revision page");
        let key = before_page.rows.iter().find(|row| row.id == active).expect("active row");
        assert_eq!(key.revision, revision);
        assert_eq!(key.bucket_incarnation_id, Some(expected_bucket_incarnation_id));
        let request = |expected_revision, actor: &str| MrfManagementActionRequest {
            responsibility_id: active,
            request_id,
            expected_revision,
            actor: actor.into(),
            action: MrfManagementAction::Recheck {
                expected_bucket_incarnation_id,
            },
        };
        assert!(matches!(
            runtime.guarded_action(&manager, request("0".repeat(64), "operator")).await,
            Err(MrfLifecycleControlError::RevisionChanged)
        ));
        assert!(
            runtime
                .management_history()
                .expect("history")
                .receipt(active, request_id, now_ms())
                .action
                .is_none()
        );
        assert_eq!(
            runtime
                .partial_writes
                .management_revision(active, runtime.checkpoint_owner)
                .as_deref(),
            Some(revision.as_str())
        );

        assert_eq!(runtime.snapshot(), before, "observations must preserve the retained payloads");
        assert_eq!(
            lifecycle_summary().expect("cached summary").sampled_at_ms,
            sample.sampled_at_ms,
            "read commands must not republish summary metrics"
        );

        for list in [false, true] {
            let cancelled = tokio::spawn(async move {
                if list {
                    super::super::list_legacy_responsibilities(None, 1).await.map(|_| ())
                } else {
                    responsibility(active).await.map(|_| ())
                }
            });
            let command = tokio::time::timeout(std::time::Duration::from_secs(5), receiver.recv())
                .await
                .expect("query is enqueued promptly")
                .expect("queued cancellable query");
            cancelled.abort();
            assert!(cancelled.await.expect_err("query task cancelled").is_cancelled());
            assert_eq!(
                READ_BUDGET.available_permits(),
                READ_CAPACITY - 1,
                "queued work retains its slot after client cancellation"
            );
            runtime.handle_lifecycle_command(&manager, command).await;
            assert_eq!(READ_BUDGET.available_permits(), READ_CAPACITY);
            assert_eq!(runtime.snapshot(), before);
        }

        let blocked = Uuid::new_v4();
        runtime.restore_management_history(
            Err(super::super::snapshot::SnapshotError::Unsupported),
            Some(super::super::ReplayCleanup::Committed {
                owner: blocked,
                sequence: 42,
            }),
        );
        publish_summary(&runtime, &runtime.partial_writes.lifecycle_summary());
        let blocked_summary = lifecycle_summary().expect("history failure remains observable");
        assert!(!blocked_summary.checkpoint_readable);
        assert_eq!(blocked_summary.checkpoint_owner, Some(blocked));
        assert_eq!(blocked_summary.checkpoint_sequence, Some(42));
        runtime.restore_management_history(Ok(None), None);
        publish_summary(&runtime, &runtime.partial_writes.lifecycle_summary());
        assert!(lifecycle_summary().expect("readable again").checkpoint_readable);

        runtime.replay_readable = false;
        publish_summary(&runtime, &runtime.partial_writes.lifecycle_summary());
        assert!(
            !lifecycle_summary()
                .expect("unreadable summary remains observable")
                .checkpoint_readable
        );
        let (observed, ()) = tokio::join!(responsibility(active), async {
            let command = receiver.recv().await.expect("Get against unreadable checkpoint");
            runtime.handle_lifecycle_command(&manager, command).await;
        });
        assert!(matches!(observed, Err(MrfLifecycleControlError::CheckpointUnreadable)));
        let (listed, ()) = tokio::join!(super::super::list_legacy_responsibilities(None, 1), async {
            let command = receiver.recv().await.expect("List against unreadable checkpoint");
            runtime.handle_lifecycle_command(&manager, command).await;
        });
        assert!(matches!(listed, Err(MrfLifecycleControlError::CheckpointUnreadable)));
        assert_eq!(runtime.snapshot(), before);
        receiver.close();
        assert!(matches!(responsibility(active).await, Err(MrfLifecycleControlError::Unavailable)));
        assert!(
            matches!(lifecycle_summary(), Err(MrfLifecycleControlError::Unavailable)),
            "a stale sample cannot hide shutdown"
        );
        assert_eq!(READ_BUDGET.available_permits(), READ_CAPACITY);

        runtime.replay_readable = true;
        let mut obstacles = Vec::new();
        for disk in super::super::journal_disks().await {
            let path = crate::heal::storage_api::EcstoreDiskAPI::path(disk.as_ref())
                .join(crate::heal::RUSTFS_META_BUCKET)
                .join(HISTORY_PATHS[0]);
            std::fs::create_dir(&path).expect("block history staging");
            obstacles.push(path);
        }
        assert!(!obstacles.is_empty());
        let predecessor = runtime.runtime_checkpoint;
        assert!(matches!(
            runtime.guarded_action(&manager, request(revision.clone(), "operator")).await,
            Err(MrfLifecycleControlError::Persistence)
        ));
        assert!(runtime.replay_readable);
        assert_eq!(runtime.runtime_checkpoint, predecessor);
        assert!(
            runtime
                .management_history()
                .expect("readable")
                .receipt(active, request_id, now_ms())
                .action
                .is_none()
        );
        for path in obstacles {
            std::fs::remove_dir(path).expect("unblock history staging");
        }
        runtime
            .guarded_action(&manager, request(revision.clone(), "operator"))
            .await
            .expect("guarded recheck");
        let after = revision_page(&runtime, None, 256, false).expect("active after recheck");
        assert_eq!(before_page.rows.len(), after.rows.len());
        assert_eq!(before_page.owner, after.owner);
        assert_ne!(before_page.generation, after.generation);
        assert_ne!(after.rows.iter().find(|row| row.id == active).expect("updated row").revision, revision);
        let (owner, sequence) = runtime.runtime_checkpoint.expect("guarded action published a checkpoint");
        runtime
            .guarded_action(&manager, request(revision.clone(), "operator"))
            .await
            .expect("same frozen request");
        assert_eq!(runtime.partial_writes.management_generation(), after.generation);
        assert_eq!(
            runtime.runtime_checkpoint,
            Some((owner, sequence)),
            "replay must not publish another checkpoint"
        );
        assert!(matches!(
            runtime.guarded_action(&manager, request(revision, "different-actor")).await,
            Err(MrfLifecycleControlError::RequestIdConflict)
        ));
        let other = runtime
            .list_unverified_legacy(None, 1)
            .expect("other target")
            .responsibilities[0]
            .responsibility_id;
        let mut reused = request(
            runtime
                .partial_writes
                .management_revision(other, owner)
                .expect("current revision"),
            "operator",
        );
        reused.responsibility_id = other;
        assert!(matches!(
            runtime.guarded_action(&manager, reused).await,
            Err(MrfLifecycleControlError::RequestIdConflict)
        ));
        assert_eq!(runtime.runtime_checkpoint, Some((owner, sequence)));
        assert!(
            runtime
                .management_history()
                .expect("readable history")
                .receipt(other, request_id, now_ms())
                .action
                .is_none()
        );

        let restored = super::super::read_management_history(owner, sequence, runtime.config.journal_max_bytes)
            .await
            .expect("load committed receipt");
        runtime.restore_management_history(
            Err(super::super::snapshot::SnapshotError::Conflict),
            Some(super::super::ReplayCleanup::Committed { owner, sequence }),
        );
        assert!(runtime.management_history().is_err(), "an unreadable companion cannot report absence");
        let mut incoming = runtime.partial_writes.intents().next().expect("existing intent").clone();
        incoming.object = Arc::from("new-during-replay");
        let committed_snapshot = runtime.snapshot();
        assert!(matches!(
            runtime.admit_partial_write(incoming.clone(), None),
            Err(super::super::MrfDurableAdmissionError::Persistence)
        ));
        assert_eq!(runtime.snapshot(), committed_snapshot, "failed admission cannot alter replay ownership");
        assert!(runtime.finish_management_replay().await, "retry reads the same committed companion");
        runtime
            .admit_partial_write(incoming, None)
            .expect("admission resumes after replay");
        assert_eq!(
            runtime.runtime_checkpoint,
            Some((owner, sequence)),
            "readback does not advance the checkpoint"
        );
        let mut history = ManagementHistory::default();
        history.restore(Ok(restored));
        let receipt = history.receipt(active, request_id, now_ms());
        assert_eq!(receipt.actor.as_deref(), Some("operator"));
        assert_eq!(receipt.action.expect("committed recheck").state, "active");
    }

    #[tokio::test]
    async fn management_query_bounds_and_queue_errors_are_explicit() {
        for (cursor, limit) in [(Some(Uuid::nil()), 1), (None, 0), (None, 257)] {
            assert!(matches!(
                list_revisions(cursor, limit, true).await,
                Err(MrfLifecycleControlError::InvalidAction(_))
            ));
        }
        assert!(matches!(
            responsibility(Uuid::nil()).await,
            Err(MrfLifecycleControlError::InvalidAction(_))
        ));
        let (sender, receiver) = mpsc::channel(1);
        sender.try_send(()).expect("fill queue");
        assert!(matches!(
            queue_error(sender.try_send(()).expect_err("full queue")),
            MrfLifecycleControlError::Busy
        ));
        drop(receiver);
        assert!(matches!(
            queue_error(sender.try_send(()).expect_err("closed queue")),
            MrfLifecycleControlError::Unavailable
        ));
        assert_eq!(READ_BUDGET.available_permits(), READ_CAPACITY);
    }
}
