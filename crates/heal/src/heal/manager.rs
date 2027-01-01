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

use crate::heal::{
    outcome::{HealExecutionOutcome, HealTaskOutcome},
    progress::{HealProgress, HealStatistics},
    resume::{
        ReplacementPhase, ReplacementRecoveryBlock, ReplacementRecoveryCandidate, ResumeGc, ResumeManager, ResumeState,
        ResumeUtils, merge_replacement_recovery_candidate, replacement_retry_is_exhausted_active,
    },
    storage::{HealStorageAPI, run_local_metadata},
    task::{HealOptions, HealPriority, HealRequest, HealTask, HealTaskStatus, HealType, demote_to_debug_when},
};
use crate::sys::{HealClock as _, HealInstant, HealRuntime};
use crate::{Error, Result};
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use metrics::{counter, gauge, histogram};
use rustfs_concurrency::WorkloadAdmissionSnapshotProvider;
use rustfs_concurrency::workload::{ForegroundPressure, foreground_pressure};
#[cfg(test)]
use rustfs_concurrency::{AdmissionState, WorkloadClass};
use rustfs_heal_contracts::heal_channel::{
    HealAdmissionDropReason, HealAdmissionReceipt, HealAdmissionResult, HealRequestSource,
};
use rustfs_madmin::heal_commands::HealResultItem;
use std::future::Future;
#[cfg(test)]
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};
#[cfg(test)]
use std::time::Instant;
use std::{
    collections::{BTreeSet, BinaryHeap, HashMap, HashSet},
    sync::{Arc, Mutex as StdMutex, MutexGuard as StdMutexGuard},
    time::{Duration, SystemTime},
};
use tokio::sync::{Mutex, Notify, RwLock};
use tokio_util::sync::CancellationToken;
use tokio_util::task::{TaskTracker, task_tracker::TaskTrackerToken};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use super::{DiskError, Endpoint, HealDiskExt as _, local_disk_map_read};

// Five long-lived loops have fixed receipts; finished dynamic jobs leave the
// tracker immediately. No manager/cache lock is needed by a drain waiter.
type HealWorkerJoin = Shared<BoxFuture<'static, std::result::Result<(), Arc<tokio::task::JoinError>>>>;

struct HealWorkerRegistration {
    open: bool,
    stopping: usize,
    fixed: [Option<HealWorkerJoin>; 5],
}

#[derive(Clone)]
struct HealWorkers {
    registration: Arc<StdMutex<HealWorkerRegistration>>,
    tasks: TaskTracker,
    startup: TaskTracker,
    failed: Arc<AtomicBool>,
}

#[derive(Clone)]
pub(super) struct HealWork {
    owner: HealWorkers,
    _token: TaskTrackerToken,
}

// Each in-flight stop owns its own intent. Dropping one waiter cannot reopen
// startup while another stop still owns the handoff boundary.
struct HealStopIntent(HealWorkers);

impl Drop for HealStopIntent {
    fn drop(&mut self) {
        if let Ok(mut registration) = self.0.registration.lock() {
            registration.stopping -= 1;
            if registration.stopping == 0 && registration.open {
                self.0.startup.reopen();
            }
        }
    }
}

struct HealWorkGuard {
    work: HealWork,
    completed: bool,
}

impl Drop for HealWorkGuard {
    fn drop(&mut self) {
        if !self.completed {
            self.work.owner.failed.store(true, Ordering::Release);
        }
    }
}

impl HealWork {
    fn spawn<F, Fut, T>(&self, work: F) -> tokio::task::JoinHandle<T>
    where
        F: FnOnce(HealWork) -> Fut + Send + 'static,
        Fut: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        // Clone before spawn, while the live parent prevents an empty tracker.
        let guard = HealWorkGuard {
            work: self.clone(),
            completed: false,
        };
        tokio::spawn(async move {
            let mut guard = guard;
            let output = work(guard.work.clone()).await;
            guard.completed = true;
            output
        })
    }
}

impl HealWorkers {
    fn new() -> Self {
        Self {
            registration: Arc::new(StdMutex::new(HealWorkerRegistration {
                open: true,
                stopping: 0,
                fixed: std::array::from_fn(|_| None),
            })),
            tasks: TaskTracker::new(),
            startup: TaskTracker::new(),
            failed: Arc::new(AtomicBool::new(false)),
        }
    }

    fn enter_start(&self) -> Result<(HealWorkGuard, TaskTrackerToken)> {
        let registration = self
            .registration
            .lock()
            .map_err(|_| Error::other("heal worker registration poisoned"))?;
        if !registration.open || registration.stopping != 0 {
            return Err(Error::other("heal manager workers are stopping or terminally closed"));
        }
        Ok((
            HealWorkGuard {
                work: HealWork {
                    owner: self.clone(),
                    _token: self.tasks.token(),
                },
                completed: false,
            },
            self.startup.token(),
        ))
    }

    fn begin_stop(&self) -> Result<HealStopIntent> {
        let mut registration = self
            .registration
            .lock()
            .map_err(|_| Error::other("heal worker registration poisoned"))?;
        registration.stopping += 1;
        self.startup.close();
        Ok(HealStopIntent(self.clone()))
    }

    fn spawn_fixed<F, Fut>(&self, slot: usize, work: F) -> Result<()>
    where
        F: FnOnce(HealWork) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let mut registration = self
            .registration
            .lock()
            .map_err(|_| Error::other("heal worker registration poisoned"))?;
        if !registration.open || registration.fixed[slot].is_some() {
            return Err(Error::other("heal manager loop is closed or already registered"));
        }
        let parent = HealWork {
            owner: self.clone(),
            _token: self.tasks.token(),
        };
        let task = parent.spawn(work);
        registration.fixed[slot] = Some(async move { task.await.map_err(Arc::new) }.boxed().shared());
        Ok(())
    }

    fn close(&self) -> Result<()> {
        let mut registration = self
            .registration
            .lock()
            .map_err(|_| Error::other("heal worker registration poisoned"))?;
        registration.open = false;
        self.tasks.close();
        Ok(())
    }

    async fn wait(&self) -> Result<()> {
        let fixed = {
            let registration = self
                .registration
                .lock()
                .map_err(|_| Error::other("heal worker registration poisoned"))?;
            if registration.open {
                return Err(Error::other("heal worker admission is not closed"));
            }
            registration.fixed.clone()
        };
        let mut join_failed = false;
        for task in fixed.into_iter().flatten() {
            join_failed |= task.await.is_err();
        }
        self.tasks.wait().await;
        if join_failed || self.failed.load(Ordering::Acquire) {
            return Err(Error::other("heal owned worker panicked or was unexpectedly cancelled"));
        }
        Ok(())
    }
}

pub(super) fn spawn_heal_work<F, Fut, T>(parent: Option<&HealWork>, work: F) -> tokio::task::JoinHandle<T>
where
    F: FnOnce(Option<HealWork>) -> Fut + Send + 'static,
    Fut: Future<Output = T> + Send + 'static,
    T: Send + 'static,
{
    match parent {
        Some(parent) => parent.spawn(move |child| work(Some(child))),
        None => tokio::spawn(work(None)),
    }
}

async fn inspect_resume_disk(
    gc: &mut ResumeGc,
    disk: &super::DiskStore,
    admission: Option<&Arc<rustfs_concurrency::adaptive::NodeAdmission>>,
    cancellation: &CancellationToken,
) -> Result<()> {
    run_local_metadata(disk, admission, cancellation, gc.inspect_disk(disk))
        .await?
        .map(|_| ())
}

const KEEP_HEAL_TASK_STATUS_DURATION: Duration = Duration::from_secs(10 * 60);
// Each cache includes alias tokens in its count and byte budget. Eviction
// removes every token sharing a snapshot; neither cache retains repair state.
const MAX_COMPLETED_HEAL_TOKENS: usize = 1024;
const MAX_COMPLETED_HEAL_BYTES: usize = 64 * 1024 * 1024;
const MAX_COMPLETED_HEAL_RESULT_BYTES: usize = 1024 * 1024;
const DISPLACED_HEAL_REASON: &str = "reason=displaced; retry_hint=submit_again";
const LOG_COMPONENT_HEAL: &str = "heal";
const LOG_SUBSYSTEM_DISK_SCANNER: &str = "disk_scanner";
const LOG_SUBSYSTEM_MANAGER: &str = "manager";
const EVENT_HEAL_AUTO_SCAN_STATE: &str = "heal_auto_scan_state";
const EVENT_HEAL_AUTO_SCAN_DISK: &str = "heal_auto_scan_disk";
const EVENT_HEAL_AUTO_SCAN_ENQUEUE: &str = "heal_auto_scan_enqueue";
const EVENT_HEAL_MANAGER_STATE: &str = "heal_manager_state";
const EVENT_HEAL_QUEUE_ADMISSION: &str = "heal_queue_admission";
const EVENT_HEAL_MAINLINE_THROTTLE: &str = "heal_mainline_throttle";
const EVENT_HEAL_SCHEDULER_STATE: &str = "heal_scheduler_state";
const EVENT_HEAL_QUEUE_STATE: &str = "heal_queue_state";
const EVENT_HEAL_UNCLEAN_SHUTDOWN: &str = "heal_unclean_shutdown";
const EVENT_HEAL_RESUME_GC: &str = "heal_resume_gc";
const LEGACY_ROOT_HEAL_PATH: &str = ".";
const MAX_RECOVERABLE_HEAL_RETRIES: u32 = 3;
const MAX_RECOVERABLE_HEAL_RETRY_DELAY: Duration = Duration::from_secs(30);
const RESUME_GC_INTERVAL: Duration = Duration::from_secs(60 * 60);
const BEST_EFFORT_QUEUE_RESERVE_PERCENT: usize = 10;
const BEST_EFFORT_SOURCE_COUNT: usize = 3;

fn is_best_effort_source(source: HealRequestSource) -> bool {
    matches!(
        source,
        HealRequestSource::Scanner | HealRequestSource::AutoHeal | HealRequestSource::ReadRepair
    )
}

fn best_effort_source_quota_index(source: HealRequestSource) -> Option<usize> {
    match source {
        HealRequestSource::Scanner => Some(0),
        HealRequestSource::ReadRepair => Some(1),
        HealRequestSource::AutoHeal => Some(2),
        _ => None,
    }
}

fn best_effort_queue_reserve(queue_capacity: usize) -> usize {
    match queue_capacity {
        0..=2 => 0,
        capacity => (capacity.saturating_mul(BEST_EFFORT_QUEUE_RESERVE_PERCENT) / 100).max(BEST_EFFORT_SOURCE_COUNT),
    }
}

fn best_effort_source_reserves(queue_capacity: usize) -> [usize; BEST_EFFORT_SOURCE_COUNT] {
    let reserve = best_effort_queue_reserve(queue_capacity);
    if reserve == 0 {
        return [0; BEST_EFFORT_SOURCE_COUNT];
    }
    let base = reserve / BEST_EFFORT_SOURCE_COUNT;
    let remainder = reserve % BEST_EFFORT_SOURCE_COUNT;
    [base + usize::from(remainder > 0), base + usize::from(remainder > 1), base]
}

// Admission/scheduler outcomes for per-object requests (Object/Metadata/
// ECDecode) log via demote_to_debug_when! — MRF, autoheal, and scanner
// recovery loops submit those per object, so a full queue or a retry storm
// would otherwise emit one warn! per object (rustfs/rustfs#5716). The
// `rustfs_heal_admission_total` metric and the `heal_queue_state` backlog
// event keep the aggregate signal at operator-visible levels.

#[cfg(test)]
struct RetryOwnershipTestHook {
    task_id: String,
    active_to_retrying_reached: Notify,
    active_to_retrying_release: Notify,
    retrying_to_queue_reached: Notify,
    retrying_to_queue_release: Notify,
}

#[cfg(test)]
static RETRY_OWNERSHIP_TEST_HOOK: LazyLock<Mutex<Option<Arc<RetryOwnershipTestHook>>>> = LazyLock::new(|| Mutex::new(None));

#[cfg(test)]
struct DuplicateAdmissionTestHook {
    request_id: String,
    active_lock_reached: Notify,
    active_lock_release: Notify,
}

#[cfg(test)]
static DUPLICATE_ADMISSION_TEST_HOOK: LazyLock<Mutex<Option<Arc<DuplicateAdmissionTestHook>>>> =
    LazyLock::new(|| Mutex::new(None));

#[cfg(test)]
async fn pause_retry_ownership_transition(task_id: &str, to_queue: bool) {
    let hook = RETRY_OWNERSHIP_TEST_HOOK.lock().await.clone();
    let Some(hook) = hook.filter(|hook| hook.task_id == task_id) else {
        return;
    };
    if to_queue {
        hook.retrying_to_queue_reached.notify_one();
        hook.retrying_to_queue_release.notified().await;
    } else {
        hook.active_to_retrying_reached.notify_one();
        hook.active_to_retrying_release.notified().await;
    }
}

#[cfg(test)]
async fn pause_duplicate_admission_after_active_lock(request_id: &str) {
    let hook = DUPLICATE_ADMISSION_TEST_HOOK.lock().await.clone();
    let Some(hook) = hook.filter(|hook| hook.request_id == request_id) else {
        return;
    };
    hook.active_lock_reached.notify_one();
    hook.active_lock_release.notified().await;
}

type WorkloadSnapshotProviderRef = Arc<dyn WorkloadAdmissionSnapshotProvider + Send + Sync>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct MrfRepairNoticeTarget {
    pub(super) bucket: Arc<str>,
    pub(super) object: Arc<str>,
    pub(super) version_id: Option<[u8; 16]>,
    pub(super) kind: rustfs_common::mrf_channel::MrfKind,
    pub(super) scope: Option<rustfs_common::mrf_channel::MrfScope>,
    pub(super) delete_marker_purge: Option<rustfs_common::mrf_channel::MrfDeleteMarkerPurgeIdentity>,
    pub(super) lease: Option<rustfs_common::mrf_channel::MrfIngressLease>,
    pub(super) durable_anchor: Option<rustfs_common::mrf_channel::MrfDurableRepairAnchor>,
}

#[derive(Debug, Clone)]
struct HealAdmissionDecision {
    result: HealAdmissionResult,
    displaced_request: Option<HealRequest>,
}

impl HealAdmissionDecision {
    const fn new(result: HealAdmissionResult) -> Self {
        Self {
            result,
            displaced_request: None,
        }
    }

    fn accepted_with_displacement(displaced_request: HealRequest) -> Self {
        Self {
            result: HealAdmissionResult::Accepted,
            displaced_request: Some(displaced_request),
        }
    }

    fn displaced_task_id(&self) -> Option<&str> {
        self.displaced_request.as_ref().map(|request| request.id.as_str())
    }
}

fn lock_mrf_repair_notice_targets(
    registry: &StdMutex<HashMap<String, Vec<MrfRepairNoticeTarget>>>,
) -> StdMutexGuard<'_, HashMap<String, Vec<MrfRepairNoticeTarget>>> {
    match registry.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn lock_displaced_terminals(
    registry: &StdMutex<HashMap<String, Arc<CompletedHealStatus>>>,
) -> StdMutexGuard<'_, HashMap<String, Arc<CompletedHealStatus>>> {
    match registry.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

fn lock_admission_telemetry(registry: &StdMutex<HealAdmissionTelemetry>) -> StdMutexGuard<'_, HealAdmissionTelemetry> {
    match registry.lock() {
        Ok(guard) => guard,
        Err(poisoned) => poisoned.into_inner(),
    }
}

#[cfg(test)]
fn record_displaced_terminal(
    registry: &StdMutex<HashMap<String, Arc<CompletedHealStatus>>>,
    request: &HealRequest,
) -> Arc<CompletedHealStatus> {
    record_displaced_terminal_at(registry, request, SystemTime::now())
}

fn record_displaced_terminal_at(
    registry: &StdMutex<HashMap<String, Arc<CompletedHealStatus>>>,
    request: &HealRequest,
    now: SystemTime,
) -> Arc<CompletedHealStatus> {
    let terminal = Arc::new(CompletedHealStatus {
        task_id: request.id.clone(),
        source: request.source,
        outcome: None,
        progress: None,
        retained_bytes: std::sync::OnceLock::new(),
        heal_type: request.heal_type.clone(),
        options: request.options.clone(),
        status: HealTaskStatus::Failed {
            error: format!("heal task displaced by a higher-priority request ({DISPLACED_HEAL_REASON})"),
        },
        result_items_truncated: false,
        completed_at: now,
        seqed_items: Vec::new(),
        next_seq: 0,
        min_seq: 0,
    });
    let mut terminals = lock_displaced_terminals(registry);
    prune_completed_heal_statuses_at(&mut terminals, now);
    terminals.insert(request.id.clone(), Arc::clone(&terminal));
    prune_completed_heal_statuses_at(&mut terminals, now);
    terminal
}

#[cfg(test)]
async fn remove_displaced_task_aliases(
    aliases: &Arc<Mutex<HashMap<String, HealTaskAlias>>>,
    terminals: &StdMutex<HashMap<String, Arc<CompletedHealStatus>>>,
    task_id: &str,
    terminal: &Arc<CompletedHealStatus>,
) {
    remove_displaced_task_aliases_at(aliases, terminals, task_id, terminal, SystemTime::now()).await;
}

async fn remove_displaced_task_aliases_at(
    aliases: &Arc<Mutex<HashMap<String, HealTaskAlias>>>,
    terminals: &StdMutex<HashMap<String, Arc<CompletedHealStatus>>>,
    task_id: &str,
    terminal: &Arc<CompletedHealStatus>,
    now: SystemTime,
) {
    let mut aliases = aliases.lock().await;
    let alias_ids = aliases
        .iter()
        .filter_map(|(alias_id, alias)| (alias.task_id == task_id).then_some(alias_id.clone()))
        .collect::<Vec<_>>();
    let mut displaced_terminals = lock_displaced_terminals(terminals);
    prune_completed_heal_statuses_at(&mut displaced_terminals, now);
    if displaced_terminals
        .get(task_id)
        .is_some_and(|current| Arc::ptr_eq(current, terminal))
    {
        for alias_id in alias_ids {
            displaced_terminals.insert(alias_id, Arc::clone(terminal));
        }
    }
    prune_completed_heal_statuses_at(&mut displaced_terminals, now);
    aliases.retain(|alias_id, alias| alias_id != task_id && alias.task_id != task_id);
}

async fn remove_task_aliases_for_task(registry: &Arc<Mutex<HashMap<String, HealTaskAlias>>>, task_id: &str) {
    registry
        .lock()
        .await
        .retain(|alias_id, alias| alias_id != task_id && alias.task_id != task_id);
}

// Callers hold active ownership until publication. Lock order is active ->
// retrying (when needed) -> aliases -> completed; queries release aliases
// before looking up active state. Publishing aliases before removing their
// mapping keeps both an already-resolved token and a new lookup valid.
#[cfg(test)]
async fn publish_completed_heal(
    completed_heals: &Mutex<HashMap<String, Arc<CompletedHealStatus>>>,
    task_aliases: &Mutex<HashMap<String, HealTaskAlias>>,
    task_id: &str,
    completed: CompletedHealStatus,
    terminal: bool,
) {
    publish_completed_heal_at(completed_heals, task_aliases, task_id, completed, terminal, SystemTime::now()).await;
}

async fn publish_completed_heal_at(
    completed_heals: &Mutex<HashMap<String, Arc<CompletedHealStatus>>>,
    task_aliases: &Mutex<HashMap<String, HealTaskAlias>>,
    task_id: &str,
    completed: CompletedHealStatus,
    terminal: bool,
    now: SystemTime,
) {
    let completed = Arc::new(completed);
    completed.retained_bytes();
    let mut aliases = task_aliases.lock().await;
    let mut retained = completed_heals.lock().await;
    if let Some(previous) = retained.get(task_id).cloned() {
        for entry in retained.values_mut().filter(|entry| Arc::ptr_eq(entry, &previous)) {
            *entry = Arc::clone(&completed);
        }
    }
    retained.insert(task_id.to_owned(), Arc::clone(&completed));
    if terminal {
        for (alias_id, _) in aliases.iter().filter(|(_, alias)| alias.task_id == task_id) {
            retained.insert(alias_id.clone(), Arc::clone(&completed));
        }
        aliases.retain(|alias_id, alias| alias_id != task_id && alias.task_id != task_id);
    }
    prune_completed_heal_statuses_at(&mut retained, now);
    drop(retained);
    drop(aliases);
    if terminal && rustfs_heal_contracts::completion::has_heal_completion_observers() {
        // Publish the canonical terminal only after ownership settles. Retrying
        // attempts and command success are not object completion observations.
        let outcome = completed.outcome.as_deref();
        let object = outcome
            .filter(|outcome| completed.heal_type.is_per_object() && !outcome.objects_truncated && outcome.objects.len() == 1)
            .and_then(|outcome| outcome.objects.front())
            .map(|object| {
                let quorum_selected_data_dir = object.quorum_selected_data_dir.filter(|generation| !generation.is_nil());
                crate::heal::outcome::HealObjectReceipt {
                    identity: object.identity.clone(),
                    disposition: object.disposition.clone(),
                    quorum_selected_data_dir,
                    deep_check_observed: object.deep_check_observed
                        && quorum_selected_data_dir.is_some()
                        && !completed.options.dry_run
                        && matches!(completed.status, HealTaskStatus::Completed)
                        && outcome.is_some_and(|outcome| outcome.execution == HealExecutionOutcome::Completed),
                }
            });
        rustfs_heal_contracts::completion::publish_heal_completion(rustfs_heal_contracts::completion::HealCompletion {
            task_id: task_id.to_owned(),
            scan_mode: completed.options.scan_mode,
            dry_run: completed.options.dry_run,
            execution: outcome.map(|outcome| outcome.execution),
            object,
        });
    }
}

#[derive(Debug, Clone)]
pub struct HealTaskReport {
    /// Options used by the task, when retained by the state source.
    pub options: Option<HealOptions>,
    pub outcome: Option<Arc<HealTaskOutcome>>,
    pub status: HealTaskStatus,
    pub result_items: Vec<HealResultItem>,
    pub result_items_truncated: bool,
    pub progress: Option<HealProgress>,
    /// Cursor for incremental consumption: sequence number of the next item
    /// to be produced. `0` on reports from sources without sequencing.
    pub next_seq: u64,
    /// Oldest sequence still retained (`0` together with `next_seq` when
    /// sequencing is unavailable).
    pub min_seq: u64,
}

/// Report from a live task, honoring the client's incremental cursor.
async fn active_task_report(task: &HealTask, since: Option<u64>) -> HealTaskReport {
    let window = task.get_result_items_since(since).await;
    HealTaskReport {
        options: Some(task.options.clone()),
        status: task.get_status().await,
        outcome: Some(Arc::new(task.get_outcome().await)),
        result_items: window.items,
        // The legacy flag stays set once anything was evicted; a lagging
        // incremental cursor additionally marks this response truncated so
        // the client knows to restart from `min_seq`.
        result_items_truncated: task.result_items_truncated() || window.lagged,
        progress: Some(task.get_progress().await),
        next_seq: window.next_seq,
        min_seq: window.min_seq,
    }
}

fn empty_task_report(status: HealTaskStatus) -> HealTaskReport {
    HealTaskReport {
        options: None,
        outcome: None,
        status,
        result_items: Vec::new(),
        result_items_truncated: false,
        progress: None,
        next_seq: 0,
        min_seq: 0,
    }
}

fn empty_task_report_with_options(status: HealTaskStatus, options: HealOptions) -> HealTaskReport {
    HealTaskReport {
        options: Some(options),
        ..empty_task_report(status)
    }
}

fn completed_task_report(completed: &CompletedHealStatus, since: Option<u64>) -> HealTaskReport {
    let mut lagged = false;
    let result_items = match since {
        None => completed.seqed_items.iter().map(|(_, item)| item.clone()).collect(),
        Some(cursor) => {
            if cursor.saturating_add(1) < completed.min_seq {
                lagged = true;
            }
            completed
                .seqed_items
                .iter()
                .filter(|(seq, _)| *seq > cursor)
                .map(|(_, item)| item.clone())
                .collect()
        }
    };
    HealTaskReport {
        options: Some(completed.options.clone()),
        status: completed.status.clone(),
        outcome: completed.outcome.clone(),
        result_items,
        result_items_truncated: completed.result_items_truncated || lagged,
        progress: completed.progress.clone(),
        next_seq: completed.next_seq,
        min_seq: completed.min_seq,
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HealPriorityCounts {
    pub low: u64,
    pub normal: u64,
    pub high: u64,
    pub urgent: u64,
}

impl HealPriorityCounts {
    fn increment(&mut self, priority: HealPriority) {
        match priority {
            HealPriority::Low => self.low += 1,
            HealPriority::Normal => self.normal += 1,
            HealPriority::High => self.high += 1,
            HealPriority::Urgent => self.urgent += 1,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HealSourceCounts {
    pub scanner: u64,
    pub admin: u64,
    pub auto_heal: u64,
    pub internal: u64,
    pub read_repair: u64,
    #[serde(default)]
    pub mrf: u64,
}

impl HealSourceCounts {
    fn increment(&mut self, source: HealRequestSource) {
        match source {
            HealRequestSource::Scanner => self.scanner += 1,
            HealRequestSource::Admin => self.admin += 1,
            HealRequestSource::AutoHeal => self.auto_heal += 1,
            HealRequestSource::Internal => self.internal += 1,
            HealRequestSource::ReadRepair => self.read_repair += 1,
            HealRequestSource::Mrf => self.mrf += 1,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HealAdmissionTelemetry {
    pub accepted: u64,
    pub merged: u64,
    pub full: u64,
    pub dropped: u64,
    pub duplicate: u64,
    pub overlap_rejected: u64,
    pub displaced: u64,
    pub force_start: u64,
    pub max_start_duration_micros: u64,
    pub max_lock_phase_micros: u64,
}

impl HealAdmissionTelemetry {
    fn record(&mut self, observation: HealAdmissionObservation) {
        match observation.result {
            HealAdmissionResult::Accepted => self.accepted = self.accepted.saturating_add(1),
            HealAdmissionResult::Merged => self.merged = self.merged.saturating_add(1),
            HealAdmissionResult::Full => self.full = self.full.saturating_add(1),
            HealAdmissionResult::Dropped(_) => self.dropped = self.dropped.saturating_add(1),
        }
        if observation.context == "duplicate" {
            self.duplicate = self.duplicate.saturating_add(1);
        }
        if observation.context == "overlap_rejected" {
            self.overlap_rejected = self.overlap_rejected.saturating_add(1);
        }
        if observation.displaced {
            self.displaced = self.displaced.saturating_add(1);
        }
        if observation.force_start {
            self.force_start = self.force_start.saturating_add(1);
        }
        self.max_start_duration_micros = self
            .max_start_duration_micros
            .max(duration_micros_saturated(observation.start_duration));
        self.max_lock_phase_micros = self
            .max_lock_phase_micros
            .max(duration_micros_saturated(observation.lock_timing.phase));
    }
}

#[derive(Debug, Clone, Copy)]
struct HealAdmissionLockTiming {
    phase: Duration,
    wait: Duration,
    hold: Duration,
}

impl HealAdmissionLockTiming {
    // Called after the last outer admission guard is released. forceStart's
    // cancellation gap stays in phase, outside the accumulated guard intervals.
    fn finish(
        runtime: &HealRuntime,
        phase_started: HealInstant,
        acquired: HealInstant,
        wait: Duration,
        previous_hold: Duration,
    ) -> Self {
        let released = runtime.now_instant();
        Self {
            phase: released.duration_since(phase_started),
            wait,
            hold: previous_hold + released.duration_since(acquired),
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct HealAdmissionObservation {
    source: HealRequestSource,
    result: HealAdmissionResult,
    context: &'static str,
    force_start: bool,
    displaced: bool,
    start_duration: Duration,
    lock_timing: HealAdmissionLockTiming,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HealOperationsSnapshot {
    pub queue_length: u64,
    pub active_tasks: u64,
    pub retrying_tasks: u64,
    pub queued_by_priority: HealPriorityCounts,
    pub active_by_priority: HealPriorityCounts,
    pub retrying_by_priority: HealPriorityCounts,
    pub queued_by_source: HealSourceCounts,
    pub active_by_source: HealSourceCounts,
    pub retrying_by_source: HealSourceCounts,
    #[serde(default)]
    pub admission: HealAdmissionTelemetry,
}

fn usize_to_u64_saturated(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

fn duration_micros_saturated(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn heal_type_matches_path(heal_type: &HealType, heal_path: &str) -> bool {
    let heal_path = heal_path.trim_matches('/');
    if heal_path.is_empty() || heal_path == LEGACY_ROOT_HEAL_PATH {
        return matches!(heal_type, HealType::Cluster);
    }

    match heal_type {
        HealType::Cluster => false,
        HealType::Object { bucket, object, .. }
        | HealType::Metadata { bucket, object }
        | HealType::ECDecode { bucket, object, .. }
        | HealType::DeleteMarkerPurge { bucket, object, .. } => heal_path_matches_bucket_child(heal_path, bucket, object),
        HealType::Bucket { bucket } => heal_path == bucket,
        HealType::Prefix { bucket, prefix } => heal_path_matches_bucket_child(heal_path, bucket, prefix),
        HealType::ErasureSet { set_disk_id, .. } => heal_path == set_disk_id,
    }
}

fn heal_path_matches_bucket_child(heal_path: &str, bucket: &str, child: &str) -> bool {
    heal_path == bucket || heal_path == format!("{bucket}/{child}").trim_matches('/')
}

fn publish_active_heal_count(active_heals: &HashMap<String, Arc<HealTask>>) {
    crate::set_heal_active_tasks(active_heals.len());
}

fn publish_heal_queue_length(queue: &PriorityHealQueue) {
    crate::set_heal_queue_length(queue.len());
}

fn active_heal_for_dedup_key(active_heals: &HashMap<String, Arc<HealTask>>, key: &str) -> Option<String> {
    active_heals
        .iter()
        .find(|(_, task)| {
            PriorityHealQueue::make_dedup_key_for_owner(
                &task.heal_type,
                &task.options,
                task.source,
                task.expected_mrf_bucket_incarnation_id,
            ) == key
        })
        .map(|(task_id, _)| task_id.clone())
}

fn request_matches_task(request: &HealRequest, task: &HealTask) -> bool {
    request.heal_type == task.heal_type
        && request.bucket_incarnation_id == task.bucket_incarnation_id
        && request.expected_mrf_bucket_incarnation_id == task.expected_mrf_bucket_incarnation_id
        && request.options == task.options
        && request.priority == task.priority
        && request.source == task.source
        && request.retry_attempts == task.retry_attempts
        && request.heal_endpoints == task.heal_endpoints
        && task.unclean_pool_metadata_disks.is_empty()
}

fn request_matches_request(request: &HealRequest, existing: &HealRequest) -> bool {
    request.heal_type == existing.heal_type
        && request.bucket_incarnation_id == existing.bucket_incarnation_id
        && request.expected_mrf_bucket_incarnation_id == existing.expected_mrf_bucket_incarnation_id
        && request.options == existing.options
        && request.priority == existing.priority
        && request.source == existing.source
        && request.force_start == existing.force_start
        && request.retry_attempts == existing.retry_attempts
        && request.heal_endpoints == existing.heal_endpoints
}

fn retrying_heal_for_dedup_key(retrying_heals: &HashMap<String, RetryingHeal>, key: &str) -> Option<String> {
    retrying_heals
        .iter()
        .find(|(_, retrying)| PriorityHealQueue::make_dedup_key(&retrying.request) == key)
        .map(|(task_id, _)| task_id.clone())
}

fn completed_status_is_retrying(status: &HealTaskStatus) -> bool {
    matches!(status, HealTaskStatus::Retrying { .. })
}

fn automatic_replacement_grace_deadline(task: &HealTask, result: &Result<()>) -> Option<u64> {
    if task.source != HealRequestSource::AutoHeal
        || !matches!(task.heal_type, HealType::ErasureSet { .. })
        || task.heal_endpoints.is_empty()
    {
        return None;
    }
    match result {
        Err(Error::DanglingDeleteDeferred { retry_not_before }) => Some(*retry_not_before),
        _ => None,
    }
}

fn retry_budget_for_result(task: &HealTask, result: &Result<()>, retryable_batch_failure: bool) -> Option<(Duration, String)> {
    let Err(err) = result else {
        return None;
    };
    if let Some(retry_not_before) = automatic_replacement_grace_deadline(task, result) {
        // This typed result is emitted only while the durable generation has
        // retry budget. A storage grace period is waiting, not a failed attempt.
        let now = task.runtime().now_unix_secs();
        let delay = Duration::from_secs(retry_not_before.saturating_sub(now));
        // Persisted deadlines are untrusted. Reject a duration that the
        // monotonic timer cannot represent instead of panicking in sleep.
        task.runtime().now_instant().checked_add(delay)?;
        return Some((delay, err.to_string()));
    }
    let max_retries = if err.is_slow_down() {
        12
    } else {
        MAX_RECOVERABLE_HEAL_RETRIES
    };
    if task.retry_attempts >= max_retries {
        return None;
    }
    // Admin traversals already exhaust their per-object retries. Restarting
    // the whole traversal under the same token discards those receipts and
    // reports previously repaired objects as unchanged on the next scan.
    if task.has_batch_failure() && (task.source == HealRequestSource::Admin || !retryable_batch_failure) {
        return None;
    }

    let error = err.to_string();
    // Batch aggregation preserves the typed classification in its counters,
    // while the returned task error retains only the first error's display text.
    let retryable_batch_result = retryable_batch_failure && matches!(err, Error::TaskExecutionFailed { .. });
    if !retryable_batch_result && !err.is_recoverable_heal() {
        return None;
    }

    let retry_attempt = task.retry_attempts.saturating_add(1);
    let delay = recoverable_heal_retry_delay(retry_attempt);
    Some((delay, error))
}

#[cfg(test)]
fn retry_request_for_result(task: &HealTask, result: &Result<()>) -> Option<(HealRequest, Duration, String)> {
    let (delay, error) = retry_budget_for_result(task, result, false)?;
    let mut request = task.retry_request();
    if automatic_replacement_grace_deadline(task, result).is_some() {
        request.retry_attempts = task.retry_attempts;
    }
    Some((request, delay, error))
}

async fn retry_request_for_result_with_budget(task: &HealTask, result: &Result<()>) -> Option<(HealRequest, Duration, String)> {
    let retryable_batch_failure = task.batch_failure_is_retryable().await;
    let (delay, error) = retry_budget_for_result(task, result, retryable_batch_failure)?;
    let mut request = match task.retry_request_with_remaining_timeout().await {
        Ok(request) => request,
        Err(err) => {
            debug!(
                target: "rustfs::heal::manager",
                event = EVENT_HEAL_QUEUE_ADMISSION,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MANAGER,
                task_id = %task.id,
                error = %err,
                result = "retry_budget_exhausted",
                "Heal retry admission decided"
            );
            return None;
        }
    };
    if automatic_replacement_grace_deadline(task, result).is_some() {
        request.retry_attempts = task.retry_attempts;
    }
    Some((request, delay, error))
}

fn recoverable_heal_retry_delay(retry_attempt: u32) -> Duration {
    let retry_attempt = retry_attempt.clamp(1, 5);
    let delay = Duration::from_secs(2_u64.saturating_pow(retry_attempt));
    delay.min(MAX_RECOVERABLE_HEAL_RETRY_DELAY)
}

/// Heal config
/// HS-06 admin overlap policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum HealOverlapPolicy {
    /// Merge equivalent admin starts; reject different overlapping admin scopes.
    #[default]
    Merge,
    /// Return a typed already-running / overlapping-paths rejection like
    /// madmin's ErrHealAlreadyRunning / ErrHealOverlappingPaths.
    MinioError,
}

/// S3 key bytes are already decoded at the request boundary. An object name
/// denotes one key, while a prefix (including the bucket's empty prefix) is a range.
fn heal_type_path_view(heal_type: &HealType) -> Option<(&str, &str, bool)> {
    match heal_type {
        HealType::Bucket { bucket } => Some((bucket, "", true)),
        HealType::Prefix { bucket, prefix } => Some((bucket, prefix, true)),
        HealType::Object { bucket, object, .. }
        | HealType::Metadata { bucket, object }
        | HealType::ECDecode { bucket, object, .. }
        | HealType::DeleteMarkerPurge { bucket, object, .. } => Some((bucket, object, false)),
        HealType::Cluster | HealType::ErasureSet { .. } => None,
    }
}

/// How two heal paths relate for the admin overlap check (HS-06).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum OverlapVerdict {
    /// Distinct targets: no conflict.
    Disjoint,
    /// Same target: an identical heal is already in flight.
    SameTarget,
    /// One target contains the other.
    Overlapping,
}

fn heal_scope_indices(heal_type: &HealType, options: &HealOptions) -> (Option<usize>, Option<usize>) {
    if let HealType::ErasureSet { set_disk_id, .. } = heal_type
        && let Ok((pool, set)) = super::utils::parse_set_disk_id(set_disk_id)
    {
        return (Some(pool), Some(set));
    }
    (options.pool_index, options.set_index)
}

fn heal_scopes_overlap(
    left: &HealType,
    left_options: &HealOptions,
    right: &HealType,
    right_options: &HealOptions,
) -> OverlapVerdict {
    let left_scope = heal_scope_indices(left, left_options);
    let right_scope = heal_scope_indices(right, right_options);
    if matches!((left_scope.0, right_scope.0), (Some(a), Some(b)) if a != b)
        || matches!((left_scope.1, right_scope.1), (Some(a), Some(b)) if a != b)
    {
        return OverlapVerdict::Disjoint;
    }

    let overlaps = match (left, right) {
        (HealType::Cluster, _) | (_, HealType::Cluster) => true,
        // Erasure-set tasks also repair the set's structure, even if their
        // bucket lists are disjoint. An empty list means every bucket.
        (HealType::ErasureSet { .. }, HealType::ErasureSet { .. }) => true,
        (HealType::ErasureSet { buckets, .. }, other) | (other, HealType::ErasureSet { buckets, .. }) => {
            buckets.is_empty()
                || heal_type_path_view(other).is_some_and(|(bucket, _, _)| buckets.iter().any(|candidate| candidate == bucket))
        }
        _ => {
            matches!((heal_type_path_view(left), heal_type_path_view(right)),
                (Some((lb, lp, left_prefix)), Some((rb, rp, right_prefix)))
                    if lb == rb && (lp == rp || (left_prefix && rp.starts_with(lp)) || (right_prefix && lp.starts_with(rp))))
        }
    };
    if !overlaps {
        OverlapVerdict::Disjoint
    } else if left == right && left_scope == right_scope {
        OverlapVerdict::SameTarget
    } else {
        // Versions of the same object share xl.meta and are not independent
        // owners, but different versions must never merge into one receipt.
        OverlapVerdict::Overlapping
    }
}

fn admin_heal_options_compatible(left: &HealOptions, right: &HealOptions) -> bool {
    // The scheduler fills and consumes the timeout budget. It is execution
    // state, not a reason to discard an otherwise equivalent owner's token.
    left.scan_mode == right.scan_mode
        && left.remove_corrupted == right.remove_corrupted
        && left.recreate_missing == right.recreate_missing
        && left.update_parity == right.update_parity
        && left.recursive == right.recursive
        && left.dry_run == right.dry_run
        && left.no_lock == right.no_lock
}

fn merge_admin_options_for_pending_request(
    existing_source: HealRequestSource,
    existing_options: &HealOptions,
    incoming_options: &HealOptions,
) -> HealOptions {
    let mut merged = existing_options.merge_strongest(incoming_options);
    if existing_source == HealRequestSource::Admin && existing_options.timeout.is_some() {
        // Never refund a consumed Admin timeout budget on duplicate merge.
        merged.timeout = existing_options.timeout;
    }
    merged
}

fn merge_queued_admin_options(
    queue: &mut PriorityHealQueue,
    task_id: &str,
    incoming_options: &HealOptions,
    incoming_priority: HealPriority,
) {
    let mut items = std::mem::take(&mut queue.heap).into_vec();
    if let Some(item) = items.iter_mut().find(|item| item.request.id == task_id) {
        item.request.options =
            merge_admin_options_for_pending_request(item.request.source, &item.request.options, incoming_options);
        let upgraded_priority = item.priority.max(incoming_priority);
        item.priority = upgraded_priority;
        item.request.priority = upgraded_priority;
    }
    queue.heap = BinaryHeap::from(items);
}

fn replacement_request_compatible(
    request: &HealRequest,
    owner_type: &HealType,
    owner_options: &HealOptions,
    owner_source: HealRequestSource,
) -> bool {
    request.source == HealRequestSource::AutoHeal
        && owner_source == HealRequestSource::AutoHeal
        && matches!(request.heal_type, HealType::ErasureSet { .. })
        && request.heal_type == *owner_type
        && request.options.pool_index == owner_options.pool_index
        && request.options.set_index == owner_options.set_index
        && admin_heal_options_compatible(&request.options, owner_options)
}

fn admin_overlap_rejection(
    request: &HealRequest,
    owner_type: &HealType,
    owner_options: &HealOptions,
    owner_source: HealRequestSource,
    policy: HealOverlapPolicy,
) -> Option<HealAdmissionDropReason> {
    if request.source != HealRequestSource::Admin
        || (policy == HealOverlapPolicy::Merge && owner_source != HealRequestSource::Admin)
    {
        return None;
    }
    match heal_scopes_overlap(&request.heal_type, &request.options, owner_type, owner_options) {
        OverlapVerdict::Disjoint => None,
        OverlapVerdict::SameTarget
            if policy == HealOverlapPolicy::Merge && admin_heal_options_compatible(&request.options, owner_options) =>
        {
            None
        }
        OverlapVerdict::SameTarget => Some(HealAdmissionDropReason::AlreadyRunning),
        OverlapVerdict::Overlapping => Some(HealAdmissionDropReason::OverlappingPaths),
    }
}

#[derive(Debug, Clone)]
pub struct HealConfig {
    /// Whether to enable auto heal
    pub enable_auto_heal: bool,
    /// Heal interval
    pub heal_interval: Duration,
    /// Maximum concurrent heal tasks
    pub max_concurrent_heals: usize,
    /// Maximum concurrent heal tasks allowed for a single erasure set
    pub max_concurrent_per_set: usize,
    /// Aggregate task execution timeout across recoverable retries
    pub task_timeout: Duration,
    /// Queue size
    pub queue_size: usize,
    /// Whether duplicate low-priority requests should merge into an existing queued request.
    pub low_priority_merge_enable: bool,
    /// Whether low-priority requests may be dropped when the queue is full.
    pub low_priority_drop_when_full: bool,
    /// Whether notify-driven scheduler wakeups are enabled.
    pub event_driven_scheduler_enable: bool,
    /// Merge equivalent admin starts by default; reject different overlapping
    /// scopes. The strict policy also rejects equivalent requests.
    pub overlap_policy: HealOverlapPolicy,
    /// Whether per-set bulkhead scheduling is enabled.
    pub set_bulkhead_enable: bool,
    /// Whether erasure-set page parallelism is enabled.
    pub page_parallel_enable: bool,
    /// Whether foreground pressure delays best-effort starts and paces running admin work.
    pub mainline_throttle_enable: bool,
    /// Foreground read utilization high watermark for start admission and admin pacing.
    pub mainline_read_utilization_high_percent: usize,
    /// Foreground write utilization high watermark for start admission and admin pacing.
    pub mainline_write_utilization_high_percent: usize,
    /// Start recheck interval; running admin pacing caps each holder's pause at one second.
    pub mainline_max_sleep: Duration,
}

impl Default for HealConfig {
    fn default() -> Self {
        let queue_size: usize =
            rustfs_utils::get_env_usize(rustfs_config::ENV_HEAL_QUEUE_SIZE, rustfs_config::DEFAULT_HEAL_QUEUE_SIZE);
        let heal_interval = Duration::from_secs(rustfs_utils::get_env_u64(
            rustfs_config::ENV_HEAL_INTERVAL_SECS,
            rustfs_config::DEFAULT_HEAL_INTERVAL_SECS,
        ));
        let enable_auto_heal =
            rustfs_utils::get_env_bool(rustfs_config::ENV_HEAL_AUTO_HEAL_ENABLE, rustfs_config::DEFAULT_HEAL_AUTO_HEAL_ENABLE);
        let task_timeout = Duration::from_secs(rustfs_utils::get_env_u64(
            rustfs_config::ENV_HEAL_TASK_TIMEOUT_SECS,
            rustfs_config::DEFAULT_HEAL_TASK_TIMEOUT_SECS,
        ));
        let max_concurrent_heals = rustfs_utils::get_env_usize(
            rustfs_config::ENV_HEAL_MAX_CONCURRENT_HEALS,
            rustfs_config::DEFAULT_HEAL_MAX_CONCURRENT_HEALS,
        );
        let max_concurrent_per_set = rustfs_utils::get_env_usize(
            rustfs_config::ENV_HEAL_MAX_CONCURRENT_PER_SET,
            rustfs_config::DEFAULT_HEAL_MAX_CONCURRENT_PER_SET,
        );
        let low_priority_merge_enable = rustfs_utils::get_env_bool(
            rustfs_config::ENV_HEAL_LOW_PRIORITY_MERGE_ENABLE,
            rustfs_config::DEFAULT_HEAL_LOW_PRIORITY_MERGE_ENABLE,
        );
        let low_priority_drop_when_full = rustfs_utils::get_env_bool(
            rustfs_config::ENV_HEAL_LOW_PRIORITY_DROP_WHEN_FULL,
            rustfs_config::DEFAULT_HEAL_LOW_PRIORITY_DROP_WHEN_FULL,
        );
        let event_driven_scheduler_enable = rustfs_utils::get_env_bool(
            rustfs_config::ENV_HEAL_EVENT_DRIVEN_SCHEDULER_ENABLE,
            rustfs_config::DEFAULT_HEAL_EVENT_DRIVEN_SCHEDULER_ENABLE,
        );
        let overlap_policy =
            match rustfs_utils::get_env_str(rustfs_config::ENV_HEAL_OVERLAP_POLICY, rustfs_config::DEFAULT_HEAL_OVERLAP_POLICY)
                .to_lowercase()
                .as_str()
            {
                "minio_error" => HealOverlapPolicy::MinioError,
                _ => HealOverlapPolicy::Merge,
            };
        let set_bulkhead_enable = rustfs_utils::get_env_bool(
            rustfs_config::ENV_HEAL_SET_BULKHEAD_ENABLE,
            rustfs_config::DEFAULT_HEAL_SET_BULKHEAD_ENABLE,
        );
        let page_parallel_enable = rustfs_utils::get_env_bool(
            rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE,
            rustfs_config::DEFAULT_HEAL_PAGE_PARALLEL_ENABLE,
        );
        let mainline_throttle_enable = rustfs_utils::get_env_bool(
            rustfs_config::ENV_HEAL_MAINLINE_THROTTLE_ENABLE,
            rustfs_config::DEFAULT_HEAL_MAINLINE_THROTTLE_ENABLE,
        );
        let mainline_read_utilization_high_percent = rustfs_utils::get_env_usize(
            rustfs_config::ENV_HEAL_MAINLINE_READ_UTILIZATION_HIGH_PERCENT,
            rustfs_config::DEFAULT_HEAL_MAINLINE_READ_UTILIZATION_HIGH_PERCENT,
        )
        .min(100);
        let mainline_write_utilization_high_percent = rustfs_utils::get_env_usize(
            rustfs_config::ENV_HEAL_MAINLINE_WRITE_UTILIZATION_HIGH_PERCENT,
            rustfs_config::DEFAULT_HEAL_MAINLINE_WRITE_UTILIZATION_HIGH_PERCENT,
        )
        .min(100);
        let mainline_max_sleep = Duration::from_millis(rustfs_utils::get_env_u64(
            rustfs_config::ENV_HEAL_MAINLINE_MAX_SLEEP_MS,
            rustfs_config::DEFAULT_HEAL_MAINLINE_MAX_SLEEP_MS,
        ));
        Self {
            enable_auto_heal,
            heal_interval,        // 10 seconds
            max_concurrent_heals, // max 4,
            max_concurrent_per_set: std::cmp::min(max_concurrent_heals.max(1), max_concurrent_per_set.max(1)),
            task_timeout, // 5 minutes
            queue_size,
            low_priority_merge_enable,
            low_priority_drop_when_full,
            event_driven_scheduler_enable,
            overlap_policy,
            set_bulkhead_enable,
            page_parallel_enable,
            mainline_throttle_enable,
            mainline_read_utilization_high_percent,
            mainline_write_utilization_high_percent,
            mainline_max_sleep,
        }
    }
}

/// Heal state
#[derive(Debug, Default)]
pub struct HealState {
    /// Whether running
    pub is_running: bool,
    /// Current heal cycle
    pub current_cycle: u64,
    /// Last heal time
    pub last_heal_time: Option<SystemTime>,
    /// Total healed objects
    pub total_healed_objects: u64,
    /// Total heal failures
    pub total_heal_failures: u64,
    /// Current active heal tasks
    pub active_heal_count: usize,
}

type PoolMetadataDisks = Vec<(String, Uuid)>;

/// Recovery payloads follow private queue and retry ownership without changing
/// the public request type. Active tasks take their payload out of this map.
#[derive(Clone, Default)]
struct QueuedPoolMetadata(Arc<StdMutex<PoolMetadataRequests>>);

#[derive(Default)]
struct PoolMetadataRequests {
    disks: HashMap<String, PoolMetadataDisks>,
    deferred: BTreeSet<String>,
}

impl PoolMetadataRequests {
    fn insert(&mut self, id: String, disks: PoolMetadataDisks) {
        self.disks.insert(id, disks);
    }

    fn remove(&mut self, id: &str) -> Option<PoolMetadataDisks> {
        self.deferred.remove(id);
        self.disks.remove(id)
    }

    fn contains_key(&self, id: &str) -> bool {
        self.disks.contains_key(id)
    }
}

impl QueuedPoolMetadata {
    fn lock(&self) -> StdMutexGuard<'_, PoolMetadataRequests> {
        self.0.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// A displaced startup repair still needs to run. Hold the same request
    /// in the retry queue until there is capacity, without charging a retry.
    fn defer_displaced(&self, request: &HealRequest, retrying: &mut HashMap<String, RetryingHeal>) -> bool {
        let mut pending = self.lock();
        if !pending.contains_key(&request.id) {
            return false;
        }
        pending.deferred.insert(request.id.clone());
        retrying.insert(
            request.id.clone(),
            RetryingHeal {
                request: request.clone(),
                error: "Waiting for heal queue capacity after displacement".to_string(),
                cancel_token: CancellationToken::new(),
            },
        );
        true
    }
}

/// Heal manager
pub struct HealManager {
    workers: HealWorkers,
    /// Heal config
    config: Arc<RwLock<HealConfig>>,
    /// Heal state
    state: Arc<RwLock<HealState>>,
    /// Active heal tasks
    active_heals: Arc<Mutex<HashMap<String, Arc<HealTask>>>>,
    quorum_cooldowns: Arc<scheduler::QuorumCooldowns>,
    /// Heal queue (priority-based)
    heal_queue: Arc<Mutex<PriorityHealQueue>>,
    /// Recently completed heal statuses retained for status queries. Values
    /// are shared so the lookup helper can hand a completed entry to a
    /// caller without cloning the retained result window.
    completed_heals: Arc<Mutex<HashMap<String, Arc<CompletedHealStatus>>>>,
    /// Terminals for requests removed by priority displacement. An Accepted
    /// task ID remains queryable for the same process lifetime and the normal
    /// ten-minute status TTL; clients should treat `reason=displaced` as a
    /// terminal result and submit a fresh request. This sidecar is synchronous
    /// so admission can publish the terminal while the queue transition is
    /// still under its lock, without awaiting another tokio lock. Queue state
    /// is process-local, so this guarantee does not extend across restart.
    displaced_terminals: Arc<StdMutex<HashMap<String, Arc<CompletedHealStatus>>>>,
    /// Client tokens merged into an existing task id.
    task_aliases: Arc<Mutex<HashMap<String, HealTaskAlias>>>,
    /// Heal tasks waiting for a retry backoff to expire.
    retrying_heals: Arc<Mutex<HashMap<String, RetryingHeal>>>,
    queued_pool_metadata: QueuedPoolMetadata,
    /// MRF repaired-event targets keyed by canonical heal task id. Admission
    /// only registers ownership; the scheduler emits the event after a real
    /// successful completion.
    mrf_repair_notice_targets: Arc<StdMutex<HashMap<String, Vec<MrfRepairNoticeTarget>>>>,
    /// Surviving disks that hold durable replacement intents, keyed by task ID.
    /// This is rebuilt from durable state after restart and never crosses the
    /// public request boundary.
    replacement_recovery_anchors: Arc<std::sync::Mutex<HashMap<String, String>>>,
    /// Durable replacement generations that discovery could not verify or
    /// resolve, keyed by generation and re-evaluated on every pass.
    replacement_recovery_blocks: ReplacementRecoveryBlocks,
    /// Durable handoff of interrupted administrator root traversals.
    root_recovery: Arc<root_recovery::RootHealRecovery>,
    /// Serialize admin starts and forceStart replacement with shutdown.
    admin_start_shutdown: Arc<Mutex<()>>,
    /// Storage layer interface
    storage: Arc<dyn HealStorageAPI>,
    /// Cancel token
    cancel_token: CancellationToken,
    /// Statistics
    statistics: Arc<RwLock<HealStatistics>>,
    /// Scheduler wake-up notifier for event-driven dispatch
    notify: Arc<Notify>,
    /// Optional runtime workload snapshot provider used to protect foreground data-plane work.
    workload_provider: Option<WorkloadSnapshotProviderRef>,
    /// Bounded, low-cardinality admission telemetry exposed through the
    /// existing operations snapshot for cluster E2E assertions.
    admission_telemetry: Arc<StdMutex<HealAdmissionTelemetry>>,
    /// Node-local memory of terminal per-object verdicts, consulted before
    /// queue admission (backlog#2900). Not a receipt; empty after a restart.
    disposition_cache: Arc<StdMutex<HealDispositionCache>>,
    /// Zero-overhead clock, timer, and randomness runtime (0 bytes in production).
    runtime: HealRuntime,
}

/// Where a task-id lookup resolved. The variants carry the resolved state
/// so both the status and the report adapters can consume one shared
/// cascade without re-locking.
enum TaskStateLookup {
    Active(Arc<HealTask>),
    Retrying(HealTaskStatus, HealOptions, HealRequestSource),
    Completed(Arc<CompletedHealStatus>),
    Queued(HealOptions, HealRequestSource),
    /// A durable root heal record that cannot be admitted or quarantined;
    /// it answers status queries with the reason until an operator repairs it.
    Unrunnable(String),
    NotFound,
}

struct HealQueueContext<'a> {
    heal_queue: &'a Arc<Mutex<PriorityHealQueue>>,
    active_heals: &'a Arc<Mutex<HashMap<String, Arc<HealTask>>>>,
    completed_heals: &'a Arc<Mutex<HashMap<String, Arc<CompletedHealStatus>>>>,
    displaced_terminals: &'a Arc<StdMutex<HashMap<String, Arc<CompletedHealStatus>>>>,
    task_aliases: &'a Arc<Mutex<HashMap<String, HealTaskAlias>>>,
    retrying_heals: &'a Arc<Mutex<HashMap<String, RetryingHeal>>>,
    queued_pool_metadata: &'a QueuedPoolMetadata,
    mrf_repair_notice_targets: &'a Arc<StdMutex<HashMap<String, Vec<MrfRepairNoticeTarget>>>>,
    replacement_recovery_anchors: &'a Arc<std::sync::Mutex<HashMap<String, String>>>,
    root_recovery: &'a Arc<root_recovery::RootHealRecovery>,
    config: &'a Arc<RwLock<HealConfig>>,
    statistics: &'a Arc<RwLock<HealStatistics>>,
    storage: &'a Arc<dyn HealStorageAPI>,
    notify: &'a Arc<Notify>,
    cancel_token: &'a CancellationToken,
    workload_provider: &'a Option<WorkloadSnapshotProviderRef>,
    disposition_cache: &'a Arc<StdMutex<HealDispositionCache>>,
    runtime: &'a HealRuntime,
}

impl HealManager {
    fn classify_full_admission(request: &HealRequest, config: &HealConfig) -> HealAdmissionResult {
        if request.priority == HealPriority::Low && config.low_priority_drop_when_full {
            HealAdmissionResult::Dropped(HealAdmissionDropReason::QueueFull)
        } else {
            HealAdmissionResult::Full
        }
    }

    fn queue_usage_pct(queue_len: usize, queue_capacity: usize) -> usize {
        queue_len.saturating_mul(100).checked_div(queue_capacity).unwrap_or(0)
    }

    fn duplicate_admission_for_request(request: &HealRequest, config: &HealConfig) -> HealAdmissionResult {
        if request.priority == HealPriority::Low && !config.low_priority_merge_enable {
            HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped)
        } else {
            HealAdmissionResult::Merged
        }
    }

    /// Requests answered from the disposition memory: best-effort object
    /// heals. Administrator starts, forced starts, high and urgent priorities,
    /// dry runs and durable MRF repairs always reach the queue.
    fn disposition_gate(request: &HealRequest, mrf_notice_target: Option<&MrfRepairNoticeTarget>) -> Option<HealDispositionKey> {
        let HealType::Object {
            bucket,
            object,
            version_id,
        } = &request.heal_type
        else {
            return None;
        };
        let durable_mrf = request.expected_mrf_bucket_incarnation_id.is_some()
            || mrf_notice_target.is_some_and(|target| target.kind.is_durable());
        if request.force_start
            || request.source == HealRequestSource::Admin
            || request.priority > HealPriority::Normal
            || request.options.dry_run
            || durable_mrf
        {
            return None;
        }
        Some(HealDispositionKey::new(
            bucket,
            object,
            version_id.as_deref(),
            request.options.pool_index,
            request.options.set_index,
        ))
    }

    fn can_displace_queued_work(request: &HealRequest) -> bool {
        matches!(request.source, HealRequestSource::Admin | HealRequestSource::Internal)
    }

    fn queued_request_can_be_displaced(request: &HealRequest) -> bool {
        !root_recovery::is_admin_heal_recovery(&request.heal_type, request.source)
    }

    fn request_bypasses_mainline_throttle(request: &HealRequest) -> bool {
        request.force_start
            || matches!(request.source, HealRequestSource::Admin | HealRequestSource::Internal)
            || matches!(request.priority, HealPriority::High | HealPriority::Urgent)
    }

    fn mainline_throttle_active(
        config: &HealConfig,
        provider: &Option<WorkloadSnapshotProviderRef>,
    ) -> Option<ForegroundPressure> {
        if !config.mainline_throttle_enable
            || (config.mainline_read_utilization_high_percent == 0 && config.mainline_write_utilization_high_percent == 0)
        {
            return None;
        }

        let provider = provider.as_ref()?;
        foreground_pressure(
            &provider.workload_admission_snapshot(),
            config.mainline_read_utilization_high_percent,
            config.mainline_write_utilization_high_percent,
        )
    }

    fn schedule_mainline_throttle_recheck(
        notify: Arc<Notify>,
        delay: Duration,
        parent: Option<&HealWork>,
        cancel: CancellationToken,
        runtime: HealRuntime,
    ) {
        if delay.is_zero() {
            notify.notify_one();
            return;
        }

        spawn_heal_work(parent, move |_parent| async move {
            tokio::select! {
                _ = cancel.cancelled() => {},
                _ = runtime.sleep(delay) => notify.notify_one(),
            }
        });
    }

    fn record_mainline_throttle_delay(pressure: ForegroundPressure, config: &HealConfig) {
        counter!(
            "rustfs_heal_mainline_throttle_total",
            "source" => "background",
            "result" => "delayed",
            "reason" => pressure.reason()
        )
        .increment(1);
        debug!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_MAINLINE_THROTTLE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            state = "delayed",
            reason = pressure.reason(),
            workload_class = pressure.class.as_str(),
            foreground_usage_pct = pressure.usage_pct,
            threshold_pct = pressure.threshold_pct,
            recheck_delay_ms = config.mainline_max_sleep.as_millis(),
            "Heal scheduler delayed background work under foreground pressure"
        );
    }

    fn record_admission_metric(source: HealRequestSource, admission: HealAdmissionResult, context: &'static str) {
        counter!(
            "rustfs_heal_admission_total",
            "source" => source.as_str().to_string(),
            "result" => admission.result_label().to_string(),
            "reason" => admission.reason_label().to_string(),
            "context" => context.to_string()
        )
        .increment(1);
    }

    fn record_admission_observation(&self, observation: HealAdmissionObservation) {
        let result = observation.result.result_label().to_string();
        let reason = observation.result.reason_label().to_string();
        let source = observation.source.as_str().to_string();
        let context = observation.context.to_string();
        let force_start = observation.force_start.to_string();
        histogram!(
            "rustfs_heal_admission_start_duration_seconds",
            "source" => source.clone(),
            "result" => result.clone(),
            "reason" => reason.clone(),
            "context" => context.clone(),
            "force_start" => force_start.clone()
        )
        .record(observation.start_duration.as_secs_f64());
        histogram!(
            "rustfs_heal_admission_lock_phase_seconds",
            "source" => source,
            "result" => result,
            "reason" => reason,
            "context" => context,
            "force_start" => force_start
        )
        .record(observation.lock_timing.phase.as_secs_f64());
        // Static keys keep the added observations bounded and avoid per-admission label allocation.
        histogram!("rustfs_heal_admission_active_lock_wait_seconds").record(observation.lock_timing.wait.as_secs_f64());
        histogram!("rustfs_heal_admission_active_lock_hold_seconds").record(observation.lock_timing.hold.as_secs_f64());
        lock_admission_telemetry(&self.admission_telemetry).record(observation);
    }

    fn remove_mrf_repair_notice_targets_for_task(&self, task_id: &str) {
        let targets = lock_mrf_repair_notice_targets(&self.mrf_repair_notice_targets).remove(task_id);
        if let Some(targets) = targets {
            for target in targets {
                rustfs_common::mrf_channel::release_mrf_identity(
                    target.kind,
                    &target.bucket,
                    &target.object,
                    target.version_id,
                    target.scope,
                    target.lease,
                );
            }
        }
    }

    fn insert_mrf_repair_notice_target(
        registry: &mut HashMap<String, Vec<MrfRepairNoticeTarget>>,
        task_id: &str,
        target: MrfRepairNoticeTarget,
    ) {
        let task_targets = registry.entry(task_id.to_string()).or_default();
        if !task_targets.contains(&target) {
            task_targets.push(target);
        }
    }

    fn admit_request_to_queue(
        queue: &mut PriorityHealQueue,
        request: HealRequest,
        config: &HealConfig,
        context: &'static str,
        replacement_targets_frozen: bool,
    ) -> HealAdmissionDecision {
        let replacement_targets_frozen = replacement_targets_frozen || request.retry_attempts != 0;
        let queue_len = queue.len();
        publish_heal_queue_length(queue);
        let queue_capacity = config.queue_size;
        let per_object_request = request.heal_type.is_per_object();
        let best_effort_reserve = best_effort_queue_reserve(queue_capacity);
        let best_effort_source_reserves = best_effort_source_reserves(queue_capacity);

        // Scanner and retry admission bypass submit_heal_request's duplicate
        // checks. Keep their target ownership checks ahead of queue capacity.
        if !request.force_start
            && request.source == HealRequestSource::AutoHeal
            && !request.heal_endpoints.is_empty()
            && let Some(owner_id) = queue
                .queued_request_id_for_dedup_key(&PriorityHealQueue::make_dedup_key(&request))
                .map(ToOwned::to_owned)
        {
            let mut admission = Self::duplicate_admission_for_request(&request, config);
            if admission == HealAdmissionResult::Merged
                && !queue.merge_replacement_targets(&owner_id, &request, true, replacement_targets_frozen)
            {
                admission = HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning);
            }
            Self::record_admission_metric(request.source, admission, context);
            return HealAdmissionDecision::new(admission);
        }

        if queue_len >= queue_capacity && !request.force_start {
            if Self::can_displace_queued_work(&request)
                && queue.can_displace_lower_priority_where(request.priority, Self::queued_request_can_be_displaced)
            {
                let request_id = request.id.clone();
                let priority = request.priority;
                let source = request.source;
                if let Some(displaced) =
                    queue.push_displacing_lower_priority_where(request, Self::queued_request_can_be_displaced)
                {
                    publish_heal_queue_length(queue);
                    Self::record_admission_metric(source, HealAdmissionResult::Accepted, context);
                    demote_to_debug_when!(per_object_request, warn, target: "rustfs::heal::manager", {
                        event = EVENT_HEAL_QUEUE_ADMISSION,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        request_id = %request_id,
                        priority = ?priority,
                        source = source.as_str(),
                        context,
                        displaced_request_id = %displaced.id,
                        displaced_priority = ?displaced.priority,
                        queue_len,
                        queue_capacity,
                        result = "accepted_by_displacement",
                        "Heal queue request accepted by displacement"
                    });
                    return HealAdmissionDecision::accepted_with_displacement(displaced);
                }

                demote_to_debug_when!(per_object_request, warn, target: "rustfs::heal::manager", {
                    event = EVENT_HEAL_QUEUE_ADMISSION,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    request_id = %request_id,
                    priority = ?priority,
                    source = source.as_str(),
                    context,
                    queue_len,
                    queue_capacity,
                    result = "full_no_displacement_candidate",
                    "Heal queue request rejected without displacement"
                });
                Self::record_admission_metric(source, HealAdmissionResult::Full, context);
                return HealAdmissionDecision::new(HealAdmissionResult::Full);
            }

            let admission = Self::classify_full_admission(&request, config);
            Self::record_admission_metric(request.source, admission, context);
            match admission {
                HealAdmissionResult::Dropped(reason) => {
                    demote_to_debug_when!(per_object_request, warn, target: "rustfs::heal::manager", {
                        event = EVENT_HEAL_QUEUE_ADMISSION,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        request_id = %request.id,
                        priority = ?request.priority,
                        source = request.source.as_str(),
                        context,
                        queue_len,
                        queue_capacity,
                        reason = reason.as_str(),
                        result = "dropped_full",
                        "Heal queue request dropped"
                    });
                }
                HealAdmissionResult::Full => {
                    demote_to_debug_when!(per_object_request, warn, target: "rustfs::heal::manager", {
                        event = EVENT_HEAL_QUEUE_ADMISSION,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        request_id = %request.id,
                        priority = ?request.priority,
                        source = request.source.as_str(),
                        context,
                        queue_len,
                        queue_capacity,
                        result = "rejected_full",
                        "Heal queue request rejected"
                    });
                }
                HealAdmissionResult::Accepted | HealAdmissionResult::Merged => {}
            }
            return HealAdmissionDecision::new(admission);
        }

        if !is_best_effort_source(request.source)
            && request.priority <= HealPriority::Normal
            && !request.force_start
            && best_effort_reserve > 0
            && queue_len >= queue_capacity.saturating_sub(best_effort_reserve)
        {
            Self::record_admission_metric(request.source, HealAdmissionResult::Full, context);
            demote_to_debug_when!(per_object_request, warn, target: "rustfs::heal::manager", {
                event = EVENT_HEAL_QUEUE_ADMISSION,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MANAGER,
                request_id = %request.id,
                priority = ?request.priority,
                source = request.source.as_str(),
                context,
                queue_len,
                queue_capacity,
                reserved_for_best_effort = best_effort_reserve,
                result = "rejected_for_reserved_capacity",
                "Normal heal request deferred to preserve best-effort capacity"
            });
            return HealAdmissionDecision::new(HealAdmissionResult::Full);
        }

        if is_best_effort_source(request.source)
            && request.priority <= HealPriority::Normal
            && !request.force_start
            && best_effort_reserve > 0
            && queue_len >= queue_capacity.saturating_sub(best_effort_reserve)
            && let Some(source_index) = best_effort_source_quota_index(request.source)
            && queue.best_effort_source_count(request.source) >= best_effort_source_reserves[source_index]
        {
            Self::record_admission_metric(request.source, HealAdmissionResult::Full, context);
            demote_to_debug_when!(per_object_request, warn, target: "rustfs::heal::manager", {
                event = EVENT_HEAL_QUEUE_ADMISSION,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MANAGER,
                request_id = %request.id,
                priority = ?request.priority,
                source = request.source.as_str(),
                context,
                queue_len,
                queue_capacity,
                reserved_for_best_effort = best_effort_reserve,
                source_quota = best_effort_source_reserves[source_index],
                result = "rejected_for_source_quota",
                "Best-effort source deferred to preserve per-source capacity"
            });
            return HealAdmissionDecision::new(HealAdmissionResult::Full);
        }

        if queue_capacity > 0 {
            let capacity_threshold = queue_capacity.saturating_mul(80) / 100;
            if queue_len >= capacity_threshold {
                debug!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_QUEUE_ADMISSION,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    queue_len,
                    queue_capacity,
                    queue_usage_pct = Self::queue_usage_pct(queue_len, queue_capacity),
                    context,
                    result = "queue_pressure_high",
                    "Heal queue pressure high"
                );
            }
        }

        let request_id = request.id.clone();
        let priority = request.priority;
        let source = request.source;

        match queue.push_with_replacement_scope(request, replacement_targets_frozen) {
            QueuePushOutcome::Accepted => {
                publish_heal_queue_length(queue);
                Self::record_admission_metric(source, HealAdmissionResult::Accepted, context);
                if matches!(priority, HealPriority::High | HealPriority::Urgent)
                    && tracing::enabled!(target: "rustfs::heal::manager", tracing::Level::DEBUG)
                {
                    let stats = queue.get_priority_stats();
                    debug!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_QUEUE_ADMISSION,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        request_id = %request_id,
                        priority = ?priority,
                        source = source.as_str(),
                        context,
                        queue_len = queue_len + 1,
                        urgent = *stats.get(&HealPriority::Urgent).unwrap_or(&0),
                        high = *stats.get(&HealPriority::High).unwrap_or(&0),
                        normal = *stats.get(&HealPriority::Normal).unwrap_or(&0),
                        low = *stats.get(&HealPriority::Low).unwrap_or(&0),
                        result = "accepted",
                        "Heal queue snapshot recorded"
                    );
                }
                debug!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_QUEUE_ADMISSION,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    request_id = %request_id,
                    priority = ?priority,
                    source = source.as_str(),
                    context,
                    queue_len = queue_len + 1,
                    result = "accepted",
                    "Heal queue request accepted"
                );
                HealAdmissionDecision::new(HealAdmissionResult::Accepted)
            }
            QueuePushOutcome::Merged => {
                Self::record_admission_metric(source, HealAdmissionResult::Merged, context);
                debug!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_QUEUE_ADMISSION,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    request_id = %request_id,
                    priority = ?priority,
                    source = source.as_str(),
                    context,
                    queue_len,
                    result = "merged_duplicate",
                    "Heal queue request merged"
                );
                HealAdmissionDecision::new(HealAdmissionResult::Merged)
            }
        }
    }

    async fn insert_task_alias(&self, alias_id: &str, task_id: &str) {
        if alias_id == task_id {
            return;
        }

        self.task_aliases.lock().await.insert(
            alias_id.to_string(),
            HealTaskAlias {
                task_id: task_id.to_string(),
            },
        );
    }

    async fn canonical_task_id(&self, task_id: &str) -> String {
        self.task_aliases
            .lock()
            .await
            .get(task_id)
            .map(|alias| alias.task_id.clone())
            .unwrap_or_else(|| task_id.to_string())
    }

    async fn remove_aliases_for_task(&self, task_id: &str) {
        remove_task_aliases_for_task(&self.task_aliases, task_id).await;
    }

    /// Durable replacement generations this node could not verify or
    /// resolve, with the reason and observation times, for the admin status
    /// surface. Entries are node-local and re-evaluated by every discovery pass.
    pub fn replacement_recovery_blocks(&self) -> Vec<ReplacementRecoveryBlock> {
        self.replacement_recovery_blocks.snapshot()
    }

    /// Authorize one full rescan of an exhausted replacement on the target node.
    /// A successful durable update permits the next discovery pass to schedule
    /// work. A repeat while the retry is pending returns `Ok(false)`, as does
    /// an absent or ineligible generation. If interrupted, check status before retrying.
    ///
    /// # Errors
    /// Returns an error if discovery, target ownership checks or persistence fail.
    pub async fn retry_exhausted_replacement(&self, pool: usize, set: usize, generation: Uuid) -> Result<bool> {
        let set_disk_id = super::utils::format_set_disk_id(pool, set);
        ResumeManager::retry_exhausted_replacement(self.storage.as_ref(), &set_disk_id, &generation.to_string()).await
    }

    /// Node-local diagnostic listing. A failed inventory is explicitly
    /// unknown; listing never repairs records or revalidates checkpoints.
    pub async fn local_recovery_diagnostics(&self) -> crate::LocalHealRecoveryDiagnostics {
        self.root_recovery
            .diagnostics()
            .await
            .unwrap_or_else(|_| crate::LocalHealRecoveryDiagnostics::unavailable("local_recovery_inventory_unavailable"))
    }

    #[cfg(test)]
    pub(super) fn replacement_recovery_generation_is_blocked(&self, task_id: &str) -> bool {
        self.replacement_recovery_blocks.is_blocked(task_id)
    }

    #[cfg(test)]
    pub(super) fn block_replacement_recovery_generation_for_test(
        &self,
        task_id: &str,
        set_disk_id: &str,
        reason: &str,
        reserves_targets: bool,
    ) {
        self.replacement_recovery_blocks
            .block(task_id, set_disk_id, reason, reserves_targets);
    }

    #[cfg(test)]
    pub(super) fn replacement_recovery_set_has_reserving_block(&self, set_disk_id: &str) -> bool {
        self.replacement_recovery_blocks.set_has_reserving_block(set_disk_id)
    }

    /// Start the bounded resume-state inspector.  Destructive GC remains
    /// disabled until the durable owner/CAS contract from backlog#1927 is
    /// available; this task therefore cannot remove an active or stale file.
    async fn start_resume_gc(&self) -> Result<()> {
        let cancel = self.cancel_token.clone();
        let admission = self.storage.background_node_admission();
        let runtime = self.runtime.clone();
        self.workers.spawn_fixed(2, move |_parent| async move {
            let mut gc_by_disk = HashMap::<String, ResumeGc>::new();
            let mut ticker = runtime.interval(RESUME_GC_INTERVAL);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        let disks = {
                            let local_disk_map = local_disk_map_read().await;
                            local_disk_map.values().flatten().cloned().collect::<Vec<_>>()
                        };
                        for disk in disks {
                            let disk_key = disk.endpoint().to_string();
                            let gc = gc_by_disk
                                .entry(disk_key)
                                .or_insert_with(|| ResumeGc::with_runtime(runtime.clone()));
                            tokio::select! {
                                _ = cancel.cancelled() => return,
                                result = inspect_resume_disk(gc, &disk, admission.as_ref(), &cancel) => {
                                    if let Err(error) = result {
                                        warn!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_RESUME_GC,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_MANAGER,
                                            state = "inspect_failed",
                                            endpoint = %disk.endpoint(),
                                            error = %error,
                                            "Heal resume GC inspection failed"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        })?;
        Ok(())
    }

    async fn start_root_recovery_terminal_gc(&self) -> Result<()> {
        let cancel = self.cancel_token.clone();
        let root_recovery = self.root_recovery.clone();
        let runtime = self.runtime.clone();
        self.workers.spawn_fixed(3, move |_parent| async move {
            let mut ticker = runtime.interval(RESUME_GC_INTERVAL);
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = ticker.tick() => {
                        match root_recovery.gc_terminal_receipts_once(runtime.now_system()).await {
                            Ok(report) => {
                                if report.pending_removed > 0 || report.terminals_removed > 0 || report.budget_exhausted {
                                    debug!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_RESUME_GC,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_MANAGER,
                                        state = "root_terminal_gc",
                                        scanned = report.scanned,
                                        retained = report.retained,
                                        pending_removed = report.pending_removed,
                                        terminals_removed = report.terminals_removed,
                                        budget_exhausted = report.budget_exhausted,
                                        "Root heal terminal receipt GC inspected durable state"
                                    );
                                }
                            }
                            Err(error) => {
                                warn!(
                                    target: "rustfs::heal::manager",
                                    event = EVENT_HEAL_RESUME_GC,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_MANAGER,
                                    state = "root_terminal_gc_failed",
                                    error = %error,
                                    "Root heal terminal receipt GC failed"
                                );
                            }
                        }
                    }
                }
            }
        })?;
        Ok(())
    }

    async fn start_root_recovery_retry(&self) -> Result<()> {
        const ROOT_RECOVERY_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(500);
        const ROOT_RECOVERY_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(30);

        let cancel = self.cancel_token.clone();
        let root_recovery = self.root_recovery.clone();
        let storage = self.storage.clone();
        let active_heals = self.active_heals.clone();
        let heal_queue = self.heal_queue.clone();
        let retrying_heals = self.retrying_heals.clone();
        let completed_heals = self.completed_heals.clone();
        let admin_start_shutdown = self.admin_start_shutdown.clone();
        let notify = self.notify.clone();
        let runtime = self.runtime.clone();
        self.workers.spawn_fixed(4, move |_parent| async move {
            let mut backoff = ROOT_RECOVERY_RETRY_INITIAL_BACKOFF;
            let mut attempts: u32 = 0;
            let mut last_error: Option<String> = None;
            loop {
                tokio::select! {
                    _ = cancel.cancelled() => break,
                    _ = runtime.sleep(backoff) => {}
                }
                if cancel.is_cancelled() {
                    break;
                }
                attempts = attempts.saturating_add(1);
                // Disk/quorum inventory and bucket-incarnation checks run outside
                // `admin_start_shutdown` so concurrent admin heals and `stop()` never stall.
                let result = root_recovery::replay_root_heals_with_handles(
                    &root_recovery,
                    &storage,
                    &active_heals,
                    &heal_queue,
                    &retrying_heals,
                    &completed_heals,
                    Some((&admin_start_shutdown, &cancel)),
                )
                .await;
                match result {
                    Ok(outcome) => {
                        if outcome.restored > 0 {
                            notify.notify_one();
                        }
                        if outcome.deferred > 0 {
                            backoff = backoff.saturating_mul(2).min(ROOT_RECOVERY_RETRY_MAX_BACKOFF);
                            continue;
                        }
                        counter!("rustfs_heal_root_recovery_retry_total", "result" => "recovered").increment(1);
                        info!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_MANAGER_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            state = "root_recovery_recovered",
                            attempts,
                            restored = outcome.restored,
                            "Root heal restart recovery succeeded after retry"
                        );
                        break;
                    }
                    Err(error) if root_recovery::is_permanent_root_recovery_error(&error) => {
                        counter!("rustfs_heal_root_recovery_retry_total", "result" => "permanent_failure").increment(1);
                        error!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_MANAGER_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            state = "root_recovery_permanent_failure",
                            attempts,
                            error = %error,
                            "Root heal restart recovery stopped due to permanent error"
                        );
                        break;
                    }
                    Err(error) => {
                        counter!("rustfs_heal_root_recovery_retry_total", "result" => "failed").increment(1);
                        let err_text = error.to_string();
                        if last_error.as_deref() != Some(err_text.as_str()) {
                            warn!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_MANAGER_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                state = "root_recovery_retry_failed",
                                attempts,
                                error = %error,
                                "Root heal restart recovery retry failed"
                            );
                            last_error = Some(err_text);
                        }
                        backoff = backoff.saturating_mul(2).min(ROOT_RECOVERY_RETRY_MAX_BACKOFF);
                    }
                }
            }
        })?;
        Ok(())
    }

    /// Create new HealManager
    pub fn new(storage: Arc<dyn HealStorageAPI>, config: Option<HealConfig>) -> Self {
        Self::new_with_workload_provider(storage, config, None)
    }

    /// Create new HealManager with an explicit runtime facade.
    pub fn with_runtime(storage: Arc<dyn HealStorageAPI>, config: Option<HealConfig>, runtime: HealRuntime) -> Self {
        Self::new_with_workload_provider_and_runtime(storage, config, None, runtime)
    }

    /// Create new HealManager with an optional workload admission snapshot provider.
    pub fn new_with_workload_provider(
        storage: Arc<dyn HealStorageAPI>,
        config: Option<HealConfig>,
        workload_provider: Option<WorkloadSnapshotProviderRef>,
    ) -> Self {
        Self::new_with_workload_provider_and_runtime(storage, config, workload_provider, HealRuntime::prod())
    }

    /// Create new HealManager with an optional workload provider and explicit runtime facade.
    pub fn new_with_workload_provider_and_runtime(
        storage: Arc<dyn HealStorageAPI>,
        config: Option<HealConfig>,
        workload_provider: Option<WorkloadSnapshotProviderRef>,
        runtime: HealRuntime,
    ) -> Self {
        Self::new_with_root_recovery(
            storage,
            config,
            workload_provider,
            Arc::new(root_recovery::RootHealRecovery::default()),
            runtime,
        )
    }

    /// Create a DST-isolated HealManager whose root recovery is disabled so
    /// multi-node simulations never probe process-global local disk maps.
    #[cfg(feature = "dst")]
    pub fn new_for_dst(
        storage: Arc<dyn HealStorageAPI>,
        config: Option<HealConfig>,
        workload_provider: Option<WorkloadSnapshotProviderRef>,
        runtime: HealRuntime,
    ) -> Self {
        Self::new_with_root_recovery(
            storage,
            config,
            workload_provider,
            Arc::new(root_recovery::RootHealRecovery::disabled_for_tests()),
            runtime,
        )
    }

    /// Access the clock/timer runtime bound to this manager.
    #[inline(always)]
    pub fn runtime(&self) -> &HealRuntime {
        &self.runtime
    }

    fn new_with_root_recovery(
        storage: Arc<dyn HealStorageAPI>,
        config: Option<HealConfig>,
        workload_provider: Option<WorkloadSnapshotProviderRef>,
        root_recovery: Arc<root_recovery::RootHealRecovery>,
        runtime: HealRuntime,
    ) -> Self {
        let config = config.unwrap_or_default();
        Self {
            workers: HealWorkers::new(),
            config: Arc::new(RwLock::new(config)),
            state: Arc::new(RwLock::new(HealState::default())),
            active_heals: Arc::new(Mutex::new(HashMap::new())),
            quorum_cooldowns: Arc::default(),
            heal_queue: Arc::new(Mutex::new(PriorityHealQueue::new())),
            completed_heals: Arc::new(Mutex::new(HashMap::new())),
            displaced_terminals: Arc::new(StdMutex::new(HashMap::new())),
            task_aliases: Arc::new(Mutex::new(HashMap::new())),
            retrying_heals: Arc::new(Mutex::new(HashMap::new())),
            queued_pool_metadata: QueuedPoolMetadata::default(),
            mrf_repair_notice_targets: Arc::new(StdMutex::new(HashMap::new())),
            replacement_recovery_anchors: Arc::new(std::sync::Mutex::new(HashMap::new())),
            replacement_recovery_blocks: ReplacementRecoveryBlocks::default(),
            root_recovery,
            admin_start_shutdown: Arc::new(Mutex::new(())),
            storage,
            cancel_token: CancellationToken::new(),
            statistics: Arc::new(RwLock::new(HealStatistics::new())),
            notify: Arc::new(Notify::new()),
            workload_provider,
            admission_telemetry: Arc::new(StdMutex::new(HealAdmissionTelemetry::default())),
            disposition_cache: Arc::new(StdMutex::new(HealDispositionCache::default())),
            runtime,
        }
    }

    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn new_without_root_recovery_for_test(storage: Arc<dyn HealStorageAPI>, config: Option<HealConfig>) -> Self {
        Self::new_with_root_recovery(
            storage,
            config,
            None,
            Arc::new(root_recovery::RootHealRecovery::disabled_for_tests()),
            HealRuntime::prod(),
        )
    }

    #[cfg(any(test, feature = "test-util"))]
    #[doc(hidden)]
    pub fn new_with_workload_provider_without_root_recovery_for_test(
        storage: Arc<dyn HealStorageAPI>,
        config: Option<HealConfig>,
        workload_provider: Option<WorkloadSnapshotProviderRef>,
    ) -> Self {
        Self::new_with_root_recovery(
            storage,
            config,
            workload_provider,
            Arc::new(root_recovery::RootHealRecovery::disabled_for_tests()),
            HealRuntime::prod(),
        )
    }

    /// Start HealManager
    pub async fn start(&self) -> Result<()> {
        let (mut starting, _startup_token) = self.workers.enter_start()?;
        let mut state = self.state.write().await;
        if state.is_running {
            starting.completed = true;
            warn!(
                target: "rustfs::heal::manager",
                event = EVENT_HEAL_MANAGER_STATE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MANAGER,
                state = "already_running",
                "Heal manager already running"
            );
            return Ok(());
        }
        state.is_running = true;
        drop(state);

        info!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_MANAGER_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            state = "starting",
            "Heal manager starting"
        );

        // Restore graceful-shutdown root responsibilities before automatic
        // repair can admit overlapping work. The same gate serializes admin
        // admission with this reconciliation, so a fresh forceStart cannot
        // race the durable-owner inventory.
        let root_recovery_deferred = {
            let _admin_start_guard = self.admin_start_shutdown.lock().await;
            if let Err(error) = self.replay_root_heals().await {
                // A transient disk/quorum read error at startup must not block
                // existing replacement recovery or permanently suspend durable
                // root heals until restart. Keep its file and retry in the
                // background with bounded exponential backoff.
                warn!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_MANAGER_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    state = "root_recovery_deferred",
                    error = %error,
                    "Root heal restart recovery deferred; scheduling background retry"
                );
                true
            } else {
                false
            }
        };

        // start scheduler
        self.start_scheduler().await?;

        // Recover durable replacement intents before the scanner can admit a
        // competing task for the same set.
        self.process_unclean_shutdown(&starting.work).await;

        // Inspect resume artifacts in a bounded, fail-closed background task.
        self.start_resume_gc().await?;
        self.start_root_recovery_terminal_gc().await?;
        if root_recovery_deferred {
            self.start_root_recovery_retry().await?;
        }

        // start auto disk scanner to heal unformatted disks
        if self.config.read().await.enable_auto_heal {
            self.start_auto_disk_scanner().await?;
        } else {
            info!(
                target: "rustfs::heal::manager",
                event = EVENT_HEAL_AUTO_SCAN_STATE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_DISK_SCANNER,
                state = "disabled",
                "Heal auto disk scanner disabled"
            );
        }

        info!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_MANAGER_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            state = "running",
            "Heal manager started"
        );
        starting.completed = true;
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn test_work_parent(&self) -> HealWork {
        assert!(self.workers.registration.lock().unwrap().open, "test root parent precedes stop");
        HealWork {
            owner: self.workers.clone(),
            _token: self.workers.tasks.token(),
        }
    }

    /// Durable stop handoff completed; owned workers may still be joining.
    pub(crate) fn stop_handoff_completed(&self) -> bool {
        self.cancel_token.is_cancelled()
    }

    /// Stop HealManager
    pub async fn stop(&self) -> Result<()> {
        let _stop_intent = self.workers.begin_stop()?;
        // TaskTracker registers its notification before checking closed/empty.
        // Stop admission first; wait outside admin/active/cache locks so startup
        // can finish its existing recovery and register all four loop receipts.
        self.workers.startup.wait().await;
        let _admin_start_guard = self.admin_start_shutdown.lock().await;
        info!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_MANAGER_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            state = "stopping",
            "Heal manager stopping"
        );

        // Keep scheduler, cancellation, and retry ownership stable until every
        // unfinished admin control-plane heal has a durable successor. A failed
        // write must leave the manager running and the shutdown marker unclean.
        let mut active_heals = self.active_heals.lock().await;
        let queue = self.heal_queue.lock().await;
        let retrying = self.retrying_heals.lock().await;
        if !self.cancel_token.is_cancelled() {
            for task in active_heals.values() {
                if root_recovery::is_admin_heal_recovery(&task.heal_type, task.source) {
                    if task.get_status().await == HealTaskStatus::Completed {
                        self.root_recovery.remove(&task.id, &task.heal_type, task.source).await?;
                    } else {
                        let mut request = match task.retry_request_with_remaining_timeout().await {
                            Ok(request) => request,
                            Err(Error::TaskTimeout) => {
                                let mut request = task.retry_request();
                                request.options.timeout = Some(Duration::ZERO);
                                request
                            }
                            Err(error) => return Err(error),
                        };
                        request.retry_attempts = task.retry_attempts;
                        self.root_recovery.persist(&request).await?;
                    }
                }
            }
            for request in queue.requests().chain(retrying.values().map(|retrying| &retrying.request)) {
                self.root_recovery.persist(request).await?;
            }
            self.workers.close()?;
            self.cancel_token.cancel();
            *self.queued_pool_metadata.lock() = PoolMetadataRequests::default();
        }
        drop(retrying);
        drop(queue);

        // cancel active workers after the durable handoff
        for task in active_heals.values() {
            if let Err(e) = task.cancel().await {
                warn!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_MANAGER_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    state = "task_cancel_failed",
                    task_id = %task.id,
                    error = %e,
                    "Heal active task cancellation failed"
                );
            }
        }
        active_heals.clear();
        publish_active_heal_count(&active_heals);
        self.completed_heals.lock().await.clear();
        // Do not let the synchronous guard live across the following async lock.
        {
            lock_displaced_terminals(&self.displaced_terminals).clear();
        }
        self.task_aliases.lock().await.clear();
        self.retrying_heals.lock().await.clear();
        let mrf_targets = {
            let mut registry = lock_mrf_repair_notice_targets(&self.mrf_repair_notice_targets);
            registry.drain().flat_map(|(_, targets)| targets).collect::<Vec<_>>()
        };
        for target in mrf_targets {
            rustfs_common::mrf_channel::release_mrf_identity(
                target.kind,
                &target.bucket,
                &target.object,
                target.version_id,
                target.scope,
                target.lease,
            );
        }
        crate::set_heal_queue_length(0);

        // Completion paths reacquire active/cache locks. Never wait while
        // holding admin, active, queue, retry, cache or state guards.
        drop(active_heals);
        drop(_admin_start_guard);
        self.workers.wait().await?;

        // update state
        let mut state = self.state.write().await;
        state.is_running = false;

        info!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_MANAGER_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            state = "stopped",
            "Heal manager stopped"
        );
        Ok(())
    }

    /// Submit heal request
    pub async fn submit_heal_request_with_receipt(&self, request: HealRequest) -> Result<HealAdmissionReceipt> {
        self.submit_heal_request_with_receipt_and_alias(request, false, false).await
    }

    pub(crate) async fn online_drive_counts_by_set(&self) -> Vec<((u32, u32), usize)> {
        self.storage.online_drive_counts_by_set().await
    }

    pub(crate) async fn mrf_set_readiness(&self) -> Option<super::storage::MrfSetReadiness> {
        self.storage.mrf_set_readiness().await
    }

    pub(super) fn mrf_delete_waiting_for_member(&self, anchor: &rustfs_common::mrf_channel::MrfDurableRepairAnchor) -> bool {
        self.storage.mrf_delete_waiting_for_member(anchor)
    }

    pub(crate) async fn submit_heal_request_with_receipt_and_alias(
        &self,
        request: HealRequest,
        preserve_alias: bool,
        require_new: bool,
    ) -> Result<HealAdmissionReceipt> {
        self.submit_heal_request_with_receipt_alias_and_mrf_notice(request, preserve_alias, true, None, require_new)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn submit_mrf_heal_request_with_receipt(
        &self,
        request: HealRequest,
        bucket: Arc<str>,
        object: Arc<str>,
        version_id: Option<[u8; 16]>,
    ) -> Result<HealAdmissionReceipt> {
        let kind = match &request.heal_type {
            HealType::Metadata { .. } => rustfs_common::mrf_channel::MrfKind::MetadataCorruption,
            HealType::ECDecode { .. } => rustfs_common::mrf_channel::MrfKind::DecodeFailure,
            HealType::DeleteMarkerPurge { .. } => rustfs_common::mrf_channel::MrfKind::DeleteMarkerPurge,
            _ => rustfs_common::mrf_channel::MrfKind::PartialWrite,
        };
        self.submit_mrf_heal_request_with_receipt_and_identity(
            request,
            MrfRepairNoticeTarget {
                bucket,
                object,
                version_id,
                kind,
                scope: None,
                delete_marker_purge: None,
                lease: None,
                durable_anchor: None,
            },
        )
        .await
    }

    pub(super) async fn submit_mrf_heal_request_with_receipt_and_identity(
        &self,
        request: HealRequest,
        mrf_notice_target: MrfRepairNoticeTarget,
    ) -> Result<HealAdmissionReceipt> {
        let preserve_alias = !mrf_notice_target.kind.is_durable();
        self.submit_heal_request_with_receipt_alias_and_mrf_notice(request, preserve_alias, true, Some(mrf_notice_target), false)
            .await
    }

    #[cfg(test)]
    pub(super) async fn hold_mrf_admission_for_test(&self) -> impl Send + '_ {
        self.active_heals.lock().await
    }

    pub(super) fn try_in_flight_durable_mrf_anchors(
        &self,
    ) -> Option<HashSet<rustfs_common::mrf_channel::MrfDurableRepairAnchor>> {
        // Match admission's active -> queue -> retrying -> notice lock order.
        // A contended transition is unknown, never evidence of completion.
        let active = self.active_heals.try_lock().ok()?;
        let queue = self.heal_queue.try_lock().ok()?;
        let retrying = self.retrying_heals.try_lock().ok()?;
        let live_ids: HashSet<&str> = active
            .keys()
            .map(String::as_str)
            .chain(queue.requests().map(|request| request.id.as_str()))
            .chain(retrying.keys().map(String::as_str))
            .collect();
        let anchors = lock_mrf_repair_notice_targets(&self.mrf_repair_notice_targets)
            .iter()
            .filter(|(task_id, _)| live_ids.contains(task_id.as_str()))
            .flat_map(|(_, targets)| targets.iter())
            .filter_map(|target| target.durable_anchor.clone())
            .collect();
        Some(anchors)
    }

    pub(crate) async fn durable_mrf_repair_anchor(
        &self,
        intent: &rustfs_common::mrf_channel::MrfIntent,
    ) -> Result<Option<rustfs_common::mrf_channel::MrfDurableRepairAnchor>> {
        if let Some(purge) = intent.delete_marker_purge.as_ref() {
            return Ok(rustfs_common::mrf_channel::MrfDurableRepairAnchor::from_intent(
                intent,
                purge.bucket_incarnation_id,
            ));
        }
        Ok(match self.mrf_bucket_incarnation_id(intent.bucket.as_ref()).await? {
            Some(bucket_incarnation_id) => {
                rustfs_common::mrf_channel::MrfDurableRepairAnchor::from_intent(intent, bucket_incarnation_id)
            }
            None => None,
        })
    }

    pub(crate) async fn mrf_bucket_incarnation_id(&self, bucket: &str) -> Result<Option<Uuid>> {
        match self.storage.mrf_bucket_incarnation_id(bucket).await? {
            Some(incarnation) if incarnation.is_nil() => Err(Error::InvalidBucketIncarnation),
            identity => Ok(identity),
        }
    }

    pub(crate) async fn mrf_bucket_incarnation_retired(&self, bucket: &str, expected: Uuid) -> Result<bool> {
        self.storage.mrf_bucket_incarnation_retired(bucket, expected).await
    }

    pub(super) async fn probe_mrf_unversioned_absence(
        &self,
        anchor: &rustfs_common::mrf_channel::MrfDurableRepairAnchor,
    ) -> Result<bool> {
        self.storage.probe_mrf_unversioned_absence(anchor).await
    }

    async fn submit_heal_request_with_receipt_alias_and_mrf_notice(
        &self,
        mut request: HealRequest,
        preserve_alias: bool,
        accept_same_request_id_replay: bool,
        mrf_notice_target: Option<MrfRepairNoticeTarget>,
        require_new: bool,
    ) -> Result<HealAdmissionReceipt> {
        if require_new && (request.force_start || request.source != HealRequestSource::Admin) {
            return Err(Error::Other("An exclusive heal requires a non-forced admin request".to_string()));
        }
        let admission_start = self.runtime.now_instant();
        if request.id.is_empty() {
            request.id = self.runtime.gen_uuid_v4().to_string();
        }
        let source = request.source;
        let force_start = request.force_start;
        // Keep ordinary STARTs outside forceStart's cancel-then-admit window.
        // Shutdown uses the same gate, before the active -> queue -> retry locks.
        let _admin_start_guard = if source == HealRequestSource::Admin {
            let guard = self.admin_start_shutdown.lock().await;
            if self.cancel_token.is_cancelled() {
                return Err(Error::Other("Heal manager is stopping".to_string()));
            }
            Some(guard)
        } else {
            None
        };
        // Decode all durable responsibilities before forceStart has side effects.
        // Do not hold runtime state locks while scanning recovery records.
        let mut record_issue = None;
        let mut durable_owners = if source == HealRequestSource::Admin {
            let inventory = self.root_recovery.inventory().await?;
            record_issue = inventory.record_issue(&request.id);
            inventory.requests
        } else {
            Vec::new()
        };
        if let Some(reason) = record_issue {
            return Err(Error::Other(format!(
                "Root heal recovery task {} requires operator repair: {reason}",
                request.id
            )));
        }

        if source == HealRequestSource::Admin
            && let HealType::Bucket { bucket } = &request.heal_type
            && request.bucket_incarnation_id.is_none()
        {
            let initialize_legacy_identity = !request.options.dry_run && !request.options.no_lock;
            let incarnation = self.storage.admit_bucket_heal(bucket, initialize_legacy_identity).await?;
            request.bucket_incarnation_id = Some(incarnation);
        }

        let config = self.config.read().await;
        // Evaluate exclusive starts under the same ownership locks as normal
        // duplicates. Reject before merging options or scheduling a rescan.
        let overlap_policy = if require_new {
            HealOverlapPolicy::MinioError
        } else {
            config.overlap_policy
        };
        let dedup_key = PriorityHealQueue::make_dedup_key(&request);

        // Match the scheduler's active -> queue order and keep retry ownership
        // in the same atomic view. Otherwise queue -> active and
        // active -> retrying transitions can slip between duplicate checks.
        let lock_phase_start = self.runtime.now_instant();
        let mut active_heals = self.active_heals.lock().await;
        let mut active_lock_acquired = self.runtime.now_instant();
        let mut active_lock_wait = active_lock_acquired.duration_since(lock_phase_start);
        let mut active_lock_hold = Duration::ZERO;
        if self.cancel_token.is_cancelled() {
            return Err(Error::Other("Heal manager is stopping".to_string()));
        }
        #[cfg(test)]
        pause_duplicate_admission_after_active_lock(&request.id).await;
        let mut queue = self.heal_queue.lock().await;
        let mut retrying_heals = self.retrying_heals.lock().await;

        let request_id_admission = active_heals
            .get(&request.id)
            .map(|task| (request_matches_task(&request, task), "active"))
            .or_else(|| {
                queue
                    .requests()
                    .find(|queued| queued.id == request.id)
                    .map(|queued| (request_matches_request(&request, queued), "queued"))
            })
            .or_else(|| {
                retrying_heals
                    .get(&request.id)
                    .map(|retrying| (request_matches_request(&request, &retrying.request), "retrying"))
            })
            // A durable-only owner must be resumed by recovery, not overwritten
            // with a new execution budget by a replay before recovery completes.
            .or_else(|| {
                durable_owners
                    .iter()
                    .find(|owner| owner.id == request.id)
                    .map(|_| (false, "durable"))
            });
        if let Some((matches_existing, duplicate_state)) = request_id_admission {
            let admission = if matches_existing && !self.queued_pool_metadata.lock().contains_key(&request.id) {
                if accept_same_request_id_replay {
                    HealAdmissionResult::Accepted
                } else {
                    Self::duplicate_admission_for_request(&request, &config)
                }
            } else {
                HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
            };
            if matches!(admission, HealAdmissionResult::Accepted | HealAdmissionResult::Merged)
                && let Some(target) = mrf_notice_target
            {
                let mut targets = lock_mrf_repair_notice_targets(&self.mrf_repair_notice_targets);
                Self::insert_mrf_repair_notice_target(&mut targets, &request.id, target);
            }
            drop(retrying_heals);
            drop(queue);
            drop(active_heals);
            let lock_timing = HealAdmissionLockTiming::finish(
                &self.runtime,
                lock_phase_start,
                active_lock_acquired,
                active_lock_wait,
                active_lock_hold,
            );
            Self::record_admission_metric(request.source, admission, "duplicate");
            self.record_admission_observation(HealAdmissionObservation {
                source,
                result: admission,
                context: "duplicate",
                force_start,
                displaced: false,
                start_duration: self.runtime.elapsed(admission_start),
                lock_timing,
            });
            debug!(
                target: "rustfs::heal::manager",
                event = EVENT_HEAL_QUEUE_ADMISSION,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MANAGER,
                request_id = %request.id,
                duplicate_state,
                result = admission.result_label(),
                reason = admission.reason_label(),
                "Heal queue admission reused an existing request id"
            );
            return Ok(HealAdmissionReceipt {
                result: admission,
                task_id: request.id,
            });
        }

        if source == HealRequestSource::Admin && force_start {
            let overlapping = active_heals
                .values()
                .map(|task| (&task.id, &task.heal_type, &task.options, task.source))
                .chain(
                    queue
                        .requests()
                        .chain(retrying_heals.values().map(|retrying| &retrying.request))
                        .chain(durable_owners.iter())
                        .map(|owner| (&owner.id, &owner.heal_type, &owner.options, owner.source)),
                )
                .filter(|(id, heal_type, options, source)| {
                    **id != request.id
                        && *source == HealRequestSource::Admin
                        && heal_scopes_overlap(&request.heal_type, &request.options, heal_type, options)
                            != OverlapVerdict::Disjoint
                })
                .map(|(id, _, _, _)| id.clone())
                .collect::<HashSet<_>>();
            drop(retrying_heals);
            drop(queue);
            drop(active_heals);
            active_lock_hold += self.runtime.elapsed(active_lock_acquired);
            for task_id in &overlapping {
                match self.cancel_task(task_id).await {
                    Ok(_) => info!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_QUEUE_ADMISSION,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        request_id = %request.id,
                        cancelled_task_id = %task_id,
                        result = "force_start_cancelled_overlap",
                        "Admin forceStart cancelled an overlapping heal task"
                    ),
                    Err(Error::TaskNotFound { .. }) => {} // The owner completed before cancellation acquired its state.
                    Err(err) => return Err(err),
                }
            }
            durable_owners.retain(|owner| !overlapping.contains(&owner.id));
            let reacquire_start = self.runtime.now_instant();
            active_heals = self.active_heals.lock().await;
            active_lock_acquired = self.runtime.now_instant();
            active_lock_wait += active_lock_acquired.duration_since(reacquire_start);
            queue = self.heal_queue.lock().await;
            retrying_heals = self.retrying_heals.lock().await;
        }

        let rejection = if source == HealRequestSource::Admin {
            let mut live_ids = (!durable_owners.is_empty()).then(HashSet::new);
            let live_rejection = active_heals
                .values()
                .map(|task| (task.id.as_str(), &task.heal_type, &task.options, task.source))
                .chain(
                    queue
                        .requests()
                        .chain(retrying_heals.values().map(|retrying| &retrying.request))
                        .map(|owner| (owner.id.as_str(), &owner.heal_type, &owner.options, owner.source)),
                )
                .filter_map(|(id, heal_type, options, owner_source)| {
                    if let Some(ids) = &mut live_ids {
                        ids.insert(id);
                    }
                    admin_overlap_rejection(&request, heal_type, options, owner_source, overlap_policy).map(|reason| (reason, id))
                })
                .min_by_key(|&(reason, id)| (reason != HealAdmissionDropReason::AlreadyRunning, id));
            let durable_rejections = durable_owners
                .iter()
                .filter(|owner| !live_ids.as_ref().is_some_and(|ids| ids.contains(owner.id.as_str())))
                .filter_map(|owner| {
                    // A persisted-only task still owns its scope, but cannot serve
                    // a merged runtime receipt until recovery has restored it.
                    admin_overlap_rejection(
                        &request,
                        &owner.heal_type,
                        &owner.options,
                        owner.source,
                        HealOverlapPolicy::MinioError,
                    )
                    .map(|reason| (reason, owner.id.as_str()))
                });
            live_rejection
                .into_iter()
                .chain(durable_rejections)
                .min_by_key(|&(reason, id)| (reason != HealAdmissionDropReason::AlreadyRunning, id))
                .map(|(reason, id)| (reason, id.to_string()))
        } else {
            None
        };

        let duplicate = (!request.force_start && rejection.is_none()).then(|| {
            active_heal_for_dedup_key(&active_heals, &dedup_key)
                .map(|task_id| (task_id, "active"))
                .or_else(|| {
                    queue
                        .queued_request_id_for_dedup_key(&dedup_key)
                        .map(|queued_id| (queued_id.to_string(), "queued"))
                })
                .or_else(|| retrying_heal_for_dedup_key(&retrying_heals, &dedup_key).map(|task_id| (task_id, "retrying")))
        });
        if let Some((merged_task_id, duplicate_state)) = duplicate.flatten() {
            // HS-06: under the minio_error overlap policy an exact duplicate
            // admin start reports the typed AlreadyRunning rejection instead
            // of the silent merge (MinIO's ErrHealAlreadyRunning).
            let metadata_only_owner = match duplicate_state {
                "active" => active_heals
                    .get(&merged_task_id)
                    .is_some_and(|owner| !owner.unclean_pool_metadata_disks.is_empty()),
                "queued" | "retrying" => self.queued_pool_metadata.lock().contains_key(&merged_task_id),
                _ => false,
            };
            let mut admission = if metadata_only_owner
                || (request.source == HealRequestSource::Admin && overlap_policy == HealOverlapPolicy::MinioError)
                || (duplicate_state != "queued" && mrf_notice_target.as_ref().is_some_and(|target| target.kind.is_durable()))
            {
                // A metadata-only owner cannot certify an ordinary set sweep.
                // A running/retrying MRF task cannot certify a later write's lease.
                HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning)
            } else {
                Self::duplicate_admission_for_request(&request, &config)
            };
            if matches!(admission, HealAdmissionResult::Merged)
                && request.source == HealRequestSource::AutoHeal
                && !request.heal_endpoints.is_empty()
            {
                let (owner_recovered, incoming_recovered) = {
                    // Match queue -> recovery-anchor ordering in the scanner.
                    let anchors = self
                        .replacement_recovery_anchors
                        .lock()
                        .unwrap_or_else(|poisoned| poisoned.into_inner());
                    (anchors.contains_key(&merged_task_id), anchors.contains_key(&request.id))
                };
                let incoming_frozen = incoming_recovered || request.retry_attempts != 0;
                let covered = if incoming_frozen && request.id != merged_task_id {
                    false
                } else if duplicate_state == "queued" {
                    queue.merge_replacement_targets(&merged_task_id, &request, !owner_recovered, incoming_frozen)
                } else {
                    let owner = active_heals
                        .get(&merged_task_id)
                        .map(|task| (&task.heal_type, &task.options, task.source, &task.heal_endpoints))
                        .or_else(|| {
                            retrying_heals.get(&merged_task_id).map(|retry| {
                                let owner = &retry.request;
                                (&owner.heal_type, &owner.options, owner.source, &owner.heal_endpoints)
                            })
                        });
                    owner.is_some_and(|(heal_type, options, source, endpoints)| {
                        replacement_request_compatible(&request, heal_type, options, source)
                            && request.heal_endpoints.iter().all(|endpoint| endpoints.contains(endpoint))
                    })
                };
                if !covered {
                    // A frozen generation cannot certify newly arriving disks.
                    // Leave them discoverable by the scanner for the next pass.
                    admission = HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning);
                }
            }
            let mut promoted_retrying_task_id = None;
            let mut should_notify_scheduler = false;
            if matches!(admission, HealAdmissionResult::Merged) && request.source == HealRequestSource::Admin {
                let is_bucket_heal = matches!(&request.heal_type, HealType::Bucket { .. });
                let bucket_owner_compatible =
                    |owner_source: HealRequestSource, owner_incarnation: Option<Uuid>, owner_options: &HealOptions| {
                        if !is_bucket_heal {
                            return true;
                        }
                        if owner_source == HealRequestSource::Admin {
                            owner_incarnation == request.bucket_incarnation_id
                                && admin_heal_options_compatible(&request.options, owner_options)
                        } else {
                            match (owner_incarnation, request.bucket_incarnation_id) {
                                (Some(existing), Some(incoming)) => existing == incoming,
                                _ => true,
                            }
                        }
                    };
                match duplicate_state {
                    "active" => {
                        let admitted = active_heals.get(&merged_task_id).is_some_and(|active_task| {
                            bucket_owner_compatible(active_task.source, active_task.bucket_incarnation_id, &active_task.options)
                                && active_task.request_rescan(&request.options)
                        });
                        if !admitted {
                            admission = HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning);
                        }
                    }
                    "queued" => {
                        let compatible = queue
                            .requests()
                            .find(|owner| owner.id == merged_task_id)
                            .is_some_and(|owner| {
                                bucket_owner_compatible(owner.source, owner.bucket_incarnation_id, &owner.options)
                            });
                        if compatible {
                            merge_queued_admin_options(&mut queue, &merged_task_id, &request.options, request.priority);
                        } else {
                            admission = HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning);
                        }
                    }
                    "retrying" => {
                        let compatible = retrying_heals.get(&merged_task_id).is_some_and(|retrying| {
                            let owner = &retrying.request;
                            bucket_owner_compatible(owner.source, owner.bucket_incarnation_id, &owner.options)
                        });
                        if !compatible {
                            admission = HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning);
                        } else {
                            let upgraded_options = retrying_heals.get(&merged_task_id).and_then(|retrying| {
                                let merged = merge_admin_options_for_pending_request(
                                    retrying.request.source,
                                    &retrying.request.options,
                                    &request.options,
                                );
                                (merged != retrying.request.options).then_some(merged)
                            });
                            if let Some(merged_options) = upgraded_options
                                && let Some(mut promoted) = retrying_heals.remove(&merged_task_id)
                            {
                                // A sleeping retry timer in scheduler.rs holds a pre-merge clone
                                // of the request. Cancel it and enqueue the upgraded request so
                                // the stronger Admin options take effect on execution.
                                promoted.cancel_token.cancel();
                                promoted.request.options = merged_options;
                                promoted.request.priority = promoted.request.priority.max(request.priority);
                                if queue.push_with_replacement_scope(promoted.request, true) == QueuePushOutcome::Accepted {
                                    publish_heal_queue_length(&queue);
                                    promoted_retrying_task_id = Some(merged_task_id.clone());
                                    should_notify_scheduler = config.event_driven_scheduler_enable;
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }
            if matches!(admission, HealAdmissionResult::Merged)
                && let Some(target) = mrf_notice_target
            {
                let mut targets = lock_mrf_repair_notice_targets(&self.mrf_repair_notice_targets);
                Self::insert_mrf_repair_notice_target(&mut targets, &merged_task_id, target);
            }
            drop(retrying_heals);
            drop(queue);
            drop(active_heals);
            let lock_timing = HealAdmissionLockTiming::finish(
                &self.runtime,
                lock_phase_start,
                active_lock_acquired,
                active_lock_wait,
                active_lock_hold,
            );
            if let Some(promoted_id) = promoted_retrying_task_id {
                let mut completed = self.completed_heals.lock().await;
                if completed
                    .get(&promoted_id)
                    .is_some_and(|entry| completed_status_is_retrying(&entry.status))
                {
                    completed.remove(&promoted_id);
                }
                drop(completed);
                if should_notify_scheduler {
                    self.notify.notify_one();
                }
            }
            Self::record_admission_metric(request.source, admission, "duplicate");
            self.record_admission_observation(HealAdmissionObservation {
                source,
                result: admission,
                context: "duplicate",
                force_start,
                displaced: false,
                start_duration: self.runtime.elapsed(admission_start),
                lock_timing,
            });

            match admission {
                HealAdmissionResult::Merged => {
                    if preserve_alias {
                        self.insert_task_alias(&request.id, &merged_task_id).await;
                    }
                    debug!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_QUEUE_ADMISSION,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        request_id = %request.id,
                        merged_task_id = %merged_task_id,
                        priority = ?request.priority,
                        duplicate_state,
                        result = "merged_duplicate",
                        "Heal queue admission decided"
                    );
                }
                HealAdmissionResult::Dropped(reason) => {
                    demote_to_debug_when!(request.heal_type.is_per_object(), warn, target: "rustfs::heal::manager", {
                        event = EVENT_HEAL_QUEUE_ADMISSION,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        request_id = %request.id,
                        priority = ?request.priority,
                        reason = reason.as_str(),
                        duplicate_state,
                        result = "dropped_duplicate",
                        "Heal queue admission decided"
                    });
                }
                HealAdmissionResult::Accepted | HealAdmissionResult::Full => {}
            }

            return Ok(HealAdmissionReceipt {
                result: admission,
                task_id: merged_task_id,
            });
        }

        if let Some((reason, overlap_task_id)) = rejection {
            drop(retrying_heals);
            drop(queue);
            drop(active_heals);
            let lock_timing = HealAdmissionLockTiming::finish(
                &self.runtime,
                lock_phase_start,
                active_lock_acquired,
                active_lock_wait,
                active_lock_hold,
            );
            Self::record_admission_metric(request.source, HealAdmissionResult::Dropped(reason), "overlap_rejected");
            self.record_admission_observation(HealAdmissionObservation {
                source,
                result: HealAdmissionResult::Dropped(reason),
                context: "overlap_rejected",
                force_start,
                displaced: false,
                start_duration: self.runtime.elapsed(admission_start),
                lock_timing,
            });
            warn!(
                target: "rustfs::heal::manager",
                event = EVENT_HEAL_QUEUE_ADMISSION,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MANAGER,
                request_id = %request.id,
                overlap_task_id = %overlap_task_id,
                reason = reason.as_str(),
                result = "overlap_rejected",
                "Admin heal start rejected by overlap policy"
            );
            return Ok(HealAdmissionReceipt {
                result: HealAdmissionResult::Dropped(reason),
                task_id: overlap_task_id,
            });
        }

        // A best-effort resubmission of an object whose last task reached a
        // terminal verdict is answered from the node-local disposition memory
        // before it can occupy the queue again (backlog#2900).
        if let Some(key) = Self::disposition_gate(&request, mrf_notice_target.as_ref()) {
            let verdict = lock_disposition_cache(&self.disposition_cache).consult(&key, self.runtime.now_instant());
            if let Some((disposition, recorded_task_id, hits, retry_after)) = verdict.rejection() {
                let recorded_task_id = recorded_task_id.to_owned();
                drop(retrying_heals);
                drop(queue);
                drop(active_heals);
                let lock_timing = HealAdmissionLockTiming::finish(
                    &self.runtime,
                    lock_phase_start,
                    active_lock_acquired,
                    active_lock_wait,
                    active_lock_hold,
                );
                let admission = HealAdmissionResult::Dropped(HealAdmissionDropReason::PolicyDropped);
                Self::record_admission_metric(source, admission, "disposition_cache");
                self.record_admission_observation(HealAdmissionObservation {
                    source,
                    result: admission,
                    context: "disposition_cache",
                    force_start,
                    displaced: false,
                    start_duration: self.runtime.elapsed(admission_start),
                    lock_timing,
                });
                debug!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_QUEUE_ADMISSION,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    request_id = %request.id,
                    priority = ?request.priority,
                    source = source.as_str(),
                    disposition = disposition.as_str(),
                    disposition_task_id = %recorded_task_id,
                    disposition_hits = hits,
                    retry_after_ms = retry_after.map(|delay| u64::try_from(delay.as_millis()).unwrap_or(u64::MAX)),
                    result = "dropped_by_disposition",
                    "Heal queue admission answered from the disposition memory"
                );
                return Ok(HealAdmissionReceipt {
                    result: admission,
                    task_id: recorded_task_id,
                });
            }
        }

        let durable_handoff = root_recovery::is_admin_heal_recovery(&request.heal_type, request.source);
        let durable_handoff_required = durable_handoff
            && (request.force_start
                || queue.len() < config.queue_size
                || (Self::can_displace_queued_work(&request)
                    && queue.can_displace_lower_priority_where(request.priority, Self::queued_request_can_be_displaced)));
        // An admin receipt is a control-plane responsibility. Persist it before
        // queue publication so a crash after admission can replay it.
        if durable_handoff_required {
            self.root_recovery.persist(&request).await?;
        }

        let mut task_id = request.id.clone();
        let request_id = request.id.clone();
        let request_heal_type = request.heal_type.clone();
        let request_source = request.source;
        let recovered_replacement = request.source == HealRequestSource::AutoHeal
            && !request.heal_endpoints.is_empty()
            && self
                .replacement_recovery_anchors
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .contains_key(&request.id);
        let admission_decision = if Self::mrf_standby_full(
            &self.quorum_cooldowns,
            &self.runtime,
            &request,
            &active_heals,
            &queue,
            config.queue_size,
        ) {
            Self::record_admission_metric(source, HealAdmissionResult::Full, "quorum_cooldown");
            HealAdmissionDecision::new(HealAdmissionResult::Full)
        } else {
            Self::admit_request_to_queue(&mut queue, request, &config, "submit", recovered_replacement)
        };
        let admission = admission_decision.result;
        if durable_handoff_required && !admission.is_admitted() {
            self.root_recovery
                .remove(&request_id, &request_heal_type, request_source)
                .await?;
        }
        if admission == HealAdmissionResult::Merged
            && let Some(queued_id) = queue.queued_request_id_for_dedup_key(&dedup_key)
        {
            task_id = queued_id.to_owned();
        }
        let should_notify = matches!(admission, HealAdmissionResult::Accepted) && config.event_driven_scheduler_enable;
        let displaced_request = admission_decision
            .displaced_request
            .as_ref()
            .filter(|request| !self.queued_pool_metadata.defer_displaced(request, &mut retrying_heals));
        let displaced_task_id = displaced_request.map(|request| request.id.clone());
        let displaced_now = self.runtime.now_system();
        let displaced_terminal =
            displaced_request.map(|request| record_displaced_terminal_at(&self.displaced_terminals, request, displaced_now));
        if matches!(admission, HealAdmissionResult::Accepted | HealAdmissionResult::Merged)
            && let Some(target) = mrf_notice_target
        {
            let mut targets = lock_mrf_repair_notice_targets(&self.mrf_repair_notice_targets);
            Self::insert_mrf_repair_notice_target(&mut targets, &task_id, target);
        }
        if let Some(displaced_task_id) = &displaced_task_id {
            self.remove_mrf_repair_notice_targets_for_task(displaced_task_id);
        }
        drop(retrying_heals);
        drop(queue);
        drop(active_heals);
        let lock_timing = HealAdmissionLockTiming::finish(
            &self.runtime,
            lock_phase_start,
            active_lock_acquired,
            active_lock_wait,
            active_lock_hold,
        );
        let displaced = displaced_terminal.is_some();

        if let (Some(displaced_task_id), Some(displaced_terminal)) = (displaced_task_id, displaced_terminal) {
            // The queue has already removed the displaced request, so the
            // synchronous terminal sidecar was published before aliases and
            // MRF ownership are cleaned up.
            remove_displaced_task_aliases_at(
                &self.task_aliases,
                &self.displaced_terminals,
                &displaced_task_id,
                &displaced_terminal,
                displaced_now,
            )
            .await;
        }

        if should_notify {
            self.notify.notify_one();
        }

        self.record_admission_observation(HealAdmissionObservation {
            source,
            result: admission,
            context: "submit",
            force_start,
            displaced,
            start_duration: self.runtime.elapsed(admission_start),
            lock_timing,
        });

        Ok(HealAdmissionReceipt {
            result: admission,
            task_id,
        })
    }

    /// Submit heal request.
    pub async fn submit_heal_request(&self, request: HealRequest) -> Result<HealAdmissionResult> {
        Ok(self
            .submit_heal_request_with_receipt_alias_and_mrf_notice(request, true, false, None, false)
            .await?
            .result)
    }

    /// Get task status
    /// Ordered task-state lookup shared by every status/report query. The
    /// map precedence mirrors the historical per-method cascades exactly:
    /// active, then retrying, then completed — where a completed entry in a
    /// retrying state outranks the queue so a retrying task reports
    /// Retrying, never Pending — then the queue, and finally a terminal
    /// completed entry. `heal_path` additionally constrains the map matches
    /// the way the `*_for_path` variants always have.
    async fn lookup_task_state(&self, canonical_task_id: &str, heal_path: Option<&str>) -> Result<TaskStateLookup> {
        let state = self.lookup_memory_task_state(canonical_task_id, heal_path).await;
        if !matches!(state, TaskStateLookup::NotFound) {
            return Ok(state);
        }
        if let Some(completed) = self.root_recovery.completed(canonical_task_id).await?
            && heal_path.is_none_or(|path| heal_type_matches_path(&completed.heal_type, path))
        {
            return Ok(TaskStateLookup::Completed(Arc::new(completed)));
        }
        // A durable record that cannot run still answers with its reason.
        if let Some(reason) = self.root_recovery.record_issue(canonical_task_id).await {
            return Ok(TaskStateLookup::Unrunnable(reason));
        }
        Ok(TaskStateLookup::NotFound)
    }

    async fn lookup_memory_task_state(&self, canonical_task_id: &str, heal_path: Option<&str>) -> TaskStateLookup {
        self.lookup_matching_task(canonical_task_id, |ty| heal_path.is_none_or(|path| heal_type_matches_path(ty, path)))
            .await
    }

    async fn lookup_matching_task(&self, canonical_task_id: &str, matches_path: impl Fn(&HealType) -> bool) -> TaskStateLookup {
        {
            let active_heals = self.active_heals.lock().await;
            if let Some(task) = active_heals
                .get(canonical_task_id)
                .filter(|task| matches_path(&task.heal_type))
            {
                return TaskStateLookup::Active(Arc::clone(task));
            }
        }

        {
            let retrying_heals = self.retrying_heals.lock().await;
            if let Some(retrying) = retrying_heals
                .get(canonical_task_id)
                .filter(|retrying| matches_path(&retrying.request.heal_type))
            {
                return TaskStateLookup::Retrying(retrying.status(), retrying.request.options.clone(), retrying.request.source);
            }
        }

        // One completed-map pass (single lock + prune): a retrying completion
        // returns immediately; a terminal completion is held back until the
        // queue has been checked, so queued work outranks it.
        let mut terminal_completed: Option<Arc<CompletedHealStatus>> = None;
        let now = self.runtime.now_system();
        {
            let mut completed_heals = self.completed_heals.lock().await;
            prune_completed_heal_statuses_at(&mut completed_heals, now);
            if let Some(completed) = completed_heals.get(canonical_task_id).filter(|c| matches_path(&c.heal_type)) {
                if completed_status_is_retrying(&completed.status) {
                    return TaskStateLookup::Completed(Arc::clone(completed));
                }
                terminal_completed = Some(Arc::clone(completed));
            }
        }

        {
            let queue = self.heal_queue.lock().await;
            if let Some(request) = queue.request_matching_id_and_path(canonical_task_id, &matches_path) {
                return TaskStateLookup::Queued(request.options.clone(), request.source);
            }
        }

        if terminal_completed.is_none() {
            let mut displaced_terminals = lock_displaced_terminals(&self.displaced_terminals);
            prune_completed_heal_statuses_at(&mut displaced_terminals, now);
            terminal_completed = displaced_terminals
                .get(canonical_task_id)
                .filter(|terminal| matches_path(&terminal.heal_type))
                .cloned();
        }

        if let Some(completed) = terminal_completed {
            return TaskStateLookup::Completed(completed);
        }
        TaskStateLookup::NotFound
    }

    async fn publish_admin_terminal(
        &self,
        task_id: &str,
        heal_type: &HealType,
        source: HealRequestSource,
        completed: &CompletedHealStatus,
    ) -> Result<bool> {
        self.root_recovery
            .persist_terminal(task_id, heal_type, source, completed)
            .await
    }

    async fn publish_admin_cancelled_terminal(
        &self,
        task_id: &str,
        heal_type: &HealType,
        source: HealRequestSource,
        options: &HealOptions,
    ) -> Result<bool> {
        let previous = self.completed_heals.lock().await.get(task_id).cloned();
        let mut completed = CompletedHealStatus {
            task_id: task_id.to_owned(),
            source,
            outcome: None,
            progress: None,
            retained_bytes: std::sync::OnceLock::new(),
            heal_type: heal_type.clone(),
            options: options.clone(),
            status: HealTaskStatus::Cancelled,
            result_items_truncated: false,
            completed_at: self.runtime.now_system(),
            seqed_items: Vec::new(),
            next_seq: 0,
            min_seq: 0,
        };
        if let Some(previous) = previous.filter(|previous| previous.heal_type == *heal_type) {
            completed.progress = previous.progress.clone();
            completed.outcome = previous.outcome.as_deref().cloned().map(|mut outcome| {
                outcome.finish(Some(crate::heal::outcome::HealAbortReason::Cancelled));
                Arc::new(outcome)
            });
            completed.seqed_items = previous.seqed_items.clone();
            completed.next_seq = previous.next_seq;
            completed.min_seq = previous.min_seq;
            completed.result_items_truncated = previous.result_items_truncated;
        }
        self.publish_admin_terminal(task_id, heal_type, source, &completed).await
    }

    pub(crate) async fn replacement_generation_is_running(&self, task_id: &str) -> bool {
        let task = self.active_heals.lock().await.get(task_id).cloned();
        task.is_some_and(|task| task.replacement_is_running())
    }

    pub async fn get_task_status(&self, task_id: &str) -> Result<HealTaskStatus> {
        let canonical_task_id = self.canonical_task_id(task_id).await;
        match self.lookup_task_state(&canonical_task_id, None).await? {
            TaskStateLookup::Active(task) => Ok(task.get_status().await),
            TaskStateLookup::Retrying(status, _, _) => Ok(status),
            TaskStateLookup::Completed(completed) => Ok(completed.status.clone()),
            TaskStateLookup::Queued(_, _) => Ok(HealTaskStatus::Pending),
            TaskStateLookup::Unrunnable(error) => Ok(HealTaskStatus::Failed { error }),
            TaskStateLookup::NotFound => Err(Error::TaskNotFound {
                task_id: task_id.to_string(),
            }),
        }
    }

    pub async fn get_task_report(&self, task_id: &str) -> Result<HealTaskReport> {
        self.get_task_report_since(task_id, None).await
    }

    /// Incremental variant of [`Self::get_task_report`] (HS-06): `since` is
    /// the client's last seen sequence number; `None` keeps the legacy
    /// full-snapshot semantics.
    pub async fn get_task_report_since(&self, task_id: &str, since: Option<u64>) -> Result<HealTaskReport> {
        let canonical_task_id = self.canonical_task_id(task_id).await;
        match self.lookup_task_state(&canonical_task_id, None).await? {
            TaskStateLookup::Active(task) => Ok(active_task_report(&task, since).await),
            TaskStateLookup::Retrying(status, options, _) => Ok(empty_task_report_with_options(status, options)),
            TaskStateLookup::Completed(completed) => Ok(completed_task_report(&completed, since)),
            TaskStateLookup::Queued(options, _) => Ok(empty_task_report_with_options(HealTaskStatus::Pending, options)),
            TaskStateLookup::Unrunnable(error) => {
                Ok(empty_task_report_with_options(HealTaskStatus::Failed { error }, HealOptions::default()))
            }
            TaskStateLookup::NotFound => Err(Error::TaskNotFound {
                task_id: task_id.to_string(),
            }),
        }
    }

    pub async fn get_task_report_for_path(&self, heal_path: &str, task_id: &str) -> Result<HealTaskReport> {
        self.get_task_report_for_path_since(heal_path, task_id, None).await
    }

    /// Resolve a node-owned automatic task without granting local control over
    /// Admin tasks. The source and report come from the same state snapshot.
    pub async fn get_local_automatic_task_report(
        &self,
        heal_path: &str,
        task_id: &str,
        since: Option<u64>,
    ) -> Result<Option<HealTaskReport>> {
        self.local_automatic_report(task_id, since, |ty| heal_type_matches_path(ty, heal_path))
            .await
    }

    /// V5 authorizes a single S3 object. Legacy traversal matching permits bucket
    /// selectors and trims slashes, which would widen that authorization.
    pub(super) async fn local_automatic_object_report(
        &self,
        task_id: &str,
        bucket: &str,
        object: &str,
    ) -> Result<Option<HealTaskReport>> {
        self.local_automatic_report(task_id, None, |ty| match ty {
            HealType::Object {
                bucket: b, object: o, ..
            }
            | HealType::Metadata { bucket: b, object: o }
            | HealType::ECDecode {
                bucket: b, object: o, ..
            }
            | HealType::DeleteMarkerPurge {
                bucket: b, object: o, ..
            } => b == bucket && o == object,
            _ => false,
        })
        .await
    }

    async fn local_automatic_report(
        &self,
        task_id: &str,
        since: Option<u64>,
        matches_path: impl Fn(&HealType) -> bool,
    ) -> Result<Option<HealTaskReport>> {
        let canonical_task_id = self.canonical_task_id(task_id).await;
        if canonical_task_id != task_id {
            return Ok(None);
        }
        let state = self.lookup_matching_task(&canonical_task_id, matches_path).await;
        let source = match &state {
            TaskStateLookup::Active(task) => task.source,
            TaskStateLookup::Retrying(_, _, source) | TaskStateLookup::Queued(_, source) => *source,
            TaskStateLookup::Completed(completed) if completed.task_id == task_id => completed.source,
            TaskStateLookup::Completed(_) => return Ok(None),
            TaskStateLookup::Unrunnable(_) | TaskStateLookup::NotFound => return Ok(None),
        };
        if !matches!(
            source,
            HealRequestSource::Scanner | HealRequestSource::Mrf | HealRequestSource::AutoHeal | HealRequestSource::ReadRepair
        ) {
            return Ok(None);
        }
        let report = match state {
            TaskStateLookup::Active(task) => active_task_report(&task, since).await,
            TaskStateLookup::Retrying(status, options, _) => empty_task_report_with_options(status, options),
            TaskStateLookup::Completed(completed) => completed_task_report(&completed, since),
            TaskStateLookup::Queued(options, _) => empty_task_report_with_options(HealTaskStatus::Pending, options),
            TaskStateLookup::Unrunnable(_) | TaskStateLookup::NotFound => return Ok(None),
        };
        Ok(Some(report))
    }

    pub(crate) async fn mrf_task_observation(&self, task_id: &str) -> Option<(HealRequestSource, &'static str)> {
        fn status_label(status: &HealTaskStatus) -> &'static str {
            match status {
                HealTaskStatus::Pending => "pending",
                HealTaskStatus::Running => "running",
                HealTaskStatus::Retrying { .. } => "retrying",
                HealTaskStatus::Completed => "execution_completed",
                HealTaskStatus::Failed { .. } => "failed",
                HealTaskStatus::Cancelled => "cancelled",
                HealTaskStatus::Timeout => "timed_out",
            }
        }

        // Task IDs in attempts are canonical. Use point lookups and check
        // expiry on the selected entry. Scheduler writes own retention.
        let active = self.active_heals.lock().await.get(task_id).cloned();
        if let Some(task) = active {
            return Some((task.source, status_label(&task.get_status().await)));
        }
        if let Some(retrying) = self.retrying_heals.lock().await.get(task_id) {
            return Some((retrying.request.source, "retrying"));
        }
        let now = self.runtime.now_system();
        let matches = |entry: &&Arc<CompletedHealStatus>| entry.task_id == task_id && entry.retained_at(now);
        let completed = self.completed_heals.lock().await.get(task_id).filter(matches).cloned();
        if let Some(entry) = completed.as_ref().filter(|entry| completed_status_is_retrying(&entry.status)) {
            return Some((entry.source, status_label(&entry.status)));
        }
        if let Some(source) = self.heal_queue.lock().await.task_source(task_id) {
            return Some((source, "pending"));
        }
        let completed = completed.or_else(|| {
            lock_displaced_terminals(&self.displaced_terminals)
                .get(task_id)
                .filter(matches)
                .cloned()
        });
        completed.map(|entry| (entry.source, status_label(&entry.status)))
    }

    /// Incremental variant of [`Self::get_task_report_for_path`] (HS-06).
    pub async fn get_task_report_for_path_since(
        &self,
        heal_path: &str,
        task_id: &str,
        since: Option<u64>,
    ) -> Result<HealTaskReport> {
        let canonical_task_id = self.canonical_task_id(task_id).await;
        match self.lookup_task_state(&canonical_task_id, Some(heal_path)).await? {
            TaskStateLookup::Active(task) => Ok(active_task_report(&task, since).await),
            TaskStateLookup::Retrying(status, options, _) => Ok(empty_task_report_with_options(status, options)),
            TaskStateLookup::Completed(completed) => Ok(completed_task_report(&completed, since)),
            TaskStateLookup::Queued(options, _) => Ok(empty_task_report_with_options(HealTaskStatus::Pending, options)),
            TaskStateLookup::Unrunnable(error) => {
                Ok(empty_task_report_with_options(HealTaskStatus::Failed { error }, HealOptions::default()))
            }
            TaskStateLookup::NotFound => {
                if self.path_has_task(heal_path).await {
                    return Err(Error::InvalidClientToken);
                }
                Err(Error::TaskNotFound {
                    task_id: task_id.to_string(),
                })
            }
        }
    }

    /// Get task status for a path-bound client token.
    ///
    /// If the token is unknown but no task remains for the path, the caller can
    /// treat it as an already-finished sequence. If the path still has a live or
    /// recently completed task, a different token is invalid for that path.
    pub async fn get_task_status_for_path(&self, heal_path: &str, task_id: &str) -> Result<HealTaskStatus> {
        let canonical_task_id = self.canonical_task_id(task_id).await;
        match self.lookup_task_state(&canonical_task_id, Some(heal_path)).await? {
            TaskStateLookup::Active(task) => Ok(task.get_status().await),
            TaskStateLookup::Retrying(status, _, _) => Ok(status),
            TaskStateLookup::Completed(completed) => Ok(completed.status.clone()),
            TaskStateLookup::Queued(_, _) => Ok(HealTaskStatus::Pending),
            TaskStateLookup::Unrunnable(error) => Ok(HealTaskStatus::Failed { error }),
            TaskStateLookup::NotFound => {
                if self.path_has_task(heal_path).await {
                    return Err(Error::InvalidClientToken);
                }
                Err(Error::TaskNotFound {
                    task_id: task_id.to_string(),
                })
            }
        }
    }

    async fn path_has_task(&self, heal_path: &str) -> bool {
        {
            let active_heals = self.active_heals.lock().await;
            if active_heals
                .values()
                .any(|task| heal_type_matches_path(&task.heal_type, heal_path))
            {
                return true;
            }
        }

        {
            let queue = self.heal_queue.lock().await;
            if queue.contains_matching(|request| heal_type_matches_path(&request.heal_type, heal_path)) {
                return true;
            }
        }

        {
            let retrying_heals = self.retrying_heals.lock().await;
            if retrying_heals
                .values()
                .any(|retrying| heal_type_matches_path(&retrying.request.heal_type, heal_path))
            {
                return true;
            }
        }

        let now = self.runtime.now_system();
        let mut completed_heals = self.completed_heals.lock().await;
        prune_completed_heal_statuses_at(&mut completed_heals, now);
        if completed_heals
            .values()
            .any(|completed| heal_type_matches_path(&completed.heal_type, heal_path))
        {
            return true;
        }
        drop(completed_heals);

        {
            let mut displaced_terminals = lock_displaced_terminals(&self.displaced_terminals);
            prune_completed_heal_statuses_at(&mut displaced_terminals, now);
            if displaced_terminals
                .values()
                .any(|terminal| heal_type_matches_path(&terminal.heal_type, heal_path))
            {
                return true;
            }
        }

        self.root_recovery.completed_matches_path(heal_path).await.unwrap_or(false)
    }

    /// Get task progress
    pub async fn get_active_tasks_count(&self) -> usize {
        let active_heals = self.active_heals.lock().await;
        publish_active_heal_count(&active_heals);
        active_heals.len()
    }

    pub async fn get_task_progress(&self, task_id: &str) -> Result<HealProgress> {
        let canonical_task_id = self.canonical_task_id(task_id).await;
        let progress = match self.lookup_task_state(&canonical_task_id, None).await? {
            TaskStateLookup::Active(task) => Some(task.get_progress().await),
            TaskStateLookup::Completed(completed) => completed.progress.clone(),
            _ => None,
        };
        progress.ok_or_else(|| Error::TaskNotFound {
            task_id: task_id.to_string(),
        })
    }

    /// Cancel task
    pub async fn cancel_task(&self, task_id: &str) -> Result<()> {
        let canonical_task_id = self.canonical_task_id(task_id).await;
        // Select and retire the owner atomically with scheduler transitions.
        // All multi-map paths acquire active -> queue -> retrying.
        let mut active_heals = self.active_heals.lock().await;
        let mut queue = self.heal_queue.lock().await;
        let mut retrying_heals = self.retrying_heals.lock().await;
        {
            if let Some(task) = active_heals.get(&canonical_task_id) {
                let completed = CompletedHealStatus::snapshot(task, HealTaskStatus::Cancelled).await;
                self.publish_admin_terminal(&canonical_task_id, &task.heal_type, task.source, &completed)
                    .await?;
                self.root_recovery.remove(&task.id, &task.heal_type, task.source).await?;
                task.cancel().await?;
                publish_completed_heal_at(
                    &self.completed_heals,
                    &self.task_aliases,
                    &canonical_task_id,
                    completed,
                    true,
                    self.runtime.now_system(),
                )
                .await;
                active_heals.remove(&canonical_task_id);
                publish_active_heal_count(&active_heals);
                info!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_MANAGER_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    task_id = %canonical_task_id,
                    state = "cancelled_active_task",
                    "Heal manager cancelled active task"
                );
                drop(retrying_heals);
                drop(queue);
                drop(active_heals);
                self.remove_aliases_for_task(&canonical_task_id).await;
                self.remove_mrf_repair_notice_targets_for_task(&canonical_task_id);
                return Ok(());
            }
        }

        {
            if let Some(retrying) = retrying_heals.get(&canonical_task_id) {
                self.publish_admin_cancelled_terminal(
                    &canonical_task_id,
                    &retrying.request.heal_type,
                    retrying.request.source,
                    &retrying.request.options,
                )
                .await?;
                self.root_recovery
                    .remove(&canonical_task_id, &retrying.request.heal_type, retrying.request.source)
                    .await?;
            }
            if let Some(retrying) = retrying_heals.remove(&canonical_task_id) {
                retrying.cancel_token.cancel();
                self.queued_pool_metadata.lock().remove(&canonical_task_id);
                drop(retrying_heals);
                drop(queue);
                drop(active_heals);
                self.completed_heals.lock().await.remove(&canonical_task_id);
                self.remove_aliases_for_task(&canonical_task_id).await;
                self.remove_mrf_repair_notice_targets_for_task(&canonical_task_id);
                info!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_MANAGER_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    task_id = %canonical_task_id,
                    state = "cancelled_retrying_task",
                    "Heal manager cancelled retrying task"
                );
                return Ok(());
            }
        }

        if let Some(request) = queue.requests().find(|request| request.id == canonical_task_id) {
            self.publish_admin_cancelled_terminal(&canonical_task_id, &request.heal_type, request.source, &request.options)
                .await?;
            self.root_recovery
                .remove(&request.id, &request.heal_type, request.source)
                .await?;
        }
        if queue.remove_request_id(&canonical_task_id).is_some() {
            self.queued_pool_metadata.lock().remove(&canonical_task_id);
            publish_heal_queue_length(&queue);
            info!(
                target: "rustfs::heal::manager",
                event = EVENT_HEAL_MANAGER_STATE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_MANAGER,
                task_id = %canonical_task_id,
                state = "cancelled_queued_task",
                "Heal manager cancelled queued task"
            );
            drop(retrying_heals);
            drop(queue);
            drop(active_heals);
            self.remove_aliases_for_task(&canonical_task_id).await;
            self.remove_mrf_repair_notice_targets_for_task(&canonical_task_id);
            return Ok(());
        }

        let cancelled_pending = self.root_recovery.cancel_pending(&canonical_task_id).await?;
        drop(retrying_heals);
        drop(queue);
        drop(active_heals);
        if cancelled_pending {
            return Ok(());
        }
        Err(Error::TaskNotFound {
            task_id: task_id.to_string(),
        })
    }

    /// Cancel all queued or active tasks matching a heal path.
    pub async fn cancel_tasks_for_path(&self, heal_path: &str) -> Result<usize> {
        let mut cancelled = 0usize;

        {
            let mut active_heals = self.active_heals.lock().await;
            let task_ids = active_heals
                .iter()
                .filter_map(|(task_id, task)| heal_type_matches_path(&task.heal_type, heal_path).then_some(task_id.clone()))
                .collect::<Vec<_>>();

            for task_id in &task_ids {
                if let Some(task) = active_heals.get(task_id) {
                    let completed = CompletedHealStatus::snapshot(task, HealTaskStatus::Cancelled).await;
                    self.publish_admin_terminal(task_id, &task.heal_type, task.source, &completed)
                        .await?;
                    self.root_recovery.remove(&task.id, &task.heal_type, task.source).await?;
                    task.cancel().await?;
                    publish_completed_heal_at(
                        &self.completed_heals,
                        &self.task_aliases,
                        task_id,
                        completed,
                        true,
                        self.runtime.now_system(),
                    )
                    .await;
                }
                active_heals.remove(task_id);
                cancelled += 1;
            }

            if cancelled > 0 {
                publish_active_heal_count(&active_heals);
            }
            drop(active_heals);
            for task_id in &task_ids {
                self.remove_aliases_for_task(task_id).await;
                self.remove_mrf_repair_notice_targets_for_task(task_id);
            }
        }

        {
            let mut retrying_heals = self.retrying_heals.lock().await;
            let task_ids = retrying_heals
                .iter()
                .filter_map(|(task_id, retrying)| {
                    heal_type_matches_path(&retrying.request.heal_type, heal_path).then_some(task_id.clone())
                })
                .collect::<Vec<_>>();

            for task_id in &task_ids {
                if let Some(retrying) = retrying_heals.get(task_id) {
                    self.publish_admin_cancelled_terminal(
                        task_id,
                        &retrying.request.heal_type,
                        retrying.request.source,
                        &retrying.request.options,
                    )
                    .await?;
                    self.root_recovery
                        .remove(task_id, &retrying.request.heal_type, retrying.request.source)
                        .await?;
                }
                if let Some(retrying) = retrying_heals.remove(task_id) {
                    retrying.cancel_token.cancel();
                    self.queued_pool_metadata.lock().remove(task_id);
                    cancelled += 1;
                }
            }
            drop(retrying_heals);

            if !task_ids.is_empty() {
                let mut completed_heals = self.completed_heals.lock().await;
                for task_id in &task_ids {
                    completed_heals.remove(task_id);
                }
                drop(completed_heals);

                for task_id in &task_ids {
                    self.remove_aliases_for_task(task_id).await;
                    self.remove_mrf_repair_notice_targets_for_task(task_id);
                }
            }
        }

        let queued_matches = {
            let queue = self.heal_queue.lock().await;
            queue
                .requests()
                .filter(|request| heal_type_matches_path(&request.heal_type, heal_path))
                .cloned()
                .collect::<Vec<_>>()
        };
        for request in &queued_matches {
            self.publish_admin_cancelled_terminal(&request.id, &request.heal_type, request.source, &request.options)
                .await?;
            self.root_recovery
                .remove(&request.id, &request.heal_type, request.source)
                .await?;
        }
        let mut queue = self.heal_queue.lock().await;
        let queued_cancelled = queue.remove_matching(|request| heal_type_matches_path(&request.heal_type, heal_path));
        if !queued_cancelled.is_empty() {
            let mut metadata = self.queued_pool_metadata.lock();
            for request in &queued_cancelled {
                metadata.remove(&request.id);
            }
            publish_heal_queue_length(&queue);
            cancelled += queued_cancelled.len();
        }
        drop(queue);
        for request in &queued_cancelled {
            self.remove_aliases_for_task(&request.id).await;
            self.remove_mrf_repair_notice_targets_for_task(&request.id);
        }

        for pending in self
            .root_recovery
            .pending()
            .await?
            .into_iter()
            .filter(|pending| heal_type_matches_path(&pending.heal_type, heal_path))
        {
            if self.root_recovery.cancel_pending(&pending.id).await? {
                cancelled += 1;
            }
        }
        if cancelled == 0 {
            return Err(Error::TaskNotFound {
                task_id: heal_path.to_string(),
            });
        }

        info!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_MANAGER_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            heal_path,
            cancelled,
            state = "cancelled_path_tasks",
            "Heal manager cancelled tasks for path"
        );
        Ok(cancelled)
    }

    /// Get statistics
    pub async fn get_statistics(&self) -> HealStatistics {
        self.statistics.read().await.clone()
    }

    /// Get active task count
    pub async fn get_active_task_count(&self) -> usize {
        let active_heals = self.active_heals.lock().await;
        publish_active_heal_count(&active_heals);
        active_heals.len()
    }

    /// Get queue length
    pub async fn get_queue_length(&self) -> usize {
        let queue = self.heal_queue.lock().await;
        publish_heal_queue_length(&queue);
        queue.len()
    }

    pub async fn operations_snapshot(&self) -> HealOperationsSnapshot {
        // Match the scheduler's active -> queue order. Retry transitions also
        // acquire active before retrying, so the three sets form one snapshot.
        let active_heals = self.active_heals.lock().await;
        let queue = self.heal_queue.lock().await;
        let retrying_heals = self.retrying_heals.lock().await;
        let (queued_by_priority, queued_by_source) = queue.operation_counts();
        let mut active_by_priority = HealPriorityCounts::default();
        let mut active_by_source = HealSourceCounts::default();
        for task in active_heals.values() {
            active_by_priority.increment(task.priority);
            active_by_source.increment(task.source);
        }
        let mut retrying_by_priority = HealPriorityCounts::default();
        let mut retrying_by_source = HealSourceCounts::default();
        for retrying in retrying_heals.values() {
            retrying_by_priority.increment(retrying.request.priority);
            retrying_by_source.increment(retrying.request.source);
        }
        publish_active_heal_count(&active_heals);
        publish_heal_queue_length(&queue);
        let queue_length = usize_to_u64_saturated(queue.len());
        let active_tasks = usize_to_u64_saturated(active_heals.len());
        let retrying_tasks = usize_to_u64_saturated(retrying_heals.len());
        drop(retrying_heals);
        drop(queue);
        drop(active_heals);
        let admission = *lock_admission_telemetry(&self.admission_telemetry);

        HealOperationsSnapshot {
            queue_length,
            active_tasks,
            retrying_tasks,
            queued_by_priority,
            active_by_priority,
            retrying_by_priority,
            queued_by_source,
            active_by_source,
            retrying_by_source,
            admission,
        }
    }

    pub async fn active_progress_snapshot(&self) -> Option<HealProgress> {
        let active_tasks = {
            let active_heals = self.active_heals.lock().await;
            active_heals.values().cloned().collect::<Vec<_>>()
        };
        if active_tasks.is_empty() {
            return None;
        }

        let mut progresses = Vec::with_capacity(active_tasks.len());
        for task in active_tasks {
            progresses.push(task.get_progress().await);
        }
        crate::heal::progress::aggregate_heal_progress(progresses)
    }
}

impl std::fmt::Debug for HealManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HealManager")
            .field("config", &"<config>")
            .field("state", &"<state>")
            .field("active_heals_count", &"<active_heals>")
            .field("queue_length", &"<queue>")
            .finish()
    }
}

mod auto_scan;
mod disposition;
mod queue;
pub(crate) mod root_recovery;
mod scheduler;
mod unclean_shutdown;

use disposition::{HealDispositionCache, HealDispositionKey, lock_disposition_cache};
use queue::*;
use scheduler::*;
use unclean_shutdown::*;

#[cfg(test)]
mod tests;
#[cfg(test)]
pub(in crate::heal) use tests::process_manager_queue_once;

#[cfg(test)]
mod coalescing_rescan_tests {
    use super::*;
    use crate::heal::DiskStore;
    use crate::heal::storage::{HealListItem, HealObjectInfo, HealStorageAPI, ReplacementResumeDisk};
    use crate::heal::storage_api::status::BucketInfo;
    use crate::heal::storage_api::storage::DiskSetSelector;
    use rustfs_heal_contracts::heal_channel::{HealOpts, HealScanMode};
    use std::sync::atomic::AtomicUsize;

    struct CoalescingRescanStorage {
        incarnation: Uuid,
        bucket_heal_calls: AtomicUsize,
        healed_objects: StdMutex<Vec<(String, HealScanMode)>>,
        pass1_paused_at_second_object: Notify,
        pass1_release: Notify,
        pause_on_first_pass_tail: bool,
    }

    impl CoalescingRescanStorage {
        fn new(pause_on_first_pass_tail: bool) -> Self {
            Self {
                incarnation: Uuid::new_v4(),
                bucket_heal_calls: AtomicUsize::new(0),
                healed_objects: StdMutex::new(Vec::new()),
                pass1_paused_at_second_object: Notify::new(),
                pass1_release: Notify::new(),
                pause_on_first_pass_tail,
            }
        }
    }

    #[async_trait::async_trait]
    impl HealStorageAPI for CoalescingRescanStorage {
        async fn bucket_incarnation_id(&self, _bucket: &str) -> Result<Option<Uuid>> {
            Ok(Some(self.incarnation))
        }

        async fn admit_bucket_incarnation(&self, _bucket: &str) -> Result<Uuid> {
            Ok(self.incarnation)
        }

        async fn heal_bucket_at_incarnation(&self, bucket: &str, _expected: Uuid, opts: &HealOpts) -> Result<HealResultItem> {
            self.heal_bucket(bucket, opts).await
        }

        async fn heal_object_at_incarnation(
            &self,
            bucket: &str,
            object: &str,
            version_id: Option<&str>,
            _expected: Uuid,
            opts: &HealOpts,
        ) -> Result<crate::heal::storage::HealStorageObjectResult> {
            self.heal_object_with_receipt(bucket, object, version_id, opts).await
        }

        async fn get_object_meta(&self, _bucket: &str, _object: &str) -> Result<Option<HealObjectInfo>> {
            Ok(None)
        }

        async fn ec_decode_rebuild(&self, _bucket: &str, _object: &str) -> Result<Vec<u8>> {
            Ok(Vec::new())
        }

        async fn get_bucket_info(&self, bucket: &str) -> Result<Option<BucketInfo>> {
            Ok(Some(BucketInfo {
                name: bucket.to_string(),
                ..Default::default()
            }))
        }

        async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
            Ok(Vec::new())
        }

        async fn list_buckets_for_admin_heal(&self, _selector: Option<DiskSetSelector>) -> Result<Vec<BucketInfo>> {
            Ok(Vec::new())
        }

        async fn object_exists(&self, _bucket: &str, _object: &str) -> Result<bool> {
            Ok(true)
        }

        async fn heal_object(
            &self,
            _bucket: &str,
            object: &str,
            _version_id: Option<&str>,
            opts: &HealOpts,
        ) -> Result<(HealResultItem, Option<Error>)> {
            if self.pause_on_first_pass_tail && object == "ec-bitrot-1" && self.bucket_heal_calls.load(Ordering::Acquire) == 1 {
                self.pass1_paused_at_second_object.notify_one();
                self.pass1_release.notified().await;
            }
            self.healed_objects
                .lock()
                .expect("healed objects lock")
                .push((object.to_string(), opts.scan_mode));
            Ok((HealResultItem::default(), None))
        }

        async fn heal_bucket(&self, _bucket: &str, _opts: &HealOpts) -> Result<HealResultItem> {
            self.bucket_heal_calls.fetch_add(1, Ordering::AcqRel);
            Ok(HealResultItem::default())
        }

        async fn heal_format(&self, _dry_run: bool) -> Result<(HealResultItem, Option<Error>)> {
            Ok((HealResultItem::default(), None))
        }

        async fn heal_replacement_format(
            &self,
            _dry_run: bool,
            _pool_index: usize,
            _set_index: usize,
            _targets: &[String],
        ) -> Result<(HealResultItem, Option<Error>)> {
            Ok((HealResultItem::default(), None))
        }

        async fn list_objects_for_heal_page(
            &self,
            _bucket: &str,
            _prefix: &str,
            _continuation_token: Option<&str>,
            _include_lifecycle_object_info: bool,
        ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
            let items = ["ec-bitrot-0", "ec-bitrot-1"]
                .into_iter()
                .map(|name| HealListItem {
                    name: name.to_string(),
                    version_id: None,
                    mod_time_unix_nanos: None,
                    lifecycle_object_info: None,
                    is_delete_marker: false,
                })
                .collect();
            Ok((items, None, false))
        }

        async fn get_disk_for_resume(&self, _set_disk_id: &str) -> Result<DiskStore> {
            Err(Error::other("unused"))
        }

        async fn get_replacement_resume_disk(
            &self,
            _set_disk_id: &str,
            _task_id: &str,
            _excluded_targets: &[String],
        ) -> Result<ReplacementResumeDisk> {
            Err(Error::other("unused"))
        }
    }

    fn admin_deep_bucket_request(bucket: &str) -> HealRequest {
        let mut request = HealRequest::new(
            HealType::Bucket {
                bucket: bucket.to_string(),
            },
            HealOptions {
                scan_mode: HealScanMode::Deep,
                recursive: true,
                recreate_missing: true,
                update_parity: true,
                ..HealOptions::default()
            },
            HealPriority::High,
        );
        request.source = HealRequestSource::Admin;
        request
    }

    #[tokio::test]
    async fn admin_merge_into_active_bucket_heal_runs_coalesced_rescan_before_completion() {
        let storage = Arc::new(CoalescingRescanStorage::new(true));
        let config = HealConfig {
            enable_auto_heal: false,
            overlap_policy: HealOverlapPolicy::Merge,
            ..HealConfig::default()
        };
        let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), Some(config));
        manager.start().await.expect("manager should start");

        let first = manager
            .submit_heal_request_with_receipt(admin_deep_bucket_request("bitrot-bucket"))
            .await
            .expect("first admin heal should be admitted");
        assert_eq!(first.result, HealAdmissionResult::Accepted);

        // Wait until Pass 1 has already passed `ec-bitrot-0` and is paused on `ec-bitrot-1`.
        tokio::time::timeout(Duration::from_secs(5), storage.pass1_paused_at_second_object.notified())
            .await
            .expect("Pass 1 should reach tail object");

        // Submit a second Admin bucket heal while Pass 1 is still Active (e.g. after bitrot injected into ec-bitrot-0).
        let second = manager
            .submit_heal_request_with_receipt(admin_deep_bucket_request("bitrot-bucket"))
            .await
            .expect("overlapping active admin heal should merge");
        assert_eq!(second.result, HealAdmissionResult::Merged);
        assert_eq!(second.task_id, first.task_id);

        // Release Pass 1 and wait for the task to reach terminal Completed.
        storage.pass1_release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if matches!(manager.get_task_status(&first.task_id).await, Ok(HealTaskStatus::Completed))
                    && manager.active_heals.lock().await.is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("merged admin heal should complete after coalesced rescan");

        assert_eq!(
            storage.bucket_heal_calls.load(Ordering::Acquire),
            2,
            "merging an admin heal into an active bucket task must trigger a follow-up rescan pass"
        );
        {
            let healed = storage.healed_objects.lock().expect("healed objects lock");
            let ec0_passes = healed
                .iter()
                .filter(|(name, mode)| name == "ec-bitrot-0" && *mode == HealScanMode::Deep)
                .count();
            let ec1_passes = healed
                .iter()
                .filter(|(name, mode)| name == "ec-bitrot-1" && *mode == HealScanMode::Deep)
                .count();
            assert_eq!(ec0_passes, 2, "ec-bitrot-0 must be re-scanned on the coalesced pass");
            assert_eq!(ec1_passes, 2, "ec-bitrot-1 must be re-scanned on the coalesced pass");
        }

        let _ = manager.stop().await;
    }

    #[tokio::test]
    async fn admin_merge_during_scheduler_completion_handoff_reenters_once_without_premature_completion() {
        let storage = Arc::new(CoalescingRescanStorage::new(false));
        let config = HealConfig {
            enable_auto_heal: false,
            overlap_policy: HealOverlapPolicy::Merge,
            ..HealConfig::default()
        };
        let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), Some(config));
        let first_req = admin_deep_bucket_request("bitrot-handoff-bucket");
        let owner_id = first_req.id.clone();

        let hook = Arc::new(RescanHandoffTestHook {
            task_id: owner_id.clone(),
            reached: Notify::new(),
            release: Notify::new(),
        });
        *RESCAN_HANDOFF_TEST_HOOK.lock().await = Some(Arc::clone(&hook));

        manager.start().await.expect("manager should start");
        let first = manager
            .submit_heal_request_with_receipt(first_req)
            .await
            .expect("first admin heal should be admitted");
        assert_eq!(first.result, HealAdmissionResult::Accepted);

        // Wait until Pass 1 finished `execute_owned` and paused just before `active_heals` lock.
        tokio::time::timeout(Duration::from_secs(5), hook.reached.notified())
            .await
            .expect("scheduler should pause at completion handoff");
        assert_eq!(storage.bucket_heal_calls.load(Ordering::Acquire), 1);

        // Merge an Admin heal right inside the TOCTOU window.
        let second = manager
            .submit_heal_request_with_receipt(admin_deep_bucket_request("bitrot-handoff-bucket"))
            .await
            .expect("merge during completion handoff should succeed");
        assert_eq!(second.result, HealAdmissionResult::Merged);
        assert_eq!(second.task_id, owner_id);

        // Polling clients must observe Running, never premature Completed, while rescan is pending.
        assert_eq!(
            manager
                .get_task_status(&owner_id)
                .await
                .expect("status should remain queryable"),
            HealTaskStatus::Running
        );

        hook.release.notify_one();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if matches!(manager.get_task_status(&owner_id).await, Ok(HealTaskStatus::Completed))
                    && manager.active_heals.lock().await.is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("re-entered rescan pass should complete");

        // Must have run exactly 2 passes (initial + 1 coalesced rescan), never double-run (3).
        assert_eq!(
            storage.bucket_heal_calls.load(Ordering::Acquire),
            2,
            "scheduler TOCTOU re-entry must execute exactly one coalesced rescan pass"
        );

        let _ = manager.stop().await;
    }

    #[tokio::test]
    async fn admin_merge_into_queued_normal_bucket_heal_upgrades_options_to_deep() {
        let storage = Arc::new(CoalescingRescanStorage::new(false));
        let config = HealConfig {
            enable_auto_heal: false,
            overlap_policy: HealOverlapPolicy::Merge,
            ..HealConfig::default()
        };
        let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), Some(config));

        let mut queued_req = HealRequest::new(
            HealType::Bucket {
                bucket: "queued-merge-bucket".to_string(),
            },
            HealOptions {
                scan_mode: HealScanMode::Normal,
                recursive: false,
                remove_corrupted: false,
                ..HealOptions::default()
            },
            HealPriority::Low,
        );
        queued_req.source = HealRequestSource::AutoHeal;
        let first = manager
            .submit_heal_request_with_receipt(queued_req)
            .await
            .expect("background normal heal should enqueue");
        assert_eq!(first.result, HealAdmissionResult::Accepted);

        let mut admin_req = admin_deep_bucket_request("queued-merge-bucket");
        admin_req.options.remove_corrupted = true;
        let mut exclusive = admin_deep_bucket_request("queued-merge-bucket");
        exclusive.options.remove_corrupted = true;
        let rejected = manager
            .submit_heal_request_with_receipt_and_alias(exclusive, false, true)
            .await
            .unwrap();
        assert_eq!(rejected.result, HealAdmissionResult::Dropped(HealAdmissionDropReason::AlreadyRunning));
        let unchanged = manager.get_task_report(&first.task_id).await.unwrap().options.unwrap();
        assert_eq!(unchanged.scan_mode, HealScanMode::Normal);
        assert!(!unchanged.recursive && !unchanged.remove_corrupted);

        let second = manager
            .submit_heal_request_with_receipt(admin_req)
            .await
            .expect("overlapping admin deep heal should merge into queued task");
        assert_eq!(second.result, HealAdmissionResult::Merged);
        assert_eq!(second.task_id, first.task_id);

        let report = manager
            .get_task_report(&first.task_id)
            .await
            .expect("queued task report should be available");
        let merged_opts = report.options.expect("queued task must retain merged options");
        assert_eq!(merged_opts.scan_mode, HealScanMode::Deep);
        assert!(merged_opts.recursive);
        assert!(merged_opts.remove_corrupted);

        manager.start().await.expect("manager should start");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if matches!(manager.get_task_status(&first.task_id).await, Ok(HealTaskStatus::Completed))
                    && manager.active_heals.lock().await.is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("upgraded queued task should complete");

        {
            let healed = storage.healed_objects.lock().expect("healed objects lock");
            assert!(
                healed
                    .iter()
                    .any(|(name, mode)| name == "ec-bitrot-0" && *mode == HealScanMode::Deep),
                "upgraded queued task must execute deep scan on ec-bitrot-0: {healed:?}"
            );
            assert!(
                healed
                    .iter()
                    .any(|(name, mode)| name == "ec-bitrot-1" && *mode == HealScanMode::Deep),
                "upgraded queued task must execute deep scan on ec-bitrot-1: {healed:?}"
            );
        }

        let _ = manager.stop().await;
    }

    #[tokio::test]
    async fn admin_merge_into_retrying_normal_bucket_heal_upgrades_options_and_executes_deep() {
        let storage = Arc::new(CoalescingRescanStorage::new(false));
        let config = HealConfig {
            enable_auto_heal: false,
            overlap_policy: HealOverlapPolicy::Merge,
            ..HealConfig::default()
        };
        let manager = HealManager::new_without_root_recovery_for_test(storage.clone(), Some(config));

        let mut retrying_req = HealRequest::new(
            HealType::Bucket {
                bucket: "retrying-merge-bucket".to_string(),
            },
            HealOptions {
                scan_mode: HealScanMode::Normal,
                recursive: false,
                remove_corrupted: false,
                ..HealOptions::default()
            },
            HealPriority::Low,
        );
        retrying_req.source = HealRequestSource::AutoHeal;
        let owner_id = retrying_req.id.clone();
        let retry_cancel_token = CancellationToken::new();
        manager.retrying_heals.lock().await.insert(
            owner_id.clone(),
            RetryingHeal {
                request: retrying_req,
                error: "transient lock contention".to_string(),
                cancel_token: retry_cancel_token.clone(),
            },
        );

        let mut admin_req = admin_deep_bucket_request("retrying-merge-bucket");
        admin_req.options.remove_corrupted = true;
        let merged = manager
            .submit_heal_request_with_receipt(admin_req)
            .await
            .expect("overlapping admin deep heal should merge into retrying task");
        assert_eq!(merged.result, HealAdmissionResult::Merged);
        assert_eq!(merged.task_id, owner_id);
        assert!(
            retry_cancel_token.is_cancelled(),
            "stale retry timer holding pre-merge options must be cancelled on upgrade"
        );
        assert!(manager.retrying_heals.lock().await.is_empty());

        let report = manager
            .get_task_report(&owner_id)
            .await
            .expect("promoted task report should be available");
        let merged_opts = report.options.expect("promoted task must retain merged options");
        assert_eq!(merged_opts.scan_mode, HealScanMode::Deep);
        assert!(merged_opts.recursive);
        assert!(merged_opts.remove_corrupted);

        manager.start().await.expect("manager should start");
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if matches!(manager.get_task_status(&owner_id).await, Ok(HealTaskStatus::Completed))
                    && manager.active_heals.lock().await.is_empty()
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("upgraded retrying task should complete");

        {
            let healed = storage.healed_objects.lock().expect("healed objects lock");
            assert!(
                healed
                    .iter()
                    .any(|(name, mode)| name == "ec-bitrot-0" && *mode == HealScanMode::Deep),
                "upgraded retrying task must execute deep scan on ec-bitrot-0: {healed:?}"
            );
            assert!(
                healed
                    .iter()
                    .any(|(name, mode)| name == "ec-bitrot-1" && *mode == HealScanMode::Deep),
                "upgraded retrying task must execute deep scan on ec-bitrot-1: {healed:?}"
            );
        }

        let _ = manager.stop().await;
    }
}
