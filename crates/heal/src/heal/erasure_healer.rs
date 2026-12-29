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

use crate::error::{HealErrorClass, classify_heal_error};
use crate::heal::outcome::{HealObjectDisposition, HealObjectIdentity, HealObjectKind, HealObjectReceiptExt};
use crate::heal::{
    pacing::HealPageRate,
    progress::{HealProgress, add_bytes, increment_counter},
    resume::{
        CheckpointManager, CheckpointObjectOutcome, CheckpointObjectOutcomeRecord, ReplacementTargetIdentity, ResumeManager,
        ResumeUtils, compose_key, replacement_target_identities_match,
    },
    storage::{HealStorageAPI, next_heal_listing_token},
    task::{demote_to_debug_when, is_missing_object_dir_heal_result, take_failure_log_sample},
};
use crate::sys::{HealClock as _, HealRuntime};
use crate::{Error, Result};
use futures::{StreamExt, stream::FuturesUnordered};
use metrics::{counter, gauge};
use rustfs_heal_contracts::heal_channel::{HealOpts, HealRequestSource, HealScanMode};
use rustfs_madmin::heal_commands::HealResultItem;
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use std::time::{Duration, UNIX_EPOCH};
use tokio::sync::{RwLock, Semaphore};
use tracing::{debug, error, warn};

use super::{DiskStore, POOL_META_NAME, RUSTFS_META_BUCKET};

/// Outcome of classifying an error returned by [`HealStorageAPI::heal_object`].
enum HealObjectOutcome {
    /// The object/version is genuinely absent — nothing left to heal.
    Absent,
    /// A transient infrastructure condition (offline disk, unmet quorum,
    /// contended lock). The object is skipped and retried on a later pass
    /// instead of being recorded as processed.
    Transient,
    /// A storage safety window with a known deadline; it consumes no failure
    /// retry when it is the only reason a replacement pass remains incomplete.
    DanglingDeleteDeferred { retry_not_before: u64 },
    /// A real heal failure that should be recorded as failed.
    Failed,
}

fn result_object_size_u64(result: &HealResultItem) -> u64 {
    u64::try_from(result.object_size).unwrap_or(u64::MAX)
}

const NEW_VERSION_SKIP_GRACE_SECS: u64 = 60;
const NANOS_PER_SECOND: i128 = 1_000_000_000;
const DEFAULT_REPLACEMENT_PAGE_OBJECT_CONCURRENCY: usize = 2;
const REPLACEMENT_OBJECT_MAX_RETRIES: u32 = 2;
/// Cluster configuration (IAM, server and service settings) kept in the system
/// bucket. User bucket passes never list it, so replacement heals it explicitly.
const SYSTEM_CONFIG_PREFIX: &str = "config/";

// Only ordinary, individually deletable IAM entries can be stale after a
// quorum delete. In particular, never excuse missing startup configuration.
fn deletable_iam_entry(object: &str) -> bool {
    let Some(path) = object.strip_prefix("config/iam/") else { return false };
    let mut parts = path.split('/');
    match (parts.next(), parts.next(), parts.next(), parts.next()) {
        (Some("users"), Some(name), Some("identity.json"), None) | (Some("policies"), Some(name), Some("policy.json"), None) => {
            !name.is_empty()
        }
        (Some("policydb"), Some("users"), Some(file), None) => file.strip_suffix(".json").is_some_and(|name| !name.is_empty()),
        _ => false,
    }
}

fn should_skip_new_version(mod_time_unix_nanos: Option<i128>, started_at_secs: u64) -> bool {
    let Some(mod_time_unix_nanos) = mod_time_unix_nanos else {
        return false;
    };
    let cutoff_secs = started_at_secs.saturating_add(NEW_VERSION_SKIP_GRACE_SECS);
    mod_time_unix_nanos > i128::from(cutoff_secs).saturating_mul(NANOS_PER_SECOND)
}

struct PageConcurrencyGuard {
    in_flight: Arc<AtomicUsize>,
    gauge: metrics::Gauge,
}

struct ErasureSetPassCounters<'a> {
    processed_objects: &'a mut u64,
    successful_objects: &'a mut u64,
    failed_objects: &'a mut u64,
    skipped_objects: &'a mut u64,
}

impl PageConcurrencyGuard {
    fn new(in_flight: Arc<AtomicUsize>, gauge: metrics::Gauge) -> Self {
        let current = in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        gauge.set(current as f64);
        Self { in_flight, gauge }
    }
}

impl Drop for PageConcurrencyGuard {
    fn drop(&mut self) {
        let current = self.in_flight.fetch_sub(1, Ordering::SeqCst) - 1;
        self.gauge.set(current as f64);
    }
}

const LOG_COMPONENT_HEAL: &str = "heal";
const LOG_SUBSYSTEM_ERASURE_HEALER: &str = "erasure_healer";
const EVENT_HEAL_ERASURE_RESUME_STATE: &str = "heal_erasure_resume_state";
const EVENT_HEAL_ERASURE_BUCKET_STATE: &str = "heal_erasure_bucket_state";
const EVENT_HEAL_ERASURE_OBJECT_STATE: &str = "heal_erasure_object_state";

/// Erasure Set Healer
mod admin;

pub struct ErasureSetHealer {
    admin_task: Option<super::task::HealTask>,
    unresolved_delete_recovery: bool,
    storage: Arc<dyn HealStorageAPI>,
    progress: Arc<RwLock<HealProgress>>,
    cancel_token: tokio_util::sync::CancellationToken,
    disk: DiskStore,
    heal_opts: HealOpts,
    source: HealRequestSource,
    target_endpoints: Arc<[String]>,
    pool_metadata_target_endpoints: Arc<[String]>,
    replacement_task_id: Option<String>,
    replacement_target_identities: Option<Arc<[ReplacementTargetIdentity]>>,
    replacement_execution: Option<Arc<super::storage::ReplacementExecution>>,
    work_parent: Option<super::manager::HealWork>,
    mainline_pacer: Option<super::pacing::ForegroundPacing>,
    runtime: HealRuntime,
}

async fn acquire_page_permit(
    semaphore: Arc<Semaphore>,
    rate: &HealPageRate,
    cancel: &tokio_util::sync::CancellationToken,
) -> Result<tokio::sync::OwnedSemaphorePermit> {
    let acquire = || async {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => Err(Error::TaskCancelled),
            permit = semaphore.clone().acquire_owned() => permit.map_err(|err| Error::other(format!("Failed to acquire page concurrency permit: {err}"))),
        }
    };
    let mut paid_pause = false;
    loop {
        let permit = acquire().await?;
        // Keep the real permit on the low-pressure path. Every acquisition
        // gets a fresh decision, including a waiter that queued a second
        // time. One completed pause is a bounded minimum-progress grant.
        match rate.admission_decision() {
            super::pacing::PacingDecision::Wait(pressure) if !paid_pause => {
                drop(permit);
                paid_pause = rate.wait_after_admission(cancel, pressure).await?;
                continue;
            }
            _ => {}
        }
        return Ok(permit);
    }
}

#[cfg(test)]
mod mainline_pacing_tests {
    use super::*;
    use crate::heal::pacing::{ForegroundPacing, HealPageRate, TestPressure};
    use rustfs_concurrency::WorkloadClass;
    use std::sync::atomic::Ordering;
    use tokio_util::sync::CancellationToken;

    #[tokio::test(start_paused = true)]
    async fn running_mainline_page_waiters_resample_after_capacity_and_release_permits() {
        let semaphore = Arc::new(Semaphore::new(1));
        let occupied = semaphore
            .clone()
            .acquire_owned()
            .await
            .expect("existing object owns capacity");
        let provider = Arc::new(TestPressure::new(WorkloadClass::ForegroundRead, 0));
        let pacer =
            ForegroundPacing::new(provider.clone(), 80, 80, Duration::from_millis(250), HealRequestSource::Admin).expect("pacer");
        let rate = Arc::new(HealPageRate::new(1, Some(pacer)));
        let cancel = CancellationToken::new();
        let waiting = tokio::spawn({
            let semaphore = semaphore.clone();
            let rate = rate.clone();
            let cancel = cancel.clone();
            async move { acquire_page_permit(semaphore, &rate, &cancel).await }
        });
        tokio::task::yield_now().await;
        provider.active.store(100, Ordering::SeqCst);
        drop(occupied);
        provider.sampled.notified().await;
        assert_eq!(semaphore.available_permits(), 1, "running pressure wait cannot retain the page permit");
        cancel.cancel();
        assert!(matches!(waiting.await.expect("page waiter"), Err(Error::TaskCancelled)));
        assert_eq!(semaphore.available_permits(), 1);
        let deadline = tokio::time::timeout(
            Duration::from_millis(10),
            acquire_page_permit(semaphore.clone(), &rate, &CancellationToken::new()),
        )
        .await;
        assert!(deadline.is_err());
        assert_eq!(semaphore.available_permits(), 1, "deadline must release all permits");
        let unpaced = HealPageRate::new(1, None);
        let permit = acquire_page_permit(semaphore.clone(), &unpaced, &CancellationToken::new())
            .await
            .expect("unpaced admission");
        assert_eq!(semaphore.available_permits(), 0, "disabling pacing cannot disable the hard cap");
        drop(permit);
        assert_eq!(semaphore.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn running_mainline_two_page_waiters_check_pressure_at_final_admission() {
        use std::task::Poll;
        for raise_pressure in [false, true] {
            let semaphore = Arc::new(Semaphore::new(1));
            let occupied = semaphore.clone().acquire_owned().await.expect("queue both waiters");
            let provider = Arc::new(TestPressure::new(WorkloadClass::ForegroundRead, 0));
            let pause = Duration::from_millis(250);
            let pacer = ForegroundPacing::new(provider.clone(), 80, 80, pause, HealRequestSource::Admin).expect("pacer");
            let rate = HealPageRate::new(1, Some(pacer));
            let cancel = CancellationToken::new();
            let mut first = Box::pin(acquire_page_permit(semaphore.clone(), &rate, &cancel));
            let mut second = Box::pin(acquire_page_permit(semaphore.clone(), &rate, &cancel));
            assert!(futures::poll!(first.as_mut()).is_pending());
            assert!(futures::poll!(second.as_mut()).is_pending());
            drop(occupied);
            let first_ready = match futures::poll!(first.as_mut()) {
                Poll::Ready(result) => Some(result.expect("first admission")),
                Poll::Pending => None,
            };
            assert!(futures::poll!(second.as_mut()).is_pending());
            let first_permit = match first_ready {
                Some(permit) => permit,
                None => tokio::time::timeout(Duration::from_millis(1), first)
                    .await
                    .expect("low-pressure waiters must not bounce capacity forever")
                    .expect("first permit"),
            };
            // The first object owns real page capacity while its commit runs.
            tokio::time::advance(Duration::from_millis(100)).await;
            if raise_pressure {
                provider.active.store(100, Ordering::SeqCst);
            }
            drop(first_permit);
            let admitted = if raise_pressure {
                assert!(
                    futures::poll!(second.as_mut()).is_pending(),
                    "a second acquisition cannot reuse the earlier low-pressure sample"
                );
                assert_eq!(semaphore.available_permits(), 1, "pressure wait must release page capacity");
                tokio::time::advance(pause).await;
                tokio::time::timeout(Duration::from_millis(1), second)
                    .await
                    .expect("sustained pressure must allow one unit after its bounded pause")
                    .expect("second permit")
            } else {
                tokio::time::timeout(Duration::from_millis(1), second)
                    .await
                    .expect("low pressure must make progress")
                    .expect("second permit")
            };
            assert_eq!(semaphore.available_permits(), 0);
            drop(admitted);
            assert_eq!(semaphore.available_permits(), 1);
        }
    }
}

pub(crate) fn target_outcomes_complete(result: &HealResultItem, target_endpoints: &[String]) -> bool {
    target_endpoints.iter().all(|endpoint| {
        let mut drives = result.after.drives.iter().filter(|drive| drive.endpoint == *endpoint);
        matches!(drives.next(), Some(drive) if drive.state == "ok") && drives.next().is_none()
    })
}

impl ErasureSetHealer {
    fn page_parallel_enabled() -> bool {
        rustfs_utils::get_env_bool(
            rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE,
            rustfs_config::DEFAULT_HEAL_PAGE_PARALLEL_ENABLE,
        )
    }

    fn heal_page_object_concurrency() -> usize {
        rustfs_utils::get_env_usize(
            rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY,
            rustfs_config::DEFAULT_HEAL_PAGE_OBJECT_CONCURRENCY,
        )
        .max(1)
    }

    fn effective_heal_page_object_concurrency() -> usize {
        if Self::page_parallel_enabled() {
            Self::heal_page_object_concurrency()
        } else {
            1
        }
    }

    fn effective_heal_page_object_concurrency_for_scan_mode(scan_mode: HealScanMode) -> usize {
        if matches!(scan_mode, HealScanMode::Deep) {
            1
        } else {
            Self::effective_heal_page_object_concurrency()
        }
    }

    fn effective_heal_page_object_concurrency_for_source(
        source: HealRequestSource,
        scan_mode: HealScanMode,
        replacement: bool,
    ) -> usize {
        if matches!(source, HealRequestSource::AutoHeal) {
            if !replacement || matches!(scan_mode, HealScanMode::Deep) || !Self::page_parallel_enabled() {
                1
            } else {
                rustfs_utils::get_env_usize(
                    rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY,
                    DEFAULT_REPLACEMENT_PAGE_OBJECT_CONCURRENCY,
                )
                .clamp(1, Semaphore::MAX_PERMITS)
            }
        } else {
            Self::effective_heal_page_object_concurrency_for_scan_mode(scan_mode)
        }
    }

    /// Page fan-out for one whole erasure-set pass (stable across buckets).
    fn pass_page_concurrency_limit(&self) -> usize {
        if self.source == HealRequestSource::AutoHeal && self.replacement_task_id.is_some() && self.heal_opts.no_lock {
            // Versions of the same object must not race without its namespace lock.
            1
        } else {
            Self::effective_heal_page_object_concurrency_for_source(
                self.source,
                self.heal_opts.scan_mode,
                self.replacement_task_id.is_some(),
            )
        }
    }

    /// Map the shared heal error class onto this healer's per-object actions.
    ///
    /// `classify_heal_error` is the only classifier; this adapter decides what
    /// a replacement pass does with each class.
    fn classify_heal_object_error(err: &Error) -> HealObjectOutcome {
        match classify_heal_error(err) {
            HealErrorClass::Absent => HealObjectOutcome::Absent,
            HealErrorClass::DanglingGrace {
                retry_not_before: Some(retry_not_before),
            } => HealObjectOutcome::DanglingDeleteDeferred { retry_not_before },
            HealErrorClass::DanglingGrace { retry_not_before: None }
            | HealErrorClass::Transient
            | HealErrorClass::LockContention => HealObjectOutcome::Transient,
            HealErrorClass::NoHealRequired | HealErrorClass::Aborted | HealErrorClass::Permanent => HealObjectOutcome::Failed,
        }
    }

    pub fn new(
        storage: Arc<dyn HealStorageAPI>,
        progress: Arc<RwLock<HealProgress>>,
        cancel_token: tokio_util::sync::CancellationToken,
        disk: DiskStore,
        heal_opts: HealOpts,
        source: HealRequestSource,
    ) -> Self {
        Self {
            admin_task: None,
            unresolved_delete_recovery: false,
            storage,
            progress,
            cancel_token,
            disk,
            heal_opts,
            source,
            target_endpoints: Vec::new().into(),
            pool_metadata_target_endpoints: Vec::new().into(),
            replacement_task_id: None,
            replacement_target_identities: None,
            replacement_execution: None,
            work_parent: None,
            mainline_pacer: None,
            runtime: HealRuntime::default(),
        }
    }

    pub(crate) fn with_mainline_pacer(mut self, pacer: Option<super::pacing::ForegroundPacing>) -> Self {
        self.mainline_pacer = pacer;
        self
    }

    pub(crate) fn with_runtime(mut self, runtime: HealRuntime) -> Self {
        self.runtime = runtime;
        self
    }

    pub(crate) fn with_unresolved_delete_recovery(mut self, unresolved: bool) -> Self {
        self.unresolved_delete_recovery = unresolved;
        self
    }

    pub(super) fn with_work_parent(mut self, parent: Option<super::manager::HealWork>) -> Self {
        self.work_parent = parent;
        self
    }

    pub(crate) fn with_replacement_execution(mut self, execution: Option<Arc<super::storage::ReplacementExecution>>) -> Self {
        self.replacement_execution = execution;
        self
    }

    pub(crate) fn with_replacement_targets(
        mut self,
        mut target_endpoints: Vec<String>,
        replacement_task_id: Option<String>,
    ) -> Self {
        target_endpoints.sort_unstable();
        target_endpoints.dedup();
        self.target_endpoints = target_endpoints.into();
        self.replacement_task_id = replacement_task_id;
        self
    }

    pub(crate) fn with_pool_metadata_targets(mut self, mut target_endpoints: Vec<String>) -> Self {
        target_endpoints.sort_unstable();
        target_endpoints.dedup();
        self.pool_metadata_target_endpoints = target_endpoints.into();
        self
    }

    pub(crate) fn with_replacement_identity_fence(
        mut self,
        replacement_target_identities: Option<Vec<ReplacementTargetIdentity>>,
    ) -> Self {
        self.replacement_target_identities = replacement_target_identities.map(Into::into);
        self
    }

    async fn verify_replacement_identity_fence(&self, stage: &str) -> Result<()> {
        let Some(expected_identities) = self.replacement_target_identities.as_ref() else {
            return Ok(());
        };
        let actual_identities = self.storage.replacement_target_identities(&self.target_endpoints).await?;
        if replacement_target_identities_match(expected_identities, &actual_identities) {
            return Ok(());
        }

        Err(Error::TaskExecutionFailed {
            message: format!("Replacement target changed during {stage}"),
        })
    }

    /// execute erasure set heal with resume
    #[tracing::instrument(level = "trace", skip(self, buckets), fields(set_disk_id = %set_disk_id, bucket_count = buckets.len()))]
    #[hotpath::measure]
    pub async fn heal_erasure_set(&self, buckets: &[String], set_disk_id: &str) -> Result<()> {
        debug!(
            target: "rustfs::heal::erasure_healer",
            event = EVENT_HEAL_ERASURE_RESUME_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
            set_disk_id,
            bucket_count = buckets.len(),
            state = "started",
            "Erasure set heal started"
        );

        let (resume_manager, checkpoint_manager, replacement_buckets) = if let Some(task_id) = &self.replacement_task_id {
            let (resume, checkpoint, current) = self.initialize_replacement_resume_state(task_id, set_disk_id).await?;
            (resume, checkpoint, Some(current))
        } else {
            let task_id = self.get_or_create_task_id(set_disk_id).await?;
            let (resume, checkpoint) = self.initialize_ordinary_resume_state(&task_id, set_disk_id, buckets).await?;
            (resume, checkpoint, None)
        };
        let buckets = replacement_buckets.as_deref().unwrap_or(buckets);

        let admin_buckets = if self.admin_task.is_some() {
            Some(
                self.prepare_admin_checkpoint(&checkpoint_manager, buckets, set_disk_id)
                    .await?,
            )
        } else {
            None
        };
        let buckets = admin_buckets.as_deref().unwrap_or(buckets);
        if checkpoint_manager.admin_completed().await {
            self.initialize_progress(buckets, &resume_manager.get_state().await).await;
            return Ok(());
        }

        // 3. execute heal with resume
        let result = self
            .execute_heal_with_resume(buckets, set_disk_id, &resume_manager, &checkpoint_manager)
            .await;

        // A cancelled or timed-out pass keeps its control classification: the
        // namespace check runs only for completed or storage-failed passes so a
        // concurrent bucket deletion cannot reclassify a stop as a failure.
        if self.replacement_task_id.is_some() && !matches!(result, Err(Error::TaskCancelled | Error::TaskTimeout)) {
            resume_manager.verify_replacement_bucket_pass(self.storage.as_ref()).await?;
        }
        result?;
        self.verify_replacement_identity_fence("completion").await?;

        if self.replacement_task_id.is_some() {
            // A replacement marker must outlive the successful data scan. The
            // task clears that owner marker before deleting these artifacts.
            resume_manager.mark_replacement_completed_and_verified().await?;
            return Ok(());
        }

        if self.admin_task.is_some() {
            checkpoint_manager.complete_admin().await?;
        } else {
            checkpoint_manager.cleanup().await?;
            resume_manager.cleanup().await?;
        }
        Ok(())
    }

    /// get or create task id
    async fn get_or_create_task_id(&self, set_disk_id: &str) -> Result<String> {
        if let Some(task) = &self.admin_task {
            return Ok(task.id.clone());
        }
        // check if there are resumable tasks
        let resumable_tasks = ResumeUtils::get_resumable_tasks(&self.disk).await?;

        for task_id in resumable_tasks {
            match ResumeManager::load_from_disk(self.disk.clone(), &task_id).await {
                Ok(manager) => {
                    let state = manager.get_state().await;
                    if state.task_type == "admin_erasure_set" {
                        continue;
                    }
                    if !state.completed
                        && state.set_disk_id == set_disk_id
                        && state.replacement_targets.as_slice() == self.target_endpoints.as_ref()
                        && ResumeUtils::can_resume_task(&self.disk, &task_id).await
                    {
                        debug!(
                            target: "rustfs::heal::erasure_healer",
                            event = EVENT_HEAL_ERASURE_RESUME_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                            task_id,
                            set_disk_id,
                            state = "resume_found",
                            "Erasure set resume selected"
                        );
                        return Ok(task_id);
                    }
                }
                Err(e) => {
                    warn!(
                        target: "rustfs::heal::erasure_healer",
                        event = EVENT_HEAL_ERASURE_RESUME_STATE,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                        task_id,
                        set_disk_id,
                        state = "resume_load_failed",
                        error = %e,
                        "Erasure set resume state load failed"
                    );
                }
            }
        }

        // create new task id
        let task_id = ResumeUtils::generate_task_id();
        debug!(
            target: "rustfs::heal::erasure_healer",
            event = EVENT_HEAL_ERASURE_RESUME_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
            task_id,
            set_disk_id,
            state = "resume_created",
            "Erasure set resume state created"
        );
        Ok(task_id)
    }

    async fn initialize_replacement_resume_state(
        &self,
        task_id: &str,
        set_disk_id: &str,
    ) -> Result<(ResumeManager, CheckpointManager, Vec<String>)> {
        let resume = ResumeManager::load_replacement_intent(self.disk.clone(), task_id).await?;
        let state = resume.get_state().await;
        if state.completed
            || state.set_disk_id != set_disk_id
            || state.replacement_targets.as_slice() != self.target_endpoints.as_ref()
            || state.replacement_generation.as_deref() != Some(task_id)
        {
            return Err(Error::TaskExecutionFailed {
                message: format!("Replacement resume intent does not match task {task_id}"),
            });
        }

        let checkpoint = match CheckpointManager::load_resumable(&self.disk, task_id).await? {
            Some(checkpoint) => checkpoint,
            None => CheckpointManager::new(self.disk.clone(), task_id.to_owned()).await?,
        };
        self.restore_interrupted_checkpoint_rewind(&resume, &checkpoint, &state)
            .await?;
        let current = resume
            .prepare_replacement_bucket_pass(self.storage.as_ref(), Some(&checkpoint))
            .await?;
        Ok((resume, checkpoint, current))
    }

    async fn initialize_ordinary_resume_state(
        &self,
        task_id: &str,
        set_disk_id: &str,
        buckets: &[String],
    ) -> Result<(ResumeManager, CheckpointManager)> {
        if CheckpointManager::is_blocked(&self.disk, task_id).await {
            return Err(Error::TaskExecutionFailed {
                message: format!("Resume task {task_id} has a blocked checkpoint"),
            });
        }
        // check if resume state exists
        if ResumeManager::has_resume_state(&self.disk, task_id).await {
            debug!(
                target: "rustfs::heal::erasure_healer",
                event = EVENT_HEAL_ERASURE_RESUME_STATE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                task_id,
                set_disk_id,
                state = "loading_existing",
                "Erasure set resume state loading"
            );

            let resume_manager = ResumeManager::load_from_disk(self.disk.clone(), task_id).await?;
            let checkpoint_manager = if CheckpointManager::has_checkpoint(&self.disk, task_id).await {
                CheckpointManager::load_from_disk(self.disk.clone(), task_id).await?
            } else {
                CheckpointManager::new(self.disk.clone(), task_id.to_string()).await?
            };

            let state = resume_manager.get_state().await;
            self.restore_interrupted_checkpoint_rewind(&resume_manager, &checkpoint_manager, &state)
                .await?;

            Ok((resume_manager, checkpoint_manager))
        } else {
            debug!(
                target: "rustfs::heal::erasure_healer",
                event = EVENT_HEAL_ERASURE_RESUME_STATE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                task_id,
                set_disk_id,
                state = "creating_new",
                "Erasure set resume created"
            );

            let resume_manager = ResumeManager::new(
                self.disk.clone(),
                task_id.to_string(),
                if self.admin_task.is_some() {
                    "admin_erasure_set"
                } else {
                    "erasure_set"
                }
                .to_string(),
                set_disk_id.to_string(),
                buckets.to_vec(),
            )
            .await?;
            resume_manager
                .set_replacement_targets(self.target_endpoints.as_ref().to_vec())
                .await?;

            let checkpoint_manager = CheckpointManager::new(self.disk.clone(), task_id.to_string()).await?;

            Ok((resume_manager, checkpoint_manager))
        }
    }

    async fn restore_interrupted_checkpoint_rewind(
        &self,
        resume: &ResumeManager,
        checkpoint: &CheckpointManager,
        state: &crate::heal::resume::ResumeState,
    ) -> Result<()> {
        let rewound = state.completed_buckets.is_empty()
            && state.resume_cursor.is_none()
            && state.processed_objects == 0
            && state.successful_objects == 0
            && state.failed_objects == 0
            && state.skipped_objects == 0
            && state.skipped_new_versions == 0
            && state.skipped_ilm_expired == 0
            && state.processed_bytes == 0;
        if rewound && state.delete_recovery_rescan_pending {
            // A crash can leave the resume rewind ahead of the checkpoint.
            checkpoint.reset_for_full_rescan().await?;
            resume.set_delete_recovery_rescan_pending(false).await?;
        } else if rewound
            && self.admin_task.is_none()
            && (state.retry_count > 0 || state.dangling_delete_retry_not_before.is_some())
        {
            checkpoint.reset_for_retry().await?;
        }
        Ok(())
    }

    /// execute heal with resume
    async fn execute_heal_with_resume(
        &self,
        buckets: &[String],
        set_disk_id: &str,
        resume_manager: &ResumeManager,
        checkpoint_manager: &CheckpointManager,
    ) -> Result<()> {
        if self.unresolved_delete_recovery && !self.heal_opts.dry_run {
            resume_manager.set_delete_recovery_rescan_pending(true).await?;
        }
        // 1. get current state
        let state = resume_manager.get_state().await;
        if self.replacement_task_id.is_some()
            && let Some(retry_not_before) = state.dangling_delete_retry_not_before
            && retry_not_before > self.runtime.now_unix_secs()
        {
            if !state.can_retry() {
                return Err(Error::ReplacementRetryBudgetExhausted);
            }
            return Err(Error::DanglingDeleteDeferred { retry_not_before });
        }
        // One rate controller for the whole pass: SlowDown cool-down and page
        // fan-out persist across buckets instead of resetting at each one.
        let page_rate = Arc::new(HealPageRate::with_runtime(
            self.pass_page_concurrency_limit(),
            self.mainline_pacer.clone(),
            self.runtime.clone(),
        ));
        let (current_bucket_index, current_object_index) = checkpoint_manager.resume_position().await;

        debug!(
            target: "rustfs::heal::erasure_healer",
            event = EVENT_HEAL_ERASURE_RESUME_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
            set_disk_id,
            current_bucket_index,
            current_object_index,
            state = "resuming",
            "Erasure set resumed"
        );

        // 2. initialize progress
        self.initialize_progress(buckets, &state).await;
        // Snapshot before any baseline write: set_progress_baseline overwrites
        // the saved generation, which would hide a real generation mismatch.
        let checkpoint = checkpoint_manager.progress_snapshot().await;
        let (baseline_known, baseline_count, baseline_size, baseline_generation) = {
            let baseline = self.progress.read().await;
            (
                baseline.baseline_known,
                baseline.objects_total_count,
                baseline.objects_total_size,
                baseline.baseline_generation,
            )
        };
        if baseline_known {
            resume_manager
                .set_progress_baseline(baseline_count, baseline_size, baseline_generation)
                .await?;
            checkpoint_manager
                .set_progress_baseline(baseline_count, baseline_size, baseline_generation)
                .await?;
        }

        // 3. continue from checkpoint
        let current_bucket_index = checkpoint.current_bucket_index;
        let mut current_object_index = checkpoint.current_object_index;

        let mut processed_objects = state.processed_objects;
        let mut successful_objects = state.successful_objects;
        let mut failed_objects = state.failed_objects;
        let mut skipped_objects = state.skipped_objects;
        let checkpoint_has_progress = checkpoint.has_progress();
        let checkpoint_generation_mismatch = checkpoint.baseline_known && checkpoint.baseline_generation != baseline_generation;
        let mut restored_counter_unknown = state.counter_unknown || checkpoint.counter_unknown;
        if checkpoint_has_progress {
            successful_objects = checkpoint.successful_objects;
            failed_objects = checkpoint.failed_object_count;
            skipped_objects = checkpoint.skipped_object_count;
            let restored_processed_objects = successful_objects
                .checked_add(failed_objects)
                .and_then(|value| value.checked_add(skipped_objects))
                .and_then(|value| value.checked_add(checkpoint.skipped_new_versions))
                .and_then(|value| value.checked_add(checkpoint.skipped_ilm_expired));
            let checkpoint_counter_overflow = restored_processed_objects.is_none();
            restored_counter_unknown |= checkpoint_counter_overflow;
            processed_objects = restored_processed_objects.unwrap_or(u64::MAX);
            let mut progress = self.progress.write().await;
            progress.objects_scanned = processed_objects;
            progress.objects_healed = successful_objects;
            progress.objects_failed = failed_objects;
            progress.skipped_objects = skipped_objects;
            progress.skipped_new_versions = checkpoint.skipped_new_versions;
            progress.skipped_ilm_expired = checkpoint.skipped_ilm_expired;
            if checkpoint.baseline_known && !checkpoint_generation_mismatch {
                progress.objects_total_count = checkpoint.total_objects;
                progress.objects_total_size = checkpoint.total_bytes;
                progress.baseline_generation = checkpoint.baseline_generation;
                progress.baseline_known = true;
            }
            progress.bytes_processed = checkpoint.processed_bytes;
            progress.counter_unknown = state.counter_unknown || checkpoint.counter_unknown;
            progress.refresh_progress_percentage();
            if checkpoint_generation_mismatch || checkpoint_counter_overflow || progress.counter_unknown {
                progress.mark_unknown();
            }
        }
        if checkpoint_generation_mismatch {
            restored_counter_unknown = true;
        }
        if restored_counter_unknown {
            checkpoint_manager.mark_counter_unknown().await?;
            resume_manager.mark_counter_unknown().await?;
        }
        let mut failed_buckets = 0u64;
        let mut unresolved_delete_recovery = self.unresolved_delete_recovery;

        // 4. process remaining buckets
        let first_bucket_index = if self.admin_task.is_some() { 0 } else { current_bucket_index };
        for (bucket_idx, bucket) in buckets.iter().enumerate().skip(first_bucket_index) {
            if bucket_idx < current_bucket_index || state.completed_buckets.contains(bucket) {
                // Object progress does not certify hidden delete transactions.
                // Retry recovery in the admitted incarnation without replaying
                // payload work already acknowledged by the ordinary cursor.
                if self.admin_task.is_some() {
                    let incarnation = self.admin_bucket_incarnation(checkpoint_manager, bucket).await?;
                    let unresolved = self.heal_admin_bucket_delete_recovery(bucket, incarnation).await?;
                    if unresolved && !self.heal_opts.dry_run {
                        resume_manager.set_delete_recovery_rescan_pending(true).await?;
                    }
                    unresolved_delete_recovery |= unresolved;
                }
                if bucket_idx >= current_bucket_index {
                    checkpoint_manager.complete_bucket(bucket_idx.saturating_add(1)).await?;
                    current_object_index = 0;
                }
                continue;
            }

            // update current bucket
            resume_manager.set_current_item(Some(bucket.clone()), None).await?;

            // process objects in bucket
            let bucket_result = self
                .heal_bucket_with_resume(
                    bucket,
                    set_disk_id,
                    bucket_idx,
                    &mut current_object_index,
                    &mut processed_objects,
                    &mut successful_objects,
                    &mut failed_objects,
                    &mut skipped_objects,
                    resume_manager,
                    checkpoint_manager,
                    state.start_time,
                    &page_rate,
                )
                .await;

            if matches!(
                bucket_result,
                Err(Error::TaskCancelled | Error::TaskTimeout | Error::StaleBucketIncarnation { .. })
            ) {
                return bucket_result.map(|_| ());
            }

            // update progress
            let progress_snapshot = self.progress.read().await;
            let bytes_processed = progress_snapshot.bytes_processed;
            let skipped_new_versions = progress_snapshot.skipped_new_versions;
            let skipped_ilm_expired = progress_snapshot.skipped_ilm_expired;
            let counter_unknown = progress_snapshot.counter_unknown;
            drop(progress_snapshot);
            // The checkpoint is the recovery authority for object progress.
            // Publish its counters and fence before the resume summary so a
            // crash between the two stores cannot make recovery select newer
            // summary bytes with an older checkpoint ledger.
            if counter_unknown {
                checkpoint_manager.mark_counter_unknown().await?;
            }
            checkpoint_manager
                .update_progress(successful_objects, failed_objects, skipped_objects, bytes_processed)
                .await?;
            checkpoint_manager
                .set_skipped_version_counts(skipped_new_versions, skipped_ilm_expired)
                .await?;
            checkpoint_manager.update_position(bucket_idx, current_object_index).await?;
            resume_manager
                .update_progress_with_bytes(
                    processed_objects,
                    successful_objects,
                    failed_objects,
                    skipped_objects,
                    bytes_processed,
                )
                .await?;
            resume_manager
                .set_skipped_version_counts(skipped_new_versions, skipped_ilm_expired)
                .await?;
            if counter_unknown {
                resume_manager.mark_counter_unknown().await?;
            }

            // check cancel status
            if self.cancel_token.is_cancelled() {
                warn!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_RESUME_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    state = "cancelled",
                    "Erasure set heal cancelled"
                );
                return Err(Error::TaskCancelled);
            }

            // process bucket result
            match bucket_result {
                Ok(unresolved) => {
                    unresolved_delete_recovery |= unresolved;
                    resume_manager.complete_bucket(bucket).await?;
                    checkpoint_manager.complete_bucket(bucket_idx.saturating_add(1)).await?;
                    debug!(
                        target: "rustfs::heal::erasure_healer",
                        event = EVENT_HEAL_ERASURE_BUCKET_STATE,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                        set_disk_id,
                        bucket,
                        state = "completed",
                        "Erasure set bucket completed"
                    );
                }
                Err(err @ Error::TaskCancelled) | Err(err @ Error::TaskTimeout) => return Err(err),
                Err(e) => {
                    if self.admin_task.is_some() {
                        return Err(e);
                    }
                    failed_buckets = failed_buckets.saturating_add(1);
                    error!(
                        target: "rustfs::heal::erasure_healer",
                        event = EVENT_HEAL_ERASURE_BUCKET_STATE,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                        set_disk_id,
                        bucket,
                        state = "failed",
                        error = %e,
                        "Erasure set bucket heal failed"
                    );
                    // A single durable cursor and ledger cannot safely preserve
                    // this bucket while processing a later one.
                    break;
                }
            }

            // reset object index
            current_object_index = 0;
        }

        if failed_objects == 0 && skipped_objects == 0 && failed_buckets == 0 {
            let targets = if self.pool_metadata_target_endpoints.is_empty() {
                self.target_endpoints.as_ref()
            } else {
                self.pool_metadata_target_endpoints.as_ref()
            };
            if self.replacement_task_id.is_some() || (!self.heal_opts.dry_run && self.heal_opts.recreate && !targets.is_empty()) {
                self.verify_replacement_identity_fence("bucket metadata").await?;
                // Recheck even resumed buckets: their user-object cursor does not
                // prove that the replacement holds the internal bucket records.
                for bucket in buckets {
                    if self.replacement_task_id.is_some() {
                        let expected = resume_manager.replacement_bucket_incarnation(bucket).await?;
                        self.storage
                            .heal_replacement_bucket_metadata_at_incarnation(bucket, expected, &self.heal_opts, targets)
                            .await?;
                    } else {
                        self.storage
                            .heal_replacement_bucket_metadata(bucket, &self.heal_opts, targets)
                            .await?;
                    }
                }
            }
            self.heal_replacement_pool_metadata(
                set_disk_id,
                &mut ErasureSetPassCounters {
                    processed_objects: &mut processed_objects,
                    successful_objects: &mut successful_objects,
                    failed_objects: &mut failed_objects,
                    skipped_objects: &mut skipped_objects,
                },
                resume_manager,
                checkpoint_manager,
            )
            .await?;
            self.heal_replacement_system_config(
                set_disk_id,
                &mut ErasureSetPassCounters {
                    processed_objects: &mut processed_objects,
                    successful_objects: &mut successful_objects,
                    failed_objects: &mut failed_objects,
                    skipped_objects: &mut skipped_objects,
                },
                resume_manager,
                checkpoint_manager,
            )
            .await?;
        }

        if !unresolved_delete_recovery && resume_manager.get_state().await.delete_recovery_rescan_pending {
            // Recovery can publish formerly hidden objects, including when a
            // background worker settled and collected its proof before this
            // retry. Aggregate counters only support a whole-set rewind.
            resume_manager.restart_scan_after_delete_recovery().await?;
            checkpoint_manager.reset_for_full_rescan().await?;
            resume_manager.set_delete_recovery_rescan_pending(false).await?;
            return Err(Error::transient_skip("Delete recovery settled; ordinary coverage must be rescanned"));
        }

        if self.admin_task.is_some() {
            return if unresolved_delete_recovery {
                Err(Error::transient_skip(
                    "Delete recovery remains unresolved after ordinary erasure-set heal",
                ))
            } else {
                Ok(())
            };
        }

        // 5. finalize. Only declare the set healed when nothing failed AND
        // nothing was transiently skipped — otherwise the resume/checkpoint
        // state must survive so the failed/skipped versions are retried instead
        // of being silently marked "completed" and discarded
        // (backlog#855 / #799 B6 / #1033). Transient skips (unmet quorum,
        // DiskNotFound, SlowDown, cancellation) are recorded in the checkpoint's
        // skipped set, which suppresses them on resume; treating a skip pass as
        // complete would discard that set and never re-heal the versions. The
        // skip may be because the disk is still down, so these are deferred to a
        // later heal cycle via the same bounded-retry mechanism as failures —
        // never hot-retried in place here.
        if failed_objects > 0 || skipped_objects > 0 || failed_buckets > 0 {
            if self.replacement_task_id.is_some() {
                resume_manager.verify_replacement_bucket_pass(self.storage.as_ref()).await?;
                let state = resume_manager.get_state().await;
                let (grace_objects, retry_not_before, counter_unknown) = checkpoint_manager.dangling_delete_grace().await;
                if state.can_retry()
                    && failed_objects == 0
                    && failed_buckets == 0
                    && skipped_objects > 0
                    && skipped_objects == grace_objects
                    && !counter_unknown
                    && let Some(retry_not_before) = retry_not_before
                {
                    // Publish the generation's rewind and wait first. If the
                    // checkpoint reset is interrupted, initialization reapplies
                    // it without losing the deferred object classification.
                    resume_manager
                        .defer_retry_until_dangling_delete_ready(retry_not_before)
                        .await?;
                    checkpoint_manager.reset_for_retry().await?;
                    return Err(Error::DanglingDeleteDeferred { retry_not_before });
                }
                let targets_ready = self
                    .storage
                    .replacement_targets_ready_for_retry(
                        set_disk_id,
                        &state.replacement_targets,
                        &state.replacement_target_identities,
                    )
                    .await?;
                if !targets_ready {
                    // The target may be between process restart, mount
                    // admission, and format publication. Rewind only the
                    // object checkpoint so the same generation can retry once
                    // its identity is ready; do not spend a generation retry
                    // or release its healing markers.
                    checkpoint_manager.reset_for_retry().await?;
                    resume_manager.defer_retry_until_target_ready().await?;
                    return Err(Error::ReplacementTargetNotReady(format!(
                        "Replacement erasure set heal incomplete: {failed_buckets} bucket(s) failed, {failed_objects} object(s) failed, {skipped_objects} object(s) skipped; target readiness deferred retry"
                    )));
                }
            }
            if resume_manager.schedule_retry().await? {
                // Both persistence layers must be reset together: schedule_retry
                // rewinds the resume state (cursor + counters), and the
                // checkpoint's per-version dedup + skipped sets and position must
                // be cleared in lockstep, or the retry would skip the very
                // versions it is meant to re-heal.
                checkpoint_manager.reset_for_retry().await?;
                // Retry budget remains: state has been reset for a full re-scan.
                // Return Err so `heal_erasure_set` preserves (does not clean up)
                // the resume/checkpoint state and the caller keeps the healing
                // markers for the next heal run.
                warn!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_RESUME_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    failed_buckets,
                    failed_objects,
                    skipped_objects,
                    state = "retry_scheduled",
                    "Erasure set heal pass finished with unhealed versions; scheduled full re-heal retry"
                );
                let prefix = if self.replacement_task_id.is_some() {
                    "Replacement erasure set heal incomplete"
                } else {
                    "Erasure set heal incomplete"
                };
                return Err(Error::transient_skip(format!(
                    "{prefix}: {failed_buckets} bucket(s) failed, {failed_objects} object(s) failed, {skipped_objects} object(s) skipped; retry scheduled"
                )));
            }

            // Retry budget exhausted: keep the resume/checkpoint state while
            // the replacement marker remains. A later repair must retain the
            // durable evidence of the incomplete generation instead of
            // starting from an indistinguishable blank state.
            error!(
                target: "rustfs::heal::erasure_healer",
                event = EVENT_HEAL_ERASURE_RESUME_STATE,
                component = LOG_COMPONENT_HEAL,
                subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                set_disk_id,
                failed_buckets,
                failed_objects,
                skipped_objects,
                state = "failed_after_retries",
                "Erasure set heal exhausted retries with unrecovered versions"
            );
            return Err(Error::other(format!(
                "Erasure set heal exhausted retries with {failed_buckets} bucket(s) failed, {failed_objects} object(s) failed, {skipped_objects} object(s) skipped"
            )));
        }

        if unresolved_delete_recovery {
            return Err(Error::transient_skip(
                "Delete recovery remains unresolved after ordinary erasure-set heal",
            ));
        }

        // No failures — ordinary heals are complete now. Replacement heals
        // atomically transition to Verified after the terminal identity fence.
        if self.replacement_task_id.is_none() {
            resume_manager.mark_completed().await?;
        }

        debug!(
            target: "rustfs::heal::erasure_healer",
            event = EVENT_HEAL_ERASURE_RESUME_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
            set_disk_id,
            state = "completed",
            "Erasure set completed"
        );
        Ok(())
    }

    async fn heal_replacement_pool_metadata(
        &self,
        set_disk_id: &str,
        counters: &mut ErasureSetPassCounters<'_>,
        resume_manager: &ResumeManager,
        checkpoint_manager: &CheckpointManager,
    ) -> Result<()> {
        let target_endpoints = if self.pool_metadata_target_endpoints.is_empty() {
            self.target_endpoints.as_ref()
        } else {
            self.pool_metadata_target_endpoints.as_ref()
        };
        let target_scoped_recreate = !self.heal_opts.dry_run && self.heal_opts.recreate && !target_endpoints.is_empty();
        if self.replacement_task_id.is_none() && !target_scoped_recreate {
            return Ok(());
        }
        if target_endpoints.is_empty() {
            return Err(Error::TaskExecutionFailed {
                message: "Replacement pool metadata heal requires target endpoints".to_string(),
            });
        }

        // pool.bin is stored in one hashed set per pool. Requiring it on any
        // other replacement set would retry a healthy absence forever.
        if !self.storage.replacement_pool_metadata_required(&self.heal_opts)? {
            return Ok(());
        }

        let object_key = format!("{RUSTFS_META_BUCKET}/{POOL_META_NAME}");
        let checkpoint_key = compose_key(&object_key, None);
        if checkpoint_manager.is_object_settled(&checkpoint_key).await {
            return Ok(());
        }

        self.verify_replacement_identity_fence("pool metadata").await?;
        resume_manager
            .set_current_item(Some(RUSTFS_META_BUCKET.to_string()), Some(POOL_META_NAME.to_string()))
            .await?;

        let result = match self
            .storage
            .heal_object(RUSTFS_META_BUCKET, POOL_META_NAME, None, &self.heal_opts)
            .await
        {
            Ok((result, None)) if target_outcomes_complete(&result, target_endpoints) => {
                let object_size = result_object_size_u64(&result);
                match self
                    .storage
                    .replacement_targets_have_version(RUSTFS_META_BUCKET, POOL_META_NAME, None, &self.heal_opts, target_endpoints)
                    .await
                {
                    Ok(true) => (object_size, Ok(())),
                    Ok(false) => (
                        object_size,
                        Err(Error::transient_skip(
                            "Skipped replacement pool metadata heal because target readback did not confirm the committed version",
                        )),
                    ),
                    Err(err) => (
                        object_size,
                        Err(Error::transient_skip(format!(
                            "Skipped replacement pool metadata heal because target readback failed: {err}"
                        ))),
                    ),
                }
            }
            Ok((result, None)) => (
                result_object_size_u64(&result),
                Err(Error::transient_skip(
                    "Skipped replacement pool metadata heal because a replacement target was not committed",
                )),
            ),
            Ok((result, Some(err))) => {
                let object_size = result_object_size_u64(&result);
                match Self::classify_heal_object_error(&err) {
                    HealObjectOutcome::DanglingDeleteDeferred { retry_not_before } => {
                        (object_size, Err(Error::DanglingDeleteDeferred { retry_not_before }))
                    }
                    HealObjectOutcome::Absent | HealObjectOutcome::Transient => (
                        object_size,
                        Err(Error::transient_skip(format!(
                            "Skipped replacement pool metadata heal due to transient error: {err}"
                        ))),
                    ),
                    HealObjectOutcome::Failed => (object_size, Err(err)),
                }
            }
            Err(err @ Error::TaskCancelled) | Err(err @ Error::TaskTimeout) => return Err(err),
            Err(err) => match Self::classify_heal_object_error(&err) {
                HealObjectOutcome::DanglingDeleteDeferred { retry_not_before } => {
                    (0, Err(Error::DanglingDeleteDeferred { retry_not_before }))
                }
                HealObjectOutcome::Absent | HealObjectOutcome::Transient => (
                    0,
                    Err(Error::transient_skip(format!(
                        "Skipped replacement pool metadata heal due to transient error: {err}"
                    ))),
                ),
                HealObjectOutcome::Failed => (0, Err(err)),
            },
        };

        let (object_size, result) = result;
        let mut bytes_processed = self.progress.read().await.bytes_processed;
        let mut telemetry_unknown = false;
        let checkpoint_outcome = match result {
            Ok(()) => {
                telemetry_unknown |= !increment_counter(counters.successful_objects);
                telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                debug!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    bucket = RUSTFS_META_BUCKET,
                    object = POOL_META_NAME,
                    state = "healed",
                    "Replacement pool metadata healed"
                );
                CheckpointObjectOutcome::Processed
            }
            Err(err) if matches!(err, Error::TransientSkip { .. } | Error::DanglingDeleteDeferred { .. }) => {
                let message = err.to_string();
                telemetry_unknown |= !increment_counter(counters.skipped_objects);
                telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                warn!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    bucket = RUSTFS_META_BUCKET,
                    object = POOL_META_NAME,
                    state = "transient_skip",
                    error = %message,
                    "Replacement pool metadata heal skipped due to transient error"
                );
                match err {
                    Error::DanglingDeleteDeferred { retry_not_before } => {
                        CheckpointObjectOutcome::DeferredDanglingDelete { retry_not_before }
                    }
                    _ => CheckpointObjectOutcome::Skipped,
                }
            }
            Err(err) => {
                telemetry_unknown |= !increment_counter(counters.failed_objects);
                telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                warn!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    bucket = RUSTFS_META_BUCKET,
                    object = POOL_META_NAME,
                    state = "failed",
                    error = %err,
                    "Replacement pool metadata heal failed"
                );
                CheckpointObjectOutcome::Failed
            }
        };

        telemetry_unknown |= !increment_counter(counters.processed_objects);
        let (outcome_record, counter_unknown, skipped_new_versions, skipped_ilm_expired) = {
            let mut progress = self.progress.write().await;
            progress.set_current_object(Some(object_key.clone()));
            progress.update_object_progress(
                *counters.processed_objects,
                *counters.successful_objects,
                *counters.failed_objects,
                *counters.skipped_objects,
                bytes_processed,
            );
            if telemetry_unknown {
                progress.mark_unknown();
            }
            (
                CheckpointObjectOutcomeRecord {
                    object: checkpoint_key,
                    outcome: checkpoint_outcome,
                    successful: progress.objects_healed,
                    failed: progress.objects_failed,
                    skipped: progress.skipped_objects,
                    bytes: progress.bytes_processed,
                    skipped_new_versions: progress.skipped_new_versions,
                    skipped_ilm_expired: progress.skipped_ilm_expired,
                    counter_unknown: progress.counter_unknown,
                },
                progress.counter_unknown,
                progress.skipped_new_versions,
                progress.skipped_ilm_expired,
            )
        };
        let canonical = self.admin_task.as_ref().map(|_| {
            use super::outcome::{
                HealDeferredReason, HealFailureClass, HealObjectDisposition, HealObjectIdentity, HealObjectKind,
                HealObjectOutcome,
            };
            let disposition = match checkpoint_outcome {
                CheckpointObjectOutcome::Processed => HealObjectDisposition::Unknown,
                CheckpointObjectOutcome::Skipped => HealObjectDisposition::Deferred {
                    reason: HealDeferredReason::TransientExistenceCheck,
                    retry_not_before: None,
                },
                CheckpointObjectOutcome::DeferredDanglingDelete { retry_not_before } => HealObjectDisposition::Deferred {
                    reason: HealDeferredReason::DanglingDeleteGrace,
                    retry_not_before: UNIX_EPOCH.checked_add(Duration::from_secs(retry_not_before)),
                },
                CheckpointObjectOutcome::Failed => HealObjectDisposition::Failed(HealFailureClass::Permanent),
            };
            (
                HealObjectOutcome {
                    deep_check_observed: false,
                    quorum_selected_data_dir: None,
                    identity: HealObjectIdentity {
                        kind: HealObjectKind::Metadata,
                        bucket: RUSTFS_META_BUCKET.to_string(),
                        object: POOL_META_NAME.to_string(),
                        version_id: None,
                        bucket_incarnation_id: None,
                        pool_index: self.heal_opts.pool,
                        set_index: self.heal_opts.set,
                    },
                    disposition,
                    detail: Some("Pool metadata repair has no canonical object receipt".to_string()),
                },
                u32::from(!matches!(checkpoint_outcome, CheckpointObjectOutcome::Processed)),
            )
        });
        self.record_checkpoint_outcome(checkpoint_manager, outcome_record, canonical)
            .await?;
        resume_manager
            .update_progress_with_bytes(
                *counters.processed_objects,
                *counters.successful_objects,
                *counters.failed_objects,
                *counters.skipped_objects,
                bytes_processed,
            )
            .await?;
        resume_manager
            .set_skipped_version_counts(skipped_new_versions, skipped_ilm_expired)
            .await?;
        if counter_unknown {
            resume_manager.mark_counter_unknown().await?;
        }
        Ok(())
    }

    /// Rebuild the cluster configuration under `.rustfs.sys/config/` on the
    /// replacement targets before the generation can complete.
    ///
    /// The bucket pass covers user buckets and `pool.bin` only. IAM and server
    /// configuration live in the system bucket, and some objects are read only
    /// at startup (`config/iam/format.json`), so read repair never restores them
    /// on a replaced drive. Once a second drive of the set is replaced, such an
    /// object falls below read quorum and every IAM write fails. The source
    /// walk lists what the set's other drives hold, so each object is healed by
    /// the set that owns it. A listing those drives cannot prove complete is
    /// a skip: the replacement stays incomplete and retries rather than
    /// verifying without its configuration.
    async fn heal_replacement_system_config(
        &self,
        set_disk_id: &str,
        counters: &mut ErasureSetPassCounters<'_>,
        resume_manager: &ResumeManager,
        checkpoint_manager: &CheckpointManager,
    ) -> Result<()> {
        let target_endpoints = if self.pool_metadata_target_endpoints.is_empty() {
            self.target_endpoints.as_ref()
        } else {
            self.pool_metadata_target_endpoints.as_ref()
        };
        let target_scoped_recreate = !self.heal_opts.dry_run && self.heal_opts.recreate && !target_endpoints.is_empty();
        if self.replacement_task_id.is_none() && !target_scoped_recreate {
            return Ok(());
        }
        if target_endpoints.is_empty() {
            return Err(Error::TaskExecutionFailed {
                message: "Replacement system configuration heal requires target endpoints".to_string(),
            });
        }

        let mut token: Option<String> = None;
        loop {
            if self.cancel_token.is_cancelled() {
                return Err(Error::TaskCancelled);
            }
            let page = self
                .storage
                .list_versions_for_replacement_heal_page(
                    set_disk_id,
                    RUSTFS_META_BUCKET,
                    SYSTEM_CONFIG_PREFIX,
                    token.as_deref(),
                    target_endpoints,
                )
                .await;
            let (items, next, truncated) = match page {
                Ok(page) => page,
                Err(err @ (Error::TaskCancelled | Error::TaskTimeout)) => return Err(err),
                Err(err) => {
                    return self
                        .skip_incomplete_system_config_listing(set_disk_id, &err, counters, resume_manager)
                        .await;
                }
            };
            for item in items {
                if self.cancel_token.is_cancelled() {
                    return Err(Error::TaskCancelled);
                }
                self.heal_replacement_system_config_object(
                    set_disk_id,
                    &item.name,
                    item.version_id.as_deref(),
                    target_endpoints,
                    counters,
                    resume_manager,
                    checkpoint_manager,
                )
                .await?;
            }
            token = next_heal_listing_token(RUSTFS_META_BUCKET, SYSTEM_CONFIG_PREFIX, next, truncated)?;
            if token.is_none() {
                return Ok(());
            }
        }
    }

    /// Count a system configuration listing the source drives could not prove
    /// complete as one skipped item, so the pass ends incomplete and the
    /// replacement retries instead of verifying.
    async fn skip_incomplete_system_config_listing(
        &self,
        set_disk_id: &str,
        err: &Error,
        counters: &mut ErasureSetPassCounters<'_>,
        resume_manager: &ResumeManager,
    ) -> Result<()> {
        warn!(
            target: "rustfs::heal::erasure_healer",
            event = EVENT_HEAL_ERASURE_BUCKET_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
            set_disk_id,
            bucket = RUSTFS_META_BUCKET,
            prefix = SYSTEM_CONFIG_PREFIX,
            state = "transient_skip",
            error = %err,
            "Replacement system configuration listing incomplete"
        );
        let telemetry_unknown = !increment_counter(counters.skipped_objects);
        let bytes_processed = {
            let mut progress = self.progress.write().await;
            let bytes_processed = progress.bytes_processed;
            progress.update_object_progress(
                *counters.processed_objects,
                *counters.successful_objects,
                *counters.failed_objects,
                *counters.skipped_objects,
                bytes_processed,
            );
            if telemetry_unknown {
                progress.mark_unknown();
            }
            bytes_processed
        };
        resume_manager
            .update_progress_with_bytes(
                *counters.processed_objects,
                *counters.successful_objects,
                *counters.failed_objects,
                *counters.skipped_objects,
                bytes_processed,
            )
            .await?;
        if telemetry_unknown {
            resume_manager.mark_counter_unknown().await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn heal_replacement_system_config_object(
        &self,
        set_disk_id: &str,
        object: &str,
        version_id: Option<&str>,
        target_endpoints: &[String],
        counters: &mut ErasureSetPassCounters<'_>,
        resume_manager: &ResumeManager,
        checkpoint_manager: &CheckpointManager,
    ) -> Result<()> {
        let object_key = format!("{RUSTFS_META_BUCKET}/{object}");
        let checkpoint_key = compose_key(&object_key, version_id);
        if checkpoint_manager.is_object_settled(&checkpoint_key).await {
            return Ok(());
        }

        self.verify_replacement_identity_fence("system configuration").await?;
        resume_manager
            .set_current_item(Some(RUSTFS_META_BUCKET.to_string()), Some(object.to_string()))
            .await?;

        // A replacement must never delete system configuration to make
        // progress, even when a scoped recreate requests dangling cleanup.
        let config_opts = HealOpts {
            remove: false,
            ..self.heal_opts
        };
        let (item, error) = self
            .storage
            .heal_object(RUSTFS_META_BUCKET, object, version_id, &config_opts)
            .await
            .unwrap_or_else(|err| (HealResultItem::default(), Some(err)));
        let object_size = result_object_size_u64(&item);
        let result = match error {
            None if target_outcomes_complete(&item, target_endpoints) => {
                match self
                    .storage
                    .replacement_targets_have_version(RUSTFS_META_BUCKET, object, version_id, &config_opts, target_endpoints)
                    .await
                {
                    Ok(true) => Ok(()),
                    Ok(false) => Err(Error::transient_skip(format!(
                        "Skipped replacement system configuration heal for {object} because target readback did not confirm the committed version"
                    ))),
                    Err(err) => Err(Error::transient_skip(format!(
                        "Skipped replacement system configuration heal for {object} because target readback failed: {err}"
                    ))),
                }
            }
            None => Err(Error::transient_skip(format!(
                "Skipped replacement system configuration heal for {object} because a replacement target was not committed"
            ))),
            Some(err @ (Error::TaskCancelled | Error::TaskTimeout)) => return Err(err),
            Some(err) => {
                if matches!(
                    err,
                    Error::Storage(super::EcstoreError::ErasureReadQuorum | super::EcstoreError::InsufficientReadQuorum(..))
                ) && deletable_iam_entry(object)
                    && version_id.is_none_or(|id| id.is_empty() || uuid::Uuid::parse_str(id).is_ok_and(|id| id.is_nil()))
                {
                    match self
                        .storage
                        .replacement_iam_remnant(object, &config_opts, target_endpoints)
                        .await
                    {
                        Ok(true) => {
                            // A resumed pass must recheck the key in case a new write has established quorum.
                            debug!(
                                target: "rustfs::heal::erasure_healer",
                                event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                                state = "iam_remnant",
                                set_disk_id,
                                "Replacement left subquorum IAM metadata in place"
                            );
                            return Ok(());
                        }
                        Err(stop @ (Error::TaskCancelled | Error::TaskTimeout)) => return Err(stop),
                        // An inconclusive probe leaves the original quorum error for
                        // the pass-level readiness check and bounded retry.
                        Ok(false) | Err(_) => {}
                    }
                }
                match Self::classify_heal_object_error(&err) {
                    HealObjectOutcome::Absent => Ok(()),
                    HealObjectOutcome::DanglingDeleteDeferred { retry_not_before } => {
                        Err(Error::DanglingDeleteDeferred { retry_not_before })
                    }
                    HealObjectOutcome::Transient => Err(Error::transient_skip(format!(
                        "Skipped replacement system configuration heal for {object} due to transient error: {err}"
                    ))),
                    HealObjectOutcome::Failed => Err(err),
                }
            }
        };

        let mut bytes_processed = self.progress.read().await.bytes_processed;
        let mut telemetry_unknown = false;
        let checkpoint_outcome = match result {
            Ok(()) => {
                telemetry_unknown |= !increment_counter(counters.successful_objects);
                telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                debug!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    bucket = RUSTFS_META_BUCKET,
                    object,
                    state = "healed",
                    "Replacement system configuration healed"
                );
                CheckpointObjectOutcome::Processed
            }
            Err(err) if matches!(err, Error::TransientSkip { .. } | Error::DanglingDeleteDeferred { .. }) => {
                let message = err.to_string();
                telemetry_unknown |= !increment_counter(counters.skipped_objects);
                telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                warn!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    bucket = RUSTFS_META_BUCKET,
                    object,
                    state = "transient_skip",
                    error = %message,
                    "Replacement system configuration heal skipped due to transient error"
                );
                match err {
                    Error::DanglingDeleteDeferred { retry_not_before } => {
                        CheckpointObjectOutcome::DeferredDanglingDelete { retry_not_before }
                    }
                    _ => CheckpointObjectOutcome::Skipped,
                }
            }
            Err(err) => {
                telemetry_unknown |= !increment_counter(counters.failed_objects);
                telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                warn!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    bucket = RUSTFS_META_BUCKET,
                    object,
                    state = "failed",
                    error = %err,
                    "Replacement system configuration heal failed"
                );
                CheckpointObjectOutcome::Failed
            }
        };

        telemetry_unknown |= !increment_counter(counters.processed_objects);
        let (outcome_record, counter_unknown, skipped_new_versions, skipped_ilm_expired) = {
            let mut progress = self.progress.write().await;
            progress.set_current_object(Some(object_key.clone()));
            progress.update_object_progress(
                *counters.processed_objects,
                *counters.successful_objects,
                *counters.failed_objects,
                *counters.skipped_objects,
                bytes_processed,
            );
            if telemetry_unknown {
                progress.mark_unknown();
            }
            (
                CheckpointObjectOutcomeRecord {
                    object: checkpoint_key,
                    outcome: checkpoint_outcome,
                    successful: progress.objects_healed,
                    failed: progress.objects_failed,
                    skipped: progress.skipped_objects,
                    bytes: progress.bytes_processed,
                    skipped_new_versions: progress.skipped_new_versions,
                    skipped_ilm_expired: progress.skipped_ilm_expired,
                    counter_unknown: progress.counter_unknown,
                },
                progress.counter_unknown,
                progress.skipped_new_versions,
                progress.skipped_ilm_expired,
            )
        };
        let canonical = self.admin_task.as_ref().map(|_| {
            use super::outcome::{
                HealDeferredReason, HealFailureClass, HealObjectDisposition, HealObjectIdentity, HealObjectKind,
                HealObjectOutcome,
            };
            let disposition = match checkpoint_outcome {
                CheckpointObjectOutcome::Processed => HealObjectDisposition::Unknown,
                CheckpointObjectOutcome::Skipped => HealObjectDisposition::Deferred {
                    reason: HealDeferredReason::TransientExistenceCheck,
                    retry_not_before: None,
                },
                CheckpointObjectOutcome::DeferredDanglingDelete { retry_not_before } => HealObjectDisposition::Deferred {
                    reason: HealDeferredReason::DanglingDeleteGrace,
                    retry_not_before: UNIX_EPOCH.checked_add(Duration::from_secs(retry_not_before)),
                },
                CheckpointObjectOutcome::Failed => HealObjectDisposition::Failed(HealFailureClass::Permanent),
            };
            (
                HealObjectOutcome {
                    deep_check_observed: false,
                    quorum_selected_data_dir: None,
                    identity: HealObjectIdentity {
                        kind: HealObjectKind::Metadata,
                        bucket: RUSTFS_META_BUCKET.to_string(),
                        object: object.to_string(),
                        version_id: version_id.map(str::to_string),
                        bucket_incarnation_id: None,
                        pool_index: self.heal_opts.pool,
                        set_index: self.heal_opts.set,
                    },
                    disposition,
                    detail: Some("System configuration repair has no canonical object receipt".to_string()),
                },
                u32::from(!matches!(checkpoint_outcome, CheckpointObjectOutcome::Processed)),
            )
        });
        self.record_checkpoint_outcome(checkpoint_manager, outcome_record, canonical)
            .await?;
        resume_manager
            .update_progress_with_bytes(
                *counters.processed_objects,
                *counters.successful_objects,
                *counters.failed_objects,
                *counters.skipped_objects,
                bytes_processed,
            )
            .await?;
        resume_manager
            .set_skipped_version_counts(skipped_new_versions, skipped_ilm_expired)
            .await?;
        if counter_unknown {
            resume_manager.mark_counter_unknown().await?;
        }
        Ok(())
    }

    async fn heal_admin_bucket_delete_recovery(&self, bucket: &str, incarnation: Option<uuid::Uuid>) -> Result<bool> {
        let Some(task) = &self.admin_task else {
            return Ok(false);
        };
        let bucket_opts = HealOpts {
            recursive: false,
            remove: false,
            ..self.heal_opts
        };
        let result = match incarnation {
            Some(expected) => {
                self.storage.validate_bucket_incarnation(bucket, Some(expected)).await?;
                self.storage
                    .heal_bucket_at_incarnation(bucket, expected, &bucket_opts)
                    .await?
            }
            None => self.storage.heal_bucket(bucket, &bucket_opts).await?,
        };
        task.record_result_item(result).await;
        // Recovery retains the checkpoint's admitted incarnation, and the
        // publication bucket must exist before adopting survivor delete proof.
        if let Some(result) = self
            .storage
            .recover_delete_transactions(bucket, None, incarnation, &self.heal_opts)
            .await?
        {
            let unresolved = result.delete_recovery.is_some_and(|status| status.has_unresolved());
            task.record_result_item(result).await;
            return Ok(unresolved);
        }
        Ok(false)
    }

    /// Heal one bucket's ordinary objects and report unresolved delete recovery separately.
    #[allow(clippy::too_many_arguments)]
    #[tracing::instrument(level = "trace", skip(self, current_object_index, processed_objects, successful_objects, failed_objects, skipped_objects, resume_manager, checkpoint_manager, page_rate), fields(bucket = %bucket, bucket_index = bucket_index))]
    async fn heal_bucket_with_resume(
        &self,
        bucket: &str,
        set_disk_id: &str,
        bucket_index: usize,
        current_object_index: &mut usize,
        processed_objects: &mut u64,
        successful_objects: &mut u64,
        failed_objects: &mut u64,
        skipped_objects: &mut u64,
        resume_manager: &ResumeManager,
        checkpoint_manager: &CheckpointManager,
        started_at_secs: u64,
        page_rate: &Arc<HealPageRate>,
    ) -> Result<bool> {
        debug!(
            target: "rustfs::heal::erasure_healer",
            event = EVENT_HEAL_ERASURE_BUCKET_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
            set_disk_id,
            bucket,
            bucket_index,
            current_object_index = *current_object_index,
            state = "started",
            "Erasure set bucket started"
        );

        let incarnation = if self.replacement_task_id.is_some() {
            Some(resume_manager.replacement_bucket_incarnation(bucket).await?)
        } else {
            self.admin_bucket_incarnation(checkpoint_manager, bucket).await?
        };
        let unresolved_delete_recovery = self.heal_admin_bucket_delete_recovery(bucket, incarnation).await?;
        if unresolved_delete_recovery && !self.heal_opts.dry_run {
            resume_manager.set_delete_recovery_rescan_pending(true).await?;
        }

        // 1. get bucket info
        let _bucket_info = match self.storage.get_bucket_info(bucket).await? {
            Some(info) => info,
            None => {
                warn!(
                    target: "rustfs::heal::erasure_healer",
                    event = EVENT_HEAL_ERASURE_BUCKET_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                    set_disk_id,
                    bucket,
                    state = "missing",
                    "Erasure set bucket heal skipped because bucket is missing"
                );
                return Ok(unresolved_delete_recovery);
            }
        };

        // 2. process object VERSIONS with pagination to avoid loading everything into memory.
        //    The continuation token is the authoritative opaque (marker, version_marker)
        //    cursor seeded from the resume state, so a resume continues exactly where the
        //    previous pass stopped — including mid-object across version pages.
        let mut continuation_token: Option<String> = resume_manager.resume_cursor().await;
        let mut global_obj_idx = 0usize;
        // Anti-loop guard: the last (name, version_id) actually observed on the
        // previous page. Comparing decoded item identities (not raw tokens)
        // detects a non-advancing cursor even though next_marker embeds a
        // transient cache id that changes between identical pages.
        let mut previous_page_last: Option<(String, Option<String>)> = None;
        let in_flight = Arc::new(AtomicUsize::new(0));
        let in_flight_gauge = gauge!("rustfs_heal_page_concurrency_current", "set" => set_disk_id.to_string());
        let bucket_name: Arc<str> = Arc::from(bucket);
        // Per-bucket sample caps for per-object warn! lines: a flapping rebuild
        // disk can fail/skip hundreds of thousands of versions in one sweep, so
        // only the first few occurrences warn and the rest demote to debug!.
        // The end-of-pass summary reports the full failed/skipped counts.
        let mut transient_skip_samples_logged = 0_u64;
        let mut failure_samples_logged = 0_u64;
        let mut bytes_processed = self.progress.read().await.bytes_processed;

        // backlog#920: select the per-erasure-set DISK-WALK union enumerator when
        // the scan is Deep OR the request came from AutoHeal — these are the paths
        // that must repair sub-quorum-but-reconstructable versions. Administrator
        // pool/set requests also walk their selected set. Other Normal requests
        // keep the unchanged B5 read-quorum path, which stays the default.
        let use_disk_walk = matches!(self.heal_opts.scan_mode, HealScanMode::Deep)
            || matches!(self.source, HealRequestSource::AutoHeal)
            || self.admin_task.is_some();
        let lifecycle_expiry_context = self.storage.load_heal_lifecycle_expiry_context(bucket).await?;
        let include_lifecycle_object_info = lifecycle_expiry_context.is_some();
        let emit_corrupt_entries = self.replacement_task_id.is_none()
            && self.heal_opts.remove
            && !self.heal_opts.dry_run
            && matches!(self.source, HealRequestSource::Admin | HealRequestSource::Internal);

        loop {
            page_rate.wait_before_page(&self.cancel_token).await?;
            self.verify_replacement_identity_fence("page scan").await?;
            if let Some(expected) = incarnation {
                self.storage.validate_bucket_incarnation(bucket, Some(expected)).await?;
            }
            // Get one page of object versions
            let (objects, next_token, is_truncated) = if use_disk_walk {
                self.storage
                    .list_versions_for_heal_page_disk_walk(
                        set_disk_id,
                        bucket,
                        "",
                        continuation_token.as_deref(),
                        include_lifecycle_object_info,
                        emit_corrupt_entries,
                    )
                    .await?
            } else {
                self.storage
                    .list_objects_for_heal_page(bucket, "", continuation_token.as_deref(), include_lifecycle_object_info)
                    .await?
            };
            let page_is_empty = objects.is_empty();
            let page_resume_index = *current_object_index;
            let semaphore = Arc::new(Semaphore::new(page_rate.effective_concurrency()));
            let mut page_tasks = FuturesUnordered::new();
            let mut completed_in_page = 0usize;

            // Capture the last version identity of this page for the anti-loop guard.
            let page_last = objects.last().map(|item| (item.name.clone(), item.version_id.clone()));

            for item in objects {
                // current_object_index is now only a progress metric; the cursor
                // drives resume, so we no longer skip by position.
                global_obj_idx += 1;

                // Per-version dedup identity — the single canonical key.
                let key = compose_key(&item.name, item.version_id.as_deref());
                if checkpoint_manager.is_object_settled(&key).await {
                    continue;
                }

                if should_skip_new_version(item.mod_time_unix_nanos, started_at_secs) {
                    let counter_ok = increment_counter(processed_objects);
                    completed_in_page = completed_in_page.saturating_add(1);
                    counter!("rustfs_heal_skipped_new_versions_total").increment(1);
                    let (outcome_record, counter_unknown) = {
                        let mut progress = self.progress.write().await;
                        progress.record_skipped_new_version();
                        progress.set_current_object(Some(format!("skipped_new: {bucket}/{}", item.name)));
                        progress.update_object_progress(
                            *processed_objects,
                            *successful_objects,
                            *failed_objects,
                            *skipped_objects,
                            bytes_processed,
                        );
                        if !counter_ok {
                            progress.mark_unknown();
                        }
                        (
                            CheckpointObjectOutcomeRecord {
                                object: key,
                                outcome: CheckpointObjectOutcome::Processed,
                                successful: progress.objects_healed,
                                failed: progress.objects_failed,
                                skipped: progress.skipped_objects,
                                bytes: progress.bytes_processed,
                                skipped_new_versions: progress.skipped_new_versions,
                                skipped_ilm_expired: progress.skipped_ilm_expired,
                                counter_unknown: progress.counter_unknown,
                            },
                            progress.counter_unknown,
                        )
                    };
                    self.record_checkpoint_outcome(
                        checkpoint_manager,
                        outcome_record,
                        admin::skipped(
                            self.admin_identity(bucket, &item.name, item.version_id.as_deref(), incarnation),
                            "Version was written after the heal cutoff",
                        ),
                    )
                    .await?;
                    if counter_unknown {
                        resume_manager.mark_counter_unknown().await?;
                    }
                    debug!(
                        target: "rustfs::heal::erasure_healer",
                        event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                        set_disk_id,
                        bucket,
                        object = %item.name,
                        version_id = ?item.version_id,
                        state = "skipped_new_version",
                        "Erasure set object version skipped because it was written after heal started"
                    );
                    if completed_in_page.is_multiple_of(100) {
                        checkpoint_manager.update_position(bucket_index, page_resume_index).await?;
                    }
                    continue;
                }

                if let Some(context) = lifecycle_expiry_context.as_ref()
                    && self
                        .storage
                        .enqueue_heal_lifecycle_expiry(
                            context,
                            bucket,
                            &item.name,
                            item.version_id.as_deref(),
                            item.lifecycle_object_info.as_ref(),
                        )
                        .await?
                {
                    let counter_ok = increment_counter(processed_objects);
                    completed_in_page = completed_in_page.saturating_add(1);
                    counter!("rustfs_heal_skipped_ilm_expired_total").increment(1);
                    let (outcome_record, counter_unknown) = {
                        let mut progress = self.progress.write().await;
                        progress.record_skipped_ilm_expired();
                        progress.set_current_object(Some(format!("skipped_ilm: {bucket}/{}", item.name)));
                        progress.update_object_progress(
                            *processed_objects,
                            *successful_objects,
                            *failed_objects,
                            *skipped_objects,
                            bytes_processed,
                        );
                        if !counter_ok {
                            progress.mark_unknown();
                        }
                        (
                            CheckpointObjectOutcomeRecord {
                                object: key,
                                outcome: CheckpointObjectOutcome::Processed,
                                successful: progress.objects_healed,
                                failed: progress.objects_failed,
                                skipped: progress.skipped_objects,
                                bytes: progress.bytes_processed,
                                skipped_new_versions: progress.skipped_new_versions,
                                skipped_ilm_expired: progress.skipped_ilm_expired,
                                counter_unknown: progress.counter_unknown,
                            },
                            progress.counter_unknown,
                        )
                    };
                    self.record_checkpoint_outcome(
                        checkpoint_manager,
                        outcome_record,
                        admin::skipped(
                            self.admin_identity(bucket, &item.name, item.version_id.as_deref(), incarnation),
                            "Lifecycle expiry was queued for this version",
                        ),
                    )
                    .await?;
                    if counter_unknown {
                        resume_manager.mark_counter_unknown().await?;
                    }
                    debug!(
                        target: "rustfs::heal::erasure_healer",
                        event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                        set_disk_id,
                        bucket,
                        object = %item.name,
                        version_id = ?item.version_id,
                        state = "skipped_ilm_expired",
                        "Erasure set object version skipped because lifecycle expiry was queued"
                    );
                    if completed_in_page.is_multiple_of(100) {
                        checkpoint_manager.update_position(bucket_index, page_resume_index).await?;
                    }
                    continue;
                }

                // The replacement cursor and outcome ledger persist coverage.
                // Sample the diagnostic position once per page of admitted work.
                if self.replacement_task_id.is_none() || page_tasks.is_empty() {
                    resume_manager
                        .set_current_item(Some(bucket.to_string()), Some(item.name.clone()))
                        .await?;
                }

                let storage = self.storage.clone();
                let bucket_name = bucket_name.clone();
                let object_name = item.name;
                let version_id = item.version_id;
                let dedup_key = key;
                let cancel_token = self.cancel_token.clone();
                let in_flight = in_flight.clone();
                let in_flight_gauge = in_flight_gauge.clone();
                let heal_opts = self.heal_opts;
                let semaphore = semaphore.clone();
                let target_endpoints = self.target_endpoints.clone();
                let replacement_commit_evidence_required = self.replacement_task_id.is_some();
                let retry_replacement = replacement_commit_evidence_required && self.source == HealRequestSource::AutoHeal;
                let page_rate = page_rate.clone();
                let runtime = self.runtime.clone();

                let admin_identity = self.admin_identity(bucket, &object_name, version_id.as_deref(), incarnation);
                let admin_task_id = self.admin_task.as_ref().map(|task| task.id.clone());
                let execution = self.replacement_execution.clone();
                let replacement_object = execution.is_some();
                let work_parent = execution.as_ref().and(self.work_parent.as_ref()).cloned();
                let failure_identity = execution
                    .as_ref()
                    .map(|_| (dedup_key.clone(), object_name.clone(), version_id.clone()));
                let work = async move {
                    let mut retries = 0;
                    let mut saw_slow_down = false;
                    let mut admin_identity = admin_identity;
                    let mut admin_task_id = admin_task_id;
                    loop {
                        let permit = acquire_page_permit(semaphore.clone(), &page_rate, &cancel_token).await;

                        let permit = match permit {
                            Ok(permit) => permit,
                            Err(err) => return (dedup_key, object_name, version_id, (0, Err(err), saw_slow_down), None),
                        };

                        let in_flight_guard = PageConcurrencyGuard::new(in_flight.clone(), in_flight_gauge.clone());

                        if let (Some(identity), Some(task_id)) = (admin_identity.take(), admin_task_id.take()) {
                            let (result, canonical) = admin::heal_object_with_runtime(
                                storage.as_ref(),
                                &heal_opts,
                                identity,
                                &task_id,
                                &cancel_token,
                                &runtime,
                            )
                            .await;
                            let saw_slow_down = saw_slow_down || matches!(&result.1, Err(err) if err.is_slow_down());
                            return (dedup_key, object_name, version_id, (result.0, result.1, saw_slow_down), canonical);
                        }

                        // Always go through heal_object. Genuine absence flows through
                        // heal_object -> FileVersionNotFound/FileNotFound ->
                        // classify_heal_object_error -> Absent, so gone versions are
                        // recorded as skipped-ok rather than failed. The delete-marker
                        // vs data path is chosen internally in ops/heal.rs.
                        let result = if cancel_token.is_cancelled() {
                            (0, Err(Error::TaskCancelled))
                        } else {
                            let result = if replacement_object {
                                match incarnation {
                                    Some(expected) => storage
                                        .heal_replacement_object_at_incarnation(
                                            &bucket_name,
                                            &object_name,
                                            version_id.as_deref(),
                                            expected,
                                            &heal_opts,
                                            &cancel_token,
                                        )
                                        .await
                                        .map(|result| (result.item, result.error, result.receipt)),
                                    None => Err(Error::ReplacementNamespaceChanged),
                                }
                            } else {
                                storage
                                    .heal_object(&bucket_name, &object_name, version_id.as_deref(), &heal_opts)
                                    .await
                                    .map(|(item, error)| (item, error, None))
                            };
                            match result {
                                // A version deleted after the listing is proven absent on every
                                // drive, so the replacement target has nothing to commit. Settle it
                                // as absence instead of treating the missing target as an
                                // uncommitted repair that consumes the rebuild attempts.
                                Ok((result, None, Some(receipt)))
                                    if receipt.disposition == HealObjectDisposition::AuthoritativelyAbsent
                                        && receipt.verified_for(&HealObjectIdentity {
                                            kind: HealObjectKind::Object,
                                            bucket: bucket_name.to_string(),
                                            object: object_name.clone(),
                                            version_id: version_id.clone(),
                                            bucket_incarnation_id: incarnation,
                                            pool_index: heal_opts.pool,
                                            set_index: heal_opts.set,
                                        }) =>
                                {
                                    (result_object_size_u64(&result), Ok(false))
                                }
                                Ok((result, None, _)) if target_outcomes_complete(&result, &target_endpoints) => {
                                    let object_size = result_object_size_u64(&result);
                                    if !replacement_commit_evidence_required {
                                        (object_size, Ok(true))
                                    } else {
                                        match storage
                                            .replacement_targets_have_version(
                                                &bucket_name,
                                                &object_name,
                                                version_id.as_deref(),
                                                &heal_opts,
                                                &target_endpoints,
                                            )
                                            .await
                                        {
                                            Ok(true) => (object_size, Ok(true)),
                                            Ok(false) => (
                                                object_size,
                                                Err(Error::transient_skip(format!(
                                                    "Skipped heal for {bucket_name}/{object_name} because replacement target readback did not confirm the committed version"
                                                ))),
                                            ),
                                            Err(err) => (
                                                object_size,
                                                Err(Error::transient_skip(format!(
                                                    "Skipped heal for {bucket_name}/{object_name} because replacement target readback failed: {err}"
                                                ))),
                                            ),
                                        }
                                    }
                                }
                                Ok((result, None, _)) if !target_endpoints.is_empty() => (
                                    result_object_size_u64(&result),
                                    Err(Error::transient_skip(format!(
                                        "Skipped heal for {bucket_name}/{object_name} because a replacement target was not committed"
                                    ))),
                                ),
                                Ok((result, None, _)) => (result_object_size_u64(&result), Ok(true)),
                                Ok((result, Some(err), _)) if is_missing_object_dir_heal_result(&object_name, &err) => {
                                    (result_object_size_u64(&result), Ok(false))
                                }
                                Ok((result, Some(err), _)) => {
                                    let object_size = result_object_size_u64(&result);
                                    match Self::classify_heal_object_error(&err) {
                                        HealObjectOutcome::Absent => (object_size, Ok(false)),
                                        HealObjectOutcome::DanglingDeleteDeferred { retry_not_before } => {
                                            (object_size, Err(Error::DanglingDeleteDeferred { retry_not_before }))
                                        }
                                        HealObjectOutcome::Transient => (
                                            object_size,
                                            Err(Error::transient_skip(format!(
                                                "Skipped heal for {bucket_name}/{object_name} due to transient error: {err}"
                                            ))),
                                        ),
                                        HealObjectOutcome::Failed => (object_size, Err(err)),
                                    }
                                }
                                Err(err) => match Self::classify_heal_object_error(&err) {
                                    HealObjectOutcome::Absent => (0, Ok(false)),
                                    HealObjectOutcome::DanglingDeleteDeferred { retry_not_before } => {
                                        (0, Err(Error::DanglingDeleteDeferred { retry_not_before }))
                                    }
                                    HealObjectOutcome::Transient => (
                                        0,
                                        Err(Error::transient_skip(format!(
                                            "Skipped heal for {bucket_name}/{object_name} due to transient error: {err}"
                                        ))),
                                    ),
                                    HealObjectOutcome::Failed => (0, Err(err)),
                                },
                            }
                        };

                        drop(in_flight_guard);
                        drop(permit);
                        if matches!(&result.1, Err(err) if err.is_slow_down()) {
                            saw_slow_down = true;
                        }
                        if retry_replacement
                            && retries < REPLACEMENT_OBJECT_MAX_RETRIES
                            && matches!(&result.1, Err(Error::TransientSkip { .. }))
                        {
                            retries += 1;
                            tokio::select! {
                                _ = cancel_token.cancelled() => {
                                    return (dedup_key, object_name, version_id, (0, Err(Error::TaskCancelled), saw_slow_down), None);
                                }
                                _ = runtime.sleep(Duration::from_millis(250 * u64::from(retries))) => {}
                            }
                            continue;
                        }
                        return (dedup_key, object_name, version_id, (result.0, result.1, saw_slow_down), None);
                    }
                };
                page_tasks.push(async move {
                    if let (Some(execution), Some((key, object, version))) = (execution, failure_identity) {
                        let result = match work_parent {
                            Some(parent) => execution.run_owned(&parent, work).await,
                            None => execution.run(work).await,
                        };
                        match result {
                            Ok(result) => result,
                            Err(error) => (key, object, version, (0, Err(error), false), None),
                        }
                    } else {
                        work.await
                    }
                });
            }

            while let Some((key, object, version_id, result, canonical)) = page_tasks.next().await {
                let (object_size, result, saw_slow_down) = result;
                // Exactly one rate observation per finished object, including
                // SlowDown that later succeeded on a replacement retry.
                page_rate.observe_object_outcome(
                    &match &result {
                        Ok(_) => Ok(true),
                        Err(err) => Err(err),
                    },
                    saw_slow_down,
                );
                let mut telemetry_unknown = false;
                let checkpoint_outcome = match result {
                    Ok(true) => {
                        telemetry_unknown |= !increment_counter(successful_objects);
                        telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                        debug!(
                            target: "rustfs::heal::erasure_healer",
                            event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                            set_disk_id,
                            bucket,
                            object = %object,
                            version_id = ?version_id,
                            state = "healed",
                            "Erasure set object healed"
                        );
                        CheckpointObjectOutcome::Processed
                    }
                    Ok(false) => {
                        telemetry_unknown |= !increment_counter(successful_objects);
                        telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                        debug!(
                            target: "rustfs::heal::erasure_healer",
                            event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                            set_disk_id,
                            bucket,
                            object = %object,
                            version_id = ?version_id,
                            state = "missing_treated_as_ok",
                            "Erasure set missing object treated as ok"
                        );
                        CheckpointObjectOutcome::Processed
                    }
                    Err(err @ (Error::TaskCancelled | Error::TaskTimeout | Error::StaleBucketIncarnation { .. })) => {
                        return Err(err);
                    }
                    Err(err) if matches!(err, Error::TransientSkip { .. } | Error::DanglingDeleteDeferred { .. }) => {
                        let message = err.to_string();
                        telemetry_unknown |= !increment_counter(skipped_objects);
                        telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                        demote_to_debug_when!(!take_failure_log_sample(&mut transient_skip_samples_logged), warn, target: "rustfs::heal::erasure_healer", {
                            event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                            set_disk_id,
                            bucket,
                            object = %object,
                            version_id = ?version_id,
                            state = "transient_skip",
                            error = %message,
                            "Erasure set object heal skipped due to transient error"
                        });
                        match err {
                            Error::DanglingDeleteDeferred { retry_not_before } => {
                                CheckpointObjectOutcome::DeferredDanglingDelete { retry_not_before }
                            }
                            _ => CheckpointObjectOutcome::Skipped,
                        }
                    }
                    Err(err) => {
                        telemetry_unknown |= !increment_counter(failed_objects);
                        telemetry_unknown |= !add_bytes(&mut bytes_processed, object_size);
                        demote_to_debug_when!(!take_failure_log_sample(&mut failure_samples_logged), warn, target: "rustfs::heal::erasure_healer", {
                            event = EVENT_HEAL_ERASURE_OBJECT_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_ERASURE_HEALER,
                            set_disk_id,
                            bucket,
                            object = %object,
                            version_id = ?version_id,
                            state = "failed",
                            error = %err,
                            "Erasure set object heal failed"
                        });
                        CheckpointObjectOutcome::Failed
                    }
                };

                telemetry_unknown |= !increment_counter(processed_objects);
                completed_in_page += 1;
                let (outcome_record, counter_unknown) = {
                    let mut progress = self.progress.write().await;
                    progress.set_current_object(Some(format!("{bucket}/{object}")));
                    progress.update_object_progress(
                        *processed_objects,
                        *successful_objects,
                        *failed_objects,
                        *skipped_objects,
                        bytes_processed,
                    );
                    if telemetry_unknown {
                        progress.mark_unknown();
                    }
                    (
                        CheckpointObjectOutcomeRecord {
                            object: key,
                            outcome: checkpoint_outcome,
                            successful: progress.objects_healed,
                            failed: progress.objects_failed,
                            skipped: progress.skipped_objects,
                            bytes: progress.bytes_processed,
                            skipped_new_versions: progress.skipped_new_versions,
                            skipped_ilm_expired: progress.skipped_ilm_expired,
                            counter_unknown: progress.counter_unknown,
                        },
                        progress.counter_unknown,
                    )
                };
                self.record_checkpoint_outcome(checkpoint_manager, outcome_record, canonical)
                    .await?;
                if counter_unknown {
                    resume_manager.mark_counter_unknown().await?;
                }

                if completed_in_page.is_multiple_of(100) {
                    checkpoint_manager.update_position(bucket_index, page_resume_index).await?;
                }
            }

            *current_object_index = global_obj_idx;

            // Persist the checkpoint ledger and page position before exposing
            // the next resume cursor. A crash before cursor publication keeps
            // the page identities available for exact-once replay.
            checkpoint_manager.advance_page(bucket_index, *current_object_index).await?;
            // Check if there are more pages
            if !is_truncated {
                break;
            }
            continuation_token = next_heal_listing_token(bucket, "", next_token, is_truncated)?;
            if continuation_token.is_none() {
                // A truncated page without a continuation token is terminal.
                // Retain its ledger until bucket completion is durable.
                break;
            }
            resume_manager.set_resume_cursor(continuation_token.clone()).await?;
            checkpoint_manager.prune_completed_page().await?;

            // Anti-loop guard: an empty page reported as truncated cannot advance
            // the cursor (there is no last identity to move past), so treat it as a
            // non-advancing listing and abort rather than spin forever.
            if page_is_empty {
                return Err(Error::other(format!(
                    "Erasure set heal listing for bucket {bucket} returned an empty page marked truncated; aborting to avoid an infinite loop"
                )));
            }

            // Anti-loop guard: if the backend keeps reporting truncation but the
            // last version identity did not advance, we would spin forever.
            if page_last.is_some() && page_last == previous_page_last {
                return Err(Error::other(format!(
                    "Erasure set heal listing for bucket {bucket} is not advancing (repeated last version {page_last:?}); aborting to avoid an infinite loop"
                )));
            }
            previous_page_last = page_last;
        }

        Ok(unresolved_delete_recovery)
    }

    /// initialize progress tracking
    async fn initialize_progress(&self, _buckets: &[String], state: &crate::heal::resume::ResumeState) {
        let mut progress = self.progress.write().await;
        let existing_baseline = (
            progress.objects_total_count,
            progress.objects_total_size,
            progress.baseline_generation,
            progress.progress_state,
            progress.baseline_known,
        );
        let baseline_generation_mismatch =
            state.baseline_known && existing_baseline.4 && state.baseline_generation != existing_baseline.2;
        let use_persisted_baseline = state.baseline_known && !baseline_generation_mismatch;
        progress.objects_scanned = state.processed_objects;
        progress.objects_healed = state.successful_objects;
        progress.objects_failed = state.failed_objects;
        progress.skipped_objects = state.skipped_objects;
        progress.skipped_new_versions = state.skipped_new_versions;
        progress.skipped_ilm_expired = state.skipped_ilm_expired;
        progress.bytes_processed = state.processed_bytes;
        progress.counter_unknown = state.counter_unknown;
        if use_persisted_baseline
            || existing_baseline.0 > 0
            || existing_baseline.1 > 0
            || existing_baseline.2.is_some()
            || existing_baseline.4
        {
            progress.objects_total_count = if use_persisted_baseline {
                state.total_objects
            } else {
                existing_baseline.0
            };
            progress.objects_total_size = if use_persisted_baseline {
                state.total_bytes
            } else {
                existing_baseline.1
            };
            progress.baseline_generation = if use_persisted_baseline {
                state.baseline_generation
            } else {
                existing_baseline.2
            };
            progress.baseline_known = use_persisted_baseline
                || existing_baseline.0 > 0
                || existing_baseline.1 > 0
                || existing_baseline.2.is_some()
                || existing_baseline.4;
        }
        progress.progress_state = if use_persisted_baseline
            || existing_baseline.0 > 0
            || existing_baseline.1 > 0
            || existing_baseline.2.is_some()
            || existing_baseline.4
        {
            crate::heal::progress::HealProgressState::Running
        } else {
            crate::heal::progress::HealProgressState::Indeterminate
        };
        if baseline_generation_mismatch || state.counter_unknown {
            progress.mark_unknown();
        }
        progress.ledger_complete = false;
        progress.refresh_progress_percentage();
        progress.start_time = UNIX_EPOCH.checked_add(Duration::from_secs(state.start_time));
        progress.last_update_time = UNIX_EPOCH.checked_add(Duration::from_secs(state.last_update));
        progress.set_current_object(state.current_object.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::{ErasureSetHealer, PageConcurrencyGuard};
    use rustfs_heal_contracts::heal_channel::{HealRequestSource, HealScanMode};
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };

    #[tokio::test]
    async fn dropping_pending_page_heal_releases_concurrency_slot() {
        let in_flight = Arc::new(AtomicUsize::new(0));
        let mut pending_heal = Box::pin({
            let in_flight = in_flight.clone();
            async move {
                let _guard = PageConcurrencyGuard::new(in_flight, metrics::Gauge::noop());
                std::future::pending::<()>().await;
            }
        });

        assert!(futures::poll!(pending_heal.as_mut()).is_pending());
        assert_eq!(in_flight.load(Ordering::SeqCst), 1);

        drop(pending_heal);
        assert_eq!(in_flight.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn heal_page_object_concurrency_uses_default_when_env_is_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, || {
            assert_eq!(
                ErasureSetHealer::heal_page_object_concurrency(),
                rustfs_config::DEFAULT_HEAL_PAGE_OBJECT_CONCURRENCY
            );
        });
    }

    #[test]
    fn heal_page_object_concurrency_respects_env_override() {
        temp_env::with_var(rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("11"), || {
            assert_eq!(ErasureSetHealer::heal_page_object_concurrency(), 11);
        });
    }

    #[test]
    fn effective_heal_page_object_concurrency_disables_parallelism_when_flag_is_off() {
        temp_env::with_var(rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("false"), || {
            temp_env::with_var(rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("11"), || {
                assert_eq!(ErasureSetHealer::effective_heal_page_object_concurrency(), 1);
            });
        });
    }

    #[test]
    fn deep_scan_heal_page_object_concurrency_is_serial() {
        temp_env::with_var(rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("11"), || {
            assert_eq!(
                ErasureSetHealer::effective_heal_page_object_concurrency_for_scan_mode(HealScanMode::Deep),
                1
            );
        });
    }

    #[test]
    fn normal_scan_heal_page_object_concurrency_uses_effective_limit() {
        temp_env::with_var(rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("11"), || {
            assert_eq!(
                ErasureSetHealer::effective_heal_page_object_concurrency_for_scan_mode(HealScanMode::Normal),
                11
            );
        });
    }

    #[test]
    fn auto_heal_page_object_concurrency_is_serial() {
        temp_env::with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("11")),
            ],
            || {
                assert_eq!(
                    ErasureSetHealer::effective_heal_page_object_concurrency_for_source(
                        HealRequestSource::AutoHeal,
                        HealScanMode::Normal,
                        false,
                    ),
                    1
                );
            },
        );
    }

    #[test]
    fn automatic_replacement_uses_a_conservative_default_and_respects_serial_controls() {
        temp_env::with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, None),
            ],
            || {
                assert_eq!(
                    ErasureSetHealer::effective_heal_page_object_concurrency_for_source(
                        HealRequestSource::AutoHeal,
                        HealScanMode::Normal,
                        true,
                    ),
                    2
                );
                assert_eq!(
                    ErasureSetHealer::effective_heal_page_object_concurrency_for_source(
                        HealRequestSource::AutoHeal,
                        HealScanMode::Deep,
                        true,
                    ),
                    1
                );
            },
        );
        temp_env::with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("false")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("8")),
            ],
            || {
                assert_eq!(
                    ErasureSetHealer::effective_heal_page_object_concurrency_for_source(
                        HealRequestSource::AutoHeal,
                        HealScanMode::Normal,
                        true,
                    ),
                    1
                );
            },
        );
    }

    #[test]
    fn automatic_replacement_concurrency_fits_the_semaphore() {
        let maximum = usize::MAX.to_string();
        for (value, expected) in [("0", 1), (maximum.as_str(), tokio::sync::Semaphore::MAX_PERMITS)] {
            temp_env::with_vars(
                [
                    (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                    (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some(value)),
                ],
                || {
                    assert_eq!(
                        ErasureSetHealer::effective_heal_page_object_concurrency_for_source(
                            HealRequestSource::AutoHeal,
                            HealScanMode::Normal,
                            true,
                        ),
                        expected
                    );
                },
            );
        }
    }

    #[test]
    fn non_auto_normal_scan_page_object_concurrency_uses_effective_limit() {
        temp_env::with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("11")),
            ],
            || {
                assert_eq!(
                    ErasureSetHealer::effective_heal_page_object_concurrency_for_source(
                        HealRequestSource::Admin,
                        HealScanMode::Normal,
                        false,
                    ),
                    11
                );
            },
        );
    }

    // Regression guards for backlog#856 / #799 B7: heal-object error
    // classification must not conflate an offline drive (or unmet quorum) with
    // genuine object absence, or transient failures get recorded as "healed" and
    // permanently skipped.
    use super::{Error, HealObjectOutcome};
    use crate::heal::{DiskError, EcstoreError};

    fn classify(err: EcstoreError) -> HealObjectOutcome {
        ErasureSetHealer::classify_heal_object_error(&Error::Storage(err))
    }

    #[test]
    fn disk_not_found_is_transient_not_absent() {
        assert!(matches!(classify(EcstoreError::DiskNotFound), HealObjectOutcome::Transient));
        assert!(matches!(classify(EcstoreError::VolumeNotFound), HealObjectOutcome::Transient));
        assert!(matches!(classify(EcstoreError::FaultyDisk), HealObjectOutcome::Transient));
        assert!(matches!(classify(EcstoreError::FaultyRemoteDisk), HealObjectOutcome::Transient));
    }

    #[test]
    fn quorum_errors_are_transient() {
        assert!(matches!(classify(EcstoreError::ErasureReadQuorum), HealObjectOutcome::Transient));
        assert!(matches!(
            classify(EcstoreError::InsufficientReadQuorum(String::new(), String::new())),
            HealObjectOutcome::Transient
        ));
    }

    #[test]
    fn retryable_lock_failures_are_transient_but_fatal_lock_errors_are_not() {
        use rustfs_lock::LockError;

        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Storage(EcstoreError::Lock(LockError::timeout(
                "bucket/object",
                std::time::Duration::from_secs(5)
            )))),
            HealObjectOutcome::Transient
        ));
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Storage(EcstoreError::Lock(LockError::QuorumNotReached {
                required: 3,
                achieved: 1,
            }))),
            HealObjectOutcome::Transient
        ));
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Storage(EcstoreError::Lock(LockError::already_locked(
                "bucket/object",
                "node-2"
            )))),
            HealObjectOutcome::Transient
        ));
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Storage(EcstoreError::Lock(LockError::InsufficientNodes {
                required: 3,
                available: 1,
            }))),
            HealObjectOutcome::Transient
        ));
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Storage(EcstoreError::Lock(LockError::permission_denied(
                "lock policy"
            )))),
            HealObjectOutcome::Failed
        ));
    }

    #[test]
    fn dangling_delete_grace_is_transient() {
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Disk(DiskError::other(
                "dangling object deletion deferred by heal grace window; retry_after_secs=3599; grace_secs=3600"
            ))),
            HealObjectOutcome::Transient
        ));
    }

    #[test]
    fn genuine_object_absence_is_absent() {
        assert!(matches!(classify(EcstoreError::FileNotFound), HealObjectOutcome::Absent));
        assert!(matches!(classify(EcstoreError::FileVersionNotFound), HealObjectOutcome::Absent));
        assert!(matches!(
            classify(EcstoreError::ObjectNotFound("bucket".into(), "object".into())),
            HealObjectOutcome::Absent
        ));
        assert!(matches!(
            classify(EcstoreError::VersionNotFound("bucket".into(), "object".into(), "vid".into())),
            HealObjectOutcome::Absent
        ));
    }

    #[test]
    fn other_errors_are_failures() {
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Other("boom".into())),
            HealObjectOutcome::Failed
        ));
    }

    // backlog#2900: one classifier for every wrapper. These inputs used to
    // disagree between the erasure-set healer and the task-level predicates.
    #[test]
    fn classify_disk_level_object_absence_as_absent() {
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Disk(DiskError::FileNotFound)),
            HealObjectOutcome::Absent
        ));
        assert!(matches!(
            ErasureSetHealer::classify_heal_object_error(&Error::Disk(DiskError::FileVersionNotFound)),
            HealObjectOutcome::Absent
        ));
    }

    #[test]
    fn classify_wrapped_transient_errors_as_transient() {
        for error in [
            Error::Storage(EcstoreError::RemoteClientUnavailable("rebuilding client".into())),
            Error::Storage(EcstoreError::Timeout),
            Error::Disk(DiskError::DiskNotFound),
            Error::Disk(DiskError::VolumeNotFound),
            Error::Disk(DiskError::ErasureReadQuorum),
            Error::Disk(DiskError::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock))),
            Error::TransientSkip {
                message: "skipped".into(),
            },
            Error::Storage(EcstoreError::Io(std::io::Error::other(
                "heal rename incomplete: 1 of 2 targets committed",
            ))),
        ] {
            assert!(
                matches!(ErasureSetHealer::classify_heal_object_error(&error), HealObjectOutcome::Transient),
                "{error:?}"
            );
        }
    }

    #[test]
    fn classify_partial_not_found_with_lost_quorum_as_transient_not_absent() {
        // One disk answering NotFound while the others time out surfaces as a
        // quorum failure from storage; it is never an absence verdict.
        for error in [
            Error::Storage(EcstoreError::ErasureReadQuorum),
            Error::Storage(EcstoreError::InsufficientReadQuorum("bucket".into(), "object".into())),
            Error::Disk(DiskError::ErasureReadQuorum),
            Error::Disk(DiskError::Timeout),
        ] {
            assert!(
                matches!(ErasureSetHealer::classify_heal_object_error(&error), HealObjectOutcome::Transient),
                "{error:?}"
            );
        }
    }

    #[test]
    fn classify_legacy_peer_display_not_found_as_absent() {
        for message in ["File not found", "File version not found", "Object not found: bucket/object"] {
            assert!(
                matches!(
                    ErasureSetHealer::classify_heal_object_error(&Error::Other(message.into())),
                    HealObjectOutcome::Absent
                ),
                "{message:?}"
            );
        }
        for message in ["file not found", "Disk not found", "Volume not found", "boom"] {
            assert!(
                !matches!(
                    ErasureSetHealer::classify_heal_object_error(&Error::Other(message.into())),
                    HealObjectOutcome::Absent
                ),
                "{message:?}"
            );
        }
    }
}

#[cfg(test)]
mod resume_loop_tests {
    //! Loop-level tests driving the private concurrent resume loop
    //! (`heal_bucket_with_resume`) against a controllable fake `HealStorageAPI`
    //! that emits programmable multi-version pages. These exercise the real loop
    //! logic (cursor seeding, per-version dedup, anti-loop guard, absence
    //! handling) — not merely a mock's own output.
    use super::{
        ErasureSetHealer, NANOS_PER_SECOND, NEW_VERSION_SKIP_GRACE_SECS, should_skip_new_version, target_outcomes_complete,
    };
    use crate::heal::pacing::HealPageRate;
    use crate::heal::progress::HealProgress;
    use crate::heal::resume::{
        CheckpointManager, CheckpointObjectOutcome, CheckpointObjectOutcomeRecord, RESUME_CHECKPOINT_FILE,
        ReplacementTargetIdentity, ResumeDeleteFailure, ResumeManager, ResumeUtils, compose_key,
    };
    use crate::heal::storage::{HealLifecycleExpiryContext, HealListItem, HealObjectInfo, HealStorageAPI};
    use crate::heal::storage_api::status::BucketInfo;
    use crate::heal::{
        BUCKET_META_PREFIX, DiskOption, DiskStore, EcstoreError, Endpoint, HealDiskExt as _, POOL_META_NAME, RUSTFS_META_BUCKET,
        new_disk,
    };
    use crate::{Error, Result};
    use rustfs_heal_contracts::heal_channel::{HealOpts, HealRequestSource};
    use rustfs_madmin::heal_commands::{HealDriveInfo, HealResultItem, Infos};
    use std::collections::{HashMap, HashSet, VecDeque};
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use tempfile::TempDir;
    use tokio::sync::RwLock;
    use tokio_util::sync::CancellationToken;

    mod dangling_grace;

    fn item(name: &str, version: Option<&str>, delete_marker: bool) -> HealListItem {
        HealListItem {
            name: name.to_string(),
            version_id: version.map(str::to_string),
            mod_time_unix_nanos: None,
            lifecycle_object_info: None,
            is_delete_marker: delete_marker,
        }
    }

    fn item_with_mod_time(name: &str, version: Option<&str>, mod_time_secs: u64) -> HealListItem {
        HealListItem {
            name: name.to_string(),
            version_id: version.map(str::to_string),
            mod_time_unix_nanos: Some(i128::from(mod_time_secs).saturating_mul(NANOS_PER_SECOND)),
            lifecycle_object_info: None,
            is_delete_marker: false,
        }
    }

    #[test]
    fn new_version_filter_respects_grace_boundary() {
        let started_at = 1_700_000_000;

        assert!(!should_skip_new_version(None, started_at));
        assert!(!should_skip_new_version(
            Some(i128::from(started_at + NEW_VERSION_SKIP_GRACE_SECS).saturating_mul(NANOS_PER_SECOND)),
            started_at,
        ));
        assert!(should_skip_new_version(
            Some(i128::from(started_at + NEW_VERSION_SKIP_GRACE_SECS + 1).saturating_mul(NANOS_PER_SECOND)),
            started_at,
        ));
    }

    #[test]
    fn target_outcomes_require_each_requested_endpoint_once_and_ok() {
        let result = HealResultItem {
            after: Infos {
                drives: vec![
                    HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "ok".to_string(),
                        ..Default::default()
                    },
                    HealDriveInfo {
                        endpoint: "replacement-b".to_string(),
                        state: "missing".to_string(),
                        ..Default::default()
                    },
                ],
            },
            ..Default::default()
        };

        assert!(target_outcomes_complete(&result, &["replacement-a".to_string()]));
        assert!(!target_outcomes_complete(
            &result,
            &["replacement-a".to_string(), "replacement-b".to_string()]
        ));
        assert!(!target_outcomes_complete(&result, &["replacement-c".to_string()]));

        let duplicate = HealResultItem {
            after: Infos {
                drives: vec![
                    HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "ok".to_string(),
                        ..Default::default()
                    },
                    HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "missing".to_string(),
                        ..Default::default()
                    },
                ],
            },
            ..Default::default()
        };
        assert!(!target_outcomes_complete(&duplicate, &["replacement-a".to_string()]));
    }

    fn replacement_target_ok_result(endpoint: &str, object: &str) -> HealResultItem {
        HealResultItem {
            object: object.to_string(),
            object_size: 1024,
            before: Infos {
                drives: vec![HealDriveInfo {
                    endpoint: endpoint.to_string(),
                    state: "missing".to_string(),
                    ..Default::default()
                }],
            },
            after: Infos {
                drives: vec![HealDriveInfo {
                    endpoint: endpoint.to_string(),
                    state: "ok".to_string(),
                    ..Default::default()
                }],
            },
            ..Default::default()
        }
    }

    #[derive(Clone)]
    struct Page {
        items: Vec<HealListItem>,
        next: Option<String>,
        truncated: bool,
    }

    #[derive(Clone)]
    enum HealOutcome {
        Ok,
        /// The version vanished before heal ran (deleted mid-heal).
        VersionNotFound,
        FileNotFound,
        /// A transient infrastructure condition (offline disk / unmet quorum):
        /// the version must be recorded as skipped and retried on a later pass.
        Transient,
        DanglingGrace(u64),
        StorageError(EcstoreError),
        RpcCancelled(u32),
        Cancelled,
        Timeout,
    }

    #[derive(Clone)]
    enum ReplacementCommitEvidence {
        Confirmed(bool),
        Error(String),
    }

    #[derive(Default)]
    struct FakeStorage {
        admin_disk: Mutex<Option<DiskStore>>,
        bucket_discovery_incomplete: AtomicBool,
        bucket_discovery_error: Mutex<Option<EcstoreError>>,
        bucket_discovery_scopes: Mutex<Vec<Option<crate::heal::storage_api::storage::DiskSetSelector>>>,
        bucket_pages: Mutex<HashMap<String, Page>>,
        /// Fail every source listing, as when too few source drives answer.
        fail_replacement_listing: AtomicBool,
        iam_remnant: AtomicBool,
        iam_probe_error: Mutex<Option<Error>>,
        /// Replacement targets passed to each source listing.
        replacement_listing_targets: Mutex<Vec<Vec<String>>>,
        incarnations: Mutex<HashMap<String, uuid::Uuid>>,
        receipts: Mutex<HashMap<String, Option<crate::heal::outcome::HealObjectDisposition>>>,
        receipt_mismatch: Mutex<Option<&'static str>>,
        format_failure: AtomicBool,
        /// page keyed by the *incoming* continuation token
        pages: Mutex<HashMap<Option<String>, Page>>,
        /// per-`compose_key` heal outcome; default is `Ok`
        outcomes: Mutex<HashMap<String, HealOutcome>>,
        /// successful low-level result per `compose_key`; default has no drive outcomes.
        results: Mutex<HashMap<String, HealResultItem>>,
        /// Target-specific physical readback evidence per `compose_key`; the
        /// fake models a healthy backend unless a test explicitly revokes it.
        replacement_commit_evidence: Mutex<HashMap<String, ReplacementCommitEvidence>>,
        lifecycle_expired: Mutex<HashSet<String>>,
        /// every heal_object call recorded as (name, version_id)
        heal_calls: Mutex<Vec<(String, Option<String>)>>,
        heal_gate: Mutex<Option<Arc<tokio::sync::Semaphore>>>,
        heal_started: tokio::sync::Notify,
        list_include_lifecycle_object_info: Mutex<Vec<bool>>,
        replacement_target_identity_sequences: Mutex<VecDeque<Vec<ReplacementTargetIdentity>>>,
        replacement_targets_unready: AtomicBool,
        pool_metadata_placement: Mutex<Option<ReplacementCommitEvidence>>,
        bucket_metadata_calls: Mutex<Vec<String>>,
        bucket_metadata_failure: AtomicBool,
        fail_listing: AtomicBool,
        fail_listing_buckets: Mutex<HashSet<String>>,
    }

    impl FakeStorage {
        fn set_page(&self, token: Option<&str>, page: Page) {
            self.pages.lock().unwrap().insert(token.map(str::to_string), page);
        }
        fn set_outcome(&self, name: &str, version: Option<&str>, outcome: HealOutcome) {
            self.outcomes.lock().unwrap().insert(compose_key(name, version), outcome);
        }
        fn set_result(&self, name: &str, version: Option<&str>, result: HealResultItem) {
            self.results.lock().unwrap().insert(compose_key(name, version), result);
        }
        fn set_replacement_commit_evidence(&self, name: &str, version: Option<&str>, committed: bool) {
            self.replacement_commit_evidence
                .lock()
                .unwrap()
                .insert(compose_key(name, version), ReplacementCommitEvidence::Confirmed(committed));
        }
        fn set_replacement_commit_evidence_error(&self, name: &str, version: Option<&str>, message: &str) {
            self.replacement_commit_evidence
                .lock()
                .unwrap()
                .insert(compose_key(name, version), ReplacementCommitEvidence::Error(message.to_string()));
        }
        fn set_lifecycle_expired(&self, name: &str, version: Option<&str>) {
            self.lifecycle_expired.lock().unwrap().insert(compose_key(name, version));
        }
        fn calls(&self) -> Vec<(String, Option<String>)> {
            self.heal_calls.lock().unwrap().clone()
        }
        fn list_include_lifecycle_object_info_calls(&self) -> Vec<bool> {
            self.list_include_lifecycle_object_info.lock().unwrap().clone()
        }
        fn fail_listing(&self) {
            self.fail_listing.store(true, Ordering::SeqCst);
        }
        fn fail_bucket_listing(&self, bucket: &str) {
            self.fail_listing_buckets.lock().unwrap().insert(bucket.to_string());
        }
    }

    #[async_trait::async_trait]
    impl HealStorageAPI for FakeStorage {
        async fn get_object_meta(&self, _b: &str, _o: &str) -> Result<Option<HealObjectInfo>> {
            Ok(None)
        }
        async fn ec_decode_rebuild(&self, _b: &str, _o: &str) -> Result<Vec<u8>> {
            Ok(Vec::new())
        }
        async fn get_bucket_info(&self, bucket: &str) -> Result<Option<BucketInfo>> {
            Ok(Some(BucketInfo {
                name: bucket.to_string(),
                ..Default::default()
            }))
        }
        async fn list_buckets_for_admin_heal(
            &self,
            selector: Option<crate::heal::storage_api::storage::DiskSetSelector>,
        ) -> Result<Vec<BucketInfo>> {
            self.bucket_discovery_scopes.lock().expect("discovery scopes").push(selector);
            if self.bucket_discovery_incomplete.load(Ordering::SeqCst) {
                return Err(Error::BucketDiscoveryIncomplete);
            }
            if let Some(error) = self.bucket_discovery_error.lock().expect("discovery failure").clone() {
                return Err(Error::Storage(error));
            }
            self.list_buckets().await
        }

        async fn list_buckets(&self) -> Result<Vec<BucketInfo>> {
            Ok(self
                .bucket_pages
                .lock()
                .expect("bucket pages")
                .keys()
                // Like the real store, never report the system bucket as a user bucket.
                .filter(|name| name.as_str() != RUSTFS_META_BUCKET)
                .map(|name| BucketInfo {
                    name: name.clone(),
                    ..Default::default()
                })
                .collect())
        }
        async fn admit_bucket_incarnation(&self, bucket: &str) -> Result<uuid::Uuid> {
            Ok(*self
                .incarnations
                .lock()
                .expect("incarnations")
                .get(bucket)
                .unwrap_or(&uuid::Uuid::from_u128(42)))
        }
        async fn heal_bucket_at_incarnation(
            &self,
            bucket: &str,
            expected: uuid::Uuid,
            opts: &HealOpts,
        ) -> Result<HealResultItem> {
            self.validate_bucket_incarnation(bucket, Some(expected)).await?;
            self.heal_bucket(bucket, opts).await
        }
        async fn heal_object_at_incarnation(
            &self,
            bucket: &str,
            object: &str,
            version: Option<&str>,
            expected: uuid::Uuid,
            opts: &HealOpts,
        ) -> Result<crate::heal::storage::HealStorageObjectResult> {
            use crate::heal::outcome::{HealObjectDisposition, HealObjectIdentity, HealObjectKind, HealObjectReceipt};
            self.validate_bucket_incarnation(bucket, Some(expected)).await?;
            let (item, error) = self.heal_object(bucket, object, version, opts).await?;
            let disposition = self
                .receipts
                .lock()
                .expect("receipt fixture")
                .get(&compose_key(object, version))
                .cloned()
                .unwrap_or(Some(HealObjectDisposition::Repaired));
            let receipt = if error.is_none() {
                disposition.map(|disposition| HealObjectReceipt {
                    deep_check_observed: false,
                    quorum_selected_data_dir: None,
                    identity: HealObjectIdentity {
                        kind: HealObjectKind::Object,
                        bucket: bucket.to_owned(),
                        object: object.to_owned(),
                        version_id: version.map(str::to_owned),
                        bucket_incarnation_id: Some(expected),
                        pool_index: opts.pool,
                        set_index: opts.set,
                    },
                    disposition,
                })
            } else {
                None
            };
            let mut receipt = receipt;
            if let Some(receipt) = receipt.as_mut() {
                match *self.receipt_mismatch.lock().expect("mismatch") {
                    Some("bucket") => receipt.identity.bucket.push_str("-other"),
                    Some("object") => receipt.identity.object.push_str("-other"),
                    Some("version") => receipt.identity.version_id = Some("other".to_owned()),
                    Some("incarnation") => receipt.identity.bucket_incarnation_id = Some(uuid::Uuid::from_u128(99)),
                    Some("pool") => receipt.identity.pool_index = Some(1),
                    Some("set") => receipt.identity.set_index = Some(1),
                    _ => {}
                }
            }
            Ok(crate::heal::storage::HealStorageObjectResult {
                item,
                error,
                receipt,
                corrupt_index_discarded: false,
            })
        }

        async fn object_exists(&self, _b: &str, _o: &str) -> Result<bool> {
            // Must never be consulted: the resume loop always goes through heal_object.
            panic!("object_exists must not be called by the resume heal loop");
        }
        async fn load_heal_lifecycle_expiry_context(&self, _bucket: &str) -> Result<Option<HealLifecycleExpiryContext>> {
            Ok((!self.lifecycle_expired.lock().unwrap().is_empty()).then(HealLifecycleExpiryContext::test))
        }
        async fn enqueue_heal_lifecycle_expiry(
            &self,
            _context: &HealLifecycleExpiryContext,
            _bucket: &str,
            object: &str,
            version_id: Option<&str>,
            _object_info: Option<&HealObjectInfo>,
        ) -> Result<bool> {
            Ok(self
                .lifecycle_expired
                .lock()
                .unwrap()
                .contains(&compose_key(object, version_id)))
        }
        async fn heal_object(
            &self,
            _bucket: &str,
            object: &str,
            version_id: Option<&str>,
            _opts: &HealOpts,
        ) -> Result<(HealResultItem, Option<Error>)> {
            self.heal_calls
                .lock()
                .unwrap()
                .push((object.to_string(), version_id.map(str::to_string)));
            self.heal_started.notify_one();
            let heal_gate = self.heal_gate.lock().unwrap().clone();
            if let Some(gate) = heal_gate {
                gate.acquire().await.unwrap().forget();
            }
            let key = compose_key(object, version_id);
            let outcome = {
                let mut outcomes = self.outcomes.lock().unwrap();
                let outcome = outcomes.get(&key).cloned().unwrap_or(HealOutcome::Ok);
                if let HealOutcome::RpcCancelled(remaining) = &outcome {
                    outcomes.insert(key.clone(), HealOutcome::RpcCancelled(remaining.saturating_sub(1)));
                }
                outcome
            };
            match outcome {
                HealOutcome::Ok | HealOutcome::RpcCancelled(0) => {
                    Ok((self.results.lock().unwrap().get(&key).cloned().unwrap_or_default(), None))
                }
                HealOutcome::FileNotFound => Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::FileNotFound)))),
                HealOutcome::VersionNotFound => {
                    Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::FileVersionNotFound))))
                }
                HealOutcome::Transient => Ok((HealResultItem::default(), Some(Error::Storage(EcstoreError::DiskNotFound)))),
                HealOutcome::DanglingGrace(retry_not_before) => {
                    Ok((HealResultItem::default(), Some(Error::DanglingDeleteDeferred { retry_not_before })))
                }
                HealOutcome::StorageError(error) => Ok((HealResultItem::default(), Some(Error::Storage(error)))),
                HealOutcome::RpcCancelled(_) => {
                    // Pool aggregation clones the selected error before returning it to heal.
                    let error = EcstoreError::from(tonic::Status::cancelled("injected peer cancellation"));
                    let cloned = error.clone();
                    assert_eq!(cloned, error, "pool error clone must preserve its kind and message");
                    Err(Error::Storage(cloned))
                }
                HealOutcome::Cancelled => Err(Error::TaskCancelled),
                HealOutcome::Timeout => Err(Error::TaskTimeout),
            }
        }
        async fn heal_bucket(&self, _b: &str, _o: &HealOpts) -> Result<HealResultItem> {
            Ok(HealResultItem::default())
        }
        async fn heal_format(&self, _dry: bool) -> Result<(HealResultItem, Option<Error>)> {
            if self.format_failure.load(Ordering::SeqCst) {
                return Err(Error::other("injected format failure"));
            }
            Ok((HealResultItem::default(), None))
        }
        fn replacement_pool_metadata_required(&self, _opts: &HealOpts) -> Result<bool> {
            match self.pool_metadata_placement.lock().unwrap().as_ref() {
                Some(ReplacementCommitEvidence::Confirmed(required)) => Ok(*required),
                Some(ReplacementCommitEvidence::Error(message)) => Err(Error::other(message.clone())),
                None => Ok(true),
            }
        }
        async fn heal_replacement_bucket_metadata(&self, bucket: &str, _opts: &HealOpts, _targets: &[String]) -> Result<()> {
            self.bucket_metadata_calls.lock().unwrap().push(bucket.to_owned());
            if self.bucket_metadata_failure.load(Ordering::SeqCst) {
                return Err(Error::Storage(EcstoreError::PreconditionFailed));
            }
            Ok(())
        }
        async fn heal_replacement_bucket_metadata_at_incarnation(
            &self,
            bucket: &str,
            expected: uuid::Uuid,
            opts: &HealOpts,
            targets: &[String],
        ) -> Result<()> {
            self.validate_bucket_incarnation(bucket, Some(expected)).await?;
            self.heal_replacement_bucket_metadata(bucket, opts, targets).await
        }
        async fn replacement_iam_remnant(&self, _object: &str, opts: &HealOpts, targets: &[String]) -> Result<bool> {
            assert!(!opts.remove);
            assert_eq!(targets, ["replacement-a"]);
            if let Some(error) = self.iam_probe_error.lock().expect("IAM probe fault").take() {
                return Err(error);
            }
            Ok(self.iam_remnant.load(Ordering::SeqCst))
        }
        async fn replacement_targets_have_version(
            &self,
            _bucket: &str,
            object: &str,
            version_id: Option<&str>,
            _opts: &HealOpts,
            _targets: &[String],
        ) -> Result<bool> {
            match self
                .replacement_commit_evidence
                .lock()
                .unwrap()
                .get(&compose_key(object, version_id))
                .cloned()
                .unwrap_or(ReplacementCommitEvidence::Confirmed(true))
            {
                ReplacementCommitEvidence::Confirmed(committed) => Ok(committed),
                ReplacementCommitEvidence::Error(message) => Err(Error::other(message)),
            }
        }
        async fn list_objects_for_heal_page(
            &self,
            bucket: &str,
            _prefix: &str,
            continuation_token: Option<&str>,
            include_lifecycle_object_info: bool,
        ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
            self.list_include_lifecycle_object_info
                .lock()
                .unwrap()
                .push(include_lifecycle_object_info);
            if self.fail_listing.load(Ordering::SeqCst) || self.fail_listing_buckets.lock().unwrap().contains(bucket) {
                return Err(Error::other("injected listing failure"));
            }
            if bucket == RUSTFS_META_BUCKET {
                // System configuration is listed only when a test places it there.
                return Ok(match self.bucket_pages.lock().expect("bucket pages").get(bucket).cloned() {
                    Some(p) if continuation_token.is_none() => (p.items, p.next, p.truncated),
                    _ => (Vec::new(), None, false),
                });
            }
            let key = continuation_token.map(str::to_string);
            let page = self.pages.lock().unwrap().get(&key).cloned().or_else(|| {
                continuation_token
                    .is_none()
                    .then(|| self.bucket_pages.lock().expect("bucket pages").get(bucket).cloned())
                    .flatten()
            });
            match page {
                Some(p) => Ok((p.items, p.next, p.truncated)),
                None => Ok((Vec::new(), None, false)),
            }
        }
        async fn list_versions_for_heal_page_disk_walk(
            &self,
            _: &str,
            bucket: &str,
            prefix: &str,
            token: Option<&str>,
            include: bool,
            _emit_corrupt_entries: bool,
        ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
            self.list_objects_for_heal_page(bucket, prefix, token, include).await
        }
        async fn list_versions_for_replacement_heal_page(
            &self,
            set_disk_id: &str,
            bucket: &str,
            prefix: &str,
            token: Option<&str>,
            replacement_targets: &[String],
        ) -> Result<(Vec<HealListItem>, Option<String>, bool)> {
            self.replacement_listing_targets
                .lock()
                .expect("replacement listing targets")
                .push(replacement_targets.to_vec());
            if self.fail_replacement_listing.load(Ordering::SeqCst) {
                return Err(Error::other("injected source listing below read quorum"));
            }
            self.list_versions_for_heal_page_disk_walk(set_disk_id, bucket, prefix, token, false, false)
                .await
        }
        async fn get_disk_for_resume(&self, _id: &str) -> Result<DiskStore> {
            self.admin_disk
                .lock()
                .expect("admin disk")
                .clone()
                .ok_or_else(|| Error::other("not implemented in tests"))
        }
        async fn replacement_target_identities(&self, _targets: &[String]) -> Result<Vec<ReplacementTargetIdentity>> {
            self.replacement_target_identity_sequences
                .lock()
                .unwrap()
                .pop_front()
                .ok_or_else(|| Error::other("replacement identity sequence exhausted"))
        }

        async fn replacement_targets_ready_for_retry(
            &self,
            _set_disk_id: &str,
            _targets: &[String],
            _expected_identities: &[ReplacementTargetIdentity],
        ) -> Result<bool> {
            Ok(!self.replacement_targets_unready.load(Ordering::SeqCst))
        }
    }

    async fn make_disk(temp: &TempDir) -> DiskStore {
        let disk_path = temp.path().join("test_disk");
        std::fs::create_dir_all(&disk_path).unwrap();
        let endpoint = Endpoint::try_from(disk_path.to_string_lossy().as_ref()).unwrap();
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .unwrap();
        let _ = disk.make_volume(RUSTFS_META_BUCKET).await;
        let _ = disk.make_volume(&format!("{RUSTFS_META_BUCKET}/{BUCKET_META_PREFIX}")).await;
        disk
    }

    struct Env {
        healer: ErasureSetHealer,
        storage: Arc<FakeStorage>,
        resume: ResumeManager,
        checkpoint: CheckpointManager,
        task_id: String,
        _temp: TempDir,
    }

    async fn make_env() -> Env {
        make_env_with_targets(Vec::new()).await
    }

    async fn make_env_with_targets(target_endpoints: Vec<String>) -> Env {
        let temp = TempDir::new().unwrap();
        let disk = make_disk(&temp).await;
        let storage = Arc::new(FakeStorage::default());
        if !target_endpoints.is_empty() {
            storage.bucket_pages.lock().expect("replacement inventory").insert(
                "b".to_string(),
                Page {
                    items: Vec::new(),
                    next: None,
                    truncated: false,
                },
            );
        }
        let task_id = ResumeUtils::generate_task_id();
        let healer = ErasureSetHealer::new(
            storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            disk.clone(),
            HealOpts::default(),
            HealRequestSource::Internal,
        )
        .with_replacement_targets(target_endpoints, None);
        let resume = ResumeManager::new(
            disk.clone(),
            task_id.clone(),
            "erasure_set".to_string(),
            "pool_0_set_0".to_string(),
            vec!["b".to_string()],
        )
        .await
        .unwrap();
        if !healer.target_endpoints.is_empty() {
            resume
                .prepare_replacement_bucket_pass(storage.as_ref(), None)
                .await
                .expect("replacement fixture identity admission");
        }
        let checkpoint = if CheckpointManager::has_checkpoint(&disk, &task_id).await {
            CheckpointManager::load_from_disk(disk, &task_id).await.unwrap()
        } else {
            CheckpointManager::new(disk, task_id.clone()).await.unwrap()
        };
        Env {
            healer,
            storage,
            resume,
            checkpoint,
            task_id,
            _temp: temp,
        }
    }

    /// Drive one bucket heal pass; returns (processed, successful, failed, skipped, result).
    async fn run(env: &Env) -> (u64, u64, u64, u64, Result<()>) {
        let state = env.resume.get_state().await;
        let mut current_object_index = 0usize;
        let mut processed = 0u64;
        let mut successful = 0u64;
        let mut failed = 0u64;
        let mut skipped = 0u64;
        let page_rate = Arc::new(HealPageRate::new(env.healer.pass_page_concurrency_limit(), None));
        let result = env
            .healer
            .heal_bucket_with_resume(
                "b",
                "pool_0_set_0",
                0,
                &mut current_object_index,
                &mut processed,
                &mut successful,
                &mut failed,
                &mut skipped,
                &env.resume,
                &env.checkpoint,
                state.start_time,
                &page_rate,
            )
            .await;
        (processed, successful, failed, skipped, result.map(|_| ()))
    }

    #[tokio::test]
    async fn replacement_bucket_pass_rejects_incomplete_inventory_without_reusing_or_clearing_progress() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        env.resume
            .set_resume_cursor(Some("held-cursor".to_string()))
            .await
            .expect("cursor before discovery failure");
        env.checkpoint
            .add_processed_object("held-key".to_string())
            .await
            .expect("dedup before discovery failure");
        // Model a page whose dedup identities must survive until cursor
        // publication. complete_page deliberately prunes that identity set.
        env.checkpoint
            .advance_page(0, 7)
            .await
            .expect("persist the retained page identities");
        let before = CheckpointManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .expect("durable checkpoint before discovery failure")
            .get_checkpoint()
            .await;
        assert_eq!(before.current_object_index, 7);
        assert!(before.processed_objects.contains("held-key"));
        let state = env.resume.get_state().await;
        env.storage.bucket_discovery_incomplete.store(true, Ordering::SeqCst);
        assert!(matches!(
            env.resume.prepare_replacement_bucket_pass(env.storage.as_ref(), None).await,
            Err(Error::BucketDiscoveryIncomplete)
        ));
        assert_eq!(env.resume.get_state().await, state, "partial discovery must never publish a fresh plan");
        let checkpoint = CheckpointManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .expect("durable checkpoint")
            .get_checkpoint()
            .await;
        assert_eq!(checkpoint.current_object_index, 7);
        assert!(checkpoint.processed_objects.contains("held-key"));
        env.storage.bucket_discovery_incomplete.store(false, Ordering::SeqCst);
        *env.storage.bucket_discovery_error.lock().expect("inject quorum failure") =
            Some(EcstoreError::InsufficientReadQuorum("bucket".to_string(), "inventory".to_string()));
        assert!(matches!(
            env.resume.prepare_replacement_bucket_pass(env.storage.as_ref(), None).await,
            Err(Error::Storage(EcstoreError::InsufficientReadQuorum(..)))
        ));
        assert_eq!(env.resume.get_state().await, state, "quorum failure is not an empty namespace");
        *env.storage.bucket_discovery_error.lock().expect("restore inventory") = None;
        env.resume
            .prepare_replacement_bucket_pass(env.storage.as_ref(), None)
            .await
            .expect("unchanged complete inventory resumes existing pass");
        assert_eq!(env.resume.get_state().await.resume_cursor.as_deref(), Some("held-cursor"));
    }

    #[tokio::test]
    async fn test_empty_bucket_no_panic() {
        let env = make_env().await;
        // no pages configured => empty, non-truncated page
        let (processed, successful, failed, skipped, result) = run(&env).await;
        result.expect("empty bucket must succeed");
        assert_eq!(processed, 0);
        assert_eq!(successful, 0);
        assert_eq!(failed, 0);
        assert_eq!(skipped, 0);
        assert!(env.storage.calls().is_empty());
        assert_eq!(env.resume.resume_cursor().await, None);
    }

    #[tokio::test]
    async fn replacement_targets_use_a_canonical_order() {
        let env = make_env_with_targets(vec![
            "replacement-b".to_string(),
            "replacement-a".to_string(),
            "replacement-b".to_string(),
        ])
        .await;

        assert_eq!(env.healer.target_endpoints.as_ref(), ["replacement-a", "replacement-b"]);
    }

    #[tokio::test]
    async fn replacement_identity_fence_rejects_a_remount_before_page_scan() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let expected_identity = ReplacementTargetIdentity {
            endpoint: "replacement-a".to_string(),
            canonical_path: "/mnt/replacement-a".to_string(),
            physical_device_ids: vec!["device-a".to_string()],
            filesystem_identity: "filesystem-a".to_string(),
        };
        let remounted_identity = ReplacementTargetIdentity {
            physical_device_ids: vec!["device-b".to_string()],
            filesystem_identity: "filesystem-b".to_string(),
            ..expected_identity.clone()
        };
        env.storage
            .replacement_target_identity_sequences
            .lock()
            .unwrap()
            .push_back(vec![remounted_identity]);
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some("generation-a".to_string()))
        .with_replacement_identity_fence(Some(vec![expected_identity]));
        let mut current_object_index = 0;
        let mut processed = 0;
        let mut successful = 0;
        let mut failed = 0;
        let mut skipped = 0;
        let started_at = env.resume.get_state().await.start_time;

        let page_rate = Arc::new(HealPageRate::new(healer.pass_page_concurrency_limit(), None));
        let error = healer
            .heal_bucket_with_resume(
                "b",
                "pool_0_set_0",
                0,
                &mut current_object_index,
                &mut processed,
                &mut successful,
                &mut failed,
                &mut skipped,
                &env.resume,
                &env.checkpoint,
                started_at,
                &page_rate,
            )
            .await
            .expect_err("a remounted target must not begin a new page scan");

        assert!(error.to_string().contains("page scan"));
        assert!(env.storage.calls().is_empty());
    }

    #[tokio::test]
    async fn replacement_generation_never_reuses_another_disk_cursor() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        ResumeManager::new_replacement_intent(
            env.healer.disk.clone(),
            ResumeUtils::generate_task_id(),
            "pool_0_set_0".to_string(),
            vec!["b".to_string()],
            vec!["replacement-a".to_string()],
            vec![crate::heal::resume::ReplacementTargetIdentity {
                endpoint: "replacement-a".to_string(),
                canonical_path: "/mnt/replacement-a".to_string(),
                physical_device_ids: vec!["device-a".to_string()],
                filesystem_identity: "1:2:3".to_string(),
            }],
        )
        .await
        .expect("first replacement intent should persist");

        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some(ResumeUtils::generate_task_id()));

        let error = healer
            .heal_erasure_set(&["b".to_owned()], "pool_0_set_0")
            .await
            .expect_err("a second replacement must not reuse the first replacement cursor");
        assert!(
            !error.to_string().contains("generation-a"),
            "the previous replacement generation must not be selected"
        );
    }

    #[tokio::test]
    async fn object_timeout_aborts_the_bucket_page_immediately() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("timed-out", None, false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_outcome("timed-out", None, HealOutcome::Timeout);

        let (processed, successful, failed, skipped, result) = run(&env).await;

        assert!(matches!(result, Err(Error::TaskTimeout)));
        assert_eq!(processed, 0);
        assert_eq!(successful, 0);
        assert_eq!(failed, 0);
        assert_eq!(skipped, 0);
    }

    #[tokio::test]
    async fn erasure_set_progress_accumulates_healed_object_bytes() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("first", Some("v1"), false), item("second", Some("v2"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_result(
            "first",
            Some("v1"),
            HealResultItem {
                object_size: 1024,
                ..Default::default()
            },
        );
        env.storage.set_result(
            "second",
            Some("v2"),
            HealResultItem {
                object_size: 2048,
                ..Default::default()
            },
        );

        let (processed, successful, failed, skipped, result) = run(&env).await;

        result.expect("page heal should succeed");
        assert_eq!(processed, 2);
        assert_eq!(successful, 2);
        assert_eq!(failed, 0);
        assert_eq!(skipped, 0);
        let progress = env.healer.progress.read().await;
        assert_eq!(progress.objects_scanned, 2);
        assert_eq!(progress.objects_healed, 2);
        assert_eq!(progress.objects_failed, 0);
        assert_eq!(progress.bytes_processed, 3072);
        assert!(matches!(progress.current_object.as_deref(), Some("b/first" | "b/second")));
    }

    #[tokio::test]
    async fn erasure_set_skips_versions_written_after_heal_started() {
        let env = make_env().await;
        let started_at = env.resume.get_state().await.start_time;
        env.storage.set_page(
            None,
            Page {
                items: vec![
                    item_with_mod_time("old", Some("v1"), started_at + NEW_VERSION_SKIP_GRACE_SECS),
                    item_with_mod_time("new", Some("v2"), started_at + NEW_VERSION_SKIP_GRACE_SECS + 1),
                ],
                next: None,
                truncated: false,
            },
        );

        let (processed, successful, failed, skipped, result) = run(&env).await;

        result.expect("page heal should succeed");
        assert_eq!(processed, 2);
        assert_eq!(successful, 1);
        assert_eq!(failed, 0);
        assert_eq!(skipped, 0);
        assert_eq!(env.storage.calls(), vec![("old".to_string(), Some("v1".to_string()))]);
        let progress = env.healer.progress.read().await;
        assert_eq!(progress.skipped_new_versions, 1);
        assert_eq!(progress.objects_scanned, 2);
        assert_eq!(progress.objects_healed, 1);
        assert_eq!(progress.objects_failed, 0);
    }

    #[tokio::test]
    async fn erasure_set_skips_versions_queued_for_lifecycle_expiry() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("expired", Some("v1"), false), item("kept", Some("v2"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_lifecycle_expired("expired", Some("v1"));

        let (processed, successful, failed, skipped, result) = run(&env).await;

        result.expect("page heal should succeed");
        assert_eq!(processed, 2);
        assert_eq!(successful, 1);
        assert_eq!(failed, 0);
        assert_eq!(skipped, 0);
        assert_eq!(env.storage.calls(), vec![("kept".to_string(), Some("v2".to_string()))]);
        assert_eq!(env.storage.list_include_lifecycle_object_info_calls(), vec![true]);
        let progress = env.healer.progress.read().await;
        assert_eq!(progress.skipped_ilm_expired, 1);
        assert_eq!(progress.objects_scanned, 2);
        assert_eq!(progress.objects_healed, 1);
        assert_eq!(progress.objects_failed, 0);
    }

    #[tokio::test]
    async fn bucket_listing_failure_does_not_mark_set_completed() {
        let env = make_env().await;
        env.storage.fail_listing();

        let result = env
            .healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await;

        assert!(result.is_err(), "a bucket listing failure must fail the set heal pass");
        let state = env.resume.get_state().await;
        assert!(!state.completed, "a failed bucket must not mark the set completed");
        assert_eq!(state.retry_count, 1, "the failed bucket must schedule a bounded retry");
        assert!(state.completed_buckets.is_empty(), "the failed bucket must remain resumable");
    }

    #[tokio::test]
    async fn bucket_failure_stops_before_a_later_bucket_checkpoint() {
        let env = make_env().await;
        let task_id = ResumeUtils::generate_task_id();
        let buckets = vec!["a".to_string(), "b".to_string()];
        let resume = ResumeManager::new(
            env.healer.disk.clone(),
            task_id.clone(),
            "erasure_set".to_string(),
            "pool_0_set_0".to_string(),
            buckets.clone(),
        )
        .await
        .unwrap();
        let checkpoint = CheckpointManager::new(env.healer.disk.clone(), task_id.clone())
            .await
            .unwrap();
        env.storage.fail_bucket_listing("a");
        for _ in 0..3 {
            assert!(resume.schedule_retry().await.unwrap());
        }

        env.healer
            .execute_heal_with_resume(&buckets, "pool_0_set_0", &resume, &checkpoint)
            .await
            .expect_err("the first bucket failure must keep the pass incomplete");
        let persisted = checkpoint.get_checkpoint().await;
        assert_eq!(persisted.current_bucket_index, 0);
        assert!(resume.get_state().await.completed_buckets.is_empty());

        let resumed = ResumeManager::load_from_disk(env.healer.disk.clone(), &task_id)
            .await
            .unwrap();
        let checkpoint = CheckpointManager::load_from_disk(env.healer.disk.clone(), &task_id)
            .await
            .unwrap();
        env.healer
            .execute_heal_with_resume(&buckets, "pool_0_set_0", &resumed, &checkpoint)
            .await
            .expect_err("recovery must retry the earlier failed bucket");
        assert!(!resumed.get_state().await.completed);
    }

    #[tokio::test]
    async fn completed_resume_state_is_not_selected_for_a_new_heal() {
        let env = make_env().await;
        env.resume
            .mark_completed()
            .await
            .expect("completed resume state should persist");

        let task_id = env
            .healer
            .get_or_create_task_id("pool_0_set_0")
            .await
            .expect("new heal should allocate a task id");

        assert_ne!(task_id, env.task_id, "a completed resume state must not suppress a new heal");
        assert!(uuid::Uuid::parse_str(&task_id).is_ok(), "new resume task ids must be UUIDs");
    }

    #[tokio::test]
    async fn cleanup_failure_keeps_erasure_set_heal_incomplete() {
        let env = make_env().await;
        let checkpoint_path = format!("{BUCKET_META_PREFIX}/{}_{RESUME_CHECKPOINT_FILE}", env.task_id);
        let _failure = ResumeDeleteFailure::install(checkpoint_path, crate::heal::DiskError::DiskAccessDenied);

        let error = env
            .healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect_err("checkpoint cleanup failure must fail the erasure-set heal");

        assert!(matches!(error, Error::Disk(crate::heal::DiskError::DiskAccessDenied)));
        let state = ResumeManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .expect("completed state must remain discoverable after cleanup failure")
            .get_state()
            .await;
        assert!(state.completed, "successful data heal must be persisted before cleanup is attempted");
    }

    #[tokio::test]
    async fn replacement_completion_keeps_resume_artifacts_until_marker_cleanup() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let replacement_task_id = ResumeUtils::generate_task_id();
        ResumeManager::new_replacement_intent(
            env.healer.disk.clone(),
            replacement_task_id.clone(),
            "pool_0_set_0".to_string(),
            vec!["b".to_string()],
            vec!["replacement-a".to_string()],
            vec![crate::heal::resume::ReplacementTargetIdentity {
                endpoint: "replacement-a".to_string(),
                canonical_path: "/mnt/replacement-a".to_string(),
                physical_device_ids: vec!["device-a".to_string()],
                filesystem_identity: "1:2:3".to_string(),
            }],
        )
        .await
        .expect("replacement intent should persist");
        let checkpoint = CheckpointManager::new(env.healer.disk.clone(), replacement_task_id.clone())
            .await
            .expect("replacement checkpoint should persist");
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some(replacement_task_id.clone()));
        env.storage
            .set_result(POOL_META_NAME, None, replacement_target_ok_result("replacement-a", POOL_META_NAME));

        healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect("replacement data scan should complete");

        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &replacement_task_id)
            .await
            .expect("verified replacement state must remain after data scan")
            .get_state()
            .await;
        assert!(state.completed, "the verified state must record a completed data scan");
        assert_eq!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
        assert!(
            CheckpointManager::has_checkpoint(&env.healer.disk, &replacement_task_id).await,
            "the checkpoint must survive until the caller clears the healing marker"
        );
        assert_eq!(env.storage.calls(), vec![(POOL_META_NAME.to_string(), None)]);
        drop(checkpoint);
    }

    #[tokio::test]
    async fn replacement_cancellation_keeps_its_classification_when_the_namespace_changes() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let replacement_task_id = ResumeUtils::generate_task_id();
        ResumeManager::new_replacement_intent(
            env.healer.disk.clone(),
            replacement_task_id.clone(),
            "pool_0_set_0".to_string(),
            vec!["b".to_string()],
            vec!["replacement-a".to_string()],
            vec![crate::heal::resume::ReplacementTargetIdentity {
                endpoint: "replacement-a".to_string(),
                canonical_path: "/mnt/replacement-a".to_string(),
                physical_device_ids: vec!["device-a".to_string()],
                filesystem_identity: "1:2:3".to_string(),
            }],
        )
        .await
        .expect("replacement intent should persist");
        env.storage.set_page(
            None,
            Page {
                items: vec![item("retry", None, false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_outcome("retry", None, HealOutcome::Transient);
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some(replacement_task_id.clone()));
        let cancel = healer.cancel_token.clone();
        let observe = async {
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let notified = env.storage.heal_started.notified();
                    if !env.storage.calls().is_empty() {
                        break;
                    }
                    notified.await;
                }
            })
            .await
            .expect("the replacement object repair must start");
            // The only bucket is recreated while the operator cancels the pass.
            env.storage
                .incarnations
                .lock()
                .expect("incarnations")
                .insert("b".to_string(), uuid::Uuid::from_u128(7));
            cancel.cancel();
        };

        let buckets = ["b".to_string()];
        let (result, ()) = tokio::join!(healer.heal_erasure_set(&buckets, "pool_0_set_0"), observe);

        assert!(
            matches!(result, Err(Error::TaskCancelled)),
            "a cancelled pass keeps its control classification: {result:?}"
        );
        let manager = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &replacement_task_id)
            .await
            .expect("cancelled replacement intent must remain");
        assert!(
            matches!(
                manager.verify_replacement_bucket_pass(env.storage.as_ref()).await,
                Err(Error::ReplacementNamespaceChanged)
            ),
            "the fixture must have changed the recorded bucket identity"
        );
        assert!(!manager.get_state().await.completed);
    }

    #[tokio::test]
    async fn replacement_pool_metadata_readback_failure_schedules_retry() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let replacement_task_id = ResumeUtils::generate_task_id();
        ResumeManager::new_replacement_intent(
            env.healer.disk.clone(),
            replacement_task_id.clone(),
            "pool_0_set_0".to_string(),
            vec!["b".to_string()],
            vec!["replacement-a".to_string()],
            vec![crate::heal::resume::ReplacementTargetIdentity {
                endpoint: "replacement-a".to_string(),
                canonical_path: "/mnt/replacement-a".to_string(),
                physical_device_ids: vec!["device-a".to_string()],
                filesystem_identity: "1:2:3".to_string(),
            }],
        )
        .await
        .expect("replacement intent should persist");
        env.storage
            .set_result(POOL_META_NAME, None, replacement_target_ok_result("replacement-a", POOL_META_NAME));
        env.storage.set_replacement_commit_evidence(POOL_META_NAME, None, false);
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some(replacement_task_id.clone()));

        env.storage.bucket_metadata_failure.store(true, Ordering::SeqCst);
        assert!(healer.heal_erasure_set(&["b".to_string()], "pool_0_set_0").await.is_err());
        let incomplete = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &replacement_task_id)
            .await
            .expect("failed metadata repair must retain replacement intent")
            .get_state()
            .await;
        assert!(!incomplete.completed);
        assert_ne!(incomplete.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
        assert!(env.storage.calls().is_empty(), "metadata failure must stop completion before pool.bin");
        env.storage.bucket_metadata_failure.store(false, Ordering::SeqCst);

        let error = healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect_err("unconfirmed pool metadata readback must keep the replacement incomplete");

        assert!(error.to_string().contains("Replacement erasure set heal incomplete"));
        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &replacement_task_id)
            .await
            .expect("replacement retry state must remain")
            .get_state()
            .await;
        assert!(!state.completed);
        assert_eq!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Intent);
        assert_eq!(state.retry_count, 1);
        assert_eq!(env.storage.calls(), vec![(POOL_META_NAME.to_string(), None)]);
        assert_eq!(
            *env.storage.bucket_metadata_calls.lock().unwrap(),
            vec!["b", "b"],
            "resuming a completed user scan must retry bucket metadata"
        );
    }

    #[tokio::test]
    async fn replacement_pool_metadata_placement_controls_completion() {
        // Exercise both replacement intents and the admin/directory-backed path.
        for automatic in [false, true] {
            for placement in [Ok(false), Ok(true), Err("placement unavailable")] {
                let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
                *env.storage.pool_metadata_placement.lock().unwrap() = Some(match placement {
                    Ok(required) => ReplacementCommitEvidence::Confirmed(required),
                    Err(message) => ReplacementCommitEvidence::Error(message.to_string()),
                });
                // An absent pool.bin is healthy only when another set owns it.
                env.storage.set_outcome(POOL_META_NAME, None, HealOutcome::FileNotFound);
                let task_id = ResumeUtils::generate_task_id();
                if automatic {
                    ResumeManager::new_replacement_intent(
                        env.healer.disk.clone(),
                        task_id.clone(),
                        "pool_0_set_0".to_string(),
                        vec![],
                        vec!["replacement-a".to_string()],
                        vec![crate::heal::resume::ReplacementTargetIdentity {
                            endpoint: "replacement-a".to_string(),
                            canonical_path: "/mnt/replacement-a".to_string(),
                            physical_device_ids: vec!["device-a".to_string()],
                            filesystem_identity: "1:2:3".to_string(),
                        }],
                    )
                    .await
                    .unwrap();
                }
                let healer = ErasureSetHealer::new(
                    env.storage.clone(),
                    Arc::new(RwLock::new(HealProgress::new())),
                    CancellationToken::new(),
                    env.healer.disk.clone(),
                    HealOpts {
                        recreate: true,
                        pool: Some(0),
                        set: Some(0),
                        ..Default::default()
                    },
                    if automatic {
                        HealRequestSource::AutoHeal
                    } else {
                        HealRequestSource::Admin
                    },
                )
                .with_replacement_targets(vec!["replacement-a".to_string()], automatic.then(|| task_id.clone()));
                let result = if automatic {
                    healer.heal_erasure_set(&[], "pool_0_set_0").await
                } else {
                    healer
                        .execute_heal_with_resume(&[], "pool_0_set_0", &env.resume, &env.checkpoint)
                        .await
                };
                let state = if automatic {
                    ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
                        .await
                        .unwrap()
                        .get_state()
                        .await
                } else {
                    env.resume.get_state().await
                };
                assert_eq!(result.is_ok(), placement == Ok(false));
                assert_eq!(state.completed, placement == Ok(false));
                if automatic {
                    assert_eq!(
                        state.replacement_phase == crate::heal::resume::ReplacementPhase::Verified,
                        placement == Ok(false)
                    );
                }
                match placement {
                    Ok(true) => {
                        assert_eq!(env.storage.calls(), vec![(POOL_META_NAME.to_string(), None)]);
                        assert_eq!(state.retry_count, 1);
                    }
                    Ok(false) => assert!(env.storage.calls().is_empty()),
                    Err(message) => {
                        assert!(result.unwrap_err().to_string().contains(message));
                        assert!(env.storage.calls().is_empty());
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn admin_recreate_target_heals_pool_metadata_before_completion() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts {
                recreate: true,
                pool: Some(0),
                set: Some(0),
                ..Default::default()
            },
            HealRequestSource::Admin,
        )
        .with_pool_metadata_targets(vec!["replacement-a".to_string()]);
        env.storage
            .set_result(POOL_META_NAME, None, replacement_target_ok_result("replacement-a", POOL_META_NAME));

        healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect("admin recreate should heal and verify pool metadata");

        assert!(env.resume.get_state().await.completed);
        assert_eq!(env.storage.calls(), vec![(POOL_META_NAME.to_string(), None)]);
    }

    #[tokio::test]
    async fn admin_recreate_pool_metadata_readback_failure_keeps_resume_state() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts {
                recreate: true,
                pool: Some(0),
                set: Some(0),
                ..Default::default()
            },
            HealRequestSource::Admin,
        )
        .with_pool_metadata_targets(vec!["replacement-a".to_string()]);
        env.storage
            .set_result(POOL_META_NAME, None, replacement_target_ok_result("replacement-a", POOL_META_NAME));
        env.storage.set_replacement_commit_evidence(POOL_META_NAME, None, false);

        let error = healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect_err("unconfirmed admin recreate pool metadata must keep the set incomplete");

        assert!(error.to_string().contains("Erasure set heal incomplete"));
        let state = env.resume.get_state().await;
        assert!(!state.completed);
        assert_eq!(state.retry_count, 1);
        assert_eq!(env.storage.calls(), vec![(POOL_META_NAME.to_string(), None)]);
    }

    const IAM_FORMAT: &str = "config/iam/format.json";
    const SERVER_CONFIG: &str = "config/config.json";

    /// An automatic replacement healer whose bucket pass is empty and whose
    /// system bucket lists the given configuration objects.
    async fn system_config_replacement(objects: &[&str]) -> (Env, ErasureSetHealer, String) {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let task_id = ResumeUtils::generate_task_id();
        ResumeManager::new_replacement_intent(
            env.healer.disk.clone(),
            task_id.clone(),
            "pool_0_set_0".to_string(),
            vec!["b".to_string()],
            vec!["replacement-a".to_string()],
            vec![crate::heal::resume::ReplacementTargetIdentity {
                endpoint: "replacement-a".to_string(),
                canonical_path: "/mnt/replacement-a".to_string(),
                physical_device_ids: vec!["device-a".to_string()],
                filesystem_identity: "1:2:3".to_string(),
            }],
        )
        .await
        .expect("replacement intent should persist");
        env.storage
            .set_result(POOL_META_NAME, None, replacement_target_ok_result("replacement-a", POOL_META_NAME));
        for object in objects {
            env.storage
                .set_result(object, None, replacement_target_ok_result("replacement-a", object));
        }
        env.storage.bucket_pages.lock().expect("system bucket listing").insert(
            RUSTFS_META_BUCKET.to_string(),
            Page {
                items: objects.iter().map(|object| item(object, None, false)).collect(),
                next: None,
                truncated: false,
            },
        );
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some(task_id.clone()));
        (env, healer, task_id)
    }

    #[tokio::test]
    async fn replacement_system_config_omits_only_proven_iam_remnants() {
        let stale = [
            "config/iam/users/alice/identity.json",
            "config/iam/policydb/users/alice.json",
            "config/iam/policies/read/policy.json",
        ];
        let (env, mut healer, task_id) = system_config_replacement(&[stale[0], stale[1], stale[2], IAM_FORMAT]).await;
        healer.heal_opts.remove = true;
        env.storage.iam_remnant.store(true, Ordering::SeqCst);
        for key in stale {
            env.storage
                .set_outcome(key, None, HealOutcome::StorageError(EcstoreError::ErasureReadQuorum));
        }
        healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect("an isolated IAM copy does not block format repair");
        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
            .await
            .expect("retained intent")
            .get_state()
            .await;
        assert_eq!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
        assert_eq!(state.retry_count, 0);
        assert_eq!(env.storage.calls().last(), Some(&(IAM_FORMAT.to_string(), None)));
        assert_eq!(
            healer.progress.read().await.objects_healed,
            2,
            "only pool.bin and format.json were healed"
        );
    }

    #[tokio::test]
    async fn replacement_system_config_probe_preserves_cancellation_and_timeout() {
        let identity = "config/iam/users/alice/identity.json";
        for stop in [Error::TaskCancelled, Error::TaskTimeout] {
            let (env, healer, _) = system_config_replacement(&[identity, IAM_FORMAT]).await;
            env.storage
                .set_outcome(identity, None, HealOutcome::StorageError(EcstoreError::ErasureReadQuorum));
            let expected = std::mem::discriminant(&stop);
            *env.storage.iam_probe_error.lock().expect("IAM probe fault") = Some(stop);
            let error = healer
                .heal_erasure_set(&["b".to_owned()], "pool_0_set_0")
                .await
                .expect_err("probe interrupted");
            assert_eq!(std::mem::discriminant(&error), expected);
            assert_eq!(env.storage.calls().last(), Some(&(identity.to_owned(), None)));
        }
    }

    #[tokio::test]
    async fn replacement_system_config_preserves_unproven_quorum_failures() {
        let identity = "config/iam/users/alice/identity.json";
        for (key, evidence, error) in [
            (identity, false, EcstoreError::ErasureReadQuorum),
            (identity, true, EcstoreError::DiskNotFound),
            (IAM_FORMAT, true, EcstoreError::ErasureReadQuorum),
            (SERVER_CONFIG, true, EcstoreError::ErasureReadQuorum),
        ] {
            let (env, healer, task_id) = system_config_replacement(&[key]).await;
            env.storage.iam_remnant.store(evidence, Ordering::SeqCst);
            env.storage.set_outcome(key, None, HealOutcome::StorageError(error));
            healer
                .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
                .await
                .expect_err("ambiguous failures must be retried");
            let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
                .await
                .expect("retained intent")
                .get_state()
                .await;
            assert_eq!(state.retry_count, 1);
            assert!(!state.completed);
        }
    }

    #[tokio::test]
    async fn replacement_system_config_probe_failure_preserves_pass_and_retry_budget() {
        let identity = "config/iam/users/alice/identity.json";
        for unready in [true, false] {
            let (env, healer, task_id) = system_config_replacement(&[identity, IAM_FORMAT]).await;
            env.storage
                .set_outcome(identity, None, HealOutcome::StorageError(EcstoreError::ErasureReadQuorum));
            *env.storage.iam_probe_error.lock().expect("IAM probe fault") = Some(Error::Storage(EcstoreError::DiskNotFound));
            env.storage.replacement_targets_unready.store(unready, Ordering::SeqCst);
            let error = healer
                .heal_erasure_set(&["b".to_owned()], "pool_0_set_0")
                .await
                .expect_err("unproven IAM metadata must retry");
            assert_eq!(
                env.storage.calls().last(),
                Some(&(IAM_FORMAT.to_owned(), None)),
                "finish the remaining configuration repairs"
            );
            assert_eq!(matches!(error, Error::ReplacementTargetNotReady(_)), unready);
            let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
                .await
                .expect("retained replacement")
                .get_state()
                .await;
            assert_eq!(state.replacement_retry_waiting_for_target, unready);
            assert_eq!(state.retry_count, u32::from(!unready));
            assert!(!state.completed);
            let checkpoint = CheckpointManager::load_from_disk(env.healer.disk.clone(), &task_id)
                .await
                .expect("rewound checkpoint");
            assert!(checkpoint.get_checkpoint().await.skipped_objects.is_empty());
        }
    }

    #[tokio::test]
    async fn replacement_heals_system_configuration_before_completion() {
        let (env, healer, task_id) = system_config_replacement(&[IAM_FORMAT, SERVER_CONFIG]).await;

        healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect("replacement should rebuild and verify system configuration");

        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
            .await
            .expect("verified replacement keeps its marker")
            .get_state()
            .await;
        assert_eq!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
        assert_eq!(
            env.storage.calls(),
            vec![
                (POOL_META_NAME.to_string(), None),
                (IAM_FORMAT.to_string(), None),
                (SERVER_CONFIG.to_string(), None),
            ]
        );
    }

    #[tokio::test]
    async fn replacement_system_configuration_readback_failure_schedules_retry() {
        let (env, healer, task_id) = system_config_replacement(&[IAM_FORMAT]).await;
        env.storage.set_replacement_commit_evidence(IAM_FORMAT, None, false);

        let error = healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect_err("an unconfirmed configuration object must keep the replacement incomplete");

        assert!(error.to_string().contains("Replacement erasure set heal incomplete"));
        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
            .await
            .expect("replacement retry state must remain")
            .get_state()
            .await;
        assert!(!state.completed);
        assert_ne!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
        assert_eq!(state.retry_count, 1);
    }

    #[tokio::test]
    async fn replacement_system_configuration_failure_keeps_replacement_incomplete() {
        let (env, healer, task_id) = system_config_replacement(&[IAM_FORMAT]).await;
        env.storage.set_outcome(IAM_FORMAT, None, HealOutcome::Transient);

        healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect_err("a configuration object below quorum must not complete the replacement");

        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
            .await
            .expect("replacement retry state must remain")
            .get_state()
            .await;
        assert!(!state.completed);
        assert_ne!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
    }

    #[tokio::test]
    async fn replacement_system_configuration_incomplete_listing_schedules_retry() {
        let (env, healer, task_id) = system_config_replacement(&[IAM_FORMAT]).await;
        env.storage.fail_replacement_listing.store(true, Ordering::SeqCst);

        let error = healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect_err("a configuration listing the sources cannot complete must keep the replacement incomplete");

        assert!(error.to_string().contains("Replacement erasure set heal incomplete"));
        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
            .await
            .expect("replacement retry state must remain")
            .get_state()
            .await;
        assert!(!state.completed);
        assert_ne!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
        assert_eq!(state.retry_count, 1);
        assert_eq!(env.storage.calls(), vec![(POOL_META_NAME.to_string(), None)]);
    }

    #[tokio::test]
    async fn replacement_without_system_configuration_completes() {
        let (env, healer, task_id) = system_config_replacement(&[]).await;

        healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect("a complete listing with no configuration has nothing to rebuild");

        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
            .await
            .expect("verified replacement keeps its marker")
            .get_state()
            .await;
        assert_eq!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
        assert_eq!(env.storage.calls(), vec![(POOL_META_NAME.to_string(), None)]);
        assert_eq!(
            *env.storage
                .replacement_listing_targets
                .lock()
                .expect("replacement listing targets"),
            vec![vec!["replacement-a".to_string()]],
            "the source listing must leave the replacement target out"
        );
    }

    #[tokio::test]
    async fn replacement_ignores_system_configuration_deleted_since_listing() {
        let (env, healer, task_id) = system_config_replacement(&[IAM_FORMAT, SERVER_CONFIG]).await;
        env.storage.set_outcome(SERVER_CONFIG, None, HealOutcome::FileNotFound);

        healer
            .heal_erasure_set(&["b".to_string()], "pool_0_set_0")
            .await
            .expect("an object deleted since the listing has nothing left to rebuild");

        let state = ResumeManager::load_replacement_intent(env.healer.disk.clone(), &task_id)
            .await
            .expect("verified replacement keeps its marker")
            .get_state()
            .await;
        assert_eq!(state.replacement_phase, crate::heal::resume::ReplacementPhase::Verified);
    }

    #[tokio::test]
    async fn ordinary_heal_does_not_walk_system_configuration() {
        let env = make_env().await;
        env.storage.bucket_pages.lock().expect("system bucket listing").insert(
            RUSTFS_META_BUCKET.to_string(),
            Page {
                items: vec![item(IAM_FORMAT, None, false)],
                next: None,
                truncated: false,
            },
        );

        env.healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect("an ordinary heal pass completes");

        assert!(env.storage.calls().is_empty());
    }

    #[tokio::test]
    async fn retry_exhaustion_keeps_resume_artifacts_for_recovery() {
        let env = make_env().await;
        for _ in 0..3 {
            assert!(env.resume.schedule_retry().await.expect("retry state should persist"));
            env.checkpoint
                .reset_for_retry()
                .await
                .expect("checkpoint reset should persist");
        }
        env.storage.fail_listing();

        env.healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect_err("exhausted retry state must report the incomplete heal");

        assert!(
            ResumeManager::has_resume_state(&env.healer.disk, &env.task_id).await,
            "retry exhaustion must not delete the resumable state while a marker may remain"
        );
        assert!(
            CheckpointManager::has_checkpoint(&env.healer.disk, &env.task_id).await,
            "retry exhaustion must retain the checkpoint with the resumable state"
        );
    }

    #[tokio::test]
    async fn retry_resume_repairs_checkpoint_after_crash_between_resets() {
        let env = make_env().await;
        env.resume
            .update_progress(3, 1, 1, 1)
            .await
            .expect("dirty resume progress should persist");
        env.resume
            .complete_bucket("b")
            .await
            .expect("dirty completed bucket should persist");
        env.resume
            .set_resume_cursor(Some("stale-cursor".to_string()))
            .await
            .expect("dirty resume cursor should persist");
        env.checkpoint
            .add_skipped_object(compose_key("stale-object", None))
            .await
            .expect("dirty checkpoint object should be recorded");
        env.checkpoint
            .update_position(4, 9)
            .await
            .expect("dirty checkpoint position should persist");

        assert!(
            env.resume.schedule_retry().await.expect("resume retry reset should persist"),
            "retry budget should remain"
        );

        let (_, checkpoint) = env
            .healer
            .initialize_ordinary_resume_state(&env.task_id, "pool_0_set_0", &["b".to_string()])
            .await
            .expect("resume initialization should repair a stale checkpoint");
        let checkpoint = checkpoint.get_checkpoint().await;

        assert_eq!(checkpoint.current_bucket_index, 0);
        assert_eq!(checkpoint.current_object_index, 0);
        assert!(checkpoint.processed_objects.is_empty());
        assert!(checkpoint.failed_objects.is_empty());
        assert!(checkpoint.skipped_objects.is_empty());
    }

    #[tokio::test]
    async fn test_resume_across_page_boundary_no_drop_no_double() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("a", None, false), item("b", None, false)],
                next: Some("t1".to_string()),
                truncated: true,
            },
        );
        env.storage.set_page(
            Some("t1"),
            Page {
                items: vec![item("c", None, false), item("d", None, false)],
                next: None,
                truncated: false,
            },
        );

        let (processed, successful, failed, _skipped, result) = run(&env).await;
        result.expect("two-page heal must succeed");
        assert_eq!(processed, 4);
        assert_eq!(successful, 4);
        assert_eq!(failed, 0);

        let mut names: Vec<String> = env.storage.calls().into_iter().map(|(n, _)| n).collect();
        names.sort();
        assert_eq!(names, vec!["a", "b", "c", "d"], "every object exactly once, none dropped/doubled");
        // Keep the final page cursor until the outer loop durably completes the
        // bucket, so a crash can replay only this page against its identities.
        assert_eq!(env.resume.resume_cursor().await, Some("t1".to_string()));
    }

    #[tokio::test]
    async fn persisted_failure_waits_for_the_bounded_retry_after_page_replay() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );
        env.checkpoint
            .record_object_outcome(CheckpointObjectOutcomeRecord {
                object: compose_key("object", Some("v1")),
                outcome: CheckpointObjectOutcome::Failed,
                successful: 0,
                failed: 1,
                skipped: 0,
                bytes: 0,
                skipped_new_versions: 0,
                skipped_ilm_expired: 0,
                counter_unknown: false,
            })
            .await
            .unwrap();
        env.checkpoint.advance_page(0, 1).await.unwrap();

        let resumed = ResumeManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();
        let checkpoint = CheckpointManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();

        env.healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &resumed, &checkpoint)
            .await
            .expect_err("the persisted failure must schedule a bounded retry");
        assert!(
            env.storage.calls().is_empty(),
            "the failed identity must not be repeated in the same pass"
        );

        env.healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &resumed, &checkpoint)
            .await
            .expect("the bounded retry must heal the object");
        assert_eq!(env.storage.calls(), vec![("object".to_string(), Some("v1".to_string()))]);
        let state = resumed.get_state().await;
        assert_eq!(state.successful_objects, 1);
        assert_eq!(state.failed_objects, 0);
    }

    #[tokio::test]
    async fn final_page_crash_replays_only_the_retained_page_identities() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("first", Some("v1"), false)],
                next: Some("final-page".to_string()),
                truncated: true,
            },
        );
        env.storage.set_page(
            Some("final-page"),
            Page {
                items: vec![item("last", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );

        let (processed, successful, failed, skipped, result) = run(&env).await;
        result.expect("the bucket pass must finish before the simulated crash");
        assert_eq!((processed, successful, failed, skipped), (2, 2, 0, 0));

        let resumed = ResumeManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();
        let checkpoint = CheckpointManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();
        env.healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &resumed, &checkpoint)
            .await
            .expect("the retained final-page ledger must make recovery exact");

        assert_eq!(
            env.storage.calls(),
            vec![
                ("first".to_string(), Some("v1".to_string())),
                ("last".to_string(), Some("v1".to_string()))
            ]
        );
        let state = resumed.get_state().await;
        assert_eq!(state.successful_objects, 2);
        assert_eq!(state.processed_objects, 2);
    }

    #[tokio::test]
    async fn truncated_page_without_token_retains_its_replay_ledger() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("v1"), false)],
                next: None,
                truncated: true,
            },
        );

        let (processed, successful, failed, skipped, result) = run(&env).await;
        result.expect("the tokenless truncated page is a terminal page");
        assert_eq!((processed, successful, failed, skipped), (1, 1, 0, 0));

        let resumed = ResumeManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();
        let checkpoint = CheckpointManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();
        env.healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &resumed, &checkpoint)
            .await
            .expect("terminal-page recovery must not replay a durable identity");

        assert_eq!(env.storage.calls(), vec![("object".to_string(), Some("v1".to_string()))]);
        let state = resumed.get_state().await;
        assert_eq!(state.successful_objects, 1);
        assert_eq!(state.processed_objects, 1);
    }

    #[tokio::test]
    async fn completed_bucket_reconciles_its_final_page_checkpoint_after_crash() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );

        let (_, _, _, _, result) = run(&env).await;
        result.expect("the bucket pass must finish before the simulated crash");
        env.resume.complete_bucket("b").await.unwrap();

        let resumed = ResumeManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();
        let checkpoint = CheckpointManager::load_from_disk(env.healer.disk.clone(), &env.task_id)
            .await
            .unwrap();
        env.healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &resumed, &checkpoint)
            .await
            .expect("recovery must finish the checkpoint transition without replaying the bucket");

        assert_eq!(env.storage.calls(), vec![("object".to_string(), Some("v1".to_string()))]);
        let checkpoint = checkpoint.get_checkpoint().await;
        assert_eq!(checkpoint.current_bucket_index, 1);
        assert!(checkpoint.processed_objects.is_empty());
    }

    #[tokio::test]
    async fn test_object_with_versions_spanning_pages_advances() {
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("obj", Some("v1"), false)],
                next: Some("t1".to_string()),
                truncated: true,
            },
        );
        env.storage.set_page(
            Some("t1"),
            Page {
                items: vec![item("obj", Some("v2"), false)],
                next: None,
                truncated: false,
            },
        );

        let (processed, _s, failed, _sk, result) = run(&env).await;
        result.expect("object whose versions span pages must heal fully");
        assert_eq!(processed, 2);
        assert_eq!(failed, 0);
        let calls = env.storage.calls();
        assert!(calls.contains(&("obj".to_string(), Some("v1".to_string()))));
        assert!(calls.contains(&("obj".to_string(), Some("v2".to_string()))));
    }

    #[tokio::test]
    async fn test_non_advancing_cursor_aborts() {
        let env = make_env().await;
        // Both pages end on the same (name, version) even though the raw token
        // advances (t1 -> t2): identity comparison must detect the stall.
        env.storage.set_page(
            None,
            Page {
                items: vec![item("a", None, false)],
                next: Some("t1".to_string()),
                truncated: true,
            },
        );
        env.storage.set_page(
            Some("t1"),
            Page {
                items: vec![item("a", None, false)],
                next: Some("t2".to_string()),
                truncated: true,
            },
        );

        let (_p, _s, _f, _sk, result) = run(&env).await;
        let err = result.expect_err("a non-advancing cursor must abort the loop");
        assert!(err.to_string().contains("not advancing"), "unexpected error: {err}");
    }

    #[tokio::test]
    async fn test_concurrent_page_dedup_exact_once() {
        let env = make_env().await;
        let items: Vec<HealListItem> = (0..50).map(|i| item(&format!("obj-{i}"), Some("v"), false)).collect();
        env.storage.set_page(
            None,
            Page {
                items,
                next: None,
                truncated: false,
            },
        );

        let (processed, successful, failed, _sk, result) = run(&env).await;
        result.expect("concurrent page must succeed");
        assert_eq!(processed, 50);
        assert_eq!(successful, 50);
        assert_eq!(failed, 0);
        let calls = env.storage.calls();
        assert_eq!(calls.len(), 50, "each version healed exactly once under concurrency");
        let unique: std::collections::HashSet<_> = calls.into_iter().collect();
        assert_eq!(unique.len(), 50, "no version healed twice");
    }

    #[tokio::test]
    async fn auto_replacement_runs_two_object_repairs_within_the_configured_limit() {
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("2")),
            ],
            async {
                let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
                env.healer.source = HealRequestSource::AutoHeal;
                env.healer = env
                    .healer
                    .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()));
                let gate = Arc::new(tokio::sync::Semaphore::new(0));
                *env.storage.heal_gate.lock().unwrap() = Some(gate.clone());
                let objects = ["a", "b", "c"];
                for name in objects {
                    env.storage
                        .set_result(name, None, replacement_target_ok_result("replacement-a", name));
                }
                env.storage.set_page(
                    None,
                    Page {
                        items: objects.into_iter().map(|name| item(name, None, false)).collect(),
                        next: None,
                        truncated: false,
                    },
                );

                let observe = async {
                    let two_started = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                        loop {
                            let notified = env.storage.heal_started.notified();
                            if env.storage.calls().len() >= 2 {
                                break;
                            }
                            notified.await;
                        }
                    })
                    .await
                    .is_ok();
                    let started = env.storage.calls().len();
                    let current_item = env.resume.get_state().await.current_object;
                    gate.add_permits(objects.len());
                    assert_eq!(current_item.as_deref(), Some("a"), "diagnostic position samples the page once");
                    assert!(two_started, "automatic replacement should start two repairs before either finishes");
                    assert_eq!(started, 2, "configured concurrency must bound in-flight repairs");
                };
                let ((processed, successful, failed, skipped, result), ()) = tokio::join!(run(&env), observe);
                result.expect("all replacement objects must be verified");
                assert_eq!((processed, successful, failed, skipped), (3, 3, 0, 0));
                assert_eq!(env.storage.calls().len(), 3);
            },
        )
        .await;
    }

    #[tokio::test]
    async fn auto_replacement_without_object_locks_stays_serial() {
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("2")),
            ],
            async {
                let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
                env.healer.source = HealRequestSource::AutoHeal;
                env.healer.heal_opts.no_lock = true;
                env.healer = env
                    .healer
                    .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()));
                let gate = Arc::new(tokio::sync::Semaphore::new(0));
                *env.storage.heal_gate.lock().unwrap() = Some(gate.clone());
                for version in ["v1", "v2"] {
                    env.storage
                        .set_result("object", Some(version), replacement_target_ok_result("replacement-a", "object"));
                }
                env.storage.set_page(
                    None,
                    Page {
                        items: vec![item("object", Some("v1"), false), item("object", Some("v2"), false)],
                        next: None,
                        truncated: false,
                    },
                );
                let observe = async {
                    let first_started = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        loop {
                            let notified = env.storage.heal_started.notified();
                            if !env.storage.calls().is_empty() {
                                break;
                            }
                            notified.await;
                        }
                    })
                    .await
                    .is_ok();
                    let two_started = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                        loop {
                            let notified = env.storage.heal_started.notified();
                            if env.storage.calls().len() >= 2 {
                                break;
                            }
                            notified.await;
                        }
                    })
                    .await
                    .is_ok();
                    gate.add_permits(2);
                    assert!(first_started, "the first object repair must start");
                    assert!(!two_started, "unlocked object repairs must not overlap");
                };
                let ((processed, successful, failed, skipped, result), ()) = tokio::join!(run(&env), observe);
                result.expect("the serial replacement must finish");
                assert_eq!((processed, successful, failed, skipped), (2, 2, 0, 0));
            },
        )
        .await;
    }

    #[tokio::test]
    async fn auto_replacement_retries_a_transient_object_before_rewinding_the_scan() {
        let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        env.healer.source = HealRequestSource::AutoHeal;
        env.healer = env
            .healer
            .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()));
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("version"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage
            .set_outcome("object", Some("version"), HealOutcome::RpcCancelled(1));
        env.storage
            .set_result("object", Some("version"), replacement_target_ok_result("replacement-a", "object"));

        let (processed, successful, failed, skipped, result) = run(&env).await;
        result.expect("the transient repair should succeed during the current pass");
        assert_eq!((processed, successful, failed, skipped), (1, 1, 0, 0));
        assert_eq!(env.storage.calls().len(), 2);
    }

    #[tokio::test]
    async fn auto_replacement_releases_capacity_during_a_bounded_retry() {
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("1")),
            ],
            async {
                let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
                env.healer.source = HealRequestSource::AutoHeal;
                env.healer = env
                    .healer
                    .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()));
                env.storage.set_page(
                    None,
                    Page {
                        items: vec![item("retry", None, false), item("ready", None, false)],
                        next: None,
                        truncated: false,
                    },
                );
                env.storage.set_outcome("retry", None, HealOutcome::Transient);
                env.storage
                    .set_result("ready", None, replacement_target_ok_result("replacement-a", "ready"));

                let (processed, successful, failed, skipped, result) = run(&env).await;
                result.expect("a failed object is retained as a transient skip");
                assert_eq!((processed, successful, failed, skipped), (2, 1, 0, 1));
                let calls = env.storage.calls();
                let retries: Vec<_> = calls.iter().enumerate().filter(|(_, call)| call.0 == "retry").collect();
                let ready = calls.iter().position(|call| call.0 == "ready").expect("ready object ran");
                assert_eq!(retries.len(), 3, "only two retries are allowed");
                assert!(ready < retries[1].0, "the backoff must release the only page permit");
            },
        )
        .await;
    }

    #[tokio::test]
    async fn auto_replacement_cancellation_interrupts_object_retry() {
        let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        env.healer.source = HealRequestSource::AutoHeal;
        env.healer = env
            .healer
            .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()));
        env.storage.set_page(
            None,
            Page {
                items: vec![item("retry", None, false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_outcome("retry", None, HealOutcome::Transient);
        let cancel = env.healer.cancel_token.clone();
        let observe = async {
            let started = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let notified = env.storage.heal_started.notified();
                    if !env.storage.calls().is_empty() {
                        break;
                    }
                    notified.await;
                }
            })
            .await;
            cancel.cancel();
            started.expect("replacement object retry must start");
        };

        let ((_, successful, _, _, result), ()) = tokio::join!(run(&env), observe);
        assert!(matches!(result, Err(Error::TaskCancelled)));
        assert_eq!(successful, 0);
        assert_eq!(env.storage.calls().len(), 1);
        assert!(env.checkpoint.get_checkpoint().await.processed_objects.is_empty());
    }

    #[tokio::test]
    async fn auto_replacement_cancel_retains_workers_until_inflight_repairs_settle() {
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_HEAL_PAGE_PARALLEL_ENABLE, Some("true")),
                (rustfs_config::ENV_HEAL_PAGE_OBJECT_CONCURRENCY, Some("2")),
            ],
            async {
                let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
                env.healer.source = HealRequestSource::AutoHeal;
                let execution = crate::heal::storage::ReplacementExecution::for_test(Vec::new(), Vec::new());
                env.healer = env
                    .healer
                    .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()))
                    .with_replacement_execution(Some(execution.clone()));
                let gate = Arc::new(tokio::sync::Semaphore::new(0));
                *env.storage.heal_gate.lock().unwrap() = Some(gate.clone());
                for name in ["a", "b", "c"] {
                    env.storage
                        .set_result(name, None, replacement_target_ok_result("replacement-a", name));
                }
                env.storage.set_page(
                    None,
                    Page {
                        items: ["a", "b", "c"].into_iter().map(|name| item(name, None, false)).collect(),
                        next: None,
                        truncated: false,
                    },
                );
                let cancel = env.healer.cancel_token.clone();
                let observe = async {
                    tokio::time::timeout(std::time::Duration::from_secs(5), async {
                        loop {
                            let notified = env.storage.heal_started.notified();
                            if env.storage.calls().len() >= 2 {
                                break;
                            }
                            notified.await;
                        }
                    })
                    .await
                    .expect("two repairs must start");
                    cancel.cancel();
                };

                let ((_, successful, _, _, result), ()) = tokio::join!(run(&env), observe);
                assert!(matches!(result, Err(Error::TaskCancelled)));
                assert_eq!(successful, 0);
                assert_eq!(env.storage.calls().len(), 2, "queued work must not start after cancellation");
                assert!(env.checkpoint.get_checkpoint().await.processed_objects.is_empty());
                assert!(Arc::strong_count(&execution) >= 4, "in-flight workers must retain execution ownership");
                gate.add_permits(2);
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    while Arc::strong_count(&execution) > 2 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("workers must release execution ownership after their storage work settles");
            },
        )
        .await;
    }

    #[tokio::test]
    async fn test_resume_after_version_deleted_midheal_no_skip() {
        let env = make_env().await;
        // Simulate a resumed pass: (a,v1) was already processed last time, and
        // the cursor points at the in-flight page.
        env.checkpoint
            .add_processed_object(compose_key("a", Some("v1")))
            .await
            .unwrap();
        env.resume.set_resume_cursor(Some("t0".to_string())).await.unwrap();

        env.storage.set_page(
            Some("t0"),
            Page {
                items: vec![
                    item("a", Some("v1"), false), // already done -> deduped
                    item("a", Some("v2"), false), // deleted mid-heal
                    item("c", None, true),        // delete-marker latest, still healed
                ],
                next: None,
                truncated: false,
            },
        );
        // v2 vanished before heal ran.
        env.storage.set_outcome("a", Some("v2"), HealOutcome::VersionNotFound);

        let (_p, _s, failed, skipped, result) = run(&env).await;
        result.expect("resume after mid-heal deletion must succeed");
        // Genuine absence is handled (Ok), never counted as a failure.
        assert_eq!(failed, 0, "a deleted version must not be a failure");
        assert_eq!(skipped, 0, "absence is treated as healed-ok, not skipped");

        let calls = env.storage.calls();
        assert!(
            !calls.contains(&("a".to_string(), Some("v1".to_string()))),
            "already-processed version must be deduped, not re-healed"
        );
        assert!(
            calls.contains(&("a".to_string(), Some("v2".to_string()))),
            "the surviving-but-now-gone version must still be attempted, not skipped"
        );
        assert!(calls.contains(&("c".to_string(), None)), "delete-marker latest must be healed");
    }

    #[tokio::test]
    async fn test_schedule_retry_resets_both_managers_and_reheals() {
        let env = make_env().await;
        // Seed some progress that a retry must discard.
        env.checkpoint
            .add_processed_object(compose_key("a", Some("v1")))
            .await
            .unwrap();
        env.checkpoint.update_position(1, 42).await.unwrap();
        env.resume.set_resume_cursor(Some("t9".to_string())).await.unwrap();
        assert_eq!(env.resume.resume_cursor().await, Some("t9".to_string()));

        // The retry branch calls BOTH together.
        assert!(env.resume.schedule_retry().await.unwrap(), "retry budget should be available");
        env.checkpoint.reset_for_retry().await.unwrap();

        // Resume state: cursor cleared, retry counted, progress zeroed.
        let state = env.resume.get_state().await;
        assert_eq!(env.resume.resume_cursor().await, None, "cursor must be cleared for a full re-scan");
        assert_eq!(state.retry_count, 1);
        // Checkpoint: dedup sets and position cleared so the retry re-heals everything.
        let checkpoint = env.checkpoint.get_checkpoint().await;
        assert!(checkpoint.processed_objects.is_empty());
        assert_eq!(checkpoint.current_object_index, 0);
    }

    #[tokio::test]
    async fn test_transient_error_recorded_as_skipped_not_failed() {
        // A version whose heal hits a transient infrastructure error (offline
        // disk) must be counted as skipped, never failed, and never recorded as a
        // success. Regression guard for backlog#1033. (The per-page checkpoint
        // skipped set is pruned by complete_page once the page advances; the
        // durable skip signal is the counter, which the finalize block gates on.)
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("ok", None, false), item("down", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_outcome("down", Some("v1"), HealOutcome::Transient);

        let (_processed, successful, failed, skipped, result) = run(&env).await;
        result.expect("a transient skip must not fail the bucket pass");
        assert_eq!(successful, 1, "the healthy version still heals");
        assert_eq!(failed, 0, "a transient error is not a failure");
        assert_eq!(skipped, 1, "the transient version is skipped");

        // The transient version must actually have been attempted, not silently
        // dropped, so the skip reflects a real unmet heal.
        assert!(
            env.storage.calls().contains(&("down".to_string(), Some("v1".to_string()))),
            "the transient version must be attempted before being skipped"
        );
    }

    #[tokio::test]
    async fn unresolved_delete_recovery_rechecks_coverage_only_after_settlement() {
        let mut env = make_env().await;
        env.healer.unresolved_delete_recovery = true;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("healthy", None, false)],
                next: None,
                truncated: false,
            },
        );

        let error = env
            .healer
            .execute_heal_with_resume(&["b".to_owned()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect_err("unresolved recovery cannot publish set completion");
        assert!(matches!(error, Error::TransientSkip { .. }));
        assert_eq!(env.storage.calls(), [("healthy".to_owned(), None)]);
        assert!(!env.resume.get_state().await.completed);
        assert!(CheckpointManager::has_checkpoint(&env.healer.disk, &env.task_id).await);
        env.healer
            .execute_heal_with_resume(&["b".to_owned()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect_err("pending-only retries remain unresolved");
        assert_eq!(
            env.storage.calls(),
            [("healthy".to_owned(), None)],
            "pending-only retries do not repeat payload scans"
        );

        env.healer.unresolved_delete_recovery = false;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("healthy", None, false), item("restored", None, false)],
                next: None,
                truncated: false,
            },
        );
        env.healer
            .execute_heal_with_resume(&["b".to_owned()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect_err("settlement invalidates coverage even if another worker already collected the transaction");
        assert_eq!(env.storage.calls(), [("healthy".to_owned(), None)]);
        assert_eq!(
            env.resume.get_state().await.retry_count,
            0,
            "coverage invalidation does not spend failure retries"
        );
        env.healer
            .execute_heal_with_resume(&["b".to_owned()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect("fresh coverage includes the restored object");
        assert!(env.resume.get_state().await.completed);
        assert_eq!(env.storage.calls().iter().filter(|(object, _)| object == "restored").count(), 1);
        assert_eq!(env.resume.get_state().await.processed_objects, 2);
    }

    #[tokio::test]
    async fn delete_recovery_coverage_rewind_survives_interrupted_checkpoint_reset() {
        let mut env = make_env().await;
        env.healer.unresolved_delete_recovery = true;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("healthy", None, false)],
                next: None,
                truncated: false,
            },
        );
        env.healer
            .execute_heal_with_resume(&["b".to_owned()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect_err("create overlapping coverage");
        assert_eq!(env.checkpoint.get_checkpoint().await.current_bucket_index, 1);
        env.resume
            .restart_scan_after_delete_recovery()
            .await
            .expect("publish rewind before its companion checkpoint");

        let (resume, checkpoint) = env
            .healer
            .initialize_ordinary_resume_state(&env.task_id, "pool_0_set_0", &["b".to_owned()])
            .await
            .expect("restart must finish the interrupted checkpoint rewind");
        assert!(!resume.get_state().await.delete_recovery_rescan_pending);
        assert_eq!(checkpoint.get_checkpoint().await.current_bucket_index, 0);
        env.healer.unresolved_delete_recovery = false;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("healthy", None, false), item("restored", None, false)],
                next: None,
                truncated: false,
            },
        );
        env.healer
            .execute_heal_with_resume(&["b".to_owned()], "pool_0_set_0", &resume, &checkpoint)
            .await
            .expect("restarted coverage must visit newly visible objects");
        assert!(resume.get_state().await.completed);
        assert_eq!(env.storage.calls().iter().filter(|(object, _)| object == "restored").count(), 1);
    }

    #[tokio::test]
    async fn test_transient_skip_pass_not_marked_completed_state_survives() {
        // The finalize block must NOT declare a clean completion when a pass had
        // transient skips (even with zero hard failures): it must not
        // mark_completed and must preserve the resume/checkpoint state (via the
        // bounded-retry mechanism) so a later heal cycle re-heals the skipped
        // versions. Regression guard for backlog#1033 (Transient invariant).
        let env = make_env().await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("down", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_outcome("down", Some("v1"), HealOutcome::Transient);

        let result = env
            .healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await;

        result.expect_err("a pass with transient skips must not report clean completion");

        // State must survive for a later pass: not marked completed, and the
        // bounded retry was armed rather than the state being cleaned up.
        let state = env.resume.get_state().await;
        assert!(!state.completed, "a transient-skip pass must not be marked completed");
        assert_eq!(
            state.retry_count, 1,
            "the bounded retry must be armed, preserving state for the next cycle"
        );
        // reset_for_retry clears the skipped set so the next pass re-heals the
        // version instead of suppressing it as already-skipped.
        let checkpoint = env.checkpoint.get_checkpoint().await;
        assert!(
            checkpoint.skipped_objects.is_empty(),
            "the skipped set must be cleared so the retry re-heals the version"
        );
    }

    #[tokio::test]
    async fn replacement_target_readiness_deferral_keeps_its_error_type() {
        let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        env.healer = env
            .healer
            .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()));
        env.storage.replacement_targets_unready.store(true, Ordering::SeqCst);
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_outcome("object", Some("v1"), HealOutcome::Transient);

        let error = env
            .healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect_err("an unavailable replacement target must defer the pass");

        assert!(matches!(error, Error::ReplacementTargetNotReady(_)), "unexpected error: {error}");
        let state = env.resume.get_state().await;
        assert!(state.replacement_retry_waiting_for_target);
        assert_eq!(state.retry_count, 0, "readiness deferral must preserve the retry budget");
        assert!(!state.completed);
        assert!(env.checkpoint.get_checkpoint().await.skipped_objects.is_empty());
    }

    #[tokio::test]
    async fn auto_replacement_settles_a_version_deleted_after_listing() {
        let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        env.healer.source = HealRequestSource::AutoHeal;
        let execution = crate::heal::storage::ReplacementExecution::for_test(Vec::new(), Vec::new());
        env.healer = env
            .healer
            .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()))
            .with_replacement_execution(Some(execution));

        // The heal listing reports the null slot of an unversioned object as the nil UUID.
        let version = uuid::Uuid::nil().to_string();
        env.storage.set_page(
            None,
            Page {
                items: vec![item("deleted-after-listing", Some(&version), false)],
                next: None,
                truncated: false,
            },
        );
        // What `ECStore::heal_object_at_incarnation` returns once the object is gone
        // from every drive: no error, an absence proof, and no drive reported "ok".
        env.storage.set_result(
            "deleted-after-listing",
            Some(&version),
            HealResultItem {
                object: "deleted-after-listing".to_string(),
                after: Infos {
                    drives: vec![HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "missing".to_string(),
                        ..Default::default()
                    }],
                },
                ..Default::default()
            },
        );
        env.storage.receipts.lock().expect("receipt fixture").insert(
            compose_key("deleted-after-listing", Some(&version)),
            Some(crate::heal::outcome::HealObjectDisposition::AuthoritativelyAbsent),
        );

        let (processed, successful, failed, skipped, result) = run(&env).await;
        result.expect("a version that no longer exists leaves nothing to rebuild");
        assert_eq!(
            (processed, successful, failed, skipped),
            (1, 1, 0, 0),
            "a proven-absent version must settle instead of being skipped as an uncommitted target"
        );
        assert_eq!(env.storage.calls().len(), 1, "absence must not be retried");
    }

    #[tokio::test]
    async fn auto_replacement_rejects_unverified_absence_receipts() {
        use crate::heal::outcome::HealObjectDisposition;

        let absent = Some(HealObjectDisposition::AuthoritativelyAbsent);
        for (case, disposition, mismatch) in [
            ("missing receipt", None, None),
            ("non-absent disposition", Some(HealObjectDisposition::Repaired), None),
            ("mismatched bucket", absent.clone(), Some("bucket")),
            ("mismatched object", absent.clone(), Some("object")),
            ("mismatched version", absent.clone(), Some("version")),
            ("mismatched incarnation", absent.clone(), Some("incarnation")),
            ("mismatched pool", absent.clone(), Some("pool")),
            ("mismatched set", absent, Some("set")),
        ] {
            let mut env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
            env.healer.source = HealRequestSource::AutoHeal;
            env.healer = env
                .healer
                .with_replacement_targets(vec!["replacement-a".to_string()], Some(env.task_id.clone()))
                .with_replacement_execution(Some(crate::heal::storage::ReplacementExecution::for_test(Vec::new(), Vec::new())));

            let object = "deleted-after-listing";
            let version = uuid::Uuid::nil().to_string();
            env.storage.set_page(
                None,
                Page {
                    items: vec![item(object, Some(&version), false)],
                    next: None,
                    truncated: false,
                },
            );
            env.storage.set_result(
                object,
                Some(&version),
                HealResultItem {
                    object: object.to_string(),
                    after: Infos {
                        drives: vec![HealDriveInfo {
                            endpoint: "replacement-a".to_string(),
                            state: "missing".to_string(),
                            ..Default::default()
                        }],
                    },
                    ..Default::default()
                },
            );
            env.storage
                .receipts
                .lock()
                .expect("receipt fixture lock")
                .insert(compose_key(object, Some(&version)), disposition);
            *env.storage.receipt_mismatch.lock().expect("receipt mismatch fixture lock") = mismatch;

            let (processed, successful, failed, skipped, result) = run(&env).await;
            result.expect("the test page should finish");
            assert_eq!(
                (processed, successful, failed, skipped),
                (1, 0, 0, 1),
                "{case} must not settle an uncommitted replacement target"
            );
            assert!(
                env.storage.calls().len() > 1,
                "{case} should retry as a transient skip instead of settling on the first attempt"
            );
        }
    }

    #[tokio::test]
    async fn replacement_target_missing_from_success_result_retries_the_full_pass() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_result(
            "object",
            Some("v1"),
            HealResultItem {
                after: Infos {
                    drives: vec![HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "missing".to_string(),
                        ..Default::default()
                    }],
                },
                ..Default::default()
            },
        );

        let result = env
            .healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await;

        result.expect_err("a missing replacement target must not report completion");
        let state = env.resume.get_state().await;
        assert!(!state.completed);
        assert_eq!(state.retry_count, 1);
        assert_eq!(env.storage.calls(), vec![("object".to_string(), Some("v1".to_string()))]);
        assert!(env.checkpoint.get_checkpoint().await.processed_objects.is_empty());
    }

    #[tokio::test]
    async fn replacement_target_readback_evidence_must_confirm_the_healed_version() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some("generation-a".to_string()));
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_result(
            "object",
            Some("v1"),
            HealResultItem {
                after: Infos {
                    drives: vec![HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "ok".to_string(),
                        ..Default::default()
                    }],
                },
                ..Default::default()
            },
        );
        env.storage.set_replacement_commit_evidence("object", Some("v1"), false);

        let result = healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await;

        result.expect_err("a success result without target readback evidence must retry");
        assert_eq!(env.resume.get_state().await.retry_count, 1);
        assert!(env.checkpoint.get_checkpoint().await.processed_objects.is_empty());
    }

    #[tokio::test]
    async fn replacement_delete_marker_readback_error_keeps_auto_heal_resumable() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::AutoHeal,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], Some("generation-a".to_string()));
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("dm-v1"), true)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_result(
            "object",
            Some("dm-v1"),
            HealResultItem {
                after: Infos {
                    drives: vec![HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "ok".to_string(),
                        ..Default::default()
                    }],
                },
                ..Default::default()
            },
        );
        env.storage
            .set_replacement_commit_evidence_error("object", Some("dm-v1"), "injected target readback failure");

        let result = healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await;

        let error = result.expect_err("a target readback error must not complete automatic replacement");
        let error = error.to_string();
        assert!(error.contains("Transient heal skip"), "unexpected error: {error}");
        assert!(error.contains("retry scheduled"), "unexpected error: {error}");
        let state = env.resume.get_state().await;
        assert!(!state.completed, "readback errors must leave the replacement task incomplete");
        assert_eq!(state.retry_count, 1, "readback errors must arm the bounded retry path");
        assert!(env.checkpoint.get_checkpoint().await.processed_objects.is_empty());
        assert_eq!(
            env.storage.calls(),
            vec![("object".to_string(), Some("dm-v1".to_string())); 3],
            "unverified readback must exhaust only the bounded object retries"
        );
    }

    #[tokio::test]
    async fn manual_targeted_heal_keeps_existing_best_effort_result_semantics() {
        let env = make_env_with_targets(vec!["replacement-a".to_string()]).await;
        let healer = ErasureSetHealer::new(
            env.storage.clone(),
            Arc::new(RwLock::new(HealProgress::new())),
            CancellationToken::new(),
            env.healer.disk.clone(),
            HealOpts::default(),
            HealRequestSource::Admin,
        )
        .with_replacement_targets(vec!["replacement-a".to_string()], None);
        env.storage.set_page(
            None,
            Page {
                items: vec![item("object", Some("v1"), false)],
                next: None,
                truncated: false,
            },
        );
        env.storage.set_result(
            "object",
            Some("v1"),
            HealResultItem {
                after: Infos {
                    drives: vec![HealDriveInfo {
                        endpoint: "replacement-a".to_string(),
                        state: "ok".to_string(),
                        ..Default::default()
                    }],
                },
                ..Default::default()
            },
        );
        env.storage.set_replacement_commit_evidence("object", Some("v1"), false);

        healer
            .execute_heal_with_resume(&["b".to_string()], "pool_0_set_0", &env.resume, &env.checkpoint)
            .await
            .expect("manual targeted healing must retain its existing success semantics");

        assert_eq!(env.resume.get_state().await.retry_count, 0);
    }
    mod admin_outcome;
}
