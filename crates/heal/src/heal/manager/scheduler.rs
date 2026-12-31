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
use super::disposition::record_task_disposition;
/// The heal scheduler: queue consumption loop and its skip/metric helpers.
use super::*;
use rustfs_madmin::heal_commands::ReadQuorumFailureScope;

type QuorumCooldownWindow = rustfs_heal_contracts::read_quorum::ReadQuorumWindow<HealInstant>;

#[cfg(test)]
pub(super) struct RescanHandoffTestHook {
    pub(super) task_id: String,
    pub(super) reached: Notify,
    pub(super) release: Notify,
}

#[cfg(test)]
pub(super) static RESCAN_HANDOFF_TEST_HOOK: LazyLock<Mutex<Option<Arc<RescanHandoffTestHook>>>> =
    LazyLock::new(|| Mutex::new(None));

#[cfg(test)]
async fn pause_rescan_handoff(task_id: &str) {
    let mut guard = RESCAN_HANDOFF_TEST_HOOK.lock().await;
    let hook = if guard.as_ref().is_some_and(|hook| hook.task_id == task_id) {
        guard.take()
    } else {
        None
    };
    drop(guard);
    if let Some(hook) = hook {
        hook.reached.notify_one();
        hook.release.notified().await;
    }
}

#[cfg(test)]
pub(super) fn retry_admission_delay(
    grace_deadline: Option<u64>,
    ordinary_delay: Duration,
    grace_admission_backoff: Duration,
    now: u64,
) -> Option<Duration> {
    retry_admission_delay_with_runtime(&HealRuntime::prod(), grace_deadline, ordinary_delay, grace_admission_backoff, now)
}

pub(super) fn retry_admission_delay_with_runtime(
    runtime: &HealRuntime,
    grace_deadline: Option<u64>,
    ordinary_delay: Duration,
    grace_admission_backoff: Duration,
    now: u64,
) -> Option<Duration> {
    let delay = match grace_deadline {
        Some(deadline) if deadline > now => Duration::from_secs(deadline - now),
        Some(_) => grace_admission_backoff,
        None => ordinary_delay,
    };
    runtime.now_instant().checked_add(delay)?;
    Some(delay)
}

#[cfg(test)]
pub(super) fn running_mainline_pacer(
    request: &HealRequest,
    config: &HealConfig,
    provider: &Option<WorkloadSnapshotProviderRef>,
) -> Option<crate::heal::pacing::ForegroundPacing> {
    running_mainline_pacer_with_runtime(request, config, provider, &HealRuntime::prod())
}

pub(super) fn running_mainline_pacer_with_runtime(
    request: &HealRequest,
    config: &HealConfig,
    provider: &Option<WorkloadSnapshotProviderRef>,
    runtime: &HealRuntime,
) -> Option<crate::heal::pacing::ForegroundPacing> {
    let pace_running = request.source == HealRequestSource::Admin
        || request
            .heal_type
            .is_automatic_replacement(request.source, &request.heal_endpoints);
    if !pace_running || !config.mainline_throttle_enable {
        return None;
    }
    provider.as_ref().and_then(|provider| {
        crate::heal::pacing::ForegroundPacing::with_runtime(
            provider.clone(),
            config.mainline_read_utilization_high_percent,
            config.mainline_write_utilization_high_percent,
            config.mainline_max_sleep,
            request.source,
            runtime.clone(),
        )
    })
}

pub(super) type QuorumCooldowns = StdMutex<HashMap<(usize, usize), SetQuorumBackoff>>;

pub(super) struct SetQuorumBackoff {
    window: QuorumCooldownWindow,
    // A late completion can start the next witness window before dispatch.
    // Preserve the previous cooldown's turn independently of that witness.
    mrf_turn: bool,
}

fn request_bypasses_quorum_cooldown(request: &HealRequest) -> bool {
    request.force_start || request.source == HealRequestSource::Admin || request.priority > HealPriority::Normal
}

fn cooldown_scope(request: &HealRequest) -> Option<(usize, usize)> {
    if !matches!(request.heal_type, HealType::Object { .. }) || request_bypasses_quorum_cooldown(request) {
        return None;
    }
    request.options.pool_index.zip(request.options.set_index)
}

fn cooling_sets(cooldowns: &QuorumCooldowns, now: HealInstant) -> HashSet<(usize, usize)> {
    // A replay poll must not consume the scheduler's expiry handoff.
    let windows = cooldowns.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    windows
        .iter()
        .filter_map(|(&set, state)| state.window.cooling_until(now).map(|_| set))
        .collect()
}

fn durable_mrf_set(request: &HealRequest) -> Option<(usize, usize)> {
    if request.source == HealRequestSource::Mrf && request.expected_mrf_bucket_incarnation_id.is_some() {
        cooldown_scope(request)
    } else {
        None
    }
}

// Called with active and queue locked, so completions cannot replace a window
// between this snapshot and dispatch. Only scan queued work on expiry.
fn mrf_handoffs(cooldowns: &QuorumCooldowns, queue: &PriorityHealQueue, now: HealInstant) -> HashSet<(usize, usize)> {
    let mut windows = cooldowns.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut waiting = HashSet::new();
    if windows
        .values()
        .any(|state| state.mrf_turn && state.window.cooling_until(now).is_none())
    {
        waiting.extend(queue.requests().filter_map(durable_mrf_set).filter(|set| {
            windows
                .get(set)
                .is_some_and(|state| state.mrf_turn && state.window.cooling_until(now).is_none())
        }));
    }
    windows.retain(|set, state| {
        state.mrf_turn &= state.window.cooling_until(now).is_some() || waiting.contains(set);
        state.window.expires_at() > now || state.mrf_turn
    });
    waiting
}

fn cooling(request: &HealRequest, sets: &HashSet<(usize, usize)>) -> bool {
    !sets.is_empty() && cooldown_scope(request).is_some_and(|set| sets.contains(&set))
}

pub(super) fn record_read_quorum_failure(cooldowns: &QuorumCooldowns, set: (usize, usize), key: (&str, &str), now: HealInstant) {
    use std::collections::hash_map::Entry;
    let mut windows = cooldowns.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
    match windows.entry(set) {
        Entry::Occupied(mut entry) => {
            let state = entry.get_mut();
            let was_cooling = state.window.cooling_until(now).is_some();
            state.window.observe_failure(key.0, key.1, now);
            if !was_cooling && let Some(until) = state.window.cooling_until(now) {
                state.mrf_turn = true;
                drop(windows);
                counter!("rustfs_heal_quorum_cooldowns_total").increment(1);
                counter!("rustfs_heal_quorum_cooldown_seconds_total").increment(until.saturating_duration_since(now).as_secs());
            }
        }
        Entry::Vacant(entry) => {
            entry.insert(SetQuorumBackoff {
                window: QuorumCooldownWindow::first_failure(key.0, key.1, now),
                mrf_turn: false,
            });
        }
    }
}

#[cfg(test)]
#[test]
fn heal_quorum_cooldown_preserves_healthy_sets_and_expires() {
    #[cfg(not(feature = "dst"))]
    let now = HealRuntime::prod().now_instant();
    #[cfg(feature = "dst")]
    let now = {
        use rustfs_dst_runtime::clock::{Clock as _, SimClock};
        HealInstant::from_sim(SimClock::new().now_instant())
    };
    let windows = QuorumCooldowns::default();
    let request = |pool, set| {
        let mut request = HealRequest::new(
            HealType::Object {
                bucket: "bucket".to_owned(),
                object: "key".to_owned(),
                version_id: None,
            },
            HealOptions {
                pool_index: Some(pool),
                set_index: Some(set),
                ..Default::default()
            },
            HealPriority::Normal,
        );
        request.source = HealRequestSource::Mrf;
        request
    };
    let degraded = request(0, 0);
    record_read_quorum_failure(&windows, (0, 0), ("bucket", "first"), now);
    record_read_quorum_failure(&windows, (0, 0), ("bucket", "first"), now);
    assert!(!cooling(&degraded, &cooling_sets(&windows, now)));
    record_read_quorum_failure(&windows, (0, 0), ("bucket", "second"), now);
    record_read_quorum_failure(&windows, (0, 0), ("bucket", "late"), now + Duration::from_secs(1));
    let snapshot = cooling_sets(&windows, now);
    assert!(cooling(&degraded, &snapshot));
    let mut internal_background = degraded.clone();
    internal_background.source = HealRequestSource::Internal;
    assert!(cooling(&internal_background, &snapshot));
    assert!(!cooling(&request(0, 1), &snapshot));
    assert!(!cooling(&request(1, 0), &snapshot));
    assert!(!cooling(&degraded, &cooling_sets(&windows, now + Duration::from_secs(2))));
    let mut admin = degraded.clone();
    admin.source = HealRequestSource::Admin;
    assert!(!cooling(&admin, &snapshot));
    let mut forced = degraded.clone();
    forced.force_start = true;
    assert!(!cooling(&forced, &snapshot));
    let mut urgent = degraded;
    urgent.priority = HealPriority::Urgent;
    assert!(!cooling(&urgent, &snapshot));
}

impl HealManager {
    // Replay samples may go stale during bucket identity resolution. Recheck
    // under the admission locks and leave capacity for a runnable healthy set.
    pub(super) fn mrf_standby_full(
        cooldowns: &QuorumCooldowns,
        runtime: &HealRuntime,
        request: &HealRequest,
        active: &HashMap<String, Arc<HealTask>>,
        queue: &PriorityHealQueue,
        capacity: usize,
    ) -> bool {
        let Some(set) = durable_mrf_set(request) else { return false };
        if !cooldowns
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .get(&set)
            .is_some_and(|state| state.window.cooling_until(runtime.now_instant()).is_some())
        {
            return false;
        }
        let normal_capacity = capacity.saturating_sub(best_effort_queue_reserve(capacity));
        queue.len() >= normal_capacity.saturating_sub(1)
            || queue.requests().any(|other| durable_mrf_set(other) == Some(set))
            || active.values().any(|task| {
                task.source == HealRequestSource::Mrf
                    && task.expected_mrf_bucket_incarnation_id.is_some()
                    && matches!(task.heal_type, HealType::Object { .. })
                    && task.options.pool_index.zip(task.options.set_index) == Some(set)
            })
    }

    #[cfg(test)]
    pub(in crate::heal) fn cool_set_for_test(&self, set: (usize, usize)) {
        let now = self.runtime.now_instant();
        for key in ["a", "b"] {
            record_read_quorum_failure(&self.quorum_cooldowns, set, ("bucket", key), now);
        }
    }

    pub(in crate::heal) fn read_quorum_cooling_sets(&self, now: HealInstant) -> HashSet<(usize, usize)> {
        cooling_sets(&self.quorum_cooldowns, now)
    }

    /// Start scheduler
    pub(super) async fn start_scheduler(&self) -> Result<()> {
        let config = self.config.clone();
        let heal_queue = self.heal_queue.clone();
        let active_heals = self.active_heals.clone();
        let completed_heals = self.completed_heals.clone();
        let displaced_terminals = self.displaced_terminals.clone();
        let task_aliases = self.task_aliases.clone();
        let retrying_heals = self.retrying_heals.clone();
        let queued_pool_metadata = self.queued_pool_metadata.clone();
        let mrf_repair_notice_targets = self.mrf_repair_notice_targets.clone();
        let replacement_recovery_anchors = self.replacement_recovery_anchors.clone();
        let root_recovery = self.root_recovery.clone();
        let cancel_token = self.cancel_token.clone();
        let statistics = self.statistics.clone();
        let storage = self.storage.clone();
        let notify = self.notify.clone();
        let workload_provider = self.workload_provider.clone();
        let disposition_cache = self.disposition_cache.clone();
        let runtime = self.runtime.clone();

        let quorum_cooldowns = self.quorum_cooldowns.clone();

        self.workers.spawn_fixed(0, move |parent| async move {
            let mut interval = runtime.interval(config.read().await.heal_interval);

            loop {
                let event_driven_scheduler_enable = config.read().await.event_driven_scheduler_enable;
                let now = runtime.now_instant();
                let next_cooldown = quorum_cooldowns
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .values()
                    .filter_map(|state| state.window.cooling_until(now))
                    .min();
                tokio::select! {
                    _ = cancel_token.cancelled() => {
                        info!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_SCHEDULER_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            state = "shutdown",
                            "Heal scheduler stopped"
                        );
                        break;
                    }
                    _ = notify.notified(), if event_driven_scheduler_enable => {}
                    _ = interval.tick() => {}
                    _ = async {
                        if let Some(deadline) = next_cooldown {
                            runtime.sleep_until(deadline).await;
                        } else {
                            std::future::pending::<()>().await;
                        }
                    } => {}
                }
                Self::process_heal_queue_inner(
                    HealQueueContext {
                        heal_queue: &heal_queue,
                        active_heals: &active_heals,
                        completed_heals: &completed_heals,
                        displaced_terminals: &displaced_terminals,
                        task_aliases: &task_aliases,
                        retrying_heals: &retrying_heals,
                        queued_pool_metadata: &queued_pool_metadata,
                        mrf_repair_notice_targets: &mrf_repair_notice_targets,
                        replacement_recovery_anchors: &replacement_recovery_anchors,
                        root_recovery: &root_recovery,
                        config: &config,
                        statistics: &statistics,
                        storage: &storage,
                        notify: &notify,
                        cancel_token: &cancel_token,
                        workload_provider: &workload_provider,
                        disposition_cache: &disposition_cache,
                        runtime: &runtime,
                    },
                    Some(&parent),
                    &quorum_cooldowns,
                )
                .await;
            }
        })?;

        Ok(())
    }

    /// Process heal queue
    /// Processes multiple tasks per cycle when capacity allows and queue has high-priority items
    #[cfg(test)]
    pub(super) async fn process_heal_queue(&self, context: HealQueueContext<'_>) {
        Self::process_heal_queue_inner(context, None, &self.quorum_cooldowns).await;
    }

    async fn process_heal_queue_inner(
        context: HealQueueContext<'_>,
        parent: Option<&HealWork>,
        quorum_cooldowns: &Arc<QuorumCooldowns>,
    ) {
        let HealQueueContext {
            heal_queue,
            active_heals,
            completed_heals,
            displaced_terminals,
            task_aliases,
            retrying_heals,
            queued_pool_metadata,
            mrf_repair_notice_targets,
            replacement_recovery_anchors,
            root_recovery,
            config,
            statistics,
            storage,
            notify,
            cancel_token,
            workload_provider,
            disposition_cache,
            runtime,
        } = context;

        let config = config.read().await;
        let mainline_pressure = Self::mainline_throttle_active(&config, workload_provider);
        let mut active_heals_guard = active_heals.lock().await;
        if cancel_token.is_cancelled() {
            return;
        }
        publish_active_heal_count(&active_heals_guard);

        // Check if new heal tasks can be started
        let active_count = active_heals_guard.len();
        if active_count >= config.max_concurrent_heals {
            return;
        }

        // Calculate how many tasks we can start this cycle
        let available_slots = config.max_concurrent_heals - active_count;

        let mut queue = heal_queue.lock().await;
        // Snapshot under the active-task lock, in the same order as completion.
        let now = runtime.now_instant();
        let cooldowns = cooling_sets(quorum_cooldowns, now);
        let mut handoffs = mrf_handoffs(quorum_cooldowns, &queue, now);
        let has_deferred_metadata = !queued_pool_metadata.lock().deferred.is_empty();
        if has_deferred_metadata {
            let mut retrying = retrying_heals.lock().await;
            restore_displaced_pool_metadata(&config, &active_heals_guard, &mut queue, &mut retrying, queued_pool_metadata);
        }
        let queue_len = queue.len();
        publish_heal_queue_length(&queue);

        if queue_len == 0 {
            return;
        }

        let mut running_per_set = running_heal_set_counts(&active_heals_guard);
        let mut metadata_repairs = active_heals_guard
            .values()
            .filter(|task| !task.unclean_pool_metadata_disks.is_empty())
            .filter_map(|task| heal_request_set_key_for_task(task))
            .collect::<HashSet<_>>();
        let mut tasks_started = 0usize;
        let mut delayed_by_mainline_throttle = false;

        for _ in 0..available_slots {
            let (selected_request, skipped_sets, metadata_disks) = {
                let mut metadata_payloads = queued_pool_metadata.lock();
                let (selected_request, skipped_sets) = queue.pop_runnable_with_fairness(
                    |request| {
                        if cooling(request, &cooldowns) || (is_best_effort_source(request.source) && cooling(request, &handoffs))
                        {
                            return false;
                        }
                        // Physical metadata repair requires exclusive use of its set
                        // even when the configurable user-object bulkhead is off.
                        let is_metadata_repair = metadata_payloads.contains_key(&request.id);
                        let set_allowed = heal_request_set_key(request).is_none_or(|set| {
                            !metadata_repairs.contains(&set) && (!is_metadata_repair || !running_per_set.contains_key(&set))
                        }) && (!config.set_bulkhead_enable
                            || can_schedule_request(request, &running_per_set, config.max_concurrent_per_set));
                        let mainline_allowed = mainline_pressure.is_none() || Self::request_bypasses_mainline_throttle(request);
                        set_allowed && mainline_allowed
                    },
                    |request| {
                        (!cooling(request, &cooldowns))
                            .then(|| heal_request_set_key(request))
                            .flatten()
                    },
                );
                let metadata_disks = selected_request
                    .as_ref()
                    .and_then(|request| metadata_payloads.remove(&request.id));
                (selected_request, skipped_sets, metadata_disks)
            };
            for skipped_set in skipped_sets {
                record_scheduler_skip(&skipped_set);
            }

            if let Some(mut request) = selected_request {
                if let Some(set) = durable_mrf_set(&request)
                    && handoffs.remove(&set)
                    && let Some(state) = quorum_cooldowns
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner)
                        .get_mut(&set)
                {
                    state.mrf_turn = false;
                }
                // Automatic erasure-set heals (replacement, unclean-shutdown
                // recovery and pool-metadata recovery) have their own durable
                // retry budget and resume from a checkpoint. A generic task
                // deadline aborts them as terminal without a retry and strands
                // the checkpoint.
                if !request.heal_type.is_automatic_erasure_set_heal(request.source) {
                    request.options.timeout.get_or_insert(config.task_timeout);
                }
                let task_priority = request.priority;
                let task_type_label = heal_request_type_label(&request).to_string();
                let task_set_label = heal_request_set_metric_label(&request);
                if let Some(set_key) = heal_request_set_key(&request) {
                    if metadata_disks.is_some() {
                        metadata_repairs.insert(set_key.clone());
                    }
                    *running_per_set.entry(set_key).or_insert(0) += 1;
                }
                let replacement_resume_endpoint = replacement_recovery_anchors
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .get(&request.id)
                    .cloned();
                let mainline_pacer = running_mainline_pacer_with_runtime(&request, &config, workload_provider, runtime);
                let quorum_scope = cooldown_scope(&request).map(|set| (set, quorum_cooldowns.clone()));
                let mut task = HealTask::from_replacement_recovery_request(request, storage.clone(), replacement_resume_endpoint)
                    .with_runtime(runtime.clone())
                    .with_mainline_pacer(mainline_pacer)
                    .with_admin_recovery(root_recovery.clone());
                task.unclean_pool_metadata_disks = metadata_disks.unwrap_or_default();
                let task = Arc::new(task);
                let task_id = task.id.clone();
                active_heals_guard.insert(task_id.clone(), task.clone());
                publish_active_heal_count(&active_heals_guard);
                update_task_running_metric_for_task(&active_heals_guard, task.as_ref());
                let active_heals_clone = active_heals.clone();
                let heal_queue_clone = heal_queue.clone();
                let completed_heals_clone = completed_heals.clone();
                let displaced_terminals_clone = displaced_terminals.clone();
                let task_aliases_clone = task_aliases.clone();
                let retrying_heals_clone = retrying_heals.clone();
                let queued_pool_metadata = queued_pool_metadata.clone();
                let mrf_repair_notice_targets_clone = mrf_repair_notice_targets.clone();
                let replacement_recovery_anchors_clone = replacement_recovery_anchors.clone();
                let disposition_cache_clone = disposition_cache.clone();
                let statistics_clone = statistics.clone();
                let notify_clone = notify.clone();
                let root_recovery_clone = root_recovery.clone();
                let manager_cancel_token = cancel_token.clone();
                let config_for_spawn = config.clone();
                let runtime_for_spawn = runtime.clone();

                // start heal task
                spawn_heal_work(parent, move |parent| async move {
                    debug!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_SCHEDULER_STATE,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        task_id,
                        priority = ?task_priority,
                        heal_type = %task_type_label,
                        set = %task_set_label,
                        state = "task_started",
                        "Heal scheduler task started"
                    );
                    let result = loop {
                        let result = task.execute_owned(parent.clone()).await;
                        #[cfg(test)]
                        pause_rescan_handoff(&task_id).await;
                        if task.should_reenter_or_close_rescan(result.is_ok()) {
                            debug!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_SCHEDULER_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                task_id,
                                heal_type = %task_type_label,
                                set = %task_set_label,
                                state = "task_rescanning",
                                "Heal scheduler task re-entering execution for coalesced rescan"
                            );
                            continue;
                        }
                        break result;
                    };
                    crate::heal::mrf_queue::management::record_heal_source_executed(task.source);
                    if task.source == HealRequestSource::Mrf
                        && matches!(&result, Err(err) if err.to_string().contains("recreate_failed"))
                    {
                        crate::heal::mrf_queue::management::record_mrf_recreate_failed_loop();
                    }
                    let retry_request = retry_request_for_result_with_budget(task.as_ref(), &result).await;
                    record_task_disposition(&disposition_cache_clone, task.as_ref(), &result, retry_request.is_some()).await;
                    match &result {
                        Ok(_) => {
                            debug!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_SCHEDULER_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                task_id,
                                heal_type = %task_type_label,
                                set = %task_set_label,
                                state = "task_completed",
                                "Heal scheduler task completed"
                            );
                        }
                        Err(Error::Storage(crate::heal::StorageError::DeleteRecoveryGenerationConflict {
                            bucket,
                            object,
                            transaction,
                        })) => {
                            error!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_SCHEDULER_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                state = "blocked_delete_generation_conflict",
                                task_id,
                                bucket,
                                object,
                                %transaction,
                                "Committed delete conflicts with the live object generation"
                            );
                        }
                        Err(e @ Error::Storage(crate::heal::StorageError::DeleteRecoveryLegacyAmbiguous)) => {
                            let (bucket, object, version_id) = task.heal_type.failure_identity();
                            demote_to_debug_when!(!task.should_log_failure(e), error, target: "rustfs::heal::manager", {
                                event = EVENT_HEAL_SCHEDULER_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                state = "blocked_delete_legacy_ambiguous",
                                task_id,
                                heal_type = %task_type_label,
                                set = %task_set_label,
                                bucket,
                                object,
                                version_id = ?version_id,
                                error = %e,
                                "Delete recovery found an ambiguous legacy residue; operator inspection is required"
                            });
                        }
                        Err(e @ Error::LegacyMrfUnverified { .. }) => {
                            warn!(
                                target: "rustfs::heal::manager",
                                event = EVENT_HEAL_SCHEDULER_STATE,
                                component = LOG_COMPONENT_HEAL,
                                subsystem = LOG_SUBSYSTEM_MANAGER,
                                state = "verification_unavailable",
                                task_id,
                                heal_type = %task_type_label,
                                set = %task_set_label,
                                detail = %e,
                                "Heal attempt completed without independent verification"
                            );
                        }
                        Err(e) => {
                            let (bucket, object, version_id) = task.heal_type.failure_identity();
                            let will_retry = retry_request.is_some();
                            if will_retry {
                                demote_to_debug_when!(task.heal_type.is_per_object(), warn, target: "rustfs::heal::manager", {
                                    event = EVENT_HEAL_SCHEDULER_STATE,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_MANAGER,
                                    task_id,
                                    heal_type = %task_type_label,
                                    set = %task_set_label,
                                    bucket,
                                    object,
                                    version_id = ?version_id,
                                    state = "task_retrying",
                                    retry_attempt = task.retry_attempts.saturating_add(1),
                                    error = %e,
                                    "Heal scheduler task retrying"
                                });
                            } else {
                                demote_to_debug_when!(!task.should_log_failure(e), error, target: "rustfs::heal::manager", {
                                    event = EVENT_HEAL_SCHEDULER_STATE,
                                    component = LOG_COMPONENT_HEAL,
                                    subsystem = LOG_SUBSYSTEM_MANAGER,
                                    state = "task_failed",
                                    task_id,
                                    heal_type = %task_type_label,
                                    set = %task_set_label,
                                    bucket,
                                    object,
                                    version_id = ?version_id,
                                    error = %e,
                                    "Heal scheduler task failed"
                                });
                            }
                        }
                    }
                    let retry_request_for_status = retry_request.as_ref().map(|(request, _, error)| HealTaskStatus::Retrying {
                        error: error.clone(),
                        retry_attempt: request.retry_attempts,
                    });
                    let mut retry_request_for_queue = retry_request;
                    let retry_cancel_token = retry_request_for_queue.as_ref().map(|_| CancellationToken::new());
                    if retry_request_for_queue.is_none() {
                        replacement_recovery_anchors_clone
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .remove(&task_id);
                    }
                    let mut completed_status = match retry_request_for_status {
                        Some(status) => status,
                        None => task.get_status().await,
                    };
                    let mut completed_status_entry = CompletedHealStatus::snapshot(&task, completed_status.clone()).await;
                    let completed_progress = task.get_progress().await;
                    #[cfg(test)]
                    tests::pause_completed_retention_before_publish(&task_id, &completed_status).await;
                    let mut active_heals_guard = active_heals_clone.lock().await;
                    let current_owner = active_heals_guard.get(&task_id);
                    let owns_completion = current_owner.is_some_and(|owner| Arc::ptr_eq(owner, &task));
                    if owns_completion
                        && let Some((set, ref cooldowns)) = quorum_scope
                        && let HealType::Object { bucket, object, .. } = &task.heal_type
                        && matches!(
                            &result,
                            Err(Error::Storage(
                                crate::heal::StorageError::ErasureReadQuorum
                                    | crate::heal::StorageError::InsufficientReadQuorum(..)
                            )) | Err(Error::Disk(crate::heal::DiskError::ErasureReadQuorum))
                        )
                    {
                        let scope = completed_status_entry
                            .outcome
                            .as_ref()
                            .map(|outcome| outcome.read_quorum_failure_scope)
                            .unwrap_or_default();
                        let label = match scope {
                            ReadQuorumFailureScope::Object => "object",
                            ReadQuorumFailureScope::ErasureSet => "set",
                            ReadQuorumFailureScope::Unknown => "unknown",
                        };
                        counter!("rustfs_heal_read_quorum_failures_total", "scope" => label).increment(1);
                        if scope != ReadQuorumFailureScope::Object {
                            record_read_quorum_failure(cooldowns, set, (bucket, object), runtime_for_spawn.now_instant());
                        }
                    }
                    if !owns_completion {
                        retry_request_for_queue = None;
                    }
                    let cancelled_snapshot = if current_owner.is_some() {
                        None
                    } else {
                        // Cancellation can win while a finished worker waits
                        // for active ownership. It must not resurrect a retry
                        // or replace an acknowledged cancellation with success.
                        completed_heals_clone
                            .lock()
                            .await
                            .get(&task_id)
                            .filter(|completed| completed.status == HealTaskStatus::Cancelled)
                            .cloned()
                    };
                    let cancelled_completion = cancelled_snapshot.is_some();
                    if let Some(cancelled) = &cancelled_snapshot {
                        completed_status = HealTaskStatus::Cancelled;
                        completed_status_entry.status = HealTaskStatus::Cancelled;
                        completed_status_entry.outcome = Some(Arc::new(task.get_outcome().await));
                        completed_status_entry.completed_at = cancelled.completed_at;
                    }
                    let terminal_completion = matches!(
                        completed_status,
                        HealTaskStatus::Completed
                            | HealTaskStatus::Cancelled
                            | HealTaskStatus::Timeout
                            | HealTaskStatus::Failed { .. }
                    );
                    if (owns_completion || cancelled_completion)
                        && terminal_completion
                        && root_recovery::is_admin_heal_recovery(&task.heal_type, task.source)
                        && let Err(error) = root_recovery_clone
                            .persist_terminal(&task_id, &task.heal_type, task.source, &completed_status_entry)
                            .await
                    {
                        // Keep the durable responsibility if terminal
                        // publication fails. Replaying the task is preferable
                        // to losing the final receipt across restart.
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_SCHEDULER_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            task_id,
                            state = "root_recovery_terminal_publish_failed",
                            error = %error,
                            "Failed to publish heal terminal receipt"
                        );
                        // A failed write can already have replaced the report.
                        // Resolve it from disk instead of assuming the old snapshot won.
                        if let Some(cancelled) = &cancelled_snapshot {
                            completed_status_entry = match root_recovery_clone.completed(&task_id).await {
                                Ok(Some(persisted)) => persisted,
                                Ok(None) | Err(_) => {
                                    let mut unavailable = (**cancelled).clone();
                                    unavailable.outcome = None;
                                    unavailable.progress = None;
                                    unavailable.seqed_items = Vec::new();
                                    unavailable.next_seq = 0;
                                    unavailable.min_seq = 0;
                                    unavailable.result_items_truncated = true;
                                    unavailable.retained_bytes.take();
                                    unavailable
                                }
                            };
                        }
                    }
                    if owns_completion
                        && !terminal_completion
                        && result.is_err()
                        && let Err(error) = root_recovery_clone.checkpoint_failed_execution(&task).await
                    {
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_SCHEDULER_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            task_id,
                            state = "root_recovery_checkpoint_failed",
                            error = %error,
                            "Failed to checkpoint root heal recovery execution budget"
                        );
                    }
                    let completed_status_for_verified_events = completed_status_entry.clone();
                    // Keep retry ownership continuous: status snapshots acquire
                    // these locks in the same active -> retrying order.
                    let mut retrying_heals_guard = if let (Some((request, _, error)), Some(cancel_token)) =
                        (retry_request_for_queue.as_ref(), retry_cancel_token.as_ref())
                    {
                        let mut retrying = retrying_heals_clone.lock().await;
                        if owns_completion {
                            if !task.unclean_pool_metadata_disks.is_empty() {
                                queued_pool_metadata
                                    .lock()
                                    .insert(task_id.clone(), task.unclean_pool_metadata_disks.clone());
                            }
                            retrying.insert(
                                request.id.clone(),
                                RetryingHeal {
                                    request: request.clone(),
                                    error: error.clone(),
                                    cancel_token: cancel_token.clone(),
                                },
                            );
                            #[cfg(test)]
                            pause_retry_ownership_transition(&task_id, false).await;
                        }
                        Some(retrying)
                    } else {
                        None
                    };
                    if owns_completion || cancelled_completion {
                        publish_completed_heal_at(
                            &completed_heals_clone,
                            &task_aliases_clone,
                            &task_id,
                            completed_status_entry,
                            terminal_completion,
                            runtime_for_spawn.now_system(),
                        )
                        .await;
                    }
                    let completed_task = owns_completion.then(|| active_heals_guard.remove(&task_id)).flatten();
                    if let Some(completed_task) = completed_task.as_ref() {
                        publish_active_heal_count(&active_heals_guard);
                        update_task_running_metric_for_task(&active_heals_guard, completed_task.as_ref());
                    }
                    let active_count = active_heals_guard.len();
                    drop(retrying_heals_guard.take());
                    drop(active_heals_guard);

                    #[cfg(test)]
                    tests::pause_completed_retention_handoff(&task_id).await;

                    if completed_task.is_some() {
                        let notice_targets = if terminal_completion {
                            take_mrf_repair_notice_targets(&mrf_repair_notice_targets_clone, &task_id)
                        } else {
                            Vec::new()
                        };
                        if terminal_completion {
                            release_mrf_repair_notice_targets(&notice_targets);
                        }
                        publish_verified_mrf_repair_events(&notice_targets, &completed_status_for_verified_events);
                        publish_unverified_legacy_mrf_events(&notice_targets, &completed_status_for_verified_events, &result);
                        if matches!(completed_status, HealTaskStatus::Failed { .. })
                            && let Err(Error::Storage(crate::heal::StorageError::DeleteRecoveryGenerationConflict {
                                bucket,
                                object,
                                transaction,
                            })) = &result
                        {
                            for anchor in notice_targets.iter().filter_map(|target| target.durable_anchor.as_ref()) {
                                if anchor.kind == rustfs_common::mrf_channel::MrfKind::PartialWrite
                                    && anchor.bucket.as_ref() == bucket
                                    && anchor.object.as_ref() == object
                                    && Some(anchor.bucket_incarnation_id) == task.expected_mrf_bucket_incarnation_id
                                {
                                    crate::heal::mrf_queue::note_delete_generation_conflict(anchor, *transaction);
                                }
                            }
                        }
                        if matches!(completed_status, HealTaskStatus::Failed { .. })
                            && matches!(&result, Err(Error::Storage(crate::heal::StorageError::DeleteRecoveryLegacyAmbiguous)))
                        {
                            let (bucket, object, _) = task.heal_type.failure_identity();
                            for anchor in notice_targets.iter().filter_map(|target| target.durable_anchor.as_ref()) {
                                if anchor.kind == rustfs_common::mrf_channel::MrfKind::PartialWrite
                                    && anchor.bucket.as_ref() == bucket
                                    && anchor.object.as_ref() == object
                                    && Some(anchor.bucket_incarnation_id) == task.expected_mrf_bucket_incarnation_id
                                {
                                    crate::heal::mrf_queue::note_delete_legacy_ambiguous(anchor);
                                }
                            }
                        }
                        // Single-object MRF attempts retain one storage result.
                        // Use the original result even if the report was size
                        // limited, without certifying independent integrity.
                        let unverified_repair_bytes = if completed_status == HealTaskStatus::Completed
                            && matches!(&result, Err(Error::LegacyMrfUnverified { .. }))
                        {
                            task.result_items
                                .read()
                                .await
                                .iter()
                                .find(|(_, item)| item.drives_healed().is_some_and(|healed| healed > 0))
                                .map(|(_, item)| u64::try_from(item.object_size).unwrap_or(u64::MAX))
                        } else {
                            None
                        };
                        // update statistics
                        let mut stats = statistics_clone.write().await;
                        match completed_status {
                            HealTaskStatus::Completed if matches!(&result, Err(Error::LegacyMrfUnverified { .. })) => {
                                stats.update_unverified_task_completion();
                                if let Some(bytes) = unverified_repair_bytes {
                                    stats.add_unverified_repair(bytes);
                                }
                            }
                            HealTaskStatus::Completed => {
                                stats.update_task_completion(true);
                                stats.add_healed_objects(completed_progress.objects_healed, completed_progress.bytes_processed);
                            }
                            HealTaskStatus::Retrying { .. } => {}
                            _ => {
                                stats.update_task_completion(false);
                            }
                        }
                        stats.update_running_tasks(usize_to_u64_saturated(active_count));
                        drop(stats);
                    }

                    if let (Some((retry_request, retry_delay, retry_error)), Some(retry_cancel_token)) =
                        (retry_request_for_queue, retry_cancel_token)
                    {
                        let grace_deadline = automatic_replacement_grace_deadline(task.as_ref(), &result);
                        let retry_request_id = retry_request.id.clone();
                        let retry_attempt = retry_request.retry_attempts;
                        let retry_key = PriorityHealQueue::make_dedup_key(&retry_request);
                        let retry_priority = retry_request.priority;
                        let retry_active_heals = active_heals_clone.clone();
                        let retry_heal_queue = heal_queue_clone.clone();
                        let retrying_heals_for_spawn = retrying_heals_clone.clone();
                        let retry_task_aliases = task_aliases_clone.clone();
                        let retry_displaced_terminals = displaced_terminals_clone.clone();
                        let retry_mrf_repair_notice_targets = mrf_repair_notice_targets_clone.clone();
                        let retry_completed_heals = completed_heals_clone.clone();
                        let retry_notify = notify_clone.clone();
                        let retry_manager_cancel_token = manager_cancel_token.clone();
                        let retry_config = config_for_spawn.clone();
                        let retry_runtime = runtime_for_spawn.clone();
                        let is_metadata_retry = !task.unclean_pool_metadata_disks.is_empty();
                        spawn_heal_work(parent.as_ref(), move |_parent| async move {
                            let mut grace_admission_backoff = Duration::ZERO;
                            loop {
                                let now = retry_runtime.now_unix_secs();
                                let Some(admission_delay) = retry_admission_delay_with_runtime(
                                    &retry_runtime,
                                    grace_deadline,
                                    retry_delay,
                                    grace_admission_backoff,
                                    now,
                                ) else {
                                    let mut retrying = retrying_heals_for_spawn.lock().await;
                                    if retrying.remove(&retry_request_id).is_some() {
                                        queued_pool_metadata.lock().remove(&retry_request_id);
                                    }
                                    return;
                                };
                                tokio::select! {
                                    _ = retry_cancel_token.cancelled() => {
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_QUEUE_ADMISSION,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_MANAGER,
                                            request_id = %retry_request_id,
                                            priority = ?retry_priority,
                                            retry_attempt,
                                            result = "retry_cancelled",
                                            "Heal retry admission decided"
                                        );
                                        return;
                                    }
                                    _ = retry_manager_cancel_token.cancelled() => {
                                        let mut retrying = retrying_heals_for_spawn.lock().await;
                                        if retrying.remove(&retry_request_id).is_some() {
                                            queued_pool_metadata.lock().remove(&retry_request_id);
                                        }
                                        return;
                                    }
                                    _ = retry_runtime.sleep(admission_delay) => {}
                                }

                                // A wall-clock rollback during the monotonic
                                // wait must not admit work before its deadline.
                                let now = retry_runtime.now_unix_secs();
                                if grace_deadline.is_some_and(|deadline| deadline > now) {
                                    continue;
                                }

                                {
                                    let retrying_heals_guard = retrying_heals_for_spawn.lock().await;
                                    if !retrying_heals_guard.contains_key(&retry_request_id) {
                                        return;
                                    }
                                }

                                let active_duplicate_task_id = {
                                    let active_heals_guard = retry_active_heals.lock().await;
                                    active_heal_for_dedup_key(&active_heals_guard, &retry_key).map(|id| {
                                        let metadata_owner = active_heals_guard
                                            .get(&id)
                                            .is_some_and(|task| !task.unclean_pool_metadata_disks.is_empty());
                                        (id, metadata_owner)
                                    })
                                };
                                if let Some((active_duplicate_task_id, metadata_owner)) = active_duplicate_task_id {
                                    if is_metadata_retry || metadata_owner {
                                        continue;
                                    }
                                    {
                                        let mut retrying = retrying_heals_for_spawn.lock().await;
                                        if retry_cancel_token.is_cancelled() || retrying.remove(&retry_request_id).is_none() {
                                            return;
                                        }
                                    }
                                    move_mrf_repair_notice_targets(
                                        &retry_mrf_repair_notice_targets,
                                        &retry_request_id,
                                        &active_duplicate_task_id,
                                    );
                                    debug!(
                                        target: "rustfs::heal::manager",
                                        event = EVENT_HEAL_QUEUE_ADMISSION,
                                        component = LOG_COMPONENT_HEAL,
                                        subsystem = LOG_SUBSYSTEM_MANAGER,
                                        request_id = %retry_request_id,
                                        priority = ?retry_priority,
                                        retry_attempt,
                                        result = "retry_merged_active_duplicate",
                                        "Heal retry admission decided"
                                    );
                                    return;
                                }

                                #[cfg(test)]
                                tests::admin_overlap::pause_before_retry_queue(&retry_request_id).await;
                                let standby_active = if durable_mrf_set(&retry_request).is_some() {
                                    Some(retry_active_heals.lock().await)
                                } else {
                                    None
                                };
                                let mut queue = retry_heal_queue.lock().await;
                                if let (Some(active), Some((_, cooldowns))) = (&standby_active, &quorum_scope)
                                    && Self::mrf_standby_full(
                                        cooldowns,
                                        &retry_runtime,
                                        &retry_request,
                                        active,
                                        &queue,
                                        retry_config.queue_size,
                                    )
                                {
                                    continue;
                                }
                                drop(standby_active);
                                let mut retrying = retrying_heals_for_spawn.lock().await;
                                // Cancellation may win after the backoff checks but
                                // before queue acquisition. Keep ownership through
                                // publication so a cancelled retry cannot reappear.
                                if retry_cancel_token.is_cancelled() || !retrying.contains_key(&retry_request_id) {
                                    return;
                                }
                                if let Some(owner_id) = queue.queued_request_id_for_dedup_key(&retry_key)
                                    && (is_metadata_retry || queued_pool_metadata.lock().contains_key(owner_id))
                                {
                                    continue;
                                }
                                let admission_decision =
                                    Self::admit_request_to_queue(&mut queue, retry_request.clone(), &retry_config, "retry", true);
                                let admission = admission_decision.result;
                                let should_notify = matches!(admission, HealAdmissionResult::Accepted)
                                    && retry_config.event_driven_scheduler_enable;
                                // Publish the terminal synchronously while the
                                // queue transition is protected. The subsequent
                                // queue -> retrying handoff retains the lock order
                                // used by operations_snapshot.
                                let displaced_request = admission_decision
                                    .displaced_request
                                    .as_ref()
                                    .filter(|request| !queued_pool_metadata.defer_displaced(request, &mut retrying));
                                let displaced_now = retry_runtime.now_system();
                                let displaced_terminal = displaced_request.map(|request| {
                                    record_displaced_terminal_at(&retry_displaced_terminals, request, displaced_now)
                                });
                                match admission {
                                    HealAdmissionResult::Accepted => {
                                        // Transfer ownership while holding queue -> retrying,
                                        // matching operations_snapshot's lock order.
                                        #[cfg(test)]
                                        pause_retry_ownership_transition(&retry_request_id, true).await;
                                        retrying.remove(&retry_request_id);
                                        drop(retrying);
                                        let displaced_task_id = displaced_request.map(|request| request.id.clone());
                                        drop(queue);
                                        if let (Some(displaced_task_id), Some(displaced_terminal)) =
                                            (displaced_task_id, displaced_terminal)
                                        {
                                            remove_displaced_task_aliases_at(
                                                &retry_task_aliases,
                                                &retry_displaced_terminals,
                                                &displaced_task_id,
                                                &displaced_terminal,
                                                displaced_now,
                                            )
                                            .await;
                                            remove_mrf_repair_notice_targets(
                                                &retry_mrf_repair_notice_targets,
                                                &displaced_task_id,
                                            );
                                        }
                                        retry_completed_heals.lock().await.remove(&retry_request_id);
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_QUEUE_ADMISSION,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_MANAGER,
                                            result = "retry_enqueued",
                                            request_id = %retry_request_id,
                                            priority = ?retry_priority,
                                            retry_attempt,
                                            retry_delay_ms = admission_delay.as_millis(),
                                            error = %retry_error,
                                            "Heal retry admission decided"
                                        );
                                        if should_notify {
                                            retry_notify.notify_one();
                                        }
                                        return;
                                    }
                                    HealAdmissionResult::Merged => {
                                        let merged_task_id =
                                            queue.queued_request_id_for_dedup_key(&retry_key).map(ToOwned::to_owned);
                                        retrying.remove(&retry_request_id);
                                        drop(retrying);
                                        drop(queue);
                                        if let Some(merged_task_id) = merged_task_id {
                                            move_mrf_repair_notice_targets(
                                                &retry_mrf_repair_notice_targets,
                                                &retry_request_id,
                                                &merged_task_id,
                                            );
                                        }
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_QUEUE_ADMISSION,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_MANAGER,
                                            request_id = %retry_request_id,
                                            priority = ?retry_priority,
                                            retry_attempt,
                                            result = "retry_merged_duplicate",
                                            "Heal retry admission decided"
                                        );
                                        return;
                                    }
                                    HealAdmissionResult::Full => {
                                        // admit_request_to_queue already logged the
                                        // rejection (context = "retry"); this repeats
                                        // every backoff cycle while the queue stays
                                        // full, so keep it at debug!.
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_QUEUE_ADMISSION,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_MANAGER,
                                            result = "retry_rejected_full",
                                            request_id = %retry_request_id,
                                            priority = ?retry_priority,
                                            retry_attempt,
                                            retry_delay_ms = admission_delay.as_millis(),
                                            "Heal retry admission decided"
                                        );
                                    }
                                    HealAdmissionResult::Dropped(reason) => {
                                        debug!(
                                            target: "rustfs::heal::manager",
                                            event = EVENT_HEAL_QUEUE_ADMISSION,
                                            component = LOG_COMPONENT_HEAL,
                                            subsystem = LOG_SUBSYSTEM_MANAGER,
                                            result = "retry_dropped",
                                            request_id = %retry_request_id,
                                            priority = ?retry_priority,
                                            retry_attempt,
                                            retry_delay_ms = admission_delay.as_millis(),
                                            reason = reason.as_str(),
                                            "Heal retry admission decided"
                                        );
                                    }
                                }
                                // Once the storage deadline has passed, queue
                                // pressure uses ordinary bounded admission
                                // backoff instead of repeating the grace wait.
                                grace_admission_backoff = recoverable_heal_retry_delay(retry_attempt);
                            }
                        });
                    }
                    notify_clone.notify_one();
                });
                tasks_started += 1;
            } else {
                delayed_by_mainline_throttle = mainline_pressure.is_some();
                break;
            }
        }

        // Update statistics for all started tasks
        let mut stats = statistics.write().await;
        stats.total_tasks += tasks_started as u64;
        stats.update_running_tasks(active_heals_guard.len() as u64);
        publish_active_heal_count(&active_heals_guard);
        publish_heal_queue_length(&queue);

        if delayed_by_mainline_throttle && let Some(pressure) = mainline_pressure {
            Self::record_mainline_throttle_delay(pressure, &config);
            Self::schedule_mainline_throttle_recheck(
                notify.clone(),
                config.mainline_max_sleep,
                parent,
                cancel_token.clone(),
                runtime.clone(),
            );
        }

        // Log queue status if items remain
        if !queue.is_empty() {
            let remaining = queue.len();
            if remaining > 10 {
                info!(
                    target: "rustfs::heal::manager",
                    event = EVENT_HEAL_QUEUE_STATE,
                    component = LOG_COMPONENT_HEAL,
                    subsystem = LOG_SUBSYSTEM_MANAGER,
                    queue_len = remaining,
                    active_tasks = active_heals_guard.len(),
                    state = "backlog_high",
                    "Heal queue backlog high"
                );
            }
        }
    }
}
pub(super) fn restore_displaced_pool_metadata(
    config: &HealConfig,
    active: &HashMap<String, Arc<HealTask>>,
    queue: &mut PriorityHealQueue,
    retrying: &mut HashMap<String, RetryingHeal>,
    metadata: &QueuedPoolMetadata,
) {
    let mut pending = metadata.lock();
    pending.deferred.retain(|id| {
        let Some(entry) = retrying.get(id) else {
            return false;
        };
        let set = heal_request_set_key(&entry.request);
        if queue.len() >= config.queue_size
            || active.values().any(|task| heal_request_set_key_for_task(task) == set)
            || queue.requests().any(|request| heal_request_set_key(request) == set)
            || retrying
                .values()
                .any(|other| other.request.id != *id && heal_request_set_key(&other.request) == set)
        {
            return true;
        }
        let admitted = HealManager::admit_request_to_queue(queue, entry.request.clone(), config, "unclean_pool_metadata", true);
        if admitted.result == HealAdmissionResult::Accepted {
            retrying.remove(id);
            return false;
        }
        true
    });
}

pub(super) fn heal_request_set_key(request: &HealRequest) -> Option<String> {
    match &request.heal_type {
        HealType::ErasureSet { set_disk_id, .. } => Some(set_disk_id.clone()),
        HealType::Object { .. } => request.options.set_key(),
        _ => None,
    }
}

pub(super) fn heal_request_type_label(request: &HealRequest) -> &'static str {
    request.heal_type.kind_label()
}

pub(super) fn heal_request_set_metric_label(request: &HealRequest) -> String {
    heal_request_set_key(request).unwrap_or_else(|| request.options.set_metric_label())
}

pub(super) fn record_scheduler_skip(set_label: &str) {
    counter!(
        "rustfs_heal_scheduler_skip_total",
        "reason" => "set_limit".to_string(),
        "set" => set_label.to_string()
    )
    .increment(1);
}

pub(super) fn update_task_running_metric_for_task(active_heals: &HashMap<String, Arc<HealTask>>, task: &HealTask) {
    let type_label = task.metric_type_label();
    let set_label = task.metric_set_label();
    let count = active_heals
        .values()
        .filter(|active_task| active_task.metric_type_label() == type_label && active_task.metric_set_label() == set_label)
        .count();

    gauge!(
        "rustfs_heal_task_running",
        "type" => type_label.to_string(),
        "set" => set_label
    )
    .set(count as f64);
}

pub(super) fn running_heal_set_counts(active_heals: &HashMap<String, Arc<HealTask>>) -> HashMap<String, usize> {
    let mut running = HashMap::new();
    for task in active_heals.values() {
        if let Some(set_key) = heal_request_set_key_for_task(task) {
            *running.entry(set_key).or_insert(0) += 1;
        }
    }
    running
}

fn remove_mrf_repair_notice_targets(registry: &Arc<StdMutex<HashMap<String, Vec<MrfRepairNoticeTarget>>>>, task_id: &str) {
    let targets = lock_mrf_repair_notice_targets(registry).remove(task_id);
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

fn take_mrf_repair_notice_targets(
    registry: &Arc<StdMutex<HashMap<String, Vec<MrfRepairNoticeTarget>>>>,
    task_id: &str,
) -> Vec<MrfRepairNoticeTarget> {
    lock_mrf_repair_notice_targets(registry).remove(task_id).unwrap_or_default()
}

fn move_mrf_repair_notice_targets(
    registry: &Arc<StdMutex<HashMap<String, Vec<MrfRepairNoticeTarget>>>>,
    from_task_id: &str,
    to_task_id: &str,
) {
    if from_task_id == to_task_id {
        return;
    }
    let mut registry = lock_mrf_repair_notice_targets(registry);
    let Some(moving) = registry.remove(from_task_id) else {
        return;
    };
    let targets = registry.entry(to_task_id.to_string()).or_default();
    for target in moving {
        if !targets.contains(&target) {
            targets.push(target);
        }
    }
}

fn release_mrf_repair_notice_targets(targets: &[MrfRepairNoticeTarget]) {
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

pub(super) fn mrf_verified_repair_event_for_target(
    target: &MrfRepairNoticeTarget,
    outcome: &crate::heal::outcome::HealObjectOutcome,
) -> Option<rustfs_common::mrf_channel::MrfVerifiedRepairEvent> {
    use crate::heal::outcome::{HealObjectDisposition, HealObjectKind};
    use rustfs_common::mrf_channel::{MrfKind, MrfVerifiedRepairDisposition};

    let disposition = match outcome.disposition {
        HealObjectDisposition::Repaired => MrfVerifiedRepairDisposition::Repaired,
        HealObjectDisposition::VerifiedHealthy => MrfVerifiedRepairDisposition::VerifiedHealthy,
        HealObjectDisposition::MetadataHealthy if target.kind == MrfKind::MetadataCorruption => {
            MrfVerifiedRepairDisposition::VerifiedHealthy
        }
        HealObjectDisposition::AuthoritativelyAbsent => MrfVerifiedRepairDisposition::AuthoritativelyAbsent,
        _ => return None,
    };
    let expected_kind = match target.kind {
        MrfKind::DecodeFailure => HealObjectKind::Decode,
        MrfKind::MetadataCorruption => HealObjectKind::Metadata,
        MrfKind::PartialWrite => HealObjectKind::Object,
        MrfKind::DeleteMarkerPurge => HealObjectKind::DeleteMarkerPurge,
    };
    if outcome.identity.kind != expected_kind
        || outcome.identity.bucket.as_str() != target.bucket.as_ref()
        || outcome.identity.object.as_str() != target.object.as_ref()
    {
        return None;
    }
    let version_id = (!matches!(target.kind, MrfKind::MetadataCorruption))
        .then_some(target.version_id)
        .flatten()
        .filter(|bytes| *bytes != [0; 16]);
    let expected_version = version_id.map(|bytes| uuid::Uuid::from_bytes(bytes).to_string());
    if outcome.identity.version_id != expected_version {
        return None;
    }
    let scope = (!matches!(target.kind, MrfKind::MetadataCorruption))
        .then_some(target.scope)
        .flatten();
    let expected_pool = scope.and_then(|scope| usize::try_from(scope.pool_index).ok());
    let expected_set = scope.and_then(|scope| usize::try_from(scope.set_index).ok());
    if outcome.identity.pool_index != expected_pool || outcome.identity.set_index != expected_set {
        return None;
    }
    let bucket_incarnation_id = outcome.identity.bucket_incarnation_id?;
    Some(rustfs_common::mrf_channel::MrfVerifiedRepairEvent {
        kind: target.kind,
        bucket: target.bucket.clone(),
        object: target.object.clone(),
        version_id,
        scope,
        delete_marker_purge: target.delete_marker_purge,
        lease: target.lease,
        bucket_incarnation_id,
        disposition,
    })
}

pub(super) fn publish_verified_mrf_repair_events(targets: &[MrfRepairNoticeTarget], completed: &CompletedHealStatus) {
    if completed.status != HealTaskStatus::Completed {
        return;
    }
    let Some(outcome) = completed.outcome.as_ref() else {
        return;
    };
    if outcome.execution != crate::heal::outcome::HealExecutionOutcome::Completed {
        return;
    }
    let mut published = false;
    for target in targets {
        if let Some(event) = outcome
            .objects
            .iter()
            .find_map(|object| mrf_verified_repair_event_for_target(target, object))
        {
            rustfs_common::mrf_channel::note_mrf_verified_repair(event);
            published = true;
        }
    }
    if published {
        crate::heal::mrf_queue::notify_mrf_durable_discharge();
    }
}

pub(super) fn unverified_legacy_mrf_event_for_target(
    target: &MrfRepairNoticeTarget,
    outcome: &crate::heal::outcome::HealObjectOutcome,
) -> Option<rustfs_common::mrf_channel::MrfUnverifiedLegacyEvent> {
    use crate::heal::outcome::{HealObjectDisposition, HealObjectKind};
    use rustfs_common::mrf_channel::MrfKind;

    let anchor = target.durable_anchor.as_ref()?;
    if target.kind != MrfKind::PartialWrite || outcome.disposition != HealObjectDisposition::Unknown {
        return None;
    }
    let version_id = target.version_id.filter(|bytes| *bytes != [0; 16]);
    let expected_version = version_id.map(|bytes| uuid::Uuid::from_bytes(bytes).to_string());
    let expected_pool = target.scope.and_then(|scope| usize::try_from(scope.pool_index).ok());
    let expected_set = target.scope.and_then(|scope| usize::try_from(scope.set_index).ok());
    if anchor.kind != target.kind
        || anchor.bucket != target.bucket
        || anchor.object != target.object
        || anchor.version_id != version_id
        || anchor.scope != target.scope
        || Some(anchor.lease) != target.lease
        || outcome.identity.kind != HealObjectKind::Object
        || outcome.identity.bucket != target.bucket.as_ref()
        || outcome.identity.object != target.object.as_ref()
        || outcome.identity.version_id != expected_version
        || outcome.identity.pool_index != expected_pool
        || outcome.identity.set_index != expected_set
        || outcome.identity.bucket_incarnation_id != Some(anchor.bucket_incarnation_id)
    {
        return None;
    }
    Some(rustfs_common::mrf_channel::MrfUnverifiedLegacyEvent { anchor: anchor.clone() })
}

pub(super) fn publish_unverified_legacy_mrf_events(
    targets: &[MrfRepairNoticeTarget],
    completed: &CompletedHealStatus,
    result: &Result<()>,
) {
    use crate::heal::outcome::HealExecutionOutcome;

    if !matches!(result, Err(Error::LegacyMrfUnverified { .. }))
        || !matches!(completed.status, HealTaskStatus::Completed | HealTaskStatus::Failed { .. })
    {
        return;
    }
    let Some(outcome) = completed.outcome.as_ref() else {
        return;
    };
    if outcome.execution != HealExecutionOutcome::Completed {
        return;
    }
    let mut published = false;
    for target in targets {
        if let Some(event) = outcome
            .objects
            .iter()
            .find_map(|object| unverified_legacy_mrf_event_for_target(target, object))
        {
            rustfs_common::mrf_channel::note_mrf_unverified_legacy(event);
            published = true;
        }
    }
    if published {
        crate::heal::mrf_queue::notify_mrf_durable_discharge();
    }
}

pub(super) fn heal_request_set_key_for_task(task: &HealTask) -> Option<String> {
    match &task.heal_type {
        HealType::ErasureSet { set_disk_id, .. } => Some(set_disk_id.clone()),
        HealType::Object { .. } => task.options.set_key(),
        _ => None,
    }
}

pub(super) fn prune_completed_heal_statuses_at(completed_heals: &mut HashMap<String, Arc<CompletedHealStatus>>, now: SystemTime) {
    completed_heals.retain(|_, completed| completed.retained_at(now));
    let entry_bytes = |key: &String, value: &Arc<CompletedHealStatus>| {
        key.capacity()
            .saturating_add(size_of::<(String, Arc<CompletedHealStatus>)>())
            .saturating_add(value.retained_bytes())
    };
    let mut bytes = completed_heals
        .iter()
        .fold(0usize, |total, (key, value)| total.saturating_add(entry_bytes(key, value)));
    while completed_heals.len() > MAX_COMPLETED_HEAL_TOKENS || bytes > MAX_COMPLETED_HEAL_BYTES {
        let Some(oldest) = completed_heals
            .iter()
            .min_by(|(left_id, left), (right_id, right)| {
                left.completed_at.cmp(&right.completed_at).then_with(|| left_id.cmp(right_id))
            })
            .map(|(_, value)| Arc::clone(value))
        else {
            break;
        };
        completed_heals.retain(|key, value| {
            if Arc::ptr_eq(value, &oldest) {
                bytes = bytes.saturating_sub(entry_bytes(key, value));
                false
            } else {
                true
            }
        });
    }
}

pub(super) fn can_schedule_request(
    request: &HealRequest,
    running_per_set: &HashMap<String, usize>,
    max_concurrent_per_set: usize,
) -> bool {
    match heal_request_set_key(request) {
        Some(set_key) => running_per_set.get(&set_key).copied().unwrap_or(0) < max_concurrent_per_set,
        None => true,
    }
}
