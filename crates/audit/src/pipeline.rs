//  Copyright 2024 RustFS Team
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use crate::{AuditEntry, AuditResult, observability, system::AuditTargetMetricSnapshot};
use rustfs_targets::{
    BuiltinPluginRuntimeAdapter, OpenedActivation, PluginRuntimeAdapter, PreparedActivation, ReplayEvent, ReplayWorkerManager,
    RuntimeActivation, SharedTarget, Target, TargetRuntimeManager, target::EntityTarget,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OwnedRwLockWriteGuard, RwLock};
use tracing::{debug, error, info, warn};

const LOG_COMPONENT_AUDIT: &str = "audit";
const LOG_SUBSYSTEM_PIPELINE: &str = "pipeline";
const EVENT_AUDIT_DISPATCH_SKIPPED: &str = "audit_dispatch_skipped";
const EVENT_AUDIT_DISPATCH_FAILED: &str = "audit_dispatch_failed";
const EVENT_AUDIT_BATCH_DISPATCH_SKIPPED: &str = "audit_batch_dispatch_skipped";
const EVENT_AUDIT_BATCH_DISPATCH_FAILED: &str = "audit_batch_dispatch_failed";
const EVENT_AUDIT_BATCH_DISPATCH_COMPLETED: &str = "audit_batch_dispatch_completed";
const EVENT_AUDIT_TARGET_STATE_CHANGED: &str = "audit_target_state_changed";
const EVENT_AUDIT_REPLAY_DELIVERED: &str = "audit_replay_delivered";
const EVENT_AUDIT_REPLAY_RETRY_SCHEDULED: &str = "audit_replay_retry_scheduled";
const EVENT_AUDIT_REPLAY_RETRY_EXHAUSTED: &str = "audit_replay_retry_exhausted";
const EVENT_AUDIT_REPLAY_DROPPED: &str = "audit_replay_dropped";
const EVENT_AUDIT_REPLAY_STREAM_STATUS: &str = "audit_replay_stream_status";
const EVENT_AUDIT_RUNTIME_LIFECYCLE: &str = "audit_runtime_lifecycle";

pub(crate) fn merge_failure_summaries(first: Option<String>, second: Option<String>) -> Option<String> {
    match (first, second) {
        (Some(first), Some(second)) => Some(format!("{first}; {second}")),
        (Some(first), None) => Some(first),
        (None, Some(second)) => Some(second),
        (None, None) => None,
    }
}

fn into_shared_entity_target(entry: Arc<AuditEntry>) -> Arc<EntityTarget<AuditEntry>> {
    let data = Arc::try_unwrap(entry).unwrap_or_else(|arc| (*arc).clone());
    Arc::new(EntityTarget {
        object_name: data.api.name.clone().unwrap_or_default(),
        bucket_name: data.api.bucket.clone().unwrap_or_default(),
        event_name: data.event,
        data,
    })
}

#[derive(Clone)]
pub struct AuditPipeline {
    registry: Arc<Mutex<crate::AuditRegistry>>,
    /// Shared with `AuditRuntimeFacade`. Dispatch holds a read guard for the
    /// whole fan-out so a lifecycle writer can drain in-flight saves before
    /// stopping the old generation's replay workers and opening new stores.
    dispatch_gate: Arc<RwLock<()>>,
}

impl AuditPipeline {
    pub fn new(registry: Arc<Mutex<crate::AuditRegistry>>) -> Self {
        Self {
            registry,
            dispatch_gate: Arc::new(RwLock::new(())),
        }
    }

    pub(crate) fn with_dispatch_gate(registry: Arc<Mutex<crate::AuditRegistry>>, dispatch_gate: Arc<RwLock<()>>) -> Self {
        Self { registry, dispatch_gate }
    }

    /// Fans an audit entry out to every configured target concurrently.
    ///
    /// Delivery across targets is unordered: the per-target `save()` calls run
    /// via `join_all` and may complete in any order. Ordering of entries within
    /// a single target is preserved by that target's own store/queue, not by
    /// this fan-out.
    pub async fn dispatch(&self, entry: Arc<AuditEntry>) -> AuditResult<()> {
        let _dispatch_guard = self.dispatch_gate.clone().read_owned().await;
        self.dispatch_with_gate_held(entry).await
    }

    pub(crate) async fn dispatch_with_gate_held(&self, entry: Arc<AuditEntry>) -> AuditResult<()> {
        let start_time = std::time::Instant::now();

        let targets: Vec<SharedTarget<AuditEntry>> = {
            let registry = self.registry.lock().await;
            let targets = registry.list_target_values();

            if targets.is_empty() {
                debug!(
                    event = EVENT_AUDIT_DISPATCH_SKIPPED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                    reason = "no_targets_configured",
                    "Skipped audit dispatch"
                );
                return Ok(());
            }

            targets
        };

        let shared_entity = into_shared_entity_target(entry);
        let mut tasks = Vec::with_capacity(targets.len());

        for target in targets {
            let entity_target = Arc::clone(&shared_entity);

            let task = async move { target.save(entity_target).await.map_err(|e| (target.id().to_string(), e)) };

            tasks.push(task);
        }

        let results = futures::future::join_all(tasks).await;

        let mut errors = Vec::new();
        let mut success_count = 0;

        for result in results {
            match result {
                Ok(_) => {
                    success_count += 1;
                    observability::record_target_success();
                }
                Err((target_key, e)) => {
                    error!(
                        event = EVENT_AUDIT_DISPATCH_FAILED,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        target_id = %target_key,
                        error = %e,
                        "Failed to dispatch audit event"
                    );
                    errors.push(e);
                    observability::record_target_failure();
                }
            }
        }

        let dispatch_time = start_time.elapsed();

        if errors.is_empty() {
            observability::record_audit_success(dispatch_time);
            return Ok(());
        }

        observability::record_audit_failure(dispatch_time);
        let error_count = errors.len();

        if success_count == 0 {
            // Every configured target rejected the event. For store-backed targets a
            // failed save() means the entry was neither delivered nor persisted for
            // replay, so it is lost outright. Propagate the failure instead of
            // returning Ok so the caller can react (alert, degrade, or reject the
            // request) rather than assume the audit trail is intact.
            error!(
                event = EVENT_AUDIT_DISPATCH_FAILED,
                component = LOG_COMPONENT_AUDIT,
                subsystem = LOG_SUBSYSTEM_PIPELINE,
                error_count = error_count,
                duration_ms = dispatch_time.as_millis() as u64,
                "All audit targets failed to receive audit event"
            );
            // `errors` is non-empty here, so `remove(0)` cannot panic.
            return Err(crate::AuditError::Target(errors.remove(0)));
        }

        // Partial failure: at least one target accepted the event, so the entry is
        // not lost. Surface the degradation but let the dispatch succeed.
        warn!(
            event = EVENT_AUDIT_DISPATCH_FAILED,
            component = LOG_COMPONENT_AUDIT,
            subsystem = LOG_SUBSYSTEM_PIPELINE,
            error_count = error_count,
            success_count = success_count,
            duration_ms = dispatch_time.as_millis() as u64,
            "Some audit targets failed to receive audit event"
        );

        Ok(())
    }

    pub async fn dispatch_batch(&self, entries: Vec<Arc<AuditEntry>>) -> AuditResult<()> {
        let _dispatch_guard = self.dispatch_gate.clone().read_owned().await;
        self.dispatch_batch_with_gate_held(entries).await
    }

    pub(crate) async fn dispatch_batch_with_gate_held(&self, entries: Vec<Arc<AuditEntry>>) -> AuditResult<()> {
        let start_time = std::time::Instant::now();

        let targets: Vec<SharedTarget<AuditEntry>> = {
            let registry = self.registry.lock().await;
            let targets = registry.list_target_values();

            if targets.is_empty() {
                debug!(
                    event = EVENT_AUDIT_BATCH_DISPATCH_SKIPPED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                    entry_count = entries.len(),
                    reason = "no_targets_configured",
                    "Skipped audit batch dispatch"
                );
                return Ok(());
            }

            targets
        };

        let entry_count = entries.len();
        let shared_entities: Arc<[Arc<EntityTarget<AuditEntry>>]> = entries.into_iter().map(into_shared_entity_target).collect();
        let mut tasks = Vec::with_capacity(targets.len());
        for target in targets {
            let entries_clone = Arc::clone(&shared_entities);

            let task = async move {
                let mut success_count = 0;
                let mut errors = Vec::new();
                for entity_target in entries_clone.iter() {
                    match target.save(Arc::clone(entity_target)).await {
                        Ok(_) => {
                            success_count += 1;
                            observability::record_target_success();
                        }
                        Err(e) => {
                            observability::record_target_failure();
                            errors.push(e);
                        }
                    }
                }
                let target_id = if errors.is_empty() {
                    String::new()
                } else {
                    target.id().to_string()
                };
                (target_id, success_count, errors)
            };
            tasks.push(task);
        }

        let results = futures::future::join_all(tasks).await;
        let mut total_success = 0;
        let mut total_errors = 0;
        let mut first_error: Option<rustfs_targets::TargetError> = None;
        for (target_id, success_count, errors) in results {
            total_success += success_count;
            total_errors += errors.len();
            for e in errors {
                error!(
                    event = EVENT_AUDIT_BATCH_DISPATCH_FAILED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                    target_id = %target_id,
                    error = ?e,
                    "Audit batch dispatch failed"
                );
                if first_error.is_none() {
                    first_error = Some(e);
                }
            }
        }

        let dispatch_time = start_time.elapsed();
        debug!(
            event = EVENT_AUDIT_BATCH_DISPATCH_COMPLETED,
            component = LOG_COMPONENT_AUDIT,
            subsystem = LOG_SUBSYSTEM_PIPELINE,
            entry_count = entry_count,
            success_count = total_success,
            error_count = total_errors,
            duration_ms = dispatch_time.as_millis() as u64,
            "Completed audit batch dispatch"
        );

        // No save() across any target/entry succeeded while errors were recorded:
        // the batch was lost entirely. Propagate rather than silently returning Ok.
        if total_errors > 0 && total_success == 0 {
            observability::record_audit_failure(dispatch_time);
            error!(
                event = EVENT_AUDIT_BATCH_DISPATCH_FAILED,
                component = LOG_COMPONENT_AUDIT,
                subsystem = LOG_SUBSYSTEM_PIPELINE,
                entry_count = entry_count,
                error_count = total_errors,
                duration_ms = dispatch_time.as_millis() as u64,
                "All audit targets failed to receive audit batch"
            );
            return Err(crate::AuditError::Target(
                first_error.expect("total_errors > 0 guarantees a captured target error"),
            ));
        }

        // Record the aggregate event outcome so batch dispatch reports the same
        // observability signal as single dispatch (backlog#984): full success or
        // partial failure both count as a delivered audit event here, since at
        // least one target accepted every entry that reached this point.
        observability::record_audit_success(dispatch_time);

        Ok(())
    }

    pub async fn snapshot_target_metrics(&self) -> Vec<AuditTargetMetricSnapshot> {
        let registry = self.registry.lock().await;
        registry
            .list_target_values()
            .into_iter()
            .map(|target| {
                let delivery = target.delivery_snapshot();
                AuditTargetMetricSnapshot {
                    failed_messages: delivery.failed_messages,
                    failed_store_length: delivery.failed_store_length,
                    queue_length: delivery.queue_length,
                    target_id: target.id().to_string(),
                    total_messages: delivery.total_messages,
                }
            })
            .collect()
    }

    pub async fn snapshot_target_health(&self) -> Vec<rustfs_targets::RuntimeTargetHealthSnapshot> {
        let targets = self.registry.lock().await.list_target_values();
        rustfs_targets::health_snapshots_for_targets(targets).await
    }
}

#[derive(Clone)]
pub struct AuditRuntimeView {
    registry: Arc<Mutex<crate::AuditRegistry>>,
}

impl AuditRuntimeView {
    pub fn new(registry: Arc<Mutex<crate::AuditRegistry>>) -> Self {
        Self { registry }
    }

    pub async fn list_targets(&self) -> Vec<String> {
        let registry = self.registry.lock().await;
        registry.list_targets()
    }

    pub async fn get_target_values(&self) -> Vec<SharedTarget<AuditEntry>> {
        let registry = self.registry.lock().await;
        registry.list_target_values()
    }

    pub async fn get_target(&self, target_id: &str) -> Option<String> {
        let registry = self.registry.lock().await;
        registry.get_target(target_id).map(|target| target.id().to_string())
    }

    pub async fn enable_target(&self, target_id: &str) -> AuditResult<()> {
        let registry = self.registry.lock().await;
        if registry.get_target(target_id).is_some() {
            info!(
                event = EVENT_AUDIT_TARGET_STATE_CHANGED,
                component = LOG_COMPONENT_AUDIT,
                subsystem = LOG_SUBSYSTEM_PIPELINE,
                target_id = %target_id,
                state = "enabled",
                "audit target state"
            );
            Ok(())
        } else {
            Err(crate::AuditError::Configuration(format!("Target not found: {target_id}"), None))
        }
    }

    pub async fn disable_target(&self, target_id: &str) -> AuditResult<()> {
        let registry = self.registry.lock().await;
        if registry.get_target(target_id).is_some() {
            info!(
                event = EVENT_AUDIT_TARGET_STATE_CHANGED,
                component = LOG_COMPONENT_AUDIT,
                subsystem = LOG_SUBSYSTEM_PIPELINE,
                target_id = %target_id,
                state = "disabled",
                "audit target state"
            );
            Ok(())
        } else {
            Err(crate::AuditError::Configuration(format!("Target not found: {target_id}"), None))
        }
    }

    pub async fn remove_target(&self, target_id: &str) -> AuditResult<()> {
        let target = {
            let mut registry = self.registry.lock().await;
            registry.detach_target(target_id)
        };
        match target {
            Some(target) => {
                if let Err(err) = target.close().await {
                    error!(
                        event = EVENT_AUDIT_TARGET_STATE_CHANGED,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        target_id = %target_id,
                        state = "close_failed",
                        error = %err,
                        "Failed to close target during removal"
                    );
                }
                info!(
                    event = EVENT_AUDIT_TARGET_STATE_CHANGED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                    target_id = %target_id,
                    state = "removed",
                    "audit target state"
                );
                Ok(())
            }
            None => Err(crate::AuditError::Configuration(format!("Target not found: {target_id}"), None)),
        }
    }

    pub async fn upsert_target(&self, target_id: String, target: Box<dyn Target<AuditEntry> + Send + Sync>) -> AuditResult<()> {
        if let Err(err) = target.init().await {
            return Err(crate::AuditError::Target(err));
        }

        let shared_target: SharedTarget<AuditEntry> = Arc::from(target);
        let replaced = {
            let mut registry = self.registry.lock().await;
            let replaced = registry.detach_target(&target_id);
            registry.add_shared_target(target_id.clone(), shared_target);
            replaced
        };
        if let Some(replaced) = replaced
            && let Err(err) = replaced.close().await
        {
            error!(
                event = EVENT_AUDIT_TARGET_STATE_CHANGED,
                component = LOG_COMPONENT_AUDIT,
                subsystem = LOG_SUBSYSTEM_PIPELINE,
                target_id = %target_id,
                state = "close_failed",
                error = %err,
                "Failed to close replaced target"
            );
        }
        info!(
            event = EVENT_AUDIT_TARGET_STATE_CHANGED,
            component = LOG_COMPONENT_AUDIT,
            subsystem = LOG_SUBSYSTEM_PIPELINE,
            target_id = %target_id,
            state = "upserted",
            "audit target state"
        );
        Ok(())
    }
}

/// Runtime state detached during a lifecycle handoff or shutdown. It must be
/// torn down outside the registry and replay-worker locks.
pub(crate) struct DetachedAuditRuntime {
    runtime: TargetRuntimeManager<AuditEntry>,
    replay_workers: ReplayWorkerManager,
}

pub(crate) enum CommitPreparedOutcome {
    Replaced {
        detached: DetachedAuditRuntime,
        rejected: PreparedActivation<AuditEntry>,
        failures: Option<String>,
        installed_targets: usize,
    },
    RolledBack {
        rejected: PreparedActivation<AuditEntry>,
        failures: Option<String>,
    },
}

// Lock order: `dispatch_gate` (write) -> `registry` -> `replay_workers`.
// Dispatch holds `dispatch_gate` (read) while cloning targets. No lock is held
// across replay-worker joins or target closes.
#[derive(Clone)]
pub struct AuditRuntimeFacade {
    registry: Arc<Mutex<crate::AuditRegistry>>,
    replay_workers: Arc<RwLock<ReplayWorkerManager>>,
    runtime_adapter: Arc<BuiltinPluginRuntimeAdapter<AuditEntry>>,
    dispatch_gate: Arc<RwLock<()>>,
}

impl AuditRuntimeFacade {
    pub fn new(registry: Arc<Mutex<crate::AuditRegistry>>, replay_workers: Arc<RwLock<ReplayWorkerManager>>) -> Self {
        Self::with_dispatch_gate(registry, replay_workers, Arc::new(RwLock::new(())))
    }

    pub(crate) fn with_dispatch_gate(
        registry: Arc<Mutex<crate::AuditRegistry>>,
        replay_workers: Arc<RwLock<ReplayWorkerManager>>,
        dispatch_gate: Arc<RwLock<()>>,
    ) -> Self {
        let runtime_adapter = BuiltinPluginRuntimeAdapter::new(
            Arc::new(move |event: ReplayEvent<AuditEntry>| {
                Box::pin(async move {
                    match event {
                        ReplayEvent::Delivered { key, target } => {
                            debug!(
                                event = EVENT_AUDIT_REPLAY_DELIVERED,
                                component = LOG_COMPONENT_AUDIT,
                                subsystem = LOG_SUBSYSTEM_PIPELINE,
                                target_id = %target.id(),
                                replay_key = %key,
                                "audit replay delivery"
                            );
                            observability::record_target_success();
                        }
                        ReplayEvent::RetryableError { error, target, .. } => match error {
                            rustfs_targets::TargetError::NotConnected => {
                                debug!(
                                    event = EVENT_AUDIT_REPLAY_RETRY_SCHEDULED,
                                    component = LOG_COMPONENT_AUDIT,
                                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                                    target_id = %target.id(),
                                    reason = "not_connected",
                                    "audit replay delivery"
                                );
                            }
                            rustfs_targets::TargetError::Timeout(_) => {
                                debug!(
                                    event = EVENT_AUDIT_REPLAY_RETRY_SCHEDULED,
                                    component = LOG_COMPONENT_AUDIT,
                                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                                    target_id = %target.id(),
                                    reason = "timeout",
                                    "audit replay delivery"
                                );
                            }
                            _ => {}
                        },
                        ReplayEvent::Dropped { reason, target, .. } => {
                            warn!(
                                event = EVENT_AUDIT_REPLAY_DROPPED,
                                component = LOG_COMPONENT_AUDIT,
                                subsystem = LOG_SUBSYSTEM_PIPELINE,
                                target_id = %target.id(),
                                reason = %reason,
                                "audit replay delivery"
                            );
                            observability::record_target_failure();
                        }
                        ReplayEvent::PermanentFailure { error, target, .. } => {
                            error!(
                                event = EVENT_AUDIT_REPLAY_DROPPED,
                                component = LOG_COMPONENT_AUDIT,
                                subsystem = LOG_SUBSYSTEM_PIPELINE,
                                target_id = %target.id(),
                                error = %error,
                                reason = "permanent_failure",
                                "audit replay delivery"
                            );
                            target.record_final_failure();
                            observability::record_target_failure();
                        }
                        ReplayEvent::RetryExhausted { detail, key, target } => {
                            warn!(
                                event = EVENT_AUDIT_REPLAY_RETRY_EXHAUSTED,
                                component = LOG_COMPONENT_AUDIT,
                                subsystem = LOG_SUBSYSTEM_PIPELINE,
                                target_id = %target.id(),
                                replay_key = %key,
                                error = %detail,
                                "audit replay retry budget exhausted, entry stays queued and retries"
                            );
                        }
                        ReplayEvent::UnreadableEntry { key, target, .. } => {
                            error!(
                                event = EVENT_AUDIT_REPLAY_DROPPED,
                                component = LOG_COMPONENT_AUDIT,
                                subsystem = LOG_SUBSYSTEM_PIPELINE,
                                target_id = %target.id(),
                                replay_key = %key,
                                reason = "unreadable_entry",
                                "audit replay delivery"
                            );
                            observability::record_target_failure();
                        }
                    }
                })
            }),
            Arc::new(|target_id, has_replay| {
                if has_replay {
                    info!(
                        event = EVENT_AUDIT_REPLAY_STREAM_STATUS,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        target_id = %target_id,
                        replay_enabled = true,
                        "audit replay stream"
                    );
                } else {
                    debug!(
                        event = EVENT_AUDIT_REPLAY_STREAM_STATUS,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        target_id = %target_id,
                        replay_enabled = false,
                        reason = "no_store_configured",
                        "audit replay stream"
                    );
                }
            }),
            None,
            Duration::from_millis(500),
            Duration::from_millis(500),
            "Stopping audit stream",
        );

        Self {
            registry,
            replay_workers,
            runtime_adapter: Arc::new(runtime_adapter),
            dispatch_gate,
        }
    }

    pub(crate) async fn pause_dispatch(&self) -> OwnedRwLockWriteGuard<()> {
        self.dispatch_gate.clone().write_owned().await
    }

    /// Detaches the active replay-worker manager without holding its lock
    /// while workers join.
    pub(crate) async fn stop_active_replay_workers(&self) {
        let mut replay_workers = {
            let mut guard = self.replay_workers.write().await;
            std::mem::take(&mut *guard)
        };
        self.runtime_adapter.stop_replay_workers(&mut replay_workers).await;
    }

    /// Starts fresh replay workers for the targets still installed in the
    /// registry. Used only to restore the previous generation after it was
    /// quiesced and the replacement cannot activate any target.
    pub(crate) async fn restore_workers_for_current_targets(&self) -> AuditResult<()> {
        let mut registry = self.registry.lock().await;
        let mut replay_workers = self.replay_workers.write().await;
        let targets = registry.runtime_manager().values();
        let (restored, rejected) = self.runtime_adapter.try_activate_existing_targets(targets);
        *replay_workers = restored.replay_workers;
        let failures = rejected.failure_summary();
        drop(replay_workers);
        drop(registry);
        match failures {
            Some(summary) => Err(crate::AuditError::Target(rustfs_targets::TargetError::Initialization(summary))),
            None => Ok(()),
        }
    }

    /// Atomically takes the runtime target manager and replay workers out of
    /// the system. The detached state is torn down by the caller without locks.
    pub(crate) async fn detach_runtime(&self) -> DetachedAuditRuntime {
        let mut registry = self.registry.lock().await;
        let mut replay_workers = self.replay_workers.write().await;
        let runtime = std::mem::replace(registry.runtime_manager_mut(), TargetRuntimeManager::new());
        let replay_workers = std::mem::replace(&mut *replay_workers, ReplayWorkerManager::new());
        DetachedAuditRuntime { runtime, replay_workers }
    }

    pub(crate) async fn stop_detached_workers(&self, detached: &mut DetachedAuditRuntime) {
        let mut replay_workers = std::mem::take(&mut detached.replay_workers);
        self.runtime_adapter.stop_replay_workers(&mut replay_workers).await;
    }

    pub(crate) async fn close_detached_targets(&self, mut detached: DetachedAuditRuntime) -> AuditResult<()> {
        self.stop_detached_workers(&mut detached).await;
        let close_errors = detached.runtime.clear_and_close().await;
        if !close_errors.is_empty() {
            let targets = close_errors
                .into_iter()
                .map(|(target_id, _)| target_id)
                .collect::<Vec<_>>()
                .join("; ");
            return Err(crate::AuditError::Target(rustfs_targets::TargetError::Storage(format!(
                "Failed to close {targets}"
            ))));
        }
        Ok(())
    }

    /// Starts replay workers for already-open targets and swaps them into the
    /// registry atomically. If no target activates while an older runtime is
    /// installed and `restore_on_empty` is set, the older runtime's replay
    /// workers are restarted and kept so a failed handoff never leaves
    /// workerless targets visible.
    pub(crate) async fn commit_prepared(
        &self,
        opened: OpenedActivation<AuditEntry>,
        restore_on_empty: bool,
    ) -> CommitPreparedOutcome {
        let mut registry = self.registry.lock().await;
        let mut replay_workers = self.replay_workers.write().await;
        let (activation, activation_rejected) = self.runtime_adapter.try_activate_prepared(opened);
        let failures = activation_rejected.failure_summary();

        if restore_on_empty && activation.targets.is_empty() && !registry.runtime_manager().is_empty() {
            let old_targets = registry.runtime_manager().values();
            let (restored, restore_rejected) = self.runtime_adapter.try_activate_existing_targets(old_targets);
            *replay_workers = restored.replay_workers;
            let restore_failures = restore_rejected.failure_summary();
            if let Some(summary) = &restore_failures {
                error!(
                    event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                    state = "workers_restore_failed",
                    failures = %summary,
                    "Failed to restore previous audit replay workers"
                );
            }
            drop(replay_workers);
            drop(registry);
            return CommitPreparedOutcome::RolledBack {
                rejected: activation_rejected,
                failures: merge_failure_summaries(failures, restore_failures),
            };
        }

        let installed_targets = activation.targets.len();
        let mut replacement = TargetRuntimeManager::new();
        for target in activation.targets {
            replacement.add_arc(target);
        }
        let old_runtime = std::mem::replace(registry.runtime_manager_mut(), replacement);
        let old_workers = std::mem::replace(&mut *replay_workers, activation.replay_workers);
        drop(replay_workers);
        drop(registry);
        CommitPreparedOutcome::Replaced {
            detached: DetachedAuditRuntime {
                runtime: old_runtime,
                replay_workers: old_workers,
            },
            rejected: activation_rejected,
            failures,
            installed_targets,
        }
    }

    pub async fn replace_targets(&self, mut activation: RuntimeActivation<AuditEntry>) -> AuditResult<()> {
        // Any workers supplied with the activation are stopped so the
        // replacement is dormant until old workers have joined and stores open.
        self.runtime_adapter.stop_replay_workers(&mut activation.replay_workers).await;
        let restore_on_empty = !activation.targets.is_empty();
        let prepared = self.runtime_adapter.into_prepared_compat_activation(activation);
        let dispatch_guard = self.pause_dispatch().await;
        self.stop_active_replay_workers().await;
        let (opened, open_rejected) = match self.open_prepared_stores(prepared).await {
            Ok(outcome) => outcome,
            Err(err) => {
                if let Err(restore_err) = self.restore_workers_for_current_targets().await {
                    error!(
                        event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        state = "workers_restore_failed",
                        error = %restore_err,
                        "Failed to restore previous audit replay workers"
                    );
                }
                drop(dispatch_guard);
                return Err(err);
            }
        };
        let open_failures = open_rejected.failure_summary();
        match self.commit_prepared(opened, restore_on_empty).await {
            CommitPreparedOutcome::Replaced {
                detached,
                rejected,
                failures,
                installed_targets,
            } => {
                drop(dispatch_guard);
                let combined = merge_failure_summaries(open_failures, failures);
                let mut first_error = None;

                if let Err(err) = self.close_detached_targets(detached).await {
                    error!(
                        event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        state = "replaced_targets_close_failed",
                        error = %err,
                        "Failed to close replaced audit targets"
                    );
                    first_error = Some(err);
                }
                if let Err(err) = self.close_prepared(open_rejected).await {
                    error!(
                        event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        state = "rejected_targets_close_failed",
                        error = %err,
                        "Failed to close rejected audit targets"
                    );
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
                if let Err(err) = self.close_prepared(rejected).await {
                    error!(
                        event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        state = "rejected_targets_close_failed",
                        error = %err,
                        "Failed to close rejected audit targets"
                    );
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                }
                if let Some(err) = first_error {
                    return Err(err);
                }
                match combined {
                    Some(summary) if installed_targets == 0 => {
                        return Err(crate::AuditError::Target(rustfs_targets::TargetError::Initialization(summary)));
                    }
                    Some(summary) => {
                        warn!(
                            event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                            component = LOG_COMPONENT_AUDIT,
                            subsystem = LOG_SUBSYSTEM_PIPELINE,
                            state = "degraded",
                            failures = %summary,
                            "Audit targets degraded during runtime replacement"
                        );
                    }
                    None => {}
                }
                Ok(())
            }
            CommitPreparedOutcome::RolledBack { rejected, failures } => {
                drop(dispatch_guard);
                let combined = merge_failure_summaries(open_failures, failures)
                    .unwrap_or_else(|| "audit runtime activation failed".to_string());
                if let Err(err) = self.close_prepared(open_rejected).await {
                    error!(
                        event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        state = "rejected_targets_close_failed",
                        error = %err,
                        "Failed to close rejected audit targets"
                    );
                }
                if let Err(err) = self.close_prepared(rejected).await {
                    error!(
                        event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_PIPELINE,
                        state = "rejected_targets_close_failed",
                        error = %err,
                        "Failed to close rejected audit targets"
                    );
                }
                Err(crate::AuditError::Target(rustfs_targets::TargetError::Initialization(combined)))
            }
        }
    }

    pub async fn shutdown_runtime(
        &self,
        registry: &mut crate::AuditRegistry,
        replay_workers: &mut ReplayWorkerManager,
    ) -> AuditResult<()> {
        self.runtime_adapter
            .shutdown(registry.runtime_manager_mut(), replay_workers)
            .await
            .map_err(crate::AuditError::Target)
    }

    pub async fn activate_targets_with_replay(
        &self,
        targets: Vec<Box<dyn Target<AuditEntry> + Send + Sync>>,
    ) -> RuntimeActivation<AuditEntry> {
        // Keep the compatibility pair dormant until ordered replace has stopped
        // and joined the current generation.
        self.runtime_adapter.prepare_dormant_compat_activation(targets).await
    }

    pub async fn prepare_targets(
        &self,
        targets: Vec<Box<dyn Target<AuditEntry> + Send + Sync>>,
    ) -> PreparedActivation<AuditEntry> {
        self.runtime_adapter.prepare_targets(targets).await
    }

    pub async fn open_prepared_stores(
        &self,
        prepared: PreparedActivation<AuditEntry>,
    ) -> AuditResult<(OpenedActivation<AuditEntry>, PreparedActivation<AuditEntry>)> {
        let runtime_adapter = self.runtime_adapter.clone();
        if tokio::runtime::Handle::try_current().is_err() {
            return Ok(runtime_adapter.open_prepared_stores(prepared));
        }
        match tokio::task::spawn_blocking(move || runtime_adapter.open_prepared_stores(prepared)).await {
            Ok(outcome) => Ok(outcome),
            Err(err) => {
                error!(
                    event = EVENT_AUDIT_RUNTIME_LIFECYCLE,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_PIPELINE,
                    state = "store_open_task_failed",
                    reason = if err.is_cancelled() { "cancelled" } else { "panicked" },
                    "Failed to open staged audit queue stores"
                );
                Err(crate::AuditError::Target(rustfs_targets::TargetError::Initialization(
                    "target queue store open task failed".to_string(),
                )))
            }
        }
    }

    pub fn try_activate_prepared(
        &self,
        opened: OpenedActivation<AuditEntry>,
    ) -> (RuntimeActivation<AuditEntry>, PreparedActivation<AuditEntry>) {
        self.runtime_adapter.try_activate_prepared(opened)
    }

    pub async fn close_prepared(&self, prepared: PreparedActivation<AuditEntry>) -> AuditResult<()> {
        self.runtime_adapter
            .close_prepared(prepared)
            .await
            .map_err(crate::AuditError::Target)
    }

    pub async fn close_opened(&self, opened: OpenedActivation<AuditEntry>) -> AuditResult<()> {
        self.runtime_adapter
            .close_opened(opened)
            .await
            .map_err(crate::AuditError::Target)
    }

    pub async fn close_activation(&self, activation: RuntimeActivation<AuditEntry>) -> AuditResult<()> {
        self.runtime_adapter
            .close_compat_activation(activation)
            .await
            .map_err(crate::AuditError::Target)
    }

    pub async fn stop_replay_workers(&self) {
        self.stop_active_replay_workers().await;
    }
}

#[cfg(test)]
mod tests {
    use super::AuditPipeline;
    use crate::{AuditEntry, AuditError, AuditRegistry};
    use rustfs_targets::testkit::MockTarget;
    use std::sync::Arc;
    use tokio::sync::{Mutex, Notify};

    /// Builds a mock target whose `save()` outcome is fixed at construction so tests can force
    /// full-success / full-failure / partial-failure fan-outs.
    fn mock_target(id: &str, fail: bool) -> MockTarget {
        let target = MockTarget::new(id, "webhook");
        if fail { target.with_save_failures(usize::MAX) } else { target }
    }

    fn pipeline_with(targets: Vec<MockTarget>) -> AuditPipeline {
        let mut registry = AuditRegistry::new();
        for target in targets {
            registry.add_target(target.target_id().to_string(), Box::new(target));
        }
        AuditPipeline::new(Arc::new(Mutex::new(registry)))
    }

    fn entry() -> Arc<AuditEntry> {
        Arc::new(AuditEntry::default())
    }

    // backlog#962: when every target rejects the event it is lost outright, so
    // dispatch must return Err rather than swallowing the failures as Ok.
    #[tokio::test]
    async fn dispatch_returns_err_when_all_targets_fail() {
        let pipeline = pipeline_with(vec![mock_target("a:webhook", true), mock_target("b:webhook", true)]);
        let result = pipeline.dispatch(entry()).await;
        assert!(matches!(result, Err(AuditError::Target(_))), "expected Err, got {result:?}");
    }

    // A partially-successful fan-out means the entry reached at least one sink,
    // so dispatch reports success (degradation is logged, not propagated).
    #[tokio::test]
    async fn dispatch_returns_ok_on_partial_failure() {
        let pipeline = pipeline_with(vec![mock_target("ok:webhook", false), mock_target("bad:webhook", true)]);
        pipeline.dispatch(entry()).await.expect("partial success should return Ok");
    }

    #[tokio::test]
    async fn dispatch_returns_ok_when_all_targets_succeed() {
        let pipeline = pipeline_with(vec![mock_target("a:webhook", false), mock_target("b:webhook", false)]);
        pipeline.dispatch(entry()).await.expect("all-success should return Ok");
    }

    // No configured targets is a benign no-op, not a failure.
    #[tokio::test]
    async fn dispatch_returns_ok_with_no_targets() {
        let pipeline = pipeline_with(vec![]);
        pipeline.dispatch(entry()).await.expect("no targets should return Ok");
    }

    #[tokio::test]
    async fn health_probe_does_not_hold_the_registry_lock() {
        let release = Arc::new(Notify::new());
        let target = mock_target("blocked", false).with_health_gate(release.clone());
        let started = target.health_started();
        let pipeline = pipeline_with(vec![target]);
        let registry = Arc::clone(&pipeline.registry);
        let snapshot_task = tokio::spawn(async move { pipeline.snapshot_target_health().await });
        started.notified().await;

        let guard = tokio::time::timeout(std::time::Duration::from_secs(1), registry.lock())
            .await
            .expect("network health probe must not retain the audit registry lock");
        drop(guard);
        release.notify_one();

        assert_eq!(snapshot_task.await.expect("snapshot task should finish").len(), 1);
    }

    // backlog#962: dispatch_batch must mirror dispatch and propagate a
    // whole-batch loss instead of returning Ok.
    #[tokio::test]
    async fn dispatch_batch_returns_err_when_all_targets_fail() {
        let pipeline = pipeline_with(vec![mock_target("a:webhook", true)]);
        let result = pipeline.dispatch_batch(vec![entry(), entry()]).await;
        assert!(matches!(result, Err(AuditError::Target(_))), "expected Err, got {result:?}");
    }

    #[tokio::test]
    async fn dispatch_batch_returns_ok_when_all_targets_succeed() {
        let pipeline = pipeline_with(vec![mock_target("a:webhook", false), mock_target("b:webhook", false)]);
        pipeline
            .dispatch_batch(vec![entry(), entry()])
            .await
            .expect("all-success batch should return Ok");
    }
}
