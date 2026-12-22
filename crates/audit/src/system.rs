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

use crate::{
    AuditEntry, AuditError, AuditRegistry, AuditResult, observability,
    pipeline::{
        AuditPipeline, AuditRuntimeFacade, AuditRuntimeView, CommitPreparedOutcome, DetachedAuditRuntime, merge_failure_summaries,
    },
};
use rustfs_config::server_config::Config;
use rustfs_targets::{PreparedActivation, ReplayWorkerManager, Target};
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tracing::{debug, error, info, warn};

const LOG_COMPONENT_AUDIT: &str = "audit";
const LOG_SUBSYSTEM_SYSTEM: &str = "system";
const EVENT_AUDIT_SYSTEM_STATE: &str = "audit_system_state";
const EVENT_AUDIT_CONFIG_RELOADED: &str = "audit_config_reloaded";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AuditTargetMetricSnapshot {
    pub failed_messages: u64,
    pub failed_store_length: u64,
    pub queue_length: u64,
    pub target_id: String,
    pub total_messages: u64,
}

/// State of the audit system
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AuditSystemState {
    Stopped,
    Starting,
    Running,
    Paused,
    Stopping,
}

/// Main audit system that manages target lifecycle and audit log dispatch
#[derive(Clone)]
pub struct AuditSystem {
    registry: Arc<Mutex<AuditRegistry>>,
    state: Arc<RwLock<AuditSystemState>>,
    config: Arc<RwLock<Option<Config>>>,
    /// Cancellation senders for active audit stream tasks (target_id -> cancel tx)
    stream_cancellers: Arc<RwLock<ReplayWorkerManager>>,
    /// Serializes dispatch against lifecycle handoff. Dispatch holds a read
    /// guard for the whole fan-out; handoff takes the write guard to drain
    /// in-flight saves before stopping workers and opening new queue stores.
    dispatch_gate: Arc<RwLock<()>>,
    /// Serializes start, reload, close, pause and resume. Lifecycle operations
    /// hold this guard across the store-opening handoff, then release it before
    /// asynchronous target teardown.
    lifecycle_lock: Arc<Mutex<()>>,
}

impl Default for AuditSystem {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Default)]
struct CommitCleanup {
    detached: Vec<DetachedAuditRuntime>,
    rejected: Vec<PreparedActivation<AuditEntry>>,
    strict_close: bool,
}

impl CommitCleanup {
    async fn finish(self, facade: &AuditRuntimeFacade) -> AuditResult<()> {
        let CommitCleanup {
            detached,
            rejected,
            strict_close,
        } = self;
        let mut first_error = None;
        for detached in detached {
            if let Err(err) = facade.close_detached_targets(detached).await {
                if strict_close {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                } else {
                    error!(
                        event = EVENT_AUDIT_SYSTEM_STATE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_SYSTEM,
                        state = "detached_targets_close_failed",
                        error = %err,
                        "Failed to close detached audit targets"
                    );
                }
            }
        }
        for rejected in rejected {
            if let Err(err) = facade.close_prepared(rejected).await {
                if strict_close {
                    if first_error.is_none() {
                        first_error = Some(err);
                    }
                } else {
                    error!(
                        event = EVENT_AUDIT_SYSTEM_STATE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_SYSTEM,
                        state = "rejected_targets_close_failed",
                        error = %err,
                        "Failed to close rejected audit targets"
                    );
                }
            }
        }
        match first_error {
            Some(err) => Err(err),
            None => Ok(()),
        }
    }
}

impl AuditSystem {
    fn pipeline(&self) -> AuditPipeline {
        AuditPipeline::with_dispatch_gate(self.registry.clone(), self.dispatch_gate.clone())
    }

    fn runtime_view(&self) -> AuditRuntimeView {
        AuditRuntimeView::new(self.registry.clone())
    }

    fn runtime_facade(&self) -> AuditRuntimeFacade {
        AuditRuntimeFacade::with_dispatch_gate(self.registry.clone(), self.stream_cancellers.clone(), self.dispatch_gate.clone())
    }

    /// Creates a new audit system
    pub fn new() -> Self {
        Self {
            registry: Arc::new(Mutex::new(AuditRegistry::new())),
            state: Arc::new(RwLock::new(AuditSystemState::Stopped)),
            config: Arc::new(RwLock::new(None)),
            stream_cancellers: Arc::new(RwLock::new(ReplayWorkerManager::new())),
            dispatch_gate: Arc::new(RwLock::new(())),
            lifecycle_lock: Arc::new(Mutex::new(())),
        }
    }

    async fn create_dormant_targets_from_config(
        &self,
        config: &Config,
    ) -> AuditResult<(Vec<Box<dyn Target<AuditEntry> + Send + Sync>>, Vec<String>)> {
        // Target construction is read-only over the builtin plugin registry and
        // must not hold the live registry lock while it runs.
        AuditRegistry::new().create_dormant_audit_targets_from_config(config).await
    }

    #[cfg(test)]
    async fn clear_runtime_targets(&self) -> AuditResult<()> {
        let lifecycle = self.lifecycle_lock.clone().lock_owned().await;
        {
            let mut state = self.state.write().await;
            *state = AuditSystemState::Stopped;
        }
        let facade = self.runtime_facade();
        let dispatch_guard = self.dispatch_gate.clone().write_owned().await;
        let mut detached = facade.detach_runtime().await;
        drop(dispatch_guard);
        facade.stop_detached_workers(&mut detached).await;
        drop(lifecycle);
        facade.close_detached_targets(detached).await
    }

    #[cfg(test)]
    async fn commit_runtime_targets(
        &self,
        targets: Vec<Box<dyn Target<AuditEntry> + Send + Sync>>,
        final_state: AuditSystemState,
    ) -> AuditResult<()> {
        let lifecycle = self.lifecycle_lock.clone().lock_owned().await;
        let (result, cleanup) = self
            .commit_runtime_targets_locked(targets, final_state, None, Vec::new())
            .await;
        drop(lifecycle);
        let cleanup_result = cleanup.finish(&self.runtime_facade()).await;
        match result {
            Err(err) => Err(err),
            Ok(()) => cleanup_result,
        }
    }

    /// Stages and atomically activates a target set while the caller holds the
    /// lifecycle lock. In-flight dispatch is drained and old replay workers
    /// join before new queue stores open, so every store sees a quiesced
    /// directory.
    async fn commit_runtime_targets_locked(
        &self,
        targets: Vec<Box<dyn Target<AuditEntry> + Send + Sync>>,
        final_state: AuditSystemState,
        new_config: Option<&Config>,
        creation_failures: Vec<String>,
    ) -> (AuditResult<()>, CommitCleanup) {
        let facade = self.runtime_facade();
        let mut cleanup = CommitCleanup::default();

        if targets.is_empty() {
            if !creation_failures.is_empty() {
                let summary = creation_failures.join("; ");
                error!(
                    event = EVENT_AUDIT_SYSTEM_STATE,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "degraded",
                    reason = "target_creation_failed",
                    failures = %summary,
                    "Audit target creation failed for every configured target; preserving current runtime"
                );
                return (Err(AuditError::Target(rustfs_targets::TargetError::Initialization(summary))), cleanup);
            }
            debug_audit_state("stopped", Some("no_enabled_targets"), None, 0);

            let dispatch_guard = self.dispatch_gate.clone().write_owned().await;
            let mut detached = facade.detach_runtime().await;
            {
                let mut state = self.state.write().await;
                *state = AuditSystemState::Stopped;
            }
            if let Some(config) = new_config {
                let mut config_guard = self.config.write().await;
                *config_guard = Some(config.clone());
            }
            drop(dispatch_guard);
            facade.stop_detached_workers(&mut detached).await;
            cleanup.detached.push(detached);
            cleanup.strict_close = true;
            return (Ok(()), cleanup);
        }

        info!(
            event = EVENT_AUDIT_SYSTEM_STATE,
            component = LOG_COMPONENT_AUDIT,
            subsystem = LOG_SUBSYSTEM_SYSTEM,
            state = "targets_created",
            target_count = targets.len(),
            "audit system state"
        );

        let mut prepared = facade.prepare_targets(targets).await;
        prepared.extend_creation_failures(creation_failures);

        // Quiesce dispatch, then stop the old replay workers before opening the
        // new stores. Opening a QueueStore scans and cleans its directory, so
        // it must never race an old worker or in-flight save against the same
        // live queue.
        let dispatch_guard = self.dispatch_gate.clone().write_owned().await;
        facade.stop_active_replay_workers().await;

        let (opened, open_rejected) = match facade.open_prepared_stores(prepared).await {
            Ok(outcome) => outcome,
            Err(err) => {
                if let Err(restore_err) = facade.restore_workers_for_current_targets().await {
                    error!(
                        event = EVENT_AUDIT_SYSTEM_STATE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_SYSTEM,
                        state = "workers_restore_failed",
                        error = %restore_err,
                        "Failed to restore previous audit replay workers"
                    );
                }
                drop(dispatch_guard);
                return (Err(err), cleanup);
            }
        };
        let open_failures = open_rejected.failure_summary();

        match facade.commit_prepared(opened, true).await {
            CommitPreparedOutcome::Replaced {
                mut detached,
                rejected: activation_rejected,
                failures: activation_failures,
                installed_targets,
            } => {
                let combined = merge_failure_summaries(open_failures, activation_failures);
                facade.stop_detached_workers(&mut detached).await;

                if installed_targets == 0 {
                    {
                        let mut state = self.state.write().await;
                        *state = AuditSystemState::Stopped;
                    }
                    drop(dispatch_guard);
                    cleanup.detached.push(detached);
                    cleanup.rejected.push(open_rejected);
                    cleanup.rejected.push(activation_rejected);
                    let summary = combined.unwrap_or_else(|| "audit target activation produced no targets".to_string());
                    return (Err(AuditError::Target(rustfs_targets::TargetError::Initialization(summary))), cleanup);
                }

                {
                    let mut state = self.state.write().await;
                    *state = final_state;
                }
                if let Some(config) = new_config {
                    let mut config_guard = self.config.write().await;
                    *config_guard = Some(config.clone());
                }
                drop(dispatch_guard);
                if let Some(summary) = &combined {
                    warn!(
                        event = EVENT_AUDIT_SYSTEM_STATE,
                        component = LOG_COMPONENT_AUDIT,
                        subsystem = LOG_SUBSYSTEM_SYSTEM,
                        state = "degraded",
                        failures = %summary,
                        "Audit runtime activated with degraded targets"
                    );
                }
                cleanup.detached.push(detached);
                cleanup.rejected.push(open_rejected);
                cleanup.rejected.push(activation_rejected);
                (Ok(()), cleanup)
            }
            CommitPreparedOutcome::RolledBack {
                rejected: activation_rejected,
                failures: activation_failures,
            } => {
                let summary = merge_failure_summaries(open_failures, activation_failures)
                    .unwrap_or_else(|| "audit target activation failed".to_string());
                drop(dispatch_guard);
                cleanup.rejected.push(open_rejected);
                cleanup.rejected.push(activation_rejected);
                (Err(AuditError::Target(rustfs_targets::TargetError::Initialization(summary))), cleanup)
            }
        }
    }

    /// Starts the audit system with the given configuration
    ///
    /// # Arguments
    /// * `config` - The configuration to use for starting the audit system
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn start(&self, config: Config) -> AuditResult<()> {
        let system = self.clone();
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move { system.start_inner(config).await }).await?
        } else {
            system.start_inner(config).await
        }
    }

    async fn start_inner(&self, config: Config) -> AuditResult<()> {
        let lifecycle = self.lifecycle_lock.clone().lock_owned().await;
        let previous_state = {
            let mut state = self.state.write().await;

            match *state {
                AuditSystemState::Running => {
                    return Err(AuditError::AlreadyInitialized);
                }
                AuditSystemState::Starting => {
                    warn_audit_state("starting", Some("already_starting"));
                    return Ok(());
                }
                _ => {}
            }

            let previous = state.clone();
            *state = AuditSystemState::Starting;
            previous
        };

        info!(
            event = EVENT_AUDIT_SYSTEM_STATE,
            component = LOG_COMPONENT_AUDIT,
            subsystem = LOG_SUBSYSTEM_SYSTEM,
            state = "starting",
            "audit system state"
        );

        // Record system start
        observability::record_system_start();

        let (targets, creation_failures) = match self.create_dormant_targets_from_config(&config).await {
            Ok(outcome) => outcome,
            Err(e) => {
                error!(
                    event = EVENT_AUDIT_SYSTEM_STATE,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "stopped",
                    reason = "target_creation_failed",
                    error = %e,
                    "Failed to create audit targets"
                );
                let mut state = self.state.write().await;
                *state = previous_state;
                drop(lifecycle);
                return Err(e);
            }
        };

        let (result, cleanup) = self
            .commit_runtime_targets_locked(targets, AuditSystemState::Running, Some(&config), creation_failures)
            .await;
        if result.is_err() {
            let mut state = self.state.write().await;
            if *state == AuditSystemState::Starting {
                *state = previous_state;
            }
        }
        drop(lifecycle);
        let cleanup_result = cleanup.finish(&self.runtime_facade()).await;

        match (result, cleanup_result) {
            (Ok(()), Ok(())) => {
                info_audit_state("running", None, None);
                Ok(())
            }
            (Err(e), _) => {
                error!(
                    event = EVENT_AUDIT_SYSTEM_STATE,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "stopped",
                    reason = "runtime_activation_failed",
                    error = %e,
                    "Failed to activate audit runtime"
                );
                Err(e)
            }
            (Ok(()), Err(e)) => {
                error!(
                    event = EVENT_AUDIT_SYSTEM_STATE,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "stopped",
                    reason = "target_shutdown_failed",
                    error = %e,
                    "Failed to close replaced audit targets"
                );
                Err(e)
            }
        }
    }

    /// Pauses the audit system
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn pause(&self) -> AuditResult<()> {
        let _lifecycle = self.lifecycle_lock.clone().lock_owned().await;
        let mut state = self.state.write().await;

        match *state {
            AuditSystemState::Running => {
                *state = AuditSystemState::Paused;
                info_audit_state("paused", None, None);
                Ok(())
            }
            AuditSystemState::Paused => {
                warn_audit_state("paused", Some("already_paused"));
                Ok(())
            }
            _ => Err(AuditError::Configuration("Cannot pause audit system in current state".to_string(), None)),
        }
    }

    /// Resumes the audit system
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn resume(&self) -> AuditResult<()> {
        let _lifecycle = self.lifecycle_lock.clone().lock_owned().await;
        let mut state = self.state.write().await;

        match *state {
            AuditSystemState::Paused => {
                *state = AuditSystemState::Running;
                info_audit_state("running", Some("resumed"), None);
                Ok(())
            }
            AuditSystemState::Running => {
                warn_audit_state("running", Some("already_running"));
                Ok(())
            }
            _ => Err(AuditError::Configuration("Cannot resume audit system in current state".to_string(), None)),
        }
    }

    /// Stops the audit system and closes all targets
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn close(&self) -> AuditResult<()> {
        let system = self.clone();
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move { system.close_inner().await }).await?
        } else {
            system.close_inner().await
        }
    }

    async fn close_inner(&self) -> AuditResult<()> {
        let lifecycle = self.lifecycle_lock.clone().lock_owned().await;
        {
            let state = self.state.read().await;

            match *state {
                AuditSystemState::Stopped => {
                    warn_audit_state("stopped", Some("already_stopped"));
                    return Ok(());
                }
                AuditSystemState::Stopping => {
                    warn_audit_state("stopping", Some("already_stopping"));
                    return Ok(());
                }
                _ => {}
            }
        }

        // Acquiring the dispatch write guard drains every in-flight save before
        // the state changes to `Stopping` and the runtime is detached.
        let dispatch_guard = self.dispatch_gate.clone().write_owned().await;
        {
            let mut state = self.state.write().await;
            *state = AuditSystemState::Stopping;
        }

        info!(
            event = EVENT_AUDIT_SYSTEM_STATE,
            component = LOG_COMPONENT_AUDIT,
            subsystem = LOG_SUBSYSTEM_SYSTEM,
            state = "stopping",
            "audit system state"
        );

        let facade = self.runtime_facade();
        let mut detached = facade.detach_runtime().await;
        drop(dispatch_guard);
        facade.stop_detached_workers(&mut detached).await;

        {
            let mut state = self.state.write().await;
            *state = AuditSystemState::Stopped;
        }
        {
            let mut config_guard = self.config.write().await;
            *config_guard = None;
        }
        drop(lifecycle);

        if let Err(e) = facade.close_detached_targets(detached).await {
            error!(
                event = EVENT_AUDIT_SYSTEM_STATE,
                component = LOG_COMPONENT_AUDIT,
                subsystem = LOG_SUBSYSTEM_SYSTEM,
                state = "stopping",
                reason = "target_shutdown_failed",
                error = %e,
                "Failed to close some audit targets"
            );
        }

        info_audit_state("stopped", None, None);
        Ok(())
    }

    /// Gets the current state of the audit system
    pub async fn get_state(&self) -> AuditSystemState {
        self.state.read().await.clone()
    }

    /// Checks if the audit system is running
    ///
    /// # Returns
    /// * `bool` - True if running, false otherwise
    pub async fn is_running(&self) -> bool {
        matches!(*self.state.read().await, AuditSystemState::Running)
    }

    /// Dispatches an audit log entry to all active targets
    ///
    /// # Arguments
    /// * `entry` - The audit log entry to dispatch
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn dispatch(&self, entry: Arc<AuditEntry>) -> AuditResult<()> {
        let _dispatch_guard = self.dispatch_gate.clone().read_owned().await;
        let state = { self.state.read().await.clone() };

        match state {
            AuditSystemState::Running => {}
            AuditSystemState::Paused => {
                // Do not silently return Ok while paused (backlog#978): the
                // entry is neither delivered nor persisted, so reporting success
                // would corrupt the audit trail. Surface an explicit `Paused`
                // error and let the caller apply its policy (the global helper
                // treats this as a deliberate skip; direct API callers can
                // decide otherwise).
                return Err(AuditError::Paused);
            }
            _ => {
                return Err(AuditError::NotInitialized("Audit system is not running".to_string()));
            }
        }
        self.pipeline().dispatch_with_gate_held(entry).await
    }

    /// Dispatches a batch of audit log entries to all active targets
    ///
    /// # Arguments
    /// * `entries` - A vector of audit log entries to dispatch
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn dispatch_batch(&self, entries: Vec<Arc<AuditEntry>>) -> AuditResult<()> {
        let _dispatch_guard = self.dispatch_gate.clone().read_owned().await;
        let state = { self.state.read().await.clone() };
        if state != AuditSystemState::Running {
            return Err(AuditError::NotInitialized("Audit system is not running".to_string()));
        }
        self.pipeline().dispatch_batch_with_gate_held(entries).await
    }

    /// Enables a specific target
    ///
    /// # Arguments
    /// * `target_id` - The ID of the target to enable, TargetID to string
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn enable_target(&self, target_id: &str) -> AuditResult<()> {
        self.runtime_view().enable_target(target_id).await
    }

    /// Disables a specific target
    ///
    /// # Arguments
    /// * `target_id` - The ID of the target to disable, TargetID to string
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn disable_target(&self, target_id: &str) -> AuditResult<()> {
        self.runtime_view().disable_target(target_id).await
    }

    /// Removes a target from the system
    ///
    /// # Arguments
    /// * `target_id` - The ID of the target to remove, TargetID to string
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn remove_target(&self, target_id: &str) -> AuditResult<()> {
        self.runtime_view().remove_target(target_id).await
    }

    /// Updates or inserts a target
    ///
    /// # Arguments
    /// * `target_id` - The ID of the target to upsert, TargetID to string
    /// * `target` - The target instance to insert or update
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn upsert_target(&self, target_id: String, target: Box<dyn Target<AuditEntry> + Send + Sync>) -> AuditResult<()> {
        self.runtime_view().upsert_target(target_id, target).await
    }

    /// Lists all targets
    ///
    /// # Returns
    /// * `Vec<String>` - List of target IDs
    pub async fn list_targets(&self) -> Vec<String> {
        self.runtime_view().list_targets().await
    }

    /// Returns cloned target values for read-only runtime inspection.
    pub async fn get_target_values(&self) -> Vec<rustfs_targets::SharedTarget<AuditEntry>> {
        self.runtime_view().get_target_values().await
    }

    /// Returns per-target delivery metrics for Prometheus collection.
    pub async fn snapshot_target_metrics(&self) -> Vec<AuditTargetMetricSnapshot> {
        self.pipeline().snapshot_target_metrics().await
    }

    pub async fn snapshot_target_health(&self) -> Vec<rustfs_targets::RuntimeTargetHealthSnapshot> {
        self.pipeline().snapshot_target_health().await
    }

    pub async fn runtime_status_snapshot(&self) -> rustfs_targets::RuntimeStatusSnapshot {
        // Lock order is `dispatch_gate` -> `registry` -> `stream_cancellers`
        // (or either leaf lock alone). Every path that needs both runtime locks
        // (`detach_runtime`, `commit_prepared`, `restore_workers_for_current_targets`)
        // acquires `registry` first; reversing it here would create an ABBA
        // deadlock.
        let registry = self.registry.lock().await;
        let replay_workers = self.stream_cancellers.read().await;
        registry.runtime_manager().status_snapshot(&replay_workers)
    }

    /// Gets information about a specific target
    ///
    /// # Arguments
    /// * `target_id` - The ID of the target to retrieve, TargetID to string
    ///
    /// # Returns
    /// * `Option<String>` - Target ID if found
    pub async fn get_target(&self, target_id: &str) -> Option<String> {
        self.runtime_view().get_target(target_id).await
    }

    /// Reloads configuration and updates targets
    ///
    /// # Arguments
    /// * `new_config` - The new configuration to load
    ///
    /// # Returns
    /// * `AuditResult<()>` - Result indicating success or failure
    pub async fn reload_config(&self, new_config: Config) -> AuditResult<()> {
        let system = self.clone();
        if tokio::runtime::Handle::try_current().is_ok() {
            tokio::spawn(async move { system.reload_inner(new_config).await }).await?
        } else {
            system.reload_inner(new_config).await
        }
    }

    async fn reload_inner(&self, new_config: Config) -> AuditResult<()> {
        info!(
            event = EVENT_AUDIT_CONFIG_RELOADED,
            component = LOG_COMPONENT_AUDIT,
            subsystem = LOG_SUBSYSTEM_SYSTEM,
            state = "reloading",
            "audit config reload"
        );

        observability::record_config_reload();

        let lifecycle = self.lifecycle_lock.clone().lock_owned().await;
        let current_state = { self.state.read().await.clone() };
        let final_state = match current_state {
            AuditSystemState::Paused => AuditSystemState::Paused,
            AuditSystemState::Running | AuditSystemState::Starting => AuditSystemState::Running,
            AuditSystemState::Stopped | AuditSystemState::Stopping => {
                error!(
                    event = EVENT_AUDIT_CONFIG_RELOADED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "reload_failed",
                    reason = "not_running",
                    "Failed to reload audit configuration"
                );
                return Err(AuditError::NotInitialized("Audit system is not running".to_string()));
            }
        };

        let (targets, creation_failures) = match self.create_dormant_targets_from_config(&new_config).await {
            Ok(outcome) => outcome,
            Err(e) => {
                error!(
                    event = EVENT_AUDIT_CONFIG_RELOADED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "reload_failed",
                    error = %e,
                    "Failed to reload audit configuration"
                );
                drop(lifecycle);
                return Err(e);
            }
        };
        let (result, cleanup) = self
            .commit_runtime_targets_locked(targets, final_state, Some(&new_config), creation_failures)
            .await;
        drop(lifecycle);
        let cleanup_result = cleanup.finish(&self.runtime_facade()).await;

        match (result, cleanup_result) {
            (Ok(()), Ok(())) => {
                info!(
                    event = EVENT_AUDIT_CONFIG_RELOADED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "reloaded",
                    "audit config reload"
                );
                Ok(())
            }
            (Err(e), _) => {
                error!(
                    event = EVENT_AUDIT_CONFIG_RELOADED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "reload_failed",
                    error = %e,
                    "Failed to reload audit configuration"
                );
                Err(e)
            }
            (Ok(()), Err(e)) => {
                error!(
                    event = EVENT_AUDIT_CONFIG_RELOADED,
                    component = LOG_COMPONENT_AUDIT,
                    subsystem = LOG_SUBSYSTEM_SYSTEM,
                    state = "reload_failed",
                    error = %e,
                    "Failed to reload audit configuration"
                );
                Err(e)
            }
        }
    }

    /// Gets current audit system metrics
    ///
    /// # Returns
    /// * `AuditMetricsReport` - Current metrics report
    pub async fn get_metrics(&self) -> observability::AuditMetricsReport {
        observability::get_metrics_report().await
    }

    /// Validates system performance against requirements
    ///
    /// # Returns
    /// * `PerformanceValidation` - Performance validation results
    pub async fn validate_performance(&self) -> observability::PerformanceValidation {
        observability::validate_performance().await
    }

    /// Resets all metrics to initial state
    pub async fn reset_metrics(&self) {
        observability::reset_metrics().await;
    }
}

fn info_audit_state(state: &str, reason: Option<&str>, target_count: Option<usize>) {
    info!(
        event = EVENT_AUDIT_SYSTEM_STATE,
        component = LOG_COMPONENT_AUDIT,
        subsystem = LOG_SUBSYSTEM_SYSTEM,
        state,
        reason = reason.unwrap_or_default(),
        target_count = target_count.unwrap_or_default(),
        "audit system state"
    );
}

fn debug_audit_state(state: &str, reason: Option<&str>, error: Option<&str>, target_count: usize) {
    debug!(
        event = EVENT_AUDIT_SYSTEM_STATE,
        component = LOG_COMPONENT_AUDIT,
        subsystem = LOG_SUBSYSTEM_SYSTEM,
        state,
        reason = reason.unwrap_or_default(),
        error = error.unwrap_or_default(),
        target_count,
        "audit system state"
    );
}

fn warn_audit_state(state: &str, reason: Option<&str>) {
    warn!(
        event = EVENT_AUDIT_SYSTEM_STATE,
        component = LOG_COMPONENT_AUDIT,
        subsystem = LOG_SUBSYSTEM_SYSTEM,
        state,
        reason = reason.unwrap_or_default(),
        "audit system state"
    );
}

#[cfg(test)]
mod tests {
    use super::{AuditSystem, AuditSystemState};
    use crate::{AuditEntry, AuditError};
    use rustfs_targets::ReplayWorkerManager;
    use rustfs_targets::StoreError;
    use rustfs_targets::store::{Key, QueueStore, Store};
    use rustfs_targets::target::QueuedPayload;
    use rustfs_targets::testkit::MockTarget;
    use std::collections::HashMap;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    use std::sync::{Arc, Condvar, Mutex as StdMutex};
    use std::time::Duration;
    use tokio::sync::{Notify, mpsc};

    static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(0);

    struct TestDir(PathBuf);

    impl TestDir {
        fn new(name: &str) -> Self {
            let sequence = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("rustfs-audit-{name}-{}-{sequence}", std::process::id()));
            let _ = std::fs::remove_dir_all(&path);
            std::fs::create_dir_all(&path).expect("test queue directory should be created");
            Self(path)
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn queue_store(dir: &Path) -> QueueStore<QueuedPayload> {
        QueueStore::new_with_compression(dir, 16, ".audit", false)
    }

    #[derive(Clone)]
    struct TestQueuedStore {
        inner: QueueStore<QueuedPayload>,
        before_open: Arc<dyn Fn() + Send + Sync>,
        panic_on_clone: Arc<AtomicBool>,
    }

    impl TestQueuedStore {
        fn new(inner: QueueStore<QueuedPayload>, before_open: impl Fn() + Send + Sync + 'static) -> Self {
            Self {
                inner,
                before_open: Arc::new(before_open),
                panic_on_clone: Arc::new(AtomicBool::new(false)),
            }
        }

        fn with_clone_panic(mut self) -> Self {
            self.panic_on_clone = Arc::new(AtomicBool::new(true));
            self
        }
    }

    impl Store<QueuedPayload> for TestQueuedStore {
        type Error = StoreError;
        type Key = Key;

        fn open(&self) -> Result<(), Self::Error> {
            (self.before_open)();
            self.inner.open()
        }

        fn put(&self, item: Arc<QueuedPayload>) -> Result<Self::Key, Self::Error> {
            self.inner.put(item)
        }

        fn put_multiple(&self, items: Vec<QueuedPayload>) -> Result<Self::Key, Self::Error> {
            self.inner.put_multiple(items)
        }

        fn put_raw(&self, data: &[u8]) -> Result<Self::Key, Self::Error> {
            self.inner.put_raw(data)
        }

        fn get(&self, key: &Self::Key) -> Result<QueuedPayload, Self::Error> {
            self.inner.get(key)
        }

        fn get_multiple(&self, key: &Self::Key) -> Result<Vec<QueuedPayload>, Self::Error> {
            self.inner.get_multiple(key)
        }

        fn get_raw(&self, key: &Self::Key) -> Result<Vec<u8>, Self::Error> {
            self.inner.get_raw(key)
        }

        fn del(&self, key: &Self::Key) -> Result<(), Self::Error> {
            self.inner.del(key)
        }

        fn delete(&self) -> Result<(), Self::Error> {
            self.inner.delete()
        }

        fn list(&self) -> Vec<Self::Key> {
            self.inner.list()
        }

        fn replay_revision(&self) -> Option<u64> {
            self.inner.replay_revision()
        }

        fn len(&self) -> usize {
            self.inner.len()
        }

        fn is_empty(&self) -> bool {
            self.inner.is_empty()
        }

        fn boxed_clone(&self) -> Box<dyn Store<QueuedPayload, Error = Self::Error, Key = Self::Key> + Send + Sync> {
            if self.panic_on_clone.load(Ordering::SeqCst) {
                panic!("forced store clone panic");
            }
            Box::new(self.clone())
        }
    }

    struct ThreadGate {
        released: StdMutex<bool>,
        changed: Condvar,
    }

    impl Default for ThreadGate {
        fn default() -> Self {
            Self {
                released: StdMutex::new(false),
                changed: Condvar::new(),
            }
        }
    }

    impl ThreadGate {
        fn wait(&self) {
            let deadline = std::time::Instant::now() + Duration::from_secs(5);
            let mut released = self.released.lock().unwrap_or_else(|err| err.into_inner());
            while !*released {
                let remaining = deadline.saturating_duration_since(std::time::Instant::now());
                if remaining.is_zero() {
                    break;
                }
                let (guard, _) = self
                    .changed
                    .wait_timeout(released, remaining)
                    .unwrap_or_else(|err| err.into_inner());
                released = guard;
            }
        }

        fn release(&self) {
            let mut released = self.released.lock().unwrap_or_else(|err| err.into_inner());
            *released = true;
            self.changed.notify_all();
        }
    }

    #[tokio::test]
    async fn reload_with_empty_config_stops_existing_runtime() {
        let system = AuditSystem::new();
        let target = MockTarget::new("primary", "webhook");
        let observer = target.clone();

        {
            let mut registry = system.registry.lock().await;
            registry.add_target("primary:webhook".to_string(), Box::new(target));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }
        {
            let mut replay_workers = system.stream_cancellers.write().await;
            let (cancel_tx, _cancel_rx) = mpsc::channel(1);
            replay_workers.insert("primary:webhook".to_string(), cancel_tx);
            assert_eq!(replay_workers.len(), 1);
        }

        system
            .reload_config(rustfs_config::server_config::Config(HashMap::new()))
            .await
            .expect("reload with empty config should succeed");

        assert_eq!(system.get_state().await, AuditSystemState::Stopped);
        assert!(system.list_targets().await.is_empty());
        assert_eq!(system.runtime_status_snapshot().await, ReplayWorkerManager::new().snapshot(0));
        assert_eq!(observer.close_call_count(), 1);
        assert_eq!(*system.config.read().await, Some(rustfs_config::server_config::Config(HashMap::new())));
    }

    /// Regression guard for backlog#961: `runtime_status_snapshot` and
    /// `clear_runtime_targets` both hold `registry` and `stream_cancellers`.
    /// They previously acquired the two locks in opposite orders (ABBA),
    /// which could deadlock the whole audit control plane under concurrency.
    /// Hammer both paths from multiple worker threads and assert the workload
    /// completes within a timeout instead of hanging.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_status_and_clear_do_not_deadlock() {
        const ITERATIONS: usize = 2_000;
        const TASKS_PER_PATH: usize = 4;

        let system = AuditSystem::new();

        // Seed a target + replay worker so both critical sections touch real state.
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("primary:webhook".to_string(), Box::new(MockTarget::new("primary", "webhook")));
        }
        {
            let mut replay_workers = system.stream_cancellers.write().await;
            let (cancel_tx, _cancel_rx) = mpsc::channel(1);
            replay_workers.insert("primary:webhook".to_string(), cancel_tx);
        }

        let mut handles = Vec::new();

        for _ in 0..TASKS_PER_PATH {
            let status_system = system.clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..ITERATIONS {
                    // registry -> stream_cancellers (read)
                    let _ = status_system.runtime_status_snapshot().await;
                }
            }));

            let clear_system = system.clone();
            handles.push(tokio::spawn(async move {
                for _ in 0..ITERATIONS {
                    // registry -> stream_cancellers (write)
                    clear_system
                        .clear_runtime_targets()
                        .await
                        .expect("clear_runtime_targets should succeed");
                }
            }));
        }

        let workload = async {
            for handle in handles {
                handle.await.expect("worker task panicked");
            }
        };

        tokio::time::timeout(Duration::from_secs(30), workload)
            .await
            .expect("audit lock paths deadlocked (backlog#961 regression)");
    }

    /// backlog#978: a paused system must not report success while silently
    /// dropping the entry. `dispatch` should surface an explicit `Paused` error.
    #[tokio::test]
    async fn dispatch_while_paused_returns_error_not_ok() {
        let system = AuditSystem::new();
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Paused;
        }

        let result = system.dispatch(Arc::new(AuditEntry::default())).await;
        assert!(
            matches!(result, Err(AuditError::Paused)),
            "paused dispatch must return Err(Paused), got {result:?}"
        );
    }

    /// backlog#978: `start()` now claims the `Starting` transition atomically
    /// under the state lock, so racing `start()` calls cannot both pass the
    /// check and double-activate. Hammer concurrent starts and assert the
    /// workload completes (no deadlock/panic) and converges to a consistent
    /// final state.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_start_does_not_hang_or_double_activate() {
        let system = AuditSystem::new();
        let mut handles = Vec::new();
        for _ in 0..8 {
            let s = system.clone();
            handles.push(tokio::spawn(async move {
                // Empty config activates no targets, so a completed start settles
                // the system back to `Stopped`.
                let _ = s.start(rustfs_config::server_config::Config(HashMap::new())).await;
            }));
        }

        let workload = async {
            for handle in handles {
                handle.await.expect("start task panicked");
            }
        };
        tokio::time::timeout(Duration::from_secs(30), workload)
            .await
            .expect("concurrent start deadlocked (backlog#978 regression)");

        assert_eq!(system.get_state().await, AuditSystemState::Stopped);
    }

    #[tokio::test]
    async fn degraded_store_backed_target_is_installed_with_replay_and_sibling() {
        let dir = TestDir::new("degraded");
        let store = queue_store(&dir.path().join("queue"));
        store.open().expect("queue store should open");
        let system = AuditSystem::new();

        let degraded = MockTarget::new("offline", "webhook")
            .with_init_failures(1)
            .with_store(Arc::new(store));
        let degraded_observer = degraded.clone();
        let healthy = MockTarget::new("healthy", "webhook");
        let healthy_observer = healthy.clone();

        system
            .commit_runtime_targets(vec![Box::new(degraded), Box::new(healthy)], AuditSystemState::Running)
            .await
            .expect("a degraded target must not abort its healthy sibling");

        assert_eq!(system.get_state().await, AuditSystemState::Running);
        let mut targets = system.list_targets().await;
        targets.sort();
        assert_eq!(targets, vec!["healthy:webhook".to_string(), "offline:webhook".to_string()]);
        let status = system.runtime_status_snapshot().await;
        assert_eq!(status.target_count, 2);
        assert_eq!(status.replay_worker_count, 1, "degraded store-backed target keeps offline replay");
        assert_eq!(degraded_observer.init_call_count(), 1);
        assert_eq!(degraded_observer.close_call_count(), 0);
        assert_eq!(healthy_observer.close_call_count(), 0);

        system
            .dispatch(Arc::new(AuditEntry::default()))
            .await
            .expect("dispatch should continue with a degraded target loaded");
        assert_eq!(degraded_observer.save_call_count(), 1);
        assert_eq!(healthy_observer.save_call_count(), 1);
        system.close().await.expect("system should close");
        assert_eq!(degraded_observer.close_call_count(), 1);
        assert_eq!(healthy_observer.close_call_count(), 1);
    }

    #[tokio::test]
    async fn store_open_failure_is_isolated_to_failing_target() {
        let dir = TestDir::new("open-failure");
        let invalid_base = dir.path().join("not-a-directory");
        std::fs::write(&invalid_base, b"file").expect("invalid queue base should be created");
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook");
        let old_observer = old.clone();
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }

        let bad = MockTarget::new("bad", "webhook").with_store(Arc::new(queue_store(&invalid_base)));
        let bad_observer = bad.clone();
        let healthy = MockTarget::new("healthy", "webhook");
        let healthy_observer = healthy.clone();
        system
            .commit_runtime_targets(vec![Box::new(bad), Box::new(healthy)], AuditSystemState::Running)
            .await
            .expect("one target's store failure must not abort the healthy sibling");

        assert_eq!(system.list_targets().await, vec!["healthy:webhook".to_string()]);
        assert_eq!(bad_observer.close_call_count(), 1);
        assert_eq!(healthy_observer.close_call_count(), 0);
        assert_eq!(old_observer.close_call_count(), 1);
        assert_eq!(system.get_state().await, AuditSystemState::Running);
    }

    #[tokio::test]
    async fn all_new_targets_rejected_restores_previous_runtime_with_workers() {
        let dir = TestDir::new("rollback");
        let old_store = queue_store(&dir.path().join("old-queue"));
        old_store.open().expect("old queue should open");
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook").with_store(Arc::new(old_store));
        let old_observer = old.clone();
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }
        let (cancel_tx, mut cancel_rx) = mpsc::channel(1);
        let old_worker = tokio::spawn(async move {
            let _ = cancel_rx.recv().await;
        });
        {
            let mut replay_workers = system.stream_cancellers.write().await;
            replay_workers.insert_with_handle("old:webhook".to_string(), cancel_tx, old_worker);
        }

        let rejecting_store = TestQueuedStore::new(queue_store(&dir.path().join("new-queue")), || {}).with_clone_panic();
        let rejecting = MockTarget::new("new", "webhook").with_store(Arc::new(rejecting_store));
        let rejecting_observer = rejecting.clone();
        let result = system
            .commit_runtime_targets(vec![Box::new(rejecting)], AuditSystemState::Running)
            .await;

        assert!(result.is_err(), "all-rejected activation must be reported");
        assert_eq!(system.get_state().await, AuditSystemState::Running);
        assert_eq!(system.list_targets().await, vec!["old:webhook".to_string()]);
        assert_eq!(old_observer.close_call_count(), 0, "previous runtime must be preserved");
        assert_eq!(rejecting_observer.close_call_count(), 1, "rejected new target must close");
        let status = system.runtime_status_snapshot().await;
        assert_eq!(status.target_count, 1);
        assert_eq!(status.replay_worker_count, 1, "previous replay worker must be restarted on rollback");
        system.close().await.expect("system should close");
    }

    #[tokio::test]
    async fn activation_failure_is_isolated_to_target_with_healthy_sibling() {
        let dir = TestDir::new("activation-failure");
        let system = AuditSystem::new();
        let rejecting_store = TestQueuedStore::new(queue_store(&dir.path().join("bad-queue")), || {}).with_clone_panic();
        let rejecting = MockTarget::new("bad", "webhook").with_store(Arc::new(rejecting_store));
        let rejecting_observer = rejecting.clone();
        let healthy = MockTarget::new("healthy", "webhook");
        let healthy_observer = healthy.clone();

        system
            .commit_runtime_targets(vec![Box::new(rejecting), Box::new(healthy)], AuditSystemState::Running)
            .await
            .expect("activation failure must stay isolated");

        assert_eq!(system.list_targets().await, vec!["healthy:webhook".to_string()]);
        assert_eq!(rejecting_observer.close_call_count(), 1);
        assert_eq!(healthy_observer.close_call_count(), 0);
        assert_eq!(system.get_state().await, AuditSystemState::Running);
        system.close().await.expect("system should close");
    }

    #[tokio::test]
    async fn reload_replaces_queue_store_after_old_worker_stops_without_ghost_entries() {
        let dir = TestDir::new("queue-handoff");
        let queue_path = dir.path().join("queue");
        let old_store = queue_store(&queue_path);
        old_store.open().expect("old queue should open");
        let seeded = old_store.put_raw(b"queued-event").expect("queue entry should be written");
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook").with_store(Arc::new(old_store.clone()));
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }
        let deleted = Arc::new(AtomicBool::new(false));
        let worker_store = old_store.clone();
        let worker_deleted = deleted.clone();
        let (cancel_tx, mut cancel_rx) = mpsc::channel(1);
        let old_worker = tokio::spawn(async move {
            let _ = cancel_rx.recv().await;
            worker_store.del(&seeded).expect("old worker should delete its entry");
            worker_deleted.store(true, Ordering::SeqCst);
        });
        {
            let mut replay_workers = system.stream_cancellers.write().await;
            replay_workers.insert_with_handle("old:webhook".to_string(), cancel_tx, old_worker);
        }

        let new_store = queue_store(&queue_path);
        let new_store_handle = new_store.clone();
        let new = MockTarget::new("new", "webhook").with_store(Arc::new(new_store));
        system
            .commit_runtime_targets(vec![Box::new(new)], AuditSystemState::Running)
            .await
            .expect("handoff should succeed");

        assert!(deleted.load(Ordering::SeqCst), "old worker must be joined before the new store opens");
        assert!(
            new_store_handle.is_empty(),
            "new store must not retain ghost entries deleted by the old worker"
        );
        assert_eq!(system.runtime_status_snapshot().await.replay_worker_count, 1);
        system.close().await.expect("system should close");
    }

    #[tokio::test]
    async fn handoff_drains_inflight_dispatch_and_stops_old_worker_before_opening_store() {
        let dir = TestDir::new("quiesce");
        let system = AuditSystem::new();
        let save_entered = Arc::new(Notify::new());
        let save_release = Arc::new(Notify::new());
        let old = MockTarget::new("old", "webhook").with_first_save_gate(save_entered.clone(), save_release.clone());
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }
        let worker_stopped = Arc::new(AtomicBool::new(false));
        let worker_flag = worker_stopped.clone();
        let (cancel_tx, mut cancel_rx) = mpsc::channel(1);
        let old_worker = tokio::spawn(async move {
            let _ = cancel_rx.recv().await;
            worker_flag.store(true, Ordering::SeqCst);
        });
        {
            let mut replay_workers = system.stream_cancellers.write().await;
            replay_workers.insert_with_handle("old:webhook".to_string(), cancel_tx, old_worker);
        }

        let open_started = Arc::new(Notify::new());
        let worker_stopped_at_open = Arc::new(AtomicBool::new(false));
        let open_started_closure = open_started.clone();
        let worker_flag = worker_stopped.clone();
        let observed_flag = worker_stopped_at_open.clone();
        let new_store = TestQueuedStore::new(queue_store(&dir.path().join("new-queue")), move || {
            open_started_closure.notify_one();
            observed_flag.store(worker_flag.load(Ordering::SeqCst), Ordering::SeqCst);
        });
        let new = MockTarget::new("new", "webhook").with_store(Arc::new(new_store));

        let dispatch_system = system.clone();
        let dispatch_task = tokio::spawn(async move { dispatch_system.dispatch(Arc::new(AuditEntry::default())).await });
        tokio::time::timeout(Duration::from_secs(2), save_entered.notified())
            .await
            .expect("dispatch should reach the old target save");

        let reload_system = system.clone();
        let reload_task = tokio::spawn(async move {
            reload_system
                .commit_runtime_targets(vec![Box::new(new)], AuditSystemState::Running)
                .await
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), open_started.notified())
                .await
                .is_err(),
            "new store must not open while a dispatch save is still in flight"
        );
        assert!(
            !worker_stopped.load(Ordering::SeqCst),
            "old worker must not stop before in-flight dispatch drains"
        );
        save_release.notify_one();
        dispatch_task
            .await
            .expect("dispatch task should join")
            .expect("dispatch should complete");
        reload_task
            .await
            .expect("reload task should join")
            .expect("reload should complete");
        assert!(
            worker_stopped_at_open.load(Ordering::SeqCst),
            "old worker must be stopped before the new store opens"
        );
        system.close().await.expect("system should close");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn blocked_old_target_close_does_not_hold_locks_or_block_newer_commit() {
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook");
        old.set_block_on_close(true);
        let old_observer = old.clone();
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }

        let first = MockTarget::new("first", "webhook");
        let first_system = system.clone();
        let first_task = tokio::spawn(async move {
            first_system
                .commit_runtime_targets(vec![Box::new(first)], AuditSystemState::Running)
                .await
        });
        let close_started = old_observer.close_started();
        tokio::time::timeout(Duration::from_secs(2), close_started.notified())
            .await
            .expect("old target close should start");

        assert!(system.registry.try_lock().is_ok(), "registry lock must not be held during target close");
        assert!(
            system.stream_cancellers.try_read().is_ok(),
            "replay worker lock must not be held during target close"
        );
        assert!(system.lifecycle_lock.try_lock().is_ok(), "lifecycle lock must be released before cleanup");
        assert_eq!(system.runtime_status_snapshot().await.target_count, 1);

        let second = MockTarget::new("second", "webhook");
        let second_system = system.clone();
        tokio::time::timeout(Duration::from_secs(2), async move {
            second_system
                .commit_runtime_targets(vec![Box::new(second)], AuditSystemState::Running)
                .await
        })
        .await
        .expect("newer commit must not wait for old target close")
        .expect("newer commit should succeed");

        old_observer.close_gate().add_permits(1);
        first_task
            .await
            .expect("first commit task should join")
            .expect("first commit should succeed");
        system.close().await.expect("system should close");
    }

    #[tokio::test]
    async fn reload_with_all_target_creation_failures_preserves_running_runtime() {
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook");
        let old_observer = old.clone();
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }
        let old_config = rustfs_config::server_config::Config(HashMap::new());
        *system.config.write().await = Some(old_config.clone());
        let (cancel_tx, mut cancel_rx) = mpsc::channel(1);
        let old_worker = tokio::spawn(async move {
            let _ = cancel_rx.recv().await;
        });
        {
            let mut replay_workers = system.stream_cancellers.write().await;
            replay_workers.insert_with_handle("old:webhook".to_string(), cancel_tx, old_worker);
        }

        let mut bad_kvs = rustfs_config::server_config::KVS::new();
        bad_kvs.insert(rustfs_config::ENABLE_KEY.to_string(), "enable".to_string());
        let mut bad_config = rustfs_config::server_config::Config(HashMap::new());
        bad_config
            .0
            .insert("audit_webhook".to_string(), HashMap::from([("bad".to_string(), bad_kvs)]));

        let result = system.reload_config(bad_config).await;

        match result {
            Err(AuditError::Target(rustfs_targets::TargetError::Initialization(summary))) => {
                assert!(summary.contains("webhook/bad"), "unexpected failure summary: {summary}");
            }
            other => panic!("all-failed target config must return a typed target error, got {other:?}"),
        }
        assert_eq!(system.get_state().await, AuditSystemState::Running);
        assert_eq!(system.list_targets().await, vec!["old:webhook".to_string()]);
        assert_eq!(*system.config.read().await, Some(old_config));
        assert_eq!(old_observer.close_call_count(), 0, "old runtime must stay open");
        let status = system.runtime_status_snapshot().await;
        assert_eq!(status.target_count, 1);
        assert_eq!(status.replay_worker_count, 1, "old replay worker must stay attached");
        system
            .dispatch(Arc::new(AuditEntry::default()))
            .await
            .expect("preserved runtime must remain usable");
        assert_eq!(old_observer.save_call_count(), 1);
        system.close().await.expect("system should close");
        assert_eq!(old_observer.close_call_count(), 1);
    }

    #[tokio::test]
    async fn reload_after_close_does_not_resurrect_runtime() {
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook");
        let old_observer = old.clone();
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }

        system.close().await.expect("system should close");
        assert_eq!(system.get_state().await, AuditSystemState::Stopped);
        assert_eq!(old_observer.close_call_count(), 1);
        assert!(system.config.read().await.is_none());

        let result = system
            .reload_config(rustfs_config::server_config::Config(HashMap::new()))
            .await;
        assert!(
            matches!(result, Err(AuditError::NotInitialized(_))),
            "reload after close must not resurrect the runtime, got {result:?}"
        );
        assert_eq!(system.get_state().await, AuditSystemState::Stopped);
        assert!(system.list_targets().await.is_empty());
        assert_eq!(system.runtime_status_snapshot().await.replay_worker_count, 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn close_waits_for_inflight_handoff_and_leaves_stopped_runtime() {
        let dir = TestDir::new("close-race");
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook");
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }

        let open_started = Arc::new(Notify::new());
        let gate = Arc::new(ThreadGate::default());
        let open_started_closure = open_started.clone();
        let gate_closure = gate.clone();
        let new_store = TestQueuedStore::new(queue_store(&dir.path().join("new-queue")), move || {
            open_started_closure.notify_one();
            gate_closure.wait();
        });
        let new = MockTarget::new("new", "webhook").with_store(Arc::new(new_store));
        let commit_system = system.clone();
        let commit_task = tokio::spawn(async move {
            commit_system
                .commit_runtime_targets(vec![Box::new(new)], AuditSystemState::Running)
                .await
        });
        tokio::time::timeout(Duration::from_secs(2), open_started.notified())
            .await
            .expect("handoff should reach the queue store open");

        let close_system = system.clone();
        let mut close_task = tokio::spawn(async move { close_system.close().await });
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut close_task)
                .await
                .is_err(),
            "close must wait for the in-flight lifecycle handoff"
        );
        gate.release();
        commit_task
            .await
            .expect("commit task should join")
            .expect("commit should succeed");
        close_task
            .await
            .expect("close task should join")
            .expect("close should succeed");

        assert_eq!(system.get_state().await, AuditSystemState::Stopped);
        assert!(system.list_targets().await.is_empty());
        let status = system.runtime_status_snapshot().await;
        assert_eq!(status.target_count, 0);
        assert_eq!(status.replay_worker_count, 0);
    }

    #[tokio::test]
    async fn failed_commit_preserves_cached_config() {
        let dir = TestDir::new("config-rollback");
        let system = AuditSystem::new();
        let old_config = rustfs_config::server_config::Config(HashMap::new());
        *system.config.write().await = Some(old_config.clone());
        let old = MockTarget::new("old", "webhook");
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }

        let rejecting_store = TestQueuedStore::new(queue_store(&dir.path().join("bad-queue")), || {}).with_clone_panic();
        let rejecting = MockTarget::new("bad", "webhook").with_store(Arc::new(rejecting_store));
        let mut new_config = rustfs_config::server_config::Config(HashMap::new());
        new_config.0.insert("marker".to_string(), HashMap::new());
        let lifecycle = system.lifecycle_lock.clone().lock_owned().await;
        let (result, cleanup) = system
            .commit_runtime_targets_locked(vec![Box::new(rejecting)], AuditSystemState::Running, Some(&new_config), Vec::new())
            .await;
        drop(lifecycle);
        cleanup
            .finish(&system.runtime_facade())
            .await
            .expect("rejected target should close cleanly");

        assert!(result.is_err(), "all-rejected activation must fail");
        assert_eq!(system.get_state().await, AuditSystemState::Running);
        assert_eq!(system.list_targets().await, vec!["old:webhook".to_string()]);
        assert_eq!(*system.config.read().await, Some(old_config));
    }

    #[tokio::test]
    async fn empty_reload_close_failure_does_not_leave_running_without_targets() {
        let system = AuditSystem::new();
        let old = MockTarget::new("old", "webhook").with_close_failures(usize::MAX);
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }

        let result = system
            .reload_config(rustfs_config::server_config::Config(HashMap::new()))
            .await;

        assert!(result.is_err(), "the close failure must be reported");
        assert_eq!(system.get_state().await, AuditSystemState::Stopped);
        assert!(system.list_targets().await.is_empty());
        assert!(
            matches!(system.dispatch(Arc::new(AuditEntry::default())).await, Err(AuditError::NotInitialized(_))),
            "a stopped system must reject dispatch rather than silently accepting it"
        );
    }

    /// backlog#970: a reload/commit must tear down the previous replay workers
    /// and close the old targets before activating the replacement set, so the
    /// old and new workers never drain the same store concurrently. Seed an old
    /// target plus a replay worker, commit a new target, and assert the old one
    /// was closed and its worker stopped while the new one is installed.
    #[tokio::test]
    async fn commit_closes_old_targets_before_installing_new() {
        let system = AuditSystem::new();

        let old = MockTarget::new("old", "webhook");
        let old_observer = old.clone();
        {
            let mut registry = system.registry.lock().await;
            registry.add_target("old:webhook".to_string(), Box::new(old));
        }
        {
            let mut replay_workers = system.stream_cancellers.write().await;
            let (cancel_tx, _cancel_rx) = mpsc::channel(1);
            replay_workers.insert("old:webhook".to_string(), cancel_tx);
        }
        {
            let mut state = system.state.write().await;
            *state = AuditSystemState::Running;
        }

        let new = MockTarget::new("new", "webhook");
        let new_observer = new.clone();
        system
            .commit_runtime_targets(vec![Box::new(new)], AuditSystemState::Running)
            .await
            .expect("commit should succeed");

        // Old target closed exactly once during the pre-install shutdown.
        assert_eq!(old_observer.close_call_count(), 1);
        // New target installed and left open.
        assert_eq!(new_observer.close_call_count(), 0);
        assert_eq!(system.list_targets().await, vec!["new:webhook".to_string()]);
        // Old replay worker stopped; the store-less new target adds none.
        assert_eq!(system.runtime_status_snapshot().await.replay_worker_count, 0);
        assert_eq!(system.get_state().await, AuditSystemState::Running);
    }
}
