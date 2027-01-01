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

use super::super::*;
use futures::future::BoxFuture;

fn validate_table_maintenance_config_version(version: u16) -> TableCatalogStoreResult<()> {
    if version != TABLE_MAINTENANCE_CONFIG_VERSION {
        return Err(TableCatalogStoreError::Invalid(
            "unsupported table maintenance config entry version".to_string(),
        ));
    }
    Ok(())
}

pub fn validate_table_maintenance_config(config: &TableMaintenanceConfig) -> TableCatalogStoreResult<()> {
    validate_table_maintenance_config_version(config.version)?;
    if config.worker_lease_timeout_seconds == 0 {
        return Err(TableCatalogStoreError::Invalid(
            "worker-lease-timeout-seconds must be greater than zero".to_string(),
        ));
    }
    if config.worker_lease_timeout_seconds > TABLE_MAINTENANCE_WORKER_LEASE_TIMEOUT_MAX_SECONDS {
        return Err(TableCatalogStoreError::Invalid(format!(
            "worker-lease-timeout-seconds cannot exceed {TABLE_MAINTENANCE_WORKER_LEASE_TIMEOUT_MAX_SECONDS}"
        )));
    }
    if config.max_retry_attempts > 10 {
        return Err(TableCatalogStoreError::Invalid("max-retry-attempts cannot exceed 10".to_string()));
    }
    if config.max_retry_attempts > 0 && config.retry_initial_backoff_seconds == 0 {
        return Err(TableCatalogStoreError::Invalid(
            "retry-initial-backoff-seconds must be greater than zero when retry is enabled".to_string(),
        ));
    }
    if config.max_retry_attempts > 0 && config.retry_initial_backoff_seconds > TABLE_MAINTENANCE_RETRY_BACKOFF_MAX_SECONDS {
        return Err(TableCatalogStoreError::Invalid(format!(
            "retry-initial-backoff-seconds cannot exceed {TABLE_MAINTENANCE_RETRY_BACKOFF_MAX_SECONDS}"
        )));
    }
    if config.max_retry_attempts > 0 && config.retry_max_backoff_seconds > TABLE_MAINTENANCE_RETRY_BACKOFF_MAX_SECONDS {
        return Err(TableCatalogStoreError::Invalid(format!(
            "retry-max-backoff-seconds cannot exceed {TABLE_MAINTENANCE_RETRY_BACKOFF_MAX_SECONDS}"
        )));
    }
    if config.max_retry_attempts > 0 && config.retry_max_backoff_seconds < config.retry_initial_backoff_seconds {
        return Err(TableCatalogStoreError::Invalid(
            "retry-max-backoff-seconds must be greater than or equal to retry-initial-backoff-seconds".to_string(),
        ));
    }
    if config.quarantine_enabled && config.quarantine_retention_seconds == 0 {
        return Err(TableCatalogStoreError::Invalid(
            "quarantine-retention-seconds must be greater than zero when quarantine is enabled".to_string(),
        ));
    }
    Ok(())
}

use rustfs_concurrency::adaptive::{NodeAdmission, NodePermit};
use std::num::{NonZeroU16, NonZeroU64, NonZeroUsize};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::vector_observability::{
    VectorDiagnostics, VectorIndexBuildEligibility, VectorIndexKind, VectorIoDirection, VectorMaintenanceMemoryRejection,
    VectorMaintenanceTaskType, publish_vector_maintenance_io_in_flight, publish_vector_maintenance_memory_gauges,
    record_vector_maintenance_completed_batch, record_vector_maintenance_io_transfer, record_vector_maintenance_io_wait,
    record_vector_maintenance_memory_rejection,
};

pub const VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES: u64 = 65_536;
pub const VECTOR_MAINTENANCE_MAX_BATCH_BYTES: u64 = 16 * 1024 * 1024;
pub const VECTOR_MAINTENANCE_MAX_RETAINED_BATCHES: usize = 2;
pub const ENV_S3VECTORS_MAINTENANCE_ENABLE: &str = "RUSTFS_S3VECTORS_MAINTENANCE_ENABLE";
pub const ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT: &str = "RUSTFS_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT";

#[derive(Clone, Debug)]
pub struct VectorMaintenanceRuntimeConfig {
    pub enabled: bool,
    /// Server-local access to the bounded queue for committed search builds.
    pub text_build_requests: Option<Arc<super::periodic::VectorTextBuildRequests>>,
    /// Optional instance-bound diagnostic ring buffers; defaults to the global bounded ring.
    pub diagnostics: Option<Arc<VectorDiagnostics>>,
    pub execution_account: String,
    pub discovery_interval: Duration,
    pub pass_admission_budget: Duration,
    pub execution_admission_budget: Duration,
    pub resources_per_pass: NonZeroUsize,
    pub discovery_calls_per_pass: NonZeroUsize,
    pub queue_capacity: NonZeroUsize,
    pub queue_bytes: NonZeroUsize,
    pub compute_concurrency: NonZeroUsize,
    pub control_concurrency: NonZeroUsize,
    pub memory_bytes: NonZeroU64,
    pub io_concurrency: NonZeroUsize,
    pub delete_batch_size: NonZeroUsize,
    pub lease_duration: Duration,
    pub heartbeat_interval: Duration,
    pub max_attempts: NonZeroU16,
    pub retry_initial_backoff: Duration,
    pub retry_max_backoff: Duration,
}

impl Default for VectorMaintenanceRuntimeConfig {
    fn default() -> Self {
        Self {
            text_build_requests: None,
            diagnostics: None,
            enabled: rustfs_config::DEFAULT_S3VECTORS_MAINTENANCE_ENABLE.is_enabled(),
            execution_account: String::new(),
            discovery_interval: Duration::from_secs(300),
            pass_admission_budget: Duration::from_secs(30),
            execution_admission_budget: Duration::from_secs(900),
            resources_per_pass: NonZeroUsize::new(8).expect("nonzero constant"),
            discovery_calls_per_pass: NonZeroUsize::new(64).expect("nonzero constant"),
            queue_capacity: NonZeroUsize::new(64).expect("nonzero constant"),
            queue_bytes: NonZeroUsize::new(1024 * 1024).expect("nonzero constant"),
            compute_concurrency: NonZeroUsize::MIN,
            control_concurrency: NonZeroUsize::MIN,
            memory_bytes: NonZeroU64::new(256 * 1024 * 1024).expect("nonzero constant"),
            io_concurrency: NonZeroUsize::new(2).expect("nonzero constant"),
            delete_batch_size: NonZeroUsize::new(32).expect("nonzero constant"),
            lease_duration: Duration::from_secs(900),
            heartbeat_interval: Duration::from_secs(60),
            max_attempts: NonZeroU16::new(3).expect("nonzero constant"),
            retry_initial_backoff: Duration::from_secs(5),
            retry_max_backoff: Duration::from_secs(300),
        }
    }
}

impl VectorMaintenanceRuntimeConfig {
    /// Convert the runtime lease and retry settings into the persisted policy.
    ///
    /// # Errors
    /// Rejects settings outside the supported job policy limits.
    pub fn job_policy(&self) -> TableCatalogStoreResult<VectorMaintenancePolicyV1> {
        VectorMaintenancePolicyV1::try_new(
            self.lease_duration.as_secs(),
            self.heartbeat_interval.as_secs(),
            self.max_attempts.get(),
            self.retry_initial_backoff.as_secs(),
            self.retry_max_backoff.as_secs(),
        )
    }

    /// Parse one instance's persisted snapshot. IAM admission remains instance-bound.
    pub fn from_server_config(config: &rustfs_config::server_config::Config) -> TableCatalogStoreResult<Self> {
        let mut runtime = Self::default();
        let Some(targets) = config.0.get(rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS) else {
            runtime.validate()?;
            return Ok(runtime);
        };
        if targets.len() != 1 || !targets.contains_key(rustfs_config::DEFAULT_DELIMITER) {
            return Err(vector_config_error("only the default target is supported"));
        }
        let kvs = &targets[rustfs_config::DEFAULT_DELIMITER];
        let mut enable_seen = false;
        let mut account_seen = false;
        for kv in &kvs.0 {
            match kv.key.as_str() {
                rustfs_config::ENABLE_KEY if !enable_seen => {
                    enable_seen = true;
                    runtime.enabled = match kv.value.as_str() {
                        "off" => false,
                        "on" => true,
                        _ => return Err(vector_config_error("enable must be off or on")),
                    };
                }
                rustfs_config::S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT if !account_seen => {
                    account_seen = true;
                    runtime.execution_account.clone_from(&kv.value);
                }
                _ => return Err(vector_config_error("unknown or duplicate key")),
            }
        }
        runtime.validate()?;
        Ok(runtime)
    }

    /// Apply explicit process environment overrides (`RUSTFS_S3VECTORS_MAINTENANCE_ENABLE`
    /// and `RUSTFS_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT`) on top of the server snapshot.
    pub fn with_env_overrides(self) -> TableCatalogStoreResult<Self> {
        let enable = std::env::var(ENV_S3VECTORS_MAINTENANCE_ENABLE).ok();
        let account = std::env::var(ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT).ok();
        self.apply_env_overrides(enable.as_deref(), account.as_deref())
    }

    pub fn apply_env_overrides(mut self, enable: Option<&str>, execution_account: Option<&str>) -> TableCatalogStoreResult<Self> {
        if let Some(raw) = enable.map(str::trim).filter(|value| !value.is_empty()) {
            self.enabled = match raw {
                "off" | "false" | "0" => false,
                "on" | "true" | "1" => true,
                _ => return Err(vector_config_error("enable override must be off/false/0 or on/true/1")),
            };
        }
        if let Some(account) = execution_account {
            self.execution_account = account.to_owned();
        }
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> TableCatalogStoreResult<()> {
        let account = &self.execution_account;
        if !account.is_empty()
            && (account == rustfs_config::S3VECTORS_MAINTENANCE_SYSTEM_ACCOUNT
                || !rustfs_policy::auth::is_access_key_valid(account)
                || account.len() > 65_536
                || account.chars().any(char::is_control)
                || account.contains(['/', '\\'])
                || matches!(account.as_str(), "." | "..")
                || rustfs_policy::auth::contains_reserved_chars(account)
                || account.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX))
        {
            return Err(vector_config_error("invalid execution_account"));
        }
        for (value, min, max) in [
            (self.discovery_interval, 30, 86_400),
            (self.pass_admission_budget, 1, 300),
            (self.execution_admission_budget, 1, 86_400),
            (self.lease_duration, 120, 86_400),
            (self.heartbeat_interval, 1, 28_800),
            (self.retry_initial_backoff, 1, 86_400),
            (self.retry_max_backoff, 1, 86_400),
        ] {
            if value.subsec_nanos() != 0 || !(min..=max).contains(&value.as_secs()) {
                return Err(vector_config_error("duration is outside its supported whole-second range"));
            }
        }
        for (value, min, max) in [
            (self.resources_per_pass.get(), 1, 64),
            (self.discovery_calls_per_pass.get(), 1, 1024),
            (self.queue_capacity.get(), 2, 1024),
            (self.queue_bytes.get(), 65_536, 16 * 1024 * 1024),
            (self.compute_concurrency.get(), 1, 8),
            (self.control_concurrency.get(), 1, 4),
            (self.io_concurrency.get(), 1, 16),
            (self.delete_batch_size.get(), 1, 32),
            (usize::from(self.max_attempts.get()), 1, 10),
        ] {
            if !(min..=max).contains(&value) {
                return Err(vector_config_error("resource limit is outside its supported range"));
            }
        }
        if !self.queue_capacity.get().is_multiple_of(2)
            || !self.queue_bytes.get().is_multiple_of(2)
            || !(VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES..=4 * 1024 * 1024 * 1024).contains(&self.memory_bytes.get())
            || !self.memory_bytes.get().is_multiple_of(VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES)
            || u64::try_from(self.queue_bytes.get()).map_or(true, |bytes| bytes > self.memory_bytes.get())
            || self
                .heartbeat_interval
                .checked_mul(3)
                .is_none_or(|interval| interval > self.lease_duration)
            || self.retry_initial_backoff > self.retry_max_backoff
        {
            return Err(vector_config_error("inconsistent resource or lease limits"));
        }
        Ok(())
    }
}

fn vector_config_error(message: &str) -> TableCatalogStoreError {
    TableCatalogStoreError::Invalid(format!("invalid vector maintenance configuration: {message}"))
}

pub struct VectorMaintenanceDiscoveryBudget {
    cancellation: CancellationToken,
    deadline: Instant,
    remaining_calls: AtomicUsize,
    pub(super) text_build_only: bool,
    pub(super) include_optimizations: bool,
}

impl VectorMaintenanceDiscoveryBudget {
    pub fn new(cancellation: CancellationToken, deadline: Instant, calls: NonZeroUsize) -> Self {
        Self {
            cancellation,
            deadline,
            remaining_calls: AtomicUsize::new(calls.get()),
            text_build_only: false,
            include_optimizations: true,
        }
    }

    /// Whether discovery is restricted to user-requested metadata builds.
    pub fn text_build_only(&self) -> bool {
        self.text_build_only
    }

    /// Whether performance optimization tasks (`AnnBuild`, `Compaction`) are enabled for this pass.
    pub fn include_optimizations(&self) -> bool {
        self.include_optimizations
    }

    pub fn with_include_optimizations(mut self, include: bool) -> Self {
        self.include_optimizations = include;
        self
    }

    pub fn try_start_call(&self) -> bool {
        !self.stopped()
            && self
                .remaining_calls
                .try_update(Ordering::AcqRel, Ordering::Acquire, |remaining| remaining.checked_sub(1))
                .is_ok()
    }

    /// Charge one catalog read. Only existing jobs can interrupt preparation.
    /// Resolve a completed error outside the cancellation window.
    pub(super) async fn read_target_input<T>(
        &self,
        existing_job: bool,
        read: impl std::future::Future<Output = TableCatalogStoreResult<Option<T>>>,
    ) -> TableCatalogStoreResult<Option<T>> {
        if !self.try_start_call() {
            return Ok(None);
        }
        tokio::select! {
            biased;
            result = read => result,
            _ = self.cancellation.cancelled(), if existing_job => Ok(None),
        }
    }

    pub fn stopped(&self) -> bool {
        self.cancellation.is_cancelled() || Instant::now() >= self.deadline || self.remaining_calls() == 0
    }

    pub fn remaining_calls(&self) -> usize {
        self.remaining_calls.load(Ordering::Acquire)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum VectorMaintenanceBudgetError {
    #[error("vector maintenance admission stopped")]
    Stopped,
    #[error("vector maintenance capacity is unavailable")]
    Unavailable,
    #[error("vector maintenance buffer exceeds its budget")]
    Exceeded { requested_bytes: u64, limit_bytes: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VectorMaintenanceLane {
    Compute,
    Control,
}

#[derive(Debug, Default)]
struct VectorMaintenanceBudgetAccountingState {
    reserved_memory_bytes: u64,
    peak_memory_bytes: u64,
    in_flight_io: u64,
}

#[derive(Debug, Default)]
struct VectorMaintenanceBudgetAccounting {
    state: parking_lot::Mutex<VectorMaintenanceBudgetAccountingState>,
}

impl VectorMaintenanceBudgetAccounting {
    fn reserved_memory_bytes(&self) -> u64 {
        self.state.lock().reserved_memory_bytes
    }

    fn peak_memory_bytes(&self) -> u64 {
        self.state.lock().peak_memory_bytes
    }

    fn in_flight_io(&self) -> u64 {
        self.state.lock().in_flight_io
    }

    fn on_memory_reserved(&self, granted_bytes: u64) {
        let mut state = self.state.lock();
        state.reserved_memory_bytes = state.reserved_memory_bytes.saturating_add(granted_bytes);
        state.peak_memory_bytes = state.peak_memory_bytes.max(state.reserved_memory_bytes);
        publish_vector_maintenance_memory_gauges(state.reserved_memory_bytes, state.peak_memory_bytes);
    }

    fn on_memory_released(&self, granted_bytes: u64) {
        let mut state = self.state.lock();
        state.reserved_memory_bytes = state.reserved_memory_bytes.saturating_sub(granted_bytes);
        publish_vector_maintenance_memory_gauges(state.reserved_memory_bytes, state.peak_memory_bytes);
    }

    fn on_io_acquired(&self) {
        let mut state = self.state.lock();
        state.in_flight_io = state.in_flight_io.saturating_add(1);
        publish_vector_maintenance_io_in_flight(state.in_flight_io);
    }

    fn on_io_released(&self) {
        let mut state = self.state.lock();
        state.in_flight_io = state.in_flight_io.saturating_sub(1);
        publish_vector_maintenance_io_in_flight(state.in_flight_io);
    }
}

#[derive(Debug, Default)]
pub struct VectorMaintenanceTaskTelemetry {
    live_memory_bytes: AtomicU64,
    peak_memory_bytes: AtomicU64,
    io_read_ops: AtomicU64,
    io_read_bytes: AtomicU64,
    io_write_ops: AtomicU64,
    io_write_bytes: AtomicU64,
    completed_batches: AtomicU64,
    is_retry: AtomicBool,
    job_id: parking_lot::Mutex<Option<Uuid>>,
    attempt: AtomicUsize,
    base_generation: AtomicU64,
    published_generation: AtomicU64,
    manifest_version: AtomicU64,
    index_eligibility: parking_lot::Mutex<Option<(VectorIndexKind, VectorIndexBuildEligibility)>>,
    completed_indices: parking_lot::Mutex<Vec<VectorIndexKind>>,
}

#[derive(Debug, Clone, Default)]
pub struct VectorMaintenanceTaskTelemetrySnapshot {
    pub peak_memory_bytes: u64,
    pub io_read_ops: u64,
    pub io_read_bytes: u64,
    pub io_write_ops: u64,
    pub io_write_bytes: u64,
    pub completed_batches: u64,
    pub is_retry: bool,
    pub job_id: Option<Uuid>,
    pub attempt: Option<u16>,
    pub base_generation: Option<u64>,
    pub published_generation: Option<u64>,
    pub manifest_version: Option<u64>,
    pub index_eligibility: Option<(VectorIndexKind, VectorIndexBuildEligibility)>,
    pub completed_indices: Vec<VectorIndexKind>,
}

impl VectorMaintenanceTaskTelemetry {
    fn on_memory_reserved(&self, granted_bytes: u64) {
        let live = self
            .live_memory_bytes
            .fetch_add(granted_bytes, Ordering::AcqRel)
            .saturating_add(granted_bytes);
        self.peak_memory_bytes.fetch_max(live, Ordering::AcqRel);
    }

    fn on_memory_released(&self, granted_bytes: u64) {
        self.live_memory_bytes.fetch_sub(granted_bytes, Ordering::AcqRel);
    }

    pub fn snapshot(&self) -> VectorMaintenanceTaskTelemetrySnapshot {
        let attempt = self.attempt.load(Ordering::Acquire);
        let base_gen = self.base_generation.load(Ordering::Acquire);
        let pub_gen = self.published_generation.load(Ordering::Acquire);
        let manifest_ver = self.manifest_version.load(Ordering::Acquire);
        VectorMaintenanceTaskTelemetrySnapshot {
            peak_memory_bytes: self.peak_memory_bytes.load(Ordering::Acquire),
            io_read_ops: self.io_read_ops.load(Ordering::Acquire),
            io_read_bytes: self.io_read_bytes.load(Ordering::Acquire),
            io_write_ops: self.io_write_ops.load(Ordering::Acquire),
            io_write_bytes: self.io_write_bytes.load(Ordering::Acquire),
            completed_batches: self.completed_batches.load(Ordering::Acquire),
            is_retry: self.is_retry.load(Ordering::Acquire),
            job_id: *self.job_id.lock(),
            attempt: (attempt > 0).then(|| u16::try_from(attempt).unwrap_or(u16::MAX)),
            base_generation: (base_gen > 0).then_some(base_gen),
            published_generation: (pub_gen > 0).then_some(pub_gen),
            manifest_version: (manifest_ver > 0).then_some(manifest_ver),
            index_eligibility: *self.index_eligibility.lock(),
            completed_indices: self.completed_indices.lock().clone(),
        }
    }
}

pub struct VectorMaintenanceBudgets {
    memory: Arc<Semaphore>,
    memory_bytes: u64,
    io: Arc<Semaphore>,
    batches: Arc<Semaphore>,
    compute: Arc<Semaphore>,
    control: Arc<Semaphore>,
    active_resources: Mutex<Vec<CatalogResourceIdentity>>,
    node: Option<Arc<NodeAdmission>>,
    accounting: Arc<VectorMaintenanceBudgetAccounting>,
}

#[derive(Debug)]
pub struct VectorMaintenanceMemoryReservation {
    _permit: OwnedSemaphorePermit,
    accounting: Arc<VectorMaintenanceBudgetAccounting>,
    task: Option<Arc<VectorMaintenanceTaskTelemetry>>,
    granted_bytes: u64,
}

impl Drop for VectorMaintenanceMemoryReservation {
    fn drop(&mut self) {
        if let Some(task) = &self.task {
            task.on_memory_released(self.granted_bytes);
        }
        self.accounting.on_memory_released(self.granted_bytes);
    }
}

#[derive(Debug)]
pub struct VectorMaintenanceIoPermit {
    _permit: OwnedSemaphorePermit,
    accounting: Arc<VectorMaintenanceBudgetAccounting>,
}

impl Drop for VectorMaintenanceIoPermit {
    fn drop(&mut self) {
        self.accounting.on_io_released();
    }
}

#[derive(Debug)]
pub struct VectorMaintenanceBatchReservation {
    _memory: Arc<VectorMaintenanceMemoryReservation>,
    _slot: OwnedSemaphorePermit,
}

pub struct VectorMaintenanceTaskPermit {
    budgets: Arc<VectorMaintenanceBudgets>,
    resource: CatalogResourceIdentity,
    _lane: OwnedSemaphorePermit,
    node: Option<NodePermit>,
}

impl VectorMaintenanceBudgets {
    pub fn new(config: &VectorMaintenanceRuntimeConfig, node: Option<Arc<NodeAdmission>>) -> TableCatalogStoreResult<Arc<Self>> {
        config.validate()?;
        let units = usize::try_from(config.memory_bytes.get() / VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES)
            .map_err(|_| vector_config_error("memory units exceed the platform limit"))?;
        Ok(Arc::new(Self {
            memory: Arc::new(Semaphore::new(units)),
            memory_bytes: config.memory_bytes.get(),
            io: Arc::new(Semaphore::new(config.io_concurrency.get())),
            batches: Arc::new(Semaphore::new(VECTOR_MAINTENANCE_MAX_RETAINED_BATCHES)),
            compute: Arc::new(Semaphore::new(config.compute_concurrency.get())),
            control: Arc::new(Semaphore::new(config.control_concurrency.get())),
            active_resources: Mutex::new(Vec::with_capacity(config.compute_concurrency.get() + config.control_concurrency.get())),
            node,
            accounting: Arc::default(),
        }))
    }

    pub fn reserved_memory_bytes(&self) -> u64 {
        self.accounting.reserved_memory_bytes()
    }

    pub fn peak_memory_bytes(&self) -> u64 {
        self.accounting.peak_memory_bytes()
    }

    pub fn in_flight_io(&self) -> u64 {
        self.accounting.in_flight_io()
    }

    fn try_reserve_memory_for_task(
        &self,
        bytes: u64,
        task: Option<Arc<VectorMaintenanceTaskTelemetry>>,
    ) -> Result<Arc<VectorMaintenanceMemoryReservation>, VectorMaintenanceBudgetError> {
        let units = bytes
            .checked_add(VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES - 1)
            .map(|bytes| bytes / VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES)
            .and_then(|units| u32::try_from(units).ok())
            .filter(|_| bytes <= self.memory_bytes)
            .ok_or_else(|| {
                record_vector_maintenance_memory_rejection(VectorMaintenanceMemoryRejection::Exceeded);
                VectorMaintenanceBudgetError::Exceeded {
                    requested_bytes: bytes,
                    limit_bytes: self.memory_bytes,
                }
            })?;
        let permit = self.memory.clone().try_acquire_many_owned(units).map_err(|_| {
            record_vector_maintenance_memory_rejection(VectorMaintenanceMemoryRejection::Unavailable);
            VectorMaintenanceBudgetError::Unavailable
        })?;
        let granted_bytes = u64::from(units).saturating_mul(VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES);
        self.accounting.on_memory_reserved(granted_bytes);
        if let Some(task) = &task {
            task.on_memory_reserved(granted_bytes);
        }
        Ok(Arc::new(VectorMaintenanceMemoryReservation {
            _permit: permit,
            accounting: self.accounting.clone(),
            task,
            granted_bytes,
        }))
    }

    /// Shared buffers retain this same owner until their last clone is released.
    pub fn try_reserve_memory(
        &self,
        bytes: u64,
    ) -> Result<Arc<VectorMaintenanceMemoryReservation>, VectorMaintenanceBudgetError> {
        self.try_reserve_memory_for_task(bytes, None)
    }

    fn try_reserve_batch_for_task(
        &self,
        bytes: u64,
        task: Option<Arc<VectorMaintenanceTaskTelemetry>>,
    ) -> Result<Arc<VectorMaintenanceBatchReservation>, VectorMaintenanceBudgetError> {
        if bytes > VECTOR_MAINTENANCE_MAX_BATCH_BYTES {
            record_vector_maintenance_memory_rejection(VectorMaintenanceMemoryRejection::Exceeded);
            return Err(VectorMaintenanceBudgetError::Exceeded {
                requested_bytes: bytes,
                limit_bytes: VECTOR_MAINTENANCE_MAX_BATCH_BYTES,
            });
        }
        let slot = self.batches.clone().try_acquire_owned().map_err(|_| {
            record_vector_maintenance_memory_rejection(VectorMaintenanceMemoryRejection::Unavailable);
            VectorMaintenanceBudgetError::Unavailable
        })?;
        let memory = self.try_reserve_memory_for_task(bytes, task)?;
        Ok(Arc::new(VectorMaintenanceBatchReservation {
            _memory: memory,
            _slot: slot,
        }))
    }

    pub fn try_reserve_batch(&self, bytes: u64) -> Result<Arc<VectorMaintenanceBatchReservation>, VectorMaintenanceBudgetError> {
        self.try_reserve_batch_for_task(bytes, None)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn try_acquire_io(&self) -> Result<VectorMaintenanceIoPermit, VectorMaintenanceBudgetError> {
        let permit = self
            .io
            .clone()
            .try_acquire_owned()
            .map_err(|_| VectorMaintenanceBudgetError::Unavailable)?;
        self.accounting.on_io_acquired();
        Ok(VectorMaintenanceIoPermit {
            _permit: permit,
            accounting: self.accounting.clone(),
        })
    }

    pub(super) fn is_resource_active(&self, resource: &CatalogResourceIdentity) -> bool {
        self.active_resources
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(resource)
    }

    /// Acquire all scheduling units before any Catalog or object protection.
    pub fn try_admit(
        self: &Arc<Self>,
        resource: &CatalogResourceIdentity,
        lane: VectorMaintenanceLane,
    ) -> Result<VectorMaintenanceTaskPermit, VectorMaintenanceBudgetError> {
        let lane = match lane {
            VectorMaintenanceLane::Compute => &self.compute,
            VectorMaintenanceLane::Control => &self.control,
        };
        let lane = lane
            .clone()
            .try_acquire_owned()
            .map_err(|_| VectorMaintenanceBudgetError::Unavailable)?;
        let node = self
            .node
            .as_ref()
            .map(|owner| owner.try_acquire().ok_or(VectorMaintenanceBudgetError::Unavailable))
            .transpose()?;
        let mut active = self
            .active_resources
            .lock()
            .map_err(|_| VectorMaintenanceBudgetError::Unavailable)?;
        if active.contains(resource) {
            return Err(VectorMaintenanceBudgetError::Unavailable);
        }
        active.push(resource.clone());
        Ok(VectorMaintenanceTaskPermit {
            budgets: self.clone(),
            resource: resource.clone(),
            _lane: lane,
            node,
        })
    }
}

impl VectorMaintenanceTaskPermit {
    pub fn complete(mut self) {
        if let Some(node) = self.node.take() {
            node.complete();
        }
    }
}

impl Drop for VectorMaintenanceTaskPermit {
    fn drop(&mut self) {
        let mut active = self
            .budgets
            .active_resources
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(index) = active.iter().position(|resource| resource == &self.resource) {
            active.swap_remove(index);
        }
    }
}

#[derive(Clone)]
pub struct VectorMaintenanceControl {
    pub stop_new_work: CancellationToken,
    pub admission_deadline: Instant,
    pub budgets: Arc<VectorMaintenanceBudgets>,
    dispatch: Option<Arc<VectorMaintenanceDispatchGuard>>,
    pub(super) text_batch_fence: Option<TableCatalogObjectMutationFence>,
    pub(super) text_progress: Option<Arc<std::sync::OnceLock<(Uuid, u64)>>>,
    expected_kind: Option<VectorMaintenanceKind>,
    telemetry: Arc<VectorMaintenanceTaskTelemetry>,
    diagnostics: Arc<VectorDiagnostics>,
    queue_wait_ns: u64,
}

impl VectorMaintenanceControl {
    pub fn new(stop_new_work: CancellationToken, admission_deadline: Instant, budgets: Arc<VectorMaintenanceBudgets>) -> Self {
        Self {
            stop_new_work,
            admission_deadline,
            budgets,
            dispatch: None,
            text_batch_fence: None,
            text_progress: None,
            expected_kind: None,
            telemetry: Arc::default(),
            diagnostics: crate::vector_observability::global_vector_diagnostics(),
            queue_wait_ns: 0,
        }
    }

    pub fn with_expected_kind(mut self, kind: VectorMaintenanceKind) -> Self {
        self.expected_kind = Some(kind);
        self
    }

    pub fn expected_kind(&self) -> Option<VectorMaintenanceKind> {
        self.expected_kind
    }

    pub fn with_diagnostics(mut self, diagnostics: Arc<VectorDiagnostics>) -> Self {
        self.diagnostics = diagnostics;
        self
    }

    pub fn diagnostics(&self) -> &Arc<VectorDiagnostics> {
        &self.diagnostics
    }

    pub(super) fn with_queue_wait(mut self, wait: Duration) -> Self {
        self.queue_wait_ns = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
        self
    }

    pub fn queue_wait_ns(&self) -> u64 {
        self.queue_wait_ns
    }

    pub fn telemetry(&self) -> &Arc<VectorMaintenanceTaskTelemetry> {
        &self.telemetry
    }

    pub fn record_io_read(&self, bytes: u64) {
        self.telemetry.io_read_ops.fetch_add(1, Ordering::Relaxed);
        if bytes > 0 {
            self.telemetry.io_read_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        record_vector_maintenance_io_transfer(VectorIoDirection::Read, bytes);
    }

    pub fn record_io_write(&self, bytes: u64) {
        self.telemetry.io_write_ops.fetch_add(1, Ordering::Relaxed);
        if bytes > 0 {
            self.telemetry.io_write_bytes.fetch_add(bytes, Ordering::Relaxed);
        }
        record_vector_maintenance_io_transfer(VectorIoDirection::Write, bytes);
    }

    pub fn record_completed_batch(&self, task_kind: VectorMaintenanceTaskType) {
        self.telemetry.completed_batches.fetch_add(1, Ordering::Relaxed);
        record_vector_maintenance_completed_batch(task_kind);
    }

    pub fn record_index_build_eligibility(&self, kind: VectorIndexKind, status: VectorIndexBuildEligibility) {
        *self.telemetry.index_eligibility.lock() = Some((kind, status));
        crate::vector_observability::record_vector_index_build_eligibility(kind, status);
    }

    pub fn record_index_build_completed(&self, kind: VectorIndexKind) {
        {
            let mut completed = self.telemetry.completed_indices.lock();
            if !completed.contains(&kind) {
                completed.push(kind);
            }
        }
        crate::vector_observability::record_vector_index_build_completed(kind);
    }

    pub fn record_manifest_version(&self, version: u64) {
        self.telemetry.manifest_version.store(version, Ordering::Release);
    }

    pub fn record_published_generation(&self, generation: u64) {
        self.telemetry.published_generation.store(generation, Ordering::Release);
    }

    pub(super) fn bind_claimed_job(&self, job_id: Uuid, attempt: u16, is_retry: bool, base_generation: Option<u64>) {
        *self.telemetry.job_id.lock() = Some(job_id);
        self.telemetry.attempt.store(usize::from(attempt), Ordering::Release);
        self.telemetry.is_retry.store(is_retry, Ordering::Release);
        if let Some(generation) = base_generation {
            self.telemetry.base_generation.store(generation, Ordering::Release);
        }
    }

    pub(super) fn with_text_progress(mut self, enabled: bool) -> Self {
        self.text_progress = enabled.then(Arc::default);
        self
    }

    /// Report the checkpoint from a published text batch. The scheduler consumes this
    /// hint only after the worker has durably finished the corresponding job.
    pub fn record_text_progress(&self, id: Uuid, completed_batches: u64) {
        if let Some(progress) = &self.text_progress {
            let _ = progress.set((id, completed_batches));
        }
    }

    pub fn with_dispatch(mut self, dispatch: Arc<VectorMaintenanceDispatchGuard>) -> Self {
        self.dispatch = Some(dispatch);
        self
    }

    pub fn dispatch_guard(&self) -> TableCatalogStoreResult<&VectorMaintenanceDispatchGuard> {
        self.dispatch
            .as_deref()
            .ok_or_else(|| TableCatalogStoreError::Invalid("maintenance dispatch owner is missing".into()))
    }

    pub fn check_admission(&self) -> Result<(), VectorMaintenanceBudgetError> {
        if self.stop_new_work.is_cancelled()
            || Instant::now() >= self.admission_deadline
            || self
                .text_batch_fence
                .as_ref()
                .is_some_and(|fence| fence.ensure_held().is_err())
        {
            return Err(VectorMaintenanceBudgetError::Stopped);
        }
        Ok(())
    }

    /// Only interrupt a pending read before a claim. A finished catalog error
    /// must still go through the bounded bucket retirement check.
    pub(super) async fn read_catalog_input<T>(
        &self,
        read: impl std::future::Future<Output = TableCatalogStoreResult<T>>,
    ) -> Result<TableCatalogStoreResult<T>, VectorMaintenanceBudgetError> {
        self.check_admission()?;
        let value = tokio::select! {
            biased;
            result = read => result,
            _ = self.stop_new_work.cancelled() => return Err(VectorMaintenanceBudgetError::Stopped),
        };
        if value.is_ok() {
            self.check_admission()?;
        }
        Ok(value)
    }

    pub(super) async fn read_for_admission<T>(
        &self,
        read: impl std::future::Future<Output = TableCatalogStoreResult<T>>,
    ) -> Result<T, VectorMaintenanceExecutionError> {
        Ok(self.read_catalog_input(read).await??)
    }

    pub fn reserve_memory(&self, bytes: u64) -> Result<Arc<VectorMaintenanceMemoryReservation>, VectorMaintenanceBudgetError> {
        if let Err(err) = self.check_admission() {
            record_vector_maintenance_memory_rejection(VectorMaintenanceMemoryRejection::Stopped);
            return Err(err);
        }
        self.budgets.try_reserve_memory_for_task(bytes, Some(self.telemetry.clone()))
    }

    pub fn reserve_batch(
        &self,
        measured_bytes: u64,
    ) -> Result<Arc<VectorMaintenanceBatchReservation>, VectorMaintenanceBudgetError> {
        if let Err(err) = self.check_admission() {
            record_vector_maintenance_memory_rejection(VectorMaintenanceMemoryRejection::Stopped);
            return Err(err);
        }
        self.budgets
            .try_reserve_batch_for_task(measured_bytes, Some(self.telemetry.clone()))
    }

    /// Only waiting for admission is cancellable. The returned permit follows real I/O.
    pub fn acquire_io(&self) -> BoxFuture<'_, Result<VectorMaintenanceIoPermit, VectorMaintenanceBudgetError>> {
        Box::pin(async move {
            self.check_admission()?;
            let wait_started = std::time::Instant::now();
            let permit = tokio::select! {
                biased;
                _ = self.stop_new_work.cancelled() => return Err(VectorMaintenanceBudgetError::Stopped),
                _ = tokio::time::sleep_until(self.admission_deadline) => return Err(VectorMaintenanceBudgetError::Stopped),
                permit = self.budgets.io.clone().acquire_owned() => permit.map_err(|_| VectorMaintenanceBudgetError::Unavailable)?,
            };
            record_vector_maintenance_io_wait(wait_started.elapsed().as_secs_f64());
            self.budgets.accounting.on_io_acquired();
            let permit = VectorMaintenanceIoPermit {
                _permit: permit,
                accounting: self.budgets.accounting.clone(),
            };
            self.check_admission()?;
            Ok(permit)
        })
    }
}

#[cfg(test)]
mod vector_tests {
    use super::*;
    use crate::storage_api::table::managed::ManagedTableId;
    use rustfs_config::server_config::{Config, KV, KVS};
    use std::collections::HashMap;

    fn server_config(target: &str, values: &[(&str, &str)]) -> Config {
        Config(HashMap::from([(
            rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS.to_owned(),
            HashMap::from([(
                target.to_owned(),
                KVS(values
                    .iter()
                    .map(|(key, value)| KV {
                        key: (*key).to_owned(),
                        value: (*value).to_owned(),
                        hidden_if_empty: false,
                    })
                    .collect()),
            )]),
        )]))
    }

    #[test]
    fn vector_runtime_enables_optimization_by_default_and_honors_environment_overrides() {
        let config = VectorMaintenanceRuntimeConfig::from_server_config(&Config(HashMap::new())).unwrap();
        assert!(config.enabled);
        assert!(config.execution_account.is_empty());
        assert_eq!(config.discovery_interval, std::time::Duration::from_secs(300));
        assert_eq!(config.memory_bytes.get(), 256 * 1024 * 1024);
        assert_eq!(config.compute_concurrency.get(), 1);
        assert_eq!(config.control_concurrency.get(), 1);
        config.validate().unwrap();

        let other_generation =
            VectorMaintenanceExecutionIdentityV1::try_new(rustfs_config::S3VECTORS_MAINTENANCE_SYSTEM_ACCOUNT.into(), [1; 16])
                .unwrap();
        assert!(!other_generation.matches_configured_account(&config.execution_account));
        let ordinary = VectorMaintenanceExecutionIdentityV1::try_new("maintenance-user".into(), [1; 16]).unwrap();
        assert!(!ordinary.matches_configured_account(&config.execution_account));

        let disabled = config.clone().apply_env_overrides(Some("off"), None).unwrap();
        assert!(!disabled.enabled);
        assert!(disabled.execution_account.is_empty());
        let enabled = disabled.apply_env_overrides(Some("on"), None).unwrap();
        assert!(enabled.enabled);
        assert!(enabled.execution_account.is_empty());

        let only_account = config.clone().apply_env_overrides(None, Some("maintenance-user")).unwrap();
        assert!(only_account.enabled);
        assert!(
            config
                .clone()
                .apply_env_overrides(None, Some(rustfs_config::S3VECTORS_MAINTENANCE_SYSTEM_ACCOUNT))
                .is_err()
        );
        let custom_disabled = config
            .clone()
            .apply_env_overrides(Some("false"), Some("maintenance-user"))
            .unwrap();
        assert!(!custom_disabled.enabled);
        assert_eq!(custom_disabled.execution_account, "maintenance-user");
        let custom = config.apply_env_overrides(Some("true"), Some("maintenance-user")).unwrap();
        assert!(custom.enabled);
        assert_eq!(custom.execution_account, "maintenance-user");
    }

    #[test]
    fn vector_server_config_rejects_invalid_structure_and_accounts() {
        for (target, values) in [
            ("other", vec![("enable", "off")]),
            ("_", vec![("enable", "true")]),
            ("_", vec![("enable", "off"), ("enable", "off")]),
            ("_", vec![("comment", "unused")]),
            ("_", vec![("execution_account", "ab")]),
            ("_", vec![("execution_account", "abc,def")]),
            ("_", vec![("execution_account", "abc/def/")]),
            ("_", vec![("execution_account", "abc\ndef")]),
            ("_", vec![("execution_account", "sys:vector-maintenance")]),
        ] {
            assert!(VectorMaintenanceRuntimeConfig::from_server_config(&server_config(target, &values)).is_err());
        }
        let explicit_on = VectorMaintenanceRuntimeConfig::from_server_config(&server_config("_", &[("enable", "on")])).unwrap();
        assert!(explicit_on.enabled);
        assert!(explicit_on.execution_account.is_empty());
        assert!(!explicit_on.apply_env_overrides(Some("0"), None).unwrap().enabled);
        let only_account =
            VectorMaintenanceRuntimeConfig::from_server_config(&server_config("_", &[("execution_account", "maintenance-user")]))
                .unwrap();
        assert!(only_account.enabled);
        let explicit_off = VectorMaintenanceRuntimeConfig::from_server_config(&server_config("_", &[("enable", "off")])).unwrap();
        assert!(!explicit_off.enabled);
        let config = VectorMaintenanceRuntimeConfig::from_server_config(&server_config(
            "_",
            &[("enable", "on"), ("execution_account", "maintenance-user")],
        ))
        .unwrap();
        assert!(config.enabled);
        assert_eq!(config.execution_account, "maintenance-user");
        assert!(
            VectorMaintenanceRuntimeConfig::from_server_config(&server_config(
                "_",
                &[("execution_account", &"a".repeat(65_537))],
            ))
            .is_err()
        );
    }

    #[test]
    fn vector_runtime_limits_reject_unsafe_combinations() {
        let default = VectorMaintenanceRuntimeConfig::default();
        for config in [
            VectorMaintenanceRuntimeConfig {
                queue_capacity: std::num::NonZeroUsize::new(1).unwrap(),
                ..default.clone()
            },
            VectorMaintenanceRuntimeConfig {
                queue_capacity: std::num::NonZeroUsize::new(3).unwrap(),
                ..default.clone()
            },
            VectorMaintenanceRuntimeConfig {
                memory_bytes: std::num::NonZeroU64::new(65_537).unwrap(),
                ..default.clone()
            },
            VectorMaintenanceRuntimeConfig {
                memory_bytes: std::num::NonZeroU64::new(65_536).unwrap(),
                ..default.clone()
            },
            VectorMaintenanceRuntimeConfig {
                heartbeat_interval: std::time::Duration::from_secs(301),
                ..default.clone()
            },
            VectorMaintenanceRuntimeConfig {
                retry_initial_backoff: std::time::Duration::ZERO,
                ..default.clone()
            },
            VectorMaintenanceRuntimeConfig {
                discovery_interval: std::time::Duration::from_millis(30_001),
                ..default
            },
        ] {
            assert!(config.validate().is_err());
        }
    }

    #[test]
    fn vector_memory_and_io_follow_last_real_owner() {
        let config = VectorMaintenanceRuntimeConfig {
            memory_bytes: std::num::NonZeroU64::new(65_536).unwrap(),
            queue_bytes: std::num::NonZeroUsize::new(65_536).unwrap(),
            io_concurrency: std::num::NonZeroUsize::new(1).unwrap(),
            ..Default::default()
        };
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let reservation = budgets.try_reserve_memory(1).unwrap();
        let retained = reservation.clone();
        drop(reservation);
        assert!(matches!(budgets.try_reserve_memory(1), Err(VectorMaintenanceBudgetError::Unavailable)));
        drop(retained);
        assert!(budgets.try_reserve_memory(65_536).is_ok());
        assert!(matches!(
            budgets.try_reserve_memory(u64::MAX),
            Err(VectorMaintenanceBudgetError::Exceeded { .. })
        ));
        let io = budgets.try_acquire_io().unwrap();
        assert!(budgets.try_acquire_io().is_err());
        drop(io);
        assert!(budgets.try_acquire_io().is_ok());
    }

    #[test]
    fn vector_lanes_and_resource_admission_remain_owned_until_drop() {
        let config = VectorMaintenanceRuntimeConfig::default();
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let first = CatalogResourceIdentity::try_table(
            "budget-resource".into(),
            uuid::Uuid::from_u128(1),
            ManagedTableId::try_new("first".into()).unwrap(),
        )
        .unwrap();
        let second = CatalogResourceIdentity::try_table(
            "budget-resource".into(),
            uuid::Uuid::from_u128(1),
            ManagedTableId::try_new("second".into()).unwrap(),
        )
        .unwrap();
        let compute = budgets.try_admit(&first, VectorMaintenanceLane::Compute).unwrap();
        assert!(budgets.try_admit(&first, VectorMaintenanceLane::Control).is_err());
        assert!(budgets.try_admit(&second, VectorMaintenanceLane::Compute).is_err());
        let control = budgets.try_admit(&second, VectorMaintenanceLane::Control).unwrap();
        drop(compute);
        assert!(budgets.try_admit(&first, VectorMaintenanceLane::Compute).is_ok());
        assert!(budgets.try_admit(&second, VectorMaintenanceLane::Compute).is_err());
        control.complete();
        assert!(budgets.try_admit(&second, VectorMaintenanceLane::Compute).is_ok());
        let inactive_node = rustfs_concurrency::adaptive::NodeAdmission::new(std::num::NonZeroU16::MIN);
        let budgets = VectorMaintenanceBudgets::new(&config, Some(inactive_node)).unwrap();
        assert!(budgets.try_admit(&first, VectorMaintenanceLane::Compute).is_err());
    }

    #[test]
    fn vector_retained_batches_enforce_count_and_measured_bytes() {
        let budgets = VectorMaintenanceBudgets::new(&VectorMaintenanceRuntimeConfig::default(), None).unwrap();
        let first = budgets.try_reserve_batch(VECTOR_MAINTENANCE_MAX_BATCH_BYTES).unwrap();
        let retained = first.clone();
        let second = budgets.try_reserve_batch(1).unwrap();
        assert!(budgets.try_reserve_batch(1).is_err());
        drop(first);
        assert!(budgets.try_reserve_batch(1).is_err());
        drop(retained);
        assert!(budgets.try_reserve_batch(1).is_ok());
        assert!(matches!(
            budgets.try_reserve_batch(VECTOR_MAINTENANCE_MAX_BATCH_BYTES + 1),
            Err(VectorMaintenanceBudgetError::Exceeded { .. })
        ));
        drop(second);
    }

    #[tokio::test(start_paused = true)]
    async fn vector_discovery_budget_counts_calls_and_stops() {
        let cancel = tokio_util::sync::CancellationToken::new();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
        let budget = VectorMaintenanceDiscoveryBudget::new(cancel.clone(), deadline, std::num::NonZeroUsize::new(2).unwrap());
        assert!(budget.try_start_call());
        assert!(budget.try_start_call());
        assert!(!budget.try_start_call());
        assert_eq!(budget.remaining_calls(), 0);
        let budget = VectorMaintenanceDiscoveryBudget::new(cancel.clone(), deadline, std::num::NonZeroUsize::MIN);
        tokio::time::advance(std::time::Duration::from_secs(30)).await;
        assert!(!budget.try_start_call());
        assert_eq!(budget.remaining_calls(), 1);
        let budget = VectorMaintenanceDiscoveryBudget::new(
            cancel.clone(),
            deadline + std::time::Duration::from_secs(30),
            std::num::NonZeroUsize::MIN,
        );
        cancel.cancel();
        assert!(!budget.try_start_call());
    }

    #[tokio::test(start_paused = true)]
    async fn vector_io_wait_stops_without_releasing_inflight_owner() {
        let config = VectorMaintenanceRuntimeConfig {
            io_concurrency: std::num::NonZeroUsize::MIN,
            ..Default::default()
        };
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let io = budgets.try_acquire_io().unwrap();
        let cancellation = tokio_util::sync::CancellationToken::new();
        let control = VectorMaintenanceControl::new(
            cancellation.clone(),
            tokio::time::Instant::now() + std::time::Duration::from_secs(5),
            budgets.clone(),
        );
        assert!(matches!(control.acquire_io().await, Err(VectorMaintenanceBudgetError::Stopped)));
        assert!(budgets.try_acquire_io().is_err());
        drop(io);
        assert!(budgets.try_acquire_io().is_ok());
    }

    #[test]
    fn concurrent_memory_and_io_budget_gauges_settle_at_zero_and_monotonic_peak() {
        use crate::vector_observability::{
            METRIC_VECTOR_MAINTENANCE_IO_IN_FLIGHT, METRIC_VECTOR_MAINTENANCE_MEMORY_PEAK_BYTES,
            METRIC_VECTOR_MAINTENANCE_MEMORY_RESERVED_BYTES,
        };
        use metrics::{Counter, Gauge, GaugeFn, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit};
        use std::sync::Barrier;

        #[derive(Default)]
        struct SharedGaugeCell {
            bits: AtomicU64,
            monotonic_regressions: AtomicU64,
            enforce_monotonic: bool,
        }

        impl GaugeFn for SharedGaugeCell {
            fn increment(&self, value: f64) {
                let _ = self
                    .bits
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| Some((f64::from_bits(cur) + value).to_bits()));
            }

            fn decrement(&self, value: f64) {
                let _ = self
                    .bits
                    .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| Some((f64::from_bits(cur) - value).to_bits()));
            }

            fn set(&self, value: f64) {
                let prev = f64::from_bits(self.bits.swap(value.to_bits(), Ordering::AcqRel));
                if self.enforce_monotonic && value < prev {
                    self.monotonic_regressions.fetch_add(1, Ordering::AcqRel);
                }
            }
        }

        struct BudgetGaugeRecorder {
            reserved: Arc<SharedGaugeCell>,
            peak: Arc<SharedGaugeCell>,
            io_in_flight: Arc<SharedGaugeCell>,
            other: Arc<SharedGaugeCell>,
        }

        impl BudgetGaugeRecorder {
            fn new() -> Self {
                Self {
                    reserved: Arc::default(),
                    peak: Arc::new(SharedGaugeCell {
                        bits: AtomicU64::new(0.0_f64.to_bits()),
                        monotonic_regressions: AtomicU64::new(0),
                        enforce_monotonic: true,
                    }),
                    io_in_flight: Arc::default(),
                    other: Arc::default(),
                }
            }

            fn reserved_bytes(&self) -> f64 {
                f64::from_bits(self.reserved.bits.load(Ordering::Acquire))
            }

            fn peak_bytes(&self) -> f64 {
                f64::from_bits(self.peak.bits.load(Ordering::Acquire))
            }

            fn io_in_flight(&self) -> f64 {
                f64::from_bits(self.io_in_flight.bits.load(Ordering::Acquire))
            }

            fn peak_regressions(&self) -> u64 {
                self.peak.monotonic_regressions.load(Ordering::Acquire)
            }
        }

        impl Recorder for BudgetGaugeRecorder {
            fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
            fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}

            fn register_counter(&self, _: &Key, _: &Metadata<'_>) -> Counter {
                Counter::noop()
            }

            fn register_gauge(&self, key: &Key, _: &Metadata<'_>) -> Gauge {
                let cell = match key.name() {
                    METRIC_VECTOR_MAINTENANCE_MEMORY_RESERVED_BYTES => self.reserved.clone(),
                    METRIC_VECTOR_MAINTENANCE_MEMORY_PEAK_BYTES => self.peak.clone(),
                    METRIC_VECTOR_MAINTENANCE_IO_IN_FLIGHT => self.io_in_flight.clone(),
                    _ => self.other.clone(),
                };
                Gauge::from_arc(cell)
            }

            fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
                Histogram::noop()
            }
        }

        let config = VectorMaintenanceRuntimeConfig {
            memory_bytes: NonZeroU64::new(64 * 1024 * 1024).unwrap(),
            io_concurrency: NonZeroUsize::new(16).unwrap(),
            ..Default::default()
        };
        let budgets = VectorMaintenanceBudgets::new(&config, None).unwrap();
        let recorder = Arc::new(BudgetGaugeRecorder::new());
        let threads = 8usize;
        let rounds = 400usize;
        let barrier = Arc::new(Barrier::new(threads));

        std::thread::scope(|scope| {
            for tid in 0..threads {
                let budgets = budgets.clone();
                let recorder = recorder.clone();
                let barrier = barrier.clone();
                scope.spawn(move || {
                    metrics::with_local_recorder(recorder.as_ref(), || {
                        for round in 0..rounds {
                            barrier.wait();
                            let units = ((tid + round) % 4 + 1) as u64;
                            let bytes = units * VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES;
                            let mem_a = budgets.try_reserve_memory(bytes).unwrap();
                            let io_a = budgets.try_acquire_io().unwrap();
                            let mem_b = budgets.try_reserve_memory(VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES).unwrap();
                            drop(mem_a);
                            let io_b = budgets.try_acquire_io().unwrap();
                            drop(io_a);
                            drop(mem_b);
                            drop(io_b);

                            let synced = barrier.wait();
                            if synced.is_leader() {
                                assert_eq!(budgets.reserved_memory_bytes(), 0);
                                assert_eq!(budgets.in_flight_io(), 0);
                                assert_eq!(
                                    recorder.reserved_bytes(),
                                    0.0,
                                    "exported memory_reserved_bytes gauge stuck non-zero while idle at round {round}"
                                );
                                assert_eq!(
                                    recorder.io_in_flight(),
                                    0.0,
                                    "exported io_in_flight gauge stuck non-zero while idle at round {round}"
                                );
                                assert_eq!(
                                    recorder.peak_regressions(),
                                    0,
                                    "exported memory_peak_bytes gauge regressed backwards under concurrent reserve/drop"
                                );
                                assert_eq!(recorder.peak_bytes(), budgets.peak_memory_bytes() as f64);
                            }
                        }
                    });
                });
            }
        });

        assert!(budgets.peak_memory_bytes() >= 2 * VECTOR_MAINTENANCE_MEMORY_UNIT_BYTES);
        assert_eq!(recorder.peak_bytes(), budgets.peak_memory_bytes() as f64);
        assert_eq!(recorder.peak_regressions(), 0);
    }
}
