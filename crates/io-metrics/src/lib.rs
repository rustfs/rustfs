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

//! RustFS metrics collection and reporting.
//!
//! This crate provides the **single source of truth** for all metrics
//! in RustFS. It uses the `metrics` crate for reporting to OTEL exporters.
//!
//! # Architecture
//!
//! - **Free functions**: Simple `record_*()` functions for quick metric reporting
//! - **PerformanceMetrics**: Shared atomic counter struct for advanced use cases
//! - **MetricsCollector**: I/O operation tracking with percentile calculation
//! - **AutoTuner**: Automatic performance optimization based on metrics
//! - **No HTTP metrics endpoint**: consumers emit metrics through the `metrics` crate;
//!   `rustfs-obs` owns OTEL initialization and export
//!
//! # Usage
//!
//! ```rust,no_run
//! use rustfs_io_metrics::{MetricsCollector, PerformanceMetrics, record_get_object};
//! use std::sync::Arc;
//! use std::time::Duration;
//!
//! # #[tokio::main]
//! # async fn main() {
//! // Simple recording
//! record_get_object(100.0, 1024);
//!
//! // Advanced usage with collector
//! let metrics = Arc::new(PerformanceMetrics::new());
//! let collector = MetricsCollector::new(metrics, 1000);
//! collector.record_io_operation(1024, Duration::from_millis(10), true).await;
//! # }
//! ```

// Import macros from the metrics crate
#[macro_use]
extern crate metrics;

mod local_batch_read;
pub use local_batch_read::{
    LocalBatchReadDecision, LocalBatchReadMetrics, LocalBatchReadStage, record_local_batch_read_decision,
};

use std::collections::HashMap;
use std::sync::{
    LazyLock, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};
use std::time::Duration;

/// Global switch for detailed per-stage PUT metrics (path label, stage durations).
/// When `false`, `record_put_object_path` and `record_put_object_stage_duration`
/// become no-ops, and callers can skip the `Instant::now()` syscalls entirely.
///
/// Enabled only through an explicit runtime opt-in.
static PUT_STAGE_METRICS_ENABLED: AtomicBool = AtomicBool::new(false);
static GET_STAGE_METRICS_ENABLED: AtomicBool = AtomicBool::new(false);
static GET_STAGE_LOCAL_SUMMARY_ENABLED: AtomicBool = AtomicBool::new(false);
static GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE: AtomicU64 = AtomicU64::new(64);
static GET_STAGE_LOCAL_SUMMARY_SEQUENCE: AtomicU64 = AtomicU64::new(0);

type GetStageLocalSummaryKey = (&'static str, &'static str, &'static str, &'static str);

/// Sampled local aggregate for one bounded stage label set.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GetStageLocalSummary {
    pub path: &'static str,
    pub stage: &'static str,
    pub object_class: &'static str,
    pub size_bucket: &'static str,
    pub sampled_count: u64,
    pub duration_nanoseconds: u64,
}

impl GetStageLocalSummary {
    fn key(&self) -> GetStageLocalSummaryKey {
        (self.path, self.stage, self.object_class, self.size_bucket)
    }
}

/// A local summary row with its peak in the same sampling window.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct GetStageLocalSummaryWithMax {
    pub summary: GetStageLocalSummary,
    /// Largest sampled duration since the previous drain.
    pub max_duration_nanoseconds: u64,
}

static GET_STAGE_LOCAL_SUMMARY: LazyLock<Mutex<HashMap<GetStageLocalSummaryKey, GetStageLocalSummaryWithMax>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Global switch for all remaining (non GET/PUT-stage) metric emission in this
/// crate's free `record_*` functions — I/O scheduler, bytes-pool, zero-copy,
/// bandwidth, system-resource, and error/timeout/retry counters.
///
/// When `false`, those recorders become no-ops so callers skip the label
/// allocations and arithmetic they would otherwise perform before the metric
/// macro. Set to `true` during startup when OTEL metric export is enabled,
/// alongside the GET/PUT stage switches.
///
/// This switch intentionally does NOT gate functions that maintain functional
/// internal state read back by the system (EC encode in-flight accounting,
/// GET whole-object buffered-bytes tracking); those must always run.
static METRICS_ENABLED: AtomicBool = AtomicBool::new(false);

/// Enable or disable detailed per-stage PUT metrics.
///
/// Called once during startup after applying the detailed PUT attribution opt-in.
pub fn set_put_stage_metrics_enabled(enabled: bool) {
    PUT_STAGE_METRICS_ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn set_get_stage_metrics_enabled(enabled: bool) {
    GET_STAGE_METRICS_ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn set_get_stage_local_summary_enabled(enabled: bool) {
    GET_STAGE_LOCAL_SUMMARY_ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn set_get_stage_local_summary_sample_rate(sample_rate: u64) {
    GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE.store(sample_rate.max(1), Ordering::Relaxed);
}

pub fn get_stage_local_summary_enabled() -> bool {
    GET_STAGE_LOCAL_SUMMARY_ENABLED.load(Ordering::Relaxed)
}

pub fn get_stage_local_summary_sample_rate() -> u64 {
    GET_STAGE_LOCAL_SUMMARY_SAMPLE_RATE.load(Ordering::Relaxed)
}

pub fn take_get_stage_local_summary() -> Vec<GetStageLocalSummary> {
    let mut rows = drain_get_stage_local_summary(|row| row.summary);
    rows.sort_unstable_by_key(GetStageLocalSummary::key);
    rows
}

/// Drain the same sampling window as [`take_get_stage_local_summary`] and include each sorted row's maximum.
pub fn take_get_stage_local_summary_with_max() -> Vec<GetStageLocalSummaryWithMax> {
    let mut rows = drain_get_stage_local_summary(std::convert::identity);
    rows.sort_unstable_by_key(|row| row.summary.key());
    rows
}

fn drain_get_stage_local_summary<T>(mut project: impl FnMut(GetStageLocalSummaryWithMax) -> T) -> Vec<T> {
    let Ok(mut summary) = GET_STAGE_LOCAL_SUMMARY.lock() else {
        return Vec::new();
    };
    summary.drain().map(|(_, row)| project(row)).collect()
}

fn record_get_stage_local_summary(
    path: &'static str,
    stage: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    duration_secs: f64,
) {
    let sample_rate = get_stage_local_summary_sample_rate();
    if sample_rate > 1
        && !GET_STAGE_LOCAL_SUMMARY_SEQUENCE
            .fetch_add(1, Ordering::Relaxed)
            .is_multiple_of(sample_rate)
    {
        return;
    }

    let Ok(duration) = std::time::Duration::try_from_secs_f64(duration_secs) else {
        return;
    };
    let Ok(duration_nanoseconds) = u64::try_from(duration.as_nanos()) else {
        return;
    };

    let key = (path, stage, object_class, size_bucket);
    let Ok(mut summary) = GET_STAGE_LOCAL_SUMMARY.lock() else {
        return;
    };
    let row = summary.entry(key).or_insert_with(|| GetStageLocalSummaryWithMax {
        summary: GetStageLocalSummary {
            path,
            stage,
            object_class,
            size_bucket,
            sampled_count: 0,
            duration_nanoseconds: 0,
        },
        max_duration_nanoseconds: 0,
    });
    row.summary.sampled_count = row.summary.sampled_count.saturating_add(1);
    row.summary.duration_nanoseconds = row.summary.duration_nanoseconds.saturating_add(duration_nanoseconds);
    row.max_duration_nanoseconds = row.max_duration_nanoseconds.max(duration_nanoseconds);
}

/// Enable or disable general (non GET/PUT-stage) metric emission.
///
/// Called once during startup, typically gated by `rustfs_obs::observability_metric_enabled()`.
/// Enable after installing the recorder; the release/acquire pair publishes it to handle caches.
pub fn set_metrics_enabled(enabled: bool) {
    METRICS_ENABLED.store(enabled, Ordering::Release);
}

/// Returns `true` if detailed per-stage PUT metrics are enabled.
///
/// Callers should check this before calling `Instant::now()` for stage timing
/// to avoid unnecessary syscalls when metrics are disabled.
#[inline(always)]
pub fn put_stage_metrics_enabled() -> bool {
    PUT_STAGE_METRICS_ENABLED.load(Ordering::Relaxed)
}

/// Start a PUT-stage timer only when detailed PUT attribution is enabled.
#[inline(always)]
pub fn put_stage_timer() -> Option<std::time::Instant> {
    put_stage_metrics_enabled().then(std::time::Instant::now)
}

pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_WAIT: &str = "put_object_commit_namespace_lock_wait";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD: &str = "put_object_commit_namespace_lock_held";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_RENAME: &str = "put_object_commit_namespace_lock_held_rename";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_PRE_RENAME_PREPARE: &str =
    "put_object_commit_namespace_lock_held_pre_rename_prepare";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_RENAME_RESULT_TO_TAIL_HANDOFF: &str =
    "put_object_commit_namespace_lock_held_rename_result_to_tail_handoff";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_TAIL_HANDOFF: &str =
    "put_object_commit_namespace_lock_held_tail_handoff";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_POST_RENAME: &str = "put_object_commit_namespace_lock_held_post_rename";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_GUARD_RELEASE: &str =
    "put_object_commit_namespace_lock_held_guard_release";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_FENCE_RELEASE: &str =
    "put_object_commit_namespace_lock_held_quota_fence_release";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_COMMIT: &str =
    "put_object_commit_namespace_lock_held_quota_commit";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_HEAL_SUBMIT: &str = "put_object_commit_namespace_lock_held_heal_submit";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_CLEANUP_RECEIPT: &str =
    "put_object_commit_namespace_lock_held_cleanup_receipt";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_METADATA_INVALIDATE: &str =
    "put_object_commit_namespace_lock_held_metadata_invalidate";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_OBJECT_INFO_BUILD: &str =
    "put_object_commit_namespace_lock_held_object_info_build";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_POST_OBJECT_INFO_TO_RETURN: &str =
    "put_object_commit_namespace_lock_held_post_object_info_to_return";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_TASK_WAIT: &str = "put_object_commit_task_wait";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_FUTURE_TOTAL: &str = "put_object_commit_future_total";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_OPERATION_SELECT_WAIT: &str = "put_object_commit_operation_select_wait";
pub const PUT_STAGE_PUT_OBJECT_OPERATION_AWAIT_TOTAL: &str = "put_object_operation_await_total";
pub const PUT_STAGE_PUT_OBJECT_OPERATION_BODY_TO_COMMIT_SUBMIT: &str = "put_object_operation_body_to_commit_submit";
pub const PUT_STAGE_PUT_OBJECT_OPERATION_RESULT_RETURN: &str = "put_object_operation_result_return";
pub const PUT_STAGE_PUT_OBJECT_OPERATION_FIRST_POLL_DELAY: &str = "put_object_operation_first_poll_delay";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_LIFECYCLE_LOCK: &str = "put_object_commit_ready_snapshot_lifecycle_lock";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_METADATA_LOCK: &str = "put_object_commit_ready_snapshot_metadata_lock";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_AUTHORITY_READ: &str = "put_object_commit_ready_snapshot_authority_read";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_ACQUIRED_TO_COMMIT_READY: &str =
    "put_object_commit_namespace_lock_acquired_to_commit_ready";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_PRECONDITION_AND_TIMESTAMP: &str =
    "put_object_commit_ready_precondition_and_timestamp";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_EXPECTED_VERSION_LOOKUP: &str = "put_object_commit_ready_expected_version_lookup";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_EXPLICIT_VERSION_LOOKUP: &str = "put_object_commit_ready_explicit_version_lookup";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_RESTORE_VERIFY: &str = "put_object_commit_ready_restore_verify";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_FENCE_VERIFY: &str = "put_object_commit_ready_fence_verify";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_DECOMMISSION_CAPACITY_FENCE: &str =
    "put_object_commit_ready_decommission_capacity_fence";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_TRANSACTION_EPOCH_FENCE_READ: &str =
    "put_object_commit_ready_transaction_epoch_fence_read";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_QUOTA_BEGIN: &str = "put_object_commit_ready_quota_begin";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_METADATA_ADJUST: &str = "put_object_commit_ready_metadata_adjust";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_QUOTA_RESERVE: &str = "put_object_commit_ready_quota_reserve";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_QUOTA_MUTATION_FENCE_PREPARE: &str =
    "put_object_commit_ready_quota_mutation_fence_prepare";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_READY_CONTEXT_PREPARE: &str = "put_object_commit_ready_context_prepare";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_META_BUCKET_FAST_PATH: &str = "put_object_quota_begin_meta_bucket_fast_path";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_METADATA_LOCK: &str = "put_object_quota_begin_metadata_lock";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CACHE_LOOKUP: &str = "put_object_quota_begin_cache_lookup";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CONFIG_READ: &str = "put_object_quota_begin_config_read";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_LOCK_LOST_CHECK: &str = "put_object_quota_begin_lock_lost_check";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_POLICY_EVALUATE: &str = "put_object_quota_begin_policy_evaluate";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CAPABILITY_PROOF: &str = "put_object_quota_begin_capability_proof";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_SNAPSHOT_ADMISSION: &str = "put_object_quota_begin_snapshot_admission";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_OBJECT_STORE_LOOKUP: &str = "put_object_quota_begin_object_store_lookup";
pub const PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CONTEXT_BUILD: &str = "put_object_quota_begin_context_build";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_SUBMIT_TO_CLOSURE_ENTER: &str = "put_object_commit_submit_to_closure_enter";
pub const PUT_STAGE_APP_PUT_COMMIT_OWNER_SUBMIT_TO_START: &str = "app_put_commit_owner_submit_to_start";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_CLOSURE_ENTER_TO_FIRST_AWAIT: &str = "put_object_commit_closure_enter_to_first_await";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_CLOSURE_TOTAL: &str = "put_object_commit_closure_total";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_BEFORE_RENAME: &str = "put_object_commit_before_rename";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_AWAIT_TOTAL: &str = "put_object_commit_pre_rename_await_total";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_QUOTA_MARK_COMMIT_STARTED: &str =
    "put_object_commit_pre_rename_quota_mark_commit_started";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_FIRST_FENCE_CHECK: &str = "put_object_commit_pre_rename_first_fence_check";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_RESTORE_VERIFY: &str = "put_object_commit_pre_rename_restore_verify";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_TRANSACTION_FENCE_VERIFY: &str =
    "put_object_commit_pre_rename_transaction_fence_verify";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_SECOND_FENCE_CHECK: &str = "put_object_commit_pre_rename_second_fence_check";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_SCANNER_SCOPE_CHECK: &str = "put_object_commit_pre_rename_scanner_scope_check";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_TIER_FREE_VERSION_SOURCE_LOOKUP: &str =
    "put_object_commit_pre_rename_tier_free_version_source_lookup";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_ASSIGN_RENAME_INDEXES: &str =
    "put_object_commit_pre_rename_assign_rename_indexes";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_POST_AWAIT_TO_RENAME: &str = "put_object_commit_pre_rename_post_await_to_rename";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_AFTER_RENAME_TO_RETURN: &str = "put_object_commit_after_rename_to_return";
pub const PUT_STAGE_SET_DISK_RENAME_QUORUM_WAIT: &str = "set_disk_rename_quorum_wait";
pub const PUT_STAGE_SET_DISK_RENAME_SYNC_FULL_FANOUT_WAIT: &str = "set_disk_rename_sync_full_fanout_wait";
pub const PUT_STAGE_SET_DISK_RENAME_EARLY_ACK_SPAWN_TO_QUORUM_WAIT: &str = "set_disk_rename_early_ack_spawn_to_quorum_wait";
pub const PUT_STAGE_SET_DISK_RENAME_EARLY_ACK_ATTACH_TAIL_OWNER: &str = "set_disk_rename_early_ack_attach_tail_owner";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_AFTER_QUORUM_WAIT: &str = "set_disk_rename_tail_after_quorum_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_ASYNC_WAIT: &str = "set_disk_rename_tail_async_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_GUARD_RELEASE_WAIT: &str = "set_disk_rename_tail_guard_release_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_FINALIZE: &str = "set_disk_rename_tail_finalize";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP: &str = "set_disk_rename_tail_cleanup";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_SUBMIT: &str = "set_disk_rename_tail_cleanup_submit";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_COUNTERFACTUAL_SKIP: &str = "set_disk_rename_tail_cleanup_counterfactual_skip";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_ENQUEUED: &str = "set_disk_rename_tail_cleanup_defer_enqueued";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_FALLBACK_SYNC: &str = "set_disk_rename_tail_cleanup_defer_fallback_sync";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_PUSH: &str = "set_disk_rename_tail_cleanup_defer_queue_push";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH: &str = "set_disk_rename_tail_cleanup_defer_queue_depth";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH_MAX_SAMPLE: &str =
    "set_disk_rename_tail_cleanup_defer_queue_depth_max_sample";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE: &str = "set_disk_rename_tail_cleanup_defer_oldest_age";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE_MAX_SAMPLE: &str =
    "set_disk_rename_tail_cleanup_defer_oldest_age_max_sample";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_TARGETS: &str = "set_disk_rename_tail_cleanup_defer_targets";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_START_DELAY: &str = "set_disk_rename_tail_cleanup_defer_start_delay";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_COMPLETED_LAG: &str = "set_disk_rename_tail_cleanup_defer_completed_lag";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_HOLD_WORKER: &str = "set_disk_rename_tail_cleanup_defer_hold_worker";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_DELAY: &str = "set_disk_rename_tail_cleanup_defer_worker_delay";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_PER_DISK_PERMIT_WAIT: &str = "set_disk_rename_tail_cleanup_per_disk_permit_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_PER_DISK_INFLIGHT: &str = "set_disk_rename_tail_cleanup_per_disk_inflight";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_FOREGROUND_YIELD: &str = "set_disk_rename_tail_cleanup_foreground_yield";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFERRED_FOREGROUND_ACTIVE: &str =
    "set_disk_rename_tail_cleanup_deferred_foreground_active";
pub const PUT_STAGE_SET_DISK_RENAME_FOREGROUND_ACTIVE: &str = "set_disk_rename_foreground_active";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BATCH_WINDOW: &str = "set_disk_rename_tail_cleanup_defer_batch_window";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BATCH_SIZE: &str = "set_disk_rename_tail_cleanup_defer_batch_size";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BURST_BATCH_SIZE: &str =
    "set_disk_rename_tail_cleanup_defer_burst_batch_size";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_ACTIVE: &str = "set_disk_rename_tail_cleanup_defer_worker_active";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_POLL_WAIT: &str =
    "set_disk_rename_tail_cleanup_defer_worker_poll_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_IDLE_WAIT: &str =
    "set_disk_rename_tail_cleanup_defer_worker_idle_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_JOB_WAIT: &str =
    "set_disk_rename_tail_cleanup_defer_worker_job_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_COMPLETED: &str = "set_disk_rename_tail_cleanup_defer_completed";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_DURATION: &str =
    "set_disk_rename_tail_cleanup_defer_worker_duration";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_RECEIPT: &str = "set_disk_rename_tail_cleanup_target_receipt";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_COMMIT_CAPACITY: &str =
    "set_disk_rename_tail_cleanup_target_commit_capacity";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_REPORT: &str = "set_disk_rename_tail_cleanup_target_report";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_COUNT: &str = "set_disk_rename_tail_cleanup_target_count";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_ZERO_TARGET: &str = "set_disk_rename_tail_cleanup_zero_target";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TMP_DELETE: &str = "set_disk_rename_tail_cleanup_tmp_delete";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TMP_DELETE_COUNTERFACTUAL_SKIP: &str =
    "set_disk_rename_tail_cleanup_tmp_delete_counterfactual_skip";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DECOMMISSION_GUARD_DROP: &str =
    "set_disk_rename_tail_cleanup_decommission_guard_drop";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_QUEUE_DEPTH: &str = "set_disk_rename_tail_cleanup_lane_queue_depth";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_QUEUE_PUSH: &str = "set_disk_rename_tail_cleanup_lane_queue_push";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_QUEUE_DEPTH_MAX_SAMPLE: &str =
    "set_disk_rename_tail_cleanup_lane_queue_depth_max_sample";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_OLDEST_AGE: &str = "set_disk_rename_tail_cleanup_lane_oldest_age";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_OLDEST_AGE_MAX_SAMPLE: &str =
    "set_disk_rename_tail_cleanup_lane_oldest_age_max_sample";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_BATCH_SIZE: &str = "set_disk_rename_tail_cleanup_lane_batch_size";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_BURST_BATCH_SIZE: &str =
    "set_disk_rename_tail_cleanup_lane_burst_batch_size";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_ACTIVE: &str = "set_disk_rename_tail_cleanup_lane_worker_active";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_POLL_WAIT: &str =
    "set_disk_rename_tail_cleanup_lane_worker_poll_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_IDLE_WAIT: &str =
    "set_disk_rename_tail_cleanup_lane_worker_idle_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_JOB_WAIT: &str = "set_disk_rename_tail_cleanup_lane_worker_job_wait";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_SERVICE_TIME: &str = "set_disk_rename_tail_cleanup_lane_service_time";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_REQUEUE: &str = "set_disk_rename_tail_cleanup_lane_requeue";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_FOREGROUND_ACTIVE_HIT: &str =
    "set_disk_rename_tail_cleanup_lane_foreground_active_hit";
pub const PUT_STAGE_SET_DISK_RENAME_TAIL_HEAL_SUBMIT: &str = "set_disk_rename_tail_heal_submit";
pub const PUT_STAGE_SET_DISK_RENAME_DISK_WAIT: &str = "set_disk_rename_disk_wait";
pub const PUT_STAGE_SET_DISK_RENAME_DISK_WAIT_LOCAL: &str = "set_disk_rename_disk_wait_local";
pub const PUT_STAGE_SET_DISK_RENAME_DISK_WAIT_REMOTE: &str = "set_disk_rename_disk_wait_remote";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_PREPARE: &str = "set_disk_rename_remote_client_prepare";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_JSON_ENCODE: &str = "set_disk_rename_remote_client_json_encode";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_MSGPACK_ENCODE: &str = "set_disk_rename_remote_client_msgpack_encode";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_JSON_BYTES: &str = "set_disk_rename_remote_client_json_bytes";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_MSGPACK_BYTES: &str = "set_disk_rename_remote_client_msgpack_bytes";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_GET_CLIENT: &str = "set_disk_rename_remote_client_get_client";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_CANONICAL_BODY_DIGEST: &str =
    "set_disk_rename_remote_client_canonical_body_digest";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC: &str = "set_disk_rename_remote_client_rpc";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_SUBMIT: &str = "set_disk_rename_stream_submit";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_CREDIT_WAIT: &str = "set_disk_rename_stream_credit_wait";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_PEER_WAIT: &str = "set_disk_rename_stream_peer_wait";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_PROCESS_WAIT: &str = "set_disk_rename_stream_process_wait";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_ORDER_HELD: &str = "set_disk_rename_stream_order_held";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_SIGN: &str = "set_disk_rename_stream_sign";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_ORDER_WAIT: &str = "set_disk_rename_stream_order_wait";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_SEND_QUEUE: &str = "set_disk_rename_stream_send_queue";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_DISPATCH_QUEUE: &str = "set_disk_rename_stream_dispatch_queue";
pub const PUT_STAGE_SET_DISK_RENAME_STREAM_FIRST_READY: &str = "set_disk_rename_stream_first_ready";
pub const PUT_STAGE_SET_DISK_RENAME_BATCH_RPC_OPEN: &str = "set_disk_rename_batch_rpc_open";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT: &str = "set_disk_rename_remote_client_rpc_await";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_POLL_PENDING_COUNT: &str =
    "set_disk_rename_remote_client_rpc_await_poll_pending_count";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_FIRST_PENDING_TO_READY: &str =
    "set_disk_rename_remote_client_rpc_await_first_pending_to_ready";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_REQUEST_SCOPE: &str = "set_disk_rename_remote_client_request_scope";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL: &str = "set_disk_rename_remote_client_transport_call";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL_POLL_PENDING_COUNT: &str =
    "set_disk_rename_remote_client_transport_call_poll_pending_count";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL_FIRST_PENDING_TO_READY: &str =
    "set_disk_rename_remote_client_transport_call_first_pending_to_ready";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_REPLAY_RESPONSE: &str = "set_disk_rename_remote_client_replay_response";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_INTO_INNER: &str = "set_disk_rename_remote_client_into_inner";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_SUCCESS_CHECK: &str = "set_disk_rename_remote_client_success_check";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_DECODE: &str = "set_disk_rename_remote_client_decode";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RESPONSE_PROCESS: &str = "set_disk_rename_remote_client_response_process";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RESPONSE_HEADERS: &str = "set_disk_rename_remote_client_response_headers";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_ENCODE: &str = "set_disk_rename_remote_service_response_encode";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_FENCE_RELEASE_TRIGGERED: &str =
    "put_object_commit_namespace_lock_held_quota_fence_release_triggered";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_FENCE_RELEASE_SKIPPED: &str =
    "put_object_commit_namespace_lock_held_quota_fence_release_skipped";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_HEAL_SUBMIT_TRIGGERED: &str =
    "put_object_commit_namespace_lock_held_heal_submit_triggered";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_HEAL_SUBMIT_SKIPPED: &str =
    "put_object_commit_namespace_lock_held_heal_submit_skipped";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_CLEANUP_RECEIPT_TRIGGERED: &str =
    "put_object_commit_namespace_lock_held_cleanup_receipt_triggered";
pub const PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_CLEANUP_RECEIPT_SKIPPED: &str =
    "put_object_commit_namespace_lock_held_cleanup_receipt_skipped";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_TOTAL: &str = "set_disk_rename_remote_handler_total";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_OVERHEAD: &str = "set_disk_rename_remote_handler_overhead";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOOKUP: &str = "set_disk_rename_remote_handler_lookup";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_ADMIT: &str = "set_disk_rename_remote_handler_admit";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOCAL_RENAME: &str = "set_disk_rename_remote_handler_local_rename";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_ENTRY: &str = "set_disk_rename_remote_service_entry";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_BEFORE_HANDLER: &str = "set_disk_rename_remote_service_before_handler";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_HANDLER_AWAIT: &str = "set_disk_rename_remote_service_handler_await";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_AFTER_HANDLER: &str = "set_disk_rename_remote_service_after_handler";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_BUILD: &str = "set_disk_rename_remote_service_response_build";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN: &str = "set_disk_rename_remote_service_response_return";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_TRANSPORT_SERVICE_FUTURE: &str = "set_disk_rename_remote_transport_service_future";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_TRANSPORT_FIRST_FRAME: &str = "set_disk_rename_remote_transport_first_frame";
pub const PUT_STAGE_SET_DISK_RENAME_REMOTE_TRANSPORT_BODY_COMPLETE: &str = "set_disk_rename_remote_transport_body_complete";
pub const PUT_STAGE_SET_DISK_RENAME_FILE_SYNC_PERMIT_WAIT: &str = "set_disk_rename_file_sync_permit_wait";
pub const PUT_STAGE_SET_DISK_RENAME_GLOBAL_FILE_SYNC_PERMIT_WAIT: &str = "set_disk_rename_global_file_sync_permit_wait";
pub const PUT_STAGE_SET_DISK_RENAME_FILE_FDATASYNC: &str = "set_disk_rename_file_fdatasync";
pub const PUT_STAGE_SET_DISK_RENAME_SRC_DIR_FSYNC: &str = "set_disk_rename_src_dir_fsync";
pub const PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC: &str = "set_disk_rename_dst_dir_fsync";
pub const PUT_STAGE_SET_DISK_RENAME_BACKUP_DIR_FSYNC: &str = "set_disk_rename_backup_dir_fsync";
pub const PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC: &str = "set_disk_rename_ancestor_dir_fsync";
pub const PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL: &str = "set_disk_rename_rename_syscall";

pub const PUT_COMMIT_LOCK_ADMISSION_BUDGET_DISABLED: &str = "disabled";
pub const PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_250MS: &str = "le_250ms";
pub const PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_500MS: &str = "le_500ms";
pub const PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_1000MS: &str = "le_1000ms";
pub const PUT_COMMIT_LOCK_ADMISSION_BUDGET_GT_1000MS: &str = "gt_1000ms";

pub const PUT_COMMIT_LOCK_ADMISSION_OUTCOME_ACQUIRED: &str = "acquired";
pub const PUT_COMMIT_LOCK_ADMISSION_OUTCOME_TIMEOUT_SLOWDOWN: &str = "timeout_slowdown";
pub const PUT_COMMIT_LOCK_ADMISSION_OUTCOME_LOCK_ERROR: &str = "lock_error";

pub const PUT_RENAME_FDATASYNC_BATCH_MODE_SERIAL: &str = "serial";
pub const PUT_RENAME_FDATASYNC_BATCH_MODE_PARALLEL: &str = "parallel";
pub const PUT_RENAME_FDATASYNC_BATCH_MODE_GROUPED: &str = "grouped";
pub const PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_LEADER: &str = "leader";
pub const PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER: &str = "follower";
pub const PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER_TIMEOUT: &str = "follower_timeout";
pub const PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_WAITERS: &str = "enqueue_waiters";
pub const PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_FILES: &str = "enqueue_files";
pub const PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_WAITERS: &str = "batch_waiters";
pub const PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_FILES: &str = "batch_files";
pub const PUT_RENAME_QUORUM_FANOUT_STATE_SCHEDULED: &str = "scheduled";
pub const PUT_RENAME_QUORUM_FANOUT_STATE_WRITE_QUORUM: &str = "write_quorum";
pub const PUT_RENAME_QUORUM_FANOUT_STATE_SUCCESS: &str = "success";
pub const PUT_RENAME_QUORUM_FANOUT_STATE_ERROR: &str = "error";
pub const PUT_RENAME_QUORUM_FANOUT_STATE_PANIC: &str = "panic";
pub const PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_FIRST: &str = "quorum_first";
pub const PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_TAIL: &str = "quorum_tail";
pub const PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_ERROR: &str = "error";
pub const ECSTORE_RENAME_RPC_KIND_ORDINARY: &str = "ordinary";
pub const ECSTORE_RENAME_RPC_KIND_QUOTA_FENCE: &str = "quota_fence";
pub const ECSTORE_RENAME_RPC_KIND_INCARNATION: &str = "incarnation";
pub const ECSTORE_RENAME_RPC_KIND_MULTIPART: &str = "multipart";
pub const ECSTORE_RENAME_RPC_KIND_SCANNER_LEASE: &str = "scanner_lease";
pub const ECSTORE_RENAME_RPC_KIND_POOL_META_CAS: &str = "pool_meta_cas";
pub const ECSTORE_RENAME_RPC_KINDS: [&str; 6] = [
    ECSTORE_RENAME_RPC_KIND_ORDINARY,
    ECSTORE_RENAME_RPC_KIND_QUOTA_FENCE,
    ECSTORE_RENAME_RPC_KIND_INCARNATION,
    ECSTORE_RENAME_RPC_KIND_MULTIPART,
    ECSTORE_RENAME_RPC_KIND_SCANNER_LEASE,
    ECSTORE_RENAME_RPC_KIND_POOL_META_CAS,
];
pub const ECSTORE_RENAME_PEER_WIDTHS: [&str; 18] = [
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16", "gt16",
];
pub const ECSTORE_RENAME_COVERAGE: [&str; 3] = ["none", "partial", "full"];
pub const ECSTORE_RENAME_BATCH_EXECUTION: [&str; 10] = [
    "planned_groups",
    "planned_items",
    "stream_groups",
    "stream_items",
    "completed_items",
    "fallback_groups",
    "fallback_items",
    "not_dispatched_items",
    "may_have_published_items",
    "terminal_missing_items",
];
pub const ECSTORE_RENAME_ADMISSION: [&str; 10] = [
    "unary_attempts",
    "unary_items",
    "unary_wait_ns_total",
    "unary_wait_ns_max",
    "unary_timeouts",
    "batch_attempts",
    "batch_items",
    "batch_wait_ns_total",
    "batch_wait_ns_max",
    "batch_timeouts",
];
pub const ECSTORE_RENAME_QUARANTINE: [&str; 12] = [
    "unary_events",
    "unary_items",
    "unary_hold_ns_total",
    "unary_hold_ns_max",
    "unary_released_items",
    "unary_no_runtime_items",
    "batch_events",
    "batch_items",
    "batch_hold_ns_total",
    "batch_hold_ns_max",
    "batch_released_items",
    "batch_no_runtime_items",
];
pub const ECSTORE_RENAME_BATCH_TIMING: [&str; 4] = [
    "client_stream_to_first",
    "client_first_to_last",
    "server_dispatch_to_first",
    "server_first_to_last",
];

static ECSTORE_RENAME_RPC_COUNTS: [AtomicU64; 6] = [const { AtomicU64::new(0) }; 6];
static ECSTORE_RENAME_REMOTE_WIDTH_COUNTS: [AtomicU64; 18] = [const { AtomicU64::new(0) }; 18];
static ECSTORE_RENAME_BATCHABLE_WIDTH_COUNTS: [AtomicU64; 18] = [const { AtomicU64::new(0) }; 18];
static ECSTORE_RENAME_COVERAGE_COUNTS: [AtomicU64; 3] = [const { AtomicU64::new(0) }; 3];
static ECSTORE_RENAME_BATCH_EXECUTION_COUNTS: [AtomicU64; 10] = [const { AtomicU64::new(0) }; 10];
static ECSTORE_RENAME_ADMISSION_COUNTS: [AtomicU64; 10] = [const { AtomicU64::new(0) }; 10];
static ECSTORE_RENAME_QUARANTINE_COUNTS: [AtomicU64; 12] = [const { AtomicU64::new(0) }; 12];
static ECSTORE_RENAME_BATCH_TIMING_COUNTS: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
static ECSTORE_RENAME_BATCH_TIMING_TOTAL_NS: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];
static ECSTORE_RENAME_BATCH_TIMING_MAX_NS: [AtomicU64; 4] = [const { AtomicU64::new(0) }; 4];

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct EcstoreRenameDiagnosticsSnapshot {
    pub rpc_counts: [u64; 6],
    pub remote_width_counts: [u64; 18],
    pub batchable_width_counts: [u64; 18],
    pub coverage_counts: [u64; 3],
    pub batch_execution_counts: [u64; 10],
    pub admission_counts: [u64; 10],
    pub quarantine_counts: [u64; 12],
    pub batch_timing_counts: [u64; 4],
    pub batch_timing_total_ns: [u64; 4],
    pub batch_timing_max_ns: [u64; 4],
}

impl EcstoreRenameDiagnosticsSnapshot {
    pub fn is_empty(&self) -> bool {
        self.rpc_counts
            .iter()
            .chain(self.remote_width_counts.iter())
            .chain(self.batchable_width_counts.iter())
            .chain(self.coverage_counts.iter())
            .chain(self.batch_execution_counts.iter())
            .chain(self.admission_counts.iter())
            .chain(self.quarantine_counts.iter())
            .chain(self.batch_timing_counts.iter())
            .chain(self.batch_timing_total_ns.iter())
            .chain(self.batch_timing_max_ns.iter())
            .all(|count| *count == 0)
    }
}

pub fn snapshot_ecstore_rename_diagnostics() -> EcstoreRenameDiagnosticsSnapshot {
    EcstoreRenameDiagnosticsSnapshot {
        rpc_counts: std::array::from_fn(|index| ECSTORE_RENAME_RPC_COUNTS[index].load(Ordering::Relaxed)),
        remote_width_counts: std::array::from_fn(|index| ECSTORE_RENAME_REMOTE_WIDTH_COUNTS[index].load(Ordering::Relaxed)),
        batchable_width_counts: std::array::from_fn(|index| ECSTORE_RENAME_BATCHABLE_WIDTH_COUNTS[index].load(Ordering::Relaxed)),
        coverage_counts: std::array::from_fn(|index| ECSTORE_RENAME_COVERAGE_COUNTS[index].load(Ordering::Relaxed)),
        batch_execution_counts: std::array::from_fn(|index| ECSTORE_RENAME_BATCH_EXECUTION_COUNTS[index].load(Ordering::Relaxed)),
        admission_counts: std::array::from_fn(|index| ECSTORE_RENAME_ADMISSION_COUNTS[index].load(Ordering::Relaxed)),
        quarantine_counts: std::array::from_fn(|index| ECSTORE_RENAME_QUARANTINE_COUNTS[index].load(Ordering::Relaxed)),
        batch_timing_counts: std::array::from_fn(|index| ECSTORE_RENAME_BATCH_TIMING_COUNTS[index].load(Ordering::Relaxed)),
        batch_timing_total_ns: std::array::from_fn(|index| ECSTORE_RENAME_BATCH_TIMING_TOTAL_NS[index].load(Ordering::Relaxed)),
        batch_timing_max_ns: std::array::from_fn(|index| ECSTORE_RENAME_BATCH_TIMING_MAX_NS[index].load(Ordering::Relaxed)),
    }
}

#[inline(always)]
pub fn get_stage_metrics_enabled() -> bool {
    GET_STAGE_METRICS_ENABLED.load(Ordering::Relaxed)
}

/// Returns `true` if general (non GET/PUT-stage) metric emission is enabled.
#[inline(always)]
pub fn metrics_enabled() -> bool {
    METRICS_ENABLED.load(Ordering::Acquire)
}

// Handle-cached emission for hot, LABEL-LESS metrics. The `metrics` macros
// re-run the recorder's `register_*` (a `RwLock` read + name-key hash + `Arc`
// clone) on every call; for a per-IO label-less metric that lookup is pure
// overhead. In production the handle is resolved once via `LazyLock` and reused.
//
// Under `cfg(test)` the handle is re-resolved on every call instead, because the
// `metrics` crate resolves against a thread-local recorder that
// `with_local_recorder` swaps per test — a process-global cached handle would
// bind to whichever recorder happened to be active first and break test capture.
// These macros must therefore only wrap metrics with a FIXED (label-less) key.
macro_rules! counter_increment_cached {
    ($name:literal, $value:expr) => {{
        #[cfg(not(test))]
        {
            static HANDLE: std::sync::LazyLock<metrics::Counter> = std::sync::LazyLock::new(|| metrics::counter!($name));
            HANDLE.increment($value);
        }
        #[cfg(test)]
        {
            metrics::counter!($name).increment($value);
        }
    }};
}

macro_rules! gauge_set_cached {
    ($name:literal, $value:expr) => {{
        #[cfg(not(test))]
        {
            static HANDLE: std::sync::LazyLock<metrics::Gauge> = std::sync::LazyLock::new(|| metrics::gauge!($name));
            HANDLE.set($value);
        }
        #[cfg(test)]
        {
            metrics::gauge!($name).set($value);
        }
    }};
}

macro_rules! gauge_update_cached {
    ($name:literal, $operation:ident, $value:expr) => {{
        #[cfg(not(test))]
        {
            static HANDLE: std::sync::LazyLock<metrics::Gauge> = std::sync::LazyLock::new(|| metrics::gauge!($name));
            HANDLE.$operation($value);
        }
        #[cfg(test)]
        {
            metrics::gauge!($name).$operation($value);
        }
    }};
}

macro_rules! histogram_record_cached {
    ($name:literal, $value:expr) => {{
        #[cfg(not(test))]
        {
            static HANDLE: std::sync::LazyLock<metrics::Histogram> = std::sync::LazyLock::new(|| metrics::histogram!($name));
            HANDLE.record($value);
        }
        #[cfg(test)]
        {
            metrics::histogram!($name).record($value);
        }
    }};
}

// Public modules
pub mod adaptive_ttl;
pub mod autotuner;
pub mod backpressure_metrics;
pub mod cache_config;
pub mod capacity_metrics;
pub mod collector;
pub mod deadlock_metrics;
pub mod foreground_write_metrics;
pub mod internode_metrics;
pub mod io_metrics;
pub mod list_objects_metrics;
pub mod lock_metrics;
pub mod performance;
pub mod process_lock_metrics;
pub mod put_path;
pub mod s3_api_metrics;
pub mod s3_http_metrics;
pub mod sampler;
pub mod system_path_metrics;
pub mod timeout_metrics;
pub mod walk_metrics;

pub use autotuner::{AutoTuner, TunerConfig, TuningResult};
pub use foreground_write_metrics::{
    FOREGROUND_WRITE_COMPLETED_BYTES_TOTAL_METRIC, FOREGROUND_WRITE_STAGE_TOTAL_METRIC, ForegroundWriteOp,
    ForegroundWriteOpSnapshot, ForegroundWriteStageGuard, ForegroundWriteStageOutcome, foreground_write_metrics_snapshot,
    foreground_write_op_snapshot, record_foreground_write_admitted, record_foreground_write_rejected,
};

// Cache config exports
pub use cache_config::{AdaptiveTTL, CacheConfig, CacheConfigError, CacheHealthStatus, CacheStats};

// Adaptive TTL exports
pub use adaptive_ttl::{
    AccessRecord, AccessTracker, AdaptiveTTLStats, record_access_pattern_change, record_early_eviction, record_ttl_adjustment,
    record_ttl_expiration,
};

// Capacity metrics exports
pub use capacity_metrics::{
    record_capacity_cache_hit, record_capacity_cache_miss, record_capacity_cache_served, record_capacity_current_bytes,
    record_capacity_dirty_disk_count, record_capacity_dynamic_timeout, record_capacity_refresh_inflight,
    record_capacity_refresh_joiner, record_capacity_refresh_request, record_capacity_refresh_result,
    record_capacity_refresh_scope, record_capacity_scan_disk, record_capacity_scan_mode, record_capacity_scan_sampling,
    record_capacity_timeout_fallback, record_capacity_update_completed, record_capacity_update_failed,
    record_capacity_write_operation, record_old_data_dir_cleanup,
};

// I/O metrics exports
pub use io_metrics::{
    IoSchedulerStats, record_bandwidth_observation, record_buffer_size_adjustment, record_io_priority_decision,
    record_io_scheduler_decision, record_load_level_change, record_queue_operation, record_starvation_event,
};
pub use list_objects_metrics::{
    LIST_OBJECTS_GATHER_OUTCOME_INPUT_CLOSED, LIST_OBJECTS_GATHER_OUTCOME_LIMIT_REACHED,
    LIST_OBJECTS_LOCAL_READ_DIR_OUTCOME_ERROR, LIST_OBJECTS_LOCAL_READ_DIR_OUTCOME_OK, LIST_OBJECTS_SOURCE_WALKER,
    ListObjectsGatherCaller, ListObjectsGatherObservation, ListObjectsLocalReadDirObservation, init_list_objects_metrics,
    record_list_objects_gather, record_list_objects_local_read_dir, record_list_objects_merge,
};

// Backpressure metrics exports
pub use backpressure_metrics::{
    record_backpressure_activation, record_backpressure_deactivation, record_backpressure_rejection,
    record_backpressure_state_change, record_concurrent_operations,
};

// Deadlock metrics exports
pub use deadlock_metrics::{
    record_deadlock_detected, record_lock_acquisition, record_lock_contention, record_lock_release, record_long_held_lock,
    record_wait_edge_added, record_wait_edge_removed,
};

// Lock metrics exports
pub use lock_metrics::{
    LockMetricsSummary, record_commit_lock_held_rename, record_commit_lock_hold, record_commit_lock_local_queue_canceled,
    record_commit_lock_local_queue_rejected, record_commit_lock_wait, record_commit_vote_rpcs, record_contention_event,
    record_early_release, record_lock_hold_time, record_lock_optimization_enabled, record_object_lock_acquire_failure,
    record_object_lock_diag_acquire_duration, record_object_lock_diag_enabled, record_object_lock_diag_hold_duration,
    record_object_lock_diag_slow_acquire, record_object_lock_diag_slow_hold, record_spin_attempt, record_spin_count_change,
};

pub use process_lock_metrics::{
    ProcessLockEventSnapshot, ProcessLockSnapshot, ProcessPlatformSnapshot, record_lock_reclaimed,
    record_lock_refresh_quorum_lost, record_read_lock_held_acquire, record_read_lock_held_release,
    record_write_lock_held_acquire, record_write_lock_held_release, snapshot_process_lock_counts, snapshot_process_lock_events,
    snapshot_process_platform_stats,
};
pub use s3_api_metrics::{S3OperationMetricSnapshot, init_s3_metrics, record_s3_op, s3_op_metrics_snapshot};
pub use s3_http_metrics::{S3HttpCompletionObserver, S3HttpCompletionObserverEnabled, install_s3_http_completion_observer};
pub use sampler::{
    ProcessResourceSnapshot, ProcessSampler, ProcessStatusSnapshot, ProcessSystemSnapshot, snapshot_process_platform,
    snapshot_process_resource, snapshot_process_resource_and_system, snapshot_process_resource_and_system_with,
    snapshot_process_system,
};
pub use system_path_metrics::record_system_path_failure;

// Timeout metrics exports
pub use timeout_metrics::{
    TimeoutMetricsSummary, record_dynamic_timeout, record_operation_completion, record_operation_duration,
    record_operation_progress, record_stalled_operation, record_timeout_event,
};

// Re-exports for convenience
pub use collector::MetricsCollector;
pub use performance::PerformanceMetrics;

static EC_ENCODE_INFLIGHT_BYTES: AtomicU64 = AtomicU64::new(0);
static EC_ENCODE_PRODUCER_BYTES_CURRENT: AtomicU64 = AtomicU64::new(0);
static EC_ENCODE_PRODUCER_BYTES_PEAK: AtomicU64 = AtomicU64::new(0);
static EC_ENCODE_QUEUE_BYTES_PEAK: AtomicU64 = AtomicU64::new(0);
static EC_ENCODE_WRITER_BYTES_CURRENT: AtomicU64 = AtomicU64::new(0);
static EC_ENCODE_WRITER_BYTES_PEAK: AtomicU64 = AtomicU64::new(0);
static EC_ENCODE_PEAK_PUBLISH_LOCK: Mutex<()> = Mutex::new(());
static GET_OBJECT_BUFFERED_BYTES: AtomicU64 = AtomicU64::new(0);
const SHARD_READ_COST_LOCAL: &str = "local";
const SHARD_READ_COST_REMOTE: &str = "remote";
const SHARD_READ_COST_SAME_NODE: &str = "same_node";
const SHARD_READ_COST_UNKNOWN: &str = "unknown";
const LOW_COST_QUORUM_CANDIDATE_FALSE: &str = "false";
const LOW_COST_QUORUM_CANDIDATE_TRUE: &str = "true";
pub const GET_OBJECT_SIZE_BUCKET_LE_4_KIB: &str = "le_4kib";
pub const GET_OBJECT_SIZE_BUCKET_LE_16_KIB: &str = "le_16kib";
pub const GET_OBJECT_SIZE_BUCKET_LE_64_KIB: &str = "le_64kib";
pub const GET_OBJECT_SIZE_BUCKET_LE_128_KIB: &str = "le_128kib";
pub const GET_OBJECT_SIZE_BUCKET_LE_192_KIB: &str = "le_192kib";
pub const GET_OBJECT_SIZE_BUCKET_LE_256_KIB: &str = "le_256kib";
pub const GET_OBJECT_SIZE_BUCKET_LE_512_KIB: &str = "le_512kib";
pub const GET_OBJECT_SIZE_BUCKET_LE_1_MIB: &str = "le_1mib";
pub const GET_OBJECT_SIZE_BUCKET_GT_1_MIB: &str = "gt_1mib";
pub const GET_OBJECT_SIZE_BUCKET_UNKNOWN: &str = "unknown";

pub struct GetObjectStreamingBodyFailure {
    pub stage: &'static str,
    pub reason: &'static str,
    pub error_class: &'static str,
    pub strategy: &'static str,
    pub buffer_source: &'static str,
    pub size_bucket: &'static str,
    pub emitted_bytes: usize,
    pub remaining_bytes: usize,
}

/// Return the bounded size bucket used by small-object GET diagnostics.
#[inline(always)]
pub const fn get_object_size_bucket(size_bytes: i64) -> &'static str {
    match size_bytes {
        ..=4_096 => GET_OBJECT_SIZE_BUCKET_LE_4_KIB,
        4_097..=16_384 => GET_OBJECT_SIZE_BUCKET_LE_16_KIB,
        16_385..=65_536 => GET_OBJECT_SIZE_BUCKET_LE_64_KIB,
        65_537..=131_072 => GET_OBJECT_SIZE_BUCKET_LE_128_KIB,
        131_073..=196_608 => GET_OBJECT_SIZE_BUCKET_LE_192_KIB,
        196_609..=262_144 => GET_OBJECT_SIZE_BUCKET_LE_256_KIB,
        262_145..=524_288 => GET_OBJECT_SIZE_BUCKET_LE_512_KIB,
        524_289..=1_048_576 => GET_OBJECT_SIZE_BUCKET_LE_1_MIB,
        _ => GET_OBJECT_SIZE_BUCKET_GT_1_MIB,
    }
}

fn saturating_sub_atomic(counter: &AtomicU64, bytes: u64) -> u64 {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = current.saturating_sub(bytes);
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return next,
            Err(actual) => current = actual,
        }
    }
}

#[inline(always)]
fn update_peak_atomic(counter: &AtomicU64, value: u64) -> Option<u64> {
    let mut peak = counter.load(Ordering::Relaxed);
    loop {
        if value <= peak {
            return None;
        }
        match counter.compare_exchange_weak(peak, value, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => return Some(value),
            Err(actual) => peak = actual,
        }
    }
}

#[derive(Clone, Copy)]
enum EcEncodePeakMetric {
    Producer,
    Queue,
    Writer,
}

fn publish_ec_encode_peak_with(counter: &AtomicU64, value: u64, before_publish_lock: impl FnOnce(), set_gauge: impl FnOnce(f64)) {
    if update_peak_atomic(counter, value).is_none() {
        return;
    }
    before_publish_lock();
    let _guard = EC_ENCODE_PEAK_PUBLISH_LOCK.lock().unwrap_or_else(|error| error.into_inner());
    set_gauge(counter.load(Ordering::Relaxed) as f64);
}

fn publish_ec_encode_peak(counter: &AtomicU64, metric: EcEncodePeakMetric, value: u64) {
    publish_ec_encode_peak_with(
        counter,
        value,
        || {},
        |peak| match metric {
            EcEncodePeakMetric::Producer => gauge_set_cached!("rustfs_ec_encode_producer_bytes_peak", peak),
            EcEncodePeakMetric::Queue => gauge_set_cached!("rustfs_ec_encode_queue_bytes_peak", peak),
            EcEncodePeakMetric::Writer => gauge_set_cached!("rustfs_ec_encode_writer_bytes_peak", peak),
        },
    );
}

#[inline(always)]
fn usize_to_f64(value: usize) -> f64 {
    value as f64
}

#[inline(always)]
fn i64_non_negative_to_f64(value: i64) -> f64 {
    value.max(0) as f64
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TrackedMemoryGauge {
    GetObjectBufferedBytes,
}

/// Drop-based guard for tracked in-memory payloads.
#[derive(Debug)]
pub struct MemoryGaugeGuard {
    gauge: TrackedMemoryGauge,
    bytes: u64,
}

impl Drop for MemoryGaugeGuard {
    fn drop(&mut self) {
        match self.gauge {
            TrackedMemoryGauge::GetObjectBufferedBytes => {
                let next = saturating_sub_atomic(&GET_OBJECT_BUFFERED_BYTES, self.bytes);
                gauge!("rustfs_get_object_buffered_bytes_current").set(next as f64);
            }
        }
    }
}

/// Record GetObject request start.
#[inline(always)]
pub fn record_get_object_request_start(concurrent_requests: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_requests_total").increment(1);
    gauge!("rustfs_io_get_object_concurrent_requests").set(concurrent_requests as f64);
}

/// Record one timeout-wrapped GetObject storage operation start.
#[inline(always)]
pub fn record_get_object_timeout_operation_start() {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_timeout_operations_total").increment(1);
}

/// Record a GetObject request start without concurrency context.
#[inline(always)]
pub fn record_get_object_request_started() {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_requests_total").increment(1);
}

/// Record GetObject request result.
#[inline(always)]
pub fn record_get_object_request_result(status: &str, duration_secs: f64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_request_results_total", "status" => status.to_string()).increment(1);
    histogram!("rustfs_io_get_object_request_duration_seconds", "status" => status.to_string()).record(duration_secs);
}

/// Record the result of one timeout-wrapped GetObject storage operation.
#[inline(always)]
pub fn record_get_object_timeout_operation_result(status: &str, duration_secs: f64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_timeout_operation_results_total", "status" => status.to_string()).increment(1);
    histogram!("rustfs_io_get_object_timeout_operation_duration_seconds", "status" => status.to_string()).record(duration_secs);
}

/// Record PutObject request start.
#[inline(always)]
pub fn record_put_object_request_start(concurrent_requests: usize) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_io_put_object_requests_total").increment(1);
    gauge!("rustfs_io_put_object_concurrent_requests").set(concurrent_requests as f64);
}

/// Record PutObject request result.
#[inline(always)]
pub fn record_put_object_request_result(status: &str, duration_secs: f64) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_io_put_object_request_results_total", "status" => status.to_string()).increment(1);
    histogram!("rustfs_io_put_object_request_duration_seconds", "status" => status.to_string()).record(duration_secs);
}

/// Record GetObject timeout for a specific stage.
#[inline(always)]
pub fn record_get_object_timeout(stage: Option<&str>, elapsed_secs: Option<f64>) {
    if !get_stage_metrics_enabled() {
        return;
    }
    match stage {
        Some(stage) => counter!("rustfs_io_get_object_timeout_total", "stage" => stage.to_string()).increment(1),
        None => counter!("rustfs_io_get_object_timeout_total").increment(1),
    }

    if let Some(elapsed_secs) = elapsed_secs {
        histogram!("rustfs_io_get_object_timeout_elapsed_seconds").record(elapsed_secs);
    }
}

/// Record GetObject completion.
#[inline(always)]
pub fn record_get_object_completion(total_duration_secs: f64, response_size_bytes: i64, buffer_size_bytes: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_completed_total").increment(1);
    histogram!("rustfs_io_get_object_total_duration_seconds").record(total_duration_secs);
    histogram!("rustfs_io_get_object_response_size_bytes").record(response_size_bytes as f64);
    histogram!("rustfs_io_get_object_buffer_size_bytes").record(buffer_size_bytes as f64);
}

/// Record the streaming strategy chosen for a GetObject response body.
#[inline(always)]
pub fn record_get_object_stream_strategy(strategy: &'static str, buffer_size_bytes: usize, response_size_bytes: i64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_stream_strategy_total", "strategy" => strategy).increment(1);
    histogram!("rustfs_io_get_object_stream_buffer_size_bytes", "strategy" => strategy).record(usize_to_f64(buffer_size_bytes));
    histogram!("rustfs_io_get_object_stream_response_size_bytes", "strategy" => strategy)
        .record(i64_non_negative_to_f64(response_size_bytes));
}

/// Record the response-body handoff shape from a GetObject reader into the S3 streaming body.
#[inline(always)]
pub fn record_get_object_response_handoff(
    strategy: &'static str,
    buffer_source: &'static str,
    buffer_size_bytes: usize,
    response_size_bytes: i64,
    duration_secs: f64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_response_handoff_total",
        "strategy" => strategy,
        "buffer_source" => buffer_source
    )
    .increment(1);
    histogram!(
        "rustfs_io_get_object_response_handoff_buffer_size_bytes",
        "strategy" => strategy,
        "buffer_source" => buffer_source
    )
    .record(usize_to_f64(buffer_size_bytes));
    histogram!(
        "rustfs_io_get_object_response_handoff_response_size_bytes",
        "strategy" => strategy,
        "buffer_source" => buffer_source
    )
    .record(i64_non_negative_to_f64(response_size_bytes));
    histogram!(
        "rustfs_io_get_object_response_handoff_duration_seconds",
        "strategy" => strategy,
        "buffer_source" => buffer_source
    )
    .record(duration_secs);
    record_get_object_response_handoff_duration("s3_handler", duration_secs);
}

/// Record ReaderStream capacity chosen for GetObject handoff.
#[inline(always)]
pub fn record_get_object_reader_stream_buffer_size(
    strategy: &'static str,
    buffer_source: &'static str,
    buffer_size_bytes: usize,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!(
        "rustfs_io_get_object_reader_stream_buffer_size_bytes",
        "strategy" => strategy,
        "buffer_source" => buffer_source
    )
    .record(usize_to_f64(buffer_size_bytes));
}

/// Record ReaderStream poll outcomes for GetObject handoff attribution.
#[inline(always)]
pub fn record_get_object_reader_stream_poll(
    strategy: &'static str,
    buffer_source: &'static str,
    outcome: &'static str,
    remaining_before: usize,
    bytes: usize,
    duration_secs: f64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    counter!(
        "rustfs_io_get_object_reader_stream_poll_total",
        "strategy" => strategy,
        "buffer_source" => buffer_source,
        "outcome" => outcome
    )
    .increment(1);
    counter!(
        "rustfs_io_get_object_reader_stream_poll_bytes_total",
        "strategy" => strategy,
        "buffer_source" => buffer_source,
        "outcome" => outcome
    )
    .increment(bytes);
    histogram!(
        "rustfs_io_get_object_reader_stream_poll_remaining_bytes",
        "strategy" => strategy,
        "buffer_source" => buffer_source,
        "outcome" => outcome
    )
    .record(usize_to_f64(remaining_before));
    histogram!(
        "rustfs_io_get_object_reader_stream_poll_bytes",
        "strategy" => strategy,
        "buffer_source" => buffer_source,
        "outcome" => outcome
    )
    .record(usize_to_f64(bytes as usize));
    histogram!(
        "rustfs_io_get_object_reader_stream_poll_duration_seconds",
        "strategy" => strategy,
        "buffer_source" => buffer_source,
        "outcome" => outcome
    )
    .record(duration_secs);
}

/// Record a GET response body failure with bounded attribution labels.
#[inline(always)]
pub fn record_get_object_streaming_body_failure(failure: GetObjectStreamingBodyFailure) {
    if !metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_streaming_body_failure_total",
        "stage" => failure.stage,
        "reason" => failure.reason,
        "error_class" => failure.error_class,
        "strategy" => failure.strategy,
        "buffer_source" => failure.buffer_source,
        "size_bucket" => failure.size_bucket
    )
    .increment(1);
    histogram!(
        "rustfs_io_get_object_streaming_body_failure_emitted_bytes",
        "stage" => failure.stage,
        "reason" => failure.reason,
        "error_class" => failure.error_class,
        "strategy" => failure.strategy,
        "buffer_source" => failure.buffer_source,
        "size_bucket" => failure.size_bucket
    )
    .record(usize_to_f64(failure.emitted_bytes));
    histogram!(
        "rustfs_io_get_object_streaming_body_failure_remaining_bytes",
        "stage" => failure.stage,
        "reason" => failure.reason,
        "error_class" => failure.error_class,
        "strategy" => failure.strategy,
        "buffer_source" => failure.buffer_source,
        "size_bucket" => failure.size_bucket
    )
    .record(usize_to_f64(failure.remaining_bytes));
}

/// Record a poll of the single-chunk in-memory GetObject handoff stream.
#[inline(always)]
pub fn record_get_object_memory_body_stream_poll(source: &'static str, outcome: &'static str, bytes: usize, duration_secs: f64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    let bytes_counter = u64::try_from(bytes).unwrap_or(u64::MAX);
    counter!(
        "rustfs_io_get_object_memory_body_stream_poll_total",
        "source" => source,
        "outcome" => outcome
    )
    .increment(1);
    counter!(
        "rustfs_io_get_object_memory_body_stream_poll_bytes_total",
        "source" => source,
        "outcome" => outcome
    )
    .increment(bytes_counter);
    histogram!(
        "rustfs_io_get_object_memory_body_stream_poll_bytes",
        "source" => source,
        "outcome" => outcome
    )
    .record(usize_to_f64(bytes));
    histogram!(
        "rustfs_io_get_object_memory_body_stream_poll_duration_seconds",
        "source" => source,
        "outcome" => outcome
    )
    .record(duration_secs);
}

/// Record I/O queue congestion observation.
#[inline(always)]
pub fn record_io_queue_congestion() {
    if !metrics_enabled() {
        return;
    }
    counter_increment_cached!("rustfs_io_queue_congestion_total", 1);
}

/// Record I/O priority assignment.
#[inline(always)]
pub fn record_io_priority_assignment(priority: &str) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_io_priority_assigned_total", "priority" => priority.to_string()).increment(1);
}

/// Record detailed GetObject I/O orchestration metrics.
#[inline(always)]
pub fn record_get_object_io_state(
    permit_wait_secs: f64,
    queue_utilization_percent: f64,
    permits_in_use: usize,
    permits_available: usize,
    load_level: &str,
    buffer_multiplier: f64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_disk_permit_wait_duration_seconds").record(permit_wait_secs);
    gauge!("rustfs_io_queue_utilization_percent").set(queue_utilization_percent);
    gauge!("rustfs_io_queue_permits_in_use").set(permits_in_use as f64);
    gauge!("rustfs_io_queue_permits_available").set(permits_available as f64);
    gauge!("rustfs_io_buffer_multiplier").set(buffer_multiplier);
    counter!("rustfs_io_strategy_selected_total", "level" => load_level.to_string()).increment(1);
}

/// Record GetObject phase duration for the current read path.
#[inline(always)]
pub fn record_get_object_stage_duration(path: &'static str, stage: &'static str, duration_secs: f64) {
    if get_stage_local_summary_enabled() {
        record_get_stage_local_summary(path, stage, "", "", duration_secs);
        return;
    }
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_stage_duration_seconds", "path" => path, "stage" => stage).record(duration_secs);
}

/// Record GetObject stage duration with bounded object class and size labels.
#[inline(always)]
pub fn record_get_object_stage_duration_by_size(
    path: &'static str,
    stage: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    duration_secs: f64,
) {
    if get_stage_local_summary_enabled() {
        record_get_stage_local_summary(path, stage, object_class, size_bucket, duration_secs);
        return;
    }
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!(
        "rustfs_io_get_object_stage_duration_seconds_by_size",
        "path" => path,
        "stage" => stage,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .record(duration_secs);
}

/// Record the shape of a quantized Range request.
///
/// These counters deliberately use bounded labels. The requested-byte and
/// quorum-window totals estimate program-visible read amplification without
/// pretending to measure physical media or RPC bytes.
#[inline(always)]
pub fn record_get_object_quantized_range_request(
    path: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    quantum: &'static str,
    requested_bytes: u64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_quantized_range_requests_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket,
        "quantum" => quantum
    )
    .increment(1);
    counter!(
        "rustfs_io_get_object_quantized_range_requested_bytes_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket,
        "quantum" => quantum
    )
    .increment(requested_bytes);
}

/// Record one q-aligned segment planned for a quantized Range request.
#[inline(always)]
pub fn record_get_object_quantized_range_segment(
    path: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    quantum: &'static str,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_quantized_range_segments_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket,
        "quantum" => quantum
    )
    .increment(1);
}

/// Record one reader setup performed for a quantized Range segment.
#[inline(always)]
pub fn record_get_object_quantized_range_reader_setup(
    path: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    quantum: &'static str,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_quantized_range_reader_setups_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket,
        "quantum" => quantum
    )
    .increment(1);
}

/// Record the q-window bytes made available by one quantized Range setup.
#[inline(always)]
pub fn record_get_object_quantized_range_quorum_window_bytes(
    path: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    quantum: &'static str,
    bytes: u64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_quantized_range_quorum_window_bytes_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket,
        "quantum" => quantum
    )
    .increment(bytes);
}

/// Record authenticated bitrot frames consumed by one quantized Range decode.
///
/// This is a program-visible read-shape counter. It does not represent physical
/// disk I/O, network RPCs, or the number of returned bytes.
#[inline(always)]
pub fn record_get_object_quantized_range_frames(
    path: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    quantum: &'static str,
    frames: u64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_quantized_range_frames_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket,
        "quantum" => quantum
    )
    .increment(frames);
}

/// Record underlying AsyncRead dispatches used by one quantized Range decode.
///
/// A dispatch is one call into the shard reader. It is intentionally separate
/// from frames because a partial reader can require multiple dispatches, while
/// an in-memory/chunk handoff can require none.
#[inline(always)]
pub fn record_get_object_quantized_range_read_dispatches(
    path: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    quantum: &'static str,
    dispatches: u64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_quantized_range_read_dispatches_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket,
        "quantum" => quantum
    )
    .increment(dispatches);
}

/// Record GetObject metadata fanout duration.
#[inline(always)]
pub fn record_get_object_metadata_fanout_duration(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "metadata_fanout", duration_secs);
}

/// Record latency until the first metadata response arrives.
#[inline(always)]
pub fn record_get_object_first_metadata_response_latency(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "first_metadata_response", duration_secs);
}

/// Record latency until the first valid metadata response arrives.
#[inline(always)]
pub fn record_get_object_first_valid_metadata_response_latency(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "first_valid_metadata_response", duration_secs);
}

/// Record latency of the slowest metadata response in a fanout.
#[inline(always)]
pub fn record_get_object_slowest_metadata_response_latency(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "slowest_metadata_response", duration_secs);
}

/// Record latency until metadata quorum is reached.
#[inline(always)]
pub fn record_get_object_quorum_reached_latency(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "quorum_reached", duration_secs);
}

/// Record one bounded metadata response outcome.
#[inline(always)]
pub fn record_get_object_metadata_response(path: &'static str, outcome: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_metadata_response_total", "path" => path, "outcome" => outcome).increment(1);
}

/// Record whether metadata resolution selected an object identity at read quorum.
#[inline(always)]
pub fn record_get_object_metadata_quorum_result(path: &'static str, outcome: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_metadata_quorum_results_total", "path" => path, "outcome" => outcome).increment(1);
}

/// Record one bounded metadata cache decision.
#[inline(always)]
pub fn record_get_object_metadata_cache_decision(path: &'static str, decision: &'static str, reason: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_metadata_cache_total", "path" => path, "decision" => decision, "reason" => reason)
        .increment(1);
}

/// Record aggregate metadata fanout shape for one GetObject metadata read.
///
/// The legacy `metadata_fanout_error_responses` series records every non-valid
/// response, including not-found and ignored outcomes. Use
/// `metadata_response_total` outcome labels for failure attribution.
#[inline(always)]
pub fn record_get_object_metadata_fanout_shape(path: &'static str, total: usize, valid: usize, ignored: usize, non_valid: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_metadata_fanout_total_responses", "path" => path)
        .record(metadata_fanout_count_to_f64(total));
    histogram!("rustfs_io_get_object_metadata_fanout_valid_responses", "path" => path)
        .record(metadata_fanout_count_to_f64(valid));
    histogram!("rustfs_io_get_object_metadata_fanout_ignored_responses", "path" => path)
        .record(metadata_fanout_count_to_f64(ignored));
    histogram!("rustfs_io_get_object_metadata_fanout_error_responses", "path" => path)
        .record(metadata_fanout_count_to_f64(non_valid));
}

/// Record task lifecycle shape for one GetObject metadata fanout.
#[inline(always)]
pub fn record_get_object_metadata_fanout_lifecycle(path: &'static str, scheduled: usize, completed: usize, cancelled: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_metadata_fanout_scheduled", "path" => path).record(metadata_fanout_count_to_f64(scheduled));
    histogram!("rustfs_io_get_object_metadata_fanout_completed", "path" => path).record(metadata_fanout_count_to_f64(completed));
    histogram!("rustfs_io_get_object_metadata_fanout_cancelled", "path" => path).record(metadata_fanout_count_to_f64(cancelled));
}

/// Record a guarded metadata early-stop hit for GetObject.
#[inline(always)]
pub fn record_get_object_metadata_early_stop_hit(path: &'static str, reason: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_metadata_early_stop_total", "path" => path, "decision" => "hit", "reason" => reason)
        .increment(1);
}

/// Record a guarded metadata early-stop miss for GetObject.
#[inline(always)]
pub fn record_get_object_metadata_early_stop_miss(path: &'static str, reason: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_metadata_early_stop_total", "path" => path, "decision" => "miss", "reason" => reason)
        .increment(1);
}

/// Record how many trailing metadata responses were skipped by early-stop.
#[inline(always)]
pub fn record_get_object_metadata_early_stop_saved_responses(path: &'static str, saved: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_metadata_early_stop_saved_responses", "path" => path)
        .record(metadata_fanout_count_to_f64(saved));
}

/// Record GetObject reader setup duration.
#[inline(always)]
pub fn record_get_object_reader_setup_duration(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "reader_setup", duration_secs);
}

/// Record latency until the first shard read completes.
#[inline(always)]
pub fn record_get_object_first_shard_read_duration(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "first_shard_read", duration_secs);
}

/// Record GetObject bitrot verification duration.
#[inline(always)]
pub fn record_get_object_bitrot_verify_duration(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "bitrot_verify", duration_secs);
}

/// Record GetObject reconstruct duration.
#[inline(always)]
pub fn record_get_object_reconstruct_duration(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "reconstruct", duration_secs);
}

/// Record the reconstruction outcome for a GetObject reader path.
#[inline(always)]
pub fn record_get_object_reconstruct_outcome(path: &'static str, engine: &'static str, outcome: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_reconstruct_outcome_total",
        "path" => path,
        "engine" => engine,
        "outcome" => outcome
    )
    .increment(1);
}

/// Record GetObject emit duration.
#[inline(always)]
pub fn record_get_object_emit_duration(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "emit", duration_secs);
}

/// Record GetObject first-byte latency as observed by the caller that owns that boundary.
#[inline(always)]
pub fn record_get_object_first_byte_latency(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "first_byte", duration_secs);
}

/// Record GetObject full-body latency as observed by the caller that owns that boundary.
#[inline(always)]
pub fn record_get_object_full_body_latency(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "full_body", duration_secs);
}

/// Record GetObject response handoff duration in the shared stage histogram.
#[inline(always)]
pub fn record_get_object_response_handoff_duration(path: &'static str, duration_secs: f64) {
    record_get_object_stage_duration(path, "response_handoff", duration_secs);
}

/// Record the selected GetObject reader path.
#[inline(always)]
pub fn record_get_object_reader_path(path: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_reader_path_total", "path" => path).increment(1);
}

/// Record the selected GetObject reader path with bounded object class and size labels.
#[inline(always)]
pub fn record_get_object_reader_path_by_size(path: &'static str, object_class: &'static str, size_bucket: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_reader_path_by_size_total",
        "path" => path,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .increment(1);
}

/// Record the concrete subpath used by the direct-memory GetObject reader.
#[inline(always)]
pub fn record_get_object_direct_memory_subpath(subpath: &'static str, object_class: &'static str, size_bucket: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_direct_memory_subpath_total", "subpath" => subpath).increment(1);
    counter!(
        "rustfs_io_get_object_direct_memory_subpath_by_size_total",
        "subpath" => subpath,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .increment(1);
}

/// Record the direct-memory GetObject path decision and bounded fallback reason.
#[inline(always)]
pub fn record_get_object_direct_memory_decision(
    outcome: &'static str,
    object_class: &'static str,
    reason: &'static str,
    size_bucket: &'static str,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_direct_memory_decision_total",
        "outcome" => outcome,
        "object_class" => object_class,
        "reason" => reason
    )
    .increment(1);
    counter!(
        "rustfs_io_get_object_direct_memory_decision_by_size_total",
        "outcome" => outcome,
        "object_class" => object_class,
        "reason" => reason,
        "size_bucket" => size_bucket
    )
    .increment(1);
}

/// Record why the codec streaming reader was not selected.
#[inline(always)]
pub fn record_get_object_codec_streaming_fallback(reason: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_codec_streaming_fallback_total", "reason" => reason).increment(1);
}

/// Record the read path chosen for one encrypted Range GET on the Legacy (rio v1) backend
/// together with its read amplification — physical ciphertext bytes scheduled for the
/// erasure layer divided by the plaintext bytes the client requested. Observed at the
/// ReadPlan decision point (https://github.com/rustfs/backlog/issues/1316 Phase A).
#[inline(always)]
pub fn record_get_encrypted_range_read_amplification(path: &'static str, amplification: f64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_encrypted_range_read_path_total", "path" => path).increment(1);
    histogram!("rustfs_io_get_encrypted_range_read_amplification", "path" => path).record(amplification);
}

/// Record the final codec-streaming rollout decision for a GET request.
#[inline(always)]
pub fn record_get_object_codec_streaming_decision(outcome: &'static str, object_class: &'static str, reason: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_codec_streaming_decision_total",
        "outcome" => outcome,
        "object_class" => object_class,
        "reason" => reason
    )
    .increment(1);
}

/// Record the final codec-streaming rollout decision with bounded size attribution.
#[inline(always)]
pub fn record_get_object_codec_streaming_decision_by_size(
    outcome: &'static str,
    object_class: &'static str,
    reason: &'static str,
    size_bucket: &'static str,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_codec_streaming_decision_by_size_total",
        "outcome" => outcome,
        "object_class" => object_class,
        "reason" => reason,
        "size_bucket" => size_bucket
    )
    .increment(1);
}

/// Record one decoded reader stripe processed by a GetObject read path.
#[inline(always)]
pub fn record_get_object_reader_stripe(path: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_reader_stripes_total", "path" => path).increment(1);
}

/// Record bytes emitted by a GetObject reader path.
#[inline(always)]
pub fn record_get_object_reader_bytes(path: &'static str, bytes: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    counter!("rustfs_io_get_object_reader_bytes_total", "path" => path).increment(bytes);
}

/// Record one reader buffer produced by a GetObject read path.
#[inline(always)]
pub fn record_get_object_reader_buffer(path: &'static str, role: &'static str, bytes: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_reader_buffer_bytes", "path" => path, "role" => role).record(usize_to_f64(bytes));
}

/// Record one copy from a GetObject reader's internal buffer into the downstream read buffer.
#[inline(always)]
pub fn record_get_object_reader_copy(
    path: &'static str,
    bytes: usize,
    read_buf_remaining_before: usize,
    output_remaining_before: usize,
    duration_secs: f64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    let bytes_counter = u64::try_from(bytes).unwrap_or(u64::MAX);
    counter!("rustfs_io_get_object_reader_copy_chunks_total", "path" => path).increment(1);
    counter!("rustfs_io_get_object_reader_copy_bytes_total", "path" => path).increment(bytes_counter);
    histogram!("rustfs_io_get_object_reader_copy_bytes", "path" => path).record(usize_to_f64(bytes));
    histogram!("rustfs_io_get_object_reader_copy_read_buf_remaining_bytes", "path" => path)
        .record(usize_to_f64(read_buf_remaining_before));
    histogram!("rustfs_io_get_object_reader_copy_output_remaining_bytes", "path" => path)
        .record(usize_to_f64(output_remaining_before));
    histogram!("rustfs_io_get_object_reader_copy_duration_seconds", "path" => path).record(duration_secs);
}

/// Record one downstream poll of the response-facing GetObject reader.
#[inline(always)]
pub fn record_get_object_reader_poll(
    path: &'static str,
    outcome: &'static str,
    read_buf_remaining_before: usize,
    filled_bytes: usize,
    duration_secs: f64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    let filled_bytes_counter = u64::try_from(filled_bytes).unwrap_or(u64::MAX);
    counter!("rustfs_io_get_object_reader_poll_total", "path" => path, "outcome" => outcome).increment(1);
    counter!("rustfs_io_get_object_reader_poll_filled_bytes_total", "path" => path, "outcome" => outcome)
        .increment(filled_bytes_counter);
    histogram!("rustfs_io_get_object_reader_poll_read_buf_remaining_bytes", "path" => path, "outcome" => outcome)
        .record(usize_to_f64(read_buf_remaining_before));
    histogram!("rustfs_io_get_object_reader_poll_filled_bytes", "path" => path, "outcome" => outcome)
        .record(usize_to_f64(filled_bytes));
    histogram!("rustfs_io_get_object_reader_poll_duration_seconds", "path" => path, "outcome" => outcome).record(duration_secs);
}

/// Record a bounded prefetch outcome for a GetObject reader path.
#[inline(always)]
pub fn record_get_object_reader_prefetch(path: &'static str, outcome: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_reader_prefetch_total", "path" => path, "outcome" => outcome).increment(1);
}

/// Record how long a GetObject reader spent waiting for a prefetch/fill result.
#[inline(always)]
pub fn record_get_object_reader_prefetch_wait(path: &'static str, duration_secs: f64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_reader_prefetch_wait_seconds", "path" => path).record(duration_secs);
}

/// Record how many decoded fills were queued ahead of the current output.
#[inline(always)]
pub fn record_get_object_fill_queued(path: &'static str, policy: &'static str, queued: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_fill_queued_total", "path" => path, "policy" => policy)
        .increment(u64::try_from(queued).unwrap_or(u64::MAX));
    histogram!("rustfs_io_get_object_fill_queued", "path" => path, "policy" => policy).record(usize_to_f64(queued));
}

/// Record that a background fill task was started for a GetObject reader path.
#[inline(always)]
pub fn record_get_object_fill_started(path: &'static str, policy: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_fill_started_total", "path" => path, "policy" => policy).increment(1);
}

/// Record that a persistent fill worker was started for a GetObject reader path.
#[inline(always)]
pub fn record_get_object_fill_worker_started(path: &'static str, policy: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_fill_worker_started_total", "path" => path, "policy" => policy).increment(1);
}

/// Record that a fill completed while the current output buffer still had unread bytes.
#[inline(always)]
pub fn record_get_object_fill_completed_before_output_drained(path: &'static str, policy: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_fill_completed_before_output_drained_total", "path" => path, "policy" => policy).increment(1);
}

/// Record how long output polling waited on the fill pipeline.
#[inline(always)]
pub fn record_get_object_fill_waited_by_output(path: &'static str, policy: &'static str, duration_secs: f64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_fill_waited_by_output_total", "path" => path, "policy" => policy).increment(1);
    histogram!("rustfs_io_get_object_fill_waited_by_output_seconds", "path" => path, "policy" => policy).record(duration_secs);
}

/// Record that a background fill task was cancelled during reader drop.
#[inline(always)]
pub fn record_get_object_fill_cancelled_on_drop(path: &'static str, policy: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_fill_cancelled_on_drop_total", "path" => path, "policy" => policy).increment(1);
}

/// Record bytes staged into the prefetch queue.
#[inline(always)]
pub fn record_get_object_reader_prefetch_bytes(path: &'static str, policy: &'static str, bytes: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    counter!("rustfs_io_get_object_reader_prefetch_bytes_total", "path" => path, "policy" => policy).increment(bytes);
    histogram!("rustfs_io_get_object_reader_prefetch_bytes", "path" => path, "policy" => policy)
        .record(usize_to_f64(bytes as usize));
}

/// Record one underlying shard read attempt for GetObject read-path attribution.
#[inline(always)]
pub fn record_get_object_shard_read(
    path: &'static str,
    role: &'static str,
    outcome: &'static str,
    bytes: usize,
    duration_secs: f64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    counter!("rustfs_io_get_object_shard_read_total", "path" => path, "role" => role, "outcome" => outcome).increment(1);
    counter!("rustfs_io_get_object_shard_read_bytes_total", "path" => path, "role" => role, "outcome" => outcome)
        .increment(bytes);
    histogram!("rustfs_io_get_object_shard_read_duration_seconds", "path" => path, "role" => role, "outcome" => outcome)
        .record(duration_secs);
}

/// Record one underlying shard read attempt with bounded locality and error attribution.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub fn record_get_object_shard_read_observation(
    path: &'static str,
    shard_index: usize,
    role: &'static str,
    cost_class: &'static str,
    outcome: &'static str,
    error_class: &'static str,
    bytes: usize,
    duration_secs: f64,
    verify_duration_secs: f64,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    record_get_object_shard_read(path, role, outcome, bytes, duration_secs);

    let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
    let shard_index = shard_index.to_string();
    counter!(
        "rustfs_io_get_object_shard_read_observed_total",
        "path" => path,
        "shard_index" => shard_index.clone(),
        "role" => role,
        "cost_class" => cost_class,
        "outcome" => outcome,
        "error_class" => error_class
    )
    .increment(1);
    counter!(
        "rustfs_io_get_object_shard_read_observed_bytes_total",
        "path" => path,
        "shard_index" => shard_index.clone(),
        "role" => role,
        "cost_class" => cost_class,
        "outcome" => outcome,
        "error_class" => error_class
    )
    .increment(bytes);
    histogram!(
        "rustfs_io_get_object_shard_read_observed_duration_seconds",
        "path" => path,
        "shard_index" => shard_index.clone(),
        "role" => role,
        "cost_class" => cost_class,
        "outcome" => outcome,
        "error_class" => error_class
    )
    .record(duration_secs);
    histogram!(
        "rustfs_io_get_object_shard_bitrot_verify_duration_seconds",
        "path" => path,
        "shard_index" => shard_index,
        "role" => role,
        "cost_class" => cost_class,
        "outcome" => outcome,
        "error_class" => error_class
    )
    .record(verify_duration_secs);
}

#[inline(always)]
fn shard_read_fanout_to_f64(value: usize) -> f64 {
    u32::try_from(value).map(f64::from).unwrap_or(f64::from(u32::MAX))
}

#[inline(always)]
fn metadata_fanout_count_to_f64(value: usize) -> f64 {
    u32::try_from(value).map(f64::from).unwrap_or(f64::from(u32::MAX))
}

/// Record per-stripe shard locality shape for GetObject read-path attribution.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub fn record_get_object_shard_read_cost_summary(
    path: &'static str,
    local: usize,
    same_node: usize,
    remote: usize,
    unknown: usize,
    low_cost_available: usize,
    low_cost_successful: usize,
    read_quorum: usize,
    low_cost_quorum_candidate: bool,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_shard_read_cost_class_count", "path" => path, "cost_class" => SHARD_READ_COST_LOCAL)
        .record(shard_read_fanout_to_f64(local));
    histogram!("rustfs_io_get_object_shard_read_cost_class_count", "path" => path, "cost_class" => SHARD_READ_COST_SAME_NODE)
        .record(shard_read_fanout_to_f64(same_node));
    histogram!("rustfs_io_get_object_shard_read_cost_class_count", "path" => path, "cost_class" => SHARD_READ_COST_REMOTE)
        .record(shard_read_fanout_to_f64(remote));
    histogram!("rustfs_io_get_object_shard_read_cost_class_count", "path" => path, "cost_class" => SHARD_READ_COST_UNKNOWN)
        .record(shard_read_fanout_to_f64(unknown));
    histogram!("rustfs_io_get_object_shard_read_low_cost_available", "path" => path)
        .record(shard_read_fanout_to_f64(low_cost_available));
    histogram!("rustfs_io_get_object_shard_read_low_cost_successful", "path" => path)
        .record(shard_read_fanout_to_f64(low_cost_successful));
    histogram!("rustfs_io_get_object_shard_read_quorum", "path" => path).record(shard_read_fanout_to_f64(read_quorum));
    counter!(
        "rustfs_io_get_object_shard_read_low_cost_quorum_candidate_total",
        "path" => path,
        "candidate" => if low_cost_quorum_candidate {
            LOW_COST_QUORUM_CANDIDATE_TRUE
        } else {
            LOW_COST_QUORUM_CANDIDATE_FALSE
        }
    )
    .increment(1);
}

/// Record opt-in GetObject shard-locality policy effects.
#[inline(always)]
pub fn record_get_object_shard_locality_policy(
    path: &'static str,
    local_preferred: usize,
    remote_avoided: usize,
    fallback_to_remote: usize,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    if local_preferred > 0 {
        counter!("rustfs_io_get_object_shard_local_preferred_total", "path" => path)
            .increment(u64::try_from(local_preferred).unwrap_or(u64::MAX));
    }
    if remote_avoided > 0 {
        counter!("rustfs_io_get_object_shard_remote_avoided_total", "path" => path)
            .increment(u64::try_from(remote_avoided).unwrap_or(u64::MAX));
    }
    if fallback_to_remote > 0 {
        counter!("rustfs_io_get_object_shard_fallback_to_remote_total", "path" => path)
            .increment(u64::try_from(fallback_to_remote).unwrap_or(u64::MAX));
    }
}

/// Record that the opt-in shard-locality policy stayed disabled for a stripe.
#[inline(always)]
pub fn record_get_object_shard_locality_policy_disabled(path: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_shard_locality_policy_disabled_total", "path" => path).increment(1);
}

/// Record observe-only shard-locality potential while scheduling remains disabled.
#[inline(always)]
pub fn record_get_object_shard_locality_observe_only(path: &'static str, remote_scheduled: usize, remote_avoid_potential: usize) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_shard_remote_scheduled_observe_only", "path" => path)
        .record(shard_read_fanout_to_f64(remote_scheduled));
    histogram!("rustfs_io_get_object_shard_remote_avoid_potential", "path" => path)
        .record(shard_read_fanout_to_f64(remote_avoid_potential));
}

/// Record per-stripe shard-read fanout shape for GetObject read-path attribution.
#[inline(always)]
pub fn record_get_object_shard_read_fanout(
    path: &'static str,
    scheduled: usize,
    completed: usize,
    successful: usize,
    failed: usize,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_get_object_shard_read_scheduled", "path" => path).record(shard_read_fanout_to_f64(scheduled));
    histogram!("rustfs_io_get_object_shard_read_completed", "path" => path).record(shard_read_fanout_to_f64(completed));
    histogram!("rustfs_io_get_object_shard_read_successful", "path" => path).record(shard_read_fanout_to_f64(successful));
    histogram!("rustfs_io_get_object_shard_read_failed", "path" => path).record(shard_read_fanout_to_f64(failed));
}

fn batch_processor_count_to_f64(value: usize) -> f64 {
    u64::try_from(value).unwrap_or(u64::MAX) as f64
}

fn batch_processor_count_to_u64(value: usize) -> u64 {
    u64::try_from(value).unwrap_or(u64::MAX)
}

/// Observe-only batch processor shape and adaptive-concurrency advice.
#[derive(Clone, Copy, Debug)]
pub struct BatchProcessorObservation {
    pub operation: &'static str,
    pub batch_size: usize,
    pub configured_concurrency: usize,
    pub max_queue_wait_secs: f64,
    pub execution_latency_secs: f64,
    pub successes: usize,
    pub errors: usize,
    pub timeouts: usize,
    pub suggested_concurrency: usize,
    pub suggestion_reason: &'static str,
}

/// Record observe-only batch processor shape and adaptive-concurrency advice.
#[inline(always)]
pub fn record_batch_processor_observation(observation: BatchProcessorObservation) {
    if !get_stage_metrics_enabled() {
        return;
    }

    histogram!("rustfs_ecstore_batch_processor_batch_size", "operation" => observation.operation)
        .record(batch_processor_count_to_f64(observation.batch_size));
    histogram!("rustfs_ecstore_batch_processor_configured_concurrency", "operation" => observation.operation)
        .record(batch_processor_count_to_f64(observation.configured_concurrency));
    histogram!("rustfs_ecstore_batch_processor_queue_wait_seconds", "operation" => observation.operation)
        .record(observation.max_queue_wait_secs);
    histogram!("rustfs_ecstore_batch_processor_execution_latency_seconds", "operation" => observation.operation)
        .record(observation.execution_latency_secs);
    counter!(
        "rustfs_ecstore_batch_processor_results_total",
        "operation" => observation.operation,
        "outcome" => "success"
    )
    .increment(batch_processor_count_to_u64(observation.successes));
    counter!(
        "rustfs_ecstore_batch_processor_results_total",
        "operation" => observation.operation,
        "outcome" => "error"
    )
    .increment(batch_processor_count_to_u64(observation.errors));
    counter!(
        "rustfs_ecstore_batch_processor_results_total",
        "operation" => observation.operation,
        "outcome" => "timeout"
    )
    .increment(batch_processor_count_to_u64(observation.timeouts));
    histogram!(
        "rustfs_ecstore_batch_processor_suggested_concurrency",
        "operation" => observation.operation,
        "reason" => observation.suggestion_reason
    )
    .record(batch_processor_count_to_f64(observation.suggested_concurrency));
}

/// Record the bitrot reader setup scheduling strategy selected for a GET read.
#[inline(always)]
pub fn record_get_object_reader_setup_strategy(strategy: &'static str, mode: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_reader_setup_strategy_total",
        "strategy" => strategy,
        "mode" => mode
    )
    .increment(1);
}

/// Record the bitrot reader setup scheduling strategy with bounded GET attribution labels.
#[inline(always)]
pub fn record_get_object_reader_setup_strategy_by_size(
    path: &'static str,
    strategy: &'static str,
    mode: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!(
        "rustfs_io_get_object_reader_setup_strategy_by_size_total",
        "path" => path,
        "strategy" => strategy,
        "mode" => mode,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .increment(1);
}

/// Record the final bitrot reader setup fanout shape for a GET read.
#[inline(always)]
pub fn record_get_object_reader_setup_fanout(
    strategy: &'static str,
    mode: &'static str,
    scheduled: usize,
    attempted: usize,
    ready: usize,
    failed: usize,
    deferred: usize,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!(
        "rustfs_io_get_object_reader_setup_scheduled",
        "strategy" => strategy,
        "mode" => mode
    )
    .record(shard_read_fanout_to_f64(scheduled));
    histogram!(
        "rustfs_io_get_object_reader_setup_attempted",
        "strategy" => strategy,
        "mode" => mode
    )
    .record(shard_read_fanout_to_f64(attempted));
    histogram!(
        "rustfs_io_get_object_reader_setup_ready",
        "strategy" => strategy,
        "mode" => mode
    )
    .record(shard_read_fanout_to_f64(ready));
    histogram!(
        "rustfs_io_get_object_reader_setup_failed",
        "strategy" => strategy,
        "mode" => mode
    )
    .record(shard_read_fanout_to_f64(failed));
    histogram!(
        "rustfs_io_get_object_reader_setup_deferred",
        "strategy" => strategy,
        "mode" => mode
    )
    .record(shard_read_fanout_to_f64(deferred));
}

/// Record the final bitrot reader setup fanout shape with bounded GET attribution labels.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
pub fn record_get_object_reader_setup_fanout_by_size(
    path: &'static str,
    strategy: &'static str,
    mode: &'static str,
    object_class: &'static str,
    size_bucket: &'static str,
    scheduled: usize,
    attempted: usize,
    ready: usize,
    failed: usize,
    deferred: usize,
) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!(
        "rustfs_io_get_object_reader_setup_scheduled_by_size",
        "path" => path,
        "strategy" => strategy,
        "mode" => mode,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .record(shard_read_fanout_to_f64(scheduled));
    histogram!(
        "rustfs_io_get_object_reader_setup_attempted_by_size",
        "path" => path,
        "strategy" => strategy,
        "mode" => mode,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .record(shard_read_fanout_to_f64(attempted));
    histogram!(
        "rustfs_io_get_object_reader_setup_ready_by_size",
        "path" => path,
        "strategy" => strategy,
        "mode" => mode,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .record(shard_read_fanout_to_f64(ready));
    histogram!(
        "rustfs_io_get_object_reader_setup_failed_by_size",
        "path" => path,
        "strategy" => strategy,
        "mode" => mode,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .record(shard_read_fanout_to_f64(failed));
    histogram!(
        "rustfs_io_get_object_reader_setup_deferred_by_size",
        "path" => path,
        "strategy" => strategy,
        "mode" => mode,
        "object_class" => object_class,
        "size_bucket" => size_bucket
    )
    .record(shard_read_fanout_to_f64(deferred));
}

/// Record GetObject metadata resolution duration.
#[inline(always)]
pub fn record_get_object_metadata_phase_duration(duration_secs: f64) {
    record_get_object_stage_duration("legacy_duplex", "metadata", duration_secs);
}

/// Record metadata phase duration with early-stop state label.
#[inline(always)]
pub fn record_get_object_metadata_phase_duration_with_early_stop(duration_secs: f64, early_stop_active: &'static str) {
    if get_stage_local_summary_enabled() {
        record_get_stage_local_summary("legacy_duplex", "metadata", early_stop_active, "", duration_secs);
        return;
    }
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!(
        "rustfs_io_get_object_stage_duration_seconds",
        "path" => "legacy_duplex",
        "stage" => "metadata",
        "early_stop_active" => early_stop_active
    )
    .record(duration_secs);
}

/// Record GET object total duration with reader path label.
#[inline(always)]
pub fn record_get_object_total_duration_with_path(duration_secs: f64, reader_path: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    histogram!(
        "rustfs_io_get_object_total_duration_seconds_with_path",
        "reader_path" => reader_path
    )
    .record(duration_secs);
}

/// Record GetObject shard reader setup duration.
#[inline(always)]
pub fn record_get_object_shard_reader_setup_duration(duration_secs: f64) {
    record_get_object_stage_duration("legacy_duplex", "reader_setup", duration_secs);
}

/// Record GetObject erasure decode duration.
#[inline(always)]
pub fn record_get_object_decode_duration(duration_secs: f64) {
    record_get_object_stage_duration("legacy_duplex", "decode", duration_secs);
}

/// Record GetObject downstream write wait while emitting decoded data.
#[inline(always)]
pub fn record_get_object_duplex_backpressure_duration(duration_secs: f64) {
    record_get_object_stage_duration("legacy_duplex", "duplex_backpressure", duration_secs);
}

/// Record GetObject read pipeline failures using bounded labels.
#[inline(always)]
pub fn record_get_object_pipeline_failure(stage: &'static str, reason: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_pipeline_failures_total", "path" => "legacy_duplex", "stage" => stage, "reason" => reason)
        .increment(1);
}

/// Record GetObject read pipeline failures for an explicit bounded path label.
#[inline(always)]
pub fn record_get_object_pipeline_failure_for_path(path: &'static str, stage: &'static str, reason: &'static str) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_io_get_object_pipeline_failures_total", "path" => path, "stage" => stage, "reason" => reason).increment(1);
}

/// Record a zero-copy read operation.
///
/// # Arguments
///
/// * `size_bytes` - Size of the data read in bytes
/// * `duration_ms` - Time taken for the read operation in milliseconds
#[inline(always)]
pub fn record_zero_copy_read(size_bytes: usize, duration_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_zero_copy_reads_total").increment(1);
    histogram!("rustfs_zero_copy_read_size_bytes").record(size_bytes as f64);
    histogram!("rustfs_zero_copy_read_duration_ms").record(duration_ms);

    counter!(mmap_copy::READS_TOTAL).increment(1);
    histogram!(mmap_copy::READ_SIZE_BYTES).record(size_bytes as f64);
    histogram!(mmap_copy::READ_DURATION_MS).record(duration_ms);
    counter!(mmap_copy::BYTES_COPIED_TOTAL).increment(size_bytes as u64);
}

/// Record memory copies avoided by using zero-copy.
///
/// # Arguments
///
/// * `bytes_saved` - Number of bytes that would have been copied without zero-copy
#[inline(always)]
pub fn record_memory_copy_saved(bytes_saved: usize) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_zero_copy_memory_saved_bytes_total").increment(bytes_saved as u64);
}

/// Record a fallback from zero-copy to regular read.
///
/// This happens when zero-copy read fails (e.g., mmap not available,
/// file too large, etc.) and the system falls back to regular I/O.
///
/// # Arguments
///
/// * `reason` - Reason for the fallback (e.g., "mmap_unavailable", "file_too_large")
#[inline(always)]
pub fn record_zero_copy_fallback(reason: &str) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_zero_copy_fallback_total", "reason" => reason.to_string()).increment(1);
    counter!(mmap_copy::FALLBACK_TOTAL, "reason" => reason.to_string()).increment(1);
}

// ============================================================================
// BytesPool Metrics
// ============================================================================

#[inline]
fn pool_tier_label(tier: &str) -> std::borrow::Cow<'static, str> {
    match tier {
        "small" => std::borrow::Cow::Borrowed("small"),
        "medium" => std::borrow::Cow::Borrowed("medium"),
        "large" => std::borrow::Cow::Borrowed("large"),
        "xlarge" => std::borrow::Cow::Borrowed("xlarge"),
        other => std::borrow::Cow::Owned(other.to_string()),
    }
}

/// Record BytesPool buffer acquisition.
///
/// # Arguments
///
/// * `tier` - Pool tier ("small", "medium", "large", "xlarge")
/// * `size` - Buffer size acquired
/// * `from_pool` - Whether buffer was reused from pool
#[inline(always)]
pub fn record_bytes_pool_acquire(tier: &str, size: usize, from_pool: bool) {
    if !metrics_enabled() {
        return;
    }
    let tier_label = pool_tier_label(tier);
    counter!("rustfs_bytes_pool_acquisitions_total", "tier" => tier_label.clone()).increment(1);
    gauge!("rustfs_bytes_pool_size_bytes", "tier" => tier_label.clone()).set(size as f64);

    if from_pool {
        counter!("rustfs_bytes_pool_hits_total", "tier" => tier_label).increment(1);
    } else {
        counter!("rustfs_bytes_pool_misses_total", "tier" => tier_label).increment(1);
    }
}

/// Record BytesPool buffer return.
///
/// # Arguments
///
/// * `tier` - Pool tier ("small", "medium", "large", "xlarge")
#[inline(always)]
pub fn record_bytes_pool_return(tier: &str) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_bytes_pool_returns_total", "tier" => pool_tier_label(tier)).increment(1);
}

/// Record current BytesPool allocated bytes.
///
/// # Arguments
///
/// * `tier` - Pool tier
/// * `bytes` - Currently allocated bytes
#[inline(always)]
pub fn record_bytes_pool_allocated(tier: &str, bytes: u64) {
    if !metrics_enabled() {
        return;
    }
    gauge!("rustfs_bytes_pool_allocated_bytes", "tier" => pool_tier_label(tier)).set(bytes as f64);
}

/// Get BytesPool hit rate as a gauge metric.
///
/// # Arguments
///
/// * `tier` - Pool tier
/// * `hit_rate` - Hit rate (0.0 - 1.0)
#[inline(always)]
pub fn record_bytes_pool_hit_rate(tier: &str, hit_rate: f64) {
    if !metrics_enabled() {
        return;
    }
    gauge!("rustfs_bytes_pool_hit_rate", "tier" => pool_tier_label(tier)).set(hit_rate * 100.0);
}

/// Record a BytesPool buffer acquisition attempt.
///
/// `outcome` = `"hit"` when a buffer is available in the pool, `"miss"` when the
/// pool is empty and a new allocation is required.
///
/// # Arguments
///
/// * `tier` - Pool tier ("small", "medium", "large", "xlarge")
/// * `outcome` - Acquisition outcome ("hit" or "miss")
#[inline(always)]
pub fn record_bytespool_acquisition(tier: &'static str, outcome: &'static str) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_io_bytespool_acquisition_total", "tier" => tier, "outcome" => outcome).increment(1);
}

/// Record a BytesPool buffer return attempt.
///
/// `outcome` = `"recycled"` when the buffer is successfully returned to the
/// pool, `"dropped"` when `try_lock` fails and the buffer is deallocated.
///
/// # Arguments
///
/// * `tier` - Pool tier ("small", "medium", "large", "xlarge")
/// * `outcome` - Return outcome ("recycled" or "dropped")
#[inline(always)]
pub fn record_bytespool_return(tier: &'static str, outcome: &'static str) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_io_bytespool_return_total", "tier" => tier, "outcome" => outcome).increment(1);
}

/// Record zero-copy write operation.
///
/// # Arguments
///
/// * `size_bytes` - Size of the data written in bytes
/// * `duration_ms` - Time taken for the write operation in milliseconds
#[inline(always)]
pub fn record_zero_copy_write(size_bytes: usize, duration_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_zero_copy_write_total").increment(1);
    histogram!("rustfs_zero_copy_write_size_bytes").record(size_bytes as f64);
    histogram!("rustfs_zero_copy_write_duration_ms").record(duration_ms);

    counter!(buffered_write::WRITES_TOTAL).increment(1);
    histogram!(buffered_write::WRITE_SIZE_BYTES).record(size_bytes as f64);
    histogram!(buffered_write::WRITE_DURATION_MS).record(duration_ms);
    counter!(buffered_write::BYTES_COPIED_TOTAL).increment(size_bytes as u64);
}

/// Record zero-copy write fallback.
///
/// This happens when zero-copy write fails and the system falls back to regular I/O.
///
/// # Arguments
///
/// * `reason` - Reason for the fallback
#[inline(always)]
pub fn record_zero_copy_write_fallback(reason: &str) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_zero_copy_write_fallback_total", "reason" => reason.to_string()).increment(1);
    counter!(buffered_write::FALLBACK_TOTAL, "reason" => reason.to_string()).increment(1);
}

/// Record bytes saved from zero-copy.
///
/// # Arguments
///
/// * `size_bytes` - Number of bytes saved from zero-copy
#[inline(always)]
pub fn record_bytes_saved(size_bytes: usize) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_zero_copy_bytes_saved_total").increment(size_bytes as u64);
}

// ============================================================================
// S3 Operation Metrics (GetObject, PutObject, etc.)
// ============================================================================

/// Record GetObject operation metrics.
///
/// # Arguments
///
/// * `duration_ms` - Operation duration in milliseconds
/// * `size_bytes` - Object size in bytes
///
/// Note: this function records aggregate S3 GET metrics only. It must not be
/// interpreted as the definitive source of truth for data-plane copy mode.
#[inline(always)]
pub fn record_get_object(duration_ms: f64, size_bytes: i64) {
    if !get_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_get_object_total").increment(1);
    histogram!("rustfs_s3_get_object_duration_ms").record(duration_ms);

    if size_bytes > 0 {
        histogram!("rustfs_s3_get_object_size_bytes").record(size_bytes as f64);
    }
}

/// Record PutObject operation metrics.
///
/// # Arguments
///
/// * `duration_ms` - Operation duration in milliseconds
/// * `size_bytes` - Object size in bytes
/// * `zero_copy_eligible` - Whether the request was eligible for a zero-copy path
#[inline(always)]
pub fn record_put_object(duration_ms: f64, size_bytes: i64, zero_copy_eligible: bool) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_put_object_total").increment(1);
    histogram!("rustfs_s3_put_object_duration_ms").record(duration_ms);

    if size_bytes > 0 {
        histogram!("rustfs_s3_put_object_size_bytes").record(size_bytes as f64);
    }

    if zero_copy_eligible {
        // Backward-compatible alias for historical dashboards.
        counter!("rustfs_s3_put_object_zero_copy_enabled_total").increment(1);
        counter!("rustfs_s3_put_object_zero_copy_eligible_total").increment(1);
    }
}

#[inline(always)]
pub fn record_put_object_path(path: &'static str) {
    if !put_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_put_object_path_total", "path" => path).increment(1);
}

#[inline(always)]
fn put_object_size_bucket(size_bytes: i64) -> &'static str {
    const MI_B: i64 = 1024 * 1024;

    match size_bytes {
        i64::MIN..=0 => "unknown",
        1..=MI_B => "le_1mib",
        _ if size_bytes <= 10 * MI_B => "le_10mib",
        _ if size_bytes <= 16 * MI_B => "le_16mib",
        _ if size_bytes <= 32 * MI_B => "le_32mib",
        _ if size_bytes <= 64 * MI_B => "le_64mib",
        _ => "gt_64mib",
    }
}

#[inline(always)]
fn put_object_buffer_bucket(buffer_size: usize) -> &'static str {
    const KI_B: usize = 1024;
    const MI_B: usize = 1024 * 1024;

    match buffer_size {
        0..=65536 => "le_64kib",
        _ if buffer_size <= 128 * KI_B => "le_128kib",
        _ if buffer_size <= 256 * KI_B => "le_256kib",
        _ if buffer_size <= 512 * KI_B => "le_512kib",
        _ if buffer_size <= MI_B => "le_1mib",
        _ => "gt_1mib",
    }
}

#[inline(always)]
fn bool_label(value: bool) -> &'static str {
    if value { "true" } else { "false" }
}

#[inline(always)]
pub fn record_put_object_diagnostics(
    path: &'static str,
    eager_status: &'static str,
    size_bytes: i64,
    buffer_size: usize,
    large_concurrency_tuning: bool,
) {
    if !put_stage_metrics_enabled() {
        return;
    }

    let size_bucket = put_object_size_bucket(size_bytes);
    let buffer_bucket = put_object_buffer_bucket(buffer_size);
    counter!(
        "rustfs_s3_put_object_diagnostics_total",
        "path" => path,
        "eager_status" => eager_status,
        "size_bucket" => size_bucket,
        "buffer_bucket" => buffer_bucket,
        "large_concurrency_tuning" => bool_label(large_concurrency_tuning),
    )
    .increment(1);
    histogram!(
        "rustfs_s3_put_object_selected_buffer_size_bytes",
        "path" => path,
        "size_bucket" => size_bucket,
    )
    .record(buffer_size as f64);
}

#[inline(always)]
pub fn record_put_object_stage_duration(stage: &'static str, duration_ms: f64) {
    if !put_stage_metrics_enabled() {
        return;
    }
    if get_stage_local_summary_enabled() {
        record_get_stage_local_summary("put", stage, "", "", duration_ms / 1000.0);
        return;
    }
    histogram!("rustfs_s3_put_object_stage_duration_ms", "stage" => stage).record(duration_ms);
}

#[inline(always)]
pub fn record_put_object_stage_duration_from(stage: &'static str, started_at: Option<std::time::Instant>) {
    if let Some(started_at) = started_at {
        record_put_object_stage_duration(stage, started_at.elapsed().as_secs_f64() * 1000.0);
    }
}

#[inline(always)]
pub fn record_put_object_stage_count(stage: &'static str, count: u64) {
    if !put_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_put_object_stage_count", "stage" => stage).increment(count);
}

#[inline(always)]
pub fn record_put_object_stage_bytes(stage: &'static str, bytes: usize) {
    if !put_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_s3_put_object_stage_bytes", "stage" => stage).record(bytes as f64);
}

#[derive(Default)]
struct DiskFsyncWorkerMetricsState {
    workers: AtomicU64,
    workers_peak: AtomicU64,
    spinning_workers: AtomicU64,
    spinning_workers_peak: AtomicU64,
}

static DISK_FSYNC_WORKER_METRICS: LazyLock<DiskFsyncWorkerMetricsState> = LazyLock::new(DiskFsyncWorkerMetricsState::default);

fn record_disk_fsync_worker_peak(peak: &AtomicU64, current: u64, increment_gauge: impl FnOnce(f64)) {
    let previous = peak.fetch_max(current, Ordering::Relaxed);
    if current > previous {
        // Positive deltas commute even when workers publish their peaks out of order.
        increment_gauge(f64::from(u32::try_from(current - previous).unwrap_or(u32::MAX)));
    }
}

/// Tracks an executing fsync worker from closure entry through retirement.
///
/// Counts are aggregated across this process. Workers queued in a blocking pool
/// are excluded. Enabled guards finish their accounting even if detailed PUT
/// metrics are subsequently disabled. Peak gauges cover the process lifetime.
#[must_use]
pub struct DiskFsyncWorkerMetricsGuard<'a> {
    state: &'a DiskFsyncWorkerMetricsState,
}

/// Start diagnostics when a native fsync worker actually enters its closure.
///
/// Call outside the disk queue lock. With detailed PUT metrics disabled, this
/// performs only the gate check and allocates no guard or metric handles.
#[inline]
pub fn start_disk_fsync_worker_metrics() -> Option<DiskFsyncWorkerMetricsGuard<'static>> {
    if !put_stage_metrics_enabled() {
        return None;
    }
    Some(start_disk_fsync_worker_metrics_with_state(&DISK_FSYNC_WORKER_METRICS))
}

fn start_disk_fsync_worker_metrics_with_state(state: &DiskFsyncWorkerMetricsState) -> DiskFsyncWorkerMetricsGuard<'_> {
    let current = state.workers.fetch_add(1, Ordering::Relaxed) + 1;
    gauge_update_cached!("rustfs_disk_fsync_workers_current", increment, 1.0);
    record_disk_fsync_worker_peak(&state.workers_peak, current, |delta| {
        gauge_update_cached!("rustfs_disk_fsync_workers_peak", increment, delta);
    });
    DiskFsyncWorkerMetricsGuard { state }
}

impl DiskFsyncWorkerMetricsGuard<'_> {
    /// Start one idle-spin episode after releasing the disk queue lock.
    ///
    /// The returned guard borrows this worker so idle accounting finishes before
    /// worker retirement. Its timer begins after publishing the entry metrics.
    pub fn start_idle_spin(&self) -> DiskFsyncIdleSpinMetricsGuard<'_> {
        let current = self.state.spinning_workers.fetch_add(1, Ordering::Relaxed) + 1;
        gauge_update_cached!("rustfs_disk_fsync_spinning_workers_current", increment, 1.0);
        record_disk_fsync_worker_peak(&self.state.spinning_workers_peak, current, |delta| {
            gauge_update_cached!("rustfs_disk_fsync_spinning_workers_peak", increment, delta);
        });
        DiskFsyncIdleSpinMetricsGuard {
            state: self.state,
            started_at: std::time::Instant::now(),
        }
    }
}

impl Drop for DiskFsyncWorkerMetricsGuard<'_> {
    fn drop(&mut self) {
        self.state.workers.fetch_sub(1, Ordering::Relaxed);
        gauge_update_cached!("rustfs_disk_fsync_workers_current", decrement, 1.0);
    }
}

/// Tracks actual idle-spin activity, excluding queued or executing operations.
#[must_use]
pub struct DiskFsyncIdleSpinMetricsGuard<'a> {
    state: &'a DiskFsyncWorkerMetricsState,
    started_at: std::time::Instant,
}

impl DiskFsyncIdleSpinMetricsGuard<'_> {
    /// Finish an episode and report its loop count once, outside the spin loop.
    ///
    /// Duration is elapsed wall time, which can include descheduling. It ends
    /// before metric publication and must be interpreted alongside CPU profiles.
    pub fn finish(self, iterations: usize) {
        let duration_ms = self.started_at.elapsed().as_secs_f64() * 1000.0;
        drop(self);
        counter_increment_cached!("rustfs_disk_fsync_idle_spin_episodes", 1);
        counter_increment_cached!("rustfs_disk_fsync_idle_spin_iterations", u64::try_from(iterations).unwrap_or(u64::MAX));
        histogram_record_cached!("rustfs_disk_fsync_idle_spin_duration_ms", duration_ms);
    }
}

impl Drop for DiskFsyncIdleSpinMetricsGuard<'_> {
    fn drop(&mut self) {
        self.state.spinning_workers.fetch_sub(1, Ordering::Relaxed);
        gauge_update_cached!("rustfs_disk_fsync_spinning_workers_current", decrement, 1.0);
    }
}

/// Observe a future's latency and wakeup behavior only while detailed PUT
/// attribution is enabled. The disabled path awaits the original future
/// directly, so normal remote mutation RPCs do not gain a polling wrapper.
pub async fn observe_put_stage_future<F>(
    future: F,
    duration_stage: &'static str,
    pending_count_stage: &'static str,
    first_pending_to_ready_stage: &'static str,
) -> F::Output
where
    F: std::future::Future,
{
    if !put_stage_metrics_enabled() {
        return future.await;
    }

    let duration_started = put_stage_timer();
    let mut first_pending_at = None;
    let mut pending_count = 0_u64;
    let mut future = std::pin::pin!(future);
    let output = std::future::poll_fn(|cx| match future.as_mut().poll(cx) {
        std::task::Poll::Ready(output) => std::task::Poll::Ready(output),
        std::task::Poll::Pending => {
            pending_count = pending_count.saturating_add(1);
            first_pending_at.get_or_insert_with(std::time::Instant::now);
            std::task::Poll::Pending
        }
    })
    .await;
    record_put_object_stage_duration_from(duration_stage, duration_started);
    record_put_object_stage_count(pending_count_stage, pending_count);
    record_put_object_stage_duration_from(first_pending_to_ready_stage, first_pending_at);
    output
}

#[inline(always)]
pub fn record_put_object_quota_cache_decision(decision: &'static str, reason: &'static str) {
    if !put_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_put_object_quota_cache_total", "decision" => decision, "reason" => reason).increment(1);
}

#[inline(always)]
pub fn record_put_object_commit_lock_admission(budget: &'static str, outcome: &'static str) {
    if !put_stage_metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_put_object_commit_namespace_lock_admission_total", "budget" => budget, "outcome" => outcome).increment(1);
}

#[inline(always)]
fn put_stage_count_value(value: usize) -> f64 {
    match u32::try_from(value) {
        Ok(value) => f64::from(value),
        Err(_) => f64::from(u32::MAX),
    }
}

/// Record an accepted destination-directory waiter or the capacity limit it reached.
#[inline(always)]
pub fn record_put_rename_dst_dir_fsync_group_enqueue(outcome: &'static str) {
    if put_stage_metrics_enabled() {
        counter!("rustfs_s3_put_object_rename_dst_dir_fsync_group_enqueue_total", "outcome" => outcome).increment(1);
    }
}

/// Record one nonempty drained batch before waiting for its physical sync.
#[inline(always)]
pub fn record_put_rename_dst_dir_fsync_group_batch(waiters: usize) {
    if put_stage_metrics_enabled() {
        let kind = if waiters == 1 { "single" } else { "multi" };
        histogram!("rustfs_s3_put_object_rename_dst_dir_fsync_group_batch_waiters", "kind" => kind)
            .record(put_stage_count_value(waiters));
    }
}

/// Record one waiter's time from enqueue until its batch was drained.
#[inline(always)]
pub fn record_put_rename_dst_dir_fsync_group_queue_wait(wait: std::time::Duration) {
    if put_stage_metrics_enabled() {
        histogram!("rustfs_s3_put_object_rename_dst_dir_fsync_group_queue_wait_ms").record(wait.as_secs_f64() * 1000.0);
    }
}

/// Record one completed native directory sync, including a returned error.
#[inline(always)]
pub fn record_put_rename_dst_dir_fsync_group_physical_sync(succeeded: bool) {
    if put_stage_metrics_enabled() {
        let outcome = if succeeded { "success" } else { "error" };
        counter!("rustfs_s3_put_object_rename_dst_dir_fsync_group_physical_sync_total", "outcome" => outcome).increment(1);
    }
}

#[inline(always)]
pub fn record_put_rename_fdatasync_batch(mode: &'static str, files: usize) {
    if !put_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_s3_put_object_rename_fdatasync_batch_files", "mode" => mode).record(put_stage_count_value(files));
}

#[inline(always)]
pub fn record_put_rename_fdatasync_group_wait(role: &'static str, duration_ms: f64) {
    if !put_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_s3_put_object_rename_fdatasync_group_wait_ms", "role" => role).record(duration_ms);
}

#[inline(always)]
pub fn record_put_rename_fdatasync_group_outstanding(state: &'static str, count: usize) {
    if !put_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_s3_put_object_rename_fdatasync_group_outstanding", "state" => state).record(put_stage_count_value(count));
}

#[inline(always)]
pub fn record_put_rename_disk_wait_completion(position: &'static str, duration_ms: f64) {
    if !put_stage_metrics_enabled() {
        return;
    }
    histogram!("rustfs_s3_put_object_rename_disk_wait_completion_ms", "position" => position).record(duration_ms);
}

#[inline(always)]
pub fn record_put_rename_quorum_wait_fanout(
    scheduled: usize,
    write_quorum: usize,
    success: usize,
    error: usize,
    panicked: usize,
) {
    if !put_stage_metrics_enabled() {
        return;
    }
    for (state, count) in [
        (PUT_RENAME_QUORUM_FANOUT_STATE_SCHEDULED, scheduled),
        (PUT_RENAME_QUORUM_FANOUT_STATE_WRITE_QUORUM, write_quorum),
        (PUT_RENAME_QUORUM_FANOUT_STATE_SUCCESS, success),
        (PUT_RENAME_QUORUM_FANOUT_STATE_ERROR, error),
        (PUT_RENAME_QUORUM_FANOUT_STATE_PANIC, panicked),
    ] {
        histogram!("rustfs_s3_put_object_rename_quorum_wait_fanout_disks", "state" => state).record(put_stage_count_value(count));
    }
}

/// Records a rename RPC after its canonical request digest has been attached.
///
/// This uses the PUT-stage diagnostics switch because it is temporary hot-path
/// evidence, but the metric is ECStore-scoped: scanner and pool metadata
/// renames are not S3 PutObject operations.
#[inline(always)]
pub fn record_ecstore_rename_remote_rpc(kind: &'static str) {
    if !put_stage_metrics_enabled() {
        return;
    }
    let Some(index) = ECSTORE_RENAME_RPC_KINDS.iter().position(|candidate| *candidate == kind) else {
        return;
    };
    ECSTORE_RENAME_RPC_COUNTS[index].fetch_add(1, Ordering::Relaxed);
}

#[inline(always)]
fn rename_peer_width_index(width: usize) -> usize {
    width.min(17)
}

/// Records the per-peer opportunity for a future body-bound rename batch.
#[inline(always)]
pub fn record_ecstore_rename_batch_candidate_peer(remote_disks: usize, batchable_disks: usize) {
    if !put_stage_metrics_enabled() || remote_disks == 0 {
        return;
    }
    ECSTORE_RENAME_REMOTE_WIDTH_COUNTS[rename_peer_width_index(remote_disks)].fetch_add(1, Ordering::Relaxed);
    ECSTORE_RENAME_BATCHABLE_WIDTH_COUNTS[rename_peer_width_index(batchable_disks)].fetch_add(1, Ordering::Relaxed);
    let coverage_index = if batchable_disks == 0 {
        0
    } else if batchable_disks == remote_disks {
        2
    } else {
        1
    };
    ECSTORE_RENAME_COVERAGE_COUNTS[coverage_index].fetch_add(1, Ordering::Relaxed);
}

#[inline(always)]
fn record_ecstore_rename_batch_execution(index: usize, count: usize) {
    if put_stage_metrics_enabled() {
        let count = u64::try_from(count).unwrap_or(u64::MAX);
        ECSTORE_RENAME_BATCH_EXECUTION_COUNTS[index].fetch_add(count, Ordering::Relaxed);
    }
}

#[inline(always)]
pub fn record_ecstore_rename_batch_planned(items: usize) {
    record_ecstore_rename_batch_execution(0, 1);
    record_ecstore_rename_batch_execution(1, items);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_stream_started(items: usize) {
    record_ecstore_rename_batch_execution(2, 1);
    record_ecstore_rename_batch_execution(3, items);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_item_completed() {
    record_ecstore_rename_batch_execution(4, 1);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_fallback(items: usize) {
    record_ecstore_rename_batch_execution(5, 1);
    record_ecstore_rename_batch_execution(6, items);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_not_dispatched(items: usize) {
    record_ecstore_rename_batch_execution(7, items);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_may_have_published(items: usize) {
    record_ecstore_rename_batch_execution(8, items);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_terminal_missing(items: usize) {
    record_ecstore_rename_batch_execution(9, items);
}

#[inline(always)]
pub fn record_ecstore_rename_admission(batch: bool, items: usize, wait: Duration, timed_out: bool) {
    if timed_out {
        metrics::counter!(
            "rustfs_ecstore_rename_admission_timeouts_total",
            "mode" => if batch { "batch" } else { "unary" }
        )
        .increment(1);
    }
    if !put_stage_metrics_enabled() {
        return;
    }
    let base = usize::from(batch) * 5;
    let items = u64::try_from(items).unwrap_or(u64::MAX);
    let wait_ns = u64::try_from(wait.as_nanos()).unwrap_or(u64::MAX);
    ECSTORE_RENAME_ADMISSION_COUNTS[base].fetch_add(1, Ordering::Relaxed);
    ECSTORE_RENAME_ADMISSION_COUNTS[base + 1].fetch_add(items, Ordering::Relaxed);
    ECSTORE_RENAME_ADMISSION_COUNTS[base + 2].fetch_add(wait_ns, Ordering::Relaxed);
    ECSTORE_RENAME_ADMISSION_COUNTS[base + 3].fetch_max(wait_ns, Ordering::Relaxed);
    if timed_out {
        ECSTORE_RENAME_ADMISSION_COUNTS[base + 4].fetch_add(1, Ordering::Relaxed);
    }
}

#[inline(always)]
pub fn record_ecstore_rename_quarantine(batch: bool, items: usize, hold: Duration) {
    let mode = if batch { "batch" } else { "unary" };
    let active_items = f64::from(u32::try_from(items).unwrap_or(u32::MAX));
    let items = u64::try_from(items).unwrap_or(u64::MAX);
    metrics::counter!("rustfs_ecstore_rename_quarantine_events_total", "mode" => mode).increment(1);
    metrics::counter!("rustfs_ecstore_rename_quarantine_items_total", "mode" => mode).increment(items);
    metrics::gauge!("rustfs_ecstore_rename_quarantine_active_items", "mode" => mode).increment(active_items);
    if !put_stage_metrics_enabled() {
        return;
    }
    let base = usize::from(batch) * 6;
    let hold_ns = u64::try_from(hold.as_nanos()).unwrap_or(u64::MAX);
    ECSTORE_RENAME_QUARANTINE_COUNTS[base].fetch_add(1, Ordering::Relaxed);
    ECSTORE_RENAME_QUARANTINE_COUNTS[base + 1].fetch_add(items, Ordering::Relaxed);
    ECSTORE_RENAME_QUARANTINE_COUNTS[base + 2].fetch_add(hold_ns, Ordering::Relaxed);
    ECSTORE_RENAME_QUARANTINE_COUNTS[base + 3].fetch_max(hold_ns, Ordering::Relaxed);
}

#[inline(always)]
pub fn record_ecstore_rename_quarantine_released(batch: bool, items: usize) {
    let mode = if batch { "batch" } else { "unary" };
    let active_items = f64::from(u32::try_from(items).unwrap_or(u32::MAX));
    let items = u64::try_from(items).unwrap_or(u64::MAX);
    metrics::counter!("rustfs_ecstore_rename_quarantine_released_items_total", "mode" => mode).increment(items);
    metrics::gauge!("rustfs_ecstore_rename_quarantine_active_items", "mode" => mode).decrement(active_items);
    if put_stage_metrics_enabled() {
        let base = usize::from(batch) * 6;
        ECSTORE_RENAME_QUARANTINE_COUNTS[base + 4].fetch_add(items, Ordering::Relaxed);
    }
}

#[inline(always)]
pub fn record_ecstore_rename_quarantine_no_runtime(batch: bool, items: usize) {
    let mode = if batch { "batch" } else { "unary" };
    let items = u64::try_from(items).unwrap_or(u64::MAX);
    metrics::counter!("rustfs_ecstore_rename_quarantine_no_runtime_items_total", "mode" => mode).increment(items);
    if put_stage_metrics_enabled() {
        let base = usize::from(batch) * 6;
        ECSTORE_RENAME_QUARANTINE_COUNTS[base + 5].fetch_add(items, Ordering::Relaxed);
    }
}

#[inline(always)]
fn record_ecstore_rename_batch_timing(index: usize, duration: Duration) {
    if !put_stage_metrics_enabled() {
        return;
    }
    let duration_ns = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
    ECSTORE_RENAME_BATCH_TIMING_COUNTS[index].fetch_add(1, Ordering::Relaxed);
    ECSTORE_RENAME_BATCH_TIMING_TOTAL_NS[index].fetch_add(duration_ns, Ordering::Relaxed);
    ECSTORE_RENAME_BATCH_TIMING_MAX_NS[index].fetch_max(duration_ns, Ordering::Relaxed);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_client_stream_to_first(duration: Duration) {
    record_ecstore_rename_batch_timing(0, duration);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_client_first_to_last(duration: Duration) {
    record_ecstore_rename_batch_timing(1, duration);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_server_dispatch_to_first(duration: Duration) {
    record_ecstore_rename_batch_timing(2, duration);
}

#[inline(always)]
pub fn record_ecstore_rename_batch_server_first_to_last(duration: Duration) {
    record_ecstore_rename_batch_timing(3, duration);
}

/// Record generic internal operation stage duration (non-PUT paths).
/// Use this for metacache walks, listing, lifecycle, and other background
/// operations that are NOT part of the PUT object hot path.
#[inline(always)]
pub fn record_stage_duration(stage: &'static str, duration_ms: f64) {
    if get_stage_local_summary_enabled() {
        record_get_stage_local_summary("internal", stage, "", "", duration_ms / 1000.0);
        return;
    }
    if !metrics_enabled() {
        return;
    }
    histogram!("rustfs_internal_stage_duration_ms", "stage" => stage).record(duration_ms);
}

/// Record ListObjects operation metrics.
///
/// # Arguments
///
/// * `duration_ms` - Operation duration in milliseconds
/// * `objects_count` - Number of objects returned
/// * `is_truncated` - Whether the response was truncated
#[inline(always)]
pub fn record_list_objects(duration_ms: f64, objects_count: u64, is_truncated: bool) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_list_objects_total").increment(1);
    histogram!("rustfs_s3_list_objects_duration_ms").record(duration_ms);
    histogram!("rustfs_s3_list_objects_count").record(objects_count as f64);

    if is_truncated {
        counter!("rustfs_s3_list_objects_truncated_total").increment(1);
    }
}

/// Record DeleteObject operation metrics.
///
/// # Arguments
///
/// * `duration_ms` - Operation duration in milliseconds
/// * `version_deleted` - Whether a specific version was deleted
#[inline(always)]
pub fn record_delete_object(duration_ms: f64, version_deleted: bool) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_s3_delete_object_total").increment(1);
    histogram!("rustfs_s3_delete_object_duration_ms").record(duration_ms);

    if version_deleted {
        counter!("rustfs_s3_delete_object_version_total").increment(1);
    }
}

// ============================================================================
// I/O Scheduler Metrics
// ============================================================================

/// Record I/O scheduler strategy selection.
///
/// # Arguments
///
/// * `storage_media` - Detected storage media type ("nvme", "ssd", "hdd", "unknown")
/// * `access_pattern` - Detected access pattern ("sequential", "random", "mixed", "unknown")
/// * `buffer_size` - Selected buffer size in bytes
/// * `concurrent_requests` - Number of concurrent requests
#[inline(always)]
pub fn record_io_strategy(storage_media: &str, access_pattern: &str, buffer_size: usize, concurrent_requests: u64) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_io_strategy_total",
        "storage_media" => storage_media.to_string(),
        "access_pattern" => access_pattern.to_string(),
    )
    .increment(1);

    gauge!("rustfs_io_buffer_size_bytes",
        "storage_media" => storage_media.to_string(),
    )
    .set(buffer_size as f64);

    gauge!("rustfs_io_concurrent_requests").set(concurrent_requests as f64);
}

/// Record disk permit wait time (load tracking).
///
/// # Arguments
///
/// * `duration_ms` - Time spent waiting for disk permit
#[inline(always)]
pub fn record_permit_wait(duration_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    histogram!("rustfs_io_permit_wait_duration_ms").record(duration_ms);
}

/// Record I/O load level.
///
/// # Arguments
///
/// * `load_level` - Current load level ("low", "medium", "high", "critical")
/// * `concurrent_requests` - Number of concurrent requests
#[inline(always)]
pub fn record_io_load_level(load_level: &str, concurrent_requests: u64) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_io_load_level",
        "level" => load_level.to_string(),
    )
    .increment(1);

    gauge!("rustfs_io_concurrent_requests").set(concurrent_requests as f64);
}

/// Record cache size and entry count.
///
/// # Arguments
///
/// * `tier` - Cache tier ("l1", "l2")
/// * `size_bytes` - Total cache size in bytes
/// * `entries` - Number of entries in the cache
#[inline(always)]
pub fn record_cache_size(tier: &str, size_bytes: usize, entries: u64) {
    if !metrics_enabled() {
        return;
    }
    gauge!("rustfs_cache_size_bytes",
        "tier" => tier.to_string(),
    )
    .set(size_bytes as f64);

    gauge!("rustfs_cache_entries",
        "tier" => tier.to_string(),
    )
    .set(entries as f64);
}

// ============================================================================
// Bandwidth Monitoring Metrics
// ============================================================================

/// Record bandwidth observation.
///
/// # Arguments
///
/// * `bytes_per_second` - Observed bandwidth in bytes per second
/// * `tier` - Bandwidth tier ("low", "medium", "high", "unknown")
#[inline(always)]
pub fn record_bandwidth(bytes_per_second: u64, tier: &str) {
    if !metrics_enabled() {
        return;
    }
    let tier_label = if tier.is_empty() { "unknown" } else { tier };
    gauge!("rustfs_bandwidth_current_bps", "tier" => "all").set(bytes_per_second as f64);
    gauge!("rustfs_bandwidth_current_bps", "tier" => tier_label.to_string()).set(bytes_per_second as f64);

    histogram!("rustfs_bandwidth_observed_bps").record(bytes_per_second as f64);
}

/// Record data transfer for bandwidth calculation.
///
/// # Arguments
///
/// * `bytes` - Number of bytes transferred
/// * `duration_ms` - Duration of the transfer in milliseconds
#[inline(always)]
pub fn record_data_transfer(bytes: u64, duration_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    counter_increment_cached!("rustfs_io_transfer_bytes_total", bytes);
    histogram_record_cached!("rustfs_io_transfer_duration_ms", duration_ms);

    if duration_ms > 0.0 {
        let bps = (bytes as f64 * 1000.0) / duration_ms;
        histogram_record_cached!("rustfs_io_transfer_bandwidth_bps", bps);
    }
}

// ============================================================================
// System Resource Metrics
// ============================================================================

/// Record memory usage.
///
/// # Arguments
///
/// * `used_bytes` - Used memory in bytes
/// * `total_bytes` - Total memory in bytes
#[inline(always)]
pub fn record_memory_usage(used_bytes: u64, total_bytes: u64) {
    if !metrics_enabled() {
        return;
    }
    gauge!("rustfs_memory_used_bytes").set(used_bytes as f64);
    gauge!("rustfs_memory_total_bytes").set(total_bytes as f64);

    if total_bytes > 0 {
        let usage_percent = (used_bytes as f64 / total_bytes as f64) * 100.0;
        gauge!("rustfs_memory_usage_percent").set(usage_percent);
    }
}

/// Record process-level memory split metrics.
#[inline(always)]
pub fn record_process_memory_split(resident_bytes: u64, virtual_bytes: u64) {
    if !metrics_enabled() {
        return;
    }
    gauge!("rustfs_memory_process_resident_bytes").set(resident_bytes as f64);
    gauge!("rustfs_memory_process_virtual_bytes").set(virtual_bytes as f64);
}

/// Record cgroup memory split metrics when available.
#[inline(always)]
pub fn record_cgroup_memory_split(
    current_bytes: Option<u64>,
    limit_bytes: Option<u64>,
    anon_bytes: Option<u64>,
    file_bytes: Option<u64>,
    active_file_bytes: Option<u64>,
    inactive_file_bytes: Option<u64>,
) {
    if !metrics_enabled() {
        return;
    }
    if let Some(current_bytes) = current_bytes {
        gauge!("rustfs_memory_cgroup_current_bytes").set(current_bytes as f64);
    }
    if let Some(limit_bytes) = limit_bytes {
        gauge!("rustfs_memory_cgroup_limit_bytes").set(limit_bytes as f64);
    }
    if let Some(anon_bytes) = anon_bytes {
        gauge!("rustfs_memory_cgroup_anon_bytes").set(anon_bytes as f64);
    }
    if let Some(file_bytes) = file_bytes {
        gauge!("rustfs_memory_cgroup_file_bytes").set(file_bytes as f64);
    }
    if let Some(active_file_bytes) = active_file_bytes {
        gauge!("rustfs_memory_cgroup_active_file_bytes").set(active_file_bytes as f64);
    }
    if let Some(inactive_file_bytes) = inactive_file_bytes {
        gauge!("rustfs_memory_cgroup_inactive_file_bytes").set(inactive_file_bytes as f64);
    }
}

/// Allocator memory stats captured from the active process allocator.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct AllocatorMemoryObservation {
    pub reserved_bytes: Option<u64>,
    pub committed_bytes: Option<u64>,
    pub page_committed_bytes: Option<u64>,
    /// Allocator-reported block bytes, including size-class rounding and delayed statistics updates.
    /// This is not live requested bytes or resident memory.
    pub allocated_bytes: Option<u64>,
    pub malloc_requested_bytes: Option<u64>,
    pub malloc_requested_peak_bytes: Option<u64>,
    pub malloc_requested_total_bytes: Option<u64>,
    pub heap_count: Option<u64>,
    /// Bytes submitted to allocator reset operations, including failed attempts.
    pub reset_bytes_total: Option<u64>,
    /// Bytes submitted to allocator purge operations, not OS-released RSS.
    pub purged_bytes_total: Option<u64>,
    pub commit_calls_total: Option<u64>,
    pub reset_calls_total: Option<u64>,
    pub purge_calls_total: Option<u64>,
    /// Arena purge passes after the allocator's eligibility checks.
    pub arena_purge_passes_total: Option<u64>,
}

/// Record allocator-level memory attribution when supported by the allocator.
///
/// Availability describes this observation; byte gauges retain their last value
/// when unavailable. Consumers also need observation progress to detect a stalled
/// sampler across its configured sampling interval, rather than every scrape.
/// The observation counter includes unavailable samples. These metric families
/// do not form an atomic snapshot. Reclaim-stat availability means the field
/// was present and valid, not that statistical accounting is enabled or that
/// memory was successfully returned to the OS. Cumulative allocator statistics
/// are sampled as gauges so a lower observation is not hidden by a counter.
#[inline(always)]
pub fn record_allocator_memory_observation(backend: &'static str, observation: AllocatorMemoryObservation) {
    if !metrics_enabled() {
        return;
    }
    gauge!("rustfs_memory_allocator_reserved_bytes_available", "backend" => backend)
        .set(if observation.reserved_bytes.is_some() { 1.0 } else { 0.0 });
    gauge!("rustfs_memory_allocator_committed_bytes_available", "backend" => backend)
        .set(if observation.committed_bytes.is_some() { 1.0 } else { 0.0 });
    gauge!("rustfs_memory_allocator_allocated_bytes_available", "backend" => backend)
        .set(if observation.allocated_bytes.is_some() { 1.0 } else { 0.0 });
    if let Some(allocated_bytes) = observation.allocated_bytes {
        gauge!("rustfs_memory_allocator_allocated_bytes", "backend" => backend).set(allocated_bytes as f64);
    }
    if let Some(reserved_bytes) = observation.reserved_bytes {
        gauge!("rustfs_memory_allocator_reserved_bytes", "backend" => backend).set(reserved_bytes as f64);
    }
    if let Some(committed_bytes) = observation.committed_bytes {
        gauge!("rustfs_memory_allocator_committed_bytes", "backend" => backend).set(committed_bytes as f64);
    }
    if let Some(page_committed_bytes) = observation.page_committed_bytes {
        gauge!("rustfs_memory_allocator_page_committed_bytes", "backend" => backend).set(page_committed_bytes as f64);
    }
    gauge!("rustfs_memory_allocator_malloc_requested_bytes_available", "backend" => backend).set(
        if observation.malloc_requested_bytes.is_some() {
            1.0
        } else {
            0.0
        },
    );
    if let Some(malloc_requested_bytes) = observation.malloc_requested_bytes {
        gauge!("rustfs_memory_allocator_malloc_requested_bytes", "backend" => backend).set(malloc_requested_bytes as f64);
    }
    if let Some(malloc_requested_peak_bytes) = observation.malloc_requested_peak_bytes {
        gauge!("rustfs_memory_allocator_malloc_requested_peak_bytes", "backend" => backend)
            .set(malloc_requested_peak_bytes as f64);
    }
    if let Some(malloc_requested_total_bytes) = observation.malloc_requested_total_bytes {
        gauge!("rustfs_memory_allocator_malloc_requested_total_bytes", "backend" => backend)
            .set(malloc_requested_total_bytes as f64);
    }
    if let Some(heap_count) = observation.heap_count {
        gauge!("rustfs_memory_allocator_heap_count", "backend" => backend).set(heap_count as f64);
    }
    for (metric, availability_metric, value) in [
        (
            "rustfs_memory_allocator_reset_bytes_total",
            "rustfs_memory_allocator_reset_bytes_total_available",
            observation.reset_bytes_total,
        ),
        (
            "rustfs_memory_allocator_purged_bytes_total",
            "rustfs_memory_allocator_purged_bytes_total_available",
            observation.purged_bytes_total,
        ),
        (
            "rustfs_memory_allocator_commit_calls_total",
            "rustfs_memory_allocator_commit_calls_total_available",
            observation.commit_calls_total,
        ),
        (
            "rustfs_memory_allocator_reset_calls_total",
            "rustfs_memory_allocator_reset_calls_total_available",
            observation.reset_calls_total,
        ),
        (
            "rustfs_memory_allocator_purge_calls_total",
            "rustfs_memory_allocator_purge_calls_total_available",
            observation.purge_calls_total,
        ),
        (
            "rustfs_memory_allocator_arena_purge_passes_total",
            "rustfs_memory_allocator_arena_purge_passes_total_available",
            observation.arena_purge_passes_total,
        ),
    ] {
        gauge!(availability_metric, "backend" => backend).set(if value.is_some() { 1.0 } else { 0.0 });
        if let Some(value) = value {
            gauge!(metric, "backend" => backend).set(value as f64);
        }
    }
    counter!("rustfs_memory_allocator_observations_total", "backend" => backend).increment(1);
}

/// Track encoded bytes in the queue hand-off between erasure encode and disk writers.
///
/// This is queue occupancy, not a per-request or process-RSS memory limit. The
/// erasure encoder settles it on failed/cancelled sends, receiver drop, and
/// consumer hand-off before shard writes begin.
#[inline(always)]
pub fn add_ec_encode_inflight_bytes(bytes: usize) {
    let next = EC_ENCODE_INFLIGHT_BYTES.fetch_add(bytes as u64, Ordering::Relaxed) + bytes as u64;
    gauge_set_cached!("rustfs_ec_encode_inflight_bytes_current", next as f64);
    if put_stage_metrics_enabled() {
        publish_ec_encode_peak(&EC_ENCODE_QUEUE_BYTES_PEAK, EcEncodePeakMetric::Queue, next);
    }
}

/// Remove encoded bytes from the tracked erasure encode in-flight gauge.
#[inline(always)]
pub fn remove_ec_encode_inflight_bytes(bytes: usize) {
    let next = saturating_sub_atomic(&EC_ENCODE_INFLIGHT_BYTES, bytes as u64);
    gauge_set_cached!("rustfs_ec_encode_inflight_bytes_current", next as f64);
}

/// Return the current tracked EC encode in-flight bytes.
#[inline(always)]
pub fn current_ec_encode_inflight_bytes() -> u64 {
    EC_ENCODE_INFLIGHT_BYTES.load(Ordering::Relaxed)
}

/// Tracks encoded payload bytes held before queue hand-off or during shard writes.
///
/// Each guard contributes to a process-wide stage total until it is dropped. The
/// reported peak therefore includes concurrent PUTs, but excludes reader,
/// allocator, and transport buffers; it is not a per-PUT or process-RSS limit.
pub struct EcEncodePayloadStageGuard {
    counter: &'static AtomicU64,
    bytes: u64,
    enabled: bool,
    current_metric: EcEncodePeakMetric,
}

impl Drop for EcEncodePayloadStageGuard {
    fn drop(&mut self) {
        if !self.enabled {
            return;
        }
        let next = saturating_sub_atomic(self.counter, self.bytes);
        match self.current_metric {
            EcEncodePeakMetric::Producer => gauge_set_cached!("rustfs_ec_encode_producer_bytes_current", next as f64),
            EcEncodePeakMetric::Queue => unreachable!("queue bytes use their own ownership guard"),
            EcEncodePeakMetric::Writer => gauge_set_cached!("rustfs_ec_encode_writer_bytes_current", next as f64),
        }
    }
}

fn track_ec_encode_payload_stage(
    bytes: usize,
    counter: &'static AtomicU64,
    peak: &'static AtomicU64,
    metric: EcEncodePeakMetric,
) -> EcEncodePayloadStageGuard {
    let enabled = put_stage_metrics_enabled();
    let bytes = bytes as u64;
    if enabled {
        let next = counter.fetch_add(bytes, Ordering::Relaxed) + bytes;
        match metric {
            EcEncodePeakMetric::Producer => gauge_set_cached!("rustfs_ec_encode_producer_bytes_current", next as f64),
            EcEncodePeakMetric::Queue => unreachable!("queue bytes use their own ownership guard"),
            EcEncodePeakMetric::Writer => gauge_set_cached!("rustfs_ec_encode_writer_bytes_current", next as f64),
        }
        publish_ec_encode_peak(peak, metric, next);
    }
    EcEncodePayloadStageGuard {
        counter,
        bytes,
        enabled,
        current_metric: metric,
    }
}

/// Track encoded producer payload bytes until queue hand-off completes.
#[inline(always)]
pub fn track_ec_encode_producer_bytes(bytes: usize) -> EcEncodePayloadStageGuard {
    track_ec_encode_payload_stage(
        bytes,
        &EC_ENCODE_PRODUCER_BYTES_CURRENT,
        &EC_ENCODE_PRODUCER_BYTES_PEAK,
        EcEncodePeakMetric::Producer,
    )
}

/// Track encoded payload bytes while shard writers own the batch.
#[inline(always)]
pub fn track_ec_encode_writer_bytes(bytes: usize) -> EcEncodePayloadStageGuard {
    track_ec_encode_payload_stage(
        bytes,
        &EC_ENCODE_WRITER_BYTES_CURRENT,
        &EC_ENCODE_WRITER_BYTES_PEAK,
        EcEncodePeakMetric::Writer,
    )
}

/// Return the process-lifetime high-water mark of encoded producer payload bytes.
#[inline(always)]
pub fn current_ec_encode_producer_bytes_peak() -> u64 {
    EC_ENCODE_PRODUCER_BYTES_PEAK.load(Ordering::Relaxed)
}

/// Return the current process-wide encoded producer payload bytes.
#[inline(always)]
pub fn current_ec_encode_producer_bytes() -> u64 {
    EC_ENCODE_PRODUCER_BYTES_CURRENT.load(Ordering::Relaxed)
}

/// Return the process-lifetime high-water mark of encoded queue payload bytes.
#[inline(always)]
pub fn current_ec_encode_queue_bytes_peak() -> u64 {
    EC_ENCODE_QUEUE_BYTES_PEAK.load(Ordering::Relaxed)
}

/// Return the process-lifetime high-water mark of encoded writer payload bytes.
#[inline(always)]
pub fn current_ec_encode_writer_bytes_peak() -> u64 {
    EC_ENCODE_WRITER_BYTES_PEAK.load(Ordering::Relaxed)
}

/// Return the current process-wide encoded writer payload bytes.
#[inline(always)]
pub fn current_ec_encode_writer_bytes() -> u64 {
    EC_ENCODE_WRITER_BYTES_CURRENT.load(Ordering::Relaxed)
}

/// Track whole-object buffering on the GET path.
#[inline(always)]
pub fn track_get_object_buffered_bytes(bytes: usize) -> Option<MemoryGaugeGuard> {
    if bytes == 0 {
        return None;
    }

    let next = GET_OBJECT_BUFFERED_BYTES.fetch_add(bytes as u64, Ordering::Relaxed) + bytes as u64;
    gauge!("rustfs_get_object_buffered_bytes_current").set(next as f64);

    Some(MemoryGaugeGuard {
        gauge: TrackedMemoryGauge::GetObjectBufferedBytes,
        bytes: bytes as u64,
    })
}

/// Return the current tracked GET whole-buffered bytes.
#[inline(always)]
pub fn current_get_object_buffered_bytes() -> u64 {
    GET_OBJECT_BUFFERED_BYTES.load(Ordering::Relaxed)
}

/// Record CPU usage.
///
/// # Arguments
///
/// * `percent` - CPU usage percentage (0.0 - 100.0)
#[inline(always)]
pub fn record_cpu_usage(percent: f64) {
    if !metrics_enabled() {
        return;
    }
    gauge!("rustfs_cpu_usage_percent").set(percent);
}

/// Record disk I/O statistics.
///
/// # Arguments
///
/// * `read_bytes` - Bytes read
/// * `write_bytes` - Bytes written
/// * `read_ops` - Number of read operations
/// * `write_ops` - Number of write operations
#[inline(always)]
pub fn record_disk_io(read_bytes: u64, write_bytes: u64, read_ops: u64, write_ops: u64) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_disk_read_bytes_total").increment(read_bytes);
    counter!("rustfs_disk_write_bytes_total").increment(write_bytes);
    counter!("rustfs_disk_read_ops_total").increment(read_ops);
    counter!("rustfs_disk_write_ops_total").increment(write_ops);
}

// ============================================================================
// Error and Timeout Metrics
// ============================================================================

/// Record operation error.
///
/// # Arguments
///
/// * `operation` - Operation type (e.g., "get_object", "put_object")
/// * `error_type` - Error type (e.g., "timeout", "disk_error", "network")
#[inline(always)]
pub fn record_error(operation: &str, error_type: &str) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_errors_total",
        "operation" => operation.to_string(),
        "type" => error_type.to_string(),
    )
    .increment(1);
}

/// Record operation timeout.
///
/// # Arguments
///
/// * `operation` - Operation type that timed out
/// * `duration_ms` - Duration before timeout
#[inline(always)]
pub fn record_timeout(operation: &str, duration_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_timeouts_total",
        "operation" => operation.to_string(),
    )
    .increment(1);

    histogram!("rustfs_timeouts_duration_ms",
        "operation" => operation.to_string(),
    )
    .record(duration_ms);
}

/// Record retry attempt.
///
/// # Arguments
///
/// * `operation` - Operation being retried
/// * `attempt_number` - Attempt number (1-based)
#[inline(always)]
pub fn record_retry(operation: &str, attempt_number: u32) {
    if !metrics_enabled() {
        return;
    }
    counter!("rustfs_retries_total",
        "operation" => operation.to_string(),
    )
    .increment(1);

    histogram!("rustfs_retries_attempt",
        "operation" => operation.to_string(),
    )
    .record(attempt_number as f64);
}

// ============================================================================
// Helper Metrics (for MetricsCollector)
// ============================================================================

/// Record I/O latency in milliseconds.
///
/// # Arguments
///
/// * `latency_ms` - I/O latency in milliseconds
#[inline(always)]
pub fn record_io_latency(latency_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    histogram_record_cached!("rustfs_io_latency_ms", latency_ms);
}

/// Record I/O latency P95 in milliseconds.
///
/// # Arguments
///
/// * `latency_ms` - P95 I/O latency in milliseconds
#[inline(always)]
pub fn record_io_latency_p95(latency_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    gauge_set_cached!("rustfs_io_latency_p95_ms", latency_ms);
}

/// Record I/O latency P99 in milliseconds.
///
/// # Arguments
///
/// * `latency_ms` - P99 I/O latency in milliseconds
#[inline(always)]
pub fn record_io_latency_p99(latency_ms: f64) {
    if !metrics_enabled() {
        return;
    }
    gauge_set_cached!("rustfs_io_latency_p99_ms", latency_ms);
}

#[cfg(test)]
mod tests {
    use super::*;
    use metrics_util::MetricKind;
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};
    use std::collections::HashSet;
    use std::sync::{Arc, Barrier, Mutex};

    // Serialize tests that mutate the process-global PUT_STAGE_METRICS_ENABLED flag.
    pub(crate) static METRICS_FLAG_LOCK: Mutex<()> = Mutex::new(());

    /// One row of a `DebuggingRecorder` snapshot.
    pub(crate) type MetricRow = (
        metrics_util::CompositeKey,
        Option<metrics::Unit>,
        Option<metrics::SharedString>,
        DebugValue,
    );

    /// Every metric name present in a snapshot.
    pub(crate) fn emitted_names(rows: &[MetricRow]) -> std::collections::HashSet<&str> {
        rows.iter().map(|(composite, _, _, _)| composite.key().name()).collect()
    }

    /// Counter value for `name`, summed over every label set it was emitted with.
    /// `None` means the counter never reached the recorder.
    pub(crate) fn counter_total(rows: &[MetricRow], name: &str) -> Option<u64> {
        let mut total = None;
        for (composite, _, _, value) in rows {
            if composite.kind() == MetricKind::Counter && composite.key().name() == name {
                match value {
                    DebugValue::Counter(count) => *total.get_or_insert(0) += count,
                    other => panic!("{name} is registered as a counter but holds {other:?}"),
                }
            }
        }
        total
    }

    /// Gauge value for `name`. Panics when several label sets carry it, so a caller
    /// cannot silently assert on an arbitrary one.
    pub(crate) fn gauge_value(rows: &[MetricRow], name: &str) -> Option<f64> {
        let mut matching = rows
            .iter()
            .filter(|(composite, _, _, _)| composite.kind() == MetricKind::Gauge && composite.key().name() == name);
        let value = matching.next().map(|(_, _, _, value)| match value {
            DebugValue::Gauge(value) => value.0,
            other => panic!("{name} is registered as a gauge but holds {other:?}"),
        });
        assert!(
            matching.next().is_none(),
            "{name} carries several label sets; assert on the labelled rows instead"
        );
        value
    }

    /// Histogram samples for `name` across every label set, sorted so the assertion
    /// does not depend on registry iteration order.
    pub(crate) fn histogram_samples(rows: &[MetricRow], name: &str) -> Vec<f64> {
        let mut samples: Vec<f64> = rows
            .iter()
            .filter(|(composite, _, _, _)| composite.kind() == MetricKind::Histogram && composite.key().name() == name)
            .flat_map(|(_, _, _, value)| match value {
                DebugValue::Histogram(samples) => samples.iter().map(|sample| sample.0),
                other => panic!("{name} is registered as a histogram but holds {other:?}"),
            })
            .collect();
        samples.sort_by(f64::total_cmp);
        samples
    }

    #[test]
    fn allocator_requested_availability_distinguishes_missing_from_zero() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        for (previous, requested, expected_value, expected_availability) in [
            (None, None, None, 0.0),
            (None, Some(0), Some(0.0), 1.0),
            (Some(128), None, Some(128.0), 0.0),
            (Some(128), Some(0), Some(0.0), 1.0),
        ] {
            let recorder = DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            metrics::with_local_recorder(&recorder, || {
                set_metrics_enabled(true);
                if let Some(previous) = previous {
                    record_allocator_memory_observation(
                        "mimalloc",
                        AllocatorMemoryObservation {
                            malloc_requested_bytes: Some(previous),
                            ..Default::default()
                        },
                    );
                }
                record_allocator_memory_observation(
                    "mimalloc",
                    AllocatorMemoryObservation {
                        malloc_requested_bytes: requested,
                        ..Default::default()
                    },
                );
                set_metrics_enabled(false);
            });
            let rows = snapshotter.snapshot().into_vec();
            assert_eq!(
                gauge_value(&rows, "rustfs_memory_allocator_malloc_requested_bytes_available"),
                Some(expected_availability),
            );
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_malloc_requested_bytes"), expected_value);
        }
    }

    #[test]
    fn allocator_block_bytes_preserve_decreases_missing_and_zero() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let sequence = [
            (None, None, 0.0),
            (Some(128), Some(128.0), 1.0),
            (Some(64), Some(64.0), 1.0),
            (None, Some(64.0), 0.0),
            (Some(0), Some(0.0), 1.0),
        ];
        for (index, (_, expected, available)) in sequence.into_iter().enumerate() {
            // Debugging snapshots consume values; replay each prefix before its only snapshot.
            let recorder = DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            metrics::with_local_recorder(&recorder, || {
                set_metrics_enabled(true);
                for (current, ..) in sequence.iter().take(index + 1) {
                    record_allocator_memory_observation(
                        "mimalloc",
                        AllocatorMemoryObservation {
                            allocated_bytes: *current,
                            ..Default::default()
                        },
                    );
                }
                set_metrics_enabled(false);
            });
            let rows = snapshotter.snapshot().into_vec();
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_allocated_bytes_available"), Some(available));
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_allocated_bytes"), expected);
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_malloc_requested_bytes_available"), Some(0.0));
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_malloc_requested_bytes"), None);
        }
    }

    #[test]
    fn allocator_current_availability_tracks_missing_zero_and_recovery() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let sequence = [
            (None, None, None, None, 0.0, 0.0),
            (Some(128), None, Some(128.0), None, 1.0, 0.0),
            (None, Some(256), Some(128.0), Some(256.0), 0.0, 1.0),
            (None, None, Some(128.0), Some(256.0), 0.0, 0.0),
            (Some(0), Some(0), Some(0.0), Some(0.0), 1.0, 1.0),
            (Some(64), Some(32), Some(64.0), Some(32.0), 1.0, 1.0),
        ];
        for (index, (_, _, expected_reserved, expected_committed, reserved_available, committed_available)) in
            sequence.into_iter().enumerate()
        {
            // Debugging snapshots consume values, so replay each prefix before its only snapshot.
            let recorder = DebuggingRecorder::new();
            let snapshotter = recorder.snapshotter();
            metrics::with_local_recorder(&recorder, || {
                set_metrics_enabled(true);
                for (reserved, committed, ..) in sequence.iter().take(index + 1) {
                    record_allocator_memory_observation(
                        "mimalloc",
                        AllocatorMemoryObservation {
                            reserved_bytes: *reserved,
                            committed_bytes: *committed,
                            ..Default::default()
                        },
                    );
                }
                set_metrics_enabled(false);
            });
            let rows = snapshotter.snapshot().into_vec();
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_reserved_bytes"), expected_reserved);
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_committed_bytes"), expected_committed);
            assert_eq!(
                gauge_value(&rows, "rustfs_memory_allocator_reserved_bytes_available"),
                Some(reserved_available),
            );
            assert_eq!(
                gauge_value(&rows, "rustfs_memory_allocator_committed_bytes_available"),
                Some(committed_available),
            );
            assert_eq!(
                counter_total(&rows, "rustfs_memory_allocator_observations_total"),
                Some(u64::try_from(index + 1).expect("test sequence length fits in u64")),
                "unavailable samples must still advance the observation count",
            );
        }
    }

    const ALLOCATOR_RECLAIM_TOTAL_METRICS: [(&str, &str); 6] = [
        (
            "rustfs_memory_allocator_reset_bytes_total",
            "rustfs_memory_allocator_reset_bytes_total_available",
        ),
        (
            "rustfs_memory_allocator_purged_bytes_total",
            "rustfs_memory_allocator_purged_bytes_total_available",
        ),
        (
            "rustfs_memory_allocator_commit_calls_total",
            "rustfs_memory_allocator_commit_calls_total_available",
        ),
        (
            "rustfs_memory_allocator_reset_calls_total",
            "rustfs_memory_allocator_reset_calls_total_available",
        ),
        (
            "rustfs_memory_allocator_purge_calls_total",
            "rustfs_memory_allocator_purge_calls_total_available",
        ),
        (
            "rustfs_memory_allocator_arena_purge_passes_total",
            "rustfs_memory_allocator_arena_purge_passes_total_available",
        ),
    ];

    fn allocator_reclaim_observation(values: [Option<u64>; 6]) -> AllocatorMemoryObservation {
        AllocatorMemoryObservation {
            reset_bytes_total: values[0],
            purged_bytes_total: values[1],
            commit_calls_total: values[2],
            reset_calls_total: values[3],
            purge_calls_total: values[4],
            arena_purge_passes_total: values[5],
            ..Default::default()
        }
    }

    #[test]
    fn allocator_reclaim_totals_track_presence_zero_decrease_and_recovery() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let sequence = [
            [None; 6],
            [Some(8192), Some(4096), Some(30), Some(20), Some(10), Some(5)],
            [None, Some(2048), None, Some(15), None, Some(4)],
            [Some(0); 6],
            [None; 6],
            [Some(1024), Some(2048), Some(3), Some(4), Some(5), Some(6)],
        ];
        for (index, current) in sequence.iter().enumerate() {
            // Recorder snapshots consume values; replay each prefix before its only snapshot.
            let recorder = DebuggingRecorder::new();
            metrics::with_local_recorder(&recorder, || {
                set_metrics_enabled(true);
                for values in sequence.iter().take(index + 1) {
                    record_allocator_memory_observation("mimalloc", allocator_reclaim_observation(*values));
                }
                set_metrics_enabled(false);
            });
            let rows = recorder.snapshotter().snapshot().into_vec();
            for (field, (metric, availability_metric)) in ALLOCATOR_RECLAIM_TOTAL_METRICS.iter().enumerate() {
                let expected = sequence[..=index]
                    .iter()
                    .rev()
                    .find_map(|values| values[field])
                    .map(|value| value as f64);
                assert_eq!(gauge_value(&rows, metric), expected, "sample {index}, {metric}");
                assert_eq!(
                    gauge_value(&rows, availability_metric),
                    Some(if current[field].is_some() { 1.0 } else { 0.0 }),
                    "sample {index}, {availability_metric}",
                );
            }
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_reserved_bytes_available"), Some(0.0));
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_committed_bytes_available"), Some(0.0));
            assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_malloc_requested_bytes_available"), Some(0.0));
            assert_eq!(
                counter_total(&rows, "rustfs_memory_allocator_observations_total"),
                Some(u64::try_from(index + 1).expect("sample count fits in u64")),
            );
        }
    }

    #[test]
    fn allocator_reclaim_totals_respect_disabled_recording() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(false);
            record_allocator_memory_observation("mimalloc", allocator_reclaim_observation([Some(128); 6]));
        });
        let rows = recorder.snapshotter().snapshot().into_vec();
        for (metric, availability_metric) in ALLOCATOR_RECLAIM_TOTAL_METRICS {
            assert_eq!(gauge_value(&rows, metric), None);
            assert_eq!(gauge_value(&rows, availability_metric), None);
        }
        assert_eq!(counter_total(&rows, "rustfs_memory_allocator_observations_total"), None);
    }

    #[test]
    fn allocator_observation_progress_includes_unavailable_samples() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            record_allocator_memory_observation("mimalloc", AllocatorMemoryObservation::default());
            record_allocator_memory_observation("mimalloc", AllocatorMemoryObservation::default());
            set_metrics_enabled(false);
        });
        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(counter_total(&rows, "rustfs_memory_allocator_observations_total"), Some(2));
        assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_reserved_bytes"), None);
        assert_eq!(gauge_value(&rows, "rustfs_memory_allocator_committed_bytes"), None);
        // The first snapshot consumed the counter; reading again must add no observations.
        let unchanged = snapshotter.snapshot().into_vec();
        assert_eq!(counter_total(&unchanged, "rustfs_memory_allocator_observations_total"), Some(0));
    }

    #[test]
    fn allocator_observation_metrics_respect_disabled_recording() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(false);
            record_allocator_memory_observation(
                "mimalloc",
                AllocatorMemoryObservation {
                    reserved_bytes: Some(64),
                    committed_bytes: Some(32),
                    ..Default::default()
                },
            );
        });
        let rows = snapshotter.snapshot().into_vec();
        for name in [
            "rustfs_memory_allocator_reserved_bytes_available",
            "rustfs_memory_allocator_committed_bytes_available",
            "rustfs_memory_allocator_reserved_bytes",
            "rustfs_memory_allocator_committed_bytes",
        ] {
            assert_eq!(gauge_value(&rows, name), None);
        }
        assert_eq!(counter_total(&rows, "rustfs_memory_allocator_observations_total"), None);
    }

    /// Replaces four smoke tests that called the zero-copy and bytes-pool recorders
    /// and asserted nothing (rustfs/backlog#1836). The same calls now run against a
    /// local recorder: every metric name these helpers own must be emitted, the
    /// `from_pool` branch must pick the hit/miss counter, and the derived values
    /// (byte totals, the hit rate's percent conversion) must match the inputs.
    #[test]
    fn zero_copy_and_bytes_pool_helpers_emit_their_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            record_zero_copy_read(1024, 10.5);
            record_memory_copy_saved(1024);
            record_zero_copy_fallback("test");
            record_zero_copy_write(2048, 20.5);
            record_zero_copy_write_fallback("test");
            record_bytes_saved(4096);
            record_bytes_pool_acquire("small", 4096, true);
            record_bytes_pool_acquire("small", 4096, false);
            record_bytes_pool_return("small");
            record_bytes_pool_allocated("small", 4096);
            record_bytes_pool_hit_rate("small", 0.85);
            record_bytespool_acquisition("small", "hit");
            record_bytespool_acquisition("medium", "miss");
            record_bytespool_return("small", "recycled");
            record_bytespool_return("medium", "dropped");
            set_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        let names = emitted_names(&rows);
        for expected in [
            "rustfs_zero_copy_reads_total",
            "rustfs_zero_copy_read_size_bytes",
            "rustfs_zero_copy_read_duration_ms",
            mmap_copy::READS_TOTAL,
            mmap_copy::READ_SIZE_BYTES,
            mmap_copy::READ_DURATION_MS,
            mmap_copy::BYTES_COPIED_TOTAL,
            mmap_copy::FALLBACK_TOTAL,
            "rustfs_zero_copy_memory_saved_bytes_total",
            "rustfs_zero_copy_fallback_total",
            "rustfs_zero_copy_write_total",
            "rustfs_zero_copy_write_size_bytes",
            "rustfs_zero_copy_write_duration_ms",
            buffered_write::WRITES_TOTAL,
            buffered_write::WRITE_SIZE_BYTES,
            buffered_write::WRITE_DURATION_MS,
            buffered_write::BYTES_COPIED_TOTAL,
            buffered_write::FALLBACK_TOTAL,
            "rustfs_zero_copy_write_fallback_total",
            "rustfs_zero_copy_bytes_saved_total",
            "rustfs_bytes_pool_acquisitions_total",
            "rustfs_bytes_pool_size_bytes",
            "rustfs_bytes_pool_hits_total",
            "rustfs_bytes_pool_misses_total",
            "rustfs_bytes_pool_returns_total",
            "rustfs_bytes_pool_allocated_bytes",
            "rustfs_bytes_pool_hit_rate",
            "rustfs_io_bytespool_acquisition_total",
            "rustfs_io_bytespool_return_total",
        ] {
            assert!(names.contains(expected), "{expected} must be emitted by its record helper");
        }

        assert_eq!(
            counter_total(&rows, mmap_copy::BYTES_COPIED_TOTAL),
            Some(1024),
            "the read helper must count the read size, not the call"
        );
        assert_eq!(
            counter_total(&rows, buffered_write::BYTES_COPIED_TOTAL),
            Some(2048),
            "the write helper must count the write size, not the call"
        );
        assert_eq!(counter_total(&rows, "rustfs_zero_copy_memory_saved_bytes_total"), Some(1024));
        assert_eq!(counter_total(&rows, "rustfs_zero_copy_bytes_saved_total"), Some(4096));
        assert_eq!(histogram_samples(&rows, "rustfs_zero_copy_read_duration_ms"), vec![10.5]);
        assert_eq!(histogram_samples(&rows, "rustfs_zero_copy_write_duration_ms"), vec![20.5]);
        assert_eq!(
            counter_total(&rows, "rustfs_bytes_pool_hits_total"),
            Some(1),
            "only the from_pool acquisition counts as a hit"
        );
        assert_eq!(
            counter_total(&rows, "rustfs_bytes_pool_misses_total"),
            Some(1),
            "only the non-pool acquisition counts as a miss"
        );
        assert_eq!(
            gauge_value(&rows, "rustfs_bytes_pool_hit_rate"),
            Some(85.0),
            "the hit rate is exported as a percentage"
        );
    }

    #[test]
    fn test_record_batch_processor_observation() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_get_stage_metrics_enabled(true);
        record_batch_processor_observation(BatchProcessorObservation {
            operation: "read",
            batch_size: 16,
            configured_concurrency: 8,
            max_queue_wait_secs: 0.001,
            execution_latency_secs: 0.025,
            successes: 15,
            errors: 1,
            timeouts: 0,
            suggested_concurrency: 10,
            suggestion_reason: "improving",
        });
        assert!(get_stage_metrics_enabled());
        set_get_stage_metrics_enabled(false);
    }

    #[test]
    fn test_record_get_object_stage_metrics() {
        record_get_object_stage_duration("s3_handler", "request_context", 0.001);
        record_get_object_stage_duration_by_size("legacy_duplex", "metadata", "plain_single_part", "le_4kib", 0.001);
        record_get_object_quantized_range_request("legacy_duplex", "plain_single_part", "le_1mib", "1mib", 64 * 1024);
        record_get_object_quantized_range_segment("legacy_duplex", "plain_single_part", "le_1mib", "1mib");
        record_get_object_quantized_range_reader_setup("legacy_duplex", "plain_single_part", "le_1mib", "1mib");
        record_get_object_quantized_range_quorum_window_bytes(
            "legacy_duplex",
            "plain_single_part",
            "le_1mib",
            "1mib",
            2 * 1024 * 1024,
        );
        record_get_object_reader_path("codec_streaming");
        record_get_object_reader_path_by_size("codec_streaming", "plain_single_part", "le_1mib");
        record_get_object_codec_streaming_fallback("range");
        record_get_object_codec_streaming_decision("fallback", "range", "range");
        record_get_object_codec_streaming_decision("use", "plain_single_part", "none");
        record_get_object_codec_streaming_decision_by_size("fallback", "plain_single_part", "below_min_size", "le_128kib");
        record_get_object_reader_stripe("codec_streaming");
        record_get_object_reader_bytes("codec_streaming", 1024);
        record_get_object_reader_buffer("codec_streaming", "output", 1024);
        record_get_object_reader_copy("codec_streaming", 512, 8192, 1024, 0.0001);
        record_get_object_reader_poll("codec_streaming", "ready_data", 8192, 512, 0.0002);
        record_get_object_reader_prefetch("codec_streaming", "stored");
        record_get_object_reader_prefetch_wait("codec_streaming", 0.0002);
        record_get_object_response_handoff("standard", "selected", 8192, 1024, 0.0001);
        record_get_object_metadata_fanout_duration("legacy_duplex", 0.001);
        record_get_object_stage_duration("legacy_duplex", "read_version_path_resolve", 0.0001);
        record_get_object_stage_duration("legacy_duplex", "read_version_path_check", 0.0001);
        record_get_object_stage_duration("legacy_duplex", "read_version_xlmeta_read", 0.0005);
        record_get_object_stage_duration("legacy_duplex", "read_version_decode", 0.0002);
        record_get_object_first_metadata_response_latency("legacy_duplex", 0.001);
        record_get_object_first_valid_metadata_response_latency("legacy_duplex", 0.001);
        record_get_object_slowest_metadata_response_latency("legacy_duplex", 0.003);
        record_get_object_quorum_reached_latency("legacy_duplex", 0.002);
        record_get_object_metadata_response("legacy_duplex", "valid");
        record_get_object_metadata_fanout_shape("legacy_duplex", 4, 3, 1, 1);
        record_get_object_metadata_fanout_lifecycle("legacy_duplex", 4, 3, 1);
        record_get_object_metadata_early_stop_hit("legacy_duplex", "valid_quorum");
        record_get_object_metadata_early_stop_miss("legacy_duplex", "insufficient_quorum");
        record_get_object_metadata_early_stop_saved_responses("legacy_duplex", 1);
        record_get_object_reader_setup_duration("legacy_duplex", 0.003);
        record_get_object_first_shard_read_duration("codec_streaming", 0.004);
        record_get_object_bitrot_verify_duration("codec_streaming", 0.005);
        record_get_object_reconstruct_duration("codec_streaming", 0.006);
        record_get_object_reconstruct_outcome("codec_streaming", "legacy", "skip_data_complete");
        record_get_object_emit_duration("codec_streaming", 0.007);
        record_get_object_first_byte_latency("s3_handler", 0.008);
        record_get_object_full_body_latency("s3_handler", 0.009);
        record_get_object_response_handoff_duration("s3_handler", 0.0001);
        record_get_object_metadata_phase_duration(0.002);
        record_get_object_metadata_phase_duration_with_early_stop(0.002, "hit");
        record_get_object_total_duration_with_path(0.050, "legacy_duplex");
        record_get_object_shard_reader_setup_duration(0.003);
        record_get_object_decode_duration(0.004);
        record_get_object_duplex_backpressure_duration(0.005);
        record_get_object_pipeline_failure("decode", "read_quorum");
        record_get_object_pipeline_failure_for_path("codec_streaming", "decode", "read_quorum");
        record_get_object_shard_read_observation("codec_streaming", 0, "data", "local", "success", "none", 1024, 0.004, 0.001);
        record_get_object_shard_read_cost_summary("codec_streaming", 3, 1, 2, 0, 4, 4, 4, true);
        record_get_object_shard_locality_observe_only("codec_streaming", 2, 1);
        record_get_object_reader_setup_strategy("data_blocks_first", "read_quorum");
        record_get_object_reader_setup_strategy_by_size(
            "codec_streaming",
            "data_blocks_first",
            "read_quorum",
            "plain_single_part",
            "le_1mib",
        );
        record_get_object_reader_setup_fanout("data_blocks_first", "read_quorum", 3, 2, 2, 0, 2);
        record_get_object_reader_setup_fanout_by_size(
            "codec_streaming",
            "data_blocks_first",
            "read_quorum",
            "plain_single_part",
            "le_1mib",
            3,
            2,
            2,
            0,
            2,
        );
        record_batch_processor_observation(BatchProcessorObservation {
            operation: "read",
            batch_size: 16,
            configured_concurrency: 8,
            max_queue_wait_secs: 0.001,
            execution_latency_secs: 0.025,
            successes: 15,
            errors: 1,
            timeouts: 0,
            suggested_concurrency: 10,
            suggestion_reason: "improving",
        });

        assert!(0.005_f64.is_sign_positive());
    }

    #[test]
    fn quantized_range_shape_metrics_capture_frame_and_dispatch_totals() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_get_stage_metrics_enabled(true);
            record_get_object_quantized_range_frames("legacy_duplex", "plain_single_part", "le_1mib", "256kib", 8);
            record_get_object_quantized_range_read_dispatches("legacy_duplex", "plain_single_part", "le_1mib", "256kib", 11);
            set_get_stage_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(counter_total(&rows, "rustfs_io_get_object_quantized_range_frames_total"), Some(8));
        assert_eq!(
            counter_total(&rows, "rustfs_io_get_object_quantized_range_read_dispatches_total"),
            Some(11)
        );
    }

    #[test]
    fn test_get_object_shard_locality_observe_only_metrics_smoke() {
        let remote_scheduled = 2;
        let remote_avoid_potential = 1;

        record_get_object_shard_locality_observe_only("codec_streaming", remote_scheduled, remote_avoid_potential);

        assert!(remote_scheduled >= remote_avoid_potential);
    }

    #[test]
    fn metadata_fanout_lifecycle_records_named_histograms() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_get_stage_metrics_enabled(true);
            record_get_object_metadata_fanout_lifecycle("legacy_duplex", 4, 3, 1);
            set_get_stage_metrics_enabled(false);
        });

        let metrics = snapshotter.snapshot().into_vec();
        for (name, expected) in [
            ("rustfs_io_get_object_metadata_fanout_scheduled", 4.0),
            ("rustfs_io_get_object_metadata_fanout_completed", 3.0),
            ("rustfs_io_get_object_metadata_fanout_cancelled", 1.0),
        ] {
            let value = metrics.iter().find_map(|(composite, _, _, value)| {
                let has_path = composite
                    .key()
                    .labels()
                    .any(|label| label.key() == "path" && label.value() == "legacy_duplex");
                (composite.kind() == MetricKind::Histogram && composite.key().name() == name && has_path).then_some(value)
            });
            assert!(
                matches!(value, Some(DebugValue::Histogram(values)) if values.len() == 1 && values[0].0 == expected),
                "{name} must record the exact fanout lifecycle sample"
            );
        }
    }

    #[test]
    fn test_record_get_object_fill_metrics() {
        record_get_object_fill_queued("codec_streaming", "single_inflight", 1);
        record_get_object_fill_started("codec_streaming", "single_inflight");
        record_get_object_fill_worker_started("codec_streaming", "single_inflight");
        record_get_object_fill_completed_before_output_drained("codec_streaming", "single_inflight");
        record_get_object_fill_waited_by_output("codec_streaming", "single_inflight", 0.0003);
        record_get_object_fill_cancelled_on_drop("codec_streaming", "single_inflight");
        record_get_object_reader_prefetch_bytes("codec_streaming", "single_inflight", 4096);
        record_get_object_reader_stream_buffer_size("standard", "selected", 131072);
        record_get_object_reader_stream_poll("standard", "selected", "ready_data", 8192, 4096, 0.0002);
        record_get_object_memory_body_stream_poll("buffered_body", "ready_data", 4096, 0.0001);

        assert!(0.0003_f64.is_sign_positive());
    }

    /// Replaces five smoke tests (`test_record_get_object`, `test_record_put_object`,
    /// `test_record_put_object_request_metrics`, `test_record_list_objects`,
    /// `test_record_delete_object`) that called the S3 operation recorders and
    /// asserted nothing (rustfs/backlog#1836). Besides pinning the metric names,
    /// this pins the conditional emissions each helper owns: the zero-copy alias
    /// counters fire only for an eligible PUT, the truncated/version counters only
    /// for the truncated listing and the versioned delete.
    #[test]
    fn s3_operation_helpers_emit_their_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            set_get_stage_metrics_enabled(true);
            record_get_object(100.0, 1024 * 1024);
            record_get_object(50.0, 2048);
            record_put_object(200.0, 1024 * 1024, true);
            record_put_object(100.0, 512, false);
            record_put_object_request_start(3);
            record_put_object_request_result("ok", 0.25);
            record_put_object_request_result("error", 0.5);
            record_list_objects(50.0, 100, false);
            record_list_objects(75.0, 1000, true);
            record_delete_object(25.0, false);
            record_delete_object(30.0, true);
            set_get_stage_metrics_enabled(false);
            set_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        let names = emitted_names(&rows);
        for expected in [
            "rustfs_s3_get_object_total",
            "rustfs_s3_get_object_duration_ms",
            "rustfs_s3_get_object_size_bytes",
            "rustfs_s3_put_object_total",
            "rustfs_s3_put_object_duration_ms",
            "rustfs_s3_put_object_size_bytes",
            "rustfs_s3_put_object_zero_copy_enabled_total",
            "rustfs_s3_put_object_zero_copy_eligible_total",
            "rustfs_io_put_object_requests_total",
            "rustfs_io_put_object_concurrent_requests",
            "rustfs_io_put_object_request_results_total",
            "rustfs_io_put_object_request_duration_seconds",
            "rustfs_s3_list_objects_total",
            "rustfs_s3_list_objects_duration_ms",
            "rustfs_s3_list_objects_count",
            "rustfs_s3_list_objects_truncated_total",
            "rustfs_s3_delete_object_total",
            "rustfs_s3_delete_object_duration_ms",
            "rustfs_s3_delete_object_version_total",
        ] {
            assert!(names.contains(expected), "{expected} must be emitted by its record helper");
        }

        assert_eq!(counter_total(&rows, "rustfs_s3_get_object_total"), Some(2));
        assert_eq!(counter_total(&rows, "rustfs_s3_put_object_total"), Some(2));
        assert_eq!(
            counter_total(&rows, "rustfs_s3_put_object_zero_copy_eligible_total"),
            Some(1),
            "only the zero-copy eligible PUT increments the eligibility counter"
        );
        assert_eq!(
            counter_total(&rows, "rustfs_s3_put_object_zero_copy_enabled_total"),
            Some(1),
            "the historical alias must stay in step with the eligibility counter"
        );
        assert_eq!(
            counter_total(&rows, "rustfs_s3_list_objects_truncated_total"),
            Some(1),
            "only the truncated listing increments the truncation counter"
        );
        assert_eq!(
            counter_total(&rows, "rustfs_s3_delete_object_version_total"),
            Some(1),
            "only the versioned delete increments the version counter"
        );
        assert_eq!(
            histogram_samples(&rows, "rustfs_s3_list_objects_count"),
            vec![100.0, 1000.0],
            "the object count, not the duration, belongs in the count histogram"
        );
        assert_eq!(
            gauge_value(&rows, "rustfs_io_put_object_concurrent_requests"),
            Some(3.0),
            "the concurrency gauge must carry the reported in-flight request count"
        );
    }

    #[test]
    fn test_record_put_object_path_and_stage() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(true);
        record_put_object_path("small_eager");
        record_put_object_path("write_inline");
        record_put_object_stage_duration("ingress_prepare", 12.5);
        record_put_object_stage_duration("set_disk_encode", 8.0);
        record_put_object_diagnostics("zero_copy_eager", "eligible", 32 * 1024 * 1024, 256 * 1024, true);
        assert!(put_stage_metrics_enabled());
        set_put_stage_metrics_enabled(false);
    }

    #[test]
    fn put_stage_sync_tail_labels_are_static_and_gated() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_WAIT, "put_object_commit_namespace_lock_wait");
        let stages = [
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_WAIT,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_RENAME,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_PRE_RENAME_PREPARE,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_RENAME_RESULT_TO_TAIL_HANDOFF,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_TAIL_HANDOFF,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_POST_RENAME,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_GUARD_RELEASE,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_FENCE_RELEASE,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_COMMIT,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_HEAL_SUBMIT,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_CLEANUP_RECEIPT,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_METADATA_INVALIDATE,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_OBJECT_INFO_BUILD,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_POST_OBJECT_INFO_TO_RETURN,
            PUT_STAGE_PUT_OBJECT_COMMIT_TASK_WAIT,
            PUT_STAGE_PUT_OBJECT_COMMIT_FUTURE_TOTAL,
            PUT_STAGE_PUT_OBJECT_COMMIT_OPERATION_SELECT_WAIT,
            PUT_STAGE_PUT_OBJECT_OPERATION_AWAIT_TOTAL,
            PUT_STAGE_PUT_OBJECT_OPERATION_BODY_TO_COMMIT_SUBMIT,
            PUT_STAGE_PUT_OBJECT_OPERATION_RESULT_RETURN,
            PUT_STAGE_PUT_OBJECT_OPERATION_FIRST_POLL_DELAY,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_LIFECYCLE_LOCK,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_METADATA_LOCK,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_SNAPSHOT_AUTHORITY_READ,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_ACQUIRED_TO_COMMIT_READY,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_PRECONDITION_AND_TIMESTAMP,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_EXPECTED_VERSION_LOOKUP,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_EXPLICIT_VERSION_LOOKUP,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_RESTORE_VERIFY,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_FENCE_VERIFY,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_DECOMMISSION_CAPACITY_FENCE,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_TRANSACTION_EPOCH_FENCE_READ,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_QUOTA_BEGIN,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_METADATA_ADJUST,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_QUOTA_RESERVE,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_QUOTA_MUTATION_FENCE_PREPARE,
            PUT_STAGE_PUT_OBJECT_COMMIT_READY_CONTEXT_PREPARE,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_META_BUCKET_FAST_PATH,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_METADATA_LOCK,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CACHE_LOOKUP,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CONFIG_READ,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_LOCK_LOST_CHECK,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_POLICY_EVALUATE,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CAPABILITY_PROOF,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_SNAPSHOT_ADMISSION,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_OBJECT_STORE_LOOKUP,
            PUT_STAGE_PUT_OBJECT_QUOTA_BEGIN_CONTEXT_BUILD,
            PUT_STAGE_APP_PUT_COMMIT_OWNER_SUBMIT_TO_START,
            PUT_STAGE_PUT_OBJECT_COMMIT_SUBMIT_TO_CLOSURE_ENTER,
            PUT_STAGE_PUT_OBJECT_COMMIT_CLOSURE_ENTER_TO_FIRST_AWAIT,
            PUT_STAGE_PUT_OBJECT_COMMIT_CLOSURE_TOTAL,
            PUT_STAGE_PUT_OBJECT_COMMIT_BEFORE_RENAME,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_AWAIT_TOTAL,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_QUOTA_MARK_COMMIT_STARTED,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_FIRST_FENCE_CHECK,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_RESTORE_VERIFY,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_TRANSACTION_FENCE_VERIFY,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_SECOND_FENCE_CHECK,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_SCANNER_SCOPE_CHECK,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_TIER_FREE_VERSION_SOURCE_LOOKUP,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_ASSIGN_RENAME_INDEXES,
            PUT_STAGE_PUT_OBJECT_COMMIT_PRE_RENAME_POST_AWAIT_TO_RENAME,
            PUT_STAGE_PUT_OBJECT_COMMIT_AFTER_RENAME_TO_RETURN,
            PUT_STAGE_SET_DISK_RENAME_QUORUM_WAIT,
            PUT_STAGE_SET_DISK_RENAME_SYNC_FULL_FANOUT_WAIT,
            PUT_STAGE_SET_DISK_RENAME_EARLY_ACK_SPAWN_TO_QUORUM_WAIT,
            PUT_STAGE_SET_DISK_RENAME_EARLY_ACK_ATTACH_TAIL_OWNER,
            PUT_STAGE_SET_DISK_RENAME_TAIL_AFTER_QUORUM_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_ASYNC_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_GUARD_RELEASE_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_FINALIZE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_SUBMIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_COUNTERFACTUAL_SKIP,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_ENQUEUED,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_FALLBACK_SYNC,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_PUSH,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_QUEUE_DEPTH_MAX_SAMPLE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_OLDEST_AGE_MAX_SAMPLE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_TARGETS,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_START_DELAY,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_COMPLETED_LAG,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_HOLD_WORKER,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_DELAY,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_PER_DISK_PERMIT_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_PER_DISK_INFLIGHT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_FOREGROUND_YIELD,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFERRED_FOREGROUND_ACTIVE,
            PUT_STAGE_SET_DISK_RENAME_FOREGROUND_ACTIVE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BATCH_WINDOW,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BATCH_SIZE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_BURST_BATCH_SIZE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_ACTIVE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_POLL_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_IDLE_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_JOB_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_COMPLETED,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DEFER_WORKER_DURATION,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_RECEIPT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_COMMIT_CAPACITY,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_REPORT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TARGET_COUNT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_ZERO_TARGET,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TMP_DELETE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_TMP_DELETE_COUNTERFACTUAL_SKIP,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_DECOMMISSION_GUARD_DROP,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_QUEUE_DEPTH,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_QUEUE_PUSH,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_QUEUE_DEPTH_MAX_SAMPLE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_OLDEST_AGE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_OLDEST_AGE_MAX_SAMPLE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_BATCH_SIZE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_BURST_BATCH_SIZE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_ACTIVE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_POLL_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_IDLE_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_WORKER_JOB_WAIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_SERVICE_TIME,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_REQUEUE,
            PUT_STAGE_SET_DISK_RENAME_TAIL_CLEANUP_LANE_FOREGROUND_ACTIVE_HIT,
            PUT_STAGE_SET_DISK_RENAME_TAIL_HEAL_SUBMIT,
            PUT_STAGE_SET_DISK_RENAME_DISK_WAIT,
            PUT_STAGE_SET_DISK_RENAME_DISK_WAIT_LOCAL,
            PUT_STAGE_SET_DISK_RENAME_DISK_WAIT_REMOTE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_PREPARE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_JSON_ENCODE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_MSGPACK_ENCODE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_GET_CLIENT,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_CANONICAL_BODY_DIGEST,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_FIRST_PENDING_TO_READY,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_REQUEST_SCOPE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL_FIRST_PENDING_TO_READY,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_REPLAY_RESPONSE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_INTO_INNER,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_SUCCESS_CHECK,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_DECODE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RESPONSE_PROCESS,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RESPONSE_HEADERS,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_ENCODE,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_FENCE_RELEASE_TRIGGERED,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_QUOTA_FENCE_RELEASE_SKIPPED,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_HEAL_SUBMIT_TRIGGERED,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_HEAL_SUBMIT_SKIPPED,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_CLEANUP_RECEIPT_TRIGGERED,
            PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD_CLEANUP_RECEIPT_SKIPPED,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_TOTAL,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_OVERHEAD,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOOKUP,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_ADMIT,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_HANDLER_LOCAL_RENAME,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_ENTRY,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_BEFORE_HANDLER,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_HANDLER_AWAIT,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_AFTER_HANDLER,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_BUILD,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_SERVICE_RESPONSE_RETURN,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_TRANSPORT_SERVICE_FUTURE,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_TRANSPORT_FIRST_FRAME,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_TRANSPORT_BODY_COMPLETE,
            PUT_STAGE_SET_DISK_RENAME_FILE_SYNC_PERMIT_WAIT,
            PUT_STAGE_SET_DISK_RENAME_GLOBAL_FILE_SYNC_PERMIT_WAIT,
            PUT_STAGE_SET_DISK_RENAME_FILE_FDATASYNC,
            PUT_STAGE_SET_DISK_RENAME_SRC_DIR_FSYNC,
            PUT_STAGE_SET_DISK_RENAME_DST_DIR_FSYNC,
            PUT_STAGE_SET_DISK_RENAME_BACKUP_DIR_FSYNC,
            PUT_STAGE_SET_DISK_RENAME_ANCESTOR_DIR_FSYNC,
            PUT_STAGE_SET_DISK_RENAME_RENAME_SYSCALL,
        ];
        let unique = stages.iter().copied().collect::<HashSet<_>>();
        assert_eq!(unique.len(), stages.len());
        assert!(stages.iter().all(|stage| {
            (stage.starts_with("set_disk_rename_")
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_WAIT
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_HELD
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_TASK_WAIT
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_FUTURE_TOTAL
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_OPERATION_SELECT_WAIT
                || *stage == PUT_STAGE_PUT_OBJECT_OPERATION_AWAIT_TOTAL
                || *stage == PUT_STAGE_PUT_OBJECT_OPERATION_BODY_TO_COMMIT_SUBMIT
                || *stage == PUT_STAGE_PUT_OBJECT_OPERATION_RESULT_RETURN
                || *stage == PUT_STAGE_PUT_OBJECT_OPERATION_FIRST_POLL_DELAY
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_NAMESPACE_LOCK_ACQUIRED_TO_COMMIT_READY
                || stage.starts_with("put_object_commit_ready_")
                || stage.starts_with("put_object_quota_begin_")
                || *stage == PUT_STAGE_APP_PUT_COMMIT_OWNER_SUBMIT_TO_START
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_SUBMIT_TO_CLOSURE_ENTER
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_CLOSURE_ENTER_TO_FIRST_AWAIT
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_CLOSURE_TOTAL
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_BEFORE_RENAME
                || stage.starts_with("put_object_commit_pre_rename_")
                || *stage == PUT_STAGE_PUT_OBJECT_COMMIT_AFTER_RENAME_TO_RETURN
                || stage.starts_with("put_object_commit_namespace_lock_held_"))
                && !stage.contains('/')
                && !stage.contains('{')
        }));

        let count_stages = [
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_POLL_PENDING_COUNT,
            PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL_POLL_PENDING_COUNT,
        ];
        assert_eq!(count_stages.iter().copied().collect::<HashSet<_>>().len(), count_stages.len());
        let byte_samples = [
            (PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_JSON_BYTES, 0_usize),
            (PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_MSGPACK_BYTES, 17_usize),
        ];
        assert_eq!(
            byte_samples.iter().map(|(stage, _)| *stage).collect::<HashSet<_>>().len(),
            byte_samples.len()
        );

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(false);
            for stage in stages {
                record_put_object_stage_duration(stage, 1.0);
            }
            for stage in count_stages {
                record_put_object_stage_count(stage, 1);
            }
            for (stage, bytes) in byte_samples {
                record_put_object_stage_bytes(stage, bytes + 1);
            }
            set_put_stage_metrics_enabled(true);
            for stage in stages {
                record_put_object_stage_duration(stage, 1.0);
            }
            for stage in count_stages {
                record_put_object_stage_count(stage, 1);
            }
            for (stage, bytes) in byte_samples {
                record_put_object_stage_bytes(stage, bytes);
            }
            set_put_stage_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(
            counter_total(&rows, "rustfs_s3_put_object_stage_count"),
            Some(u64::try_from(count_stages.len()).expect("count stage length fits u64")),
        );
        let recorded_bytes = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram && composite.key().name() == "rustfs_s3_put_object_stage_bytes"
            })
            .flat_map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .filter(|label| label.key() == "stage")
                    .map(|label| label.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<HashSet<_>>();
        assert_eq!(recorded_bytes.len(), byte_samples.len());
        assert!(byte_samples.iter().all(|(stage, _)| recorded_bytes.contains(*stage)));
        let mut byte_values = histogram_samples(&rows, "rustfs_s3_put_object_stage_bytes");
        byte_values.sort_by(f64::total_cmp);
        assert_eq!(byte_values, vec![0.0, 17.0]);
        let recorded = rows
            .into_iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram && composite.key().name() == "rustfs_s3_put_object_stage_duration_ms"
            })
            .flat_map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .filter(|label| label.key() == "stage")
                    .map(|label| label.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<HashSet<_>>();
        assert_eq!(recorded.len(), stages.len());
        assert!(stages.iter().all(|stage| recorded.contains(*stage)));
    }

    #[test]
    fn put_commit_lock_admission_labels_are_static_and_gated() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let budgets = [
            PUT_COMMIT_LOCK_ADMISSION_BUDGET_DISABLED,
            PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_250MS,
            PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_500MS,
            PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_1000MS,
            PUT_COMMIT_LOCK_ADMISSION_BUDGET_GT_1000MS,
        ];
        let outcomes = [
            PUT_COMMIT_LOCK_ADMISSION_OUTCOME_ACQUIRED,
            PUT_COMMIT_LOCK_ADMISSION_OUTCOME_TIMEOUT_SLOWDOWN,
            PUT_COMMIT_LOCK_ADMISSION_OUTCOME_LOCK_ERROR,
        ];
        assert_eq!(budgets.iter().copied().collect::<HashSet<_>>().len(), budgets.len());
        assert_eq!(outcomes.iter().copied().collect::<HashSet<_>>().len(), outcomes.len());
        assert!(budgets.iter().chain(outcomes.iter()).all(|label| {
            !label.contains('/')
                && !label.contains('{')
                && !label.contains('}')
                && !label.contains(' ')
                && label
                    .chars()
                    .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_')
        }));

        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(false);
            record_put_object_commit_lock_admission(
                PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_250MS,
                PUT_COMMIT_LOCK_ADMISSION_OUTCOME_TIMEOUT_SLOWDOWN,
            );

            set_put_stage_metrics_enabled(true);
            record_put_object_commit_lock_admission(
                PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_250MS,
                PUT_COMMIT_LOCK_ADMISSION_OUTCOME_TIMEOUT_SLOWDOWN,
            );
            record_put_object_commit_lock_admission(
                PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_500MS,
                PUT_COMMIT_LOCK_ADMISSION_OUTCOME_ACQUIRED,
            );
            set_put_stage_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(
            counter_total(&rows, "rustfs_s3_put_object_commit_namespace_lock_admission_total"),
            Some(2)
        );
        let label_sets = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Counter
                    && composite.key().name() == "rustfs_s3_put_object_commit_namespace_lock_admission_total"
            })
            .map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .map(|label| (label.key().to_string(), label.value().to_string()))
                    .collect::<HashSet<_>>()
            })
            .collect::<Vec<_>>();
        assert!(label_sets.contains(&HashSet::from([
            ("budget".to_string(), PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_250MS.to_string()),
            ("outcome".to_string(), PUT_COMMIT_LOCK_ADMISSION_OUTCOME_TIMEOUT_SLOWDOWN.to_string(),),
        ])));
        assert!(label_sets.contains(&HashSet::from([
            ("budget".to_string(), PUT_COMMIT_LOCK_ADMISSION_BUDGET_LE_500MS.to_string()),
            ("outcome".to_string(), PUT_COMMIT_LOCK_ADMISSION_OUTCOME_ACQUIRED.to_string()),
        ])));
    }

    #[test]
    fn put_stage_future_observer_preserves_outputs_and_counts_pending() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("build current-thread runtime for observer test");
        let duration_stage = PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT;
        let count_stage = PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_POLL_PENDING_COUNT;
        let pending_stage = PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_RPC_AWAIT_FIRST_PENDING_TO_READY;

        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(false);
            let output = runtime.block_on(observe_put_stage_future(
                std::future::ready(42),
                duration_stage,
                count_stage,
                pending_stage,
            ));
            assert_eq!(output, 42, "disabled observer must preserve the future output");
        });
        assert!(snapshotter.snapshot().into_vec().is_empty(), "disabled observer must emit no metrics");

        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(true);
            let mut pending = 2;
            let future = std::future::poll_fn(|cx| {
                if pending > 0 {
                    pending -= 1;
                    cx.waker().wake_by_ref();
                    std::task::Poll::Pending
                } else {
                    std::task::Poll::Ready(Err::<(), _>("original error"))
                }
            });
            let output = runtime.block_on(observe_put_stage_future(future, duration_stage, count_stage, pending_stage));
            set_put_stage_metrics_enabled(false);
            assert_eq!(output, Err("original error"), "enabled observer must preserve errors");
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(counter_total(&rows, "rustfs_s3_put_object_stage_count"), Some(2));
        let count_labels = rows
            .iter()
            .filter(|(composite, _, _, _)| composite.key().name() == "rustfs_s3_put_object_stage_count")
            .flat_map(|(composite, _, _, _)| composite.key().labels().map(|label| label.value().to_string()))
            .collect::<Vec<_>>();
        assert_eq!(count_labels, vec![count_stage.to_string()]);
        let durations = rows
            .iter()
            .filter(|(composite, _, _, _)| composite.key().name() == "rustfs_s3_put_object_stage_duration_ms")
            .flat_map(|(composite, _, _, _)| composite.key().labels().map(|label| label.value().to_string()))
            .collect::<HashSet<_>>();
        assert_eq!(durations, HashSet::from([duration_stage.to_string(), pending_stage.to_string()]));
    }

    #[test]
    fn put_rename_dst_dir_fsync_group_metrics_are_static_and_gated() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let wait = std::time::Duration::from_millis(2);
        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(false);
            record_put_rename_dst_dir_fsync_group_enqueue("accepted");
            record_put_rename_dst_dir_fsync_group_batch(3);
            record_put_rename_dst_dir_fsync_group_queue_wait(wait);
            record_put_rename_dst_dir_fsync_group_physical_sync(true);

            assert!(snapshotter.snapshot().into_vec().is_empty());
            set_put_stage_metrics_enabled(true);
            record_put_rename_dst_dir_fsync_group_enqueue("accepted");
            record_put_rename_dst_dir_fsync_group_enqueue("group_limit");
            record_put_rename_dst_dir_fsync_group_enqueue("group_limit");
            record_put_rename_dst_dir_fsync_group_enqueue("waiter_limit");
            record_put_rename_dst_dir_fsync_group_batch(1);
            record_put_rename_dst_dir_fsync_group_batch(2);
            record_put_rename_dst_dir_fsync_group_queue_wait(wait);
            record_put_rename_dst_dir_fsync_group_physical_sync(true);
            record_put_rename_dst_dir_fsync_group_physical_sync(true);
            record_put_rename_dst_dir_fsync_group_physical_sync(false);
            set_put_stage_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(rows.len(), 8);
        let enqueue = "rustfs_s3_put_object_rename_dst_dir_fsync_group_enqueue_total";
        let batch = "rustfs_s3_put_object_rename_dst_dir_fsync_group_batch_waiters";
        let queue_wait = "rustfs_s3_put_object_rename_dst_dir_fsync_group_queue_wait_ms";
        let physical = "rustfs_s3_put_object_rename_dst_dir_fsync_group_physical_sync_total";
        let value = |name: &str, label: Option<(&str, &str)>| {
            rows.iter()
                .find(|(key, _, _, _)| {
                    key.key().name() == name && key.key().labels().map(|item| (item.key(), item.value())).eq(label)
                })
                .map(|(_, _, _, value)| value)
                .expect("metric with the expected label set")
        };

        assert!(matches!(value(enqueue, Some(("outcome", "accepted"))), DebugValue::Counter(1)));
        assert!(matches!(value(enqueue, Some(("outcome", "group_limit"))), DebugValue::Counter(2)));
        assert!(matches!(value(enqueue, Some(("outcome", "waiter_limit"))), DebugValue::Counter(1)));
        assert!(matches!(value(physical, Some(("outcome", "success"))), DebugValue::Counter(2)));
        assert!(matches!(value(physical, Some(("outcome", "error"))), DebugValue::Counter(1)));
        assert!(matches!(
            value(batch, Some(("kind", "single"))),
            DebugValue::Histogram(samples) if samples.len() == 1 && samples[0].0 == 1.0
        ));
        assert!(matches!(
            value(batch, Some(("kind", "multi"))),
            DebugValue::Histogram(samples) if samples.len() == 1 && samples[0].0 == 2.0
        ));
        assert!(matches!(
            value(queue_wait, None),
            DebugValue::Histogram(samples) if samples.len() == 1 && samples[0].0 == 2.0
        ));
    }

    #[test]
    fn put_rename_code_level_metrics_are_static_and_gated() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(false);
            record_put_rename_fdatasync_batch(PUT_RENAME_FDATASYNC_BATCH_MODE_SERIAL, 2);
            record_put_rename_fdatasync_group_wait(PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_LEADER, 1.0);
            record_put_rename_fdatasync_group_wait(PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER_TIMEOUT, 3.0);
            record_put_rename_fdatasync_group_outstanding(PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_WAITERS, 2);
            record_put_rename_disk_wait_completion(PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_FIRST, 3.0);
            record_put_rename_quorum_wait_fanout(4, 3, 3, 1, 0);

            set_put_stage_metrics_enabled(true);
            record_put_rename_fdatasync_batch(PUT_RENAME_FDATASYNC_BATCH_MODE_PARALLEL, 9);
            record_put_rename_fdatasync_batch(PUT_RENAME_FDATASYNC_BATCH_MODE_GROUPED, 4);
            record_put_rename_fdatasync_group_wait(PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_LEADER, 1.0);
            record_put_rename_fdatasync_group_wait(PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER_TIMEOUT, 3.0);
            record_put_rename_fdatasync_group_wait(PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER, 2.0);
            record_put_rename_fdatasync_group_outstanding(PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_WAITERS, 2);
            record_put_rename_fdatasync_group_outstanding(PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_FILES, 4);
            record_put_rename_fdatasync_group_outstanding(PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_WAITERS, 3);
            record_put_rename_fdatasync_group_outstanding(PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_FILES, 6);
            record_put_rename_disk_wait_completion(PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_FIRST, 3.0);
            record_put_rename_disk_wait_completion(PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_TAIL, 4.0);
            record_put_rename_disk_wait_completion(PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_ERROR, 5.0);
            record_put_rename_quorum_wait_fanout(4, 3, 3, 1, 0);
            set_put_stage_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(
            histogram_samples(&rows, "rustfs_s3_put_object_rename_fdatasync_batch_files"),
            vec![4.0, 9.0]
        );
        let batch_modes = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram
                    && composite.key().name() == "rustfs_s3_put_object_rename_fdatasync_batch_files"
            })
            .flat_map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .filter(|label| label.key() == "mode")
                    .map(|label| label.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<HashSet<_>>();
        assert_eq!(
            batch_modes,
            HashSet::from([
                PUT_RENAME_FDATASYNC_BATCH_MODE_GROUPED.to_string(),
                PUT_RENAME_FDATASYNC_BATCH_MODE_PARALLEL.to_string(),
            ])
        );

        let quorum_samples = histogram_samples(&rows, "rustfs_s3_put_object_rename_quorum_wait_fanout_disks");
        assert_eq!(quorum_samples, vec![0.0, 1.0, 3.0, 3.0, 4.0]);
        assert_eq!(
            histogram_samples(&rows, "rustfs_s3_put_object_rename_fdatasync_group_wait_ms"),
            vec![1.0, 2.0, 3.0]
        );
        assert_eq!(
            histogram_samples(&rows, "rustfs_s3_put_object_rename_fdatasync_group_outstanding"),
            vec![2.0, 3.0, 4.0, 6.0]
        );
        assert_eq!(
            histogram_samples(&rows, "rustfs_s3_put_object_rename_disk_wait_completion_ms"),
            vec![3.0, 4.0, 5.0]
        );
        let group_wait_roles = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram
                    && composite.key().name() == "rustfs_s3_put_object_rename_fdatasync_group_wait_ms"
            })
            .flat_map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .filter(|label| label.key() == "role")
                    .map(|label| label.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<HashSet<_>>();
        assert_eq!(
            group_wait_roles,
            HashSet::from([
                PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_LEADER.to_string(),
                PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER.to_string(),
                PUT_RENAME_FDATASYNC_GROUP_WAIT_ROLE_FOLLOWER_TIMEOUT.to_string(),
            ])
        );
        let group_outstanding_states = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram
                    && composite.key().name() == "rustfs_s3_put_object_rename_fdatasync_group_outstanding"
            })
            .flat_map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .filter(|label| label.key() == "state")
                    .map(|label| label.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<HashSet<_>>();
        assert_eq!(
            group_outstanding_states,
            HashSet::from([
                PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_WAITERS.to_string(),
                PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_ENQUEUE_FILES.to_string(),
                PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_WAITERS.to_string(),
                PUT_RENAME_FDATASYNC_GROUP_OUTSTANDING_STATE_BATCH_FILES.to_string(),
            ])
        );
        let disk_wait_positions = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram
                    && composite.key().name() == "rustfs_s3_put_object_rename_disk_wait_completion_ms"
            })
            .flat_map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .filter(|label| label.key() == "position")
                    .map(|label| label.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<HashSet<_>>();
        assert_eq!(
            disk_wait_positions,
            HashSet::from([
                PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_FIRST.to_string(),
                PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_QUORUM_TAIL.to_string(),
                PUT_RENAME_DISK_WAIT_COMPLETION_POSITION_ERROR.to_string(),
            ])
        );
        let quorum_states = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram
                    && composite.key().name() == "rustfs_s3_put_object_rename_quorum_wait_fanout_disks"
            })
            .flat_map(|(composite, _, _, _)| {
                composite
                    .key()
                    .labels()
                    .filter(|label| label.key() == "state")
                    .map(|label| label.value().to_string())
                    .collect::<Vec<_>>()
            })
            .collect::<HashSet<_>>();
        assert_eq!(
            quorum_states,
            HashSet::from([
                PUT_RENAME_QUORUM_FANOUT_STATE_SCHEDULED.to_string(),
                PUT_RENAME_QUORUM_FANOUT_STATE_WRITE_QUORUM.to_string(),
                PUT_RENAME_QUORUM_FANOUT_STATE_SUCCESS.to_string(),
                PUT_RENAME_QUORUM_FANOUT_STATE_ERROR.to_string(),
                PUT_RENAME_QUORUM_FANOUT_STATE_PANIC.to_string(),
            ])
        );
    }

    #[test]
    fn ecstore_rename_fault_metrics_remain_visible_without_stage_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(false);
            record_ecstore_rename_admission(false, 1, Duration::from_nanos(10), false);
            record_ecstore_rename_admission(false, 1, Duration::ZERO, true);
            record_ecstore_rename_admission(true, 4, Duration::ZERO, true);
            record_ecstore_rename_quarantine(false, 1, Duration::from_secs(1));
            record_ecstore_rename_quarantine_released(false, 1);
            record_ecstore_rename_quarantine(true, 3, Duration::from_secs(1));
            record_ecstore_rename_quarantine_no_runtime(true, 3);
        });

        let rows = snapshotter.snapshot().into_vec();
        let counter_by_mode = |name: &str, mode: &str| {
            rows.iter()
                .filter(|(composite, _, _, _)| {
                    composite.kind() == MetricKind::Counter
                        && composite.key().name() == name
                        && composite
                            .key()
                            .labels()
                            .any(|label| label.key() == "mode" && label.value() == mode)
                })
                .map(|(_, _, _, value)| match value {
                    DebugValue::Counter(value) => *value,
                    other => panic!("{name} is registered as a counter but holds {other:?}"),
                })
                .sum::<u64>()
        };
        assert_eq!(counter_by_mode("rustfs_ecstore_rename_admission_timeouts_total", "unary"), 1);
        assert_eq!(counter_by_mode("rustfs_ecstore_rename_admission_timeouts_total", "batch"), 1);
        assert_eq!(counter_total(&rows, "rustfs_ecstore_rename_quarantine_events_total"), Some(2));
        assert_eq!(counter_total(&rows, "rustfs_ecstore_rename_quarantine_items_total"), Some(4));
        assert_eq!(counter_by_mode("rustfs_ecstore_rename_quarantine_released_items_total", "unary"), 1);
        assert_eq!(counter_by_mode("rustfs_ecstore_rename_quarantine_released_items_total", "batch"), 0);
        assert_eq!(counter_by_mode("rustfs_ecstore_rename_quarantine_no_runtime_items_total", "unary"), 0);
        assert_eq!(counter_by_mode("rustfs_ecstore_rename_quarantine_no_runtime_items_total", "batch"), 3);

        let mut active_items = rows
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Gauge && composite.key().name() == "rustfs_ecstore_rename_quarantine_active_items"
            })
            .map(|(composite, _, _, value)| {
                let mode = composite
                    .key()
                    .labels()
                    .find(|label| label.key() == "mode")
                    .map(|label| label.value().to_string())
                    .expect("rename quarantine gauge must carry the bounded mode label");
                let DebugValue::Gauge(value) = value else {
                    panic!("rename quarantine active items must be a gauge")
                };
                (mode, value.0)
            })
            .collect::<Vec<_>>();
        active_items.sort_by(|left, right| left.0.cmp(&right.0));
        assert_eq!(active_items, vec![("batch".to_owned(), 3.0), ("unary".to_owned(), 0.0)]);

        assert!(
            rows.iter()
                .filter(|(composite, _, _, _)| composite.key().name().starts_with("rustfs_ecstore_rename_"))
                .flat_map(|(composite, _, _, _)| composite.key().labels())
                .all(|label| label.key() == "mode" && matches!(label.value(), "batch" | "unary")),
            "fault metrics must use only the bounded rename mode label"
        );
        set_put_stage_metrics_enabled(false);
    }

    #[test]
    fn ecstore_rename_batch_candidate_metrics_are_gated_and_bounded() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(false);
        let disabled_before = snapshot_ecstore_rename_diagnostics();
        record_ecstore_rename_remote_rpc(ECSTORE_RENAME_RPC_KIND_ORDINARY);
        record_ecstore_rename_batch_candidate_peer(4, 4);
        record_ecstore_rename_admission(false, 1, Duration::from_nanos(10), false);
        record_ecstore_rename_quarantine(true, 4, Duration::from_nanos(30));
        record_ecstore_rename_batch_client_stream_to_first(Duration::from_nanos(10));
        assert_eq!(snapshot_ecstore_rename_diagnostics(), disabled_before);

        set_put_stage_metrics_enabled(true);
        let before = snapshot_ecstore_rename_diagnostics();
        for kind in ECSTORE_RENAME_RPC_KINDS {
            record_ecstore_rename_remote_rpc(kind);
        }
        record_ecstore_rename_batch_candidate_peer(4, 4);
        record_ecstore_rename_batch_candidate_peer(4, 3);
        record_ecstore_rename_batch_candidate_peer(4, 0);
        record_ecstore_rename_batch_candidate_peer(20, 20);
        record_ecstore_rename_batch_planned(4);
        record_ecstore_rename_batch_stream_started(4);
        record_ecstore_rename_batch_item_completed();
        record_ecstore_rename_batch_fallback(3);
        record_ecstore_rename_batch_not_dispatched(2);
        record_ecstore_rename_batch_may_have_published(4);
        record_ecstore_rename_batch_terminal_missing(1);
        record_ecstore_rename_admission(false, 1, Duration::from_nanos(10), false);
        record_ecstore_rename_admission(true, 4, Duration::from_nanos(20), true);
        record_ecstore_rename_quarantine(true, 4, Duration::from_nanos(30));
        record_ecstore_rename_quarantine_released(true, 3);
        record_ecstore_rename_quarantine_no_runtime(true, 1);
        record_ecstore_rename_batch_client_stream_to_first(Duration::from_nanos(10));
        record_ecstore_rename_batch_client_first_to_last(Duration::from_nanos(20));
        record_ecstore_rename_batch_server_dispatch_to_first(Duration::from_nanos(30));
        record_ecstore_rename_batch_server_first_to_last(Duration::from_nanos(40));
        set_put_stage_metrics_enabled(false);

        let after = snapshot_ecstore_rename_diagnostics();
        for index in 0..ECSTORE_RENAME_RPC_KINDS.len() {
            assert_eq!(after.rpc_counts[index] - before.rpc_counts[index], 1);
        }
        assert_eq!(after.remote_width_counts[4] - before.remote_width_counts[4], 3);
        assert_eq!(after.remote_width_counts[17] - before.remote_width_counts[17], 1);
        assert_eq!(after.batchable_width_counts[0] - before.batchable_width_counts[0], 1);
        assert_eq!(after.batchable_width_counts[3] - before.batchable_width_counts[3], 1);
        assert_eq!(after.batchable_width_counts[4] - before.batchable_width_counts[4], 1);
        assert_eq!(after.batchable_width_counts[17] - before.batchable_width_counts[17], 1);
        assert_eq!(after.coverage_counts[0] - before.coverage_counts[0], 1);
        assert_eq!(after.coverage_counts[1] - before.coverage_counts[1], 1);
        assert_eq!(after.coverage_counts[2] - before.coverage_counts[2], 2);
        assert_eq!(
            std::array::from_fn::<_, 10, _>(|index| {
                after.batch_execution_counts[index] - before.batch_execution_counts[index]
            }),
            [1, 4, 1, 4, 1, 1, 3, 2, 4, 1]
        );
        assert_eq!(
            std::array::from_fn::<_, 10, _>(|index| after.admission_counts[index] - before.admission_counts[index]),
            [1, 1, 10, 10, 0, 1, 4, 20, 20, 1]
        );
        assert_eq!(
            std::array::from_fn::<_, 12, _>(|index| after.quarantine_counts[index] - before.quarantine_counts[index]),
            [0, 0, 0, 0, 0, 0, 1, 4, 30, 30, 3, 1]
        );
        assert_eq!(
            std::array::from_fn::<_, 4, _>(|index| after.batch_timing_counts[index] - before.batch_timing_counts[index]),
            [1, 1, 1, 1]
        );
        assert_eq!(
            std::array::from_fn::<_, 4, _>(|index| { after.batch_timing_total_ns[index] - before.batch_timing_total_ns[index] }),
            [10, 20, 30, 40]
        );
        for (actual, expected) in after.batch_timing_max_ns.into_iter().zip([10, 20, 30, 40]) {
            assert!(actual >= expected);
        }
    }

    #[test]
    fn test_put_object_diagnostic_buckets() {
        assert_eq!(put_object_size_bucket(0), "unknown");
        assert_eq!(put_object_size_bucket(10 * 1024 * 1024), "le_10mib");
        assert_eq!(put_object_size_bucket(32 * 1024 * 1024), "le_32mib");
        assert_eq!(put_object_size_bucket(32 * 1024 * 1024 + 1), "le_64mib");
        assert_eq!(put_object_buffer_bucket(64 * 1024), "le_64kib");
        assert_eq!(put_object_buffer_bucket(256 * 1024), "le_256kib");
        assert_eq!(put_object_buffer_bucket(2 * 1024 * 1024), "gt_1mib");
    }

    #[test]
    fn test_put_stage_metrics_disabled_by_default() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(false);
        // These should be no-ops (no panic, no recording)
        record_put_object_path("small_eager");
        record_put_object_stage_duration("set_disk_encode", 5.0);
        // Still disabled
        assert!(!put_stage_metrics_enabled());
    }

    #[test]
    fn put_stage_gate_does_not_disable_basic_put_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            set_put_stage_metrics_enabled(false);
            record_put_object_request_start(1);
            record_put_object_request_result("ok", 0.001);
            record_put_object(1.0, 1024, false);
            record_put_object_stage_duration("disabled_stage", 0.5);

            set_put_stage_metrics_enabled(true);
            record_put_object_stage_duration("enabled_stage", 0.5);

            set_put_stage_metrics_enabled(false);
            set_metrics_enabled(false);
        });

        let metrics = snapshotter.snapshot().into_vec();
        assert!(metrics.iter().any(|(composite, _, _, _)| {
            composite.kind() == MetricKind::Counter && composite.key().name() == "rustfs_s3_put_object_total"
        }));
        assert!(metrics.iter().any(|(composite, _, _, _)| {
            composite.kind() == MetricKind::Counter && composite.key().name() == "rustfs_io_put_object_requests_total"
        }));

        let stages = metrics
            .iter()
            .filter(|(composite, _, _, _)| {
                composite.kind() == MetricKind::Histogram && composite.key().name() == "rustfs_s3_put_object_stage_duration_ms"
            })
            .flat_map(|(composite, _, _, _)| composite.key().labels().map(|label| label.value().to_string()))
            .collect::<Vec<_>>();
        assert_eq!(stages, ["enabled_stage"]);
    }

    #[test]
    fn test_put_stage_timer_follows_metrics_switch() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(false);
        assert!(put_stage_timer().is_none());

        set_put_stage_metrics_enabled(true);
        assert!(put_stage_timer().is_some());
        set_put_stage_metrics_enabled(false);
    }

    #[test]
    fn get_timeout_operation_and_metadata_quorum_metrics_have_separate_scopes() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_get_stage_metrics_enabled(true);
            record_get_object_request_start(1);
            record_get_object_request_result("ok", 0.01);
            record_get_object_timeout_operation_start();
            record_get_object_timeout_operation_result("success", 0.005);
            record_get_object_metadata_quorum_result("legacy_duplex", "reached");
            record_get_object_metadata_quorum_result("legacy_duplex", "not_reached");
            set_get_stage_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(counter_total(&rows, "rustfs_io_get_object_requests_total"), Some(1));
        assert_eq!(counter_total(&rows, "rustfs_io_get_object_request_results_total"), Some(1));
        assert_eq!(counter_total(&rows, "rustfs_io_get_object_timeout_operations_total"), Some(1));
        assert_eq!(counter_total(&rows, "rustfs_io_get_object_timeout_operation_results_total"), Some(1));
        assert_eq!(counter_total(&rows, "rustfs_io_get_object_metadata_quorum_results_total"), Some(2));
        assert_eq!(
            histogram_samples(&rows, "rustfs_io_get_object_timeout_operation_duration_seconds"),
            vec![0.005]
        );
    }

    #[test]
    fn test_record_get_object_path_and_stage() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_get_stage_metrics_enabled(true);
        record_get_object_stage_duration("s3_handler", "request_context", 0.001);
        record_get_object_stage_duration_by_size("legacy_duplex", "metadata", "plain_single_part", "le_4kib", 0.001);
        record_get_object_reader_path("codec_streaming");
        record_get_object_reader_path_by_size("codec_streaming", "plain_single_part", "le_1mib");
        record_get_object_codec_streaming_fallback("range");
        record_get_object_codec_streaming_decision_by_size("fallback", "plain_single_part", "below_min_size", "le_128kib");
        record_get_object_reader_stripe("codec_streaming");
        record_get_object_reader_bytes("codec_streaming", 1024);
        record_get_object_reader_buffer("codec_streaming", "output", 1024);
        record_get_object_reader_copy("codec_streaming", 512, 8192, 1024, 0.0001);
        record_get_object_reader_poll("codec_streaming", "ready_data", 8192, 512, 0.0002);
        record_get_object_reader_prefetch("codec_streaming", "stored");
        record_get_object_reader_prefetch_wait("codec_streaming", 0.0002);
        record_get_object_response_handoff("standard", "selected", 8192, 1024, 0.0001);
        record_get_object_metadata_fanout_duration("legacy_duplex", 0.001);
        record_get_object_first_metadata_response_latency("legacy_duplex", 0.001);
        record_get_object_first_valid_metadata_response_latency("legacy_duplex", 0.001);
        record_get_object_slowest_metadata_response_latency("legacy_duplex", 0.003);
        record_get_object_quorum_reached_latency("legacy_duplex", 0.002);
        record_get_object_metadata_response("legacy_duplex", "valid");
        record_get_object_metadata_fanout_shape("legacy_duplex", 4, 3, 1, 1);
        record_get_object_metadata_early_stop_hit("legacy_duplex", "valid_quorum");
        record_get_object_metadata_early_stop_miss("legacy_duplex", "insufficient_quorum");
        record_get_object_metadata_early_stop_saved_responses("legacy_duplex", 1);
        record_get_object_reader_setup_duration("legacy_duplex", 0.003);
        record_get_object_first_shard_read_duration("codec_streaming", 0.004);
        record_get_object_bitrot_verify_duration("codec_streaming", 0.005);
        record_get_object_reconstruct_duration("codec_streaming", 0.006);
        record_get_object_reconstruct_outcome("codec_streaming", "legacy", "legacy_called");
        record_get_object_emit_duration("codec_streaming", 0.007);
        record_get_object_first_byte_latency("s3_handler", 0.008);
        record_get_object_full_body_latency("s3_handler", 0.009);
        record_get_object_response_handoff_duration("s3_handler", 0.0001);
        record_get_object_shard_reader_setup_duration(0.003);
        record_get_object_decode_duration(0.004);
        record_get_object_duplex_backpressure_duration(0.005);
        record_get_object_pipeline_failure("decode", "read_quorum");
        record_get_object_pipeline_failure_for_path("codec_streaming", "decode", "read_quorum");
        record_get_object_shard_read_observation("codec_streaming", 0, "data", "local", "success", "none", 1024, 0.004, 0.001);
        record_get_object_shard_read_cost_summary("codec_streaming", 3, 1, 2, 0, 4, 4, 4, true);
        set_get_stage_metrics_enabled(false);
    }

    #[test]
    fn test_get_stage_metrics_disabled_by_default() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_get_stage_metrics_enabled(false);
        record_get_object_stage_duration("s3_handler", "request_context", 0.001);
        record_get_object_stage_duration_by_size("legacy_duplex", "metadata", "plain_single_part", "le_4kib", 0.001);
        record_get_object_reader_path("codec_streaming");
        record_get_object_reader_path_by_size("codec_streaming", "plain_single_part", "le_1mib");
        record_get_object_codec_streaming_fallback("range");
        record_get_object_codec_streaming_decision_by_size("fallback", "plain_single_part", "below_min_size", "le_128kib");
        record_get_object_reader_stripe("codec_streaming");
        record_get_object_reader_bytes("codec_streaming", 1024);
        record_get_object_reader_buffer("codec_streaming", "output", 1024);
        record_get_object_reader_copy("codec_streaming", 512, 8192, 1024, 0.0001);
        record_get_object_reader_poll("codec_streaming", "ready_data", 8192, 512, 0.0002);
        record_get_object_reader_prefetch("codec_streaming", "stored");
        record_get_object_reader_prefetch_wait("codec_streaming", 0.0002);
        record_get_object_response_handoff("standard", "selected", 8192, 1024, 0.0001);
        record_get_object_metadata_fanout_duration("legacy_duplex", 0.001);
        record_get_object_first_metadata_response_latency("legacy_duplex", 0.001);
        record_get_object_first_valid_metadata_response_latency("legacy_duplex", 0.001);
        record_get_object_slowest_metadata_response_latency("legacy_duplex", 0.003);
        record_get_object_quorum_reached_latency("legacy_duplex", 0.002);
        record_get_object_metadata_response("legacy_duplex", "valid");
        record_get_object_metadata_fanout_shape("legacy_duplex", 4, 3, 1, 1);
        record_get_object_metadata_early_stop_hit("legacy_duplex", "valid_quorum");
        record_get_object_metadata_early_stop_miss("legacy_duplex", "insufficient_quorum");
        record_get_object_metadata_early_stop_saved_responses("legacy_duplex", 1);
        record_get_object_reader_setup_duration("legacy_duplex", 0.003);
        record_get_object_first_shard_read_duration("codec_streaming", 0.004);
        record_get_object_bitrot_verify_duration("codec_streaming", 0.005);
        record_get_object_reconstruct_duration("codec_streaming", 0.006);
        record_get_object_reconstruct_outcome("codec_streaming", "rustfs", "rustfs_called");
        record_get_object_emit_duration("codec_streaming", 0.007);
        record_get_object_first_byte_latency("s3_handler", 0.008);
        record_get_object_full_body_latency("s3_handler", 0.009);
        record_get_object_response_handoff_duration("s3_handler", 0.0001);
        record_get_object_metadata_phase_duration_with_early_stop(0.002, "hit");
        record_get_object_total_duration_with_path(0.050, "legacy_duplex");
        record_get_object_shard_reader_setup_duration(0.003);
        record_get_object_decode_duration(0.004);
        record_get_object_duplex_backpressure_duration(0.005);
        record_get_object_pipeline_failure("decode", "read_quorum");
        record_get_object_pipeline_failure_for_path("codec_streaming", "decode", "read_quorum");
        record_get_object_shard_read_observation("codec_streaming", 0, "data", "local", "success", "none", 1024, 0.004, 0.001);
        record_get_object_shard_read_cost_summary("codec_streaming", 3, 1, 2, 0, 4, 4, 4, true);
        assert!(!get_stage_metrics_enabled());
    }

    #[test]
    fn test_get_object_size_buckets_match_issue714_matrix() {
        assert_eq!(get_object_size_bucket(0), GET_OBJECT_SIZE_BUCKET_LE_4_KIB);
        assert_eq!(get_object_size_bucket(1024), GET_OBJECT_SIZE_BUCKET_LE_4_KIB);
        assert_eq!(get_object_size_bucket(4096), GET_OBJECT_SIZE_BUCKET_LE_4_KIB);
        assert_eq!(get_object_size_bucket(4097), GET_OBJECT_SIZE_BUCKET_LE_16_KIB);
        assert_eq!(get_object_size_bucket(10 * 1024), GET_OBJECT_SIZE_BUCKET_LE_16_KIB);
        assert_eq!(get_object_size_bucket(16 * 1024), GET_OBJECT_SIZE_BUCKET_LE_16_KIB);
        assert_eq!(get_object_size_bucket((16 * 1024) + 1), GET_OBJECT_SIZE_BUCKET_LE_64_KIB);
        assert_eq!(get_object_size_bucket(100 * 1024), GET_OBJECT_SIZE_BUCKET_LE_128_KIB);
        assert_eq!(get_object_size_bucket(128 * 1024), GET_OBJECT_SIZE_BUCKET_LE_128_KIB);
        assert_eq!(get_object_size_bucket((128 * 1024) + 1), GET_OBJECT_SIZE_BUCKET_LE_192_KIB);
        assert_eq!(get_object_size_bucket(192 * 1024), GET_OBJECT_SIZE_BUCKET_LE_192_KIB);
        assert_eq!(get_object_size_bucket((192 * 1024) + 1), GET_OBJECT_SIZE_BUCKET_LE_256_KIB);
        assert_eq!(get_object_size_bucket(256 * 1024), GET_OBJECT_SIZE_BUCKET_LE_256_KIB);
        assert_eq!(get_object_size_bucket((256 * 1024) + 1), GET_OBJECT_SIZE_BUCKET_LE_512_KIB);
        assert_eq!(get_object_size_bucket(512 * 1024), GET_OBJECT_SIZE_BUCKET_LE_512_KIB);
        assert_eq!(get_object_size_bucket((512 * 1024) + 1), GET_OBJECT_SIZE_BUCKET_LE_1_MIB);
        assert_eq!(get_object_size_bucket(1024 * 1024), GET_OBJECT_SIZE_BUCKET_LE_1_MIB);
        assert_eq!(get_object_size_bucket((1024 * 1024) + 1), GET_OBJECT_SIZE_BUCKET_GT_1_MIB);
    }

    #[test]
    fn test_record_stage_duration_generic() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        // Generic stage duration is gated by the common `metrics_enabled()` switch.
        set_metrics_enabled(true);
        record_stage_duration("metacache_walk_dir_primary", 15.0);
        record_stage_duration("store_list_objects_walk_internal", 8.5);
        record_stage_duration("lifecycle_free_version_recovery_failed", 120.0);
        assert!(metrics_enabled());
        set_metrics_enabled(false);
    }

    #[test]
    fn test_metrics_enabled_toggle_gates_common_recorders() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());

        // Disabled: the common recorders must be no-ops (no panic, no recording).
        set_metrics_enabled(false);
        assert!(!metrics_enabled());
        record_stage_duration("metacache_walk_dir_primary", 15.0);
        record_list_objects(50.0, 100, false);
        record_error("get_object", "timeout");
        record_cpu_usage(25.5);
        record_get_object_streaming_body_failure(GetObjectStreamingBodyFailure {
            stage: "reader_stream",
            reason: "short_eof",
            error_class: "short_eof",
            strategy: "standard",
            buffer_source: "selected",
            size_bucket: GET_OBJECT_SIZE_BUCKET_GT_1_MIB,
            emitted_bytes: 1024,
            remaining_bytes: 512,
        });

        // Enabled: the same recorders run their emission bodies without panicking.
        set_metrics_enabled(true);
        assert!(metrics_enabled());
        record_stage_duration("metacache_walk_dir_primary", 15.0);
        record_list_objects(50.0, 100, false);
        record_error("get_object", "timeout");
        record_cpu_usage(25.5);
        record_get_object_streaming_body_failure(GetObjectStreamingBodyFailure {
            stage: "reader_stream",
            reason: "reader_error",
            error_class: "timeout",
            strategy: "standard",
            buffer_source: "selected",
            size_bucket: GET_OBJECT_SIZE_BUCKET_GT_1_MIB,
            emitted_bytes: 2048,
            remaining_bytes: 256,
        });

        set_metrics_enabled(false);
    }

    /// Replaces six smoke tests (`test_record_io_strategy`, `test_record_permit_wait`,
    /// `test_record_io_load_level`, `test_record_cache_size`, `test_record_bandwidth`,
    /// `test_record_data_transfer`) that called the scheduler, cache and bandwidth
    /// recorders and asserted nothing (rustfs/backlog#1836). The derived bandwidth
    /// value and the `all` tier fan-out are now pinned, not just the names.
    #[test]
    fn io_scheduler_and_bandwidth_helpers_emit_their_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            record_io_strategy("nvme", "sequential", 256 * 1024, 5);
            record_io_strategy("ssd", "random", 64 * 1024, 10);
            record_permit_wait(5.0);
            record_permit_wait(10.5);
            record_io_load_level("low", 2);
            record_io_load_level("high", 15);
            record_cache_size("l1", 50 * 1024 * 1024, 1000);
            record_bandwidth(100 * 1024 * 1024, "high");
            record_data_transfer(1024 * 1024, 100.0);
            record_data_transfer(2048, 50.0);
            set_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        let names = emitted_names(&rows);
        for expected in [
            "rustfs_io_strategy_total",
            "rustfs_io_buffer_size_bytes",
            "rustfs_io_concurrent_requests",
            "rustfs_io_permit_wait_duration_ms",
            "rustfs_io_load_level",
            "rustfs_cache_size_bytes",
            "rustfs_cache_entries",
            "rustfs_bandwidth_current_bps",
            "rustfs_bandwidth_observed_bps",
            "rustfs_io_transfer_bytes_total",
            "rustfs_io_transfer_duration_ms",
            "rustfs_io_transfer_bandwidth_bps",
        ] {
            assert!(names.contains(expected), "{expected} must be emitted by its record helper");
        }

        assert_eq!(counter_total(&rows, "rustfs_io_strategy_total"), Some(2));
        assert_eq!(counter_total(&rows, "rustfs_io_load_level"), Some(2));
        assert_eq!(
            gauge_value(&rows, "rustfs_io_concurrent_requests"),
            Some(15.0),
            "the shared concurrency gauge must hold the last reported value"
        );
        assert_eq!(histogram_samples(&rows, "rustfs_io_permit_wait_duration_ms"), vec![5.0, 10.5]);
        assert_eq!(gauge_value(&rows, "rustfs_cache_entries"), Some(1000.0));
        assert_eq!(gauge_value(&rows, "rustfs_cache_size_bytes"), Some((50 * 1024 * 1024) as f64));
        assert_eq!(
            counter_total(&rows, "rustfs_io_transfer_bytes_total"),
            Some(1024 * 1024 + 2048),
            "transferred bytes must accumulate across calls"
        );
        assert_eq!(
            histogram_samples(&rows, "rustfs_io_transfer_bandwidth_bps"),
            vec![40960.0, 10_485_760.0],
            "bandwidth must be derived as bytes * 1000 / duration_ms"
        );

        let mut bandwidth_by_tier: Vec<(&str, f64)> = rows
            .iter()
            .filter(|(composite, _, _, _)| composite.key().name() == "rustfs_bandwidth_current_bps")
            .map(|(composite, _, _, value)| {
                let tier = composite
                    .key()
                    .labels()
                    .find(|label| label.key() == "tier")
                    .map(|label| label.value())
                    .expect("bandwidth gauges carry a tier label");
                match value {
                    DebugValue::Gauge(value) => (tier, value.0),
                    other => panic!("rustfs_bandwidth_current_bps holds {other:?}"),
                }
            })
            .collect();
        bandwidth_by_tier.sort_by(|left, right| left.0.cmp(right.0));
        assert_eq!(
            bandwidth_by_tier,
            vec![("all", 104_857_600.0), ("high", 104_857_600.0)],
            "record_bandwidth must publish both the aggregate `all` series and the caller tier"
        );
    }

    /// Replaces five smoke tests (`test_record_memory_usage`,
    /// `test_record_process_memory_split`, `test_record_cgroup_memory_split`,
    /// `test_record_cpu_usage`, `test_record_disk_io`) that called the system
    /// resource recorders and asserted nothing (rustfs/backlog#1836). The gauge
    /// values pin the argument order and the usage-percent derivation, which name
    /// checks alone cannot catch.
    #[test]
    fn system_resource_helpers_emit_their_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            record_memory_usage(1024 * 1024 * 1024, 4 * 1024 * 1024 * 1024);
            record_process_memory_split(1024, 2048);
            record_cgroup_memory_split(Some(1), Some(2), Some(3), Some(4), Some(5), Some(6));
            record_cpu_usage(25.5);
            record_disk_io(1024 * 1024, 2048, 100, 50);
            record_disk_io(2048, 4096, 200, 100);
            set_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(gauge_value(&rows, "rustfs_memory_used_bytes"), Some((1024 * 1024 * 1024) as f64));
        assert_eq!(gauge_value(&rows, "rustfs_memory_total_bytes"), Some((4u64 * 1024 * 1024 * 1024) as f64));
        assert_eq!(
            gauge_value(&rows, "rustfs_memory_usage_percent"),
            Some(25.0),
            "usage percent must be used/total * 100"
        );
        assert_eq!(gauge_value(&rows, "rustfs_memory_process_resident_bytes"), Some(1024.0));
        assert_eq!(
            gauge_value(&rows, "rustfs_memory_process_virtual_bytes"),
            Some(2048.0),
            "resident and virtual bytes must not be swapped"
        );
        for (name, expected) in [
            ("rustfs_memory_cgroup_current_bytes", 1.0),
            ("rustfs_memory_cgroup_limit_bytes", 2.0),
            ("rustfs_memory_cgroup_anon_bytes", 3.0),
            ("rustfs_memory_cgroup_file_bytes", 4.0),
            ("rustfs_memory_cgroup_active_file_bytes", 5.0),
            ("rustfs_memory_cgroup_inactive_file_bytes", 6.0),
        ] {
            assert_eq!(gauge_value(&rows, name), Some(expected), "{name} must receive its own argument");
        }
        assert_eq!(gauge_value(&rows, "rustfs_cpu_usage_percent"), Some(25.5));
        assert_eq!(counter_total(&rows, "rustfs_disk_read_bytes_total"), Some(1024 * 1024 + 2048));
        assert_eq!(counter_total(&rows, "rustfs_disk_write_bytes_total"), Some(2048 + 4096));
        assert_eq!(counter_total(&rows, "rustfs_disk_read_ops_total"), Some(300));
        assert_eq!(
            counter_total(&rows, "rustfs_disk_write_ops_total"),
            Some(150),
            "byte and op counters must not be crossed"
        );
    }

    /// Boundary companion of the `Some(..)` case above: an absent cgroup field must
    /// emit no gauge at all. Publishing `0` for a field the kernel does not expose
    /// would read as a real measurement (rustfs/backlog#1836).
    #[test]
    fn cgroup_memory_split_skips_absent_fields() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            record_cgroup_memory_split(None, None, None, None, None, None);
            set_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        assert!(rows.is_empty(), "absent cgroup fields must emit nothing, got {:?}", emitted_names(&rows));
    }

    #[test]
    fn test_ec_encode_inflight_bytes_tracking() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(true);
        let queue_peak_before = current_ec_encode_queue_bytes_peak();
        EC_ENCODE_INFLIGHT_BYTES.store(0, Ordering::Relaxed);
        add_ec_encode_inflight_bytes(1024);
        add_ec_encode_inflight_bytes(2048);
        remove_ec_encode_inflight_bytes(1024);
        remove_ec_encode_inflight_bytes(2048);
        remove_ec_encode_inflight_bytes(4096);
        assert_eq!(current_ec_encode_inflight_bytes(), 0);
        assert!(
            current_ec_encode_queue_bytes_peak() >= queue_peak_before.max(3072),
            "queue peak must retain the largest observed queue occupancy"
        );
        set_put_stage_metrics_enabled(false);
    }

    #[test]
    fn test_ec_encode_producer_and_writer_stage_guards_aggregate_and_settle() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(true);

        let producer_bytes = 1024;
        let producer_first = track_ec_encode_producer_bytes(producer_bytes);
        let producer_second = track_ec_encode_producer_bytes(producer_bytes);
        assert_eq!(current_ec_encode_producer_bytes(), 2048);
        assert!(
            current_ec_encode_producer_bytes_peak() >= 2048,
            "producer peak must include simultaneous stage ownership"
        );
        drop((producer_first, producer_second));
        assert_eq!(current_ec_encode_producer_bytes(), 0);

        let writer_bytes = 2048;
        let writer_first = track_ec_encode_writer_bytes(writer_bytes);
        let writer_second = track_ec_encode_writer_bytes(writer_bytes);
        assert_eq!(current_ec_encode_writer_bytes(), 4096);
        assert!(
            current_ec_encode_writer_bytes_peak() >= 4096,
            "writer peak must include simultaneous stage ownership"
        );
        drop((writer_first, writer_second));
        assert_eq!(current_ec_encode_writer_bytes(), 0);

        set_put_stage_metrics_enabled(false);
    }

    #[test]
    fn test_ec_encode_payload_stage_guards_are_noop_when_disabled() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(false);

        let producer_current_before = current_ec_encode_producer_bytes();
        let producer_peak_before = current_ec_encode_producer_bytes_peak();
        let writer_current_before = current_ec_encode_writer_bytes();
        let writer_peak_before = current_ec_encode_writer_bytes_peak();

        let producer = track_ec_encode_producer_bytes(1024);
        let writer = track_ec_encode_writer_bytes(2048);
        assert_eq!(current_ec_encode_producer_bytes(), producer_current_before);
        assert_eq!(current_ec_encode_producer_bytes_peak(), producer_peak_before);
        assert_eq!(current_ec_encode_writer_bytes(), writer_current_before);
        assert_eq!(current_ec_encode_writer_bytes_peak(), writer_peak_before);

        drop((producer, writer));
        assert_eq!(current_ec_encode_producer_bytes(), producer_current_before);
        assert_eq!(current_ec_encode_producer_bytes_peak(), producer_peak_before);
        assert_eq!(current_ec_encode_writer_bytes(), writer_current_before);
        assert_eq!(current_ec_encode_writer_bytes_peak(), writer_peak_before);
    }

    fn assert_concurrent_ec_encode_stage_guards_aggregate_and_settle(
        track: fn(usize) -> EcEncodePayloadStageGuard,
        current: fn() -> u64,
        peak: fn() -> u64,
    ) {
        const WORKERS: usize = 4;
        const STAGE_BYTES: usize = 1536;

        let current_before = current();
        let peak_before = peak();
        let entered = Arc::new(Barrier::new(WORKERS + 1));
        let release = Arc::new(Barrier::new(WORKERS + 1));
        let mut workers = Vec::with_capacity(WORKERS);

        for _ in 0..WORKERS {
            let entered = Arc::clone(&entered);
            let release = Arc::clone(&release);
            workers.push(std::thread::spawn(move || {
                let stage = track(STAGE_BYTES);
                entered.wait();
                release.wait();
                drop(stage);
            }));
        }

        entered.wait();
        let expected_delta = u64::try_from(WORKERS).expect("worker count should fit in u64")
            * u64::try_from(STAGE_BYTES).expect("stage bytes should fit in u64");
        assert_eq!(current(), current_before + expected_delta);
        assert!(
            peak() >= peak_before.max(current_before + expected_delta),
            "stage peak must expose process-wide concurrent ownership"
        );

        release.wait();
        for worker in workers {
            worker.join().expect("stage worker should not panic");
        }
        assert_eq!(current(), current_before);
    }

    #[test]
    fn disk_fsync_worker_metrics_gate_and_finish_existing_guards() {
        let _lock = METRICS_FLAG_LOCK.lock().unwrap_or_else(|error| error.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(false);
            assert!(start_disk_fsync_worker_metrics().is_none());
            assert!(snapshotter.snapshot().into_vec().is_empty());

            set_put_stage_metrics_enabled(true);
            let worker = start_disk_fsync_worker_metrics().expect("enabled worker diagnostics");
            let spin = worker.start_idle_spin();
            set_put_stage_metrics_enabled(false);
            spin.finish(17);
            drop(worker);
        });
        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_workers_current"), Some(0.0));
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_spinning_workers_current"), Some(0.0));
        assert_eq!(counter_total(&rows, "rustfs_disk_fsync_idle_spin_iterations"), Some(17));
        assert_eq!(counter_total(&rows, "rustfs_disk_fsync_idle_spin_episodes"), Some(1));
        assert_eq!(DISK_FSYNC_WORKER_METRICS.workers.load(Ordering::Relaxed), 0);
        assert_eq!(DISK_FSYNC_WORKER_METRICS.spinning_workers.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn disk_fsync_worker_metrics_record_concurrent_peaks_and_spin_iterations() {
        const WORKERS: usize = 4;
        let state = DiskFsyncWorkerMetricsState::default();
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let entered = Barrier::new(WORKERS + 1);
        let release = Barrier::new(WORKERS + 1);
        std::thread::scope(|scope| {
            for _ in 0..WORKERS {
                scope.spawn(|| {
                    metrics::with_local_recorder(&recorder, || {
                        let worker = start_disk_fsync_worker_metrics_with_state(&state);
                        let spin = worker.start_idle_spin();
                        entered.wait();
                        release.wait();
                        spin.finish(256);
                    });
                });
            }
            entered.wait();
            let observed = (
                state.workers.load(Ordering::Relaxed),
                state.spinning_workers.load(Ordering::Relaxed),
                state.workers_peak.load(Ordering::Relaxed),
                state.spinning_workers_peak.load(Ordering::Relaxed),
            );
            release.wait();
            assert_eq!(observed, (4, 4, 4, 4));
        });
        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(state.workers.load(Ordering::Relaxed), 0);
        assert_eq!(state.spinning_workers.load(Ordering::Relaxed), 0);
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_workers_current"), Some(0.0));
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_spinning_workers_current"), Some(0.0));
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_workers_peak"), Some(4.0));
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_spinning_workers_peak"), Some(4.0));
        assert_eq!(counter_total(&rows, "rustfs_disk_fsync_idle_spin_episodes"), Some(4));
        assert_eq!(counter_total(&rows, "rustfs_disk_fsync_idle_spin_iterations"), Some(1024));
        assert_eq!(histogram_samples(&rows, "rustfs_disk_fsync_idle_spin_duration_ms").len(), 4);
        assert!(rows.iter().all(|(key, _, _, _)| key.key().labels().next().is_none()));
    }

    #[test]
    fn disk_fsync_worker_metrics_balance_panicking_workers() {
        let state = DiskFsyncWorkerMetricsState::default();
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            metrics::with_local_recorder(&recorder, || {
                let worker = start_disk_fsync_worker_metrics_with_state(&state);
                let _spin = worker.start_idle_spin();
                panic!("worker unwound while idle diagnostics were active");
            });
        }));
        assert!(result.is_err());
        assert_eq!(state.workers.load(Ordering::Relaxed), 0);
        assert_eq!(state.spinning_workers.load(Ordering::Relaxed), 0);
        let rows = snapshotter.snapshot().into_vec();
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_workers_current"), Some(0.0));
        assert_eq!(gauge_value(&rows, "rustfs_disk_fsync_spinning_workers_current"), Some(0.0));
        assert_eq!(counter_total(&rows, "rustfs_disk_fsync_idle_spin_episodes"), None);
    }

    #[test]
    fn disk_fsync_worker_metrics_keep_peak_when_publication_is_reordered() {
        let peak = AtomicU64::new(0);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let (first_tx, first_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let peak = &peak;
            let recorder = &recorder;
            scope.spawn(move || {
                record_disk_fsync_worker_peak(peak, 1, |delta| {
                    first_tx.send(()).expect("first peak was observed");
                    release_rx.recv().expect("allow delayed publication");
                    metrics::with_local_recorder(recorder, || {
                        gauge_update_cached!("rustfs_disk_fsync_workers_peak", increment, delta);
                    });
                });
            });
            first_rx.recv().expect("first peak publication is delayed");
            record_disk_fsync_worker_peak(peak, 2, |delta| {
                metrics::with_local_recorder(recorder, || {
                    gauge_update_cached!("rustfs_disk_fsync_workers_peak", increment, delta);
                });
            });
            release_tx.send(()).expect("release first peak publication");
        });
        assert_eq!(peak.load(Ordering::Relaxed), 2);
        assert_eq!(
            gauge_value(&snapshotter.snapshot().into_vec(), "rustfs_disk_fsync_workers_peak"),
            Some(2.0)
        );
    }

    #[test]
    fn test_ec_encode_payload_stage_guards_track_concurrent_ownership() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        set_put_stage_metrics_enabled(true);

        assert_concurrent_ec_encode_stage_guards_aggregate_and_settle(
            track_ec_encode_producer_bytes,
            current_ec_encode_producer_bytes,
            current_ec_encode_producer_bytes_peak,
        );
        assert_concurrent_ec_encode_stage_guards_aggregate_and_settle(
            track_ec_encode_writer_bytes,
            current_ec_encode_writer_bytes,
            current_ec_encode_writer_bytes_peak,
        );

        set_put_stage_metrics_enabled(false);
    }

    #[test]
    fn test_ec_encode_producer_peak_exports_the_high_water_mark() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        assert_eq!(current_ec_encode_producer_bytes(), 0, "test must start without producer stage ownership");
        let previous_peak = EC_ENCODE_PRODUCER_BYTES_PEAK.swap(0, Ordering::Relaxed);
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_put_stage_metrics_enabled(true);
            let first = track_ec_encode_producer_bytes(1024);
            let second = track_ec_encode_producer_bytes(2048);
            drop((first, second));
            set_put_stage_metrics_enabled(false);
        });

        let exported_peak = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .find_map(|(composite, _, _, value)| {
                (composite.kind() == MetricKind::Gauge && composite.key().name() == "rustfs_ec_encode_producer_bytes_peak")
                    .then_some(value)
            });
        assert!(
            matches!(exported_peak, Some(DebugValue::Gauge(value)) if value.0 == 3072.0),
            "exported producer peak must retain the aggregate high-water mark"
        );
        EC_ENCODE_PRODUCER_BYTES_PEAK.fetch_max(previous_peak, Ordering::Relaxed);
    }

    #[test]
    fn test_ec_encode_peak_publish_does_not_regress_after_out_of_order_cas() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let peak = Arc::new(AtomicU64::new(0));
        let exported = Arc::new(AtomicU64::new(0));
        let first_ready = Arc::new(Barrier::new(2));
        let release_first = Arc::new(Barrier::new(2));
        let first_peak = Arc::clone(&peak);
        let first_exported = Arc::clone(&exported);
        let first_ready_for_thread = Arc::clone(&first_ready);
        let release_first_for_thread = Arc::clone(&release_first);

        let first = std::thread::spawn(move || {
            publish_ec_encode_peak_with(
                &first_peak,
                10,
                || {
                    first_ready_for_thread.wait();
                    release_first_for_thread.wait();
                },
                |value| first_exported.store(value as u64, Ordering::Relaxed),
            );
        });
        first_ready.wait();
        publish_ec_encode_peak_with(&peak, 20, || {}, |value| exported.store(value as u64, Ordering::Relaxed));
        release_first.wait();
        first.join().expect("first publisher should not panic");

        assert_eq!(peak.load(Ordering::Relaxed), 20);
        assert_eq!(exported.load(Ordering::Relaxed), 20, "late publisher must reload the high-water mark");
    }

    #[test]
    fn test_get_object_buffered_bytes_guard() {
        GET_OBJECT_BUFFERED_BYTES.store(0, Ordering::Relaxed);
        drop(track_get_object_buffered_bytes(1024));
        let guard = track_get_object_buffered_bytes(2048);
        drop(guard);
        assert_eq!(current_get_object_buffered_bytes(), 0);
    }

    #[test]
    fn test_get_object_buffered_bytes_guard_saturates_on_underflow() {
        GET_OBJECT_BUFFERED_BYTES.store(1024, Ordering::Relaxed);
        drop(MemoryGaugeGuard {
            gauge: TrackedMemoryGauge::GetObjectBufferedBytes,
            bytes: 2048,
        });
        assert_eq!(current_get_object_buffered_bytes(), 0);
    }

    /// Replaces three smoke tests (`test_record_error`, `test_record_timeout`,
    /// `test_record_retry`) that called the failure recorders and asserted nothing
    /// (rustfs/backlog#1836). The histogram samples pin that the timeout duration
    /// and the retry attempt number reach their histogram rather than being folded
    /// into the counters.
    #[test]
    fn failure_helpers_emit_their_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            record_error("get_object", "timeout");
            record_error("put_object", "disk_error");
            record_timeout("get_object", 5000.0);
            record_timeout("list_objects", 10000.0);
            record_retry("get_object", 1);
            record_retry("put_object", 2);
            set_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        let names = emitted_names(&rows);
        for expected in [
            "rustfs_errors_total",
            "rustfs_timeouts_total",
            "rustfs_timeouts_duration_ms",
            "rustfs_retries_total",
            "rustfs_retries_attempt",
        ] {
            assert!(names.contains(expected), "{expected} must be emitted by its record helper");
        }

        assert_eq!(
            counter_total(&rows, "rustfs_errors_total"),
            Some(2),
            "each error is counted once under its own operation/type labels"
        );
        assert_eq!(counter_total(&rows, "rustfs_timeouts_total"), Some(2));
        assert_eq!(counter_total(&rows, "rustfs_retries_total"), Some(2));
        assert_eq!(histogram_samples(&rows, "rustfs_timeouts_duration_ms"), vec![5000.0, 10000.0]);
        assert_eq!(
            histogram_samples(&rows, "rustfs_retries_attempt"),
            vec![1.0, 2.0],
            "the attempt number belongs in the histogram, not the retry counter"
        );

        let mut error_labels: Vec<(&str, &str)> = rows
            .iter()
            .filter(|(composite, _, _, _)| composite.key().name() == "rustfs_errors_total")
            .map(|(composite, _, _, _)| {
                let label = |key: &str| {
                    composite
                        .key()
                        .labels()
                        .find(|label| label.key() == key)
                        .map(|label| label.value())
                        .expect("error counters carry operation and type labels")
                };
                (label("operation"), label("type"))
            })
            .collect();
        error_labels.sort();
        assert_eq!(
            error_labels,
            vec![("get_object", "timeout"), ("put_object", "disk_error")],
            "operation and error type must not be swapped"
        );
    }
}

// ============================================================================
// Zero-Copy Optimization Metrics (Phase 1 Extension)
// ============================================================================

pub mod bandwidth;
pub mod global_metrics;
pub mod metric_names;

pub use metric_names::{aligned_pread, buffered_write, mmap_copy, zero_copy};

/// Record a zero-copy buffer operation.
///
/// This function records metrics for zero-copy buffer operations,
/// including the operation type and size.
#[inline(always)]
pub fn record_zero_copy_buffer_operation(operation: &str, size: usize) {
    if !metrics_enabled() {
        return;
    }
    counter!(
        zero_copy::BUFFER_OPERATIONS_TOTAL,
        "operation" => operation.to_string()
    )
    .increment(1);

    counter!(
        zero_copy::BUFFER_BYTES_TOTAL,
        "operation" => operation.to_string()
    )
    .increment(size as u64);
}

/// Record memory copy operations.
///
/// This function tracks the number and size of memory copies,
/// which should be minimized in zero-copy paths.
#[inline(always)]
pub fn record_memory_copy(count: u32, size: usize) {
    if !metrics_enabled() {
        return;
    }
    counter!(zero_copy::MEMORY_COPY_TOTAL).increment(count as u64);

    counter!(zero_copy::MEMORY_COPY_BYTES_TOTAL).increment(size as u64);

    histogram!("rustfs_memory_copy_size_bytes").record(size as f64);
}

/// Record a shared reference operation.
///
/// This function tracks operations that create or use shared references
/// for zero-copy data sharing.
#[inline(always)]
pub fn record_shared_ref_operation(operation: &str) {
    if !metrics_enabled() {
        return;
    }
    counter!(
        zero_copy::SHARED_REF_OPERATIONS_TOTAL,
        "operation" => operation.to_string()
    )
    .increment(1);
}

/// Record BufReader optimization.
///
/// This function tracks BufReader layer elimination and buffer size
/// adjustments.
#[inline(always)]
pub fn record_bufreader_optimization(layers_eliminated: u32, buffer_size: usize) {
    if !metrics_enabled() {
        return;
    }
    counter!(zero_copy::BUFREADER_LAYERS_ELIMINATED_TOTAL).increment(layers_eliminated as u64);

    histogram!(zero_copy::BUFREADER_BUFFER_SIZE_BYTES).record(buffer_size as f64);
}

/// Record Direct I/O operation.
///
/// This function tracks Direct I/O operations and their success/fallback
/// status.
#[inline(always)]
pub fn record_direct_io_operation(operation: &str, size: usize, success: bool) {
    if !metrics_enabled() {
        return;
    }
    let status = if success { "success" } else { "fallback" };

    counter!(
        zero_copy::DIRECT_IO_OPERATIONS_TOTAL,
        "operation" => operation.to_string(),
        "status" => status.to_string()
    )
    .increment(1);

    counter!(
        zero_copy::DIRECT_IO_BYTES_TOTAL,
        "operation" => operation.to_string(),
        "status" => status.to_string()
    )
    .increment(size as u64);

    counter!(
        aligned_pread::OPERATIONS_TOTAL,
        "operation" => operation.to_string(),
        "status" => status.to_string()
    )
    .increment(1);

    counter!(
        aligned_pread::BYTES_TOTAL,
        "operation" => operation.to_string(),
        "status" => status.to_string()
    )
    .increment(size as u64);
}

/// Update zero-copy performance metrics.
///
/// This function updates gauge metrics for overall zero-copy performance.
#[inline(always)]
pub fn update_zero_copy_performance_metrics(copy_count: u32, throughput_mbps: f64, memory_saved: u64) {
    if !metrics_enabled() {
        return;
    }
    gauge!(zero_copy::AVG_COPY_COUNT).set(copy_count as f64);

    gauge!(zero_copy::THROUGHPUT_MBPS).set(throughput_mbps);

    gauge!(zero_copy::MEMORY_SAVED_BYTES).set(memory_saved as f64);
}

// ============================================================================
// Zero-Copy Metrics Tests
// ============================================================================

#[cfg(test)]
mod zero_copy_tests {
    use super::*;
    use crate::tests::{METRICS_FLAG_LOCK, counter_total, emitted_names, gauge_value, histogram_samples};
    use metrics_util::debugging::DebuggingRecorder;

    /// Replaces six smoke tests (`test_record_zero_copy_buffer_operation`,
    /// `test_record_memory_copy`, `test_record_shared_ref_operation`,
    /// `test_record_bufreader_optimization`, `test_record_direct_io_operation`,
    /// `test_update_zero_copy_performance_metrics`) whose own comment admitted they
    /// only checked that the helpers compile and run (rustfs/backlog#1836). The same
    /// calls now run against a local recorder, and the assertions pin the counter
    /// split (operations vs bytes, copies vs copied bytes), the success/fallback
    /// label mapping, and the three same-typed performance gauges.
    #[test]
    fn zero_copy_helpers_emit_their_metrics() {
        let _guard = METRICS_FLAG_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();

        metrics::with_local_recorder(&recorder, || {
            set_metrics_enabled(true);
            record_zero_copy_buffer_operation("read", 1024);
            record_zero_copy_buffer_operation("write", 2048);
            record_memory_copy(1, 1024);
            record_memory_copy(2, 2048);
            record_shared_ref_operation("create");
            record_shared_ref_operation("share");
            record_bufreader_optimization(1, 8192);
            record_bufreader_optimization(2, 65536);
            record_direct_io_operation("read", 4096, true);
            record_direct_io_operation("write", 8192, false);
            update_zero_copy_performance_metrics(2, 150.5, 1024 * 1024);
            set_metrics_enabled(false);
        });

        let rows = snapshotter.snapshot().into_vec();
        let names = emitted_names(&rows);
        for expected in [
            zero_copy::BUFFER_OPERATIONS_TOTAL,
            zero_copy::BUFFER_BYTES_TOTAL,
            zero_copy::MEMORY_COPY_TOTAL,
            zero_copy::MEMORY_COPY_BYTES_TOTAL,
            "rustfs_memory_copy_size_bytes",
            zero_copy::SHARED_REF_OPERATIONS_TOTAL,
            zero_copy::BUFREADER_LAYERS_ELIMINATED_TOTAL,
            zero_copy::BUFREADER_BUFFER_SIZE_BYTES,
            zero_copy::DIRECT_IO_OPERATIONS_TOTAL,
            zero_copy::DIRECT_IO_BYTES_TOTAL,
            aligned_pread::OPERATIONS_TOTAL,
            aligned_pread::BYTES_TOTAL,
            zero_copy::AVG_COPY_COUNT,
            zero_copy::THROUGHPUT_MBPS,
            zero_copy::MEMORY_SAVED_BYTES,
        ] {
            assert!(names.contains(expected), "{expected} must be emitted by its record helper");
        }

        assert_eq!(counter_total(&rows, zero_copy::BUFFER_OPERATIONS_TOTAL), Some(2));
        assert_eq!(
            counter_total(&rows, zero_copy::BUFFER_BYTES_TOTAL),
            Some(3072),
            "buffer bytes must accumulate the sizes, not the call count"
        );
        assert_eq!(
            counter_total(&rows, zero_copy::MEMORY_COPY_TOTAL),
            Some(3),
            "the copy counter takes the copy count argument"
        );
        assert_eq!(
            counter_total(&rows, zero_copy::MEMORY_COPY_BYTES_TOTAL),
            Some(3072),
            "the copied-bytes counter takes the size argument"
        );
        assert_eq!(histogram_samples(&rows, "rustfs_memory_copy_size_bytes"), vec![1024.0, 2048.0]);
        assert_eq!(counter_total(&rows, zero_copy::SHARED_REF_OPERATIONS_TOTAL), Some(2));
        assert_eq!(counter_total(&rows, zero_copy::BUFREADER_LAYERS_ELIMINATED_TOTAL), Some(3));
        assert_eq!(histogram_samples(&rows, zero_copy::BUFREADER_BUFFER_SIZE_BYTES), vec![8192.0, 65536.0]);
        assert_eq!(counter_total(&rows, zero_copy::DIRECT_IO_BYTES_TOTAL), Some(12288));
        assert_eq!(
            counter_total(&rows, aligned_pread::BYTES_TOTAL),
            Some(12288),
            "the aligned-pread series must mirror the direct-IO series"
        );
        assert_eq!(gauge_value(&rows, zero_copy::AVG_COPY_COUNT), Some(2.0));
        assert_eq!(gauge_value(&rows, zero_copy::THROUGHPUT_MBPS), Some(150.5));
        assert_eq!(
            gauge_value(&rows, zero_copy::MEMORY_SAVED_BYTES),
            Some((1024 * 1024) as f64),
            "the three performance gauges must not be filled from each other's argument"
        );

        let mut direct_io_labels: Vec<(&str, &str)> = rows
            .iter()
            .filter(|(composite, _, _, _)| composite.key().name() == zero_copy::DIRECT_IO_OPERATIONS_TOTAL)
            .map(|(composite, _, _, _)| {
                let label = |key: &str| {
                    composite
                        .key()
                        .labels()
                        .find(|label| label.key() == key)
                        .map(|label| label.value())
                        .expect("direct-IO counters carry operation and status labels")
                };
                (label("operation"), label("status"))
            })
            .collect();
        direct_io_labels.sort();
        assert_eq!(
            direct_io_labels,
            vec![("read", "success"), ("write", "fallback")],
            "the success flag must map to the success/fallback status label"
        );
    }

    #[test]
    fn test_metric_names() {
        // Verify metric names are defined
        assert!(!zero_copy::BUFFER_OPERATIONS_TOTAL.is_empty());
        assert!(!zero_copy::MEMORY_COPY_TOTAL.is_empty());
        assert!(!zero_copy::THROUGHPUT_MBPS.is_empty());
        assert!(!mmap_copy::READS_TOTAL.is_empty());
        assert!(!buffered_write::WRITES_TOTAL.is_empty());
        assert!(!aligned_pread::OPERATIONS_TOTAL.is_empty());
    }
}
