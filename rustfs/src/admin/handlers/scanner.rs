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

pub(super) mod control_v5;
pub(super) mod reset_v5;

use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::handlers::realtime::cluster_scanner;
use crate::admin::handlers::supervise_admin_mutation;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    app_context_from_envelope, current_app_context, current_object_store_handle_for_context, current_scanner_metrics_report,
    object_store_from_envelope,
};
use crate::admin::service::config::StorageClassMutationCheck;
use crate::admin::service::config_transaction::{ConfigConvergence, ConfigTransactionError, ServerConfigTransactionClient};
use crate::admin::storage_api::ScannerDataMovementPauseStatus;
use crate::admin::storage_api::contract::bucket::BucketOptions;
use crate::admin::storage_api::data_usage::{
    load_admin_data_usage_from_backend_cached, load_bucket_scan_progress_for_admin_checked,
};
use crate::admin::storage_api::runtime::ECStore;
use crate::module_switches::{ENV_SCANNER_ENABLED, scanner_enabled_from_env};
use crate::runtime_sources::{AppContext, ServerContextSlot};
use crate::server::ADMIN_PREFIX;
use chrono::Utc;
use futures::future::BoxFuture;
use http::header::CONTENT_TYPE;
use http::{HeaderMap, HeaderValue};
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_config::server_config::Config as ServerConfig;
use rustfs_config::{
    DEFAULT_DELIMITER, ENV_SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC, ENV_SCANNER_DISK_IO_BUDGET_IOPS,
    ENV_SCANNER_MAX_CONCURRENT_DISK_SCANS, ENV_SCANNER_MAX_CONCURRENT_SET_SCANS, ENV_SCANNER_SPEED, ENV_SCANNER_WALKERS_PER_DISK,
    MAX_ADMIN_REQUEST_BODY_SIZE, MAX_SCANNER_WALKERS_PER_DISK, SCANNER_CYCLE, SCANNER_DELAY,
    SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC, SCANNER_DISK_IO_BUDGET_IOPS, SCANNER_MAX_CONCURRENT_DISK_SCANS,
    SCANNER_MAX_CONCURRENT_SET_SCANS, SCANNER_MAX_WAIT, SCANNER_SPEED, SCANNER_START_DELAY, SCANNER_SUB_SYS,
    SCANNER_WALKERS_PER_DISK, ScannerSpeed,
};
use rustfs_credentials::Credentials;
use rustfs_data_usage::{BucketScanProgress, BucketScanStage, BucketScanWindow, DataUsageInfo};
use rustfs_madmin::heal_commands::DeleteRecoveryRuntimeStatus;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_scanner::runtime_config::{ScannerRuntimeConfigSource, ScannerRuntimeConfigStatus, ScannerRuntimeConfigValue};
use rustfs_scanner::sleeper::ScannerIoBudgetLimit;
#[cfg(test)]
use rustfs_scanner_metrics::metrics::ScannerLifecycleTransitionSnapshot;
use rustfs_scanner_metrics::metrics::{ScannerLifecycleExpirySnapshot, ScannerMaintenanceControlSnapshot, ScannerMetricsReport};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::future::Future;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

const JSON_CONTENT_TYPE: &str = "application/json";
const PAUSE_BACKLOG_STATUS_TIMEOUT: Duration = Duration::from_secs(1);
const SCANNER_BUCKET_LIST_TIMEOUT: Duration = Duration::from_secs(2);
const SCANNER_USAGE_LOAD_TIMEOUT: Duration = Duration::from_secs(3);
const SCANNER_PROGRESS_LOAD_TIMEOUT: Duration = Duration::from_secs(6);

#[derive(Debug, Serialize)]
struct ScannerStatusResponse {
    enabled: bool,
    disabled_reason: Option<String>,
    freshness: ScannerFreshnessStatus,
    metrics: ScannerMetricsReport,
    cycle_schedule: rustfs_scanner::ScannerCycleScheduleStatus,
    runtime_config: rustfs_scanner::runtime_config::ScannerRuntimeConfigStatus,
    cycle_recovery: rustfs_scanner::ScannerCycleRecoveryStatus,
    bitrot: rustfs_scanner::ScannerBitrotStatus,
    disk_io_budget: Vec<rustfs_scanner::ScannerDiskIoBudgetStatus>,
    data_movement_pause: ScannerDataMovementPauseStatus,
    pause_backlog: rustfs_scanner::ScannerPauseBacklogStatus,
    catch_up_estimate: ScannerCatchUpEstimate,
    heal_observation: rustfs_scanner::ScannerHealObservationStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    delete_recovery_status: Option<DeleteRecoveryRuntimeStatus>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScannerCycleResetRequest {
    mode: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScannerUsageStateResetRequest {
    mode: String,
    #[serde(default, rename = "async")]
    async_intent: bool,
    #[serde(default)]
    idempotency_key: Option<String>,
}

#[derive(Debug, Serialize)]
struct ScannerRecoveryIntentResponse {
    status: &'static str,
    action: String,
    mode: String,
    intent_id: String,
    state: String,
    actor_sha256: String,
    idempotency_key_sha256: String,
    request_sha256: String,
    accepted_at_unix_secs: u64,
}

#[derive(Debug, Serialize)]
struct ScannerRecoveryIntentConflictResponse {
    status: &'static str,
    intent_id: String,
    state: String,
}

#[derive(Debug, Serialize)]
struct ScannerFreshnessStatus {
    state: &'static str,
    last_cycle_end_unix_secs: u64,
    max_expected_age_seconds: u64,
    reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
struct ScannerCatchUpEstimate {
    estimated: bool,
    movement_work_items: u64,
    dirty_usage_buckets: u64,
    discovered_expiry_items: u64,
    discovered_transition_items: u64,
    undiscovered_ilm_items_known: bool,
    usage_baseline_unix_secs: u64,
}

#[derive(Debug, Serialize)]
struct IlmExpiryStatusResponse {
    enabled: bool,
    disabled_reason: Option<String>,
    freshness: ScannerFreshnessStatus,
    lifecycle_expiry: ScannerLifecycleExpirySnapshot,
    maintenance_control: ScannerMaintenanceControlSnapshot,
    current_cycle_lifecycle_expiry_actions: u64,
    last_cycle_lifecycle_expiry_actions: u64,
    data_movement_pause: ScannerDataMovementPauseStatus,
    pause_backlog: rustfs_scanner::ScannerPauseBacklogStatus,
    catch_up_estimate: ScannerCatchUpEstimate,
}

fn scanner_catch_up_estimate(
    pause: &ScannerDataMovementPauseStatus,
    backlog: &rustfs_scanner::ScannerPauseBacklogStatus,
    metrics: &ScannerMetricsReport,
) -> ScannerCatchUpEstimate {
    // A confirmed missing ledger is empty; a failed read does not establish that.
    let backlog_observed = backlog.error.is_none() && (backlog.durable || backlog.persistence_state == "missing");
    ScannerCatchUpEstimate {
        estimated: !backlog_observed || pause.paused || backlog.phase != rustfs_scanner::ScannerPauseBacklogPhase::Idle,
        movement_work_items: pause.movement_backlog_work_items.max(backlog.movement_work_items),
        dirty_usage_buckets: metrics.usage_freshness.dirty_pending_buckets.max(backlog.dirty_usage_buckets),
        discovered_expiry_items: metrics
            .lifecycle_expiry
            .current_queued
            .saturating_add(metrics.lifecycle_expiry.current_active)
            .max(backlog.discovered_expiry_items),
        discovered_transition_items: metrics
            .lifecycle_transition
            .current_queued
            .saturating_add(metrics.lifecycle_transition.current_active)
            .saturating_add(metrics.lifecycle_transition.compensation_pending)
            .saturating_add(metrics.lifecycle_transition.compensation_running)
            .max(backlog.discovered_transition_items),
        undiscovered_ilm_items_known: backlog_observed && !pause.paused && !backlog.pending_full_scan,
        usage_baseline_unix_secs: metrics.usage_freshness.last_durable_success_unix_secs,
    }
}

fn unavailable_pause_backlog(error: &str) -> rustfs_scanner::ScannerPauseBacklogStatus {
    rustfs_scanner::ScannerPauseBacklogStatus {
        persistence_state: "unavailable".to_string(),
        alerting: true,
        alert_reasons: vec![rustfs_scanner::ScannerPauseBacklogAlertReason::PersistenceUnavailable],
        thresholds: rustfs_scanner::ScannerPauseBacklogThresholds::default(),
        error: Some(error.to_string()),
        ..Default::default()
    }
}

async fn pause_backlog_status_with_deadline(
    read: impl Future<Output = rustfs_scanner::ScannerPauseBacklogStatus>,
) -> rustfs_scanner::ScannerPauseBacklogStatus {
    // Live status remains useful while one of the durable ledger replicas is slow.
    match tokio::time::timeout(PAUSE_BACKLOG_STATUS_TIMEOUT, read).await {
        Ok(status) => status,
        Err(_) => unavailable_pause_backlog("scanner pause backlog read timed out"),
    }
}

fn scanner_disabled_reason(enabled: bool) -> Option<String> {
    (!enabled).then(|| format!("disabled by {ENV_SCANNER_ENABLED}"))
}

fn scanner_freshness_status(
    metrics: &ScannerMetricsReport,
    runtime_config: &rustfs_scanner::runtime_config::ScannerRuntimeConfigStatus,
    effective_cycle_interval_seconds: u64,
) -> ScannerFreshnessStatus {
    const FRESHNESS_MULTIPLIER: u64 = 2;

    let expected_cycle_interval_seconds = runtime_config
        .cycle_interval_seconds
        .value
        .max(effective_cycle_interval_seconds);
    let max_expected_age_seconds = expected_cycle_interval_seconds.saturating_mul(FRESHNESS_MULTIPLIER);
    if metrics.last_cycle_end_unix_secs == 0 {
        return ScannerFreshnessStatus {
            state: "unknown",
            last_cycle_end_unix_secs: 0,
            max_expected_age_seconds,
            reason: Some("no completed cycle recorded"),
        };
    }

    let now = Utc::now().timestamp().max(0) as u64;
    let age = now.saturating_sub(metrics.last_cycle_end_unix_secs);
    if max_expected_age_seconds > 0 && age > max_expected_age_seconds {
        return ScannerFreshnessStatus {
            state: "stale",
            last_cycle_end_unix_secs: metrics.last_cycle_end_unix_secs,
            max_expected_age_seconds,
            reason: Some("last cycle is older than freshness window"),
        };
    }

    ScannerFreshnessStatus {
        state: "fresh",
        last_cycle_end_unix_secs: metrics.last_cycle_end_unix_secs,
        max_expected_age_seconds,
        reason: None,
    }
}

fn effective_scanner_freshness_interval_seconds(
    cycle_schedule: &rustfs_scanner::ScannerCycleScheduleStatus,
    pause_backlog: &rustfs_scanner::ScannerPauseBacklogStatus,
) -> u64 {
    let mut effective = cycle_schedule.effective_interval_seconds();
    // Follower nodes do not populate the process-local leader cycle schedule,
    // so reflect the durable catch-up pacing interval while healthy post-pause
    // catch-up is actively pacing cycles (never widening stale windows when
    // catch-up is rate-limited, retry-exhausted, or degraded).
    if pause_backlog.error.is_none()
        && pause_backlog.durable
        && pause_backlog.phase == rustfs_scanner::ScannerPauseBacklogPhase::CatchingUp
        && !pause_backlog.rate_limited
        && !pause_backlog.retry_exhausted
    {
        effective = effective.max(pause_backlog.thresholds.catch_up_min_interval_seconds);
    }
    effective
}

fn scanner_status_response(
    enabled: bool,
    metrics: ScannerMetricsReport,
    runtime_config: rustfs_scanner::runtime_config::ScannerRuntimeConfigStatus,
    cycle_schedule: rustfs_scanner::ScannerCycleScheduleStatus,
    data_movement_pause: ScannerDataMovementPauseStatus,
    pause_backlog: rustfs_scanner::ScannerPauseBacklogStatus,
    delete_recovery_status: Option<DeleteRecoveryRuntimeStatus>,
) -> ScannerStatusResponse {
    let effective_interval_seconds = effective_scanner_freshness_interval_seconds(&cycle_schedule, &pause_backlog);
    let freshness = scanner_freshness_status(&metrics, &runtime_config, effective_interval_seconds);
    let catch_up_estimate = scanner_catch_up_estimate(&data_movement_pause, &pause_backlog, &metrics);
    ScannerStatusResponse {
        enabled,
        disabled_reason: scanner_disabled_reason(enabled),
        freshness,
        metrics,
        cycle_schedule,
        runtime_config,
        cycle_recovery: rustfs_scanner::scanner::scanner_cycle_recovery_status(),
        bitrot: rustfs_scanner::scanner_bitrot_status(),
        disk_io_budget: rustfs_scanner::scanner_disk_io_budget_status(),
        data_movement_pause,
        pause_backlog,
        catch_up_estimate,
        heal_observation: rustfs_scanner::scanner_heal_observation_status(),
        delete_recovery_status,
    }
}

fn ilm_expiry_status_response(
    enabled: bool,
    metrics: ScannerMetricsReport,
    runtime_config: rustfs_scanner::runtime_config::ScannerRuntimeConfigStatus,
    cycle_schedule: rustfs_scanner::ScannerCycleScheduleStatus,
    data_movement_pause: ScannerDataMovementPauseStatus,
    pause_backlog: rustfs_scanner::ScannerPauseBacklogStatus,
) -> IlmExpiryStatusResponse {
    let effective_interval_seconds = effective_scanner_freshness_interval_seconds(&cycle_schedule, &pause_backlog);
    let freshness = scanner_freshness_status(&metrics, &runtime_config, effective_interval_seconds);
    let catch_up_estimate = scanner_catch_up_estimate(&data_movement_pause, &pause_backlog, &metrics);
    IlmExpiryStatusResponse {
        enabled,
        disabled_reason: scanner_disabled_reason(enabled),
        freshness,
        lifecycle_expiry: metrics.lifecycle_expiry,
        maintenance_control: metrics.maintenance_control,
        current_cycle_lifecycle_expiry_actions: metrics.current_cycle_lifecycle_expiry_actions,
        last_cycle_lifecycle_expiry_actions: metrics.last_cycle_lifecycle_expiry_actions,
        data_movement_pause,
        pause_backlog,
        catch_up_estimate,
    }
}

#[derive(Debug, Serialize)]
struct ScannerBucketProgress {
    total: usize,
    completed: usize,
    active: usize,
    remaining: usize,
}

#[derive(Debug, Serialize)]
struct ScannerObjectProgress {
    scanned: Option<u64>,
    estimated_total: Option<u64>,
    estimated_remaining: Option<u64>,
    observed_rate_per_second: Option<f64>,
}

#[derive(Debug, Serialize)]
struct ScannerEtaEstimate {
    state: &'static str,
    seconds: Option<u64>,
    reason: Option<&'static str>,
}

#[derive(Debug, Serialize)]
struct ScannerProgressAttempt {
    cycle: u64,
    result: String,
    partial_reason: Option<String>,
    duration_seconds: f64,
}

#[derive(Debug, Serialize)]
struct ScannerProgressResponse {
    enabled: bool,
    disabled_reason: Option<String>,
    state: &'static str,
    cycle: Option<u64>,
    started_at: Option<jiff::Timestamp>,
    sampled_at: jiff::Timestamp,
    nodes_total: usize,
    nodes_responded: usize,
    leader: Option<String>,
    last_attempt: Option<ScannerProgressAttempt>,
    last_success_at: Option<jiff::Timestamp>,
    buckets: Option<ScannerBucketProgress>,
    objects: ScannerObjectProgress,
    eta: ScannerEtaEstimate,
    checkpoint: Option<rustfs_madmin::metrics::ScannerCheckpointSample>,
}

#[derive(Debug, Default)]
struct ScannerBucketProgressLoad {
    buckets: Option<ScannerBucketProgress>,
    scanned_objects: Option<u64>,
    estimated_total_objects: Option<u64>,
}

#[derive(Clone, Copy, Debug, Default)]
struct ScannerProgressScope {
    scanning: bool,
    partial_idle: bool,
    unknown: bool,
    resumed_sweep: bool,
    window: Option<BucketScanWindow>,
}

impl ScannerProgressScope {
    fn from_summary(summary: &cluster_scanner::Summary) -> Self {
        let attempt = summary.last_attempt.as_ref();
        let unfinished = attempt.is_some_and(|attempt| attempt.result != "success");
        let resume_active = summary
            .checkpoint
            .as_ref()
            .is_some_and(|checkpoint| !checkpoint.resume_after.is_empty());
        let scanning = summary.state == cluster_scanner::State::Scanning;
        let partial_idle = summary.state == cluster_scanner::State::Idle && unfinished;
        let unknown = summary.state == cluster_scanner::State::Unknown;
        let generation = if scanning {
            summary.current.as_ref().map(|current| (current.epoch, current.cycle))
        } else {
            attempt
                .filter(|_| partial_idle && unfinished)
                .map(|attempt| (attempt.epoch, attempt.cycle))
        };
        let fresh_post_success_scan = generation.is_some_and(|(epoch, cycle)| {
            attempt.is_some_and(|attempt| {
                attempt.result == "success" && attempt.epoch == epoch && attempt.cycle.saturating_add(1) == cycle
            })
        });
        let resumed_sweep =
            scanning && !fresh_post_success_scan && (unfinished || resume_active || summary.last_success_at.is_some());
        let window = generation.map(|(epoch, cycle)| BucketScanWindow {
            epoch,
            cycle,
            resumed_after_ms: if fresh_post_success_scan {
                None
            } else {
                Some(
                    summary
                        .last_success_at
                        .and_then(|timestamp| u64::try_from(timestamp.as_millisecond()).ok())
                        .unwrap_or(0),
                )
            },
        });
        Self {
            scanning,
            partial_idle,
            unknown,
            resumed_sweep,
            window,
        }
    }

    fn matches(&self, sample: &BucketScanProgress) -> bool {
        // The checked reader already filtered individual sets by time. The
        // oldest timestamp and the oldest cycle can belong to different sets.
        self.window.is_some_and(|window| {
            sample.scanner_epoch == window.epoch
                && (sample.scanner_cycle == window.cycle
                    || (sample.scanner_cycle < window.cycle && window.resumed_after_ms.is_some()))
        })
    }

    fn matches_active(&self, sample: &BucketScanProgress) -> bool {
        // Only a Scanning/Enumerating source from the current cycle proves live
        // work. Completed sources never contribute, including on AwaitingSources
        // samples, and clock-skewed sets cannot hide a live active source.
        self.matches(sample)
            && self
                .window
                .is_some_and(|window| sample.active_scanner_cycle_max.is_some_and(|cycle| cycle >= window.cycle))
    }

    fn certified_objects(&self, usage: &DataUsageInfo, bucket: &str) -> Option<u64> {
        let row = usage.buckets_usage.get(bucket)?;
        let certificate = row.usage_certification?;
        let updated = certificate.certified_at.duration_since(std::time::UNIX_EPOCH).ok()?;
        self.window?
            .contains(certificate.epoch, certificate.cycle, u64::try_from(updated.as_millis()).ok()?)
            .then_some(row.objects_count)
    }

    fn cycle_filtered(self) -> bool {
        self.scanning || self.partial_idle
    }
}

#[derive(Debug, Serialize)]
struct ScannerConfigResponse {
    speed: ScannerRuntimeConfigValue<String>,
    /// Dimensionless sleep multiplier applied to elapsed operation time.
    delay: ScannerRuntimeConfigValue<f64>,
    max_wait_seconds: ScannerRuntimeConfigValue<f64>,
    start_delay_seconds: ScannerRuntimeConfigValue<Option<u64>>,
    cycle_interval_seconds: ScannerRuntimeConfigValue<u64>,
    max_concurrent_set_scans: ScannerRuntimeConfigValue<usize>,
    max_concurrent_disk_scans: ScannerRuntimeConfigValue<usize>,
    walkers_per_disk: ScannerRuntimeConfigValue<usize>,
    disk_io_budget_iops: ScannerRuntimeConfigValue<String>,
    disk_io_budget_bytes_per_sec: ScannerRuntimeConfigValue<String>,
    can_update: bool,
    /// Cluster environment-managed settings, named by their JSON response fields.
    env_managed_config: Vec<String>,
    config_coverage_complete: bool,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct ScannerConfigUpdateRequest {
    #[serde(default)]
    speed: Option<String>,
    #[serde(default)]
    max_concurrent_set_scans: Option<usize>,
    #[serde(default)]
    max_concurrent_disk_scans: Option<usize>,
    #[serde(default)]
    walkers_per_disk: Option<usize>,
    #[serde(default)]
    disk_io_budget_iops: Option<String>,
    #[serde(default)]
    disk_io_budget_bytes_per_sec: Option<String>,
}

#[derive(Debug)]
struct ScannerConfigEntry {
    key: &'static str,
    env_key: &'static str,
    value: String,
}

fn scanner_bucket_progress(
    names: &[String],
    progress: &HashMap<String, BucketScanProgress>,
    measured: &HashSet<&str>,
    scope: ScannerProgressScope,
    usage: &DataUsageInfo,
) -> ScannerBucketProgress {
    if scope.unknown {
        return ScannerBucketProgress {
            total: names.len(),
            completed: 0,
            active: 0,
            remaining: names.len(),
        };
    }
    let mut completed: usize = 0;
    let mut active: usize = 0;
    for name in names {
        let sample = progress.get(name);
        if sample.is_none() && scope.certified_objects(usage, name).is_some() {
            completed += 1;
            continue;
        }
        if scope.scanning {
            if let Some(sample) = sample.filter(|sample| scope.matches(sample)) {
                match sample.stage {
                    BucketScanStage::Completed => completed += 1,
                    _ if scope.matches_active(sample) => active += 1,
                    _ => {}
                }
            }
            continue;
        }
        if scope.partial_idle {
            if sample.is_some_and(|sample| scope.matches(sample) && sample.stage == BucketScanStage::Completed) {
                completed += 1;
            }
            continue;
        }
        match sample {
            Some(sample) if sample.stage == BucketScanStage::Completed => completed += 1,
            _ if measured.contains(name.as_str()) => completed += 1,
            _ => {}
        }
    }
    let remaining = names.len().saturating_sub(completed.saturating_add(active));
    ScannerBucketProgress {
        total: names.len(),
        completed,
        active,
        remaining,
    }
}

fn scanned_scanner_objects(
    names: &[String],
    progress: &HashMap<String, BucketScanProgress>,
    scope: ScannerProgressScope,
    usage: &DataUsageInfo,
) -> Option<u64> {
    if scope.unknown {
        return None;
    }
    let mut total = Some(0_u64);
    for name in names {
        let count = match progress.get(name) {
            Some(sample) if scope.cycle_filtered() && scope.matches(sample) => sample.objects,
            Some(sample) if !scope.cycle_filtered() && sample.stage == BucketScanStage::Completed => sample.objects,
            Some(_) => None,
            None => scope.certified_objects(usage, name),
        }
        .unwrap_or(0);
        total = total.and_then(|sum| sum.checked_add(count));
    }
    total
}

fn estimated_scanner_total_objects(names: &[String], usage: &DataUsageInfo, measured: &HashSet<&str>) -> Option<u64> {
    if measured.len() != names.len() {
        return None;
    }
    let mut total = Some(0_u64);
    for name in names {
        let row = usage.buckets_usage.get(name)?;
        total = total.and_then(|sum| sum.checked_add(row.objects_count));
    }
    total
}

async fn load_scanner_bucket_progress(
    store: Option<std::sync::Arc<ECStore>>,
    scope: ScannerProgressScope,
) -> ScannerBucketProgressLoad {
    let Some(store) = store else {
        return ScannerBucketProgressLoad::default();
    };
    tokio::time::timeout(SCANNER_PROGRESS_LOAD_TIMEOUT, load_scanner_bucket_progress_inner(store, scope))
        .await
        .unwrap_or_default()
}

async fn load_scanner_bucket_progress_inner(
    store: std::sync::Arc<ECStore>,
    scope: ScannerProgressScope,
) -> ScannerBucketProgressLoad {
    let options = BucketOptions {
        cached: true,
        no_metadata: true,
        ..Default::default()
    };
    let (listing_result, usage_result) = tokio::join!(
        tokio::time::timeout(SCANNER_BUCKET_LIST_TIMEOUT, store.list_bucket_for_scanner(&options)),
        tokio::time::timeout(SCANNER_USAGE_LOAD_TIMEOUT, load_admin_data_usage_from_backend_cached(store.clone())),
    );
    let Ok(Ok(listing)) = listing_result else {
        return ScannerBucketProgressLoad::default();
    };
    if !listing.topology_complete {
        return ScannerBucketProgressLoad::default();
    }
    let Ok(Ok(usage)) = usage_result else {
        return ScannerBucketProgressLoad::default();
    };
    let mut names: Vec<String> = listing
        .buckets
        .into_iter()
        .map(|bucket| bucket.name)
        .filter(|name| !name.starts_with('.'))
        .collect();
    names.sort_unstable();
    names.dedup();
    let measured: HashSet<&str> = names
        .iter()
        .filter(|name| usage.buckets_usage.contains_key(name.as_str()))
        .map(String::as_str)
        .collect();
    let estimated_total_objects = estimated_scanner_total_objects(&names, &usage, &measured);
    if scope.unknown {
        return ScannerBucketProgressLoad {
            buckets: None,
            scanned_objects: None,
            estimated_total_objects,
        };
    }
    let Some(progress) = load_bucket_scan_progress_for_admin_checked(store, &names, &usage, scope.window).await else {
        return ScannerBucketProgressLoad {
            buckets: None,
            scanned_objects: None,
            estimated_total_objects,
        };
    };
    let buckets = Some(scanner_bucket_progress(&names, &progress, &measured, scope, &usage));
    let scanned_objects = scanned_scanner_objects(&names, &progress, scope, &usage);
    ScannerBucketProgressLoad {
        buckets,
        scanned_objects,
        estimated_total_objects,
    }
}

fn scanner_progress_rate(summary: &cluster_scanner::Summary) -> (Option<f64>, Option<&'static str>) {
    let Some(current) = summary.current.as_ref() else {
        return (None, Some("scanner_state_unknown"));
    };
    let elapsed = summary.sampled_at.duration_since(current.started_at);
    if elapsed.is_negative() || elapsed.as_secs_f64() < 1.0 {
        return (None, Some("insufficient_observation_window"));
    }
    if current.objects_scanned == 0 {
        return (None, Some("no_observed_throughput"));
    }
    let rate = current.objects_scanned as f64 / elapsed.as_secs_f64();
    if rate.is_finite() && rate > 0.0 {
        (Some(rate), None)
    } else {
        (None, Some("no_observed_throughput"))
    }
}

fn scanner_progress_eta(
    enabled: bool,
    summary: &cluster_scanner::Summary,
    scanned: Option<u64>,
    rate: Option<f64>,
    rate_reason: Option<&'static str>,
    estimated_total: Option<u64>,
    estimated_remaining: Option<u64>,
) -> ScannerEtaEstimate {
    let unavailable = |reason| ScannerEtaEstimate {
        state: "insufficient_information",
        seconds: None,
        reason: Some(reason),
    };
    if !enabled {
        return unavailable("scanner_disabled");
    }
    match summary.state {
        cluster_scanner::State::Unknown => return unavailable("scanner_state_unknown"),
        cluster_scanner::State::Idle => return unavailable("not_scanning"),
        cluster_scanner::State::Scanning => {}
    }
    if scanned.is_none() {
        return unavailable("resumed_progress_unavailable");
    }
    if estimated_total.is_none() {
        return unavailable("no_object_baseline");
    }
    if estimated_remaining == Some(0) {
        return unavailable("baseline_reached");
    }
    let Some(rate) = rate else {
        return unavailable(rate_reason.unwrap_or("no_observed_throughput"));
    };
    let Some(remaining) = estimated_remaining else {
        return unavailable("no_object_baseline");
    };
    let seconds = (remaining as f64 / rate).ceil();
    if !seconds.is_finite() || seconds < 0.0 || seconds >= u64::MAX as f64 {
        return unavailable("estimate_unavailable");
    }
    ScannerEtaEstimate {
        state: "available",
        seconds: Some(seconds as u64),
        reason: None,
    }
}

fn scanner_progress_enabled(summary: &cluster_scanner::Summary, local_enabled: bool) -> bool {
    summary.scanner_enabled.unwrap_or(local_enabled)
}

fn scanner_progress_response(
    enabled: bool,
    summary: &cluster_scanner::Summary,
    loaded: ScannerBucketProgressLoad,
) -> ScannerProgressResponse {
    let scope = ScannerProgressScope::from_summary(summary);
    let unknown = summary.state == cluster_scanner::State::Unknown;
    let loaded_buckets = if unknown { None } else { loaded.buckets };
    let loaded_scanned = if unknown { None } else { loaded.scanned_objects };
    let current = summary.current.as_ref();
    let leader_scanned = current.map(|current| current.objects_scanned).unwrap_or(0);
    let resumed_progress_unavailable =
        scope.resumed_sweep && summary.state == cluster_scanner::State::Scanning && loaded_scanned.is_none();
    let scanned = match summary.state {
        cluster_scanner::State::Scanning if resumed_progress_unavailable => None,
        cluster_scanner::State::Scanning => Some(loaded_scanned.unwrap_or(0).max(leader_scanned)),
        cluster_scanner::State::Idle
            if !scope.partial_idle && loaded_buckets.is_some() && loaded.estimated_total_objects.is_some() =>
        {
            loaded.estimated_total_objects
        }
        _ => loaded_scanned.or_else(|| current.map(|current| current.objects_scanned)),
    };
    let (rate, rate_reason) = scanner_progress_rate(summary);
    let estimated_remaining = if matches!(summary.state, cluster_scanner::State::Scanning | cluster_scanner::State::Idle)
        && !resumed_progress_unavailable
    {
        loaded
            .estimated_total_objects
            .zip(scanned)
            .map(|(total, scanned)| total.saturating_sub(scanned))
    } else {
        None
    };
    let eta = scanner_progress_eta(
        enabled,
        summary,
        scanned,
        rate,
        rate_reason,
        loaded.estimated_total_objects,
        estimated_remaining,
    );
    ScannerProgressResponse {
        enabled,
        disabled_reason: scanner_disabled_reason(enabled),
        state: summary.state.as_str(),
        cycle: current.map(|current| current.cycle),
        started_at: current.map(|current| current.started_at),
        sampled_at: summary.sampled_at,
        nodes_total: summary.nodes_total,
        nodes_responded: summary.nodes_responded,
        leader: summary.leader.clone(),
        last_attempt: summary.last_attempt.as_ref().map(|attempt| ScannerProgressAttempt {
            cycle: attempt.cycle,
            result: attempt.result.clone(),
            partial_reason: attempt.partial_reason.clone(),
            duration_seconds: attempt.duration_seconds,
        }),
        last_success_at: summary.last_success_at,
        buckets: loaded_buckets,
        objects: ScannerObjectProgress {
            scanned,
            estimated_total: loaded.estimated_total_objects,
            estimated_remaining,
            observed_rate_per_second: rate,
        },
        eta,
        checkpoint: summary.checkpoint.clone(),
    }
}

fn parse_scanner_speed(value: &str) -> S3Result<String> {
    ScannerSpeed::parse_str(value)
        .map(|speed| speed.to_string())
        .ok_or_else(|| s3_error!(InvalidRequest, "scanner speed must be one of fastest, fast, default, slow, slowest"))
}

fn parse_scanner_io_budget(key: &'static str, value: &str) -> S3Result<String> {
    ScannerIoBudgetLimit::parse(value)
        .map(|limit| limit.to_string())
        .ok_or_else(|| s3_error!(InvalidRequest, "scanner {key} must be auto, off, or a non-negative integer rate"))
}

fn parse_scanner_config_update(request: ScannerConfigUpdateRequest) -> S3Result<Vec<ScannerConfigEntry>> {
    let mut entries = Vec::new();
    if let Some(speed) = request.speed {
        entries.push(ScannerConfigEntry {
            key: SCANNER_SPEED,
            env_key: ENV_SCANNER_SPEED,
            value: parse_scanner_speed(&speed)?,
        });
    }
    if let Some(max_concurrent_set_scans) = request.max_concurrent_set_scans {
        entries.push(ScannerConfigEntry {
            key: SCANNER_MAX_CONCURRENT_SET_SCANS,
            env_key: ENV_SCANNER_MAX_CONCURRENT_SET_SCANS,
            value: max_concurrent_set_scans.to_string(),
        });
    }
    if let Some(max_concurrent_disk_scans) = request.max_concurrent_disk_scans {
        entries.push(ScannerConfigEntry {
            key: SCANNER_MAX_CONCURRENT_DISK_SCANS,
            env_key: ENV_SCANNER_MAX_CONCURRENT_DISK_SCANS,
            value: max_concurrent_disk_scans.to_string(),
        });
    }
    if let Some(walkers_per_disk) = request.walkers_per_disk {
        if !(1..=MAX_SCANNER_WALKERS_PER_DISK).contains(&walkers_per_disk) {
            return Err(s3_error!(
                InvalidRequest,
                "scanner walkers_per_disk must be between 1 and {MAX_SCANNER_WALKERS_PER_DISK}"
            ));
        }
        entries.push(ScannerConfigEntry {
            key: SCANNER_WALKERS_PER_DISK,
            env_key: ENV_SCANNER_WALKERS_PER_DISK,
            value: walkers_per_disk.to_string(),
        });
    }
    if let Some(disk_io_budget_iops) = request.disk_io_budget_iops {
        entries.push(ScannerConfigEntry {
            key: SCANNER_DISK_IO_BUDGET_IOPS,
            env_key: ENV_SCANNER_DISK_IO_BUDGET_IOPS,
            value: parse_scanner_io_budget("disk_io_budget_iops", &disk_io_budget_iops)?,
        });
    }
    if let Some(disk_io_budget_bytes_per_sec) = request.disk_io_budget_bytes_per_sec {
        entries.push(ScannerConfigEntry {
            key: SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC,
            env_key: ENV_SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC,
            value: parse_scanner_io_budget("disk_io_budget_bytes_per_sec", &disk_io_budget_bytes_per_sec)?,
        });
    }
    if entries.is_empty() {
        return Err(s3_error!(InvalidRequest, "at least one scanner setting is required"));
    }
    Ok(entries)
}

fn scanner_config_source(status: &ScannerRuntimeConfigStatus, key: &str) -> Option<ScannerRuntimeConfigSource> {
    match key {
        SCANNER_SPEED => Some(status.speed.source),
        SCANNER_MAX_CONCURRENT_SET_SCANS => Some(status.max_concurrent_set_scans.source),
        SCANNER_MAX_CONCURRENT_DISK_SCANS => Some(status.max_concurrent_disk_scans.source),
        SCANNER_WALKERS_PER_DISK => Some(status.walkers_per_disk.source),
        SCANNER_DISK_IO_BUDGET_IOPS => Some(status.disk_io_budget_iops.source),
        SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC => Some(status.disk_io_budget_bytes_per_sec.source),
        _ => None,
    }
}

fn ensure_scanner_config_writable_with_status(
    status: &ScannerRuntimeConfigStatus,
    entries: &[ScannerConfigEntry],
    cluster_env_managed: &[String],
) -> S3Result<()> {
    for entry in entries {
        if scanner_config_source(status, entry.key) == Some(ScannerRuntimeConfigSource::Env)
            || rustfs_utils::get_env_opt_str(entry.env_key).is_some()
            || cluster_env_managed.iter().any(|key| key == entry.key)
        {
            return Err(s3_error!(
                InvalidRequest,
                "scanner {} is managed by environment variable {}; update the deployment environment instead",
                entry.key,
                entry.env_key
            ));
        }
        if entry.key == SCANNER_SPEED
            && ([
                status.delay.source,
                status.max_wait_seconds.source,
                status.cycle_interval_seconds.source,
                status.start_delay_seconds.source,
            ]
            .contains(&ScannerRuntimeConfigSource::Env)
                || cluster_env_managed
                    .iter()
                    .any(|key| matches!(key.as_str(), SCANNER_DELAY | SCANNER_MAX_WAIT | SCANNER_CYCLE | SCANNER_START_DELAY)))
        {
            return Err(s3_error!(
                InvalidRequest,
                "scanner speed cannot reset environment-managed pacing settings"
            ));
        }
    }
    Ok(())
}

fn set_scanner_config_entries(config: &mut ServerConfig, entries: &[ScannerConfigEntry]) {
    let scanner = config.0.entry(SCANNER_SUB_SYS.to_owned()).or_default();
    let target = scanner.entry(DEFAULT_DELIMITER.to_owned()).or_default();
    if entries.iter().any(|entry| entry.key == SCANNER_SPEED) {
        for key in [SCANNER_DELAY, SCANNER_MAX_WAIT, SCANNER_CYCLE, SCANNER_START_DELAY] {
            target.remove(key);
        }
    }
    for entry in entries {
        target.insert(entry.key.to_owned(), entry.value.clone());
    }
}

/// Serialized response field for an environment-managed scanner config key.
fn scanner_config_response_field(key: &str) -> &str {
    match key {
        SCANNER_MAX_WAIT => "max_wait_seconds",
        SCANNER_CYCLE => "cycle_interval_seconds",
        SCANNER_START_DELAY => "start_delay_seconds",
        other => other,
    }
}

fn scanner_config_response(can_update: bool, summary: &cluster_scanner::Summary) -> ScannerConfigResponse {
    let status = rustfs_scanner::scanner_runtime_config_status();
    let mut env_managed_config: Vec<String> = summary
        .env_managed_config
        .iter()
        .map(|key| scanner_config_response_field(key).to_owned())
        .collect();
    env_managed_config.sort_unstable();
    env_managed_config.dedup();
    ScannerConfigResponse {
        speed: status.speed,
        delay: status.delay,
        max_wait_seconds: status.max_wait_seconds,
        start_delay_seconds: status.start_delay_seconds,
        cycle_interval_seconds: status.cycle_interval_seconds,
        max_concurrent_set_scans: status.max_concurrent_set_scans,
        max_concurrent_disk_scans: status.max_concurrent_disk_scans,
        walkers_per_disk: status.walkers_per_disk,
        disk_io_budget_iops: status.disk_io_budget_iops,
        disk_io_budget_bytes_per_sec: status.disk_io_budget_bytes_per_sec,
        can_update,
        env_managed_config,
        config_coverage_complete: summary.config_coverage_complete,
    }
}

pub fn register_scanner_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/scanner/status").as_str(),
        AdminOperation(&ScannerStatusHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/scanner/progress").as_str(),
        AdminOperation(&ScannerProgressHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/scanner/config").as_str(),
        AdminOperation(&ScannerConfigHandler {}),
    )?;
    r.insert(
        Method::PUT,
        format!("{ADMIN_PREFIX}/v3/scanner/config").as_str(),
        AdminOperation(&ScannerConfigUpdateHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/scanner/cycle-state/reset").as_str(),
        AdminOperation(&ScannerCycleStateResetHandler {}),
    )?;
    r.insert(
        Method::POST,
        format!("{ADMIN_PREFIX}/v3/scanner/usage-state/reset").as_str(),
        AdminOperation(&ScannerUsageStateResetHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/scanner/usage-state/recovery-intents/{{intent_id}}").as_str(),
        AdminOperation(&ScannerUsageStateRecoveryIntentStatusHandler {}),
    )?;
    r.insert(
        Method::GET,
        format!("{ADMIN_PREFIX}/v3/ilm/expiry/status").as_str(),
        AdminOperation(&IlmExpiryStatusHandler {}),
    )?;

    Ok(())
}

/// The pre-check keeps these endpoints' historical missing-credentials message;
/// the shared gate reports "get cred failed". Authentication resolves from the
/// request envelope's serving context, and the same authenticated caller is
/// authorized for the requested admin action.
fn authorize_scanner_request(req: &AdminRequest, action: AdminAction) -> BoxFuture<'_, S3Result<Credentials>> {
    Box::pin(async move {
        let Some(credentials) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "missing credentials"));
        };
        let (caller, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &caller,
            is_owner,
            vec![Action::AdminAction(action)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        Ok(caller)
    })
}

fn validate_scanner_status_request(req: &AdminRequest) -> BoxFuture<'_, S3Result<Credentials>> {
    authorize_scanner_request(req, AdminAction::ServerInfoAdminAction)
}

fn validate_scanner_reset_request(req: &AdminRequest) -> BoxFuture<'_, S3Result<Credentials>> {
    authorize_scanner_request(req, AdminAction::ConfigUpdateAdminAction)
}

fn json_response(body: Vec<u8>) -> S3Result<AdminResponse> {
    json_response_with_status(StatusCode::OK, body)
}

fn json_response_with_status(status: StatusCode, body: Vec<u8>) -> S3Result<AdminResponse> {
    let mut headers = HeaderMap::new();
    let content_type = HeaderValue::from_str(JSON_CONTENT_TYPE)
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("invalid content type: {err}")))?;
    headers.insert(CONTENT_TYPE, content_type);
    Ok(AdminResponse::with_headers(status, Body::from(body), headers))
}

fn scanner_recovery_intent_error(err: rustfs_scanner::ScannerError) -> S3Error {
    let message = err.to_string();
    let code = if message.contains("action is unsupported")
        || message.contains("mode is unsupported")
        || message.contains("actor identity is invalid")
        || message.contains("intent id is invalid")
        || message.contains("idempotency key")
        || message.contains("requires")
    {
        S3ErrorCode::InvalidRequest
    } else {
        S3ErrorCode::InternalError
    };
    S3Error::with_message(code, message)
}

fn scanner_recovery_intent_record_response(
    status_code: StatusCode,
    status: &'static str,
    record: rustfs_scanner::ScannerRecoveryIntentRecord,
) -> S3Result<AdminResponse> {
    let response = ScannerRecoveryIntentResponse {
        status,
        action: record.action,
        mode: record.mode,
        intent_id: record.intent_id,
        state: record.state,
        actor_sha256: record.actor_sha256,
        idempotency_key_sha256: record.idempotency_key_sha256,
        request_sha256: record.request_sha256,
        accepted_at_unix_secs: record.accepted_at_unix_secs,
    };
    let body = serde_json::to_vec(&response).map_err(|err| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("failed to encode scanner recovery intent response: {err}"),
        )
    })?;
    json_response_with_status(status_code, body)
}

fn scanner_recovery_intent_accept_response(result: rustfs_scanner::ScannerRecoveryIntentAcceptResult) -> S3Result<AdminResponse> {
    match result {
        rustfs_scanner::ScannerRecoveryIntentAcceptResult::Accepted { record } => {
            scanner_recovery_intent_record_response(StatusCode::ACCEPTED, "accepted", record)
        }
        rustfs_scanner::ScannerRecoveryIntentAcceptResult::Replayed { record } => {
            scanner_recovery_intent_record_response(StatusCode::ACCEPTED, "replayed", record)
        }
        rustfs_scanner::ScannerRecoveryIntentAcceptResult::Conflict { existing } => {
            let response = ScannerRecoveryIntentConflictResponse {
                status: "conflict",
                intent_id: existing.intent_id,
                state: existing.state,
            };
            let body = serde_json::to_vec(&response).map_err(|err| {
                S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("failed to encode scanner recovery intent conflict: {err}"),
                )
            })?;
            json_response_with_status(StatusCode::CONFLICT, body)
        }
    }
}

fn scanner_recovery_intent_executor_id(result: &rustfs_scanner::ScannerRecoveryIntentAcceptResult) -> Option<String> {
    match result {
        rustfs_scanner::ScannerRecoveryIntentAcceptResult::Accepted { record } if record.state == "accepted" => {
            Some(record.intent_id.clone())
        }
        _ => None,
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct CachedDurableUsageCycle {
    scanner_epoch: Option<u64>,
    scanner_cycle: Option<u64>,
    last_update_unix_secs: u64,
}

fn system_time_unix_secs(ts: Option<std::time::SystemTime>) -> u64 {
    ts.and_then(|ts| ts.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or(0, |dur| dur.as_secs())
}

fn summarize_durable_usage_cycle(
    authoritative: Option<&rustfs_data_usage::DataUsageInfo>,
    observed: Option<&rustfs_data_usage::DataUsageInfo>,
    cycle_completed_unix_secs: Option<u64>,
) -> Option<CachedDurableUsageCycle> {
    if authoritative.is_none() && observed.is_none() && cycle_completed_unix_secs.is_none() {
        return None;
    }
    let authoritative_last_update = system_time_unix_secs(authoritative.and_then(|info| info.last_update));
    let observed_last_update = system_time_unix_secs(observed.and_then(|info| info.last_update));
    let cycle_last_update = cycle_completed_unix_secs.unwrap_or(0);
    Some(CachedDurableUsageCycle {
        scanner_epoch: authoritative.and_then(|info| info.scanner_epoch),
        scanner_cycle: authoritative.and_then(|info| info.scanner_cycle),
        last_update_unix_secs: authoritative_last_update.max(observed_last_update).max(cycle_last_update),
    })
}

fn durable_usage_position_is_newer(
    current_epoch: Option<u64>,
    current_cycle: Option<u64>,
    durable_epoch: Option<u64>,
    durable_cycle: u64,
) -> bool {
    let Some(current_cycle) = current_cycle else {
        return true;
    };
    match (durable_epoch, current_epoch) {
        (Some(durable_epoch), Some(current_epoch)) => (durable_epoch, durable_cycle) > (current_epoch, current_cycle),
        (Some(_), None) => true,
        (None, Some(_)) => false,
        (None, None) => durable_cycle > current_cycle,
    }
}

fn merge_durable_usage_cycle_into_metrics(metrics: &mut ScannerMetricsReport, durable: CachedDurableUsageCycle) {
    if let Some(cycle) = durable.scanner_cycle {
        metrics.cycles_completed = metrics.cycles_completed.max(cycle.saturating_add(1));
        if !metrics.leader_lock_held_by_this_process
            && durable_usage_position_is_newer(
                metrics.usage_publication.scanner_epoch,
                metrics.usage_publication.cycle,
                durable.scanner_epoch,
                cycle,
            )
        {
            metrics.usage_publication.scanner_epoch = durable.scanner_epoch;
            metrics.usage_publication.cycle = Some(cycle);
        }
    }
    metrics.last_cycle_end_unix_secs = metrics.last_cycle_end_unix_secs.max(durable.last_update_unix_secs);
}

fn load_cluster_durable_usage_cycle(
    store: &std::sync::Arc<crate::storage::storage_api::ECStore>,
) -> BoxFuture<'_, Option<CachedDurableUsageCycle>> {
    Box::pin(async move {
        use std::time::{Duration, Instant};

        const FOLLOWER_STATUS_CACHE_TTL: Duration = Duration::from_millis(800);
        static CACHE: std::sync::OnceLock<tokio::sync::Mutex<Option<(Instant, CachedDurableUsageCycle)>>> =
            std::sync::OnceLock::new();

        let cache = CACHE.get_or_init(|| tokio::sync::Mutex::new(None));
        {
            let guard = cache.lock().await;
            if let Some((loaded_at, summary)) = *guard
                && loaded_at.elapsed() < FOLLOWER_STATUS_CACHE_TTL
            {
                return Some(summary);
            }
        }

        let timeout_window = Duration::from_secs(2);
        let (authoritative, observed, fence) = tokio::join!(
            tokio::time::timeout(
                timeout_window,
                crate::admin::storage_api::data_usage::load_data_usage_from_backend(std::sync::Arc::clone(store)),
            ),
            tokio::time::timeout(
                timeout_window,
                rustfs_scanner::scanner::read_scanner_observed_data_usage(std::sync::Arc::clone(store)),
            ),
            tokio::time::timeout(
                timeout_window,
                rustfs_scanner::scanner::read_scanner_status_fence(std::sync::Arc::clone(store)),
            ),
        );

        let authoritative = authoritative.ok().and_then(Result::ok);
        let observed = observed.ok().and_then(Result::ok).flatten();
        let cycle_completed_unix_secs = fence
            .ok()
            .and_then(Result::ok)
            .and_then(|(_, cycle)| cycle.last_success_at())
            .and_then(|ts| u64::try_from(ts.as_second()).ok())
            .filter(|secs| *secs > 0);

        let summary = summarize_durable_usage_cycle(authoritative.as_ref(), observed.as_ref(), cycle_completed_unix_secs)?;
        *cache.lock().await = Some((Instant::now(), summary));
        Some(summary)
    })
}

pub struct ScannerStatusHandler {}

#[async_trait::async_trait]
impl Operation for ScannerStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let _cred = validate_scanner_status_request(&req).await?;
        scanner_detail(&req).await
    }
}

pub(super) async fn scanner_detail(req: &AdminRequest) -> S3Result<AdminResponse> {
    let enabled = scanner_enabled_from_env();
    let mut metrics = current_scanner_metrics_report().await;
    let runtime_config = rustfs_scanner::scanner_runtime_config_status();
    let cycle_schedule = rustfs_scanner::scanner_cycle_schedule_status();
    let store = app_context_from_envelope(req.envelope())
        .and_then(|context| current_object_store_handle_for_context(Some(context.as_ref())));
    let delete_recovery_status = store.as_ref().and_then(|store| store.delete_recovery_status());
    let has_store = store.is_some();
    let (data_movement_pause, pause_backlog) = match store {
        Some(store) => {
            if let Some(durable) = load_cluster_durable_usage_cycle(&store).await {
                merge_durable_usage_cycle_into_metrics(&mut metrics, durable);
            }
            (
                store.scanner_data_movement_pause_status().await,
                pause_backlog_status_with_deadline(rustfs_scanner::scanner_pause_backlog_status(store)).await,
            )
        }
        None => (
            ScannerDataMovementPauseStatus::default(),
            unavailable_pause_backlog("storage layer not initialized"),
        ),
    };
    if enabled && has_store && !data_movement_pause.paused {
        let count_budget_serial =
            runtime_config.cycle_max_objects.value.is_some() || runtime_config.cycle_max_directories.value.is_some();
        if !count_budget_serial {
            let parallel_budget =
                (runtime_config.max_concurrent_set_scans.value as u64).max(runtime_config.max_concurrent_disk_scans.value as u64);
            metrics.current_set_scan_concurrency_limit = metrics.current_set_scan_concurrency_limit.max(parallel_budget);
        }
    }
    let response = scanner_status_response(
        enabled,
        metrics,
        runtime_config,
        cycle_schedule,
        data_movement_pause,
        pause_backlog,
        delete_recovery_status,
    );
    let body = serde_json::to_vec(&response)
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to encode scanner status: {err}")))?;

    json_response(body)
}

pub struct IlmExpiryStatusHandler {}

pub struct ScannerCycleStateResetHandler {}

pub struct ScannerUsageStateResetHandler {}

pub struct ScannerUsageStateRecoveryIntentStatusHandler {}

#[async_trait::async_trait]
impl Operation for ScannerCycleStateResetHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let _cred = validate_scanner_reset_request(&req).await?;
        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|err| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid reset request body: {err}")))?;
        let reset = serde_json::from_slice::<ScannerCycleResetRequest>(&body)
            .map_err(|err| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid reset request body: {err}")))?;
        if reset.mode != "full-rescan" {
            return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "reset mode must be full-rescan"));
        }
        let context = app_context_from_envelope(req.envelope())
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "storage layer not initialized"))?;
        let store = current_object_store_handle_for_context(Some(context.as_ref()))
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "storage layer not initialized"))?;
        supervise_admin_mutation("scanner cycle state reset", async move {
            rustfs_scanner::scanner::reset_scanner_cycle_recovery(CancellationToken::new(), store)
                .await
                .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, err.to_string()))?;
            Ok::<_, S3Error>(())
        })
        .await?;
        json_response(br#"{"status":"reset","mode":"full-rescan"}"#.to_vec())
    }
}

#[async_trait::async_trait]
impl Operation for ScannerUsageStateResetHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let _cred = validate_scanner_reset_request(&req).await?;
        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|err| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid reset request body: {err}")))?;
        let reset = serde_json::from_slice::<ScannerUsageStateResetRequest>(&body)
            .map_err(|err| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid reset request body: {err}")))?;
        if reset.mode != "full-rebuild" {
            return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "reset mode must be full-rebuild"));
        }
        let context = app_context_from_envelope(req.envelope())
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "storage layer not initialized"))?;
        let store = current_object_store_handle_for_context(Some(context.as_ref()))
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "storage layer not initialized"))?;
        if reset.async_intent {
            let idempotency_key = reset
                .idempotency_key
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidRequest, "async reset requires idempotency_key"))?;
            let request = rustfs_scanner::ScannerRecoveryIntentRequest {
                action: rustfs_scanner::SCANNER_RECOVERY_INTENT_ACTION_USAGE_FULL_REBUILD.to_string(),
                mode: reset.mode,
                idempotency_key,
                actor_sha256: rustfs_scanner::scanner_recovery_actor_sha256(&_cred.access_key),
            };
            let executor_store = store.clone();
            let accepted = rustfs_scanner::accept_scanner_usage_recovery_intent(store, request)
                .await
                .map_err(scanner_recovery_intent_error)?;
            if let Some(intent_id) = scanner_recovery_intent_executor_id(&accepted) {
                tokio::spawn(async move {
                    let _ = rustfs_scanner::scanner::run_scanner_usage_recovery_intent(
                        CancellationToken::new(),
                        executor_store,
                        intent_id,
                    )
                    .await;
                });
            }
            return scanner_recovery_intent_accept_response(accepted);
        }
        if reset.idempotency_key.is_some() {
            return Err(S3Error::with_message(S3ErrorCode::InvalidRequest, "idempotency_key requires async reset"));
        }
        let result = supervise_admin_mutation("scanner usage state reset", async move {
            rustfs_scanner::scanner::reset_scanner_usage_state_for_full_rebuild(CancellationToken::new(), store)
                .await
                .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, err.to_string()))
        })
        .await?;
        let body = serde_json::to_vec(&result).map_err(|err| {
            S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("failed to encode scanner usage reset response: {err}"),
            )
        })?;
        json_response(body)
    }
}

#[async_trait::async_trait]
impl Operation for ScannerUsageStateRecoveryIntentStatusHandler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let _cred = validate_scanner_reset_request(&req).await?;
        let intent_id = params.get("intent_id").unwrap_or("");
        let context = app_context_from_envelope(req.envelope())
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "storage layer not initialized"))?;
        let store = current_object_store_handle_for_context(Some(context.as_ref()))
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "storage layer not initialized"))?;
        let record = rustfs_scanner::get_scanner_usage_recovery_intent(store, intent_id)
            .await
            .map_err(scanner_recovery_intent_error)?
            .ok_or_else(|| {
                let mut err = S3Error::with_message(S3ErrorCode::NoSuchKey, "scanner recovery intent not found");
                err.set_status_code(StatusCode::NOT_FOUND);
                err
            })?;
        scanner_recovery_intent_record_response(StatusCode::OK, "found", record)
    }
}

#[async_trait::async_trait]
impl Operation for IlmExpiryStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let _cred = validate_scanner_status_request(&req).await?;
        let enabled = scanner_enabled_from_env();
        let metrics = current_scanner_metrics_report().await;
        let runtime_config = rustfs_scanner::scanner_runtime_config_status();
        let cycle_schedule = rustfs_scanner::scanner_cycle_schedule_status();
        let store = app_context_from_envelope(req.envelope())
            .and_then(|context| current_object_store_handle_for_context(Some(context.as_ref())));
        let (data_movement_pause, pause_backlog) = match store {
            Some(store) => (
                store.scanner_data_movement_pause_status().await,
                pause_backlog_status_with_deadline(rustfs_scanner::scanner_pause_backlog_status(store)).await,
            ),
            None => (
                ScannerDataMovementPauseStatus::default(),
                unavailable_pause_backlog("storage layer not initialized"),
            ),
        };
        let response =
            ilm_expiry_status_response(enabled, metrics, runtime_config, cycle_schedule, data_movement_pause, pause_backlog);
        let body = serde_json::to_vec(&response).map_err(|err| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("failed to encode ILM expiry status: {err}"))
        })?;

        json_response(body)
    }
}

pub struct ScannerProgressHandler {}

#[async_trait::async_trait]
impl Operation for ScannerProgressHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let _cred = validate_scanner_status_request(&req).await?;
        read_scanner_progress(&req).await
    }
}

async fn read_scanner_progress(req: &AdminRequest) -> S3Result<AdminResponse> {
    let context = app_context_from_envelope(req.envelope());
    let store = object_store_from_envelope(req.envelope());
    let summary = cluster_scanner::read(context).await;
    let scope = ScannerProgressScope::from_summary(&summary);
    let loaded = load_scanner_bucket_progress(store, scope).await;
    let enabled = scanner_progress_enabled(&summary, scanner_enabled_from_env());
    let response = scanner_progress_response(enabled, &summary, loaded);
    let body = serde_json::to_vec(&response)
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to encode scanner progress: {err}")))?;
    json_response(body)
}

async fn scanner_config_can_update(req: &AdminRequest) -> S3Result<bool> {
    let Some(credentials) = req.credentials() else {
        return Err(s3_error!(InvalidRequest, "missing credentials"));
    };
    let (caller, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        &caller,
        is_owner,
        vec![Action::AdminAction(AdminAction::ServerInfoAdminAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await?;
    match authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        &caller,
        is_owner,
        vec![Action::AdminAction(AdminAction::ConfigUpdateAdminAction)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await
    {
        Ok(_) => Ok(true),
        Err(error) if error.code() == &S3ErrorCode::AccessDenied => Ok(false),
        Err(error) => Err(error),
    }
}

pub struct ScannerConfigHandler {}

#[async_trait::async_trait]
impl Operation for ScannerConfigHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let can_update = scanner_config_can_update(&req).await?;
        read_scanner_config(&req, can_update).await
    }
}

async fn read_scanner_config(req: &AdminRequest, can_update: bool) -> S3Result<AdminResponse> {
    let summary = cluster_scanner::read(app_context_from_envelope(req.envelope())).await;
    let body = serde_json::to_vec(&scanner_config_response(can_update, &summary))
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to encode scanner config: {err}")))?;
    json_response(body)
}

fn active_scanner_context(
    context: &std::sync::Arc<AppContext>,
    slot: Option<&std::sync::Arc<ServerContextSlot>>,
) -> S3Result<std::sync::Arc<AppContext>> {
    let active = match slot {
        Some(slot) => slot.installed_app_context(),
        None => current_app_context(),
    };
    match active {
        Some(active) if std::sync::Arc::ptr_eq(&active, context) => Ok(active),
        _ => Err(s3_error!(ServiceUnavailable, "storage context changed during update; retry the request")),
    }
}

pub struct ScannerConfigUpdateHandler {}

#[async_trait::async_trait]
impl Operation for ScannerConfigUpdateHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let _cred = validate_scanner_reset_request(&req).await?;
        let body = req
            .take_body()
            .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
            .await
            .map_err(|err| {
                S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid scanner config request body: {err}"))
            })?;
        if body.is_empty() {
            return Err(s3_error!(InvalidRequest, "scanner config request body is required"));
        }
        let request: ScannerConfigUpdateRequest = serde_json::from_slice(&body).map_err(|err| {
            S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid scanner config request body: {err}"))
        })?;
        update_scanner_config(&req, parse_scanner_config_update(request)?).await
    }
}

async fn update_scanner_config(req: &AdminRequest, entries: Vec<ScannerConfigEntry>) -> S3Result<AdminResponse> {
    let status = rustfs_scanner::scanner_runtime_config_status();
    ensure_scanner_config_writable_with_status(&status, &entries, &[])?;
    let context =
        app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(InternalError, "storage layer not initialized"))?;
    let summary = cluster_scanner::read(Some(context.clone())).await;
    if !summary.config_coverage_complete {
        return Err(s3_error!(
            ServiceUnavailable,
            "scanner config update requires responses from every node to verify environment-managed settings"
        ));
    }
    ensure_scanner_config_writable_with_status(&status, &entries, &summary.env_managed_config)?;
    let slot = req.envelope().server_context().cloned();
    supervise_admin_mutation("scanner config update", async move {
        crate::pool_reload::wait_or_fence_s3_write_during_cutover(slot.as_ref())
            .await
            .map_err(|_| s3_error!(ServiceUnavailable, "storage topology update is in progress; retry the request"))?;
        let active = active_scanner_context(&context, slot.as_ref())?;
        let client = ServerConfigTransactionClient::new(active.object_store(), Some(active));
        let snapshot = client
            .begin_server_config_mutation(Some(SCANNER_SUB_SYS))
            .await
            .map_err(ConfigTransactionError::into_s3_error)?;
        let mut config = snapshot.config.clone();
        set_scanner_config_entries(&mut config, &entries);
        client
            .prepare_mutation(
                &config,
                Some(SCANNER_SUB_SYS),
                StorageClassMutationCheck::new(&snapshot.config, false, false),
            )
            .await
            .map_err(ConfigTransactionError::into_s3_error)?;
        active_scanner_context(&context, slot.as_ref())?;
        client
            .commit_mutation(config, snapshot, Some(SCANNER_SUB_SYS.to_owned()), ConfigConvergence::Converge)
            .await
            .map_err(ConfigTransactionError::into_s3_error)?;
        Ok::<_, S3Error>(())
    })
    .await?;
    let body = serde_json::to_vec(&scanner_config_response(true, &summary))
        .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("failed to encode scanner config: {err}")))?;
    json_response(body)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// These endpoints authorize through the shared admin gate, which reports
    /// "get cred failed" for a credential-less request. The pre-check keeps the
    /// message they have always returned (rustfs/backlog#1829).
    #[tokio::test]
    async fn scanner_status_gate_keeps_its_missing_credentials_message() {
        let req = crate::admin::operation::test_support::TestRequest::new(Method::GET, "/rustfs/admin/v3/scanner/status")
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::from(String::new()))
            .build();

        let err = validate_scanner_status_request(&req)
            .await
            .expect_err("a request without credentials must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("missing credentials"));
    }

    #[tokio::test]
    async fn scanner_reset_gate_rejects_missing_credentials() {
        let req =
            crate::admin::operation::test_support::TestRequest::new(Method::POST, "/rustfs/admin/v3/scanner/cycle-state/reset")
                .headers(HeaderMap::new())
                .extensions(http::Extensions::new())
                .body(Body::from(String::new()))
                .build();

        let err = validate_scanner_reset_request(&req)
            .await
            .expect_err("a reset request without credentials must be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("missing credentials"));
    }

    #[test]
    fn admin_reset_requires_full_rescan_or_verified_cursor() {
        let full_rescan: ScannerCycleResetRequest =
            serde_json::from_str(r#"{"mode":"full-rescan"}"#).expect("full rescan must be accepted");
        assert_eq!(full_rescan.mode, "full-rescan");
        let cursor: ScannerCycleResetRequest =
            serde_json::from_str(r#"{"mode":"cursor"}"#).expect("mode validation belongs to the handler");
        assert_ne!(cursor.mode, "full-rescan");
        assert!(serde_json::from_str::<ScannerCycleResetRequest>(r#"{"mode":"full-rescan","cursor":"untrusted"}"#).is_err());
    }

    #[test]
    fn admin_usage_reset_requires_full_rebuild_without_untrusted_fields() {
        let full_rebuild: ScannerUsageStateResetRequest =
            serde_json::from_str(r#"{"mode":"full-rebuild"}"#).expect("full rebuild must be accepted");
        assert_eq!(full_rebuild.mode, "full-rebuild");
        assert!(!full_rebuild.async_intent);
        assert!(full_rebuild.idempotency_key.is_none());
        let cycle_mode: ScannerUsageStateResetRequest =
            serde_json::from_str(r#"{"mode":"full-rescan"}"#).expect("mode validation belongs to the handler");
        assert_ne!(cycle_mode.mode, "full-rebuild");
        assert!(
            serde_json::from_str::<ScannerUsageStateResetRequest>(r#"{"mode":"full-rebuild","delete_files":[".usage.v2.json"]}"#)
                .is_err()
        );
    }

    #[test]
    fn admin_usage_reset_accepts_explicit_async_intent_contract() {
        let request: ScannerUsageStateResetRequest =
            serde_json::from_str(r#"{"mode":"full-rebuild","async":true,"idempotency_key":"reset-key-0001"}"#)
                .expect("async reset intent contract should parse");

        assert_eq!(request.mode, "full-rebuild");
        assert!(request.async_intent);
        assert_eq!(request.idempotency_key.as_deref(), Some("reset-key-0001"));
    }

    #[test]
    fn scanner_recovery_intent_response_uses_accepted_status() {
        let record = rustfs_scanner::ScannerRecoveryIntentRecord {
            schema_version: 1,
            intent_id: "0".repeat(64),
            action: rustfs_scanner::SCANNER_RECOVERY_INTENT_ACTION_USAGE_FULL_REBUILD.to_string(),
            mode: "full-rebuild".to_string(),
            state: "accepted".to_string(),
            actor_sha256: "1".repeat(64),
            idempotency_key_sha256: "2".repeat(64),
            request_sha256: "3".repeat(64),
            accepted_at_unix_secs: 7,
        };

        let response =
            scanner_recovery_intent_accept_response(rustfs_scanner::ScannerRecoveryIntentAcceptResult::Accepted { record })
                .expect("accepted intent response");

        assert_eq!(response.into_parts().0, StatusCode::ACCEPTED);
    }

    #[test]
    fn scanner_recovery_intent_executor_starts_only_newly_accepted_work() {
        let mut record = rustfs_scanner::ScannerRecoveryIntentRecord {
            schema_version: 1,
            intent_id: "0".repeat(64),
            action: rustfs_scanner::SCANNER_RECOVERY_INTENT_ACTION_USAGE_FULL_REBUILD.to_string(),
            mode: "full-rebuild".to_string(),
            state: "accepted".to_string(),
            actor_sha256: "1".repeat(64),
            idempotency_key_sha256: "2".repeat(64),
            request_sha256: "3".repeat(64),
            accepted_at_unix_secs: 7,
        };

        assert_eq!(
            scanner_recovery_intent_executor_id(&rustfs_scanner::ScannerRecoveryIntentAcceptResult::Accepted {
                record: record.clone(),
            })
            .as_deref(),
            Some(record.intent_id.as_str())
        );
        record.state = "running".to_string();
        assert_eq!(
            scanner_recovery_intent_executor_id(&rustfs_scanner::ScannerRecoveryIntentAcceptResult::Replayed {
                record: record.clone(),
            })
            .as_deref(),
            None,
            "a lost-response retry must not start a duplicate executor"
        );
        record.state = "accepted".to_string();
        assert!(
            scanner_recovery_intent_executor_id(&rustfs_scanner::ScannerRecoveryIntentAcceptResult::Replayed {
                record: record.clone(),
            })
            .is_none(),
            "replayed accepted records remain durable for startup/control recovery instead of duplicating work"
        );
        record.state = "completed".to_string();
        assert!(
            scanner_recovery_intent_executor_id(&rustfs_scanner::ScannerRecoveryIntentAcceptResult::Replayed {
                record: record.clone(),
            })
            .is_none()
        );
        assert!(
            scanner_recovery_intent_executor_id(&rustfs_scanner::ScannerRecoveryIntentAcceptResult::Conflict {
                existing: rustfs_scanner::ScannerRecoveryIntentConflict {
                    intent_id: record.intent_id,
                    state: "accepted".to_string(),
                },
            })
            .is_none()
        );
    }

    #[test]
    fn scanner_recovery_intent_response_reports_conflict_status() {
        let response = scanner_recovery_intent_accept_response(rustfs_scanner::ScannerRecoveryIntentAcceptResult::Conflict {
            existing: rustfs_scanner::ScannerRecoveryIntentConflict {
                intent_id: "0".repeat(64),
                state: "accepted".to_string(),
            },
        })
        .expect("conflict intent response");

        assert_eq!(response.into_parts().0, StatusCode::CONFLICT);
    }

    #[test]
    fn scanner_recovery_intent_error_keeps_persisted_corruption_server_side() {
        let invalid_actor =
            scanner_recovery_intent_error(rustfs_scanner::ScannerError::Other("actor identity is invalid".to_string()));
        assert_eq!(invalid_actor.code(), &S3ErrorCode::InvalidRequest);

        let corrupt_record = scanner_recovery_intent_error(rustfs_scanner::ScannerError::Other(
            "scanner recovery intent is invalid: expected value".to_string(),
        ));
        assert_eq!(corrupt_record.code(), &S3ErrorCode::InternalError);
    }

    #[test]
    fn scanner_disabled_reason_reports_startup_env_key() {
        assert_eq!(scanner_disabled_reason(true), None);
        assert_eq!(scanner_disabled_reason(false), Some(format!("disabled by {ENV_SCANNER_ENABLED}")));
    }

    #[test]
    fn scanner_freshness_reports_unknown_without_cycle_end() {
        let metrics = ScannerMetricsReport::default();
        let mut runtime_config = rustfs_scanner::scanner_runtime_config_status();
        runtime_config.cycle_interval_seconds.value = 60;

        let freshness = scanner_freshness_status(&metrics, &runtime_config, 0);

        assert_eq!(freshness.state, "unknown");
        assert_eq!(freshness.last_cycle_end_unix_secs, 0);
        assert_eq!(freshness.max_expected_age_seconds, 120);
        assert_eq!(freshness.reason, Some("no completed cycle recorded"));
    }

    #[test]
    fn scanner_freshness_reports_stale_after_window() {
        let metrics = ScannerMetricsReport {
            last_cycle_end_unix_secs: Utc::now().timestamp().max(0) as u64 - 121,
            ..Default::default()
        };
        let mut runtime_config = rustfs_scanner::scanner_runtime_config_status();
        runtime_config.cycle_interval_seconds.value = 60;

        let freshness = scanner_freshness_status(&metrics, &runtime_config, 0);

        assert_eq!(freshness.state, "stale");
        assert_eq!(freshness.max_expected_age_seconds, 120);
        assert_eq!(freshness.reason, Some("last cycle is older than freshness window"));
    }

    #[test]
    fn scanner_freshness_uses_effective_clean_idle_interval() {
        let metrics = ScannerMetricsReport {
            last_cycle_end_unix_secs: u64::try_from(Utc::now().timestamp().max(0))
                .expect("non-negative timestamp should fit in u64")
                .saturating_sub(300),
            ..Default::default()
        };
        let mut runtime_config = rustfs_scanner::scanner_runtime_config_status();
        runtime_config.cycle_interval_seconds.value = 60;

        let freshness = scanner_freshness_status(&metrics, &runtime_config, 3_600);

        assert_eq!(freshness.state, "fresh");
        assert_eq!(freshness.max_expected_age_seconds, 7_200);
        assert_eq!(freshness.reason, None);
    }

    #[test]
    fn scanner_status_serializes_cycle_schedule_contract() {
        let response = scanner_status_response(
            true,
            ScannerMetricsReport {
                startup: rustfs_scanner_metrics::startup::ScannerStartupStatus {
                    runtime_active: true,
                    phase: rustfs_scanner_metrics::startup::ScannerStartupPhase::Waiting,
                    planned_attempt_at_unix_secs: Some(123),
                    ..Default::default()
                },
                ..Default::default()
            },
            rustfs_scanner::scanner_runtime_config_status(),
            rustfs_scanner::ScannerCycleScheduleStatus::default(),
            ScannerDataMovementPauseStatus::default(),
            rustfs_scanner::ScannerPauseBacklogStatus {
                persistence_state: "missing".to_string(),
                ..Default::default()
            },
            None,
        );

        let encoded = serde_json::to_value(response).expect("scanner status should serialize");
        assert_eq!(encoded["metrics"]["startup"]["phase"], "waiting");
        assert_eq!(encoded["metrics"]["startup"]["runtime_active"], true);
        assert_eq!(encoded["metrics"]["startup"]["planned_attempt_at_unix_secs"], 123);
        assert!(encoded["metrics"]["startup"]["first_attempt_at_unix_secs"].is_null());
        assert_eq!(encoded["cycle_schedule"]["execution_role"], "unknown");
        assert_eq!(encoded["cycle_schedule"]["effective_interval_available"], false);
        assert_eq!(encoded["cycle_schedule"]["effective_interval_seconds"], 0);
        assert_eq!(encoded["cycle_schedule"]["usage_bootstrap_rebuild_pending"], false);
        assert_eq!(encoded["cycle_schedule"]["clean_idle_backoff_enabled"], false);
        assert_eq!(encoded["cycle_schedule"]["clean_idle_backoff_multiplier"], 1);
        assert_eq!(encoded["cycle_recovery"]["state"], "healthy");
        assert_eq!(
            encoded["cycle_recovery"]["quarantine_path"],
            rustfs_scanner::DATA_USAGE_BLOOM_RECOVERY_PATH.as_str()
        );
        assert_eq!(encoded["data_movement_pause"]["policy"], "global_pause");
        assert_eq!(encoded["data_movement_pause"]["paused"], false);
        assert_eq!(encoded["catch_up_estimate"]["estimated"], false);
        assert_eq!(encoded["catch_up_estimate"]["undiscovered_ilm_items_known"], true);
        assert!(
            ["none", "memory", "persisted"].contains(&encoded["bitrot"]["bitrot_start_source"].as_str().unwrap_or("")),
            "bitrot start source must name where the Deep cadence start came from: {}",
            encoded["bitrot"]
        );
        assert!(encoded["bitrot"]["deep_scan_supported"].is_boolean());
        assert!(encoded["bitrot"]["bitrot_start_cycle"].is_u64());
        assert!(encoded["bitrot"]["bitrot_start_unix_secs"].is_u64());
        assert!(encoded["disk_io_budget"].is_array());
        assert_eq!(encoded["metrics"]["usage_publication"]["class"], "unknown");
        assert!(encoded["metrics"]["usage_publication"]["pending_bucket_count"].is_null());
        assert_eq!(encoded["heal_observation"]["integrity_state"], "unknown");
    }

    #[test]
    fn scanner_status_serializes_snapshot_pending_and_terminal_unknown_separately() {
        use rustfs_scanner_metrics::metrics::{
            ScannerUsagePublicationClass, ScannerUsagePublicationOutcome, ScannerUsagePublicationStatus,
        };

        let mut response = scanner_status_response(
            true,
            ScannerMetricsReport {
                usage_publication: ScannerUsagePublicationStatus {
                    scanner_epoch: Some(8),
                    cycle: Some(12),
                    class: ScannerUsagePublicationClass::CompletePending,
                    outcome: ScannerUsagePublicationOutcome::PriorCycleDurable,
                    pending_bucket_count: Some(7),
                    ..Default::default()
                },
                ..Default::default()
            },
            rustfs_scanner::scanner_runtime_config_status(),
            rustfs_scanner::ScannerCycleScheduleStatus::default(),
            ScannerDataMovementPauseStatus::default(),
            rustfs_scanner::ScannerPauseBacklogStatus::default(),
            Some(DeleteRecoveryRuntimeStatus {
                pending_keys: 3,
                failed: 1,
                ..Default::default()
            }),
        );
        response.heal_observation = rustfs_scanner::ScannerHealObservationStatus {
            state: "active",
            retained_pending_tasks: Some(0),
            terminal_task_observations_total: Some(1),
            terminal_candidates: vec![rustfs_scanner::ScannerHealTerminalObservation {
                execution: "completed",
                disposition: "deferred",
                scope: "content_and_leader_unknown",
                scan_mode: "deep",
                count: 1,
            }],
            unknown_candidates: vec![rustfs_scanner::ScannerHealUnknownObservation {
                reason: "content_and_leader_unknown",
                count: 1,
            }],
            ..Default::default()
        };
        let json = serde_json::to_value(response).expect("serialize scanner status");
        assert_eq!(json["delete_recovery_status"]["pending_keys"], 3);
        assert_eq!(json["delete_recovery_status"]["failed"], 1);
        assert_eq!(json["metrics"]["usage_publication"]["cycle"], 12);
        assert_eq!(json["metrics"]["usage_publication"]["pending_bucket_count"], 7);
        assert_eq!(json["metrics"]["usage_publication"]["class"], "complete_pending");
        assert_eq!(json["heal_observation"]["retained_pending_tasks"], 0);
        assert_eq!(json["heal_observation"]["terminal_candidates"][0]["execution"], "completed");
        assert_eq!(json["heal_observation"]["terminal_candidates"][0]["disposition"], "deferred");
        assert_eq!(json["heal_observation"]["unknown_candidates"][0]["count"], 1);
        assert_eq!(json["heal_observation"]["integrity_state"], "unknown");
    }

    #[test]
    fn scanner_status_keeps_an_unavailable_storage_layer_observable() {
        let backlog = unavailable_pause_backlog("storage layer not initialized");

        assert_eq!(backlog.persistence_state, "unavailable");
        assert!(backlog.alerting);
        assert_eq!(
            backlog.alert_reasons,
            vec![rustfs_scanner::ScannerPauseBacklogAlertReason::PersistenceUnavailable]
        );
        assert_eq!(backlog.error.as_deref(), Some("storage layer not initialized"));

        let scanner = scanner_status_response(
            true,
            ScannerMetricsReport::default(),
            rustfs_scanner::scanner_runtime_config_status(),
            rustfs_scanner::ScannerCycleScheduleStatus::default(),
            ScannerDataMovementPauseStatus::default(),
            backlog.clone(),
            None,
        );
        assert!(
            serde_json::to_value(&scanner)
                .expect("scanner status")
                .get("delete_recovery_status")
                .is_none()
        );
        let ilm = ilm_expiry_status_response(
            true,
            ScannerMetricsReport::default(),
            rustfs_scanner::scanner_runtime_config_status(),
            rustfs_scanner::ScannerCycleScheduleStatus::default(),
            ScannerDataMovementPauseStatus::default(),
            backlog,
        );
        for encoded in [
            serde_json::to_value(scanner).expect("scanner status should serialize"),
            serde_json::to_value(ilm).expect("ILM status should serialize"),
        ] {
            assert_eq!(encoded["catch_up_estimate"]["estimated"], true);
            assert_eq!(encoded["catch_up_estimate"]["undiscovered_ilm_items_known"], false);
        }
    }

    #[test]
    fn scanner_catch_up_estimate_requires_an_observed_pause_ledger() {
        for (state, durable, error, observed) in [
            ("missing", false, None, true),
            ("healthy", true, None, true),
            ("membership_repair_pending", true, None, true),
            ("committed_pending_stabilization", true, None, true),
            ("rolled_back_partial_commit", true, None, true),
            ("rolled_forward_partial_commit", true, None, true),
            ("", false, None, false),
            ("unavailable", false, Some("no readable ledger"), false),
            ("degraded", false, Some("ledger claim failed"), false),
            ("degraded", true, Some("ledger update failed"), false),
        ] {
            let backlog = rustfs_scanner::ScannerPauseBacklogStatus {
                persistence_state: state.to_string(),
                durable,
                error: error.map(str::to_string),
                discovered_expiry_items: 5,
                ..Default::default()
            };
            let metrics = ScannerMetricsReport {
                lifecycle_expiry: ScannerLifecycleExpirySnapshot {
                    current_queued: 7,
                    current_active: 2,
                    ..Default::default()
                },
                ..Default::default()
            };
            let estimate = scanner_catch_up_estimate(&ScannerDataMovementPauseStatus::default(), &backlog, &metrics);

            assert_eq!(estimate.estimated, !observed, "ledger state {state:?}, durable={durable}");
            assert_eq!(
                estimate.undiscovered_ilm_items_known, observed,
                "ledger state {state:?}, durable={durable}"
            );
            assert_eq!(estimate.discovered_expiry_items, 9, "keep the independently observed queue count");
        }
    }

    #[test]
    fn ilm_expiry_status_serializes_lifecycle_expiry_contract() {
        let metrics = ScannerMetricsReport {
            lifecycle_expiry: ScannerLifecycleExpirySnapshot {
                current_queue_capacity: 32,
                current_queued: 7,
                current_active: 2,
                current_workers: 4,
                queue_missed: 3,
                scanner_queued: 17,
                scanner_missed: 5,
                scanner_blocked: 11,
                scanner_not_enqueued: 13,
                delete_failed: 19,
            },
            lifecycle_transition: ScannerLifecycleTransitionSnapshot {
                current_queued: 2,
                current_active: 3,
                compensation_pending: 5,
                compensation_running: 7,
                ..Default::default()
            },
            maintenance_control: ScannerMaintenanceControlSnapshot {
                primary_control: "expiry_backlog".to_string(),
                ..Default::default()
            },
            current_cycle_lifecycle_expiry_actions: 23,
            last_cycle_lifecycle_expiry_actions: 29,
            ..Default::default()
        };
        let response = ilm_expiry_status_response(
            true,
            metrics,
            rustfs_scanner::scanner_runtime_config_status(),
            rustfs_scanner::ScannerCycleScheduleStatus::default(),
            ScannerDataMovementPauseStatus {
                paused: true,
                movement_backlog_work_items: 31,
                movement_backlog_estimated: true,
                ..Default::default()
            },
            rustfs_scanner::ScannerPauseBacklogStatus {
                phase: rustfs_scanner::ScannerPauseBacklogPhase::Paused,
                movement_work_items: 31,
                pending_full_scan: true,
                ..Default::default()
            },
        );

        let encoded = serde_json::to_value(response).expect("ILM expiry status should serialize");
        assert_eq!(encoded["lifecycle_expiry"]["current_queue_capacity"].as_u64(), Some(32));
        assert_eq!(encoded["lifecycle_expiry"]["scanner_blocked"].as_u64(), Some(11));
        assert_eq!(encoded["lifecycle_expiry"]["scanner_not_enqueued"].as_u64(), Some(13));
        assert_eq!(encoded["lifecycle_expiry"]["delete_failed"].as_u64(), Some(19));
        assert_eq!(encoded["maintenance_control"]["primary_control"].as_str(), Some("expiry_backlog"));
        assert_eq!(encoded["current_cycle_lifecycle_expiry_actions"].as_u64(), Some(23));
        assert_eq!(encoded["last_cycle_lifecycle_expiry_actions"].as_u64(), Some(29));
        assert_eq!(encoded["data_movement_pause"]["paused"], true);
        assert_eq!(encoded["pause_backlog"]["phase"], "paused");
        assert_eq!(encoded["catch_up_estimate"]["movement_work_items"].as_u64(), Some(31));
        assert_eq!(encoded["catch_up_estimate"]["discovered_expiry_items"].as_u64(), Some(9));
        assert_eq!(encoded["catch_up_estimate"]["discovered_transition_items"].as_u64(), Some(17));
        assert_eq!(encoded["catch_up_estimate"]["undiscovered_ilm_items_known"], false);
    }

    #[tokio::test(start_paused = true)]
    async fn scanner_pause_backlog_status_deadline_preserves_actual_observations() {
        let observed = pause_backlog_status_with_deadline(std::future::ready(rustfs_scanner::ScannerPauseBacklogStatus {
            persistence_state: "healthy".to_owned(),
            durable: true,
            ..Default::default()
        }))
        .await;
        assert!(observed.durable);
        assert_eq!(observed.persistence_state, "healthy");

        let started = tokio::time::Instant::now();
        let unavailable = pause_backlog_status_with_deadline(std::future::pending()).await;
        assert_eq!(started.elapsed(), PAUSE_BACKLOG_STATUS_TIMEOUT);
        assert_eq!(unavailable.persistence_state, "unavailable");
        assert!(!unavailable.durable);
        assert!(unavailable.alerting);
        assert_eq!(unavailable.error.as_deref(), Some("scanner pause backlog read timed out"));
        let estimate =
            scanner_catch_up_estimate(&ScannerDataMovementPauseStatus::default(), &unavailable, &ScannerMetricsReport::default());
        assert!(estimate.estimated);
        assert!(!estimate.undiscovered_ilm_items_known);
    }

    #[test]
    fn durable_usage_merge_advances_ex_leader_last_cycle_end_monotonically() {
        use rustfs_scanner_metrics::metrics::ScannerUsagePublicationStatus;

        let mut metrics = ScannerMetricsReport {
            leader_lock_held_by_this_process: false,
            cycles_completed: 5,
            last_cycle_end_unix_secs: 1_000,
            usage_publication: ScannerUsagePublicationStatus {
                scanner_epoch: Some(1),
                cycle: Some(4),
                ..Default::default()
            },
            ..Default::default()
        };

        merge_durable_usage_cycle_into_metrics(
            &mut metrics,
            CachedDurableUsageCycle {
                scanner_epoch: Some(2),
                scanner_cycle: Some(6),
                last_update_unix_secs: 1_120,
            },
        );
        assert_eq!(metrics.last_cycle_end_unix_secs, 1_120);
        assert_eq!(metrics.cycles_completed, 7);
        assert_eq!(metrics.usage_publication.scanner_epoch, Some(2));
        assert_eq!(metrics.usage_publication.cycle, Some(6));

        merge_durable_usage_cycle_into_metrics(
            &mut metrics,
            CachedDurableUsageCycle {
                scanner_epoch: Some(1),
                scanner_cycle: Some(3),
                last_update_unix_secs: 900,
            },
        );
        assert_eq!(metrics.last_cycle_end_unix_secs, 1_120);
        assert_eq!(metrics.cycles_completed, 7);
        assert_eq!(metrics.usage_publication.scanner_epoch, Some(2));
        assert_eq!(metrics.usage_publication.cycle, Some(6));
    }

    #[test]
    fn durable_usage_merge_updates_follower_publication_only_when_strictly_newer() {
        use rustfs_scanner_metrics::metrics::ScannerUsagePublicationStatus;

        let mut follower = ScannerMetricsReport {
            leader_lock_held_by_this_process: false,
            ..Default::default()
        };
        merge_durable_usage_cycle_into_metrics(
            &mut follower,
            CachedDurableUsageCycle {
                scanner_epoch: Some(1),
                scanner_cycle: Some(2),
                last_update_unix_secs: 500,
            },
        );
        assert_eq!(follower.usage_publication.scanner_epoch, Some(1));
        assert_eq!(follower.usage_publication.cycle, Some(2));

        merge_durable_usage_cycle_into_metrics(
            &mut follower,
            CachedDurableUsageCycle {
                scanner_epoch: Some(1),
                scanner_cycle: Some(3),
                last_update_unix_secs: 510,
            },
        );
        assert_eq!(follower.usage_publication.scanner_epoch, Some(1));
        assert_eq!(follower.usage_publication.cycle, Some(3));

        merge_durable_usage_cycle_into_metrics(
            &mut follower,
            CachedDurableUsageCycle {
                scanner_epoch: Some(2),
                scanner_cycle: Some(0),
                last_update_unix_secs: 520,
            },
        );
        assert_eq!(follower.usage_publication.scanner_epoch, Some(2));
        assert_eq!(follower.usage_publication.cycle, Some(0));

        merge_durable_usage_cycle_into_metrics(
            &mut follower,
            CachedDurableUsageCycle {
                scanner_epoch: Some(1),
                scanner_cycle: Some(99),
                last_update_unix_secs: 515,
            },
        );
        assert_eq!(follower.usage_publication.scanner_epoch, Some(2));
        assert_eq!(follower.usage_publication.cycle, Some(0));
        assert_eq!(follower.last_cycle_end_unix_secs, 520);

        let mut active_leader = ScannerMetricsReport {
            leader_lock_held_by_this_process: true,
            last_cycle_end_unix_secs: 500,
            usage_publication: ScannerUsagePublicationStatus {
                scanner_epoch: Some(2),
                cycle: Some(1),
                ..Default::default()
            },
            ..Default::default()
        };
        merge_durable_usage_cycle_into_metrics(
            &mut active_leader,
            CachedDurableUsageCycle {
                scanner_epoch: Some(2),
                scanner_cycle: Some(5),
                last_update_unix_secs: 600,
            },
        );
        assert_eq!(active_leader.usage_publication.scanner_epoch, Some(2));
        assert_eq!(active_leader.usage_publication.cycle, Some(1));
        assert_eq!(active_leader.last_cycle_end_unix_secs, 600);
    }

    #[test]
    fn durable_usage_summary_takes_max_timestamp_across_sources_and_keeps_authoritative_publication() {
        use std::time::{Duration, UNIX_EPOCH};

        let authoritative = rustfs_data_usage::DataUsageInfo {
            scanner_epoch: Some(1),
            scanner_cycle: Some(5),
            last_update: Some(UNIX_EPOCH + Duration::from_secs(1_000)),
            ..Default::default()
        };
        let observed = rustfs_data_usage::DataUsageInfo {
            scanner_epoch: Some(2),
            scanner_cycle: Some(7),
            last_update: Some(UNIX_EPOCH + Duration::from_secs(1_080)),
            ..Default::default()
        };

        let from_observed =
            summarize_durable_usage_cycle(Some(&authoritative), Some(&observed), Some(1_050)).expect("summary should exist");
        assert_eq!(from_observed.scanner_epoch, Some(1));
        assert_eq!(from_observed.scanner_cycle, Some(5));
        assert_eq!(from_observed.last_update_unix_secs, 1_080);

        let from_cycle_state =
            summarize_durable_usage_cycle(Some(&authoritative), Some(&observed), Some(1_150)).expect("summary should exist");
        assert_eq!(from_cycle_state.scanner_epoch, Some(1));
        assert_eq!(from_cycle_state.scanner_cycle, Some(5));
        assert_eq!(from_cycle_state.last_update_unix_secs, 1_150);

        let observed_only = summarize_durable_usage_cycle(None, Some(&observed), None).expect("observed-only summary");
        assert_eq!(observed_only.scanner_epoch, None);
        assert_eq!(observed_only.scanner_cycle, None);
        assert_eq!(observed_only.last_update_unix_secs, 1_080);

        assert_eq!(summarize_durable_usage_cycle(None, None, None), None);
    }

    #[test]
    fn scanner_freshness_uses_durable_catch_up_interval_on_followers() {
        let now = u64::try_from(Utc::now().timestamp().max(0)).expect("non-negative timestamp should fit in u64");
        let metrics = ScannerMetricsReport {
            last_cycle_end_unix_secs: now.saturating_sub(255),
            ..Default::default()
        };
        let mut runtime_config = rustfs_scanner::scanner_runtime_config_status();
        runtime_config.cycle_interval_seconds.value = 60;
        let follower_schedule = rustfs_scanner::ScannerCycleScheduleStatus::default();
        let catching_up = rustfs_scanner::ScannerPauseBacklogStatus {
            durable: true,
            phase: rustfs_scanner::ScannerPauseBacklogPhase::CatchingUp,
            thresholds: rustfs_scanner::ScannerPauseBacklogThresholds {
                catch_up_min_interval_seconds: 300,
                ..Default::default()
            },
            ..Default::default()
        };

        let response = scanner_status_response(
            true,
            metrics.clone(),
            runtime_config.clone(),
            follower_schedule,
            ScannerDataMovementPauseStatus::default(),
            catching_up.clone(),
            None,
        );
        assert_eq!(response.freshness.state, "fresh");
        assert_eq!(response.freshness.max_expected_age_seconds, 600);
        assert_eq!(response.freshness.reason, None);

        let ilm_response = ilm_expiry_status_response(
            true,
            metrics,
            runtime_config,
            follower_schedule,
            ScannerDataMovementPauseStatus::default(),
            catching_up,
        );
        assert_eq!(ilm_response.freshness.state, "fresh");
        assert_eq!(ilm_response.freshness.max_expected_age_seconds, 600);
    }

    #[test]
    fn scanner_freshness_keeps_retry_exhausted_and_rate_limited_stale_on_followers() {
        let now = u64::try_from(Utc::now().timestamp().max(0)).expect("non-negative timestamp should fit in u64");
        let metrics = ScannerMetricsReport {
            last_cycle_end_unix_secs: now.saturating_sub(255),
            ..Default::default()
        };
        let mut runtime_config = rustfs_scanner::scanner_runtime_config_status();
        runtime_config.cycle_interval_seconds.value = 60;
        let follower_schedule = rustfs_scanner::ScannerCycleScheduleStatus::default();

        for backlog in [
            rustfs_scanner::ScannerPauseBacklogStatus {
                durable: true,
                phase: rustfs_scanner::ScannerPauseBacklogPhase::RetryExhausted,
                retry_exhausted: true,
                thresholds: rustfs_scanner::ScannerPauseBacklogThresholds {
                    catch_up_min_interval_seconds: 300,
                    ..Default::default()
                },
                ..Default::default()
            },
            rustfs_scanner::ScannerPauseBacklogStatus {
                durable: true,
                phase: rustfs_scanner::ScannerPauseBacklogPhase::CatchingUp,
                rate_limited: true,
                thresholds: rustfs_scanner::ScannerPauseBacklogThresholds {
                    catch_up_min_interval_seconds: 300,
                    ..Default::default()
                },
                ..Default::default()
            },
            rustfs_scanner::ScannerPauseBacklogStatus {
                durable: false,
                phase: rustfs_scanner::ScannerPauseBacklogPhase::CatchingUp,
                error: Some("ledger read failed".to_string()),
                thresholds: rustfs_scanner::ScannerPauseBacklogThresholds {
                    catch_up_min_interval_seconds: 300,
                    ..Default::default()
                },
                ..Default::default()
            },
        ] {
            let response = scanner_status_response(
                true,
                metrics.clone(),
                runtime_config.clone(),
                follower_schedule,
                ScannerDataMovementPauseStatus::default(),
                backlog,
                None,
            );
            assert_eq!(response.freshness.state, "stale");
            assert_eq!(response.freshness.max_expected_age_seconds, 120);
        }
    }

    fn progress_summary(
        state: cluster_scanner::State,
        current: Option<cluster_scanner::Current>,
        sampled_at: jiff::Timestamp,
    ) -> cluster_scanner::Summary {
        cluster_scanner::Summary {
            state,
            nodes_total: 1,
            nodes_responded: 1,
            sampled_at,
            leader: current.as_ref().map(|current| current.leader.clone()),
            current,
            last_attempt: None,
            last_success_at: None,
            checkpoint: None,
            env_managed_config: Vec::new(),
            config_coverage_complete: true,
            scanner_enabled: None,
        }
    }

    fn scanning_summary(objects_scanned: u64, elapsed_seconds: i64) -> cluster_scanner::Summary {
        let sampled_at = jiff::Timestamp::constant(1_700_000_100, 0);
        let started_at = sampled_at - jiff::SignedDuration::from_secs(elapsed_seconds);
        progress_summary(
            cluster_scanner::State::Scanning,
            Some(cluster_scanner::Current {
                epoch: 9,
                cycle: 7,
                started_at,
                objects_scanned,
                leader: "node-a".to_owned(),
            }),
            sampled_at,
        )
    }

    fn scanning_scope(epoch: u64, cycle: u64) -> ScannerProgressScope {
        ScannerProgressScope {
            scanning: true,
            partial_idle: false,
            unknown: false,
            resumed_sweep: false,
            window: Some(BucketScanWindow {
                epoch,
                cycle,
                resumed_after_ms: None,
            }),
        }
    }

    #[test]
    fn scanner_progress_awaiting_sources_is_remaining_not_active() {
        let names = vec!["waiting".to_owned(), "working".to_owned()];
        let progress = HashMap::from([
            ("waiting".to_owned(), bucket_progress(BucketScanStage::AwaitingSources, None)),
            ("working".to_owned(), bucket_progress(BucketScanStage::Scanning, Some(4))),
        ]);
        let buckets =
            scanner_bucket_progress(&names, &progress, &HashSet::new(), scanning_scope(9, 7), &DataUsageInfo::default());
        assert_eq!((buckets.total, buckets.completed, buckets.active, buckets.remaining), (2, 0, 1, 1));

        let mut active_waiting = bucket_progress(BucketScanStage::AwaitingSources, None);
        active_waiting.active_scanner_cycle_max = Some(7);
        let progress = HashMap::from([
            ("waiting".to_owned(), active_waiting),
            ("working".to_owned(), bucket_progress(BucketScanStage::Scanning, Some(4))),
        ]);
        let buckets =
            scanner_bucket_progress(&names, &progress, &HashSet::new(), scanning_scope(9, 7), &DataUsageInfo::default());
        assert_eq!((buckets.total, buckets.completed, buckets.active, buckets.remaining), (2, 0, 2, 0));
    }

    #[test]
    fn scanner_progress_unknown_state_hides_a_stale_baseline() {
        let summary = cluster_scanner::summarize(
            2,
            &[("node-b".to_owned(), rustfs_madmin::metrics::ScannerNodeSample::default())],
            Some(cluster_scanner::DurableCycle {
                epoch: 9,
                cycle: 7,
                last_success_at: None,
            }),
        );
        assert_eq!(summary.state, cluster_scanner::State::Unknown);
        let names = vec!["one".to_owned(), "two".to_owned()];
        let mut usage = DataUsageInfo::default();
        for name in &names {
            usage.buckets_usage.insert(
                name.clone(),
                rustfs_data_usage::BucketUsageInfo {
                    objects_count: 10,
                    ..Default::default()
                },
            );
        }
        let measured: HashSet<&str> = names.iter().map(String::as_str).collect();
        let progress = HashMap::from([
            ("one".to_owned(), bucket_progress(BucketScanStage::Completed, Some(10))),
            ("two".to_owned(), bucket_progress(BucketScanStage::Completed, Some(10))),
        ]);
        let scope = ScannerProgressScope::from_summary(&summary);
        assert!(scope.unknown);
        let buckets = scanner_bucket_progress(&names, &progress, &measured, scope, &usage);
        assert_eq!((buckets.total, buckets.completed, buckets.active, buckets.remaining), (2, 0, 0, 2));
        assert_eq!(scanned_scanner_objects(&names, &progress, scope, &usage), None);
        let response = scanner_progress_response(
            true,
            &summary,
            ScannerBucketProgressLoad {
                buckets: Some(buckets),
                scanned_objects: Some(20),
                estimated_total_objects: Some(20),
            },
        );
        assert!(response.buckets.is_none());
        assert_eq!(response.objects.scanned, None);
        assert_eq!(response.objects.estimated_total, Some(20));
        assert_eq!(response.objects.estimated_remaining, None);
        assert_eq!(response.eta.reason, Some("scanner_state_unknown"));
    }

    #[test]
    fn scanner_progress_reports_cluster_enablement_consistently_from_either_node() {
        let mut summary = scanning_summary(20, 10);
        summary.scanner_enabled = Some(true);
        let loaded = || ScannerBucketProgressLoad {
            buckets: None,
            scanned_objects: Some(20),
            estimated_total_objects: Some(100),
        };
        let from_disabled = scanner_progress_response(scanner_progress_enabled(&summary, false), &summary, loaded());
        let from_enabled = scanner_progress_response(scanner_progress_enabled(&summary, true), &summary, loaded());
        assert!(from_disabled.enabled && from_enabled.enabled);
        assert_eq!(from_disabled.disabled_reason, None);
        assert_eq!(from_disabled.eta.state, "available");
        assert_eq!(
            serde_json::to_value(&from_disabled).expect("disabled-node progress json"),
            serde_json::to_value(&from_enabled).expect("enabled-node progress json")
        );

        summary.scanner_enabled = Some(false);
        let disabled = scanner_progress_response(scanner_progress_enabled(&summary, true), &summary, loaded());
        assert!(!disabled.enabled);
        assert_eq!(disabled.disabled_reason, Some(format!("disabled by {ENV_SCANNER_ENABLED}")));
        assert_eq!(disabled.eta.reason, Some("scanner_disabled"));
    }

    #[test]
    fn scanner_progress_classifies_completed_active_and_remaining_buckets() {
        let names = vec![
            "done".to_owned(),
            "active".to_owned(),
            "partial".to_owned(),
            "idle".to_owned(),
            "new".to_owned(),
        ];
        let progress = HashMap::from([
            (
                "active".to_owned(),
                BucketScanProgress {
                    stage: BucketScanStage::Scanning,
                    updated_at: 1,
                    objects: Some(3),
                    size: Some(30),
                    sources_observed: 1,
                    sources_total: 2,
                    partial: true,
                    converged: false,
                    scanner_epoch: 9,
                    scanner_cycle: 7,
                    active_scanner_cycle_max: Some(7),
                    blocker: None,
                },
            ),
            (
                "partial".to_owned(),
                BucketScanProgress {
                    stage: BucketScanStage::Completed,
                    updated_at: 1,
                    objects: Some(5),
                    size: Some(50),
                    sources_observed: 2,
                    sources_total: 2,
                    partial: false,
                    converged: true,
                    scanner_epoch: 9,
                    scanner_cycle: 7,
                    active_scanner_cycle_max: None,
                    blocker: None,
                },
            ),
        ]);
        let measured = HashSet::from(["done", "idle"]);
        let summary = scanner_bucket_progress(&names, &progress, &measured, scanning_scope(9, 7), &DataUsageInfo::default());
        let idle =
            scanner_bucket_progress(&names, &progress, &measured, ScannerProgressScope::default(), &DataUsageInfo::default());
        assert_eq!((idle.total, idle.completed, idle.active, idle.remaining), (5, 3, 0, 2));
        assert_eq!((summary.total, summary.completed, summary.active, summary.remaining), (5, 1, 1, 3));
    }

    #[test]
    fn scanner_progress_active_rescan_does_not_count_stale_or_unvisited_buckets_completed() {
        let names = vec![
            "stale-complete".to_owned(),
            "current-complete".to_owned(),
            "active".to_owned(),
            "unvisited".to_owned(),
        ];
        let progress = HashMap::from([
            (
                "stale-complete".to_owned(),
                BucketScanProgress {
                    stage: BucketScanStage::Completed,
                    updated_at: 1,
                    objects: Some(90),
                    size: Some(900),
                    sources_observed: 1,
                    sources_total: 1,
                    partial: false,
                    converged: true,
                    scanner_epoch: 9,
                    scanner_cycle: 6,
                    active_scanner_cycle_max: None,
                    blocker: None,
                },
            ),
            (
                "current-complete".to_owned(),
                BucketScanProgress {
                    stage: BucketScanStage::Completed,
                    updated_at: 2,
                    objects: Some(20),
                    size: Some(200),
                    sources_observed: 1,
                    sources_total: 1,
                    partial: false,
                    converged: true,
                    scanner_epoch: 9,
                    scanner_cycle: 7,
                    active_scanner_cycle_max: None,
                    blocker: None,
                },
            ),
            (
                "active".to_owned(),
                BucketScanProgress {
                    stage: BucketScanStage::Scanning,
                    updated_at: 3,
                    objects: Some(5),
                    size: Some(50),
                    sources_observed: 1,
                    sources_total: 2,
                    partial: true,
                    converged: false,
                    scanner_epoch: 9,
                    scanner_cycle: 7,
                    active_scanner_cycle_max: Some(7),
                    blocker: None,
                },
            ),
        ]);
        let measured = HashSet::from(["stale-complete", "current-complete", "active", "unvisited"]);
        let scope = scanning_scope(9, 7);
        let buckets = scanner_bucket_progress(&names, &progress, &measured, scope, &DataUsageInfo::default());
        assert_eq!(
            (buckets.total, buckets.completed, buckets.active, buckets.remaining),
            (4, 1, 1, 2),
            "a re-scan starts from only the buckets completed in its current cycle"
        );
        assert_eq!(
            scanned_scanner_objects(&names, &progress, scope, &DataUsageInfo::default()),
            Some(25),
            "stale and unvisited bucket baselines are not scanned objects for this cycle"
        );
    }

    #[test]
    fn scanner_progress_retains_first_sweep_and_skewed_sets_until_success() {
        let mut summary = scanning_summary(0, 10);
        let mut earlier = bucket_progress(BucketScanStage::Completed, Some(7));
        earlier.scanner_cycle = 6;
        earlier.updated_at = 12_000;
        let names = vec!["done".to_owned()];
        let usage = DataUsageInfo::default();
        let measured = HashSet::new();
        let progress = HashMap::from([("done".to_owned(), earlier)]);
        let first = ScannerProgressScope::from_summary(&summary);
        assert!(first.window.expect("first scan").contains(9, 6, 12_000));
        assert_eq!(scanned_scanner_objects(&names, &progress, first, &usage), Some(7));

        let mut idle = progress_summary(cluster_scanner::State::Idle, None, summary.sampled_at);
        idle.last_attempt = Some(cluster_scanner::LastAttempt {
            epoch: 9,
            cycle: 7,
            result: "partial".into(),
            partial_reason: None,
            duration_seconds: 1.0,
        });
        let partial = ScannerProgressScope::from_summary(&idle);
        assert!(partial.window.expect("first partial").contains(9, 6, 12_000));
        assert_eq!(scanner_bucket_progress(&names, &progress, &measured, partial, &usage).completed, 1);
        assert_eq!(scanned_scanner_objects(&names, &progress, partial, &usage), Some(7));

        summary.last_success_at = Some(jiff::Timestamp::constant(10, 0));
        summary.last_attempt = idle.last_attempt;
        let resumed = ScannerProgressScope::from_summary(&summary);
        let window = resumed.window.expect("resumed");
        assert!(window.contains(9, 7, 9_950));
        assert!(window.contains(9, 6, 12_000));
        assert!(!window.contains(9, 6, 9_950));
        let mut aggregate = bucket_progress(BucketScanStage::Scanning, Some(14));
        aggregate.scanner_cycle = 6;
        aggregate.updated_at = 9_950;
        aggregate.sources_observed = 2;
        let mixed = HashMap::from([("done".to_owned(), aggregate)]);
        assert_eq!(scanner_bucket_progress(&names, &mixed, &measured, resumed, &usage).active, 1);
        assert_eq!(scanned_scanner_objects(&names, &mixed, resumed, &usage), Some(14));

        let last = summary.last_attempt.as_mut().expect("prior attempt");
        last.cycle = 6;
        last.result = "success".into();
        let fresh = ScannerProgressScope::from_summary(&summary);
        assert!(!fresh.window.expect("fresh scan").contains(9, 6, 12_000));
        assert_eq!(scanned_scanner_objects(&names, &progress, fresh, &usage), Some(0));
        assert_eq!(scanner_bucket_progress(&names, &progress, &measured, fresh, &usage).remaining, 1);
    }

    #[test]
    fn scanner_progress_fresh_post_success_scan_stays_fresh_with_deferred_checkpoint() {
        let mut summary = scanning_summary(0, 10);
        summary.last_attempt = Some(cluster_scanner::LastAttempt {
            epoch: 9,
            cycle: 6,
            result: "success".to_owned(),
            partial_reason: None,
            duration_seconds: 1.0,
        });
        summary.last_success_at = Some(jiff::Timestamp::constant(10, 0));
        summary.checkpoint = Some(rustfs_madmin::metrics::ScannerCheckpointSample {
            resume_after: "bucket/prefix".to_owned(),
            reason: "objects".to_owned(),
            last_event: "saved".to_owned(),
            ..Default::default()
        });
        let fresh = ScannerProgressScope::from_summary(&summary);
        let window = fresh.window.expect("fresh post-success scan window");
        assert_eq!(window.resumed_after_ms, None);
        assert!(!fresh.resumed_sweep);
        assert!(!window.contains(9, 6, 12_000));
        assert!(window.contains(9, 7, 12_000));

        summary.last_attempt.as_mut().expect("prior attempt").cycle = 5;
        let resumed = ScannerProgressScope::from_summary(&summary);
        assert!(resumed.resumed_sweep);
        assert_eq!(resumed.window.expect("non-adjacent attempt window").resumed_after_ms, Some(10_000));
    }

    #[test]
    fn scanner_progress_prior_cycle_deferred_checkpoint_is_not_active() {
        let scope = ScannerProgressScope {
            scanning: true,
            partial_idle: false,
            unknown: false,
            resumed_sweep: true,
            window: Some(BucketScanWindow {
                epoch: 9,
                cycle: 7,
                resumed_after_ms: Some(10_000),
            }),
        };
        let names = vec!["deferred".to_owned()];
        let mut deferred = bucket_progress(BucketScanStage::Scanning, Some(14));
        deferred.scanner_cycle = 6;
        deferred.active_scanner_cycle_max = Some(6);
        deferred.updated_at = 12_000;
        let progress = HashMap::from([("deferred".to_owned(), deferred)]);
        let buckets = scanner_bucket_progress(&names, &progress, &HashSet::new(), scope, &DataUsageInfo::default());
        assert_eq!(
            (buckets.total, buckets.completed, buckets.active, buckets.remaining),
            (1, 0, 0, 1),
            "a deferred prior-cycle checkpoint is pending, not live activity"
        );
    }

    #[test]
    fn scanner_progress_completed_current_source_does_not_make_deferred_checkpoint_active() {
        use rustfs_data_usage::{BUCKET_SCAN_PROGRESS_VERSION, BucketScanProgressSource, aggregate_bucket_scan_progress};

        let scope = ScannerProgressScope {
            scanning: true,
            partial_idle: false,
            unknown: false,
            resumed_sweep: true,
            window: Some(BucketScanWindow {
                epoch: 9,
                cycle: 7,
                resumed_after_ms: Some(10_000),
            }),
        };
        let source = |set_index, stage, scanner_cycle| BucketScanProgressSource {
            version: BUCKET_SCAN_PROGRESS_VERSION,
            bucket: "bucket".to_owned(),
            bucket_incarnation: "identity".to_owned(),
            pool_index: 0,
            set_index,
            set_layout: [1; 32],
            publication_epoch: 0,
            movement_generation: Some(0),
            scanner_epoch: 9,
            scanner_cycle,
            updated_at: 12_000,
            stage,
            objects: Some(7),
            size: Some(77),
            blocker: None,
        };
        let mixed = aggregate_bucket_scan_progress(
            [
                source(0, BucketScanStage::Scanning, 6),
                source(1, BucketScanStage::Completed, 7),
            ],
            &[(0, 0), (0, 1)],
        )
        .expect("mixed resumed sweep progress");
        assert_eq!(mixed.stage, BucketScanStage::Scanning);
        assert_eq!(mixed.scanner_cycle, 6);
        assert_eq!(mixed.active_scanner_cycle_max, Some(6));
        let names = vec!["mixed".to_owned()];
        let progress = HashMap::from([("mixed".to_owned(), mixed)]);
        let buckets = scanner_bucket_progress(&names, &progress, &HashSet::new(), scope, &DataUsageInfo::default());
        assert_eq!(
            (buckets.total, buckets.completed, buckets.active, buckets.remaining),
            (1, 0, 0, 1),
            "a completed source in the current cycle must not promote a deferred prior-cycle checkpoint to active"
        );
    }

    #[test]
    fn scanner_progress_active_post_success_scan_survives_missing_follower_probe() {
        use rustfs_madmin::metrics::{ScannerAttemptSample, ScannerNodeSample};

        let sample = ScannerNodeSample {
            active: true,
            leader: true,
            epoch: Some(9),
            cycle: 7,
            started_at: Some(jiff::Timestamp::constant(1_700_000_000, 0)),
            objects_scanned: 0,
            last_attempt: Some(ScannerAttemptSample {
                epoch: 9,
                cycle: 6,
                result: "success".to_owned(),
                partial_reason: None,
                duration_seconds: 1.0,
            }),
            ..Default::default()
        };
        let summary = cluster_scanner::summarize(
            2,
            &[("node-a".to_owned(), sample)],
            Some(cluster_scanner::DurableCycle {
                epoch: 9,
                cycle: 7,
                last_success_at: Some(jiff::Timestamp::constant(10, 0)),
            }),
        );
        assert_eq!(summary.state, cluster_scanner::State::Scanning);
        assert_eq!((summary.nodes_responded, summary.nodes_total), (1, 2));
        assert_eq!(summary.last_attempt.as_ref().expect("leader prior attempt").cycle, 6);
        let scope = ScannerProgressScope::from_summary(&summary);
        let window = scope.window.expect("scanning window with prior success");
        assert_eq!(window.resumed_after_ms, None);
        assert!(!window.contains(9, 6, 12_000));
        assert!(window.contains(9, 7, 12_000));
    }

    #[test]
    fn scanner_progress_idle_partial_cycle_keeps_unfinished_buckets_remaining() {
        let sampled_at = jiff::Timestamp::constant(1_700_000_100, 0);
        let mut idle = progress_summary(cluster_scanner::State::Idle, None, sampled_at);
        idle.last_attempt = Some(cluster_scanner::LastAttempt {
            epoch: 9,
            cycle: 7,
            result: "partial".to_owned(),
            partial_reason: Some("runtime".to_owned()),
            duration_seconds: 60.0,
        });
        idle.checkpoint = Some(rustfs_madmin::metrics::ScannerCheckpointSample {
            resume_after: "bucket-b/prefix".to_owned(),
            reason: "runtime".to_owned(),
            last_event: "saved".to_owned(),
            ..Default::default()
        });
        let names = vec!["done".to_owned(), "old".to_owned(), "pending".to_owned()];
        let progress = HashMap::from([
            (
                "done".to_owned(),
                BucketScanProgress {
                    stage: BucketScanStage::Completed,
                    updated_at: 1,
                    objects: Some(40),
                    size: Some(400),
                    sources_observed: 1,
                    sources_total: 1,
                    partial: false,
                    converged: true,
                    scanner_epoch: 9,
                    scanner_cycle: 7,
                    active_scanner_cycle_max: None,
                    blocker: None,
                },
            ),
            (
                "old".to_owned(),
                BucketScanProgress {
                    stage: BucketScanStage::Completed,
                    updated_at: 1,
                    objects: Some(60),
                    size: Some(600),
                    sources_observed: 1,
                    sources_total: 1,
                    partial: false,
                    converged: true,
                    scanner_epoch: 8,
                    scanner_cycle: 6,
                    active_scanner_cycle_max: None,
                    blocker: None,
                },
            ),
        ]);
        let measured = HashSet::from(["done", "old", "pending"]);
        let scope = ScannerProgressScope::from_summary(&idle);
        assert!(scope.partial_idle);
        let buckets = scanner_bucket_progress(&names, &progress, &measured, scope, &DataUsageInfo::default());
        assert_eq!((buckets.completed, buckets.active, buckets.remaining), (1, 0, 2));
        let scanned = scanned_scanner_objects(&names, &progress, scope, &DataUsageInfo::default());
        assert_eq!(scanned, Some(40));
        let response = scanner_progress_response(
            true,
            &idle,
            ScannerBucketProgressLoad {
                buckets: Some(buckets),
                scanned_objects: scanned,
                estimated_total_objects: Some(100),
            },
        );
        assert_eq!(response.objects.scanned, Some(40));
        assert_eq!(response.objects.estimated_remaining, Some(60));
        let buckets = response.buckets.expect("buckets");
        assert_eq!((buckets.completed, buckets.remaining), (1, 2));
    }

    #[test]
    fn scanner_progress_idle_checkpoint_without_unfinished_attempt_is_not_partial() {
        let mut idle = progress_summary(cluster_scanner::State::Idle, None, jiff::Timestamp::constant(1_700_000_100, 0));
        idle.last_attempt = Some(cluster_scanner::LastAttempt {
            epoch: 9,
            cycle: 7,
            result: "success".to_owned(),
            partial_reason: None,
            duration_seconds: 1.0,
        });
        idle.checkpoint = Some(rustfs_madmin::metrics::ScannerCheckpointSample {
            resume_after: "bucket/prefix".to_owned(),
            reason: "runtime".to_owned(),
            last_event: "saved".to_owned(),
            ..Default::default()
        });
        let scope = ScannerProgressScope::from_summary(&idle);
        assert!(!scope.partial_idle);
        assert!(scope.window.is_none());
        let names = vec!["done".to_owned()];
        let progress = HashMap::from([("done".to_owned(), bucket_progress(BucketScanStage::Completed, Some(40)))]);
        let buckets = scanner_bucket_progress(&names, &progress, &HashSet::new(), scope, &DataUsageInfo::default());
        assert_eq!((buckets.completed, buckets.active, buckets.remaining), (1, 0, 0));
        assert_eq!(scanned_scanner_objects(&names, &progress, scope, &DataUsageInfo::default()), Some(40));
    }

    #[test]
    fn scanner_progress_uses_certified_buckets_across_resumes_without_a_leader_cursor() {
        let mut summary = progress_summary(cluster_scanner::State::Idle, None, jiff::Timestamp::constant(20, 0));
        summary.last_success_at = Some(jiff::Timestamp::constant(10, 0));
        let names = vec!["certified".to_owned(), "old".to_owned(), "pending".to_owned()];
        let mut usage = DataUsageInfo::default();
        for (name, cycle, when) in [("certified", 6, 12), ("old", 5, 9)] {
            let mut row = rustfs_data_usage::BucketUsageInfo {
                objects_count: 40,
                ..Default::default()
            };
            row.certify(rustfs_data_usage::BucketUsageCertification {
                epoch: 9,
                cycle,
                certified_at: std::time::UNIX_EPOCH + Duration::from_secs(when),
            });
            usage.buckets_usage.insert(name.to_owned(), row);
        }
        let measured = HashSet::from(["certified", "old", "pending"]);
        for result in ["partial", "error", "cancelled", "lock_lost"] {
            summary.last_attempt = Some(cluster_scanner::LastAttempt {
                epoch: 9,
                cycle: 7,
                result: result.into(),
                partial_reason: None,
                duration_seconds: 2.0,
            });
            let scope = ScannerProgressScope::from_summary(&summary);
            let progress = HashMap::new();
            let buckets = scanner_bucket_progress(&names, &progress, &measured, scope, &usage);
            assert_eq!((buckets.completed, buckets.active, buckets.remaining), (1, 0, 2));
            let scanned_objects = scanned_scanner_objects(&names, &progress, scope, &usage);
            let response = scanner_progress_response(
                true,
                &summary,
                ScannerBucketProgressLoad {
                    buckets: Some(buckets),
                    scanned_objects,
                    estimated_total_objects: Some(100),
                },
            );
            assert_eq!(response.objects.scanned, Some(40));
            assert_eq!(response.objects.estimated_remaining, Some(60));
        }
        let mut scanning = scanning_summary(5, 10);
        scanning.last_success_at = summary.last_success_at;
        let scope = ScannerProgressScope::from_summary(&scanning);
        let progress = HashMap::from([("certified".to_owned(), bucket_progress(BucketScanStage::Scanning, Some(5)))]);
        assert_eq!(scanned_scanner_objects(&names, &progress, scope, &usage), Some(5));
        let enumerating = HashMap::from([("certified".to_owned(), bucket_progress(BucketScanStage::Enumerating, None))]);
        assert_eq!(scanned_scanner_objects(&names, &enumerating, scope, &usage), Some(0));
        let buckets = scanner_bucket_progress(&names, &progress, &measured, scope, &usage);
        assert_eq!((buckets.completed, buckets.active, buckets.remaining), (0, 1, 2));
    }

    #[test]
    fn scanner_progress_estimates_only_from_a_complete_measured_baseline() {
        let names = vec!["one".to_owned(), "two".to_owned()];
        let mut usage = DataUsageInfo::default();
        usage.buckets_usage.insert(
            "one".to_owned(),
            rustfs_data_usage::BucketUsageInfo {
                objects_count: 120,
                ..Default::default()
            },
        );
        let measured = HashSet::from(["one"]);
        assert_eq!(estimated_scanner_total_objects(&names, &usage, &measured), None);
        usage.buckets_usage.insert(
            "two".to_owned(),
            rustfs_data_usage::BucketUsageInfo {
                objects_count: 80,
                ..Default::default()
            },
        );
        let measured = HashSet::from(["one", "two"]);
        assert_eq!(estimated_scanner_total_objects(&names, &usage, &measured), Some(200));
        usage.buckets_usage.get_mut("two").expect("two buckets").objects_count = u64::MAX;
        assert_eq!(estimated_scanner_total_objects(&names, &usage, &measured), None);
    }

    fn bucket_progress(stage: BucketScanStage, objects: Option<u64>) -> BucketScanProgress {
        BucketScanProgress {
            stage,
            updated_at: 1,
            objects,
            size: objects.map(|objects| objects.saturating_mul(10)),
            sources_observed: 1,
            sources_total: 2,
            partial: stage != BucketScanStage::Completed,
            converged: stage == BucketScanStage::Completed,
            scanner_epoch: 9,
            scanner_cycle: 7,
            active_scanner_cycle_max: matches!(stage, BucketScanStage::Scanning | BucketScanStage::Enumerating).then_some(7),
            blocker: None,
        }
    }

    #[test]
    fn scanner_progress_counts_cumulative_scanned_objects_across_partial_buckets() {
        let names = vec!["done".to_owned(), "active".to_owned(), "fresh".to_owned()];
        let progress = HashMap::from([
            ("done".to_owned(), bucket_progress(BucketScanStage::Completed, Some(100))),
            ("active".to_owned(), bucket_progress(BucketScanStage::Scanning, Some(40))),
        ]);
        assert_eq!(
            scanned_scanner_objects(&names, &progress, scanning_scope(9, 7), &DataUsageInfo::default()),
            Some(140)
        );
        assert_eq!(
            scanned_scanner_objects(&names, &progress, ScannerProgressScope::default(), &DataUsageInfo::default()),
            Some(100)
        );
        let overflowing = HashMap::from([
            ("done".to_owned(), bucket_progress(BucketScanStage::Completed, Some(u64::MAX))),
            ("active".to_owned(), bucket_progress(BucketScanStage::Scanning, Some(1))),
        ]);
        assert_eq!(
            scanned_scanner_objects(&names, &overflowing, scanning_scope(9, 7), &DataUsageInfo::default()),
            None
        );
    }

    #[test]
    fn scanner_progress_does_not_count_prior_cycle_baselines_as_scanned() {
        let scanning = scanning_summary(30, 10);
        let response = scanner_progress_response(
            true,
            &scanning,
            ScannerBucketProgressLoad {
                buckets: Some(ScannerBucketProgress {
                    total: 1,
                    completed: 1,
                    active: 0,
                    remaining: 0,
                }),
                scanned_objects: Some(0),
                estimated_total_objects: Some(100),
            },
        );
        assert_eq!(response.objects.scanned, Some(30));
        assert_eq!(response.objects.estimated_remaining, Some(70));
        assert_eq!(response.eta.seconds, Some(24));

        let unavailable = scanner_progress_response(
            true,
            &scanning_summary(20, 10),
            ScannerBucketProgressLoad {
                buckets: None,
                scanned_objects: None,
                estimated_total_objects: Some(100),
            },
        );
        assert_eq!(unavailable.objects.scanned, Some(20));
        assert_eq!(unavailable.objects.estimated_remaining, Some(80));
        assert_eq!(unavailable.eta.seconds, Some(40));

        let mut resumed = scanning_summary(20, 10);
        resumed.last_attempt = Some(cluster_scanner::LastAttempt {
            epoch: 9,
            cycle: 6,
            result: "partial".into(),
            partial_reason: Some("runtime".into()),
            duration_seconds: 10.0,
        });
        let resumed_unavailable = scanner_progress_response(
            true,
            &resumed,
            ScannerBucketProgressLoad {
                buckets: None,
                scanned_objects: None,
                estimated_total_objects: Some(1_000),
            },
        );
        assert_eq!(resumed_unavailable.objects.scanned, None);
        assert_eq!(resumed_unavailable.objects.estimated_total, Some(1_000));
        assert_eq!(resumed_unavailable.objects.estimated_remaining, None);
        assert_eq!(resumed_unavailable.objects.observed_rate_per_second, Some(2.0));
        assert_eq!(resumed_unavailable.eta.state, "insufficient_information");
        assert_eq!(resumed_unavailable.eta.seconds, None);
        assert_eq!(resumed_unavailable.eta.reason, Some("resumed_progress_unavailable"));

        let resumed_loaded = scanner_progress_response(
            true,
            &resumed,
            ScannerBucketProgressLoad {
                buckets: None,
                scanned_objects: Some(820),
                estimated_total_objects: Some(1_000),
            },
        );
        assert_eq!(resumed_loaded.objects.scanned, Some(820));
        assert_eq!(resumed_loaded.objects.estimated_remaining, Some(180));
        assert_eq!(resumed_loaded.eta.seconds, Some(90));
    }

    #[test]
    fn scanner_progress_reports_a_complete_idle_baseline_and_reached_rows() {
        let sampled_at = jiff::Timestamp::constant(1_700_000_100, 0);
        let idle = progress_summary(cluster_scanner::State::Idle, None, sampled_at);
        let complete = scanner_progress_response(
            true,
            &idle,
            ScannerBucketProgressLoad {
                buckets: Some(ScannerBucketProgress {
                    total: 1,
                    completed: 1,
                    active: 0,
                    remaining: 0,
                }),
                scanned_objects: Some(0),
                estimated_total_objects: Some(100),
            },
        );
        assert_eq!(complete.objects.scanned, Some(100));
        assert_eq!(complete.objects.estimated_remaining, Some(0));
        assert_eq!(complete.eta.reason, Some("not_scanning"));
    }

    #[test]
    fn scanner_progress_eta_uses_cumulative_scanned_objects_when_available() {
        let scanning = scanning_summary(500, 100);
        let response = scanner_progress_response(
            true,
            &scanning,
            ScannerBucketProgressLoad {
                buckets: None,
                scanned_objects: Some(1_200),
                estimated_total_objects: Some(1_500),
            },
        );
        assert_eq!(response.objects.scanned, Some(1_200));
        assert_eq!(response.objects.estimated_remaining, Some(300));
        assert_eq!(response.objects.observed_rate_per_second, Some(5.0));
        assert_eq!(response.eta.state, "available");
        assert_eq!(response.eta.seconds, Some(60));
    }

    #[test]
    fn scanner_progress_eta_uses_observed_rate_and_fails_closed_when_information_is_missing() {
        let scanning = scanning_summary(1_000, 100);
        let response = scanner_progress_response(
            true,
            &scanning,
            ScannerBucketProgressLoad {
                buckets: None,
                scanned_objects: None,
                estimated_total_objects: Some(1_500),
            },
        );
        assert_eq!(response.eta.state, "available");
        assert_eq!(response.eta.seconds, Some(50));
        assert_eq!(response.eta.reason, None);
        assert_eq!(response.objects.scanned, Some(1_000));
        assert_eq!(response.objects.estimated_remaining, Some(500));
        assert_eq!(response.objects.observed_rate_per_second, Some(10.0));

        let no_baseline = scanner_progress_response(true, &scanning, ScannerBucketProgressLoad::default());
        assert_eq!(no_baseline.eta.state, "insufficient_information");
        assert_eq!(no_baseline.eta.reason, Some("no_object_baseline"));
        assert_eq!(no_baseline.objects.estimated_remaining, None);

        let idle = progress_summary(cluster_scanner::State::Idle, None, scanning.sampled_at);
        assert_eq!(
            scanner_progress_response(
                true,
                &idle,
                ScannerBucketProgressLoad {
                    buckets: None,
                    scanned_objects: None,
                    estimated_total_objects: Some(0)
                }
            )
            .eta
            .reason,
            Some("not_scanning")
        );
        assert_eq!(
            scanner_progress_response(true, &scanning, ScannerBucketProgressLoad::default())
                .eta
                .reason,
            Some("no_object_baseline")
        );
        let disabled = scanner_progress_response(false, &scanning, ScannerBucketProgressLoad::default());
        assert_eq!(disabled.eta.reason, Some("scanner_disabled"));
        assert_eq!(
            scanner_progress_response(
                true,
                &progress_summary(cluster_scanner::State::Unknown, None, scanning.sampled_at),
                ScannerBucketProgressLoad::default()
            )
            .eta
            .reason,
            Some("scanner_state_unknown")
        );
    }

    #[test]
    fn scanner_progress_eta_rejects_short_or_empty_observations_and_reached_baseline() {
        let short = scanning_summary(5, 0);
        assert_eq!(
            scanner_progress_response(
                true,
                &short,
                ScannerBucketProgressLoad {
                    buckets: None,
                    scanned_objects: None,
                    estimated_total_objects: Some(100),
                }
            )
            .eta
            .reason,
            Some("insufficient_observation_window")
        );
        let skewed = scanning_summary(5, -30);
        assert_eq!(
            scanner_progress_response(
                true,
                &skewed,
                ScannerBucketProgressLoad {
                    buckets: None,
                    scanned_objects: None,
                    estimated_total_objects: Some(100),
                }
            )
            .eta
            .reason,
            Some("insufficient_observation_window")
        );
        let empty = scanning_summary(0, 10);
        assert_eq!(
            scanner_progress_response(
                true,
                &empty,
                ScannerBucketProgressLoad {
                    buckets: None,
                    scanned_objects: None,
                    estimated_total_objects: Some(100),
                }
            )
            .eta
            .reason,
            Some("no_observed_throughput")
        );
        let reached = scanner_progress_response(
            true,
            &scanning_summary(200, 100),
            ScannerBucketProgressLoad {
                buckets: None,
                scanned_objects: None,
                estimated_total_objects: Some(100),
            },
        );
        assert_eq!(reached.objects.estimated_remaining, Some(0));
        assert_eq!(reached.eta.reason, Some("baseline_reached"));

        let overflow = scanner_progress_response(
            true,
            &scanning_summary(100, 100),
            ScannerBucketProgressLoad {
                buckets: None,
                scanned_objects: Some(0),
                estimated_total_objects: Some(u64::MAX),
            },
        );
        assert_eq!(overflow.eta.reason, Some("estimate_unavailable"));
        assert_eq!(overflow.eta.seconds, None);
    }

    #[test]
    fn scanner_v5_schemas_match_serialized_control_responses() {
        use serde_json::Value;

        fn assert_fields(schema: &Value, value: &Value) {
            if let Some(fields) = value.as_object() {
                assert_eq!(schema["additionalProperties"], false);
                assert_eq!(schema["properties"].as_object().unwrap().len(), fields.len());
                let required = schema["required"].as_array().unwrap();
                assert_eq!(required.len(), fields.len());
                for (key, field) in fields {
                    assert!(required.iter().any(|name| name == key.as_str()), "{key}");
                    assert_fields(&schema["properties"][key.as_str()], field);
                }
            } else if value.is_null() {
                assert!(schema["type"].as_array().unwrap().iter().any(|kind| kind == "null"));
            } else if let Some(choices) = schema["enum"].as_array() {
                assert!(choices.contains(value), "{value}");
            }
        }

        let doc: Value = serde_json::from_str(include_str!("../openapi.v5.json")).unwrap();
        let schemas = &doc["components"]["schemas"];
        let mut summary = scanning_summary(10, 10);
        let mut progress = scanner_progress_response(true, &summary, ScannerBucketProgressLoad::default());
        assert_fields(&schemas["ScannerProgress"], &serde_json::to_value(&progress).unwrap());
        progress.last_attempt = Some(ScannerProgressAttempt {
            cycle: 6,
            result: "partial".to_owned(),
            partial_reason: None,
            duration_seconds: 1.0,
        });
        progress.buckets = Some(ScannerBucketProgress {
            total: 1,
            completed: 0,
            active: 1,
            remaining: 0,
        });
        progress.checkpoint = Some(Default::default());
        assert_fields(&schemas["ScannerProgress"], &serde_json::to_value(progress).unwrap());
        summary.config_coverage_complete = false;
        let config = serde_json::to_value(scanner_config_response(false, &summary)).unwrap();
        assert_fields(&schemas["ScannerConfig"], &config);
        assert_eq!(config["can_update"], false);
        assert_eq!(config["config_coverage_complete"], false);
    }

    #[test]
    fn scanner_progress_response_serializes_unavailable_sections_as_null() {
        let sampled_at = jiff::Timestamp::constant(1_700_000_100, 0);
        let idle = progress_summary(cluster_scanner::State::Idle, None, sampled_at);
        let response = scanner_progress_response(true, &idle, ScannerBucketProgressLoad::default());
        let json = serde_json::to_value(&response).expect("progress response json");
        assert_eq!(json["enabled"], true);
        assert_eq!(json["state"], "idle");
        assert!(json["disabled_reason"].is_null());
        assert!(json["cycle"].is_null());
        assert!(json["buckets"].is_null());
        assert!(json["checkpoint"].is_null());
        assert_eq!(json["nodes_total"], 1);
        assert_eq!(json["nodes_responded"], 1);
        assert_eq!(json["eta"]["state"], "insufficient_information");
        assert_eq!(json["eta"]["reason"], "not_scanning");
        assert!(json["eta"]["seconds"].is_null());
        assert!(json["objects"]["scanned"].is_null());

        let mut scanning = scanning_summary(10, 10);
        scanning.checkpoint = Some(rustfs_madmin::metrics::ScannerCheckpointSample {
            resume_after: "bucket/prefix".to_owned(),
            reason: "objects".to_owned(),
            last_event: "used".to_owned(),
            persisted_sets: 2,
            used: 1,
            ..Default::default()
        });
        let json = serde_json::to_value(scanner_progress_response(true, &scanning, ScannerBucketProgressLoad::default()))
            .expect("checkpoint progress json");
        assert_eq!(json["checkpoint"]["resume_after"], "bucket/prefix");
        assert_eq!(json["checkpoint"]["used"], 1);
    }

    #[tokio::test]
    async fn scanner_progress_and_config_gates_reject_missing_credentials() {
        let progress = crate::admin::operation::test_support::TestRequest::new(Method::GET, "/rustfs/admin/v3/scanner/progress")
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::from(String::new()))
            .build();
        let error = validate_scanner_status_request(&progress)
            .await
            .expect_err("progress without credentials must be rejected");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some("missing credentials"));

        let config = crate::admin::operation::test_support::TestRequest::new(Method::GET, "/rustfs/admin/v3/scanner/config")
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::from(String::new()))
            .build();
        let error = scanner_config_can_update(&config)
            .await
            .expect_err("config without credentials must be rejected");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some("missing credentials"));
    }

    #[test]
    fn scanner_config_response_serializes_effective_values_and_update_capability() {
        let mut summary = scanning_summary(30, 10);
        summary.env_managed_config = vec![
            SCANNER_DELAY.to_owned(),
            SCANNER_SPEED.to_owned(),
            SCANNER_MAX_WAIT.to_owned(),
            SCANNER_CYCLE.to_owned(),
            SCANNER_START_DELAY.to_owned(),
            SCANNER_WALKERS_PER_DISK.to_owned(),
        ];
        let mut response = scanner_config_response(false, &summary);
        response.delay = ScannerRuntimeConfigValue {
            value: 2.0,
            source: ScannerRuntimeConfigSource::Default,
        };
        let json = serde_json::to_value(response).expect("config response json");
        assert_eq!(
            json["env_managed_config"],
            serde_json::json!([
                "cycle_interval_seconds",
                "delay",
                "max_wait_seconds",
                "speed",
                "start_delay_seconds",
                "walkers_per_disk"
            ])
        );
        assert_eq!(json["config_coverage_complete"], true);
        assert_eq!(json["can_update"], false);
        assert_eq!(json["delay"]["value"], 2.0, "delay is a dimensionless sleep multiplier");
        assert!(json.get("delay_seconds").is_none());
        assert!(json["speed"]["value"].is_string());
        assert!(json["speed"]["source"].is_string());
        assert!(json["cycle_interval_seconds"]["value"].is_u64());
        assert!(json["start_delay_seconds"]["source"].is_string());
        assert!(json["walkers_per_disk"]["value"].is_u64());
        assert!(json["disk_io_budget_iops"]["value"].is_string());
    }

    #[test]
    fn scanner_config_parses_canonical_values_and_rejects_invalid_input() {
        let entries = parse_scanner_config_update(ScannerConfigUpdateRequest {
            speed: Some(" FAST ".to_owned()),
            max_concurrent_set_scans: Some(0),
            max_concurrent_disk_scans: Some(8),
            walkers_per_disk: Some(4),
            disk_io_budget_iops: Some(" AUTO ".to_owned()),
            disk_io_budget_bytes_per_sec: Some("1024".to_owned()),
        })
        .expect("valid scanner config update");
        let values: HashMap<_, _> = entries.iter().map(|entry| (entry.key, entry.value.as_str())).collect();
        assert_eq!(values[SCANNER_SPEED], "fast");
        assert_eq!(values[SCANNER_MAX_CONCURRENT_SET_SCANS], "0");
        assert_eq!(values[SCANNER_MAX_CONCURRENT_DISK_SCANS], "8");
        assert_eq!(values[SCANNER_WALKERS_PER_DISK], "4");
        assert_eq!(values[SCANNER_DISK_IO_BUDGET_IOPS], "auto");
        assert_eq!(values[SCANNER_DISK_IO_BUDGET_BYTES_PER_SEC], "1024");

        for request in [
            ScannerConfigUpdateRequest {
                speed: Some("warp".to_owned()),
                ..Default::default()
            },
            ScannerConfigUpdateRequest {
                walkers_per_disk: Some(0),
                ..Default::default()
            },
            ScannerConfigUpdateRequest {
                walkers_per_disk: Some(MAX_SCANNER_WALKERS_PER_DISK + 1),
                ..Default::default()
            },
            ScannerConfigUpdateRequest {
                disk_io_budget_iops: Some("fast".to_owned()),
                ..Default::default()
            },
            ScannerConfigUpdateRequest::default(),
        ] {
            assert_eq!(
                parse_scanner_config_update(request).expect_err("invalid update").code(),
                &S3ErrorCode::InvalidRequest
            );
        }
    }

    proptest::proptest! {
        #[test]
        fn scanner_config_walkers_preserve_boundaries(walkers in 0_usize..=MAX_SCANNER_WALKERS_PER_DISK + 1) {
            let document = serde_json::json!({"walkers_per_disk": walkers});
            let request = serde_json::from_value(document).expect("numeric field");
            proptest::prop_assert_eq!(parse_scanner_config_update(request).is_ok(), (1..=MAX_SCANNER_WALKERS_PER_DISK).contains(&walkers));
        }

        #[test]
        fn scanner_config_untrusted_payload_never_panics(bytes in proptest::collection::vec(proptest::prelude::any::<u8>(), 0..512)) {
            if let Ok(request) = serde_json::from_slice::<ScannerConfigUpdateRequest>(&bytes) {
                let _ = parse_scanner_config_update(request);
            }
        }
    }

    fn update_request_with_speed() -> ScannerConfigUpdateRequest {
        ScannerConfigUpdateRequest {
            speed: Some("fast".to_owned()),
            ..Default::default()
        }
    }

    #[test]
    fn scanner_config_entries_update_only_the_scanner_target() {
        let entries = parse_scanner_config_update(update_request_with_speed()).expect("valid speed update");
        let mut config = ServerConfig::new();
        config
            .0
            .entry("other".to_owned())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_owned())
            .or_default()
            .insert("key".to_owned(), "value".to_owned());
        set_scanner_config_entries(&mut config, &entries);
        assert_eq!(
            config
                .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                .and_then(|kvs| kvs.lookup(SCANNER_SPEED)),
            Some("fast".to_owned())
        );
        assert!(config.0.contains_key("other"));
        rustfs_scanner::validate_scanner_runtime_config(&config).expect("updated scanner config validates");
    }

    #[test]
    fn scanner_config_rejects_environment_managed_fields() {
        let entries = parse_scanner_config_update(update_request_with_speed()).expect("valid speed update");
        let mut status = rustfs_scanner::scanner_runtime_config_status();
        status.speed.source = ScannerRuntimeConfigSource::Env;
        status.delay.source = ScannerRuntimeConfigSource::Env;
        let error =
            ensure_scanner_config_writable_with_status(&status, &entries, &[]).expect_err("env source must reject update");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            error
                .message()
                .is_some_and(|message| message.contains("RUSTFS_SCANNER_SPEED"))
        );
        status.speed.source = ScannerRuntimeConfigSource::Config;
        status.delay.source = ScannerRuntimeConfigSource::Config;
        let error = ensure_scanner_config_writable_with_status(&status, &entries, &["speed".to_owned()])
            .expect_err("a peer environment override must reject the update");
        assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            error
                .message()
                .is_some_and(|message| message.contains("RUSTFS_SCANNER_SPEED"))
        );
        ensure_scanner_config_writable_with_status(&status, &entries, &["walkers_per_disk".to_owned()])
            .expect("unrelated cluster environment overrides do not lock this field");
    }

    #[test]
    fn scanner_config_speed_rejects_environment_managed_pacing_overrides() {
        let entries = parse_scanner_config_update(update_request_with_speed()).expect("speed");
        let mut status = rustfs_scanner::scanner_runtime_config_status();
        for key in [SCANNER_DELAY, SCANNER_MAX_WAIT, SCANNER_CYCLE, SCANNER_START_DELAY] {
            let err =
                ensure_scanner_config_writable_with_status(&status, &entries, &[key.to_owned()]).expect_err("peer override");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        }
        status.start_delay_seconds.source = ScannerRuntimeConfigSource::Env;
        assert!(ensure_scanner_config_writable_with_status(&status, &entries, &[]).is_err());
    }

    #[test]
    fn scanner_config_speed_update_clears_hidden_pacing_overrides() {
        let entries = parse_scanner_config_update(update_request_with_speed()).expect("valid speed update");
        let mut config = ServerConfig::new();
        let target = config
            .0
            .entry(SCANNER_SUB_SYS.to_owned())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_owned())
            .or_default();
        for (key, value) in [
            (SCANNER_DELAY, "9"),
            (SCANNER_MAX_WAIT, "30"),
            (SCANNER_CYCLE, "600"),
            (SCANNER_START_DELAY, "10"),
            (SCANNER_MAX_CONCURRENT_SET_SCANS, "2"),
        ] {
            target.insert(key.to_owned(), value.to_owned());
        }
        set_scanner_config_entries(&mut config, &entries);
        let kvs = config.get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER).expect("scanner target");
        assert_eq!(kvs.lookup(SCANNER_SPEED), Some("fast".to_owned()));
        assert_eq!(kvs.lookup(SCANNER_DELAY), None);
        assert_eq!(kvs.lookup(SCANNER_MAX_WAIT), None);
        assert_eq!(kvs.lookup(SCANNER_CYCLE), None);
        assert_eq!(kvs.lookup(SCANNER_START_DELAY), None);
        assert_eq!(kvs.lookup(SCANNER_MAX_CONCURRENT_SET_SCANS), Some("2".to_owned()));
    }

    #[test]
    fn scanner_config_unrelated_update_keeps_pacing_overrides() {
        let entries = vec![ScannerConfigEntry {
            key: SCANNER_WALKERS_PER_DISK,
            env_key: ENV_SCANNER_WALKERS_PER_DISK,
            value: "3".to_owned(),
        }];
        let mut config = ServerConfig::new();
        config
            .0
            .entry(SCANNER_SUB_SYS.to_owned())
            .or_default()
            .entry(DEFAULT_DELIMITER.to_owned())
            .or_default()
            .insert(SCANNER_DELAY.to_owned(), "9".to_owned());
        set_scanner_config_entries(&mut config, &entries);
        let kvs = config.get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER).expect("scanner target");
        assert_eq!(kvs.lookup(SCANNER_DELAY), Some("9".to_owned()));
        assert_eq!(kvs.lookup(SCANNER_WALKERS_PER_DISK), Some("3".to_owned()));
    }

    #[test]
    fn scanner_config_rejects_raw_environment_presence_before_persistence() {
        const TEST_ENV_KEY: &str = "RUSTFS_TEST_SCANNER_CONFIG_ENV_OVERRIDE";
        temp_env::with_vars([(TEST_ENV_KEY, Some("not-a-number"))], || {
            let mut status = rustfs_scanner::scanner_runtime_config_status();
            status.walkers_per_disk.source = ScannerRuntimeConfigSource::Config;
            let entries = vec![ScannerConfigEntry {
                key: SCANNER_WALKERS_PER_DISK,
                env_key: TEST_ENV_KEY,
                value: "2".to_owned(),
            }];
            let error = ensure_scanner_config_writable_with_status(&status, &entries, &[])
                .expect_err("raw environment presence must still lock the field");
            assert_eq!(error.code(), &S3ErrorCode::InvalidRequest);
            assert!(error.message().is_some_and(|message| message.contains(TEST_ENV_KEY)));
        });
    }

    #[test]
    #[serial_test::serial]
    fn scanner_config_handlers_enforce_iam_and_report_update_capability() {
        crate::app::gating_test_env::run_large_stack_test("scanner-config-handler-authz", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }
            struct RestoreAppContext(Option<Arc<AppContext>>);
            impl Drop for RestoreAppContext {
                fn drop(&mut self) {
                    if let Some(previous) = self.0.take() {
                        publish_test_app_context(previous);
                    }
                }
            }

            let _restore = RestoreAppContext(crate::runtime_sources::current_app_context());
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let secret = "scanner-config-secret-1234";

            for (user, policy_name, document) in [
                (
                    "scanner-config-non-admin",
                    "scanner-s3-only",
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::example"]}]}"#.as_slice(),
                ),
                (
                    "scanner-config-server-info",
                    "scanner-server-info",
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:ServerInfo"]}]}"#.as_slice(),
                ),
                (
                    "scanner-config-only",
                    "scanner-config-update",
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:ConfigUpdate"]}]}"#.as_slice(),
                ),
                (
                    "scanner-config-admin",
                    "scanner-server-info-config-update",
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:ServerInfo","admin:ConfigUpdate"]}]}"#.as_slice(),
                ),
            ] {
                iam.create_user(
                    user,
                    &AddOrUpdateUserReq {
                        secret_key: secret.to_owned(),
                        policy: None,
                        status: AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create test user");
                iam.set_policy(policy_name, Policy::parse_config(document).expect("parse policy"))
                    .await
                    .expect("save policy");
                iam.policy_db_set(user, UserType::Reg, false, policy_name)
                    .await
                    .expect("attach policy");
            }

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "scanner-config-root".to_owned(),
                secret_key: "scanner-config-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            for denied_user in ["scanner-config-non-admin", "scanner-config-only"] {
                let req = TestRequest::new(Method::GET, "/rustfs/admin/v3/scanner/config")
                    .credentials(denied_user, secret, None)
                    .body(Body::from(String::new()))
                    .build();
                let err = ScannerConfigHandler {}
                    .call(req, Params::default())
                    .await
                    .expect_err("GET config requires admin:ServerInfo");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            }

            for (user, expected_can_update) in [("scanner-config-server-info", false), ("scanner-config-admin", true)] {
                let req = TestRequest::new(Method::GET, "/rustfs/admin/v3/scanner/config")
                    .credentials(user, secret, None)
                    .body(Body::from(String::new()))
                    .build();
                let response = ScannerConfigHandler {}
                    .call(req, Params::default())
                    .await
                    .expect("GET config allowed");
                let (_, _, mut body) = response.into_parts();
                let bytes = body.store_all_limited(4096).await.expect("config body");
                let json: serde_json::Value = serde_json::from_slice(&bytes).expect("config json");
                assert_eq!(json["can_update"], expected_can_update, "{user}");
            }

            for denied_user in ["scanner-config-non-admin", "scanner-config-server-info"] {
                let req = TestRequest::new(Method::PUT, "/rustfs/admin/v3/scanner/config")
                    .credentials(denied_user, secret, None)
                    .body(Body::from(r#"{"speed":"fast"}"#))
                    .build();
                let err = ScannerConfigUpdateHandler {}
                    .call(req, Params::default())
                    .await
                    .expect_err("PUT config requires admin:ConfigUpdate");
                assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            }

            let unknown_caller = TestRequest::new(Method::GET, "/rustfs/admin/v3/scanner/config")
                .credentials("scanner-config-unknown", secret, None)
                .body(Body::from(String::new()))
                .build();
            let err = ScannerConfigHandler {}
                .call(unknown_caller, Params::default())
                .await
                .expect_err("authentication failures must not be rewritten as AccessDenied");
            assert_eq!(err.code(), &S3ErrorCode::InvalidAccessKeyId);

            for body in [String::new(), "{".to_owned()] {
                let req = TestRequest::new(Method::PUT, "/rustfs/admin/v3/scanner/config")
                    .credentials("scanner-config-admin", secret, None)
                    .body(Body::from(body))
                    .build();
                let err = ScannerConfigUpdateHandler {}
                    .call(req, Params::default())
                    .await
                    .expect_err("malformed config update must be rejected");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            }

            let progress = TestRequest::new(Method::GET, "/rustfs/admin/v3/scanner/progress")
                .credentials("scanner-config-non-admin", secret, None)
                .body(Body::from(String::new()))
                .build();
            let err = ScannerProgressHandler {}
                .call(progress, Params::default())
                .await
                .expect_err("progress requires admin:ServerInfo");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        });
    }
}
