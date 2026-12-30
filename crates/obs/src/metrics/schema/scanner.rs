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

use crate::{MetricName, subsystems};

pub const SERVER_LABEL: &str = "server";
pub const SOURCE_LABEL: &str = "source";
pub const STATE_LABEL: &str = "state";
pub const CYCLE_SCOPE_LABEL: &str = "cycle_scope";
pub const BUCKET_LABEL: &str = "bucket";
pub const DRIVE_LABEL: &str = "drive";
pub const RESULT_LABEL: &str = "result";

metric_descriptors! {
    subsystems::SCANNER;

    SCANNER_SOURCE_WORK_TOTAL_MD = new_counter_md(
        "source_work_total",
        "Total scanner work by source and state since server start",
        &[SERVER_LABEL, SOURCE_LABEL, STATE_LABEL],
    );

    SCANNER_CYCLE_SOURCE_WORK_MD = new_gauge_md(
        "cycle_source_work",
        "Scanner work by cycle scope, source, and state",
        &[SERVER_LABEL, CYCLE_SCOPE_LABEL, SOURCE_LABEL, STATE_LABEL],
    );

    SCANNER_BUCKET_DRIVE_RESULT_TOTAL_MD = new_counter_md(
        "bucket_drive_result_total",
        "Total scanner bucket-drive scan results by server, bucket, drive, and result",
        &[SERVER_LABEL, BUCKET_LABEL, DRIVE_LABEL, RESULT_LABEL],
    );

    SCANNER_CYCLE_BUCKET_DRIVE_RESULT_MD = new_gauge_md(
        "cycle_bucket_drive_result",
        "Scanner bucket-drive scan results by cycle scope, server, bucket, drive, and result",
        &[SERVER_LABEL, CYCLE_SCOPE_LABEL, BUCKET_LABEL, DRIVE_LABEL, RESULT_LABEL],
    );

    SCANNER_ACTIVE_BUCKET_DRIVE_SCANS_MD = new_gauge_md(
        "active_bucket_drive_scans",
        "Current active scanner bucket-drive scans by server, source, bucket, and drive",
        &[SERVER_LABEL, SOURCE_LABEL, BUCKET_LABEL, DRIVE_LABEL],
    );

    SCANNER_ACTIVE_BUCKET_DRIVE_SCAN_AGE_SECONDS_MD = new_gauge_md(
        "active_bucket_drive_scan_age_seconds",
        "Age of the oldest active scanner bucket-drive scan by server, source, bucket, and drive",
        &[SERVER_LABEL, SOURCE_LABEL, BUCKET_LABEL, DRIVE_LABEL],
    );

    SCANNER_DIRTY_USAGE_PENDING_BUCKETS_MD = new_gauge_md(
        "dirty_usage_pending_buckets",
        "Current number of buckets with pending scanner dirty-usage acknowledgements.",
        &[],
    );

    SCANNER_DIRTY_USAGE_LAST_MARK_UNIX_SECONDS_MD = new_gauge_md(
        "dirty_usage_last_mark_unix_seconds",
        "Unix timestamp of the last scanner dirty-usage mark, or zero when none has been recorded.",
        &[],
    );

    SCANNER_DIRTY_USAGE_LAST_CLEAR_UNIX_SECONDS_MD = new_gauge_md(
        "dirty_usage_last_clear_unix_seconds",
        "Unix timestamp of the last scanner dirty-usage clear, or zero when none has been recorded.",
        &[],
    );

    SCANNER_DIRTY_USAGE_LAST_CYCLE_BUCKETS_MD = new_gauge_md(
        "dirty_usage_last_cycle_buckets",
        "Number of dirty-usage buckets observed by the last scanner cycle.",
        &[],
    );

    SCANNER_DIRTY_USAGE_LAST_CYCLE_CLEARED_BUCKETS_MD = new_gauge_md(
        "dirty_usage_last_cycle_cleared_buckets",
        "Number of dirty-usage buckets cleared by the last scanner cycle.",
        &[],
    );

    SCANNER_USAGE_LAST_SAVE_UNIX_SECONDS_MD = new_gauge_md(
        "usage_last_save_unix_seconds",
        "Unix timestamp of the last scanner usage-cache save attempt, or zero when none has been recorded.",
        &[],
    );

    SCANNER_USAGE_LAST_SAVE_RESULT_MD = new_gauge_md(
        "usage_last_save_result",
        "Last scanner usage-cache save result code: 0 unknown, 1 success, 2 failed, 3 skipped_stale, 4 encode_failed.",
        &[],
    );

    SCANNER_USAGE_LAST_DURABLE_SUCCESS_UNIX_SECONDS_MD = new_gauge_md(
        "usage_last_durable_success_unix_seconds",
        "Unix timestamp of the last durable scanner usage-cache publication success, or zero when none has been recorded.",
        &[],
    );

    SCANNER_USAGE_LAST_PUBLICATION_UNIX_SECONDS_MD = new_gauge_md(
        "usage_last_publication_unix_seconds",
        "Unix timestamp of the last scanner usage-cache publication state update, or zero when none has been recorded.",
        &[],
    );

    SCANNER_USAGE_LAST_PUBLICATION_RESULT_MD = new_gauge_md(
        "usage_last_publication_result",
        "Last scanner usage-cache publication result code: 0 unknown, 1 success, 2 deferred, 3 failed, 4 no_update.",
        &[],
    );

    SCANNER_USAGE_DEFERRED_PENDING_MD = new_gauge_md(
        "usage_deferred_pending",
        "Whether scanner usage-cache publication is currently deferred: 1 deferred, 0 not deferred.",
        &[],
    );

    SCANNER_USAGE_DEFERRED_TOTAL_MD = new_counter_md(
        "usage_deferred_total",
        "Total scanner usage-cache publication deferrals since server start.",
        &[],
    );

    SCANNER_USAGE_LAST_DEFERRED_UNIX_SECONDS_MD = new_gauge_md(
        "usage_last_deferred_unix_seconds",
        "Unix timestamp of the last scanner usage-cache publication deferral, or zero when none has been recorded.",
        &[],
    );

    SCANNER_BUCKET_SCANS_FINISHED_MD = new_counter_md(
        MetricName::ScannerBucketScansFinished,
        "Total number of bucket-drive scans finished since server start",
        &[],
    );

    SCANNER_BUCKET_SCANS_STARTED_MD = new_counter_md(
        MetricName::ScannerBucketScansStarted,
        "Total number of bucket-drive scans started since server start",
        &[],
    );

    SCANNER_BUCKET_SCANS_FAILED_MD = new_counter_md(
        MetricName::ScannerBucketScansFailed,
        "Total number of bucket-drive scans that failed since server start",
        &[],
    );

    SCANNER_DIRECTORIES_SCANNED_MD = new_counter_md(
        MetricName::ScannerDirectoriesScanned,
        "Total number of directories scanned since server start",
        &[],
    );

    SCANNER_OBJECTS_SCANNED_MD = new_counter_md(
        MetricName::ScannerObjectsScanned,
        "Total number of unique objects scanned since server start",
        &[],
    );

    SCANNER_VERSIONS_SCANNED_MD = new_counter_md(
        MetricName::ScannerVersionsScanned,
        "Total number of object versions scanned since server start",
        &[],
    );

    SCANNER_LAST_ACTIVITY_SECONDS_MD = new_gauge_md(
        MetricName::ScannerLastActivitySeconds,
        "Time elapsed (in seconds) since last scan activity.",
        &[],
    );

    SCANNER_ACTIVE_PATHS_MD = new_gauge_md(
        MetricName::ScannerActivePaths,
        "Current number of scanner paths being processed.",
        &[],
    );

    SCANNER_OLDEST_ACTIVE_PATH_AGE_SECONDS_MD = new_gauge_md(
        MetricName::ScannerOldestActivePathAgeSeconds,
        "Time elapsed (in seconds) since the oldest active scanner path was last updated, or zero when idle.",
        &[],
    );

    SCANNER_CURRENT_SET_SCAN_CONCURRENCY_LIMIT_MD = new_gauge_md(
        MetricName::ScannerCurrentSetScanConcurrencyLimit,
        "Current aggregate scanner set scan concurrency limit across active scanner work.",
        &[],
    );

    SCANNER_CURRENT_SET_SCANS_QUEUED_MD = new_gauge_md(
        MetricName::ScannerCurrentSetScansQueued,
        "Current number of queued scanner set scans across active scanner work.",
        &[],
    );

    SCANNER_CURRENT_SET_SCANS_ACTIVE_MD = new_gauge_md(
        MetricName::ScannerCurrentSetScansActive,
        "Current number of active scanner set scans across active scanner work.",
        &[],
    );

    SCANNER_CURRENT_DISK_SCAN_CONCURRENCY_LIMIT_MD = new_gauge_md(
        MetricName::ScannerCurrentDiskScanConcurrencyLimit,
        "Current aggregate scanner disk-bucket scan concurrency limit across active scanner work.",
        &[],
    );

    SCANNER_CURRENT_DISK_BUCKET_SCANS_QUEUED_MD = new_gauge_md(
        MetricName::ScannerCurrentDiskBucketScansQueued,
        "Current number of queued scanner disk-bucket scans across active scanner work.",
        &[],
    );

    SCANNER_CURRENT_DISK_BUCKET_SCANS_ACTIVE_MD = new_gauge_md(
        MetricName::ScannerCurrentDiskBucketScansActive,
        "Current number of active scanner disk-bucket scans across active scanner work.",
        &[],
    );

    SCANNER_THROTTLE_IDLE_MODE_ENABLED_MD = new_gauge_md(
        MetricName::ScannerThrottleIdleModeEnabled,
        "Whether scanner idle-mode self-throttling is enabled: 1 enabled, 0 disabled.",
        &[],
    );

    SCANNER_THROTTLE_SLEEP_FACTOR_MD = new_gauge_md(
        MetricName::ScannerThrottleSleepFactor,
        "Effective scanner sleep factor used to compute proportional self-throttle sleeps.",
        &[],
    );

    SCANNER_THROTTLE_MAX_SLEEP_SECONDS_MD = new_gauge_md(
        MetricName::ScannerThrottleMaxSleepSeconds,
        "Effective maximum scanner self-throttle sleep duration in seconds.",
        &[],
    );

    SCANNER_YIELD_EVERY_N_OBJECTS_MD = new_gauge_md(
        MetricName::ScannerYieldEveryNObjects,
        "Current object interval for cooperative scanner runtime yields, or zero when disabled.",
        &[],
    );

    SCANNER_CYCLE_INTERVAL_SECONDS_MD = new_gauge_md(
        MetricName::ScannerCycleIntervalSeconds,
        "Effective scanner cycle interval in seconds.",
        &[],
    );

    SCANNER_CYCLE_MAX_DURATION_SECONDS_MD = new_gauge_md(
        MetricName::ScannerCycleMaxDurationSeconds,
        "Effective maximum scanner cycle runtime in seconds; zero means unlimited.",
        &[],
    );

    SCANNER_CYCLE_MAX_OBJECTS_MD = new_gauge_md(
        MetricName::ScannerCycleMaxObjects,
        "Effective maximum objects processed by one scanner cycle; zero means unlimited.",
        &[],
    );

    SCANNER_CYCLE_MAX_DIRECTORIES_MD = new_gauge_md(
        MetricName::ScannerCycleMaxDirectories,
        "Effective maximum directories entered by one scanner cycle; zero means unlimited.",
        &[],
    );

    SCANNER_BITROT_CYCLE_ENABLED_MD = new_gauge_md(
        MetricName::ScannerBitrotCycleEnabled,
        "Whether periodic scanner bitrot deep scans are enabled: 1 enabled, 0 disabled.",
        &[],
    );

    SCANNER_BITROT_CYCLE_SECONDS_MD = new_gauge_md(
        MetricName::ScannerBitrotCycleSeconds,
        "Effective scanner bitrot deep-scan interval in seconds; zero means disabled or deep-scan every cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_MD = new_gauge_md(
        MetricName::ScannerCurrentCycle,
        "Current scanner cycle number, or zero when no cycle is running.",
        &[],
    );

    SCANNER_COMPLETED_CYCLES_MD = new_gauge_md(
        MetricName::ScannerCompletedCycles,
        "Total number of scanner cycles completed since server start.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_AGE_SECONDS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleAgeSeconds,
        "Time elapsed (in seconds) since the current scanner cycle started, or zero when no cycle is running.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_OBJECTS_SCANNED_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleObjectsScanned,
        "Number of objects scanned by the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_DIRECTORIES_SCANNED_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleDirectoriesScanned,
        "Number of directories scanned by the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_BUCKET_DRIVE_SCANS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleBucketDriveScans,
        "Number of bucket-drive scans finished by the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_BUCKET_DRIVE_FAILURES_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleBucketDriveFailures,
        "Number of bucket-drive scans that failed in the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_OBJECTS_PER_SECOND_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleObjectsPerSecond,
        "Object scan rate for the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_DIRECTORIES_PER_SECOND_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleDirectoriesPerSecond,
        "Directory scan rate for the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_BUCKET_DRIVE_SCANS_PER_SECOND_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleBucketDriveScansPerSecond,
        "Bucket-drive scan rate for the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_YIELD_EVENTS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleYieldEvents,
        "Number of scanner cooperative yield events in the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_YIELD_DURATION_SECONDS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleYieldDurationSeconds,
        "Total scanner cooperative yield duration in seconds for the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_THROTTLE_SLEEP_EVENTS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleThrottleSleepEvents,
        "Number of scanner self-throttle sleep events in the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_THROTTLE_SLEEP_DURATION_SECONDS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleThrottleSleepDurationSeconds,
        "Total scanner self-throttle sleep duration in seconds for the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_ILM_ACTIONS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleIlmActions,
        "Number of lifecycle actions applied by the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_HEAL_OBJECTS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleHealObjects,
        "Number of object heal candidates enqueued by the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_REPLICATION_CHECKS_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleReplicationChecks,
        "Number of replication heal checks run by the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_CYCLE_USAGE_SAVES_MD = new_gauge_md(
        MetricName::ScannerCurrentCycleUsageSaves,
        "Number of data-usage save operations run by the currently running scanner cycle.",
        &[],
    );

    SCANNER_CURRENT_SCAN_MODE_MD = new_gauge_md(
        MetricName::ScannerCurrentScanMode,
        "Current scanner mode: 0 unknown or idle, 1 normal, 2 deep bitrot scan.",
        &[],
    );

    SCANNER_LAST_CYCLE_RESULT_MD = new_gauge_md(
        MetricName::ScannerLastCycleResult,
        "Last scanner cycle result: 0 unknown, 1 success, 2 error, 3 partial, 4 superseded, 5 deferred.",
        &[],
    );

    SCANNER_LAST_CYCLE_PARTIAL_REASON_MD = new_gauge_md(
        MetricName::ScannerLastCyclePartialReason,
        "Last scanner partial cycle reason: 0 unknown, 1 runtime budget, 2 object budget, 3 directory budget, 4 cache cycle ahead, 5 activity unverified, 6 incomplete coverage, 7 cancelled.",
        &[],
    );

    SCANNER_LAST_CYCLE_DURATION_SECONDS_MD = new_gauge_md(
        MetricName::ScannerLastCycleDurationSeconds,
        "Duration in seconds of the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_OBJECTS_SCANNED_MD = new_gauge_md(
        MetricName::ScannerLastCycleObjectsScanned,
        "Number of objects scanned by the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_DIRECTORIES_SCANNED_MD = new_gauge_md(
        MetricName::ScannerLastCycleDirectoriesScanned,
        "Number of directories scanned by the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_BUCKET_DRIVE_SCANS_MD = new_gauge_md(
        MetricName::ScannerLastCycleBucketDriveScans,
        "Number of bucket-drive scans finished by the last scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_BUCKET_DRIVE_FAILURES_MD = new_gauge_md(
        MetricName::ScannerLastCycleBucketDriveFailures,
        "Number of bucket-drive scans that failed in the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_OBJECTS_PER_SECOND_MD = new_gauge_md(
        MetricName::ScannerLastCycleObjectsPerSecond,
        "Object scan rate for the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_DIRECTORIES_PER_SECOND_MD = new_gauge_md(
        MetricName::ScannerLastCycleDirectoriesPerSecond,
        "Directory scan rate for the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_BUCKET_DRIVE_SCANS_PER_SECOND_MD = new_gauge_md(
        MetricName::ScannerLastCycleBucketDriveScansPerSecond,
        "Bucket-drive scan rate for the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_YIELD_EVENTS_MD = new_gauge_md(
        MetricName::ScannerLastCycleYieldEvents,
        "Number of scanner cooperative yield events in the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_YIELD_DURATION_SECONDS_MD = new_gauge_md(
        MetricName::ScannerLastCycleYieldDurationSeconds,
        "Total scanner cooperative yield duration in seconds for the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_THROTTLE_SLEEP_EVENTS_MD = new_gauge_md(
        MetricName::ScannerLastCycleThrottleSleepEvents,
        "Number of scanner self-throttle sleep events in the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_THROTTLE_SLEEP_DURATION_SECONDS_MD = new_gauge_md(
        MetricName::ScannerLastCycleThrottleSleepDurationSeconds,
        "Total scanner self-throttle sleep duration in seconds for the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_ILM_ACTIONS_MD = new_gauge_md(
        MetricName::ScannerLastCycleIlmActions,
        "Number of lifecycle actions applied by the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_HEAL_OBJECTS_MD = new_gauge_md(
        MetricName::ScannerLastCycleHealObjects,
        "Number of object heal candidates enqueued by the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_REPLICATION_CHECKS_MD = new_gauge_md(
        MetricName::ScannerLastCycleReplicationChecks,
        "Number of replication heal checks run by the last finished scanner cycle.",
        &[],
    );

    SCANNER_LAST_CYCLE_USAGE_SAVES_MD = new_gauge_md(
        MetricName::ScannerLastCycleUsageSaves,
        "Number of data-usage save operations run by the last finished scanner cycle.",
        &[],
    );

    SCANNER_FAILED_CYCLES_MD = new_counter_md(
        MetricName::ScannerFailedCycles,
        "Total number of scanner cycles that failed since server start.",
        &[],
    );

    SCANNER_SUPERSEDED_CYCLES_MD = new_counter_md(
        MetricName::ScannerSupersededCycles,
        "Total number of clean scanner cycles superseded by concurrent cluster, configuration, topology, or namespace activity since server start.",
        &[],
    );

    SCANNER_PARTIAL_CYCLES_MD = new_counter_md(
        MetricName::ScannerPartialCycles,
        "Total number of scanner cycles stopped before completion by cycle budget.",
        &[],
    );

    SCANNER_PARTIAL_CYCLES_BY_REASON_MD = new_counter_md(
        MetricName::ScannerPartialCyclesByReason,
        "Total number of scanner cycles stopped before completion by cycle budget reason.",
        &["reason"],
    );

    SCANNER_RUNTIME_ACTIVE_MD = new_gauge_md(
        "runtime_active",
        "Whether the latest local scanner runtime owns its lifecycle guard, not a health proof",
        &[],
    );

    SCANNER_STARTUP_PHASE_MD = new_gauge_md(
        "startup_phase",
        "Local scanner startup phase: 0 unknown, 1 initializing, 2 usage inspection, 3 waiting, 4 attempted, 5 stopped",
        &[],
    );

    SCANNER_STARTUP_STARTED_UNIX_SECONDS_MD = new_gauge_md(
        "startup_started_unix_seconds",
        "Unix timestamp when the latest local scanner runtime was initialized, or zero if unknown",
        &[],
    );

    SCANNER_STARTUP_PHASE_AGE_SECONDS_MD = new_gauge_md(
        "startup_phase_age_seconds",
        "Seconds since the latest local scanner startup transition",
        &[],
    );

    SCANNER_STARTUP_PLANNED_ATTEMPT_UNIX_SECONDS_MD = new_gauge_md(
        "startup_planned_attempt_unix_seconds",
        "Estimated Unix timestamp of the sampled startup attempt deadline, not scan completion; zero if unavailable",
        &[],
    );

    SCANNER_STARTUP_WAIT_REMAINING_SECONDS_MD = new_gauge_md(
        "startup_wait_remaining_seconds",
        "Monotonic seconds remaining before the sampled startup attempt deadline",
        &[],
    );

    SCANNER_STARTUP_WAIT_OVERDUE_SECONDS_MD = new_gauge_md(
        "startup_wait_overdue_seconds",
        "Monotonic seconds past the sampled startup deadline while the runtime remains in startup waiting",
        &[],
    );

    SCANNER_STARTUP_FIRST_ATTEMPT_UNIX_SECONDS_MD = new_gauge_md(
        "startup_first_attempt_unix_seconds",
        "Unix timestamp of first normal scanner leadership/recovery attempt after startup recovery, not scan success; zero if unobserved",
        &[],
    );
}
