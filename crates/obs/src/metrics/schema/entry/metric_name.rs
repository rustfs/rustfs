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

macro_rules! metric_names {
    ($($(#[$doc:meta])* $variant:ident => $name:literal,)+) => {
        /// The metric name is the individual name of the metric
        #[derive(Debug, Clone, PartialEq, Eq)]
        pub enum MetricName {
            $($(#[$doc])* $variant,)+
            Custom(String),
        }

        impl MetricName {
            pub(crate) fn as_metric_str(&self) -> &str {
                match self {
                    $(Self::$variant => $name,)+
                    Self::Custom(name) => name.as_str(),
                }
            }
        }
    };
}

metric_names! {
    // The generic metric name
    AuthTotal => "auth_total",
    CanceledTotal => "canceled_total",
    ErrorsTotal => "errors_total",
    HeaderTotal => "header_total",
    HealTotal => "heal_total",
    HitsTotal => "hits_total",
    InflightTotal => "inflight_total",
    InvalidTotal => "invalid_total",
    LimitTotal => "limit_total",
    MissedTotal => "missed_total",
    WaitingTotal => "waiting_total",
    IncomingTotal => "incoming_total",
    ObjectTotal => "object_total",
    VersionTotal => "version_total",
    DeleteMarkerTotal => "deletemarker_total",
    OfflineTotal => "offline_total",
    OnlineTotal => "online_total",
    OpenTotal => "open_total",
    ReadTotal => "read_total",
    TimestampTotal => "timestamp_total",
    WriteTotal => "write_total",
    Total => "total",
    FreeInodes => "free_inodes",

    // Failure statistical metrics
    LastMinFailedCount => "last_minute_failed_count",
    LastMinFailedBytes => "last_minute_failed_bytes",
    LastHourFailedCount => "last_hour_failed_count",
    LastHourFailedBytes => "last_hour_failed_bytes",
    TotalFailedCount => "total_failed_count",
    TotalFailedBytes => "total_failed_bytes",

    // Worker metrics
    CurrActiveWorkers => "current_active_workers",
    AvgActiveWorkers => "average_active_workers",
    MaxActiveWorkers => "max_active_workers",
    RecentBacklogCount => "recent_backlog_count",
    CurrInQueueCount => "last_minute_queued_count",
    CurrInQueueBytes => "last_minute_queued_bytes",
    ReceivedCount => "received_count",
    SentCount => "sent_count",
    CurrTransferRate => "current_transfer_rate",
    AvgTransferRate => "average_transfer_rate",
    MaxTransferRate => "max_transfer_rate",
    CredentialErrors => "credential_errors",

    // Link latency metrics
    CurrLinkLatency => "current_link_latency_ms",
    AvgLinkLatency => "average_link_latency_ms",
    MaxLinkLatency => "max_link_latency_ms",

    // Link status metrics
    LinkOnline => "link_online",
    LinkOfflineDuration => "link_offline_duration_seconds",
    LinkDowntimeTotalDuration => "link_downtime_duration_seconds",

    // Queue metrics
    AvgInQueueCount => "average_queued_count",
    AvgInQueueBytes => "average_queued_bytes",
    MaxInQueueCount => "max_queued_count",
    MaxInQueueBytes => "max_queued_bytes",

    // Proxy request metrics
    ProxiedGetRequestsTotal => "proxied_get_requests_total",
    ProxiedHeadRequestsTotal => "proxied_head_requests_total",
    ProxiedPutTaggingRequestsTotal => "proxied_put_tagging_requests_total",
    ProxiedGetTaggingRequestsTotal => "proxied_get_tagging_requests_total",
    ProxiedDeleteTaggingRequestsTotal => "proxied_delete_tagging_requests_total",
    ProxiedGetRequestsFailures => "proxied_get_requests_failures",
    ProxiedHeadRequestsFailures => "proxied_head_requests_failures",
    ProxiedPutTaggingRequestFailures => "proxied_put_tagging_requests_failures",
    ProxiedGetTaggingRequestFailures => "proxied_get_tagging_requests_failures",
    ProxiedDeleteTaggingRequestFailures => "proxied_delete_tagging_requests_failures",

    // Byte-related metrics
    FreeBytes => "free_bytes",
    ReadBytes => "read_bytes",
    RcharBytes => "rchar_bytes",
    ReceivedBytes => "received_bytes",
    LatencyMilliSec => "latency_ms",
    SentBytes => "sent_bytes",
    TotalBytes => "total_bytes",
    UsedBytes => "used_bytes",
    WriteBytes => "write_bytes",
    WcharBytes => "wchar_bytes",

    // Latency metrics
    LatencyMicroSec => "latency_us",
    LatencyNanoSec => "latency_ns",

    // Information metrics
    CommitInfo => "commit_info",
    UsageInfo => "usage_info",
    VersionInfo => "version_info",

    // Distribution metrics
    SizeDistribution => "size_distribution",
    VersionDistribution => "version_distribution",
    TtfbDistribution => "seconds_distribution",
    TtlbDistribution => "ttlb_seconds_distribution",

    // Time metrics
    LastActivityTime => "last_activity_nano_seconds",
    StartTime => "starttime_seconds",
    UpTime => "uptime_seconds",
    Memory => "resident_memory_bytes",
    Vmemory => "virtual_memory_bytes",
    Cpu => "cpu_total_seconds",

    // Expiration and conversion metrics
    ExpiryMissedTasks => "expiry_missed_tasks",
    ExpiryMissedFreeVersions => "expiry_missed_freeversions",
    ExpiryMissedTierJournalTasks => "expiry_missed_tierjournal_tasks",
    ExpiryNumWorkers => "expiry_num_workers",
    TransitionMissedTasks => "transition_missed_immediate_tasks",
    TransitionedBytes => "transitioned_bytes",
    TransitionedObjects => "transitioned_objects",
    TransitionedVersions => "transitioned_versions",

    // Tier metrics
    TierRequestsSuccess => "requests_success",
    TierRequestsFailure => "requests_failure",
    TierInventoryBytes => "inventory_bytes",
    TierInventoryObjectsCount => "inventory_objects_count",
    TierInventoryVersionsCount => "inventory_versions_count",
    TierInventoryAccounted => "inventory_accounted",
    TierTransitionsLast24hBytes => "transitions_last24h_bytes",
    TierTransitionsLast24hObjectsCount => "transitions_last24h_objects_count",

    // KMS metrics
    KmsOnline => "online",
    KmsRequestsSuccess => "request_success",
    KmsRequestsError => "request_error",
    KmsRequestsFail => "request_failure",
    KmsUptime => "uptime",

    // Webhook metrics
    WebhookOnline => "online",

    // API rejection metrics
    ApiRejectedAuthTotal => "rejected_auth_total",
    ApiRejectedHeaderTotal => "rejected_header_total",
    ApiRejectedTimestampTotal => "rejected_timestamp_total",
    ApiRejectedInvalidTotal => "rejected_invalid_total",

    //API request metrics
    ApiRequestsWaitingTotal => "waiting_total",
    ApiRequestsIncomingTotal => "incoming_total",
    ApiRequestsInFlightTotal => "inflight_total",
    ApiRequestsTotal => "total",
    ApiRequestsErrorsTotal => "errors_total",
    ApiRequests5xxErrorsTotal => "5xx_errors_total",
    ApiRequests4xxErrorsTotal => "4xx_errors_total",
    ApiRequestsCanceledTotal => "canceled_total",

    // API distribution metrics
    ApiRequestsTTFBSecondsDistribution => "ttfb_seconds_distribution",

    // API traffic metrics
    ApiTrafficSentBytes => "traffic_sent_bytes",
    ApiTrafficRecvBytes => "traffic_received_bytes",

    // Audit metrics
    AuditFailedMessages => "failed_messages",
    AuditFailedStoreLength => "failed_store_length",
    AuditTargetQueueLength => "target_queue_length",
    AuditTotalMessages => "total_messages",

    // Metrics related to cluster configurations
    ConfigRRSParity => "rrs_parity",
    ConfigStandardParity => "standard_parity",

    // Erasure coding set related metrics
    ErasureSetSize => "size",
    ErasureSetParity => "parity",
    ErasureSetDataShards => "data_shards",
    ErasureSetOverallWriteQuorum => "overall_write_quorum",
    ErasureSetOverallHealth => "overall_health",
    ErasureSetReadQuorum => "read_quorum",
    ErasureSetWriteQuorum => "write_quorum",
    ErasureSetOnlineDrivesCount => "online_drives_count",
    ErasureSetHealingDrivesCount => "healing_drives_count",
    ErasureSetHealth => "health",
    ErasureSetReadTolerance => "read_tolerance",
    ErasureSetWriteTolerance => "write_tolerance",
    ErasureSetReadHealth => "read_health",
    ErasureSetWriteHealth => "write_health",

    // Cluster health-related metrics
    HealthDrivesOfflineCount => "drives_offline_count",
    HealthDrivesOnlineCount => "drives_online_count",
    HealthDrivesCount => "drives_count",

    // IAM-related metrics
    LastSyncDurationMillis => "last_sync_duration_millis",
    PluginAuthnServiceFailedRequestsMinute => "plugin_authn_service_failed_requests_minute",
    PluginAuthnServiceLastFailSeconds => "plugin_authn_service_last_fail_seconds",
    PluginAuthnServiceLastSuccSeconds => "plugin_authn_service_last_succ_seconds",
    PluginAuthnServiceSuccAvgRttMsMinute => "plugin_authn_service_succ_avg_rtt_ms_minute",
    PluginAuthnServiceSuccMaxRttMsMinute => "plugin_authn_service_succ_max_rtt_ms_minute",
    PluginAuthnServiceTotalRequestsMinute => "plugin_authn_service_total_requests_minute",
    SinceLastSyncMillis => "since_last_sync_millis",
    SyncFailures => "sync_failures",
    SyncSuccesses => "sync_successes",

    // Notify relevant metrics
    NotificationCurrentSendInProgress => "current_send_in_progress",
    NotificationEventsErrorsTotal => "events_errors_total",
    NotificationEventsSentTotal => "events_sent_total",
    NotificationEventsSkippedTotal => "events_skipped_total",
    NotificationTargetFailedMessages => "failed_messages",
    NotificationTargetFailedStoreLength => "failed_store_length",
    NotificationTargetQueueLength => "target_queue_length",
    NotificationTargetTotalMessages => "total_messages",

    // Metrics related to the usage of cluster objects
    UsageSinceLastUpdateSeconds => "since_last_update_seconds",
    UsageTotalBytes => "total_bytes",
    UsageObjectsCount => "count",
    UsageVersionsCount => "versions_count",
    UsageDeleteMarkersCount => "delete_markers_count",
    UsageBucketsCount => "buckets_count",
    UsageSnapshotConverged => "snapshot_converged",
    UsageSizeDistribution => "size_distribution",
    UsageVersionCountDistribution => "version_count_distribution",

    // Metrics related to bucket usage
    UsageBucketQuotaTotalBytes => "quota_total_bytes",
    UsageBucketTotalBytes => "total_bytes",
    UsageBucketObjectsCount => "objects_count",
    UsageBucketVersionsCount => "versions_count",
    UsageBucketDeleteMarkersCount => "delete_markers_count",
    UsageBucketObjectSizeDistribution => "object_size_distribution",
    UsageBucketObjectVersionCountDistribution => "object_version_count_distribution",

    // ILM-related metrics
    IlmExpiryPendingTasks => "expiry_pending_tasks",
    IlmTransitionActiveTasks => "transition_active_tasks",
    IlmTransitionPendingTasks => "transition_pending_tasks",
    IlmTransitionMissedImmediateTasks => "transition_missed_immediate_tasks",
    IlmTransitionQueueFullTasks => "transition_queue_full_tasks",
    IlmTransitionQueueSendTimeoutTasks => "transition_queue_send_timeout_tasks",
    IlmTransitionCompensationScheduledTasks => "transition_compensation_scheduled_tasks",
    IlmTransitionCompensationRunningTasks => "transition_compensation_running_tasks",
    IlmVersionsScanned => "versions_scanned",

    // Copy the relevant metrics
    ReplicationAverageActiveWorkers => "average_active_workers",
    ReplicationAverageQueuedBytes => "average_queued_bytes",
    ReplicationAverageQueuedCount => "average_queued_count",
    ReplicationAverageDataTransferRate => "average_data_transfer_rate",
    ReplicationCurrentActiveWorkers => "current_active_workers",
    ReplicationCurrentDataTransferRate => "current_data_transfer_rate",
    ReplicationLastMinuteQueuedBytes => "last_minute_queued_bytes",
    ReplicationLastMinuteQueuedCount => "last_minute_queued_count",
    ReplicationMaxActiveWorkers => "max_active_workers",
    ReplicationMaxQueuedBytes => "max_queued_bytes",
    ReplicationMaxQueuedCount => "max_queued_count",
    ReplicationMaxDataTransferRate => "max_data_transfer_rate",
    ReplicationRecentBacklogCount => "recent_backlog_count",
    BandwidthLimitBytesPerSecond => "bandwidth_limit_bytes_per_second",
    BandwidthCurrentBytesPerSecond => "bandwidth_current_bytes_per_second",

    // Scanner-related metrics
    ScannerBucketScansFinished => "bucket_scans_finished",
    ScannerBucketScansStarted => "bucket_scans_started",
    ScannerDirectoriesScanned => "directories_scanned",
    ScannerObjectsScanned => "objects_scanned",
    ScannerVersionsScanned => "versions_scanned",
    ScannerLastActivitySeconds => "last_activity_seconds",
    ScannerActivePaths => "active_paths",
    ScannerOldestActivePathAgeSeconds => "oldest_active_path_age_seconds",
    ScannerCurrentSetScanConcurrencyLimit => "current_set_scan_concurrency_limit",
    ScannerCurrentSetScansQueued => "current_set_scans_queued",
    ScannerCurrentSetScansActive => "current_set_scans_active",
    ScannerCurrentDiskScanConcurrencyLimit => "current_disk_scan_concurrency_limit",
    ScannerCurrentDiskBucketScansQueued => "current_disk_bucket_scans_queued",
    ScannerCurrentDiskBucketScansActive => "current_disk_bucket_scans_active",
    ScannerBucketScansFailed => "bucket_scans_failed",
    ScannerThrottleIdleModeEnabled => "throttle_idle_mode_enabled",
    ScannerThrottleSleepFactor => "throttle_sleep_factor",
    ScannerThrottleMaxSleepSeconds => "throttle_max_sleep_seconds",
    ScannerYieldEveryNObjects => "yield_every_n_objects",
    ScannerCycleIntervalSeconds => "cycle_interval_seconds",
    ScannerCycleMaxDurationSeconds => "cycle_max_duration_seconds",
    ScannerCycleMaxObjects => "cycle_max_objects",
    ScannerCycleMaxDirectories => "cycle_max_directories",
    ScannerBitrotCycleEnabled => "bitrot_cycle_enabled",
    ScannerBitrotCycleSeconds => "bitrot_cycle_seconds",
    ScannerCurrentCycle => "current_cycle",
    ScannerCompletedCycles => "completed_cycles",
    ScannerCurrentCycleAgeSeconds => "current_cycle_age_seconds",
    ScannerCurrentCycleObjectsScanned => "current_cycle_objects_scanned",
    ScannerCurrentCycleDirectoriesScanned => "current_cycle_directories_scanned",
    ScannerCurrentCycleBucketDriveScans => "current_cycle_bucket_drive_scans",
    ScannerCurrentCycleBucketDriveFailures => "current_cycle_bucket_drive_failures",
    ScannerCurrentCycleObjectsPerSecond => "current_cycle_objects_per_second",
    ScannerCurrentCycleDirectoriesPerSecond => "current_cycle_directories_per_second",
    ScannerCurrentCycleBucketDriveScansPerSecond => "current_cycle_bucket_drive_scans_per_second",
    ScannerCurrentCycleYieldEvents => "current_cycle_yield_events",
    ScannerCurrentCycleYieldDurationSeconds => "current_cycle_yield_duration_seconds",
    ScannerCurrentCycleThrottleSleepEvents => "current_cycle_throttle_sleep_events",
    ScannerCurrentCycleThrottleSleepDurationSeconds => "current_cycle_throttle_sleep_duration_seconds",
    ScannerCurrentCycleIlmActions => "current_cycle_ilm_actions",
    ScannerCurrentCycleHealObjects => "current_cycle_heal_objects",
    ScannerCurrentCycleReplicationChecks => "current_cycle_replication_checks",
    ScannerCurrentCycleUsageSaves => "current_cycle_usage_saves",
    ScannerCurrentScanMode => "current_scan_mode",
    ScannerLastCycleResult => "last_cycle_result",
    ScannerLastCyclePartialReason => "last_cycle_partial_reason",
    ScannerLastCycleDurationSeconds => "last_cycle_duration_seconds",
    ScannerLastCycleObjectsScanned => "last_cycle_objects_scanned",
    ScannerLastCycleDirectoriesScanned => "last_cycle_directories_scanned",
    ScannerLastCycleBucketDriveScans => "last_cycle_bucket_drive_scans",
    ScannerLastCycleBucketDriveFailures => "last_cycle_bucket_drive_failures",
    ScannerLastCycleObjectsPerSecond => "last_cycle_objects_per_second",
    ScannerLastCycleDirectoriesPerSecond => "last_cycle_directories_per_second",
    ScannerLastCycleBucketDriveScansPerSecond => "last_cycle_bucket_drive_scans_per_second",
    ScannerLastCycleYieldEvents => "last_cycle_yield_events",
    ScannerLastCycleYieldDurationSeconds => "last_cycle_yield_duration_seconds",
    ScannerLastCycleThrottleSleepEvents => "last_cycle_throttle_sleep_events",
    ScannerLastCycleThrottleSleepDurationSeconds => "last_cycle_throttle_sleep_duration_seconds",
    ScannerLastCycleIlmActions => "last_cycle_ilm_actions",
    ScannerLastCycleHealObjects => "last_cycle_heal_objects",
    ScannerLastCycleReplicationChecks => "last_cycle_replication_checks",
    ScannerLastCycleUsageSaves => "last_cycle_usage_saves",
    ScannerFailedCycles => "failed_cycles",
    ScannerSupersededCycles => "superseded_cycles",
    ScannerPartialCycles => "partial_cycles",
    ScannerPartialCyclesByReason => "partial_cycles_by_reason",

    // Compression-related metrics
    CompressedBytesTotal => "compressed_bytes",
    OriginedBytesTotal => "original_bytes",
    SavedBytesTotal => "saved_bytes",
    CompressionRatio => "compression_ratio",
    CompressionOperationsTotal => "compression_operation_total",

    // CPU system-related metrics
    SysCPUAvgIdle => "avg_idle",
    SysCPUAvgIOWait => "avg_iowait",
    SysCPULoad => "load",
    SysCPULoadPerc => "load_perc",
    SysCPUNice => "nice",
    SysCPUSteal => "steal",
    SysCPUSystem => "system",
    SysCPUUser => "user",

    // Drive-related metrics
    DriveUsedBytes => "used_bytes",
    DriveFreeBytes => "free_bytes",
    DriveTotalBytes => "total_bytes",
    DriveUsedInodes => "used_inodes",
    DriveFreeInodes => "free_inodes",
    DriveTotalInodes => "total_inodes",
    DriveTimeoutErrorsTotal => "timeout_errors_total",
    DriveIOErrorsTotal => "io_errors_total",
    DriveAvailabilityErrorsTotal => "availability_errors_total",
    DriveWaitingIO => "waiting_io",
    DriveAPILatencyMicros => "api_latency_micros",
    DriveHealth => "health",
    DriveWritesTotal => "writes_total",
    DriveDeletesTotal => "deletes_total",

    DriveOfflineCount => "offline_count",
    DriveOnlineCount => "online_count",
    DriveCount => "count",

    // iostat related metrics
    DriveReadsPerSec => "reads_per_sec",
    DriveReadsKBPerSec => "reads_kb_per_sec",
    DriveReadsAwait => "reads_await",
    DriveWritesPerSec => "writes_per_sec",
    DriveWritesKBPerSec => "writes_kb_per_sec",
    DriveWritesAwait => "writes_await",
    DrivePercUtil => "perc_util",

    // Memory-related metrics
    MemTotal => "total",
    MemUsed => "used",
    MemUsedPerc => "used_perc",
    MemFree => "free",
    MemBuffers => "buffers",
    MemCache => "cache",
    MemShared => "shared",
    MemAvailable => "available",

    // Network-related metrics
    InternodeErrorsTotal => "errors_total",
    InternodeDialErrorsTotal => "dial_errors_total",
    InternodeDialAvgTimeNanos => "dial_avg_time_nanos",
    InternodeSentBytesTotal => "sent_bytes_total",
    InternodeRecvBytesTotal => "recv_bytes_total",

    // Process-related metrics
    ProcessLocksReadTotal => "locks_read_total",
    ProcessLocksWriteTotal => "locks_write_total",
    ProcessCPUTotalSeconds => "cpu_total_seconds",
    ProcessGoRoutineTotal => "go_routine_total",
    ProcessIORCharBytes => "io_rchar_bytes",
    ProcessIOReadBytes => "io_read_bytes",
    ProcessIOWCharBytes => "io_wchar_bytes",
    ProcessIOWriteBytes => "io_write_bytes",
    ProcessStartTimeSeconds => "start_time_seconds",
    ProcessUptimeSeconds => "uptime_seconds",
    ProcessFileDescriptorLimitTotal => "file_descriptor_limit_total",
    ProcessFileDescriptorOpenTotal => "file_descriptor_open_total",
    ProcessSyscallReadTotal => "syscall_read_total",
    ProcessSyscallWriteTotal => "syscall_write_total",
    ProcessResidentMemoryBytes => "resident_memory_bytes",
    ProcessVirtualMemoryBytes => "virtual_memory_bytes",
    ProcessVirtualMemoryMaxBytes => "virtual_memory_max_bytes",

    // Process-level system monitoring metrics (migrated from rustfs-obs::system)
    /// Process CPU usage percentage (0-100)
    ProcessCPUUsage => "cpu_usage",
    /// Process CPU utilization percentage (considering multiple cores)
    ProcessCPUUtilization => "cpu_utilization",
    /// Process disk I/O bytes
    ProcessDiskIO => "disk_io",
    /// Host network I/O bytes
    HostNetworkIO => "network_io",
    /// Host network I/O bytes per interface
    HostNetworkIOPerInterface => "network_io_per_interface",
    /// Process status (0: Running, 1: Sleeping, 2: Zombie, 3: Other)
    ProcessStatus => "status",
    /// Process GPU memory usage in bytes
    ProcessGpuMemoryUsage => "gpu_memory_usage",
}

impl MetricName {
    pub fn as_str(&self) -> String {
        self.as_metric_str().to_string()
    }
}

impl From<String> for MetricName {
    fn from(s: String) -> Self {
        Self::Custom(s)
    }
}

impl From<&str> for MetricName {
    fn from(s: &str) -> Self {
        Self::Custom(s.to_string())
    }
}
