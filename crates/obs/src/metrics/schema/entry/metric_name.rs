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

/// The metric name is the individual name of the metric
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MetricName {
    // The generic metric name
    AuthTotal,
    CanceledTotal,
    ErrorsTotal,
    HeaderTotal,
    HealTotal,
    HitsTotal,
    InflightTotal,
    InvalidTotal,
    LimitTotal,
    MissedTotal,
    WaitingTotal,
    IncomingTotal,
    ObjectTotal,
    VersionTotal,
    DeleteMarkerTotal,
    OfflineTotal,
    OnlineTotal,
    OpenTotal,
    ReadTotal,
    TimestampTotal,
    WriteTotal,
    Total,
    FreeInodes,

    // Failure statistical metrics
    LastMinFailedCount,
    LastMinFailedBytes,
    LastHourFailedCount,
    LastHourFailedBytes,
    TotalFailedCount,
    TotalFailedBytes,

    // Worker metrics
    CurrActiveWorkers,
    AvgActiveWorkers,
    MaxActiveWorkers,
    RecentBacklogCount,
    CurrInQueueCount,
    CurrInQueueBytes,
    ReceivedCount,
    SentCount,
    CurrTransferRate,
    AvgTransferRate,
    MaxTransferRate,
    CredentialErrors,

    // Link latency metrics
    CurrLinkLatency,
    AvgLinkLatency,
    MaxLinkLatency,

    // Link status metrics
    LinkOnline,
    LinkOfflineDuration,
    LinkDowntimeTotalDuration,

    // Queue metrics
    AvgInQueueCount,
    AvgInQueueBytes,
    MaxInQueueCount,
    MaxInQueueBytes,

    // Proxy request metrics
    ProxiedGetRequestsTotal,
    ProxiedHeadRequestsTotal,
    ProxiedPutTaggingRequestsTotal,
    ProxiedGetTaggingRequestsTotal,
    ProxiedDeleteTaggingRequestsTotal,
    ProxiedGetRequestsFailures,
    ProxiedHeadRequestsFailures,
    ProxiedPutTaggingRequestFailures,
    ProxiedGetTaggingRequestFailures,
    ProxiedDeleteTaggingRequestFailures,

    // Byte-related metrics
    FreeBytes,
    ReadBytes,
    RcharBytes,
    ReceivedBytes,
    LatencyMilliSec,
    SentBytes,
    TotalBytes,
    UsedBytes,
    WriteBytes,
    WcharBytes,

    // Latency metrics
    LatencyMicroSec,
    LatencyNanoSec,

    // Information metrics
    CommitInfo,
    UsageInfo,
    VersionInfo,

    // Distribution metrics
    SizeDistribution,
    VersionDistribution,
    TtfbDistribution,
    TtlbDistribution,

    // Time metrics
    LastActivityTime,
    StartTime,
    UpTime,
    Memory,
    Vmemory,
    Cpu,

    // Expiration and conversion metrics
    ExpiryMissedTasks,
    ExpiryMissedFreeVersions,
    ExpiryMissedTierJournalTasks,
    ExpiryNumWorkers,
    TransitionMissedTasks,
    TransitionedBytes,
    TransitionedObjects,
    TransitionedVersions,

    // Tier metrics
    TierRequestsSuccess,
    TierRequestsFailure,
    TierInventoryBytes,
    TierInventoryObjectsCount,
    TierInventoryVersionsCount,
    TierInventoryAccounted,
    TierTransitionsLast24hBytes,
    TierTransitionsLast24hObjectsCount,

    // KMS metrics
    KmsOnline,
    KmsRequestsSuccess,
    KmsRequestsError,
    KmsRequestsFail,
    KmsUptime,

    // Webhook metrics
    WebhookOnline,

    // API rejection metrics
    ApiRejectedAuthTotal,
    ApiRejectedHeaderTotal,
    ApiRejectedTimestampTotal,
    ApiRejectedInvalidTotal,

    //API request metrics
    ApiRequestsWaitingTotal,
    ApiRequestsIncomingTotal,
    ApiRequestsInFlightTotal,
    ApiRequestsTotal,
    ApiRequestsErrorsTotal,
    ApiRequests5xxErrorsTotal,
    ApiRequests4xxErrorsTotal,
    ApiRequestsCanceledTotal,

    // API distribution metrics
    ApiRequestsTTFBSecondsDistribution,

    // API traffic metrics
    ApiTrafficSentBytes,
    ApiTrafficRecvBytes,

    // Audit metrics
    AuditFailedMessages,
    AuditFailedStoreLength,
    AuditTargetQueueLength,
    AuditTotalMessages,

    // Metrics related to cluster configurations
    ConfigRRSParity,
    ConfigStandardParity,

    // Erasure coding set related metrics
    ErasureSetSize,
    ErasureSetParity,
    ErasureSetDataShards,
    ErasureSetOverallWriteQuorum,
    ErasureSetOverallHealth,
    ErasureSetReadQuorum,
    ErasureSetWriteQuorum,
    ErasureSetOnlineDrivesCount,
    ErasureSetHealingDrivesCount,
    ErasureSetHealth,
    ErasureSetReadTolerance,
    ErasureSetWriteTolerance,
    ErasureSetReadHealth,
    ErasureSetWriteHealth,

    // Cluster health-related metrics
    HealthDrivesOfflineCount,
    HealthDrivesOnlineCount,
    HealthDrivesCount,

    // IAM-related metrics
    LastSyncDurationMillis,
    PluginAuthnServiceFailedRequestsMinute,
    PluginAuthnServiceLastFailSeconds,
    PluginAuthnServiceLastSuccSeconds,
    PluginAuthnServiceSuccAvgRttMsMinute,
    PluginAuthnServiceSuccMaxRttMsMinute,
    PluginAuthnServiceTotalRequestsMinute,
    SinceLastSyncMillis,
    SyncFailures,
    SyncSuccesses,

    // Notify relevant metrics
    NotificationCurrentSendInProgress,
    NotificationEventsErrorsTotal,
    NotificationEventsSentTotal,
    NotificationEventsSkippedTotal,
    NotificationTargetFailedMessages,
    NotificationTargetFailedStoreLength,
    NotificationTargetQueueLength,
    NotificationTargetTotalMessages,

    // Metrics related to the usage of cluster objects
    UsageSinceLastUpdateSeconds,
    UsageTotalBytes,
    UsageObjectsCount,
    UsageVersionsCount,
    UsageDeleteMarkersCount,
    UsageBucketsCount,
    UsageSnapshotConverged,
    UsageSizeDistribution,
    UsageVersionCountDistribution,

    // Metrics related to bucket usage
    UsageBucketQuotaTotalBytes,
    UsageBucketTotalBytes,
    UsageBucketObjectsCount,
    UsageBucketVersionsCount,
    UsageBucketDeleteMarkersCount,
    UsageBucketObjectSizeDistribution,
    UsageBucketObjectVersionCountDistribution,

    // ILM-related metrics
    IlmExpiryPendingTasks,
    IlmTransitionActiveTasks,
    IlmTransitionPendingTasks,
    IlmTransitionMissedImmediateTasks,
    IlmTransitionQueueFullTasks,
    IlmTransitionQueueSendTimeoutTasks,
    IlmTransitionCompensationScheduledTasks,
    IlmTransitionCompensationRunningTasks,
    IlmVersionsScanned,

    // Copy the relevant metrics
    ReplicationAverageActiveWorkers,
    ReplicationAverageQueuedBytes,
    ReplicationAverageQueuedCount,
    ReplicationAverageDataTransferRate,
    ReplicationCurrentActiveWorkers,
    ReplicationCurrentDataTransferRate,
    ReplicationLastMinuteQueuedBytes,
    ReplicationLastMinuteQueuedCount,
    ReplicationMaxActiveWorkers,
    ReplicationMaxQueuedBytes,
    ReplicationMaxQueuedCount,
    ReplicationMaxDataTransferRate,
    ReplicationRecentBacklogCount,
    BandwidthLimitBytesPerSecond,
    BandwidthCurrentBytesPerSecond,

    // Scanner-related metrics
    ScannerBucketScansFinished,
    ScannerBucketScansStarted,
    ScannerDirectoriesScanned,
    ScannerObjectsScanned,
    ScannerVersionsScanned,
    ScannerLastActivitySeconds,
    ScannerActivePaths,
    ScannerOldestActivePathAgeSeconds,
    ScannerCurrentSetScanConcurrencyLimit,
    ScannerCurrentSetScansQueued,
    ScannerCurrentSetScansActive,
    ScannerCurrentDiskScanConcurrencyLimit,
    ScannerCurrentDiskBucketScansQueued,
    ScannerCurrentDiskBucketScansActive,
    ScannerBucketScansFailed,
    ScannerThrottleIdleModeEnabled,
    ScannerThrottleSleepFactor,
    ScannerThrottleMaxSleepSeconds,
    ScannerYieldEveryNObjects,
    ScannerCycleIntervalSeconds,
    ScannerCycleMaxDurationSeconds,
    ScannerCycleMaxObjects,
    ScannerCycleMaxDirectories,
    ScannerBitrotCycleEnabled,
    ScannerBitrotCycleSeconds,
    ScannerCurrentCycle,
    ScannerCompletedCycles,
    ScannerCurrentCycleAgeSeconds,
    ScannerCurrentCycleObjectsScanned,
    ScannerCurrentCycleDirectoriesScanned,
    ScannerCurrentCycleBucketDriveScans,
    ScannerCurrentCycleBucketDriveFailures,
    ScannerCurrentCycleObjectsPerSecond,
    ScannerCurrentCycleDirectoriesPerSecond,
    ScannerCurrentCycleBucketDriveScansPerSecond,
    ScannerCurrentCycleYieldEvents,
    ScannerCurrentCycleYieldDurationSeconds,
    ScannerCurrentCycleThrottleSleepEvents,
    ScannerCurrentCycleThrottleSleepDurationSeconds,
    ScannerCurrentCycleIlmActions,
    ScannerCurrentCycleHealObjects,
    ScannerCurrentCycleReplicationChecks,
    ScannerCurrentCycleUsageSaves,
    ScannerCurrentScanMode,
    ScannerLastCycleResult,
    ScannerLastCyclePartialReason,
    ScannerLastCycleDurationSeconds,
    ScannerLastCycleObjectsScanned,
    ScannerLastCycleDirectoriesScanned,
    ScannerLastCycleBucketDriveScans,
    ScannerLastCycleBucketDriveFailures,
    ScannerLastCycleObjectsPerSecond,
    ScannerLastCycleDirectoriesPerSecond,
    ScannerLastCycleBucketDriveScansPerSecond,
    ScannerLastCycleYieldEvents,
    ScannerLastCycleYieldDurationSeconds,
    ScannerLastCycleThrottleSleepEvents,
    ScannerLastCycleThrottleSleepDurationSeconds,
    ScannerLastCycleIlmActions,
    ScannerLastCycleHealObjects,
    ScannerLastCycleReplicationChecks,
    ScannerLastCycleUsageSaves,
    ScannerFailedCycles,
    ScannerSupersededCycles,
    ScannerPartialCycles,
    ScannerPartialCyclesByReason,

    // Compression-related metrics
    CompressedBytesTotal,
    OriginedBytesTotal,
    SavedBytesTotal,
    CompressionRatio,
    CompressionOperationsTotal,

    // CPU system-related metrics
    SysCPUAvgIdle,
    SysCPUAvgIOWait,
    SysCPULoad,
    SysCPULoadPerc,
    SysCPUNice,
    SysCPUSteal,
    SysCPUSystem,
    SysCPUUser,

    // Drive-related metrics
    DriveUsedBytes,
    DriveFreeBytes,
    DriveTotalBytes,
    DriveUsedInodes,
    DriveFreeInodes,
    DriveTotalInodes,
    DriveTimeoutErrorsTotal,
    DriveIOErrorsTotal,
    DriveAvailabilityErrorsTotal,
    DriveWaitingIO,
    DriveAPILatencyMicros,
    DriveHealth,
    DriveWritesTotal,
    DriveDeletesTotal,

    DriveOfflineCount,
    DriveOnlineCount,
    DriveCount,

    // iostat related metrics
    DriveReadsPerSec,
    DriveReadsKBPerSec,
    DriveReadsAwait,
    DriveWritesPerSec,
    DriveWritesKBPerSec,
    DriveWritesAwait,
    DrivePercUtil,

    // Memory-related metrics
    MemTotal,
    MemUsed,
    MemUsedPerc,
    MemFree,
    MemBuffers,
    MemCache,
    MemShared,
    MemAvailable,

    // Network-related metrics
    InternodeErrorsTotal,
    InternodeDialErrorsTotal,
    InternodeDialAvgTimeNanos,
    InternodeSentBytesTotal,
    InternodeRecvBytesTotal,

    // Process-related metrics
    ProcessLocksReadTotal,
    ProcessLocksWriteTotal,
    ProcessCPUTotalSeconds,
    ProcessGoRoutineTotal,
    ProcessIORCharBytes,
    ProcessIOReadBytes,
    ProcessIOWCharBytes,
    ProcessIOWriteBytes,
    ProcessStartTimeSeconds,
    ProcessUptimeSeconds,
    ProcessFileDescriptorLimitTotal,
    ProcessFileDescriptorOpenTotal,
    ProcessSyscallReadTotal,
    ProcessSyscallWriteTotal,
    ProcessResidentMemoryBytes,
    ProcessVirtualMemoryBytes,
    ProcessVirtualMemoryMaxBytes,

    // Process-level system monitoring metrics (migrated from rustfs-obs::system)
    /// Process CPU usage percentage (0-100)
    ProcessCPUUsage,
    /// Process CPU utilization percentage (considering multiple cores)
    ProcessCPUUtilization,
    /// Process disk I/O bytes
    ProcessDiskIO,
    /// Host network I/O bytes
    HostNetworkIO,
    /// Host network I/O bytes per interface
    HostNetworkIOPerInterface,
    /// Process status (0: Running, 1: Sleeping, 2: Zombie, 3: Other)
    ProcessStatus,
    /// Process GPU memory usage in bytes
    ProcessGpuMemoryUsage,

    // Custom metrics
    Custom(String),
}

impl MetricName {
    pub fn as_str(&self) -> String {
        self.as_metric_str().to_string()
    }

    pub(crate) fn as_metric_str(&self) -> &str {
        match self {
            Self::AuthTotal => "auth_total",
            Self::CanceledTotal => "canceled_total",
            Self::ErrorsTotal => "errors_total",
            Self::HeaderTotal => "header_total",
            Self::HealTotal => "heal_total",
            Self::HitsTotal => "hits_total",
            Self::InflightTotal => "inflight_total",
            Self::InvalidTotal => "invalid_total",
            Self::LimitTotal => "limit_total",
            Self::MissedTotal => "missed_total",
            Self::WaitingTotal => "waiting_total",
            Self::IncomingTotal => "incoming_total",
            Self::ObjectTotal => "object_total",
            Self::VersionTotal => "version_total",
            Self::DeleteMarkerTotal => "deletemarker_total",
            Self::OfflineTotal => "offline_total",
            Self::OnlineTotal => "online_total",
            Self::OpenTotal => "open_total",
            Self::ReadTotal => "read_total",
            Self::TimestampTotal => "timestamp_total",
            Self::WriteTotal => "write_total",
            Self::Total => "total",
            Self::FreeInodes => "free_inodes",

            Self::LastMinFailedCount => "last_minute_failed_count",
            Self::LastMinFailedBytes => "last_minute_failed_bytes",
            Self::LastHourFailedCount => "last_hour_failed_count",
            Self::LastHourFailedBytes => "last_hour_failed_bytes",
            Self::TotalFailedCount => "total_failed_count",
            Self::TotalFailedBytes => "total_failed_bytes",

            Self::CurrActiveWorkers => "current_active_workers",
            Self::AvgActiveWorkers => "average_active_workers",
            Self::MaxActiveWorkers => "max_active_workers",
            Self::RecentBacklogCount => "recent_backlog_count",
            Self::CurrInQueueCount => "last_minute_queued_count",
            Self::CurrInQueueBytes => "last_minute_queued_bytes",
            Self::ReceivedCount => "received_count",
            Self::SentCount => "sent_count",
            Self::CurrTransferRate => "current_transfer_rate",
            Self::AvgTransferRate => "average_transfer_rate",
            Self::MaxTransferRate => "max_transfer_rate",
            Self::CredentialErrors => "credential_errors",

            Self::CurrLinkLatency => "current_link_latency_ms",
            Self::AvgLinkLatency => "average_link_latency_ms",
            Self::MaxLinkLatency => "max_link_latency_ms",

            Self::LinkOnline => "link_online",
            Self::LinkOfflineDuration => "link_offline_duration_seconds",
            Self::LinkDowntimeTotalDuration => "link_downtime_duration_seconds",

            Self::AvgInQueueCount => "average_queued_count",
            Self::AvgInQueueBytes => "average_queued_bytes",
            Self::MaxInQueueCount => "max_queued_count",
            Self::MaxInQueueBytes => "max_queued_bytes",

            Self::ProxiedGetRequestsTotal => "proxied_get_requests_total",
            Self::ProxiedHeadRequestsTotal => "proxied_head_requests_total",
            Self::ProxiedPutTaggingRequestsTotal => "proxied_put_tagging_requests_total",
            Self::ProxiedGetTaggingRequestsTotal => "proxied_get_tagging_requests_total",
            Self::ProxiedDeleteTaggingRequestsTotal => "proxied_delete_tagging_requests_total",
            Self::ProxiedGetRequestsFailures => "proxied_get_requests_failures",
            Self::ProxiedHeadRequestsFailures => "proxied_head_requests_failures",
            Self::ProxiedPutTaggingRequestFailures => "proxied_put_tagging_requests_failures",
            Self::ProxiedGetTaggingRequestFailures => "proxied_get_tagging_requests_failures",
            Self::ProxiedDeleteTaggingRequestFailures => "proxied_delete_tagging_requests_failures",

            Self::FreeBytes => "free_bytes",
            Self::ReadBytes => "read_bytes",
            Self::RcharBytes => "rchar_bytes",
            Self::ReceivedBytes => "received_bytes",
            Self::LatencyMilliSec => "latency_ms",
            Self::SentBytes => "sent_bytes",
            Self::TotalBytes => "total_bytes",
            Self::UsedBytes => "used_bytes",
            Self::WriteBytes => "write_bytes",
            Self::WcharBytes => "wchar_bytes",

            Self::LatencyMicroSec => "latency_us",
            Self::LatencyNanoSec => "latency_ns",

            Self::CommitInfo => "commit_info",
            Self::UsageInfo => "usage_info",
            Self::VersionInfo => "version_info",

            Self::SizeDistribution => "size_distribution",
            Self::VersionDistribution => "version_distribution",
            Self::TtfbDistribution => "seconds_distribution",
            Self::TtlbDistribution => "ttlb_seconds_distribution",

            Self::LastActivityTime => "last_activity_nano_seconds",
            Self::StartTime => "starttime_seconds",
            Self::UpTime => "uptime_seconds",
            Self::Memory => "resident_memory_bytes",
            Self::Vmemory => "virtual_memory_bytes",
            Self::Cpu => "cpu_total_seconds",

            Self::ExpiryMissedTasks => "expiry_missed_tasks",
            Self::ExpiryMissedFreeVersions => "expiry_missed_freeversions",
            Self::ExpiryMissedTierJournalTasks => "expiry_missed_tierjournal_tasks",
            Self::ExpiryNumWorkers => "expiry_num_workers",
            Self::TransitionMissedTasks => "transition_missed_immediate_tasks",

            Self::TransitionedBytes => "transitioned_bytes",
            Self::TransitionedObjects => "transitioned_objects",
            Self::TransitionedVersions => "transitioned_versions",

            Self::TierRequestsSuccess => "requests_success",
            Self::TierRequestsFailure => "requests_failure",
            Self::TierInventoryBytes => "inventory_bytes",
            Self::TierInventoryObjectsCount => "inventory_objects_count",
            Self::TierInventoryVersionsCount => "inventory_versions_count",
            Self::TierInventoryAccounted => "inventory_accounted",
            Self::TierTransitionsLast24hBytes => "transitions_last24h_bytes",
            Self::TierTransitionsLast24hObjectsCount => "transitions_last24h_objects_count",

            Self::KmsOnline => "online",
            Self::KmsRequestsSuccess => "request_success",
            Self::KmsRequestsError => "request_error",
            Self::KmsRequestsFail => "request_failure",
            Self::KmsUptime => "uptime",

            Self::WebhookOnline => "online",

            Self::ApiRejectedAuthTotal => "rejected_auth_total",
            Self::ApiRejectedHeaderTotal => "rejected_header_total",
            Self::ApiRejectedTimestampTotal => "rejected_timestamp_total",
            Self::ApiRejectedInvalidTotal => "rejected_invalid_total",

            Self::ApiRequestsWaitingTotal => "waiting_total",
            Self::ApiRequestsIncomingTotal => "incoming_total",
            Self::ApiRequestsInFlightTotal => "inflight_total",
            Self::ApiRequestsTotal => "total",
            Self::ApiRequestsErrorsTotal => "errors_total",
            Self::ApiRequests5xxErrorsTotal => "5xx_errors_total",
            Self::ApiRequests4xxErrorsTotal => "4xx_errors_total",
            Self::ApiRequestsCanceledTotal => "canceled_total",

            Self::ApiRequestsTTFBSecondsDistribution => "ttfb_seconds_distribution",

            Self::ApiTrafficSentBytes => "traffic_sent_bytes",
            Self::ApiTrafficRecvBytes => "traffic_received_bytes",

            Self::AuditFailedMessages => "failed_messages",
            Self::AuditFailedStoreLength => "failed_store_length",
            Self::AuditTargetQueueLength => "target_queue_length",
            Self::AuditTotalMessages => "total_messages",

            // metrics related to cluster configurations
            Self::ConfigRRSParity => "rrs_parity",
            Self::ConfigStandardParity => "standard_parity",

            // Erasure coding set related metrics
            Self::ErasureSetSize => "size",
            Self::ErasureSetParity => "parity",
            Self::ErasureSetDataShards => "data_shards",
            Self::ErasureSetOverallWriteQuorum => "overall_write_quorum",
            Self::ErasureSetOverallHealth => "overall_health",
            Self::ErasureSetReadQuorum => "read_quorum",
            Self::ErasureSetWriteQuorum => "write_quorum",
            Self::ErasureSetOnlineDrivesCount => "online_drives_count",
            Self::ErasureSetHealingDrivesCount => "healing_drives_count",
            Self::ErasureSetHealth => "health",
            Self::ErasureSetReadTolerance => "read_tolerance",
            Self::ErasureSetWriteTolerance => "write_tolerance",
            Self::ErasureSetReadHealth => "read_health",
            Self::ErasureSetWriteHealth => "write_health",

            // Cluster health-related metrics
            Self::HealthDrivesOfflineCount => "drives_offline_count",
            Self::HealthDrivesOnlineCount => "drives_online_count",
            Self::HealthDrivesCount => "drives_count",

            // IAM-related metrics
            Self::LastSyncDurationMillis => "last_sync_duration_millis",
            Self::PluginAuthnServiceFailedRequestsMinute => "plugin_authn_service_failed_requests_minute",
            Self::PluginAuthnServiceLastFailSeconds => "plugin_authn_service_last_fail_seconds",
            Self::PluginAuthnServiceLastSuccSeconds => "plugin_authn_service_last_succ_seconds",
            Self::PluginAuthnServiceSuccAvgRttMsMinute => "plugin_authn_service_succ_avg_rtt_ms_minute",
            Self::PluginAuthnServiceSuccMaxRttMsMinute => "plugin_authn_service_succ_max_rtt_ms_minute",
            Self::PluginAuthnServiceTotalRequestsMinute => "plugin_authn_service_total_requests_minute",
            Self::SinceLastSyncMillis => "since_last_sync_millis",
            Self::SyncFailures => "sync_failures",
            Self::SyncSuccesses => "sync_successes",

            // Notify relevant metrics
            Self::NotificationCurrentSendInProgress => "current_send_in_progress",
            Self::NotificationEventsErrorsTotal => "events_errors_total",
            Self::NotificationEventsSentTotal => "events_sent_total",
            Self::NotificationEventsSkippedTotal => "events_skipped_total",
            Self::NotificationTargetFailedMessages => "failed_messages",
            Self::NotificationTargetFailedStoreLength => "failed_store_length",
            Self::NotificationTargetQueueLength => "target_queue_length",
            Self::NotificationTargetTotalMessages => "total_messages",

            // Metrics related to the usage of cluster objects
            Self::UsageSinceLastUpdateSeconds => "since_last_update_seconds",
            Self::UsageTotalBytes => "total_bytes",
            Self::UsageObjectsCount => "count",
            Self::UsageVersionsCount => "versions_count",
            Self::UsageDeleteMarkersCount => "delete_markers_count",
            Self::UsageBucketsCount => "buckets_count",
            Self::UsageSnapshotConverged => "snapshot_converged",
            Self::UsageSizeDistribution => "size_distribution",
            Self::UsageVersionCountDistribution => "version_count_distribution",

            // Metrics related to bucket usage
            Self::UsageBucketQuotaTotalBytes => "quota_total_bytes",
            Self::UsageBucketTotalBytes => "total_bytes",
            Self::UsageBucketObjectsCount => "objects_count",
            Self::UsageBucketVersionsCount => "versions_count",
            Self::UsageBucketDeleteMarkersCount => "delete_markers_count",
            Self::UsageBucketObjectSizeDistribution => "object_size_distribution",
            Self::UsageBucketObjectVersionCountDistribution => "object_version_count_distribution",

            // ILM-related metrics
            Self::IlmExpiryPendingTasks => "expiry_pending_tasks",
            Self::IlmTransitionActiveTasks => "transition_active_tasks",
            Self::IlmTransitionPendingTasks => "transition_pending_tasks",
            Self::IlmTransitionMissedImmediateTasks => "transition_missed_immediate_tasks",
            Self::IlmTransitionQueueFullTasks => "transition_queue_full_tasks",
            Self::IlmTransitionQueueSendTimeoutTasks => "transition_queue_send_timeout_tasks",
            Self::IlmTransitionCompensationScheduledTasks => "transition_compensation_scheduled_tasks",
            Self::IlmTransitionCompensationRunningTasks => "transition_compensation_running_tasks",
            Self::IlmVersionsScanned => "versions_scanned",

            // Copy the relevant metrics
            Self::ReplicationAverageActiveWorkers => "average_active_workers",
            Self::ReplicationAverageQueuedBytes => "average_queued_bytes",
            Self::ReplicationAverageQueuedCount => "average_queued_count",
            Self::ReplicationAverageDataTransferRate => "average_data_transfer_rate",
            Self::ReplicationCurrentActiveWorkers => "current_active_workers",
            Self::ReplicationCurrentDataTransferRate => "current_data_transfer_rate",
            Self::ReplicationLastMinuteQueuedBytes => "last_minute_queued_bytes",
            Self::ReplicationLastMinuteQueuedCount => "last_minute_queued_count",
            Self::ReplicationMaxActiveWorkers => "max_active_workers",
            Self::ReplicationMaxQueuedBytes => "max_queued_bytes",
            Self::ReplicationMaxQueuedCount => "max_queued_count",
            Self::ReplicationMaxDataTransferRate => "max_data_transfer_rate",
            Self::ReplicationRecentBacklogCount => "recent_backlog_count",
            Self::BandwidthLimitBytesPerSecond => "bandwidth_limit_bytes_per_second",
            Self::BandwidthCurrentBytesPerSecond => "bandwidth_current_bytes_per_second",

            // Scanner-related metrics
            Self::ScannerBucketScansFinished => "bucket_scans_finished",
            Self::ScannerBucketScansStarted => "bucket_scans_started",
            Self::ScannerDirectoriesScanned => "directories_scanned",
            Self::ScannerObjectsScanned => "objects_scanned",
            Self::ScannerVersionsScanned => "versions_scanned",
            Self::ScannerLastActivitySeconds => "last_activity_seconds",
            Self::ScannerActivePaths => "active_paths",
            Self::ScannerOldestActivePathAgeSeconds => "oldest_active_path_age_seconds",
            Self::ScannerCurrentSetScanConcurrencyLimit => "current_set_scan_concurrency_limit",
            Self::ScannerCurrentSetScansQueued => "current_set_scans_queued",
            Self::ScannerCurrentSetScansActive => "current_set_scans_active",
            Self::ScannerCurrentDiskScanConcurrencyLimit => "current_disk_scan_concurrency_limit",
            Self::ScannerCurrentDiskBucketScansQueued => "current_disk_bucket_scans_queued",
            Self::ScannerCurrentDiskBucketScansActive => "current_disk_bucket_scans_active",
            Self::ScannerBucketScansFailed => "bucket_scans_failed",
            Self::ScannerThrottleIdleModeEnabled => "throttle_idle_mode_enabled",
            Self::ScannerThrottleSleepFactor => "throttle_sleep_factor",
            Self::ScannerThrottleMaxSleepSeconds => "throttle_max_sleep_seconds",
            Self::ScannerYieldEveryNObjects => "yield_every_n_objects",
            Self::ScannerCycleIntervalSeconds => "cycle_interval_seconds",
            Self::ScannerCycleMaxDurationSeconds => "cycle_max_duration_seconds",
            Self::ScannerCycleMaxObjects => "cycle_max_objects",
            Self::ScannerCycleMaxDirectories => "cycle_max_directories",
            Self::ScannerBitrotCycleEnabled => "bitrot_cycle_enabled",
            Self::ScannerBitrotCycleSeconds => "bitrot_cycle_seconds",
            Self::ScannerCurrentCycle => "current_cycle",
            Self::ScannerCompletedCycles => "completed_cycles",
            Self::ScannerCurrentCycleAgeSeconds => "current_cycle_age_seconds",
            Self::ScannerCurrentCycleObjectsScanned => "current_cycle_objects_scanned",
            Self::ScannerCurrentCycleDirectoriesScanned => "current_cycle_directories_scanned",
            Self::ScannerCurrentCycleBucketDriveScans => "current_cycle_bucket_drive_scans",
            Self::ScannerCurrentCycleBucketDriveFailures => "current_cycle_bucket_drive_failures",
            Self::ScannerCurrentCycleObjectsPerSecond => "current_cycle_objects_per_second",
            Self::ScannerCurrentCycleDirectoriesPerSecond => "current_cycle_directories_per_second",
            Self::ScannerCurrentCycleBucketDriveScansPerSecond => "current_cycle_bucket_drive_scans_per_second",
            Self::ScannerCurrentCycleYieldEvents => "current_cycle_yield_events",
            Self::ScannerCurrentCycleYieldDurationSeconds => "current_cycle_yield_duration_seconds",
            Self::ScannerCurrentCycleThrottleSleepEvents => "current_cycle_throttle_sleep_events",
            Self::ScannerCurrentCycleThrottleSleepDurationSeconds => "current_cycle_throttle_sleep_duration_seconds",
            Self::ScannerCurrentCycleIlmActions => "current_cycle_ilm_actions",
            Self::ScannerCurrentCycleHealObjects => "current_cycle_heal_objects",
            Self::ScannerCurrentCycleReplicationChecks => "current_cycle_replication_checks",
            Self::ScannerCurrentCycleUsageSaves => "current_cycle_usage_saves",
            Self::ScannerCurrentScanMode => "current_scan_mode",
            Self::ScannerLastCycleResult => "last_cycle_result",
            Self::ScannerLastCyclePartialReason => "last_cycle_partial_reason",
            Self::ScannerLastCycleDurationSeconds => "last_cycle_duration_seconds",
            Self::ScannerLastCycleObjectsScanned => "last_cycle_objects_scanned",
            Self::ScannerLastCycleDirectoriesScanned => "last_cycle_directories_scanned",
            Self::ScannerLastCycleBucketDriveScans => "last_cycle_bucket_drive_scans",
            Self::ScannerLastCycleBucketDriveFailures => "last_cycle_bucket_drive_failures",
            Self::ScannerLastCycleObjectsPerSecond => "last_cycle_objects_per_second",
            Self::ScannerLastCycleDirectoriesPerSecond => "last_cycle_directories_per_second",
            Self::ScannerLastCycleBucketDriveScansPerSecond => "last_cycle_bucket_drive_scans_per_second",
            Self::ScannerLastCycleYieldEvents => "last_cycle_yield_events",
            Self::ScannerLastCycleYieldDurationSeconds => "last_cycle_yield_duration_seconds",
            Self::ScannerLastCycleThrottleSleepEvents => "last_cycle_throttle_sleep_events",
            Self::ScannerLastCycleThrottleSleepDurationSeconds => "last_cycle_throttle_sleep_duration_seconds",
            Self::ScannerLastCycleIlmActions => "last_cycle_ilm_actions",
            Self::ScannerLastCycleHealObjects => "last_cycle_heal_objects",
            Self::ScannerLastCycleReplicationChecks => "last_cycle_replication_checks",
            Self::ScannerLastCycleUsageSaves => "last_cycle_usage_saves",
            Self::ScannerFailedCycles => "failed_cycles",
            Self::ScannerSupersededCycles => "superseded_cycles",
            Self::ScannerPartialCycles => "partial_cycles",
            Self::ScannerPartialCyclesByReason => "partial_cycles_by_reason",

            // Compression-related metrics
            Self::CompressedBytesTotal => "compressed_bytes",
            Self::OriginedBytesTotal => "original_bytes",
            Self::SavedBytesTotal => "saved_bytes",
            Self::CompressionRatio => "compression_ratio",
            Self::CompressionOperationsTotal => "compression_operation_total",

            // CPU system-related metrics
            Self::SysCPUAvgIdle => "avg_idle",
            Self::SysCPUAvgIOWait => "avg_iowait",
            Self::SysCPULoad => "load",
            Self::SysCPULoadPerc => "load_perc",
            Self::SysCPUNice => "nice",
            Self::SysCPUSteal => "steal",
            Self::SysCPUSystem => "system",
            Self::SysCPUUser => "user",

            // Drive-related metrics
            Self::DriveUsedBytes => "used_bytes",
            Self::DriveFreeBytes => "free_bytes",
            Self::DriveTotalBytes => "total_bytes",
            Self::DriveUsedInodes => "used_inodes",
            Self::DriveFreeInodes => "free_inodes",
            Self::DriveTotalInodes => "total_inodes",
            Self::DriveTimeoutErrorsTotal => "timeout_errors_total",
            Self::DriveIOErrorsTotal => "io_errors_total",
            Self::DriveAvailabilityErrorsTotal => "availability_errors_total",
            Self::DriveWaitingIO => "waiting_io",
            Self::DriveAPILatencyMicros => "api_latency_micros",
            Self::DriveHealth => "health",
            Self::DriveWritesTotal => "writes_total",
            Self::DriveDeletesTotal => "deletes_total",

            Self::DriveOfflineCount => "offline_count",
            Self::DriveOnlineCount => "online_count",
            Self::DriveCount => "count",

            // iostat related metrics
            Self::DriveReadsPerSec => "reads_per_sec",
            Self::DriveReadsKBPerSec => "reads_kb_per_sec",
            Self::DriveReadsAwait => "reads_await",
            Self::DriveWritesPerSec => "writes_per_sec",
            Self::DriveWritesKBPerSec => "writes_kb_per_sec",
            Self::DriveWritesAwait => "writes_await",
            Self::DrivePercUtil => "perc_util",

            // Memory-related metrics
            Self::MemTotal => "total",
            Self::MemUsed => "used",
            Self::MemUsedPerc => "used_perc",
            Self::MemFree => "free",
            Self::MemBuffers => "buffers",
            Self::MemCache => "cache",
            Self::MemShared => "shared",
            Self::MemAvailable => "available",

            // Network-related metrics
            Self::InternodeErrorsTotal => "errors_total",
            Self::InternodeDialErrorsTotal => "dial_errors_total",
            Self::InternodeDialAvgTimeNanos => "dial_avg_time_nanos",
            Self::InternodeSentBytesTotal => "sent_bytes_total",
            Self::InternodeRecvBytesTotal => "recv_bytes_total",

            // Process-related metrics
            Self::ProcessLocksReadTotal => "locks_read_total",
            Self::ProcessLocksWriteTotal => "locks_write_total",
            Self::ProcessCPUTotalSeconds => "cpu_total_seconds",
            Self::ProcessGoRoutineTotal => "go_routine_total",
            Self::ProcessIORCharBytes => "io_rchar_bytes",
            Self::ProcessIOReadBytes => "io_read_bytes",
            Self::ProcessIOWCharBytes => "io_wchar_bytes",
            Self::ProcessIOWriteBytes => "io_write_bytes",
            Self::ProcessStartTimeSeconds => "start_time_seconds",
            Self::ProcessUptimeSeconds => "uptime_seconds",
            Self::ProcessFileDescriptorLimitTotal => "file_descriptor_limit_total",
            Self::ProcessFileDescriptorOpenTotal => "file_descriptor_open_total",
            Self::ProcessSyscallReadTotal => "syscall_read_total",
            Self::ProcessSyscallWriteTotal => "syscall_write_total",
            Self::ProcessResidentMemoryBytes => "resident_memory_bytes",
            Self::ProcessVirtualMemoryBytes => "virtual_memory_bytes",
            Self::ProcessVirtualMemoryMaxBytes => "virtual_memory_max_bytes",

            // Process-level system monitoring metrics (migrated from rustfs-obs::system)
            Self::ProcessCPUUsage => "cpu_usage",
            Self::ProcessCPUUtilization => "cpu_utilization",
            Self::ProcessDiskIO => "disk_io",
            Self::HostNetworkIO => "network_io",
            Self::HostNetworkIOPerInterface => "network_io_per_interface",
            Self::ProcessGpuMemoryUsage => "gpu_memory_usage",
            Self::ProcessStatus => "status",

            Self::Custom(name) => name.as_str(),
        }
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
