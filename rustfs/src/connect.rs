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

//! Server adapter for `rustfs-connect`.
//!
//! `rustfs-connect` owns Connect device identity, registration, heartbeat,
//! inventory, licensing, offline enrollment, and diagnostics without depending
//! on `rustfs-ecstore` or the server binary. This module implements
//! [`rustfs_connect::ConnectHost`] against the running server's storage and
//! topology handles and re-exports the Connect API for `rustfs` callers.

use std::collections::BTreeSet;
use std::io::Cursor;
use std::path::PathBuf;
use std::time::Duration;

use chrono::Utc;
use futures::future::BoxFuture;
use rustfs_connect::diagnostics::MAX_HEALTH_DRIVES;
use rustfs_connect::{ConnectHost, InspectBitrotReadError, InspectErasureCodec, InspectErasureError, RuntimeNetworkPeerClient};
use rustfs_filemeta::FileInfo;
use rustfs_utils::HashAlgorithm;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::storage_api::cluster::EndpointServerPools;
use crate::storage_api::cluster::network_probe::{NetworkPeerProbeClient, NetworkPeerProbeError as NativePeerProbeError};
use crate::storage_api::connect::contract::admin::{DiskSetSelector, StorageAdminApi};
use crate::storage_api::connect::{DiskInfoOptions, StorageDiskRpcExt};
use crate::storage_api::inspect::{BitrotReader, Erasure, check_valid_bucket_name_strict, file_info_quorum_hash};

pub use rustfs_connect::{
    client, config, credential_store, environment, heartbeat, host, identity, identity_store, inventory, license, license_relay,
    license_renewal, offline, registration, registration_bootstrap, relay, report_upload, support_usage,
};

pub use rustfs_connect::{
    CLIENT_CAPABILITY, CLIENT_SCHEMA_VERSION, CONNECT_DIAGNOSTIC_CAPABILITIES, CPU_PROFILE_CAPABILITY, CaptureMode,
    ClientDiagnosticResult, ClientError, ClientMeasurement, ClientOperation, ClientOutcome, ClientPerformanceData,
    ClientPerformanceError, ClientPerformanceRequest, ClientProbe, ClientProbeError, ClientProbeFuture, ClientProbeMeasurement,
    ClientProvenance, ClientReasonCode, ClientTargetParameters, ClientTargetReasonCode, ClientTargetResult, ClientTargetUnits,
    CoarseNodeSummary, ConnectClient, ConnectConfig, CredentialStore, DIAGNOSTIC_JOB_SIGNATURE_DOMAIN, DRIVE_CAPABILITY,
    DRIVE_SCHEMA_VERSION, DestinationReceiptSigner, DeviceCredential, DeviceIdentity, DiagnosticCollectionPolicy,
    DiagnosticJobEnvelope, DiagnosticJobError, DiagnosticJobExecution, DiagnosticJobLimits, DiagnosticJobParameters,
    DiagnosticJobTarget, DiagnosticReceipt, DiagnosticScheduleError, DiagnosticScheduleRuntime, DiagnosticScheduleStatus,
    DriveDiagnosticResult, DriveMeasurement, DriveOutcome, DrivePerformanceData, DrivePerformanceError, DrivePerformanceRequest,
    DriveProvenance, DriveReadMode, DriveReasonCode, DriveTargetParameters, DriveTargetReasonCode, DriveTargetResult,
    DriveTargetUnits, ENV_CONNECT_JOB_SIGNING_KEY_ID, ENV_CONNECT_JOB_SIGNING_PUBLIC_KEY_FILE, ENV_CONNECT_PROXY_BYPASS,
    ENV_CONNECT_PROXY_PASSWORD_FILE, ENV_CONNECT_PROXY_URL, ENV_CONNECT_PROXY_USERNAME_FILE, ENVIRONMENT_CAPABILITY,
    ENVIRONMENT_SCHEMA_VERSION, EnrollmentError, EnvironmentCollectionRequest, EnvironmentError, EnvironmentExportRequest,
    EnvironmentFilesystemType, EnvironmentInventory, EnvironmentOsFamily, HEALTH_CATALOG_CHECKS, HEALTH_SCHEMA_VERSION,
    HEALTH_SERVICE_CAPABILITY, HEALTH_TIMEOUT_SECONDS, HealthCheckResult, HealthDiagnosticResult, HealthFreshness, HealthOutcome,
    HealthResultReason, HealthRuleOutcome, HealthSaveError, HealthServiceRequest, HeartbeatConfig, HeartbeatConfigError,
    HeartbeatError, HeartbeatRuntime, HeartbeatSchedule, HeartbeatStatus, HttpClientProbe, IdentityError, IdentityStore,
    InventoryError, InventoryFlag, InventoryOsVersion, InventoryRuntime, InventorySchedule, InventorySnapshot, InventoryStatus,
    LICENSE_DOMAIN_SEPARATION_TAG, LOGS_CAPABILITY, LOGS_SCHEMA_VERSION, LicenseArtifactError, LicenseArtifactStatus,
    LicenseClaims, LicenseRenewalClient, LicenseRenewalError, LicenseRenewalOutcome, LicenseReport, LicenseVerificationContext,
    LocalClientConsent, LocalDriveConsent, LocalHealthConsent, LocalLogConsent, LocalNetworkConsent, LocalObjectConsent,
    LocalOtlpHeaders, LocalProfileConsent, LocalSiteReplicationConsent, LocalTelemetryConsent, LocalTopConsent,
    LocallyReviewedTraceArtifact, LogCaptureError, LogCaptureRequest, LogProvenance, MAX_ENVIRONMENT_DURATION,
    MAX_EVIDENCE_AGE_SECONDS, MAX_HEALTH_CPU_MILLIS, MAX_HEALTH_MEMORY_BYTES, MAX_HEALTH_OUTPUT_BYTES, MAX_NETWORK_ARCHIVE_BYTES,
    MAX_NETWORK_BANDWIDTH_BYTES_PER_SECOND, MAX_NETWORK_DECOMPRESSED_BYTES, MAX_NETWORK_ENVELOPE_BYTES, MAX_NETWORK_OPERATIONS,
    MAX_NETWORK_PEERS, MAX_NETWORK_RESULT_BYTES, MAX_NETWORK_TRAFFIC_BYTES, MAX_OBJECT_BANDWIDTH_BYTES_PER_SECOND,
    MAX_OBJECT_DURATION, MAX_OBJECT_RESULT_BYTES, MAX_OBJECT_TRAFFIC_BYTES, MAX_OTLP_BODY_BYTES, MAX_PROFILE_DURATION,
    MAX_SITE_REPLICATION_DURATION, MAX_SITE_REPLICATION_TRAFFIC_BYTES, MAX_SUPPORT_BUNDLE_BYTES, MAX_TELEMETRY_DURATION,
    MAX_TELEMETRY_RESULT_BYTES, MAX_TELEMETRY_SPANS, MAX_TOP_DURATION, MAX_TOP_EXPORT_VALIDITY, MEMORY_PROFILE_CAPABILITY,
    NETWORK_CAPABILITY, NETWORK_SCHEMA_VERSION, NETWORK_TOOL_ID, NetworkCounterSnapshot, NetworkCoverage,
    NetworkDiagnosticResult, NetworkMeasurement, NetworkOutcome, NetworkPeerResult, NetworkPerformanceData,
    NetworkPerformanceRequest, NetworkProvenance, NetworkReasonCode, OBJECT_CAPABILITY, OBJECT_SCHEMA_VERSION, OBJECT_TOOL_ID,
    ObjectDiagnosticResult, ObjectMeasurement, ObjectOperation, ObjectOutcome, ObjectPerformanceData, ObjectPerformanceError,
    ObjectPerformanceRequest, ObjectProbe, ObjectProbeError, ObjectProbeFuture, ObjectProbeMeasurement, ObjectProvenance,
    ObjectReasonCode, ObjectTargetParameters, ObjectTargetReasonCode, ObjectTargetResult, ObjectTargetUnits,
    ObservedTelemetrySpan, OfflineEnrollment, OfflineKeyStore, OperatingSystemFamily, OperationSummary, OtlpBatch,
    OtlpForwardError, OtlpReceipt, PROFILE_SCHEMA_VERSION, PeerReasonCode, ProfileCaptureRequest, ProfileData, ProfileError,
    ProfileOutcome, ProfileProvenance, ProfileReasonCode, ProfileResult, ProfileTool, ProxyConfig, ProxyConfigError,
    ReceiptOutcome, RecordedTrace, RegistrationBootstrapError, RegistrationBootstrapResult, RegistrationProof, RegistrationToken,
    RegistrationTranscript, RelayDirection, RelayError, RelayHttpClient, RelayMaterialKind, RelayParty, RelayReceiptOutcome,
    RelayReceiptPayload, RelayReview, ReplayedTrace, ReportUploadClient, ReportUploadError, ReportUploadReceipt, S3ObjectProbe,
    S3SiteReplicationProbe, SITE_REPLICATION_CAPABILITY, SITE_REPLICATION_SCHEMA_VERSION, SITE_REPLICATION_TOOL_ID,
    SavedClientExport, SavedDriveExport, SavedEnvironmentExport, SavedLogExport, SavedNetworkExport, SavedObjectExport,
    SavedProfileExport, SavedSiteReplicationExport, SavedTelemetryExport, SavedTopExport, ServiceLicenseRelayError,
    ServiceLicenseRelayExport, ServiceLicenseRelayReceipt, SignedClientExport, SignedDriveExport, SignedEnvironmentExport,
    SignedHealthExport, SignedLogExport, SignedNetworkExport, SignedObjectExport, SignedProfileExport,
    SignedSiteReplicationExport, SignedTelemetryExport, SignedTopExport, SiteReplicationCredentials,
    SiteReplicationDiagnosticResult, SiteReplicationEndpoint, SiteReplicationMeasurement, SiteReplicationOutcome,
    SiteReplicationPerformanceData, SiteReplicationPerformanceError, SiteReplicationPerformanceRequest, SiteReplicationProbe,
    SiteReplicationProbeError, SiteReplicationProbeFuture, SiteReplicationProbeMeasurement, SiteReplicationProvenance,
    SiteReplicationReasonCode, SiteReplicationTargetReasonCode, SiteReplicationTargetResult, StoreError,
    TELEMETRY_OTLP_CAPABILITY, TELEMETRY_RECORD_CAPABILITY, TELEMETRY_REPLAY_CAPABILITY, TELEMETRY_SCHEMA_VERSION,
    THREAD_PROFILE_CAPABILITY, TOP_CLASSIFICATION, TOP_SCHEMA_VERSION, TelemetryArtifactConsent, TelemetryArtifactError,
    TelemetryArtifactRequest, TelemetryCoverage, TelemetryDiagnosticResult, TelemetryOperation, TelemetryOutcome,
    TelemetryProducerError, TelemetryProvenance, TelemetryReasonCode, TelemetrySpan, TelemetrySpanStatus, TelemetryTool,
    ThreadProfileData, ThreadProfileScope, ThreadState, ThreadStateCount, TokenError, TopApiData, TopApiOperation,
    TopCaptureError, TopCaptureLimits, TopCaptureRequest, TopCaptureScope, TopCoverage, TopDiskData, TopLocksData, TopNetData,
    TopOutcome, TopProvenance, TopReasonCode, TopResult, TopRpcData, TraceAnalysis, TraceAnalysisError, TraceRecordCapture,
    TraceRecordCompletion, TraceRecordLimits, TraceReplayError, TrustedDiagnosticJobSigner, TrustedReceiptSigner,
    VerifiedChallenge, VerifiedDiagnosticJob, analyze_trace, apply_license_artifact, capture_cpu_profile, capture_thread_profile,
    capture_top_api, capture_top_disk, capture_top_locks, capture_top_net, capture_top_rpc, collect_environment,
    decode_relay_envelope, encode_signed_profile_export, encode_signed_telemetry_export, evaluate_disk_window,
    evaluate_health_observation, evaluate_network_window, export_cpu_profile, export_logs, export_memory_profile,
    export_service_license_relay, export_thread_profile, export_trace_otlp, export_trace_otlp_result, inspect_installed_license,
    measure_client, measure_drive, measure_network_with_harness, measure_object, measure_site_replication,
    prepare_approved_artifact, read_protected_client_credential, read_protected_object_credential, read_protected_relay_artifact,
    read_protected_relay_authentication, read_protected_site_replication_credential, receive_service_license_relay,
    record_diagnostic_result, record_trace, record_trace_bus, register_from_protected_input, replay_trace, replay_trace_result,
    run_local_environment_once, save_signed_client_export, save_signed_drive_export, save_signed_environment_export,
    save_signed_health_export, save_signed_log_export, save_signed_network_export, save_signed_object_export,
    save_signed_profile_export, save_signed_site_replication_export, save_signed_telemetry_export, save_signed_top_export,
    sign_client_export, sign_drive_export, sign_environment_inventory, sign_health_export, sign_network_export,
    sign_object_export, sign_site_replication_export, sign_top_export, spawn_environment_schedule, validate_client_limits,
    validate_drive_limits, validate_object_limits, validate_site_replication_limits, verify_license_artifact,
};
pub use rustfs_connect::{
    HealthError, HealthSourceObservation, MAX_NETWORK_DURATION, MAX_SAFE_INTEGER, NetworkPeerHarness, NetworkPerformanceError,
    PeerProbeError, PeerProbeFuture, PeerProbeMeasurement,
};

pub(crate) use rustfs_connect::{
    LocalHealthRequest, LocalNetworkRequest, LocalTraceCaptureError, LocalTraceCaptureRuntime, load_selected_offline_key,
    request_local_health, request_local_native_threads_profile, request_local_network, request_local_runtime_profile,
    request_local_top_api, request_local_top_disk, request_local_top_locks, request_local_top_rpc, request_local_trace_capture,
};

pub mod diagnostics {
    pub use rustfs_connect::diagnostics::{
        CLIENT_CAPABILITY, CLIENT_SCHEMA_VERSION, CONNECT_DIAGNOSTIC_CAPABILITIES, CPU_PROFILE_CAPABILITY, CaptureMode,
        ClientDiagnosticResult, ClientMeasurement, ClientOperation, ClientOutcome, ClientPerformanceData, ClientPerformanceError,
        ClientPerformanceRequest, ClientProbe, ClientProbeError, ClientProbeFuture, ClientProbeMeasurement, ClientProvenance,
        ClientReasonCode, ClientTargetParameters, ClientTargetReasonCode, ClientTargetResult, ClientTargetUnits,
        DIAGNOSTIC_JOB_SIGNATURE_DOMAIN, DRIVE_CAPABILITY, DRIVE_SCHEMA_VERSION, DRIVE_SCRATCH_DIRECTORY,
        DiagnosticCollectionPolicy, DiagnosticJobEnvelope, DiagnosticJobError, DiagnosticJobExecution, DiagnosticJobLimits,
        DiagnosticJobParameters, DiagnosticJobTarget, DiagnosticReceipt, DiagnosticScheduleError, DiagnosticScheduleRuntime,
        DiagnosticScheduleStatus, DiskCounterSnapshot, DriveDiagnosticResult, DriveMeasurement, DriveOutcome,
        DrivePerformanceData, DrivePerformanceError, DrivePerformanceRequest, DriveProvenance, DriveReadMode, DriveReasonCode,
        DriveTargetParameters, DriveTargetReasonCode, DriveTargetResult, DriveTargetUnits, HEALTH_CATALOG_CHECKS,
        HEALTH_SCHEMA_VERSION, HEALTH_SERVICE_CAPABILITY, HEALTH_TIMEOUT_SECONDS, HealthCheckResult, HealthDiagnosticResult,
        HealthError, HealthFreshness, HealthOutcome, HealthResultReason, HealthRuleOutcome, HealthSaveError,
        HealthServiceRequest, HealthSourceObservation, HttpClientProbe, INSPECT_CAPABILITY, INSPECT_SCHEMA_VERSION,
        InspectArtifactConsent, InspectDiagnosticResult, InspectError, InspectFinding, InspectOutcome, InspectProvenance,
        InspectReason, InspectReasonCode, InspectRequest, InspectRule, InspectRuleOutcome, InspectRun, LOGS_CAPABILITY,
        LOGS_SCHEMA_VERSION, LocalClientConsent, LocalDriveConsent, LocalHealthConsent, LocalLogConsent, LocalNetworkConsent,
        LocalObjectConsent, LocalOtlpHeaders, LocalProfileConsent, LocalSiteReplicationConsent, LocalTelemetryConsent,
        LocalTopConsent, LocallyReviewedTraceArtifact, LogCaptureError, LogCaptureRequest, LogProvenance,
        MAX_EVIDENCE_AGE_SECONDS, MAX_HEALTH_CPU_MILLIS, MAX_HEALTH_DRIVES, MAX_HEALTH_MEMORY_BYTES, MAX_HEALTH_OUTPUT_BYTES,
        MAX_NETWORK_ARCHIVE_BYTES, MAX_NETWORK_BANDWIDTH_BYTES_PER_SECOND, MAX_NETWORK_DECOMPRESSED_BYTES, MAX_NETWORK_DURATION,
        MAX_NETWORK_ENVELOPE_BYTES, MAX_NETWORK_OPERATIONS, MAX_NETWORK_PEERS, MAX_NETWORK_RESULT_BYTES,
        MAX_NETWORK_TRAFFIC_BYTES, MAX_OBJECT_BANDWIDTH_BYTES_PER_SECOND, MAX_OBJECT_DURATION, MAX_OBJECT_RESULT_BYTES,
        MAX_OBJECT_TRAFFIC_BYTES, MAX_OTLP_BODY_BYTES, MAX_PROFILE_DURATION, MAX_SAFE_INTEGER, MAX_SITE_REPLICATION_DURATION,
        MAX_SITE_REPLICATION_TRAFFIC_BYTES, MAX_TELEMETRY_DURATION, MAX_TELEMETRY_RESULT_BYTES, MAX_TELEMETRY_SPANS,
        MAX_TOP_DURATION, MAX_TOP_EXPORT_VALIDITY, MEMORY_PROFILE_CAPABILITY, NETWORK_CAPABILITY, NETWORK_SCHEMA_VERSION,
        NETWORK_TOOL_ID, NetworkCounterSnapshot, NetworkCoverage, NetworkDiagnosticResult, NetworkMeasurement, NetworkOutcome,
        NetworkPeerHarness, NetworkPeerResult, NetworkPerformanceData, NetworkPerformanceError, NetworkPerformanceRequest,
        NetworkProvenance, NetworkReasonCode, OBJECT_CAPABILITY, OBJECT_SCHEMA_VERSION, OBJECT_TOOL_ID, ObjectDiagnosticResult,
        ObjectMeasurement, ObjectOperation, ObjectOutcome, ObjectPerformanceData, ObjectPerformanceError,
        ObjectPerformanceRequest, ObjectProbe, ObjectProbeError, ObjectProbeFuture, ObjectProbeMeasurement, ObjectProvenance,
        ObjectReasonCode, ObjectTargetParameters, ObjectTargetReasonCode, ObjectTargetResult, ObjectTargetUnits,
        ObservedTelemetrySpan, OperationSummary, OtlpBatch, OtlpForwardError, OtlpReceipt, PROFILE_SCHEMA_VERSION,
        PeerProbeError, PeerProbeFuture, PeerProbeMeasurement, PeerReasonCode, ProfileCaptureRequest, ProfileData, ProfileError,
        ProfileOutcome, ProfileProvenance, ProfileReasonCode, ProfileResult, ProfileTool, ReceiptOutcome, Reconstruction,
        RecordedTrace, ReplayedTrace, S3ObjectProbe, S3SiteReplicationProbe, SITE_REPLICATION_CAPABILITY,
        SITE_REPLICATION_SCHEMA_VERSION, SITE_REPLICATION_TOOL_ID, SavedClientExport, SavedDriveExport, SavedInspectExport,
        SavedLogExport, SavedNetworkExport, SavedObjectExport, SavedProfileExport, SavedSiteReplicationExport,
        SavedTelemetryExport, SavedTopExport, SignedClientExport, SignedDriveExport, SignedHealthExport, SignedInspectExport,
        SignedLogExport, SignedNetworkExport, SignedObjectExport, SignedProfileExport, SignedSiteReplicationExport,
        SignedTelemetryExport, SignedTopExport, SiteReplicationCredentials, SiteReplicationDiagnosticResult,
        SiteReplicationEndpoint, SiteReplicationMeasurement, SiteReplicationOutcome, SiteReplicationPerformanceData,
        SiteReplicationPerformanceError, SiteReplicationPerformanceRequest, SiteReplicationProbe, SiteReplicationProbeError,
        SiteReplicationProbeFuture, SiteReplicationProbeMeasurement, SiteReplicationProvenance, SiteReplicationReasonCode,
        SiteReplicationTargetReasonCode, SiteReplicationTargetResult, TELEMETRY_OTLP_CAPABILITY, TELEMETRY_RECORD_CAPABILITY,
        TELEMETRY_REPLAY_CAPABILITY, TELEMETRY_SCHEMA_VERSION, THREAD_PROFILE_CAPABILITY, TOP_API_CAPABILITY, TOP_CLASSIFICATION,
        TOP_DISK_CAPABILITY, TOP_LOCKS_CAPABILITY, TOP_NET_CAPABILITY, TOP_RPC_CAPABILITY, TOP_SCHEMA_VERSION,
        TelemetryArtifactConsent, TelemetryArtifactError, TelemetryArtifactRequest, TelemetryCoverage, TelemetryDiagnosticResult,
        TelemetryOperation, TelemetryOutcome, TelemetryProducerError, TelemetryProvenance, TelemetryReasonCode, TelemetrySpan,
        TelemetrySpanStatus, TelemetryTool, ThreadProfileData, ThreadProfileScope, ThreadState, ThreadStateCount, TopApiData,
        TopApiOperation, TopCaptureError, TopCaptureLimits, TopCaptureRequest, TopCaptureScope, TopCoverage, TopDiskData,
        TopLocksData, TopNetData, TopOutcome, TopProvenance, TopReasonCode, TopResult, TopRpcData, TraceAnalysis,
        TraceAnalysisError, TraceRecordCapture, TraceRecordCompletion, TraceRecordLimits, TraceReplayError,
        TrustedDiagnosticJobSigner, VerifiedDiagnosticJob, analyze_trace, capture_cpu_profile, capture_thread_profile,
        capture_top_api, capture_top_disk, capture_top_locks, capture_top_net, capture_top_rpc, encode_signed_profile_export,
        encode_signed_telemetry_export, evaluate_disk_window, evaluate_health_observation, evaluate_lock_snapshot,
        evaluate_network_window, export_cpu_profile, export_logs, export_memory_profile, export_thread_profile,
        export_trace_otlp, export_trace_otlp_result, measure_client, measure_drive, measure_network_with_harness, measure_object,
        measure_site_replication, read_protected_client_credential, read_protected_object_credential,
        read_protected_site_replication_credential, record_diagnostic_result, record_trace, record_trace_bus, replay_trace,
        replay_trace_result, run_local_environment_once, save_signed_client_export, save_signed_drive_export,
        save_signed_health_export, save_signed_inspect_export, save_signed_log_export, save_signed_network_export,
        save_signed_object_export, save_signed_profile_export, save_signed_site_replication_export, save_signed_telemetry_export,
        save_signed_top_export, sign_client_export, sign_drive_export, sign_health_export, sign_network_export,
        sign_object_export, sign_site_replication_export, sign_top_export, spawn_environment_schedule, validate_client_limits,
        validate_drive_limits, validate_object_limits, validate_site_replication_limits,
    };

    pub(crate) use rustfs_connect::diagnostics::{
        LocalRuntimeProfileRequest, LocalTopRequest, LocalTraceCaptureError, LocalTraceCaptureRuntime, save_top_archive,
    };

    pub fn collect_runtime_health<'a>(
        request: &'a HealthServiceRequest,
        identity: &'a rustfs_connect::DeviceIdentity,
        cancel: &'a tokio_util::sync::CancellationToken,
    ) -> futures::future::BoxFuture<'a, Result<SignedHealthExport, HealthError>> {
        super::ensure_connect_host_installed();
        rustfs_connect::diagnostics::collect_runtime_health(request, identity, cancel)
    }

    pub fn measure_network<'a>(
        request: &'a NetworkPerformanceRequest,
        cancel: &'a tokio_util::sync::CancellationToken,
    ) -> futures::future::BoxFuture<'a, Result<NetworkMeasurement, NetworkPerformanceError>> {
        super::ensure_connect_host_installed();
        rustfs_connect::diagnostics::measure_network(request, cancel)
    }

    pub fn export_inspect_summary(
        request: &InspectRequest,
        key: &rustfs_connect::DeviceIdentity,
        cancel: &tokio_util::sync::CancellationToken,
    ) -> Result<InspectRun, InspectError> {
        super::ensure_connect_host_installed();
        rustfs_connect::diagnostics::export_inspect_summary(request, key, cancel)
    }

    pub fn execute_diagnostic_job<'a>(
        verified: VerifiedDiagnosticJob,
        identity: &'a rustfs_connect::DeviceIdentity,
        provenance: ProfileProvenance,
        cancel: &'a tokio_util::sync::CancellationToken,
    ) -> futures::future::BoxFuture<'a, Result<DiagnosticJobExecution, DiagnosticJobError>> {
        super::ensure_connect_host_installed();
        rustfs_connect::diagnostics::execute_diagnostic_job(verified, identity, provenance, cancel)
    }

    pub(crate) fn spawn_local_trace_capture_runtime(
        state_root: &std::path::Path,
        parent_shutdown: &tokio_util::sync::CancellationToken,
    ) -> Result<LocalTraceCaptureRuntime, LocalTraceCaptureError> {
        super::ensure_connect_host_installed();
        rustfs_connect::diagnostics::spawn_local_trace_capture_runtime(state_root, parent_shutdown)
    }
}

pub(crate) use diagnostics::spawn_local_trace_capture_runtime;
pub use diagnostics::{collect_runtime_health, execute_diagnostic_job, measure_network};

pub mod runtime {
    use std::future::Future;

    use tokio_util::sync::CancellationToken;

    use super::{CoarseNodeSummary, HeartbeatConfig, HeartbeatError, InventoryError, InventorySchedule, InventorySnapshot};

    pub use rustfs_connect::runtime::{HeartbeatRuntime, InventoryRuntime, heartbeat_failure_reason, shutdown_connect_runtimes};

    pub fn spawn_heartbeat_runtime<F>(
        config: Option<HeartbeatConfig>,
        parent_shutdown: &CancellationToken,
        sample: F,
    ) -> Result<Option<HeartbeatRuntime>, HeartbeatError>
    where
        F: Fn() -> CoarseNodeSummary + Send + Sync + 'static,
    {
        super::ensure_connect_host_installed();
        rustfs_connect::runtime::spawn_heartbeat_runtime(config, parent_shutdown, sample)
    }

    pub fn spawn_inventory_runtime<F, Fut>(
        config: Option<HeartbeatConfig>,
        schedule: InventorySchedule,
        parent_shutdown: &CancellationToken,
        sample: F,
    ) -> Result<Option<InventoryRuntime>, InventoryError>
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<InventorySnapshot, InventoryError>> + Send + 'static,
    {
        super::ensure_connect_host_installed();
        rustfs_connect::runtime::spawn_inventory_runtime(config, schedule, parent_shutdown, sample)
    }
}

pub use runtime::{spawn_heartbeat_runtime, spawn_inventory_runtime};

// ============================================================================
// Server host implementation for `rustfs-connect`
// ============================================================================

struct RustfsConnectHost;

static HOST: RustfsConnectHost = RustfsConnectHost;

/// Register the `rustfs` server host implementation with `rustfs-connect`.
///
/// Idempotent and lock-free after first call.
pub(crate) fn ensure_connect_host_installed() {
    rustfs_connect::install_connect_host(&HOST);
}

struct RustfsInspectErasure {
    inner: Erasure,
}

impl InspectErasureCodec for RustfsInspectErasure {
    fn block_size(&self) -> usize {
        self.inner.block_size
    }

    fn shard_size(&self) -> usize {
        self.inner.shard_size()
    }

    fn shard_file_offset(&self, start_offset: usize, length: usize, total_length: usize) -> usize {
        self.inner.shard_file_offset(start_offset, length, total_length)
    }

    fn decode_data(&self, shards: &mut [Option<Vec<u8>>]) -> Result<(), InspectErasureError> {
        self.inner.decode_data(shards).map_err(|_| InspectErasureError)
    }
}

struct RustfsNetworkPeerHarness {
    client: NetworkPeerProbeClient,
}

impl NetworkPeerHarness for RustfsNetworkPeerHarness {
    fn probe<'a>(&'a self, peer_alias: &'a str, traffic_bytes: u64, cancel: &'a CancellationToken) -> PeerProbeFuture<'a> {
        Box::pin(async move {
            self.client
                .probe(peer_alias, traffic_bytes, MAX_NETWORK_DURATION, cancel)
                .await
                .map(|measurement| PeerProbeMeasurement {
                    transferred_bytes: measurement.transferred_bytes,
                    duration: measurement.duration,
                    latency: measurement.latency,
                })
                .map_err(map_native_probe_error)
        })
    }
}

struct RustfsRuntimeNetworkPeerClient {
    client: NetworkPeerProbeClient,
}

impl RuntimeNetworkPeerClient for RustfsRuntimeNetworkPeerClient {
    fn aliases(&self) -> Vec<String> {
        self.client.targets().into_iter().map(|target| target.alias).collect()
    }

    fn into_paced_harness(
        self: Box<Self>,
        started: Instant,
        duration: Duration,
    ) -> Result<Box<dyn NetworkPeerHarness>, NetworkPerformanceError> {
        let paced = self
            .client
            .with_diagnostic_pacing(started, duration)
            .map_err(|_| NetworkPerformanceError::LimitExceeded)?;
        Ok(Box::new(RustfsNetworkPeerHarness { client: paced }))
    }
}

fn map_native_probe_error(error: NativePeerProbeError) -> PeerProbeError {
    match error {
        NativePeerProbeError::Cancelled => PeerProbeError::Cancelled,
        NativePeerProbeError::Unreachable => PeerProbeError::Unreachable,
        NativePeerProbeError::TimedOut => PeerProbeError::TimedOut,
        NativePeerProbeError::UnknownPeer | NativePeerProbeError::LimitExceeded | NativePeerProbeError::ProtocolFailure => {
            PeerProbeError::ProtocolFailure
        }
    }
}

fn local_drive_path_from_endpoints(endpoint_pools: &EndpointServerPools) -> Option<PathBuf> {
    endpoint_pools
        .as_ref()
        .iter()
        .flat_map(|pool| pool.endpoints.as_ref())
        .find(|endpoint| endpoint.is_local)
        .map(|endpoint| PathBuf::from(endpoint.get_file_path()))
}

pub(crate) fn enabled_build_features() -> Vec<String> {
    let mut features = Vec::new();
    for (enabled, name) in [
        (cfg!(feature = "bucket-engines"), "bucket-engines"),
        (cfg!(feature = "connect-e2e-short-credentials"), "connect-e2e-short-credentials"),
        (cfg!(feature = "dial9"), "dial9"),
        (cfg!(feature = "e2e-test-hooks"), "e2e-test-hooks"),
        (cfg!(feature = "ftps"), "ftps"),
        (cfg!(feature = "full"), "full"),
        (cfg!(feature = "gcs"), "gcs"),
        (cfg!(feature = "hotpath"), "hotpath"),
        (cfg!(feature = "hotpath-alloc"), "hotpath-alloc"),
        (cfg!(feature = "hotpath-cpu"), "hotpath-cpu"),
        (cfg!(feature = "io-scheduler-debug"), "io-scheduler-debug"),
        (cfg!(feature = "license"), "license"),
        (cfg!(feature = "metrics-gpu"), "metrics-gpu"),
        (cfg!(feature = "offline-enrollment-e2e-root"), "offline-enrollment-e2e-root"),
        (cfg!(feature = "pyroscope"), "pyroscope"),
        (cfg!(feature = "m-compatible"), "m-compatible"),
        (cfg!(feature = "sftp"), "sftp"),
        (cfg!(feature = "swift"), "swift"),
        (cfg!(feature = "tracing-chunk-debug"), "tracing-chunk-debug"),
        (cfg!(feature = "webdav"), "webdav"),
    ] {
        if enabled {
            features.push(name.to_owned());
        }
    }
    features
}

impl ConnectHost for RustfsConnectHost {
    fn collect_health_observation<'a>(
        &'a self,
        cancel: &'a CancellationToken,
    ) -> BoxFuture<'a, Result<HealthSourceObservation, HealthError>> {
        Box::pin(async move {
            let store = crate::runtime_sources::current_object_store_handle().ok_or(HealthError::SourceUnavailable)?;
            let backend = tokio::select! {
                _ = cancel.cancelled() => return Err(HealthError::Cancelled),
                backend = StorageAdminApi::backend_info(store.as_ref()) => backend,
            };
            let drive_counts = StorageAdminApi::set_drive_counts(store.as_ref());
            if backend.total_sets.is_empty()
                || backend.total_sets.len() > MAX_HEALTH_DRIVES
                || backend.total_sets.len() != drive_counts.len()
                || drive_counts != backend.drives_per_set
                || backend
                    .total_sets
                    .iter()
                    .zip(&drive_counts)
                    .any(|(&sets, &drives)| sets == 0 || drives == 0)
            {
                return Err(HealthError::SourceUnavailable);
            }
            let data_widths = if backend.standard_sc_data.is_empty() {
                None
            } else if backend.standard_sc_data.len() == drive_counts.len()
                && backend
                    .standard_sc_data
                    .iter()
                    .zip(&drive_counts)
                    .all(|(&data, &drives)| (1..=drives).contains(&data))
            {
                Some(backend.standard_sc_data.as_slice())
            } else {
                return Err(HealthError::SourceUnavailable);
            };
            let expected = backend
                .total_sets
                .iter()
                .zip(&drive_counts)
                .try_fold(0usize, |total, (&sets, &drives)| {
                    sets.checked_mul(drives).and_then(|count| total.checked_add(count))
                })
                .filter(|count| (1..=MAX_HEALTH_DRIVES).contains(count))
                .ok_or(HealthError::LimitExceeded)?;

            let mut disks = Vec::with_capacity(expected);
            for (pool_idx, (&sets, &drives)) in backend.total_sets.iter().zip(&drive_counts).enumerate() {
                for set_idx in 0..sets {
                    let set = tokio::select! {
                        _ = cancel.cancelled() => return Err(HealthError::Cancelled),
                        result = StorageAdminApi::disk_set_inventory(store.as_ref(), DiskSetSelector::new(pool_idx, set_idx)) => {
                            result.map_err(|_| HealthError::SourceUnavailable)?
                        }
                    };
                    if set.len() != drives || disks.len().saturating_add(set.len()) > expected {
                        return Err(HealthError::SourceUnavailable);
                    }
                    disks.extend(
                        set.into_iter()
                            .enumerate()
                            .map(|(disk_idx, disk)| (data_widths.is_none_or(|widths| disk_idx < widths[pool_idx]), disk)),
                    );
                }
            }
            if disks.len() != expected {
                return Err(HealthError::SourceUnavailable);
            }

            let observed_at_unix = Utc::now().timestamp();
            let mut total_bytes = 0u64;
            let mut used_bytes = 0u64;
            let mut capacity_complete = true;
            let mut flags_complete = true;
            let mut flags = BTreeSet::new();

            for (include_capacity, disk) in disks {
                if cancel.is_cancelled() {
                    return Err(HealthError::Cancelled);
                }
                let Some(disk) = disk else {
                    capacity_complete = false;
                    flags.insert("cluster.degraded".to_owned());
                    flags.insert("drive.offline".to_owned());
                    continue;
                };
                let options = DiskInfoOptions {
                    fresh_capacity: true,
                    ..Default::default()
                };
                let info = tokio::select! {
                    _ = cancel.cancelled() => return Err(HealthError::Cancelled),
                    // Defer the boxed disk call until this branch is polled.
                    result = async { disk.disk_info(&options).await } => result,
                };
                let Ok(info) = info else {
                    capacity_complete = false;
                    flags_complete = false;
                    continue;
                };
                if !info.fresh_capacity || info.used > info.total {
                    capacity_complete = false;
                    flags_complete = false;
                    continue;
                }
                match disk.runtime_state().as_str() {
                    "online" | "returning" => {}
                    "offline" => {
                        flags.insert("cluster.degraded".to_owned());
                        flags.insert("drive.offline".to_owned());
                    }
                    _ => {
                        flags.insert("cluster.degraded".to_owned());
                    }
                }
                if include_capacity {
                    match (
                        total_bytes.checked_add(info.total).filter(|value| *value <= MAX_SAFE_INTEGER),
                        used_bytes.checked_add(info.used).filter(|value| *value <= MAX_SAFE_INTEGER),
                    ) {
                        (Some(total), Some(used)) => {
                            total_bytes = total;
                            used_bytes = used;
                        }
                        _ => capacity_complete = false,
                    }
                }
                if info.healing {
                    flags.insert("cluster.healing".to_owned());
                }
            }

            Ok(HealthSourceObservation {
                observed_at_unix: Some(observed_at_unix),
                capacity_complete,
                total_bytes: capacity_complete.then_some(total_bytes),
                used_bytes: capacity_complete.then_some(used_bytes),
                coarse_flags_complete: flags_complete,
                coarse_flags: flags_complete.then(|| flags.into_iter().collect()),
            })
        })
    }

    fn runtime_network_peer_client(&self) -> Option<Box<dyn RuntimeNetworkPeerClient>> {
        let endpoint_pools = crate::runtime_sources::current_endpoints_handle()?;
        let client = NetworkPeerProbeClient::from_endpoint_pools(&endpoint_pools);
        Some(Box::new(RustfsRuntimeNetworkPeerClient { client }))
    }

    fn runtime_local_drive_path(&self) -> Option<PathBuf> {
        let endpoint_pools = crate::runtime_sources::current_endpoints_handle()?;
        local_drive_path_from_endpoints(&endpoint_pools)
    }

    fn is_valid_bucket_name_strict(&self, bucket: &str) -> bool {
        check_valid_bucket_name_strict(bucket).is_ok()
    }

    fn file_info_quorum_hash(&self, file_info: &FileInfo) -> [u8; 32] {
        file_info_quorum_hash(file_info)
    }

    fn create_inspect_erasure(
        &self,
        data_blocks: usize,
        parity_blocks: usize,
        block_size: usize,
        uses_legacy_checksum: bool,
    ) -> Result<Box<dyn InspectErasureCodec>, InspectErasureError> {
        let inner = Erasure::try_new_with_options(data_blocks, parity_blocks, block_size, uses_legacy_checksum)
            .map_err(|_| InspectErasureError)?;
        Ok(Box::new(RustfsInspectErasure { inner }))
    }

    fn read_bitrot_frames(
        &self,
        source: Vec<u8>,
        frame_size: usize,
        algorithm: HashAlgorithm,
        expected: usize,
        blocks: usize,
        check_bounds: &mut dyn FnMut() -> Result<(), InspectBitrotReadError>,
    ) -> Result<Vec<u8>, InspectBitrotReadError> {
        let mut reader = BitrotReader::new(Cursor::new(source), frame_size, algorithm, false);
        let mut output = vec![0; expected];
        let mut offset = 0usize;
        for _ in 0..blocks {
            check_bounds()?;
            let wanted = (expected - offset).min(frame_size);
            let read = futures::executor::block_on(reader.read(&mut output[offset..offset + wanted]))
                .map_err(|_| InspectBitrotReadError::Invalid)?;
            offset = offset.checked_add(read).ok_or(InspectBitrotReadError::Limit)?;
        }
        if offset != expected {
            return Err(InspectBitrotReadError::Invalid);
        }
        Ok(output)
    }

    fn enabled_build_features(&self) -> Vec<String> {
        enabled_build_features()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage_api::cluster::{Endpoint, Endpoints, PoolEndpoints};
    use rustfs_connect::diagnostics::DRIVE_SCRATCH_DIRECTORY;

    #[test]
    fn advertised_diagnostic_capabilities_have_execution_paths() {
        use crate::config::Cli;
        use clap::CommandFactory;

        let expected = [
            ("health.check.service@1", &[][..]),
            ("performance.client@1", &["performance", "client"][..]),
            ("performance.drive@1", &["performance", "drive"][..]),
            ("performance.network@1", &[][..]),
            ("performance.object@1", &["performance", "object"][..]),
            ("performance.siteReplication@1", &["performance", "site-replication"][..]),
            ("logs.capture@1", &["logs"][..]),
            ("profile.cpu@1", &["profile"][..]),
            ("profile.memory@1", &["profile"][..]),
            ("profile.memory.service@1", &[][..]),
            ("profile.threads@1", &["profile"][..]),
            ("telemetry.record@1", &["telemetry", "record"][..]),
            ("telemetry.otlp@1", &["telemetry", "otlp"][..]),
            ("telemetry.replay@1", &["telemetry", "replay"][..]),
            ("top.api@1", &["top", "api"][..]),
            ("top.disk@1", &["top", "disk"][..]),
            ("top.locks@1", &["top", "locks"][..]),
            ("top.net@1", &["top", "net"][..]),
            ("top.rpc@1", &["top", "rpc"][..]),
            ("inspect.object@1", &["inspect", "object"][..]),
        ];
        assert_eq!(
            CONNECT_DIAGNOSTIC_CAPABILITIES,
            expected.iter().map(|(capability, _)| *capability).collect::<Vec<_>>()
        );

        let command = Cli::command();
        let connect = command.find_subcommand("connect").expect("connect command");
        for (capability, path) in expected {
            if path.is_empty() {
                assert!(
                    rustfs_connect::diagnostics::test_util::service_capability_has_job_dispatch(capability),
                    "{capability} is missing service dispatch"
                );
                continue;
            }
            let mut command = connect;
            for segment in path {
                command = command
                    .find_subcommand(segment)
                    .unwrap_or_else(|| panic!("{capability} is missing CLI dispatch at {segment}"));
            }
        }
    }

    #[test]
    fn drive_alias_resolves_to_the_first_local_storage_endpoint() {
        let local_drive = tempfile::tempdir().expect("local drive");
        let mut remote = Endpoint::try_from("http://node-b.example:9000/remote-drive").expect("remote endpoint");
        remote.set_pool_index(0);
        remote.set_set_index(0);
        remote.set_disk_index(0);
        let mut local = Endpoint::try_from(local_drive.path().to_str().expect("local path")).expect("local endpoint");
        local.set_pool_index(0);
        local.set_set_index(0);
        local.set_disk_index(1);
        let pools = EndpointServerPools::from(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 2,
            endpoints: Endpoints::from(vec![remote, local]),
            cmd_line: "test storage endpoints".to_owned(),
            platform: "test".to_owned(),
        }]);

        assert_eq!(
            local_drive_path_from_endpoints(&pools).map(|p| p.join(DRIVE_SCRATCH_DIRECTORY)),
            Some(local_drive.path().join(DRIVE_SCRATCH_DIRECTORY))
        );
    }

    #[cfg(unix)]
    mod unix_top_tests {
        use super::*;
        use rustfs_common::trace_bus::telemetry_trace_subscriber_count;
        use rustfs_connect::diagnostics::test_util::{executable_provenance, wait_for_sealed_socket};
        use serial_test::serial;
        use sha2::{Digest as _, Sha256};
        use std::os::unix::fs::PermissionsExt as _;
        use std::path::Path;
        use std::time::{SystemTime, UNIX_EPOCH};

        const TOP_PREPARED_FILE: &str = "top-provenance-ready";

        async fn prepare_top_test_provenance(state: &Path) {
            super::ensure_connect_host_installed();
            let provenance = executable_provenance()
                .await
                .expect("test executable provenance should be available");
            assert!(provenance.is_valid(), "profile capture requires valid executable provenance");
            std::fs::write(state.join(TOP_PREPARED_FILE), b"ready").expect("top fixture provenance ready marker");
        }

        async fn wait_for_profile_child_marker(
            child: &mut tokio::process::Child,
            path: &Path,
            budget: Duration,
        ) -> std::io::Result<()> {
            tokio::time::timeout(budget, async {
                loop {
                    if let Some(status) = child.try_wait()? {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            format!("profile fixture exited before readiness: {status}"),
                        ));
                    }
                    if path.try_exists()? {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "profile fixture readiness timed out"))?
        }

        async fn wait_for_top_test_child(child: &mut tokio::process::Child, state: &Path) -> Result<(), LocalTraceCaptureError> {
            wait_for_profile_child_marker(child, &state.join(TOP_PREPARED_FILE), Duration::from_secs(120))
                .await
                .map_err(LocalTraceCaptureError::Io)?;
            wait_for_sealed_socket(state)
                .await
                .map_err(|_| LocalTraceCaptureError::Protocol)
        }

        async fn stop_profile_test_child(
            child: &mut tokio::process::Child,
            budget: Duration,
        ) -> std::io::Result<std::process::ExitStatus> {
            drop(child.stdin.take());
            match tokio::time::timeout(budget, child.wait()).await {
                Ok(status) => status,
                Err(_) => {
                    child.kill().await?;
                    child.wait().await
                }
            }
        }

        fn top_request(state: &Path) -> diagnostics::LocalTopRequest {
            let key = OfflineKeyStore::new(state).load_or_create().unwrap();
            let offline_key_id = hex_simd::encode_to_string(Sha256::digest(key.public_key_der()), hex_simd::AsciiCase::Lower);
            let now = i64::try_from(SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs()).unwrap();
            let organization = "organizations/019e3ae0-0000-7000-8000-000000000021";
            let cluster = format!("{organization}/clusters/019e3ae0-0000-7000-8000-000000000022");
            diagnostics::LocalTopRequest {
                offline_key_id,
                organization_name: organization.to_owned(),
                cluster_name: cluster.clone(),
                device_name: format!("{cluster}/clusterDevices/019e3ae0-0000-7000-8000-000000000023"),
                run_uid: "019e3ae0-0000-7000-8000-000000000024".to_owned(),
                artifact_uid: "019e3ae0-0000-7000-8000-000000000025".to_owned(),
                consent_uid: "019e3ae0-0000-7000-8000-000000000026".to_owned(),
                policy_revision: 1,
                consent_expires_at_unix: now + 60,
                acknowledge_l3: true,
                run_expires_at_unix: now + 60,
                window_millis: 500,
                export_validity_seconds: 30,
            }
        }

        #[test]
        fn local_top_rpc_service_child() {
            use bytes::Bytes;
            use http::{Method, Request, Response, StatusCode};
            use http_body_util::{BodyExt as _, Empty};
            use hyper::{client::conn::http1 as client_http1, server::conn::http1 as server_http1};
            use hyper_util::{rt::TokioIo, service::TowerToHyperService};
            use std::{convert::Infallible, io::Read as _};
            use tokio::net::{TcpListener, TcpStream};

            let Some(state) = std::env::var_os("RUSTFS_TEST_TOP_RPC_STATE") else {
                return;
            };
            let stop = CancellationToken::new();
            let input_stop = stop.clone();
            std::thread::spawn(move || {
                let _ = std::io::stdin().read(&mut [0u8]);
                input_stop.cancel();
            });
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                rustfs_credentials::set_global_rpc_secret("top-rpc-local-test-secret".to_owned()).unwrap();
                prepare_top_test_provenance(Path::new(&state)).await;
                let runtime = spawn_local_trace_capture_runtime(Path::new(&state), &stop).unwrap();
                let emit = async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        while telemetry_trace_subscriber_count() == 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("top.rpc service subscriber");
                    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                    let addr = listener.local_addr().unwrap();
                    let server = tokio::spawn(async move {
                        let (socket, _) = listener.accept().await.unwrap();
                        let fallback =
                            tower::service_fn(|_| async { Ok::<_, Infallible>(Response::new(rustfs_s3_types::Body::empty())) });
                        server_http1::Builder::new()
                            .serve_connection(
                                TokioIo::new(socket),
                                TowerToHyperService::new(crate::storage_api::server::http::rpc::InternodeRpcService::new(
                                    fallback,
                                )),
                            )
                            .await
                            .unwrap();
                    });
                    let stream = TcpStream::connect(addr).await.unwrap();
                    let (mut sender, connection) = client_http1::handshake(TokioIo::new(stream)).await.unwrap();
                    let client = tokio::spawn(async move { connection.await.unwrap() });
                    let challenge = uuid::Uuid::new_v4();
                    let uri = format!("/rustfs/rpc/put_file_capability?put_file_capability=1&put_file_challenge={challenge}");
                    let mut signed_request = Request::builder()
                        .method(Method::GET)
                        .uri(&uri)
                        .header(http::header::HOST, addr.to_string())
                        .body(Empty::<Bytes>::new())
                        .unwrap();
                    signed_request
                        .headers_mut()
                        .extend(crate::storage_api::server::http::gen_signature_headers(&uri, &Method::GET).unwrap());
                    sender.ready().await.unwrap();
                    let success = sender.send_request(signed_request).await.unwrap();
                    assert_eq!(success.status(), StatusCode::OK);
                    success.into_body().collect().await.unwrap();
                    sender.ready().await.unwrap();
                    let rejected = sender
                        .send_request(
                            Request::builder()
                                .method(Method::GET)
                                .uri(&uri)
                                .header(http::header::HOST, addr.to_string())
                                .body(Empty::<Bytes>::new())
                                .unwrap(),
                        )
                        .await
                        .unwrap();
                    assert!(rejected.status().is_client_error());
                    rejected.into_body().collect().await.unwrap();
                    sender.ready().await.unwrap();
                    let unrelated = sender
                        .send_request(Request::builder().uri("/not-rpc").body(Empty::<Bytes>::new()).unwrap())
                        .await
                        .unwrap();
                    assert_eq!(unrelated.status(), StatusCode::OK);
                    unrelated.into_body().collect().await.unwrap();
                    drop(sender);
                    client.await.unwrap();
                    server.await.unwrap();
                };
                tokio::select! {
                    _ = stop.cancelled() => {},
                    _ = emit => stop.cancelled().await,
                }
                runtime.shutdown().await;
            });
        }

        #[tokio::test]
        #[serial]
        async fn local_top_rpc_reads_service_http_completions_and_signs_offline() {
            use std::io::Read as _;
            let state = tempfile::tempdir().unwrap();
            std::fs::set_permissions(state.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "connect::tests::unix_top_tests::local_top_rpc_service_child",
                    "--exact",
                    "--nocapture",
                ])
                .env("RUSTFS_TEST_TOP_RPC_STATE", state.path())
                .stdin(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let capture = async {
                wait_for_top_test_child(&mut child, state.path()).await?;
                let request = top_request(state.path());
                let export = request_local_top_rpc(state.path(), request.clone(), &CancellationToken::new()).await?;
                Ok::<_, LocalTraceCaptureError>((export, request))
            }
            .await;
            let status = stop_profile_test_child(&mut child, Duration::from_secs(10))
                .await
                .expect("top.rpc fixture must be reaped");
            assert!(status.success(), "fixture exit: {status}; capture error: {:?}", capture.as_ref().err());
            let (export, request) = capture.expect("top.rpc capture should succeed after fixture preparation");
            let mut zip = zip::ZipArchive::new(std::io::Cursor::new(&export.archive_bytes)).unwrap();
            let result: serde_json::Value = serde_json::from_reader(zip.by_name("result.json").unwrap()).unwrap();
            assert_eq!(result["toolId"], "top.rpc");
            assert_eq!(result["outcome"], "SUCCEEDED");
            assert_eq!(result["runUid"], request.run_uid);
            assert_eq!(result["data"]["requestCount"], 2);
            assert_eq!(result["data"]["errorCount"], 1);
            let mut envelope = Vec::new();
            zip.by_name("envelope.json").unwrap().read_to_end(&mut envelope).unwrap();
            let envelope_value: serde_json::Value = serde_json::from_slice(&envelope).unwrap();
            assert_eq!(envelope_value["deviceKeyId"], request.offline_key_id);
            assert_eq!(envelope_value["organizationName"], request.organization_name);
            assert_eq!(envelope_value["clusterName"], request.cluster_name);
            assert_eq!(envelope_value["deviceName"], request.device_name);
            assert_eq!(envelope_value["classification"], "L3");
            let key = load_selected_offline_key(state.path(), &request.offline_key_id).unwrap();
            let signature: serde_json::Value = serde_json::from_reader(zip.by_name("envelope.sig").unwrap()).unwrap();
            let mut signed = b"rustfs-diagnostic-envelope-v1\0".to_vec();
            signed.extend_from_slice(&envelope);
            assert!(key.verifies_pending_registration_state(&signed, signature["value"].as_str().unwrap()));
        }

        #[test]
        fn local_top_api_service_child() {
            use rustfs_io_metrics::record_s3_op;
            use rustfs_s3_ops::S3Operation;
            use std::io::Read as _;

            let Some(state) = std::env::var_os("RUSTFS_TEST_TOP_API_STATE") else {
                return;
            };
            let stop = CancellationToken::new();
            let input_stop = stop.clone();
            std::thread::spawn(move || {
                let _ = std::io::stdin().read(&mut [0u8]);
                input_stop.cancel();
            });
            tokio::runtime::Runtime::new().unwrap().block_on(async {
                prepare_top_test_provenance(Path::new(&state)).await;
                let runtime = spawn_local_trace_capture_runtime(Path::new(&state), &stop).unwrap();
                let emit = async {
                    tokio::time::timeout(Duration::from_secs(10), async {
                        while telemetry_trace_subscriber_count() == 0 {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .expect("top.api service subscriber");
                    for (operation, status) in [
                        (S3Operation::GetObject, 200),
                        (S3Operation::GetObject, 503),
                        (S3Operation::PutObject, 500),
                    ] {
                        let mut guard = crate::server::s3_http_request_guard("GET");
                        guard.in_scope(|| record_s3_op(operation));
                        tokio::task::yield_now().await;
                        guard.response(status);
                    }
                };
                tokio::select! {
                    _ = stop.cancelled() => {},
                    _ = emit => stop.cancelled().await,
                }
                runtime.shutdown().await;
            });
        }

        #[tokio::test]
        #[serial]
        async fn local_top_api_reads_service_s3_events_and_signs_offline() {
            use std::io::Read as _;
            let state = tempfile::tempdir().unwrap();
            std::fs::set_permissions(state.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
            let mut child = tokio::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "connect::tests::unix_top_tests::local_top_api_service_child",
                    "--exact",
                    "--nocapture",
                ])
                .env("RUSTFS_TEST_TOP_API_STATE", state.path())
                .stdin(std::process::Stdio::piped())
                .kill_on_drop(true)
                .spawn()
                .unwrap();
            let capture = async {
                wait_for_top_test_child(&mut child, state.path()).await?;
                let request = top_request(state.path());
                let export = request_local_top_api(state.path(), request.clone(), &CancellationToken::new()).await?;
                Ok::<_, LocalTraceCaptureError>((export, request))
            }
            .await;
            let status = stop_profile_test_child(&mut child, Duration::from_secs(10))
                .await
                .expect("top.api fixture must be reaped");
            assert!(status.success(), "fixture exit: {status}; capture error: {:?}", capture.as_ref().err());
            let (export, request) = capture.expect("top.api capture should succeed after fixture preparation");
            let mut zip = zip::ZipArchive::new(std::io::Cursor::new(&export.archive_bytes)).unwrap();
            let result: serde_json::Value = serde_json::from_reader(zip.by_name("result.json").unwrap()).unwrap();
            assert_eq!(result["toolId"], "top.api");
            assert_eq!(result["outcome"], "SUCCEEDED");
            assert_eq!(result["runUid"], request.run_uid);
            assert_eq!(result["data"]["operation"], "GET_OBJECT");
            assert_eq!(result["data"]["requestCount"], 2);
            assert_eq!(result["data"]["errorCount"], 1);
            let mut envelope = Vec::new();
            zip.by_name("envelope.json").unwrap().read_to_end(&mut envelope).unwrap();
            let envelope_value: serde_json::Value = serde_json::from_slice(&envelope).unwrap();
            assert_eq!(envelope_value["deviceKeyId"], request.offline_key_id);
            assert_eq!(envelope_value["organizationName"], request.organization_name);
            assert_eq!(envelope_value["clusterName"], request.cluster_name);
            assert_eq!(envelope_value["deviceName"], request.device_name);
            assert_eq!(envelope_value["classification"], "L3");
            let key = load_selected_offline_key(state.path(), &request.offline_key_id).unwrap();
            let signature: serde_json::Value = serde_json::from_reader(zip.by_name("envelope.sig").unwrap()).unwrap();
            let mut signed = b"rustfs-diagnostic-envelope-v1\0".to_vec();
            signed.extend_from_slice(&envelope);
            assert!(key.verifies_pending_registration_state(&signed, signature["value"].as_str().unwrap()));
        }
    }
}
