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

use crate::disk::cleanup_runtime;
use crate::disk::io_admission::{
    AdmissionReader, BoxedChunkReader, DiskIoAdmission, DiskIoClass, DiskIoContext, current_disk_io_context,
    current_resource_unit, with_detached_disk_io_context, with_disk_io_context, with_disk_io_permit, with_optional_resource_unit,
};
use crate::disk::{
    CheckPartsResp, DataDirDeleteStatus, DeleteOptions, DiskAPI, DiskError, DiskInfo, DiskInfoOptions, DiskLocation, Endpoint,
    Error, FileInfoVersions, GuardedFileInfoVersions, MmapCopyStageMetrics, ReadMultipleReq, ReadMultipleResp, ReadOptions,
    RenameDataResp, Result, SnapshotLeaseToken, UpdateMetadataOpts, VolumeInfo, WalkDirOptions,
    health_state::{
        RuntimeDriveHealthState, classify_drive_recovery, get_drive_returning_probe_interval,
        get_drive_returning_success_threshold, get_drive_suspect_failure_threshold, record_drive_offline_duration,
        record_drive_recovery_class, record_drive_runtime_state, record_drive_state_transition,
    },
    local::{LocalDisk, ScanGuard},
};
use crate::runtime::sources as runtime_sources;
use bytes::Bytes;
use futures::FutureExt as _;
use metrics::counter;
use rustfs_filemeta::{FileInfo, ObjectPartInfo, RawFileInfo};
use rustfs_io_metrics::walk_metrics::LocalWalkGuard;
use rustfs_madmin::{info_commands::DiskMetrics, metrics::TimedAction};
#[cfg(not(test))]
use std::sync::OnceLock;
use std::{
    collections::HashMap,
    io,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc, LazyLock, RwLock as StdRwLock,
        atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{
    io::AsyncWrite,
    sync::{RwLock, Semaphore},
    time,
};
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;

/// Join the local disk's actual bootstrap worker for deterministic coverage tests.
/// Completion may mean legacy fallback after a failed scan; callers must assert
/// the expected index result separately. Remote disks have no local worker.
#[cfg(any(test, feature = "test-util"))]
pub async fn wait_for_multipart_index_bootstrap(disk: &crate::disk::DiskStore) -> Result<()> {
    match disk.as_ref() {
        crate::disk::Disk::Local(local) => {
            local.disk.wait_for_multipart_index_bootstrap().await;
            Ok(())
        }
        crate::disk::Disk::Remote(_) => Err(DiskError::MethodNotAllowed),
        #[cfg(feature = "dst")]
        crate::disk::Disk::Sim(_) => Ok(()),
    }
}

/// Disk health status constants
const DISK_HEALTH_OK: u32 = 0;
const DISK_HEALTH_FAULTY: u32 = 1;
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_DISK: &str = "disk";
const EVENT_DISK_HEALTH_CHECK_FAILED: &str = "disk_health_check_failed";
const EVENT_DISK_RECOVERY_PROBE_STATE: &str = "disk_recovery_probe_state";
const EVENT_DISK_TIMEOUT_POLICY_FALLBACK: &str = "disk_timeout_policy_fallback";
const EVENT_DISK_OPERATION_SLOW: &str = "disk_operation_slow";
const SLOW_DISK_OPERATION_THRESHOLD: Duration = Duration::from_secs(5);
const LOCAL_DISK_ID_PROBE_TIMEOUT: Duration = Duration::from_millis(500);
const LOCAL_DISK_ID_STALL_FAILURE_DELAY: Duration = Duration::from_secs(2);
const LOCAL_DISK_MAX_IN_FLIGHT_OPS: usize = 128;
const LOCAL_DISK_SLOT_ACQUIRE_STALL_TIMEOUT: Duration = Duration::from_millis(500);
const LOCAL_DISK_ABANDONED_OP_COOLDOWN: Duration = Duration::from_millis(500);
/// Maximum acceptable latency for a local disk recovery probe (write + read + delete).
/// A healthy XFS/NVMe/HDD probe finishes in <50ms, whereas an 800ms `dm-delay` drive takes
/// ~2400ms across the 3-op probe. Rejecting slow probes prevents `Offline -> Online` flapping.
const LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY: Duration = Duration::from_millis(1_200);

struct DiskOpSlotGuard {
    permit: Option<tokio::sync::OwnedSemaphorePermit>,
    started: Instant,
    completed: bool,
    health: Arc<DiskHealthTracker>,
    completed_before: u64,
}

impl Drop for DiskOpSlotGuard {
    fn drop(&mut self) {
        if self.completed {
            return;
        }
        // Future was cancelled or timed out before completing. If it ran long enough
        // to have entered blocking filesystem I/O and no sibling op progressed,
        // briefly retain its slot permit so cancelled callers cannot pump unbounded
        // blocking threads into a hung local drive.
        if self.started.elapsed() >= Duration::from_millis(150)
            && self.health.completed_ops() == self.completed_before
            && let Some(permit) = self.permit.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            let health = Arc::clone(&self.health);
            let completed_before = self.completed_before;
            handle.spawn(async move {
                let _permit = permit;
                let deadline = time::Instant::now() + LOCAL_DISK_ABANDONED_OP_COOLDOWN;
                while time::Instant::now() < deadline {
                    if health.completed_ops() > completed_before || health.is_faulty() {
                        break;
                    }
                    time::sleep(Duration::from_millis(100)).await;
                }
            });
        }
    }
}

fn warn_slow_disk_operation(endpoint: &Endpoint, op: &'static str, elapsed: Duration) {
    warn!(
        event = EVENT_DISK_OPERATION_SLOW,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_DISK,
        state = "pending",
        endpoint = %endpoint,
        op,
        elapsed_ms = elapsed.as_millis(),
        threshold_ms = SLOW_DISK_OPERATION_THRESHOLD.as_millis(),
        "Disk operation is still pending"
    );
}

async fn observe_disk_operation<F: std::future::Future>(
    endpoint: impl FnOnce() -> Endpoint,
    op: &'static str,
    operation: F,
) -> F::Output {
    if !tracing::enabled!(tracing::Level::WARN) {
        return operation.await;
    }
    let started = time::Instant::now();
    tokio::pin!(operation);
    tokio::select! {
        biased;
        result = &mut operation => result,
        _ = time::sleep(SLOW_DISK_OPERATION_THRESHOLD) => {
            warn_slow_disk_operation(&endpoint(), op, started.elapsed());
            operation.await
        }
    }
}

// The health, admission and timeout layers above a disk operation each embed its
// future, and unoptimized builds copy it into every awaiting frame. Box it where
// it is created so those layers carry only a pointer: one allocation per operation.
fn boxed_disk_operation<F, Fut>(operation: F, io_permit: Option<crate::disk::io_admission::DiskIoPermit>) -> Pin<Box<Fut>>
where
    F: FnOnce(Option<crate::disk::io_admission::DiskIoPermit>) -> Fut,
{
    Box::pin(operation(io_permit))
}

pub(crate) struct SlowDiskWriter {
    inner: crate::disk::FileWriter,
    endpoint: Endpoint,
    pending: Option<(&'static str, time::Instant)>,
    timer: Option<Pin<Box<time::Sleep>>>,
    warned: bool,
}

impl SlowDiskWriter {
    fn new(inner: crate::disk::FileWriter, endpoint: Endpoint) -> Self {
        Self {
            inner,
            endpoint,
            pending: None,
            timer: None,
            warned: false,
        }
    }

    pub(crate) fn inner_mut(&mut self) -> &mut dyn crate::disk::DiskFileWriter {
        &mut *self.inner
    }

    fn observe<T>(&mut self, cx: &mut Context<'_>, op: &'static str, result: Poll<T>) -> Poll<T> {
        if result.is_ready() {
            self.pending = None;
            self.warned = false;
        } else if tracing::enabled!(tracing::Level::WARN) {
            if self.pending.is_none_or(|(pending_op, _)| pending_op != op) {
                let started = time::Instant::now();
                self.pending = Some((op, started));
                self.warned = false;
                let deadline = started + SLOW_DISK_OPERATION_THRESHOLD;
                // Reuse one timer per stream; ready writes need no timer allocation.
                if let Some(timer) = &mut self.timer {
                    timer.as_mut().reset(deadline);
                } else {
                    self.timer = Some(Box::pin(time::sleep_until(deadline)));
                }
            }
            if !self.warned
                && let Some(timer) = &mut self.timer
                && std::future::Future::poll(timer.as_mut(), cx).is_ready()
                && let Some((_, started)) = self.pending
            {
                warn_slow_disk_operation(&self.endpoint, op, started.elapsed());
                self.warned = true;
            }
        }
        result
    }
}

impl AsyncWrite for SlowDiskWriter {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.observe(cx, "write", result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.observe(cx, "write_vectored", result)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_flush(cx);
        self.observe(cx, "flush", result)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        let result = Pin::new(&mut self.inner).poll_shutdown(cx);
        self.observe(cx, "shutdown", result)
    }
}

struct ObservedLocalWalkWriter<'a, W> {
    inner: &'a mut W,
    observation: &'a mut LocalWalkGuard,
}

impl<W: AsyncWrite + Unpin> AsyncWrite for ObservedLocalWalkWriter<'_, W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut *self.inner).poll_write(cx, buf);
        if let Poll::Ready(Ok(written)) = &result {
            self.observation.written(*written);
        }
        result
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        let result = Pin::new(&mut *self.inner).poll_write_vectored(cx, bufs);
        if let Poll::Ready(Ok(written)) = &result {
            self.observation.written(*written);
        }
        result
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut *self.inner).poll_shutdown(cx)
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TimeoutHealthAction {
    MarkFailure,
    IgnoreFailure,
}

#[derive(Clone, Copy)]
enum DiskOperationTimeout {
    PerStage(Duration),
    Deadline(time::Instant),
}

impl DiskOperationTimeout {
    fn deadline(self) -> Option<time::Instant> {
        match self {
            Self::PerStage(duration) if duration.is_zero() => None,
            Self::PerStage(duration) => time::Instant::now().checked_add(duration),
            Self::Deadline(deadline) => Some(deadline),
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DiskMetricMutation {
    None,
    Write,
    Delete,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum TimeoutHealthPolicy {
    MarkFailure,
    IgnoreScanner,
}

impl TimeoutHealthPolicy {
    fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            rustfs_config::DRIVE_TIMEOUT_HEALTH_ACTION_MARK_FAILURE => Some(Self::MarkFailure),
            rustfs_config::DRIVE_TIMEOUT_HEALTH_ACTION_IGNORE_SCANNER => Some(Self::IgnoreScanner),
            _ => None,
        }
    }

    fn scanner_timeout_health_action(self) -> TimeoutHealthAction {
        match self {
            Self::MarkFailure => TimeoutHealthAction::MarkFailure,
            Self::IgnoreScanner => TimeoutHealthAction::IgnoreFailure,
        }
    }
}

pub const ENV_RUSTFS_DRIVE_ACTIVE_MONITORING: &str = "RUSTFS_DRIVE_ACTIVE_MONITORING";
pub const DEFAULT_RUSTFS_DRIVE_ACTIVE_MONITORING: bool = true;
pub const SKIP_IF_SUCCESS_BEFORE: Duration = Duration::from_secs(5);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum DriveTimeoutProfile {
    Default,
    HighLatency,
}

impl DriveTimeoutProfile {
    fn parse(raw: &str) -> Option<Self> {
        match raw.trim().to_ascii_lowercase().as_str() {
            rustfs_config::DRIVE_TIMEOUT_PROFILE_DEFAULT => Some(Self::Default),
            rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY => Some(Self::HighLatency),
            _ => None,
        }
    }
}

#[cfg(not(test))]
static DRIVE_TIMEOUT_PROFILE_CACHE: OnceLock<DriveTimeoutProfile> = OnceLock::new();
#[cfg(not(test))]
static DRIVE_TIMEOUT_HEALTH_POLICY_CACHE: OnceLock<TimeoutHealthPolicy> = OnceLock::new();

const DISK_OPERATION_NAMES: &[&str] = &[
    "read_metadata",
    "disk_info",
    "make_volume",
    "make_volumes",
    "list_volumes",
    "stat_volume",
    "delete_volume",
    "walk_dir",
    "delete_version",
    "delete_versions",
    "delete_paths",
    "acquire_snapshot_lease",
    "release_snapshot_lease",
    "renew_snapshot_lease",
    "delete_data_dir",
    "write_metadata",
    "update_metadata",
    "read_version",
    "read_xl",
    "rename_data",
    "list_dir",
    "read_file",
    "read_file_stream",
    "read_file_mmap_copy",
    "read_file_mmap_copy_with_metrics",
    "append_file",
    "create_file",
    "rename_file",
    "rename_part",
    "prepare_part_transaction",
    "settle_part_transaction",
    "delete",
    "verify_file",
    "check_parts",
    "read_parts",
    "read_multiple",
    "write_all",
    "write_format_control",
    "compare_and_update_file",
    "read_all",
];

static DISK_OPERATION_INDEX: LazyLock<HashMap<&'static str, usize>> = LazyLock::new(|| {
    DISK_OPERATION_NAMES
        .iter()
        .copied()
        .enumerate()
        .map(|(index, name)| (name, index))
        .collect()
});

lazy_static::lazy_static! {
    static ref TEST_DATA: Bytes = Bytes::from(vec![42u8; 2048]);
    static ref TEST_BUCKET: String = ".rustfs.sys/tmp".to_string();
}

pub fn get_max_timeout_duration() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION,
        rustfs_config::DEFAULT_DRIVE_MAX_TIMEOUT_DURATION_SECS,
    ))
}

fn resolve_drive_timeout_profile_from_env() -> DriveTimeoutProfile {
    let raw = rustfs_utils::get_env_str(rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE, rustfs_config::DEFAULT_DRIVE_TIMEOUT_PROFILE);
    if let Some(profile) = DriveTimeoutProfile::parse(&raw) {
        return profile;
    }
    warn!(
        event = EVENT_DISK_TIMEOUT_POLICY_FALLBACK,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_DISK,
        env = rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE,
        value = %raw,
        default = rustfs_config::DEFAULT_DRIVE_TIMEOUT_PROFILE,
        reason = "invalid_timeout_profile",
        "Disk timeout policy fell back to default"
    );
    DriveTimeoutProfile::parse(rustfs_config::DEFAULT_DRIVE_TIMEOUT_PROFILE).unwrap_or(DriveTimeoutProfile::Default)
}

#[cfg(test)]
tokio::task_local! {
    /// Artificial `disk_info` latency for tests that pin how the admin storage
    /// walk composes per-drive probe time.
    pub(crate) static DISK_INFO_PROBE_DELAY_FOR_TEST: Duration;
}

#[cfg(test)]
#[derive(Debug)]
struct DiskIdProbeCompletionPause {
    arrived: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
    finished: tokio::sync::oneshot::Sender<()>,
}

fn get_drive_timeout_profile() -> DriveTimeoutProfile {
    #[cfg(test)]
    {
        resolve_drive_timeout_profile_from_env()
    }
    #[cfg(not(test))]
    {
        *DRIVE_TIMEOUT_PROFILE_CACHE.get_or_init(resolve_drive_timeout_profile_from_env)
    }
}

fn get_drive_timeout_duration(env_key: &str, default_secs: u64, high_latency_secs: Option<u64>) -> Duration {
    let fallback_default = match (get_drive_timeout_profile(), high_latency_secs) {
        (DriveTimeoutProfile::HighLatency, Some(secs)) => secs,
        _ => default_secs,
    };
    Duration::from_secs(
        rustfs_utils::get_env_opt_u64_with_aliases(env_key, &[rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION])
            .unwrap_or(fallback_default),
    )
}

pub fn get_drive_metadata_timeout() -> Duration {
    get_drive_timeout_duration(
        rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS,
        rustfs_config::DEFAULT_DRIVE_METADATA_TIMEOUT_SECS,
        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS),
    )
}

pub fn get_drive_disk_info_timeout() -> Duration {
    get_drive_timeout_duration(
        rustfs_config::ENV_DRIVE_DISK_INFO_TIMEOUT_SECS,
        rustfs_config::DEFAULT_DRIVE_DISK_INFO_TIMEOUT_SECS,
        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS),
    )
}

pub fn get_drive_list_dir_timeout() -> Duration {
    get_drive_timeout_duration(
        rustfs_config::ENV_DRIVE_LIST_DIR_TIMEOUT_SECS,
        rustfs_config::DEFAULT_DRIVE_LIST_DIR_TIMEOUT_SECS,
        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS),
    )
}

pub(crate) trait DiskStoreRenameDataExt {
    async fn rename_data_borrowed(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp>;

    async fn rename_data_borrowed_with_guard(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
        external_guard: Option<Arc<dyn Send + Sync>>,
    ) -> Result<RenameDataResp> {
        let _ = external_guard;
        self.rename_data_borrowed(src_volume, src_path, fi, dst_volume, dst_path)
            .await
    }
}

/// Run a mutation in an owned task when a caller supplied publication guard.
/// RPC cancellation drops only the waiter; the mutation owner keeps the guard
/// until its operation has returned, including any detached blocking syscall.
pub(crate) async fn run_owned_mutation<T, F, Fut>(external_guard: Option<Arc<dyn Send + Sync>>, operation: F) -> Result<T>
where
    T: Send + 'static,
    F: FnOnce() -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<T>> + Send + 'static,
{
    if external_guard.is_none() {
        return operation().await;
    }
    tokio::spawn(with_optional_resource_unit(
        current_resource_unit(),
        with_detached_disk_io_context(async move {
            let _external_guard = external_guard;
            operation().await
        }),
    ))
    .await
    .map_err(|_| Error::other("owned mutation task failed"))?
}

impl DiskStoreRenameDataExt for LocalDiskWrapper {
    async fn rename_data_borrowed(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        self.track_disk_health_mutation(
            "rename_data",
            DiskMetricMutation::Write,
            || async {
                self.disk
                    .rename_data_borrowed(src_volume, src_path, fi, dst_volume, dst_path)
                    .await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn rename_data_borrowed_with_guard(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
        external_guard: Option<Arc<dyn Send + Sync>>,
    ) -> Result<RenameDataResp> {
        self.rename_data_observed(src_volume, src_path, fi, dst_volume, dst_path, external_guard)
            .await
            .result
    }
}

impl LocalDiskWrapper {
    pub(crate) async fn read_all_control_metadata(&self, volume: &str, path: &str) -> Result<Bytes> {
        self.track_disk_health_with_op(
            "read_all",
            || async { self.disk.read_all(volume, path).await },
            get_drive_metadata_timeout(),
        )
        .await
    }

    pub(in crate::disk) async fn delete_version_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        self.track_disk_health_mutation(
            "delete_version",
            DiskMetricMutation::Delete,
            || {
                self.disk
                    .delete_version_with_namespace_owner(volume, path, fi, force_del_marker, opts, namespace_owner)
                    .boxed()
            },
            get_max_timeout_duration(),
        )
        .await
    }

    pub(in crate::disk) async fn delete_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        self.track_cleanup_mutation(
            "delete",
            DiskMetricMutation::Delete,
            || async { self.cleanup_delete(volume, path, opts, namespace_owner).boxed().await },
            get_max_timeout_duration(),
        )
        .await
    }

    pub(in crate::disk) async fn undo_write_with_namespace_owner(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        self.track_disk_health_mutation(
            "delete_version",
            DiskMetricMutation::Delete,
            || async {
                // Preserve the old DiskAPI future's boxing boundary.
                self.disk
                    .undo_write_with_namespace_owner(volume, path, fi, opts, namespace_owner)
                    .boxed()
                    .await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    pub(in crate::disk) async fn rename_data_observed(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
        external_guard: Option<Arc<dyn Send + Sync>>,
    ) -> super::RenameDataObservation {
        self.rename_data_observed_with_guards(
            src_volume,
            src_path,
            fi,
            dst_volume,
            dst_path,
            super::RenameDataGuards {
                external_guard,
                ..Default::default()
            },
        )
        .await
    }

    pub(in crate::disk) async fn rename_data_observed_with_guards(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: &FileInfo,
        dst_volume: &str,
        dst_path: &str,
        guards: super::RenameDataGuards,
    ) -> super::RenameDataObservation {
        let super::RenameDataGuards {
            external_guard,
            namespace_owner,
            ..
        } = guards;
        let Some(external_guard) = external_guard else {
            return self
                .track_rename_observation(
                    (src_volume, src_path),
                    fi.clone(),
                    (dst_volume, dst_path),
                    namespace_owner,
                    get_max_timeout_duration(),
                )
                .await;
        };

        let operation = self.clone();
        let src_volume = src_volume.to_owned();
        let src_path = src_path.to_owned();
        let fi = fi.clone();
        let dst_volume = dst_volume.to_owned();
        let dst_path = dst_path.to_owned();
        // The owned operation must keep the movement guard until physical I/O returns.
        let observed = run_owned_mutation(Some(external_guard), move || async move {
            Ok(operation
                .track_rename_observation((&src_volume, &src_path), fi, (&dst_volume, &dst_path), namespace_owner, Duration::ZERO)
                .await)
        })
        .await;
        observed.unwrap_or_else(|error| super::RenameDataObservation::unknown(Err(error)))
    }

    async fn track_rename_observation(
        &self,
        source: (&str, &str),
        fi: FileInfo,
        destination: (&str, &str),
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        timeout_duration: Duration,
    ) -> super::RenameDataObservation {
        let mut rejected_before_publication = false;
        let result = self
            .track_disk_health_mutation(
                "rename_data",
                DiskMetricMutation::Write,
                || async {
                    // Preserve the former DiskAPI future's single boxing boundary.
                    let observed = self
                        .disk
                        .rename_data_observed(source.0, source.1, fi, destination.0, destination.1, namespace_owner)
                        .boxed()
                        .await;
                    rejected_before_publication = observed.rejected_before_publication();
                    observed.result
                },
                timeout_duration,
            )
            .await;
        // Health tracking must observe the real disk error, not an Ok tuple.
        super::RenameDataObservation {
            result,
            rejected_before_publication,
        }
    }
}

pub fn get_drive_walkdir_timeout() -> Duration {
    get_drive_timeout_duration(
        rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS,
        rustfs_config::DEFAULT_DRIVE_WALKDIR_TIMEOUT_SECS,
        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS),
    )
}

/// Per-read stall budget for a directory walk: a walk read is failed only if
/// the drive stops answering for this long, not for a walk simply taking a
/// while (see `with_walk_stall_deadline` in `disk/local.rs`).
///
/// Wide-directory tuning (rustfs/backlog#1216): because a whole-directory
/// enumeration (`list_dir` with `count = -1`) is bounded by this budget as one
/// unit, a very wide flat prefix (millions of immediate children) can make a
/// single `readdir` exceed the default on a healthy disk and fail ListObjects.
/// Deployments with such directories should raise
/// `RUSTFS_DRIVE_WALKDIR_STALL_TIMEOUT_SECS`, or select the high-latency
/// drive-timeout profile (which raises this default automatically), to widen
/// the budget without a code change.
pub fn get_drive_walkdir_stall_timeout() -> Duration {
    get_drive_timeout_duration(
        rustfs_config::ENV_DRIVE_WALKDIR_STALL_TIMEOUT_SECS,
        rustfs_config::DEFAULT_DRIVE_WALKDIR_STALL_TIMEOUT_SECS,
        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS),
    )
}

pub fn get_drive_walkdir_peek_timeout() -> Duration {
    let stall_timeout = get_drive_walkdir_stall_timeout();
    let configured = get_drive_timeout_duration(
        rustfs_config::ENV_DRIVE_WALKDIR_PEEK_TIMEOUT_SECS,
        rustfs_config::DEFAULT_DRIVE_WALKDIR_PEEK_TIMEOUT_SECS,
        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS.saturating_mul(2)),
    );
    configured.max(stall_timeout)
}

pub fn get_object_disk_read_timeout() -> Duration {
    get_drive_timeout_duration(
        rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT,
        rustfs_config::DEFAULT_OBJECT_DISK_READ_TIMEOUT,
        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS),
    )
}

/// Per-shard erasure write stall budget: a shard write (or shutdown) that makes
/// no forward progress for this long is failed and its disk dropped before
/// commit. Re-armed on every shard write, so it bounds a stall rather than the
/// whole transfer. `0` disables the deadline (wait indefinitely).
pub fn get_object_disk_write_stall_timeout() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_OBJECT_DISK_WRITE_STALL_TIMEOUT,
        rustfs_config::DEFAULT_OBJECT_DISK_WRITE_STALL_TIMEOUT,
    ))
}

/// Optional absolute per-object erasure write cap (administrator slow-drip
/// backstop). `0` (default) disables the cap; the per-shard stall timeout is the
/// primary guarantee.
pub fn get_object_disk_write_absolute_cap() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_OBJECT_DISK_WRITE_ABSOLUTE_CAP,
        rustfs_config::DEFAULT_OBJECT_DISK_WRITE_ABSOLUTE_CAP,
    ))
}

pub fn get_drive_active_check_interval() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_DRIVE_ACTIVE_CHECK_INTERVAL_SECS,
        rustfs_config::DEFAULT_DRIVE_ACTIVE_CHECK_INTERVAL_SECS,
    ))
}

pub fn get_drive_active_check_timeout() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS,
        rustfs_config::DEFAULT_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS,
    ))
}

fn resolve_drive_timeout_health_policy_from_env() -> TimeoutHealthPolicy {
    let raw = rustfs_utils::get_env_str(
        rustfs_config::ENV_DRIVE_TIMEOUT_HEALTH_ACTION,
        rustfs_config::DEFAULT_DRIVE_TIMEOUT_HEALTH_ACTION,
    );
    if let Some(policy) = TimeoutHealthPolicy::parse(&raw) {
        return policy;
    }
    warn!(
        event = EVENT_DISK_TIMEOUT_POLICY_FALLBACK,
        component = LOG_COMPONENT_ECSTORE,
        subsystem = LOG_SUBSYSTEM_DISK,
        env = rustfs_config::ENV_DRIVE_TIMEOUT_HEALTH_ACTION,
        value = %raw,
        default = rustfs_config::DEFAULT_DRIVE_TIMEOUT_HEALTH_ACTION,
        reason = "invalid_health_action_policy",
        "Disk timeout policy fell back to default"
    );
    TimeoutHealthPolicy::parse(rustfs_config::DEFAULT_DRIVE_TIMEOUT_HEALTH_ACTION).unwrap_or(TimeoutHealthPolicy::MarkFailure)
}

fn get_drive_timeout_health_policy() -> TimeoutHealthPolicy {
    #[cfg(test)]
    {
        resolve_drive_timeout_health_policy_from_env()
    }
    #[cfg(not(test))]
    {
        *DRIVE_TIMEOUT_HEALTH_POLICY_CACHE.get_or_init(resolve_drive_timeout_health_policy_from_env)
    }
}

/// DiskHealthTracker tracks the health status of a disk.
/// Similar to Go's diskHealthTracker.
#[derive(Debug)]
pub struct DiskHealthTracker {
    /// Atomic timestamp of last successful operation
    pub last_success: AtomicI64,
    /// Monotonic count of operations that completed successfully on this handle
    completed_ops: AtomicU64,
    /// Atomic timestamp of last operation start
    pub last_started: AtomicI64,
    /// Atomic disk status (OK or Faulty)
    pub status: AtomicU32,
    /// Atomic number of waiting operations
    pub waiting: AtomicU32,
    /// Runtime drive health state
    pub runtime_state: AtomicU32,
    /// Consecutive failures while transitioning away from online
    pub consecutive_failures: AtomicU32,
    /// Consecutive successes while returning online
    pub consecutive_successes: AtomicU32,
    /// When the drive first left the online state
    pub offline_since_unix_secs: AtomicI64,
    /// Last runtime state transition timestamp
    pub last_transition_unix_secs: AtomicI64,
    /// Last successfully probed total space in bytes
    pub last_capacity_total: AtomicU64,
    /// Last successfully probed used space in bytes
    pub last_capacity_used: AtomicU64,
    /// Last successfully probed free space in bytes
    pub last_capacity_free: AtomicU64,
    /// Last successful capacity probe timestamp
    pub last_capacity_probe_unix_secs: AtomicI64,
    /// Authoritative atomically published runtime/status pair.
    state_snapshot: AtomicU64,
    /// Monotonic counter incremented on every non-Online -> Online transition.
    online_recovery_epoch: AtomicU64,
    /// Number of active local `monitor_disk_status` tasks managing recovery hysteresis.
    recovery_monitors_active: AtomicU32,
    transition_lock: std::sync::Mutex<()>,
    /// Cancellation token cancelled whenever this disk enters `DISK_HEALTH_FAULTY`,
    /// replaced with a fresh token once the drive recovers. Allows streaming writers
    /// to wake immediately when a single disk faults (including `Nx1` topologies).
    faulty_token: std::sync::Mutex<tokio_util::sync::CancellationToken>,
    /// Last authenticated peer boot epoch observed while this drive was Online.
    last_online_boot_epoch: std::sync::Mutex<Option<Uuid>>,
    #[cfg(test)]
    test_forced_offline: AtomicBool,
}

#[derive(Debug)]
pub(crate) struct LocalRecoveryMonitorGuard {
    health: Arc<DiskHealthTracker>,
}

impl LocalRecoveryMonitorGuard {
    fn enter(health: Arc<DiskHealthTracker>) -> Self {
        health.recovery_monitors_active.fetch_add(1, Ordering::AcqRel);
        Self { health }
    }
}

impl Drop for LocalRecoveryMonitorGuard {
    fn drop(&mut self) {
        self.health.recovery_monitors_active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LocalDiskRecoveryProbeOutcome {
    RecoveredOnline,
    ProgressedReturning,
    DegradedSlow,
    StillFaulty,
    YieldToReconnect,
}

fn apply_local_disk_recovery_probe_outcome(
    health: &DiskHealthTracker,
    endpoint: &Endpoint,
    probe_result: Result<()>,
    probe_elapsed: Duration,
    max_probe_latency: Duration,
) -> LocalDiskRecoveryProbeOutcome {
    match probe_result {
        Ok(()) if probe_elapsed > max_probe_latency => {
            health.mark_failure(endpoint, "recovery_probe_slow");
            warn!(
                event = EVENT_DISK_RECOVERY_PROBE_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK,
                endpoint = %endpoint,
                state = "still_degraded",
                probe_elapsed_ms = u64::try_from(probe_elapsed.as_millis()).unwrap_or(u64::MAX),
                max_probe_latency_ms = u64::try_from(max_probe_latency.as_millis()).unwrap_or(u64::MAX),
                "Disk recovery probe exceeded latency ceiling; keeping disk quarantined"
            );
            LocalDiskRecoveryProbeOutcome::DegradedSlow
        }
        Ok(()) => {
            let state_before = health.runtime_state();
            let is_online = health.mark_recovery_success(endpoint, "recovery_probe_success");
            info!(
                event = EVENT_DISK_RECOVERY_PROBE_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK,
                endpoint = %endpoint,
                state = "probe_succeeded",
                previous_state = ?state_before,
                probe_elapsed_ms = u64::try_from(probe_elapsed.as_millis()).unwrap_or(u64::MAX),
                "Disk recovery probe state changed"
            );
            if is_online {
                info!(
                    event = EVENT_DISK_RECOVERY_PROBE_STATE,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK,
                    endpoint = %endpoint,
                    state = "online",
                    "Disk recovery probe restored disk online"
                );
                LocalDiskRecoveryProbeOutcome::RecoveredOnline
            } else {
                LocalDiskRecoveryProbeOutcome::ProgressedReturning
            }
        }
        Err(e) => {
            health.mark_failure(endpoint, "recovery_probe_failed");
            let yield_to_reconnect = matches!(
                e,
                DiskError::DiskNotFound | DiskError::UnformattedDisk | DiskError::VolumeNotFound | DiskError::CorruptedFormat
            );
            warn!(
                event = EVENT_DISK_RECOVERY_PROBE_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK,
                endpoint = %endpoint,
                state = if yield_to_reconnect { "yield_to_reconnect" } else { "still_faulty" },
                error = ?e,
                "Disk recovery probe detected disk still faulty"
            );
            if yield_to_reconnect {
                LocalDiskRecoveryProbeOutcome::YieldToReconnect
            } else {
                LocalDiskRecoveryProbeOutcome::StillFaulty
            }
        }
    }
}

fn pack_health_state(runtime_state: RuntimeDriveHealthState, status: u32) -> u64 {
    (u64::from(runtime_state as u32) << 32) | u64::from(status)
}

fn unpack_health_state(snapshot: u64) -> (RuntimeDriveHealthState, u32) {
    (RuntimeDriveHealthState::from_u32((snapshot >> 32) as u32), snapshot as u32)
}

/// One upload-scoped observer; it is never part of production disk state.
#[cfg(test)]
#[derive(Debug)]
pub(crate) struct ScopedMultipartCleanupCompletions {
    path: String,
    delete_paths_returns: AtomicU64,
    delete_returns: AtomicU64,
}

#[cfg(test)]
impl ScopedMultipartCleanupCompletions {
    fn observes(&self, operation: &str, volume: &str, path: &str) -> bool {
        volume == super::RUSTFS_META_MULTIPART_BUCKET
            && match operation {
                "delete" => path == self.path,
                "delete_paths" => path
                    .strip_prefix(self.path.as_str())
                    .is_some_and(|suffix| suffix.starts_with('/') && suffix.len() > 1),
                _ => false,
            }
    }

    pub(crate) fn completed(&self, operation: &str) -> u64 {
        match operation {
            "delete_paths" => self.delete_paths_returns.load(Ordering::Acquire),
            "delete" => self.delete_returns.load(Ordering::Acquire),
            _ => 0,
        }
    }
}

#[derive(Debug)]
pub(crate) struct DiskHealthMetricEpoch {
    /// Preallocated per-operation metrics for built-in disk operation names.
    operation_metrics: Box<[DiskOperationMetricEntry]>,
    /// Fallback for tests or future extension operations outside DISK_OPERATION_NAMES.
    fallback_operation_metrics: StdRwLock<HashMap<&'static str, Arc<DiskOperationMetrics>>>,
    #[cfg(test)]
    multipart_cleanup_observer: std::sync::Mutex<Option<std::sync::Weak<ScopedMultipartCleanupCompletions>>>,
    #[cfg(test)]
    operation_timeout_override: std::sync::Mutex<Option<Duration>>,
    /// Caller API operations currently executing through the disk health wrapper.
    api_waiting: AtomicU32,
    /// Operations rejected because the disk was unavailable for the caller.
    total_errors_availability: AtomicU64,
    /// Operations that timed out in the disk health wrapper.
    total_errors_timeout: AtomicU64,
    /// Completed disk write mutations.
    total_writes: AtomicU64,
    /// Completed disk delete mutations.
    total_deletes: AtomicU64,
}

impl Default for DiskHealthMetricEpoch {
    fn default() -> Self {
        Self {
            operation_metrics: DISK_OPERATION_NAMES
                .iter()
                .copied()
                .map(|name| DiskOperationMetricEntry {
                    name,
                    metrics: DiskOperationMetrics::default(),
                })
                .collect::<Vec<_>>()
                .into_boxed_slice(),
            fallback_operation_metrics: StdRwLock::new(HashMap::new()),
            #[cfg(test)]
            multipart_cleanup_observer: std::sync::Mutex::new(None),
            #[cfg(test)]
            operation_timeout_override: std::sync::Mutex::new(None),
            api_waiting: AtomicU32::new(0),
            total_errors_availability: AtomicU64::new(0),
            total_errors_timeout: AtomicU64::new(0),
            total_writes: AtomicU64::new(0),
            total_deletes: AtomicU64::new(0),
        }
    }
}

impl DiskHealthMetricEpoch {
    fn fallback_operation_metrics_read(
        &self,
    ) -> std::sync::RwLockReadGuard<'_, HashMap<&'static str, Arc<DiskOperationMetrics>>> {
        self.fallback_operation_metrics
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn fallback_operation_metrics_write(
        &self,
    ) -> std::sync::RwLockWriteGuard<'_, HashMap<&'static str, Arc<DiskOperationMetrics>>> {
        self.fallback_operation_metrics
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn predefined_operation_metric(&self, op: &'static str) -> Option<&DiskOperationMetrics> {
        DISK_OPERATION_INDEX
            .get(op)
            .and_then(|index| self.operation_metrics.get(*index))
            .map(|entry| &entry.metrics)
    }

    fn fallback_operation_metric(&self, op: &'static str) -> Arc<DiskOperationMetrics> {
        if let Some(metrics) = self.fallback_operation_metrics_read().get(op).cloned() {
            return metrics;
        }

        let mut operation_metrics = self.fallback_operation_metrics_write();
        operation_metrics.entry(op).or_default().clone()
    }

    fn record_operation_call(&self, op: &'static str) {
        if let Some(metrics) = self.predefined_operation_metric(op) {
            metrics.record_call_atomic();
        } else {
            self.fallback_operation_metric(op).record_call_atomic();
        }
    }

    fn record_operation_latency(&self, op: &'static str, elapsed: Duration) {
        let now_sec = current_unix_secs();
        if let Some(metrics) = self.predefined_operation_metric(op) {
            metrics.record_latency_atomic(now_sec, elapsed);
        } else {
            self.fallback_operation_metric(op).record_latency_atomic(now_sec, elapsed);
        }
    }

    #[cfg(test)]
    fn observe_multipart_cleanup(&self, path: &str) -> Arc<ScopedMultipartCleanupCompletions> {
        assert!(!path.is_empty() && !path.ends_with('/'), "observe one exact canonical upload root");
        let scope = Arc::new(ScopedMultipartCleanupCompletions {
            path: path.to_owned(),
            delete_paths_returns: AtomicU64::new(0),
            delete_returns: AtomicU64::new(0),
        });
        let mut observer = self.multipart_cleanup_observer.lock().expect("test cleanup observer lock");
        assert!(
            observer.as_ref().and_then(std::sync::Weak::upgrade).is_none(),
            "one observer per physical wrapper"
        );
        *observer = Some(Arc::downgrade(&scope));
        scope
    }

    #[cfg(test)]
    fn matching_multipart_cleanup<'a>(
        &self,
        operation: &str,
        volume: &str,
        paths: impl IntoIterator<Item = &'a str>,
    ) -> Option<Arc<ScopedMultipartCleanupCompletions>> {
        let scope = self
            .multipart_cleanup_observer
            .lock()
            .expect("test cleanup observer lock")
            .as_ref()
            .and_then(std::sync::Weak::upgrade)?;
        let mut nonempty = false;
        for path in paths {
            if !scope.observes(operation, volume, path) {
                return None;
            }
            nonempty = true;
        }
        nonempty.then_some(scope)
    }

    fn record_availability_error(&self) {
        self.total_errors_availability.fetch_add(1, Ordering::Relaxed);
    }

    fn record_timeout_error(&self) {
        self.total_errors_timeout.fetch_add(1, Ordering::Relaxed);
    }

    fn record_mutation_success(&self, mutation: DiskMetricMutation) {
        match mutation {
            DiskMetricMutation::None => {}
            DiskMetricMutation::Write => {
                self.total_writes.fetch_add(1, Ordering::Relaxed);
            }
            DiskMetricMutation::Delete => {
                self.total_deletes.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    fn waiting_guard(&self) -> DiskMetricWaitingGuard<'_> {
        self.api_waiting.fetch_add(1, Ordering::Relaxed);
        DiskMetricWaitingGuard { metrics: self }
    }

    fn waiting_count(&self) -> u32 {
        self.api_waiting.load(Ordering::Relaxed)
    }

    fn metrics_snapshot(&self) -> DiskMetrics {
        let now_sec = current_unix_secs();
        let fallback_operation_metrics = self.fallback_operation_metrics_read();
        let mut last_minute = HashMap::with_capacity(self.operation_metrics.len() + fallback_operation_metrics.len());
        let mut api_calls = HashMap::with_capacity(self.operation_metrics.len() + fallback_operation_metrics.len());
        for entry in self.operation_metrics.iter() {
            Self::insert_operation_snapshot(entry.name, &entry.metrics, now_sec, &mut last_minute, &mut api_calls);
        }
        for (op, action) in fallback_operation_metrics.iter() {
            Self::insert_operation_snapshot(op, action, now_sec, &mut last_minute, &mut api_calls);
        }

        DiskMetrics {
            last_minute,
            api_calls,
            total_waiting: self.waiting_count(),
            total_errors_availability: self.total_errors_availability.load(Ordering::Relaxed),
            total_errors_timeout: self.total_errors_timeout.load(Ordering::Relaxed),
            total_writes: self.total_writes.load(Ordering::Relaxed),
            total_deletes: self.total_deletes.load(Ordering::Relaxed),
        }
    }

    fn insert_operation_snapshot(
        op: &str,
        action: &DiskOperationMetrics,
        now_sec: u64,
        last_minute: &mut HashMap<String, TimedAction>,
        api_calls: &mut HashMap<String, u64>,
    ) {
        let lifetime_calls = action.lifetime_calls.load(Ordering::Relaxed);
        if lifetime_calls > 0 {
            last_minute.insert(op.to_string(), action.last_minute_snapshot(now_sec));
            api_calls.insert(op.to_string(), lifetime_calls);
        }
    }
}

struct DiskMetricWaitingGuard<'a> {
    metrics: &'a DiskHealthMetricEpoch,
}

impl Drop for DiskMetricWaitingGuard<'_> {
    fn drop(&mut self) {
        self.metrics.api_waiting.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ReconnectDiskHealthState {
    pub(crate) health: Arc<DiskHealthTracker>,
    pub(crate) metrics: Arc<DiskHealthMetricEpoch>,
    pub(crate) io_admission: Arc<DiskIoAdmission>,
}

#[derive(Debug)]
struct DiskOperationMetricEntry {
    name: &'static str,
    metrics: DiskOperationMetrics,
}

#[derive(Debug)]
struct TimedActionSlot {
    version: AtomicU64,
    unix_sec: AtomicU64,
    count: AtomicU64,
    acc_time: AtomicU64,
}

impl Default for TimedActionSlot {
    fn default() -> Self {
        Self {
            version: AtomicU64::new(0),
            unix_sec: AtomicU64::new(0),
            count: AtomicU64::new(0),
            acc_time: AtomicU64::new(0),
        }
    }
}

#[derive(Debug)]
struct DiskOperationMetrics {
    lifetime_calls: AtomicU64,
    last_minute: Box<[TimedActionSlot]>,
}

impl Default for DiskOperationMetrics {
    fn default() -> Self {
        Self {
            lifetime_calls: AtomicU64::new(0),
            last_minute: std::iter::repeat_with(TimedActionSlot::default)
                .take(60)
                .collect::<Vec<_>>()
                .into_boxed_slice(),
        }
    }
}

impl DiskOperationMetrics {
    #[allow(
        dead_code,
        reason = "internal metrics recorder reached only from record() below (backlog#1823)"
    )]
    fn record_call(&mut self) {
        self.lifetime_calls.fetch_add(1, Ordering::Relaxed);
    }

    #[allow(
        dead_code,
        reason = "internal metrics recorder reached only from record() below (backlog#1823)"
    )]
    fn record_latency(&mut self, now_sec: u64, elapsed: Duration) {
        self.record_latency_atomic(now_sec, elapsed);
    }

    #[allow(dead_code, reason = "combined call-count and latency update (backlog#1823)")]
    fn record(&mut self, now_sec: u64, elapsed: Duration) {
        self.record_call();
        self.record_latency(now_sec, elapsed);
    }

    fn record_call_atomic(&self) {
        self.lifetime_calls.fetch_add(1, Ordering::Relaxed);
    }

    fn record_latency_atomic(&self, now_sec: u64, elapsed: Duration) {
        let elapsed_nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let slot = &self.last_minute[(now_sec % 60) as usize];
        loop {
            // The successful CAS below is AcqRel, so it is the publication
            // fence for the writer that owns this slot. The initial parity
            // check does not need to acquire the slot payload.
            let version = slot.version.load(Ordering::Relaxed);
            if !version.is_multiple_of(2) {
                std::hint::spin_loop();
                continue;
            }
            if slot
                .version
                .compare_exchange(version, version.wrapping_add(1), Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                if slot.unix_sec.load(Ordering::Relaxed) != now_sec {
                    slot.count.store(0, Ordering::Relaxed);
                    slot.acc_time.store(0, Ordering::Relaxed);
                    slot.unix_sec.store(now_sec, Ordering::Release);
                }
                slot.count.fetch_add(1, Ordering::Relaxed);
                slot.acc_time.fetch_add(elapsed_nanos, Ordering::Relaxed);
                slot.version.store(version.wrapping_add(2), Ordering::Release);
                break;
            }
        }
    }

    fn last_minute_snapshot(&self, now_sec: u64) -> TimedAction {
        let mut snapshot = TimedAction::default();
        for slot in &self.last_minute {
            let Some((slot_sec, count, acc_time)) = slot.snapshot() else {
                continue;
            };
            if slot_sec <= now_sec && now_sec.saturating_sub(slot_sec) < 60 {
                snapshot.count = snapshot.count.saturating_add(count);
                snapshot.acc_time = snapshot.acc_time.saturating_add(acc_time);
            }
        }
        snapshot
    }
}

impl TimedActionSlot {
    fn snapshot(&self) -> Option<(u64, u64, u64)> {
        let version = self.version.load(Ordering::Acquire);
        if !version.is_multiple_of(2) {
            return None;
        }

        // The first Acquire load publishes the payload written before the
        // matching Release store. Relaxed payload loads are sufficient while
        // the final Acquire version load validates that no writer intervened.
        let slot_sec = self.unix_sec.load(Ordering::Relaxed);
        let count = self.count.load(Ordering::Relaxed);
        let acc_time = self.acc_time.load(Ordering::Relaxed);
        (self.version.load(Ordering::Acquire) == version).then_some((slot_sec, count, acc_time))
    }
}

/// Returns `true` when a `DiskError` is a definitive domain reply proving that the target
/// drive itself executed the operation (missing object/version/volume, path validation, or
/// conditional/version constraint), rather than a timeout, transport failure, or drive fault.
pub(crate) fn is_drive_domain_error_progress(err: &DiskError) -> bool {
    matches!(
        err,
        DiskError::FileNotFound
            | DiskError::FileVersionNotFound
            | DiskError::PathNotFound
            | DiskError::VolumeNotFound
            | DiskError::VolumeExists
            | DiskError::VolumeNotEmpty
            | DiskError::IsNotRegular
            | DiskError::FileNameTooLong
            | DiskError::InvalidPath
            | DiskError::MethodNotAllowed
            | DiskError::ConditionalDeleteConflict
            | DiskError::MaxVersionsExceeded
            | DiskError::NoHealRequired
    )
}

pub(crate) struct DiskHealthWaitingGuard<'a> {
    health: &'a DiskHealthTracker,
}

impl Drop for DiskHealthWaitingGuard<'_> {
    fn drop(&mut self) {
        self.health.decrement_waiting();
    }
}

impl DiskHealthTracker {
    /// Create a new disk health tracker
    pub fn new() -> Self {
        let now = current_unix_time();
        let now_nanos = unix_nanos(now);

        Self {
            last_success: AtomicI64::new(now_nanos),
            completed_ops: AtomicU64::new(0),
            last_started: AtomicI64::new(now_nanos),
            status: AtomicU32::new(DISK_HEALTH_OK),
            waiting: AtomicU32::new(0),
            runtime_state: AtomicU32::new(RuntimeDriveHealthState::Online as u32),
            consecutive_failures: AtomicU32::new(0),
            consecutive_successes: AtomicU32::new(0),
            offline_since_unix_secs: AtomicI64::new(0),
            last_transition_unix_secs: AtomicI64::new(unix_secs_i64(now)),
            last_capacity_total: AtomicU64::new(0),
            last_capacity_used: AtomicU64::new(0),
            last_capacity_free: AtomicU64::new(0),
            last_capacity_probe_unix_secs: AtomicI64::new(0),
            state_snapshot: AtomicU64::new(pack_health_state(RuntimeDriveHealthState::Online, DISK_HEALTH_OK)),
            online_recovery_epoch: AtomicU64::new(0),
            recovery_monitors_active: AtomicU32::new(0),
            transition_lock: std::sync::Mutex::new(()),
            faulty_token: std::sync::Mutex::new(tokio_util::sync::CancellationToken::new()),
            last_online_boot_epoch: std::sync::Mutex::new(None),
            #[cfg(test)]
            test_forced_offline: AtomicBool::new(false),
        }
    }

    pub(crate) fn record_online_boot_epoch(&self, boot_epoch: Option<Uuid>) {
        let Some(epoch) = boot_epoch else {
            return;
        };
        if self.runtime_state() != RuntimeDriveHealthState::Online {
            return;
        }
        *self
            .last_online_boot_epoch
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(epoch);
    }

    pub(crate) fn last_online_boot_epoch(&self) -> Option<Uuid> {
        *self
            .last_online_boot_epoch
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Log a successful operation
    pub fn log_success(&self) {
        self.last_success.store(current_unix_nanos(), Ordering::Relaxed);
        self.completed_ops.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn time_since_success(&self) -> Duration {
        elapsed_since(self.last_success.load(Ordering::Relaxed), current_unix_nanos())
    }

    pub fn completed_ops(&self) -> u64 {
        self.completed_ops.load(Ordering::Relaxed)
    }

    pub fn record_capacity_probe(&self, total: u64, used: u64, free: u64) {
        self.last_capacity_total.store(total, Ordering::Release);
        self.last_capacity_used.store(used, Ordering::Release);
        self.last_capacity_free.store(free, Ordering::Release);
        self.last_capacity_probe_unix_secs
            .store(current_unix_secs() as i64, Ordering::Release);
    }

    pub(crate) fn metric_epoch_for_reconnect(&self) -> Self {
        let health = Self::new();
        health.record_online_boot_epoch(self.last_online_boot_epoch());
        // Explicit test faults stay attached to the drive across handle renewal.
        #[cfg(test)]
        if self.test_forced_offline.load(Ordering::Acquire) {
            health.force_offline_for_test();
        }
        health
    }

    pub fn last_capacity_snapshot(&self) -> Option<(u64, u64, u64, u64)> {
        let ts = self.last_capacity_probe_unix_secs.load(Ordering::Acquire);
        if ts <= 0 {
            return None;
        }

        Some((
            self.last_capacity_total.load(Ordering::Acquire),
            self.last_capacity_used.load(Ordering::Acquire),
            self.last_capacity_free.load(Ordering::Acquire),
            ts as u64,
        ))
    }

    /// Check if disk is faulty
    pub fn is_faulty(&self) -> bool {
        unpack_health_state(self.state_snapshot.load(Ordering::Acquire)).1 == DISK_HEALTH_FAULTY
    }

    /// Returns a cancellation token cancelled as soon as this disk transitions into
    /// `DISK_HEALTH_FAULTY` (and already cancelled if currently faulty). A fresh
    /// uncancelled token is issued once the drive recovers.
    pub(crate) fn faulty_token(&self) -> tokio_util::sync::CancellationToken {
        self.faulty_token
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .clone()
    }

    pub(crate) fn is_recovery_monitor_active(&self) -> bool {
        self.recovery_monitors_active.load(Ordering::Acquire) > 0
    }

    fn publish_state(&self, runtime_state: RuntimeDriveHealthState, status: u32) {
        let prev_state = unpack_health_state(
            self.state_snapshot
                .swap(pack_health_state(runtime_state, status), Ordering::AcqRel),
        )
        .0;
        self.runtime_state.store(runtime_state as u32, Ordering::Release);
        self.status.store(status, Ordering::Release);
        {
            let mut token = self.faulty_token.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if status == DISK_HEALTH_FAULTY {
                token.cancel();
            } else if token.is_cancelled() {
                *token = tokio_util::sync::CancellationToken::new();
            }
        }
        if prev_state != RuntimeDriveHealthState::Online && runtime_state == RuntimeDriveHealthState::Online {
            self.online_recovery_epoch.fetch_add(1, Ordering::AcqRel);
            crate::runtime::directory_recovery::HINTS.signal();
        }
    }

    /// Set disk as faulty
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub fn set_faulty(&self) {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        self.publish_state(RuntimeDriveHealthState::Offline, DISK_HEALTH_FAULTY);
    }

    /// Set disk as OK
    pub fn set_ok(&self) {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        self.publish_state(RuntimeDriveHealthState::Online, DISK_HEALTH_OK);
    }

    #[cfg(test)]
    pub fn force_runtime_state_for_test(&self, state: RuntimeDriveHealthState) {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let status = if state == RuntimeDriveHealthState::Offline {
            DISK_HEALTH_FAULTY
        } else {
            DISK_HEALTH_OK
        };
        self.publish_state(state, status);
    }

    #[cfg(test)]
    pub fn force_offline_for_test(&self) {
        self.test_forced_offline.store(true, Ordering::Release);
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        self.publish_state(RuntimeDriveHealthState::Offline, DISK_HEALTH_FAULTY);
    }

    pub fn swap_ok_to_faulty(&self) -> bool {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let (_, status) = unpack_health_state(self.state_snapshot.load(Ordering::Acquire));
        if status != DISK_HEALTH_OK {
            return false;
        }
        self.publish_state(RuntimeDriveHealthState::Offline, DISK_HEALTH_FAULTY);
        true
    }

    pub fn runtime_state(&self) -> RuntimeDriveHealthState {
        unpack_health_state(self.state_snapshot.load(Ordering::Acquire)).0
    }

    pub fn online_recovery_epoch(&self) -> u64 {
        self.online_recovery_epoch.load(Ordering::Acquire)
    }

    pub fn offline_duration(&self) -> Option<Duration> {
        self.offline_duration_at(current_unix_secs())
    }

    fn offline_duration_at(&self, now: u64) -> Option<Duration> {
        let offline_since = self.offline_since_unix_secs.load(Ordering::Acquire);
        if offline_since <= 0 {
            return None;
        }
        Some(Duration::from_secs(now.saturating_sub(offline_since as u64)))
    }

    fn mark_failure_transition_locked(
        &self,
        endpoint: &Endpoint,
        reason: &'static str,
    ) -> (RuntimeDriveHealthState, RuntimeDriveHealthState) {
        let current = self.runtime_state();
        let now = current_unix_secs();
        let next = match current {
            RuntimeDriveHealthState::Online => {
                self.consecutive_failures.store(1, Ordering::Release);
                self.consecutive_successes.store(0, Ordering::Release);
                self.offline_since_unix_secs
                    .compare_exchange(0, now as i64, Ordering::AcqRel, Ordering::Relaxed)
                    .ok();
                RuntimeDriveHealthState::Suspect
            }
            RuntimeDriveHealthState::Suspect => {
                let failures = self.consecutive_failures.fetch_add(1, Ordering::AcqRel) + 1;
                if failures >= get_drive_suspect_failure_threshold() {
                    RuntimeDriveHealthState::Offline
                } else {
                    RuntimeDriveHealthState::Suspect
                }
            }
            RuntimeDriveHealthState::Returning => {
                self.consecutive_failures.store(0, Ordering::Release);
                self.consecutive_successes.store(0, Ordering::Release);
                RuntimeDriveHealthState::Offline
            }
            RuntimeDriveHealthState::Offline => RuntimeDriveHealthState::Offline,
        };

        self.transition_state(endpoint, current, next, reason);
        (current, next)
    }

    pub fn mark_failure(&self, endpoint: &Endpoint, reason: &'static str) -> bool {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let (current, next) = self.mark_failure_transition_locked(endpoint, reason);
        next == RuntimeDriveHealthState::Offline && current != RuntimeDriveHealthState::Offline
    }

    pub(crate) fn mark_failure_transition_unless_progressed(
        &self,
        endpoint: &Endpoint,
        reason: &'static str,
        completed_before: u64,
    ) -> Option<(RuntimeDriveHealthState, RuntimeDriveHealthState)> {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.completed_ops() != completed_before {
            return None;
        }
        Some(self.mark_failure_transition_locked(endpoint, reason))
    }

    /// Record a foreground timeout failure only when no sibling operation on this drive
    /// succeeded while the timed-out operation was in flight. Under heavy queue contention,
    /// tail-latency timeouts occur while the drive is actively completing other operations;
    /// marking such a drive `Suspect`/`Offline` cascades into synthetic write-quorum 503s.
    pub fn mark_failure_unless_progressed(
        &self,
        endpoint: &Endpoint,
        reason: &'static str,
        completed_before: u64,
    ) -> Option<bool> {
        self.mark_failure_transition_unless_progressed(endpoint, reason, completed_before)
            .map(|(current, next)| next == RuntimeDriveHealthState::Offline && current != RuntimeDriveHealthState::Offline)
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub fn mark_offline(&self, endpoint: &Endpoint, reason: &'static str) -> bool {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.runtime_state();
        if current == RuntimeDriveHealthState::Offline {
            return false;
        }

        self.consecutive_successes.store(0, Ordering::Release);
        self.transition_state(endpoint, current, RuntimeDriveHealthState::Offline, reason);
        true
    }

    /// Clear faulty/offline state so a store-init format load retry can issue RPC again.
    ///
    /// Remote disks are marked faulty on timeout/network errors; the init loop retries with the
    /// same [`DiskStore`] handles, which would otherwise fail immediately at `is_faulty()`.
    pub fn reset_for_store_init_retry(&self, endpoint: &Endpoint) {
        #[cfg(test)]
        self.test_forced_offline.store(false, Ordering::Release);
        self.reset_for_store_init_retry_at(endpoint, current_unix_time());
    }

    fn reset_for_store_init_retry_at(&self, endpoint: &Endpoint, now: Duration) {
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let now_nanos = unix_nanos(now);
        let now_secs = unix_secs_i64(now);
        self.publish_state(RuntimeDriveHealthState::Online, DISK_HEALTH_OK);
        self.consecutive_failures.store(0, Ordering::Release);
        self.consecutive_successes.store(0, Ordering::Release);
        self.offline_since_unix_secs.store(0, Ordering::Release);
        self.waiting.store(0, Ordering::Release);
        self.last_success.store(now_nanos, Ordering::Relaxed);
        self.last_started.store(now_nanos, Ordering::Relaxed);
        self.last_transition_unix_secs.store(now_secs, Ordering::Release);
        record_drive_runtime_state(endpoint, RuntimeDriveHealthState::Online);
    }

    fn mark_recovery_success_locked(&self, endpoint: &Endpoint, reason: &'static str, current: RuntimeDriveHealthState) -> bool {
        let next = match current {
            RuntimeDriveHealthState::Online => RuntimeDriveHealthState::Online,
            RuntimeDriveHealthState::Suspect => RuntimeDriveHealthState::Online,
            RuntimeDriveHealthState::Offline => {
                self.consecutive_successes.store(1, Ordering::Release);
                RuntimeDriveHealthState::Returning
            }
            RuntimeDriveHealthState::Returning => {
                let successes = self.consecutive_successes.fetch_add(1, Ordering::AcqRel) + 1;
                if successes >= get_drive_returning_success_threshold() {
                    RuntimeDriveHealthState::Online
                } else {
                    RuntimeDriveHealthState::Returning
                }
            }
        };

        let became_online = next == RuntimeDriveHealthState::Online;
        if became_online {
            self.consecutive_failures.store(0, Ordering::Release);
            self.consecutive_successes.store(0, Ordering::Release);
        }
        self.transition_state(endpoint, current, next, reason);
        // Every successful post-outage recovery probe (including `Offline -> Returning`) proves
        // new drive progress so pre-recovery stragglers cannot knock `Returning` back to `Offline`.
        self.log_success();
        became_online
    }

    pub fn mark_recovery_success(&self, endpoint: &Endpoint, reason: &'static str) -> bool {
        #[cfg(test)]
        if self.test_forced_offline.load(Ordering::Acquire) {
            return false;
        }
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.runtime_state();
        self.mark_recovery_success_locked(endpoint, reason, current)
    }

    /// Promote an offline/returning/suspect drive directly to `Online` once an authenticated peer
    /// restart (`boot_epoch` change) or quorum-critical recovery probe succeeds, avoiding a multi-second
    /// `Returning` stall during rolling upgrades and rollbacks.
    pub fn mark_peer_restarted_online(&self, endpoint: &Endpoint, reason: &'static str) -> bool {
        #[cfg(test)]
        if self.test_forced_offline.load(Ordering::Acquire) {
            return false;
        }
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.runtime_state();
        self.consecutive_failures.store(0, Ordering::Release);
        self.consecutive_successes.store(0, Ordering::Release);
        self.transition_state(endpoint, current, RuntimeDriveHealthState::Online, reason);
        self.log_success();
        true
    }

    pub fn record_operation_success(&self, endpoint: &Endpoint, reason: &'static str) {
        #[cfg(test)]
        if self.test_forced_offline.load(Ordering::Acquire) {
            return;
        }
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let current = self.runtime_state();
        if current == RuntimeDriveHealthState::Online {
            self.log_success();
        } else {
            self.mark_recovery_success_locked(endpoint, reason, current);
        }
    }

    /// Advance drive progress for a definitive domain error (e.g. `FileNotFound`) without
    /// promoting a `Suspect`/`Returning` handle to `Online`.
    pub fn record_domain_progress(&self) {
        #[cfg(test)]
        if self.test_forced_offline.load(Ordering::Acquire) {
            return;
        }
        let _guard = self.transition_lock.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.runtime_state() == RuntimeDriveHealthState::Online {
            self.log_success();
        }
    }

    fn transition_state(
        &self,
        endpoint: &Endpoint,
        current: RuntimeDriveHealthState,
        next: RuntimeDriveHealthState,
        reason: &'static str,
    ) {
        if current == next {
            return;
        }

        let current_status = unpack_health_state(self.state_snapshot.load(Ordering::Acquire)).1;
        let status = match next {
            RuntimeDriveHealthState::Offline => DISK_HEALTH_FAULTY,
            RuntimeDriveHealthState::Returning => current_status,
            RuntimeDriveHealthState::Online | RuntimeDriveHealthState::Suspect => DISK_HEALTH_OK,
        };
        self.publish_state(next, status);
        self.last_transition_unix_secs
            .store(current_unix_secs() as i64, Ordering::Release);

        if matches!(
            next,
            RuntimeDriveHealthState::Suspect | RuntimeDriveHealthState::Offline | RuntimeDriveHealthState::Returning
        ) && self.offline_since_unix_secs.load(Ordering::Acquire) == 0
        {
            self.offline_since_unix_secs
                .store(current_unix_secs() as i64, Ordering::Release);
        }

        if next == RuntimeDriveHealthState::Online {
            if let Some(duration) = self.offline_duration() {
                record_drive_offline_duration(endpoint, duration);
                record_drive_recovery_class(classify_drive_recovery(duration));
            }
            self.offline_since_unix_secs.store(0, Ordering::Release);
            info!(
                event = EVENT_DISK_RECOVERY_PROBE_STATE,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK,
                endpoint = %endpoint,
                state = "recovered",
                previous_state = current.as_str(),
                runtime_state = next.as_str(),
                reason,
                "Disk recovered"
            );
        } else if let Some(duration) = self.offline_duration() {
            record_drive_offline_duration(endpoint, duration);
        }

        record_drive_state_transition(endpoint, current, next, reason);
        record_drive_runtime_state(endpoint, next);
    }

    /// Increment waiting operations counter
    pub fn increment_waiting(&self) {
        self.waiting.fetch_add(1, Ordering::Relaxed);
    }

    pub(crate) fn waiting_guard(&self) -> DiskHealthWaitingGuard<'_> {
        self.increment_waiting();
        DiskHealthWaitingGuard { health: self }
    }

    /// Decrement waiting operations counter
    pub fn decrement_waiting(&self) {
        self.waiting.fetch_sub(1, Ordering::Relaxed);
    }

    /// Get waiting operations count
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub fn waiting_count(&self) -> u32 {
        self.waiting.load(Ordering::Relaxed)
    }

    /// Get last success timestamp
    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    pub fn last_success(&self) -> i64 {
        self.last_success.load(Ordering::Acquire)
    }
}

fn current_unix_secs() -> u64 {
    // Zero is reserved as "not recorded" by health timestamp atomics.
    current_unix_time().as_secs().max(1)
}

fn current_unix_nanos() -> i64 {
    unix_nanos(current_unix_time())
}

fn current_unix_time() -> Duration {
    unix_time_since_epoch(SystemTime::now())
}

fn unix_time_since_epoch(time: SystemTime) -> Duration {
    time.duration_since(UNIX_EPOCH).unwrap_or(Duration::ZERO)
}

fn unix_nanos(time: Duration) -> i64 {
    i64::try_from(time.as_nanos()).unwrap_or(i64::MAX)
}

fn unix_secs_i64(time: Duration) -> i64 {
    i64::try_from(time.as_secs()).unwrap_or(i64::MAX)
}

fn elapsed_since(last_nanos: i64, now_nanos: i64) -> Duration {
    let elapsed_nanos = now_nanos.saturating_sub(last_nanos).max(0);
    Duration::from_nanos(u64::try_from(elapsed_nanos).unwrap_or(u64::MAX))
}

impl Default for DiskHealthTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[derive(Debug)]
pub(crate) struct ScopedDiskOperationTimeout {
    metrics: Arc<DiskHealthMetricEpoch>,
    previous: Option<Duration>,
}

#[cfg(test)]
impl Drop for ScopedDiskOperationTimeout {
    fn drop(&mut self) {
        *self.metrics.operation_timeout_override.lock().expect("test timeout lock") = self.previous;
    }
}

/// LocalDiskWrapper wraps a DiskStore with health tracking capabilities.
/// This is similar to Go's xlStorageDiskIDCheck.
#[derive(Debug, Clone)]
pub struct LocalDiskWrapper {
    /// The underlying disk store
    disk: Arc<LocalDisk>,
    /// Health tracker
    health: Arc<DiskHealthTracker>,
    /// Internal metrics epoch preserved across local disk reconnects.
    metrics: Arc<DiskHealthMetricEpoch>,
    /// Per-drive foreground/background admission shared across wrapper reconnects.
    io_admission: Arc<DiskIoAdmission>,
    /// Physical leaves are refreshed by the node sampler, never by object I/O.
    physical_admission: Arc<crate::disk::io_admission::PhysicalDiskBinding>,
    /// Whether health checking is enabled
    health_check: bool,
    /// Ensures `enable_health_check` spawns at most one active monitor per wrapper epoch
    health_monitor_started: Arc<AtomicBool>,
    /// Cancellation token for monitoring tasks
    cancel_token: CancellationToken,
    /// Retirement belongs to this wrapper instance, not its monitoring policy.
    retired: CancellationToken,
    /// Disk ID for stale checking
    disk_id: Arc<RwLock<Option<Uuid>>>,
    /// Single-flight gate for `format.json` identity probes so a hung mount never
    /// accumulates blocking threads across repeated `is_online()` / stale checks.
    disk_id_probe_gate: Arc<Semaphore>,
    #[cfg(test)]
    disk_id_probe_completion_pause: Arc<std::sync::Mutex<Option<DiskIdProbeCompletionPause>>>,
    /// Per-drive foreground concurrency cap so a hung local mount cannot spawn
    /// unbounded Tokio blocking threads under sustained traffic.
    in_flight_ops_gate: Arc<Semaphore>,
    /// Timeout policy for scanner-sensitive operations, loaded once on wrapper initialization.
    timeout_health_policy: TimeoutHealthPolicy,
    #[cfg(test)]
    force_v1_multipart_source_only: Arc<AtomicBool>,
    #[cfg(test)]
    fail_multipart_source_recovery_with_timeout: Arc<AtomicBool>,
}

impl LocalDiskWrapper {
    /// Open a retained read-only shard descriptor while the GET still holds
    /// the namespace read lock. Used only for degraded prefix verification.
    /// The capture honours the same health, admission and timeout gates as an
    /// ordinary object disk read so a faulty or stalled drive fails the
    /// capture instead of delaying the response before its first byte.
    pub(crate) async fn open_read_snapshot_file(&self, volume: &str, path: &str) -> Result<std::fs::File> {
        self.track_disk_health_with_op(
            "open_read_snapshot_file",
            || self.disk.open_read_snapshot_file(volume, path),
            get_object_disk_read_timeout(),
        )
        .await
    }

    #[cfg(test)]
    pub(crate) fn snapshot_path_for_tests(&self, volume: &str, key: &str) -> Result<PathBuf> {
        self.disk.snapshot_path_for_tests(volume, key)
    }

    #[cfg(test)]
    pub(crate) fn io_state_for_tests(&self) -> (usize, usize) {
        (
            self.io_admission.foreground_active_for_tests(),
            LOCAL_DISK_MAX_IN_FLIGHT_OPS.saturating_sub(self.in_flight_ops_gate.available_permits()),
        )
    }

    /// Clone a retained snapshot descriptor, seek to `offset`, and return an
    /// admitted stream limited to `limit` bytes for prefix replay. The clone
    /// and seek run under the wrapper's health/admission/timeout gates, and
    /// the returned reader acquires a drive admission permit for each read.
    pub(crate) async fn open_read_snapshot_replay_reader(
        &self,
        file: &std::fs::File,
        offset: u64,
        limit: u64,
    ) -> Result<Box<dyn tokio::io::AsyncRead + Send + Sync + Unpin>> {
        self.track_disk_health_with_op(
            "open_read_snapshot_replay_reader",
            || async move {
                let clone = file.try_clone().map_err(DiskError::Io)?;
                let mut reader = tokio::fs::File::from_std(clone);
                tokio::io::AsyncSeekExt::seek(&mut reader, std::io::SeekFrom::Start(offset))
                    .await
                    .map_err(DiskError::Io)?;
                let reader = tokio::io::AsyncReadExt::take(reader, limit);
                Ok(Box::new(AdmissionReader::new(reader, self.io_admission.clone(), self.disk_io_context()))
                    as Box<dyn tokio::io::AsyncRead + Send + Sync + Unpin>)
            },
            get_object_disk_read_timeout(),
        )
        .await
    }

    /// Create a new LocalDiskWrapper
    pub fn new(disk: Arc<LocalDisk>, health_check: bool) -> Self {
        let admission = DiskIoAdmission::new(disk.endpoint().to_string());
        Self::new_with_health_and_metrics(
            disk,
            health_check,
            Arc::new(DiskHealthTracker::new()),
            Arc::new(DiskHealthMetricEpoch::default()),
            admission,
        )
    }

    async fn cleanup_delete(
        &self,
        volume: &str,
        path: &str,
        options: DeleteOptions,
        owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        if !cleanup_runtime::enabled()? {
            return self.disk.delete_with_namespace_owner(volume, path, options, owner).await;
        }
        let disk = self.disk.clone();
        let volume = volume.to_owned();
        let path = path.to_owned();
        let guarded = owner.is_some();
        let operation = async move { disk.delete_with_namespace_owner(&volume, &path, options, owner).await };
        if guarded {
            cleanup_runtime::guarded_disk_operation(operation).await
        } else {
            cleanup_runtime::disk_operation(operation).await
        }
    }

    /// Run a delete under an owned coordinator task when a publication guard
    /// is present. This keeps the guard alive if the RPC waiter is cancelled
    /// while the local namespace mutation is still in progress.
    pub(crate) async fn delete_with_publication_guard(
        &self,
        volume: &str,
        path: &str,
        options: DeleteOptions,
        external_guard: Option<Arc<dyn Send + Sync>>,
    ) -> Result<()> {
        let operation = self.clone();
        let volume = volume.to_owned();
        let path = path.to_owned();
        let timeout_duration = if external_guard.is_some() {
            Duration::ZERO
        } else {
            get_max_timeout_duration()
        };
        let cleanup_owner = external_guard.clone();
        run_owned_mutation(external_guard, move || async move {
            operation
                .track_cleanup_mutation(
                    "delete",
                    DiskMetricMutation::Delete,
                    || async { operation.cleanup_delete(&volume, &path, options, cleanup_owner).await },
                    timeout_duration,
                )
                .await
        })
        .await
    }

    /// Bound the waiter while the physical recovery task retains its instance owner.
    pub(crate) async fn recover_multipart_source_with_namespace_owner(
        &self,
        request: super::multipart_source::MultipartSourceRequest,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<super::multipart_source::MultipartSourceResponse> {
        self.recover_multipart_source_owned(request, namespace_owner, get_max_timeout_duration())
            .await
    }

    pub(crate) async fn recover_multipart_source_v2_with_namespace_owner(
        &self,
        request: super::multipart_source::MultipartSourceV2Request,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<super::multipart_source::MultipartSourceV2Response> {
        self.recover_multipart_source_v2_owned(request, namespace_owner, get_max_timeout_duration())
            .await
    }

    async fn recover_multipart_source_owned(
        &self,
        request: super::multipart_source::MultipartSourceRequest,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        wait_timeout: Duration,
    ) -> Result<super::multipart_source::MultipartSourceResponse> {
        #[cfg(test)]
        if self.fail_multipart_source_recovery_with_timeout.load(Ordering::Acquire) {
            return Err(DiskError::Timeout);
        }
        request.validate()?;
        let mutation = request.operation.is_mutation();
        let operation = self.clone();
        let owner = if mutation {
            Some(namespace_owner.unwrap_or_else(|| Arc::new(()) as Arc<dyn Send + Sync>))
        } else {
            namespace_owner
        };
        let owned = run_owned_mutation(owner, move || async move {
            operation
                .track_disk_health_mutation(
                    "recover_multipart_source",
                    if mutation {
                        DiskMetricMutation::Write
                    } else {
                        DiskMetricMutation::None
                    },
                    || async { operation.disk.recover_multipart_source(request).await },
                    if mutation { Duration::ZERO } else { wait_timeout },
                )
                .await
        });
        if wait_timeout.is_zero() {
            return owned.await;
        }
        // Dropping this waiter detaches the owned JoinHandle. The task keeps
        // its namespace owner and resource unit until the native tail drains.
        time::timeout(wait_timeout, owned).await.map_err(|_| DiskError::Timeout)?
    }

    async fn recover_multipart_source_v2_owned(
        &self,
        request: super::multipart_source::MultipartSourceV2Request,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        wait_timeout: Duration,
    ) -> Result<super::multipart_source::MultipartSourceV2Response> {
        #[cfg(test)]
        if self.fail_multipart_source_recovery_with_timeout.load(Ordering::Acquire) {
            return Err(DiskError::Timeout);
        }
        #[cfg(test)]
        if self.force_v1_multipart_source_only.load(Ordering::Acquire) {
            return Err(DiskError::UnsupportedDisk);
        }
        request.validate()?;
        let mutation = request.operation.is_mutation();
        let operation = self.clone();
        let owner = if mutation {
            Some(namespace_owner.unwrap_or_else(|| Arc::new(()) as Arc<dyn Send + Sync>))
        } else {
            namespace_owner
        };
        let owned = run_owned_mutation(owner, move || async move {
            operation
                .track_disk_health_mutation(
                    "recover_multipart_source",
                    if mutation {
                        DiskMetricMutation::Write
                    } else {
                        DiskMetricMutation::None
                    },
                    || async { operation.disk.recover_multipart_source_v2(request).await },
                    if mutation { Duration::ZERO } else { wait_timeout },
                )
                .await
        });
        if wait_timeout.is_zero() {
            return owned.await;
        }
        time::timeout(wait_timeout, owned).await.map_err(|_| DiskError::Timeout)?
    }

    pub(crate) fn new_with_reconnect_state(
        disk: Arc<LocalDisk>,
        health_check: bool,
        reconnect: Option<ReconnectDiskHealthState>,
    ) -> Self {
        let endpoint = disk.endpoint().to_string();
        let reconnect = reconnect.unwrap_or_else(|| ReconnectDiskHealthState {
            health: Arc::new(DiskHealthTracker::new()),
            metrics: Arc::new(DiskHealthMetricEpoch::default()),
            io_admission: DiskIoAdmission::new(endpoint),
        });
        Self::new_with_health_and_metrics(disk, health_check, reconnect.health, reconnect.metrics, reconnect.io_admission)
    }

    fn new_with_health_and_metrics(
        disk: Arc<LocalDisk>,
        health_check: bool,
        health: Arc<DiskHealthTracker>,
        metrics: Arc<DiskHealthMetricEpoch>,
        io_admission: Arc<DiskIoAdmission>,
    ) -> Self {
        // Check environment variable for health check override.
        // Only enable if both param and env are true.
        let env_health_check =
            rustfs_utils::get_env_bool(ENV_RUSTFS_DRIVE_ACTIVE_MONITORING, DEFAULT_RUSTFS_DRIVE_ACTIVE_MONITORING);

        let wrapper = Self {
            disk,
            health,
            metrics,
            io_admission,
            physical_admission: Arc::new(crate::disk::io_admission::PhysicalDiskBinding::default()),
            health_check: health_check && env_health_check,
            health_monitor_started: Arc::new(AtomicBool::new(false)),
            cancel_token: CancellationToken::new(),
            retired: CancellationToken::new(),
            disk_id: Arc::new(RwLock::new(None)),
            disk_id_probe_gate: Arc::new(Semaphore::new(1)),
            #[cfg(test)]
            disk_id_probe_completion_pause: Arc::new(std::sync::Mutex::new(None)),
            in_flight_ops_gate: Arc::new(Semaphore::new(LOCAL_DISK_MAX_IN_FLIGHT_OPS)),
            timeout_health_policy: get_drive_timeout_health_policy(),
            #[cfg(test)]
            force_v1_multipart_source_only: Arc::new(AtomicBool::new(false)),
            #[cfg(test)]
            fail_multipart_source_recovery_with_timeout: Arc::new(AtomicBool::new(false)),
        };
        record_drive_runtime_state(&wrapper.disk.endpoint(), RuntimeDriveHealthState::Online);
        wrapper
    }

    #[cfg(test)]
    pub(crate) fn set_force_v1_multipart_source_only(&self, v1_only: bool) {
        self.force_v1_multipart_source_only.store(v1_only, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn forces_v1_multipart_source_only(&self) -> bool {
        self.force_v1_multipart_source_only.load(Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn set_fail_multipart_source_recovery_with_timeout(&self, fail: bool) {
        self.fail_multipart_source_recovery_with_timeout
            .store(fail, Ordering::Release);
    }

    pub(crate) fn health_tracker_epoch_for_reconnect(&self) -> ReconnectDiskHealthState {
        ReconnectDiskHealthState {
            health: Arc::new(self.health.metric_epoch_for_reconnect()),
            metrics: self.metrics.clone(),
            io_admission: self.io_admission.clone(),
        }
    }

    pub(crate) fn physical_admission(&self) -> Arc<crate::disk::io_admission::PhysicalDiskBinding> {
        self.physical_admission.clone()
    }

    pub fn get_disk(&self) -> Arc<LocalDisk> {
        self.disk.clone()
    }

    /// Only suppresses idle monitoring; request paths still validate the format on disk.
    pub(crate) async fn can_skip_background_probe(&self) -> bool {
        if self.retired.is_cancelled() || self.runtime_state() != RuntimeDriveHealthState::Online {
            return false;
        }
        let observed = self.disk.format_info.read().await.id;
        let expected = *self.disk_id.read().await;
        observed.is_some_and(|id| !id.is_nil()) && observed == expected
    }

    #[cfg(test)]
    pub(crate) fn background_io_admissions_for_tests(&self) -> usize {
        self.io_admission.background_admissions_for_tests()
    }

    #[cfg(test)]
    pub(crate) fn background_io_active_for_tests(&self) -> bool {
        self.io_admission.background_active_for_tests()
    }

    fn disk_io_context(&self) -> DiskIoContext {
        current_disk_io_context().unwrap_or_else(|| DiskIoContext {
            class: DiskIoClass::Foreground,
            cancellation: CancellationToken::new(),
            admission_deadline: None,
            admission: None,
            permit: None,
            resource_unit: current_resource_unit(),
        })
    }

    fn disk_walk_io_context(&self) -> DiskIoContext {
        let mut context = self.disk_io_context();
        context.admission = Some(self.io_admission.clone());
        context.permit = None;
        context
    }

    // Projection cannot wait: callers may already hold namespace or cache locks.
    // Enter before identity probes, disk permits, or owned native jobs are created.
    async fn with_native_resources<F: std::future::Future>(&self, operation: F) -> Result<F::Output> {
        let Some(resources) = current_resource_unit() else {
            if super::remote_io_admission::active() {
                return Err(DiskError::Io(io::Error::from(io::ErrorKind::WouldBlock)));
            }
            return Ok(operation.await);
        };
        let resources = if let Some(permits) = resources.as_set() {
            let unavailable = || DiskError::Io(io::Error::from(io::ErrorKind::WouldBlock));
            let plan = self.physical_admission.plan().ok_or_else(unavailable)?;
            let native = plan
                .capture_or_acquire_native(permits)
                .map_err(|error| DiskError::Io(io::Error::new(io::ErrorKind::WouldBlock, error)))?;
            if !plan.is_current() {
                return Err(unavailable());
            }
            resources.with_permits(native)
        } else {
            resources
        };
        #[cfg(target_os = "linux")]
        let resources = resources.with_mount_lease(self.disk.native_mount_lease());
        Ok(with_optional_resource_unit(Some(resources), operation).await)
    }

    async fn acquire_disk_io_permit(&self) -> Result<Option<crate::disk::io_admission::DiskIoPermit>> {
        crate::disk::io_admission::acquire_wrapper_disk_io_permit(&self.io_admission)
            .await
            .map_err(DiskError::Io)
    }

    pub(crate) async fn advance_background_delete_discovery(
        &self,
        volume: String,
        session: Option<super::local::DiscoverySession>,
        limit: u32,
        cancel: CancellationToken,
    ) -> Result<(Vec<super::DeleteTransactionId>, Option<super::local::DiscoverySession>)> {
        self.check_scanner_handle()?;
        let retired = self.retirement_token();
        // A queued bucket lease must not occupy the only background disk slot.
        let lease = self.disk.lock_delete_discovery_bucket(&volume).await?;
        let disk = Arc::clone(&self.disk);
        super::with_background_disk_io(
            cancel.clone(),
            self.track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
                "discover_delete_transactions",
                |permit| async move {
                    super::io_admission::spawn_blocking_with_disk_io_permit(permit, move || {
                        let _lease = lease;
                        disk.advance_background_delete_discovery(&volume, session, limit, &cancel, &retired)
                    })
                    .await
                    .map_err(DiskError::other)?
                },
                Duration::ZERO,
                TimeoutHealthAction::IgnoreFailure,
                DiskMetricMutation::None,
            ),
        )
        .await
    }

    pub(super) async fn probe_delete_residue_disk(&self, expected: Option<Uuid>) -> Result<Uuid> {
        self.track_disk_health_with_op_and_timeout_action(
            "probe_delete_residue_disk",
            || self.disk.delete_residue_disk_id(expected),
            get_max_timeout_duration(),
            TimeoutHealthAction::IgnoreFailure,
        )
        .await
    }

    pub(super) async fn discover_raw_delete_transactions_page(
        &self,
        volume: &str,
        cursor: Option<super::DeleteRecoveryCursor>,
        limit: u32,
        expected: Option<Uuid>,
    ) -> Result<super::DeleteRecoveryPage> {
        self.check_scanner_handle()?;
        if expected.is_some() {
            self.probe_delete_residue_disk(expected).await?;
        }
        let reservation = self.disk.reserve_public_delete_discovery(volume, cursor, limit)?;
        let cancel = current_disk_io_context().map_or_else(CancellationToken::new, |context| context.cancellation.child_token());
        let _cancel_on_drop = cancel.clone().drop_guard();
        let retired = self.retirement_token();
        let timeout = get_max_timeout_duration();
        #[cfg(test)]
        let effective_timeout = if timeout.is_zero() {
            Duration::ZERO
        } else {
            self.metrics
                .operation_timeout_override
                .lock()
                .expect("test timeout lock")
                .map_or(timeout, |injected| timeout.min(injected))
        };
        #[cfg(not(test))]
        let effective_timeout = timeout;

        // A queued bucket lease must not occupy the only background disk slot.
        let started = Instant::now();
        let lease_fut = async {
            tokio::select! {
                biased;
                _ = retired.cancelled() => Err(DiskError::DiskNotFound),
                _ = cancel.cancelled() => Err(DiskError::Timeout),
                lease = self.disk.lock_delete_discovery_bucket(volume) => lease,
            }
        };
        let deadline = DiskOperationTimeout::PerStage(effective_timeout).deadline();
        let lease = if let Some(deadline) = deadline {
            match time::timeout_at(deadline, lease_fut).await {
                Ok(Ok(lease)) => lease,
                Ok(Err(err)) => return Err(err),
                Err(_) => {
                    self.metrics.record_operation_call("discover_delete_transactions");
                    self.metrics
                        .record_operation_latency("discover_delete_transactions", started.elapsed());
                    self.metrics.record_timeout_error();
                    counter!(
                        "rustfs_drive_op_timeout_total",
                        "endpoint" => self.endpoint().to_string(),
                        "op" => "discover_delete_transactions".to_string()
                    )
                    .increment(1);
                    return Err(DiskError::Timeout);
                }
            }
        } else {
            lease_fut.await?
        };

        let disk = Arc::clone(&self.disk);
        let volume = volume.to_owned();
        let timeout = deadline.map_or(DiskOperationTimeout::PerStage(Duration::ZERO), DiskOperationTimeout::Deadline);
        let page = super::with_background_disk_io(
            cancel.clone(),
            self.with_native_resources(self.track_admitted_disk_operation(
                "discover_delete_transactions",
                |permit| async move {
                    super::io_admission::spawn_blocking_with_disk_io_permit(permit, move || {
                        let _lease = lease;
                        disk.advance_public_delete_discovery(&volume, reservation, limit, &cancel, &retired)
                    })
                    .await
                    .map_err(DiskError::other)?
                },
                timeout,
                TimeoutHealthAction::IgnoreFailure,
                DiskMetricMutation::None,
            )),
        )
        .await??;
        // Keep the reservation alive across the last await. Cancellation or an
        // identity change must leave an undelivered continuation replayable.
        if expected.is_some() {
            self.probe_delete_residue_disk(expected).await?;
        }
        page.finish()
    }

    #[cfg(target_os = "macos")]
    pub(crate) fn metadata_path_too_long(&self, bucket: &str, key: &str) -> bool {
        self.disk.metadata_path_too_long(bucket, key)
    }

    pub(crate) async fn precheck_delete_heads(&self, bucket: &str, objects: &[&str]) -> Result<Vec<bool>> {
        self.track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
            "precheck_delete_heads",
            |permit| self.disk.precheck_delete_heads(bucket, objects, permit),
            get_drive_metadata_timeout(),
            TimeoutHealthAction::MarkFailure,
            DiskMetricMutation::None,
        )
        .await
    }

    pub fn get_object_path_if_local(&self, volume: &str, path: &str) -> crate::disk::error::Result<std::path::PathBuf> {
        self.disk.get_object_path(volume, path)
    }

    #[cfg(any(unix, feature = "test-util"))]
    pub(crate) fn get_object_path_for_io(&self, volume: &str, path: &str) -> crate::disk::error::Result<std::path::PathBuf> {
        self.disk.get_object_path_for_io(volume, path)
    }

    pub(crate) fn get_bucket_path_for_io(&self, volume: &str) -> crate::disk::error::Result<std::path::PathBuf> {
        self.disk.get_bucket_path_for_io(volume)
    }

    pub fn replacement_mount_lease_root(&self) -> Option<std::path::PathBuf> {
        self.disk.replacement_mount_lease_root()
    }

    pub fn runtime_state(&self) -> RuntimeDriveHealthState {
        self.health.runtime_state()
    }

    pub fn online_recovery_epoch(&self) -> u64 {
        self.health.online_recovery_epoch()
    }

    pub(crate) fn is_faulty(&self) -> bool {
        self.health.is_faulty()
    }

    #[cfg(test)]
    pub(crate) fn mark_recovery_success_for_test(&self) -> bool {
        self.health.mark_recovery_success(&self.disk.endpoint(), "test_probe")
    }

    pub fn offline_duration_secs(&self) -> Option<u64> {
        self.health.offline_duration().map(|duration| duration.as_secs())
    }

    pub fn last_capacity_snapshot(&self) -> Option<(u64, u64, u64, u64)> {
        self.health.last_capacity_snapshot()
    }

    pub fn record_capacity_probe(&self, total: u64, used: u64, free: u64) {
        self.health.record_capacity_probe(total, used, free);
    }

    fn scanner_timeout_health_action(&self) -> TimeoutHealthAction {
        self.timeout_health_policy.scanner_timeout_health_action()
    }

    #[cfg(test)]
    pub fn force_runtime_state_for_test(&self, state: RuntimeDriveHealthState) {
        self.health.force_runtime_state_for_test(state);
    }

    #[cfg(test)]
    pub fn force_offline_for_test(&self) {
        self.health.force_offline_for_test();
    }

    /// Same as [`DiskHealthTracker::reset_for_store_init_retry`]: undo a transient faulty mark before another format load attempt.
    pub fn reset_health_for_store_init_retry(&self) {
        self.health.reset_for_store_init_retry(&self.disk.endpoint());
    }

    #[cfg(test)]
    pub fn health_check_enabled_for_test(&self) -> bool {
        self.health_check
    }

    #[cfg(test)]
    pub(crate) fn override_operation_timeout_for_test(&self, timeout: Duration) -> ScopedDiskOperationTimeout {
        assert!(!timeout.is_zero(), "fault injection needs a positive timeout");
        // The metrics epoch follows this drive across clones and reconnects.
        // Its scoped override cannot shorten unrelated healthy drives' I/O.
        let previous = self
            .metrics
            .operation_timeout_override
            .lock()
            .expect("test timeout lock")
            .replace(timeout);
        ScopedDiskOperationTimeout {
            metrics: Arc::clone(&self.metrics),
            previous,
        }
    }

    /// Enable health monitoring after disk creation.
    /// Used to defer health checks until after startup format loading completes.
    pub fn enable_health_check(&self) {
        if !self.health_check || self.health_monitor_started.swap(true, Ordering::AcqRel) {
            return;
        }
        let health = Arc::clone(&self.health);
        let cancel_token = self.cancel_token.clone();
        let disk = Arc::clone(&self.disk);

        tokio::spawn(async move {
            Self::monitor_disk_writable(disk, health, cancel_token).await;
        });
    }

    /// Stop the disk monitoring
    pub async fn stop_monitoring(&self) {
        self.cancel_token.cancel();
    }

    pub(crate) fn retire_handle(&self) {
        self.retired.cancel();
        self.cancel_token.cancel();
    }

    /// Check the local handle without probing the disk. Native directory enumeration
    /// bypasses the wrapper's I/O gate, so walkers must also check it between batches.
    ///
    /// # Errors
    /// Returns `DiskNotFound` after retirement, or `FaultyDisk` while the I/O gate is faulty.
    pub fn check_scanner_handle(&self) -> Result<()> {
        if self.retired.is_cancelled() {
            return Err(DiskError::DiskNotFound);
        }
        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        Ok(())
    }

    /// Observe retirement without granting callers authority to retire this wrapper.
    pub fn retirement_token(&self) -> CancellationToken {
        self.retired.child_token()
    }

    /// Returns `true` when this local disk wrapper is actively quarantined under
    /// its own recovery monitor (`monitor_disk_status`). Periodic reconnect
    /// sweeps must skip closing/recreating the wrapper so recovery hysteresis is
    /// preserved and a gray-failing drive cannot flap `Offline -> Online`.
    pub(crate) fn is_fault_recovery_active(&self) -> bool {
        !self.retired.is_cancelled()
            && !self.cancel_token.is_cancelled()
            && self.health.is_faulty()
            && self.health.is_recovery_monitor_active()
    }

    #[cfg(test)]
    pub(crate) fn enter_fault_recovery_monitor_for_test(&self) -> LocalRecoveryMonitorGuard {
        self.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        LocalRecoveryMonitorGuard::enter(Arc::clone(&self.health))
    }

    fn spawn_local_recovery_monitor(disk: Arc<LocalDisk>, health: Arc<DiskHealthTracker>, cancel_token: CancellationToken) {
        health.increment_waiting();
        let monitor_guard = LocalRecoveryMonitorGuard::enter(Arc::clone(&health));
        tokio::spawn(async move {
            Self::monitor_disk_status(disk, health, cancel_token, monitor_guard).await;
        });
    }

    fn spawn_recovery_monitor_if_needed(&self) {
        if !self.health_check {
            return;
        }

        Self::spawn_local_recovery_monitor(Arc::clone(&self.disk), Arc::clone(&self.health), self.cancel_token.clone());
    }

    /// Monitor disk writability periodically
    async fn monitor_disk_writable(disk: Arc<LocalDisk>, health: Arc<DiskHealthTracker>, cancel_token: CancellationToken) {
        let mut interval = time::interval(get_drive_active_check_interval());
        let active_check_timeout = get_drive_active_check_timeout();

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    return;
                }
                _ = interval.tick() => {
                    if cancel_token.is_cancelled() {
                        return;
                    }

                    if health.is_faulty() {
                        continue;
                    }

                    if health.time_since_success() < SKIP_IF_SUCCESS_BEFORE {
                        continue;
                    }

                    tokio::time::sleep(Duration::from_secs(1)).await;



                    let test_obj = format!("health-check-{}", Uuid::new_v4());
                    if Self::perform_health_check(
                        disk.clone(),
                        &TEST_BUCKET,
                        &test_obj,
                        &TEST_DATA,
                        true,
                        active_check_timeout,
                    )
                    .await
                    .is_err()
                        && health.mark_failure(&disk.endpoint(), "active_health_check_failed")
                    {
                        // Health check failed, disk is considered faulty
                        warn!(
                            event = EVENT_DISK_HEALTH_CHECK_FAILED,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_DISK,
                            endpoint = %disk.endpoint(),
                            reason = "faulty_disk",
                            "Disk health check marked disk faulty"
                        );

                        Self::spawn_local_recovery_monitor(disk.clone(), Arc::clone(&health), cancel_token.clone());
                    }
                }
            }
        }
    }

    /// Perform a health check by writing and reading a test file
    async fn perform_health_check(
        disk: Arc<LocalDisk>,
        test_bucket: &str,
        test_filename: &str,
        test_data: &Bytes,
        check_faulty_only: bool,
        timeout_duration: Duration,
    ) -> Result<()> {
        // Perform health check with timeout
        let health_check_result = tokio::time::timeout(timeout_duration, async {
            // Try to write test data
            disk.write_all(test_bucket, test_filename, test_data.clone()).await?;

            // Try to read back the data
            let read_data = disk.read_all(test_bucket, test_filename).await?;

            // Verify data integrity
            if read_data.len() != test_data.len() {
                warn!(
                    event = EVENT_DISK_HEALTH_CHECK_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK,
                    endpoint = %disk.endpoint(),
                    reason = "data_length_mismatch",
                    expected_bytes = test_data.len(),
                    actual_bytes = read_data.len(),
                    "Disk health check detected data length mismatch"
                );
                if check_faulty_only {
                    return Ok(());
                }
                return Err(DiskError::FaultyDisk);
            }

            // Clean up
            disk.delete(test_bucket, test_filename, DeleteOptions::default()).await?;

            Ok(())
        })
        .await;

        match health_check_result {
            Ok(result) => match result {
                Ok(()) => Ok(()),
                Err(e) => {
                    warn!(
                        event = EVENT_DISK_HEALTH_CHECK_FAILED,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_DISK,
                        endpoint = %disk.endpoint(),
                        reason = "operation_failed",
                        error = ?e,
                        "Disk health check failed"
                    );

                    if e == DiskError::FaultyDisk {
                        return Err(e);
                    }

                    if check_faulty_only { Ok(()) } else { Err(e) }
                }
            },
            Err(_) => {
                // Timeout occurred
                warn!(
                    event = EVENT_DISK_HEALTH_CHECK_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK,
                    endpoint = %disk.endpoint(),
                    reason = "timeout",
                    timeout_secs = timeout_duration.as_secs(),
                    "Disk health check timed out"
                );
                Err(DiskError::FaultyDisk)
            }
        }
    }

    /// Monitor disk status and try to bring it back online
    async fn monitor_disk_status(
        disk: Arc<LocalDisk>,
        health: Arc<DiskHealthTracker>,
        cancel_token: CancellationToken,
        _monitor_guard: LocalRecoveryMonitorGuard,
    ) {
        let check_every = get_drive_returning_probe_interval();
        let active_check_timeout = get_drive_active_check_timeout();

        let mut interval = time::interval(check_every);
        interval.set_missed_tick_behavior(time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = cancel_token.cancelled() => {
                    return;
                }
                _ = interval.tick() => {
                    if cancel_token.is_cancelled() {
                        return;
                    }

                    let test_obj = format!("health-check-{}", Uuid::new_v4());
                    let probe_started = Instant::now();
                    let probe_result = Self::perform_health_check(
                        disk.clone(),
                        &TEST_BUCKET,
                        &test_obj,
                        &TEST_DATA,
                        false,
                        active_check_timeout,
                    )
                    .await;
                    let probe_elapsed = probe_started.elapsed();
                    match apply_local_disk_recovery_probe_outcome(
                        &health,
                        &disk.endpoint(),
                        probe_result,
                        probe_elapsed,
                        LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
                    ) {
                        LocalDiskRecoveryProbeOutcome::RecoveredOnline
                        | LocalDiskRecoveryProbeOutcome::YieldToReconnect => {
                            health.decrement_waiting();
                            return;
                        }
                        LocalDiskRecoveryProbeOutcome::ProgressedReturning
                        | LocalDiskRecoveryProbeOutcome::DegradedSlow
                        | LocalDiskRecoveryProbeOutcome::StillFaulty => {}
                    }
                }
            }
        }
    }

    /// Bound `LocalDisk::get_disk_id()` with a short timeout and single-flight permit so
    /// a hung local mount cannot stall `is_online()` or spawn unbounded blocking threads.
    async fn get_disk_id_bounded(&self, timeout_duration: Duration, fallback_to_cached_on_timeout: bool) -> Result<Option<Uuid>> {
        let cached_id = {
            let format_info = self.disk.format_info.read().await;
            let id = format_info.id;
            if format_info.file_info.is_some()
                && id.is_some()
                && let Some(last_check) = format_info.last_check
                && last_check.unix_timestamp() + 1 >= ::time::OffsetDateTime::now_utc().unix_timestamp()
            {
                return Ok(id);
            }
            id
        };

        let permit = match self.disk_id_probe_gate.clone().try_acquire_owned() {
            Ok(permit) => permit,
            Err(_) => {
                // Another identity probe is already running (or stalled in kernel I/O).
                // Avoid queuing extra blocking threads; return cached identity if allowed.
                if fallback_to_cached_on_timeout {
                    let fallback = match cached_id {
                        Some(id) => Some(id),
                        None => *self.disk_id.read().await,
                    };
                    if fallback.is_some() {
                        return Ok(fallback);
                    }
                }
                match time::timeout(timeout_duration, self.disk_id_probe_gate.clone().acquire_owned()).await {
                    Ok(Ok(permit)) => {
                        let format_info = self.disk.format_info.read().await;
                        if format_info.file_info.is_some()
                            && format_info.id.is_some()
                            && let Some(last_check) = format_info.last_check
                            && last_check.unix_timestamp() + 1 >= ::time::OffsetDateTime::now_utc().unix_timestamp()
                        {
                            return Ok(format_info.id);
                        }
                        drop(format_info);
                        permit
                    }
                    _ => {
                        if fallback_to_cached_on_timeout {
                            let fallback = match cached_id {
                                Some(id) => Some(id),
                                None => *self.disk_id.read().await,
                            };
                            if fallback.is_some() {
                                return Ok(fallback);
                            }
                        }
                        return Err(DiskError::Timeout);
                    }
                }
            }
        };

        let (tx, rx) = tokio::sync::oneshot::channel();
        let disk = Arc::clone(&self.disk);
        let health = Arc::clone(&self.health);
        let health_check = self.health_check;
        let cancel_token = self.cancel_token.clone();
        let resource_unit = current_resource_unit();
        let completed_before = health.completed_ops();
        #[cfg(test)]
        let completion_pause = self
            .disk_id_probe_completion_pause
            .lock()
            .expect("probe completion hook lock")
            .take();
        tokio::spawn(async move {
            let res = with_optional_resource_unit(resource_unit, async move {
                let _permit = permit;
                let probe = disk.get_disk_id();
                tokio::pin!(probe);
                let mut stall_marks = 0u32;
                let stall_limit = get_drive_suspect_failure_threshold();
                loop {
                    tokio::select! {
                        biased;
                        res = &mut probe => break res,
                        _ = time::sleep(LOCAL_DISK_ID_STALL_FAILURE_DELAY), if stall_marks < stall_limit => {
                            stall_marks += 1;
                            if health.mark_failure_unless_progressed(
                                &disk.endpoint(),
                                "disk_id_probe_stalled",
                                completed_before,
                            ) == Some(true)
                                && health_check
                                && !cancel_token.is_cancelled()
                            {
                                Self::spawn_local_recovery_monitor(
                                    Arc::clone(&disk),
                                    Arc::clone(&health),
                                    cancel_token.clone(),
                                );
                            }
                        }
                    }
                }
            })
            .await;
            let _ = tx.send(res);
            #[cfg(test)]
            if let Some(pause) = completion_pause {
                let _ = pause.arrived.send(());
                let _ = pause.release.await;
                let _ = pause.finished.send(());
            }
        });

        match time::timeout(timeout_duration, rx).await {
            Ok(Ok(result)) => result,
            Ok(Err(_)) => Err(DiskError::Unexpected),
            Err(_) => {
                if fallback_to_cached_on_timeout {
                    let fallback = match cached_id {
                        Some(id) => Some(id),
                        None => *self.disk_id.read().await,
                    };
                    if fallback.is_some() {
                        return Ok(fallback);
                    }
                }
                Err(DiskError::Timeout)
            }
        }
    }

    /// Check if disk ID is stale
    async fn check_disk_stale(&self) -> Result<()> {
        let Some(current_disk_id) = *self.disk_id.read().await else {
            return Ok(());
        };

        let stored_disk_id = match self.get_disk_id_bounded(LOCAL_DISK_ID_PROBE_TIMEOUT, true).await? {
            Some(id) => id,
            None => return Ok(()), // Empty disk ID is allowed during initialization
        };

        if current_disk_id != stored_disk_id {
            return Err(DiskError::DiskNotFound);
        }

        Ok(())
    }

    /// Set the disk ID
    pub async fn set_disk_id_internal(&self, id: Option<Uuid>) -> Result<()> {
        let mut disk_id = self.disk_id.write().await;
        let previous = *disk_id;
        *disk_id = id;
        drop(disk_id);

        if self.disk.is_local() {
            runtime_sources::replace_local_disk_id(previous, id, self.disk.endpoint().to_string()).await;
        }
        Ok(())
    }

    pub(crate) async fn set_disk_id_state(&self, id: Option<Uuid>) {
        *self.disk_id.write().await = id;
    }

    pub(crate) fn metrics_snapshot(&self) -> DiskMetrics {
        self.metrics.metrics_snapshot()
    }

    #[cfg(test)]
    pub(crate) fn observe_multipart_cleanup_for_test(&self, path: &str) -> Arc<ScopedMultipartCleanupCompletions> {
        self.metrics.observe_multipart_cleanup(path)
    }

    fn record_result_error_metrics<T>(&self, result: &Result<T>) {
        match result {
            Err(DiskError::Timeout) => self.metrics.record_timeout_error(),
            Err(DiskError::FaultyDisk | DiskError::FaultyRemoteDisk | DiskError::DiskNotFound) => {
                self.metrics.record_availability_error();
            }
            _ => {}
        }
    }

    fn record_batch_delete_error_metrics(&self, result: &[Option<Error>]) {
        let mut saw_timeout = false;
        let mut saw_availability = false;
        for error in result.iter().flatten() {
            match error {
                DiskError::Timeout => saw_timeout = true,
                DiskError::FaultyDisk | DiskError::FaultyRemoteDisk | DiskError::DiskNotFound => saw_availability = true,
                _ => {}
            }
        }
        if saw_timeout {
            self.metrics.record_timeout_error();
        }
        if saw_availability {
            self.metrics.record_availability_error();
        }
    }

    /// Get the current disk ID
    pub(crate) async fn delete_versions_with_namespace_owner(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Vec<Option<Error>> {
        let count = versions.len();
        self.with_native_resources(self.delete_versions_admitted(volume, versions, opts, namespace_owner))
            .await
            .unwrap_or_else(|error| vec![Some(error); count])
    }

    async fn delete_versions_admitted(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Vec<Option<Error>> {
        let version_count = versions.len();
        self.metrics.record_operation_call("delete_versions");
        // Check if disk is faulty before proceeding
        if self.health.is_faulty() {
            self.metrics.record_availability_error();
            return vec![Some(DiskError::FaultyDisk); versions.len()];
        }

        // Check if disk is stale
        if let Err(e) = self.check_disk_stale().await {
            self.metrics.record_availability_error();
            return vec![Some(e); versions.len()];
        }

        let _io_permit = match self.acquire_disk_io_permit().await {
            Ok(permit) => permit,
            Err(error) => return vec![Some(error); version_count],
        };

        // Record operation start
        self.health.last_started.store(current_unix_nanos(), Ordering::Relaxed);
        let waiting_guard = self.health.waiting_guard();
        let metric_waiting_guard = self.metrics.waiting_guard();
        let started = Instant::now();

        // Execute the operation
        let prepare = opts.recoverable_delete && !opts.undo_write;
        let work = self
            .disk
            .delete_versions_with_namespace_owner(volume, versions, opts, namespace_owner);
        let result = if prepare {
            self.disk.observe_delete_batch("prepare", version_count, work).await
        } else {
            work.await
        };
        self.metrics.record_operation_latency("delete_versions", started.elapsed());
        self.record_batch_delete_error_metrics(&result);

        drop(waiting_guard);
        drop(metric_waiting_guard);
        let has_err = result.iter().any(|e| e.is_some());
        if !has_err {
            // Log success and decrement waiting counter
            self.health.record_operation_success(&self.endpoint(), "operation_success");
            self.metrics.record_mutation_success(DiskMetricMutation::Delete);
        }

        result
    }

    pub(crate) async fn delete_versions_guarded_with_namespace_owner(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Vec<Option<Error>> {
        let count = versions.len();
        self.with_native_resources(self.delete_versions_guarded_admitted(volume, versions, opts, namespace_owner))
            .await
            .unwrap_or_else(|error| vec![Some(error); count])
    }

    async fn delete_versions_guarded_admitted(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Vec<Option<Error>> {
        let version_count = versions.len();
        self.metrics.record_operation_call("delete_versions");
        // Check if disk is faulty before proceeding
        if self.health.is_faulty() {
            self.metrics.record_availability_error();
            return vec![Some(DiskError::FaultyDisk); versions.len()];
        }

        // Check if disk is stale
        if let Err(e) = self.check_disk_stale().await {
            self.metrics.record_availability_error();
            return vec![Some(e); versions.len()];
        }

        let _io_permit = match self.acquire_disk_io_permit().await {
            Ok(permit) => permit,
            Err(error) => return vec![Some(error); version_count],
        };

        // Record operation start
        self.health.last_started.store(current_unix_nanos(), Ordering::Relaxed);
        let waiting_guard = self.health.waiting_guard();
        let metric_waiting_guard = self.metrics.waiting_guard();
        let started = Instant::now();

        // Execute the operation
        let result = self
            .disk
            .delete_versions_guarded_with_namespace_owner(volume, versions, opts, namespace_owner)
            .await;
        self.metrics.record_operation_latency("delete_versions", started.elapsed());
        self.record_batch_delete_error_metrics(&result);

        drop(waiting_guard);
        drop(metric_waiting_guard);
        let has_err = result.iter().any(|e| e.is_some());
        if !has_err {
            // Log success and decrement waiting counter
            self.health.record_operation_success(&self.endpoint(), "operation_success");
            self.metrics.record_mutation_success(DiskMetricMutation::Delete);
        }

        result
    }

    pub async fn get_current_disk_id(&self) -> Option<Uuid> {
        *self.disk_id.read().await
    }

    pub(crate) async fn settle_delete_transaction_with_namespace_owner(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        expected_fingerprint: crate::disk::DeleteRecoveryDigest,
        action: crate::disk::DeleteRecoveryAction,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<crate::disk::DeleteRecoveryInspection> {
        self.track_disk_health_mutation(
            "settle_delete_transaction",
            DiskMetricMutation::Delete,
            || {
                async {
                    self.disk
                        .delete_recovery_settle(volume, object, transaction, expected_fingerprint, action, namespace_owner)
                        .await
                }
                .boxed()
            },
            crate::disk::get_delete_recovery_timeout()?,
        )
        .await
    }

    pub(crate) fn has_clean_active_multipart_source(&self, upload_or_part_path: &str, part_path: bool) -> bool {
        !self.health.is_faulty()
            && !self.retired.is_cancelled()
            && self.disk.has_clean_active_multipart_source(upload_or_part_path, part_path)
    }

    pub(crate) fn check_active_multipart_source_matching_and_clean_part(
        &self,
        upload_path: &str,
        expected_data_dir: Option<uuid::Uuid>,
        expected_mod_time: Option<::time::OffsetDateTime>,
        part_number: usize,
    ) -> (bool, bool) {
        if self.health.is_faulty() || self.retired.is_cancelled() {
            return (false, false);
        }
        self.disk.check_active_multipart_source_matching_and_clean_part(
            upload_path,
            expected_data_dir,
            expected_mod_time,
            part_number,
        )
    }

    pub(crate) async fn try_publish_prepared_delete_local(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
    ) -> Result<
        Option<(
            crate::disk::DeleteRecoveryJournal,
            bool,
            bool,
            Option<super::local::delete_recovery::LocalPublishedDeleteState>,
        )>,
    > {
        self.track_disk_health_mutation(
            "settle_delete_transaction",
            DiskMetricMutation::Delete,
            || {
                async {
                    self.disk
                        .try_publish_prepared_delete_local_with_budget(
                            volume,
                            object,
                            transaction,
                            namespace_owner,
                            work_budget,
                            1,
                        )
                        .await
                }
                .boxed()
            },
            crate::disk::get_delete_recovery_timeout()?,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn try_finish_and_finalize_prepared_delete_local(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        journal: &crate::disk::DeleteRecoveryJournal,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
        published_state: Option<super::local::delete_recovery::LocalPublishedDeleteState>,
    ) -> Result<bool> {
        self.track_disk_health_mutation(
            "settle_delete_transaction",
            DiskMetricMutation::Delete,
            || {
                async {
                    self.disk
                        .try_finish_and_finalize_prepared_delete_local_with_budget(
                            volume,
                            object,
                            transaction,
                            journal,
                            namespace_owner,
                            work_budget,
                            published_state,
                        )
                        .await
                }
                .boxed()
            },
            crate::disk::get_delete_recovery_timeout()?,
        )
        .await
    }

    pub(crate) async fn try_publish_prepared_delete_batch(
        &self,
        volume: &str,
        items: &[crate::disk::PreparedDeleteBatchItem],
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
    ) -> Result<super::local::delete_recovery::PreparedDeleteBatchPublishOutcome> {
        self.track_disk_health_mutation(
            "settle_delete_transaction",
            DiskMetricMutation::Delete,
            || {
                async {
                    let work = self.disk.try_publish_prepared_delete_batch_local_with_budget(
                        volume,
                        items,
                        namespace_owner,
                        work_budget,
                    );
                    self.disk.observe_delete_batch("publish", items.len(), work).await
                }
                .boxed()
            },
            crate::disk::get_delete_recovery_timeout()?,
        )
        .await
    }

    pub(crate) async fn try_finish_and_finalize_prepared_delete_batch(
        &self,
        volume: &str,
        items: &[crate::disk::FinishPreparedDeleteBatchItem],
        namespace_owner: Option<Arc<dyn Send + Sync>>,
        work_budget: Option<Arc<crate::object_api::DeleteRecoveryWorkBudget>>,
        published_states: Vec<Option<super::local::delete_recovery::LocalPublishedDeleteState>>,
    ) -> Result<super::local::delete_recovery::PreparedDeleteBatchFinalizeOutcome> {
        self.track_disk_health_mutation(
            "settle_delete_transaction",
            DiskMetricMutation::Delete,
            || {
                async {
                    self.disk
                        .try_finish_and_finalize_prepared_delete_batch_local_with_budget(
                            volume,
                            items,
                            namespace_owner,
                            work_budget,
                            published_states,
                        )
                        .await
                }
                .boxed()
            },
            crate::disk::get_delete_recovery_timeout()?,
        )
        .await
    }

    /// Track disk health for an operation.
    /// This method should wrap disk operations to ensure health checking.
    pub async fn track_disk_health<T, F, Fut>(&self, operation: F, timeout_duration: Duration) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.track_disk_health_with_op("unknown", operation, timeout_duration).await
    }

    /// Cleanup latency includes waiting behind a node-wide execution budget,
    /// so a waiter deadline alone is not evidence that this disk is faulty.
    /// The active disk health probe retains its original timeout policy.
    async fn track_cleanup_mutation<T, F, Fut>(
        &self,
        op: &'static str,
        mutation: DiskMetricMutation,
        operation: F,
        timeout_duration: Duration,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        // Runtime initialization must not prevent control-plane release of
        // reader tokens. Disk I/O entries still propagate configuration errors.
        let action = if cleanup_runtime::enabled().unwrap_or(false) {
            TimeoutHealthAction::IgnoreFailure
        } else {
            TimeoutHealthAction::MarkFailure
        };
        self.track_disk_health_with_op_timeout_action_and_mutation(op, operation, timeout_duration, action, mutation)
            .await
    }

    async fn track_disk_health_mutation<T, F, Fut>(
        &self,
        op: &'static str,
        mutation: DiskMetricMutation,
        operation: F,
        timeout_duration: Duration,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.track_disk_health_with_op_timeout_action_and_mutation(
            op,
            operation,
            timeout_duration,
            TimeoutHealthAction::MarkFailure,
            mutation,
        )
        .await
    }

    pub async fn track_disk_health_with_op<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout_duration: Duration,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.track_disk_health_with_op_and_timeout_action(op, operation, timeout_duration, TimeoutHealthAction::MarkFailure)
            .await
    }

    async fn track_disk_health_with_op_and_timeout_action<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout_duration: Duration,
        timeout_health_action: TimeoutHealthAction,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.track_disk_health_with_op_timeout_action_and_mutation(
            op,
            operation,
            timeout_duration,
            timeout_health_action,
            DiskMetricMutation::None,
        )
        .await
    }

    async fn track_disk_health_with_op_timeout_action_and_mutation<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout_duration: Duration,
        timeout_health_action: TimeoutHealthAction,
        mutation: DiskMetricMutation,
    ) -> Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
            op,
            move |io_permit| async move {
                let _io_permit = io_permit;
                operation().await
            },
            timeout_duration,
            timeout_health_action,
            mutation,
        )
        .await
    }

    async fn track_disk_health_with_op_timeout_action_and_mutation_with_io_permit<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout_duration: Duration,
        timeout_health_action: TimeoutHealthAction,
        mutation: DiskMetricMutation,
    ) -> Result<T>
    where
        F: FnOnce(Option<crate::disk::io_admission::DiskIoPermit>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.with_native_resources(self.track_admitted_disk_operation(
            op,
            operation,
            DiskOperationTimeout::PerStage(timeout_duration),
            timeout_health_action,
            mutation,
        ))
        .await?
    }

    async fn track_admitted_disk_operation<T, F, Fut>(
        &self,
        op: &'static str,
        operation: F,
        timeout: DiskOperationTimeout,
        timeout_health_action: TimeoutHealthAction,
        mutation: DiskMetricMutation,
    ) -> Result<T>
    where
        F: FnOnce(Option<crate::disk::io_admission::DiskIoPermit>) -> Fut,
        Fut: std::future::Future<Output = Result<T>>,
    {
        self.metrics.record_operation_call(op);
        // Check if disk is faulty
        if self.health.is_faulty() {
            self.metrics.record_availability_error();
            warn!(
                event = EVENT_DISK_HEALTH_CHECK_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK,
                endpoint = %self.endpoint(),
                reason = "disk_marked_faulty",
                "Disk health check rejected operation because disk is marked faulty"
            );
            return Err(DiskError::FaultyDisk);
        }

        let completed_before = self.health.completed_ops();
        let started = Instant::now();

        #[cfg(test)]
        let timeout = if let DiskOperationTimeout::PerStage(duration) = timeout {
            if duration.is_zero() {
                timeout
            } else {
                DiskOperationTimeout::PerStage(
                    self.metrics
                        .operation_timeout_override
                        .lock()
                        .expect("test timeout lock")
                        .map_or(duration, |injected| duration.min(injected)),
                )
            }
        } else {
            timeout
        };

        // Bound concurrent blocking operations per local drive so a hung XFS mount
        // cannot accumulate unbounded Tokio blocking threads under traffic.
        // Fast path: avoid Tokio timer-wheel registration and deadline clock reads when a slot is free.
        let slot_permit = match self.in_flight_ops_gate.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(tokio::sync::TryAcquireError::Closed) => return Err(DiskError::FaultyDisk),
            Err(tokio::sync::TryAcquireError::NoPermits) => {
                let overall_deadline = timeout.deadline();
                let mut last_completed = completed_before;
                loop {
                    let remaining_budget =
                        overall_deadline.map(|deadline| deadline.saturating_duration_since(time::Instant::now()));
                    if remaining_budget.is_some_and(|rem| rem.is_zero()) {
                        break None;
                    }
                    let wait = remaining_budget.map_or(LOCAL_DISK_SLOT_ACQUIRE_STALL_TIMEOUT, |rem| {
                        rem.min(LOCAL_DISK_SLOT_ACQUIRE_STALL_TIMEOUT)
                    });
                    match time::timeout(wait, self.in_flight_ops_gate.clone().acquire_owned()).await {
                        Ok(Ok(permit)) => break Some(permit),
                        Ok(Err(_)) => return Err(DiskError::FaultyDisk),
                        Err(_) => {
                            let now_completed = self.health.completed_ops();
                            if now_completed > last_completed && !self.health.is_faulty() {
                                last_completed = now_completed;
                                continue;
                            }
                            break None;
                        }
                    }
                }
            }
        };
        let Some(slot_permit) = slot_permit else {
            self.metrics.record_operation_latency(op, started.elapsed());
            self.metrics.record_timeout_error();
            if timeout_health_action == TimeoutHealthAction::MarkFailure
                && self
                    .health
                    .mark_failure_unless_progressed(&self.endpoint(), "operation_slot_timeout", completed_before)
                    == Some(true)
            {
                self.spawn_recovery_monitor_if_needed();
            }
            counter!(
                "rustfs_drive_op_timeout_total",
                "endpoint" => self.endpoint().to_string(),
                "op" => op.to_string()
            )
            .increment(1);
            warn!(
                event = EVENT_DISK_HEALTH_CHECK_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_DISK,
                endpoint = %self.endpoint(),
                op,
                timeout_ms = started.elapsed().as_millis(),
                reason = "operation_slot_timeout",
                "Disk operation timed out waiting for local drive I/O slot"
            );
            return Err(DiskError::Timeout);
        };
        let mut slot_guard = DiskOpSlotGuard {
            permit: Some(slot_permit),
            started,
            completed: false,
            health: Arc::clone(&self.health),
            completed_before,
        };

        if self.health.is_faulty() {
            slot_guard.completed = true;
            self.metrics.record_availability_error();
            return Err(DiskError::FaultyDisk);
        }

        let run_operation = async {
            // Check if disk is stale inside the timeout so a hung filesystem cannot
            // bypass operation deadlines.
            self.check_disk_stale().await?;

            let io_permit = self.acquire_disk_io_permit().await?;

            // Record operation start
            self.health.last_started.store(current_unix_nanos(), Ordering::Relaxed);
            let _waiting_guard = self.health.waiting_guard();
            let _metric_waiting_guard = self.metrics.waiting_guard();
            let operation = observe_disk_operation(|| self.endpoint(), op, boxed_disk_operation(operation, io_permit));
            operation.await
        };

        // Raw discovery carries its original deadline through both admission
        // stages. Other operations retain their existing per-stage budgets.
        let result = match timeout {
            DiskOperationTimeout::PerStage(duration) if duration.is_zero() => Some(run_operation.await),
            DiskOperationTimeout::PerStage(duration) => time::timeout(duration, run_operation).await.ok(),
            DiskOperationTimeout::Deadline(deadline) if deadline <= time::Instant::now() => None,
            DiskOperationTimeout::Deadline(deadline) => time::timeout_at(deadline, run_operation).await.ok(),
        };

        match result {
            Some(operation_result) => {
                slot_guard.completed = true;
                self.metrics.record_operation_latency(op, started.elapsed());
                self.record_result_error_metrics(&operation_result);
                // Log success; the waiting guard balances every exit path.
                if operation_result.is_ok() {
                    super::remote_io_admission::record_progress();
                    self.health.record_operation_success(&self.endpoint(), "operation_success");
                    self.metrics.record_mutation_success(mutation);
                } else if let Err(ref err) = operation_result
                    && is_drive_domain_error_progress(err)
                {
                    self.health.record_domain_progress();
                }
                operation_result
            }
            None => {
                self.metrics.record_operation_latency(op, started.elapsed());
                self.metrics.record_timeout_error();
                // Timeout occurred; mark disk as potentially faulty only if no sibling I/O
                // completed while this operation was waiting.
                if timeout_health_action == TimeoutHealthAction::MarkFailure
                    && self
                        .health
                        .mark_failure_unless_progressed(&self.endpoint(), "operation_timeout", completed_before)
                        == Some(true)
                {
                    self.spawn_recovery_monitor_if_needed();
                }
                counter!(
                    "rustfs_drive_op_timeout_total",
                    "endpoint" => self.endpoint().to_string(),
                    "op" => op.to_string()
                )
                .increment(1);
                warn!(
                    event = EVENT_DISK_HEALTH_CHECK_FAILED,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_DISK,
                    endpoint = %self.endpoint(),
                    op,
                    timeout_ms = match timeout {
                        DiskOperationTimeout::PerStage(duration) => duration.as_millis(),
                        DiskOperationTimeout::Deadline(_) => started.elapsed().as_millis(),
                    },
                    reason = "operation_timeout",
                    "Disk operation timed out"
                );
                Err(DiskError::Timeout)
            }
        }
    }
}

#[async_trait::async_trait]
impl DiskAPI for LocalDiskWrapper {
    async fn list_multipart_index_roots(
        &self,
        bucket: &str,
        marker: Option<&str>,
    ) -> Result<crate::disk::multipart_index::MultipartIndexPage> {
        if self.health.is_faulty() {
            return Err(DiskError::FaultyDisk);
        }
        self.check_disk_stale().await?;
        self.disk.list_multipart_index_roots(bucket, marker).await
    }

    async fn supports_guarded_delete_versions(&self) -> Result<()> {
        // The local implementation shares this binary's capability. Availability
        // and disk identity remain mutation checks and write-quorum inputs.
        self.disk.supports_guarded_delete_versions().await
    }
    async fn delete_versions_guarded_recoverable(
        &self,
        volume: &str,
        versions: Vec<GuardedFileInfoVersions>,
        opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        self.delete_versions_guarded_with_namespace_owner(volume, versions, opts, None)
            .await
    }

    async fn delete_version_recoverable(
        &self,
        volume: &str,
        object: &str,
        file_info: FileInfo,
        force_del_marker: bool,
        mut opts: DeleteOptions,
    ) -> Result<()> {
        crate::disk::validate_delete_recovery_options(&opts)?;
        if object.starts_with('/') {
            return Err(DiskError::InvalidPath);
        }
        opts.recoverable_delete = true;
        self.delete_version(volume, object, file_info, force_del_marker, opts).await
    }
    async fn delete_versions_recoverable(
        &self,
        volume: &str,
        versions: Vec<FileInfoVersions>,
        mut opts: DeleteOptions,
    ) -> Vec<Option<DiskError>> {
        if let Err(err) = crate::disk::validate_delete_recovery_options(&opts) {
            return vec![Some(err); versions.len()];
        }
        if versions.iter().any(|version| version.name.starts_with('/')) {
            return vec![Some(DiskError::InvalidPath); versions.len()];
        }
        opts.recoverable_delete = true;
        self.delete_versions(volume, versions, opts).await
    }
    async fn has_delete_transaction_evidence(&self, volume: &str, object: &str) -> Result<bool> {
        self.track_disk_health_with_op(
            "has_delete_transaction_evidence",
            || async { self.disk.has_delete_transaction_evidence(volume, object).await },
            get_max_timeout_duration(),
        )
        .await
    }
    async fn discover_delete_transactions_bounded(
        &self,
        volume: &str,
        object: &str,
        max_entries: u32,
    ) -> Result<crate::disk::BoundedDeleteRecoveryDiscovery> {
        self.track_disk_health_with_op(
            "discover_delete_transactions",
            || async {
                self.disk
                    .discover_delete_transactions_bounded(volume, object, max_entries)
                    .await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn inspect_delete_transaction_bounded(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        max_entries: u32,
    ) -> Result<crate::disk::BoundedDeleteRecoveryInspection> {
        self.track_disk_health_with_op(
            "inspect_delete_transaction",
            || async {
                self.disk
                    .inspect_delete_transaction_bounded(volume, object, transaction, max_entries)
                    .await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn settle_delete_transaction_bounded(
        &self,
        volume: &str,
        request: crate::disk::BoundedDeleteRecoverySettlement,
        namespace_owner: Option<Arc<dyn Send + Sync>>,
    ) -> Result<crate::disk::BoundedDeleteRecoverySettlementReply> {
        self.track_disk_health_mutation(
            "settle_delete_transaction",
            DiskMetricMutation::Delete,
            || async {
                self.disk
                    .settle_delete_transaction_bounded(volume, request, namespace_owner)
                    .await
            },
            crate::disk::get_delete_recovery_timeout()?,
        )
        .await
    }

    async fn discover_delete_transactions(
        &self,
        volume: &str,
        object: Option<&str>,
        cursor: Option<crate::disk::DeleteRecoveryCursor>,
        limit: u32,
    ) -> Result<crate::disk::DeleteRecoveryPage> {
        if object.is_none() {
            return self.discover_raw_delete_transactions_page(volume, cursor, limit, None).await;
        }
        self.track_disk_health_with_op(
            "discover_delete_transactions",
            || async {
                self.disk
                    .discover_delete_transactions(volume, object, cursor.clone(), limit)
                    .await
            },
            get_max_timeout_duration(),
        )
        .await
    }
    async fn inspect_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
    ) -> Result<crate::disk::DeleteRecoveryInspection> {
        self.track_disk_health_with_op(
            "inspect_delete_transaction",
            || async { self.disk.inspect_delete_transaction(volume, object, transaction).await },
            get_max_timeout_duration(),
        )
        .await
    }
    async fn settle_delete_transaction(
        &self,
        volume: &str,
        object: &str,
        transaction: uuid::Uuid,
        expected_fingerprint: crate::disk::DeleteRecoveryDigest,
        action: crate::disk::DeleteRecoveryAction,
    ) -> Result<crate::disk::DeleteRecoveryInspection> {
        self.track_disk_health_mutation(
            "settle_delete_transaction",
            DiskMetricMutation::Delete,
            || async {
                self.disk
                    .settle_delete_transaction(volume, object, transaction, expected_fingerprint, action)
                    .await
            },
            crate::disk::get_delete_recovery_timeout()?,
        )
        .await
    }
    fn has_replacement_mount_lease(&self) -> bool {
        self.disk.has_replacement_mount_lease()
    }

    async fn read_metadata(&self, volume: &str, path: &str) -> Result<Bytes> {
        self.track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
            "read_metadata",
            |io_permit| async { self.disk.read_metadata_with_permit(volume, path, io_permit).await },
            get_drive_metadata_timeout(),
            self.scanner_timeout_health_action(),
            DiskMetricMutation::None,
        )
        .await
    }

    fn start_scan(&self) -> ScanGuard {
        self.disk.start_scan()
    }

    fn to_string(&self) -> String {
        self.disk.to_string()
    }

    async fn is_online(&self) -> bool {
        // A matching format does not make a handle usable while its I/O gate is faulty.
        // Reconnect must renew it even if its old recovery monitor has stopped.
        if self.is_faulty() {
            return false;
        }
        let Ok(Some(disk_id)) = self.get_disk_id().await else {
            return false;
        };

        // if disk_id is not set use the current disk_id
        if let Some(current_disk_id) = *self.disk_id.read().await {
            return current_disk_id == disk_id;
        } else {
            // if disk_id is not set, update the disk_id
            let _ = self.set_disk_id_internal(Some(disk_id)).await;
        }

        return true;
    }

    fn is_local(&self) -> bool {
        self.disk.is_local()
    }

    fn host_name(&self) -> String {
        self.disk.host_name()
    }

    fn endpoint(&self) -> Endpoint {
        self.disk.endpoint()
    }

    async fn close(&self) -> Result<()> {
        self.retired.cancel();
        self.stop_monitoring().await;
        self.disk.close().await
    }

    async fn get_disk_id(&self) -> Result<Option<Uuid>> {
        self.with_native_resources(self.get_disk_id_bounded(LOCAL_DISK_ID_PROBE_TIMEOUT, true))
            .await?
    }

    async fn set_disk_id(&self, id: Option<Uuid>) -> Result<()> {
        self.set_disk_id_internal(id).await
    }

    fn path(&self) -> PathBuf {
        self.disk.path()
    }

    fn get_disk_location(&self) -> DiskLocation {
        self.disk.get_disk_location()
    }

    async fn disk_info(&self, opts: &DiskInfoOptions) -> Result<DiskInfo> {
        if opts.noop && opts.metrics {
            self.metrics.record_operation_call("disk_info");
            let info = DiskInfo {
                metrics: self.metrics_snapshot(),
                ..Default::default()
            };
            if self.health.is_faulty() {
                self.metrics.record_availability_error();
                return Err(DiskError::FaultyDisk);
            }
            return Ok(info);
        }

        if self.health.is_faulty() {
            self.metrics.record_operation_call("disk_info");
            self.metrics.record_availability_error();
            return Err(DiskError::FaultyDisk);
        }

        // Fast path for cached `disk_info` (`!opts.fresh_capacity`, BUG-NEW-20):
        // `LocalDisk::disk_info` serves from its in-memory `disk_info_cache` without
        // blocking disk I/O. Running it through `in_flight_ops_gate` allowed 255 remote
        // peers' `disk_info` RPCs to saturate local I/O slots, hit 5s `operation_slot_timeout`,
        // and falsely mark healthy local drives `FaultyDisk` on 256-node / 4,096-drive clusters.
        if !opts.fresh_capacity {
            let started = time::Instant::now();
            self.metrics.record_operation_call("disk_info");
            let probe = async {
                self.with_native_resources(async {
                    self.check_disk_stale().await?;
                    #[cfg(test)]
                    if let Ok(delay) = DISK_INFO_PROBE_DELAY_FOR_TEST.try_with(|delay| *delay) {
                        tokio::time::sleep(delay).await;
                    }
                    let result = self.disk.disk_info(opts).await?;
                    if let Some(current_disk_id) = *self.disk_id.read().await
                        && Some(current_disk_id) != result.id
                    {
                        return Err(DiskError::DiskNotFound);
                    }
                    Ok(result)
                })
                .await?
            };
            let timeout = get_drive_disk_info_timeout();
            let result = if timeout.is_zero() {
                probe.await
            } else {
                match time::timeout(timeout, probe).await {
                    Ok(res) => res,
                    Err(_) => Err(DiskError::Timeout),
                }
            };
            self.metrics.record_operation_latency("disk_info", started.elapsed());
            self.record_result_error_metrics(&result);
            if result.is_ok() {
                self.health.record_operation_success(&self.endpoint(), "disk_info_cached");
            }
            return result.map(|mut info| {
                if opts.metrics {
                    info.metrics = self.metrics_snapshot();
                }
                info
            });
        }

        let result = self
            .track_disk_health_with_op_and_timeout_action(
                "disk_info",
                || async {
                    #[cfg(test)]
                    if let Ok(delay) = DISK_INFO_PROBE_DELAY_FOR_TEST.try_with(|delay| *delay) {
                        tokio::time::sleep(delay).await;
                    }
                    let result = self.disk.disk_info(opts).await?;

                    // Fresh capacity snapshots omit the disk ID; the stale-disk precheck above already verified it.
                    if !opts.fresh_capacity
                        && let Some(current_disk_id) = *self.disk_id.read().await
                        && Some(current_disk_id) != result.id
                    {
                        return Err(DiskError::DiskNotFound);
                    };

                    Ok(result)
                },
                get_drive_disk_info_timeout(),
                self.scanner_timeout_health_action(),
            )
            .await;

        result.map(|mut info| {
            if opts.metrics {
                info.metrics = self.metrics_snapshot();
            }
            info
        })
    }

    async fn bucket_creation_witness(&self, volume: &str) -> Result<Option<super::os::NativeBucketCreationWitness>> {
        self.track_disk_health_with_op(
            "bucket_creation_witness",
            || async { self.disk.bucket_creation_witness(volume).await },
            Duration::ZERO,
        )
        .await
    }

    async fn make_volume(&self, volume: &str) -> Result<()> {
        // Scoped heal must drain directory creation before releasing its lifecycle owner.
        let timeout = if crate::store::bucket_heal_scope(volume).is_some() {
            Duration::ZERO
        } else {
            get_max_timeout_duration()
        };
        self.track_disk_health_mutation(
            "make_volume",
            DiskMetricMutation::Write,
            || async { self.disk.make_volume(volume).await },
            timeout,
        )
        .await
    }

    async fn make_volumes(&self, volumes: Vec<&str>) -> Result<()> {
        self.track_disk_health_mutation(
            "make_volumes",
            DiskMetricMutation::Write,
            || async { self.disk.make_volumes(volumes).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn list_volumes(&self) -> Result<Vec<VolumeInfo>> {
        self.track_disk_health_with_op("list_volumes", || async { self.disk.list_volumes().await }, Duration::ZERO)
            .await
    }

    async fn stat_volume(&self, volume: &str) -> Result<VolumeInfo> {
        self.track_disk_health_with_op(
            "stat_volume",
            || async { self.disk.stat_volume(volume).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn delete_volume(&self, volume: &str, force_delete: bool) -> Result<()> {
        self.track_disk_health_mutation(
            "delete_volume",
            DiskMetricMutation::Delete,
            || async { self.disk.delete_volume(volume, force_delete).await },
            Duration::ZERO,
        )
        .await
    }

    async fn walk_dir<W: tokio::io::AsyncWrite + Unpin + Send>(&self, opts: WalkDirOptions, wr: &mut W) -> Result<()> {
        let mut observation = LocalWalkGuard::start();
        let mut writer = ObservedLocalWalkWriter {
            inner: wr,
            observation: &mut observation,
        };
        let timeout_duration = if opts.skip_total_timeout {
            Duration::ZERO
        } else {
            opts.timeout_duration().unwrap_or_else(get_drive_walkdir_timeout)
        };

        let result = with_disk_io_context(
            self.disk_walk_io_context(),
            self.track_disk_health_with_op_and_timeout_action(
                "walk_dir",
                || async { self.disk.walk_dir(opts, &mut writer).await },
                timeout_duration,
                // Listing/scanner backpressure should fail only the current walk, not poison drive health.
                TimeoutHealthAction::IgnoreFailure,
            ),
        )
        .await;
        observation.finish(result.is_ok());
        result
    }

    async fn delete_version(
        &self,
        volume: &str,
        path: &str,
        fi: FileInfo,
        force_del_marker: bool,
        opts: DeleteOptions,
    ) -> Result<()> {
        self.track_disk_health_mutation(
            "delete_version",
            DiskMetricMutation::Delete,
            || async { self.disk.delete_version(volume, path, fi, force_del_marker, opts).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn delete_versions(&self, volume: &str, versions: Vec<FileInfoVersions>, opts: DeleteOptions) -> Vec<Option<Error>> {
        self.delete_versions_with_namespace_owner(volume, versions, opts, None).await
    }

    async fn delete_paths(&self, volume: &str, paths: &[String]) -> Result<()> {
        #[cfg(test)]
        let observed = self
            .metrics
            .matching_multipart_cleanup("delete_paths", volume, paths.iter().map(String::as_str));
        let result = self
            .track_disk_health_mutation(
                "delete_paths",
                DiskMetricMutation::Delete,
                || async { self.disk.delete_paths(volume, paths).await },
                get_max_timeout_duration(),
            )
            .await;
        #[cfg(test)]
        if let Some(scope) = observed {
            scope.delete_paths_returns.fetch_add(1, Ordering::Release);
        }
        result
    }

    async fn acquire_snapshot_lease(&self, volume: &str, path: &str) -> Result<SnapshotLeaseToken> {
        self.track_disk_health_with_op(
            "acquire_snapshot_lease",
            || async { self.disk.acquire_snapshot_lease(volume, path).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn release_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> Result<()> {
        // Quota fence release is control-plane work and may wait for in-flight
        // mutations. Keep its original waiter lifecycle instead of creating
        // detached cleanup tasks for repeated fence-release RPCs.
        if volume == super::RUSTFS_META_BUCKET && super::is_quota_mutation_fence_path(path) {
            return self
                .track_disk_health_with_op(
                    "release_snapshot_lease",
                    || async { self.disk.release_snapshot_lease(volume, path, token).await },
                    get_max_timeout_duration(),
                )
                .await;
        }
        self.track_cleanup_mutation(
            "release_snapshot_lease",
            DiskMetricMutation::None,
            || async {
                if self.disk.release_snapshot_lease_without_cleanup(volume, path, token).await {
                    return Ok(());
                }
                if !cleanup_runtime::enabled().unwrap_or(false) {
                    // The raw release removes the token before trying the
                    // reclaim budget. Initialization failure therefore keeps
                    // the cleanup intent and data, without leaking a reader
                    // or falling back to unbudgeted filesystem deletion.
                    return self.disk.release_snapshot_lease(volume, path, token).await;
                }
                let disk = self.disk.clone();
                let volume = volume.to_owned();
                let path = path.to_owned();
                cleanup_runtime::release_lease(async move { disk.release_snapshot_lease(&volume, &path, token).await }).await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn renew_snapshot_lease(&self, volume: &str, path: &str, token: SnapshotLeaseToken) -> Result<SnapshotLeaseToken> {
        self.track_disk_health_with_op(
            "renew_snapshot_lease",
            || async { self.disk.renew_snapshot_lease(volume, path, token).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn delete_data_dir(&self, volume: &str, path: &str, opts: DeleteOptions) -> Result<DataDirDeleteStatus> {
        let scope = crate::store::bucket_heal_scope(volume);
        if let Some(scope) = &scope {
            scope.check()?;
        }
        let timeout = if scope.is_some() {
            Duration::ZERO
        } else {
            get_max_timeout_duration()
        };
        self.track_cleanup_mutation(
            "delete_data_dir",
            DiskMetricMutation::Delete,
            || async {
                if !cleanup_runtime::enabled()? {
                    return self.disk.delete_data_dir(volume, path, opts).await;
                }
                let disk = self.disk.clone();
                let volume = volume.to_owned();
                let path = path.to_owned();
                cleanup_runtime::disk_operation(async move {
                    let _scope = scope;
                    disk.delete_data_dir(&volume, &path, opts).await
                })
                .await
            },
            timeout,
        )
        .await
    }

    async fn write_metadata(&self, org_volume: &str, volume: &str, path: &str, fi: FileInfo) -> Result<()> {
        let scope = crate::store::bucket_heal_scope(volume);
        if let Some(scope) = &scope {
            scope.check()?;
        }
        let timeout = if scope.is_some() {
            Duration::ZERO
        } else {
            get_max_timeout_duration()
        };
        self.track_disk_health_mutation(
            "write_metadata",
            DiskMetricMutation::Write,
            || async { self.disk.write_metadata(org_volume, volume, path, fi).await },
            timeout,
        )
        .await
    }

    async fn update_metadata(&self, volume: &str, path: &str, fi: FileInfo, opts: &UpdateMetadataOpts) -> Result<()> {
        self.track_disk_health_mutation(
            "update_metadata",
            DiskMetricMutation::Write,
            || async { self.disk.update_metadata(volume, path, fi, opts).await },
            get_max_timeout_duration(),
        )
        .await
    }

    #[track_caller]
    async fn read_version(
        &self,
        org_volume: &str,
        volume: &str,
        path: &str,
        version_id: &str,
        opts: &ReadOptions,
    ) -> Result<FileInfo> {
        let operation = self.track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
            "read_version",
            |io_permit| async move {
                with_disk_io_permit(io_permit, self.disk.read_version(org_volume, volume, path, version_id, opts)).await
            },
            get_max_timeout_duration(),
            TimeoutHealthAction::MarkFailure,
            DiskMetricMutation::None,
        );
        #[cfg(feature = "diagnostic-read-version-caller")]
        {
            if crate::cluster::rpc::runtime_sources::current_read_version_request_caller().is_some() {
                operation.await
            } else {
                let caller = crate::cluster::rpc::runtime_sources::read_version_request_caller_from_location(
                    std::panic::Location::caller().file(),
                );
                crate::cluster::rpc::runtime_sources::with_read_version_request_caller(caller, operation).await
            }
        }
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        operation.await
    }

    async fn read_xl(&self, volume: &str, path: &str, read_data: bool) -> Result<RawFileInfo> {
        self.track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
            "read_xl",
            |io_permit| async move { with_disk_io_permit(io_permit, self.disk.read_xl(volume, path, read_data)).await },
            get_max_timeout_duration(),
            TimeoutHealthAction::MarkFailure,
            DiskMetricMutation::None,
        )
        .await
    }

    async fn rename_data(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        self.rename_data_borrowed(src_volume, src_path, &fi, dst_volume, dst_path)
            .await
    }

    async fn rename_data_with_pool_meta_cas(
        &self,
        src_volume: &str,
        src_path: &str,
        fi: FileInfo,
        dst_volume: &str,
        dst_path: &str,
    ) -> Result<RenameDataResp> {
        if dst_volume != super::RUSTFS_META_BUCKET
            || dst_path != "pool.bin"
            || !rustfs_utils::http::metadata_compat::contains_key_str(&fi.metadata, super::POOL_META_NATIVE_CAS_METADATA_SUFFIX)
        {
            return Err(DiskError::UnsupportedDisk);
        }
        self.rename_data_borrowed(src_volume, src_path, &fi, dst_volume, dst_path)
            .await
    }

    async fn undo_pool_meta_write(&self, volume: &str, path: &str, fi: FileInfo, opts: DeleteOptions) -> Result<()> {
        if volume != super::RUSTFS_META_BUCKET
            || path != "pool.bin"
            || !opts.undo_write
            || !rustfs_utils::http::metadata_compat::contains_key_str(&fi.metadata, super::POOL_META_NATIVE_CAS_METADATA_SUFFIX)
        {
            return Err(DiskError::UnsupportedDisk);
        }
        self.undo_write_with_namespace_owner(volume, path, fi, opts, None).await
    }

    async fn pool_meta_native_recovery(
        &self,
        request: super::PoolMetaNativeRecoveryRequest,
    ) -> Result<super::PoolMetaNativeRecoveryResponse> {
        let mutation = matches!(&request, super::PoolMetaNativeRecoveryRequest::Apply { .. });
        let operation = self.clone();
        let owner = mutation.then(|| Arc::new(()) as Arc<dyn Send + Sync>);
        run_owned_mutation(owner, move || async move {
            operation
                .track_disk_health_mutation(
                    "pool_meta_native_recovery",
                    if mutation {
                        DiskMetricMutation::Write
                    } else {
                        DiskMetricMutation::None
                    },
                    || async { operation.disk.pool_meta_native_recovery(request).await },
                    if mutation {
                        Duration::ZERO
                    } else {
                        get_max_timeout_duration()
                    },
                )
                .await
        })
        .await
    }

    async fn recover_multipart_source(
        &self,
        request: super::multipart_source::MultipartSourceRequest,
    ) -> Result<super::multipart_source::MultipartSourceResponse> {
        self.recover_multipart_source_with_namespace_owner(request, None).await
    }

    async fn recover_multipart_source_v2(
        &self,
        request: super::multipart_source::MultipartSourceV2Request,
    ) -> Result<super::multipart_source::MultipartSourceV2Response> {
        self.recover_multipart_source_v2_with_namespace_owner(request, None).await
    }

    async fn list_dir(&self, origvolume: &str, volume: &str, dir_path: &str, count: i32) -> Result<Vec<String>> {
        self.track_disk_health_with_op_and_timeout_action(
            "list_dir",
            || async { self.disk.list_dir(origvolume, volume, dir_path, count).await },
            get_drive_list_dir_timeout(),
            self.scanner_timeout_health_action(),
        )
        .await
    }

    async fn read_file(&self, volume: &str, path: &str) -> Result<crate::disk::FileReader> {
        self.track_disk_health_with_op(
            "read_file",
            || async {
                let reader = self.disk.read_file(volume, path).await?;
                Ok(Box::new(AdmissionReader::new(reader, self.io_admission.clone(), self.disk_io_context()))
                    as crate::disk::FileReader)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn read_file_stream(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<crate::disk::FileReader> {
        self.track_disk_health_with_op(
            "read_file_stream",
            || async {
                let reader = self.disk.read_file_stream(volume, path, offset, length).await?;
                Ok(Box::new(AdmissionReader::new(reader, self.io_admission.clone(), self.disk_io_context()))
                    as crate::disk::FileReader)
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn read_file_stream_chunks(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
    ) -> Result<Option<rustfs_rio::ChunkReaderBox>> {
        self.track_disk_health_with_op(
            "read_file_stream_chunks",
            || async {
                let reader = self.disk.read_file_stream_chunks(volume, path, offset, length).await?;
                Ok(reader.map(|reader| {
                    Box::new(AdmissionReader::new(
                        BoxedChunkReader(reader),
                        self.io_admission.clone(),
                        self.disk_io_context(),
                    )) as rustfs_rio::ChunkReaderBox
                }))
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn read_file_mmap_copy(&self, volume: &str, path: &str, offset: usize, length: usize) -> Result<bytes::Bytes> {
        self.track_disk_health_with_op(
            "read_file_mmap_copy",
            || async { self.disk.read_file_mmap_copy(volume, path, offset, length).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn read_file_mmap_copy_with_metrics(
        &self,
        volume: &str,
        path: &str,
        offset: usize,
        length: usize,
        metrics: Option<MmapCopyStageMetrics>,
    ) -> Result<bytes::Bytes> {
        self.track_disk_health_with_op(
            "read_file_mmap_copy_with_metrics",
            || async {
                self.disk
                    .read_file_mmap_copy_with_metrics(volume, path, offset, length, metrics)
                    .await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn append_file(&self, volume: &str, path: &str) -> Result<crate::disk::FileWriter> {
        let writer = self
            .track_disk_health_with_op("append_file", || async { self.disk.append_file(volume, path).await }, Duration::ZERO)
            .await?;
        Ok(Box::new(SlowDiskWriter::new(writer, self.endpoint())))
    }

    async fn append_file_synced(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        self.track_disk_health_mutation(
            "append_file_synced",
            DiskMetricMutation::Write,
            || async { self.disk.append_file_synced(volume, path, data).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn create_file(&self, origvolume: &str, volume: &str, path: &str, file_size: i64) -> Result<crate::disk::FileWriter> {
        let writer = self
            .track_disk_health_mutation(
                "create_file",
                DiskMetricMutation::Write,
                || async { self.disk.create_file(origvolume, volume, path, file_size).await },
                Duration::ZERO,
            )
            .await?;
        Ok(Box::new(SlowDiskWriter::new(writer, self.endpoint())))
    }

    async fn create_file_with_cache_reclaim(
        &self,
        origvolume: &str,
        volume: &str,
        path: &str,
        file_size: i64,
        reclaim_cache_on_close: bool,
    ) -> Result<crate::disk::FileWriter> {
        let writer = self
            .track_disk_health_mutation(
                "create_file",
                DiskMetricMutation::Write,
                || async {
                    self.disk
                        .create_file_with_cache_reclaim(origvolume, volume, path, file_size, reclaim_cache_on_close)
                        .await
                },
                Duration::ZERO,
            )
            .await?;
        Ok(Box::new(SlowDiskWriter::new(writer, self.endpoint())))
    }

    async fn rename_file(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        self.track_disk_health_mutation(
            "rename_file",
            DiskMetricMutation::Write,
            || async { self.disk.rename_file(src_volume, src_path, dst_volume, dst_path).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn rename_part(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str, meta: Bytes) -> Result<()> {
        self.track_disk_health_mutation(
            "rename_part",
            DiskMetricMutation::Write,
            || async { self.disk.rename_part(src_volume, src_path, dst_volume, dst_path, meta).await },
            get_drive_metadata_timeout(),
        )
        .await
    }

    async fn rename_file_durable(&self, src_volume: &str, src_path: &str, dst_volume: &str, dst_path: &str) -> Result<()> {
        self.track_disk_health_mutation(
            "rename_file",
            DiskMetricMutation::Write,
            || async {
                self.disk
                    .rename_file_durable(src_volume, src_path, dst_volume, dst_path)
                    .await
            },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn prepare_part_transaction(
        &self,
        src_volume: &str,
        src_path: &str,
        dst_volume: &str,
        dst_path: &str,
        meta: Bytes,
    ) -> Result<()> {
        self.track_disk_health_mutation(
            "prepare_part_transaction",
            DiskMetricMutation::Write,
            || async {
                self.disk
                    .prepare_part_transaction(src_volume, src_path, dst_volume, dst_path, meta)
                    .await
            },
            get_drive_metadata_timeout(),
        )
        .await
    }

    async fn settle_part_transaction(&self, volume: &str, path: &str, action: crate::disk::PartTransactionAction) -> Result<()> {
        self.track_disk_health_mutation(
            "settle_part_transaction",
            DiskMetricMutation::Write,
            || async { self.disk.settle_part_transaction(volume, path, action).await },
            get_drive_metadata_timeout(),
        )
        .await
    }

    async fn delete(&self, volume: &str, path: &str, opt: DeleteOptions) -> Result<()> {
        #[cfg(test)]
        let observed = self
            .metrics
            .matching_multipart_cleanup("delete", volume, std::iter::once(path));
        let result = self
            .track_cleanup_mutation(
                "delete",
                DiskMetricMutation::Delete,
                || async { self.cleanup_delete(volume, path, opt, None).await },
                get_max_timeout_duration(),
            )
            .await;
        #[cfg(test)]
        if let Some(scope) = observed {
            scope.delete_returns.fetch_add(1, Ordering::Release);
        }
        result
    }

    async fn verify_file(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        self.track_disk_health_with_op("verify_file", || async { self.disk.verify_file(volume, path, fi).await }, Duration::ZERO)
            .await
    }

    async fn check_parts(&self, volume: &str, path: &str, fi: &FileInfo) -> Result<CheckPartsResp> {
        self.track_disk_health_with_op("check_parts", || async { self.disk.check_parts(volume, path, fi).await }, Duration::ZERO)
            .await
    }

    async fn read_parts(&self, bucket: &str, paths: &[String]) -> Result<Vec<ObjectPartInfo>> {
        self.track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
            "read_parts",
            |io_permit| async move { with_disk_io_permit(io_permit, self.disk.read_parts(bucket, paths)).await },
            Duration::ZERO,
            TimeoutHealthAction::MarkFailure,
            DiskMetricMutation::None,
        )
        .await
    }

    async fn read_multiple(&self, req: ReadMultipleReq) -> Result<Vec<ReadMultipleResp>> {
        self.track_disk_health_with_op("read_multiple", || async { self.disk.read_multiple(req).await }, Duration::ZERO)
            .await
    }

    async fn write_all(&self, volume: &str, path: &str, data: Bytes) -> Result<()> {
        let cleanup = path.rsplit('/').next() == Some(cleanup_runtime::OLD_DATA_CLEANUP_RECEIPT_FILE);
        self.track_disk_health_with_op_timeout_action_and_mutation(
            "write_all",
            || async {
                if !cleanup || !cleanup_runtime::enabled()? {
                    return self.disk.write_all(volume, path, data).await;
                }
                let disk = self.disk.clone();
                let volume = volume.to_owned();
                let path = path.to_owned();
                cleanup_runtime::disk_operation(async move { disk.write_all(&volume, &path, data).await }).await
            },
            get_max_timeout_duration(),
            if cleanup && cleanup_runtime::enabled()? {
                TimeoutHealthAction::IgnoreFailure
            } else {
                TimeoutHealthAction::MarkFailure
            },
            DiskMetricMutation::Write,
        )
        .await
    }

    async fn write_format_control(&self, path: &str, data: Bytes) -> Result<()> {
        self.track_disk_health_mutation(
            "write_format_control",
            DiskMetricMutation::Write,
            || async { self.disk.write_format_control(path, data).await },
            get_max_timeout_duration(),
        )
        .await
    }

    async fn compare_and_update_file(
        &self,
        volume: &str,
        path: &str,
        expected: Option<Bytes>,
        replacement: Option<Bytes>,
    ) -> Result<crate::disk::ConditionalFileUpdate> {
        let mut operation_started = false;
        let result = self
            .track_disk_health_mutation(
                "compare_and_update_file",
                DiskMetricMutation::Write,
                || {
                    operation_started = true;
                    self.disk.compare_and_update_file(volume, path, expected, replacement)
                },
                get_max_timeout_duration(),
            )
            .await;

        result.map_err(|error| {
            // Rejections from resource admission, disk health and the stale
            // ID check precede this closure. Once it runs, only the native CAS
            // can prove that an error happened before publication.
            if !operation_started && super::local::SCOPED_CONDITIONAL_FILE_UPDATE.try_with(|_| ()).is_ok() {
                DiskError::Io(DiskError::conditional_file_not_committed(error.into()))
            } else {
                error
            }
        })
    }

    async fn read_all(&self, volume: &str, path: &str) -> Result<Bytes> {
        self.track_disk_health_with_op(
            "read_all",
            || async { self.disk.read_all(volume, path).await },
            get_max_timeout_duration(),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::disk::endpoint::Endpoint;
    use crate::disk::format::FormatV3;
    use crate::disk::health_state::RuntimeDriveHealthState;
    use crate::disk::{FORMAT_CONFIG_FILE, RUSTFS_META_BUCKET};
    use std::{
        io,
        panic::{AssertUnwindSafe, catch_unwind},
        pin::Pin,
        task::{Context, Poll},
    };
    use tokio::io::AsyncWriteExt;
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone, Default)]
    struct SlowOperationLogs(Arc<std::sync::Mutex<Vec<u8>>>);

    impl SlowOperationLogs {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().expect("log buffer should not be poisoned").clone()).expect("logs should be UTF-8")
        }
    }

    impl io::Write for SlowOperationLogs {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0
                .lock()
                .expect("log buffer should not be poisoned")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SlowOperationLogs {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    #[tokio::test]
    async fn multipart_cleanup_completion_receipts_are_path_volume_operation_and_return_scoped() {
        let dir = tempfile::tempdir().expect("cleanup receipt disk root");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 disk root")).expect("local endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("actual local disk"));
        let wrapper = LocalDiskWrapper::new(disk.clone(), false);
        let path = format!("{}/{}", "a".repeat(64), Uuid::new_v4());
        let scope = wrapper.observe_multipart_cleanup_for_test(&path);
        let source = disk
            .get_object_path_for_io(super::super::RUSTFS_META_MULTIPART_BUCKET, &path)
            .expect("exact source root");
        std::fs::create_dir_all(&source).expect("actual orphan upload root");
        std::fs::write(source.join("part.1.meta"), b"selected part record").expect("actual selected cleanup child");
        std::fs::write(source.join("sentinel"), b"retained root child").expect("actual root child");
        let recursive = DeleteOptions {
            recursive: true,
            ..Default::default()
        };
        let tmp = disk
            .get_object_path_for_io(super::super::RUSTFS_META_TMP_BUCKET, &path)
            .expect("same spelling in TMP");
        std::fs::create_dir_all(&tmp).expect("actual old TMP cleanup");
        wrapper
            .delete(super::super::RUSTFS_META_TMP_BUCKET, &path, recursive.clone())
            .await
            .expect("actual unrelated TMP deletion returns");
        assert_eq!(scope.completed("delete"), 0, "old TMP completion cannot credit the MPI phase");
        let sibling = format!("{}/{}", "a".repeat(64), Uuid::new_v4());
        let sibling_root = disk
            .get_object_path_for_io(super::super::RUSTFS_META_MULTIPART_BUCKET, &sibling)
            .expect("different upload");
        std::fs::create_dir_all(&sibling_root).expect("actual different upload root");
        wrapper
            .delete(super::super::RUSTFS_META_MULTIPART_BUCKET, &sibling, recursive.clone())
            .await
            .expect("actual unrelated upload deletion returns");
        assert_eq!(scope.completed("delete"), 0, "another upload cannot credit the observed phase");
        assert_eq!(
            wrapper
                .read_all(super::super::RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/part.1.meta"))
                .await
                .expect("actual same-scope read"),
            Bytes::from_static(b"selected part record")
        );
        assert_eq!(scope.completed("read_all"), 0);
        assert_eq!(scope.completed("delete_paths"), 0, "other operations do not credit cleanup");
        wrapper
            .delete_paths(super::super::RUSTFS_META_MULTIPART_BUCKET, &[])
            .await
            .expect("empty actual cleanup returns");
        assert_eq!(scope.completed("delete_paths"), 0, "empty cleanup has no scoped part observation");
        std::fs::write(source.join("obsolete"), b"old child").expect("actual obsolete source child");
        wrapper
            .delete(
                super::super::RUSTFS_META_MULTIPART_BUCKET,
                &format!("{path}/obsolete"),
                DeleteOptions::default(),
            )
            .await
            .expect("actual same-upload child deletion returns");
        assert_eq!(scope.completed("delete"), 0, "a descendant delete cannot credit upload-root cleanup");
        wrapper
            .delete_paths(super::super::RUSTFS_META_MULTIPART_BUCKET, &[format!("{path}/part.1.meta")])
            .await
            .expect("actual selected source child deletion returns");
        assert_eq!(scope.completed("delete_paths"), 1);
        assert_eq!(scope.completed("delete"), 0, "part cleanup cannot credit root cleanup");
        let admission = wrapper.disk_id.write().await;
        {
            let cancelled = wrapper.delete(super::super::RUSTFS_META_MULTIPART_BUCKET, &path, recursive.clone());
            tokio::pin!(cancelled);
            assert!(futures::poll!(&mut cancelled).is_pending());
            assert_eq!(
                wrapper.metrics_snapshot().total_waiting,
                0,
                "the real wrapper is still in stale-check admission"
            );
            assert_eq!(scope.completed("delete"), 0);
        }
        drop(admission);
        assert_eq!(scope.completed("delete"), 0, "cancelled wrappers cannot fabricate a return receipt");
        assert!(source.exists());
        let admission = wrapper.disk_id.write().await;
        let deletion = wrapper.delete(super::super::RUSTFS_META_MULTIPART_BUCKET, &path, recursive);
        tokio::pin!(deletion);
        assert!(futures::poll!(&mut deletion).is_pending());
        assert_eq!(scope.completed("delete"), 0, "a pending real delete has not returned");
        drop(admission);
        deletion.await.expect("actual exact-source root deletion returns");
        assert_eq!(scope.completed("delete"), 1);
        assert_eq!(scope.completed("delete_paths"), 1);
        assert!(!source.exists(), "the receipt follows the real destructive operation");
    }

    #[tokio::test(start_paused = true)]
    async fn slow_disk_operation_warns_once_while_pending_and_preserves_result() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("path should be UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        let logs = SlowOperationLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let _interest = crate::test_tracing::pin_callsite_interest_for_test();
        let (release, wait) = tokio::sync::oneshot::channel();
        let operation = wrapper.track_disk_health_with_op(
            "rename_data",
            || async { wait.await.expect("operation should be released") },
            Duration::ZERO,
        );
        tokio::pin!(operation);
        assert!(futures::poll!(&mut operation).is_pending());
        time::advance(SLOW_DISK_OPERATION_THRESHOLD - Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut operation).is_pending());
        assert!(
            !logs.contents().contains("disk_operation_slow") && !logs.contents().contains("WARN"),
            "normal disk latency should not warn: {}",
            logs.contents()
        );
        time::advance(Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut operation).is_pending());
        let warning = logs.contents();
        assert!(warning.contains("WARN"));
        assert!(warning.contains("event=\"disk_operation_slow\""));
        assert!(warning.contains("state=\"pending\""));
        assert!(warning.contains(&format!("endpoint={endpoint}")));
        assert!(warning.contains("op=\"rename_data\""));
        assert!(warning.contains("elapsed_ms=5000"));
        time::advance(Duration::from_secs(120)).await;
        assert!(futures::poll!(&mut operation).is_pending(), "warning must not cancel the disk operation");
        assert_eq!(logs.contents(), warning, "a pending operation should warn only once");
        release
            .send(Err::<(), _>(DiskError::FileAccessDenied))
            .expect("operation should still be alive");
        assert_eq!(operation.await, Err(DiskError::FileAccessDenied));
        assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
        assert_eq!(wrapper.metrics_snapshot().total_waiting, 0);

        let timed = wrapper.track_disk_health_with_op(
            "write_all",
            std::future::pending::<Result<()>>,
            SLOW_DISK_OPERATION_THRESHOLD + Duration::from_secs(1),
        );
        tokio::pin!(timed);
        assert!(futures::poll!(&mut timed).is_pending());
        time::advance(SLOW_DISK_OPERATION_THRESHOLD).await;
        assert!(futures::poll!(&mut timed).is_pending());
        assert_eq!(logs.contents().matches(EVENT_DISK_OPERATION_SLOW).count(), 2);
        assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
        time::advance(Duration::from_secs(1)).await;
        assert_eq!(
            timed.await,
            Err(DiskError::Timeout),
            "existing timeout must still apply after the warning"
        );
        assert_eq!(wrapper.metrics_snapshot().total_errors_timeout, 1);
        assert_eq!(wrapper.metrics_snapshot().total_waiting, 0);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_disk_operation_fast_path_is_silent_and_does_not_resolve_endpoint() {
        let logs = SlowOperationLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let _interest = crate::test_tracing::pin_callsite_interest_for_test();
        for delay in [Duration::ZERO, SLOW_DISK_OPERATION_THRESHOLD] {
            let result =
                observe_disk_operation(|| panic!("completed operation should not clone its endpoint"), "write_all", async {
                    if !delay.is_zero() {
                        time::sleep(delay).await;
                    }
                    Ok::<_, DiskError>(17)
                })
                .await;
            assert_eq!(result, Ok(17));
        }
        assert!(logs.contents().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn slow_disk_diagnostics_are_bypassed_when_warnings_are_disabled() {
        let _subscriber = tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default());
        let endpoint = Endpoint::try_from("/slow-disk").expect("endpoint should parse");
        let mut writer = SlowDiskWriter::new(Box::new(PendingWriter), endpoint);
        {
            let write = writer.write(b"bytes");
            tokio::pin!(write);
            assert!(futures::poll!(&mut write).is_pending());
        }
        assert!(writer.timer.is_none(), "disabled warnings should not allocate a stream timer");
        let result = observe_disk_operation(|| panic!("disabled warnings should not resolve endpoints"), "write_all", async {
            time::sleep(SLOW_DISK_OPERATION_THRESHOLD * 2).await;
            17
        })
        .await;
        assert_eq!(result, 17);
    }

    #[tokio::test(start_paused = true)]
    async fn slow_disk_writer_preserves_vectored_bytes_and_warns_once_while_blocked() {
        let endpoint = Endpoint::try_from("/slow-disk").expect("endpoint should parse");
        let logs = SlowOperationLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let _interest = crate::test_tracing::pin_callsite_interest_for_test();
        let (stream, mut receiver) = tokio::io::duplex(1);
        let mut writer = SlowDiskWriter::new(Box::new(stream), endpoint.clone());
        writer.write_all(b"a").await.expect("first byte should fit in the buffer");
        assert!(writer.timer.is_none(), "ready writes should not allocate a timer");
        assert!(logs.contents().is_empty());
        let mut received = [0; 1];
        {
            let bufs = [io::IoSlice::new(b"b"), io::IoSlice::new(b"c")];
            let write = writer.write_vectored(&bufs);
            tokio::pin!(write);
            assert!(futures::poll!(&mut write).is_pending());
            time::advance(SLOW_DISK_OPERATION_THRESHOLD).await;
            assert!(futures::poll!(&mut write).is_pending());
            assert!(logs.contents().contains("op=\"write_vectored\""));
            time::advance(SLOW_DISK_OPERATION_THRESHOLD).await;
            assert!(futures::poll!(&mut write).is_pending());
            assert_eq!(logs.contents().matches(EVENT_DISK_OPERATION_SLOW).count(), 1);
            tokio::io::AsyncReadExt::read_exact(&mut receiver, &mut received)
                .await
                .expect("buffered byte should be readable");
            assert_eq!(received, *b"a");
            assert_eq!(write.await.expect("blocked write should finish when capacity returns"), 1);
        }
        tokio::io::AsyncReadExt::read_exact(&mut receiver, &mut received)
            .await
            .expect("written byte should be readable");
        assert_eq!(received, *b"b");

        drop(receiver);
        let err = writer.write_all(b"d").await.expect_err("closed receiver should fail writes");
        assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
    }

    #[tokio::test]
    async fn slow_disk_writer_preserves_full_vectored_write_and_capability() {
        let endpoint = Endpoint::try_from("/slow-disk").expect("endpoint should parse");
        let (stream, mut receiver) = tokio::io::duplex(64);
        let vectored = stream.is_write_vectored();
        let mut writer = SlowDiskWriter::new(Box::new(stream), endpoint);
        assert_eq!(writer.is_write_vectored(), vectored);
        let bufs = [io::IoSlice::new(b"hash"), io::IoSlice::new(b"data")];
        assert_eq!(writer.write_vectored(&bufs).await.expect("vectored write should succeed"), 8);
        writer.shutdown().await.expect("shutdown should succeed");
        let mut received = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut receiver, &mut received)
            .await
            .expect("all bytes should be readable");
        assert_eq!(received, b"hashdata");
        assert!(writer.timer.is_none());
    }

    struct StalledWriter(Arc<AtomicBool>);

    impl AsyncWrite for StalledWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            if self.0.load(Ordering::Relaxed) {
                Poll::Ready(Ok(buf.len()))
            } else {
                Poll::Pending
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            if self.0.load(Ordering::Relaxed) {
                Poll::Ready(Ok(()))
            } else {
                Poll::Pending
            }
        }

        fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            self.poll_flush(cx)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn slow_disk_writer_warns_for_write_flush_and_shutdown_and_rearms_after_progress() {
        let endpoint = Endpoint::try_from("/slow-disk").expect("endpoint should parse");
        let logs = SlowOperationLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(logs.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let _subscriber = tracing::subscriber::set_default(subscriber);
        let _interest = crate::test_tracing::pin_callsite_interest_for_test();
        let ready = Arc::new(AtomicBool::new(false));
        let mut writer = SlowDiskWriter::new(Box::new(StalledWriter(Arc::clone(&ready))), endpoint);
        for (index, op) in ["write", "flush", "shutdown"].into_iter().enumerate() {
            ready.store(false, Ordering::Relaxed);
            let operation = async {
                match op {
                    "write" => writer.write_all(b"bytes").await,
                    "flush" => writer.flush().await,
                    "shutdown" => writer.shutdown().await,
                    _ => unreachable!("only write operations are tested"),
                }
            };
            tokio::pin!(operation);
            assert!(futures::poll!(&mut operation).is_pending());
            time::advance(SLOW_DISK_OPERATION_THRESHOLD).await;
            assert!(futures::poll!(&mut operation).is_pending());
            assert!(logs.contents().contains(&format!("op=\"{op}\"")));
            assert_eq!(logs.contents().matches(EVENT_DISK_OPERATION_SLOW).count(), index + 1);
            ready.store(true, Ordering::Relaxed);
            operation.await.expect("warning should not prevent operation completion");
        }
        assert!(writer.pending.is_none());
    }

    struct DropProbe(Arc<std::sync::atomic::AtomicUsize>);

    impl Drop for DropProbe {
        fn drop(&mut self) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        }
    }

    struct StalledMetacacheWriter {
        entered: Arc<tokio::sync::Notify>,
    }

    impl AsyncWrite for StalledMetacacheWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<io::Result<usize>> {
            self.entered.notify_one();
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    async fn delete_residue_cursor_replays_page_after_failed_identity_recheck() {
        let (root, wrapper, id) = formatted_identity_probe_wrapper().await;
        wrapper.make_volume("bucket").await.expect("create bucket");
        for object in ["key-a", "key-b"] {
            let tx_dir = root.path().join("bucket").join(object).join(Uuid::new_v4().to_string());
            tokio::fs::create_dir_all(&tx_dir).await.expect("transaction directory");
            tokio::fs::write(tx_dir.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), b"legacy backup")
                .await
                .expect("backup");
        }
        let first = wrapper
            .discover_raw_delete_transactions_page("bucket", None, 1, Some(id))
            .await
            .unwrap();
        assert_eq!(first.transactions.len(), 1);
        let cursor = first.next.expect("a second page");
        let path = root.path().join(RUSTFS_META_BUCKET).join(FORMAT_CONFIG_FILE);
        let original = tokio::fs::read(&path).await.unwrap();
        let replacement_path = path.clone();
        let disk = Arc::clone(&wrapper.disk);
        wrapper.disk.install_format_probe_hook(true, move || {
            disk.install_format_probe_hook(true, move || {
                let mut other = FormatV3::new(1, 1);
                other.erasure.this = other.erasure.sets[0][0];
                std::fs::write(replacement_path, other.to_json().unwrap()).unwrap();
            });
        });
        let rejected = wrapper
            .discover_raw_delete_transactions_page("bucket", Some(cursor.clone()), 1, Some(id))
            .await;
        assert!(matches!(rejected, Err(DiskError::OutdatedXLMeta)));
        tokio::fs::write(&path, original).await.unwrap();
        let replay = wrapper
            .discover_raw_delete_transactions_page("bucket", Some(cursor), 1, Some(id))
            .await
            .unwrap();
        assert_eq!(replay.transactions.len(), 1);
        assert_ne!(replay.transactions[0].object, first.transactions[0].object);
    }

    #[tokio::test]
    async fn raw_delete_recovery_page_obeys_background_disk_admission() {
        let root = tempfile::tempdir().expect("disk root");
        let endpoint = Endpoint::try_from(root.path().to_str().expect("UTF-8 path")).expect("endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.make_volume("bucket").await.expect("create bucket");
        for object in ["key-a", "key-b"] {
            let tx_dir = root.path().join("bucket").join(object).join(Uuid::new_v4().to_string());
            tokio::fs::create_dir_all(&tx_dir).await.expect("create hidden tx dir");
            tokio::fs::write(tx_dir.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), b"legacy backup")
                .await
                .expect("write hidden backup");
        }
        let first_page = wrapper
            .discover_delete_transactions("bucket", None, None, 1)
            .await
            .expect("first page succeeds");
        assert_eq!(first_page.transactions.len(), 1);
        let cursor = first_page.next.expect("continuation cursor");
        {
            let lease = wrapper
                .disk
                .lock_delete_discovery_bucket("bucket")
                .await
                .expect("hold bucket discovery lease");
            let mut pending = Box::pin(wrapper.discover_delete_transactions("bucket", None, Some(cursor.clone()), 1));
            assert!(
                futures::poll!(&mut pending).is_pending(),
                "the first continuation waits for the bucket lease"
            );
            let too_large = wrapper.discover_delete_transactions("bucket", None, Some(cursor.clone()), 257);
            let duplicate = wrapper.discover_delete_transactions("bucket", None, Some(cursor.clone()), 1);
            let missing = wrapper.discover_delete_transactions(
                "bucket",
                None,
                Some(crate::disk::DeleteRecoveryCursor { token: Uuid::new_v4() }),
                1,
            );
            let (too_large, duplicate, missing) =
                tokio::time::timeout(Duration::from_millis(100), async { tokio::join!(too_large, duplicate, missing) })
                    .await
                    .expect("cursor rejection must not wait for the held bucket lease");
            assert!(matches!(too_large, Err(DiskError::InvalidPath)));
            assert!(matches!(duplicate, Err(DiskError::DiskOngoingReq)));
            assert!(matches!(missing, Err(DiskError::FileNotFound)));
            assert_eq!(wrapper.metrics_snapshot().total_errors_timeout, 0);
            drop(pending);
            drop(lease);
        }

        let held = crate::disk::with_background_disk_io(CancellationToken::new(), wrapper.acquire_disk_io_permit())
            .await
            .expect("acquire existing background slot");
        assert!(held.is_some());
        assert!(
            tokio::time::timeout(
                Duration::from_millis(100),
                wrapper.discover_delete_transactions("bucket", None, Some(cursor.clone()), 1),
            )
            .await
            .is_err(),
            "a raw page waits for background admission without consuming its cursor"
        );
        {
            let _short_timeout = wrapper.override_operation_timeout_for_test(Duration::from_millis(40));
            let err = wrapper
                .discover_delete_transactions("bucket", None, Some(cursor.clone()), 1)
                .await
                .expect_err("background admission stall honors disk operation timeout");
            assert!(matches!(err, DiskError::Timeout));
            assert_eq!(wrapper.metrics_snapshot().total_errors_timeout, 1);
            assert!(!wrapper.is_faulty(), "background admission timeout must not mark disk faulty");
        }
        let parent_cancel = CancellationToken::new();
        let cancelled = crate::disk::with_background_disk_io(
            parent_cancel.clone(),
            wrapper.discover_delete_transactions("bucket", None, Some(cursor.clone()), 1),
        );
        tokio::pin!(cancelled);
        assert!(futures::poll!(&mut cancelled).is_pending());
        parent_cancel.cancel();
        assert!(
            tokio::time::timeout(Duration::from_secs(1), cancelled)
                .await
                .expect("parent cancellation wakes the pending admission")
                .is_err()
        );
        drop(held);

        let mut seen: std::collections::BTreeSet<_> = first_page.transactions.into_iter().map(|tx| tx.object).collect();
        let mut next_cursor = Some(cursor);
        while let Some(active_cursor) = next_cursor {
            let page = tokio::time::timeout(
                Duration::from_secs(2),
                wrapper.discover_delete_transactions("bucket", None, Some(active_cursor), 1),
            )
            .await
            .expect("raw page resumes")
            .expect("cursor survives stalled admission");
            seen.extend(page.transactions.into_iter().map(|tx| tx.object));
            next_cursor = page.next;
        }
        assert_eq!(seen.len(), 2, "all transactions discovered across preserved cursor");
    }

    #[tokio::test]
    async fn raw_delete_recovery_deadline_includes_waiting_for_drive_slot() {
        let root = tempfile::tempdir().expect("disk root");
        let endpoint = Endpoint::try_from(root.path().to_str().expect("UTF-8 path")).expect("endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.make_volume("bucket").await.expect("create bucket");

        let disk_slots = wrapper
            .in_flight_ops_gate
            .clone()
            .acquire_many_owned(u32::try_from(LOCAL_DISK_MAX_IN_FLIGHT_OPS).expect("drive slot count"))
            .await
            .expect("hold every drive operation slot");
        let background = crate::disk::with_background_disk_io(CancellationToken::new(), wrapper.acquire_disk_io_permit())
            .await
            .expect("hold background admission");
        assert!(background.is_some());
        let budget = Duration::from_millis(500);
        let _override = wrapper.override_operation_timeout_for_test(budget);

        tokio::time::pause();
        let start = time::Instant::now();
        let discover = wrapper.discover_delete_transactions("bucket", None, None, 1);
        tokio::pin!(discover);
        assert!(futures::poll!(&mut discover).is_pending(), "discovery is waiting for a drive slot");
        time::advance(Duration::from_millis(300)).await;
        drop(disk_slots);
        assert!(futures::poll!(&mut discover).is_pending(), "the background permit is still held");
        assert!(matches!(discover.await, Err(DiskError::Timeout)));
        assert!(
            (budget..budget + Duration::from_millis(20)).contains(&start.elapsed()),
            "waiting for a drive slot must spend the same deadline: {:?}",
            start.elapsed()
        );
        assert_eq!(wrapper.metrics_snapshot().total_errors_timeout, 1);
        assert!(!wrapper.is_faulty(), "a raw discovery admission timeout does not mark the drive faulty");
    }

    #[tokio::test]
    async fn scanner_walk_releases_disk_admission_while_output_is_backpressured() {
        let root = tempfile::tempdir().expect("disk root should be created");
        let endpoint =
            Endpoint::try_from(root.path().to_str().expect("disk root should be UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should open"));
        let wrapper = Arc::new(LocalDiskWrapper::new(disk, false));
        wrapper.make_volume("bucket").await.expect("bucket should be created");
        let object_path = root.path().join("bucket/object");
        tokio::fs::create_dir_all(&object_path)
            .await
            .expect("object directory should be created");
        tokio::fs::write(object_path.join("xl.meta"), b"scanner metadata")
            .await
            .expect("object metadata should be created");

        let entered = Arc::new(tokio::sync::Notify::new());
        let writer = StalledMetacacheWriter {
            entered: entered.clone(),
        };
        let walk_wrapper = wrapper.clone();
        let walk = tokio::spawn(async move {
            crate::disk::with_background_disk_io(CancellationToken::new(), async move {
                let mut writer = writer;
                walk_wrapper
                    .walk_dir(
                        WalkDirOptions {
                            bucket: "bucket".to_string(),
                            recursive: true,
                            skip_total_timeout: true,
                            ..Default::default()
                        },
                        &mut writer,
                    )
                    .await
            })
            .await
        });

        tokio::time::timeout(Duration::from_secs(2), entered.notified())
            .await
            .expect("walk should reach the blocked output writer");

        // The blocking reader can wake the writer before it drops the disk permit.
        // Check that a real checkpoint can acquire it while output is still stalled.
        let checkpoint_permit = tokio::time::timeout(
            Duration::from_secs(1),
            crate::disk::with_background_disk_io(CancellationToken::new(), wrapper.acquire_disk_io_permit()),
        )
        .await
        .expect("checkpoint admission should progress while the scanner consumer is paused")
        .expect("checkpoint admission should succeed")
        .expect("checkpoint should acquire the disk gate");
        assert!(!walk.is_finished(), "the writer should still be stalled");
        drop(checkpoint_permit);
        assert!(
            !wrapper.background_io_active_for_tests(),
            "a stalled writer must not retain disk admission"
        );
        walk.abort();
        let _ = walk.await;
    }

    #[tokio::test]
    async fn invalid_cleanup_config_does_not_leak_snapshot_readers() {
        const CHILD: &str = "RUSTFS_CLEANUP_INVALID_LEASE_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = tokio::task::spawn_blocking(|| {
                std::process::Command::new(std::env::current_exe().expect("test executable"))
                    .args([
                        "--exact",
                        "disk::disk_store::tests::invalid_cleanup_config_does_not_leak_snapshot_readers",
                        "--nocapture",
                    ])
                    .env(CHILD, "1")
                    .env("RUSTFS_CLEANUP_ISOLATE_ENABLE", "true")
                    .env("RUSTFS_CLEANUP_ASYNC_THREADS", "0")
                    .output()
                    .expect("run with invalid cleanup configuration")
            })
            .await
            .expect("child process task");
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let dir = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 path")).expect("endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
        let wrapper = LocalDiskWrapper::new(disk.clone(), false);
        let volume = "invalid-cleanup-config";
        let path = "object/data";
        wrapper.make_volume(volume).await.expect("bucket");
        wrapper
            .write_all(volume, "object/data/part.1", Bytes::from_static(b"live shard"))
            .await
            .expect("write shard");
        let token = wrapper.acquire_snapshot_lease(volume, path).await.expect("GET lease");
        wrapper
            .release_snapshot_lease(volume, path, token)
            .await
            .expect("control-only release must not depend on cleanup initialization");
        assert!(matches!(
            wrapper.renew_snapshot_lease(volume, path, token).await,
            Err(DiskError::FileNotFound)
        ));

        let token = wrapper
            .acquire_snapshot_lease(volume, path)
            .await
            .expect("reader of old data");
        // Register reclaim intent directly; this only updates the lease
        // registry while a reader is present and performs no filesystem I/O.
        assert_eq!(
            disk.delete_data_dir(
                volume,
                path,
                DeleteOptions {
                    recursive: true,
                    ..Default::default()
                }
            )
            .await
            .expect("defer reclaim"),
            DataDirDeleteStatus::Deferred
        );
        assert!(
            wrapper.release_snapshot_lease(volume, path, token).await.is_err(),
            "invalid configuration must still reject reclamation"
        );
        assert!(
            matches!(wrapper.renew_snapshot_lease(volume, path, token).await, Err(DiskError::FileNotFound)),
            "failed reclamation must not strand a reader token"
        );
        assert_eq!(
            wrapper.read_all(volume, "object/data/part.1").await.expect("retained data"),
            Bytes::from_static(b"live shard"),
            "configuration failure must not fall back to unbudgeted deletion"
        );
    }

    #[tokio::test]
    async fn rpc_cleanup_entries_share_disk_budget() {
        const CHILD: &str = "RUSTFS_CLEANUP_RPC_TEST_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = tokio::task::spawn_blocking(|| {
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args([
                        "--exact",
                        "disk::disk_store::tests::rpc_cleanup_entries_share_disk_budget",
                        "--nocapture",
                    ])
                    .env(CHILD, "1")
                    .env("RUSTFS_CLEANUP_ISOLATE_ENABLE", "true")
                    .env("RUSTFS_CLEANUP_ASYNC_THREADS", "1")
                    .env("RUSTFS_CLEANUP_DISK_MAX_PENDING", "1")
                    .env("RUSTFS_CLEANUP_DISK_WORKERS", "1")
                    .env("RUSTFS_CLEANUP_GC_WORKERS", "1")
                    .env("RUSTFS_CLEANUP_CPUS", "none")
                    .env_remove("RUSTFS_PUT_RENAME_TAIL_CLEANUP_COUNTERFACTUAL_SKIP")
                    .env_remove("RUSTFS_PUT_RENAME_TAIL_CLEANUP_DEFER_HOLD_WORKER")
                    .env_remove("RUSTFS_PUT_RENAME_TAIL_CLEANUP_ZERO_TARGET_TMP_DELETE_SKIP")
                    .output()
                    .unwrap()
            })
            .await
            .unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let endpoint = Endpoint::try_from(dir.path().to_str().unwrap()).unwrap();
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.unwrap());
        let wrapper = LocalDiskWrapper::new(disk, false);
        let volume = "cleanup-receiver";
        let path = "object/old-data";
        let body_path = format!("{path}/part.1");
        let receipt_path = format!("{path}/{}", cleanup_runtime::OLD_DATA_CLEANUP_RECEIPT_FILE);
        wrapper.make_volume(volume).await.unwrap();
        wrapper
            .write_all(volume, &body_path, Bytes::from_static(b"old body"))
            .await
            .unwrap();
        let read_lease = wrapper
            .acquire_snapshot_lease(volume, path)
            .await
            .expect("ordinary GET lease");
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        let occupied = tokio::spawn(cleanup_runtime::disk_operation(async move {
            entered.send(()).unwrap();
            // Deliberately stall the only cleanup scheduler to prove that
            // ordinary GET completion does not dispatch to it.
            released
                .recv_timeout(Duration::from_secs(30))
                .expect("release stalled scheduler");
            Ok(())
        }));
        tokio::time::timeout(Duration::from_secs(20), entry).await.unwrap().unwrap();
        tokio::time::timeout(Duration::from_secs(5), wrapper.release_snapshot_lease(volume, path, read_lease))
            .await
            .expect("ordinary GET release must progress while the cleanup scheduler is stalled")
            .expect("release without reclamation");
        let fence_path = super::super::quota_mutation_fence_path(volume, "object");
        let fence = wrapper
            .acquire_snapshot_lease(super::super::RUSTFS_META_BUCKET, &fence_path)
            .await
            .unwrap();
        wrapper
            .release_snapshot_lease(super::super::RUSTFS_META_BUCKET, &fence_path, fence)
            .await
            .unwrap();
        let timeout = wrapper
            .track_cleanup_mutation(
                "delete",
                DiskMetricMutation::Delete,
                std::future::pending::<Result<()>>,
                Duration::from_millis(10),
            )
            .await;
        assert!(matches!(timeout, Err(DiskError::Timeout)));
        assert!(!wrapper.health.is_faulty(), "cleanup queue delay must not mark a healthy disk faulty");
        let options = DeleteOptions {
            recursive: true,
            ..Default::default()
        };
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        // This is the same entry point used after RPC authentication and
        // scanner publication-lease validation by handle_delete.
        let result = wrapper
            .delete_with_publication_guard(volume, path, options.clone(), Some(Arc::new(DropProbe(drops.clone()))))
            .await;
        assert!(matches!(result, Err(DiskError::Io(err)) if err.kind() == io::ErrorKind::WouldBlock));
        assert_eq!(drops.load(Ordering::SeqCst), 1);
        assert!(matches!(wrapper.delete_data_dir(volume, path, options.clone()).await,
            Err(DiskError::Io(err)) if err.kind() == io::ErrorKind::WouldBlock));
        assert!(matches!(wrapper.write_all(volume, &receipt_path, Bytes::from_static(b"receipt")).await,
            Err(DiskError::Io(err)) if err.kind() == io::ErrorKind::WouldBlock));
        assert_eq!(wrapper.read_all(volume, &body_path).await.unwrap(), Bytes::from_static(b"old body"));
        release.send(()).unwrap();
        occupied.await.unwrap().unwrap();
        wrapper
            .write_all(volume, &receipt_path, Bytes::from_static(b"receipt"))
            .await
            .unwrap();
        wrapper
            .delete_with_publication_guard(volume, path, options, None)
            .await
            .unwrap();
        assert!(matches!(wrapper.read_all(volume, &body_path).await, Err(DiskError::FileNotFound)));
        // Snapshot readers defer old-data cleanup. Saturation must release
        // their token while retaining reclaim intent, rather than leaking a
        // live token or performing an unbudgeted delete on the RPC runtime.
        wrapper
            .write_all(volume, &body_path, Bytes::from_static(b"leased body"))
            .await
            .unwrap();
        let lease = wrapper.acquire_snapshot_lease(volume, path).await.unwrap();
        assert_eq!(
            wrapper
                .delete_data_dir(
                    volume,
                    path,
                    DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    }
                )
                .await
                .unwrap(),
            DataDirDeleteStatus::Deferred
        );
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, released) = tokio::sync::oneshot::channel();
        let occupied = tokio::spawn(cleanup_runtime::disk_operation(async move {
            entered.send(()).unwrap();
            released.await.unwrap();
            Ok(())
        }));
        tokio::time::timeout(Duration::from_secs(20), entry).await.unwrap().unwrap();
        assert!(matches!(wrapper.release_snapshot_lease(volume, path, lease).await,
            Err(DiskError::Io(err)) if err.kind() == io::ErrorKind::WouldBlock));
        assert_eq!(wrapper.read_all(volume, &body_path).await.unwrap(), Bytes::from_static(b"leased body"));
        release.send(()).unwrap();
        occupied.await.unwrap().unwrap();
        assert_eq!(
            wrapper
                .delete_data_dir(
                    volume,
                    path,
                    DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    }
                )
                .await
                .unwrap(),
            DataDirDeleteStatus::Deleted
        );
        assert!(matches!(wrapper.read_all(volume, &body_path).await, Err(DiskError::FileNotFound)));
    }

    #[tokio::test]
    async fn owned_mutation_retains_background_class_without_waiter_cancellation() {
        let cancellation = CancellationToken::new();
        let caller = cancellation.clone();
        let guard: Arc<dyn Send + Sync> = Arc::new(());
        crate::disk::with_background_disk_io(
            cancellation,
            run_owned_mutation(Some(guard), move || async move {
                caller.cancel();
                let context = current_disk_io_context().expect("publication owner retains background class");
                assert_eq!(context.class, DiskIoClass::Background);
                assert!(!context.cancellation.is_cancelled(), "waiter cancellation must not interrupt publication");
                assert!(
                    context.admission_deadline.is_some(),
                    "queued publication must retain a bounded admission lifetime"
                );
                Ok(())
            }),
        )
        .await
        .expect("owned publication completes");
    }

    #[tokio::test]
    async fn owned_mutation_keeps_publication_guard_after_waiter_cancellation() {
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        let resources = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one resource unit"), 1);
        let resource_unit = resources.acquire().await;
        let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let guard: Arc<dyn Send + Sync> = Arc::new(DropProbe(Arc::clone(&drops)));
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();

        let waiter = tokio::spawn(crate::disk::with_background_resource_unit(
            resource_unit,
            run_owned_mutation(Some(guard), move || async move {
                let inherited = current_resource_unit().is_some();
                assert!(current_disk_io_context().is_none(), "preserve the owned task's original disk policy");
                started_tx.send(inherited).expect("mutation should signal start");
                release_rx.await.expect("mutation should be released");
                finished_tx.send(()).expect("mutation should signal completion");
                Ok::<_, Error>(())
            }),
        ));

        let inherited = started_rx.await.expect("mutation owner should start");
        waiter.abort();
        assert!(waiter.await.expect_err("caller was cancelled").is_cancelled());
        let held_after_cancel = resources.snapshot().active;
        assert_eq!(drops.load(std::sync::atomic::Ordering::SeqCst), 0);

        release_tx.send(()).expect("mutation owner should still be alive");
        finished_rx.await.expect("mutation owner should finish");
        tokio::time::timeout(Duration::from_secs(1), async {
            while drops.load(std::sync::atomic::Ordering::SeqCst) == 0 || resources.snapshot().active != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("publication guard should be released after mutation completion");
        assert!(inherited, "owned mutation must retain its resource unit");
        assert_eq!(
            held_after_cancel, 1,
            "cancelling the waiter must not release a live mutation's resource unit"
        );
    }

    async fn formatted_identity_probe_wrapper() -> (tempfile::TempDir, Arc<LocalDiskWrapper>, Uuid) {
        let dir = tempfile::tempdir().expect("identity probe fixture");
        let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let meta = dir.path().join(RUSTFS_META_BUCKET);
        tokio::fs::create_dir_all(&meta).await.expect("metadata directory");
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        tokio::fs::write(meta.join(FORMAT_CONFIG_FILE), format.to_json().expect("format bytes"))
            .await
            .expect("write format");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("formatted disk"));
        disk.format_info.write().await.last_check = None;
        (dir, Arc::new(LocalDiskWrapper::new(disk, false)), format.erasure.this)
    }

    #[tokio::test]
    async fn local_disk_identity_probe_releases_unit_before_publishing_completion() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        for fail in [false, true] {
            let (_dir, wrapper, expected_id) = formatted_identity_probe_wrapper().await;
            if fail {
                tokio::fs::remove_file(wrapper.disk.path().join(RUSTFS_META_BUCKET).join(FORMAT_CONFIG_FILE))
                    .await
                    .expect("remove format for the native error result");
            }
            let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            let (arrived_tx, arrived_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let (finished_tx, finished_rx) = tokio::sync::oneshot::channel();
            *wrapper
                .disk_id_probe_completion_pause
                .lock()
                .expect("probe completion hook lock") = Some(DiskIdProbeCompletionPause {
                arrived: arrived_tx,
                release: release_rx,
                finished: finished_tx,
            });
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                with_background_resource_unit(gate.acquire().await, wrapper.get_disk_id()),
            )
            .await;
            let paused = tokio::time::timeout(Duration::from_secs(5), arrived_rx).await;
            let retained = gate.snapshot().active;
            let available = wrapper.disk_id_probe_gate.available_permits();
            drop(release_tx);
            let finished = tokio::time::timeout(Duration::from_secs(5), finished_rx).await;

            paused.expect("sender reached completion pause").expect("completion signal");
            finished.expect("sender cleanup finished").expect("cleanup signal");
            let result = result.expect("probe response arrives before sender cleanup");
            if fail {
                assert_eq!(result.expect_err("missing format must reach the caller"), DiskError::UnformattedDisk);
            } else {
                assert_eq!(result.expect("native probe succeeds"), Some(expected_id));
            }
            assert_eq!(retained, 0, "completed probe must release its native unit before sending");
            assert_eq!(available, 1, "completed probe must release its single-flight permit before sending");
        }
    }

    #[tokio::test]
    async fn local_disk_identity_probe_timeout_keeps_unit_until_native_completion() {
        use crate::disk::io_admission::with_background_resource_unit;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use std::num::NonZeroU16;

        let (_dir, wrapper, expected_id) = formatted_identity_probe_wrapper().await;
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        wrapper.disk.install_format_probe_hook(false, move || {
            let _ = started_tx.send(());
            let _ = release_rx.blocking_recv();
        });
        let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let task = tokio::spawn({
            let wrapper = wrapper.clone();
            let unit = gate.acquire().await;
            async move { with_background_resource_unit(unit, wrapper.get_disk_id()).await }
        });
        tokio::time::timeout(Duration::from_secs(5), started_rx)
            .await
            .expect("native identity probe starts")
            .expect("native probe signal");
        let result = tokio::time::timeout(Duration::from_secs(5), task).await;
        let retained = gate.snapshot().active;
        let available = wrapper.disk_id_probe_gate.available_permits();
        drop(release_tx);
        tokio::time::timeout(Duration::from_secs(5), async {
            while gate.snapshot().active != 0 || wrapper.disk_id_probe_gate.available_permits() != 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("completed native probe returns both permits");

        assert_eq!(
            result
                .expect("bounded probe returns")
                .expect("probe task joins")
                .expect("cached fallback"),
            Some(expected_id)
        );
        assert_eq!(retained, 1, "timeout fallback must retain the ongoing native probe's unit");
        assert_eq!(available, 0, "timeout fallback must not admit another native probe");
    }

    #[tokio::test]
    async fn local_disk_resource_identity_probes_keep_only_their_native_device_after_cancel() {
        assert_native_identity_probe_cancellation(false).await;
    }

    #[tokio::test]
    async fn remote_background_native_identity_cancellation_keeps_receiver_device() {
        assert_native_identity_probe_cancellation(true).await;
    }

    async fn assert_native_identity_probe_cancellation(remote: bool) {
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
            permit_set::AdaptivePermitSetOwner,
        };
        use std::num::NonZeroU16;

        #[derive(Clone, Copy, Debug)]
        enum Probe {
            DiskId,
            Online,
            CachedDiskInfo,
            ColdDiskInfo,
        }

        for read in [false, true] {
            for probe in [Probe::DiskId, Probe::Online, Probe::CachedDiskInfo, Probe::ColdDiskInfo] {
                let dir = tempfile::tempdir().expect("format probe fixture");
                let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
                endpoint.set_pool_index(0);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(0);
                let meta = dir.path().join(RUSTFS_META_BUCKET);
                tokio::fs::create_dir_all(&meta).await.expect("metadata directory");
                let mut format = FormatV3::new(1, 1);
                format.erasure.this = format.erasure.sets[0][0];
                // Capacity caches capture the ID at open; a cold cache must start before format publication.
                let cold_disk = if matches!(probe, Probe::ColdDiskInfo) {
                    Some(Arc::new(LocalDisk::new(&endpoint, false).await.expect("cold disk")))
                } else {
                    None
                };
                tokio::fs::write(meta.join(FORMAT_CONFIG_FILE), format.to_json().expect("format bytes"))
                    .await
                    .expect("write format");
                let disk = match cold_disk {
                    Some(disk) => disk,
                    None => Arc::new(LocalDisk::new(&endpoint, false).await.expect("formatted disk")),
                };
                {
                    let mut cache = disk.format_info.write().await;
                    cache.last_check = None;
                    if read {
                        cache.file_info = None;
                    }
                }
                let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                disk.install_format_probe_hook(read, move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.blocking_recv();
                });
                let wrapper = Arc::new(LocalDiskWrapper::new(disk, false));
                if matches!(probe, Probe::CachedDiskInfo) {
                    wrapper.set_disk_id_state(Some(format.erasure.this)).await;
                } else if matches!(probe, Probe::ColdDiskInfo) {
                    assert!(wrapper.disk_id.read().await.is_none(), "cold capacity probe has no wrapper identity");
                }
                let a = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
                let b = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
                let shared = AdaptivePermitSetOwner::new(NonZeroU16::MIN, vec![a.clone(), b.clone()]).expect("catalog");
                wrapper
                    .physical_admission
                    .set_test_shared_capacity(shared.clone(), vec![a.clone()])
                    .expect("native device A");
                let node = NodeAdmission::new(NonZeroU16::MIN);
                node.update(
                    &mut FeedbackController::new(),
                    Some(FeedbackObservation {
                        generation: 1,
                        max_concurrency: 1,
                        pressure: ResourcePressure::Unknown,
                        completed_units: None,
                    }),
                );
                let parent = (!remote).then(|| shared.try_acquire_with_node(&node).expect("planned devices"));
                let task = tokio::spawn({
                    let wrapper = wrapper.clone();
                    let node = node.clone();
                    async move {
                        let operation = async {
                            match probe {
                                Probe::DiskId => {
                                    wrapper.get_disk_id().await.expect("disk identity");
                                }
                                Probe::Online => assert!(wrapper.is_online().await),
                                Probe::CachedDiskInfo | Probe::ColdDiskInfo => {
                                    wrapper
                                        .disk_info(&DiskInfoOptions::default())
                                        .await
                                        .expect("cached disk info");
                                }
                            }
                        };
                        if remote {
                            crate::disk::with_remote_background_io(Some(crate::disk::RemoteBackgroundIo::new(node)), async {
                                crate::disk::remote_io_admission::admit(&wrapper.physical_admission).expect("RPC disk admission");
                                operation.await;
                            })
                            .await;
                        } else {
                            let parent = parent.expect("local operation admission");
                            crate::disk::with_background_resource_set(parent.resources().clone(), operation).await;
                            parent.complete();
                        }
                    }
                });
                tokio::time::timeout(Duration::from_secs(5), started_rx)
                    .await
                    .expect("native probe starts")
                    .expect("native signal");
                task.abort();
                assert!(task.await.expect_err("cancel waiter").is_cancelled());
                let held = [node.snapshot().active, a.snapshot().active, b.snapshot().active];
                let healthy_available = b.try_acquire().is_some();
                release_tx.send(()).expect("release native probe before assertions");
                tokio::time::timeout(Duration::from_secs(5), async {
                    while a.snapshot().active != 0 || b.snapshot().active != 0 {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("native probe releases its device");
                assert_eq!(held, [0, 1, 0], "read={read}, probe={probe:?}");
                assert!(healthy_available);
                assert_eq!([node.completed(), a.completed(), b.completed()], [Some(0), Some(0), Some(0)]);
                assert_eq!(wrapper.get_disk_id().await.expect("format remains readable"), Some(format.erasure.this));
                assert!(wrapper.is_online().await);
            }
        }
    }

    #[tokio::test]
    async fn local_disk_resource_projection_releases_unrelated_devices_after_native_cancellation() {
        use crate::disk::io_admission::spawn_blocking_with_disk_io_permit;
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
            permit_set::AdaptivePermitSetOwner,
        };
        use std::num::NonZeroU16;

        for auxiliary in [false, true] {
            let dir = tempfile::tempdir().expect("local disk fixture");
            let endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
            let wrapper = LocalDiskWrapper::new(disk, false);
            let first = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            let second = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            let shared = AdaptivePermitSetOwner::new(NonZeroU16::MIN, vec![first.clone(), second.clone()])
                .expect("shared operation resources");
            wrapper
                .physical_admission
                .set_test_shared_capacity(shared.clone(), vec![if auxiliary { second.clone() } else { first.clone() }])
                .expect("only the first device backs this wrapper");
            let node = NodeAdmission::new(NonZeroU16::MIN);
            node.update(
                &mut FeedbackController::new(),
                Some(FeedbackObservation {
                    generation: 1,
                    max_concurrency: 1,
                    pressure: ResourcePressure::Unknown,
                    completed_units: None,
                }),
            );
            let parent = if auxiliary {
                shared
                    .select(std::slice::from_ref(&first))
                    .expect("initial object device")
                    .try_acquire_with_node(&node)
            } else {
                shared.try_acquire_with_node(&node)
            }
            .expect("initial object admission");
            let (started_tx, started_rx) = tokio::sync::oneshot::channel();
            let (release_tx, release_rx) = tokio::sync::oneshot::channel();
            let task = tokio::spawn(async move {
                crate::disk::with_background_resource_set(parent.resources().clone(), async {
                    wrapper
                        .track_disk_health_with_op_timeout_action_and_mutation_with_io_permit(
                            "read_all",
                            move |permit| async move {
                                spawn_blocking_with_disk_io_permit(permit, move || {
                                    started_tx.send(()).expect("signal native start");
                                    release_rx.blocking_recv().expect("release native I/O");
                                })
                                .await
                                .expect("native I/O joined");
                                Ok(())
                            },
                            Duration::ZERO,
                            TimeoutHealthAction::MarkFailure,
                            DiskMetricMutation::None,
                        )
                        .await
                        .expect("wrapped I/O");
                })
                .await;
                parent.complete();
            });
            tokio::time::timeout(Duration::from_secs(5), started_rx)
                .await
                .expect("native work starts")
                .expect("start notification");
            task.abort();
            assert!(task.await.expect_err("cancel waiter").is_cancelled());
            let held = [node.snapshot().active, first.snapshot().active, second.snapshot().active];
            let healthy_available = if auxiliary {
                first.try_acquire().is_some()
            } else {
                second.try_acquire().is_some()
            };
            release_tx.send(()).expect("finish native work before asserting");
            tokio::time::timeout(Duration::from_secs(5), async {
                while first.snapshot().active != 0 || second.snapshot().active != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("native resource return");
            assert_eq!(
                held,
                if auxiliary { [0, 0, 1] } else { [0, 1, 0] },
                "only the actual native device remains charged"
            );
            assert!(healthy_available, "healthy work must resume before native I/O finishes");
            assert_eq!(node.completed(), Some(0), "cancelled work is not progress");
            assert_eq!([first.completed(), second.completed()], [Some(0), Some(0)]);
        }
    }

    #[tokio::test]
    async fn local_disk_resource_projection_escaped_readers_keep_only_their_device() {
        use rustfs_concurrency::adaptive::{AdaptiveAdmission, permit_set::AdaptivePermitSetOwner};
        use std::num::NonZeroU16;
        use tokio::io::AsyncReadExt;

        let dir = tempfile::tempdir().expect("reader fixture");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        tokio::fs::create_dir_all(dir.path().join("bucket"))
            .await
            .expect("bucket directory");
        let bytes = b"physical disk reader payload";
        tokio::fs::write(dir.path().join("bucket/object"), bytes)
            .await
            .expect("reader bytes");
        let first = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let second = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let shared = AdaptivePermitSetOwner::new(NonZeroU16::MIN, vec![first.clone(), second.clone()]).expect("parent resources");
        wrapper
            .physical_admission
            .set_test_shared_capacity(shared.clone(), vec![first.clone()])
            .expect("reader device");

        for stream in [false, true] {
            let a = first.try_acquire().expect("first device");
            let b = second.try_acquire().expect("second device");
            let parent = shared.capture(&[&a, &b]).expect("admitted parent");
            drop((a, b));
            let mut reader = crate::disk::with_background_resource_set(parent, async {
                if stream {
                    wrapper.read_file_stream("bucket", "object", 0, bytes.len()).await
                } else {
                    wrapper.read_file("bucket", "object").await
                }
            })
            .await
            .expect("reader escapes the resource scope");
            assert_eq!([first.snapshot().active, second.snapshot().active], [1, 0]);
            assert!(second.try_acquire().is_some(), "unrelated work is available while the reader lives");
            let mut actual = Vec::new();
            reader.read_to_end(&mut actual).await.expect("consume escaped reader");
            assert_eq!(actual, bytes);
            drop(reader);
            assert_eq!(first.snapshot().active, 0);
        }
    }

    #[cfg(unix)]
    #[test]
    fn local_disk_resource_projection_cancelled_stream_read_retains_native_device() {
        use rustfs_concurrency::adaptive::{AdaptiveAdmission, permit_set::AdaptivePermitSetOwner};
        use std::num::NonZeroU16;
        use tokio::io::{AsyncRead, ReadBuf};

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .max_blocking_threads(1)
            .build()
            .expect("one-thread native read pool");
        runtime.block_on(async {
            let dir = tempfile::tempdir().expect("native reader fixture");
            let endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
            let wrapper = LocalDiskWrapper::new(disk, false);
            std::fs::create_dir(dir.path().join("bucket")).expect("bucket directory");
            let bytes = b"physical disk native reader payload";
            std::fs::write(dir.path().join("bucket/object"), bytes).expect("reader bytes");
            let first = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            let second = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
            let shared =
                AdaptivePermitSetOwner::new(NonZeroU16::MIN, vec![first.clone(), second.clone()]).expect("parent resources");
            wrapper
                .physical_admission
                .set_test_shared_capacity(shared.clone(), vec![first.clone()])
                .expect("reader device");
            let mut observations = Vec::new();
            for stream in [false, true] {
                let a = first.try_acquire().expect("first device");
                let b = second.try_acquire().expect("second device");
                let parent = shared.capture(&[&a, &b]).expect("admitted parent");
                drop((a, b));
                let mut reader = crate::disk::with_background_resource_set(
                    parent,
                    crate::disk::with_background_disk_io(CancellationToken::new(), async {
                        if stream {
                            wrapper.read_file_stream("bucket", "object", 3, bytes.len() - 3).await
                        } else {
                            wrapper.read_file("bucket", "object").await
                        }
                    }),
                )
                .await
                .expect("background reader escapes its parent");
                assert_eq!([first.snapshot().active, second.snapshot().active], [1, 0]);
                let (started_tx, started_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
                let blocker = tokio::task::spawn_blocking(move || {
                    let _ = started_tx.send(());
                    let _ = release_rx.recv();
                });
                started_rx.await.expect("native pool occupied after open");
                let (pending_tx, pending_rx) = tokio::sync::oneshot::channel();
                let task = tokio::spawn(async move {
                    let mut data = [0; 1];
                    let mut pending_tx = Some(pending_tx);
                    std::future::poll_fn(|cx| {
                        let mut buffer = ReadBuf::new(&mut data);
                        let result = Pin::new(&mut reader).poll_read(cx, &mut buffer);
                        if result.is_pending()
                            && let Some(signal) = pending_tx.take()
                        {
                            let _ = signal.send(());
                        }
                        result
                    })
                    .await
                });
                tokio::time::timeout(Duration::from_secs(5), pending_rx)
                    .await
                    .expect("read queues behind native worker")
                    .expect("pending read signal");
                let admitted = wrapper.background_io_active_for_tests();
                task.abort();
                assert!(task.await.expect_err("cancel pending read").is_cancelled());
                let held = [first.snapshot().active, second.snapshot().active];
                release_tx.send(()).expect("release native pool before asserting");
                blocker.await.expect("blocking worker released");
                tokio::task::spawn_blocking(|| ())
                    .await
                    .expect("drain the single native queue");
                assert_eq!([first.snapshot().active, second.snapshot().active], [0, 0]);
                observations.push((stream, admitted, held));
            }
            for (stream, admitted, held) in observations {
                assert!(admitted, "stream={stream}: cancellation follows disk admission, not its wait");
                assert_eq!(held, [1, 0], "stream={stream}: only the pending native read's device stays charged");
            }
        });
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn projected_stream_memory_survives_scope_exit_and_hot_shrink() {
        use crate::disk::io_admission::{BackgroundMemoryBudget, ResourceIoUnit, with_optional_resource_unit};
        use rustfs_concurrency::adaptive::{AdaptiveAdmission, permit_set::AdaptivePermitSetOwner};
        use std::num::NonZeroU16;
        use tokio::io::AsyncReadExt;

        let dir = tempfile::tempdir().expect("memory admission fixture");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        std::fs::create_dir(dir.path().join("bucket")).expect("bucket directory");
        let bytes = b"0123456789abcdefghijklmnopqrstuv";
        std::fs::write(dir.path().join("bucket/object"), bytes).expect("reader bytes");
        let first = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let second = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let shared = AdaptivePermitSetOwner::new(NonZeroU16::MIN, vec![first.clone(), second.clone()]).expect("parent resources");
        wrapper
            .physical_admission
            .set_test_shared_capacity(shared.clone(), vec![first.clone()])
            .expect("selected device");
        let memory = BackgroundMemoryBudget::new();

        for stream in [false, true] {
            memory.set_sampled_limit(4, Duration::from_secs(30));
            let a = first.try_acquire().expect("first device");
            let b = second.try_acquire().expect("second device");
            let parent =
                ResourceIoUnit::from(shared.capture(&[&a, &b]).expect("admitted parent")).with_memory_budget(memory.clone());
            drop((a, b));
            let mut reader = with_optional_resource_unit(Some(parent), async {
                if stream {
                    wrapper.read_file_stream("bucket", "object", 0, bytes.len()).await
                } else {
                    wrapper.read_file("bucket", "object").await
                }
            })
            .await
            .expect("reader escapes its resource scope");
            assert_eq!(memory.snapshot().used, 0, "opening does not allocate a read buffer");
            let mut prefix = [0; 4];
            reader.read_exact(&mut prefix).await.expect("initial read");
            assert_eq!(&prefix, &bytes[..4]);
            assert_eq!(memory.snapshot().used, 4, "projection retains the same memory owner");
            assert_eq!([first.snapshot().active, second.snapshot().active], [1, 0]);

            memory.set_sampled_limit(0, Duration::ZERO);
            let mut reused = [0; 2];
            reader
                .read_exact(&mut reused)
                .await
                .expect("already allocated storage remains usable");
            assert_eq!(&reused, &bytes[4..6]);
            let mut next = [99; 8];
            let error = reader.read(&mut next).await.expect_err("new storage is blocked after shrink");
            assert_eq!(error.kind(), std::io::ErrorKind::WouldBlock);
            assert_eq!(next, [99; 8], "denied allocation exposes no stale bytes");
            assert_eq!(memory.snapshot().used, 4);

            memory.set_sampled_limit(12, Duration::from_secs(30));
            reader
                .read_exact(&mut next)
                .await
                .expect("growth includes old and replacement storage");
            assert_eq!(&next, &bytes[6..14], "denial did not advance the file");
            assert_eq!(memory.snapshot().used, 8);
            drop(reader);
            assert_eq!(memory.snapshot().used, 0);
            assert_eq!([first.snapshot().active, second.snapshot().active], [0, 0]);
        }
    }

    #[tokio::test]
    async fn local_disk_resource_projection_auxiliary_metadata_retries_without_parking_or_false_progress() {
        use rustfs_concurrency::adaptive::{
            AdaptiveAdmission, FeedbackController, FeedbackObservation, NodeAdmission, ResourcePressure,
            permit_set::AdaptivePermitSetOwner,
        };
        use std::num::NonZeroU16;

        let dir = tempfile::tempdir().expect("metadata fixture");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        tokio::fs::create_dir_all(dir.path().join("bucket"))
            .await
            .expect("metadata bucket");
        tokio::fs::write(dir.path().join("bucket/metadata"), b"auxiliary metadata")
            .await
            .expect("metadata bytes");
        let a = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let b = AdaptiveAdmission::new(NonZeroU16::MIN, 0);
        let shared = AdaptivePermitSetOwner::new(NonZeroU16::MIN, vec![a.clone(), b.clone()]).expect("topology");
        wrapper
            .physical_admission
            .set_test_shared_capacity(shared.clone(), vec![b.clone()])
            .expect("metadata on B");
        let node = NodeAdmission::new(NonZeroU16::MIN);
        node.update(
            &mut FeedbackController::new(),
            Some(FeedbackObservation {
                generation: 1,
                max_concurrency: 1,
                pressure: ResourcePressure::Unknown,
                completed_units: None,
            }),
        );
        let parent = shared
            .select(std::slice::from_ref(&a))
            .expect("object on A")
            .try_acquire_with_node(&node)
            .expect("object admission");
        crate::disk::with_background_resource_set(parent.resources().clone(), async {
            let mut read = Box::pin(wrapper.read_all("bucket", "metadata"));
            let rejected = std::future::poll_fn(|cx| Poll::Ready(read.as_mut().poll(cx))).await;
            assert!(
                matches!(rejected, Poll::Ready(Err(DiskError::Io(error))) if error.kind() == io::ErrorKind::WouldBlock),
                "auxiliary admission must return immediately under storage locks"
            );
            drop(read);
            assert!(
                matches!(wrapper.get_disk_id().await, Err(DiskError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock)
            );
            assert!(!wrapper.is_online().await, "identity checks cannot bypass closed physical capacity");
            assert_eq!([a.snapshot().active, b.snapshot().active, node.snapshot().active], [1, 0, 1]);
            assert_eq!([a.completed(), b.completed(), node.completed()], [Some(0), Some(0), Some(0)]);
            b.set_limit(1);
            for _ in 0..2 {
                assert_eq!(
                    wrapper.read_all("bucket", "metadata").await.expect("retry metadata read"),
                    Bytes::from_static(b"auxiliary metadata")
                );
                assert_eq!(b.snapshot().active, 1, "repeated I/O reuses the parent's physical unit");
            }
        })
        .await;
        assert_eq!(wrapper.metrics_snapshot().total_errors_availability, 0);
        assert_eq!([a.completed(), b.completed(), node.completed()], [Some(0), Some(0), Some(0)]);
        parent.complete();
        assert_eq!([a.completed(), b.completed(), node.completed()], [Some(1), Some(1), Some(1)]);
        assert_eq!([a.snapshot().active, b.snapshot().active, node.snapshot().active], [0, 0, 0]);
    }

    #[tokio::test]
    async fn local_disk_resource_projection_defers_missing_or_foreign_owners_before_io() {
        use rustfs_concurrency::adaptive::{AdaptiveAdmission, permit_set::AdaptivePermitSetOwner};
        use std::num::NonZeroU16;

        let dir = tempfile::tempdir().expect("unavailable resource fixture");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("fixture path")).expect("local endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        let gate = AdaptiveAdmission::new(NonZeroU16::MIN, 1);
        let shared = AdaptivePermitSetOwner::new(NonZeroU16::MIN, vec![gate.clone()]).expect("parent");
        let permit = gate.try_acquire().expect("parent device");
        let parent = shared.capture(&[&permit]).expect("parent ownership");
        drop(permit);
        for foreign in [false, true] {
            if foreign {
                wrapper
                    .physical_admission
                    .set_test_capacity(vec![AdaptiveAdmission::new(NonZeroU16::MIN, 1)])
                    .expect("replaced device");
            }
            crate::disk::with_background_resource_set(parent.clone(), async {
                let polled = std::cell::Cell::new(false);
                let result = wrapper
                    .track_disk_health_with_op(
                        "read_all",
                        || async {
                            polled.set(true);
                            Ok(())
                        },
                        Duration::ZERO,
                    )
                    .await;
                assert!(matches!(result, Err(DiskError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock));
                assert!(!polled.get(), "unavailable ownership cannot start native work");
                let rejected = crate::disk::local::SCOPED_CONDITIONAL_FILE_UPDATE
                    .scope(
                        (),
                        wrapper.compare_and_update_file(
                            RUSTFS_META_BUCKET,
                            ".heal-mrf-commit.1.bin",
                            None,
                            Some(Bytes::from_static(b"successor")),
                        ),
                    )
                    .await
                    .expect_err("resource rejection before conditional file publication");
                assert!(matches!(rejected, DiskError::Io(ref error) if error.kind() == io::ErrorKind::WouldBlock));
                assert!(rejected.is_conditional_file_not_committed());

                let group = FileInfoVersions::default();
                let plain = wrapper
                    .delete_versions("bucket", vec![group.clone(); 2], DeleteOptions::default())
                    .await;
                let guarded = wrapper
                    .delete_versions_guarded_with_namespace_owner(
                        "bucket",
                        vec![
                            GuardedFileInfoVersions {
                                group,
                                expected_current: crate::disk::CurrentDeleteGeneration::Absent
                            };
                            2
                        ],
                        DeleteOptions::default(),
                        None,
                    )
                    .await;
                for errors in [plain, guarded] {
                    assert_eq!(errors.len(), 2);
                    assert!(errors.iter().all(|error| matches!(error,
                        Some(DiskError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock)));
                }
            })
            .await;
            assert_eq!(wrapper.health.waiting_count(), 0);
            assert_eq!(
                wrapper.metrics_snapshot().total_errors_availability,
                0,
                "resource deferral is not a failed drive"
            );
            assert_eq!(gate.snapshot().active, 1, "rejection does not refund parent ownership");
        }
    }

    async fn assert_multipart_recovery_waiter_preserves_physical_owner(wait_timeout: Duration) {
        use crate::disk::multipart_source::{
            MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartRecoveryRound, MultipartSourceOperation, MultipartSourcePhase,
            MultipartSourceRequest, MultipartSourceResponse, SourceGeneration,
        };
        use crate::disk::{RUSTFS_META_MULTIPART_BUCKET, os};
        use crate::runtime::instance::InstanceContext;
        use rustfs_concurrency::adaptive::AdaptiveAdmission;
        use rustfs_filemeta::FileMeta;
        use std::num::NonZeroU16;

        runtime_sources::ensure_test_rpc_secret();
        let root = tempfile::tempdir().expect("formatted MPU disk root");
        let meta_dir = root.path().join(RUSTFS_META_BUCKET);
        std::fs::create_dir_all(&meta_dir).expect("format directory");
        let mut format = FormatV3::new(1, 4);
        format.erasure.this = format.erasure.sets[0][0];
        std::fs::write(meta_dir.join(FORMAT_CONFIG_FILE), format.to_json().expect("native format encoding"))
            .expect("native format file");
        let mut endpoint = Endpoint::try_from(root.path().to_str().expect("UTF-8 disk root")).expect("native endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let path = format!("upload/{}", Uuid::new_v4());
        let directory = Uuid::new_v4();
        let upload = root.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
        std::fs::create_dir_all(upload.join(directory.to_string())).expect("real original shard directory");
        std::fs::write(upload.join(directory.to_string()).join("part.1"), b"original shard").expect("real shard");
        let mut original = FileInfo::new("object", 2, 2);
        original.erasure.distribution = vec![1, 2, 3, 4];
        original.erasure.index = 1;
        original.data_dir = Some(directory);
        original.mod_time = Some(::time::OffsetDateTime::now_utc());
        rustfs_utils::http::metadata_compat::insert_str(&mut original.metadata, "multipart-bucket", "bucket".to_owned());
        rustfs_utils::http::metadata_compat::insert_str(&mut original.metadata, "multipart-object", "object".to_owned());
        let mut meta = FileMeta::new();
        meta.add_version(original).expect("original native FI");
        let head = upload.join("xl.meta");
        let before = meta.marshal_msg().expect("original head bytes");
        std::fs::write(&head, &before).expect("actual original native head");

        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("formatted native disk"));
        let wrapper = Arc::new(LocalDiskWrapper::new(Arc::clone(&disk), false));
        let inspect = || MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: path.clone(),
            operation: MultipartSourceOperation::Inspect { lineage: None },
        };
        let MultipartSourceResponse::Inspected(initial) =
            wrapper.recover_multipart_source(inspect()).await.expect("initial source")
        else {
            panic!("native inspection response");
        };
        let expected = initial.snapshot.expect("initial active head");
        assert_eq!(expected.phase, MultipartSourcePhase::Active);
        let generation = SourceGeneration {
            epoch: expected.generation.epoch + 1,
            nonce: Uuid::new_v4(),
        };
        let request = MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: path.clone(),
            operation: MultipartSourceOperation::Claim {
                round: MultipartRecoveryRound {
                    lineage: expected.lineage.clone(),
                    from_generation: expected.generation,
                    old_attempt: Uuid::new_v4(),
                    generation,
                    round: Uuid::new_v4(),
                },
                expected,
            },
        };
        let held_namespace = os::acquire_namespace_mutation_lease_with_owner(
            &disk
                .get_object_path(RUSTFS_META_MULTIPART_BUCKET, &path)
                .expect("canonical native lease path"),
            None,
        )
        .await;
        let ctx = Arc::new(InstanceContext::new());
        let owner: Arc<dyn Send + Sync> = ctx.begin_namespace_commit();
        let resources = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one resource unit"), 1);
        let unit = resources.acquire().await;
        let operation = wrapper.clone();
        time::pause();
        let mut waiter = tokio::spawn(crate::disk::with_background_resource_unit(unit, async move {
            operation
                .recover_multipart_source_owned(request, Some(owner), wait_timeout)
                .await
        }));
        while wrapper.health.waiting_count() == 0 {
            assert!(!waiter.is_finished(), "recovery must enter the real physical operation");
            tokio::task::yield_now().await;
        }
        assert!(futures::poll!(&mut waiter).is_pending());
        assert!(ctx.namespace_commits_pending());
        assert_eq!(resources.snapshot().active, 1);
        assert_eq!(std::fs::read(&head).expect("head before timeout"), before);
        assert!(!upload.join(".mpu-source-state").exists());
        time::advance(if wait_timeout.is_zero() {
            Duration::from_secs(31)
        } else {
            wait_timeout
        })
        .await;
        if wait_timeout.is_zero() {
            assert!(futures::poll!(&mut waiter).is_pending(), "zero keeps the configured no-timeout policy");
        } else {
            assert!(matches!((&mut waiter).await.expect("logical waiter"), Err(DiskError::Timeout)));
        }
        assert!(ctx.namespace_commits_pending(), "a logical timeout cannot drain the instance owner");
        assert_eq!(resources.snapshot().active, 1, "the physical task must retain its resource unit");
        assert_eq!(wrapper.health.waiting_count(), 1, "the native operation must remain active");
        assert_eq!(std::fs::read(&head).expect("head at logical deadline"), before);
        assert!(!upload.join(".mpu-source-state").exists());

        drop(held_namespace);
        time::resume();
        if wait_timeout.is_zero() {
            assert!(matches!(
                waiter.await.expect("unbounded configured waiter"),
                Ok(MultipartSourceResponse::Claimed(_))
            ));
        }
        time::timeout(Duration::from_secs(10), async {
            while ctx.namespace_commits_pending() || resources.snapshot().active != 0 || wrapper.health.waiting_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("actual recovery tail should drain after the real namespace lease is released");
        let MultipartSourceResponse::Inspected(completed) = wrapper
            .recover_multipart_source(inspect())
            .await
            .expect("completed native source")
        else {
            panic!("native inspection response");
        };
        let completed = completed.snapshot.expect("durable recovered head");
        assert_eq!(completed.phase, MultipartSourcePhase::Recovering);
        assert_eq!(completed.generation, generation);
        assert_ne!(std::fs::read(&head).expect("completed source head"), before);
        assert!(upload.join(".mpu-source-state").is_file());
        assert_eq!(
            std::fs::read(upload.join(directory.to_string()).join("part.1")).expect("preserved shard"),
            b"original shard"
        );
    }

    #[tokio::test]
    async fn multipart_recovery_timeout_keeps_native_claim_and_instance_owner_alive() {
        assert_multipart_recovery_waiter_preserves_physical_owner(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn multipart_recovery_zero_wait_budget_keeps_the_existing_no_timeout_policy() {
        assert_multipart_recovery_waiter_preserves_physical_owner(Duration::ZERO).await;
    }

    struct PendingWriter;

    #[test]
    fn disk_health_waiting_guard_balances_cancellation() {
        let health = DiskHealthTracker::new();
        {
            let _guard = health.waiting_guard();
            assert_eq!(health.waiting_count(), 1);
        }
        assert_eq!(health.waiting_count(), 0);
    }

    #[test]
    fn disk_operation_metrics_keep_lifetime_calls_separate_from_last_minute_latency() {
        let mut metrics = DiskOperationMetrics::default();
        metrics.record(10, Duration::from_micros(5));
        metrics.record(69, Duration::from_micros(7));
        metrics.record(70, Duration::from_micros(11));

        assert_eq!(metrics.lifetime_calls.load(Ordering::Relaxed), 3);

        let window = metrics.last_minute_snapshot(70);
        assert_eq!(window.count, 2);
        assert_eq!(window.acc_time, 18_000);
    }

    #[test]
    fn timed_action_slot_snapshot_skips_writer_owned_slot() {
        let slot = TimedActionSlot::default();
        slot.unix_sec.store(70, Ordering::Relaxed);
        slot.count.store(2, Ordering::Relaxed);
        slot.acc_time.store(18_000, Ordering::Relaxed);
        slot.version.store(2, Ordering::Release);
        assert_eq!(slot.snapshot(), Some((70, 2, 18_000)));

        assert_eq!(slot.version.compare_exchange(2, 3, Ordering::AcqRel, Ordering::Relaxed), Ok(2));
        slot.unix_sec.store(71, Ordering::Relaxed);
        slot.count.store(1, Ordering::Relaxed);
        slot.acc_time.store(11_000, Ordering::Relaxed);
        assert_eq!(slot.snapshot(), None);

        slot.version.store(4, Ordering::Release);
        assert_eq!(slot.snapshot(), Some((71, 1, 11_000)));
    }

    #[test]
    fn disk_health_metrics_snapshot_exports_waiting_errors_and_operation_windows() {
        let metrics = DiskHealthMetricEpoch::default();
        metrics.record_operation_call("read_all");
        metrics.record_operation_latency("read_all", Duration::from_micros(13));
        metrics.record_availability_error();
        metrics.record_timeout_error();
        {
            let _guard = metrics.waiting_guard();
            let snapshot = metrics.metrics_snapshot();
            assert_eq!(snapshot.total_waiting, 1);
            assert_eq!(snapshot.total_errors_availability, 1);
            assert_eq!(snapshot.total_errors_timeout, 1);
            assert_eq!(snapshot.api_calls.get("read_all"), Some(&1));
            assert_eq!(snapshot.last_minute.get("read_all").map(|action| action.count), Some(1));
        }
    }

    #[test]
    fn disk_health_metrics_snapshot_excludes_recovery_monitor_waiting() {
        let health = DiskHealthTracker::new();
        let metrics = DiskHealthMetricEpoch::default();

        health.increment_waiting();
        let snapshot = metrics.metrics_snapshot();

        assert_eq!(health.waiting_count(), 1);
        assert_eq!(snapshot.total_waiting, 0);
    }

    #[test]
    fn disk_health_metrics_snapshot_keeps_expired_operation_windows() {
        let epoch = DiskHealthMetricEpoch::default();
        let metrics = epoch
            .predefined_operation_metric("read_all")
            .expect("read_all should have a preallocated metrics slot");
        metrics.record_call_atomic();
        metrics.record_latency_atomic(current_unix_secs().saturating_sub(60), Duration::from_micros(13));

        let snapshot = epoch.metrics_snapshot();

        assert_eq!(snapshot.api_calls.get("read_all"), Some(&1));
        assert_eq!(snapshot.last_minute.get("read_all").map(|action| action.count), Some(0));
    }

    #[test]
    fn disk_metric_epoch_recovers_poisoned_map_lock() {
        let epoch = DiskHealthMetricEpoch::default();
        let panic_result = catch_unwind(AssertUnwindSafe(|| {
            let _guard = epoch
                .fallback_operation_metrics
                .write()
                .expect("test should lock fallback operation metrics");
            panic!("poison disk operation metrics lock");
        }));

        assert!(panic_result.is_err());
        epoch.record_operation_call("custom_test_op");
        epoch.record_operation_latency("custom_test_op", Duration::from_micros(13));
        let snapshot = epoch.metrics_snapshot();

        assert_eq!(snapshot.api_calls.get("custom_test_op"), Some(&1));
    }

    #[test]
    fn reconnect_health_tracker_shares_metric_epoch_without_health_state() {
        let health = DiskHealthTracker::new();
        let metrics = Arc::new(DiskHealthMetricEpoch::default());
        metrics.record_operation_call("read_all");
        metrics.record_availability_error();
        health.set_faulty();

        let reconnect = ReconnectDiskHealthState {
            health: Arc::new(health.metric_epoch_for_reconnect()),
            metrics: metrics.clone(),
            io_admission: DiskIoAdmission::new("test-disk"),
        };
        metrics.record_operation_call("read_all");
        reconnect.metrics.record_timeout_error();

        assert!(!reconnect.health.is_faulty());
        let snapshot = reconnect.metrics.metrics_snapshot();
        assert_eq!(snapshot.api_calls.get("read_all"), Some(&2));
        assert_eq!(snapshot.total_errors_availability, 1);
        assert_eq!(snapshot.total_errors_timeout, 1);
    }

    #[tokio::test]
    async fn local_disk_health_wrapper_balances_task_cancellation() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = Arc::new(LocalDiskWrapper::new(disk, false));
        let task_wrapper = Arc::clone(&wrapper);
        let task = tokio::spawn(async move {
            task_wrapper
                .track_disk_health_with_op(
                    "test_pending",
                    || async { std::future::pending::<Result<()>>().await },
                    Duration::ZERO,
                )
                .await
        });

        tokio::time::timeout(Duration::from_secs(1), async {
            while wrapper.health.waiting_count() == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("operation should enter disk health tracking");
        task.abort();
        let _ = task.await;

        assert_eq!(wrapper.health.waiting_count(), 0);
        assert_eq!(wrapper.metrics_snapshot().api_calls.get("test_pending"), Some(&1));
    }

    #[tokio::test]
    async fn local_disk_health_wrapper_preserves_legacy_call_shape() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);

        wrapper
            .track_disk_health(|| async { Ok(()) }, Duration::ZERO)
            .await
            .expect("legacy health wrapper call should succeed");

        assert_eq!(wrapper.metrics_snapshot().api_calls.get("unknown"), Some(&1));
    }

    #[tokio::test]
    async fn rename_preflight_evidence_preserves_health_errors_and_owned_reply() {
        for source_exists in [false, true] {
            for guarded in [false, true] {
                let dir = tempfile::tempdir().expect("temp dir should be created");
                let endpoint = Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8"))
                    .expect("endpoint should parse");
                let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
                if source_exists {
                    disk.make_volume("source").await.expect("source volume should exist");
                }
                let wrapper = LocalDiskWrapper::new(disk, false);
                let drops = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let external_guard = guarded.then(|| Arc::new(DropProbe(Arc::clone(&drops))) as Arc<dyn Send + Sync>);
                let mut file_info = FileInfo::new("object", 1, 0);
                file_info.mod_time = Some(::time::OffsetDateTime::now_utc());
                file_info.erasure.index = 1;
                let observed = wrapper
                    .rename_data_observed("source", "object", &file_info, "missing-destination", "object", external_guard)
                    .await;
                assert!(observed.rejected_before_publication(), "normal access rejection must carry proof");
                assert!(matches!(observed.result, Err(DiskError::VolumeNotFound)));
                let snapshot = wrapper.metrics_snapshot();
                assert_eq!(snapshot.api_calls.get("rename_data"), Some(&1));
                assert_eq!(snapshot.total_writes, 0, "health tracking must not observe the rejection as Ok");
                assert_eq!(drops.load(Ordering::SeqCst), usize::from(guarded));

                wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
                let observed = wrapper
                    .rename_data_observed("source", "object", &file_info, "missing-destination", "object", None)
                    .await;
                assert!(!observed.rejected_before_publication(), "wrapper errors carry no local preflight proof");
                assert!(matches!(observed.result, Err(DiskError::FaultyDisk)));
                let snapshot = wrapper.metrics_snapshot();
                assert_eq!(snapshot.total_errors_availability, 1);
                assert_eq!(snapshot.total_writes, 0);
            }
        }
    }

    #[tokio::test]
    async fn local_disk_health_wrapper_counts_returned_availability_errors() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);

        let err = wrapper
            .track_disk_health_with_op("read_all", || async { Err::<(), DiskError>(DiskError::DiskNotFound) }, Duration::ZERO)
            .await
            .expect_err("returned availability error should propagate");

        assert_eq!(err, DiskError::DiskNotFound);
        let snapshot = wrapper.metrics_snapshot();
        assert_eq!(snapshot.api_calls.get("read_all"), Some(&1));
        assert_eq!(snapshot.total_errors_availability, 1);
    }

    #[tokio::test]
    async fn local_guarded_delete_capability_is_independent_of_faulty_or_stale_mutation_rejection() {
        for stale in [false, true] {
            let dir = tempfile::tempdir().expect("create local disk directory");
            let endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 disk path")).expect("parse local endpoint");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("create local disk"));
            let volume = "guarded-capability";
            let object = "object";
            disk.make_volume(volume).await.expect("create object volume");
            let mut info = FileInfo::new(object, 1, 0);
            info.name = object.to_owned();
            info.version_id = Some(Uuid::nil());
            info.data_dir = Some(Uuid::new_v4());
            info.mod_time = Some(::time::OffsetDateTime::now_utc());
            info.erasure.index = 1;
            info.size = 8;
            info.parts = vec![ObjectPartInfo {
                number: 1,
                size: 8,
                actual_size: 8,
                ..Default::default()
            }];
            info.data = Some(Bytes::from_static(b"original"));
            info.metadata.insert("etag".into(), "etag-a".into());
            info.set_inline_data();
            disk.write_metadata(volume, volume, object, info.clone())
                .await
                .expect("publish guarded fixture metadata");
            let generation = crate::disk::CurrentDeleteGeneration::from_file_info(&info).expect("capture object generation");
            let wrapper = LocalDiskWrapper::new(Arc::clone(&disk), false);
            let expected_error = if stale {
                let mut format_info = disk.format_info.write().await;
                format_info.id = Some(Uuid::new_v4());
                format_info.file_info = Some(tokio::fs::metadata(dir.path()).await.expect("local disk directory metadata"));
                format_info.last_check = Some(::time::OffsetDateTime::now_utc());
                drop(format_info);
                wrapper.set_disk_id_state(Some(Uuid::new_v4())).await;
                DiskError::DiskNotFound
            } else {
                wrapper.force_offline_for_test();
                DiskError::FaultyDisk
            };
            let object_dir = dir.path().join(volume).join(object);
            let metadata_path = object_dir.join(crate::disk::STORAGE_FORMAT_FILE);
            let before = tokio::fs::read(&metadata_path).await.expect("read original metadata");
            wrapper
                .supports_guarded_delete_versions()
                .await
                .expect("local binary capability is known even when the drive is unavailable");
            assert_eq!(
                wrapper.metrics_snapshot().total_errors_availability,
                0,
                "capability does not probe drive availability"
            );
            let transaction = Uuid::new_v4();
            let result = wrapper
                .delete_versions_guarded_recoverable(
                    volume,
                    vec![GuardedFileInfoVersions {
                        group: FileInfoVersions {
                            name: object.to_owned(),
                            versions: vec![FileInfo {
                                name: object.to_owned(),
                                version_id: info.version_id,
                                ..Default::default()
                            }],
                            ..Default::default()
                        },
                        expected_current: generation,
                    }],
                    DeleteOptions {
                        old_data_dir: Some(transaction),
                        ..Default::default()
                    },
                )
                .await;
            assert_eq!(result, vec![Some(expected_error)], "mutation availability checks remain enforced");
            assert_eq!(
                tokio::fs::read(&metadata_path)
                    .await
                    .expect("metadata survives rejected mutation"),
                before
            );
            assert!(
                !object_dir.join(transaction.to_string()).exists(),
                "rejected mutation creates no recovery record"
            );
            assert_eq!(wrapper.metrics_snapshot().total_errors_availability, 1);
        }
    }

    #[tokio::test]
    async fn scoped_local_file_cas_marks_health_and_identity_rejections() {
        const PATH: &str = ".heal-mrf-commit.1.bin";
        for stale in [false, true] {
            let dir = tempfile::tempdir().expect("local CAS fixture");
            let endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 fixture path")).expect("endpoint");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
            let wrapper = LocalDiskWrapper::new(Arc::clone(&disk), false);
            let expected = if stale {
                {
                    let mut format_info = disk.format_info.write().await;
                    format_info.id = Some(Uuid::new_v4());
                    format_info.file_info = Some(tokio::fs::metadata(dir.path()).await.expect("fixture metadata"));
                    format_info.last_check = Some(::time::OffsetDateTime::now_utc());
                }
                wrapper.set_disk_id_state(Some(Uuid::new_v4())).await;
                DiskError::DiskNotFound
            } else {
                wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
                DiskError::FaultyDisk
            };
            let replacement = Bytes::from_static(b"successor");
            let original = wrapper
                .compare_and_update_file(RUSTFS_META_BUCKET, PATH, None, Some(replacement.clone()))
                .await
                .expect_err("ordinary CAS rejects the same unavailable disk");
            assert_eq!(original, expected);
            assert!(!original.is_conditional_file_not_committed());

            let disk = crate::disk::Disk::Local(Box::new(wrapper));
            let error = disk
                .compare_and_update_local_file_while_waiting(RUSTFS_META_BUCKET, PATH, None, Some(replacement))
                .await
                .expect_err("checkpoint CAS is rejected before the operation starts");
            assert!(error.is_conditional_file_not_committed(), "{error:?}");
            assert!(!dir.path().join(RUSTFS_META_BUCKET).join(PATH).exists());
        }
    }

    #[tokio::test]
    async fn local_disk_health_wrapper_counts_faulty_precheck_rejections() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        let operation_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let operation_ran_in_call = Arc::clone(&operation_ran);

        let err = wrapper
            .track_disk_health_with_op(
                "read_all",
                || async move {
                    operation_ran_in_call.store(true, Ordering::Relaxed);
                    Ok(())
                },
                Duration::ZERO,
            )
            .await
            .expect_err("faulty generic wrapper call should be rejected before operation runs");

        assert_eq!(err, DiskError::FaultyDisk);
        assert!(!operation_ran.load(Ordering::Relaxed));
        let snapshot = wrapper.metrics_snapshot();
        assert_eq!(snapshot.api_calls.get("read_all"), Some(&1));
        assert_eq!(snapshot.total_errors_availability, 1);
    }

    #[tokio::test]
    async fn local_disk_health_wrapper_counts_stale_precheck_rejections() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        {
            let mut format_info = disk.format_info.write().await;
            format_info.id = Some(Uuid::new_v4());
            format_info.file_info = Some(
                tokio::fs::metadata(dir.path())
                    .await
                    .expect("temp dir metadata should be readable"),
            );
            format_info.last_check = Some(::time::OffsetDateTime::now_utc());
        }
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.set_disk_id_state(Some(Uuid::new_v4())).await;
        let operation_ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let operation_ran_in_call = Arc::clone(&operation_ran);

        let err = wrapper
            .track_disk_health_with_op(
                "write_all",
                || async move {
                    operation_ran_in_call.store(true, Ordering::Relaxed);
                    Ok(())
                },
                Duration::ZERO,
            )
            .await
            .expect_err("stale generic wrapper call should be rejected before operation runs");

        assert_eq!(err, DiskError::DiskNotFound);
        assert!(!operation_ran.load(Ordering::Relaxed));
        let snapshot = wrapper.metrics_snapshot();
        assert_eq!(snapshot.api_calls.get("write_all"), Some(&1));
        assert_eq!(snapshot.total_errors_availability, 1);
    }

    #[tokio::test]
    async fn local_online_status_matches_io_health_and_disk_identity() {
        let dir = tempfile::tempdir().expect("create a drive root");
        let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 root")).expect("local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let meta_dir = dir.path().join(RUSTFS_META_BUCKET);
        tokio::fs::create_dir_all(&meta_dir).await.expect("create metadata directory");
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        tokio::fs::write(meta_dir.join(FORMAT_CONFIG_FILE), format.to_json().expect("serialize format"))
            .await
            .expect("persist original identity");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("open formatted drive"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        assert!(wrapper.is_online().await, "healthy formatted drive is online");
        wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Suspect);
        assert!(wrapper.is_online().await, "suspect drives still admit foreground I/O");
        wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        assert!(!wrapper.is_online().await, "a readable format cannot make a faulty handle usable");
        assert!(!wrapper.health.mark_recovery_success(&endpoint, "test_probe"));
        assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Returning);
        assert!(
            !wrapper.is_online().await,
            "returning drives retain the faulty I/O gate until recovery completes"
        );
        wrapper.reset_health_for_store_init_retry();
        wrapper.set_disk_id_state(Some(Uuid::new_v4())).await;
        assert!(!wrapper.is_online().await, "healthy state must not bypass a mismatched disk identity");
    }

    #[tokio::test]
    async fn fresh_capacity_keeps_disk_identity_precheck_without_requiring_id_in_snapshot() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let mut endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let meta_dir = dir.path().join(RUSTFS_META_BUCKET);
        tokio::fs::create_dir_all(&meta_dir)
            .await
            .expect("metadata directory should be created");
        let mut format = FormatV3::new(1, 1);
        format.erasure.this = format.erasure.sets[0][0];
        tokio::fs::write(meta_dir.join(FORMAT_CONFIG_FILE), format.to_json().expect("format should serialize"))
            .await
            .expect("format should be written");

        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("formatted disk should open"));
        let disk_id = disk
            .get_disk_id()
            .await
            .expect("disk ID should be readable")
            .expect("formatted disk should have an ID");
        let wrapper = LocalDiskWrapper::new(Arc::clone(&disk), false);
        wrapper.set_disk_id_state(Some(disk_id)).await;

        let snapshot = wrapper
            .disk_info(&DiskInfoOptions {
                fresh_capacity: true,
                ..Default::default()
            })
            .await
            .expect("fresh capacity should pass when the disk identity matches");
        assert!(snapshot.fresh_capacity);
        assert!(snapshot.total > 0);
        assert!(snapshot.id.is_none(), "capacity-only snapshots should not expose the disk ID");

        let stale_wrapper = LocalDiskWrapper::new(disk, false);
        stale_wrapper.set_disk_id_state(Some(Uuid::nil())).await;
        let error = stale_wrapper
            .disk_info(&DiskInfoOptions {
                fresh_capacity: true,
                ..Default::default()
            })
            .await
            .expect_err("a stale disk identity must still be rejected before the capacity probe");
        assert_eq!(error, DiskError::DiskNotFound);
    }

    #[tokio::test]
    async fn delete_versions_counts_returned_batch_error_classes() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);

        wrapper.record_batch_delete_error_metrics(&[
            Some(DiskError::DiskNotFound),
            Some(DiskError::FaultyDisk),
            Some(DiskError::Timeout),
            None,
        ]);
        let snapshot = wrapper.metrics_snapshot();

        assert_eq!(snapshot.total_errors_availability, 1);
        assert_eq!(snapshot.total_errors_timeout, 1);
    }

    #[tokio::test]
    async fn local_disk_metrics_count_successful_write_and_delete_mutations() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);

        wrapper.make_volume("bucket").await.expect("volume should be created");
        wrapper
            .write_all("bucket", "object", Bytes::from_static(b"data"))
            .await
            .expect("object should be written");
        wrapper
            .delete("bucket", "object", DeleteOptions::default())
            .await
            .expect("object should be deleted");

        let snapshot = wrapper.metrics_snapshot();
        assert_eq!(snapshot.total_writes, 2);
        assert_eq!(snapshot.total_deletes, 1);
    }

    // A batch delete dropped while the disk call is in flight (for example by a
    // cancelled caller) must not leave the drive looking busy forever.
    #[tokio::test]
    async fn delete_versions_releases_waiting_slot_when_dropped() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(Arc::clone(&disk), false);
        wrapper.make_volume("bucket").await.expect("volume should be created");
        let object_path = disk.get_object_path("bucket", "object").expect("object path");
        // Holding the object's metadata lease parks the disk call before it mutates anything.
        let metadata_lease = crate::disk::os::acquire_metadata_mutation_lease(&object_path, None)
            .await
            .expect("metadata lease");

        let mut delete = Box::pin(wrapper.delete_versions(
            "bucket",
            vec![FileInfoVersions {
                name: "object".to_string(),
                versions: vec![FileInfo::default()],
                ..Default::default()
            }],
            DeleteOptions::default(),
        ));
        assert!(
            futures::poll!(delete.as_mut()).is_pending(),
            "the disk call should wait for the metadata lease"
        );
        assert_eq!(wrapper.health.waiting_count(), 1);

        drop(delete);
        assert_eq!(wrapper.health.waiting_count(), 0, "a dropped delete must release its waiting slot");
        drop(metadata_lease);
    }

    #[tokio::test]
    async fn delete_versions_counts_faulty_drive_availability_rejection() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);

        let result = wrapper
            .delete_versions("bucket", vec![FileInfoVersions::default()], DeleteOptions::default())
            .await;

        assert_eq!(result.len(), 1);
        assert!(matches!(result.first(), Some(Some(DiskError::FaultyDisk))));
        let snapshot = wrapper.metrics_snapshot();
        assert_eq!(snapshot.api_calls.get("delete_versions"), Some(&1));
        assert_eq!(snapshot.total_errors_availability, 1);
    }

    #[tokio::test]
    async fn disk_info_counts_faulty_noop_metrics_rejection() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);

        let err = wrapper
            .disk_info(&DiskInfoOptions {
                noop: true,
                metrics: true,
                ..Default::default()
            })
            .await
            .expect_err("faulty disk_info should be rejected");

        assert_eq!(err, DiskError::FaultyDisk);
        let snapshot = wrapper.metrics_snapshot();
        assert_eq!(snapshot.api_calls.get("disk_info"), Some(&1));
        assert_eq!(snapshot.total_errors_availability, 1);
    }

    #[tokio::test]
    async fn delete_versions_counts_stale_drive_availability_rejection() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        {
            let mut format_info = disk.format_info.write().await;
            format_info.id = Some(Uuid::new_v4());
            format_info.file_info = Some(
                tokio::fs::metadata(dir.path())
                    .await
                    .expect("temp dir metadata should be readable"),
            );
            format_info.last_check = Some(::time::OffsetDateTime::now_utc());
        }
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.set_disk_id_state(Some(Uuid::new_v4())).await;

        let result = wrapper
            .delete_versions("bucket", vec![FileInfoVersions::default()], DeleteOptions::default())
            .await;

        assert_eq!(result.len(), 1);
        assert!(matches!(result.first(), Some(Some(DiskError::DiskNotFound))));
        let snapshot = wrapper.metrics_snapshot();
        assert_eq!(snapshot.api_calls.get("delete_versions"), Some(&1));
        assert_eq!(snapshot.total_errors_availability, 1);
    }

    impl AsyncWrite for PendingWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<io::Result<usize>> {
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn drive_metadata_timeout_uses_default_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE, || {
                    assert_eq!(
                        get_drive_metadata_timeout(),
                        Duration::from_secs(rustfs_config::DEFAULT_DRIVE_METADATA_TIMEOUT_SECS)
                    );
                });
            });
        });
    }

    #[test]
    fn drive_metadata_timeout_uses_high_latency_profile_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                temp_env::with_var(
                    rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE,
                    Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY),
                    || {
                        assert_eq!(
                            get_drive_metadata_timeout(),
                            Duration::from_secs(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS)
                        );
                    },
                );
            });
        });
    }

    #[test]
    fn drive_metadata_timeout_invalid_profile_falls_back_to_default() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                temp_env::with_var(rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE, Some("invalid"), || {
                    assert_eq!(
                        get_drive_metadata_timeout(),
                        Duration::from_secs(rustfs_config::DEFAULT_DRIVE_METADATA_TIMEOUT_SECS)
                    );
                });
            });
        });
    }

    #[test]
    fn drive_metadata_timeout_uses_legacy_fallback_when_canonical_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS, || {
            temp_env::with_var(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("17"), || {
                assert_eq!(get_drive_metadata_timeout(), Duration::from_secs(17));
            });
        });
    }

    #[test]
    fn drive_metadata_timeout_prefers_canonical_over_legacy() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_METADATA_TIMEOUT_SECS, Some("7"), || {
            temp_env::with_var(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("17"), || {
                assert_eq!(get_drive_metadata_timeout(), Duration::from_secs(7));
            });
        });
    }

    #[test]
    fn drive_walkdir_timeout_uses_default_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE, || {
                    assert_eq!(
                        get_drive_walkdir_timeout(),
                        Duration::from_secs(rustfs_config::DEFAULT_DRIVE_WALKDIR_TIMEOUT_SECS)
                    );
                });
            });
        });
    }

    #[test]
    fn drive_walkdir_stall_timeout_uses_default_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_WALKDIR_STALL_TIMEOUT_SECS, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE, || {
                    assert_eq!(
                        get_drive_walkdir_stall_timeout(),
                        Duration::from_secs(rustfs_config::DEFAULT_DRIVE_WALKDIR_STALL_TIMEOUT_SECS)
                    );
                });
            });
        });
    }

    #[test]
    fn drive_walkdir_peek_timeout_uses_wider_default_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_WALKDIR_PEEK_TIMEOUT_SECS, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_WALKDIR_STALL_TIMEOUT_SECS, || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                    temp_env::with_var_unset(rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE, || {
                        assert_eq!(
                            get_drive_walkdir_peek_timeout(),
                            Duration::from_secs(rustfs_config::DEFAULT_DRIVE_WALKDIR_PEEK_TIMEOUT_SECS)
                        );
                    });
                });
            });
        });
    }

    #[test]
    fn drive_walkdir_peek_timeout_is_never_stricter_than_stall_timeout() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_WALKDIR_PEEK_TIMEOUT_SECS, Some("3"), || {
            temp_env::with_var(rustfs_config::ENV_DRIVE_WALKDIR_STALL_TIMEOUT_SECS, Some("13"), || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                    assert_eq!(get_drive_walkdir_peek_timeout(), Duration::from_secs(13));
                });
            });
        });
    }

    #[test]
    fn drive_walkdir_peek_timeout_prefers_canonical_over_legacy() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_WALKDIR_PEEK_TIMEOUT_SECS, Some("23"), || {
            temp_env::with_var(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("17"), || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_WALKDIR_STALL_TIMEOUT_SECS, || {
                    assert_eq!(get_drive_walkdir_peek_timeout(), Duration::from_secs(23));
                });
            });
        });
    }

    #[test]
    fn drive_walkdir_peek_timeout_uses_high_latency_profile_default() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_WALKDIR_PEEK_TIMEOUT_SECS, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_WALKDIR_STALL_TIMEOUT_SECS, || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                    temp_env::with_var(
                        rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE,
                        Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY),
                        || {
                            assert_eq!(
                                get_drive_walkdir_peek_timeout(),
                                Duration::from_secs(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS * 2)
                            );
                        },
                    );
                });
            });
        });
    }

    #[test]
    fn drive_walkdir_timeout_prefers_canonical_over_legacy() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS, Some("11"), || {
            temp_env::with_var(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("17"), || {
                assert_eq!(get_drive_walkdir_timeout(), Duration::from_secs(11));
            });
        });
    }

    #[test]
    fn drive_walkdir_stall_timeout_prefers_canonical_over_legacy() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_WALKDIR_STALL_TIMEOUT_SECS, Some("13"), || {
            temp_env::with_var(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("17"), || {
                assert_eq!(get_drive_walkdir_stall_timeout(), Duration::from_secs(13));
            });
        });
    }

    #[test]
    fn object_disk_write_stall_timeout_default_and_override() {
        temp_env::with_var_unset(rustfs_config::ENV_OBJECT_DISK_WRITE_STALL_TIMEOUT, || {
            assert_eq!(
                get_object_disk_write_stall_timeout(),
                Duration::from_secs(rustfs_config::DEFAULT_OBJECT_DISK_WRITE_STALL_TIMEOUT)
            );
        });
        temp_env::with_var(rustfs_config::ENV_OBJECT_DISK_WRITE_STALL_TIMEOUT, Some("9"), || {
            assert_eq!(get_object_disk_write_stall_timeout(), Duration::from_secs(9));
        });
        temp_env::with_var(rustfs_config::ENV_OBJECT_DISK_WRITE_STALL_TIMEOUT, Some("0"), || {
            assert!(get_object_disk_write_stall_timeout().is_zero(), "0 disables the stall deadline");
        });
    }

    #[test]
    fn object_disk_write_absolute_cap_defaults_disabled() {
        temp_env::with_var_unset(rustfs_config::ENV_OBJECT_DISK_WRITE_ABSOLUTE_CAP, || {
            assert!(get_object_disk_write_absolute_cap().is_zero(), "absolute cap is disabled by default");
        });
        temp_env::with_var(rustfs_config::ENV_OBJECT_DISK_WRITE_ABSOLUTE_CAP, Some("120"), || {
            assert_eq!(get_object_disk_write_absolute_cap(), Duration::from_secs(120));
        });
    }

    #[test]
    fn object_disk_read_timeout_uses_default_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                temp_env::with_var_unset(rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE, || {
                    assert_eq!(
                        get_object_disk_read_timeout(),
                        Duration::from_secs(rustfs_config::DEFAULT_OBJECT_DISK_READ_TIMEOUT)
                    );
                });
            });
        });
    }

    #[test]
    fn object_disk_read_timeout_uses_high_latency_profile_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, || {
            temp_env::with_var_unset(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, || {
                temp_env::with_var(
                    rustfs_config::ENV_DRIVE_TIMEOUT_PROFILE,
                    Some(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY),
                    || {
                        assert_eq!(
                            get_object_disk_read_timeout(),
                            Duration::from_secs(rustfs_config::DRIVE_TIMEOUT_PROFILE_HIGH_LATENCY_SECS)
                        );
                    },
                );
            });
        });
    }

    #[test]
    fn object_disk_read_timeout_prefers_canonical_over_legacy() {
        temp_env::with_var(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("7"), || {
            temp_env::with_var(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("17"), || {
                assert_eq!(get_object_disk_read_timeout(), Duration::from_secs(7));
            });
        });
    }

    #[test]
    fn drive_active_check_interval_uses_default_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_ACTIVE_CHECK_INTERVAL_SECS, || {
            assert_eq!(
                get_drive_active_check_interval(),
                Duration::from_secs(rustfs_config::DEFAULT_DRIVE_ACTIVE_CHECK_INTERVAL_SECS)
            );
        });
    }

    #[test]
    fn drive_active_check_interval_reads_env_override() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_ACTIVE_CHECK_INTERVAL_SECS, Some("3"), || {
            assert_eq!(get_drive_active_check_interval(), Duration::from_secs(3));
        });
    }

    #[test]
    fn drive_active_check_timeout_uses_default_when_unset() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS, || {
            assert_eq!(
                get_drive_active_check_timeout(),
                Duration::from_secs(rustfs_config::DEFAULT_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS)
            );
        });
    }

    #[test]
    fn drive_active_check_timeout_reads_env_override() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_ACTIVE_CHECK_TIMEOUT_SECS, Some("1"), || {
            assert_eq!(get_drive_active_check_timeout(), Duration::from_secs(1));
        });
    }

    #[test]
    fn directory_recovery_wakes_when_an_existing_handle_returns_online() {
        let health = DiskHealthTracker::new();
        let epoch = health.online_recovery_epoch();
        health.publish_state(RuntimeDriveHealthState::Offline, DISK_HEALTH_FAULTY);
        let mut hints = crate::runtime::directory_recovery::HINTS.subscribe();
        health.publish_state(RuntimeDriveHealthState::Online, DISK_HEALTH_OK);
        assert!(matches!(
            hints.try_recv(),
            Ok(()) | Err(tokio::sync::broadcast::error::TryRecvError::Lagged(_))
        ));
        health.publish_state(RuntimeDriveHealthState::Online, DISK_HEALTH_OK);
        assert_eq!(health.online_recovery_epoch(), epoch + 1);
    }

    #[test]
    fn runtime_state_transitions_from_online_to_suspect_then_offline() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_SUSPECT_FAILURE_THRESHOLD, Some("2"), || {
            let endpoint = Endpoint::try_from("/tmp/runtime-state-disk").expect("endpoint should parse");
            let health = DiskHealthTracker::new();

            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);
            assert!(!health.mark_failure(&endpoint, "timeout"));
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Suspect);
            assert!(!health.is_faulty());

            assert!(health.mark_failure(&endpoint, "timeout"));
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);
            assert!(health.is_faulty());
            assert!(health.offline_duration().is_some());
        });
    }

    #[test]
    fn runtime_state_transitions_back_online_after_recovery_threshold() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_SUSPECT_FAILURE_THRESHOLD, Some("2"), || {
            let endpoint = Endpoint::try_from("/tmp/runtime-state-recovery").expect("endpoint should parse");
            let health = DiskHealthTracker::new();

            health.mark_failure(&endpoint, "timeout");
            health.mark_failure(&endpoint, "timeout");
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);

            assert!(!health.mark_recovery_success(&endpoint, "probe"));
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Returning);

            assert!(!health.mark_recovery_success(&endpoint, "probe"));
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Returning);

            assert!(health.mark_recovery_success(&endpoint, "probe"));
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);
            assert!(health.offline_duration().is_none());
        });
    }

    #[test]
    #[serial_test::serial]
    fn concurrent_failure_and_recovery_publish_one_health_snapshot() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_SUSPECT_FAILURE_THRESHOLD, Some("2"), || {
            let endpoint = Endpoint::try_from("/tmp/concurrent-health-snapshot").expect("endpoint should parse");
            let health = Arc::new(DiskHealthTracker::new());
            let transition_guard = health
                .transition_lock
                .lock()
                .expect("health transition lock should not be poisoned");
            let start = Arc::new(std::sync::Barrier::new(3));
            let (completed_tx, completed_rx) = std::sync::mpsc::channel();
            let workers = (0..2)
                .map(|_| {
                    let health = Arc::clone(&health);
                    let endpoint = endpoint.clone();
                    let start = Arc::clone(&start);
                    let completed_tx = completed_tx.clone();
                    std::thread::spawn(move || {
                        start.wait();
                        health.mark_failure(&endpoint, "concurrent_test");
                        completed_tx.send(()).expect("completion receiver should remain available");
                    })
                })
                .collect::<Vec<_>>();

            start.wait();
            assert!(
                matches!(
                    completed_rx.recv_timeout(Duration::from_millis(250)),
                    Err(std::sync::mpsc::RecvTimeoutError::Timeout)
                ),
                "concurrent transitions must wait for the serialization lock"
            );
            drop(transition_guard);
            completed_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("first failure transition should complete after lock release");
            completed_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("second failure transition should complete after lock release");
            for worker in workers {
                worker.join().expect("health transition worker should not panic");
            }

            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);
            assert!(health.is_faulty());
            assert_eq!(health.consecutive_failures.load(Ordering::Acquire), 2);
        });
    }

    #[test]
    fn operation_success_recovers_suspect_drive_without_faulting() {
        let endpoint = Endpoint::try_from("/tmp/runtime-state-suspect-success").expect("endpoint should parse");
        let health = DiskHealthTracker::new();

        assert!(!health.mark_failure(&endpoint, "timeout"));
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Suspect);
        assert!(!health.is_faulty());

        health.record_operation_success(&endpoint, "operation_success");
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(!health.is_faulty());
        assert!(health.offline_duration().is_none());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn batch_delete_head_precheck_io_failure_cannot_recover_a_suspect_disk() {
        let dir = tempfile::tempdir_in("/tmp").expect("short path for the Unix socket");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("drive path")).expect("local endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local drive"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        let object = dir.path().join("bucket/broken");
        std::fs::create_dir_all(&object).expect("create object directory");
        // A socket reliably fails a regular file open even when tests run as root.
        let _socket = std::os::unix::net::UnixListener::bind(object.join("xl.meta")).expect("bind unreadable head");
        assert!(!wrapper.health.mark_failure(&endpoint, "timeout"));
        assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Suspect);
        let before = wrapper.health.completed_ops();
        let error = wrapper
            .precheck_delete_heads("bucket", &["missing", "broken"])
            .await
            .expect_err("a failed open must fail the entire probe");
        assert!(matches!(error, DiskError::Io(_)), "unexpected probe error: {error:?}");
        assert_eq!(wrapper.health.completed_ops(), before);
        assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Suspect);
    }

    #[tokio::test]
    async fn scoped_operation_timeout_is_per_disk_and_preserves_caller_policy() {
        let directories = [
            tempfile::tempdir().expect("faulted drive"),
            tempfile::tempdir().expect("healthy drive"),
        ];
        let mut wrappers = Vec::new();
        for directory in &directories {
            let endpoint = Endpoint::try_from(directory.path().to_str().expect("UTF-8 drive path")).expect("drive endpoint");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local drive"));
            wrappers.push(LocalDiskWrapper::new(disk, false));
        }
        let reconnected = LocalDiskWrapper::new_with_reconnect_state(
            Arc::clone(&wrappers[0].disk),
            false,
            Some(wrappers[0].health_tracker_epoch_for_reconnect()),
        );
        let scope = wrappers[0].override_operation_timeout_for_test(Duration::from_secs(1));
        tokio::time::pause();
        let operation = || async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(())
        };
        let (faulted, healthy) = tokio::join!(
            reconnected.track_disk_health_with_op_and_timeout_action(
                "read_metadata",
                operation,
                Duration::from_secs(3),
                TimeoutHealthAction::IgnoreFailure,
            ),
            wrappers[1].track_disk_health_with_op_and_timeout_action(
                "read_metadata",
                operation,
                Duration::from_secs(3),
                TimeoutHealthAction::IgnoreFailure,
            ),
        );
        assert_eq!(faulted.expect_err("only the selected drive must time out"), DiskError::Timeout);
        healthy.expect("healthy drive keeps its caller's deadline");
        let shorter_started = tokio::time::Instant::now();
        let shorter = wrappers[0]
            .track_disk_health_with_op_and_timeout_action(
                "read_metadata",
                operation,
                Duration::from_millis(500),
                TimeoutHealthAction::IgnoreFailure,
            )
            .await;
        assert_eq!(shorter.expect_err("fault injection cannot extend a caller deadline"), DiskError::Timeout);
        assert!(shorter_started.elapsed() < Duration::from_secs(1));
        wrappers[0]
            .track_disk_health_with_op("read_metadata", operation, Duration::ZERO)
            .await
            .expect("explicit unbounded physical ownership cannot acquire a test deadline");
        drop(scope);
        reconnected
            .track_disk_health_with_op("read_metadata", operation, Duration::from_secs(3))
            .await
            .expect("dropping the scope restores reconnected callers' deadlines");
    }

    #[tokio::test]
    async fn ignored_timeout_does_not_mark_drive_failure() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);

        let result = wrapper
            .track_disk_health_with_op_and_timeout_action(
                "walk_dir",
                || async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok(())
                },
                Duration::from_millis(1),
                TimeoutHealthAction::IgnoreFailure,
            )
            .await;

        assert_eq!(result.expect_err("operation should time out"), DiskError::Timeout);
        assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(!wrapper.health.is_faulty());
    }

    struct WalkMetricsGate(bool);

    impl WalkMetricsGate {
        fn enable() -> Self {
            let previous = rustfs_io_metrics::metrics_enabled();
            rustfs_io_metrics::set_metrics_enabled(true);
            Self(previous)
        }
    }

    impl Drop for WalkMetricsGate {
        fn drop(&mut self) {
            rustfs_io_metrics::set_metrics_enabled(self.0);
        }
    }

    #[test]
    #[serial_test::serial]
    fn local_walk_writer_forwards_vectored_flush_shutdown_and_pending() {
        struct Writer {
            bytes: Vec<u8>,
            pending: bool,
            vectored: bool,
        }
        impl AsyncWrite for Writer {
            fn poll_write(mut self: Pin<&mut Self>, _: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
                if self.pending {
                    return Poll::Pending;
                }
                let written = buf.len().min(3);
                self.bytes.extend_from_slice(&buf[..written]);
                Poll::Ready(Ok(written))
            }
            fn poll_write_vectored(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
                bufs: &[io::IoSlice<'_>],
            ) -> Poll<io::Result<usize>> {
                if self.pending {
                    return Poll::Pending;
                }
                let mut written = 0;
                for buf in bufs {
                    let take = buf.len().min(3 - written);
                    self.bytes.extend_from_slice(&buf[..take]);
                    written += take;
                }
                Poll::Ready(Ok(written))
            }
            fn is_write_vectored(&self) -> bool {
                self.vectored
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Err(io::Error::from(io::ErrorKind::PermissionDenied)))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
            }
        }
        let _gate = WalkMetricsGate::enable();
        let recorder = crate::test_metrics::CapturingRecorder::default();
        metrics::with_local_recorder(&recorder, || {
            let mut observation = LocalWalkGuard::start();
            let mut downstream = Writer {
                bytes: Vec::new(),
                pending: true,
                vectored: true,
            };
            {
                let mut writer = ObservedLocalWalkWriter {
                    inner: &mut downstream,
                    observation: &mut observation,
                };
                let mut cx = Context::from_waker(futures::task::noop_waker_ref());
                assert!(writer.is_write_vectored());
                assert!(Pin::new(&mut writer).poll_write(&mut cx, b"abc").is_pending());
                let bufs = [io::IoSlice::new(b"de"), io::IoSlice::new(b"fg")];
                assert!(Pin::new(&mut writer).poll_write_vectored(&mut cx, &bufs).is_pending());
                writer.inner.pending = false;
                assert!(matches!(Pin::new(&mut writer).poll_write(&mut cx, b"abcdef"), Poll::Ready(Ok(3))));
                assert!(matches!(Pin::new(&mut writer).poll_write_vectored(&mut cx, &bufs), Poll::Ready(Ok(3))));
                assert!(matches!(Pin::new(&mut writer).poll_write(&mut cx, b""), Poll::Ready(Ok(0))));
                assert!(
                    matches!(Pin::new(&mut writer).poll_flush(&mut cx), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::PermissionDenied)
                );
                assert!(
                    matches!(Pin::new(&mut writer).poll_shutdown(&mut cx), Poll::Ready(Err(error)) if error.kind() == io::ErrorKind::BrokenPipe)
                );
                writer.inner.vectored = false;
                assert!(!writer.is_write_vectored());
            }
            assert_eq!(downstream.bytes, b"abcdef");
        });
        assert_eq!(recorder.counter_value("rustfs_local_walk_written_bytes_total", &[]), 6);
    }

    #[test]
    #[serial_test::serial]
    fn local_walk_metrics_preserve_real_output_errors_cancellation_and_timeout() {
        struct PrefixWriter {
            bytes: Vec<u8>,
            limit: usize,
            pending: bool,
            reached_limit: Arc<AtomicBool>,
        }
        impl AsyncWrite for PrefixWriter {
            fn poll_write(mut self: Pin<&mut Self>, _: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
                if self.bytes.len() == self.limit {
                    self.reached_limit.store(true, Ordering::Relaxed);
                    return if self.pending {
                        Poll::Pending
                    } else {
                        Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe)))
                    };
                }
                let written = buf.len().min(7).min(self.limit - self.bytes.len());
                self.bytes.extend_from_slice(&buf[..written]);
                Poll::Ready(Ok(written))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                self.poll_flush(cx)
            }
        }
        let _gate = WalkMetricsGate::enable();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("local walk runtime");
        let dir = tempfile::tempdir().expect("local walk directory");
        let (wrapper, options, expected) = runtime.block_on(async {
            let endpoint = Endpoint::try_from(dir.path().to_str().expect("UTF-8 directory")).expect("local endpoint");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk"));
            let wrapper = LocalDiskWrapper::new(disk, false);
            let bucket = "walk-metrics-test";
            wrapper.make_volume(bucket).await.expect("local walk bucket");
            let mut file_info = FileInfo::new(&format!("{bucket}/object"), 1, 0);
            file_info.volume = bucket.to_owned();
            file_info.name = "object".to_owned();
            file_info.mod_time = Some(::time::OffsetDateTime::now_utc());
            file_info.erasure.index = 1;
            wrapper
                .write_metadata("", bucket, "object", file_info)
                .await
                .expect("local walk metadata");
            let options = WalkDirOptions {
                bucket: bucket.to_owned(),
                recursive: true,
                ..Default::default()
            };
            let mut expected = Vec::new();
            wrapper
                .walk_dir(options.clone(), &mut expected)
                .await
                .expect("reference local walk");
            assert!(expected.len() > 7, "fixture must reach a partial downstream write");
            (wrapper, options, expected)
        });
        for case in ["ok", "write_error", "cancelled", "timeout"] {
            let recorder = crate::test_metrics::CapturingRecorder::default();
            metrics::with_local_recorder(&recorder, || {
                runtime.block_on(async {
                    let reached_limit = Arc::new(AtomicBool::new(false));
                    let mut writer = PrefixWriter {
                        bytes: Vec::new(),
                        limit: if case == "ok" { usize::MAX } else { 7 },
                        pending: matches!(case, "cancelled" | "timeout"),
                        reached_limit: Arc::clone(&reached_limit),
                    };
                    let mut options = options.clone();
                    if case == "cancelled" {
                        options.skip_total_timeout = true;
                        let mut walk = Box::pin(wrapper.walk_dir(options, &mut writer));
                        tokio::time::timeout(
                            Duration::from_secs(10),
                            futures::future::poll_fn(|cx| {
                                use std::future::Future;
                                assert!(walk.as_mut().poll(cx).is_pending(), "walk must reach downstream backpressure");
                                if reached_limit.load(Ordering::Relaxed) {
                                    Poll::Ready(())
                                } else {
                                    Poll::Pending
                                }
                            }),
                        )
                        .await
                        .expect("walk must reach the writer before cancellation");
                        drop(walk);
                    } else {
                        if case == "timeout" {
                            options.timeout_ms = Some(100);
                        }
                        let result = wrapper.walk_dir(options, &mut writer).await;
                        match case {
                            "ok" => result.expect("short downstream writes preserve success"),
                            "write_error" => {
                                assert!(matches!(result, Err(DiskError::Io(error)) if error.kind() == io::ErrorKind::BrokenPipe))
                            }
                            "timeout" => {
                                assert_eq!(result.expect_err("backpressured walk must time out"), DiskError::Timeout);
                                assert!(reached_limit.load(Ordering::Relaxed), "timeout must occur after downstream progress");
                            }
                            _ => unreachable!("bounded test cases"),
                        }
                    }
                    let accepted = if case == "ok" { expected.len() } else { 7 };
                    assert_eq!(writer.bytes, expected[..accepted], "exact accepted prefix for {case}");
                    assert_eq!(
                        recorder.counter_value("rustfs_local_walk_written_bytes_total", &[]),
                        u64::try_from(accepted).expect("fixture length fits")
                    );
                    assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
                    assert!(!wrapper.health.is_faulty());
                    assert_eq!(wrapper.health.waiting_count(), 0, "walk must release health tracking");
                })
            });
            let outcome = match case {
                "ok" => "ok",
                "cancelled" => "cancelled",
                _ => "error",
            };
            assert_eq!(recorder.counter_value("rustfs_local_walk_started_total", &[]), 1, "{case}");
            assert_eq!(
                recorder.counter_value("rustfs_local_walk_completed_total", &[("outcome", outcome)]),
                1,
                "{case}"
            );
            assert_eq!(recorder.histogram_sample_count("rustfs_local_walk_duration_seconds"), 1, "{case}");
        }
    }

    #[tokio::test]
    async fn walk_dir_writer_backpressure_timeout_does_not_mark_drive_failure() {
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS, Some("1")),
                (
                    rustfs_config::ENV_DRIVE_TIMEOUT_HEALTH_ACTION,
                    Some(rustfs_config::DRIVE_TIMEOUT_HEALTH_ACTION_IGNORE_SCANNER),
                ),
            ],
            async {
                let dir = tempfile::tempdir().expect("temp dir should be created");
                let endpoint = Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8"))
                    .expect("endpoint should parse");
                let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
                let wrapper = LocalDiskWrapper::new(disk, false);
                let bucket = "test-bucket";
                let object = "test-object";

                wrapper.make_volume(bucket).await.expect("bucket should be created");

                let mut file_info = FileInfo::new(&format!("{bucket}/{object}"), 1, 0);
                file_info.volume = bucket.to_string();
                file_info.name = object.to_string();
                file_info.mod_time = Some(::time::OffsetDateTime::now_utc());
                file_info.erasure.index = 1;

                wrapper
                    .write_metadata("", bucket, object, file_info)
                    .await
                    .expect("object metadata should be written");

                let mut writer = PendingWriter;
                let result = wrapper
                    .walk_dir(
                        WalkDirOptions {
                            bucket: bucket.to_string(),
                            recursive: true,
                            ..Default::default()
                        },
                        &mut writer,
                    )
                    .await;

                assert_eq!(result.expect_err("walk_dir should time out"), DiskError::Timeout);
                assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
                assert!(!wrapper.health.is_faulty());
            },
        )
        .await;
    }

    #[tokio::test]
    async fn walk_dir_writer_backpressure_timeout_does_not_mark_drive_failure_by_default() {
        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS, Some("1"))], async {
            let dir = tempfile::tempdir().expect("temp dir should be created");
            let endpoint =
                Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
            let wrapper = LocalDiskWrapper::new(disk, false);
            let bucket = "test-bucket";
            let object = "test-object";

            wrapper.make_volume(bucket).await.expect("bucket should be created");

            let mut file_info = FileInfo::new(&format!("{bucket}/{object}"), 1, 0);
            file_info.volume = bucket.to_string();
            file_info.name = object.to_string();
            file_info.mod_time = Some(::time::OffsetDateTime::now_utc());
            file_info.erasure.index = 1;

            wrapper
                .write_metadata("", bucket, object, file_info)
                .await
                .expect("object metadata should be written");

            let mut writer = PendingWriter;
            let result = wrapper
                .walk_dir(
                    WalkDirOptions {
                        bucket: bucket.to_string(),
                        recursive: true,
                        ..Default::default()
                    },
                    &mut writer,
                )
                .await;

            assert_eq!(result.expect_err("walk_dir should time out"), DiskError::Timeout);
            assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
            assert!(!wrapper.health.is_faulty());
        })
        .await;
    }

    #[tokio::test]
    async fn walk_dir_uses_per_request_timeout_before_env_default() {
        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS, Some("60"))], async {
            let dir = tempfile::tempdir().expect("temp dir should be created");
            let endpoint =
                Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
            let wrapper = LocalDiskWrapper::new(disk, false);
            let bucket = "test-bucket";
            let object = "test-object";

            wrapper.make_volume(bucket).await.expect("bucket should be created");

            let mut file_info = FileInfo::new(&format!("{bucket}/{object}"), 1, 0);
            file_info.volume = bucket.to_string();
            file_info.name = object.to_string();
            file_info.mod_time = Some(::time::OffsetDateTime::now_utc());
            file_info.erasure.index = 1;

            wrapper
                .write_metadata("", bucket, object, file_info)
                .await
                .expect("object metadata should be written");

            let mut writer = PendingWriter;
            let result = wrapper
                .walk_dir(
                    WalkDirOptions {
                        bucket: bucket.to_string(),
                        recursive: true,
                        timeout_ms: Some(10),
                        ..Default::default()
                    },
                    &mut writer,
                )
                .await;

            assert_eq!(result.expect_err("walk_dir should use per-request timeout"), DiskError::Timeout);
            assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
            assert!(!wrapper.health.is_faulty());
        })
        .await;
    }

    #[tokio::test]
    async fn walk_dir_total_timeout_disable_modes_keep_stream_pending() {
        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS, Some("1"))], async {
            let dir = tempfile::tempdir().expect("temp dir should be created");
            let endpoint =
                Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
            let wrapper = LocalDiskWrapper::new(disk, false);
            let bucket = "test-bucket";
            let object = "test-object";

            wrapper.make_volume(bucket).await.expect("bucket should be created");

            let mut file_info = FileInfo::new(&format!("{bucket}/{object}"), 1, 0);
            file_info.volume = bucket.to_string();
            file_info.name = object.to_string();
            file_info.mod_time = Some(::time::OffsetDateTime::now_utc());
            file_info.erasure.index = 1;

            wrapper
                .write_metadata("", bucket, object, file_info)
                .await
                .expect("object metadata should be written");

            for (reason, options) in [
                (
                    "skip_total_timeout",
                    WalkDirOptions {
                        bucket: bucket.to_string(),
                        recursive: true,
                        skip_total_timeout: true,
                        ..Default::default()
                    },
                ),
                (
                    "zero per-request timeout",
                    WalkDirOptions {
                        bucket: bucket.to_string(),
                        recursive: true,
                        timeout_ms: Some(0),
                        stall_timeout_ms: None,
                        ..Default::default()
                    },
                ),
            ] {
                let mut writer = PendingWriter;
                let result = tokio::time::timeout(Duration::from_millis(1_100), wrapper.walk_dir(options, &mut writer)).await;

                assert!(result.is_err(), "{reason} should leave backpressured walk pending");
                assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
                assert!(!wrapper.health.is_faulty());
            }
        })
        .await;
    }

    #[tokio::test]
    async fn walk_dir_timeout_does_not_break_followup_stat_volume() {
        temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_WALKDIR_TIMEOUT_SECS, Some("1"))], async {
            let dir = tempfile::tempdir().expect("temp dir should be created");
            let endpoint =
                Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
            let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
            let wrapper = LocalDiskWrapper::new(disk, false);
            let bucket = "test-bucket";
            let object = "test-object";

            wrapper.make_volume(bucket).await.expect("bucket should be created");

            let mut file_info = FileInfo::new(&format!("{bucket}/{object}"), 1, 0);
            file_info.volume = bucket.to_string();
            file_info.name = object.to_string();
            file_info.mod_time = Some(::time::OffsetDateTime::now_utc());
            file_info.erasure.index = 1;

            wrapper
                .write_metadata("", bucket, object, file_info)
                .await
                .expect("object metadata should be written");

            let mut writer = PendingWriter;
            let walk_err = wrapper
                .walk_dir(
                    WalkDirOptions {
                        bucket: bucket.to_string(),
                        recursive: true,
                        ..Default::default()
                    },
                    &mut writer,
                )
                .await
                .expect_err("walk_dir should time out");

            assert_eq!(walk_err, DiskError::Timeout);
            assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
            assert!(!wrapper.health.is_faulty());
            assert_eq!(wrapper.metrics_snapshot().total_errors_timeout, 1);

            let info = wrapper
                .stat_volume(bucket)
                .await
                .expect("follow-up bucket stat should still succeed after walk timeout");
            assert_eq!(info.name, bucket);
            assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Online);
            assert!(!wrapper.health.is_faulty());
        })
        .await;
    }

    #[tokio::test]
    async fn default_timeout_marks_drive_failure() {
        let dir = tempfile::tempdir().expect("temp dir should be created");
        let endpoint =
            Endpoint::try_from(dir.path().to_str().expect("temp dir should be valid UTF-8")).expect("endpoint should parse");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local disk should be created"));
        let wrapper = LocalDiskWrapper::new(disk, false);

        let result = wrapper
            .track_disk_health_with_op(
                "read_metadata",
                || async {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    Ok(())
                },
                Duration::from_millis(1),
            )
            .await;

        assert_eq!(result.expect_err("operation should time out"), DiskError::Timeout);
        assert_eq!(wrapper.runtime_state(), RuntimeDriveHealthState::Suspect);
    }

    #[test]
    fn concurrent_progress_prevents_false_faulty_on_queue_timeout() {
        let endpoint = Endpoint::try_from("/tmp/concurrent-progress-disk").expect("endpoint should parse");
        let health = DiskHealthTracker::new();
        let before = health.completed_ops();

        // Sibling operation completes while a queued operation is waiting.
        health.record_operation_success(&endpoint, "operation_success");
        assert!(health.completed_ops() > before);

        // Timed-out straggler from the earlier batch must not degrade or fault the active drive.
        assert_eq!(health.mark_failure_unless_progressed(&endpoint, "operation_timeout", before), None);
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(!health.is_faulty());

        // When no sibling operation completes after `stalled_before`, timeouts degrade normally.
        let stalled_before = health.completed_ops();
        assert_eq!(
            health.mark_failure_unless_progressed(&endpoint, "operation_timeout", stalled_before),
            Some(false)
        );
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Suspect);
        assert_eq!(
            health.mark_failure_unless_progressed(&endpoint, "operation_timeout", stalled_before),
            Some(true)
        );
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);
        assert!(health.is_faulty());
    }

    #[test]
    #[serial_test::serial]
    fn drive_timeout_health_policy_defaults_to_mark_failure() {
        temp_env::with_var_unset(rustfs_config::ENV_DRIVE_TIMEOUT_HEALTH_ACTION, || {
            let policy = get_drive_timeout_health_policy();
            assert_eq!(policy, TimeoutHealthPolicy::MarkFailure);
            assert_eq!(policy.scanner_timeout_health_action(), TimeoutHealthAction::MarkFailure);
        });
    }

    #[test]
    #[serial_test::serial]
    fn drive_timeout_health_policy_respects_ignore_scanner() {
        temp_env::with_var(
            rustfs_config::ENV_DRIVE_TIMEOUT_HEALTH_ACTION,
            Some(rustfs_config::DRIVE_TIMEOUT_HEALTH_ACTION_IGNORE_SCANNER),
            || {
                let policy = get_drive_timeout_health_policy();
                assert_eq!(policy, TimeoutHealthPolicy::IgnoreScanner);
                assert_eq!(policy.scanner_timeout_health_action(), TimeoutHealthAction::IgnoreFailure);
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn drive_timeout_health_policy_invalid_value_falls_back_to_default() {
        temp_env::with_var(rustfs_config::ENV_DRIVE_TIMEOUT_HEALTH_ACTION, Some("invalid"), || {
            let policy = get_drive_timeout_health_policy();
            assert_eq!(policy, TimeoutHealthPolicy::MarkFailure);
            assert_eq!(policy.scanner_timeout_health_action(), TimeoutHealthAction::MarkFailure);
        });
    }

    #[test]
    fn reset_for_store_init_retry_clears_faulty_and_back_online() {
        let endpoint = Endpoint::try_from("/tmp/reset-store-init-retry").expect("endpoint should parse");
        let health = DiskHealthTracker::new();

        assert!(health.mark_offline(&endpoint, "simulated_fault"));
        assert!(health.is_faulty());
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);

        health.reset_for_store_init_retry(&endpoint);
        assert!(!health.is_faulty());
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);

        assert!(health.mark_offline(&endpoint, "again"));
        assert!(health.is_faulty());
    }

    #[test]
    fn unix_time_clamps_epoch_and_pre_epoch_to_zero() {
        let before_epoch = UNIX_EPOCH
            .checked_sub(Duration::from_nanos(1))
            .expect("one nanosecond before the Unix epoch should be representable");

        assert_eq!(unix_time_since_epoch(UNIX_EPOCH), Duration::ZERO);
        assert_eq!(unix_time_since_epoch(before_epoch), Duration::ZERO);
    }

    #[test]
    fn elapsed_and_offline_duration_saturate_on_clock_rollback() {
        let health = DiskHealthTracker::new();
        health.offline_since_unix_secs.store(10, Ordering::Release);

        assert_eq!(elapsed_since(10, 12), Duration::from_nanos(2));
        assert_eq!(elapsed_since(10, 9), Duration::ZERO);
        assert_eq!(health.offline_duration_at(9), Some(Duration::ZERO));
    }

    #[test]
    fn pre_epoch_retry_reset_updates_the_complete_health_state() {
        let endpoint = Endpoint::try_from("/tmp/reset-store-init-retry-pre-epoch").expect("endpoint should parse");
        let health = DiskHealthTracker::new();
        health.status.store(DISK_HEALTH_FAULTY, Ordering::Release);
        health
            .runtime_state
            .store(RuntimeDriveHealthState::Offline as u32, Ordering::Release);
        health.consecutive_failures.store(3, Ordering::Release);
        health.consecutive_successes.store(2, Ordering::Release);
        health.offline_since_unix_secs.store(11, Ordering::Release);
        health.waiting.store(4, Ordering::Release);
        health.last_success.store(12, Ordering::Release);
        health.last_started.store(13, Ordering::Release);
        health.last_transition_unix_secs.store(14, Ordering::Release);

        health.reset_for_store_init_retry_at(&endpoint, unix_time_since_epoch(UNIX_EPOCH - Duration::from_nanos(1)));

        assert_eq!(health.status.load(Ordering::Acquire), DISK_HEALTH_OK);
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);
        assert_eq!(health.consecutive_failures.load(Ordering::Acquire), 0);
        assert_eq!(health.consecutive_successes.load(Ordering::Acquire), 0);
        assert_eq!(health.offline_since_unix_secs.load(Ordering::Acquire), 0);
        assert_eq!(health.waiting.load(Ordering::Acquire), 0);
        assert_eq!(health.last_success.load(Ordering::Acquire), 0);
        assert_eq!(health.last_started.load(Ordering::Acquire), 0);
        assert_eq!(health.last_transition_unix_secs.load(Ordering::Acquire), 0);
    }

    #[test]
    fn recovery_probe_latency_ceiling_keeps_gray_failing_drive_quarantined_and_recovers_fast_probes() {
        let endpoint = Endpoint::try_from("/tmp/gray-failure-recovery-probe-ceiling").expect("endpoint should parse");
        let health = DiskHealthTracker::new();
        health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        assert!(health.is_faulty());

        // Slow probe (> 1200ms ceiling, e.g. 800ms dm-delay across 3 ops = 2400ms)
        // must NOT advance recovery even though the underlying write/read/delete returned Ok(()).
        for elapsed in [Duration::from_millis(1_201), Duration::from_millis(2_400)] {
            let outcome = apply_local_disk_recovery_probe_outcome(
                &health,
                &endpoint,
                Ok(()),
                elapsed,
                LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
            );
            assert_eq!(outcome, LocalDiskRecoveryProbeOutcome::DegradedSlow);
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);
            assert!(health.is_faulty());
        }

        // One fast probe advances Offline -> Returning, then a slow probe resets Returning -> Offline.
        assert_eq!(
            apply_local_disk_recovery_probe_outcome(
                &health,
                &endpoint,
                Ok(()),
                Duration::from_millis(25),
                LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
            ),
            LocalDiskRecoveryProbeOutcome::ProgressedReturning
        );
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Returning);
        assert!(health.is_faulty());
        assert_eq!(
            apply_local_disk_recovery_probe_outcome(
                &health,
                &endpoint,
                Ok(()),
                Duration::from_millis(1_500),
                LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
            ),
            LocalDiskRecoveryProbeOutcome::DegradedSlow
        );
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Offline);
        assert!(health.is_faulty());

        // Once the gray failure clears, 3 consecutive fast probes (< 100ms) restore Online.
        let threshold = crate::disk::health_state::get_drive_returning_success_threshold();
        for step in 1..threshold {
            let outcome = apply_local_disk_recovery_probe_outcome(
                &health,
                &endpoint,
                Ok(()),
                Duration::from_millis(15),
                LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
            );
            assert_eq!(
                outcome,
                LocalDiskRecoveryProbeOutcome::ProgressedReturning,
                "probe {step} of {threshold} should remain Returning"
            );
            assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Returning);
            assert!(health.is_faulty());
        }
        assert_eq!(
            apply_local_disk_recovery_probe_outcome(
                &health,
                &endpoint,
                Ok(()),
                Duration::from_millis(15),
                LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
            ),
            LocalDiskRecoveryProbeOutcome::RecoveredOnline
        );
        assert_eq!(health.runtime_state(), RuntimeDriveHealthState::Online);
        assert!(!health.is_faulty());

        // A missing/unformatted replacement disk yields control back to reconnect.
        health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        for err in [
            DiskError::DiskNotFound,
            DiskError::UnformattedDisk,
            DiskError::VolumeNotFound,
            DiskError::CorruptedFormat,
        ] {
            assert_eq!(
                apply_local_disk_recovery_probe_outcome(
                    &health,
                    &endpoint,
                    Err(err),
                    Duration::from_millis(5),
                    LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
                ),
                LocalDiskRecoveryProbeOutcome::YieldToReconnect
            );
        }
        assert_eq!(
            apply_local_disk_recovery_probe_outcome(
                &health,
                &endpoint,
                Err(DiskError::FaultyDisk),
                Duration::from_secs(5),
                LOCAL_DISK_RECOVERY_PROBE_MAX_LATENCY,
            ),
            LocalDiskRecoveryProbeOutcome::StillFaulty
        );
    }

    #[tokio::test]
    async fn snapshot_open_and_replay_reader_require_a_healthy_disk() {
        let dir = tempfile::tempdir().expect("tempdir");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("tempdir path")).expect("local endpoint");
        let disk = Arc::new(LocalDisk::new(&endpoint, false).await.expect("local drive"));
        let wrapper = LocalDiskWrapper::new(disk, false);
        wrapper.health.force_runtime_state_for_test(RuntimeDriveHealthState::Offline);
        assert_eq!(
            wrapper
                .open_read_snapshot_file("bucket", "object/0/part.1")
                .await
                .expect_err("faulty drive must reject snapshot capture"),
            DiskError::FaultyDisk
        );
        let snapshot_path = dir.path().join("snapshot");
        std::fs::write(&snapshot_path, b"snapshot").expect("write snapshot fixture");
        let file = std::fs::File::open(&snapshot_path).expect("open snapshot handle");
        let replay_err = wrapper
            .open_read_snapshot_replay_reader(&file, 0, 16)
            .await
            .err()
            .expect("faulty drive must reject replay reads");
        assert_eq!(replay_err, DiskError::FaultyDisk);
    }
}
