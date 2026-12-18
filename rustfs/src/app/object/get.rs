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

//! GetObject read path: cold fill, resume, stream tuning.

use super::get_response::{GetObjectBody, GetObjectFields, GetObjectOutputFacts, if_range_matches};
use super::head::ResponseEtag;
use super::veeam_sosapi;
use crate::app::dto_values::timestamp;
use crate::app::{Answered, RequestEnvelope};
use rustfs_gateway_types::dto as gateway_dto;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::headers::AMZ_RESTORE;

use super::*;
use crate::app::storage_api::object_usecase::object_cache::{
    GetObjectReadCondition, GetObjectReadMetadata, evaluate_read_preconditions, has_read_preconditions,
    with_get_object_read_condition,
};
use crate::on_demand_migration::WriteBackBody;
use futures::future::BoxFuture;

struct ConditionalRead {
    bucket: String,
    object: String,
    headers: HeaderMap,
    part_number: Option<usize>,
}

impl GetObjectReadCondition for ConditionalRead {
    fn is_terminal(&self, metadata: GetObjectReadMetadata<'_>) -> bool {
        if metadata.bucket != self.bucket || metadata.object != self.object || metadata.delete_marker {
            return false;
        }
        // A stored ETag in sealed form is not the one the client was answered
        // with, and telling which one it was can need a key. Such a read is
        // never ended here on an ETag condition: the request layer decides it
        // against the ETag the response carries.
        let etag_decided_later = (self.headers.contains_key(http::header::IF_MATCH)
            || self.headers.contains_key(http::header::IF_NONE_MATCH))
            && crate::storage::sse::stored_etag_may_be_sealed(metadata.etag);
        (!etag_decided_later && evaluate_read_preconditions(&self.headers, metadata.etag, metadata.mod_time).is_err())
            || self
                .part_number
                .is_some_and(|number| number > 1 && !metadata.parts.iter().any(|part| part.number == number))
    }
}
use crate::on_demand_migration::{
    BucketOdmState, OdmLookup, OdmOp, OdmOutcome, OnDemandMigrationSys, PullError, PullLeader, PullOutcome, PullReason, PullSlot,
    RangeGetPolicy, SourceBody, SourceClient, SourceError, SourceGet, SourceHead, commit_inline, idle_guarded_body,
};
use rustfs_rio::{TeeOptions, TeePrimary, tee_reader_with_options};
use tokio_stream::wrappers::ReceiverStream;

struct ColdFillDiskPermitMetric {
    owner: ColdFillDiskPermitOwner,
    metric_recorded: bool,
}

#[cfg(test)]
static COLD_FILL_FOLLOWER_DISK_PERMITS_FOR_TEST: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
struct ColdFillPublicationBarrier {
    reached: tokio::sync::Semaphore,
    release: tokio::sync::Semaphore,
}

#[cfg(test)]
type ColdFillPublicationBarrierState = Option<(rustfs_object_data_cache::ObjectDataCacheKey, Arc<ColdFillPublicationBarrier>)>;

#[cfg(test)]
static COLD_FILL_PUBLICATION_BARRIER: OnceLock<Mutex<ColdFillPublicationBarrierState>> = OnceLock::new();

#[cfg(test)]
type ColdFillReaderOpenProbeState = Option<(rustfs_object_data_cache::ObjectDataCacheKey, Arc<AtomicU64>)>;

#[cfg(test)]
static COLD_FILL_READER_OPEN_PROBE: OnceLock<Mutex<ColdFillReaderOpenProbeState>> = OnceLock::new();

#[cfg(test)]
#[derive(Default)]
struct BodyCacheFillCalls {
    reservations: AtomicU64,
    fills: AtomicU64,
}

#[cfg(test)]
type BodyCacheFillProbeState = Option<(rustfs_object_data_cache::ObjectDataCacheKey, Arc<BodyCacheFillCalls>)>;

#[cfg(test)]
static BODY_CACHE_FILL_PROBE: OnceLock<Mutex<BodyCacheFillProbeState>> = OnceLock::new();

#[cfg(test)]
fn record_body_cache_fill_call_for_test(plan: &rustfs_object_data_cache::ObjectDataCacheGetPlan, reservation: bool) {
    let Some(key) = plan.key() else { return };
    let counters = BODY_CACHE_FILL_PROBE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .filter(|(probe_key, _)| probe_key == key)
        .map(|(_, counts)| Arc::clone(counts));
    if let Some(counters) = counters {
        let counter = if reservation {
            &counters.reservations
        } else {
            &counters.fills
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }
}

fn adjust_cold_fill_disk_permit_metric(owner: ColdFillDiskPermitOwner, acquired: bool) {
    macro_rules! adjust_gauge {
        ($name:literal) => {{
            #[cfg(not(test))]
            let gauge = {
                static HANDLE: std::sync::LazyLock<metrics::Gauge> = std::sync::LazyLock::new(|| metrics::gauge!($name));
                &*HANDLE
            };
            #[cfg(test)]
            let gauge = metrics::gauge!($name);
            if acquired {
                gauge.increment(1.0);
            } else {
                gauge.decrement(1.0);
            }
        }};
    }

    match owner {
        ColdFillDiskPermitOwner::Producer => {
            adjust_gauge!("rustfs_object_data_cache_cold_fill_producer_disk_permits");
        }
        ColdFillDiskPermitOwner::Follower => {
            adjust_gauge!("rustfs_object_data_cache_cold_fill_follower_disk_permits");
        }
    }
}

#[cfg(test)]
async fn wait_cold_fill_publication_barrier(plan: &rustfs_object_data_cache::ObjectDataCacheGetPlan) {
    let Some(key) = plan.key() else {
        return;
    };
    let barrier = COLD_FILL_PUBLICATION_BARRIER
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .filter(|(barrier_key, _)| barrier_key == key)
        .map(|(_, barrier)| Arc::clone(barrier));
    if let Some(barrier) = barrier {
        barrier.reached.add_permits(1);
        if let Ok(permit) = barrier.release.acquire().await {
            permit.forget();
        }
    }
}

#[cfg(test)]
fn record_cold_fill_reader_open_for_test(plan: &rustfs_object_data_cache::ObjectDataCacheGetPlan) {
    let Some(key) = plan.key() else {
        return;
    };
    let probe = COLD_FILL_READER_OPEN_PROBE
        .get_or_init(|| Mutex::new(None))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .as_ref()
        .filter(|(probe_key, _)| probe_key == key)
        .map(|(_, count)| Arc::clone(count));
    if let Some(count) = probe {
        count.fetch_add(1, Ordering::Relaxed);
    }
}

impl ColdFillDiskPermitMetric {
    fn new(owner: ColdFillDiskPermitOwner) -> Self {
        let metric_recorded = rustfs_io_metrics::metrics_enabled();
        if metric_recorded {
            adjust_cold_fill_disk_permit_metric(owner, true);
        }
        #[cfg(test)]
        if matches!(owner, ColdFillDiskPermitOwner::Follower) {
            COLD_FILL_FOLLOWER_DISK_PERMITS_FOR_TEST.fetch_add(1, Ordering::Relaxed);
        }
        Self { owner, metric_recorded }
    }
}

impl Drop for ColdFillDiskPermitMetric {
    fn drop(&mut self) {
        if self.metric_recorded {
            adjust_cold_fill_disk_permit_metric(self.owner, false);
        }
        #[cfg(test)]
        if matches!(self.owner, ColdFillDiskPermitOwner::Follower) {
            COLD_FILL_FOLLOWER_DISK_PERMITS_FOR_TEST.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

struct GetObjectDiskPermit {
    _permit: OwnedSemaphorePermit,
    _metric: Option<ColdFillDiskPermitMetric>,
}

impl GetObjectDiskPermit {
    fn new(permit: OwnedSemaphorePermit) -> Self {
        Self {
            _permit: permit,
            _metric: current_cold_fill_disk_permit_owner().map(ColdFillDiskPermitMetric::new),
        }
    }
}

impl From<OwnedSemaphorePermit> for GetObjectDiskPermit {
    fn from(permit: OwnedSemaphorePermit) -> Self {
        Self::new(permit)
    }
}

fn release_disk_read_permit_if_buffered(disk_permit: &mut Option<GetObjectDiskPermit>, buffered_body: Option<&Bytes>) {
    if buffered_body.is_some() {
        disk_permit.take();
    }
}

const COLD_FILL_HARD_MAX_DURATION: Duration = Duration::from_secs(10 * 60);

pub(crate) const MAX_GET_OBJECT_MEMORY_BUFFER_BYTES: i64 = 64 * 1024 * 1024;

const MEDIUM_CONCURRENCY_GET_OBJECT_MEMORY_BUFFER_BYTES: i64 = 8 * 1024 * 1024;

const HIGH_CONCURRENCY_GET_OBJECT_MEMORY_BUFFER_BYTES: i64 = 4 * 1024 * 1024;

const VERY_HIGH_CONCURRENCY_GET_OBJECT_MEMORY_BUFFER_BYTES: i64 = 1024 * 1024;

const EVENT_GET_OBJECT_STREAM_BODY: &str = "get_object_stream_body";

pub(super) const GET_OBJECT_STAGE_PATH_S3_HANDLER: &str = "s3_handler";

const GET_OBJECT_STAGE_REQUEST_INGRESS_TO_CONTEXT: &str = "request_ingress_to_context";

const GET_OBJECT_STAGE_REQUEST_SHAPE: &str = "request_shape";

const GET_OBJECT_STAGE_REQUEST_VALIDATION: &str = "request_validation";

const GET_OBJECT_STAGE_BUCKET_VALIDATION: &str = "bucket_validation";

const GET_OBJECT_STAGE_RESPONSE_FINALIZE: &str = "response_finalize";

const GET_OBJECT_STAGE_OUTPUT_STRATEGY: &str = "output_strategy";

const GET_OBJECT_STAGE_BODY_BUILD: &str = "body_build";

const GET_OBJECT_STAGE_BODY_ENCRYPTED_BUFFER_READ: &str = "body_encrypted_buffer_read";

const GET_OBJECT_STAGE_BODY_MEMORY_BLOB: &str = "body_memory_blob";

const GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ: &str = "body_seek_buffer_read";

const GET_OBJECT_STAGE_BODY_STREAM_STRATEGY: &str = "body_stream_strategy";

const GET_OBJECT_STAGE_BODY_STREAMING_BLOB: &str = "body_streaming_blob";

const GET_OBJECT_STAGE_CHECKSUM_HEADERS: &str = "checksum_headers";

const GET_OBJECT_STAGE_LIFECYCLE_EXPIRATION: &str = "lifecycle_expiration";

const GET_OBJECT_STAGE_METADATA_FILTER: &str = "metadata_filter";

const GET_OBJECT_STAGE_BODY_CACHE_HOOK_HIT: &str = "body_cache_hook_hit";
const GET_OBJECT_STAGE_BODY_CACHE_LOOKUP: &str = "body_cache_lookup";
const GET_OBJECT_STAGE_BODY_CACHE_FILL_HANDOFF: &str = "body_cache_fill_handoff";
const GET_OBJECT_STAGE_BODY_BUFFERED_HANDOFF: &str = "body_buffered_handoff";
const GET_OBJECT_STAGE_OUTPUT_STRUCT_BUILD: &str = "output_struct_build";
const GET_OBJECT_STAGE_PREPARE_READ_EXECUTION: &str = "prepare_read_execution";
const GET_OBJECT_STAGE_RESPONSE_CORS_WRAP: &str = "response_cors_wrap";
const GET_OBJECT_STAGE_RESPONSE_HEADER_INJECT: &str = "response_header_inject";
const GET_OBJECT_STAGE_RESPONSE_EVENT_COMPLETE: &str = "response_event_complete";

const GET_OBJECT_STREAM_WARN_THRESHOLD: Duration = Duration::from_secs(5);

static GET_OBJECT_BUFFER_THRESHOLD_WARNED: AtomicBool = AtomicBool::new(false);

fn record_get_object_s3_handler_stage_duration(stage: &'static str, start: Option<std::time::Instant>) {
    if let Some(start) = start {
        rustfs_io_metrics::record_get_object_stage_duration(
            GET_OBJECT_STAGE_PATH_S3_HANDLER,
            stage,
            start.elapsed().as_secs_f64(),
        );
    }
}

struct GetObjectBootstrap {
    timeout_config: GetObjectTimeoutPolicy,
    wrapper: RequestTimeoutWrapper,
    request_start: std::time::Instant,
    request_guard: GetObjectGuard,
    _deadlock_request_guard: Option<DeadlockRequestGuard>,
    concurrent_requests: usize,
}

struct GetObjectIoPlanning {
    /// `None` when inline fast path skips disk I/O semaphore.
    disk_permit: Option<GetObjectDiskPermit>,
    permit_wait_duration: Duration,
    queue_status: concurrency::IoQueueStatus,
    queue_utilization: f64,
}

#[derive(Clone, Copy)]
struct GetObjectRequestTimeout<'a> {
    wrapper: &'a RequestTimeoutWrapper,
    policy: &'a GetObjectTimeoutPolicy,
}

struct GetObjectRequestContext {
    bucket: String,
    key: String,
    part_number: Option<usize>,
    rs: Option<HTTPRangeSpec>,
    opts: ObjectOptions,
}

/// Request fields that passed the cheap GET validations, ready for the
/// bucket-metadata work in [`DefaultObjectUsecase::prepare_get_object_request_context`].
struct GetObjectValidatedRequest {
    bucket: String,
    key: String,
    version_id: Option<String>,
    part_number: Option<usize>,
    rs: Option<HTTPRangeSpec>,
}

struct GetObjectReadSetup {
    info: ObjectInfo,
    final_stream: DynReader,
    buffered_body: Option<Bytes>,
    /// ODC-16: `buffered_body` is the body the ecstore cache hook served, so the
    /// app layer serves it as the object-data-cache source without a re-lookup.
    cache_hook_served: bool,
    /// ODC-16: the cache hook probed this read (served or missed), so the app
    /// layer must skip its own lookup.
    cache_hook_probed: bool,
    cache_fill_allowed: bool,
    rs: Option<HTTPRangeSpec>,
    content_type: Option<mime_guess::Mime>,
    last_modified: Option<OffsetDateTime>,
    response_content_length: i64,
    content_range: Option<String>,
    server_side_encryption: Option<String>,
    sse_customer_algorithm: Option<String>,
    sse_customer_key_md5: Option<String>,
    ssekms_key_id: Option<String>,
    encryption_applied: bool,
    /// Resolved plaintext start offset of the committed response body
    /// (`get_offset_length` output; 0 for a full-object read). Feeds the
    /// mid-stream resume offset.
    resume_range_start: i64,
    /// Resolved inclusive plaintext end offset of the committed response body;
    /// -1 when the committed body runs to the end of the object.
    resume_range_end: i64,
}

struct GetObjectPreparedRead {
    io_planning: GetObjectIoPlanning,
    read_setup: GetObjectReadSetup,
    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
    rdma_sink: Option<super::cuobject::StagingSinkHandle>,
}

struct GetObjectStrategyContext {
    #[allow(dead_code, reason = "written but never read back (backlog#1823)")]
    io_strategy: concurrency::IoStrategy,
    optimal_buffer_size: usize,
    enable_readahead: bool,
}

struct GetObjectOutputContext {
    output: GetObjectOutputFacts,
    effective_ec_block_size: Option<usize>,
    response_content_length: i64,
    optimal_buffer_size: usize,
    extra_checksum_headers: Vec<(&'static str, String)>,
}

enum GetObjectTimeoutStage {
    BeforeProcessing,
    DiskPermitWait { permit_wait_duration: Duration },
    BeforeRead,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum GetObjectStreamStrategy {
    Standard,
    LargeSequentialReadahead,
}

impl GetObjectStreamStrategy {
    fn as_str(self) -> &'static str {
        match self {
            Self::Standard => "standard",
            Self::LargeSequentialReadahead => "large_sequential_readahead",
        }
    }
}

const LARGE_SEQUENTIAL_GET_THRESHOLD_BYTES: i64 = 1024 * 1024 * 1024;

const LARGE_SEQUENTIAL_GET_STREAM_BUFFER_CAP_BYTES: usize = 4 * MI_B;

const LARGE_SEQUENTIAL_GET_READAHEAD_MULTIPLIER: usize = 2;

const LARGE_BODY_READER_STREAM_BUFFER_FLOOR_BYTES: usize = MI_B;

const LARGE_BODY_READER_STREAM_BUFFER_THRESHOLD_BYTES: i64 = 4 * MI_B as i64;

const MID_BODY_READER_STREAM_BUFFER_FLOOR_BYTES: usize = 512 * 1024;

const MID_BODY_READER_STREAM_BUFFER_THRESHOLD_BYTES: i64 = MI_B as i64;

const ENV_RUSTFS_GET_SEEK_BUFFER_ENABLE: &str = "RUSTFS_GET_SEEK_BUFFER_ENABLE";

const ENV_RUSTFS_GET_READER_STREAM_BUFFER_SIZE: &str = "RUSTFS_GET_READER_STREAM_BUFFER_SIZE";

const ENV_RUSTFS_GET_OUTPUT_HANDOFF_ATTRIBUTION_ENABLE: &str = "RUSTFS_GET_OUTPUT_HANDOFF_ATTRIBUTION_ENABLE";

const ENV_RUSTFS_GET_SMALL_BODY_ONCE_ENABLE: &str = "RUSTFS_GET_SMALL_BODY_ONCE_ENABLE";

const GET_READER_STREAM_BUFFER_SOURCE_SELECTED: &str = "selected";

const GET_READER_STREAM_BUFFER_SOURCE_ENV_OVERRIDE: &str = "env_override";

const GET_READER_STREAM_POLL_PENDING: &str = "pending";

const GET_READER_STREAM_POLL_READY_DATA: &str = "ready_data";

const GET_READER_STREAM_POLL_READY_EMPTY: &str = "ready_empty";

const GET_READER_STREAM_POLL_READY_ERROR: &str = "ready_error";

const GET_STREAMING_BODY_FAILURE_STAGE_READER_STREAM: &str = "reader_stream";

const GET_STREAMING_BODY_FAILURE_REASON_READER_ERROR: &str = "reader_error";

const GET_STREAMING_BODY_FAILURE_REASON_SHORT_EOF: &str = "short_eof";

const GET_MEMORY_BODY_SOURCE_BUFFERED_BODY: &str = "buffered_body";

const GET_MEMORY_BODY_SOURCE_OBJECT_DATA_CACHE: &str = "object_data_cache";

const GET_MEMORY_BODY_SOURCE_OBJECT_DATA_CACHE_MATERIALIZED: &str = "object_data_cache_materialized";

const GET_MEMORY_BODY_SOURCE_SEEK_BUFFER: &str = "seek_buffer";

const GET_MEMORY_BODY_SOURCE_ENCRYPTED_BUFFER: &str = "encrypted_buffer";

const GET_OBJECT_STAGE_BODY_CACHE_MATERIALIZE_READ: &str = "body_cache_materialize_read";

fn get_reader_stream_buffer_size_override() -> Option<usize> {
    static GET_READER_STREAM_BUFFER_SIZE_OVERRIDE: OnceLock<Option<usize>> = OnceLock::new();
    *GET_READER_STREAM_BUFFER_SIZE_OVERRIDE.get_or_init(|| {
        std::env::var(ENV_RUSTFS_GET_READER_STREAM_BUFFER_SIZE)
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
    })
}

fn is_get_output_handoff_attribution_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| rustfs_utils::get_env_bool(ENV_RUSTFS_GET_OUTPUT_HANDOFF_ATTRIBUTION_ENABLE, false))
}

fn is_get_small_body_once_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(ENV_RUSTFS_GET_SMALL_BODY_ONCE_ENABLE, false)
    }
    #[cfg(not(test))]
    {
        static ENABLED: OnceLock<bool> = OnceLock::new();
        *ENABLED.get_or_init(|| rustfs_utils::get_env_bool(ENV_RUSTFS_GET_SMALL_BODY_ONCE_ENABLE, false))
    }
}

fn is_get_seek_buffer_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| rustfs_utils::get_env_bool(ENV_RUSTFS_GET_SEEK_BUFFER_ENABLE, false))
}

fn resolve_reader_stream_buffer_size(selected_size: usize, override_size: Option<usize>) -> (usize, &'static str) {
    if let Some(override_size) = override_size.filter(|value| *value > 0) {
        return (override_size, GET_READER_STREAM_BUFFER_SOURCE_ENV_OVERRIDE);
    }

    (selected_size.max(1), GET_READER_STREAM_BUFFER_SOURCE_SELECTED)
}

fn tune_reader_stream_buffer_size(
    selected_size: usize,
    response_content_length: i64,
    stream_strategy: GetObjectStreamStrategy,
) -> usize {
    if stream_strategy == GetObjectStreamStrategy::Standard
        && response_content_length >= LARGE_BODY_READER_STREAM_BUFFER_THRESHOLD_BYTES
    {
        return selected_size.max(LARGE_BODY_READER_STREAM_BUFFER_FLOOR_BYTES);
    }

    if stream_strategy == GetObjectStreamStrategy::Standard
        && response_content_length >= MID_BODY_READER_STREAM_BUFFER_THRESHOLD_BYTES
    {
        return selected_size.max(MID_BODY_READER_STREAM_BUFFER_FLOOR_BYTES);
    }

    selected_size
}

fn get_object_stream_size_bucket(expected: usize) -> &'static str {
    rustfs_io_metrics::get_object_size_bucket(i64::try_from(expected).unwrap_or(i64::MAX))
}

fn classify_get_object_stream_read_error(err: &std::io::Error) -> &'static str {
    if let Some(inner) = err.get_ref() {
        if inner.is::<rustfs_rio::IncompleteBody>() {
            return "short_eof";
        }

        if inner.is::<rustfs_rio::ChecksumMismatch>() {
            return "bitrot";
        }

        let error_msg = inner.to_string().to_lowercase();
        if error_msg.contains("bitrot") {
            return "bitrot";
        }
        if error_msg.contains("read quorum") || error_msg.contains("insufficient read quorum") || error_msg.contains("erasure") {
            return "read_quorum";
        }
    }

    match err.kind() {
        std::io::ErrorKind::UnexpectedEof => "short_eof",
        std::io::ErrorKind::TimedOut => "timeout",
        std::io::ErrorKind::InvalidInput | std::io::ErrorKind::InvalidData => "range_or_length_invalid",
        _ => "io",
    }
}

fn get_object_stream_failure_reason(error_class: &'static str) -> &'static str {
    if error_class == "short_eof" {
        GET_STREAMING_BODY_FAILURE_REASON_SHORT_EOF
    } else {
        GET_STREAMING_BODY_FAILURE_REASON_READER_ERROR
    }
}

/// A mid-stream reopen can only recover when another representation of the
/// committed object may exist. Single-disk, no-parity objects have no alternate
/// shard to discover after a bitrot/read-quorum failure, so arming the normal
/// three-attempt resume loop only repeats the same failing read and adds delay.
fn should_attach_get_object_resume(info: &ObjectInfo) -> bool {
    info.parity_blocks > 0 || info.data_blocks > 1 || !info.transitioned_object.tier.is_empty()
}

fn record_get_object_reader_stream_failure(
    reason: &'static str,
    error_class: &'static str,
    strategy: &'static str,
    buffer_source: &'static str,
    expected: usize,
    emitted: usize,
    remaining: usize,
) {
    rustfs_io_metrics::record_get_object_streaming_body_failure(rustfs_io_metrics::GetObjectStreamingBodyFailure {
        stage: GET_STREAMING_BODY_FAILURE_STAGE_READER_STREAM,
        reason,
        error_class,
        strategy,
        buffer_source,
        size_bucket: get_object_stream_size_bucket(expected),
        emitted_bytes: emitted,
        remaining_bytes: remaining,
    });
}

struct MemoryTrackedBytesStream {
    bytes: Option<Bytes>,
    emitted: bool,
    completed: bool,
    expected: usize,
    /// Set when the materialized buffer length disagrees with the declared
    /// content length. Such a body would be truncated (short) or over-long
    /// relative to the already-committed `Content-Length`, so the stream must
    /// surface an error instead of a clean short/over-long body. See #1324.
    length_mismatch: bool,
    started: std::time::Instant,
    source: &'static str,
    _guard: Option<rustfs_io_metrics::MemoryGaugeGuard>,
    lifecycle: GetObjectBodyLifecycle,
}

struct MemoryOnceBodyOwner {
    bytes: Bytes,
    _guard: Option<rustfs_io_metrics::MemoryGaugeGuard>,
    // Body::Once has no poll hook, so this opt-in path only holds the request
    // guard until the bytes are dropped; the result status remains unknown.
    _lifecycle: GetObjectBodyLifecycle,
}

impl MemoryOnceBodyOwner {
    fn new(bytes: Bytes, guard: Option<rustfs_io_metrics::MemoryGaugeGuard>, lifecycle: GetObjectBodyLifecycle) -> Self {
        Self {
            bytes,
            _guard: guard,
            _lifecycle: lifecycle,
        }
    }
}

impl AsRef<[u8]> for MemoryOnceBodyOwner {
    fn as_ref(&self) -> &[u8] {
        self.bytes.as_ref()
    }
}

#[derive(Default)]
struct GetObjectBodyLifecycle {
    request_guard: Option<GetObjectGuard>,
}

impl GetObjectBodyLifecycle {
    fn tracked(request_guard: GetObjectGuard) -> Self {
        Self {
            request_guard: Some(request_guard),
        }
    }

    #[cfg(test)]
    fn disabled() -> Self {
        Self { request_guard: None }
    }

    fn is_finished(&self) -> bool {
        self.request_guard.is_none()
    }

    fn finish_ok(&mut self) {
        if let Some(mut request_guard) = self.request_guard.take() {
            request_guard.finish_ok();
        }
    }

    fn finish_err(&mut self) {
        if let Some(mut request_guard) = self.request_guard.take() {
            request_guard.finish_err();
        }
    }
}

// Bound downstream inactivity without imposing a fixed limit on large downloads.
// The floor also caps the watchdog's timer arithmetic.
const GET_DISK_READ_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
/// Seconds a GET body may make no progress before its disk-read admission is
/// released and the stream fails; a paused client within this window resumes
/// normally. Never below the floor above or twice the disk read timeout.
const ENV_GET_DISK_READ_IDLE_TIMEOUT_SECS: &str = "RUSTFS_GET_DISK_READ_IDLE_TIMEOUT_SECS";
const DEFAULT_GET_DISK_READ_IDLE_TIMEOUT_SECS: u64 = 120;

fn configured_get_disk_read_idle_timeout() -> Duration {
    #[cfg(test)]
    {
        Duration::from_secs(rustfs_utils::get_env_u64(
            ENV_GET_DISK_READ_IDLE_TIMEOUT_SECS,
            DEFAULT_GET_DISK_READ_IDLE_TIMEOUT_SECS,
        ))
        .max(GET_DISK_READ_IDLE_TIMEOUT)
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<Duration> = OnceLock::new();
        *CACHED.get_or_init(|| {
            Duration::from_secs(rustfs_utils::get_env_u64(
                ENV_GET_DISK_READ_IDLE_TIMEOUT_SECS,
                DEFAULT_GET_DISK_READ_IDLE_TIMEOUT_SECS,
            ))
            .max(GET_DISK_READ_IDLE_TIMEOUT)
        })
    }
}

fn cached_get_object_disk_read_timeout() -> Duration {
    #[cfg(test)]
    {
        get_object_disk_read_timeout()
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<Duration> = OnceLock::new();
        *CACHED.get_or_init(get_object_disk_read_timeout)
    }
}
const GET_DISK_READ_MIN_WINDOW_BYTES: usize = 64 * 1024;

struct DiskReadLease<R> {
    reader: Option<Pin<Box<R>>>,
    permit: Option<GetObjectDiskPermit>,
    chunk_abort: Option<crate::app::storage_api::object_usecase::StorageGetObjectChunkAbortHandle>,
    pending: Option<PendingDiskRead>,
    closed: bool,
    expired: bool,
    abandoned: Option<tokio_util::sync::CancellationToken>,
    last_progress: tokio::time::Instant,
    window_start: tokio::time::Instant,
    window_bytes: usize,
    idle_timeout: Duration,
    progress_window: Duration,
}

struct PendingDiskRead {
    capacity: usize,
    waker: std::task::Waker,
}

impl<R> DiskReadLease<R> {
    fn check_deadline(&mut self, now: tokio::time::Instant) {
        if now.saturating_duration_since(self.last_progress) >= self.idle_timeout {
            self.expired = true;
        }
        if now.saturating_duration_since(self.window_start) >= self.progress_window {
            if self.window_bytes < GET_DISK_READ_MIN_WINDOW_BYTES {
                self.expired = true;
            } else {
                self.window_start = now;
                self.window_bytes = 0;
            }
        }
    }

    fn next_check_delay(&self, now: tokio::time::Instant) -> Duration {
        self.idle_timeout
            .saturating_sub(now.saturating_duration_since(self.last_progress))
            .min(
                self.progress_window
                    .saturating_sub(now.saturating_duration_since(self.window_start)),
            )
            // Keep timer arithmetic representable even for extreme operator overrides.
            .min(GET_DISK_READ_IDLE_TIMEOUT)
    }
}

fn spawn_pending_disk_read_drain<R: AsyncRead + Send + 'static>(
    mut reader: Pin<Box<R>>,
    permit: Option<GetObjectDiskPermit>,
    capacity: usize,
    abandoned: tokio_util::sync::CancellationToken,
) {
    let Ok(handle) = tokio::runtime::Handle::try_current() else {
        drop(reader);
        drop(permit);
        return;
    };
    handle.spawn(async move {
        // A cancelled or expired response must not release disk admission while a
        // submitted read is still running. Complete that pending read, or
        // observe the stopped chunk producer's terminal result, then discard it.
        let mut scratch = vec![0_u8; capacity.min(64 * 1024)];
        let mut buffer = ReadBuf::new(&mut scratch);
        tokio::select! {
            biased;
            _ = abandoned.cancelled() => {},
            _ = std::future::poll_fn(|cx| reader.as_mut().poll_read(cx, &mut buffer)) => {},
        }
        drop(reader);
        drop(permit);
    });
}

struct RetiredLeaseParts<R> {
    reader: Option<Pin<Box<R>>>,
    permit: Option<GetObjectDiskPermit>,
    chunk_abort: Option<crate::app::storage_api::object_usecase::StorageGetObjectChunkAbortHandle>,
    pending: Option<PendingDiskRead>,
    abandoned: Option<tokio_util::sync::CancellationToken>,
}

fn take_retired_lease_parts<R>(state: &mut DiskReadLease<R>) -> RetiredLeaseParts<R> {
    state.closed = true;
    let reader = state.reader.take();
    let permit = state.permit.take();
    let chunk_abort = state.chunk_abort.take();
    let pending = state.pending.take();
    let abandoned = if reader.is_some() && (pending.is_some() || chunk_abort.is_some()) {
        Some(
            state
                .abandoned
                .get_or_insert_with(tokio_util::sync::CancellationToken::new)
                .clone(),
        )
    } else {
        None
    };
    RetiredLeaseParts {
        reader,
        permit,
        chunk_abort,
        pending,
        abandoned,
    }
}

fn finish_retired_lease_parts<R: AsyncRead + Send + 'static>(parts: RetiredLeaseParts<R>) {
    let RetiredLeaseParts {
        reader,
        permit,
        chunk_abort,
        pending,
        abandoned,
    } = parts;
    // A chunk producer can be waiting on queue space even though the tail
    // reader only waits for its terminal result. Close the queue first.
    drop(chunk_abort);
    let capacity = pending.map_or(1, |read| {
        read.waker.wake();
        read.capacity
    });
    match (reader, abandoned) {
        (Some(reader), Some(abandoned)) => spawn_pending_disk_read_drain(reader, permit, capacity, abandoned),
        (reader, _) => {
            drop(reader);
            drop(permit);
        }
    }
}

trait DiskReadLeaseWatch: Send + Sync {
    /// Checks the lease at `now`, returning `Some(next_deadline)` if it remains
    /// active, or `None` once closed/expired (releasing resources immediately or
    /// handing off an in-flight read to a drain task).
    fn check_at(&self, now: tokio::time::Instant) -> Option<tokio::time::Instant>;
}

impl<R: AsyncRead + Send + 'static> DiskReadLeaseWatch for Mutex<DiskReadLease<R>> {
    fn check_at(&self, now: tokio::time::Instant) -> Option<tokio::time::Instant> {
        let mut state = self.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if state.closed {
            return None;
        }
        state.check_deadline(now);
        if state.expired {
            let parts = take_retired_lease_parts(&mut state);
            drop(state);
            finish_retired_lease_parts(parts);
            return None;
        }
        Some(now + state.next_check_delay(now).max(Duration::from_millis(1)))
    }
}

static NEXT_DISK_WATCH_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

#[derive(Default)]
struct DiskWatchTable {
    deadlines: std::collections::HashMap<u64, tokio::time::Instant>,
    schedule: std::collections::BTreeMap<(tokio::time::Instant, u64), std::sync::Weak<dyn DiskReadLeaseWatch>>,
    armed_deadline: Option<tokio::time::Instant>,
}

impl DiskWatchTable {
    fn insert(&mut self, deadline: tokio::time::Instant, lease: std::sync::Weak<dyn DiskReadLeaseWatch>) -> (u64, bool) {
        let id = NEXT_DISK_WATCH_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.deadlines.insert(id, deadline);
        self.schedule.insert((deadline, id), lease);
        let wake = self.armed_deadline.is_none_or(|armed| deadline < armed);
        (id, wake)
    }

    fn remove(&mut self, id: u64) {
        if let Some(deadline) = self.deadlines.remove(&id) {
            self.schedule.remove(&(deadline, id));
        }
    }
}

struct DiskReadWatchdog {
    table: parking_lot::Mutex<DiskWatchTable>,
    notify: tokio::sync::Notify,
    task_started: std::sync::atomic::AtomicBool,
}

impl Default for DiskReadWatchdog {
    fn default() -> Self {
        Self {
            table: parking_lot::Mutex::new(DiskWatchTable::default()),
            notify: tokio::sync::Notify::new(),
            task_started: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

static DISK_READ_WATCHDOGS: std::sync::LazyLock<
    parking_lot::RwLock<std::collections::HashMap<tokio::runtime::Id, Arc<DiskReadWatchdog>>>,
> = std::sync::LazyLock::new(|| parking_lot::RwLock::new(std::collections::HashMap::new()));

struct DiskRuntimeCleanup {
    runtime_id: tokio::runtime::Id,
    owner: Arc<DiskReadWatchdog>,
}

impl Drop for DiskRuntimeCleanup {
    fn drop(&mut self) {
        let mut map = DISK_READ_WATCHDOGS.write();
        self.owner.task_started.store(false, std::sync::atomic::Ordering::Release);
        if map.get(&self.runtime_id).is_some_and(|cur| Arc::ptr_eq(cur, &self.owner)) {
            map.remove(&self.runtime_id);
        }
    }
}

fn disk_read_watchdog_for(handle: &tokio::runtime::Handle) -> Arc<DiskReadWatchdog> {
    let id = handle.id();
    {
        let read = DISK_READ_WATCHDOGS.read();
        if let Some(wd) = read.get(&id) {
            return Arc::clone(wd);
        }
    }
    let mut write = DISK_READ_WATCHDOGS.write();
    Arc::clone(write.entry(id).or_insert_with(|| Arc::new(DiskReadWatchdog::default())))
}

type DueDiskWatchEntry = (u64, std::sync::Weak<dyn DiskReadLeaseWatch>, Arc<dyn DiskReadLeaseWatch>);

async fn run_disk_read_watchdog(watchdog: Arc<DiskReadWatchdog>) {
    loop {
        let mut due: Vec<DueDiskWatchEntry> = Vec::new();
        let next_deadline = {
            let mut table = watchdog.table.lock();
            let now = tokio::time::Instant::now();
            while let Some((&(deadline, _), _)) = table.schedule.first_key_value() {
                if deadline > now {
                    break;
                }
                let Some(((_, id), weak)) = table.schedule.pop_first() else {
                    break;
                };
                if let Some(strong) = weak.upgrade()
                    && table.deadlines.contains_key(&id)
                {
                    due.push((id, weak, strong));
                } else {
                    table.deadlines.remove(&id);
                }
            }
            if due.is_empty() {
                let min_deadline = table.schedule.first_key_value().map(|(&(d, _), _)| d);
                table.armed_deadline = min_deadline;
                min_deadline
            } else {
                table.armed_deadline = None;
                None
            }
        };

        if !due.is_empty() {
            let now = tokio::time::Instant::now();
            let mut updates = Vec::with_capacity(due.len());
            for (id, weak, lease) in due {
                let next = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| lease.check_at(now)))
                    .ok()
                    .flatten();
                updates.push((id, weak, next));
            }
            let sleep_until = {
                let mut table = watchdog.table.lock();
                for (id, weak, next) in updates {
                    if let std::collections::hash_map::Entry::Occupied(mut occ) = table.deadlines.entry(id) {
                        if let Some(deadline) = next {
                            *occ.get_mut() = deadline;
                            table.schedule.insert((deadline, id), weak);
                        } else {
                            occ.remove();
                        }
                    }
                }
                let min_deadline = table.schedule.first_key_value().map(|(&(d, _), _)| d);
                table.armed_deadline = min_deadline;
                min_deadline
            };
            match sleep_until {
                Some(deadline) => {
                    tokio::select! {
                        biased;
                        _ = watchdog.notify.notified() => {},
                        _ = tokio::time::sleep_until(deadline) => {},
                    }
                }
                None => watchdog.notify.notified().await,
            }
            continue;
        }

        match next_deadline {
            Some(deadline) => {
                tokio::select! {
                    biased;
                    _ = watchdog.notify.notified() => {},
                    _ = tokio::time::sleep_until(deadline) => {},
                }
            }
            None => watchdog.notify.notified().await,
        }
    }
}

struct DiskReadWatchSlot {
    watchdog: Arc<DiskReadWatchdog>,
    id: u64,
}

impl Drop for DiskReadWatchSlot {
    fn drop(&mut self) {
        self.watchdog.table.lock().remove(self.id);
    }
}

struct DiskReadPermitReader<R: AsyncRead + Send + 'static> {
    lease: Arc<Mutex<DiskReadLease<R>>>,
    watch_slot: Option<DiskReadWatchSlot>,
}

/// Out-of-band control over a [`DiskReadPermitReader`]'s lease, for the
/// owner that decides a submitted read is stalled rather than merely unread.
struct DiskReadLeaseControl<R> {
    lease: Arc<Mutex<DiskReadLease<R>>>,
}

impl<R> DiskReadLeaseControl<R> {
    /// Release the disk-read permit now, even with a read in flight. Dropping
    /// the reader alone keeps the permit until that read completes (a cancelled
    /// client must not widen disk concurrency); a deadline that classified the
    /// read as stalled has already given up on its result, so the slot goes
    /// back to the pool and the read is dropped with the reader.
    fn abandon(&self) {
        let (reader, permit, waker) = {
            let mut state = self.lease.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            state.closed = true;
            if let Some(abandoned) = state.abandoned.as_ref() {
                abandoned.cancel();
            }
            (state.reader.take(), state.permit.take(), state.pending.take().map(|read| read.waker))
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        drop(reader);
        drop(permit);
    }
}

impl<R: AsyncRead + Send + 'static> DiskReadLeaseControl<R> {
    fn check_and_record_chunk_progress(&self, progress: usize) -> std::io::Result<()> {
        let mut state = self.lease.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let now = tokio::time::Instant::now();
        if !state.closed {
            state.check_deadline(now);
        }
        if state.expired {
            let parts = take_retired_lease_parts(&mut state);
            drop(state);
            finish_retired_lease_parts(parts);
            return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "GetObject disk-read admission expired"));
        }
        state.pending = None;
        if progress > 0 {
            state.last_progress = now;
            state.window_bytes = state.window_bytes.saturating_add(progress);
        }
        Ok(())
    }

    fn register_chunk_pending(&self, waker: &std::task::Waker, capacity: usize) -> std::io::Result<()> {
        let mut state = self.lease.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if !state.closed {
            state.check_deadline(tokio::time::Instant::now());
        }
        if state.expired {
            let parts = take_retired_lease_parts(&mut state);
            drop(state);
            finish_retired_lease_parts(parts);
            return Err(std::io::Error::new(std::io::ErrorKind::TimedOut, "GetObject disk-read admission expired"));
        }
        if let Some(read) = state.pending.as_mut() {
            read.capacity = capacity;
            read.waker.clone_from(waker);
        } else {
            state.pending = Some(PendingDiskRead {
                capacity,
                waker: waker.clone(),
            });
        }
        Ok(())
    }
}

struct HttpChunkBridgeState {
    rx: Option<crate::app::storage_api::object_usecase::StorageGetObjectChunkReceiver>,
    buffered_chunk: Option<Bytes>,
    async_read_started: bool,
    lease_control: Option<DiskReadLeaseControl<DynReader>>,
}

struct HttpChunkBridgedReader {
    bridge: Arc<parking_lot::Mutex<HttpChunkBridgeState>>,
    _abort_handle: crate::app::storage_api::object_usecase::StorageGetObjectChunkAbortHandle,
    tail: Box<dyn AsyncRead + Send + Sync + Unpin + 'static>,
}

impl AsyncRead for HttpChunkBridgedReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.as_mut().get_mut();
        loop {
            let mut guard = this.bridge.lock();
            let state = &mut *guard;
            if let Some(chunk) = state.buffered_chunk.take() {
                state.async_read_started = true;
                let take = chunk.len().min(buf.remaining());
                buf.put_slice(&chunk[..take]);
                if take < chunk.len() {
                    state.buffered_chunk = Some(chunk.slice(take..));
                }
                return Poll::Ready(Ok(()));
            }
            if let Some(rx) = state.rx.as_mut() {
                state.async_read_started = true;
                match rx.poll_next_chunk(cx, buf.remaining()) {
                    Poll::Ready(Some(chunk)) => {
                        if chunk.is_empty() {
                            continue;
                        }
                        let take = chunk.len().min(buf.remaining());
                        buf.put_slice(&chunk[..take]);
                        if take < chunk.len() {
                            state.buffered_chunk = Some(chunk.slice(take..));
                        }
                        return Poll::Ready(Ok(()));
                    }
                    Poll::Ready(None) => {
                        state.rx = None;
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }
            drop(guard);
            return Pin::new(&mut this.tail).poll_read(cx, buf);
        }
    }
}

tokio::task_local! {
    static PENDING_GET_CHUNK_BRIDGE: std::cell::RefCell<Option<Arc<parking_lot::Mutex<HttpChunkBridgeState>>>>;
}

fn clear_pending_get_chunk_bridge() {
    let _ = PENDING_GET_CHUNK_BRIDGE.try_with(|cell| {
        *cell.borrow_mut() = None;
    });
}

fn pending_get_chunk_abort_handle() -> Option<crate::app::storage_api::object_usecase::StorageGetObjectChunkAbortHandle> {
    PENDING_GET_CHUNK_BRIDGE
        .try_with(|cell| cell.borrow().as_ref()?.lock().rx.as_ref().map(|rx| rx.abort_handle()))
        .ok()
        .flatten()
}

fn attach_lease_to_pending_get_chunk_bridge(lease_control: DiskReadLeaseControl<DynReader>) {
    let _ = PENDING_GET_CHUNK_BRIDGE.try_with(|cell| {
        if let Some(bridge) = cell.borrow().as_ref() {
            bridge.lock().lease_control = Some(lease_control);
        }
    });
}

fn take_unconsumed_get_chunk_bridge() -> Option<(
    crate::app::storage_api::object_usecase::StorageGetObjectChunkReceiver,
    Option<DiskReadLeaseControl<DynReader>>,
)> {
    PENDING_GET_CHUNK_BRIDGE
        .try_with(|cell| {
            let bridge = cell.borrow_mut().take()?;
            let mut state = bridge.lock();
            if state.async_read_started || state.buffered_chunk.is_some() {
                return None;
            }
            let rx = state.rx.take()?;
            let lease_control = state.lease_control.take();
            Some((rx, lease_control))
        })
        .ok()
        .flatten()
}

const ENV_RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE: &str = "RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE";
const DEFAULT_RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE: bool = true;
const GET_ZERO_COPY_CHUNK_SINK_CAPACITY_BYTES: usize = 2 * 1024 * 1024;

fn is_get_zero_copy_chunk_sink_enabled() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(ENV_RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE, DEFAULT_RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE)
    }
    #[cfg(not(test))]
    {
        static CACHED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(ENV_RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE, DEFAULT_RUSTFS_GET_ZERO_COPY_CHUNK_SINK_ENABLE)
        })
    }
}

fn prepare_http_chunk_sink_for_object(
    prepared: crate::storage::storage_api::ecstore_object::PreparedGetObjectReader,
    rdma_active: bool,
    has_range: bool,
) -> (
    crate::storage::storage_api::ecstore_object::PreparedGetObjectReader,
    Option<(
        crate::app::storage_api::object_usecase::StorageGetObjectSink,
        crate::app::storage_api::object_usecase::StorageGetObjectChunkReceiver,
    )>,
) {
    let info = prepared.object_info();
    // Preserve direct single-drive EC:0 ranged reads, inline/empty bodies, and
    // transformed streams that do not use the legacy erasure decode sink.
    if rdma_active
        || info.size <= 0
        || info.inlined
        || (has_range && info.data_blocks <= 1 && info.parity_blocks == 0)
        || info.is_compressed()
        || info.is_encrypted()
        || !is_get_zero_copy_chunk_sink_enabled()
    {
        return (prepared, None);
    }
    clear_pending_get_chunk_bridge();
    let in_scope = PENDING_GET_CHUNK_BRIDGE.try_with(|_| ()).is_ok();
    if !in_scope {
        return (prepared, None);
    }
    let (sink, rx) = crate::app::storage_api::object_usecase::new_get_object_chunk_sink(GET_ZERO_COPY_CHUNK_SINK_CAPACITY_BYTES);
    let prepared = prepared.with_sink(Some(sink.clone()));
    (prepared, Some((sink, rx)))
}

fn finalize_http_chunk_sink_reader(
    mut reader: GetObjectReader,
    http_sink: Option<(
        crate::app::storage_api::object_usecase::StorageGetObjectSink,
        crate::app::storage_api::object_usecase::StorageGetObjectChunkReceiver,
    )>,
) -> GetObjectReader {
    if let Some((sink, rx)) = http_sink
        && sink.is_taken()
    {
        let abort_handle = rx.abort_handle();
        let bridge = Arc::new(parking_lot::Mutex::new(HttpChunkBridgeState {
            rx: Some(rx),
            buffered_chunk: None,
            async_read_started: false,
            lease_control: None,
        }));
        let _ = PENDING_GET_CHUNK_BRIDGE.try_with(|cell| {
            *cell.borrow_mut() = Some(Arc::clone(&bridge));
        });
        reader.stream = Box::new(HttpChunkBridgedReader {
            bridge,
            _abort_handle: abort_handle,
            tail: reader.stream,
        });
    }
    reader
}

impl<R: AsyncRead + Send + 'static> DiskReadPermitReader<R> {
    fn new(inner: R, disk_permit: GetObjectDiskPermit) -> Self {
        Self::new_with_chunk_abort(inner, disk_permit, None)
    }

    fn new_with_chunk_abort(
        inner: R,
        disk_permit: GetObjectDiskPermit,
        chunk_abort: Option<crate::app::storage_api::object_usecase::StorageGetObjectChunkAbortHandle>,
    ) -> Self {
        // Leave the configured upstream stall/reopen window ahead of this
        // downstream lease, including the high-latency drive profile.
        let idle_timeout = cached_get_object_disk_read_timeout()
            .saturating_mul(2)
            .max(configured_get_disk_read_idle_timeout());
        Self::with_idle_timeout_and_chunk_abort(inner, disk_permit, idle_timeout, chunk_abort)
    }

    fn lease_control(&self) -> DiskReadLeaseControl<R> {
        DiskReadLeaseControl {
            lease: self.lease.clone(),
        }
    }

    #[cfg(test)]
    fn with_idle_timeout(inner: R, disk_permit: GetObjectDiskPermit, idle_timeout: Duration) -> Self {
        Self::with_idle_timeout_and_chunk_abort(inner, disk_permit, idle_timeout, None)
    }

    fn with_idle_timeout_and_chunk_abort(
        inner: R,
        disk_permit: GetObjectDiskPermit,
        idle_timeout: Duration,
        chunk_abort: Option<crate::app::storage_api::object_usecase::StorageGetObjectChunkAbortHandle>,
    ) -> Self {
        let now = tokio::time::Instant::now();
        let progress_window = idle_timeout.saturating_mul(2);
        let initial_delay = idle_timeout.min(progress_window).min(GET_DISK_READ_IDLE_TIMEOUT);
        let lease = Arc::new(Mutex::new(DiskReadLease {
            reader: Some(Box::pin(inner)),
            permit: Some(disk_permit),
            chunk_abort,
            pending: None,
            closed: false,
            expired: false,
            abandoned: None,
            last_progress: now,
            window_start: now,
            window_bytes: 0,
            idle_timeout,
            progress_window,
        }));
        let watch_slot = tokio::runtime::Handle::try_current().ok().map(|handle| {
            let runtime_id = handle.id();
            let watchdog = disk_read_watchdog_for(&handle);
            let weak: std::sync::Weak<dyn DiskReadLeaseWatch> =
                Arc::downgrade(&(Arc::clone(&lease) as Arc<dyn DiskReadLeaseWatch>));
            let (id, wake) = watchdog.table.lock().insert(now + initial_delay, weak);
            if !watchdog.task_started.swap(true, std::sync::atomic::Ordering::AcqRel) {
                let cleanup = DiskRuntimeCleanup {
                    runtime_id,
                    owner: Arc::clone(&watchdog),
                };
                let task_wd = Arc::clone(&watchdog);
                handle.spawn(async move {
                    let _cleanup = cleanup;
                    run_disk_read_watchdog(task_wd).await;
                });
            } else if wake {
                watchdog.notify.notify_one();
            }
            DiskReadWatchSlot { watchdog, id }
        });
        Self { lease, watch_slot }
    }
}

impl<R: AsyncRead + Send + 'static> AsyncRead for DiskReadPermitReader<R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        let this = self.as_mut().get_mut();
        let mut state = this.lease.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        if !state.closed {
            state.check_deadline(tokio::time::Instant::now());
        }
        if state.expired {
            let parts = take_retired_lease_parts(&mut state);
            drop(state);
            this.watch_slot.take();
            finish_retired_lease_parts(parts);
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "GetObject disk-read admission expired",
            )));
        }
        if state.closed {
            return Poll::Ready(Ok(()));
        }
        let filled_before = buf.filled().len();
        let capacity = buf.remaining();
        let poll = match state.reader.as_mut() {
            Some(reader) => reader.as_mut().poll_read(cx, buf),
            None => return Poll::Ready(Ok(())),
        };
        if let Poll::Ready(result) = &poll {
            state.pending = None;
            let progress = buf.filled().len() - filled_before;
            if result.is_err() || progress == 0 {
                state.closed = true;
                // The read completed, so normal EOF/error can release inline.
                let reader = state.reader.take();
                let permit = state.permit.take();
                let chunk_abort = state.chunk_abort.take();
                drop(state);
                this.watch_slot.take();
                drop(chunk_abort);
                drop(reader);
                drop(permit);
            } else {
                state.last_progress = tokio::time::Instant::now();
                state.window_bytes = state.window_bytes.saturating_add(progress);
            }
        } else if let Some(read) = state.pending.as_mut() {
            read.capacity = capacity;
            read.waker.clone_from(cx.waker());
        } else {
            state.pending = Some(PendingDiskRead {
                capacity,
                waker: cx.waker().clone(),
            });
        }
        poll
    }
}

impl<R: AsyncRead + Send + 'static> Drop for DiskReadPermitReader<R> {
    fn drop(&mut self) {
        self.watch_slot.take();
        let parts = {
            let mut state = self.lease.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            take_retired_lease_parts(&mut state)
        };
        finish_retired_lease_parts(parts);
    }
}

const GET_STREAM_BUF_MIN_POOL_BYTES: usize = 4 * 1024;
const GET_STREAM_BUF_MAX_POOL_BYTES: usize = 2 * 1024 * 1024;
const GET_STREAM_BUF_POOL_MAX_PER_SHARD: usize = 2;
const GET_STREAM_BUF_POOL_MAX_BYTES_PER_SHARD: usize = 2 * 1024 * 1024;

static GET_STREAM_BUFFER_POOL: std::sync::LazyLock<rustfs_rio::buffer_pool::ShardedBufferPool<BytesMut>> =
    std::sync::LazyLock::new(|| {
        rustfs_rio::buffer_pool::ShardedBufferPool::new(
            GET_STREAM_BUF_MIN_POOL_BYTES,
            GET_STREAM_BUF_MAX_POOL_BYTES,
            GET_STREAM_BUF_POOL_MAX_PER_SHARD,
            GET_STREAM_BUF_POOL_MAX_BYTES_PER_SHARD,
        )
    });

struct PooledGetStreamReadBuf {
    inner: BytesMut,
    from_pool: bool,
    pool: &'static rustfs_rio::buffer_pool::ShardedBufferPool<BytesMut>,
}

impl PooledGetStreamReadBuf {
    fn new() -> Self {
        Self::with_pool(&GET_STREAM_BUFFER_POOL)
    }

    fn with_pool(pool: &'static rustfs_rio::buffer_pool::ShardedBufferPool<BytesMut>) -> Self {
        Self {
            inner: BytesMut::new(),
            from_pool: false,
            pool,
        }
    }

    #[cfg(test)]
    fn capacity(&self) -> usize {
        self.inner.capacity()
    }

    fn ensure_capacity(&mut self, read_capacity: usize) {
        if self.inner.is_empty() && self.inner.capacity() < read_capacity {
            if self.from_pool {
                self.pool.checkin(std::mem::take(&mut self.inner));
            }
            self.from_pool = (self.pool.min_capacity()..=self.pool.max_capacity()).contains(&read_capacity);
            self.inner = self.pool.checkout(read_capacity);
        } else if self.inner.capacity() < read_capacity {
            self.from_pool = false;
            self.inner.reserve(read_capacity - self.inner.len());
        }
    }

    fn clear_and_release(&mut self) {
        let buf = std::mem::take(&mut self.inner);
        if std::mem::take(&mut self.from_pool) {
            self.pool.checkin(buf);
        }
    }

    fn take_chunk(&mut self, read_capacity: usize, stream_remaining: usize) -> Bytes {
        let len = self.inner.len();
        // Detach and recycle via `into_pooled_bytes` only when this read filled
        // the requested window (or completed the stream) from a fresh offset-0
        // pooled buffer; partial reads keep the remaining slab tail so subsequent
        // reads slice contiguously without extra allocations.
        if self.from_pool && (len >= read_capacity || len >= stream_remaining) {
            self.from_pool = false;
            return self.pool.into_pooled_bytes(std::mem::take(&mut self.inner));
        }
        self.from_pool = false;
        self.inner.split().freeze()
    }
}

impl Drop for PooledGetStreamReadBuf {
    fn drop(&mut self) {
        if std::mem::take(&mut self.from_pool) {
            self.pool.checkin(std::mem::take(&mut self.inner));
        }
    }
}

pin_project! {
    struct GetObjectReaderStream<R> {
        #[pin]
        reader: Option<R>,
        primed_byte: Option<u8>,
        buf: PooledGetStreamReadBuf,
        capacity: usize,
        strategy: &'static str,
        buffer_source: &'static str,
        remaining: usize,
        emitted: usize,
        expected: usize,
        // Diagnostic-only identity for the body this stream is serving. Unset in
        // unit tests that drive the stream over a bare reader; every production
        // body carries it via `with_diagnostics`.
        diagnostics: GetObjectReaderStreamDiagnostics,
    }
}

/// Object identity carried alongside a streaming GET body purely so a
/// mid-stream failure names the object it happened on.
#[derive(Clone, Default)]
struct GetObjectReaderStreamDiagnostics {
    bucket: String,
    object: String,
    request_id: String,
}

impl MemoryTrackedBytesStream {
    fn new(
        bytes: Bytes,
        expected: usize,
        source: &'static str,
        guard: Option<rustfs_io_metrics::MemoryGaugeGuard>,
        lifecycle: GetObjectBodyLifecycle,
    ) -> Self {
        let length_mismatch = bytes.len() != expected;
        Self {
            bytes: Some(bytes),
            emitted: false,
            completed: !length_mismatch && expected == 0,
            expected,
            length_mismatch,
            started: std::time::Instant::now(),
            source,
            _guard: guard,
            lifecycle,
        }
    }

    fn finish_ok(&mut self) {
        self.completed = true;
        self.lifecycle.finish_ok();
    }

    fn finish_err(&mut self) {
        self.lifecycle.finish_err();
    }
}

impl<R> GetObjectReaderStream<R>
where
    R: AsyncRead,
{
    fn new(reader: R, capacity: usize, remaining: usize, strategy: &'static str, buffer_source: &'static str) -> Self {
        if is_get_output_handoff_attribution_enabled() {
            rustfs_io_metrics::record_get_object_reader_stream_buffer_size(strategy, buffer_source, capacity);
        }
        Self {
            reader: Some(reader),
            primed_byte: None,
            buf: PooledGetStreamReadBuf::new(),
            capacity,
            strategy,
            buffer_source,
            remaining,
            emitted: 0,
            expected: remaining,
            diagnostics: GetObjectReaderStreamDiagnostics::default(),
        }
    }

    /// Attach the object identity a failed body should be reported against.
    fn with_diagnostics(mut self, bucket: &str, object: &str, request_id: &str) -> Self {
        self.diagnostics = GetObjectReaderStreamDiagnostics {
            bucket: bucket.to_string(),
            object: object.to_string(),
            request_id: request_id.to_string(),
        };
        self
    }
}

impl futures::Stream for MemoryTrackedBytesStream {
    type Item = Result<Bytes, S3StdError>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let poll_start = is_get_output_handoff_attribution_enabled().then(std::time::Instant::now);
        if this.emitted {
            if let Some(poll_start) = poll_start {
                rustfs_io_metrics::record_get_object_memory_body_stream_poll(
                    this.source,
                    GET_READER_STREAM_POLL_READY_EMPTY,
                    0,
                    poll_start.elapsed().as_secs_f64(),
                );
            }
            return Poll::Ready(None);
        }

        // Strict materialization guard (#1324): a body whose length disagrees
        // with the declared content length must fail the transfer rather than be
        // delivered as a clean short body (truncation) or an over-long body
        // (protocol violation). The HTTP layer has already committed to
        // `Content-Length == expected`, so there is no safe way to serve a
        // differently sized body. This is a defense-in-depth backstop; the
        // buffered/cache callers reject the mismatch before headers are sent.
        if this.length_mismatch {
            let actual = this.bytes.as_ref().map_or(0, Bytes::len);
            this.emitted = true;
            this.finish_err();
            return Poll::Ready(Some(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                format!("materialized GET body length mismatch: expected {}, got {}", this.expected, actual),
            )
            .into())));
        }

        let Some(bytes) = this.bytes.take() else {
            return Poll::Ready(None);
        };
        let bytes_len = bytes.len();
        let first_byte_elapsed = (!bytes.is_empty()).then(|| this.started.elapsed());
        this.emitted = true;
        if let Some(elapsed) = first_byte_elapsed {
            rustfs_io_metrics::record_get_object_first_byte_latency(GET_OBJECT_STAGE_PATH_S3_HANDLER, elapsed.as_secs_f64());
        }
        if bytes_len >= this.expected {
            this.finish_ok();
        }
        if let Some(poll_start) = poll_start {
            rustfs_io_metrics::record_get_object_memory_body_stream_poll(
                this.source,
                GET_READER_STREAM_POLL_READY_DATA,
                bytes_len,
                poll_start.elapsed().as_secs_f64(),
            );
        }
        Poll::Ready(Some(Ok(bytes)))
    }
}

impl Drop for MemoryTrackedBytesStream {
    fn drop(&mut self) {
        if self.lifecycle.is_finished() {
            return;
        }

        if self.completed {
            self.finish_ok();
        } else {
            self.finish_err();
        }
    }
}

/// Failure modes of strictly materializing an object body into memory (#1324).
#[derive(Debug)]
enum StrictMaterializeError {
    /// The reader produced a different number of bytes than the declared content
    /// length (short or over-long). The response has already committed to
    /// `Content-Length == expected`, so any other length is an unrecoverable,
    /// broken HTTP response and must fail before headers are sent.
    LengthMismatch { expected: usize, actual: usize },
    /// A read error occurred after `consumed` bytes were already drained from the
    /// reader. The caller MUST NOT fall back to streaming the same reader: the
    /// drained prefix is gone, so streaming would ship a body missing its prefix
    /// (the seek-buffer prefix-misalignment bug this issue closes).
    Read { consumed: usize, source: std::io::Error },
}

impl std::fmt::Display for StrictMaterializeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::LengthMismatch { expected, actual, .. } => {
                write!(f, "materialized length mismatch: expected {expected}, got {actual}")
            }
            Self::Read { consumed, source } => {
                write!(f, "read failed after {consumed} bytes: {source}")
            }
        }
    }
}

impl StrictMaterializeError {
    fn into_storage_error(self) -> StorageError {
        match self {
            Self::LengthMismatch { expected, actual, .. } if actual < expected => StorageError::LessData,
            Self::LengthMismatch { .. } => StorageError::MoreData,
            Self::Read { source, .. } if source.kind() == std::io::ErrorKind::TimedOut => StorageError::Timeout,
            Self::Read { source, .. } => StorageError::Io(std::io::Error::new(source.kind(), "object body read failed")),
        }
    }

    fn into_s3_error(self, _response_content_length: i64) -> S3Error {
        ApiError::from(self.into_storage_error()).into()
    }
}

/// Strictly materialize an object body into memory, enforcing an exact-length
/// contract (#1324).
///
/// Reads at most `expected + 1` bytes so an over-long stream is detected without
/// buffering it unbounded, then requires `bytes_read == expected`. A short read
/// (clean EOF before `expected`), an over-long read, or a mid-stream read error
/// all return an error; only an exact-length read yields the buffer. Because the
/// HTTP response commits to `Content-Length == expected` before the body is
/// produced, this mirrors the streaming path (which already fails a short read
/// with `UnexpectedEof`) and the ODC materialize-fill path, closing the
/// warn-and-serve holes in the encrypted, seek, and cache memory branches.
///
/// On error the reader has already been (partially) consumed, so callers must
/// propagate the error rather than fall back to streaming the same reader.
async fn strict_materialize_object_body<R>(
    reader: R,
    expected: usize,
    stage: &'static str,
) -> Result<Vec<u8>, StrictMaterializeError>
where
    R: AsyncRead + Unpin,
{
    // Stop filling before the Vec reaches capacity. Calling `read_to_end` on a
    // bounded reader can still reserve beyond `expected` before observing EOF.
    // The over-long probe below stays outside this Vec so the admitted body
    // allocation remains exactly `expected` bytes.
    let mut buf = Vec::with_capacity(expected);
    let mut reader = reader;
    let read_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
    let read_result = loop {
        if buf.len() == expected {
            break Ok(());
        }
        match tokio::io::AsyncReadExt::read_buf(&mut reader, &mut buf).await {
            Ok(0) => break Ok(()),
            Ok(_) => {}
            Err(source) => break Err(source),
        }
    };
    let actual = buf.len();
    let probe_result = if read_result.is_ok() && actual == expected {
        let mut probe = [0_u8; 1];
        tokio::io::AsyncReadExt::read(&mut reader, &mut probe).await
    } else {
        Ok(0)
    };
    record_get_object_s3_handler_stage_duration(stage, read_start);
    match (read_result, probe_result) {
        (Ok(_), Ok(extra)) => {
            let actual = actual.saturating_add(extra);
            if actual == expected {
                Ok(buf)
            } else {
                Err(StrictMaterializeError::LengthMismatch { expected, actual })
            }
        }
        (Err(source), _) | (_, Err(source)) => Err(StrictMaterializeError::Read {
            consumed: actual,
            source,
        }),
    }
}

struct ColdFillProducerExecution {
    expected: usize,
    deadline: Option<tokio::time::Instant>,
    adapter: Arc<ObjectDataCacheAdapter>,
    engine_plan: rustfs_object_data_cache::ObjectDataCacheGetPlan,
}

enum ColdFillStartupWaitError {
    Cancelled,
    DeadlineExceeded,
}

async fn await_cold_fill_startup<F>(
    future: F,
    cancellation: &tokio_util::sync::CancellationToken,
    deadline: Option<tokio::time::Instant>,
) -> Result<F::Output, ColdFillStartupWaitError>
where
    F: Future,
{
    tokio::pin!(future);
    match deadline {
        Some(deadline) => {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => Err(ColdFillStartupWaitError::Cancelled),
                result = tokio::time::timeout_at(deadline, &mut future) => {
                    result.map_err(|_| ColdFillStartupWaitError::DeadlineExceeded)
                }
            }
        }
        None => {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => Err(ColdFillStartupWaitError::Cancelled),
                result = &mut future => Ok(result),
            }
        }
    }
}

async fn start_cold_fill_producer<AcquireIo, AcquireIoFuture, OpenReader, OpenReaderFuture>(
    producer: ColdFillProducer,
    reservation: Option<rustfs_object_data_cache::ObjectDataCacheBodyReservation>,
    acquire_io: AcquireIo,
    open_reader: OpenReader,
    execution: ColdFillProducerExecution,
) where
    AcquireIo: FnOnce() -> AcquireIoFuture,
    AcquireIoFuture: Future<Output = Result<GetObjectIoPlanning, ColdFillError>>,
    OpenReader: FnOnce() -> OpenReaderFuture,
    OpenReaderFuture: Future<Output = Result<GetObjectReader, StorageError>>,
{
    let ColdFillProducerExecution {
        expected,
        deadline,
        adapter,
        engine_plan,
    } = execution;
    let hard_deadline = tokio::time::Instant::now() + COLD_FILL_HARD_MAX_DURATION;
    let deadline = deadline.map_or(hard_deadline, |request_deadline| request_deadline.min(hard_deadline));
    let cancellation = producer.cancellation_token();
    let Some(reservation) = reservation else {
        producer.bypass();
        return;
    };
    let acquire = acquire_io();
    tokio::pin!(acquire);
    let producer_io = tokio::select! {
        _ = cancellation.cancelled() => {
            producer.finish(Err(StorageError::OperationCanceled));
            return;
        }
        result = tokio::time::timeout_at(deadline, &mut acquire) => match result {
            Ok(result) => result,
            Err(_) => {
                producer.relinquish_or_finish(ColdFillError::Storage(StorageError::Timeout));
                return;
            }
        }
    };
    let producer_io = match producer_io {
        Ok(io) => io,
        Err(err) => {
            producer.relinquish_or_finish(err);
            return;
        }
    };

    let open = open_reader();
    tokio::pin!(open);
    let reader = match tokio::select! {
        _ = cancellation.cancelled() => Err(StorageError::OperationCanceled),
        result = tokio::time::timeout_at(deadline, &mut open) => {
            result.unwrap_or(Err(StorageError::Timeout))
        }
    } {
        Ok(reader) => reader,
        Err(err) => {
            producer.relinquish_or_finish(ColdFillError::Storage(err));
            return;
        }
    };
    producer.mark_reader_started();
    let GetObjectReader {
        stream, buffered_body, ..
    } = reader;
    // Wrap outside the materialize future so a deadline can abandon the disk
    // admission of a read it has classified as stalled (see `DiskReadLeaseControl`).
    let (stream, lease_control) = match producer_io.disk_permit {
        Some(permit) if buffered_body.is_none() => {
            let reader = DiskReadPermitReader::new(stream, permit);
            let control = reader.lease_control();
            (wrap_reader(reader), Some(control))
        }
        _ => (wrap_reader(stream), None),
    };
    let materialize = async move {
        let body = if let Some(body) = buffered_body {
            if body.len() == expected {
                body
            } else {
                return Err(StorageError::other(format!(
                    "cold-fill buffered body length mismatch: expected {expected}, got {}",
                    body.len()
                )));
            }
        } else {
            Bytes::from(
                strict_materialize_object_body(stream, expected, GET_OBJECT_STAGE_BODY_CACHE_MATERIALIZE_READ)
                    .await
                    .map_err(StrictMaterializeError::into_storage_error)?,
            )
        };
        Ok::<_, StorageError>((body, reservation))
    };
    let materialized = tokio::select! {
            _ = cancellation.cancelled() => Err(StorageError::OperationCanceled),
            result = tokio::time::timeout_at(deadline, materialize) => {
                result.unwrap_or(Err(StorageError::Timeout))
            }
    };
    if matches!(materialized, Err(StorageError::Timeout))
        && let Some(control) = &lease_control
    {
        control.abandon();
    }
    let result = match materialized {
        Ok((body, reservation)) => {
            if cancellation.is_cancelled() {
                producer.finish(Err(StorageError::OperationCanceled));
                return;
            }
            if deadline <= tokio::time::Instant::now() {
                producer.finish(Err(StorageError::Timeout));
                return;
            }
            let reserved = reservation.wrap_bytes(body);
            let shared = reserved.bytes();
            let publish = async {
                #[cfg(test)]
                wait_cold_fill_publication_barrier(&engine_plan).await;
                #[cfg(test)]
                record_body_cache_fill_call_for_test(&engine_plan, false);
                adapter.fill_reserved_body(&engine_plan, reserved).await
            };
            tokio::pin!(publish);
            tokio::select! {
                _ = cancellation.cancelled() => Err(StorageError::OperationCanceled),
                _ = tokio::time::sleep_until(deadline) => {
                    Err(StorageError::Timeout)
                }
                _ = &mut publish => Ok(shared),
            }
        }
        Err(err) => Err(err),
    };
    producer.finish(result);
}

fn cold_fill_deadline(
    wrapper: &RequestTimeoutWrapper,
    timeout_config: &GetObjectTimeoutPolicy,
    response_size: u64,
) -> Option<tokio::time::Instant> {
    if !timeout_config.is_timeout_enabled() {
        return None;
    }
    Some(tokio::time::Instant::now() + wrapper.remaining_time_for_size(Some(response_size)).unwrap_or(Duration::ZERO))
}

fn cold_fill_producer_deadline(timeout_config: &GetObjectTimeoutPolicy, response_size: u64) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    let hard_deadline = now + COLD_FILL_HARD_MAX_DURATION;
    if timeout_config.is_timeout_enabled() {
        (now + timeout_config.calculate_timeout_for_size(response_size)).min(hard_deadline)
    } else {
        hard_deadline
    }
}

fn lookup_cold_fill_second_chance<'a>(
    adapter: &'a ObjectDataCacheAdapter,
    plan: &'a rustfs_object_data_cache::ObjectDataCacheGetPlan,
) -> BoxFuture<'a, Option<Bytes>> {
    async move {
        match adapter.peek_body_untracked(plan).await {
            rustfs_object_data_cache::ObjectDataCacheLookup::Hit(body) => Some(body),
            _ => None,
        }
    }
    .boxed()
}

fn retain_cold_fill_producer_for_matching_plan(
    producer: ColdFillProducer,
    current: &GetObjectBodyCachePlan,
    expected: &rustfs_object_data_cache::ObjectDataCacheGetPlan,
) -> Option<ColdFillProducer> {
    if current == &GetObjectBodyCachePlan::Cacheable(expected.clone()) {
        Some(producer)
    } else {
        producer.bypass();
        None
    }
}

fn authorize_cold_fill_producer_or_bypass<'a>(
    producer: ColdFillProducer,
    principal: Option<&'a SseKmsPrincipal>,
    metadata: &'a HashMap<String, String>,
) -> BoxFuture<'a, Option<ColdFillProducer>> {
    async move {
        if authorize_sse_kms_object_read(principal, metadata).await.is_ok() {
            Some(producer)
        } else {
            // Bypass the shared cold-fill session rather than relinquishing or
            // finishing with a shared error: relinquishing would promote a follower
            // while keeping the denied producer waiting for the follower's plaintext,
            // and publishing a shared error would wrongly deny an authorized
            // follower. Bypass forces every participant onto its own independent
            // pre-unwrap authorization path.
            producer.bypass();
            None
        }
    }
    .boxed()
}

impl<R> futures::Stream for GetObjectReaderStream<R>
where
    R: AsyncRead,
{
    type Item = Result<Bytes, S3StdError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut this = self.project();
        if *this.remaining == 0 {
            return Poll::Ready(None);
        }

        let remaining_before = *this.remaining;
        let attribution_enabled = is_get_output_handoff_attribution_enabled();
        let poll_start = attribution_enabled.then(std::time::Instant::now);
        let reader = match this.reader.as_mut().as_pin_mut() {
            Some(reader) => reader,
            None => return Poll::Ready(None),
        };
        if let Some(byte) = this.primed_byte.take() {
            let bytes = Bytes::copy_from_slice(&[byte]);
            *this.remaining -= 1;
            *this.emitted += 1;
            if *this.remaining == 0 {
                this.buf.clear_and_release();
            }
            if attribution_enabled {
                rustfs_io_metrics::record_get_object_reader_stream_poll(
                    this.strategy,
                    this.buffer_source,
                    GET_READER_STREAM_POLL_READY_DATA,
                    remaining_before,
                    1,
                    poll_start.map_or(0.0, |start| start.elapsed().as_secs_f64()),
                );
            }
            return Poll::Ready(Some(Ok(bytes)));
        }

        let read_capacity = (*this.capacity).min(*this.remaining);
        this.buf.ensure_capacity(read_capacity);
        let mut limited = bytes::BufMut::limit(&mut this.buf.inner, read_capacity);
        let poll_read = poll_read_buf(reader, cx, &mut limited);

        let result: Poll<Option<Self::Item>> = match poll_read {
            Poll::Ready(Ok(bytes_read)) if bytes_read > 0 => {
                let bytes = this.buf.take_chunk(read_capacity, *this.remaining);
                *this.remaining -= bytes.len();
                *this.emitted += bytes.len();
                if *this.remaining == 0 {
                    this.buf.clear_and_release();
                }
                #[cfg(feature = "tracing-chunk-debug")]
                {
                    tracing::debug!(
                        emitted = *this.emitted,
                        expected = *this.expected,
                        chunk_len = bytes.len(),
                        "GetObject ReaderStream emitted bytes"
                    );
                }
                if bytes.is_empty() {
                    Poll::Ready(None)
                } else {
                    Poll::Ready(Some(Ok(bytes)))
                }
            }
            Poll::Ready(Ok(_)) => {
                this.reader.set(None);
                this.buf.clear_and_release();
                let remaining = i64::try_from(*this.remaining).unwrap_or(i64::MAX);
                let err = std::io::Error::new(std::io::ErrorKind::UnexpectedEof, rustfs_rio::IncompleteBody { remaining });
                record_get_object_reader_stream_failure(
                    GET_STREAMING_BODY_FAILURE_REASON_SHORT_EOF,
                    "short_eof",
                    this.strategy,
                    this.buffer_source,
                    *this.expected,
                    *this.emitted,
                    *this.remaining,
                );
                // The inner GetObjectStreamingReader is what normally reports a
                // short body, so reaching this arm means the reader signalled a
                // clean EOF while this layer still owed bytes against an
                // already-committed Content-Length. That disagreement is a data
                // plane fault, not chunk noise: log it unconditionally so the
                // truncated object is named in the operator's log rather than
                // only in a metric counter (issue #4784).
                error!(
                    event = EVENT_GET_OBJECT_STREAM_BODY,
                    component = LOG_COMPONENT_APP,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    bucket = %this.diagnostics.bucket,
                    object = %this.diagnostics.object,
                    request_id = %this.diagnostics.request_id,
                    size_bucket = get_object_stream_size_bucket(*this.expected),
                    expected = *this.expected,
                    emitted = *this.emitted,
                    remaining = *this.remaining,
                    strategy = this.strategy,
                    buffer_source = this.buffer_source,
                    state = "reader_stream_short_eof",
                    error = %err,
                    "GetObject reader stream ended before the committed content length"
                );
                Poll::Ready(Some(Err(Box::new(err) as S3StdError)))
            }
            Poll::Ready(Err(err)) => {
                this.reader.set(None);
                this.buf.clear_and_release();
                let error_class = classify_get_object_stream_read_error(&err);
                record_get_object_reader_stream_failure(
                    get_object_stream_failure_reason(error_class),
                    error_class,
                    this.strategy,
                    this.buffer_source,
                    *this.expected,
                    *this.emitted,
                    *this.remaining,
                );
                // Deliberately not logged at warn here: every production body
                // wraps a GetObjectStreamingReader, and that layer already
                // reports this same error once with `state = "read_failed"` and
                // the object identity. A second unconditional line per failed
                // GET would read as two distinct faults. The chunk-debug build
                // still gets this layer's view of the same error.
                #[cfg(feature = "tracing-chunk-debug")]
                tracing::error!(
                    emitted = *this.emitted,
                    expected = *this.expected,
                    error_class = error_class,
                    error = %err,
                    "GetObject ReaderStream returned error"
                );
                Poll::Ready(Some(Err(Box::new(err) as S3StdError)))
            }
            Poll::Pending => Poll::Pending,
        };

        let emitted_bytes = match &result {
            Poll::Ready(Some(Ok(bytes))) => bytes.len(),
            _ => 0,
        };
        let outcome = match &result {
            Poll::Ready(Some(Ok(bytes))) if !bytes.is_empty() => GET_READER_STREAM_POLL_READY_DATA,
            Poll::Ready(Some(Ok(_))) | Poll::Ready(None) => GET_READER_STREAM_POLL_READY_EMPTY,
            Poll::Ready(Some(Err(_))) => GET_READER_STREAM_POLL_READY_ERROR,
            Poll::Pending => GET_READER_STREAM_POLL_PENDING,
        };
        if attribution_enabled {
            rustfs_io_metrics::record_get_object_reader_stream_poll(
                this.strategy,
                this.buffer_source,
                outcome,
                remaining_before,
                emitted_bytes,
                poll_start.map_or(0.0, |start| start.elapsed().as_secs_f64()),
            );
        }

        result
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.remaining == 0 || self.reader.is_none() {
            (0, Some(0))
        } else {
            (1, None)
        }
    }
}

struct GetObjectStreamingReader<R> {
    inner: Option<R>,
    chunk_rx: Option<crate::app::storage_api::object_usecase::StorageGetObjectChunkReceiver>,
    lease_control: Option<DiskReadLeaseControl<DynReader>>,
    // bucket/object + request_id + optional content_range are only used for diagnostic
    // correlation and failure bucketing; they do not alter stream behavior. The object
    // identity is what turns a mid-stream failure into an actionable report: a request_id
    // alone cannot tell an operator which object reads short (issue #4784).
    bucket: String,
    object: String,
    request_id: String,
    content_range: Option<String>,
    expected: usize,
    emitted: usize,
    timeout: Duration,
    timer: Option<Pin<Box<tokio::time::Sleep>>>,
    started: std::time::Instant,
    first_byte_reported: bool,
    completed: bool,
    require_terminal_eof: bool,
    lifecycle: GetObjectBodyLifecycle,
    resume: Option<GetObjectResumeControl<R>>,
    _foreground_read_guard: rustfs_scanner::ForegroundReadGuard,
}

impl<R> GetObjectStreamingReader<R> {
    #[allow(clippy::too_many_arguments)]
    fn new(
        inner: R,
        bucket: &str,
        key: &str,
        request_id: &str,
        content_range: Option<String>,
        expected: usize,
        timeout: Duration,
        lifecycle: GetObjectBodyLifecycle,
        resume: Option<GetObjectResumeControl<R>>,
    ) -> Self {
        Self {
            inner: Some(inner),
            chunk_rx: None,
            lease_control: None,
            bucket: bucket.to_string(),
            object: key.to_string(),
            request_id: request_id.to_string(),
            content_range,
            expected,
            emitted: 0,
            timeout,
            timer: None,
            started: std::time::Instant::now(),
            first_byte_reported: false,
            completed: expected == 0,
            require_terminal_eof: false,
            lifecycle,
            resume,
            _foreground_read_guard: rustfs_scanner::ForegroundReadGuard::new(),
        }
    }

    fn with_chunk_receiver(
        mut self,
        chunk_rx: crate::app::storage_api::object_usecase::StorageGetObjectChunkReceiver,
        lease_control: Option<DiskReadLeaseControl<DynReader>>,
    ) -> Self {
        self.chunk_rx = Some(chunk_rx);
        self.lease_control = lease_control;
        // A replacement AsyncRead must still verify EOF before we send the held byte.
        self.require_terminal_eof = true;
        self
    }

    fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    // Classify transport/read failures before logging so operators can quickly
    // distinguish truncated upstream bodies, corruption, quorum issues, and
    // genuine downstream-close disconnects.
    fn classify_read_error(err: &std::io::Error) -> &'static str {
        classify_get_object_stream_read_error(err)
    }

    fn finish_ok(&mut self) {
        self.completed = true;
        self.lifecycle.finish_ok();
    }

    fn finish_err(&mut self) {
        self.lifecycle.finish_err();
    }

    fn resume_in_flight(&self) -> bool {
        matches!(
            self.resume.as_ref().map(|resume| &resume.stage),
            Some(GetObjectResumeStage::Backoff | GetObjectResumeStage::Reopening(_))
        )
    }

    fn begin_resume(&mut self, error: std::io::Error) {
        let Some(resume) = self.resume.as_mut() else {
            return;
        };
        self.chunk_rx.take();
        self.lease_control.take();
        self.inner.take();
        resume.begin(error);
    }

    // Drive the armed resume flow: backoff ticks gate each reopen attempt, and
    // a successful reopen swaps the failed stream out for the replacement.
    fn poll_resume(&mut self, cx: &mut Context<'_>) -> GetObjectResumePoll {
        let Some(mut resume) = self.resume.take() else {
            // resume_in_flight guards every call site.
            unreachable!("poll_resume requires an armed resume control");
        };
        let outcome = loop {
            let stage = std::mem::replace(&mut resume.stage, GetObjectResumeStage::Idle);
            match stage {
                GetObjectResumeStage::Idle => unreachable!("resume control is only polled while armed"),
                GetObjectResumeStage::Backoff => match Pin::new(&mut resume.timer).poll_next(cx) {
                    Poll::Ready(Some(())) => {
                        resume.attempts += 1;
                        resume.stage = GetObjectResumeStage::Reopening(Mutex::new((resume.reopen)(self.emitted)));
                    }
                    Poll::Ready(None) => {
                        let error = resume.take_trigger_error();
                        break GetObjectResumePoll::Failed {
                            error,
                            attempts: resume.attempts,
                        };
                    }
                    Poll::Pending => {
                        resume.stage = GetObjectResumeStage::Backoff;
                        break GetObjectResumePoll::Pending;
                    }
                },
                GetObjectResumeStage::Reopening(reopening) => {
                    let poll = match reopening.try_lock() {
                        Ok(mut reopening) => reopening.as_mut().poll(cx),
                        // Only reachable when a poll of the reopen future
                        // panicked and poisoned the mutex: fail closed with the
                        // original trigger error instead of polling it again.
                        Err(_) => {
                            let error = resume.take_trigger_error();
                            break GetObjectResumePoll::Failed {
                                error,
                                attempts: resume.attempts,
                            };
                        }
                    };
                    match poll {
                        Poll::Ready(Ok(reader)) => {
                            self.inner = Some(reader);
                            break GetObjectResumePoll::Resumed {
                                attempts: resume.attempts,
                            };
                        }
                        Poll::Ready(Err(GetObjectResumeFailure::Retryable)) => {
                            resume.stage = GetObjectResumeStage::Backoff;
                        }
                        Poll::Ready(Err(GetObjectResumeFailure::Fatal)) => {
                            let error = resume.take_trigger_error();
                            break GetObjectResumePoll::Failed {
                                error,
                                attempts: resume.attempts,
                            };
                        }
                        Poll::Pending => {
                            resume.stage = GetObjectResumeStage::Reopening(reopening);
                            break GetObjectResumePoll::Pending;
                        }
                    }
                }
            }
        };
        if matches!(outcome, GetObjectResumePoll::Resumed { .. } | GetObjectResumePoll::Pending) {
            self.resume = Some(resume);
        }
        outcome
    }

    fn poll_stall_timeout(&mut self, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        if self.timeout.is_zero() {
            return Poll::Pending;
        }

        if self.timer.is_none() {
            self.timer = Some(Box::pin(tokio::time::sleep(self.timeout)));
        }

        if let Some(timer) = self.timer.as_mut()
            && std::future::Future::poll(timer.as_mut(), cx).is_ready()
        {
            self.timer = None;
            warn!(
                event = EVENT_GET_OBJECT_STREAM_BODY,
                component = LOG_COMPONENT_APP,
                subsystem = LOG_SUBSYSTEM_OBJECT,
                bucket = %self.bucket,
                object = %self.object,
                request_id = %self.request_id,
                range = %self.content_range.as_deref().unwrap_or("full"),
                size_bucket = get_object_stream_size_bucket(self.expected),
                expected = self.expected,
                emitted = self.emitted,
                elapsed_ms = self.elapsed().as_millis(),
                timeout_ms = self.timeout.as_millis(),
                state = "stall_timeout",
                "GetObject streaming body stalled"
            );
            if self.emitted < self.expected && self.resume.is_some() && !self.resume_in_flight() {
                self.begin_resume(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    "get object streaming body stall timeout",
                ));
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            self.finish_err();
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "get object streaming body stall timeout",
            )));
        }

        Poll::Pending
    }
}

impl<R: AsyncRead + Unpin> GetObjectStreamingReader<R> {
    fn poll_read_chunk(&mut self, cx: &mut Context<'_>, max_len: usize) -> Poll<std::io::Result<Option<Bytes>>> {
        loop {
            if self.completed && self.chunk_rx.is_none() && !self.resume_in_flight() {
                return Poll::Ready(Ok(None));
            }
            if !self.resume_in_flight()
                && let Some(rx) = self.chunk_rx.as_mut()
            {
                if max_len > 0 {
                    match rx.poll_next_chunk(cx, max_len) {
                        Poll::Ready(Some(chunk)) => {
                            if chunk.is_empty() {
                                continue;
                            }
                            if let Some(ctrl) = self.lease_control.as_ref()
                                && let Err(err) = ctrl.check_and_record_chunk_progress(chunk.len())
                            {
                                self.chunk_rx = None;
                                self.lease_control = None;
                                self.timer = None;
                                self.finish_err();
                                return Poll::Ready(Err(err));
                            }
                            self.timer = None;
                            self.emitted = self.emitted.saturating_add(chunk.len());
                            if !self.first_byte_reported {
                                self.first_byte_reported = true;
                                let elapsed = self.elapsed();
                                rustfs_io_metrics::record_get_object_first_byte_latency(
                                    GET_OBJECT_STAGE_PATH_S3_HANDLER,
                                    elapsed.as_secs_f64(),
                                );
                                if elapsed >= GET_OBJECT_STREAM_WARN_THRESHOLD {
                                    warn!(
                                        event = EVENT_GET_OBJECT_STREAM_BODY,
                                        component = LOG_COMPONENT_APP,
                                        subsystem = LOG_SUBSYSTEM_OBJECT,
                                        bucket = %self.bucket,
                                        object = %self.object,
                                        request_id = %self.request_id,
                                        range = %self.content_range.as_deref().unwrap_or("full"),
                                        size_bucket = get_object_stream_size_bucket(self.expected),
                                        expected = self.expected,
                                        emitted = self.emitted,
                                        elapsed_ms = elapsed.as_millis(),
                                        state = "first_byte_slow",
                                        "GetObject streaming body first byte was slow"
                                    );
                                }
                            }
                            return Poll::Ready(Ok(Some(chunk)));
                        }
                        Poll::Ready(None) => {
                            self.chunk_rx = None;
                            self.lease_control = None;
                        }
                        Poll::Pending => {
                            if let Some(ctrl) = self.lease_control.as_ref()
                                && let Err(err) = ctrl.register_chunk_pending(cx.waker(), max_len)
                            {
                                self.chunk_rx = None;
                                self.lease_control = None;
                                self.timer = None;
                                self.finish_err();
                                return Poll::Ready(Err(err));
                            }
                            return match self.poll_stall_timeout(cx) {
                                Poll::Pending => Poll::Pending,
                                Poll::Ready(Ok(())) => Poll::Pending,
                                Poll::Ready(Err(err)) => {
                                    self.chunk_rx = None;
                                    self.lease_control = None;
                                    Poll::Ready(Err(err))
                                }
                            };
                        }
                    }
                } else {
                    match rx.poll_next_chunk(cx, 1) {
                        Poll::Ready(None) => {
                            self.chunk_rx = None;
                            self.lease_control = None;
                        }
                        Poll::Ready(Some(_)) => {
                            self.chunk_rx = None;
                            self.lease_control = None;
                            self.timer = None;
                            self.finish_err();
                            return Poll::Ready(Err(std::io::Error::new(
                                std::io::ErrorKind::InvalidData,
                                "GetObject chunk sink produced bytes past committed length",
                            )));
                        }
                        Poll::Pending => {
                            return match self.poll_stall_timeout(cx) {
                                Poll::Pending => Poll::Pending,
                                Poll::Ready(Ok(())) => Poll::Pending,
                                Poll::Ready(Err(err)) => {
                                    self.chunk_rx = None;
                                    self.lease_control = None;
                                    Poll::Ready(Err(err))
                                }
                            };
                        }
                    }
                }
            }

            if max_len == 0 {
                let mut probe = [0u8; 1];
                let mut rb = ReadBuf::new(&mut probe);
                return match Pin::new(&mut *self).poll_read(cx, &mut rb) {
                    Poll::Ready(Ok(())) if rb.filled().is_empty() => Poll::Ready(Ok(None)),
                    Poll::Ready(Ok(())) => {
                        self.finish_err();
                        Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "GetObject reader produced bytes past committed length",
                        )))
                    }
                    Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
                    Poll::Pending => Poll::Pending,
                };
            }

            let cap = max_len.min(64 * 1024);
            let mut scratch = BytesMut::with_capacity(cap);
            let mut limited = bytes::BufMut::limit(&mut scratch, cap);
            return match poll_read_buf(Pin::new(&mut *self), cx, &mut limited) {
                Poll::Ready(Ok(0)) => Poll::Ready(Ok(None)),
                Poll::Ready(Ok(_)) => Poll::Ready(Ok(Some(scratch.freeze()))),
                Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
                Poll::Pending => Poll::Pending,
            };
        }
    }
}

struct GetObjectChunkReaderStream<R> {
    reader: Option<GetObjectStreamingReader<R>>,
    primed_chunk: Option<Bytes>,
    held_last: Option<Bytes>,
    strategy: &'static str,
    buffer_source: &'static str,
    remaining: usize,
    emitted: usize,
    expected: usize,
    diagnostics: GetObjectReaderStreamDiagnostics,
}

impl<R> GetObjectChunkReaderStream<R> {
    fn unwind_unconsumed_primed(&mut self) {
        if let Some(primed) = self.primed_chunk.take()
            && let Some(reader) = self.reader.as_mut()
        {
            reader.emitted = reader.emitted.saturating_sub(primed.len());
        }
        if let Some(held) = self.held_last.take()
            && let Some(reader) = self.reader.as_mut()
        {
            reader.emitted = reader.emitted.saturating_sub(held.len());
        }
    }

    fn forward_chunk(&mut self, chunk: Bytes) -> Option<Bytes> {
        let len = chunk.len().min(self.remaining);
        if len == 0 {
            return None;
        }
        let visible = if len == self.remaining {
            // Keep HTTP/1 from ending the body before the producer's terminal
            // status is polled; only the final byte remains outstanding.
            self.held_last = Some(chunk.slice(len - 1..len));
            len - 1
        } else {
            len
        };
        self.remaining -= visible;
        self.emitted += visible;
        (visible > 0).then(|| chunk.slice(..visible))
    }
}

impl<R: AsyncRead + Unpin> GetObjectChunkReaderStream<R> {
    fn poll_terminal(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, S3StdError>>> {
        let Some(reader) = self.reader.as_mut() else {
            return Poll::Ready(None);
        };
        let attribution_start = is_get_output_handoff_attribution_enabled().then(std::time::Instant::now);
        match reader.poll_read_chunk(cx, 0) {
            Poll::Ready(Ok(_)) => {
                self.reader = None;
                if let Some(held) = self.held_last.take() {
                    let remaining_before = self.remaining;
                    self.remaining -= held.len();
                    self.emitted += held.len();
                    if let Some(start) = attribution_start {
                        rustfs_io_metrics::record_get_object_reader_stream_poll(
                            self.strategy,
                            self.buffer_source,
                            GET_READER_STREAM_POLL_READY_DATA,
                            remaining_before,
                            held.len(),
                            start.elapsed().as_secs_f64(),
                        );
                    }
                    Poll::Ready(Some(Ok(held)))
                } else {
                    Poll::Ready(None)
                }
            }
            Poll::Ready(Err(err)) => {
                self.reader = None;
                self.held_last = None;
                let error_class = classify_get_object_stream_read_error(&err);
                record_get_object_reader_stream_failure(
                    get_object_stream_failure_reason(error_class),
                    error_class,
                    self.strategy,
                    self.buffer_source,
                    self.expected,
                    self.emitted,
                    self.remaining,
                );
                Poll::Ready(Some(Err(Box::new(err) as S3StdError)))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<R> Drop for GetObjectChunkReaderStream<R> {
    fn drop(&mut self) {
        self.unwind_unconsumed_primed();
    }
}

impl<R: AsyncRead + Unpin> futures::Stream for GetObjectChunkReaderStream<R> {
    type Item = Result<Bytes, S3StdError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        let remaining_before = this.remaining;
        let attribution_enabled = is_get_output_handoff_attribution_enabled();
        let poll_start = attribution_enabled.then(std::time::Instant::now);

        if let Some(chunk) = this.primed_chunk.take()
            && let Some(chunk) = this.forward_chunk(chunk)
        {
            if attribution_enabled {
                rustfs_io_metrics::record_get_object_reader_stream_poll(
                    this.strategy,
                    this.buffer_source,
                    GET_READER_STREAM_POLL_READY_DATA,
                    remaining_before,
                    chunk.len(),
                    poll_start.map_or(0.0, |start| start.elapsed().as_secs_f64()),
                );
            }
            return Poll::Ready(Some(Ok(chunk)));
        }

        if this.reader.is_some() && (this.remaining == 0 || (this.remaining == 1 && this.held_last.is_some())) {
            return this.poll_terminal(cx);
        }

        let Some(reader) = this.reader.as_mut() else {
            return Poll::Ready(None);
        };
        let result: Poll<Option<Self::Item>> = match reader.poll_read_chunk(cx, this.remaining) {
            Poll::Ready(Ok(Some(bytes))) if !bytes.is_empty() => {
                if let Some(bytes) = this.forward_chunk(bytes) {
                    Poll::Ready(Some(Ok(bytes)))
                } else {
                    return this.poll_terminal(cx);
                }
            }
            Poll::Ready(Ok(_)) => {
                this.reader = None;
                let remaining = i64::try_from(this.remaining).unwrap_or(i64::MAX);
                let err = std::io::Error::new(std::io::ErrorKind::UnexpectedEof, rustfs_rio::IncompleteBody { remaining });
                record_get_object_reader_stream_failure(
                    GET_STREAMING_BODY_FAILURE_REASON_SHORT_EOF,
                    "short_eof",
                    this.strategy,
                    this.buffer_source,
                    this.expected,
                    this.emitted,
                    this.remaining,
                );
                error!(
                    event = EVENT_GET_OBJECT_STREAM_BODY,
                    component = LOG_COMPONENT_APP,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    bucket = %this.diagnostics.bucket,
                    object = %this.diagnostics.object,
                    request_id = %this.diagnostics.request_id,
                    size_bucket = get_object_stream_size_bucket(this.expected),
                    expected = this.expected,
                    emitted = this.emitted,
                    remaining = this.remaining,
                    strategy = this.strategy,
                    buffer_source = this.buffer_source,
                    state = "reader_stream_short_eof",
                    error = %err,
                    "GetObject reader stream ended before the committed content length"
                );
                Poll::Ready(Some(Err(Box::new(err) as S3StdError)))
            }
            Poll::Ready(Err(err)) => {
                this.reader = None;
                let error_class = classify_get_object_stream_read_error(&err);
                record_get_object_reader_stream_failure(
                    get_object_stream_failure_reason(error_class),
                    error_class,
                    this.strategy,
                    this.buffer_source,
                    this.expected,
                    this.emitted,
                    this.remaining,
                );
                Poll::Ready(Some(Err(Box::new(err) as S3StdError)))
            }
            Poll::Pending => Poll::Pending,
        };

        if attribution_enabled {
            let emitted_bytes = match &result {
                Poll::Ready(Some(Ok(bytes))) => bytes.len(),
                _ => 0,
            };
            let outcome = match &result {
                Poll::Ready(Some(Ok(bytes))) if !bytes.is_empty() => GET_READER_STREAM_POLL_READY_DATA,
                Poll::Ready(Some(Ok(_))) | Poll::Ready(None) => GET_READER_STREAM_POLL_READY_EMPTY,
                Poll::Ready(Some(Err(_))) => GET_READER_STREAM_POLL_READY_ERROR,
                Poll::Pending => GET_READER_STREAM_POLL_PENDING,
            };
            rustfs_io_metrics::record_get_object_reader_stream_poll(
                this.strategy,
                this.buffer_source,
                outcome,
                remaining_before,
                emitted_bytes,
                poll_start.map_or(0.0, |start| start.elapsed().as_secs_f64()),
            );
        }

        result
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        if self.remaining == 0 && self.reader.is_none() {
            (0, Some(0))
        } else {
            (1, None)
        }
    }
}

impl<R: AsyncRead + Unpin> AsyncRead for GetObjectStreamingReader<R> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let filled_before = buf.filled().len();

        loop {
            // An armed resume owns the reader until it swaps in a reopened
            // stream or exhausts its budget; the failed inner stream is never
            // polled again.
            if self.resume_in_flight() {
                match self.poll_resume(cx) {
                    GetObjectResumePoll::Resumed { attempts } => {
                        debug!(
                            event = EVENT_GET_OBJECT_STREAM_BODY,
                            component = LOG_COMPONENT_APP,
                            subsystem = LOG_SUBSYSTEM_OBJECT,
                            bucket = %self.bucket,
                            object = %self.object,
                            request_id = %self.request_id,
                            range = %self.content_range.as_deref().unwrap_or("full"),
                            size_bucket = get_object_stream_size_bucket(self.expected),
                            expected = self.expected,
                            emitted = self.emitted,
                            resume_attempts = attempts,
                            state = "resumed",
                            "GetObject streaming body resumed from a reopened object read"
                        );
                        // The replacement stream starts a fresh stall window.
                        self.timer = None;
                        continue;
                    }
                    GetObjectResumePoll::Pending => return self.poll_stall_timeout(cx),
                    GetObjectResumePoll::Failed { error, attempts } => {
                        self.timer = None;
                        let failure_reason = Self::classify_read_error(&error);
                        self.finish_err();
                        error!(
                            event = EVENT_GET_OBJECT_STREAM_BODY,
                            component = LOG_COMPONENT_APP,
                            subsystem = LOG_SUBSYSTEM_OBJECT,
                            bucket = %self.bucket,
                            object = %self.object,
                            request_id = %self.request_id,
                            range = %self.content_range.as_deref().unwrap_or("full"),
                            size_bucket = get_object_stream_size_bucket(self.expected),
                            expected = self.expected,
                            emitted = self.emitted,
                            elapsed_ms = self.elapsed().as_millis(),
                            state = "read_failed",
                            failure_reason = failure_reason,
                            resume_attempts = attempts,
                            error = %error,
                            "GetObject streaming body read failed; mid-stream resume did not recover"
                        );
                        return Poll::Ready(Err(error));
                    }
                }
            }

            let Some(inner) = self.inner.as_mut() else {
                self.finish_err();
                return Poll::Ready(Err(std::io::Error::other(
                    "get object streaming reader lost its active read outside resume",
                )));
            };
            match Pin::new(inner).poll_read(cx, buf) {
                Poll::Ready(Ok(())) => {
                    self.timer = None;
                    let produced = buf.filled().len().saturating_sub(filled_before);
                    if produced > 0 {
                        self.emitted = self.emitted.saturating_add(produced);
                        if !self.first_byte_reported {
                            self.first_byte_reported = true;
                            let elapsed = self.elapsed();
                            rustfs_io_metrics::record_get_object_first_byte_latency(
                                GET_OBJECT_STAGE_PATH_S3_HANDLER,
                                elapsed.as_secs_f64(),
                            );
                            if elapsed >= GET_OBJECT_STREAM_WARN_THRESHOLD {
                                warn!(
                                        event = EVENT_GET_OBJECT_STREAM_BODY,
                                        component = LOG_COMPONENT_APP,
                                        subsystem = LOG_SUBSYSTEM_OBJECT,
                                        bucket = %self.bucket,
                                        object = %self.object,
                                        request_id = %self.request_id,
                                        range = %self.content_range.as_deref().unwrap_or("full"),
                                        size_bucket = get_object_stream_size_bucket(self.expected),
                                        expected = self.expected,
                                        emitted = self.emitted,
                                        elapsed_ms = elapsed.as_millis(),
                                        state = "first_byte_slow",
                                        "GetObject streaming body first byte was slow"
                                );
                            }
                        }
                        if self.emitted >= self.expected && !self.require_terminal_eof {
                            self.finish_ok();
                        }
                        return Poll::Ready(Ok(()));
                    }

                    if self.emitted < self.expected {
                        // The inner reader signalled a clean EOF before delivering the full
                        // Content-Length. Returning Ok here would hand the client a truncated body
                        // under a full Content-Length: the peer treats the short body as complete
                        // (e.g. `mc mirror` writes a short file and considers it done — the
                        // "incomplete data mirroring" in issue #2955). Surface an error instead so
                        // the transfer fails loudly and the client retries rather than persisting
                        // truncated data.
                        let error = std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            rustfs_rio::IncompleteBody {
                                remaining: self.expected.saturating_sub(self.emitted) as i64,
                            },
                        );
                        // A premature EOF is also how the legacy duplex read path
                        // surfaces the object data vanishing mid-stream (typed
                        // errors do not survive that pump), so arm the resume
                        // flow before failing loudly when one is attached.
                        if self.resume.is_some() {
                            self.begin_resume(error);
                            continue;
                        }
                        error!(
                            event = EVENT_GET_OBJECT_STREAM_BODY,
                            component = LOG_COMPONENT_APP,
                            subsystem = LOG_SUBSYSTEM_OBJECT,
                            bucket = %self.bucket,
                            object = %self.object,
                            request_id = %self.request_id,
                            range = %self.content_range.as_deref().unwrap_or("full"),
                            size_bucket = get_object_stream_size_bucket(self.expected),
                            expected = self.expected,
                            emitted = self.emitted,
                            elapsed_ms = self.elapsed().as_millis(),
                            state = "short_eof",
                            "GetObject streaming body ended before expected length"
                        );
                        self.finish_err();
                        return Poll::Ready(Err(error));
                    }

                    self.finish_ok();
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(Err(err)) => {
                    // Typed relocation errors and bounded short EOF errors both
                    // mean the committed body stopped before Content-Length was
                    // delivered. Reopen the same object/version at the emitted
                    // offset when resume is attached; if reopen cannot prove the
                    // same identity, it fails closed with this trigger error.
                    if self.emitted < self.expected
                        && (is_object_relocation_error(&err) || is_resumable_short_eof_error(&err))
                        && self.resume.is_some()
                    {
                        self.begin_resume(err);
                        continue;
                    }
                    let failure_reason = Self::classify_read_error(&err);
                    self.timer = None;
                    self.finish_err();
                    error!(
                        event = EVENT_GET_OBJECT_STREAM_BODY,
                        component = LOG_COMPONENT_APP,
                        subsystem = LOG_SUBSYSTEM_OBJECT,
                        bucket = %self.bucket,
                        object = %self.object,
                        request_id = %self.request_id,
                        range = %self.content_range.as_deref().unwrap_or("full"),
                        size_bucket = get_object_stream_size_bucket(self.expected),
                        expected = self.expected,
                        emitted = self.emitted,
                        elapsed_ms = self.elapsed().as_millis(),
                        state = "read_failed",
                        failure_reason = failure_reason,
                        error = %err,
                        "GetObject streaming body read failed"
                    );
                    return Poll::Ready(Err(err));
                }
                Poll::Pending => return self.poll_stall_timeout(cx),
            }
        }
    }
}

impl<R> Drop for GetObjectStreamingReader<R> {
    fn drop(&mut self) {
        if self.lifecycle.is_finished() {
            return;
        }

        if self.completed || (!self.require_terminal_eof && self.emitted >= self.expected) {
            self.finish_ok();
            return;
        }

        self.finish_err();
        warn!(
            event = EVENT_GET_OBJECT_STREAM_BODY,
            component = LOG_COMPONENT_APP,
            subsystem = LOG_SUBSYSTEM_OBJECT,
            bucket = %self.bucket,
            object = %self.object,
            request_id = %self.request_id,
            range = %self.content_range.as_deref().unwrap_or("full"),
            size_bucket = get_object_stream_size_bucket(self.expected),
            expected = self.expected,
            emitted = self.emitted,
            elapsed_ms = self.elapsed().as_millis(),
            state = "dropped_incomplete",
            "GetObject streaming body dropped before expected length"
        );
    }
}

/// Reopen budget for a single GetObject body. Three attempts against the
/// jittered 200ms/400ms RetryTimer schedule (~600ms worst case) bound the
/// metadata fan-out a storm of relocated downloads can multiply.
const GET_OBJECT_RESUME_MAX_ATTEMPTS: i64 = 3;

type GetObjectResumeFuture<R> = Pin<Box<dyn std::future::Future<Output = Result<R, GetObjectResumeFailure>> + Send>>;

type GetObjectReopen<R> = Box<dyn FnMut(usize) -> GetObjectResumeFuture<R> + Send + Sync>;

enum GetObjectResumePoll {
    Resumed { attempts: usize },
    Pending,
    Failed { error: std::io::Error, attempts: usize },
}

/// Why a single resume attempt did not produce a replacement stream.
#[derive(Debug)]
enum GetObjectResumeFailure {
    /// Reopen/admission failure that may clear on the next attempt.
    Retryable,
    /// The reopened object is not the version this response committed to (or
    /// admission is permanently unavailable): continuing would splice two
    /// versions into one 200 response, so fail with the original error.
    Fatal,
}

enum GetObjectResumeStage<R> {
    Idle,
    Backoff,
    // The store's boxed read futures are Send but not Sync, while the
    // streaming body requires the reader to be Sync, so the in-flight reopen
    // future is stored behind a mutex. It is only ever locked under `&mut
    // self` in `poll_resume`, so the lock never contends.
    Reopening(Mutex<GetObjectResumeFuture<R>>),
}

/// Mid-stream resume machinery for [`GetObjectStreamingReader`]: when the
/// pinned object data vanishes mid-body (rebalance/decommission copies the
/// version elsewhere, then deletes the source), reopen the object at the
/// emitted offset and continue instead of failing the download.
struct GetObjectResumeControl<R> {
    reopen: GetObjectReopen<R>,
    timer: RetryTimer,
    stage: GetObjectResumeStage<R>,
    original_error: Option<std::io::Error>,
    attempts: usize,
}

impl<R> GetObjectResumeControl<R> {
    fn new(reopen: GetObjectReopen<R>, timer: RetryTimer) -> Self {
        Self {
            reopen,
            timer,
            stage: GetObjectResumeStage::Idle,
            original_error: None,
            attempts: 0,
        }
    }

    fn begin(&mut self, error: std::io::Error) {
        self.original_error = Some(error);
        self.stage = GetObjectResumeStage::Backoff;
    }

    // The trigger error is always recorded by `begin`; the fallback is a
    // fail-closed internal error, never a fabricated success.
    fn take_trigger_error(&mut self) -> std::io::Error {
        self.original_error
            .take()
            .unwrap_or_else(|| std::io::Error::other("get object resume lost its trigger error"))
    }
}

/// Object-version identity captured when the response committed to a body. A
/// resumed read must serve exactly this version; `data_dir` is deliberately
/// excluded because rebalance regenerates it for the same version.
struct GetObjectResumeIdentity {
    version_id: Option<Uuid>,
    mod_time: Option<OffsetDateTime>,
    size: i64,
    etag: Option<String>,
    // The store rewrites a read's `object_info.size` to the per-read delivered
    // length for encrypted and compressed objects (readers.rs Encrypted /
    // Compressed transforms), so a reopened subrange reports `size - emitted`
    // while a plain read reports the range-invariant `oi.size`. The flag only
    // chooses the comparison arithmetic; a transform change that no longer
    // matches it fails the identity check, which is the closed direction.
    range_dependent_size: bool,
}

impl GetObjectResumeIdentity {
    fn matches_metadata(&self, info: &ObjectInfo) -> bool {
        self.version_id == info.version_id && self.mod_time == info.mod_time && self.etag == info.etag
    }

    fn matches(&self, info: &ObjectInfo, emitted: usize) -> bool {
        let expected_size = if self.range_dependent_size {
            self.size - emitted as i64
        } else {
            self.size
        };
        self.matches_metadata(info) && expected_size == info.size
    }
}

/// Reopen parameters for a mid-stream resume. Only the SSE-C headers the store
/// read path consumes are retained: the store-level `get_object_reader` spans
/// record their header argument at debug level, so retaining the full request
/// headers would re-log credentials on every attempt.
struct GetObjectResumeContext {
    store: Arc<ECStore>,
    bucket: String,
    key: String,
    opts: ObjectOptions,
    ssec_headers: HeaderMap,
    principal: Option<SseKmsPrincipal>,
    // Resolved plaintext offsets of the committed response body, captured
    // after `HTTPRangeSpec::get_offset_length`: suffix ranges and partNumber
    // GETs are already resolved to absolute offsets at that point, so the
    // resume offset is `range_start + emitted` regardless of request shape.
    range_start: i64,
    range_end: i64,
    identity: GetObjectResumeIdentity,
}

impl GetObjectResumeContext {
    #[allow(clippy::too_many_arguments)]
    fn new(
        store: Arc<ECStore>,
        bucket: &str,
        key: &str,
        mut opts: ObjectOptions,
        request_headers: &HeaderMap,
        info: &ObjectInfo,
        range_start: i64,
        range_end: i64,
    ) -> Self {
        if opts.version_id.is_none()
            && let Some(version_id) = info.version_id
        {
            opts.version_id = Some(version_id.to_string());
        }
        // The failed stream can outlive the placement cached by the original GET.
        opts.bypass_read_metadata_caches = true;
        // Store spans record their header argument at debug level. Retain only
        // the SSE-C inputs needed to reopen the reader and keep them redacted.
        let ssec_headers = project_ssec_transport_headers(request_headers);
        Self {
            store,
            bucket: bucket.to_string(),
            key: key.to_string(),
            opts,
            ssec_headers,
            principal: None,
            range_start,
            range_end,
            identity: GetObjectResumeIdentity {
                version_id: info.version_id,
                mod_time: info.mod_time,
                size: info.size,
                etag: info.etag.clone(),
                range_dependent_size: info.is_encrypted() || info.is_compressed(),
            },
        }
    }

    fn with_principal(mut self, principal: Option<SseKmsPrincipal>) -> Self {
        self.principal = principal;
        self
    }

    fn resume_range(range_start: i64, range_end: i64, emitted: usize) -> Option<HTTPRangeSpec> {
        let start = range_start + emitted as i64;
        if start == 0 && range_end < 0 {
            // Nothing was emitted from a full-object read: reopen without a
            // range so the replacement stream keeps the codec fast path
            // instead of the duplex fallback a synthesized range forces.
            return None;
        }
        Some(HTTPRangeSpec {
            is_suffix_length: false,
            start,
            end: range_end,
        })
    }

    fn reopen(&self, emitted: usize) -> BoxFuture<'_, Result<DynReader, GetObjectResumeFailure>> {
        async move {
            #[cfg(test)]
            GET_OBJECT_RESUME_ATTEMPTS_FOR_TEST.fetch_add(1, Ordering::Relaxed);

            // A resumed read must hold disk-read admission just like the initial
            // read; otherwise recovery reads bypass the concurrency caps exactly
            // while rebalance is stressing the pool.
            let disk_permit =
                DefaultObjectUsecase::admit_get_object_disk_read(get_concurrency_manager(), &self.bucket, &self.key)
                    .await
                    .map_err(|err| {
                        if err.code() == &S3ErrorCode::SlowDown {
                            GetObjectResumeFailure::Retryable
                        } else {
                            GetObjectResumeFailure::Fatal
                        }
                    })?;
            let range = Self::resume_range(self.range_start, self.range_end, emitted);
            let prepared = self
                .store
                .prepare_get_object_reader(&self.bucket, &self.key, range, self.ssec_headers.clone(), &self.opts)
                .await
                .map_err(|err| {
                    debug!(
                        bucket = %self.bucket,
                        object = %self.key,
                        error = %err,
                        "GetObject mid-stream resume reopen failed"
                    );
                    GetObjectResumeFailure::Retryable
                })?;
            if !self.identity.matches_metadata(prepared.object_info()) {
                warn!(
                    bucket = %self.bucket,
                    object = %self.key,
                    "GetObject mid-stream resume resolved a different object version; refusing to splice content"
                );
                return Err(GetObjectResumeFailure::Fatal);
            }
            if authorize_sse_kms_object_read(self.principal.as_ref(), &prepared.object_info().user_defined)
                .await
                .is_err()
            {
                return Err(GetObjectResumeFailure::Fatal);
            }
            let prepared = crate::storage::sse::bind_bucket_key_reader(prepared, self.principal.as_ref());
            let reader = prepared.into_reader().await.map_err(|err| {
                debug!(
                    bucket = %self.bucket,
                    object = %self.key,
                    error = %err,
                    "GetObject mid-stream resume reopen failed"
                );
                GetObjectResumeFailure::Retryable
            })?;
            if !self.identity.matches(&reader.object_info, emitted) {
                warn!(
                    bucket = %self.bucket,
                    object = %self.key,
                    "GetObject mid-stream resume resolved a different object version; refusing to splice content"
                );
                return Err(GetObjectResumeFailure::Fatal);
            }
            let stream = wrap_reader(reader.stream);
            Ok(match disk_permit {
                Some(disk_permit) => wrap_reader(DiskReadPermitReader::new(stream, disk_permit)),
                None => stream,
            })
        }
        .boxed()
    }
}

#[cfg(test)]
static GET_OBJECT_RESUME_ATTEMPTS_FOR_TEST: AtomicUsize = AtomicUsize::new(0);

fn get_object_resume_control(ctx: GetObjectResumeContext) -> GetObjectResumeControl<DynReader> {
    use rand::RngExt as _;
    let ctx = Arc::new(ctx);
    let reopen: GetObjectReopen<DynReader> = Box::new(move |emitted| {
        let ctx = Arc::clone(&ctx);
        Box::pin(async move { ctx.reopen(emitted).await })
    });
    GetObjectResumeControl::new(
        reopen,
        RetryTimer::new(
            GET_OBJECT_RESUME_MAX_ATTEMPTS,
            DEFAULT_RETRY_UNIT,
            DEFAULT_RETRY_CAP,
            MAX_JITTER,
            rand::rng().random_range(10..=50),
        ),
    )
}

/// Mid-stream errors that mean the current read lost access to its source
/// shards, whether through relocation or unavailable peers. Only typed
/// `StorageError`s qualify; generic I/O errors and string-matched "not enough
/// disks" failures keep the existing fail-loud behavior.
fn is_object_relocation_error(err: &std::io::Error) -> bool {
    let Some(inner) = err.get_ref() else { return false };
    match inner.downcast_ref::<StorageError>() {
        Some(
            StorageError::FileNotFound
            | StorageError::ObjectNotFound(..)
            | StorageError::InsufficientReadQuorum(..)
            | StorageError::ErasureReadQuorum,
        ) => true,
        Some(StorageError::Io(source)) => source.kind() == std::io::ErrorKind::NotFound,
        _ => false,
    }
}

fn is_resumable_short_eof_error(err: &std::io::Error) -> bool {
    err.kind() == std::io::ErrorKind::UnexpectedEof
        || err
            .get_ref()
            .is_some_and(|source| source.downcast_ref::<rustfs_rio::IncompleteBody>().is_some())
}

pub(crate) fn object_seek_support_threshold() -> usize {
    static OBJECT_SEEK_SUPPORT_THRESHOLD: OnceLock<usize> = OnceLock::new();
    *OBJECT_SEEK_SUPPORT_THRESHOLD.get_or_init(|| {
        rustfs_utils::get_env_usize(
            rustfs_config::ENV_OBJECT_SEEK_SUPPORT_THRESHOLD,
            rustfs_config::DEFAULT_OBJECT_SEEK_SUPPORT_THRESHOLD,
        )
    })
}

fn object_seek_support_concurrency_thresholds() -> (usize, usize) {
    static OBJECT_SEEK_SUPPORT_CONCURRENCY_THRESHOLDS: OnceLock<(usize, usize)> = OnceLock::new();
    *OBJECT_SEEK_SUPPORT_CONCURRENCY_THRESHOLDS.get_or_init(|| {
        let medium = rustfs_utils::get_env_usize(
            rustfs_config::ENV_OBJECT_MEDIUM_CONCURRENCY_THRESHOLD,
            rustfs_config::DEFAULT_OBJECT_MEDIUM_CONCURRENCY_THRESHOLD,
        )
        .max(1);
        let high = rustfs_utils::get_env_usize(
            rustfs_config::ENV_OBJECT_HIGH_CONCURRENCY_THRESHOLD,
            rustfs_config::DEFAULT_OBJECT_HIGH_CONCURRENCY_THRESHOLD,
        )
        .max(medium + 1);
        (medium, high)
    })
}

fn concurrency_aware_seek_support_threshold(configured_threshold: i64, concurrent_requests: usize) -> i64 {
    let (medium_threshold, high_threshold) = object_seek_support_concurrency_thresholds();
    let effective_threshold = configured_threshold.min(MAX_GET_OBJECT_MEMORY_BUFFER_BYTES);

    if concurrent_requests >= high_threshold.saturating_mul(2) {
        return effective_threshold.min(VERY_HIGH_CONCURRENCY_GET_OBJECT_MEMORY_BUFFER_BYTES);
    }
    if concurrent_requests >= high_threshold {
        return effective_threshold.min(HIGH_CONCURRENCY_GET_OBJECT_MEMORY_BUFFER_BYTES);
    }
    if concurrent_requests >= medium_threshold {
        return effective_threshold.min(MEDIUM_CONCURRENCY_GET_OBJECT_MEMORY_BUFFER_BYTES);
    }

    effective_threshold
}

fn should_buffer_get_object_in_memory(
    info: &ObjectInfo,
    response_content_length: i64,
    part_number: Option<usize>,
    has_range: bool,
    concurrent_requests: usize,
) -> bool {
    let configured_threshold = object_seek_support_threshold() as i64;
    should_buffer_get_object_in_memory_with_threshold(
        info,
        response_content_length,
        part_number,
        has_range,
        configured_threshold,
        concurrent_requests,
        is_get_seek_buffer_enabled(),
    )
}

fn should_materialize_get_object_body_for_cache(
    info: &ObjectInfo,
    response_content_length: i64,
    part_number: Option<usize>,
    has_range: bool,
    concurrent_requests: usize,
) -> bool {
    let configured_threshold = object_seek_support_threshold() as i64;
    should_buffer_get_object_in_memory_with_threshold(
        info,
        response_content_length,
        part_number,
        has_range,
        configured_threshold,
        concurrent_requests,
        true,
    )
}

fn should_buffer_get_object_in_memory_with_threshold(
    _info: &ObjectInfo,
    response_content_length: i64,
    part_number: Option<usize>,
    has_range: bool,
    configured_threshold: i64,
    concurrent_requests: usize,
    seek_buffer_enabled: bool,
) -> bool {
    if !seek_buffer_enabled || part_number.is_some() || has_range || response_content_length <= 0 || configured_threshold <= 0 {
        return false;
    }
    if usize::try_from(response_content_length).is_err() {
        return false;
    }

    let effective_threshold = concurrency_aware_seek_support_threshold(configured_threshold, concurrent_requests);
    if configured_threshold > MAX_GET_OBJECT_MEMORY_BUFFER_BYTES
        && GET_OBJECT_BUFFER_THRESHOLD_WARNED
            .compare_exchange(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        warn!(
            configured_threshold_bytes = configured_threshold,
            hard_limit_bytes = MAX_GET_OBJECT_MEMORY_BUFFER_BYTES,
            "RUSTFS_OBJECT_SEEK_SUPPORT_THRESHOLD exceeds safety cap; using capped in-memory buffer threshold"
        );
    }

    response_content_length <= effective_threshold
}

pub(super) struct ManagedReadInput<'a> {
    pub context: &'a super::managed::ManagedObjectContext,
    pub key: &'a str,
    pub opts: &'a ObjectOptions,
    pub range: Option<HTTPRangeSpec>,
    pub expected: &'a ObjectInfo,
    pub max_bytes: usize,
    pub principal: &'a SseKmsPrincipal,
    pub request_id: &'a str,
}

impl DefaultObjectUsecase {
    /// Bounded managed reads use local storage, the ordinary read admission, and SSE checks.
    /// There is no missing-object fallback to an external source.
    pub(super) fn managed_read_bytes_core<'a>(
        &'a self,
        input: ManagedReadInput<'a>,
    ) -> BoxFuture<'a, Result<(ObjectInfo, Bytes), super::managed::ManagedObjectError>> {
        async move {
            use super::managed::ManagedObjectError;
            use tokio::io::AsyncReadExt as _;
            let ManagedReadInput {
                context,
                key,
                opts,
                range,
                expected,
                max_bytes,
                principal,
                request_id,
            } = input;
            let bucket = context.access.bucket().storage_bucket_id().as_str();
            let mut opts = opts.clone();
            if principal.is_managed_maintenance() {
                opts.read_encryption_resolver =
                    Some(crate::app::storage_api::object_usecase::sse::managed_read_encryption_resolver(
                        bucket.to_owned(),
                        key.to_owned(),
                        principal.clone(),
                    ));
            }
            let bootstrap = self.init_get_object_bootstrap(bucket, key, request_id.to_owned())?;
            let manager = get_concurrency_manager();
            let _admission = Self::acquire_get_object_io_planning(
                manager,
                Some(GetObjectRequestTimeout {
                    wrapper: &bootstrap.wrapper,
                    policy: &bootstrap.timeout_config,
                }),
                bucket,
                key,
            )
            .await?;
            let store = self
                .object_store()
                .ok_or_else(|| ApiError::invalid_request("object store is not initialized"))?;
            let read = async {
                let reader = store
                    .get_object_reader(bucket, key, range.clone(), HeaderMap::new(), &opts)
                    .await
                    .map_err(ApiError::from)?;
                let revision = expected
                    .logical_body_revision()
                    .ok_or(ManagedObjectError::MissingBodyRevision)?;
                context
                    .validate_object(&reader.object_info, key, Some(revision), principal)
                    .await?;
                let full_size = reader.object_info.get_actual_size().map_err(ApiError::from)?;
                let selected_size = match range.as_ref() {
                    Some(range) => range.get_offset_length(full_size).map_err(ApiError::from)?.1,
                    None => full_size,
                };
                let selected_size = usize::try_from(selected_size).map_err(|_| ManagedObjectError::SizeLimitExceeded)?;
                if selected_size > max_bytes {
                    return Err(ManagedObjectError::SizeLimitExceeded);
                }
                let bytes = if let Some(bytes) = reader.buffered_body {
                    bytes
                } else {
                    let limit = u64::try_from(selected_size)
                        .map_err(|_| ManagedObjectError::SizeLimitExceeded)?
                        .checked_add(1)
                        .ok_or(ManagedObjectError::SizeLimitExceeded)?;
                    let mut bytes = Vec::with_capacity(selected_size);
                    let mut stream = reader.stream.take(limit);
                    tokio::time::timeout(get_object_disk_read_timeout(), stream.read_to_end(&mut bytes))
                        .await
                        .map_err(|_| ApiError::from(io::Error::new(io::ErrorKind::TimedOut, "managed object read timed out")))?
                        .map_err(ApiError::from)?;
                    Bytes::from(bytes)
                };
                if bytes.len() != selected_size {
                    return Err(ApiError::from(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "managed object length differs from metadata",
                    ))
                    .into());
                }
                Ok((reader.object_info, bytes))
            };
            tokio::time::timeout(bootstrap.timeout_config.get_object_timeout, read)
                .await
                .map_err(|_| ApiError::from(io::Error::new(io::ErrorKind::TimedOut, "managed object read budget expired")))?
        }
        .boxed()
    }

    fn with_get_object_conditions<F: std::future::Future>(
        envelope: &RequestEnvelope,
        input: &GetObjectFields,
        part_number: Option<usize>,
        read: F,
    ) -> impl std::future::Future<Output = F::Output> {
        // The concrete reader future is large; keep it out of the request's stack frame.
        let read = Box::pin(read);
        let condition = if has_read_preconditions(envelope.headers()) {
            let mut headers = HeaderMap::with_capacity(4);
            for name in [
                http::header::IF_MATCH,
                http::header::IF_UNMODIFIED_SINCE,
                http::header::IF_NONE_MATCH,
                http::header::IF_MODIFIED_SINCE,
            ] {
                if let Some(value) = envelope.headers().get(&name) {
                    headers.insert(name, value.clone());
                }
            }
            Some(Arc::new(ConditionalRead {
                bucket: input.bucket.clone(),
                object: rustfs_utils::path::encode_dir_object_ref(&input.key).into_owned(),
                headers,
                part_number,
            }))
        } else {
            None
        };
        async move {
            if let Some(condition) = condition {
                with_get_object_read_condition(condition, read).await
            } else {
                read.await
            }
        }
    }
    fn build_memory_bytes_blob(
        bytes: Bytes,
        response_content_length: i64,
        source: &'static str,
        lifecycle: GetObjectBodyLifecycle,
    ) -> GetObjectBody {
        let get_stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        let memory_blob_start = get_stage_metrics_enabled.then(std::time::Instant::now);
        let handoff_start = get_stage_metrics_enabled.then(std::time::Instant::now);
        let bytes_len = bytes.len();
        let guard = rustfs_io_metrics::track_get_object_buffered_bytes(bytes_len);
        let remaining = usize::try_from(response_content_length.max(0)).unwrap_or(usize::MAX);
        let blob = if is_get_small_body_once_enabled() && bytes_len == remaining {
            let owner = MemoryOnceBodyOwner::new(bytes, guard, lifecycle);
            GetObjectBody::Bytes(Bytes::from_owner(owner))
        } else {
            GetObjectBody::Stream(Box::pin(MemoryTrackedBytesStream::new(bytes, remaining, source, guard, lifecycle)))
        };
        if let Some(handoff_start) = handoff_start {
            rustfs_io_metrics::record_get_object_response_handoff(
                "single_chunk",
                source,
                bytes_len,
                response_content_length,
                handoff_start.elapsed().as_secs_f64(),
            );
        }
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_MEMORY_BLOB, memory_blob_start);
        blob
    }

    fn build_memory_blob(
        buf: Vec<u8>,
        response_content_length: i64,
        source: &'static str,
        lifecycle: GetObjectBodyLifecycle,
    ) -> GetObjectBody {
        Self::build_memory_bytes_blob(Bytes::from(buf), response_content_length, source, lifecycle)
    }

    fn select_stream_buffer_strategy(
        response_content_length: i64,
        optimal_buffer_size: usize,
        enable_readahead: bool,
        has_range: bool,
    ) -> (usize, GetObjectStreamStrategy) {
        if enable_readahead && !has_range && response_content_length >= LARGE_SEQUENTIAL_GET_THRESHOLD_BYTES {
            let expanded_buffer_size = optimal_buffer_size
                .saturating_mul(LARGE_SEQUENTIAL_GET_READAHEAD_MULTIPLIER)
                .min(LARGE_SEQUENTIAL_GET_STREAM_BUFFER_CAP_BYTES)
                .max(optimal_buffer_size);
            return (expanded_buffer_size, GetObjectStreamStrategy::LargeSequentialReadahead);
        }

        (optimal_buffer_size, GetObjectStreamStrategy::Standard)
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_reader_blob<R>(
        reader: R,
        response_content_length: i64,
        request_id: &str,
        content_range: Option<&str>,
        stream_buffer_size: usize,
        stream_strategy: GetObjectStreamStrategy,
        bucket: &str,
        key: &str,
        lifecycle: GetObjectBodyLifecycle,
        resume: Option<GetObjectResumeControl<R>>,
    ) -> S3Result<GetObjectBody>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
    {
        use tokio::io::AsyncReadExt as _;

        let streaming_blob_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let expected = usize::try_from(response_content_length.max(0)).unwrap_or(usize::MAX);
        let tuned_stream_buffer_size =
            tune_reader_stream_buffer_size(stream_buffer_size, response_content_length, stream_strategy);
        let (stream_buffer_size, buffer_source) =
            resolve_reader_stream_buffer_size(tuned_stream_buffer_size, get_reader_stream_buffer_size_override());
        let get_stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        if get_stage_metrics_enabled {
            rustfs_io_metrics::record_get_object_stream_strategy(
                stream_strategy.as_str(),
                stream_buffer_size,
                response_content_length,
            );
        }
        let handoff_start = get_stage_metrics_enabled.then(std::time::Instant::now);
        if let Some((chunk_rx, lease_control)) = take_unconsumed_get_chunk_bridge() {
            let mut reader = GetObjectStreamingReader::new(
                reader,
                bucket,
                key,
                request_id,
                content_range.map(|content_range| content_range.to_string()),
                expected,
                get_object_disk_read_timeout(),
                lifecycle,
                resume,
            )
            .with_chunk_receiver(chunk_rx, lease_control);
            let primed_chunk = if expected == 0 {
                None
            } else {
                match std::future::poll_fn(|cx| reader.poll_read_chunk(cx, expected)).await {
                    Ok(Some(chunk)) => Some(chunk),
                    Ok(None) => {
                        return Err(map_get_object_reader_error(StorageError::from(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            rustfs_rio::IncompleteBody {
                                remaining: i64::try_from(expected).unwrap_or(i64::MAX),
                            },
                        )))
                        .into());
                    }
                    Err(error) => return Err(map_get_object_reader_error(StorageError::from(error)).into()),
                }
            };
            let stream = GetObjectChunkReaderStream {
                reader: Some(reader),
                primed_chunk,
                held_last: None,
                strategy: stream_strategy.as_str(),
                buffer_source,
                remaining: expected,
                emitted: 0,
                expected,
                diagnostics: GetObjectReaderStreamDiagnostics {
                    bucket: bucket.to_string(),
                    object: key.to_string(),
                    request_id: request_id.to_string(),
                },
            };
            let blob = GetObjectBody::Stream(Box::pin(stream));
            if let Some(handoff_start) = handoff_start {
                rustfs_io_metrics::record_get_object_response_handoff(
                    stream_strategy.as_str(),
                    buffer_source,
                    stream_buffer_size,
                    response_content_length,
                    handoff_start.elapsed().as_secs_f64(),
                );
            }
            record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_STREAMING_BLOB, streaming_blob_start);
            return Ok(blob);
        }
        let mut reader = GetObjectStreamingReader::new(
            reader,
            bucket,
            key,
            request_id,
            content_range.map(|content_range| content_range.to_string()),
            expected,
            get_object_disk_read_timeout(),
            lifecycle,
            resume,
        );
        let primed_byte = if expected == 0 {
            None
        } else {
            let mut prefix = [0_u8; 1];
            reader
                .read_exact(&mut prefix)
                .await
                .map_err(|error| map_get_object_reader_error(StorageError::from(error)))?;
            Some(prefix[0])
        };
        let mut stream =
            GetObjectReaderStream::new(reader, stream_buffer_size, expected, stream_strategy.as_str(), buffer_source)
                .with_diagnostics(bucket, key, request_id);
        // Keep the preflight byte in the stream until the transport asks for it.
        stream.primed_byte = primed_byte;
        let blob = GetObjectBody::Stream(Box::pin(stream));
        if let Some(handoff_start) = handoff_start {
            rustfs_io_metrics::record_get_object_response_handoff(
                stream_strategy.as_str(),
                buffer_source,
                stream_buffer_size,
                response_content_length,
                handoff_start.elapsed().as_secs_f64(),
            );
        }
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_STREAMING_BLOB, streaming_blob_start);
        Ok(blob)
    }

    fn init_get_object_bootstrap(&self, bucket: &str, key: &str, request_id: String) -> S3Result<GetObjectBootstrap> {
        #[cfg(test)]
        let timeout_config = self
            .get_object_timeout_policy
            .clone()
            .unwrap_or_else(GetObjectTimeoutPolicy::cached_from_env);
        #[cfg(not(test))]
        let timeout_config = GetObjectTimeoutPolicy::cached_from_env();
        let wrapper = RequestTimeoutWrapper::with_request_id(timeout_config.clone(), request_id);
        let request_start = std::time::Instant::now();
        let request_guard = ConcurrencyManager::track_request();
        let concurrent_requests = GetObjectGuard::concurrent_requests();

        let deadlock_detector = deadlock_detector::get_deadlock_detector();
        let deadlock_request_guard = DeadlockRequestGuard::register_if_enabled(deadlock_detector, wrapper.request_id(), || {
            format!("GetObject {bucket}/{key}")
        });

        Self::ensure_get_object_not_timed_out(&wrapper, &timeout_config, bucket, key, GetObjectTimeoutStage::BeforeProcessing)?;

        debug!(
            "GetObject request started with {} concurrent requests, timeout={:?}",
            concurrent_requests, timeout_config.get_object_timeout
        );

        Ok(GetObjectBootstrap {
            timeout_config,
            wrapper,
            request_start,
            request_guard,
            _deadlock_request_guard: deadlock_request_guard,
            concurrent_requests,
        })
    }

    fn validate_get_object_part_number(part_number: Option<usize>, info: &ObjectInfo) -> S3Result<()> {
        if let Some(part_number) = part_number
            && part_number > 1
            && !info.parts.iter().any(|part| part.number == part_number)
        {
            return Err(S3Error::with_default_message(S3ErrorCode::InvalidPart));
        }
        Ok(())
    }

    /// Whether the request's `If-Range` validator still describes `info`.
    ///
    /// The response ETag is resolved because it is the one the client saw for this object; the
    /// caller must have authorized the object's KMS key before this runs, because a sealed
    /// response ETag may open the stored data key.
    async fn if_range_permits(envelope: &RequestEnvelope, bucket: &str, key: &str, info: &ObjectInfo) -> bool {
        let Some(value) = envelope.headers().get(http::header::IF_RANGE) else {
            return true;
        };
        // A present but unreadable value is malformed, not absent: it cannot describe the
        // representation and therefore drops the range like any other invalid validator.
        let value = value.to_str().unwrap_or_default();
        let trimmed = value.trim();
        let etag = if trimmed.starts_with('"') || trimmed.starts_with("W/\"") {
            crate::storage::sse::read_response_etag(bucket, key, &info.user_defined, info.etag.as_deref())
                .await
                .or_else(|| info.etag.clone())
        } else {
            info.etag.clone()
        };
        if_range_matches(value, etag.as_deref(), info.mod_time)
    }

    async fn validate_get_object_before_body(
        envelope: &RequestEnvelope,
        input: &GetObjectFields,
        bucket: &str,
        key: &str,
        part_number: Option<usize>,
        info: &ObjectInfo,
    ) -> S3Result<()> {
        if let Some(error) = local_replication_delete_error(info, input.version_id.as_deref()) {
            return Err(error);
        }
        // An ETag condition is compared with the ETag the response carries,
        // the only one a client has seen for this object, and a 304 carries
        // that ETag whichever condition produced it. Resolving it can cost a
        // key unwrap, so an unconditional request skips it.
        let response_etag = if has_read_preconditions(envelope.headers()) {
            crate::storage::sse::read_response_etag(bucket, key, &info.user_defined, info.etag.as_deref()).await
        } else {
            None
        };
        let result = check_preconditions_with_etag(envelope.headers(), info, response_etag.as_deref().or(info.etag.as_deref()))
            .map_err(|mut error| {
                if error.message().is_none()
                    && let Some(message) = error.code().default_message()
                {
                    error.set_message(message);
                }
                error
            })
            .and_then(|()| Self::validate_get_object_part_number(part_number, info));
        if result.is_err() {
            let principal = SseKmsPrincipal::from_request(envelope);
            crate::storage::sse::validate_conditional_read(
                bucket,
                key,
                &info.user_defined,
                envelope.headers(),
                principal.as_ref(),
            )
            .await?;
        }
        result
    }

    /// The `x-amz-mp-parts-count` value for a response, if one is owed.
    ///
    /// s3 reports the part count only on a response to a request that named a
    /// part, and only for an object created by a multipart upload.
    fn get_object_parts_count(part_number: Option<usize>, info: &ObjectInfo) -> Option<i32> {
        if part_number.is_none() || !info.is_multipart() {
            return None;
        }
        i32::try_from(info.parts.len()).ok()
    }

    /// How long a GET waits for a disk read permit before degrading to a
    /// permit-less read. Cached: consulted per GET. Zero disables the bound.
    fn disk_permit_wait_timeout() -> Duration {
        static CACHED: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
        *CACHED.get_or_init(|| {
            Duration::from_secs(rustfs_utils::get_env_u64(
                rustfs_config::ENV_OBJECT_DISK_PERMIT_WAIT_TIMEOUT,
                rustfs_config::DEFAULT_OBJECT_DISK_PERMIT_WAIT_TIMEOUT,
            ))
        })
    }

    async fn acquire_get_object_io_planning(
        manager: &ConcurrencyManager,
        request_timeout: Option<GetObjectRequestTimeout<'_>>,
        bucket: &str,
        key: &str,
    ) -> S3Result<GetObjectIoPlanning> {
        let permit_wait_start = std::time::Instant::now();
        let disk_permit = Self::admit_get_object_disk_read(manager, bucket, key).await?;
        let permit_wait_duration = permit_wait_start.elapsed();

        if let Some(timeout) = request_timeout {
            Self::ensure_get_object_not_timed_out(
                timeout.wrapper,
                timeout.policy,
                bucket,
                key,
                GetObjectTimeoutStage::DiskPermitWait { permit_wait_duration },
            )?;
        }

        let queue_status = manager.io_queue_status();
        let queue_snapshot = GetObjectQueueSnapshot::from_available_permits(
            queue_status.total_permits,
            queue_status.total_permits.saturating_sub(queue_status.permits_in_use),
        );
        let queue_utilization = queue_snapshot.utilization_percent();

        if queue_snapshot.is_congested(80.0) {
            // Metrics count every congested request; only the WARN is rate
            // limited, because under saturation every GET crosses the
            // threshold and per-request WARNs flood the log.
            rustfs_io_metrics::record_io_queue_congestion();

            if let Some(suppressed_warns) = IO_QUEUE_CONGESTION_WARN_THROTTLE.claim() {
                warn!(
                    bucket = %bucket,
                    key = %key,
                    queue_utilization = format!("{:.1}%", queue_utilization),
                    permits_in_use = queue_status.permits_in_use,
                    total_permits = queue_status.total_permits,
                    suppressed_warns,
                    "I/O queue congestion detected"
                );
            }
        }

        if let Some(timeout) = request_timeout {
            Self::ensure_get_object_not_timed_out(
                timeout.wrapper,
                timeout.policy,
                bucket,
                key,
                GetObjectTimeoutStage::BeforeRead,
            )?;
        }

        Ok(GetObjectIoPlanning {
            disk_permit,
            permit_wait_duration,
            queue_status,
            queue_utilization,
        })
    }

    // Shared by the initial read path and the mid-stream resume reopen, which
    // must hold the same admission token before touching disks. The permit
    // wait inside is bounded by the primary-pool timeout.
    async fn admit_get_object_disk_read(
        manager: &ConcurrencyManager,
        bucket: &str,
        key: &str,
    ) -> S3Result<Option<GetObjectDiskPermit>> {
        let permit_wait_start = std::time::Instant::now();
        let permit_wait_timeout = Self::disk_permit_wait_timeout();
        // Active readers own admission until EOF, drop, or watchdog retirement.
        // Bound the wait on the primary pool and, on timeout, admit from a
        // bounded degraded overflow lane. Total
        // concurrent disk-active GETs are hard-capped at
        // `primary_cap + degraded_cap`; once that cap is reached we reject with
        // `SlowDown` instead of reading without any admission token. Never
        // proceed permit-less.
        let disk_permit = match manager
            .admit_disk_read(permit_wait_timeout)
            .await
            .map_err(|_| s3_error!(InternalError, "disk read semaphore closed"))?
        {
            DiskReadAdmission::Primary(permit) => Some(permit),
            // Throttling disabled by config (primary cap 0): proceed without an
            // admission token. Not a saturation bypass.
            DiskReadAdmission::Unbounded => None,
            DiskReadAdmission::Degraded(permit) => {
                metrics::counter!("rustfs.get_object.disk_permit.degraded.total").increment(1);
                warn!(
                    bucket = %bucket,
                    key = %key,
                    wait_ms = permit_wait_start.elapsed().as_millis() as u64,
                    "GetObject admitted into bounded degraded disk-read lane after primary pool saturation"
                );
                Some(permit)
            }
            DiskReadAdmission::Rejected => {
                metrics::counter!("rustfs.get_object.disk_permit.hard_reject.total").increment(1);
                warn!(
                    bucket = %bucket,
                    key = %key,
                    wait_ms = permit_wait_start.elapsed().as_millis() as u64,
                    "GetObject rejected: disk-read hard concurrency cap reached"
                );
                return Err(s3_error!(
                    SlowDown,
                    "disk read concurrency limit reached, please reduce your request rate"
                ));
            }
        };
        Ok(disk_permit.map(GetObjectDiskPermit::new))
    }

    fn acquire_cold_fill_io_planning<'a>(
        manager: &'static ConcurrencyManager,
        bucket: &'a str,
        key: &'a str,
    ) -> BoxFuture<'a, Result<GetObjectIoPlanning, ColdFillError>> {
        async move {
            match Self::acquire_get_object_io_planning(manager, None, bucket, key).await {
                Ok(io) => Ok(io),
                Err(err) if err.code() == &S3ErrorCode::SlowDown => Err(ColdFillError::Storage(StorageError::SlowDown)),
                Err(_) => Err(ColdFillError::DiskAdmissionClosed),
            }
        }
        .boxed()
    }

    fn get_object_io_planning_without_disk(manager: &ConcurrencyManager) -> GetObjectIoPlanning {
        let queue_status = manager.io_queue_status();
        let queue_snapshot = GetObjectQueueSnapshot::from_available_permits(
            queue_status.total_permits,
            queue_status.total_permits.saturating_sub(queue_status.permits_in_use),
        );
        GetObjectIoPlanning {
            disk_permit: None,
            permit_wait_duration: Duration::ZERO,
            queue_utilization: queue_snapshot.utilization_percent(),
            queue_status,
        }
    }

    /// Cheap request-shape validations, run before the bucket-existence store
    /// lookup so invalid requests keep their InvalidArgument precedence.
    fn validate_get_object_request(input: &GetObjectFields) -> S3Result<GetObjectValidatedRequest> {
        // Clone only the fields this path needs instead of the whole input.
        let bucket = input.bucket.clone();
        let key = input.key.clone();
        let version_id = input.version_id.clone();
        let part_number = input.part_number;
        let range = input.range;

        validate_object_key(&key, "GET")?;

        let part_number = parse_part_number_i32_to_usize(part_number, "GET")?;

        let rs = range.map(byte_range_to_http_range_spec).transpose()?;

        if rs.is_some() && part_number.is_some() {
            return Err(s3_error!(InvalidArgument, "range and part_number invalid"));
        }

        Ok(GetObjectValidatedRequest {
            bucket,
            key,
            version_id,
            part_number,
            rs,
        })
    }

    async fn prepare_get_object_request_context(
        validated: GetObjectValidatedRequest,
        headers: &HeaderMap,
    ) -> S3Result<GetObjectRequestContext> {
        let GetObjectValidatedRequest {
            bucket,
            key,
            version_id,
            part_number,
            rs,
        } = validated;

        let mut opts: ObjectOptions = get_opts(&bucket, &key, version_id, part_number, headers)
            .await
            .map_err(ApiError::from)?;
        if is_lockless_cache_bucket(&bucket) {
            // Content-addressed cache objects never change once written, so the
            // read needs neither the object read lock nor a fresh metadata quorum.
            opts.no_lock = true;
            opts.metadata_cache_safe = true;
        }

        Ok(GetObjectRequestContext {
            bucket,
            key,
            part_number,
            rs,
            opts,
        })
    }

    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
    fn ensure_rdma_token_fits_object(
        rdma_token: Option<&super::cuobject::RdmaToken>,
        rs: &Option<HTTPRangeSpec>,
        opts: &ObjectOptions,
        info: &ObjectInfo,
    ) -> S3Result<()> {
        if let Some(token) = rdma_token
            && let Some(expected) = get_object_body_cache_plaintext_len(rs, opts, info)
            && u64::try_from(expected).is_ok_and(|needed| needed > token.buffer_len)
        {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRange,
                format!(
                    "rdma token buffer ({} bytes) is smaller than the response ({expected} bytes)",
                    token.buffer_len
                ),
            ));
        }
        Ok(())
    }

    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
    async fn prepare_rdma_sink_for_object(
        bucket: &str,
        key: &str,
        rdma_token: Option<&super::cuobject::RdmaToken>,
        rs: &Option<HTTPRangeSpec>,
        opts: &ObjectOptions,
        info: &ObjectInfo,
    ) -> S3Result<(
        Option<crate::app::storage_api::object_usecase::StorageGetObjectSink>,
        Option<super::cuobject::StagingSinkHandle>,
    )> {
        let Some(token) = rdma_token else {
            return Ok((None, None));
        };
        Self::ensure_rdma_token_fits_object(Some(token), rs, opts, info)?;
        if info.is_compressed() || info.is_encrypted() {
            return Ok((None, None));
        }
        let handle = super::cuobject::StagingSinkHandle::new(bucket, key, token).await?;
        let sink = handle.sink().with_max_bytes(token.buffer_len);
        Ok((Some(sink), Some(handle)))
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_get_object_read_execution(
        &self,
        envelope: &RequestEnvelope,
        input: &GetObjectFields,
        manager: &'static ConcurrencyManager,
        store: Arc<ECStore>,
        wrapper: &RequestTimeoutWrapper,
        timeout_config: &GetObjectTimeoutPolicy,
        bucket: &str,
        key: &str,
        rs: Option<HTTPRangeSpec>,
        opts: &ObjectOptions,
        part_number: Option<usize>,
        object_traffic_health: Option<Arc<ObjectTrafficHealth>>,
    ) -> S3Result<GetObjectPreparedRead> {
        let read_start = std::time::Instant::now();
        let read_stage_start = rustfs_io_metrics::get_stage_metrics_enabled().then_some(read_start);
        let store_headers = project_ssec_transport_headers(envelope.headers());
        let read_principal = SseKmsPrincipal::from_request(envelope);
        let cache_adapter = self.object_data_cache();
        let conditional = has_read_preconditions(envelope.headers());
        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
        let rdma_token = super::cuobject::rdma_token_for_request(envelope.headers());
        if cache_adapter.is_disabled() {
            let io_planning = Self::acquire_get_object_io_planning(
                manager,
                Some(GetObjectRequestTimeout {
                    wrapper,
                    policy: timeout_config,
                }),
                bucket,
                key,
            )
            .await?;
            let mut prepared = track_object_read_setup(
                object_traffic_health.as_deref(),
                Self::with_get_object_conditions(
                    envelope,
                    input,
                    part_number,
                    store.prepare_get_object_reader(bucket, key, rs.clone(), HeaderMap::new(), opts),
                ),
            )
            .await
            .map_err(map_get_object_reader_error)?;
            // Authorize `kms:Decrypt` on the prepared metadata snapshot before
            // entering `into_reader()`, which unwraps the stored DEK inside
            // ecstore without a request principal (rustfs/backlog#2702).
            authorize_sse_kms_object_read(read_principal.as_ref(), &prepared.object_info().user_defined).await?;
            let mut rs = rs;
            if rs.is_some() && !Self::if_range_permits(envelope, bucket, key, prepared.object_info()).await {
                // A stale validator drops the range: serving bytes from the representation the
                // client did not hold is the spliced download If-Range exists to prevent.
                rs = None;
                prepared = track_object_read_setup(
                    object_traffic_health.as_deref(),
                    Self::with_get_object_conditions(
                        envelope,
                        input,
                        part_number,
                        store.prepare_get_object_reader(bucket, key, None, HeaderMap::new(), opts),
                    ),
                )
                .await
                .map_err(map_get_object_reader_error)?;
                authorize_sse_kms_object_read(read_principal.as_ref(), &prepared.object_info().user_defined).await?;
            }
            if conditional {
                Self::validate_get_object_before_body(envelope, input, bucket, key, part_number, prepared.object_info()).await?;
            }
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            let (sink, rdma_sink) =
                Self::prepare_rdma_sink_for_object(bucket, key, rdma_token.as_ref(), &rs, opts, prepared.object_info()).await?;
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            let rdma_active = sink.is_some();
            #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
            let rdma_active = false;
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            let prepared = prepared.with_sink(sink);
            let (prepared, http_chunk_sink) = prepare_http_chunk_sink_for_object(prepared, rdma_active, rs.is_some());
            let reader = track_object_read_setup(
                object_traffic_health.as_deref(),
                Self::with_get_object_conditions(
                    envelope,
                    input,
                    part_number,
                    crate::storage::sse::bind_bucket_key_reader(prepared, read_principal.as_ref())
                        .with_headers(store_headers)
                        .into_reader(),
                ),
            )
            .await
            .map_err(map_get_object_reader_error)?;
            let reader = finalize_http_chunk_sink_reader(reader, http_chunk_sink);
            let read_setup = Self::finish_get_object_read(
                envelope,
                input,
                manager,
                bucket,
                key,
                rs,
                part_number,
                read_start,
                reader,
                true,
                read_principal.as_ref(),
            )
            .await?;
            return Ok(GetObjectPreparedRead {
                io_planning,
                read_setup,
                #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
                rdma_sink,
            });
        }

        // Preserve the legacy metadata-fanout bound without making followers
        // hold a body-transfer permit while they wait on the cold-fill session.
        let mut metadata_admission = Some(
            Self::acquire_get_object_io_planning(
                manager,
                Some(GetObjectRequestTimeout {
                    wrapper,
                    policy: timeout_config,
                }),
                bucket,
                key,
            )
            .await?,
        );
        let mut initial_metadata = track_object_read_setup(
            object_traffic_health.as_deref(),
            store.prepare_get_object_reader(bucket, key, rs.clone(), HeaderMap::new(), opts),
        )
        .await
        .map_err(map_get_object_reader_error)?;
        // Authorize `kms:Decrypt` before conditional checks, cache hits, cold
        // fills, or `into_reader()` DEK unwrapping (rustfs/backlog#2702).
        authorize_sse_kms_object_read(read_principal.as_ref(), &initial_metadata.object_info().user_defined).await?;
        let mut rs = rs;
        if rs.is_some() && !Self::if_range_permits(envelope, bucket, key, initial_metadata.object_info()).await {
            // A stale validator drops the range: serving bytes from the representation the client
            // did not hold is the spliced download If-Range exists to prevent.
            rs = None;
            initial_metadata = track_object_read_setup(
                object_traffic_health.as_deref(),
                store.prepare_get_object_reader(bucket, key, None, HeaderMap::new(), opts),
            )
            .await
            .map_err(map_get_object_reader_error)?;
            authorize_sse_kms_object_read(read_principal.as_ref(), &initial_metadata.object_info().user_defined).await?;
        }
        let mut cache_fill_allowed = true;
        let mut legacy_hook_missed = false;
        if conditional {
            Self::validate_get_object_before_body(envelope, input, bucket, key, part_number, initial_metadata.object_info())
                .await?;
        }
        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
        Self::ensure_rdma_token_fits_object(rdma_token.as_ref(), &rs, opts, initial_metadata.object_info())?;
        let mut prepared = Some(initial_metadata);
        'snapshot: {
            let info = prepared
                .as_ref()
                .ok_or_else(|| s3_error!(InternalError, "prepared metadata snapshot is unavailable"))?
                .object_info();
            // Preconditions, cache planning, and the authoritative hook lookup all
            // run against one namespace-locked metadata snapshot. Cacheable misses
            // release both the lock and short admission before joining cold fill.
            let Some(response_content_length) = get_object_body_cache_plaintext_len(&rs, opts, info) else {
                break 'snapshot;
            };
            let cache_plan = build_get_object_body_cache_plan(
                &cache_adapter,
                GetObjectBodyCacheRequest {
                    bucket,
                    key,
                    info,
                    response_content_length,
                    has_range: rs.is_some(),
                    part_number,
                    encryption_applied: info.is_encrypted(),
                },
            );

            // The legacy hook is evaluated once, before cold-fill coordination.
            // In-session producer retries never re-enter this snapshot block.
            let legacy_probe = lookup_preplanned_get_object_body_cache_hook(
                Arc::clone(&cache_adapter),
                cache_plan.clone(),
                bucket,
                key,
                &rs,
                opts,
                info,
            )
            .await;
            if matches!(legacy_probe, GetObjectBodyCacheHookLookup::Ineligible) {
                break 'snapshot;
            }
            if let GetObjectBodyCacheHookLookup::Hit(body) = legacy_probe {
                drop(metadata_admission.take());
                let info = prepared
                    .take()
                    .ok_or_else(|| s3_error!(InternalError, "prepared cache-hit reader is unavailable"))?
                    .into_object_info();
                let reader = GetObjectReader::from_cache_body(info, body).map_err(ApiError::from)?;
                let read_setup = Self::finish_get_object_read(
                    envelope,
                    input,
                    manager,
                    bucket,
                    key,
                    rs,
                    part_number,
                    read_start,
                    reader,
                    true,
                    read_principal.as_ref(),
                )
                .await?;
                return Ok(GetObjectPreparedRead {
                    io_planning: Self::get_object_io_planning_without_disk(manager),
                    read_setup,
                    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
                    rdma_sink: None,
                });
            }
            if matches!(legacy_probe, GetObjectBodyCacheHookLookup::Miss) {
                legacy_hook_missed = true;
            }
            if !legacy_hook_missed
                && let GetObjectBodyCacheLookup::Hit(body) = lookup_get_object_body_cache_hit(&cache_adapter, &cache_plan).await
            {
                drop(metadata_admission.take());
                let info = prepared
                    .take()
                    .ok_or_else(|| s3_error!(InternalError, "prepared cache-hit reader is unavailable"))?
                    .into_object_info();
                let reader = GetObjectReader::from_cache_body(info, body).map_err(ApiError::from)?;
                let read_setup = Self::finish_get_object_read(
                    envelope,
                    input,
                    manager,
                    bucket,
                    key,
                    rs,
                    part_number,
                    read_start,
                    reader,
                    true,
                    read_principal.as_ref(),
                )
                .await?;
                return Ok(GetObjectPreparedRead {
                    io_planning: Self::get_object_io_planning_without_disk(manager),
                    read_setup,
                    #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
                    rdma_sink: None,
                });
            }

            if !cache_adapter.materialize_fill_enabled() {
                break 'snapshot;
            }
            let GetObjectBodyCachePlan::Cacheable(engine_plan) = &cache_plan else {
                break 'snapshot;
            };
            let Some(cache_key) = cache_plan.key().cloned() else {
                break 'snapshot;
            };
            let expected = usize::try_from(response_content_length)
                .map_err(|_| s3_error!(InternalError, "cold-fill body length is not representable"))?;
            let response_size = u64::try_from(response_content_length)
                .map_err(|_| s3_error!(InternalError, "cold-fill body length is negative"))?;
            let waiter_deadline = cold_fill_deadline(wrapper, timeout_config, response_size);
            let proposed_producer_deadline = cold_fill_producer_deadline(timeout_config, response_size);
            let coordinator = cache_adapter.cold_fill_coordinator();
            let info = prepared
                .take()
                .ok_or_else(|| s3_error!(InternalError, "prepared cold-fill reader is unavailable"))?
                .into_object_info();
            drop(metadata_admission.take());
            let outcome = coordinate_cold_fill(&coordinator, cache_key, waiter_deadline, Some(proposed_producer_deadline), {
                let adapter = &cache_adapter;
                let headers = &store_headers;
                let store = &store;
                let range = &rs;
                let object_traffic_health = &object_traffic_health;
                let producer_principal = read_principal.clone();
                move |producer| {
                    let adapter = Arc::clone(adapter);
                    let engine_plan = engine_plan.clone();
                    let h = headers.clone();
                    let store = Arc::clone(store);
                    let range = range.clone();
                    let bucket = bucket.to_owned();
                    let key = key.to_owned();
                    let mut opts = opts.clone();
                    // The cold-fill producer materializes the body it reads, so it
                    // must drain the pipeline itself: a caller sink (cuObject
                    // S3-over-RDMA) would swallow the bytes and leave the
                    // materialization short. The RDMA reply is then served from
                    // the materialized body like any cache hit.
                    opts.get_object_sink = None;
                    let object_traffic_health = object_traffic_health.as_ref().map(Arc::clone);
                    let producer_principal = producer_principal.clone();
                    async move {
                        let producer_deadline = producer.deadline();
                        let cancellation = producer.cancellation_token();
                        let second_chance = match await_cold_fill_startup(
                            lookup_cold_fill_second_chance(&adapter, &engine_plan),
                            &cancellation,
                            producer_deadline,
                        )
                        .await
                        {
                            Ok(body) => body,
                            Err(ColdFillStartupWaitError::Cancelled) => {
                                producer.finish(Err(StorageError::OperationCanceled));
                                return;
                            }
                            Err(ColdFillStartupWaitError::DeadlineExceeded) => {
                                producer.relinquish_or_finish(ColdFillError::Storage(StorageError::Timeout));
                                return;
                            }
                        };
                        if let Some(body) = second_chance {
                            producer.finish_shared(Ok(body));
                            return;
                        }

                        let acquire = Self::acquire_cold_fill_io_planning(manager, &bucket, &key);
                        let producer_io = match await_cold_fill_startup(acquire, &cancellation, producer_deadline).await {
                            Ok(result) => result,
                            Err(ColdFillStartupWaitError::Cancelled) => {
                                producer.finish(Err(StorageError::OperationCanceled));
                                return;
                            }
                            Err(ColdFillStartupWaitError::DeadlineExceeded) => {
                                producer.relinquish_or_finish(ColdFillError::Storage(StorageError::Timeout));
                                return;
                            }
                        };
                        let producer_io = match producer_io {
                            Ok(io) => io,
                            Err(err) => {
                                producer.finish_shared(Err(err));
                                return;
                            }
                        };

                        let prepare = track_object_read_setup(
                            object_traffic_health.as_deref(),
                            store.prepare_get_object_reader(&bucket, &key, range.clone(), HeaderMap::new(), &opts),
                        );
                        let prepared = match match await_cold_fill_startup(prepare, &cancellation, producer_deadline).await {
                            Ok(result) => result,
                            Err(ColdFillStartupWaitError::Cancelled) => {
                                producer.finish(Err(StorageError::OperationCanceled));
                                return;
                            }
                            Err(ColdFillStartupWaitError::DeadlineExceeded) => {
                                producer.relinquish_or_finish(ColdFillError::Storage(StorageError::Timeout));
                                return;
                            }
                        } {
                            Ok(prepared) => prepared,
                            Err(err) => {
                                producer.relinquish_or_finish(ColdFillError::Storage(err));
                                return;
                            }
                        };
                        let current_info = prepared.object_info();
                        let current_length = match current_info.get_actual_size() {
                            Ok(length) => length,
                            Err(err) => {
                                let _ = err;
                                producer.finish_shared(Err(ColdFillError::Storage(StorageError::FileCorrupt)));
                                return;
                            }
                        };
                        let current_plan = build_get_object_body_cache_plan_for_revalidation(
                            &adapter,
                            GetObjectBodyCacheRequest {
                                bucket: &bucket,
                                key: &key,
                                info: current_info,
                                response_content_length: current_length,
                                has_range: range.is_some(),
                                part_number,
                                encryption_applied: current_info.is_encrypted(),
                            },
                        );
                        let Some(producer) = retain_cold_fill_producer_for_matching_plan(producer, &current_plan, &engine_plan)
                        else {
                            return;
                        };
                        let Some(producer) = authorize_cold_fill_producer_or_bypass(
                            producer,
                            producer_principal.as_ref(),
                            &prepared.object_info().user_defined,
                        )
                        .await
                        else {
                            return;
                        };

                        #[cfg(test)]
                        record_body_cache_fill_call_for_test(&engine_plan, true);
                        let reservation = adapter.reserve_body(&engine_plan);
                        #[cfg(test)]
                        let reader_open_plan = engine_plan.clone();
                        start_cold_fill_producer(
                            producer,
                            reservation,
                            || async move { Ok(producer_io) },
                            || {
                                #[cfg(test)]
                                record_cold_fill_reader_open_for_test(&reader_open_plan);
                                let open_reader =
                                    crate::storage::sse::bind_bucket_key_reader(prepared, producer_principal.as_ref())
                                        .with_headers(h)
                                        .into_reader();
                                async move { track_object_read_setup(object_traffic_health.as_deref(), open_reader).await }
                            },
                            ColdFillProducerExecution {
                                expected,
                                deadline: producer_deadline,
                                adapter,
                                engine_plan,
                            },
                        )
                        .await;
                    }
                }
            })
            .await;

            match outcome {
                ColdFillCoordinateOutcome::Ready(result) => {
                    let body = match result {
                        Ok(body) => body,
                        Err(ColdFillError::Storage(err)) => return Err(map_get_object_reader_error(err).into()),
                        Err(ColdFillError::DiskAdmissionClosed) => {
                            return Err(s3_error!(InternalError, "disk read semaphore closed"));
                        }
                    };
                    let reader = GetObjectReader::from_cache_body(info, body).map_err(ApiError::from)?;
                    let read_setup = Self::finish_get_object_read(
                        envelope,
                        input,
                        manager,
                        bucket,
                        key,
                        rs,
                        part_number,
                        read_start,
                        reader,
                        true,
                        read_principal.as_ref(),
                    )
                    .await?;
                    return Ok(GetObjectPreparedRead {
                        io_planning: Self::get_object_io_planning_without_disk(manager),
                        read_setup,
                        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
                        rdma_sink: None,
                    });
                }
                ColdFillCoordinateOutcome::Bypass => {
                    cache_fill_allowed = false;
                    break 'snapshot;
                }
                ColdFillCoordinateOutcome::Rejected => return Err(ApiError::from(StorageError::SlowDown).into()),
            }
        }

        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
        let rdma_sink;
        let (mut io_planning, reader) = if let Some(prepared) = prepared.take() {
            let io_planning = metadata_admission
                .take()
                .ok_or_else(|| s3_error!(InternalError, "prepared metadata admission is unavailable"))?;
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            let (prepared, rdma_active) = {
                let (sink, handle) =
                    Self::prepare_rdma_sink_for_object(bucket, key, rdma_token.as_ref(), &rs, opts, prepared.object_info())
                        .await?;
                let active = sink.is_some();
                rdma_sink = handle;
                (prepared.with_sink(sink), active)
            };
            #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
            let rdma_active = false;
            let (prepared, http_chunk_sink) = prepare_http_chunk_sink_for_object(prepared, rdma_active, rs.is_some());
            let reader = track_object_read_setup(
                object_traffic_health.as_deref(),
                Self::with_get_object_conditions(
                    envelope,
                    input,
                    part_number,
                    crate::storage::sse::bind_bucket_key_reader(prepared, read_principal.as_ref())
                        .with_headers(store_headers)
                        .into_reader(),
                ),
            )
            .await
            .map_err(map_get_object_reader_error)?;
            let reader = finalize_http_chunk_sink_reader(reader, http_chunk_sink);
            (io_planning, reader)
        } else {
            let io_planning = Self::acquire_get_object_io_planning(
                manager,
                Some(GetObjectRequestTimeout {
                    wrapper,
                    policy: timeout_config,
                }),
                bucket,
                key,
            )
            .await?;
            let prepared = track_object_read_setup(
                object_traffic_health.as_deref(),
                Self::with_get_object_conditions(
                    envelope,
                    input,
                    part_number,
                    store.prepare_get_object_reader(bucket, key, rs.clone(), HeaderMap::new(), opts),
                ),
            )
            .await
            .map_err(map_get_object_reader_error)?;
            authorize_sse_kms_object_read(read_principal.as_ref(), &prepared.object_info().user_defined).await?;
            if conditional {
                Self::validate_get_object_before_body(envelope, input, bucket, key, part_number, prepared.object_info()).await?;
            }
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            let (prepared, rdma_active) = {
                let (sink, handle) =
                    Self::prepare_rdma_sink_for_object(bucket, key, rdma_token.as_ref(), &rs, opts, prepared.object_info())
                        .await?;
                let active = sink.is_some();
                rdma_sink = handle;
                (prepared.with_sink(sink), active)
            };
            #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
            let rdma_active = false;
            let (prepared, http_chunk_sink) = prepare_http_chunk_sink_for_object(prepared, rdma_active, rs.is_some());
            let reader = track_object_read_setup(
                object_traffic_health.as_deref(),
                Self::with_get_object_conditions(
                    envelope,
                    input,
                    part_number,
                    crate::storage::sse::bind_bucket_key_reader(prepared, read_principal.as_ref())
                        .with_headers(store_headers)
                        .into_reader(),
                ),
            )
            .await
            .map_err(map_get_object_reader_error)?;
            let reader = finalize_http_chunk_sink_reader(reader, http_chunk_sink);
            (io_planning, reader)
        };
        let read_setup = Self::finish_get_object_read(
            envelope,
            input,
            manager,
            bucket,
            key,
            rs,
            part_number,
            read_start,
            reader,
            cache_fill_allowed,
            read_principal.as_ref(),
        )
        .await?;
        // The buffered body has completed storage reads. Release admission
        // before output planning so downstream response work cannot occupy a
        // disk slot; streaming bodies retain the permit below until EOF/drop.
        release_disk_read_permit_if_buffered(&mut io_planning.disk_permit, read_setup.buffered_body.as_ref());
        if let Some(read_stage_start) = read_stage_start {
            rustfs_io_metrics::record_get_object_stage_duration(
                "s3_handler",
                "store_reader_setup",
                read_stage_start.elapsed().as_secs_f64(),
            );
        }
        Ok(GetObjectPreparedRead {
            io_planning,
            read_setup,
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            rdma_sink,
        })
    }

    #[allow(clippy::too_many_arguments)]
    async fn finish_get_object_read(
        envelope: &RequestEnvelope,
        input: &GetObjectFields,
        manager: &ConcurrencyManager,
        bucket: &str,
        key: &str,
        mut rs: Option<HTTPRangeSpec>,
        part_number: Option<usize>,
        read_start: std::time::Instant,
        reader: GetObjectReader,
        cache_fill_allowed: bool,
        read_principal: Option<&SseKmsPrincipal>,
    ) -> S3Result<GetObjectReadSetup> {
        // ODC-16: capture whether the ecstore cache hook already probed this
        // read, so the app layer does not repeat the lookup it ran after fresh
        // metadata resolution.
        let cache_hook_served = reader.is_cache_hook_served();
        let cache_hook_probed = reader.cache_hook_probed();
        let info = reader.object_info;
        let stream = reader.stream;
        let buffered_body = reader.buffered_body;

        Self::validate_get_object_before_body(envelope, input, bucket, key, part_number, &info).await?;
        let read_duration = read_start.elapsed();

        // Conditional metrics recording to reduce overhead
        if rustfs_io_metrics::get_stage_metrics_enabled() {
            use rustfs_io_metrics::record_zero_copy_read;
            record_zero_copy_read(info.size as usize, read_duration.as_secs_f64() * 1000.0);
            manager.record_disk_operation(info.size as u64, read_duration, true).await;
        }

        debug!(object_size = info.size, part_count = info.parts.len(), "GET object metadata snapshot");
        for part in info.parts.iter() {
            debug!(
                part_number = part.number,
                part_size = part.size,
                part_actual_size = part.actual_size,
                "GET object part details"
            );
        }

        let content_type = if let Some(content_type) = &info.content_type {
            match content_type.parse::<mime_guess::Mime>() {
                Ok(res) => Some(res),
                Err(err) => {
                    error!(content_type, error = ?err, "GET object content-type parse failed");
                    None
                }
            }
        } else {
            None
        };
        let last_modified = info.mod_time;

        if let Some(part_number) = part_number
            && rs.is_none()
        {
            rs = HTTPRangeSpec::from_part_sizes(
                info.size,
                part_number,
                info.parts.iter().map(|part| {
                    if part.actual_size > 0 {
                        part.actual_size
                    } else {
                        i64::try_from(part.size).unwrap_or(i64::MAX)
                    }
                }),
            );
        }

        validate_sse_headers_for_read(&info.user_defined, envelope.headers())?;

        let mut content_length = info.get_actual_size().map_err(ApiError::from)?;
        let (resume_range_start, resume_range_end, content_range) = if let Some(rs) = &rs {
            let total_size = content_length;
            let (start, length) = rs.get_offset_length(total_size).map_err(ApiError::from)?;
            content_length = length;
            let start = start as i64;
            // Inclusive end of the committed body; may precede `start` when a
            // zero-length range was requested, in which case the body completes
            // immediately and the resume range is never consulted.
            (
                start,
                start + length - 1,
                Some(format!("bytes {}-{}/{}", start, start + length - 1, total_size)),
            )
        } else {
            (0, -1, None)
        };

        debug!(
            "GET object metadata check: parts={}, provided_sse_key={:?}",
            info.parts.len(),
            input.sse_customer_key.is_some()
        );

        let decryption_request = DecryptionRequest {
            bucket,
            key,
            metadata: &info.user_defined,
            sse_customer_key: input.sse_customer_key.as_ref(),
            sse_customer_key_md5: input.sse_customer_key_md5.as_ref(),
            principal: read_principal,
        };

        let response_content_length = content_length;

        let (
            server_side_encryption,
            sse_customer_algorithm,
            sse_customer_key_md5,
            ssekms_key_id,
            encryption_applied,
            final_stream,
            buffered_body,
        ) = match classify_sse_read_response(decryption_request).await? {
            // The stream is already decrypted by the object layer's encryption
            // resolver; only the response headers, authorization and audit
            // summary are derived here, without a second KMS unwrap.
            Some(headers) => (
                headers
                    .sse_customer_algorithm
                    .is_none()
                    .then_some(headers.server_side_encryption),
                headers.sse_customer_algorithm,
                headers.sse_customer_key_md5,
                headers.ssekms_key_id,
                true,
                wrap_reader(stream),
                None,
            ),
            None => (None, None, None, None, false, wrap_reader(stream), buffered_body),
        };

        Ok(GetObjectReadSetup {
            info,
            final_stream,
            buffered_body,
            cache_hook_served,
            cache_hook_probed,
            cache_fill_allowed,
            rs,
            content_type,
            last_modified,
            response_content_length,
            content_range,
            server_side_encryption,
            sse_customer_algorithm,
            sse_customer_key_md5,
            ssekms_key_id,
            encryption_applied,
            resume_range_start,
            resume_range_end,
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn finalize_get_object_strategy(
        &self,
        manager: &ConcurrencyManager,
        bucket: &str,
        key: &str,
        info: &ObjectInfo,
        rs: Option<&HTTPRangeSpec>,
        response_content_length: i64,
        permit_wait_duration: Duration,
        queue_utilization: f64,
        queue_status: &concurrency::IoQueueStatus,
        concurrent_requests: usize,
    ) -> GetObjectStrategyContext {
        let base_buffer_size = if response_content_length > 0 {
            get_buffer_size_opt_in(response_content_length)
        } else {
            self.base_buffer_size()
        };

        let is_sequential_hint = if rs.is_none() {
            true
        } else if let Some(range_spec) = rs {
            range_spec.start == 0 && !range_spec.is_suffix_length
        } else {
            false
        };

        // Conditional metrics recording to reduce overhead
        if rustfs_io_metrics::get_stage_metrics_enabled() {
            if let Some(range_spec) = rs
                && range_spec.start >= 0
            {
                manager.record_access(range_spec.start as u64, response_content_length as u64);
            }

            if response_content_length > 0 {
                manager.record_transfer(response_content_length as u64, permit_wait_duration);
            }
        }

        let io_strategy =
            manager.calculate_io_strategy_with_context(info.size, base_buffer_size, permit_wait_duration, is_sequential_hint);

        debug!(
            wait_ms = permit_wait_duration.as_millis() as u64,
            load_level = ?io_strategy.load_level,
            buffer_size = io_strategy.buffer_size,
            buffer_multiplier = io_strategy.buffer_multiplier,
            readahead = io_strategy.enable_readahead,
            storage_media = ?io_strategy.storage_media,
            access_pattern = ?io_strategy.access_pattern,
            bandwidth_tier = ?io_strategy.bandwidth_tier,
            concurrent_requests = io_strategy.concurrent_requests,
            file_size = info.size,
            is_sequential = is_sequential_hint,
            "Enhanced multi-factor I/O strategy calculated"
        );

        let io_priority = manager.get_io_priority(response_content_length);

        if manager.is_priority_scheduling_enabled() {
            debug!(
                bucket = %bucket,
                key = %key,
                priority = %io_priority,
                request_size = response_content_length,
                "I/O priority assigned (based on actual request size)"
            );
        }

        rustfs_io_metrics::record_get_object_io_state(
            permit_wait_duration.as_secs_f64(),
            queue_utilization,
            queue_status.permits_in_use,
            queue_status.total_permits.saturating_sub(queue_status.permits_in_use),
            io_strategy.load_level.as_str(),
            io_strategy.buffer_multiplier,
        );
        rustfs_io_metrics::record_io_priority_assignment(io_priority.as_str());

        debug!(
            actual_request_size = response_content_length,
            priority = %io_priority.as_str(),
            "I/O priority finalized with actual request size"
        );

        let optimal_buffer_size = if io_strategy.buffer_size > 0 {
            io_strategy.buffer_size
        } else {
            get_concurrency_aware_buffer_size(response_content_length, base_buffer_size)
        };

        debug!(
            "GetObject buffer sizing: file_size={}, base={}, optimal={}, concurrent_requests={}, io_strategy={:?}",
            response_content_length, base_buffer_size, optimal_buffer_size, concurrent_requests, io_strategy.load_level
        );
        let enable_readahead = io_strategy.enable_readahead;

        GetObjectStrategyContext {
            io_strategy,
            optimal_buffer_size,
            enable_readahead,
        }
    }

    fn build_get_object_checksums(
        info: &ObjectInfo,
        headers: &HeaderMap,
        part_number: Option<usize>,
        rs: Option<&HTTPRangeSpec>,
    ) -> S3Result<ResponseChecksums> {
        // `Range` and `partNumber` are already rejected as mutually exclusive in
        // `validate_get_object_request`. For `GET ?partNumber=N`, `finish_get_object_read`
        // synthesizes an `HTTPRangeSpec` solely to format `Content-Range`, so part reads
        // must still return per-part checksums when `x-amz-checksum-mode: ENABLED`.
        if let Some(checksum_mode) = headers.get(AMZ_CHECKSUM_MODE)
            && checksum_mode.to_str().unwrap_or_default() == "ENABLED"
            && (rs.is_none() || part_number.is_some())
        {
            let (decrypted_checksums, is_multipart) = info.decrypt_checksums(part_number.unwrap_or(0), headers).map_err(|e| {
                error!(error = %e, "GetObject checksum decryption failed");
                ApiError::from(e)
            })?;

            return Ok(classify_response_checksums(decrypted_checksums, is_multipart));
        }

        Ok(ResponseChecksums::default())
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_get_object_body<R, F>(
        final_stream: R,
        info: &ObjectInfo,
        response_content_length: i64,
        request_id: &str,
        content_range: Option<&str>,
        optimal_buffer_size: usize,
        enable_readahead: bool,
        concurrent_requests: usize,
        part_number: Option<usize>,
        has_range: bool,
        encryption_applied: bool,
        buffered_body: Option<Bytes>,
        bucket: &str,
        key: &str,
        mut lifecycle: GetObjectBodyLifecycle,
        resume: F,
    ) -> S3Result<GetObjectBody>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
        F: FnOnce(&ObjectInfo) -> Option<GetObjectResumeControl<R>>,
    {
        if encryption_applied {
            let should_buffer_encrypted_object =
                should_buffer_get_object_in_memory(info, response_content_length, part_number, has_range, concurrent_requests);

            if should_buffer_encrypted_object {
                // Strict materialization (#1324): a decrypted body that is shorter
                // or longer than the declared content length must hard-fail before
                // headers, not warn-and-serve a truncated/over-long body.
                let expected = usize::try_from(response_content_length.max(0)).unwrap_or(usize::MAX);
                match strict_materialize_object_body(final_stream, expected, GET_OBJECT_STAGE_BODY_ENCRYPTED_BUFFER_READ).await {
                    Ok(buf) => {
                        return Ok(Self::build_memory_blob(
                            buf,
                            response_content_length,
                            GET_MEMORY_BODY_SOURCE_ENCRYPTED_BUFFER,
                            lifecycle,
                        ));
                    }
                    Err(e) => {
                        lifecycle.finish_err();
                        error!(error = %e, "GetObject decrypted object strict materialization failed");
                        return Err(e.into_s3_error(response_content_length));
                    }
                }
            }

            debug!(buffer_size = optimal_buffer_size, "Encrypted object uses streaming decrypt path");
            clear_pending_get_chunk_bridge();
            let stream_strategy_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
            let (stream_buffer_size, stream_strategy) =
                Self::select_stream_buffer_strategy(response_content_length, optimal_buffer_size, enable_readahead, has_range);
            record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_STREAM_STRATEGY, stream_strategy_start);
            return Self::build_reader_blob(
                final_stream,
                response_content_length,
                request_id,
                content_range,
                stream_buffer_size,
                stream_strategy,
                bucket,
                key,
                lifecycle,
                resume(info),
            )
            .await;
        }

        if let Some(buffered_body) = buffered_body {
            // Strict materialization (#1324): the buffered body is the exact
            // response payload; a length disagreement means an upstream/cache bug
            // and must hard-fail before headers rather than serve a body that does
            // not match its committed Content-Length.
            let expected = usize::try_from(response_content_length.max(0)).unwrap_or(usize::MAX);
            if buffered_body.len() != expected {
                lifecycle.finish_err();
                error!(
                    expected = response_content_length,
                    actual = buffered_body.len(),
                    "Buffered GetObject body length mismatch"
                );
                return Err(ApiError::from(StorageError::other(format!(
                    "Buffered GetObject body length mismatch: expected {response_content_length}, got {}",
                    buffered_body.len()
                )))
                .into());
            }

            return Ok(Self::build_memory_bytes_blob(
                buffered_body,
                response_content_length,
                GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
                lifecycle,
            ));
        }

        let should_provide_seek_support =
            should_buffer_get_object_in_memory(info, response_content_length, part_number, has_range, concurrent_requests);

        if should_provide_seek_support {
            // Strict materialization (#1324): the previous implementation only
            // logged a warning on a length mismatch, and — most dangerously — on a read
            // error it fell through to streaming the *same* reader after
            // `read_to_end` had already drained K bytes, shipping a body missing
            // its prefix (prefix-misaligned data). Both are now hard errors: an
            // exact-length read is required, and any read error returns without
            // reusing the partially consumed reader.
            let expected = usize::try_from(response_content_length.max(0)).unwrap_or(usize::MAX);
            match strict_materialize_object_body(final_stream, expected, GET_OBJECT_STAGE_BODY_SEEK_BUFFER_READ).await {
                Ok(buf) => {
                    return Ok(Self::build_memory_blob(
                        buf,
                        response_content_length,
                        GET_MEMORY_BODY_SOURCE_SEEK_BUFFER,
                        lifecycle,
                    ));
                }
                Err(e) => {
                    lifecycle.finish_err();
                    error!(
                        error = %e,
                        "GetObject seek-support strict materialization failed; refusing to reuse the partially consumed reader"
                    );
                    return Err(e.into_s3_error(response_content_length));
                }
            }
        }

        let stream_strategy_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let (stream_buffer_size, stream_strategy) =
            Self::select_stream_buffer_strategy(response_content_length, optimal_buffer_size, enable_readahead, has_range);
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_STREAM_STRATEGY, stream_strategy_start);
        Self::build_reader_blob(
            final_stream,
            response_content_length,
            request_id,
            content_range,
            stream_buffer_size,
            stream_strategy,
            bucket,
            key,
            lifecycle,
            resume(info),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_get_object_body_with_cache<R, F>(
        cache_adapter: &ObjectDataCacheAdapter,
        final_stream: R,
        info: &ObjectInfo,
        response_content_length: i64,
        request_id: &str,
        content_range: Option<&str>,
        optimal_buffer_size: usize,
        enable_readahead: bool,
        concurrent_requests: usize,
        part_number: Option<usize>,
        has_range: bool,
        encryption_applied: bool,
        mut buffered_body: Option<Bytes>,
        cache_hook_served: bool,
        cache_hook_probed: bool,
        cache_fill_allowed: bool,
        bucket: &str,
        key: &str,
        mut lifecycle: GetObjectBodyLifecycle,
        resume: F,
    ) -> S3Result<GetObjectBody>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
        F: FnOnce(&ObjectInfo) -> Option<GetObjectResumeControl<R>>,
    {
        // ODC-16 (backlog#1121): when the ecstore hook or shared cold fill
        // already supplied this body, the request-level plan was built before
        // the authoritative lookup. Serve it without planning a second time.
        if cache_hook_served && let Some(bytes) = buffered_body.take() {
            let hook_hit_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
            let body = Self::build_memory_bytes_blob(
                bytes,
                response_content_length,
                GET_MEMORY_BODY_SOURCE_OBJECT_DATA_CACHE,
                lifecycle,
            );
            record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_CACHE_HOOK_HIT, hook_hit_start);
            return Ok(body);
        }

        if !cache_fill_allowed {
            return Self::build_get_object_body(
                final_stream,
                info,
                response_content_length,
                request_id,
                content_range,
                optimal_buffer_size,
                enable_readahead,
                concurrent_requests,
                part_number,
                has_range,
                encryption_applied,
                buffered_body,
                bucket,
                key,
                lifecycle,
                resume,
            )
            .await;
        }

        let cache_request = GetObjectBodyCacheRequest {
            bucket,
            key,
            info,
            response_content_length,
            has_range,
            part_number,
            encryption_applied,
        };
        let cache_plan = build_get_object_body_cache_plan(cache_adapter, cache_request);

        // ODC-16: only look up when the hook did not probe this read. When it did
        // probe (a served body handled above, or a miss), its result is
        // authoritative because it ran after fresh metadata resolution, so the
        // app layer skips its own lookup and only uses the plan to fill.
        if !cache_hook_probed {
            let cache_lookup_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
            let cache_lookup = lookup_get_object_body_cache_hit(cache_adapter, &cache_plan).await;
            record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_CACHE_LOOKUP, cache_lookup_start);
            match cache_lookup {
                GetObjectBodyCacheLookup::Hit(bytes) => {
                    let cache_hit_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
                    let body = Self::build_memory_bytes_blob(
                        bytes,
                        response_content_length,
                        GET_MEMORY_BODY_SOURCE_OBJECT_DATA_CACHE,
                        lifecycle,
                    );
                    record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_CACHE_HOOK_HIT, cache_hit_start);
                    return Ok(body);
                }
                GetObjectBodyCacheLookup::Disabled | GetObjectBodyCacheLookup::Skip | GetObjectBodyCacheLookup::Miss => {}
            }
        }

        if let Some(buffered_body) = buffered_body {
            let cache_fill_handoff_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
            // ODC-15: the body is already fully in hand, so keep the fill off the
            // response's critical path. For a cacheable plan, run the fill in a
            // detached task (Bytes is a cheap clone) and return immediately. For
            // a non-cacheable plan the fill is a pure metric-only skip with no
            // I/O, so record it inline to preserve observability.
            if cache_fill_allowed && matches!(cache_plan, GetObjectBodyCachePlan::Cacheable(_)) {
                let cache_adapter = cache_adapter.clone();
                let cache_plan = cache_plan.clone();
                let fill_bytes = buffered_body.clone();
                tokio::spawn(async move {
                    #[cfg(test)]
                    if let GetObjectBodyCachePlan::Cacheable(plan) = &cache_plan {
                        record_body_cache_fill_call_for_test(plan, false);
                    }
                    let _ = fill_get_object_body_cache_from_buffered_body(&cache_adapter, &cache_plan, &fill_bytes).await;
                });
            } else if cache_fill_allowed {
                #[cfg(test)]
                if let GetObjectBodyCachePlan::Cacheable(plan) = &cache_plan {
                    record_body_cache_fill_call_for_test(plan, false);
                }
                let _ = fill_get_object_body_cache_from_buffered_body(cache_adapter, &cache_plan, &buffered_body).await;
            }
            record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_CACHE_FILL_HANDOFF, cache_fill_handoff_start);

            let buffered_handoff_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
            let body = Self::build_memory_bytes_blob(
                buffered_body,
                response_content_length,
                GET_MEMORY_BODY_SOURCE_BUFFERED_BODY,
                lifecycle,
            );
            record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_BUFFERED_HANDOFF, buffered_handoff_start);
            return Ok(body);
        }

        let should_materialize_for_cache = cache_adapter.materialize_fill_enabled()
            && cache_fill_allowed
            && matches!(cache_plan, GetObjectBodyCachePlan::Cacheable(_))
            && should_materialize_get_object_body_for_cache(
                info,
                response_content_length,
                part_number,
                has_range,
                concurrent_requests,
            );

        if should_materialize_for_cache {
            let Ok(materialized_capacity) = usize::try_from(response_content_length) else {
                warn!(
                    expected = response_content_length,
                    "GetObject materialize-fill skipped because content length is not representable"
                );
                return Self::build_get_object_body(
                    final_stream,
                    info,
                    response_content_length,
                    request_id,
                    content_range,
                    optimal_buffer_size,
                    enable_readahead,
                    concurrent_requests,
                    part_number,
                    has_range,
                    encryption_applied,
                    None,
                    bucket,
                    key,
                    lifecycle,
                    resume,
                )
                .await;
            };
            // ODC-07 / #1324: share the strict exact-length materialization gate
            // with the encrypted and seek memory branches. The helper bounds the
            // read to `capacity + 1` (so an over-long stream is detected without
            // buffering it unbounded), rejects short and over-long reads, and on a
            // partial-read error refuses to reuse the consumed reader.
            match strict_materialize_object_body(
                final_stream,
                materialized_capacity,
                GET_OBJECT_STAGE_BODY_CACHE_MATERIALIZE_READ,
            )
            .await
            {
                Ok(buf) => {
                    let bytes = Bytes::from(buf);
                    let cache_fill_handoff_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
                    // ODC-15: fill off the response's critical path (see the
                    // buffered-body branch above).
                    let cache_adapter = cache_adapter.clone();
                    let cache_plan = cache_plan.clone();
                    let fill_bytes = bytes.clone();
                    tokio::spawn(async move {
                        #[cfg(test)]
                        if let GetObjectBodyCachePlan::Cacheable(plan) = &cache_plan {
                            record_body_cache_fill_call_for_test(plan, false);
                        }
                        let _ = fill_get_object_body_cache_from_materialized_body(&cache_adapter, &cache_plan, &fill_bytes).await;
                    });
                    record_get_object_s3_handler_stage_duration(
                        GET_OBJECT_STAGE_BODY_CACHE_FILL_HANDOFF,
                        cache_fill_handoff_start,
                    );

                    return Ok(Self::build_memory_bytes_blob(
                        bytes,
                        response_content_length,
                        GET_MEMORY_BODY_SOURCE_OBJECT_DATA_CACHE_MATERIALIZED,
                        lifecycle,
                    ));
                }
                Err(e) => {
                    lifecycle.finish_err();
                    error!(error = %e, "GetObject materialize-fill strict materialization failed");
                    // A short/over-long body would ship a truncated or over-long
                    // response; a partial-read error leaves the stream consumed so
                    // falling back to streaming would send a prefix-misaligned
                    // body. Both fail the request.
                    return Err(e.into_s3_error(response_content_length));
                }
            }
        }

        Self::build_get_object_body(
            final_stream,
            info,
            response_content_length,
            request_id,
            content_range,
            optimal_buffer_size,
            enable_readahead,
            concurrent_requests,
            part_number,
            has_range,
            encryption_applied,
            None,
            bucket,
            key,
            lifecycle,
            resume,
        )
        .await
    }

    fn finalize_get_object_completion(
        wrapper: &RequestTimeoutWrapper,
        timeout_config: &GetObjectTimeoutPolicy,
        total_duration: Duration,
        response_content_length: i64,
        optimal_buffer_size: usize,
    ) {
        rustfs_io_metrics::record_get_object_completion(
            total_duration.as_secs_f64(),
            response_content_length,
            optimal_buffer_size,
        );

        rustfs_io_metrics::record_get_object(total_duration.as_millis() as f64, response_content_length);

        if wrapper.is_timeout() {
            warn!(
                "GetObject request exceeded timeout: duration={:?} timeout={:?}",
                wrapper.elapsed(),
                timeout_config.get_object_timeout
            );
            rustfs_io_metrics::record_get_object_timeout(None, Some(wrapper.elapsed().as_secs_f64()));
        }

        debug!(
            "GetObject completed: size={} duration={:?} buffer={}",
            response_content_length, total_duration, optimal_buffer_size
        );
    }

    fn ensure_get_object_not_timed_out(
        wrapper: &RequestTimeoutWrapper,
        timeout_config: &GetObjectTimeoutPolicy,
        bucket: &str,
        key: &str,
        stage: GetObjectTimeoutStage,
    ) -> S3Result<()> {
        if !wrapper.is_timeout() {
            return Ok(());
        }

        let timeout_secs = timeout_config.get_object_timeout.as_secs();
        let elapsed_ms = wrapper.elapsed().as_millis();

        match stage {
            GetObjectTimeoutStage::BeforeProcessing => {
                warn!(
                    bucket = %bucket,
                    key = %key,
                    timeout_secs,
                    elapsed_ms,
                    "GetObject request timed out before processing"
                );
                Err(s3_error!(InternalError, "Request timeout before processing"))
            }
            GetObjectTimeoutStage::DiskPermitWait { permit_wait_duration } => {
                warn!(
                    bucket = %bucket,
                    key = %key,
                    wait_ms = permit_wait_duration.as_millis(),
                    timeout_secs,
                    elapsed_ms,
                    "GetObject request timed out while waiting for disk permit"
                );
                rustfs_io_metrics::record_get_object_timeout(Some("disk_permit"), Some(wrapper.elapsed().as_secs_f64()));
                Err(s3_error!(InternalError, "Request timeout while waiting for disk permit"))
            }
            GetObjectTimeoutStage::BeforeRead => {
                warn!(
                    bucket = %bucket,
                    key = %key,
                    timeout_secs,
                    elapsed_ms,
                    "GetObject request timed out before reading object"
                );
                rustfs_io_metrics::record_get_object_timeout(Some("before_read"), Some(wrapper.elapsed().as_secs_f64()));
                Err(s3_error!(InternalError, "Request timeout before reading object"))
            }
        }
    }

    async fn finalize_get_object_response(
        bucket: &str,
        method: &hyper::Method,
        headers: &HeaderMap,
        effective_ec_block_size: Option<usize>,
        output: GetObjectOutputFacts,
        extra_checksum_headers: Vec<(&'static str, String)>,
    ) -> S3Result<Answered<GetObjectOutputFacts>> {
        let cors_wrap_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let mut response = read_answer(bucket, method, headers, output).await;
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_RESPONSE_CORS_WRAP, cors_wrap_start);
        let header_inject_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        inject_accept_ranges_header(&mut response.headers);
        // Emit XXHash3/64/128 and SHA-512 checksums that GetObjectOutput cannot
        // carry (#1257). This is the download-side integrity path AWS SDKs verify.
        inject_additional_checksum_headers(&mut response.headers, &extra_checksum_headers);
        if let Some(block_size) = effective_ec_block_size
            && let Ok(value) = HeaderValue::from_str(&block_size.to_string())
        {
            response.headers.insert(EC_BLOCK_SIZE_RESPONSE_HEADER, value);
        }
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_RESPONSE_HEADER_INJECT, header_inject_start);
        Ok(response)
    }

    #[allow(clippy::too_many_arguments)]
    async fn build_get_object_output_context<F>(
        &self,
        envelope: &RequestEnvelope,
        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))] rdma_sink: Option<
            super::cuobject::StagingSinkHandle,
        >,
        manager: &ConcurrencyManager,
        bucket: &str,
        key: &str,
        version_requested: bool,
        info: ObjectInfo,
        final_stream: DynReader,
        buffered_body: Option<Bytes>,
        cache_hook_served: bool,
        cache_hook_probed: bool,
        cache_fill_allowed: bool,
        rs: Option<HTTPRangeSpec>,
        content_type: Option<mime_guess::Mime>,
        last_modified: Option<OffsetDateTime>,
        response_content_length: i64,
        content_range: Option<String>,
        request_id: &str,
        server_side_encryption: Option<String>,
        sse_customer_algorithm: Option<String>,
        sse_customer_key_md5: Option<String>,
        ssekms_key_id: Option<String>,
        encryption_applied: bool,
        permit_wait_duration: Duration,
        queue_utilization: f64,
        queue_status: &concurrency::IoQueueStatus,
        concurrent_requests: usize,
        part_number: Option<usize>,
        lifecycle: GetObjectBodyLifecycle,
        resume: F,
    ) -> S3Result<GetObjectOutputContext>
    where
        F: FnOnce(&ObjectInfo) -> Option<GetObjectResumeControl<DynReader>>,
    {
        let effective_ec_block_size = info.effective_ec_block_size();
        let strategy_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let strategy = self.finalize_get_object_strategy(
            manager,
            bucket,
            key,
            &info,
            rs.as_ref(),
            response_content_length,
            permit_wait_duration,
            queue_utilization,
            queue_status,
            concurrent_requests,
        );
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_OUTPUT_STRATEGY, strategy_start);
        let GetObjectStrategyContext {
            io_strategy: _,
            optimal_buffer_size,
            enable_readahead,
        } = strategy;
        let cache_adapter = self.object_data_cache();
        let body_build_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        // Extra response headers beyond what `GetObjectOutput` carries.
        #[cfg_attr(
            not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")),
            allow(unused_mut, reason = "mutated only by the cuObject RDMA branch")
        )]
        let mut extra_headers: Vec<(&'static str, String)> = Vec::new();
        #[cfg_attr(
            not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")),
            allow(unused_mut, reason = "mutated only by the cuObject RDMA branch")
        )]
        let mut http_content_length = response_content_length;
        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
        let rdma_token = super::cuobject::rdma_token_for_request(envelope.headers());
        #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
        let rdma_token: Option<std::convert::Infallible> = None;
        let body = match rdma_token {
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            Some(token) => {
                // S3-over-RDMA: the object bytes go straight into the client's
                // registered (GPU or host) memory; the HTTP response carries no body.
                let mut lifecycle = lifecycle;
                let transfer = match rdma_sink {
                    Some(handle) if handle.was_used() => {
                        super::cuobject::finish_get_through_sink(final_stream, response_content_length, handle).await
                    }
                    _ => {
                        super::cuobject::serve_get_over_rdma(
                            final_stream,
                            buffered_body,
                            response_content_length,
                            bucket,
                            key,
                            &token,
                        )
                        .await
                    }
                };
                let moved = match transfer {
                    Ok(moved) => moved,
                    Err(error) => {
                        lifecycle.finish_err();
                        return Err(error);
                    }
                };
                lifecycle.finish_ok();
                extra_headers.push((
                    crate::app::object::cuobject::RDMA_REPLY_HEADER,
                    if rs.is_some() { "206" } else { "200" }.to_owned(),
                ));
                if moved > 0 {
                    extra_headers.push((crate::app::object::cuobject::RDMA_BYTES_TRANSFERRED_HEADER, moved.to_string()));
                }
                http_content_length = 0;
                GetObjectBody::Bytes(Bytes::new())
            }
            #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
            Some(never) => match never {},
            None => {
                Self::build_get_object_body_with_cache(
                    &cache_adapter,
                    final_stream,
                    &info,
                    response_content_length,
                    request_id,
                    content_range.as_deref(),
                    optimal_buffer_size,
                    enable_readahead,
                    concurrent_requests,
                    part_number,
                    rs.is_some(),
                    encryption_applied,
                    buffered_body,
                    cache_hook_served,
                    cache_hook_probed,
                    cache_fill_allowed,
                    bucket,
                    key,
                    lifecycle,
                    resume,
                )
                .await?
            }
        };
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BODY_BUILD, body_build_start);

        let checksum_headers_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let checksums = Self::build_get_object_checksums(&info, envelope.headers(), part_number, rs.as_ref())?;
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_CHECKSUM_HEADERS, checksum_headers_start);

        let output_version_id = s3_response_version_id(info.version_id);

        let has_amz_meta = info.user_defined.len() > 8
            || info
                .user_defined
                .keys()
                .any(|k| rustfs_utils::http::starts_with_ignore_ascii_case(k, "x-amz-"));
        let has_std_resp_meta = info.user_defined.len() > 8
            || info
                .user_defined
                .keys()
                .any(|k| matches!(k.as_str(), "cache-control" | "content-disposition" | "content-language"));

        // x-amz-restore: extract from object metadata
        let restore = has_amz_meta
            .then(|| {
                info.user_defined.get(AMZ_RESTORE).and_then(|v| {
                    let rs = parse_restore_obj_status(v).ok()?;
                    Some(rs.to_string2())
                })
            })
            .flatten();

        // x-amz-expiration: predict from lifecycle configuration
        let lifecycle_expiration_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let expiration = resolve_put_object_expiration(bucket, &info).await;
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_LIFECYCLE_EXPIRATION, lifecycle_expiration_start);
        let storage_class = response_storage_class_name(&info, &info.user_defined);
        let expires = info
            .expires
            .map(|value| value.format(RFC1123).map_err(S3Error::internal_error))
            .transpose()?;
        let (cache_control, content_disposition, content_language) = if has_std_resp_meta {
            (
                info.user_defined.get("cache-control").cloned(),
                info.user_defined.get("content-disposition").cloned(),
                info.user_defined.get("content-language").cloned(),
            )
        } else {
            (None, None, None)
        };

        let output_struct_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let parts_count = Self::get_object_parts_count(part_number, &info);
        let response_etag = crate::storage::sse::read_response_etag(bucket, key, &info.user_defined, info.etag.as_deref()).await;
        let replication_check = replication_request_authorized(envelope)
            && get_header(envelope.headers(), SUFFIX_SOURCE_REPLICATION_CHECK).as_deref() == Some("true");
        let tag_count = readable_object_tag_count(envelope, &info.user_tags, version_requested, replication_check).await?;
        let mut output = GetObjectOutputFacts {
            body: Some(body),
            etag: response_etag.as_deref().map(ResponseEtag::from_stored),
            dto: gateway_dto::GetObjectOutput {
                tag_count,
                content_length: Some(http_content_length),
                last_modified: last_modified.map(timestamp),
                content_type: content_type.map(|value| value.to_string()),
                content_encoding: info.content_encoding,
                content_language,
                cache_control,
                expires: expires.map(Into::into),
                content_disposition,
                content_range,
                parts_count,
                website_redirect_location: has_amz_meta
                    .then(|| info.user_defined.get(AMZ_WEBSITE_REDIRECT_LOCATION).cloned())
                    .flatten(),
                server_side_encryption: server_side_encryption.map(gateway_dto::ServerSideEncryption::custom),
                sse_customer_algorithm,
                sse_customer_key_md5,
                ssekms_key_id,
                bucket_key_enabled: rustfs_sse::stored_bucket_key_enabled(&info.user_defined),
                checksum_crc32: checksums.crc32,
                checksum_crc32c: checksums.crc32c,
                checksum_sha1: checksums.sha1,
                checksum_sha256: checksums.sha256,
                checksum_crc64nvme: checksums.crc64nvme,
                checksum_type: checksums.checksum_type.map(gateway_dto::ChecksumType::custom),
                version_id: output_version_id,
                restore,
                expiration: expiration.map(Into::into),
                storage_class: storage_class.map(gateway_dto::StorageClass::custom),
                ..Default::default()
            },
        };
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_OUTPUT_STRUCT_BUILD, output_struct_start);
        let metadata_filter_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        output.dto.metadata = collect_object_metadata_btree(info.user_defined);
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_METADATA_FILTER, metadata_filter_start);

        Ok(GetObjectOutputContext {
            output,
            effective_ec_block_size,
            response_content_length,
            optimal_buffer_size,
            extra_checksum_headers: {
                let mut extra_checksum_headers = checksums.extra;
                extra_checksum_headers.extend(extra_headers);
                extra_checksum_headers
            },
        })
    }

    /// Serve a GET whose local read failed with not-found by proxying to the
    /// bucket's replication targets (MinIO `proxyGetToReplicationTarget`,
    /// backlog#1675 P1-5). Returns None when no target can serve the object;
    /// the caller then returns the original local error.
    fn proxy_get_object_to_replication_targets<'a>(
        store: &'a ECStore,
        envelope: &'a RequestEnvelope,
        input: &'a GetObjectFields,
        bucket: &'a str,
        key: &'a str,
        opts: &'a ObjectOptions,
    ) -> BoxFuture<'a, Result<Option<GetObjectOutputFacts>, ReplicationProxyBlocked>> {
        async move {
            let targets = replication_proxy_targets_for_miss(store, bucket, key, opts).await?;
            if targets.is_empty() {
                return Ok(None);
            }
            let extra_headers = Self::proxy_read_passthrough_headers(envelope.headers());
            let range = envelope
                .headers()
                .get(http::header::RANGE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned);
            let part_number = input.part_number;

            for target in targets {
                match target
                    .get_object(
                        &target.bucket,
                        key,
                        opts.version_id.clone(),
                        range.clone(),
                        part_number,
                        extra_headers.clone(),
                    )
                    .await
                {
                    Ok(remote) => {
                        // MinIO-aligned accounting: one total per proxy attempt
                        // (targets were available), one failed when no target
                        // served it — never per target.
                        record_replication_proxy(bucket, "GetObject", false).await;
                        return Ok(Some(Self::proxy_sdk_get_output(remote)));
                    }
                    Err(err) if Self::proxy_sdk_error_is_not_found(&err) => {
                        debug!(bucket, key, arn = %target.arn, "read proxy: target does not have the object");
                    }
                    Err(err) => {
                        warn!(bucket, key, arn = %target.arn, error = %err, "read proxy: GET against replication target failed");
                    }
                }
            }
            record_replication_proxy(bucket, "GetObject", true).await;
            Ok(None)
        }
        .boxed()
    }

    /// Translate a proxied SDK GET response into native output facts, forwarding
    /// the body as a stream (no buffering, no local persistence).
    fn proxy_sdk_get_output(remote: aws_sdk_s3::operation::get_object::GetObjectOutput) -> GetObjectOutputFacts {
        let body = remote.body;
        let body_stream = tokio_util::io::ReaderStream::with_capacity(body.into_async_read(), 64 * 1024);
        GetObjectOutputFacts {
            body: Some(GetObjectBody::stream(body_stream)),
            etag: remote.e_tag.as_deref().and_then(ResponseEtag::from_proxy),
            dto: gateway_dto::GetObjectOutput {
                content_length: remote.content_length,
                content_range: remote.content_range,
                content_type: remote
                    .content_type
                    .as_deref()
                    .and_then(|v| v.parse::<mime_guess::Mime>().ok().map(|value| value.to_string())),
                content_encoding: remote.content_encoding,
                content_disposition: remote.content_disposition,
                content_language: remote.content_language,
                cache_control: remote.cache_control,
                last_modified: remote
                    .last_modified
                    .and_then(|dt| OffsetDateTime::from_unix_timestamp_nanos(dt.as_nanos()).ok())
                    .map(timestamp),
                metadata: remote.metadata.unwrap_or_default().into_iter().collect(),
                version_id: remote.version_id,
                server_side_encryption: remote
                    .server_side_encryption
                    .map(|sse| gateway_dto::ServerSideEncryption::custom(sse.as_str().to_owned())),
                sse_customer_algorithm: remote.sse_customer_algorithm,
                sse_customer_key_md5: remote.sse_customer_key_md5,
                ssekms_key_id: remote.ssekms_key_id,
                parts_count: remote.parts_count,
                tag_count: remote.tag_count,
                storage_class: remote
                    .storage_class
                    .map(|sc| gateway_dto::StorageClass::custom(sc.as_str().to_owned())),
                expiration: remote.expiration.map(Into::into),
                restore: remote.restore,
                website_redirect_location: remote.website_redirect_location,
                checksum_crc32: remote.checksum_crc32,
                checksum_crc32c: remote.checksum_crc32_c,
                checksum_crc64nvme: remote.checksum_crc64_nvme,
                checksum_sha1: remote.checksum_sha1,
                checksum_sha256: remote.checksum_sha256,
                checksum_type: remote
                    .checksum_type
                    .map(|ct| gateway_dto::ChecksumType::custom(ct.as_str().to_owned())),
                ..Default::default()
            },
        }
    }

    /// On-demand migration read-through for a GET miss (rustfs/backlog#2156):
    /// consulted only after the local read and the replication proxy both
    /// missed. `None` means the runtime does not intervene and the caller
    /// keeps its original 404.
    #[allow(clippy::too_many_arguments)]
    fn on_demand_migration_get<'a>(
        &'a self,
        envelope: &'a RequestEnvelope,
        store: &'a Arc<ECStore>,
        bucket: &'a str,
        key: &'a str,
        range: Option<&'a HTTPRangeSpec>,
        opts: &'a ObjectOptions,
        part_number: Option<usize>,
        known_local_deletion: bool,
    ) -> BoxFuture<'a, Option<OdmGetOutcome>> {
        async move {
            if !odm_get_may_consult_source(opts, part_number) {
                return None;
            }
            let sys = OnDemandMigrationSys::get();
            if !sys.is_module_enabled() {
                return None;
            }
            let state = sys.state(bucket).filter(|state| state.matches_prefix(key))?;
            let policy = &state.config().policy;
            if policy.respect_local_delete_marker && known_local_deletion {
                return None;
            }
            if policy.respect_local_delete_marker && (opts.versioned || opts.version_suspended) {
                // The failed read may have discarded marker metadata.
                let lookup = store
                    .get_object_info_for_delete(bucket, key, &internal_object_info_lookup_opts(opts.clone()))
                    .await;
                match odm_local_miss(lookup.as_ref()) {
                    Some(miss) if odm_policy_admits_miss(policy, miss) => {}
                    Some(_) => return None,
                    // The object appeared meanwhile, or the lookup failed for a
                    // reason the source cannot answer: the local read decides.
                    None => return Some(OdmGetOutcome::RetryLocal),
                }
            }
            let expected_incarnation = match odm_read_generation(envelope, bucket) {
                Ok(Some(incarnation)) => incarnation,
                Ok(None) => return None,
                Err(err) => return Some(OdmGetOutcome::Respond(Err(err))),
            };
            match store.bucket_incarnation_id(bucket).await {
                Ok(current) if current == expected_incarnation => {}
                Ok(_) => return None,
                Err(err) => return Some(OdmGetOutcome::Respond(Err(ApiError::from(err).into()))),
            }
            if !sys.is_module_enabled() {
                return None;
            }
            let lookup = state.filter_incarnation(expected_incarnation)?.resolve_key(key)?;
            let (state, client) = match odm_get_verdict(lookup) {
                OdmGetVerdict::Fail(err) => return Some(OdmGetOutcome::Respond(Err(err))),
                OdmGetVerdict::Consult { state, client } => (state, client),
            };
            let request_context = envelope.request_context().cloned();
            let reply = odm_get_from_source(&state, client.as_ref(), envelope.headers(), key, range, request_context).await;
            Some(match reply {
                OdmGetReply::Served { output, backfill } => {
                    if let Some(reason) = backfill {
                        // Queue outcomes are the queue's own accounting
                        // (`queue_full`); the response does not depend on them.
                        let _ = state.enqueue_pull(key, reason);
                    }
                    OdmGetOutcome::Respond(Ok(output))
                }
                OdmGetReply::Error(err) => OdmGetOutcome::Respond(Err(err)),
                OdmGetReply::RetryLocal => OdmGetOutcome::RetryLocal,
            })
        }
        .boxed()
    }

    pub(crate) async fn execute_gateway_get_object(
        &self,
        mut envelope: RequestEnvelope,
        input: gateway_dto::GetObjectInput,
    ) -> S3Result<Answered<GetObjectOutputFacts>> {
        envelope.check_list_bucket_on_missing_key = input.version_id.is_none();
        self.execute_get_object(envelope, input.into()).await
    }

    #[instrument(name = "execute_get_object", level = "trace", skip(self, envelope, input))]
    #[hotpath::measure(impl_type = "DefaultObjectUsecase", future = true)]
    pub(crate) async fn execute_get_object(
        &self,
        envelope: RequestEnvelope,
        input: GetObjectFields,
    ) -> S3Result<Answered<GetObjectOutputFacts>> {
        let helper = OperationHelper::audit_only_from_view(&envelope.audit_view(), S3Operation::GetObject);
        let result = PENDING_GET_CHUNK_BRIDGE
            .scope(std::cell::RefCell::new(None), self.execute_get_object_inner(envelope, input))
            .boxed()
            .await;
        let event_complete_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        complete_read(helper, &result, GetObjectOutputFacts::range_status);
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_RESPONSE_EVENT_COMPLETE, event_complete_start);
        result
    }

    fn serve_veeam_sosapi_get<'a>(
        &'a self,
        envelope: &'a RequestEnvelope,
        input: &'a GetObjectFields,
        store: &'a Arc<ECStore>,
        kind: veeam_sosapi::SosapiKind,
        part_number: Option<usize>,
        range: Option<&'a HTTPRangeSpec>,
    ) -> BoxFuture<'a, S3Result<Answered<GetObjectOutputFacts>>> {
        async move {
            let representation =
                veeam_sosapi::read_representation(store, &input.bucket, kind, envelope.headers(), part_number, range).await?;
            let content_type = veeam_sosapi::CONTENT_TYPE
                .parse::<mime_guess::Mime>()
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "invalid SOSAPI content type"))?;
            let ranged = representation.content_range.is_some();
            let output = GetObjectOutputFacts {
                body: Some(GetObjectBody::Bytes(representation.body)),
                etag: Some(ResponseEtag::from_stored(&representation.etag_hex)),
                dto: gateway_dto::GetObjectOutput {
                    content_length: Some(representation.content_length),
                    content_type: Some(content_type.to_string()),
                    content_range: representation.content_range,
                    last_modified: Some(timestamp(representation.last_modified)),
                    accept_ranges: Some(ACCEPT_RANGES_BYTES.to_string()),
                    ..Default::default()
                },
            };
            let mut response = read_answer(&input.bucket, envelope.method(), envelope.headers(), output).await;
            if ranged {
                response.status = Some(StatusCode::PARTIAL_CONTENT);
            }
            Ok(response)
        }
        .boxed()
    }

    async fn execute_get_object_inner(
        &self,
        mut envelope: RequestEnvelope,
        input: GetObjectFields,
    ) -> S3Result<Answered<GetObjectOutputFacts>> {
        let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
        let request_shape_start = stage_metrics_enabled.then(std::time::Instant::now);
        let inbound_request_context = envelope.request_context();
        let request_id = inbound_request_context
            .map(|ctx| ctx.request_id.clone())
            .unwrap_or_else(|| request_context::RequestContext::fallback().request_id);
        if rustfs_io_metrics::get_stage_metrics_enabled()
            && let Some(context) = inbound_request_context
        {
            rustfs_io_metrics::record_get_object_stage_duration(
                GET_OBJECT_STAGE_PATH_S3_HANDLER,
                GET_OBJECT_STAGE_REQUEST_INGRESS_TO_CONTEXT,
                context.start_time.elapsed().as_secs_f64(),
            );
        }
        let bootstrap = self.init_get_object_bootstrap(&input.bucket, &input.key, request_id)?;
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_REQUEST_SHAPE, request_shape_start);
        let timeout_config = bootstrap.timeout_config;
        let wrapper = bootstrap.wrapper;
        let request_start = bootstrap.request_start;
        let concurrent_requests = bootstrap.concurrent_requests;
        let mut lifecycle = GetObjectBodyLifecycle::tracked(bootstrap.request_guard);

        // mc get 3

        // Cheap request-shape validations run first so invalid requests keep
        // their InvalidArgument precedence over bucket existence.
        let request_validation_start = stage_metrics_enabled.then(std::time::Instant::now);
        let validated = match Self::validate_get_object_request(&input) {
            Ok(validated) => validated,
            Err(err) => {
                lifecycle.finish_err();
                return Err(err);
            }
        };
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_REQUEST_VALIDATION, request_validation_start);

        // SF05: Store lookup next (5s-TTL bucket-validation cache). Bucket
        // existence is established before any bucket-metadata work, so requests
        // naming nonexistent buckets fail before the versioning lookup in
        // get_opts. The store comes from the request-bound server context
        // (backlog#1052 S6), not the process-global handle.
        let object_traffic_health = self.object_traffic_health();
        let object_metadata_progress = object_traffic_health
            .as_deref()
            .and_then(ObjectTrafficHealth::track_read_metadata);
        let store_lookup_start = stage_metrics_enabled.then(std::time::Instant::now);
        let Some(store) = self.object_store() else {
            lifecycle.finish_err();
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init"));
        };
        if let Some(store_lookup_start) = store_lookup_start {
            rustfs_io_metrics::record_get_object_stage_duration(
                GET_OBJECT_STAGE_PATH_S3_HANDLER,
                "store_lookup",
                store_lookup_start.elapsed().as_secs_f64(),
            );
        }
        let bucket_validation_start = stage_metrics_enabled.then(std::time::Instant::now);
        if let Err(err) = validate_bucket_exists(&store, &input.bucket).await {
            lifecycle.finish_err();
            return Err(err);
        }
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_BUCKET_VALIDATION, bucket_validation_start);

        if validated.version_id.is_none()
            && let Some(kind) = veeam_sosapi::handled_kind(&validated.key)
        {
            let served = self
                .serve_veeam_sosapi_get(&envelope, &input, &store, kind, validated.part_number, validated.rs.as_ref())
                .await;
            match served {
                Ok(response) => {
                    lifecycle.finish_ok();
                    return Ok(response);
                }
                Err(err) => {
                    lifecycle.finish_err();
                    return Err(err);
                }
            }
        }

        let request_context_start = stage_metrics_enabled.then(std::time::Instant::now);
        let request_context = match Self::prepare_get_object_request_context(validated, envelope.headers()).await {
            Ok(request_context) => request_context,
            Err(err) => {
                lifecycle.finish_err();
                return Err(err);
            }
        };
        let bucket = input.bucket.clone();
        prepare_odm_read_generation(&store, &mut envelope, &bucket).await;
        if let Some(request_context_start) = request_context_start {
            rustfs_io_metrics::record_get_object_stage_duration(
                "s3_handler",
                "request_context",
                request_context_start.elapsed().as_secs_f64(),
            );
        }
        let GetObjectRequestContext {
            bucket,
            key,
            part_number,
            rs,
            opts,
        } = request_context;
        drop(object_metadata_progress);

        let manager = get_concurrency_manager();

        let prepare_read_start = stage_metrics_enabled.then(std::time::Instant::now);
        let prepared_read = self
            .prepare_get_object_read_execution(
                &envelope,
                &input,
                manager,
                store.clone(),
                &wrapper,
                &timeout_config,
                &bucket,
                &key,
                rs.clone(),
                &opts,
                part_number,
                object_traffic_health.clone(),
            )
            .await;
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_PREPARE_READ_EXECUTION, prepare_read_start);
        // An object missing locally (and only missing — other errors keep
        // their semantics) may still be served by a remote copy.
        let prepared_read = match prepared_read {
            Err(err)
                if matches!(*err.code(), S3ErrorCode::NoSuchKey | S3ErrorCode::NoSuchVersion)
                    && envelope.object_tag_conditions().is_none() =>
            {
                // Active-active replication lag window: proxy the GET to a
                // replication target (backlog#1675 P1-5).
                let known_purge = is_local_purge_read_error(&err);
                let marker_error = if known_purge {
                    None
                } else {
                    match Self::proxy_get_object_to_replication_targets(&store, &envelope, &input, &bucket, &key, &opts).await {
                        Ok(Some(output)) => {
                            lifecycle.finish_ok();
                            let mut response = read_answer(&bucket, envelope.method(), envelope.headers(), output).await;
                            inject_accept_ranges_header(&mut response.headers);
                            return Ok(response);
                        }
                        Ok(None) => None,
                        Err(ReplicationProxyBlocked::LocalDeletion(error)) if opts.version_id.is_none() => Some(error),
                        Err(blocked) => {
                            lifecycle.finish_err();
                            let error = blocked.into_error(|| err);
                            return finish_object_read_error(&mut envelope, error).await;
                        }
                    }
                };
                // On-demand migration source (rustfs/backlog#2156): the
                // authoritative external copy, after the cheaper replication
                // proxy.
                match self
                    .on_demand_migration_get(
                        &envelope,
                        &store,
                        &bucket,
                        &key,
                        rs.as_ref(),
                        &opts,
                        part_number,
                        known_purge || marker_error.is_some(),
                    )
                    .await
                {
                    None => {
                        if let Some(error) = marker_error {
                            lifecycle.finish_err();
                            return finish_object_read_error(&mut envelope, error).await;
                        }
                        Err(err)
                    }
                    Some(OdmGetOutcome::Respond(Ok(output))) => {
                        lifecycle.finish_ok();
                        let mut response = read_answer(&bucket, envelope.method(), envelope.headers(), *output).await;
                        mark_on_demand_migration_response(&mut response.headers);
                        return Ok(response);
                    }
                    Some(OdmGetOutcome::Respond(Err(err))) => {
                        lifecycle.finish_err();
                        return finish_object_read_error(&mut envelope, err).await;
                    }
                    Some(OdmGetOutcome::RetryLocal) => {
                        let prepare_read_retry_start = stage_metrics_enabled.then(std::time::Instant::now);
                        let prepared_read = self
                            .prepare_get_object_read_execution(
                                &envelope,
                                &input,
                                manager,
                                store.clone(),
                                &wrapper,
                                &timeout_config,
                                &bucket,
                                &key,
                                rs,
                                &opts,
                                part_number,
                                object_traffic_health,
                            )
                            .await;
                        record_get_object_s3_handler_stage_duration(
                            GET_OBJECT_STAGE_PREPARE_READ_EXECUTION,
                            prepare_read_retry_start,
                        );
                        prepared_read
                    }
                }
            }
            result => result,
        };
        let prepared_read = match prepared_read {
            Ok(prepared_read) => prepared_read,
            Err(err) => {
                let err = enrich_delete_marker_read_error(&store, &bucket, &key, &opts, err).await;
                lifecycle.finish_err();
                return finish_object_read_error(&mut envelope, err).await;
            }
        };
        let GetObjectPreparedRead {
            io_planning,
            read_setup,
            #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
            rdma_sink,
        } = prepared_read;
        let GetObjectIoPlanning {
            disk_permit,
            permit_wait_duration,
            queue_status,
            queue_utilization,
        } = io_planning;

        let GetObjectReadSetup {
            info,
            final_stream,
            buffered_body,
            cache_hook_served,
            cache_hook_probed,
            cache_fill_allowed,
            rs,
            content_type,
            last_modified,
            response_content_length,
            content_range,
            server_side_encryption,
            sse_customer_algorithm,
            sse_customer_key_md5,
            ssekms_key_id,
            encryption_applied,
            resume_range_start,
            resume_range_end,
        } = read_setup;
        let final_stream = if let Some(disk_permit) = disk_permit {
            let permit_reader =
                DiskReadPermitReader::new_with_chunk_abort(final_stream, disk_permit, pending_get_chunk_abort_handle());
            attach_lease_to_pending_get_chunk_bridge(permit_reader.lease_control());
            wrap_reader(permit_reader)
        } else {
            final_stream
        };

        let output_build_start = rustfs_io_metrics::get_stage_metrics_enabled().then(std::time::Instant::now);
        let output_context = self
            .build_get_object_output_context(
                &envelope,
                #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
                rdma_sink,
                manager,
                &bucket,
                &key,
                input.version_id.is_some(),
                info,
                final_stream,
                buffered_body,
                cache_hook_served,
                cache_hook_probed,
                cache_fill_allowed,
                rs,
                content_type,
                last_modified,
                response_content_length,
                content_range,
                wrapper.request_id(),
                server_side_encryption,
                sse_customer_algorithm,
                sse_customer_key_md5,
                ssekms_key_id,
                encryption_applied,
                permit_wait_duration,
                queue_utilization,
                &queue_status,
                concurrent_requests,
                part_number,
                lifecycle,
                |info| {
                    should_attach_get_object_resume(info).then(|| {
                        get_object_resume_control(
                            GetObjectResumeContext::new(
                                store,
                                &bucket,
                                &key,
                                opts,
                                envelope.headers(),
                                info,
                                resume_range_start,
                                resume_range_end,
                            )
                            .with_principal(SseKmsPrincipal::from_request(&envelope)),
                        )
                    })
                },
            )
            .await?;
        if let Some(output_build_start) = output_build_start {
            rustfs_io_metrics::record_get_object_stage_duration(
                "s3_handler",
                "output_build",
                output_build_start.elapsed().as_secs_f64(),
            );
        }
        let GetObjectOutputContext {
            output,
            effective_ec_block_size,
            response_content_length,
            optimal_buffer_size,
            extra_checksum_headers,
        } = output_context;

        let total_duration = request_start.elapsed();
        Self::finalize_get_object_completion(
            &wrapper,
            &timeout_config,
            total_duration,
            response_content_length,
            optimal_buffer_size,
        );

        let response_finalize_start = stage_metrics_enabled.then(std::time::Instant::now);
        let response = Self::finalize_get_object_response(
            &bucket,
            envelope.method(),
            envelope.headers(),
            effective_ec_block_size,
            output,
            extra_checksum_headers,
        )
        .await;
        record_get_object_s3_handler_stage_duration(GET_OBJECT_STAGE_RESPONSE_FINALIZE, response_finalize_start);
        response
    }
}

/// Bytes the inline tee may queue for the write-back ahead of the client.
const ODM_INLINE_TEE_BUFFER_BYTES: usize = 1024 * 1024;
/// Chunks the client-side pump may run ahead of the response body.
const ODM_INLINE_CLIENT_CHANNEL_CHUNKS: usize = 8;
/// Read size of the source body streams handed to the client.
const ODM_SOURCE_BODY_CHUNK_BYTES: usize = 64 * 1024;

/// Source seam for the on-demand migration GET read-through: production
/// goes through [`SourceClient`], tests script the answers.
pub(super) trait OdmGetSource {
    async fn head_object(&self, key: &str) -> Result<SourceHead, SourceError>;
    async fn get_object(&self, key: &str, range: Option<&HTTPRangeSpec>) -> Result<SourceGet, SourceError>;
    async fn get_object_tagging(&self, key: &str) -> Result<HashMap<String, String>, SourceError>;
}

impl OdmGetSource for SourceClient {
    async fn head_object(&self, key: &str) -> Result<SourceHead, SourceError> {
        SourceClient::head_object(self, key).await
    }

    async fn get_object(&self, key: &str, range: Option<&HTTPRangeSpec>) -> Result<SourceGet, SourceError> {
        SourceClient::get_object(self, key, range).await
    }

    async fn get_object_tagging(&self, key: &str) -> Result<HashMap<String, String>, SourceError> {
        SourceClient::get_object_tagging(self, key).await
    }
}

/// What the on-demand migration runtime decided for a GET miss before any
/// source traffic.
pub(super) enum OdmGetVerdict {
    /// Answer with this error without touching the source.
    Fail(S3Error),
    /// Consult the source through `client`.
    Consult {
        state: Arc<BucketOdmState>,
        client: Arc<SourceClient>,
    },
}

/// How the source flow answers a GET miss.
pub(super) enum OdmGetReply {
    /// Stream this source-backed body to the client; `backfill` names the
    /// background pull to queue once the response is on its way.
    Served {
        output: Box<GetObjectOutputFacts>,
        backfill: Option<PullReason>,
    },
    Error(S3Error),
    /// A concurrent leader committed the object locally; read local again.
    RetryLocal,
}

/// What the GET handler does after the on-demand migration branch.
pub(super) enum OdmGetOutcome {
    Respond(S3Result<Box<GetObjectOutputFacts>>),
    RetryLocal,
}

/// Request-level gate for the GET read-through, on top of the shared
/// [`odm_request_may_consult_source`] (version reads and anti-loop marked
/// requests): a `partNumber` read has no source counterpart, since the
/// source's part layout is its own, so it keeps the original 404.
pub(super) fn odm_get_may_consult_source(opts: &ObjectOptions, part_number: Option<usize>) -> bool {
    part_number.is_none() && odm_request_may_consult_source(opts)
}

/// Applies the lookup verdict of [`OnDemandMigrationSys::resolve`] to a GET
/// miss, recording the outcome for every request that stops here. Unlike
/// HEAD, an open breaker follows `policy.source_error` (the spec's
/// "source error / breaker open" row).
pub(super) fn odm_get_verdict(lookup: OdmLookup) -> OdmGetVerdict {
    let state = Arc::clone(lookup.state());
    let policy = &state.config().policy;
    let stats = state.stats();
    let source_error = |class: &'static str| {
        stats.record_request(OdmOp::Get, OdmOutcome::SourceError);
        OdmGetVerdict::Fail(odm_source_error_response(policy, class))
    };
    match &lookup {
        OdmLookup::NegativeCached { .. } => {
            stats.record_request(OdmOp::Get, OdmOutcome::NegativeCached);
            OdmGetVerdict::Fail(S3Error::with_default_message(S3ErrorCode::NoSuchKey))
        }
        OdmLookup::BreakerOpen { .. } => {
            stats.record_request(OdmOp::Get, OdmOutcome::BreakerOpen);
            OdmGetVerdict::Fail(odm_source_error_response(policy, "breaker_open"))
        }
        OdmLookup::Unavailable { error, .. } => source_error(odm_state_error_class(error)),
        OdmLookup::Ready { .. } => match state.client() {
            Ok(client) => OdmGetVerdict::Consult {
                client: Arc::clone(client),
                state: Arc::clone(&state),
            },
            Err(error) => source_error(odm_state_error_class(error)),
        },
    }
}

/// Runs one source call and feeds its latency and error into the bucket
/// runtime (breaker scoring, negative cache, `last_source_error`).
async fn odm_observe<T>(
    state: &BucketOdmState,
    key: &str,
    call: impl std::future::Future<Output = Result<T, SourceError>>,
) -> Result<T, SourceError> {
    let started = Instant::now();
    let result = call.await;
    state.observe_source(started.elapsed(), key, result.as_ref().err());
    result
}

/// Client-facing error for a failed source call, recording the GET outcome:
/// 404 for a source miss, 424 for an unsupported source object (SSE-C),
/// `policy.source_error` for everything else.
fn odm_get_source_failure(state: &BucketOdmState, err: &SourceError) -> S3Error {
    let stats = state.stats();
    match err {
        SourceError::NotFound => {
            stats.record_request(OdmOp::Get, OdmOutcome::SourceMiss);
            S3Error::with_default_message(S3ErrorCode::NoSuchKey)
        }
        SourceError::Unsupported(_) => {
            stats.record_request(OdmOp::Get, OdmOutcome::Unsupported);
            odm_source_unavailable_error(err.class_label())
        }
        _ => {
            stats.record_request(OdmOp::Get, OdmOutcome::SourceError);
            odm_source_error_response(&state.config().policy, err.class_label())
        }
    }
}

fn odm_content_length(size: u64) -> S3Result<i64> {
    i64::try_from(size)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "source object size exceeds the content-length range"))
}

/// Maps a source body onto the GET output. Only what the source can vouch
/// for is returned: the ETag and Last-Modified are the source's (the object
/// is not local yet); no version id, SSE headers, storage class or checksums.
fn odm_get_output(
    head: &SourceHead,
    content_length: i64,
    content_range: Option<String>,
    body: GetObjectBody,
) -> GetObjectOutputFacts {
    GetObjectOutputFacts {
        body: Some(body),
        etag: head.etag.as_deref().map(ResponseEtag::from_stored),
        dto: gateway_dto::GetObjectOutput {
            content_length: Some(content_length),
            content_range,
            content_type: head
                .content_type
                .as_deref()
                .and_then(|v| v.parse::<mime_guess::Mime>().ok().map(|value| value.to_string())),
            content_encoding: head.content_encoding.clone(),
            content_disposition: head.content_disposition.clone(),
            content_language: head.content_language.clone(),
            cache_control: head.cache_control.clone(),
            expires: head.expires.clone().map(Into::into),
            accept_ranges: Some(ACCEPT_RANGES_BYTES.to_string()),
            last_modified: head.last_modified.map(OffsetDateTime::from).map(timestamp),
            metadata: head.user_metadata.clone().into_iter().collect(),
            website_redirect_location: head.website_redirect_location.clone(),
            ..Default::default()
        },
    }
}

// These downstream budgets are independent of source idle progress. In
// particular, reading a little before each idle timeout cannot retain a pull
// slot indefinitely. Timeout drops the primary and lets the tee drain to disk.
const ODM_INLINE_CLIENT_IDLE_BUDGET: Duration = Duration::from_secs(30);
const ODM_INLINE_CLIENT_TOTAL_BUDGET: Duration = Duration::from_secs(120);
/// An honest client is granted at least this rate before the total budget ends
/// its inline body; the flat floor above still applies to small objects.
const ODM_INLINE_CLIENT_MIN_BYTES_PER_SEC: u64 = 64 * 1024;

fn odm_inline_client_total_budget(size_bytes: u64) -> Duration {
    ODM_INLINE_CLIENT_TOTAL_BUDGET.max(Duration::from_secs(size_bytes.div_ceil(ODM_INLINE_CLIENT_MIN_BYTES_PER_SEC)))
}

/// Feeds the tee primary through a channel because its source is `!Sync`.
/// Dropping the body or exhausting a downstream budget drops the primary and
/// hands remaining bytes to the tee's drain task (`drain_on_primary_drop`).
fn odm_inline_client_body(primary: TeePrimary, idle_budget: Duration, total_budget: Duration) -> GetObjectBody {
    let (tx, rx) = tokio::sync::mpsc::channel::<io::Result<Bytes>>(ODM_INLINE_CLIENT_CHANNEL_CHUNKS);
    spawn_traced(async move {
        let pump = async move {
            let mut chunks = tokio_util::io::ReaderStream::with_capacity(primary, ODM_SOURCE_BODY_CHUNK_BYTES);
            while let Some(chunk) = chunks.next().await {
                let failed = chunk.is_err();
                if !matches!(tokio::time::timeout(idle_budget, tx.send(chunk)).await, Ok(Ok(()))) || failed {
                    break;
                }
            }
        };
        // This task is scheduled independently of response body polling.
        let _ = tokio::time::timeout(total_budget, pump).await;
    });
    GetObjectBody::stream(ReceiverStream::new(rx))
}

/// Streams one source GET straight to the client (no local persistence);
/// `backfill` is the background pull the caller queues.
async fn odm_get_passthrough<S: OdmGetSource>(
    state: &Arc<BucketOdmState>,
    source: &S,
    headers: &HeaderMap,
    key: &str,
    range: Option<&HTTPRangeSpec>,
    backfill: Option<PullReason>,
) -> OdmGetReply {
    let get = match odm_observe(state, key, source.get_object(key, range)).await {
        Ok(get) => get,
        Err(err) => return OdmGetReply::Error(odm_get_source_failure(state, &err)),
    };
    if let Err(err) = odm_check_source_preconditions(headers, &get.head) {
        return OdmGetReply::Error(err);
    }
    let content_length = match odm_content_length(get.head.size) {
        Ok(length) => length,
        Err(err) => {
            state.stats().record_request(OdmOp::Get, OdmOutcome::SourceError);
            return OdmGetReply::Error(err);
        }
    };
    let body = GetObjectBody::stream(tokio_util::io::ReaderStream::with_capacity(
        get.body.into_async_read(),
        ODM_SOURCE_BODY_CHUNK_BYTES,
    ));
    state.stats().record_request(OdmOp::Get, OdmOutcome::SourceHit);
    OdmGetReply::Served {
        output: Box::new(odm_get_output(&get.head, content_length, get.content_range, body)),
        backfill,
    }
}

/// Leader side of an inline pull: one source GET teed between the client
/// (primary) and [`commit_inline`] (secondary, in a background task that
/// survives the request). The write-back result completes the singleflight
/// slot; a failed write-back never affects the client stream.
async fn odm_get_inline<S: OdmGetSource>(
    state: &Arc<BucketOdmState>,
    source: &S,
    headers: &HeaderMap,
    key: &str,
    leader: PullLeader,
    request_context: Option<request_context::RequestContext>,
) -> OdmGetReply {
    let policy = &state.config().policy;
    let tags = if policy.copy_tags {
        match odm_observe(state, key, source.get_object_tagging(key)).await {
            Ok(tags) => Some(tags),
            Err(err) => {
                leader.complete(Err(PullError::from(&err)));
                return OdmGetReply::Error(odm_get_source_failure(state, &err));
            }
        }
    } else {
        None
    };
    let get = match odm_observe(state, key, source.get_object(key, None)).await {
        Ok(get) => get,
        Err(err) => {
            leader.complete(Err(PullError::from(&err)));
            return OdmGetReply::Error(odm_get_source_failure(state, &err));
        }
    };
    let SourceGet {
        head,
        body,
        content_range,
    } = get;
    // HEAD and GET can observe different source versions. Validate the
    // representation whose body will actually be returned and persisted.
    if let Err(err) = odm_check_source_preconditions(headers, &head) {
        leader.complete(Err(PullError::canceled("source GET did not satisfy request preconditions")));
        return OdmGetReply::Error(err);
    }
    // The object outgrew the inline budget between HEAD and GET: followers
    // stream through on their own and the background pull stores it.
    if head.size > policy.inline_max_bytes {
        leader.complete(Err(PullError::canceled("source object exceeds the inline budget")));
        let content_length = match odm_content_length(head.size) {
            Ok(length) => length,
            Err(err) => {
                state.stats().record_request(OdmOp::Get, OdmOutcome::SourceError);
                return OdmGetReply::Error(err);
            }
        };
        let body = GetObjectBody::stream(tokio_util::io::ReaderStream::with_capacity(
            body.into_async_read(),
            ODM_SOURCE_BODY_CHUNK_BYTES,
        ));
        state.stats().record_request(OdmOp::Get, OdmOutcome::SourceHit);
        return OdmGetReply::Served {
            output: Box::new(odm_get_output(&head, content_length, content_range, body)),
            backfill: Some(PullReason::LargeObject),
        };
    }
    // `inline_max_bytes` is bounded far below `i64::MAX`.
    let content_length = head.size as i64;
    let options = TeeOptions {
        drain_on_primary_drop: true,
        max_drain_bytes: usize::try_from(policy.inline_max_bytes).unwrap_or(usize::MAX),
    };
    // The inline path has no background pump, so `source_timeout.idle_ms` is
    // applied to the teed body here; without it a stalled source would hold
    // both the client stream and the write-back open until the SDK read
    // timeout fires. The guard wraps the source read, upstream of the tee, so
    // a slow client throttles the tee instead of ageing the source's budget.
    let source_body: SourceBody = Box::pin(tokio_util::io::ReaderStream::with_capacity(
        body.into_async_read(),
        ODM_SOURCE_BODY_CHUNK_BYTES,
    ));
    let (guarded, idle) = idle_guarded_body(source_body, Duration::from_millis(policy.source_timeout.idle_ms));
    let (primary, secondary) =
        tee_reader_with_options(Box::pin(tokio_util::io::StreamReader::new(guarded)), ODM_INLINE_TEE_BUFFER_BYTES, options);
    let output = Box::new(odm_get_output(
        &head,
        content_length,
        content_range,
        odm_inline_client_body(primary, ODM_INLINE_CLIENT_IDLE_BUDGET, odm_inline_client_total_budget(head.size)),
    ));
    let commit_state = Arc::clone(state);
    let commit_key = key.to_string();
    spawn_background_with_context(request_context, async move {
        let body: WriteBackBody = Box::pin(secondary.into_stream());
        let result = commit_inline(&commit_state, &commit_key, head, tags, body, &idle).await;
        leader.complete(result.map(|outcome| PullOutcome {
            etag: outcome.etag,
            size: outcome.size,
        }));
    });
    state.stats().record_request(OdmOp::Get, OdmOutcome::SourceHit);
    OdmGetReply::Served { output, backfill: None }
}

/// One GET miss against the source (rustfs/backlog#2156). Source HEAD first
/// (size, validators, metadata); conditional headers are evaluated locally
/// against it, never forwarded. Then one of: passthrough for a Range GET or
/// an object above `inline_max_bytes` (plus a queued background pull), or
/// the inline tee for a small object. Concurrent misses of one key share
/// the singleflight slot: only the leader tees; followers re-read local once
/// it commits, or stream through (without queueing) after `first_byte_ms`
/// or when the leader fails.
pub(super) async fn odm_get_from_source<S: OdmGetSource>(
    state: &Arc<BucketOdmState>,
    source: &S,
    headers: &HeaderMap,
    key: &str,
    range: Option<&HTTPRangeSpec>,
    request_context: Option<request_context::RequestContext>,
) -> OdmGetReply {
    let head = match odm_observe(state, key, source.head_object(key)).await {
        Ok(head) => head,
        Err(err) => return OdmGetReply::Error(odm_get_source_failure(state, &err)),
    };
    let stats = state.stats();
    if let Err(err) = odm_check_source_preconditions(headers, &head) {
        stats.record_request(OdmOp::Get, OdmOutcome::SourceHit);
        return OdmGetReply::Error(err);
    }
    let policy = &state.config().policy;
    if let Some(range) = range {
        let backfill = (policy.range_get == RangeGetPolicy::ServeAndBackfill).then_some(PullReason::RangeGet);
        return odm_get_passthrough(state, source, headers, key, Some(range), backfill).await;
    }
    if head.size > policy.inline_max_bytes {
        return odm_get_passthrough(state, source, headers, key, None, Some(PullReason::LargeObject)).await;
    }
    let permit_budget = Duration::from_millis(policy.source_timeout.first_byte_ms).min(Duration::from_secs(1));
    let slot = match tokio::time::timeout(permit_budget, state.acquire_pull_slot(key)).await {
        Ok(Ok(slot)) => slot,
        // A saturated or retired bucket state must not hold the response
        // indefinitely. Dropping acquisition removes its singleflight entry.
        Ok(Err(_)) | Err(_) => return odm_get_passthrough(state, source, headers, key, None, None).await,
    };
    match slot {
        PullSlot::Leader(leader) => odm_get_inline(state, source, headers, key, leader, request_context).await,
        PullSlot::Follower(follower) => {
            let first_byte = Duration::from_millis(policy.source_timeout.first_byte_ms);
            match tokio::time::timeout(first_byte, follower.wait()).await {
                Ok(Ok(_)) => {
                    stats.record_request(OdmOp::Get, OdmOutcome::SourceHit);
                    OdmGetReply::RetryLocal
                }
                Ok(Err(_)) | Err(_) => odm_get_passthrough(state, source, headers, key, None, None).await,
            }
        }
    }
}

impl rustfs_gateway_stream::PayloadStream for MemoryTrackedBytesStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<rustfs_gateway_stream::PayloadRead, rustfs_gateway_stream::StreamError>> {
        super::get_response::poll_stream(self, cx)
    }
    fn caps(&self) -> rustfs_gateway_stream::PayloadCaps {
        rustfs_gateway_stream::PayloadCaps::PUSH | rustfs_gateway_stream::PayloadCaps::KNOWN_LENGTH
    }
    fn len_hint(&self) -> Option<u64> {
        Some(if self.emitted || self.bytes.is_none() {
            0
        } else {
            self.expected as u64
        })
    }
}

impl<R: AsyncRead + Send + Unpin> rustfs_gateway_stream::PayloadStream for GetObjectChunkReaderStream<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<rustfs_gateway_stream::PayloadRead, rustfs_gateway_stream::StreamError>> {
        super::get_response::poll_stream(self, cx)
    }
    fn caps(&self) -> rustfs_gateway_stream::PayloadCaps {
        rustfs_gateway_stream::PayloadCaps::PUSH | rustfs_gateway_stream::PayloadCaps::KNOWN_LENGTH
    }
    fn len_hint(&self) -> Option<u64> {
        Some(u64::try_from(self.remaining).unwrap_or(u64::MAX))
    }
}

impl<R: AsyncRead + Send> rustfs_gateway_stream::PayloadStream for GetObjectReaderStream<R> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<rustfs_gateway_stream::PayloadRead, rustfs_gateway_stream::StreamError>> {
        super::get_response::poll_stream(self, cx)
    }
    fn caps(&self) -> rustfs_gateway_stream::PayloadCaps {
        rustfs_gateway_stream::PayloadCaps::PUSH | rustfs_gateway_stream::PayloadCaps::KNOWN_LENGTH
    }
    fn len_hint(&self) -> Option<u64> {
        Some(self.remaining as u64)
    }
}

#[cfg(test)]
mod on_demand_migration_tests {
    use super::*;
    use crate::app::test_seams::{get_http_body, read_get_body};
    use crate::on_demand_migration::{
        BREAKER_FAILURE_THRESHOLD, BreakerState, FilterConfig, OdmStateError, OnDemandMigrationConfig, PathStyle, PolicyConfig,
        Provider, SourceConfig, SourceCredentials, SourceErrorPolicy, TlsConfig,
    };
    use crate::on_demand_migration::{
        LocalObject, OdmWriteBack, WriteBackError, WriteBackOutcome, WriteBackPart, WriteBackRequest,
    };
    use async_trait::async_trait;
    use aws_sdk_s3::primitives::ByteStream as AwsByteStream;
    use http_body_util::BodyExt;
    use std::collections::VecDeque;
    use std::sync::atomic::AtomicBool;
    use std::time::SystemTime;

    const KEY: &str = "docs/report.bin";

    /// A configured, enabled bucket source pointing at an unreachable
    /// endpoint; the client is built (no network) and only the scripted
    /// source below is ever called.
    fn odm_config(policy: PolicyConfig) -> OnDemandMigrationConfig {
        OnDemandMigrationConfig {
            version: 1,
            enabled: true,
            source: SourceConfig {
                provider: Provider::Minio,
                endpoint: Some("https://source.example.invalid:9000".to_string()),
                region: "auto".to_string(),
                bucket: "legacy".to_string(),
                path_style: PathStyle::Auto,
                credentials: Some(SourceCredentials {
                    access_key: "AK".to_string(),
                    secret_key: "SK".to_string(),
                    session_token: None,
                }),
                tls: TlsConfig::default(),
                azure: None,
                gcs: None,
            },
            filter: FilterConfig {
                prefix: None,
                source_prefix: None,
            },
            policy,
        }
    }

    /// Write-back double: collects every committed body, optionally fails.
    #[derive(Default)]
    struct RecordingWriteBack {
        puts: Mutex<Vec<(WriteBackRequest, Vec<u8>)>>,
        fail_puts: AtomicBool,
    }

    impl RecordingWriteBack {
        fn puts(&self) -> Vec<(WriteBackRequest, Vec<u8>)> {
            self.puts.lock().expect("write-back lock").clone()
        }

        async fn wait_for_put(&self) -> (WriteBackRequest, Vec<u8>) {
            let deadline = Instant::now() + Duration::from_secs(10);
            loop {
                if let Some(put) = self.puts().pop() {
                    return put;
                }
                assert!(Instant::now() < deadline, "write-back did not commit in time");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    }

    #[async_trait]
    impl OdmWriteBack for RecordingWriteBack {
        async fn local_object(&self, _bucket: &str, _key: &str) -> Result<Option<LocalObject>, WriteBackError> {
            Ok(None)
        }

        async fn put_object(
            &self,
            request: &WriteBackRequest,
            mut body: WriteBackBody,
        ) -> Result<WriteBackOutcome, WriteBackError> {
            let mut bytes = Vec::new();
            while let Some(chunk) = body.next().await {
                let chunk = chunk.map_err(|err| WriteBackError::Local(err.to_string()))?;
                bytes.extend_from_slice(&chunk);
            }
            if self.fail_puts.load(Ordering::SeqCst) {
                return Err(WriteBackError::Local("scripted local failure".to_string()));
            }
            let size = bytes.len() as u64;
            self.puts.lock().expect("write-back lock").push((request.clone(), bytes));
            Ok(WriteBackOutcome {
                etag: request.head.etag.clone(),
                size,
                version_id: None,
            })
        }

        async fn create_multipart_upload(&self, _request: &WriteBackRequest) -> Result<String, WriteBackError> {
            Err(WriteBackError::Local("multipart is not part of the inline path".to_string()))
        }

        async fn upload_part(
            &self,
            _request: &WriteBackRequest,
            _upload_id: &str,
            _part_number: usize,
            _size: u64,
            _body: WriteBackBody,
        ) -> Result<WriteBackPart, WriteBackError> {
            Err(WriteBackError::Local("multipart is not part of the inline path".to_string()))
        }

        async fn complete_multipart_upload(
            &self,
            _request: &WriteBackRequest,
            _upload_id: &str,
            _parts: Vec<WriteBackPart>,
        ) -> Result<WriteBackOutcome, WriteBackError> {
            Err(WriteBackError::Local("multipart is not part of the inline path".to_string()))
        }

        async fn abort_multipart_upload(&self, _request: &WriteBackRequest, _upload_id: &str) -> Result<(), WriteBackError> {
            Ok(())
        }
    }

    struct TestRuntime {
        sys: OnDemandMigrationSys,
        write_back: Arc<RecordingWriteBack>,
    }

    async fn runtime(bucket: &str, policy: PolicyConfig) -> TestRuntime {
        let sys = OnDemandMigrationSys::new();
        sys.set_module_enabled(true);
        let write_back = Arc::new(RecordingWriteBack::default());
        sys.set_write_back(Arc::clone(&write_back) as Arc<dyn OdmWriteBack>);
        sys.apply(bucket, Some(&odm_config(policy))).await;
        TestRuntime { sys, write_back }
    }

    impl TestRuntime {
        fn state(&self, bucket: &str) -> Arc<BucketOdmState> {
            self.sys.state(bucket).expect("bucket is configured")
        }
    }

    type ScriptedGet = Result<(SourceHead, Vec<u8>, Option<String>), SourceError>;

    struct ScriptedSource {
        heads: Mutex<VecDeque<Result<SourceHead, SourceError>>>,
        gets: Mutex<VecDeque<ScriptedGet>>,
        head_calls: AtomicUsize,
        get_calls: AtomicUsize,
        tag_calls: AtomicUsize,
        ranges: Mutex<Vec<Option<(bool, i64, i64)>>>,
    }

    impl ScriptedSource {
        fn new(heads: Vec<Result<SourceHead, SourceError>>, gets: Vec<ScriptedGet>) -> Self {
            Self {
                heads: Mutex::new(heads.into_iter().collect()),
                gets: Mutex::new(gets.into_iter().collect()),
                head_calls: AtomicUsize::new(0),
                get_calls: AtomicUsize::new(0),
                tag_calls: AtomicUsize::new(0),
                ranges: Mutex::new(Vec::new()),
            }
        }

        fn for_object(body: &[u8]) -> Self {
            let head = source_head(body);
            Self::new(vec![Ok(head.clone())], vec![Ok((head, body.to_vec(), None))])
        }

        fn head_calls(&self) -> usize {
            self.head_calls.load(Ordering::SeqCst)
        }

        fn get_calls(&self) -> usize {
            self.get_calls.load(Ordering::SeqCst)
        }

        fn ranges(&self) -> Vec<Option<(bool, i64, i64)>> {
            self.ranges.lock().expect("ranges lock").clone()
        }
    }

    impl OdmGetSource for ScriptedSource {
        async fn head_object(&self, _key: &str) -> Result<SourceHead, SourceError> {
            self.head_calls.fetch_add(1, Ordering::SeqCst);
            self.heads
                .lock()
                .expect("heads lock")
                .pop_front()
                .expect("test script must provide a response for every source HEAD")
        }

        async fn get_object(&self, _key: &str, range: Option<&HTTPRangeSpec>) -> Result<SourceGet, SourceError> {
            self.get_calls.fetch_add(1, Ordering::SeqCst);
            self.ranges
                .lock()
                .expect("ranges lock")
                .push(range.map(|r| (r.is_suffix_length, r.start, r.end)));
            let scripted = self
                .gets
                .lock()
                .expect("gets lock")
                .pop_front()
                .expect("test script must provide a response for every source GET");
            scripted.map(|(head, body, content_range)| SourceGet {
                head,
                body: AwsByteStream::from(body),
                content_range,
            })
        }

        async fn get_object_tagging(&self, _key: &str) -> Result<HashMap<String, String>, SourceError> {
            self.tag_calls.fetch_add(1, Ordering::SeqCst);
            Ok(HashMap::from([("team".to_string(), "docs".to_string())]))
        }
    }

    fn payload(len: usize) -> Vec<u8> {
        (0..len).map(|index| (index % 251) as u8).collect()
    }

    fn source_head(body: &[u8]) -> SourceHead {
        SourceHead {
            etag: Some(Md5::digest(body).iter().map(|byte| format!("{byte:02x}")).collect()),
            size: body.len() as u64,
            last_modified: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(1_767_225_600)),
            content_type: Some("application/octet-stream".to_string()),
            cache_control: Some("max-age=60".to_string()),
            user_metadata: HashMap::from([("owner".to_string(), "alice".to_string())]),
            ..Default::default()
        }
    }

    async fn collect_body(output: &mut GetObjectOutputFacts) -> Bytes {
        read_get_body(output.body.take().expect("source-backed output carries a body")).await
    }

    fn get_count(state: &BucketOdmState, outcome: OdmOutcome) -> u64 {
        state.stats().snapshot(state.breaker().state()).requests_total["get"][outcome.as_str()]
    }

    fn served(reply: OdmGetReply) -> (GetObjectOutputFacts, Option<PullReason>) {
        match reply {
            OdmGetReply::Served { output, backfill } => (*output, backfill),
            OdmGetReply::Error(err) => panic!("expected Served, got {err:?}"),
            OdmGetReply::RetryLocal => panic!("expected Served, got RetryLocal"),
        }
    }

    fn failed(reply: OdmGetReply) -> S3Error {
        match reply {
            OdmGetReply::Error(err) => err,
            OdmGetReply::Served { .. } => panic!("expected Error, got Served"),
            OdmGetReply::RetryLocal => panic!("expected Error, got RetryLocal"),
        }
    }

    fn consult(sys: &OnDemandMigrationSys, bucket: &str) -> Arc<BucketOdmState> {
        match odm_get_verdict(sys.resolve(bucket, KEY).expect("bucket is configured")) {
            OdmGetVerdict::Consult { state, .. } => state,
            OdmGetVerdict::Fail(err) => panic!("expected Consult, got {err:?}"),
        }
    }

    fn fail(sys: &OnDemandMigrationSys, bucket: &str) -> S3Error {
        match odm_get_verdict(sys.resolve(bucket, KEY).expect("bucket is configured")) {
            OdmGetVerdict::Fail(err) => err,
            OdmGetVerdict::Consult { .. } => panic!("expected Fail, got Consult"),
        }
    }

    #[test]
    fn odm_get_gate_rejects_part_reads_and_version_reads() {
        let plain = ObjectOptions::default();
        assert!(odm_get_may_consult_source(&plain, None));
        assert!(!odm_get_may_consult_source(&plain, Some(1)), "a partNumber read keeps its local 404");

        let versioned_read = ObjectOptions {
            version_id: Some(uuid::Uuid::new_v4().to_string()),
            ..Default::default()
        };
        assert!(!odm_get_may_consult_source(&versioned_read, None));

        let proxy_marked = ObjectOptions {
            proxy_header_set: true,
            ..Default::default()
        };
        assert!(!odm_get_may_consult_source(&proxy_marked, None));
    }

    #[tokio::test]
    async fn odm_get_permit_wait_is_bounded_and_removes_the_abandoned_slot() {
        let mut policy = PolicyConfig {
            max_concurrent_pulls: 1,
            ..Default::default()
        };
        policy.source_timeout.first_byte_ms = 100;
        let rt = runtime("permit-budget", policy).await;
        let state = rt.state("permit-budget");
        let held = state.acquire_pull_slot("held").await.expect("occupy the only permit");
        let data = payload(1024);
        let source = ScriptedSource::for_object(&data);
        let reply = tokio::time::timeout(
            Duration::from_secs(2),
            odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None),
        )
        .await
        .expect("saturated inline permits must fall back to passthrough");
        let (mut output, backfill) = served(reply);
        assert_eq!(backfill, None);
        assert_eq!(collect_body(&mut output).await, data);
        assert_eq!(state.inflight_keys(), 1, "timed-out waiter must not strand a singleflight entry");
        assert!(rt.write_back.puts().is_empty(), "fallback must not start another inline pull");
        drop(held);
        assert_eq!(state.inflight_keys(), 0);
    }

    #[tokio::test]
    async fn odm_client_backpressure_and_trickle_cannot_retain_a_pull_slot() {
        for trickle in [false, true] {
            let rt = runtime("client-budget", PolicyConfig::default()).await;
            let state = rt.state("client-budget");
            let leader = match state.acquire_pull_slot(KEY).await.expect("leader") {
                PullSlot::Leader(leader) => leader,
                PullSlot::Follower(_) => panic!("fresh key must lead"),
            };
            let data = payload(4 * 1024 * 1024);
            let head = source_head(&data);
            let source: SourceBody = Box::pin(futures::stream::iter([Ok(Bytes::from(data.clone()))]));
            let (guarded, idle) = idle_guarded_body(source, Duration::from_secs(5));
            let (primary, secondary) = tee_reader_with_options(
                Box::pin(tokio_util::io::StreamReader::new(guarded)),
                ODM_INLINE_TEE_BUFFER_BYTES,
                TeeOptions {
                    drain_on_primary_drop: true,
                    max_drain_bytes: data.len(),
                },
            );
            let mut client =
                get_http_body(odm_inline_client_body(primary, Duration::from_millis(100), Duration::from_millis(250)));
            let commit_state = Arc::clone(&state);
            let commit = tokio::spawn(async move {
                let result = commit_inline(&commit_state, KEY, head, None, Box::pin(secondary.into_stream()), &idle).await;
                leader.complete(result.map(|outcome| PullOutcome {
                    etag: outcome.etag,
                    size: outcome.size,
                }));
            });
            let received = if trickle {
                let mut received = 0;
                // Progress is faster than the idle budget but cannot reset the absolute budget.
                while let Some(frame) = client.frame().await {
                    received += frame.expect("client chunk").into_data().expect("object data frame").len();
                    tokio::time::sleep(Duration::from_millis(40)).await;
                }
                received
            } else {
                0
            };
            tokio::time::timeout(Duration::from_secs(3), commit)
                .await
                .expect("client pacing cannot stall write-back")
                .expect("write-back task");
            assert_eq!(state.inflight_keys(), 0, "permit released while the unread response is still alive");
            assert_eq!(rt.write_back.puts()[0].1, data, "drain must preserve the entire source object");
            assert!(received < data.len(), "timed-out response must not pretend to deliver the full object");
            drop(client);
        }
    }

    #[tokio::test]
    async fn odm_get_inline_streams_to_client_and_commits_the_same_bytes() {
        let rt = runtime("b", PolicyConfig::default()).await;
        let state = rt.state("b");
        let data = payload(300 * 1024);
        let source = ScriptedSource::for_object(&data);

        let (mut output, backfill) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(backfill, None, "inline objects are stored by the tee, not queued");
        assert_eq!(output.dto.content_length, Some(data.len() as i64));
        assert_eq!(
            output.etag.as_ref().map(|tag| (tag.weak, tag.opaque.as_str())),
            Some((false, "b79ea70797fef4f144daad8687c5a2fd"))
        );
        assert_eq!(output.dto.content_type.as_deref(), Some("application/octet-stream"));
        assert_eq!(output.dto.cache_control.as_deref(), Some("max-age=60"));
        assert_eq!(output.dto.metadata.len(), 1);
        assert_eq!(output.dto.metadata.get("owner").map(String::as_str), Some("alice"));
        assert_eq!(output.dto.version_id, None, "no x-amz-version-id for a source answer");
        assert_eq!(output.dto.server_side_encryption, None);
        assert_eq!(output.dto.storage_class, None);
        assert_eq!(output.dto.checksum_sha256, None);
        assert_eq!(collect_body(&mut output).await, data, "the client receives the source bytes");

        let (request, stored) = rt.write_back.wait_for_put().await;
        assert_eq!(stored, data, "the local copy is the source bytes");
        assert_eq!(request.bucket, "b");
        assert_eq!(request.key, KEY);
        assert_eq!(request.head, source_head(&data));
        assert_eq!(request.tags, None, "copy_tags is off by default");
        assert_eq!(source.get_calls(), 1, "exactly one source GET");
        assert_eq!(source.head_calls(), 1);
        assert_eq!(source.tag_calls.load(Ordering::SeqCst), 0);

        // The leader released the key; the next miss would lead again.
        let deadline = Instant::now() + Duration::from_secs(5);
        while state.inflight_keys() != 0 {
            assert!(Instant::now() < deadline, "leader must release the key after the commit");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!(get_count(&state, OdmOutcome::SourceHit), 1);
        let snapshot = state.stats().snapshot(state.breaker().state());
        assert_eq!(snapshot.pulled_objects_total["inline"], 1);
        assert_eq!(snapshot.pulled_bytes_total, data.len() as u64);
        assert_eq!(snapshot.source_latency.count, 2, "HEAD and GET are both observed");
    }

    #[tokio::test]
    async fn odm_get_inline_copies_tags_when_configured() {
        let rt = runtime(
            "t",
            PolicyConfig {
                copy_tags: true,
                ..Default::default()
            },
        )
        .await;
        let state = rt.state("t");
        let data = payload(1024);
        let source = ScriptedSource::for_object(&data);

        let (mut output, _) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(collect_body(&mut output).await, data);
        let (request, _) = rt.write_back.wait_for_put().await;
        assert_eq!(request.tags, Some(HashMap::from([("team".to_string(), "docs".to_string())])));
        assert_eq!(source.tag_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn odm_get_inline_client_disconnect_still_stores_the_whole_object() {
        let rt = runtime("d", PolicyConfig::default()).await;
        let state = rt.state("d");
        let data = payload(4 * 1024 * 1024);
        let source = ScriptedSource::for_object(&data);

        let (mut output, _) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        let mut body = get_http_body(output.body.take().expect("body"));
        let mut received = 0usize;
        while received < data.len() / 10 {
            let chunk = body
                .frame()
                .await
                .expect("body chunk")
                .expect("body chunk")
                .into_data()
                .expect("object data frame");
            received += chunk.len();
        }
        drop(body);

        let (_, stored) = rt.write_back.wait_for_put().await;
        assert_eq!(stored, data, "the drain completes the local copy after the client left");
        assert_eq!(source.get_calls(), 1);
    }

    #[tokio::test]
    async fn odm_get_inline_write_back_failure_does_not_touch_the_client_stream() {
        let rt = runtime("f", PolicyConfig::default()).await;
        rt.write_back.fail_puts.store(true, Ordering::SeqCst);
        let state = rt.state("f");
        let data = payload(64 * 1024);
        let source = ScriptedSource::for_object(&data);

        let (mut output, _) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(collect_body(&mut output).await, data);

        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let snapshot = state.stats().snapshot(state.breaker().state());
            if snapshot.pull_failures_total["local_write"] == 1 {
                assert_eq!(snapshot.pulled_objects_total["inline"], 0);
                break;
            }
            assert!(Instant::now() < deadline, "write-back failure must be counted");
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(rt.write_back.puts().is_empty());
        // No retry: the next miss goes to the source again.
        assert!(matches!(rt.sys.resolve("f", KEY), Some(OdmLookup::Ready { .. })));
    }

    #[tokio::test]
    async fn odm_get_large_object_streams_through_and_queues_a_background_pull() {
        let rt = runtime(
            "l",
            PolicyConfig {
                inline_max_bytes: 1024,
                ..Default::default()
            },
        )
        .await;
        let state = rt.state("l");
        let data = payload(4096);
        let source = ScriptedSource::for_object(&data);

        let (mut output, backfill) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(backfill, Some(PullReason::LargeObject));
        assert_eq!(output.dto.content_length, Some(4096));
        assert_eq!(collect_body(&mut output).await, data);
        assert_eq!(source.ranges(), vec![None], "the whole object is streamed");
        assert_eq!(source.get_calls(), 1);
        assert_eq!(get_count(&state, OdmOutcome::SourceHit), 1);
        assert_eq!(state.inflight_keys(), 0, "passthrough never takes the singleflight slot");
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(rt.write_back.puts().is_empty(), "passthrough writes nothing inline");
    }

    #[tokio::test]
    async fn odm_get_range_streams_206_and_queues_per_policy() {
        let data = payload(10_000);
        let range = HTTPRangeSpec {
            is_suffix_length: false,
            start: 10,
            end: 19,
        };
        let slice = data[10..20].to_vec();
        let mut slice_head = source_head(&data);
        slice_head.size = 10;
        let script = || {
            ScriptedSource::new(
                vec![Ok(source_head(&data))],
                vec![Ok((slice_head.clone(), slice.clone(), Some("bytes 10-19/10000".to_string())))],
            )
        };

        let rt = runtime("r", PolicyConfig::default()).await;
        let state = rt.state("r");
        let source = script();
        let (mut output, backfill) =
            served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, Some(&range), None).await);
        assert_eq!(backfill, Some(PullReason::RangeGet), "serve_and_backfill queues the whole object");
        assert_eq!(output.dto.content_range.as_deref(), Some("bytes 10-19/10000"));
        assert_eq!(output.dto.content_length, Some(10));
        assert_eq!(collect_body(&mut output).await, slice);
        assert_eq!(source.ranges(), vec![Some((false, 10, 19))], "the Range is passed through");
        assert_eq!(source.get_calls(), 1);
        assert_eq!(state.inflight_keys(), 0);

        let rt = runtime(
            "o",
            PolicyConfig {
                range_get: RangeGetPolicy::ServeOnly,
                ..Default::default()
            },
        )
        .await;
        let state = rt.state("o");
        let source = script();
        let (_, backfill) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, Some(&range), None).await);
        assert_eq!(backfill, None, "serve_only never queues");
    }

    #[tokio::test]
    async fn odm_get_conditional_headers_are_answered_from_the_source_head() {
        let rt = runtime("c", PolicyConfig::default()).await;
        let state = rt.state("c");
        let data = payload(512);
        let etag = source_head(&data).etag.expect("etag");

        let head = source_head(&data);
        let source = ScriptedSource::new(
            vec![Ok(head.clone()), Ok(head.clone()), Ok(head.clone())],
            vec![Ok((head, data.clone(), None))],
        );
        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_str(&format!("\"{etag}\"")).unwrap());
        let err = failed(odm_get_from_source(&state, &source, &headers, KEY, None, None).await);
        assert_eq!(err.code(), &S3ErrorCode::NotModified);
        assert_eq!(source.head_calls(), 1);
        assert_eq!(source.get_calls(), 0, "a 304 never pulls");

        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_MATCH, HeaderValue::from_static("\"another-etag\""));
        let err = failed(odm_get_from_source(&state, &source, &headers, KEY, None, None).await);
        assert_eq!(err.code(), &S3ErrorCode::PreconditionFailed);
        assert_eq!(source.get_calls(), 0, "a 412 never pulls");
        assert_eq!(get_count(&state, OdmOutcome::SourceHit), 2);
        assert_eq!(state.inflight_keys(), 0);
        assert!(rt.write_back.puts().is_empty());

        let (mut output, _) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(
            collect_body(&mut output).await,
            data,
            "positive control still fetches the source representation"
        );
        assert_eq!(source.get_calls(), 1, "the same SourceClient counter observes the positive-control GET");
        assert_eq!(source.head_calls(), 3, "each conditional and ordinary request reads source metadata");
    }

    #[tokio::test]
    async fn odm_get_rechecks_conditions_against_the_get_representation() {
        for inline_max_bytes in [0, 1024] {
            for range in [
                None,
                Some(HTTPRangeSpec {
                    is_suffix_length: false,
                    start: 0,
                    end: 2,
                }),
            ] {
                let rt = runtime(
                    "changed-source",
                    PolicyConfig {
                        inline_max_bytes,
                        ..Default::default()
                    },
                )
                .await;
                let state = rt.state("changed-source");
                let before = source_head(b"before");
                let after = source_head(b"after!");
                let source = ScriptedSource::new(vec![Ok(before.clone())], vec![Ok((after, b"after!".to_vec(), None))]);
                let mut headers = HeaderMap::new();
                headers.insert(
                    http::header::IF_MATCH,
                    HeaderValue::from_str(&format!("\"{}\"", before.etag.expect("etag"))).expect("header"),
                );
                let error = failed(odm_get_from_source(&state, &source, &headers, KEY, range.as_ref(), None).await);
                assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
                assert_eq!(source.get_calls(), 1);
                assert_eq!(state.inflight_keys(), 0);
                assert!(rt.write_back.puts().is_empty(), "a failed condition must not start write-back");
            }
        }
    }

    #[tokio::test]
    async fn odm_get_missing_validators_cannot_bypass_a_condition() {
        for inline_max_bytes in [0, 1024] {
            let rt = runtime(
                "missing-validator",
                PolicyConfig {
                    inline_max_bytes,
                    ..Default::default()
                },
            )
            .await;
            let state = rt.state("missing-validator");
            let before = source_head(b"before");
            let after = SourceHead {
                size: 6,
                ..Default::default()
            };
            let source = ScriptedSource::new(vec![Ok(before.clone())], vec![Ok((after, b"after!".to_vec(), None))]);
            let mut headers = HeaderMap::new();
            headers.insert(
                http::header::IF_MATCH,
                HeaderValue::from_str(&format!("\"{}\"", before.etag.expect("etag"))).expect("header"),
            );
            let error = failed(odm_get_from_source(&state, &source, &headers, KEY, None, None).await);
            assert_eq!(error.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
            assert_eq!(error.message(), Some("missing_source_validator"));
            assert!(rt.write_back.puts().is_empty());
        }
    }

    #[tokio::test]
    async fn odm_get_source_not_found_is_404_and_negative_cached() {
        let rt = runtime("n", PolicyConfig::default()).await;
        let state = rt.state("n");
        let source = ScriptedSource::new(vec![Err(SourceError::NotFound)], vec![]);

        let err = failed(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(err.code(), &S3ErrorCode::NoSuchKey);
        assert_eq!(err.message(), Some("The specified key does not exist."));
        assert_eq!(get_count(&state, OdmOutcome::SourceMiss), 1);

        let err = fail(&rt.sys, "n");
        assert_eq!(err.code(), &S3ErrorCode::NoSuchKey);
        assert_eq!(err.message(), Some("The specified key does not exist."));
        assert_eq!(get_count(&state, OdmOutcome::NegativeCached), 1);
        assert_eq!(source.head_calls(), 1, "the negative cache stops the second miss");
        assert!(matches!(rt.sys.resolve("n", "other"), Some(OdmLookup::Ready { .. })));
    }

    #[tokio::test]
    async fn odm_get_unsupported_source_object_is_424() {
        let rt = runtime("s", PolicyConfig::default()).await;
        let state = rt.state("s");
        let source = ScriptedSource::new(
            vec![Err(SourceError::Unsupported(
                "source object is encrypted with SSE-C".to_string(),
            ))],
            vec![],
        );

        let err = failed(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.code(), &S3ErrorCode::Custom(ODM_SOURCE_UNAVAILABLE_CODE.into()));
        assert_eq!(err.message(), Some("unsupported"));
        assert_eq!(get_count(&state, OdmOutcome::Unsupported), 1);
        assert_eq!(source.get_calls(), 0);
    }

    #[tokio::test]
    async fn odm_get_source_errors_follow_policy_and_open_the_breaker() {
        let rt = runtime("e", PolicyConfig::default()).await;
        let state = rt.state("e");
        let source = ScriptedSource::new(vec![Err(SourceError::ServerError(503)), Err(SourceError::Timeout)], vec![]);
        let err = failed(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.message(), Some("server_error"));
        let err = failed(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(err.message(), Some("timeout"));
        assert_eq!(get_count(&state, OdmOutcome::SourceError), 2);

        // A GET whose body fetch fails is a source error too, and releases the slot.
        let data = payload(64);
        let source = ScriptedSource::new(vec![Ok(source_head(&data))], vec![Err(SourceError::AccessDenied)]);
        let err = failed(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(err.message(), Some("access_denied"));
        assert_eq!(state.inflight_keys(), 0, "a failed leader releases the key");

        let hidden = runtime(
            "h",
            PolicyConfig {
                source_error: SourceErrorPolicy::NotFound,
                ..Default::default()
            },
        )
        .await;
        let hidden_state = hidden.state("h");
        let source = ScriptedSource::new(vec![Err(SourceError::ServerError(503))], vec![]);
        let err = failed(odm_get_from_source(&hidden_state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(err.code(), &S3ErrorCode::NoSuchKey);

        let breaker = runtime("k", PolicyConfig::default()).await;
        let source = ScriptedSource::new(
            (0..BREAKER_FAILURE_THRESHOLD)
                .map(|_| Err(SourceError::ServerError(503)))
                .collect(),
            vec![],
        );
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            let state = consult(&breaker.sys, "k");
            let _ = failed(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        }
        let state = breaker.state("k");
        assert_eq!(state.breaker().state(), BreakerState::Open);
        let err = fail(&breaker.sys, "k");
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY), "breaker open propagates");
        assert_eq!(err.message(), Some("breaker_open"));
        assert_eq!(get_count(&state, OdmOutcome::BreakerOpen), 1);
    }

    #[tokio::test]
    async fn odm_get_verdict_reports_an_unusable_client() {
        let sys = OnDemandMigrationSys::new();
        sys.set_module_enabled(true);
        let mut config = odm_config(PolicyConfig::default());
        config.source.credentials = None;
        sys.apply("a", Some(&config)).await;
        let lookup = sys.resolve("a", KEY).expect("bucket is configured");
        assert!(matches!(
            &lookup,
            OdmLookup::Unavailable {
                error: OdmStateError::AnonymousUnsupported,
                ..
            }
        ));
        let err = fail(&sys, "a");
        assert_eq!(err.status_code(), Some(StatusCode::FAILED_DEPENDENCY));
        assert_eq!(err.message(), Some("unsupported"));
    }

    #[tokio::test]
    async fn odm_get_follower_rereads_local_after_the_leader_commits() {
        let rt = runtime("g", PolicyConfig::default()).await;
        let state = rt.state("g");
        let data = payload(256);
        let leader = match state.acquire_pull_slot(KEY).await.expect("slot") {
            PullSlot::Leader(leader) => leader,
            PullSlot::Follower(_) => panic!("first caller leads"),
        };
        let source = ScriptedSource::for_object(&data);
        let headers = HeaderMap::new();

        let follower = odm_get_from_source(&state, &source, &headers, KEY, None, None);
        let release = async {
            tokio::time::sleep(Duration::from_millis(50)).await;
            leader.complete(Ok(PullOutcome {
                etag: source_head(&data).etag,
                size: data.len() as u64,
            }));
        };
        let (reply, ()) = tokio::join!(follower, release);
        assert!(matches!(reply, OdmGetReply::RetryLocal));
        assert_eq!(source.head_calls(), 1, "the follower still validates the miss against the source HEAD");
        assert_eq!(source.get_calls(), 0, "the follower never pulls");
        assert_eq!(get_count(&state, OdmOutcome::SourceHit), 1);
        assert!(rt.write_back.puts().is_empty());
    }

    #[tokio::test]
    async fn odm_get_follower_degrades_to_passthrough_on_timeout_or_leader_failure() {
        let mut policy = PolicyConfig::default();
        policy.source_timeout.first_byte_ms = 100;
        let rt = runtime("w", policy).await;
        let state = rt.state("w");
        let data = payload(256);
        let leader = match state.acquire_pull_slot(KEY).await.expect("slot") {
            PullSlot::Leader(leader) => leader,
            PullSlot::Follower(_) => panic!("first caller leads"),
        };

        let source = ScriptedSource::for_object(&data);
        let (mut output, backfill) = served(odm_get_from_source(&state, &source, &HeaderMap::new(), KEY, None, None).await);
        assert_eq!(backfill, None, "a degraded follower does not queue; the leader stores the object");
        assert_eq!(collect_body(&mut output).await, data);
        assert_eq!(source.get_calls(), 1);

        // A leader that fails while the follower waits: the follower streams
        // through on its own instead of re-reading local.
        let source = ScriptedSource::for_object(&data);
        let headers = HeaderMap::new();
        let follower = odm_get_from_source(&state, &source, &headers, KEY, None, None);
        let fail_leader = async {
            tokio::time::sleep(Duration::from_millis(20)).await;
            leader.complete(Err(PullError::canceled("scripted leader failure")));
        };
        let (reply, ()) = tokio::join!(follower, fail_leader);
        let (mut output, backfill) = served(reply);
        assert_eq!(backfill, None);
        assert_eq!(collect_body(&mut output).await, data);
        assert_eq!(source.get_calls(), 1);
        assert!(rt.write_back.puts().is_empty(), "followers never write back");
    }

    #[tokio::test]
    async fn odm_get_concurrent_misses_pull_once() {
        let rt = runtime("p", PolicyConfig::default()).await;
        let state = rt.state("p");
        let data = payload(128 * 1024);
        let source = Arc::new(ScriptedSource::new(
            (0..32).map(|_| Ok(source_head(&data))).collect(),
            vec![Ok((source_head(&data), data.clone(), None))],
        ));

        let mut tasks = Vec::new();
        for _ in 0..32 {
            let state = Arc::clone(&state);
            let source = Arc::clone(&source);
            tasks.push(tokio::spawn(async move {
                odm_get_from_source(&state, source.as_ref(), &HeaderMap::new(), KEY, None, None).await
            }));
        }
        let mut leaders = 0;
        let mut followers = 0;
        for task in tasks {
            match task.await.expect("task") {
                OdmGetReply::Served { mut output, backfill } => {
                    assert_eq!(backfill, None);
                    assert_eq!(collect_body(&mut output).await, data);
                    leaders += 1;
                }
                OdmGetReply::RetryLocal => followers += 1,
                OdmGetReply::Error(err) => panic!("unexpected error {err:?}"),
            }
        }
        assert_eq!(leaders, 1, "exactly one caller streams from the source");
        assert_eq!(followers, 31);
        assert_eq!(source.get_calls(), 1);
        let (_, stored) = rt.write_back.wait_for_put().await;
        assert_eq!(stored, data);
        assert_eq!(rt.write_back.puts().len(), 1, "exactly one local commit");
    }
}

#[cfg(test)]
#[path = "get_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "get_response_test.rs"]
mod response_tests;
