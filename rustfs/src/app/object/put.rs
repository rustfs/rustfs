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

//! PutObject write path: body admission, eager commit, zero-copy tuning.

use super::put_input::{PutObjectWriteInput, PutObjectWriteOutput};
use super::request_body::UploadChunks;
use super::*;
use crate::app::RequestEnvelope;
use crate::app::storage_api::object_usecase::contract::http::HTTPPreconditions;
use crate::app::storage_api::object_usecase::sse::resolve_bucket_object_lock_config_state;
use futures::FutureExt;
use rustfs_gateway_stream::Body as NativeBody;
use rustfs_rio::SharedTrailerSource;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, StdError};

use crate::auth::{RUSTFS_MAX_CONTENT_LENGTH_QUERY, parse_presigned_put_max_content_length};
use crate::error::UploadLimitExceeded;
use http::HeaderName;
static PUT_FAILURE_LOGS: rustfs_utils::LogThrottle = rustfs_utils::LogThrottle::new(5_000);

#[cfg(test)]
#[derive(Clone, Copy, PartialEq)]
enum PutStorageTestStage {
    DefaultSse,
    Prelookup,
    Commit,
}

#[cfg(test)]
tokio::task_local! {
    static PUT_STORAGE_TEST_FAILURE: (PutStorageTestStage, StorageError);
    static PUT_STORAGE_TEST_COMPLETION: std::cell::Cell<Option<crate::app::storage_api::object_usecase::WriteCompletion>>;
}

#[cfg(test)]
fn injected_put_storage_failure(stage: PutStorageTestStage) -> Option<StorageError> {
    PUT_STORAGE_TEST_FAILURE
        .try_with(|(configured_stage, error)| (*configured_stage == stage).then(|| error.clone()))
        .ok()
        .flatten()
}

const DEFAULT_PUT_LARGE_CONCURRENCY_TUNING_MIN_SIZE_BYTES: i64 = 32 * 1024 * 1024;

const ENV_ZERO_COPY_EAGER_PUT_MAX_SIZE_BYTES: &str = "RUSTFS_ZERO_COPY_EAGER_PUT_MAX_SIZE_BYTES";

/// Maximum body size materialized by the ordinary eager PUT path.
///
/// Bodies above this boundary stay streaming so a 1 MiB request does not
/// reserve a full request-sized buffer while the EC writer is consuming it.
/// The environment override keeps the boundary reversible for workload A/B
/// tests and for deployments whose measured workload favors eager ingestion.
const ENV_SMALL_EAGER_PUT_MAX_SIZE_BYTES: &str = "RUSTFS_SMALL_EAGER_PUT_MAX_SIZE_BYTES";

const DEFAULT_ZERO_COPY_EAGER_PUT_MAX_SIZE_BYTES: usize = 16 * 1024 * 1024;

const DEFAULT_SMALL_EAGER_PUT_MAX_SIZE_BYTES: usize = 512 * 1024;

/// Keep the eager buffer bounded as concurrent PUTs rise. The thresholds are
/// deliberately conservative: tiny objects remain eager, while bursty
/// traffic sheds larger per-request allocations before memory pressure builds.
const SMALL_EAGER_CONCURRENCY_SOFT_LIMIT: usize = 64;
const SMALL_EAGER_CONCURRENCY_HARD_LIMIT: usize = 128;
const MIN_DYNAMIC_SMALL_EAGER_PUT_MAX_SIZE_BYTES: i64 = 128 * 1024;

// Keep bounded conditional writes eager through the historical 1 MiB boundary
// so the old object remains readable until the replacement body is complete.
const CONDITIONAL_SMALL_EAGER_PUT_MAX_SIZE_BYTES: i64 = 1024 * 1024;

const PUT_EAGER_STATUS_ELIGIBLE: &str = "eligible";

const PUT_EAGER_STATUS_EXTRACT: &str = "extract";

const PUT_EAGER_STATUS_COMPRESSED: &str = "compressed";

const PUT_EAGER_STATUS_ENCRYPTED: &str = "encrypted";

const PUT_EAGER_STATUS_INVALID_SIZE: &str = "invalid_size";

const PUT_EAGER_STATUS_ABOVE_EAGER_MAX: &str = "above_eager_max";

const PUT_EAGER_STATUS_ZERO_COPY_INELIGIBLE: &str = "zero_copy_ineligible";

const PUT_EAGER_STATUS_AWS_CHUNKED_MISSING_DECODED_LENGTH: &str = "aws_chunked_missing_decoded_length";

static CACHED_ZERO_COPY_EAGER_PUT_MAX_SIZE_BYTES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();

static CACHED_SMALL_EAGER_PUT_MAX_SIZE_BYTES: std::sync::OnceLock<usize> = std::sync::OnceLock::new();

const EVENT_PUT_OBJECT_STORE_INFLIGHT_SLOW: &str = "put_object_store_inflight_slow";

const EVENT_PUT_OBJECT_STORE_RETURNED: &str = "put_object_store_returned";
const EVENT_PUT_OBJECT_REQUEST_COMPLETED: &str = "put_object_request_completed";

const EVENT_PUT_OBJECT_COMMIT_OWNER_DEADLINE: &str = "put_object_commit_owner_deadline";

const PUT_OBJECT_STORE_WARN_THRESHOLD: Duration = Duration::from_secs(5);

// Eager PUT bodies are fully materialized before the storage owner starts. On
// request cancellation, keep the commit/publication tail alive briefly, then
// request pre-commit rollback and await cleanup so its write-health guard is
// reaped without abandoning staged shards.
const EAGER_PUT_COMMIT_CANCELLATION_GRACE: Duration =
    Duration::from_secs(rustfs_config::DEFAULT_DRIVE_MAX_TIMEOUT_DURATION_SECS * 4);

/// Resolve the authoritative object length that bucket-quota admission (and downstream sizing) must use.
///
/// `Content-Encoding: aws-chunked` alone only *declares* the encoding; whether the body actually arrived chunk-framed is signalled by a `STREAMING-*` `x-amz-content-sha256`, and the S3 auth layer both requires `x-amz-decoded-content-length` for those requests and hands the body down already de-framed. So when a decoded length is present it is authoritative (the wire `Content-Length` counts chunk framing and would overcount); a framed body without a decoded length is rejected rather than falling back to the framed wire length. A declared-only aws-chunked request (issue #1857 clients) carries an unframed body, so its wire `Content-Length` is the authoritative size, exactly as for a plain PUT. A negative or otherwise unknown length is rejected so it can never be reinterpreted as an enormous unsigned size downstream.
fn resolve_put_object_authoritative_size(headers: &HeaderMap, content_length: Option<i64>) -> S3Result<i64> {
    let decoded_content_length = decoded_content_length_from_headers(headers)?;
    let aws_chunked = request_uses_aws_chunked(headers) || request_body_is_aws_chunked_framed(headers);
    let size = match (aws_chunked, decoded_content_length, content_length) {
        (true, Some(decoded), _) => Some(decoded),
        // Declared aws-chunked without a streaming payload: the body is not framed (the auth
        // layer only de-frames STREAMING-* payloads, which always carry a decoded length), so
        // the wire Content-Length is the real object size.
        (true, None, raw) if !request_body_is_aws_chunked_framed(headers) => raw,
        (true, None, _) => None,
        (false, decoded, raw) => raw.or(decoded),
    };

    size.filter(|&size| size >= 0)
        .ok_or_else(|| S3Error::with_default_message(S3ErrorCode::UnexpectedContent))
}

/// Reject a declared upload length above the single-request ceiling
/// ([`rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE`]) with `EntityTooLarge`.
///
/// Applies to `PutObject` and `UploadPart`. A negative or unknown length is
/// left to the caller's existing validation.
pub(crate) fn reject_oversize_single_upload(size: i64) -> rustfs_s3_types::S3Result<()> {
    if u64::try_from(size).is_ok_and(|size| size > rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE) {
        return Err(S3Error::with_message(
            S3ErrorCode::EntityTooLarge,
            ApiError::error_code_to_message(&S3ErrorCode::EntityTooLarge),
        ));
    }
    Ok(())
}

/// Resolve the S3 request-body inter-chunk read timeout from the environment.
///
/// Zero disables inactivity detection; the independent minimum-progress
/// policy still bounds uploads that retain scarce resources.
pub(crate) fn put_object_body_read_timeout() -> Duration {
    Duration::from_secs(rustfs_utils::get_env_u64(
        rustfs_config::ENV_HTTP_REQUEST_BODY_READ_TIMEOUT,
        rustfs_config::DEFAULT_HTTP_REQUEST_BODY_READ_TIMEOUT,
    ))
}

/// Enforces a maximum size on the decoded request entity while preserving the
/// streaming behavior of the underlying S3 body.
struct MaxContentLengthStream<S> {
    inner: S,
    limit: u64,
    received: u64,
    exceeded: bool,
}

impl<S: Stream<Item = Result<Bytes, StdError>> + Unpin> Stream for MaxContentLengthStream<S> {
    type Item = Result<Bytes, StdError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();
        if this.exceeded {
            return Poll::Ready(None);
        }

        match Pin::new(&mut this.inner).poll_next(cx) {
            Poll::Ready(Some(Ok(chunk))) => {
                let chunk_len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                let exceeds = this.received > this.limit || chunk_len > this.limit.saturating_sub(this.received);
                if exceeds {
                    this.exceeded = true;
                    return Poll::Ready(Some(Err(Box::new(UploadLimitExceeded { limit: this.limit }))));
                }

                this.received = this.received.saturating_add(chunk_len);
                Poll::Ready(Some(Ok(chunk)))
            }
            other => other,
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = usize::try_from(self.limit.saturating_sub(self.received)).unwrap_or(usize::MAX);
        let (lower, upper) = self.inner.size_hint();
        (lower.min(remaining), upper.map(|upper| upper.min(remaining)))
    }
}

pub(super) struct PooledBufferReader {
    buffer: PooledBuffer,
    len: usize,
    pos: usize,
}

impl PooledBufferReader {
    pub(super) fn new(buffer: PooledBuffer, len: usize) -> Self {
        Self { buffer, len, pos: 0 }
    }
}

impl AsyncRead for PooledBufferReader {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if self.pos >= self.len {
            return Poll::Ready(Ok(()));
        }

        let remaining = self.len - self.pos;
        let to_read = remaining.min(buf.remaining());
        buf.put_slice(&self.buffer[self.pos..self.pos + to_read]);
        self.pos += to_read;

        Poll::Ready(Ok(()))
    }
}

struct ChunkedBytesReader {
    chunks: std::collections::VecDeque<Bytes>,
}

impl ChunkedBytesReader {
    fn new(chunks: Vec<Bytes>) -> Self {
        Self { chunks: chunks.into() }
    }
}

impl AsyncRead for ChunkedBytesReader {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        // The full body is already available. Keep reference-count updates
        // out of the copy loop and release each completed batch together.
        let mut consumed = 0;
        for chunk in &mut self.chunks {
            if buf.remaining() == 0 {
                break;
            }
            if chunk.len() > buf.remaining() {
                let take = buf.remaining();
                buf.put_slice(&chunk[..take]);
                bytes::Buf::advance(chunk, take);
                break;
            }
            buf.put_slice(chunk);
            consumed += 1;
        }
        self.chunks.drain(..consumed);
        Poll::Ready(Ok(()))
    }
}

/// Determine if zero-copy write should be used for this PutObject operation.
///
/// Zero-copy is beneficial for large objects without encryption or compression.
///
/// # Arguments
///
/// * `size` - Object size in bytes
/// * `headers` - HTTP headers (to check for encryption/compression)
///
/// # Returns
///
/// `true` if zero-copy should be used, `false` otherwise
fn should_use_zero_copy(size: i64, headers: &HeaderMap) -> bool {
    // Only use zero-copy for objects larger than 1MB
    const ZERO_COPY_MIN_SIZE: i64 = 1024 * 1024;

    if size <= ZERO_COPY_MIN_SIZE {
        return false;
    }

    // Don't use zero-copy if encryption is requested
    if headers.get(AMZ_SERVER_SIDE_ENCRYPTION).is_some()
        || headers.get(AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM).is_some()
        || headers.get(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID).is_some()
    {
        return false;
    }

    // Don't use zero-copy if compression is likely (compressible content types)
    // The compression check happens later in the flow
    if let Some(content_type) = headers.get(CONTENT_TYPE)
        && let Ok(ct) = content_type.to_str()
    {
        // Skip zero-copy for easily compressible content types
        // since compression will be applied
        let compressible_types = [
            "text/plain",
            "text/html",
            "text/css",
            "text/javascript",
            "application/javascript",
            "application/json",
            "application/xml",
            "text/xml",
        ];
        for ct_type in compressible_types {
            if ct.contains(ct_type) {
                return false;
            }
        }
    }

    true
}

#[cfg(test)]
fn should_use_zero_copy_eager_put_path(
    size: i64,
    headers: &HeaderMap,
    server_side_encryption_requested: bool,
    should_compress: bool,
    is_extract: bool,
) -> bool {
    zero_copy_eager_put_path_status(size, headers, server_side_encryption_requested, should_compress, is_extract)
        == PUT_EAGER_STATUS_ELIGIBLE
}

fn zero_copy_eager_put_path_status(
    size: i64,
    headers: &HeaderMap,
    server_side_encryption_requested: bool,
    should_compress: bool,
    is_extract: bool,
) -> &'static str {
    zero_copy_eager_put_path_status_with_max_size(
        size,
        headers,
        server_side_encryption_requested,
        should_compress,
        is_extract,
        zero_copy_eager_put_max_size_bytes(),
    )
}

fn zero_copy_eager_put_path_status_with_max_size(
    size: i64,
    headers: &HeaderMap,
    server_side_encryption_requested: bool,
    should_compress: bool,
    is_extract: bool,
    max_size: i64,
) -> &'static str {
    if is_extract {
        return PUT_EAGER_STATUS_EXTRACT;
    }
    if should_compress {
        return PUT_EAGER_STATUS_COMPRESSED;
    }
    if server_side_encryption_requested {
        return PUT_EAGER_STATUS_ENCRYPTED;
    }

    if size <= 0 {
        return PUT_EAGER_STATUS_INVALID_SIZE;
    }
    if size > max_size {
        return PUT_EAGER_STATUS_ABOVE_EAGER_MAX;
    }

    if !should_use_zero_copy(size, headers) {
        return PUT_EAGER_STATUS_ZERO_COPY_INELIGIBLE;
    }

    if request_uses_aws_chunked(headers) && decoded_content_length_from_headers(headers).ok().flatten().is_none() {
        return PUT_EAGER_STATUS_AWS_CHUNKED_MISSING_DECODED_LENGTH;
    }

    PUT_EAGER_STATUS_ELIGIBLE
}

fn zero_copy_eager_put_max_size_bytes() -> i64 {
    let configured = *CACHED_ZERO_COPY_EAGER_PUT_MAX_SIZE_BYTES.get_or_init(|| {
        rustfs_utils::get_env_usize(ENV_ZERO_COPY_EAGER_PUT_MAX_SIZE_BYTES, DEFAULT_ZERO_COPY_EAGER_PUT_MAX_SIZE_BYTES)
    });
    i64::try_from(configured).unwrap_or(i64::MAX)
}

#[cfg(test)]
fn should_use_small_eager_put_path(
    size: i64,
    headers: &HeaderMap,
    server_side_encryption_requested: bool,
    should_compress: bool,
    is_extract: bool,
) -> bool {
    should_use_small_eager_put_path_with_max_size(
        size,
        headers,
        server_side_encryption_requested,
        should_compress,
        is_extract,
        small_eager_put_max_size_bytes(),
    )
}

fn should_use_small_eager_put_path_with_max_size(
    size: i64,
    headers: &HeaderMap,
    server_side_encryption_requested: bool,
    should_compress: bool,
    is_extract: bool,
    max_size: i64,
) -> bool {
    if is_extract || should_compress || server_side_encryption_requested {
        return false;
    }

    let has_conditional_write = [http::header::IF_MATCH, http::header::IF_NONE_MATCH]
        .into_iter()
        .filter_map(|name| headers.get(name))
        .filter_map(|value| value.to_str().ok())
        .any(|value| !value.trim().is_empty());
    let max_size = if has_conditional_write {
        max_size.max(CONDITIONAL_SMALL_EAGER_PUT_MAX_SIZE_BYTES)
    } else {
        max_size
    };

    if size <= 0 || size > max_size {
        return false;
    }

    if has_put_sse_request_headers(headers) {
        return false;
    }

    if request_uses_aws_chunked(headers) && decoded_content_length_from_headers(headers).ok().flatten().is_none() {
        return false;
    }

    true
}

fn small_eager_put_max_size_bytes() -> i64 {
    let configured = *CACHED_SMALL_EAGER_PUT_MAX_SIZE_BYTES
        .get_or_init(|| rustfs_utils::get_env_usize(ENV_SMALL_EAGER_PUT_MAX_SIZE_BYTES, DEFAULT_SMALL_EAGER_PUT_MAX_SIZE_BYTES));
    i64::try_from(configured).unwrap_or(i64::MAX)
}

fn dynamic_small_eager_put_max_size_bytes(concurrent_put_requests: usize) -> i64 {
    let configured = small_eager_put_max_size_bytes();
    if configured <= MIN_DYNAMIC_SMALL_EAGER_PUT_MAX_SIZE_BYTES {
        return configured;
    }
    let adjusted = if concurrent_put_requests > SMALL_EAGER_CONCURRENCY_HARD_LIMIT {
        configured / 4
    } else if concurrent_put_requests > SMALL_EAGER_CONCURRENCY_SOFT_LIMIT {
        configured / 2
    } else {
        configured
    };

    adjusted.max(MIN_DYNAMIC_SMALL_EAGER_PUT_MAX_SIZE_BYTES)
}

#[cfg(test)]
fn select_put_path(
    size: i64,
    headers: &HeaderMap,
    server_side_encryption_requested: bool,
    should_compress: bool,
    is_extract: bool,
) -> (&'static str, &'static str, bool, bool) {
    select_put_path_with_concurrency(size, headers, server_side_encryption_requested, should_compress, is_extract, 0)
}

fn select_put_path_with_concurrency(
    size: i64,
    headers: &HeaderMap,
    server_side_encryption_requested: bool,
    should_compress: bool,
    is_extract: bool,
    concurrent_put_requests: usize,
) -> (&'static str, &'static str, bool, bool) {
    let use_empty_or_small_eager_put_path = size == 0
        || should_use_small_eager_put_path_with_max_size(
            size,
            headers,
            server_side_encryption_requested,
            should_compress,
            is_extract,
            dynamic_small_eager_put_max_size_bytes(concurrent_put_requests),
        );
    let zero_copy_eager_put_path_status =
        zero_copy_eager_put_path_status(size, headers, server_side_encryption_requested, should_compress, is_extract);
    let use_zero_copy_eager_put_path = zero_copy_eager_put_path_status == PUT_EAGER_STATUS_ELIGIBLE;
    let put_path = if should_compress {
        "stream_compressed"
    } else if use_zero_copy_eager_put_path {
        "zero_copy_eager"
    } else if use_empty_or_small_eager_put_path {
        "small_eager"
    } else {
        "streaming"
    };

    (
        put_path,
        zero_copy_eager_put_path_status,
        use_zero_copy_eager_put_path,
        use_empty_or_small_eager_put_path,
    )
}

/// Objects at or below this size bypass BytesPool and use direct allocation.
/// This avoids Small-tier Mutex contention under high concurrency for tiny objects
/// where the allocation cost is negligible (≤4KiB memcpy).
const POOL_BYPASS_MAX_SIZE: usize = 4 * 1024;

pub(super) async fn read_small_put_body_into<R, B>(body: &mut R, buf: &mut B, size: usize) -> rustfs_s3_types::S3Result<()>
where
    R: AsyncRead + Unpin,
    B: bytes::BufMut,
{
    let mut filled = 0;

    while filled < size {
        let mut remaining = (&mut *buf).limit(size - filled);
        let read = tokio::io::AsyncReadExt::read_buf(&mut *body, &mut remaining)
            .await
            .map_err(ApiError::from)?;
        if read == 0 {
            return Err(rustfs_s3_types::s3_error!(IncompleteBody));
        }
        filled += read;
    }

    let mut extra = [0u8; 1];
    let extra_read = tokio::io::AsyncReadExt::read(&mut *body, &mut extra)
        .await
        .map_err(ApiError::from)?;
    if extra_read != 0 {
        return Err(rustfs_s3_types::s3_error!(UnexpectedContent));
    }

    Ok(())
}

async fn read_small_put_body_exact_pooled<R>(
    mut body: R,
    size: usize,
    pool: &BytesPool,
) -> rustfs_s3_types::S3Result<PooledBuffer>
where
    R: AsyncRead + Unpin,
{
    // A stalled body cannot pin pool capacity (the progress floor expires it),
    // so a full pool is a burst, not an attack: hand out an unpooled buffer
    // rather than refusing the upload.
    let mut buf = pool.try_acquire_buffer(size).unwrap_or_else(|| PooledBuffer::unpooled(size));
    read_small_put_body_into(&mut body, &mut *buf, size).await?;
    Ok(buf)
}

/// Read small PUT body into a directly-allocated buffer, bypassing BytesPool.
/// Used for objects ≤4KiB where pool contention under high concurrency
/// outweighs the allocation cost.
async fn read_small_put_body_exact_direct<R>(mut body: R, size: usize) -> rustfs_s3_types::S3Result<std::io::Cursor<Vec<u8>>>
where
    R: AsyncRead + Unpin,
{
    let mut buf = Vec::with_capacity(size);
    read_small_put_body_into(&mut body, &mut buf, size).await?;
    Ok(std::io::Cursor::new(buf))
}

// Frames retained by an eager reader or cache may outlive the next RDMA reservation.
fn retained_put_frame(frame: Bytes, release_staging: bool) -> Bytes {
    if release_staging {
        Bytes::copy_from_slice(&frame)
    } else {
        frame
    }
}

async fn read_zero_copy_put_body_exact<S, E>(
    mut body: S,
    size: usize,
    registered_body: bool,
) -> rustfs_s3_types::S3Result<ChunkedBytesReader>
where
    S: futures::Stream<Item = std::result::Result<Bytes, E>> + Unpin,
    E: Into<StdError>,
{
    let mut chunks = Vec::new();
    let mut filled = 0usize;

    while filled < size {
        let Some(chunk) = body.next().await else {
            return Err(rustfs_s3_types::s3_error!(IncompleteBody));
        };
        let chunk = chunk.map_err(|err| ApiError::from(s3s_body_error_to_io(err.into())))?;
        if chunk.is_empty() {
            continue;
        }
        if filled.saturating_add(chunk.len()) > size {
            return Err(rustfs_s3_types::s3_error!(UnexpectedContent));
        }

        rustfs_io_metrics::record_zero_copy_buffer_operation("put_chunk", chunk.len());
        filled += chunk.len();
        let release_staging = registered_body && chunk.len() < size;
        chunks.push(retained_put_frame(chunk, release_staging));
    }

    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|err| ApiError::from(s3s_body_error_to_io(err.into())))?;
        if !chunk.is_empty() {
            return Err(rustfs_s3_types::s3_error!(UnexpectedContent));
        }
    }

    Ok(ChunkedBytesReader::new(chunks))
}

#[derive(Default)]
pub(super) struct PutObjectChecksums {
    pub(super) crc32: Option<String>,
    pub(super) crc32c: Option<String>,
    pub(super) sha1: Option<String>,
    pub(super) sha256: Option<String>,
    pub(super) crc64nvme: Option<String>,
}

struct PutObjectCommitResult {
    obj_info: ObjectInfo,
    put_versioned: bool,
}

struct EagerPutCommitOwner<T: Send + 'static> {
    task: Option<tokio::task::JoinHandle<T>>,
    cancellation: tokio_util::sync::CancellationToken,
    cancellation_grace: Duration,
}

impl<T: Send + 'static> EagerPutCommitOwner<T> {
    fn new(
        task: tokio::task::JoinHandle<T>,
        cancellation: tokio_util::sync::CancellationToken,
        cancellation_grace: Duration,
    ) -> Self {
        Self {
            task: Some(task),
            cancellation,
            cancellation_grace,
        }
    }

    async fn join(mut self) -> Result<T, tokio::task::JoinError> {
        let result = self.task.as_mut().expect("eager PUT commit owner task must be present").await;
        self.task = None;
        result
    }
}

impl<T: Send + 'static> Drop for EagerPutCommitOwner<T> {
    fn drop(&mut self) {
        let Some(mut task) = self.task.take() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            task.abort();
            return;
        }
        let cancellation = self.cancellation.clone();
        let cancellation_grace = self.cancellation_grace;
        spawn_traced(async move {
            if tokio::time::timeout(cancellation_grace, &mut task).await.is_err() {
                cancellation.cancel();
                metrics::counter!("rustfs_put_commit_owner_deadline_total", "put_path" => "eager").increment(1);
                warn!(
                    target: "rustfs::app::object_usecase",
                    event = EVENT_PUT_OBJECT_COMMIT_OWNER_DEADLINE,
                    component = LOG_COMPONENT_APP,
                    subsystem = LOG_SUBSYSTEM_OBJECT,
                    state = "cancellation_requested",
                    cancellation_grace_ms = cancellation_grace.as_millis() as u64,
                    "cancelled eager PutObject commit owner exceeded its grace period and requested storage cleanup"
                );
                let _ = task.await;
            }
        });
    }
}

#[cfg(test)]
type PutPostStoreTestHook = (String, Arc<tokio::sync::Barrier>, Arc<tokio::sync::Barrier>);

#[cfg(test)]
static PUT_POST_STORE_TEST_HOOK: OnceLock<Mutex<Option<PutPostStoreTestHook>>> = OnceLock::new();

#[cfg(test)]
fn install_put_post_store_test_hook(bucket: String, entered: Arc<tokio::sync::Barrier>, resume: Arc<tokio::sync::Barrier>) {
    *PUT_POST_STORE_TEST_HOOK
        .get_or_init(|| Mutex::new(None))
        .lock()
        .expect("PUT post-store test hook lock should not be poisoned") = Some((bucket, entered, resume));
}

#[cfg(test)]
async fn wait_for_put_post_store_test_hook(bucket: &str) {
    let hook = {
        let mut slot = PUT_POST_STORE_TEST_HOOK
            .get_or_init(|| Mutex::new(None))
            .lock()
            .expect("PUT post-store test hook lock should not be poisoned");
        if slot.as_ref().is_some_and(|(expected_bucket, _, _)| expected_bucket == bucket) {
            slot.take()
        } else {
            None
        }
    };
    if let Some((_bucket, entered, resume)) = hook {
        entered.wait().await;
        resume.wait().await;
    }
}

pub(super) fn apply_put_request_metadata_native(
    metadata: &mut HashMap<String, String>,
    headers: &HeaderMap,
    object_name: &str,
    content: PutObjectContentInput,
) -> S3Result<()> {
    let PutObjectContentInput {
        cache_control,
        content_disposition,
        content_encoding,
        content_language,
        content_type,
        expires,
        website_redirect_location,
        tagging,
        storage_class,
    } = content;
    namespace_reserved_user_metadata(metadata);
    let expires = parse_expires_header(expires.as_deref())?;
    apply_standard_object_metadata(
        metadata,
        cache_control.as_deref(),
        content_disposition.as_deref(),
        content_encoding.as_deref(),
        content_language.as_deref(),
        content_type.as_deref(),
        expires.as_ref(),
        website_redirect_location.as_deref(),
    )?;
    if let Some(tags) = tagging {
        metadata.insert(AMZ_OBJECT_TAGGING.to_owned(), tags);
    }
    if let Some(storage_class) = storage_class {
        metadata.insert(AMZ_STORAGE_CLASS.to_string(), storage_class.as_str().to_string());
    }

    extract_metadata_from_mime_with_object_name(headers, metadata, true, Some(object_name));
    Ok(())
}

/// Read the block-size hint from the raw request metadata without losing
/// duplicate headers.  Once rollout is enabled and fleet-confirmed, multiple
/// values or case-variant metadata names are rejected before the body is read.
fn extract_ec_block_size_hint(headers: &HeaderMap, metadata: Option<&HashMap<String, String>>) -> S3Result<Option<String>> {
    let enabled = rustfs_utils::get_env_bool(
        rustfs_config::ENV_EC_BLOCK_SIZE_HINT_ENABLE,
        rustfs_config::DEFAULT_EC_BLOCK_SIZE_HINT_ENABLE,
    );
    let fleet_confirmed = rustfs_utils::get_env_bool(
        rustfs_config::ENV_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED,
        rustfs_config::DEFAULT_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED,
    );
    let strict = enabled && fleet_confirmed;
    let header_name = HeaderName::from_static("x-amz-meta-rustfs-ec-block-size-hint");
    let raw_values = headers
        .get_all(header_name)
        .iter()
        .map(|value| {
            if strict {
                value.to_str().map(str::to_owned).map_err(|_| {
                    S3Error::with_message(
                        S3ErrorCode::InvalidArgument,
                        "rustfs-ec-block-size-hint must be ASCII decimal digits".to_string(),
                    )
                })
            } else {
                Ok(String::from_utf8_lossy(value.as_bytes()).into_owned())
            }
        })
        .collect::<Result<Vec<_>, _>>()?;

    if strict && raw_values.len() > 1 {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "duplicate rustfs-ec-block-size-hint metadata is not allowed".to_string(),
        ));
    }

    let metadata_values = metadata
        .into_iter()
        .flat_map(|entries| entries.iter())
        .filter(|(key, _)| key.eq_ignore_ascii_case(EC_BLOCK_SIZE_HINT_METADATA_KEY))
        .map(|(_, value)| value.clone())
        .collect::<Vec<_>>();
    if strict && metadata_values.len() > 1 {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "duplicate rustfs-ec-block-size-hint metadata is not allowed".to_string(),
        ));
    }

    let hint = raw_values.into_iter().next().or_else(|| metadata_values.into_iter().next());
    if strict && let Some(value) = hint.as_deref() {
        resolve_ec_block_size_hint(Some(value), true, true, true).map_err(|error| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, format!("invalid rustfs-ec-block-size-hint: {error}"))
        })?;
    }
    Ok(hint)
}

fn ec_block_size_hint_write_eligible(
    should_compress: bool,
    server_side_encryption_requested: bool,
    inbound_replication_put: bool,
    opts: &ObjectOptions,
) -> bool {
    let shard_integrity_rollout =
        rustfs_utils::get_env_bool(rustfs_config::ENV_SHARD_INTEGRITY_WRITE, rustfs_config::DEFAULT_SHARD_INTEGRITY_WRITE)
            && rustfs_utils::get_env_bool(
                rustfs_config::ENV_SHARD_INTEGRITY_FLEET_CONFIRMED,
                rustfs_config::DEFAULT_SHARD_INTEGRITY_FLEET_CONFIRMED,
            );
    !should_compress
        && !server_side_encryption_requested
        && !inbound_replication_put
        && !opts.preserve_ciphertext
        && !opts.data_movement
        && opts.shard_integrity_write_mode.is_none()
        && !shard_integrity_rollout
}

pub(super) fn apply_put_request_object_lock_opts_native(
    bucket: &str,
    object_lock_config_state: &metadata_sys::ObjectLockConfigState,
    object_lock_legal_hold_status: Option<String>,
    object_lock_mode: Option<String>,
    object_lock_retain_until_date: Option<time::OffsetDateTime>,
    opts: &mut ObjectOptions,
) -> S3Result<()> {
    if let Some(eval_metadata) = build_put_like_object_lock_metadata_native(
        bucket,
        object_lock_config_state,
        object_lock_legal_hold_status,
        object_lock_mode,
        object_lock_retain_until_date,
    )? {
        opts.eval_metadata = Some(eval_metadata);
    }

    Ok(())
}

/// Whether PUT bodies that fit the object data cache are inserted as they
/// stream in (`RUSTFS_OBJECT_DATA_CACHE_FILL_ON_PUT`), read once.
fn object_data_cache_fill_on_put_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(|| {
        rustfs_utils::get_env_bool(
            rustfs_config::ENV_OBJECT_DATA_CACHE_FILL_ON_PUT,
            rustfs_config::DEFAULT_OBJECT_DATA_CACHE_FILL_ON_PUT,
        )
    })
}

/// Frames of a streaming PUT body kept for a cache fill after the commit.
type PutBodyCacheCollector = Arc<Mutex<Vec<Bytes>>>;

/// Decides whether this PUT keeps a copy of its plaintext body for the cache:
/// fill-on-put must be on, the cache must accept fills, and the body must be
/// plain (no compression, no ciphertext, no SSE request) and fit the entry
/// limit. Bucket-default encryption is caught after the commit by the plan.
fn put_body_cache_collector(
    adapter: &ObjectDataCacheAdapter,
    size: i64,
    should_compress: bool,
    ciphertext_passthrough: bool,
    headers: &HeaderMap,
) -> Option<PutBodyCacheCollector> {
    if should_compress
        || ciphertext_passthrough
        || has_put_sse_request_headers(headers)
        || !put_body_may_fill_cache(adapter, size)
    {
        return None;
    }
    Some(Arc::new(Mutex::new(Vec::new())))
}

/// Whether fill-on-put could keep this PUT's body (see
/// [`put_body_cache_collector`]); when it cannot, the body is consumed and
/// dropped with the request.
fn put_body_may_fill_cache(adapter: &ObjectDataCacheAdapter, size: i64) -> bool {
    object_data_cache_fill_on_put_enabled()
        && !adapter.is_disabled()
        && adapter.fill_enabled()
        && u64::try_from(size).is_ok_and(|size| size > 0 && size <= adapter.fill_size_ceiling_bytes())
}

/// Joins the collected frames into one body when they add up to `size` bytes.
fn collected_put_body(collector: &PutBodyCacheCollector, size: i64) -> Option<Bytes> {
    let frames = std::mem::take(&mut *collector.lock().unwrap_or_else(|poisoned| poisoned.into_inner()));
    let total: usize = frames.iter().map(Bytes::len).sum();
    if usize::try_from(size).ok() != Some(total) {
        return None;
    }
    if frames.len() == 1 {
        return frames.into_iter().next();
    }
    let mut body = BytesMut::with_capacity(total);
    for frame in &frames {
        body.extend_from_slice(frame);
    }
    Some(body.freeze())
}

/// Inserts the PUT body under the key the GET path would plan for the committed
/// version, after the usual post-put invalidation.
async fn fill_object_data_cache_after_put(
    adapter: &ObjectDataCacheAdapter,
    bucket: &str,
    key: &str,
    info: &ObjectInfo,
    collector: &PutBodyCacheCollector,
) {
    let Some(body) = collected_put_body(collector, info.size) else {
        debug!(
            bucket,
            key,
            size = info.size,
            "fill-on-put skipped: collected body does not match the committed size"
        );
        return;
    };
    let plan = build_get_object_body_cache_plan_for_revalidation(
        adapter,
        GetObjectBodyCacheRequest {
            bucket,
            key,
            info,
            response_content_length: info.size,
            has_range: false,
            part_number: None,
            encryption_applied: false,
        },
    );
    let result = fill_get_object_body_cache_from_buffered_body(adapter, &plan, &body).await;
    debug!(bucket, key, size = info.size, ?result, "fill-on-put");
}

pub(super) fn is_sse_kms_requested(input: &PutObjectWriteInput, headers: &HeaderMap) -> bool {
    input
        .server_side_encryption
        .as_ref()
        .is_some_and(|sse| sse.as_str().eq_ignore_ascii_case("aws:kms"))
        || input.ssekms_key_id.is_some()
        || headers
            .get(AMZ_SERVER_SIDE_ENCRYPTION)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("aws:kms"))
        || headers.contains_key(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID)
}

fn is_post_object_sse_kms_requested(input: &PutObjectWriteInput, headers: &HeaderMap) -> bool {
    is_sse_kms_requested(input, headers) || input.server_side_encryption.as_deref() == Some("aws:kms:dsse")
}

/// Returns true when raw request headers carry any `x-amz-server-side-encryption*`
/// header. POST uploads sign form fields rather than HTTP headers, so wire SSE
/// headers must be rejected instead of merged or silently downgraded to plaintext.
pub(super) fn has_wire_sse_headers(headers: &HeaderMap) -> bool {
    headers.keys().any(|name| {
        let name = name.as_str();
        name == "x-amz-server-side-encryption" || name.starts_with("x-amz-server-side-encryption-")
    })
}

/// Standard content headers and the tagging / storage-class values of a PUT
/// that become object metadata through [`apply_put_request_metadata_native`].
pub(super) struct PutObjectContentInput {
    pub(super) cache_control: Option<String>,
    pub(super) content_disposition: Option<String>,
    pub(super) content_encoding: Option<String>,
    pub(super) content_language: Option<String>,
    pub(super) content_type: Option<String>,
    pub(super) expires: Option<String>,
    pub(super) website_redirect_location: Option<String>,
    pub(super) tagging: Option<String>,
    pub(super) storage_class: Option<String>,
}

/// Encryption inputs of a PUT after the S3 input/header merge.
pub(super) struct PutObjectSseInput {
    pub(super) server_side_encryption: Option<String>,
    pub(super) ssekms_key_id: Option<String>,
    pub(super) bucket_key_enabled: Option<bool>,
    pub(super) sse_customer_algorithm: Option<String>,
    pub(super) sse_customer_key: Option<String>,
    pub(super) sse_customer_key_md5: Option<String>,
}

/// Explicit Object Lock values of a PUT; all `None` means the bucket default
/// retention decides.
pub(super) struct PutObjectLockInput {
    pub(super) legal_hold_status: Option<String>,
    pub(super) mode: Option<String>,
    pub(super) retain_until_date: Option<time::OffsetDateTime>,
}

/// Expected body MD5 as the caller carries it. It is decoded at the same
/// point of the write path for every origin so an invalid digest keeps its
/// precedence relative to quota, admission and Object Lock errors.
pub(super) enum PutObjectContentMd5 {
    /// `Content-MD5` request header value.
    Base64(String),
    /// Lowercase hex digest, as an internal caller already holds it.
    Hex(String),
}

/// Where a single-object write originates.
pub(super) enum PutObjectOrigin<'a> {
    Managed {
        context: &'a super::managed::ManagedObjectContext,
        principal: Box<SseKmsPrincipal>,
        request_context: Option<crate::app::storage_api::context::RequestContext>,
        lifecycle_guard: Option<Arc<crate::app::storage_api::managed::BucketIncarnationFenceGuard>>,
        completion: Option<OperationHelper>,
    },
    /// The S3 PutObject/PostObject handler: request-bound identity, the
    /// audit/notification chain and the bucket-generation guard installed by
    /// the access layer all come from the request.
    S3 {
        req: &'a RequestEnvelope,
        event_name: EventName,
        registered_body: bool,
        replication_bypass_governance: bool,
    },
    /// A trusted in-process caller writing on the server's behalf. There is no
    /// request and no credential: managed-SSE authorization treats the write
    /// as internal, and the creation event, when requested, names
    /// `principal_id` instead of an access key.
    Internal {
        principal_id: &'static str,
        emit_events: bool,
        preserve_delete_marker: bool,
        expected_bucket_incarnation_id: Option<Uuid>,
        table_publication_guard: Option<Box<table_catalog::TableCatalogLockGuard>>,
    },
}

impl PutObjectOrigin<'_> {
    fn replication_request_authorized(&self) -> bool {
        match self {
            Self::S3 { req, .. } => replication_request_authorized(*req),
            Self::Internal { .. } => false,
            Self::Managed { .. } => false,
        }
    }

    fn apply_bucket_generation_guard(&self, bucket: &str, opts: &mut ObjectOptions) -> S3Result<()> {
        match self {
            Self::S3 { req, .. } => apply_bucket_generation_guard(*req, bucket, opts),
            Self::Managed {
                context,
                lifecycle_guard,
                ..
            } => {
                opts.expected_bucket_incarnation_id = Some(context.access.bucket().incarnation().as_uuid());
                if let Some(guard) = lifecycle_guard {
                    guard.attach_to_object_options(opts);
                }
                Ok(())
            }
            Self::Internal {
                expected_bucket_incarnation_id,
                ..
            } => {
                opts.expected_bucket_incarnation_id = *expected_bucket_incarnation_id;
                Ok(())
            }
        }
    }

    fn add_lock_loss_fence(&self, opts: &mut ObjectOptions) {
        if let Self::Internal {
            table_publication_guard: Some(guard),
            ..
        } = self
            && let Some(signal) = guard.lock_lost_signal()
        {
            opts.add_namespace_lock_lost_signal(signal);
        }
    }

    fn take_table_publication_guard(&mut self) -> Option<Box<table_catalog::TableCatalogLockGuard>> {
        match self {
            Self::Internal {
                table_publication_guard, ..
            } => table_publication_guard.take(),
            Self::S3 { .. } => None,
            Self::Managed { .. } => None,
        }
    }

    fn table_data_plane_publication_guards(&self) -> Option<TableDataPlanePublicationGuards> {
        match self {
            Self::S3 { req, .. } => retained_table_data_plane_publication_guards(*req),
            Self::Internal { .. } => None,
            Self::Managed { .. } => None,
        }
    }

    fn take_managed_lifecycle_guard(&mut self) -> Option<Arc<crate::app::storage_api::managed::BucketIncarnationFenceGuard>> {
        match self {
            Self::Managed { lifecycle_guard, .. } => lifecycle_guard.take(),
            _ => None,
        }
    }

    fn sse_principal(&self) -> Option<SseKmsPrincipal> {
        match self {
            Self::S3 { req, .. } => SseKmsPrincipal::from_request(*req),
            Self::Internal { .. } => None,
            Self::Managed { principal, .. } => Some(principal.as_ref().clone()),
        }
    }
}

/// Every input the shared single-object write path needs, independent of
/// whether an S3 request or an internal caller produced it.
pub(super) struct PutObjectWriteRequest<'a> {
    pub(super) bucket: String,
    pub(super) key: String,
    /// Authoritative plaintext length; never negative.
    pub(super) size: i64,
    pub(super) quota_operation: QuotaOperation,
    /// Authorized SSE-C replication body that is already ciphertext.
    pub(super) ciphertext_passthrough: bool,
    pub(super) inbound_replication_put: bool,
    /// Request headers, or the object's content headers for an internal write.
    pub(super) headers: &'a HeaderMap,
    pub(super) metadata_headers: &'a HeaderMap,
    pub(super) checksum_headers: &'a HeaderMap,
    pub(super) query: Option<&'a str>,
    pub(super) trailing_headers: Option<SharedTrailerSource>,
    pub(super) max_content_length: Option<u64>,
    pub(super) version_id: Option<String>,
    pub(super) sse: PutObjectSseInput,
    /// User metadata keyed the way s3s delivers it (`x-amz-meta-` stripped).
    pub(super) user_metadata: HashMap<String, String>,
    /// Raw client hint retained separately so the request metadata remains
    /// ordinary user metadata and storage only receives a trusted marker.
    pub(super) ec_block_size_hint: Option<String>,
    /// Internal `x-rustfs-internal-*` / `x-minio-internal-*` keys written
    /// verbatim onto the object; empty for S3 requests.
    pub(super) internal_metadata: HashMap<String, String>,
    pub(super) content: PutObjectContentInput,
    pub(super) object_lock: PutObjectLockInput,
    pub(super) content_md5: Option<PutObjectContentMd5>,
    /// ETag to store instead of the computed one; `None` keeps the computed
    /// (or replication-header-derived) value.
    pub(super) preserve_etag: Option<String>,
    pub(super) origin: PutObjectOrigin<'a>,
}

/// Audit/notification completion of a write, per origin.
pub(super) enum PutObjectCompletion {
    S3(OperationHelper),
    Internal(Option<Box<InternalPutObjectEvent>>),
}

impl PutObjectCompletion {
    fn wants_object_info(&self) -> bool {
        match self {
            Self::S3(helper) => helper.wants_object_info(),
            Self::Internal(event) => event.is_some(),
        }
    }

    fn object(self, obj_info: ObjectInfo) -> Self {
        match self {
            Self::S3(helper) => Self::S3(helper.object(obj_info)),
            Self::Internal(event) => Self::Internal(event.map(|event| Box::new(event.object(obj_info)))),
        }
    }

    fn version_id(self, version_id: String) -> Self {
        match self {
            Self::S3(helper) => Self::S3(helper.version_id(version_id)),
            Self::Internal(event) => Self::Internal(event.map(|event| Box::new(event.version_id(version_id)))),
        }
    }

    fn complete<T>(self, result: &rustfs_s3_types::S3Result<T>, status: http::StatusCode, headers: &HeaderMap) -> Self {
        match self {
            Self::S3(helper) => Self::S3(helper.complete_owned(result, status, headers)),
            Self::Internal(event) => {
                if result.is_ok()
                    && let Some(event) = event
                {
                    event.publish(headers);
                }
                Self::Internal(None)
            }
        }
    }
}

/// Record the failed completion and hand the error back to the caller.
fn fail_put_object(completion: PutObjectCompletion, err: rustfs_s3_types::S3Error) -> rustfs_s3_types::S3Error {
    let result: rustfs_s3_types::S3Result<()> = Err(err);
    let _ = completion.complete(&result, http::StatusCode::OK, &HeaderMap::new());
    match result {
        Err(err) => err,
        Ok(_) => unreachable!("failed PutObject completion carries an error"),
    }
}

/// A committed single-object write awaiting its response-side completion.
pub(super) struct PutObjectCommitted {
    pub(super) obj_info: ObjectInfo,
    pub(super) put_versioned: bool,
    pub(super) effective_sse: Option<String>,
    pub(super) effective_kms_key_id: Option<String>,
    pub(super) sse_customer_algorithm: Option<String>,
    pub(super) sse_customer_key_md5: Option<String>,
    pub(super) put_extra_checksum_headers: Vec<(&'static str, String)>,
    pub(super) ec_block_size_hint_outcome: EcBlockSizeHintOutcome,
    completion: Option<PutObjectCompletion>,
    _mutation_owner: DetachedMutationOwnerGuard,
    put_request_guard: PutObjectGuard,
    record_s3_metrics: bool,
    bucket: String,
    key: String,
    concurrent_put_requests: usize,
    buffer_size: usize,
    start_time: Instant,
    size: i64,
    use_zero_copy_eager_put_path: bool,
}

impl PutObjectCommitted {
    /// Publish the audit entry / creation event for `result`, record the
    /// request-level PutObject metrics and release the request guard.
    pub(super) fn finish<T>(mut self, result: &rustfs_s3_types::S3Result<T>, status: http::StatusCode, headers: &HeaderMap) {
        if let Some(completion) = self.completion.take() {
            let _ = completion.complete(result, status, headers);
        }
    }
}

impl Drop for PutObjectCommitted {
    fn drop(&mut self) {
        // This value exists only after the owned storage operation succeeds.
        // A lost HTTP receiver must not discard the committed write's event.
        if let Some(completion) = self.completion.take() {
            let result = Ok(());
            let _ = completion.complete(&result, http::StatusCode::OK, &HeaderMap::new());
        }
        if self.record_s3_metrics {
            rustfs_io_metrics::record_put_object(
                self.start_time.elapsed().as_millis() as f64,
                self.size,
                self.use_zero_copy_eager_put_path,
            );
        }
        debug!(
            target: "rustfs::app::object_usecase",
            event = EVENT_PUT_OBJECT_REQUEST_COMPLETED,
            component = LOG_COMPONENT_APP,
            subsystem = LOG_SUBSYSTEM_OBJECT,
            result = "success",
            bucket = %self.bucket,
            key = %self.key,
            concurrent_put_requests = self.concurrent_put_requests,
            buffer_size = self.buffer_size,
            "PutObject request completed"
        );
        self.put_request_guard.finish_ok();
    }
}

#[inline(never)]
fn apply_hoisted_put_headers(input: &mut PutObjectWriteInput, headers: &HeaderMap) -> S3Result<()> {
    if input.storage_class.is_none() {
        input.storage_class = super::shared::optional_header_string(headers, "x-amz-storage-class")?;
    }
    if input.tagging.is_none() {
        input.tagging = super::shared::optional_header_string(headers, "x-amz-tagging")?;
    }
    if input.website_redirect_location.is_none() {
        input.website_redirect_location = super::shared::optional_header_string(headers, "x-amz-website-redirect-location")?;
    }
    if input.object_lock_legal_hold_status.is_none() {
        input.object_lock_legal_hold_status = super::shared::optional_header_string(headers, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER)?;
    }
    if input.object_lock_mode.is_none() {
        input.object_lock_mode = super::shared::optional_header_string(headers, AMZ_OBJECT_LOCK_MODE_LOWER)?;
    }
    if input.object_lock_retain_until_date.is_none() {
        input.object_lock_retain_until_date = super::shared::optional_object_lock_retain_until_from_headers(headers)?;
    }
    if input.ssekms_key_id.is_none() {
        input.ssekms_key_id = super::shared::optional_header_string(headers, "x-amz-server-side-encryption-aws-kms-key-id")?;
    }
    if input.bucket_key_enabled.is_none() {
        input.bucket_key_enabled = super::shared::optional_header_bool(headers, rustfs_sse::BUCKET_KEY_HEADER)?;
    }
    if input.checksum_crc32.is_none() {
        input.checksum_crc32 = super::shared::optional_header_string(headers, "x-amz-checksum-crc32")?;
    }
    if input.checksum_crc32c.is_none() {
        input.checksum_crc32c = super::shared::optional_header_string(headers, "x-amz-checksum-crc32c")?;
    }
    if input.checksum_sha1.is_none() {
        input.checksum_sha1 = super::shared::optional_header_string(headers, "x-amz-checksum-sha1")?;
    }
    if input.checksum_sha256.is_none() {
        input.checksum_sha256 = super::shared::optional_header_string(headers, "x-amz-checksum-sha256")?;
    }
    if input.checksum_crc64nvme.is_none() {
        input.checksum_crc64nvme = super::shared::optional_header_string(headers, "x-amz-checksum-crc64nvme")?;
    }
    if input.checksum_algorithm.is_none() {
        input.checksum_algorithm = match super::shared::optional_header_string(headers, "x-amz-sdk-checksum-algorithm")? {
            Some(value) => Some(value),
            None => super::shared::optional_header_string(headers, "x-amz-checksum-algorithm")?,
        };
    }
    Ok(())
}

impl DefaultObjectUsecase {
    fn should_use_large_put_concurrency_tuning(size: i64) -> bool {
        size >= DEFAULT_PUT_LARGE_CONCURRENCY_TUNING_MIN_SIZE_BYTES
    }

    fn put_object_execution_context(req: &RequestEnvelope) -> (EventName, QuotaOperation, &'static str) {
        if req.post_object().is_some() {
            (put_event_name_for_post_object(true), QuotaOperation::PostObject, "POST")
        } else {
            (put_event_name_for_post_object(false), QuotaOperation::PutObject, "PUT")
        }
    }

    #[hotpath::measure(impl_type = "DefaultObjectUsecase", future = true)]
    pub(crate) async fn execute_put_object(
        &self,
        envelope: RequestEnvelope,
        input: PutObjectWriteInput,
    ) -> rustfs_s3_types::S3Result<PutObjectWriteOutput> {
        rustfs_io_metrics::put_path::mark(rustfs_io_metrics::put_path::Step::App);
        let path = rustfs_io_metrics::put_path::capture();
        let permit = match path.as_deref() {
            Some(path) => rustfs_io_metrics::put_path::admission::enter(path).await,
            None => None,
        };
        let result = self.execute_put_object_inner(envelope, input).boxed().await;
        rustfs_io_metrics::put_path::mark(rustfs_io_metrics::put_path::Step::AppEnd);
        if let (Some(path), Some(permit), Ok(_)) = (path, permit, &result) {
            rustfs_io_metrics::put_path::admission::complete(&path, permit);
        }
        result
    }

    pub(super) async fn replication_put_may_bypass_governance(envelope: &mut RequestEnvelope) -> S3Result<bool> {
        let suppress_denial_log = std::mem::replace(&mut req_info_mut(envelope)?.suppress_denial_log, true);
        let auth_res = authorize_request(envelope, Action::S3Action(S3Action::BypassGovernanceRetentionAction)).await;
        req_info_mut(envelope)?.suppress_denial_log = suppress_denial_log;
        match auth_res {
            Ok(()) => Ok(true),
            Err(err) if err.code() == &S3ErrorCode::AccessDenied => Ok(false),
            Err(err) => Err(err),
        }
    }

    async fn execute_put_object_inner(
        &self,
        mut envelope: RequestEnvelope,
        input: PutObjectWriteInput,
    ) -> rustfs_s3_types::S3Result<PutObjectWriteOutput> {
        let start_time = std::time::Instant::now();
        let put_stage_metrics_enabled = rustfs_io_metrics::put_stage_metrics_enabled();

        let request_shape_stage_start = put_stage_metrics_enabled.then(Instant::now);

        // Authentication and header parsing happen in the S3 middleware before
        // this use case runs. Attribute that already-paid request prefix from
        // the request context without adding per-request work when stage
        // metrics are disabled.
        if put_stage_metrics_enabled && let Some(context) = envelope.request_context() {
            rustfs_io_metrics::record_put_object_stage_duration(
                "request_ingress_to_context",
                context.start_time.elapsed().as_secs_f64() * 1000.0,
            );
        }

        let (event_name, quota_operation, request_method_name) = Self::put_object_execution_context(&envelope);
        let max_content_length = parse_presigned_put_max_content_length(
            envelope.headers(),
            envelope.uri().query(),
            envelope.verified_presigned().is_some(),
        )?;
        let is_post_object = envelope.post_object().is_some() || envelope.is_gateway_post();
        let mut input = input;
        if !is_post_object {
            apply_hoisted_put_headers(&mut input, envelope.headers())?;
        }
        if is_post_object && is_post_object_sse_kms_requested(&input, envelope.headers()) {
            return Err(rustfs_s3_types::s3_error!(
                NotImplemented,
                "SSE-KMS is not supported for POST object uploads"
            ));
        }
        if let Some(ref storage_class) = input.storage_class
            && !is_valid_storage_class(storage_class.as_str())
        {
            return Err(rustfs_s3_types::s3_error!(InvalidStorageClass));
        }
        reject_non_wildcard_write_if_none_match(input.specific_if_none_match, envelope.headers())?;
        // An authorized inbound replication PUT must store the replica verbatim.
        // Legacy snowball-extracted members may still carry the auto-extract
        // metadata, which replication replays as a header. Do not interpret that
        // historical user metadata as a request to untar the member again.
        let inbound_replication_put = replication_request_authorized(&envelope)
            && get_header(envelope.headers(), SUFFIX_SOURCE_REPLICATION_REQUEST).as_deref() == Some("true");
        // A source lock timestamp header lets an inbound replication PUT update
        // that lock category on an existing version (including when the
        // matching `x-amz-object-lock-*` header is omitted). Require the same
        // Object Lock permissions as the explicit lock headers, and quietly
        // probe `s3:BypassGovernanceRetention` so weakening active GOVERNANCE
        // retention requires explicit authorization rather than `s3:ReplicateObject`.
        let mut replication_bypass_governance = false;
        if inbound_replication_put {
            if get_header(envelope.headers(), rustfs_utils::http::SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP).is_some() {
                authorize_request(&mut envelope, Action::S3Action(S3Action::PutObjectLegalHoldAction)).await?;
            }
            if get_header(envelope.headers(), rustfs_utils::http::SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP).is_some() {
                authorize_request(&mut envelope, Action::S3Action(S3Action::PutObjectRetentionAction)).await?;
                replication_bypass_governance = Self::replication_put_may_bypass_governance(&mut envelope).await?;
            }
        }
        if max_content_length.is_some() && is_put_object_extract_requested(envelope.headers()) {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                format!("{RUSTFS_MAX_CONTENT_LENGTH_QUERY} is not supported for archive extraction"),
            ));
        }
        reject_veeam_sosapi_mutation(|| self.object_store(), input.bucket.as_str(), input.key.as_str()).await?;
        if is_put_object_extract_requested(envelope.headers()) && !inbound_replication_put {
            return self.execute_put_object_extract_owned(envelope, input).boxed().await;
        }
        // SSE-C ciphertext passthrough (authorized replication only): the body
        // is already ciphertext and must be stored verbatim — no compression,
        // no bucket-default encryption.
        let ciphertext_passthrough =
            inbound_replication_put && rustfs_utils::http::ssec_transport_to_stored_metadata(envelope.headers()).is_some();

        let trailing_headers = input.trailing_headers.clone();
        let empty_metadata_headers = HeaderMap::new();
        let metadata_headers = input.metadata_headers.as_ref().unwrap_or_else(|| {
            if is_post_object {
                &empty_metadata_headers
            } else {
                envelope.headers()
            }
        });
        let checksum_headers = input.checksum_headers.as_ref().unwrap_or_else(|| envelope.headers());

        let PutObjectWriteInput {
            body,
            bucket,
            cache_control,
            key,
            content_length,
            content_disposition,
            content_encoding,
            content_language,
            content_type,
            expires,
            tagging,
            metadata,
            version_id,
            server_side_encryption,
            sse_customer_algorithm,
            sse_customer_key,
            sse_customer_key_md5,
            ssekms_key_id,
            bucket_key_enabled,
            content_md5,
            object_lock_legal_hold_status,
            object_lock_mode,
            object_lock_retain_until_date,
            storage_class,
            website_redirect_location,
            ..
        } = input;

        // POST form uploads share the storage path but are a distinct S3
        // operation.  The V1 hint is defined for direct PutObject only, so a
        // POST field remains ordinary user metadata and never selects layout.
        let ec_block_size_hint = if is_post_object {
            None
        } else {
            extract_ec_block_size_hint(envelope.headers(), metadata.as_ref())?
        };

        let (sse_customer_algorithm, sse_customer_key, sse_customer_key_md5, server_side_encryption) = if is_post_object {
            if has_wire_sse_headers(envelope.headers()) {
                return Err(rustfs_s3_types::s3_error!(
                    AccessDenied,
                    "POST encryption parameters must be supplied as form fields"
                ));
            }
            (sse_customer_algorithm, sse_customer_key, sse_customer_key_md5, server_side_encryption)
        } else {
            // Merge SSE-C params from headers (fallback when S3 layer does not populate input)
            let (h_algo, h_key, h_md5) = extract_ssec_params_from_headers(envelope.headers())?;
            let sse_customer_algorithm = sse_customer_algorithm.or(h_algo);
            let sse_customer_key = sse_customer_key.or(h_key);
            let sse_customer_key_md5 = sse_customer_key_md5.or(h_md5);

            // Merge server_side_encryption from headers (fallback when S3 layer does not populate input)
            let server_side_encryption =
                server_side_encryption.or(extract_server_side_encryption_from_headers(envelope.headers())?);
            (sse_customer_algorithm, sse_customer_key, sse_customer_key_md5, server_side_encryption)
        };

        // Validate object key
        validate_new_object_key(&key, request_method_name)?;
        validate_table_catalog_object_mutation(&bucket, &key).await?;

        // Validate archive content encoding (reject when strict mode is enabled)
        validate_archive_content_encoding(
            &key,
            metadata_headers.get("content-type").and_then(|value| value.to_str().ok()),
            metadata_headers.get("content-encoding").and_then(|value| value.to_str().ok()),
        )?;
        rustfs_io_metrics::record_put_object_stage_duration_from("app_request_shape", request_shape_stage_start);

        // cuObject S3-over-RDMA PUT: an empty HTTP body plus `x-amz-rdma-token`
        // means the bytes are read from the client's registered buffer; the
        // token's buffer length is the object length.
        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
        let (body, content_length, rdma_put) = match super::cuobject::rdma_token_for_request(envelope.headers()) {
            Some(token) if content_length.unwrap_or(0) == 0 => {
                let total = i64::try_from(token.buffer_len).map_err(|_| S3Error::new(S3ErrorCode::EntityTooLarge))?;
                let (body, _) = super::cuobject::rdma_put_body(&bucket, &key, &token)?;
                (Some(body), Some(total), Some(total))
            }
            _ => (body, content_length, None),
        };
        #[cfg(not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")))]
        let rdma_put: Option<i64> = None;
        let Some(body) = body else {
            return Err(rustfs_s3_types::s3_error!(IncompleteBody));
        };

        // Resolve the authoritative decoded/plain object length (rejecting negative/unknown) before anything else consumes it.
        let size = resolve_put_object_authoritative_size(envelope.headers(), content_length)?;

        // The streaming-body limit (s3s `put_object_max_size`) only fires once the
        // client has already streamed 5 GiB. The declared length is authoritative,
        // so reject an oversize single PUT here, before any body byte is read
        // (issue #7596).
        reject_oversize_single_upload(size)?;

        if let Some(limit) = max_content_length
            && u64::try_from(size).is_ok_and(|size| size > limit)
        {
            return Err(S3Error::new(S3ErrorCode::EntityTooLarge));
        }

        let write = PutObjectWriteRequest {
            bucket: bucket.clone(),
            key,
            size,
            quota_operation,
            ciphertext_passthrough,
            inbound_replication_put,
            headers: envelope.headers(),
            metadata_headers,
            checksum_headers,
            query: envelope.uri().query(),
            trailing_headers: trailing_headers.clone(),
            max_content_length,
            version_id,
            sse: PutObjectSseInput {
                server_side_encryption,
                ssekms_key_id,
                bucket_key_enabled,
                sse_customer_algorithm,
                sse_customer_key,
                sse_customer_key_md5,
            },
            user_metadata: metadata.unwrap_or_default(),
            ec_block_size_hint,
            internal_metadata: HashMap::new(),
            content: PutObjectContentInput {
                cache_control,
                content_disposition,
                content_encoding,
                content_language,
                content_type,
                expires,
                website_redirect_location,
                tagging,
                storage_class,
            },
            object_lock: PutObjectLockInput {
                legal_hold_status: object_lock_legal_hold_status,
                mode: object_lock_mode,
                retain_until_date: object_lock_retain_until_date,
            },
            content_md5: content_md5.map(PutObjectContentMd5::Base64),
            preserve_etag: None,
            origin: PutObjectOrigin::S3 {
                req: &envelope,
                event_name,
                registered_body: rdma_put.is_some(),
                replication_bypass_governance,
            },
        };
        #[cfg_attr(
            not(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux")),
            allow(unused_mut, reason = "mutated only by the cuObject RDMA branch")
        )]
        let mut committed = self.put_object_core(write, body, input.frame_trailers, start_time).await?;
        rustfs_io_metrics::put_path::mark(rustfs_io_metrics::put_path::Step::AppResume);

        #[cfg(all(any(feature = "cuobject", feature = "nixl"), target_os = "linux"))]
        if let Some(moved) = rdma_put {
            committed
                .put_extra_checksum_headers
                .push((crate::app::object::cuobject::RDMA_REPLY_HEADER, "200".to_owned()));
            committed
                .put_extra_checksum_headers
                .push((crate::app::object::cuobject::RDMA_BYTES_TRANSFERRED_HEADER, moved.to_string()));
        }

        let raw_version = s3_response_version_id(committed.obj_info.version_id);
        let put_version = if committed.put_versioned { raw_version } else { None };

        let e_tag = committed.obj_info.etag.clone();

        let expiration = resolve_put_object_expiration(&bucket, &committed.obj_info).await;

        let mut checksums = PutObjectChecksums {
            crc32: input.checksum_crc32,
            crc32c: input.checksum_crc32c,
            sha1: input.checksum_sha1,
            sha256: input.checksum_sha256,
            crc64nvme: input.checksum_crc64nvme,
        };
        apply_trailing_checksums_native(input.checksum_algorithm.as_deref(), &trailing_headers, &mut checksums);

        let mut output = PutObjectWriteOutput {
            e_tag,
            server_side_encryption: committed
                .effective_sse
                .clone()
                .filter(|_| committed.sse_customer_algorithm.is_none()),
            sse_customer_algorithm: committed.sse_customer_algorithm.clone(),
            sse_customer_key_md5: committed.sse_customer_key_md5.clone(),
            ssekms_key_id: committed.effective_kms_key_id.clone(),
            expiration,
            checksum_crc32: checksums.crc32,
            checksum_crc32c: checksums.crc32c,
            checksum_sha1: checksums.sha1,
            checksum_sha256: checksums.sha256,
            checksum_crc64nvme: checksums.crc64nvme,
            version_id: put_version,
            ..Default::default()
        };

        // For browser-based POST uploads (multipart/form-data), response status/body handling
        // is decided by s3s PostObject serializer (success_action_status / redirect semantics).

        let response_build_stage_start = put_stage_metrics_enabled.then(Instant::now);
        // Echo XXHash3/64/128 / SHA-512 checksums that s3s PutObjectOutput has no typed
        // field for (#1256).
        inject_additional_checksum_headers(&mut output.headers, &committed.put_extra_checksum_headers);
        if rustfs_sse::stored_bucket_key_enabled(&committed.obj_info.user_defined) == Some(true) {
            output
                .headers
                .insert(rustfs_sse::BUCKET_KEY_HEADER, HeaderValue::from_static("true"));
        }
        if let Some(block_size) = committed.obj_info.effective_ec_block_size()
            && let Ok(value) = HeaderValue::from_str(&block_size.to_string())
        {
            output.headers.insert(EC_BLOCK_SIZE_RESPONSE_HEADER, value);
        }
        if let Some(status) = committed.ec_block_size_hint_outcome.status_header() {
            output
                .headers
                .insert(EC_BLOCK_SIZE_HINT_STATUS_HEADER, HeaderValue::from_static(status));
        }
        if let Some(reason) = committed.ec_block_size_hint_outcome.reason_header() {
            output
                .headers
                .insert(EC_BLOCK_SIZE_HINT_REASON_HEADER, HeaderValue::from_static(reason));
        }
        rustfs_io_metrics::record_put_object_stage_duration_from("app_response_build", response_build_stage_start);
        let status = output.status.unwrap_or(http::StatusCode::OK);
        let headers = output.headers.clone();
        let result = Ok(output);
        committed.finish(&result, status, &headers);

        result
    }

    /// The single-object write path shared by the S3 handler and internal
    /// callers: quota admission, foreground write admission, bucket default
    /// SSE, Object Lock defaults, put options, the hashing/compressing/
    /// encrypting reader, the owned store commit, usage accounting,
    /// replication scheduling and the creation-event setup. The caller shapes
    /// the request before and builds its response after.
    pub(super) fn put_object_core<'a>(
        &'a self,
        write: PutObjectWriteRequest<'a>,
        body: NativeBody,
        frame_trailers: Option<Arc<super::native_body::FrameTrailers>>,
        start_time: Instant,
    ) -> futures::future::BoxFuture<'a, rustfs_s3_types::S3Result<PutObjectCommitted>> {
        Box::pin(self.put_object_core_inner(write, body, frame_trailers, start_time))
    }

    async fn put_object_core_inner(
        &self,
        write: PutObjectWriteRequest<'_>,
        body: NativeBody,
        frame_trailers: Option<Arc<super::native_body::FrameTrailers>>,
        start_time: Instant,
    ) -> rustfs_s3_types::S3Result<PutObjectCommitted> {
        let record_s3_metrics = !matches!(write.origin, PutObjectOrigin::Managed { .. });
        let put_stage_metrics_enabled = record_s3_metrics && rustfs_io_metrics::put_stage_metrics_enabled();
        let PutObjectWriteRequest {
            bucket,
            key,
            mut size,
            quota_operation,
            ciphertext_passthrough,
            inbound_replication_put,
            headers,
            metadata_headers,
            checksum_headers,
            query,
            trailing_headers,
            max_content_length,
            version_id,
            sse,
            user_metadata,
            internal_metadata,
            ec_block_size_hint,
            content,
            object_lock,
            content_md5,
            preserve_etag,
            mut origin,
        } = write;
        let (chunks, _) = super::native_body::BodyChunks::with_trailers(body, frame_trailers);
        let body: UploadChunks = match max_content_length {
            Some(limit) => Box::new(MaxContentLengthStream {
                inner: chunks,
                limit,
                received: 0,
                exceeded: false,
            }),
            None => Box::new(chunks),
        };
        // Objects without Content-MD5 take the bucket's ETag algorithm.
        let etag_algorithm = if bucket_uses_xxh3_etag(&bucket) {
            EtagAlgorithm::Xxh3
        } else {
            EtagAlgorithm::Md5
        };
        let PutObjectSseInput {
            server_side_encryption,
            ssekms_key_id,
            bucket_key_enabled,
            sse_customer_algorithm,
            sse_customer_key,
            sse_customer_key_md5,
        } = sse;

        // The same network budget covers eager and streaming reads. Internal
        // server-generated bodies do not represent a client upload.
        let (body, progress_control) = match &origin {
            PutObjectOrigin::S3 { req, .. } => {
                let request_id = req
                    .request_context()
                    .map(|context| context.request_id.as_str())
                    .unwrap_or_default();
                let (body, control) = if let Some(control) = req.body_read_control() {
                    control.activate_upload(put_object_body_read_timeout(), &bucket, &key, request_id, size.max(0) as u64);
                    (body, control.clone())
                } else {
                    super::request_body::guard_native_upload_progress(
                        body,
                        put_object_body_read_timeout(),
                        &bucket,
                        &key,
                        request_id,
                        size.max(0) as u64,
                    )
                };
                (super::request_body::demand_native_upload(body, control.clone()), Some(control))
            }
            PutObjectOrigin::Internal { .. } => (body, None),
            PutObjectOrigin::Managed { .. } => (body, None),
        };

        reject_veeam_sosapi_mutation(|| self.object_store(), bucket.as_str(), key.as_str()).await?;

        // The app check preserves the existing S3 error contract; the storage
        // commit path reserves the exact net logical growth under its locks.
        // Ephemeral query-results pagination sessions are server-internal read
        // cursors and must not fail with QuotaExceeded on a full Vector bucket.
        let skip_quota_enforcement = matches!(&origin, PutObjectOrigin::Managed { .. })
            && crate::app::storage_api::managed::is_vector_pagination_session(&bucket, &key);
        let quota_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let quota_check = if skip_quota_enforcement {
            None
        } else {
            self.check_bucket_quota_at_write_ingress(
                &bucket,
                quota_operation,
                u64::try_from(size).map_err(|_| S3Error::new(S3ErrorCode::UnexpectedContent))?,
            )
            .await?
        };
        rustfs_io_metrics::record_put_object_stage_duration_from("app_quota_check", quota_stage_start);
        let quota_enabled = quota_check.as_ref().is_some_and(|result| result.quota_limit.is_some());
        if quota_enabled && ciphertext_passthrough {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                "SSE-C ciphertext replication is unavailable for quota-enabled buckets".to_string(),
            ));
        }

        let ingress_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let should_compress =
            is_disk_compressible(metadata_headers, &key) && size > MIN_DISK_COMPRESSIBLE_SIZE as i64 && !ciphertext_passthrough;

        // Resolve the store through the request-bound server context
        // (backlog#1052 S6), not the process-global handle, so an embedded
        // second server never writes into the first server's store.
        let store_lookup_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let Some(store) = self.object_store() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };
        let bucket_validate_stage_start = put_stage_metrics_enabled.then(Instant::now);
        validate_bucket_exists(&store, &bucket).await?;
        rustfs_io_metrics::record_put_object_stage_duration_from("app_store_lookup", store_lookup_stage_start);
        rustfs_io_metrics::record_put_object_stage_duration_from("app_bucket_validate", bucket_validate_stage_start);

        let concurrency_manager = get_concurrency_manager();
        let is_large_put = concurrency_manager.is_put_object_large_for_accounting(size);
        let put_admission = match concurrency_manager
            .admit_put_object(size)
            .await
            .map_err(|_| rustfs_s3_types::s3_error!(InternalError, "foreground write admission closed"))?
        {
            ForegroundWriteAdmission::Disabled => None,
            ForegroundWriteAdmission::Admitted(permit) => {
                if record_s3_metrics {
                    counter!("rustfs.put_object.foreground_admission.total", "result" => "admitted").increment(1);
                }
                Some(permit)
            }
            ForegroundWriteAdmission::Rejected(reason) => {
                if record_s3_metrics {
                    counter!(
                        "rustfs.put_object.foreground_admission.total",
                        "result" => "rejected",
                        "reason" => reason.as_str()
                    )
                    .increment(1);
                    if is_large_put {
                        rustfs_io_metrics::record_foreground_write_rejected(
                            rustfs_io_metrics::ForegroundWriteOp::PutObjectLarge,
                            reason.is_queue_full(),
                        );
                    }
                }
                return Err(crate::error::foreground_write_slowdown_error(
                    crate::error::ForegroundWriteAdmissionOp::LargePut,
                    reason,
                ));
            }
        };
        let mut large_put_stage_guard = (record_s3_metrics && is_large_put)
            .then(|| rustfs_io_metrics::record_foreground_write_admitted(rustfs_io_metrics::ForegroundWriteOp::PutObjectLarge));

        let post_admission_result: S3Result<PutObjectCommitted> = async {
        let mut put_request_guard = PutObjectGuard::for_request(record_s3_metrics);
        let concurrent_put_requests = PutObjectGuard::concurrent_requests();

        // Apply adaptive buffer sizing based on file size for optimal streaming performance.
        // Uses workload profile configuration (enabled by default) to select appropriate buffer size.
        // Buffer sizes range from 32KB to 4MB depending on file size and configured workload profile.
        // Concurrency-aware adjustment reduces buffer size under high PUT concurrency to lower memory pressure.
        let base_buffer_size = get_buffer_size_opt_in(size);
        let use_large_put_concurrency_tuning = Self::should_use_large_put_concurrency_tuning(size);
        let buffer_size = if use_large_put_concurrency_tuning {
            put_request_guard.buffer_size(size, base_buffer_size)
        } else {
            base_buffer_size
        };

        let sse_config_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let bucket_metadata = match &origin {
            PutObjectOrigin::Managed { .. } => None,
            PutObjectOrigin::S3 { .. } | PutObjectOrigin::Internal { .. } => {
                Some(store.instance_bucket_metadata_sys().await.map_err(ApiError::from)?)
            }
        };
        let bucket_sse_config = match &bucket_metadata {
            None => None,
            Some(metadata) => {
                let config = super::shared::classify_bucket_default_sse_lookup(&bucket, metadata.get_sse_config(&bucket).await);
                #[cfg(test)]
                let config = injected_put_storage_failure(PutStorageTestStage::DefaultSse)
                    .map_or(config, |err| Err(ApiError::from(err).into()));
                config?
            }
        };
        rustfs_io_metrics::record_put_object_stage_duration_from("app_sse_config_lookup", sse_config_stage_start);
        debug!(
            target: "rustfs::app::object_usecase",
            component = "app",
            subsystem = "object",
            event = "bucket_sse_config_lookup",
            bucket = %bucket,
            found = bucket_sse_config.is_some(),
            "Bucket SSE configuration lookup completed"
        );

        // Validate the request's own SSE headers before a bucket default can fill in
        // the algorithm, matching the gateway's wire-header validation for presigned
        // requests whose headers were hoisted from the query string.
        let ssekms_context = extract_ssekms_context_from_headers(headers)?;
        validate_sse_headers_for_write(
            server_side_encryption.as_deref(),
            ssekms_key_id.as_ref(),
            ssekms_context.as_ref(),
            sse_customer_algorithm.as_ref(),
            sse_customer_key.as_ref(),
            sse_customer_key_md5.as_ref(),
            true, // PutObject requires all three: algorithm, key, key_md5
            bucket_key_enabled,
        )?;

        let original_sse = server_side_encryption.clone();
        let (mut effective_sse, mut effective_kms_key_id) = match &origin {
            PutObjectOrigin::Managed { .. } => (server_side_encryption, ssekms_key_id),
            PutObjectOrigin::S3 { .. } | PutObjectOrigin::Internal { .. } => resolve_bucket_default_sse(
                bucket_sse_config.as_ref().map(|(config, _timestamp)| config),
                server_side_encryption,
                ssekms_key_id,
                sse_customer_algorithm.is_some() || sse_customer_key.is_some() || sse_customer_key_md5.is_some(),
            ),
        };
        debug!(
            target: "rustfs::app::object_usecase",
            component = "app",
            subsystem = "object",
            event = "effective_sse_resolved",
            bucket = %bucket,
            requested = ?original_sse,
            effective = ?effective_sse,
            "Resolved effective SSE configuration"
        );

        if ciphertext_passthrough {
            // The replica keeps the source's SSE-C metadata; the bucket
            // default must not claim managed encryption on it.
            effective_sse = None;
            effective_kms_key_id = None;
        }

        let server_side_encryption_requested =
            effective_sse.is_some() || sse_customer_algorithm.is_some() || effective_kms_key_id.is_some();
        let (put_path, zero_copy_eager_put_path_status, use_zero_copy_eager_put_path, use_empty_or_small_eager_put_path) =
            select_put_path_with_concurrency(
                size,
                headers,
                server_side_encryption_requested,
                should_compress,
                false,
                concurrent_put_requests,
            );
        if use_zero_copy_eager_put_path {
            debug!("Zero-copy write enabled for {} byte object (bucket={}, key={})", size, bucket, key);
            if record_s3_metrics {
                counter!("rustfs_zero_copy_write_attempts_total").increment(1);
                histogram!("rustfs_zero_copy_write_size_bytes").record(size as f64);
                counter!(buffered_write::ATTEMPTS_TOTAL).increment(1);
                histogram!(buffered_write::ATTEMPT_SIZE_BYTES).record(size as f64);
            }
        }
        if record_s3_metrics {
            rustfs_io_metrics::record_put_object_diagnostics(
                put_path,
                zero_copy_eager_put_path_status,
                size,
                buffer_size,
                use_large_put_concurrency_tuning,
            );
        }

        let mut metadata = user_metadata;
        let has_explicit_object_lock_retention = object_lock.mode.is_some()
            || object_lock.retain_until_date.is_some()
            || has_replication_retention_update(headers, inbound_replication_put);
        let object_lock_config_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let object_lock_config_state = match &bucket_metadata {
            // Managed admission verified persisted configuration under its retained lifecycle guard.
            None => metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
            Some(metadata) => {
                resolve_bucket_object_lock_config_state(&bucket, metadata.find_object_lock_config_state(&bucket).await)?
            }
        };
        rustfs_io_metrics::record_put_object_stage_duration_from("app_object_lock_config_lookup", object_lock_config_stage_start);
        apply_put_request_metadata_native(&mut metadata, metadata_headers, &key, content)?;
        apply_bucket_default_lock_retention(
            &bucket,
            &object_lock_config_state,
            &mut metadata,
            has_explicit_object_lock_retention,
        )?;
        metadata.extend(internal_metadata);

        let put_opts_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let mut opts: ObjectOptions = match &origin {
            PutObjectOrigin::Managed { .. } => ObjectOptions {
                user_defined: metadata.clone(),
                http_preconditions: Some(HTTPPreconditions {
                    if_none_match: Some("*".to_owned()),
                    ..Default::default()
                }),
                ..Default::default()
            },
            PutObjectOrigin::S3 { .. } | PutObjectOrigin::Internal { .. } => put_opts_with_bucket_metadata(
                &bucket,
                &key,
                version_id.clone(),
                headers,
                metadata.clone(),
                origin.replication_request_authorized(),
                bucket_metadata.as_ref(),
            )
            .await
            .map_err(ApiError::from)?,
        };
        // Keep the request awaiting the rename fan-out that owns its namespace guard.
        opts.write_completion = crate::app::storage_api::object_usecase::WriteCompletion::TailDrained;
        if let Some(etag) = preserve_etag {
            opts.preserve_etag = Some(etag);
        }
        if let PutObjectOrigin::Internal {
            preserve_delete_marker, ..
        } = &origin
        {
            opts.preserve_delete_marker = *preserve_delete_marker;
        }
        if matches!(origin, PutObjectOrigin::Managed { .. }) {
            opts.preserve_delete_marker = true;
        }
        if let Some(quota_check) = quota_check.as_ref() {
            apply_quota_admission(&mut opts, quota_check)?;
        }
        rustfs_io_metrics::record_put_object_stage_duration_from("app_put_opts_build", put_opts_stage_start);
        origin.apply_bucket_generation_guard(&bucket, &mut opts)?;
        origin.add_lock_loss_fence(&mut opts);
        apply_put_request_object_lock_opts_native(
            &bucket,
            &object_lock_config_state,
            object_lock.legal_hold_status,
            object_lock.mode,
            object_lock.retain_until_date,
            &mut opts,
        )?;
        if matches!(
            origin,
            PutObjectOrigin::S3 {
                replication_bypass_governance: true,
                ..
            }
        ) {
            opts.object_lock_retention =
                Some(crate::app::storage_api::object_meta_usecase::contract::ObjectLockRetentionOptions {
                    mode: None,
                    retain_until: None,
                    bypass_governance: true,
                });
        }
        // A lockless cache bucket commits without distributed locks. Every feature
        // those locks protect sends the PUT down the locked path instead.
        if matches!(origin, PutObjectOrigin::S3 { .. })
            && matches!(object_lock_config_state, metadata_sys::ObjectLockConfigState::ConfirmedAbsent)
            && !quota_enabled
            && !opts.versioned
            && !opts.version_suspended
            && version_id.is_none()
        {
            opts.use_lockless_cache_write(&bucket);
        }
        let eager_put_commit_cancellation =
            (use_zero_copy_eager_put_path || use_empty_or_small_eager_put_path).then(tokio_util::sync::CancellationToken::new);
        opts.put_object_cancellation = eager_put_commit_cancellation.clone();

        // rustfs/backlog#1009: the pre-PUT lookup has exactly two consumers —
        // the existing-object WORM validation and usage accounting's
        // previous_current_size. When the bucket has no object locking (WORM is
        // a provable no-op; the gate fails closed on metadata errors) and the
        // PUT targets the latest version (no explicit version_id from internal
        // replication), the lookup is skipped and accounting is backfilled from
        // the dst xl.meta that rename_data already reads, saving a full-disk
        // metadata fanout per PUT.
        let prelookup_required = version_id.is_some()
            || (!super::shared::put_like_write_creates_new_version(&opts)
                && object_lock_checks_required_for_state(&object_lock_config_state));
        #[cfg(test)]
        let prelookup_required = prelookup_required || injected_put_storage_failure(PutStorageTestStage::Prelookup).is_some();
        // Outer None = prelookup skipped (accounting comes from the commit
        // backfill); Some(inner) = the previous current size as observed by the
        // lookup, with the pre-#1009 semantics kept bit-for-bit.
        let prelookup_stage_start = (prelookup_required && put_stage_metrics_enabled).then(Instant::now);
        let prelookup_previous_current_size: Option<Option<u64>> = if prelookup_required {
            let current_opts: ObjectOptions = internal_object_info_lookup_opts(
                get_opts(&bucket, &key, version_id.clone(), None, headers)
                    .await
                    .map_err(ApiError::from)?,
            );
            let previous_current_info = {
                crate::hp_guard!("S3::put_object_prelookup");
                store.get_object_info(&bucket, &key, &current_opts).await
            };
            #[cfg(test)]
            let previous_current_info =
                injected_put_storage_failure(PutStorageTestStage::Prelookup).map_or(previous_current_info, Err);
            Some(match previous_current_info {
                Ok(existing_obj_info) => {
                    validate_existing_object_lock_for_write(&object_lock_config_state, &existing_obj_info, &opts)?;
                    Some(if quota_enabled {
                        quota_object_size(&existing_obj_info).map_err(ApiError::from)?
                    } else {
                        existing_obj_info.size.max(0) as u64
                    })
                }
                Err(err) => {
                    if !is_err_object_not_found(&err) && !is_err_version_not_found(&err) {
                        return Err(ApiError::from(err).into());
                    }
                    None
                }
            })
        } else {
            None
        };
        rustfs_io_metrics::record_put_object_stage_duration_from("app_prelookup", prelookup_stage_start);

        // A compressed SSE-C passthrough body is the source's stored bytes:
        // its logical length is the plaintext size restored from the
        // transport headers (backlog#2363). The body itself is still read
        // at its wire size.
        let body_size = size;
        let actual_size = if ciphertext_passthrough {
            passthrough_compressed_actual_size(&opts.user_defined).unwrap_or(size)
        } else {
            size
        };
        if !ciphertext_passthrough && let Some(quota_check) = quota_check.as_ref() {
            ensure_object_size_within_quota(
                quota_check,
                u64::try_from(actual_size).map_err(|_| S3Error::new(S3ErrorCode::UnexpectedContent))?,
            )?;
        }

        let checksum_input_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let mut md5hex = match content_md5 {
            Some(PutObjectContentMd5::Base64(base64_md5)) => {
                let md5 = base64_simd::STANDARD
                    .decode_to_vec(base64_md5.as_bytes())
                    .map_err(|e| ApiError::from(StorageError::other(format!("Invalid content MD5: {e}"))))?;
                Some(hex_simd::encode_to_string(&md5, hex_simd::AsciiCase::Lower))
            }
            Some(PutObjectContentMd5::Hex(md5hex)) => Some(md5hex),
            None => None,
        };

        let mut sha256hex = get_content_sha256_with_query(headers, query);
        rustfs_io_metrics::record_put_object_stage_duration_from("app_checksum_input_prepare", checksum_input_stage_start);

        let mut write_plan = WritePlan::new();
        // Additional-checksum (XXHash3/64/128, SHA-512) values to echo on the PutObject
        // response (#1256); captured at want_checksum set points before opts is moved.
        let mut put_extra_checksum_headers: Vec<(&'static str, String)> = Vec::new();
        let cache_adapter = self.object_data_cache();
        // Skip fill-on-put for inbound replication PUTs: a replication write
        // targeting an actively locked version commits metadata-only and
        // preserves the existing payload on disk, so caching the incoming wire
        // body under the preserved ETag/version would poison cache reads.
        let fill_on_put_collector = if inbound_replication_put {
            None
        } else {
            put_body_cache_collector(&cache_adapter, size, should_compress, ciphertext_passthrough, headers)
        };
        let reader_prepare_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let registered_body = matches!(
            origin,
            PutObjectOrigin::S3 {
                registered_body: true,
                ..
            }
        );
        let mut reader = if should_compress {
            let compressed_reader_stage_start = put_stage_metrics_enabled.then(Instant::now);
            let body = tokio::io::BufReader::with_capacity(
                buffer_size,
                upload_frame_reader(body.map(|f| f.map_err(s3s_body_error_to_io))),
            );
            let algorithm = CompressionAlgorithm::default();
            insert_str(&mut metadata, SUFFIX_COMPRESSION, compression_metadata_value(algorithm));
            insert_str(&mut metadata, SUFFIX_ACTUAL_SIZE, size.to_string());

            let mut hrd =
                HashReader::from_stream_with_etag(body, size, size, md5hex.take(), sha256hex.take(), false, etag_algorithm)
                    .map_err(ApiError::from)?;

            if let Err(err) = hrd.add_checksum(checksum_headers, trailing_headers.clone(), false) {
                return Err(ApiError::from(err).into());
            }

            opts.want_checksum = hrd.checksum();
            put_extra_checksum_headers = additional_checksum_echo_pairs(&opts.want_checksum);
            insert_str(&mut opts.user_defined, SUFFIX_COMPRESSION, compression_metadata_value(algorithm));
            insert_str(&mut opts.user_defined, SUFFIX_ACTUAL_SIZE, size.to_string());

            size = HashReader::SIZE_PRESERVE_LAYER;
            write_plan = write_plan.with_compression(algorithm);
            rustfs_io_metrics::record_put_object_stage_duration_from(
                "app_reader_prepare_compressed",
                compressed_reader_stage_start,
            );
            hrd
        } else {
            if use_zero_copy_eager_put_path {
                let zero_copy_start = std::time::Instant::now();
                let eager_read_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let eager_body = read_zero_copy_put_body_exact(body, body_size as usize, registered_body).await?;
                rustfs_io_metrics::record_put_object_stage_duration_from("app_body_eager_read_zero_copy", eager_read_stage_start);
                if record_s3_metrics {
                    rustfs_io_metrics::record_zero_copy_write(
                        body_size as usize,
                        zero_copy_start.elapsed().as_secs_f64() * 1000.0,
                    );
                }
                let hash_reader_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let reader =
                    HashReader::from_stream_with_etag(eager_body, size, actual_size, md5hex, sha256hex, false, etag_algorithm)
                        .map_err(ApiError::from)?;
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_hash_reader_setup_zero_copy",
                    hash_reader_stage_start,
                );
                reader
            } else if use_empty_or_small_eager_put_path {
                if (body_size as usize) <= POOL_BYPASS_MAX_SIZE {
                    // Bypass BytesPool for very small objects to avoid Small-tier
                    // Mutex contention under high concurrency. Direct allocation
                    // for ≤4KiB is negligible cost.
                    let eager_read_stage_start = put_stage_metrics_enabled.then(Instant::now);
                    let eager_body = read_small_put_body_exact_direct(
                        upload_frame_reader(body.map(|f| f.map_err(s3s_body_error_to_io))),
                        body_size as usize,
                    )
                    .await?;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        "app_body_eager_read_small_direct",
                        eager_read_stage_start,
                    );
                    let hash_reader_stage_start = put_stage_metrics_enabled.then(Instant::now);
                    let reader = HashReader::from_stream_with_etag(
                        eager_body,
                        size,
                        actual_size,
                        md5hex,
                        sha256hex,
                        false,
                        etag_algorithm,
                    )
                    .map_err(ApiError::from)?;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        "app_hash_reader_setup_small_direct",
                        hash_reader_stage_start,
                    );
                    reader
                } else {
                    let pool = get_concurrency_manager().bytes_pool();
                    let eager_read_stage_start = put_stage_metrics_enabled.then(Instant::now);
                    let eager_body = read_small_put_body_exact_pooled(
                        upload_frame_reader(body.map(|f| f.map_err(s3s_body_error_to_io))),
                        body_size as usize,
                        pool.as_ref(),
                    )
                    .await?;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        "app_body_eager_read_small_pooled",
                        eager_read_stage_start,
                    );
                    let hash_reader_stage_start = put_stage_metrics_enabled.then(Instant::now);
                    let eager_reader = PooledBufferReader::new(eager_body, body_size as usize);
                    let reader = HashReader::from_stream_with_etag(
                        eager_reader,
                        size,
                        actual_size,
                        md5hex,
                        sha256hex,
                        false,
                        etag_algorithm,
                    )
                    .map_err(ApiError::from)?;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        "app_hash_reader_setup_small_pooled",
                        hash_reader_stage_start,
                    );
                    reader
                }
            } else {
                let streaming_reader_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let collector = fill_on_put_collector.clone();
                let body = upload_frame_reader(body.map(move |f| {
                    let f = f.map_err(s3s_body_error_to_io);
                    if let (Some(collector), Ok(frame)) = (&collector, &f) {
                        collector
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner())
                            .push(retained_put_frame(frame.clone(), registered_body));
                    }
                    f
                }));
                let reader = HashReader::from_stream_with_etag(body, size, actual_size, md5hex, sha256hex, false, etag_algorithm)
                    .map_err(ApiError::from)?;
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_reader_prepare_streaming",
                    streaming_reader_stage_start,
                );
                reader
            }
        };
        rustfs_io_metrics::record_put_object_stage_duration_from("app_reader_prepare", reader_prepare_stage_start);

        if size >= 0 {
            let checksum_setup_stage_start = put_stage_metrics_enabled.then(Instant::now);
            if let Err(err) = reader.add_checksum(checksum_headers, trailing_headers.clone(), false) {
                return Err(ApiError::from(err).into());
            }

            opts.want_checksum = reader.checksum();
            put_extra_checksum_headers = additional_checksum_echo_pairs(&opts.want_checksum);
            rustfs_io_metrics::record_put_object_stage_duration_from("app_reader_checksum_setup", checksum_setup_stage_start);
        }
        if record_s3_metrics {
            rustfs_io_metrics::record_put_object_path(put_path);
        }
        rustfs_io_metrics::record_put_object_stage_duration_from("ingress_prepare", ingress_stage_start);

        let (mut completion, request_context) = match &mut origin {
            PutObjectOrigin::Managed {
                request_context,
                completion,
                ..
            } => (
                PutObjectCompletion::S3(
                    completion
                        .take()
                        .ok_or_else(|| rustfs_s3_types::s3_error!(InternalError, "managed completion owner is missing"))?,
                ),
                request_context.clone(),
            ),
            PutObjectOrigin::S3 { req, event_name, .. } => (
                PutObjectCompletion::S3(OperationHelper::from_view(&req.audit_view(), *event_name, S3Operation::PutObject)),
                req.request_context().cloned(),
            ),
            PutObjectOrigin::Internal {
                principal_id,
                emit_events,
                ..
            } => {
                let principal_id = *principal_id;
                let request_context = request_context::RequestContext::fallback();
                let event = emit_events.then(|| {
                    InternalPutObjectEvent::new(
                        current_notify_interface_for_context(self.context.as_deref()),
                        request_context.clone(),
                        EventName::ObjectCreatedPut,
                        &bucket,
                        &key,
                        principal_id,
                    )
                    .map(|event| event.with_bucket_incarnation(opts.expected_bucket_incarnation_id))
                });
                (PutObjectCompletion::Internal(event.flatten().map(Box::new)), Some(request_context))
            }
        };
        // Apply encryption using unified SSE API.
        let encryption_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let write_principal = origin.sse_principal();
        let encryption_request = EncryptionRequest {
            bucket: &bucket,
            key: &key,
            server_side_encryption: effective_sse.clone(),
            ssekms_key_id: effective_kms_key_id.clone(),
            ssekms_context,
            sse_customer_algorithm: sse_customer_algorithm.clone(),
            sse_customer_key,
            sse_customer_key_md5: sse_customer_key_md5.clone(),
            content_size: actual_size,
            principal: write_principal.as_ref(),
        };

        // SSE-C ciphertext passthrough must skip sse_encryption entirely: an
        // explicit guard is required because prepare_sse_configuration inside
        // it falls back to the bucket default encryption config and would
        // double-encrypt the already-encrypted body.
        let encryption_material = match &origin {
            PutObjectOrigin::Managed { context, .. } if context.encryption() == &ManagedEncryption::Unencrypted => None,
            _ if opts.preserve_ciphertext => None,
            _ => match crate::storage::sse::sse_encryption_with_bucket_key(encryption_request, bucket_key_enabled).await {
                Ok(material) => material,
                Err(err) => return Err(fail_put_object(completion, err.into())),
            },
        };
        if matches!(&origin, PutObjectOrigin::Managed { context, .. } if context.encryption() != &ManagedEncryption::Unencrypted)
            && encryption_material.is_none()
        {
            return Err(fail_put_object(
                completion,
                rustfs_s3_types::s3_error!(InternalError, "requested managed encryption material is unavailable"),
            ));
        }

        if let Some(material) = encryption_material {
            effective_sse = Some(material.server_side_encryption.clone());
            effective_kms_key_id = material.response_kms_key_id();

            write_plan = write_plan.with_encryption(material.write_encryption(None));

            let encryption_metadata = encryption_material_to_metadata(&material)?;
            metadata.extend(encryption_metadata.clone());
            opts.user_defined.extend(encryption_metadata);
            if opts.want_checksum.is_some() {
                insert_str(&mut metadata, SUFFIX_PLAINTEXT_CHECKSUM, "true".to_string());
                insert_str(&mut opts.user_defined, SUFFIX_PLAINTEXT_CHECKSUM, "true".to_string());
            }
        }

        reader = write_plan.apply(reader, actual_size).map_err(ApiError::from)?;
        if let Some(control) = progress_control {
            if !should_compress
                && (use_zero_copy_eager_put_path || use_empty_or_small_eager_put_path)
                && trailing_headers.is_none()
            {
                control.finish();
            } else {
                use rustfs_rio::HashReaderMut;
                let inner = reader.take_inner();
                reader.inner = rustfs_rio::boxed_reader(super::request_body::DemandReader::new(inner, control));
            }
        }
        rustfs_io_metrics::record_put_object_stage_duration_from("app_encryption_prepare", encryption_stage_start);

        let reader = PutObjReader::new(reader);

        let mt2 = metadata.clone();
        opts.user_defined.extend(metadata);
        let ec_block_size_hint_resolution = resolve_ec_block_size_hint(
            ec_block_size_hint.as_deref(),
            rustfs_utils::get_env_bool(
                rustfs_config::ENV_EC_BLOCK_SIZE_HINT_ENABLE,
                rustfs_config::DEFAULT_EC_BLOCK_SIZE_HINT_ENABLE,
            ),
            rustfs_utils::get_env_bool(
                rustfs_config::ENV_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED,
                rustfs_config::DEFAULT_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED,
            ),
            ec_block_size_hint_write_eligible(should_compress, server_side_encryption_requested, inbound_replication_put, &opts),
        )
        .map_err(|err| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, format!("invalid rustfs-ec-block-size-hint: {err}"))
        })?;
        // The historical 1 MiB layout is already the storage default.  Do not
        // carry a redundant transient marker for that value: it only adds
        // compatibility-metadata work to the hot PUT path.  The persisted
        // FileInfo still records the authoritative block size and response
        // projection remains unchanged.
        if matches!(ec_block_size_hint_resolution.outcome, EcBlockSizeHintOutcome::Applied)
            && ec_block_size_hint_resolution.effective_block_size != DEFAULT_EC_BLOCK_SIZE
        {
            rustfs_utils::http::metadata_compat::insert_str(
                &mut opts.user_defined,
                EC_BLOCK_SIZE_HINT_INTERNAL_SUFFIX,
                ec_block_size_hint_resolution.effective_block_size.to_string(),
            );
        }
        let request_id = request_context
            .as_ref()
            .map(|ctx| ctx.request_id.clone())
            .unwrap_or_else(|| request_context::RequestContext::fallback().request_id);

        // Compute the replication decision exactly once per PUT. The same
        // immutable `dsc` drives both the pending metadata written below and the
        // post-commit schedule (see the reuse site further down), so a
        // replication-config hot update can no longer split the two phases
        // (https://github.com/rustfs/backlog/issues/1320).
        let replication_decision_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let dsc = must_replicate_object(
            &bucket,
            &key,
            &mt2,
            "".to_string(),
            opts.delete_marker_replication_status(),
            opts.replication_request,
        )
        .await;
        rustfs_io_metrics::record_put_object_stage_duration_from("app_replication_decision", replication_decision_stage_start);

        if dsc.replicate_any() {
            opts.drop_lockless_cache_write();
            insert_str(&mut opts.user_defined, SUFFIX_REPLICATION_GENERATION, Uuid::new_v4().to_string());
            insert_str(
                &mut opts.user_defined,
                SUFFIX_REPLICATION_TIMESTAMP,
                jiff::ZonedDateTime::now().to_string(),
            );
            insert_str(
                &mut opts.user_defined,
                SUFFIX_REPLICATION_STATUS,
                dsc.pending_status().unwrap_or_default(),
            );
        }

        let cache_invalidate_before_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let _ = invalidate_object_data_cache_before_mutation(&cache_adapter, &bucket, &key).await;
        rustfs_io_metrics::record_put_object_stage_duration_from(
            "app_cache_invalidate_before",
            cache_invalidate_before_stage_start,
        );

        let store_put_watchdog = tokio_util::sync::CancellationToken::new();
        spawn_traced({
            let store_put_watchdog = store_put_watchdog.clone();
            let request_id = request_id.clone();
            let bucket = bucket.clone();
            let key = key.clone();
            async move {
                tokio::select! {
                    _ = store_put_watchdog.cancelled() => {}
                    _ = tokio::time::sleep(PUT_OBJECT_STORE_WARN_THRESHOLD) => {
                        warn!(
                            target: "rustfs::app::object_usecase",
                            event = EVENT_PUT_OBJECT_STORE_INFLIGHT_SLOW,
                            component = LOG_COMPONENT_APP,
                            subsystem = LOG_SUBSYSTEM_OBJECT,
                            request_id = %request_id,
                            bucket = %bucket,
                            key = %key,
                            put_path = %put_path,
                            object_size = actual_size,
                            threshold_ms = PUT_OBJECT_STORE_WARN_THRESHOLD.as_millis() as u64,
                            state = "store_put_pending",
                            "PutObject store write remains in flight"
                        );
                    }
                }
            }
        });

        let object_traffic_health = if use_zero_copy_eager_put_path || use_empty_or_small_eager_put_path {
            self.object_traffic_health()
        } else {
            None
        };
        #[cfg(test)]
        let _ = PUT_STORAGE_TEST_COMPLETION.try_with(|observed| observed.set(Some(opts.write_completion)));
        #[cfg(test)]
        let injected_commit_error = injected_put_storage_failure(PutStorageTestStage::Commit);
        let put_commit_future = {
            let bucket = bucket.clone();
            let key = key.clone();
            let put_admission = put_admission;
            let table_publication_guard = origin.take_table_publication_guard();
            let managed_lifecycle_guard = origin.take_managed_lifecycle_guard();
            let table_data_plane_publication_guards = origin.table_data_plane_publication_guards();
            // Keep the large commit future off the request stack when propagating task-local context.
            Box::pin(async move {
                // The response and usage delta describe this commit, even if the
                // bucket's versioning configuration changes after publication.
                let put_versioned = opts.versioned;
                let _table_publication_guard = table_publication_guard;
                let _managed_lifecycle_guard = managed_lifecycle_guard;
                let _table_data_plane_publication_guards = table_data_plane_publication_guards;
                let _put_admission = put_admission;
                let object_traffic_progress = object_traffic_health
                    .as_deref()
                    .and_then(ObjectTrafficHealth::track_write_storage);
                let mut reader = reader;
                let store_put_stage_start = put_stage_metrics_enabled.then(Instant::now);
                #[cfg(test)]
                if let Some(err) = injected_commit_error {
                    store_put_watchdog.cancel();
                    return Err(ApiError::from(err).into());
                }
                rustfs_io_metrics::put_path::mark(rustfs_io_metrics::put_path::Step::Store);
                let (obj_info, backfilled_old_current_size) = match store
                    .put_object_with_old_current_size(&bucket, &key, &mut reader, &opts)
                    .await
                    .map_err(ApiError::from)
                {
                    Ok(obj_info) => {
                        store_put_watchdog.cancel();
                        debug!(
                            target: "rustfs::app::object_usecase",
                            event = EVENT_PUT_OBJECT_STORE_RETURNED,
                            component = LOG_COMPONENT_APP,
                            subsystem = LOG_SUBSYSTEM_OBJECT,
                            request_id = %request_id,
                            bucket = %bucket,
                            key = %key,
                            put_path = %put_path,
                            object_size = actual_size,
                            duration_ms = start_time.elapsed().as_millis() as u64,
                            result = "success",
                            "PutObject store write returned"
                        );
                        obj_info
                    }
                    Err(err) => {
                        store_put_watchdog.cancel();
                        rustfs_io_metrics::record_put_object_stage_duration_from("app_store_put", store_put_stage_start);
                        if let Some(suppressed_errors) = PUT_FAILURE_LOGS.claim() {
                            let diagnostic = err.diagnostic();
                            let duration_ms = start_time.elapsed().as_millis() as u64;
                            let is_server_error = err.code.status_code().is_none_or(|status| status.is_server_error());
                            if is_server_error {
                                error!(
                                    target: "rustfs::app::object_usecase",
                                    event = EVENT_PUT_OBJECT_STORE_RETURNED,
                                    component = LOG_COMPONENT_APP,
                                    subsystem = LOG_SUBSYSTEM_OBJECT,
                                    request_id = %request_id,
                                    bucket = %bucket,
                                    key = %key,
                                    put_path = %put_path,
                                    object_size = actual_size,
                                    duration_ms,
                                    result = "error",
                                    error_code = %err.code.as_str(),
                                    storage_error_code = ?diagnostic.storage_code,
                                    lock_failure_reason = diagnostic.lock_reason,
                                    io_error_kind = ?diagnostic.io_kind,
                                    rpc_error_code = ?diagnostic.rpc_code,
                                    pool_metadata_reason = diagnostic.pool_metadata.map(|context| context.reason),
                                    pool_metadata_phase = diagnostic.pool_metadata.map(|context| context.phase),
                                    pool_metadata_since_unix_secs = diagnostic.pool_metadata.map(|context| context.since_unix_secs),
                                    source_chain_truncated = diagnostic.truncated,
                                    suppressed_errors,
                                    "PutObject store write returned"
                                );
                            } else {
                                warn!(
                                    target: "rustfs::app::object_usecase",
                                    event = EVENT_PUT_OBJECT_STORE_RETURNED,
                                    component = LOG_COMPONENT_APP,
                                    subsystem = LOG_SUBSYSTEM_OBJECT,
                                    request_id = %request_id,
                                    bucket = %bucket,
                                    key = %key,
                                    put_path = %put_path,
                                    object_size = actual_size,
                                    duration_ms,
                                    result = "error",
                                    error_code = %err.code.as_str(),
                                    storage_error_code = ?diagnostic.storage_code,
                                    lock_failure_reason = diagnostic.lock_reason,
                                    io_error_kind = ?diagnostic.io_kind,
                                    rpc_error_code = ?diagnostic.rpc_code,
                                    pool_metadata_reason = diagnostic.pool_metadata.map(|context| context.reason),
                                    pool_metadata_phase = diagnostic.pool_metadata.map(|context| context.phase),
                                    pool_metadata_since_unix_secs = diagnostic.pool_metadata.map(|context| context.since_unix_secs),
                                    source_chain_truncated = diagnostic.truncated,
                                    suppressed_errors,
                                    "PutObject store write returned"
                                );
                            }
                        }
                        return Err(err.into());
                    }
                };
                rustfs_io_metrics::put_path::mark(rustfs_io_metrics::put_path::Step::StoreEnd);
                rustfs_io_metrics::record_put_object_stage_duration_from("app_store_put", store_put_stage_start);
                drop(_put_admission);
                drop(object_traffic_progress);
                #[cfg(test)]
                wait_for_put_post_store_test_hook(&bucket).await;

                let post_store_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let transition_enqueue_stage_start = put_stage_metrics_enabled.then(Instant::now);
                maybe_enqueue_transition_immediate(&obj_info, LcEventSrc::S3PutObject, opts.expected_bucket_incarnation_id).await;
                rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Transition);
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_post_store_transition_enqueue",
                    transition_enqueue_stage_start,
                );

                let cache_invalidate_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let _ = invalidate_object_data_cache_after_put_success(&cache_adapter, &bucket, &key).await;
                if let Some(collector) = fill_on_put_collector.as_ref() {
                    fill_object_data_cache_after_put(&cache_adapter, &bucket, &key, &obj_info, collector).await;
                }
                rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Cache);
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_post_store_data_cache_invalidate",
                    cache_invalidate_stage_start,
                );

                let quota_size_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let committed_size = quota_accounting_object_size(&obj_info, quota_enabled)?;
                rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Quota);
                rustfs_io_metrics::record_put_object_stage_duration_from("app_post_store_quota_size", quota_size_stage_start);
                let usage_memory_stage_start = put_stage_metrics_enabled.then(Instant::now);
                record_committed_usage(
                    &bucket,
                    &obj_info,
                    prelookup_previous_current_size,
                    backfilled_old_current_size,
                    committed_size,
                    put_versioned,
                )
                .await;
                rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Usage);
                rustfs_io_metrics::record_put_object_stage_duration_from("app_post_store_usage_memory", usage_memory_stage_start);

                if dsc.replicate_any() {
                    let replication_schedule_stage_start = put_stage_metrics_enabled.then(Instant::now);
                    schedule_object_replication(obj_info.clone(), store, dsc, opts.expected_bucket_incarnation_id).await;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        "app_post_store_replication_schedule",
                        replication_schedule_stage_start,
                    );
                }

                rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Repl);
                let dirty_usage_stage_start = put_stage_metrics_enabled.then(Instant::now);
                rustfs_scanner::record_dirty_usage_object_from_producer(
                    &bucket,
                    &key,
                    rustfs_scanner::SegmentInvalidationProducerIdentity::PutObject,
                );
                rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Dirty);
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_post_store_dirty_usage_record",
                    dirty_usage_stage_start,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from("app_post_store_bookkeeping", post_store_stage_start);

                let capacity_update_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let manager = get_capacity_manager();
                manager.record_write_operation().await;
                rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Capacity);
                rustfs_io_metrics::record_put_object_stage_duration_from("app_capacity_update", capacity_update_stage_start);

                Ok::<_, S3Error>(PutObjectCommitResult { obj_info, put_versioned })
            })
        };
        #[cfg(feature = "diagnostic-read-version-caller")]
        let put_commit_future = crate::app::storage_api::diagnostic::with_read_version_spawn_context(
            crate::app::storage_api::diagnostic::ReadVersionEntrySource::AppPutOwner,
            crate::app::storage_api::diagnostic::ReadVersionContextBoundary::AppPutOwner,
            put_commit_future,
        );
        #[cfg(not(feature = "diagnostic-read-version-caller"))]
        let put_commit_future = rustfs_io_metrics::s3_http_metrics::with_s3_http_operation_context(
            rustfs_io_metrics::s3_http_metrics::current_s3_http_operation_context(),
            put_commit_future,
        );
        let commit_stage_guard = large_put_stage_guard.take();
        let commit_owner_submit_started = record_s3_metrics.then(rustfs_io_metrics::put_stage_timer).flatten();
        let mutation_owner = DetachedMutationOwnerGuard::acquire();
        let put_commit = spawn_traced_join(rustfs_io_metrics::put_path::carry(async move {
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_APP_PUT_COMMIT_OWNER_SUBMIT_TO_START,
                commit_owner_submit_started,
            );
            let commit_stage_start = put_stage_metrics_enabled.then(Instant::now);
            let result = std::panic::AssertUnwindSafe(put_commit_future).catch_unwind().await;
            rustfs_io_metrics::record_put_object_stage_duration_from("store_commit", commit_stage_start);
            let PutObjectCommitResult { obj_info, put_versioned } = match result {
                Ok(Ok(result)) => {
                    if let Some(guard) = commit_stage_guard {
                        let committed_bytes = u64::try_from(actual_size)
                            .ok()
                            .or_else(|| u64::try_from(result.obj_info.get_actual_size().ok()?).ok())
                            .unwrap_or_default();
                        guard.complete_ok(committed_bytes);
                    }
                    result
                }
                Ok(Err(err)) => {
                    if let Some(guard) = commit_stage_guard {
                        guard.fail(crate::error::classify_post_admission_write_failure(&err));
                    }
                    put_request_guard.finish_err();
                    return Err(fail_put_object(completion, err));
                }
                Err(_) => {
                    if let Some(guard) = commit_stage_guard {
                        guard.fail(rustfs_io_metrics::ForegroundWriteStageOutcome::ClientOrOtherError);
                    }
                    put_request_guard.finish_err();
                    return Err(fail_put_object(
                        completion,
                        rustfs_s3_types::s3_error!(InternalError, "put object commit owner task panicked"),
                    ));
                }
            };
            if completion.wants_object_info() {
                completion = completion.object(obj_info.clone());
                if let Some(version_id) = obj_info.version_id {
                    completion = completion.version_id(version_id.to_string());
                }
            }
            rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::OwnerReady);
            Ok(PutObjectCommitted {
                obj_info,
                put_versioned,
                effective_sse,
                effective_kms_key_id,
                sse_customer_algorithm,
                sse_customer_key_md5,
                put_extra_checksum_headers,
                ec_block_size_hint_outcome: ec_block_size_hint_resolution.outcome,
                completion: Some(completion),
                _mutation_owner: mutation_owner,
                put_request_guard,
                record_s3_metrics,
                bucket,
                key,
                concurrent_put_requests,
                buffer_size,
                start_time,
                size,
                use_zero_copy_eager_put_path,
            })
        }));
        let result = if let Some(cancellation) = eager_put_commit_cancellation {
            EagerPutCommitOwner::new(put_commit, cancellation, EAGER_PUT_COMMIT_CANCELLATION_GRACE)
                .join()
                .await
        } else {
            put_commit.await
        };
        rustfs_io_metrics::put_path::detail(rustfs_io_metrics::put_path::Detail::Resumed);
        result.map_err(|_| rustfs_s3_types::s3_error!(InternalError, "put object commit owner task failed"))?
        }.await;
        if let Err(ref err) = post_admission_result
            && let Some(guard) = large_put_stage_guard.take()
        {
            guard.fail(crate::error::classify_post_admission_write_failure(err));
        }
        post_admission_result
    }
}

pub(crate) async fn record_committed_usage(
    bucket: &str,
    object: &ObjectInfo,
    previous_current_size: Option<Option<u64>>,
    renamed_current_size: Option<OldCurrentSize>,
    size: u64,
    versioned: bool,
) {
    if let Some(receipt) = object.put_usage {
        receipt.record(bucket, size).await;
        return;
    }
    match previous_current_size.or_else(|| previous_current_size_from_backfill(renamed_current_size)) {
        Some(previous) if versioned => record_bucket_object_version_write_memory(bucket, previous, size).await,
        Some(previous) => record_bucket_object_write_memory(bucket, previous, size).await,
        None => record_bucket_object_write_unknown_previous_memory(bucket, size, versioned).await,
    }
}

/// rustfs/backlog#1009: map the rename_data old-size backfill onto the
/// `previous_current_size` value the usage-accounting helpers expect. Outer
/// `None` = unknown (no quorum agreement, or a peer predates the field) — the
/// caller must fall back to the degraded accounting path.
fn previous_current_size_from_backfill(backfill: Option<OldCurrentSize>) -> Option<Option<u64>> {
    backfill.map(|observation| match observation {
        OldCurrentSize::Present(size) => Some(size.max(0) as u64),
        OldCurrentSize::Absent => None,
    })
}

/// Plaintext size of a compressed SSE-C passthrough body, restored from the
/// replication transport headers into the object metadata (backlog#2363).
fn passthrough_compressed_actual_size(user_defined: &HashMap<String, String>) -> Option<i64> {
    if !rustfs_utils::http::contains_key_str(user_defined, SUFFIX_COMPRESSION) {
        return None;
    }
    rustfs_utils::http::get_str(user_defined, SUFFIX_ACTUAL_SIZE)?
        .parse::<i64>()
        .ok()
        .filter(|size| *size >= 0)
}

#[cfg(test)]
#[path = "put_tests.rs"]
mod tests;

/// Test-only request body that records how often it is polled, so admission
/// tests can prove a rejection happened before any body byte was requested.
#[cfg(test)]
pub(crate) struct PollCountingBody {
    pub(crate) polls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
}

#[cfg(test)]
impl PollCountingBody {
    pub(crate) fn native_body() -> (NativeBody, std::sync::Arc<std::sync::atomic::AtomicUsize>) {
        let polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let body_polls = std::sync::Arc::clone(&polls);
        let body = super::native_body::from_io_stream(futures::stream::repeat_with(move || {
            body_polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Bytes::from_static(b"x"))
        }));
        (body, polls)
    }
}

#[cfg(test)]
impl Stream for PollCountingBody {
    type Item = Result<Bytes, StdError>;

    fn poll_next(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Poll::Ready(Some(Ok(Bytes::from_static(b"x"))))
    }
}

#[cfg(test)]
mod oversize_single_upload_tests {
    use super::*;

    #[test]
    fn reject_oversize_single_upload_enforces_the_single_request_ceiling() {
        let ceiling = i64::try_from(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE).expect("ceiling fits i64");

        assert!(reject_oversize_single_upload(0).is_ok());
        assert!(reject_oversize_single_upload(ceiling).is_ok(), "exact ceiling is allowed");
        assert!(reject_oversize_single_upload(-1).is_ok(), "unknown length is left to later validation");

        let err = reject_oversize_single_upload(ceiling + 1).expect_err("one byte over must be rejected");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::EntityTooLarge);
        assert_eq!(err.message(), Some("Your proposed upload exceeds the maximum allowed object size."));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn put_object_echoes_and_verifies_hoisted_checksum_headers() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};

        let (store, context) = crate::app::object::test_support::real_store_test_context().await;
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let bucket = format!("put-hoisted-checksum-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");

        let payload = b"hoisted-put-checksum-payload";
        let expected_sha256 = {
            use sha2::{Digest, Sha256};
            base64_simd::STANDARD.encode_to_string(Sha256::digest(payload))
        };

        // 1. Hoisted checksum + algorithm in headers (with DTO checksum fields None) succeeds and echoes checksum.
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-amz-checksum-sha256",
            http::HeaderValue::from_str(&expected_sha256).expect("sha256 header"),
        );
        headers.insert("x-amz-sdk-checksum-algorithm", http::HeaderValue::from_static("SHA256"));
        let envelope = crate::app::RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: http::Method::PUT,
                uri: http::Uri::from_static("/bucket/checked.txt"),
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        );
        let input = PutObjectWriteInput {
            bucket: bucket.clone(),
            key: "checked.txt".to_owned(),
            body: Some(NativeBody::from_bytes(Bytes::from_static(payload))),
            content_length: Some(payload.len() as i64),
            ..Default::default()
        };
        let output = Box::pin(usecase.execute_put_object(envelope, input))
            .await
            .expect("PUT with hoisted checksum should succeed");
        assert_eq!(output.checksum_sha256.as_deref(), Some(expected_sha256.as_str()));

        // 2. Mismatched hoisted checksum fails validation.
        let mut bad_headers = HeaderMap::new();
        bad_headers.insert(
            "x-amz-checksum-sha256",
            http::HeaderValue::from_static("AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="),
        );
        bad_headers.insert("x-amz-sdk-checksum-algorithm", http::HeaderValue::from_static("SHA256"));
        let bad_envelope = crate::app::RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method: http::Method::PUT,
                uri: http::Uri::from_static("/bucket/bad.txt"),
                headers: bad_headers,
                credentials: None,
                region: None,
                service: None,
            },
            http::Extensions::new(),
        );
        let bad_input = PutObjectWriteInput {
            bucket: bucket.clone(),
            key: "bad.txt".to_owned(),
            body: Some(NativeBody::from_bytes(Bytes::from_static(payload))),
            content_length: Some(payload.len() as i64),
            ..Default::default()
        };
        let err = Box::pin(usecase.execute_put_object(bad_envelope, bad_input))
            .await
            .expect_err("PUT with mismatched hoisted checksum must fail");
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::BadDigest);

        store
            .delete_bucket(
                &bucket,
                &DeleteBucketOptions {
                    force: true,
                    ..Default::default()
                },
            )
            .await
            .expect("clean up hoisted checksum bucket");
    }
}
