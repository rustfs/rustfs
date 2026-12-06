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
    chunks: Vec<Bytes>,
    chunk_index: usize,
    chunk_offset: usize,
}

impl ChunkedBytesReader {
    fn new(chunks: Vec<Bytes>) -> Self {
        Self {
            chunks,
            chunk_index: 0,
            chunk_offset: 0,
        }
    }
}

impl AsyncRead for ChunkedBytesReader {
    fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        while self.chunk_index < self.chunks.len() {
            let chunk = &self.chunks[self.chunk_index];
            if self.chunk_offset >= chunk.len() {
                self.chunk_index += 1;
                self.chunk_offset = 0;
                continue;
            }

            let remaining = &chunk[self.chunk_offset..];
            let to_read = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..to_read]);
            self.chunk_offset += to_read;
            return Poll::Ready(Ok(()));
        }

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
    is_sse_kms_requested(input, headers)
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
        (Box::pin(self.execute_put_object_inner(envelope, input)) as futures::future::BoxFuture<'_, _>).await
    }

    async fn replication_put_may_bypass_governance(envelope: &mut RequestEnvelope) -> S3Result<bool> {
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

        if let Some(context) = &self.context {
            let _ = context.object_store();
        }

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
            return Box::pin(self.execute_put_object_extract_owned(envelope, input)).await;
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
            self.check_bucket_quota(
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
        let bucket_sse_config = match &origin {
            PutObjectOrigin::Managed { .. } => None,
            PutObjectOrigin::S3 { .. } | PutObjectOrigin::Internal { .. } => {
                let config = load_bucket_default_sse_config(&bucket).await;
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

        // Validate SSE-C headers early: reject partial/invalid combinations per S3 spec
        validate_sse_headers_for_write(
            effective_sse.as_deref(),
            effective_kms_key_id.as_ref(),
            extract_ssekms_context_from_headers(headers)?.as_ref(),
            sse_customer_algorithm.as_ref(),
            sse_customer_key.as_ref(),
            sse_customer_key_md5.as_ref(),
            true, // PutObject requires all three: algorithm, key, key_md5
        )?;

        let mut metadata = user_metadata;
        let has_explicit_object_lock_retention = object_lock.mode.is_some()
            || object_lock.retain_until_date.is_some()
            || has_replication_retention_update(headers, inbound_replication_put);
        let object_lock_config_stage_start = put_stage_metrics_enabled.then(Instant::now);
        let object_lock_config_state = match &origin {
            // Managed admission verified persisted configuration under its retained lifecycle guard.
            PutObjectOrigin::Managed { .. } => metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
            PutObjectOrigin::S3 { .. } | PutObjectOrigin::Internal { .. } => {
                load_bucket_object_lock_config_state(&bucket).await?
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
            PutObjectOrigin::S3 { .. } | PutObjectOrigin::Internal { .. } => put_opts_with_replication_authorization(
                &bucket,
                &key,
                version_id.clone(),
                headers,
                metadata.clone(),
                origin.replication_request_authorized(),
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
        let ssekms_context = extract_ssekms_context_from_headers(headers)?;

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
            _ => match sse_encryption(encryption_request).await {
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
                                duration_ms = start_time.elapsed().as_millis() as u64,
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
                        return Err(err.into());
                    }
                };
                rustfs_io_metrics::record_put_object_stage_duration_from("app_store_put", store_put_stage_start);
                drop(_put_admission);
                drop(object_traffic_progress);
                #[cfg(test)]
                wait_for_put_post_store_test_hook(&bucket).await;

                let post_store_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let transition_enqueue_stage_start = put_stage_metrics_enabled.then(Instant::now);
                maybe_enqueue_transition_immediate(&obj_info, LcEventSrc::S3PutObject, opts.expected_bucket_incarnation_id).await;
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_post_store_transition_enqueue",
                    transition_enqueue_stage_start,
                );

                let cache_invalidate_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let _ = invalidate_object_data_cache_after_put_success(&cache_adapter, &bucket, &key).await;
                if let Some(collector) = fill_on_put_collector.as_ref() {
                    fill_object_data_cache_after_put(&cache_adapter, &bucket, &key, &obj_info, collector).await;
                }
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_post_store_data_cache_invalidate",
                    cache_invalidate_stage_start,
                );

                let quota_size_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let committed_size = quota_accounting_object_size(&obj_info, quota_enabled)?;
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
                rustfs_io_metrics::record_put_object_stage_duration_from("app_post_store_usage_memory", usage_memory_stage_start);

                if dsc.replicate_any() {
                    let replication_schedule_stage_start = put_stage_metrics_enabled.then(Instant::now);
                    schedule_object_replication(obj_info.clone(), store, dsc, opts.expected_bucket_incarnation_id).await;
                    rustfs_io_metrics::record_put_object_stage_duration_from(
                        "app_post_store_replication_schedule",
                        replication_schedule_stage_start,
                    );
                }

                let dirty_usage_stage_start = put_stage_metrics_enabled.then(Instant::now);
                rustfs_scanner::record_dirty_usage_object_from_producer(
                    &bucket,
                    &key,
                    rustfs_scanner::SegmentInvalidationProducerIdentity::PutObject,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from(
                    "app_post_store_dirty_usage_record",
                    dirty_usage_stage_start,
                );
                rustfs_io_metrics::record_put_object_stage_duration_from("app_post_store_bookkeeping", post_store_stage_start);

                let capacity_update_stage_start = put_stage_metrics_enabled.then(Instant::now);
                let manager = get_capacity_manager();
                manager.record_write_operation().await;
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
        let put_commit = spawn_traced_join(async move {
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
        });
        let result = if let Some(cancellation) = eager_put_commit_cancellation {
            EagerPutCommitOwner::new(put_commit, cancellation, EAGER_PUT_COMMIT_CANCELLATION_GRACE)
                .join()
                .await
        } else {
            put_commit.await
        };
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
mod tests {
    #[test]
    fn collected_put_body_joins_frames_only_when_they_match_the_size() {
        let collector: super::PutBodyCacheCollector =
            Arc::new(Mutex::new(vec![Bytes::from_static(b"he"), Bytes::from_static(b"llo")]));
        assert_eq!(super::collected_put_body(&collector, 5).as_deref(), Some(&b"hello"[..]));
        let collector: super::PutBodyCacheCollector = Arc::new(Mutex::new(vec![Bytes::from_static(b"hello")]));
        assert!(super::collected_put_body(&collector, 4).is_none(), "a size mismatch must not fill");
        let collector: super::PutBodyCacheCollector = Arc::new(Mutex::new(vec![Bytes::from_static(b"hello")]));
        assert_eq!(super::collected_put_body(&collector, 5).as_deref(), Some(&b"hello"[..]));
        assert!(collector.lock().unwrap().is_empty(), "frames are released after the join");
    }

    use super::*;
    use crate::app::test_seams::{
        get_envelope, get_object_gateway, get_object_input, head_envelope, head_object_input, read_get_body,
    };
    use futures::StreamExt;
    use http::{HeaderMap, HeaderName, HeaderValue, Method};
    use rustfs_gateway_types::SseCustomerKey;
    use rustfs_s3_types::S3ErrorCode as OwnedS3ErrorCode;

    fn write_envelope(method: Method, uri: http::Uri, headers: HeaderMap, mut extensions: http::Extensions) -> RequestEnvelope {
        if method == Method::POST {
            extensions.insert(PostObjectRequestMarker);
        }
        RequestEnvelope::from_parts(
            crate::app::RequestHead {
                method,
                uri,
                headers,
                credentials: None,
                region: None,
                service: None,
            },
            extensions,
        )
    }

    fn method_only_put_envelope() -> RequestEnvelope {
        write_envelope(Method::PUT, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new())
    }

    fn put_bytes(bucket: String, key: &str, bytes: Bytes) -> PutObjectWriteInput {
        PutObjectWriteInput {
            bucket,
            key: key.to_owned(),
            content_length: Some(i64::try_from(bytes.len()).expect("test payload length must fit i64")),
            body: Some(NativeBody::from_bytes(bytes)),
            ..Default::default()
        }
    }

    async fn put_method_only(usecase: &DefaultObjectUsecase, input: PutObjectWriteInput) -> S3Result<PutObjectWriteOutput> {
        Box::pin(usecase.execute_put_object(method_only_put_envelope(), input)).await
    }

    async fn put_extract_method_only(
        usecase: &DefaultObjectUsecase,
        input: PutObjectWriteInput,
    ) -> S3Result<PutObjectWriteOutput> {
        Box::pin(usecase.execute_put_object_extract_owned(method_only_put_envelope(), input)).await
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn s3_put_uses_tail_drained_completion_before_acknowledgement() {
        use crate::app::storage_api::object_usecase::WriteCompletion;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("put-tail-completion-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create PUT completion bucket");
        let payload = Bytes::from_static(b"readable after PUT acknowledgement");
        let input = put_bytes(bucket.clone(), "object", payload.clone());
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let (response, observed) = PUT_STORAGE_TEST_COMPLETION
            .scope(std::cell::Cell::new(None), async {
                let response = Box::pin(put_method_only(&usecase, input)).await;
                (response, PUT_STORAGE_TEST_COMPLETION.with(std::cell::Cell::get))
            })
            .await;
        response.expect("PUT completion response");
        assert_eq!(observed, Some(WriteCompletion::TailDrained));
        let object = store
            .get_object_info(&bucket, "object", &ObjectOptions::default())
            .await
            .expect("acknowledged PUT metadata remains readable");
        assert_eq!(object.size, i64::try_from(payload.len()).expect("small payload length"));
    }

    #[test]
    #[serial_test::serial]
    /// The PutObject use cases count nothing: the gateway's dispatch counts each request once before
    /// the use case runs (`GatewayBackend::serve`), so a count here would count it twice.
    fn owned_put_entry_points_never_count_the_operation() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};

        fn put_count(snapshotter: &Snapshotter, total: &mut u64) -> u64 {
            // DebuggingRecorder drains counters on each snapshot.
            *total += snapshotter
                .snapshot()
                .into_vec()
                .into_iter()
                .filter_map(|(key, _, _, value)| {
                    if key.key().name() == "rustfs_s3_operations_total"
                        && key
                            .key()
                            .labels()
                            .any(|label| label.key() == "op" && label.value() == S3Operation::PutObject.as_str())
                    {
                        match value {
                            DebugValue::Counter(count) => Some(count),
                            _ => None,
                        }
                    } else {
                        None
                    }
                })
                .sum::<u64>();
            *total
        }

        fn official_count() -> u64 {
            rustfs_io_metrics::s3_op_metrics_snapshot()
                .into_iter()
                .find(|row| row.op == S3Operation::PutObject.as_str())
                .map_or(0, |row| row.total)
        }

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let (store, context) = runtime.block_on(Box::pin(real_store_test_context()));
        let bucket = format!("put-count-{}", Uuid::new_v4());
        runtime
            .block_on(Box::pin(store.make_bucket(&bucket, &MakeBucketOptions::default())))
            .expect("count test bucket");
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let input = |invalid_class: bool| PutObjectWriteInput {
            storage_class: invalid_class.then(|| "INVALID".to_owned()),
            ..put_bytes(bucket.clone(), "counted", Bytes::from_static(b"count"))
        };
        let baseline = official_count();
        let mut observed = 0;
        metrics::with_local_recorder(&recorder, || {
            drop(put_method_only(&usecase, input(false)));
            assert_eq!(put_count(&snapshotter, &mut observed), 0, "constructing a future does not count a PUT");
            assert_eq!(official_count() - baseline, 0, "official operation total");
            let error = runtime
                .block_on(Box::pin(put_method_only(&usecase, input(true))))
                .expect_err("invalid class");
            assert_eq!(error.code(), &S3ErrorCode::InvalidStorageClass);
            assert_eq!(put_count(&snapshotter, &mut observed), 0, "the use case does not count a refused PUT");
            assert_eq!(official_count() - baseline, 0, "official operation total");
            runtime
                .block_on(Box::pin(put_method_only(&usecase, input(false))))
                .expect("successful PUT");
            assert_eq!(put_count(&snapshotter, &mut observed), 0, "the use case does not count an accepted PUT");
            assert_eq!(official_count() - baseline, 0, "official operation total");
            let input = PutObjectWriteInput {
                bucket: bucket.clone(),
                key: "archive.tar".to_owned(),
                ..Default::default()
            };
            let error = runtime
                .block_on(Box::pin(put_extract_method_only(&usecase, input)))
                .expect_err("missing archive body");
            assert_eq!(error.code(), &S3ErrorCode::IncompleteBody);
            assert_eq!(
                put_count(&snapshotter, &mut observed),
                0,
                "the archive use case does not count a refused PUT"
            );
            assert_eq!(official_count() - baseline, 0, "official operation total");
        });
    }

    #[test]
    #[serial_test::serial]
    fn put_commit_lock_failure_keeps_request_operation_in_spawned_owner() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_io_metrics::s3_http_metrics::S3HttpRequestGuard;
        use rustfs_lock::LockError;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let (store, context) = runtime.block_on(Box::pin(real_store_test_context()));
        let bucket = format!("put-lock-context-{}", Uuid::new_v4());
        runtime
            .block_on(Box::pin(store.make_bucket(&bucket, &MakeBucketOptions::default())))
            .expect("test bucket");
        let input = put_bytes(bucket, "test-object", Bytes::from_static(b"payload"));
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        let mut request = S3HttpRequestGuard::new("PUT");
        let error = metrics::with_local_recorder(&recorder, || {
            let mut future = Box::pin(PUT_STORAGE_TEST_FAILURE.scope(
                (
                    PutStorageTestStage::Commit,
                    StorageError::Lock(LockError::timeout("private-bucket/private-key", Duration::from_secs(5))),
                ),
                // The gateway's dispatch names the operation before the use case runs.
                Box::pin(async {
                    rustfs_io_metrics::record_s3_op(S3Operation::PutObject);
                    put_method_only(&usecase, input).await
                }),
            ));
            runtime.block_on(std::future::poll_fn(|cx| {
                request.in_scope(|| std::future::Future::poll(future.as_mut(), cx))
            }))
        })
        .expect_err("lock failure must reject the PUT");
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
        assert_eq!(error.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
        assert!(matches!(
            error.source().and_then(|source| source.downcast_ref::<StorageError>()),
            Some(StorageError::Lock(_))
        ));
        let headers = error.headers().expect("lock refusal carries retry advice");
        assert_eq!(
            headers.get("x-rustfs-error-cause"),
            Some(&HeaderValue::from_static("namespace_lock_timeout"))
        );
        assert_eq!(headers.get(http::header::RETRY_AFTER), Some(&HeaderValue::from_static("1")));
        assert_eq!(
            headers.get(http::header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/xml"))
        );

        let rows = snapshotter.snapshot().into_vec();
        let (key, _, _, value) = rows
            .iter()
            .find(|(key, _, _, _)| key.key().name() == "rustfs_s3_lock_failures_total")
            .expect("spawned commit lock failure must be counted");
        assert!(matches!(value, DebugValue::Counter(1)));
        let labels = key
            .key()
            .labels()
            .map(|label| (label.key(), label.value()))
            .collect::<std::collections::BTreeMap<_, _>>();
        assert_eq!(labels["op"], S3Operation::PutObject.as_str());
        assert_eq!(labels["resource_class"], "object_namespace");
        assert_eq!(labels["mode"], "unknown");
        assert_eq!(labels["reason"], "timeout");
        assert!(!labels.values().any(|value| value.contains("private")));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn put_read_quorum_failures_are_normalized_at_each_stage() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("put-quorum-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("read-quorum PUT bucket must be created");
        let usecase = DefaultObjectUsecase::with_context(Some(context));

        for (index, stage) in [
            PutStorageTestStage::DefaultSse,
            PutStorageTestStage::Prelookup,
            PutStorageTestStage::Commit,
        ]
        .into_iter()
        .enumerate()
        {
            for method in [Method::PUT, Method::POST] {
                let key = format!("refused-{index}-{method}");
                let input = put_bytes(bucket.clone(), &key, Bytes::from_static(b"quorum probe"));
                let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
                let envelope = write_envelope(
                    method.clone(),
                    format!("/{bucket}/{key}").parse().expect("PUT URI"),
                    HeaderMap::new(),
                    http::Extensions::new(),
                );
                let err = PUT_STORAGE_TEST_FAILURE
                    .scope(
                        (stage, StorageError::InsufficientReadQuorum("bucket".into(), "object".into())),
                        Box::pin(usecase.execute_put_object(envelope, input)),
                    )
                    .await
                    .expect_err("read quorum failure must refuse the upload");
                if stage == PutStorageTestStage::Commit {
                    probe.wait_for(1, 0).await;
                    let audits = probe.audits.lock().expect("audits");
                    assert_eq!(audits.len(), 1);
                    assert_eq!(audits[0].api.status.as_deref(), Some("failure"));
                    assert_eq!(audits[0].api.status_code, Some(503));
                    assert!(probe.events.lock().expect("events").is_empty());
                }
                assert_eq!(err.code(), &OwnedS3ErrorCode::ServiceUnavailable, "stage {index}, method {method}");
                assert_eq!(err.status_code(), Some(http::StatusCode::SERVICE_UNAVAILABLE));
                assert_eq!(err.message(), Some("The service is unavailable. Please retry."));
                assert!(matches!(
                    err.source().and_then(|source| source.downcast_ref::<StorageError>()),
                    Some(StorageError::InsufficientReadQuorum(_, _))
                ));
                let response = err.to_http_response().expect("PUT error must serialize");
                assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
                let xml = http_body_util::BodyExt::collect(response.into_body())
                    .await
                    .expect("PUT error XML must be readable")
                    .to_bytes();
                let xml = std::str::from_utf8(&xml).expect("PUT error XML must be UTF-8");
                assert!(xml.contains("<Code>ServiceUnavailable</Code>"), "{xml}");
                assert!(!xml.contains("SlowDownRead"), "{xml}");
                let lookup = store.get_object_info(&bucket, &key, &ObjectOptions::default()).await;
                assert!(
                    lookup.as_ref().is_err_and(is_err_object_not_found),
                    "failed PUT must leave no object: {lookup:?}"
                );
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn put_capacity_failure_returns_unavailable_without_publishing_object() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("put-capacity-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("capacity PUT bucket must be created");
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        for (index, failure) in [StorageError::DiskFull, StorageError::StorageFull].into_iter().enumerate() {
            let key = format!("refused-{index}");
            let input = put_bytes(bucket.clone(), &key, Bytes::from_static(b"capacity probe"));
            let error = PUT_STORAGE_TEST_FAILURE
                .scope((PutStorageTestStage::Commit, failure), put_method_only(&usecase, input))
                .await
                .expect_err("capacity refusal must fail PUT");
            assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
            assert!(matches!(
                error.source().and_then(|source| source.downcast_ref::<StorageError>()),
                Some(StorageError::DiskFull | StorageError::StorageFull)
            ));
            let response = error.to_http_response().expect("PUT error must serialize");
            assert_eq!(response.status(), http::StatusCode::SERVICE_UNAVAILABLE);
            assert!(!response.headers().contains_key(http::header::RETRY_AFTER));
            let body = http_body_util::BodyExt::collect(response.into_body())
                .await
                .expect("PUT error XML must be readable")
                .to_bytes();
            let xml = std::str::from_utf8(&body).expect("PUT error XML must be UTF-8");
            assert!(xml.contains("<Code>ServiceUnavailable</Code>"));
            let lookup = store.get_object_info(&bucket, &key, &ObjectOptions::default()).await;
            assert!(
                lookup.as_ref().is_err_and(is_err_object_not_found),
                "failed PUT must publish no object: {lookup:?}"
            );
        }
    }

    #[test]
    fn failed_put_completion_keeps_write_safe_quorum_code() {
        let error = || rustfs_s3_types::S3Error::from(ApiError::from(StorageError::ErasureReadQuorum));
        let err = fail_put_object(PutObjectCompletion::S3(OperationHelper::Disabled), error());
        assert_eq!(err.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
        assert_eq!(err.message(), Some("The service is unavailable. Please retry."));
        // Internal completions share the write-safe default; SlowDownRead is GET-only.
        let internal = fail_put_object(PutObjectCompletion::Internal(None), error());
        assert_eq!(internal.code(), &rustfs_s3_types::S3ErrorCode::ServiceUnavailable);
    }
    use rustfs_gateway_types::persistence::{
        PersistedBucketEncryptionConfiguration as ServerSideEncryptionConfiguration,
        PersistedBucketEncryptionRule as ServerSideEncryptionRule, PersistedEncryptionByDefault as ServerSideEncryptionByDefault,
    };
    use std::pin::Pin;
    use std::sync::Arc;
    use std::task::{Context, Poll};
    use tokio::io::{AsyncRead, ReadBuf};

    #[tokio::test]
    async fn cancelled_eager_put_commit_owner_reaps_stalled_storage_task() {
        let health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
        let task_health = Arc::clone(&health);
        let cancellation = tokio_util::sync::CancellationToken::new();
        let task_cancellation = cancellation.clone();
        let task = spawn_traced_join(async move {
            let _progress = task_health.track_write_storage().expect("write tracking must be enabled");
            task_cancellation.cancelled().await;
        });
        let owner = EagerPutCommitOwner::new(task, cancellation, Duration::from_millis(10));
        let request = spawn_traced_join(owner.join());

        tokio::time::timeout(Duration::from_secs(2), async {
            while !health.snapshot().write_stalled {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("stalled owner must publish write-storage progress");

        request.abort();
        let _ = request.await;
        tokio::time::timeout(Duration::from_secs(2), async {
            while health.snapshot().write_stalled {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("cancelled owner must abort and reap the stalled storage task");
    }

    #[tokio::test]
    async fn max_content_length_stream_rejects_the_first_chunk_over_limit() {
        let inner = futures::stream::iter([Ok(Bytes::from_static(b"1234")), Ok(Bytes::from_static(b"56"))]);
        let mut limited = MaxContentLengthStream {
            inner,
            limit: 5,
            received: 0,
            exceeded: false,
        };

        assert_eq!(limited.next().await.unwrap().unwrap(), Bytes::from_static(b"1234"));
        let error = limited.next().await.unwrap().unwrap_err();
        assert!(error.downcast_ref::<UploadLimitExceeded>().is_some());
        assert!(limited.next().await.is_none());
    }

    #[tokio::test]
    async fn max_content_length_stream_allows_exact_limit() {
        let inner = futures::stream::iter([Ok(Bytes::from_static(b"12345"))]);
        let mut limited = MaxContentLengthStream {
            inner,
            limit: 5,
            received: 0,
            exceeded: false,
        };

        assert_eq!(limited.next().await.unwrap().unwrap(), Bytes::from_static(b"12345"));
        assert!(limited.next().await.is_none());
    }

    #[test]
    #[serial_test::serial(ec_block_size_hint)]
    fn put_ec_block_size_hint_enforces_strict_wire_rules_only_after_rollout() {
        let vars = [
            (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_ENABLE, Some("true")),
            (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED, Some("true")),
        ];
        temp_env::with_vars(vars, || {
            let header_name = HeaderName::from_static("x-amz-meta-rustfs-ec-block-size-hint");
            let mut duplicate_headers = HeaderMap::new();
            duplicate_headers.append(header_name.clone(), HeaderValue::from_static("65536"));
            duplicate_headers.append(header_name.clone(), HeaderValue::from_static("262144"));
            let duplicate_error = extract_ec_block_size_hint(&duplicate_headers, None).expect_err("duplicate header");
            assert_eq!(duplicate_error.code(), &OwnedS3ErrorCode::InvalidArgument);

            let duplicate_metadata = HashMap::from([
                (EC_BLOCK_SIZE_HINT_METADATA_KEY.to_string(), "65536".to_string()),
                (EC_BLOCK_SIZE_HINT_METADATA_KEY.to_uppercase(), "262144".to_string()),
            ]);
            let metadata_error = extract_ec_block_size_hint(&HeaderMap::new(), Some(&duplicate_metadata))
                .expect_err("case-variant metadata names");
            assert_eq!(metadata_error.code(), &OwnedS3ErrorCode::InvalidArgument);

            let mut malformed_headers = HeaderMap::new();
            malformed_headers.insert(header_name, HeaderValue::from_static("65_536"));
            let malformed_error = extract_ec_block_size_hint(&malformed_headers, None).expect_err("malformed value");
            assert_eq!(malformed_error.code(), &OwnedS3ErrorCode::InvalidArgument);
        });

        temp_env::with_vars(
            [
                (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_ENABLE, Some("false")),
                (rustfs_config::ENV_EC_BLOCK_SIZE_HINT_FLEET_CONFIRMED, Some("false")),
            ],
            || {
                let header_name = HeaderName::from_static("x-amz-meta-rustfs-ec-block-size-hint");
                let mut ordinary_metadata = HeaderMap::new();
                ordinary_metadata.insert(header_name, HeaderValue::from_static("not-a-number"));
                assert_eq!(
                    extract_ec_block_size_hint(&ordinary_metadata, None).unwrap().as_deref(),
                    Some("not-a-number")
                );
            },
        );
    }

    #[test]
    fn put_request_user_metadata_cannot_suppress_bucket_default_retention() {
        let mut metadata = HashMap::from([(AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), "GOVERNANCE".to_string())]);
        apply_put_request_metadata_native(
            &mut metadata,
            &HeaderMap::new(),
            "object",
            PutObjectContentInput {
                cache_control: None,
                content_disposition: None,
                content_encoding: None,
                content_language: None,
                content_type: None,
                expires: None,
                website_redirect_location: None,
                tagging: None,
                storage_class: None,
            },
        )
        .unwrap();

        let state = metadata_sys::ObjectLockConfigState::Configured {
            config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
                object_lock_enabled: Some("Enabled".to_owned()),
                rule: Some(rustfs_gateway_types::persistence::PersistedObjectLockRule {
                    default_retention: Some(rustfs_gateway_types::persistence::PersistedDefaultRetention {
                        mode: Some("COMPLIANCE".to_owned()),
                        days: Some(1),
                        years: None,
                    }),
                }),
            },
            updated_at: OffsetDateTime::now_utc(),
        };
        apply_bucket_default_lock_retention("bucket", &state, &mut metadata, false).unwrap();

        assert_eq!(metadata.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), Some("COMPLIANCE"));
        assert!(metadata.contains_key(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER));
        assert_eq!(metadata.get("x-amz-meta-x-amz-object-lock-mode").map(String::as_str), Some("GOVERNANCE"));

        let mut replication_headers = HeaderMap::new();
        insert_header(&mut replication_headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(
            &mut replication_headers,
            rustfs_utils::http::SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
            "2026-01-01T00:00:00Z",
        );
        let mut replica_metadata = HashMap::new();
        let explicit_clear = has_replication_retention_update(&replication_headers, true);
        apply_bucket_default_lock_retention("bucket", &state, &mut replica_metadata, explicit_clear).unwrap();
        assert!(!replica_metadata.contains_key(AMZ_OBJECT_LOCK_MODE_LOWER));
        assert!(!replica_metadata.contains_key(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER));
    }

    /// rustfs/backlog#1009: the backfill→accounting mapping must mirror the
    /// prelookup exactly — a live latest version maps to `Some(size)` (clamped
    /// at 0 like the prelookup's `.max(0)`), absent/delete-marker maps to
    /// `None`, and an unknown backfill maps to outer `None` so the caller
    /// takes the degraded path instead of fabricating "new object".
    #[test]
    fn previous_current_size_from_backfill_mirrors_prelookup_semantics() {
        assert_eq!(previous_current_size_from_backfill(Some(OldCurrentSize::Present(42))), Some(Some(42)));
        assert_eq!(previous_current_size_from_backfill(Some(OldCurrentSize::Present(-7))), Some(Some(0)));
        assert_eq!(previous_current_size_from_backfill(Some(OldCurrentSize::Absent)), Some(None));
        assert_eq!(previous_current_size_from_backfill(None), None);
    }

    #[test]
    fn should_use_zero_copy_rejects_boundary_at_1mb() {
        let headers = HeaderMap::new();

        assert!(!should_use_zero_copy(1024 * 1024, &headers));
    }

    #[test]
    fn should_use_zero_copy_rejects_small_objects() {
        let headers = HeaderMap::new();

        assert!(!should_use_zero_copy(1024 * 1024 - 1, &headers));
    }

    #[test]
    fn should_use_zero_copy_rejects_one_megabyte() {
        let headers = HeaderMap::new();

        assert!(!should_use_zero_copy(1024 * 1024, &headers));
    }

    #[test]
    fn should_use_zero_copy_rejects_encrypted_requests() {
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SERVER_SIDE_ENCRYPTION, HeaderValue::from_static("AES256"));

        assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn object_progress_tracks_real_get_and_small_put_lock_waits() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let object_traffic_health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
        let context = temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DATA_CACHE_ENABLE, Some("false"))], async {
            crate::app::gating_test_env::app_context_with_object_traffic_health(Arc::clone(&object_traffic_health)).await
        })
        .await;
        let store = context.object_store();
        let bucket = format!("object-progress-{}", Uuid::new_v4());
        let object = "object.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("object progress bucket must be created");
        put_real_cold_fill_object(&store, &bucket, object, b"initial").await;

        let metadata_entered = Arc::new(tokio::sync::Barrier::new(2));
        let metadata_resume = Arc::new(tokio::sync::Barrier::new(2));
        crate::storage::options::install_versioning_config_test_hook(
            bucket.clone(),
            Arc::clone(&metadata_entered),
            Arc::clone(&metadata_resume),
        );
        let metadata_input = get_object_input(&bucket, object, None);
        let metadata_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let metadata_get = tokio::spawn(async move {
            get_object_gateway(&metadata_usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), metadata_input).await
        });
        tokio::time::timeout(Duration::from_secs(2), metadata_entered.wait())
            .await
            .expect("GET must enter the bucket metadata stage");
        assert!(object_traffic_health.snapshot().read_stalled);
        assert!(!metadata_get.is_finished(), "GET must still be waiting in bucket metadata");
        metadata_resume.wait().await;
        let metadata_response = tokio::time::timeout(Duration::from_secs(10), metadata_get)
            .await
            .expect("metadata GET must finish after release")
            .expect("metadata GET task must join")
            .expect("metadata GET must succeed after release");
        assert!(!object_traffic_health.snapshot().read_stalled);
        drop(metadata_response);

        let read_lock = store
            .new_ns_lock(&bucket, object)
            .await
            .expect("read test namespace lock must be created")
            .get_write_lock(Duration::from_secs(5))
            .await
            .expect("read test namespace lock must be held");
        let get_input = get_object_input(&bucket, object, None);
        let get_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let get = tokio::spawn(async move {
            get_object_gateway(&get_usecase, get_envelope(HeaderMap::new(), http::Extensions::new()), get_input).await
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !object_traffic_health.read_storage_stalled_for_test() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("blocked GET must publish a storage stall");
        assert!(!get.is_finished(), "GET must still be waiting for the held namespace lock");
        drop(read_lock);
        let get_response = tokio::time::timeout(Duration::from_secs(10), get)
            .await
            .expect("GET must finish after releasing the lock")
            .expect("GET task must join")
            .expect("GET must succeed after releasing the lock");
        assert!(!object_traffic_health.snapshot().read_stalled);
        drop(get_response);

        let write_lock = store
            .new_ns_lock(&bucket, object)
            .await
            .expect("write test namespace lock must be created")
            .get_write_lock(Duration::from_secs(5))
            .await
            .expect("write test namespace lock must be held");
        let post_store_entered = Arc::new(tokio::sync::Barrier::new(2));
        let post_store_resume = Arc::new(tokio::sync::Barrier::new(2));
        install_put_post_store_test_hook(bucket.clone(), Arc::clone(&post_store_entered), Arc::clone(&post_store_resume));
        let payload = Bytes::from_static(b"replacement");
        let put_input = put_bytes(bucket, object, payload.clone());
        let put_usecase = DefaultObjectUsecase::with_context(Some(context));
        let put =
            tokio::spawn(async move { Box::pin(put_usecase.execute_put_object(method_only_put_envelope(), put_input)).await });
        tokio::time::timeout(Duration::from_secs(2), async {
            while !object_traffic_health.snapshot().write_stalled {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("blocked small PUT must publish a storage stall");
        assert!(!put.is_finished(), "PUT must still be waiting for the held namespace lock");
        drop(write_lock);
        tokio::time::timeout(Duration::from_secs(10), post_store_entered.wait())
            .await
            .expect("PUT must reach the first post-store hook");
        assert!(!object_traffic_health.snapshot().write_stalled);
        assert!(!put.is_finished(), "PUT must remain blocked after the store guard has ended");
        post_store_resume.wait().await;
        tokio::time::timeout(Duration::from_secs(10), put)
            .await
            .expect("PUT must finish after releasing the lock")
            .expect("PUT task must join")
            .expect("PUT must succeed after releasing the lock");
        let recovered = object_traffic_health.snapshot();
        assert!(!recovered.read_stalled);
        assert!(!recovered.write_stalled);
    }

    async fn assert_put_preserves_committed_versioning(initially_enabled: bool) {
        use crate::app::bucket_usecase::DefaultBucketUsecase;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::app::storage_api::test::data_usage::{get_bucket_usage_memory, seed_bucket_usage_memory_for_test};
        use rustfs_gateway_types::persistence::PersistedVersioningConfiguration;
        use tokio::io::AsyncReadExt;

        let (store, context) = real_store_test_context().await;
        let bucket = format!("put-versioning-{}", Uuid::new_v4());
        let object = "object.bin";
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create versioning test bucket");
        let bucket_usecase = DefaultBucketUsecase::with_context(Some(Arc::clone(&context)));
        let initial_status = if initially_enabled { "Enabled" } else { "Suspended" };
        bucket_usecase
            .execute_put_bucket_versioning(
                method_only_put_envelope(),
                &bucket,
                Ok(PersistedVersioningConfiguration {
                    status: Some(initial_status.to_owned()),
                    ..Default::default()
                }),
            )
            .await
            .expect("set initial bucket versioning");
        seed_bucket_usage_memory_for_test(&bucket, 0).await;
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let old_body = Bytes::from_static(b"0123456789");
        let old = put_method_only(&usecase, put_bytes(bucket.clone(), object, old_body.clone()))
            .await
            .expect("write the original object");
        assert_eq!(old.version_id.is_some(), initially_enabled, "initial versioning state must reach the PUT");
        assert_eq!(get_bucket_usage_memory(&bucket).await, Some(10));

        let entered = Arc::new(tokio::sync::Barrier::new(2));
        let resume = Arc::new(tokio::sync::Barrier::new(2));
        install_put_post_store_test_hook(bucket.clone(), Arc::clone(&entered), Arc::clone(&resume));
        let input = put_bytes(bucket.clone(), object, Bytes::from_static(b"01234567890123456789"));
        let put = tokio::spawn(async move { put_method_only(&usecase, input).await });
        tokio::time::timeout(Duration::from_secs(10), entered.wait())
            .await
            .expect("PUT must pause after committing its object");
        let committed = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("the paused PUT must already be readable");
        assert_eq!(committed.size, 20);
        let changed_status = if initially_enabled { "Suspended" } else { "Enabled" };
        tokio::time::timeout(
            Duration::from_secs(10),
            bucket_usecase.execute_put_bucket_versioning(
                method_only_put_envelope(),
                &bucket,
                Ok(PersistedVersioningConfiguration {
                    status: Some(changed_status.to_owned()),
                    ..Default::default()
                }),
            ),
        )
        .await
        .expect("versioning update must finish while the PUT is paused")
        .expect("change versioning after the object commit");
        tokio::time::timeout(Duration::from_secs(10), resume.wait())
            .await
            .expect("resume PUT post-commit processing");
        let response = tokio::time::timeout(Duration::from_secs(10), put)
            .await
            .expect("PUT must finish after resuming")
            .expect("PUT task must join")
            .expect("PUT must succeed");

        if initially_enabled {
            let committed_version = committed.version_id.expect("enabled PUT must create a UUID version");
            assert!(!committed_version.is_nil());
            assert_eq!(response.version_id, Some(committed_version.to_string()));
            let mut previous = store
                .get_object_reader(
                    &bucket,
                    object,
                    None,
                    HeaderMap::new(),
                    &ObjectOptions {
                        version_id: old.version_id,
                        ..Default::default()
                    },
                )
                .await
                .expect("the previous UUID version must remain readable");
            let mut bytes = Vec::new();
            previous
                .stream
                .read_to_end(&mut bytes)
                .await
                .expect("read the previous version");
            assert_eq!(bytes, old_body);
        } else {
            assert!(committed.version_id.is_none_or(|version| version.is_nil()));
            assert_eq!(response.version_id, None, "suspended PUT keeps its original null-version response");
        }
        assert_eq!(
            get_bucket_usage_memory(&bucket).await,
            Some(if initially_enabled { 30 } else { 20 }),
            "usage must follow the committed write's versioning state"
        );
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn put_keeps_committed_version_after_bucket_versioning_is_suspended() {
        assert_put_preserves_committed_versioning(true).await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn put_keeps_committed_null_version_after_bucket_versioning_is_enabled() {
        assert_put_preserves_committed_versioning(false).await;
    }

    #[tokio::test]
    #[serial_test::serial(body_cache_hook)]
    async fn cancelled_put_request_completes_post_commit_publication() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_cold_fill_test_context().await;
        let bucket = format!("put-owner-tail-{}", Uuid::new_v4());
        let object = "object.bin";
        let probe = crate::app::storage_api::object_usecase::helper::MutationCompletionProbe::install(&bucket);
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("PUT owner-tail bucket must be created");

        let old_body = Bytes::from_static(b"old body that must be invalidated");
        let old_info = put_real_cold_fill_object(&store, &bucket, object, &old_body).await;
        let adapter = context.object_data_cache();
        let old_plan = real_cold_fill_plan(&adapter, &bucket, object, &old_info);

        let post_store_entered = Arc::new(tokio::sync::Barrier::new(2));
        let post_store_resume = Arc::new(tokio::sync::Barrier::new(2));
        install_put_post_store_test_hook(bucket.clone(), Arc::clone(&post_store_entered), Arc::clone(&post_store_resume));

        let payload = Bytes::from_static(b"published despite caller cancellation");
        let put_input = put_bytes(bucket.clone(), object, payload.clone());
        let put_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let envelope = write_envelope(
            Method::PUT,
            format!("/{bucket}/{object}").parse().expect("PUT URI"),
            HeaderMap::new(),
            http::Extensions::new(),
        );
        let put = tokio::spawn(async move { Box::pin(put_usecase.execute_put_object(envelope, put_input)).await });

        tokio::time::timeout(Duration::from_secs(10), post_store_entered.wait())
            .await
            .expect("PUT must reach the post-store owner-tail hook");
        assert_eq!(
            adapter.fill_body(&old_plan, old_body.clone()).await,
            rustfs_object_data_cache::ObjectDataCacheFillResult::Inserted,
            "test must republish the old body while the owner tail is paused"
        );
        put.abort();
        post_store_resume.wait().await;
        let _ = put.await.expect_err("outer request task must be cancelled");

        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if matches!(
                    adapter.lookup_body(&old_plan).await,
                    rustfs_object_data_cache::ObjectDataCacheLookup::Miss
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("post-commit owner tail must invalidate stale body cache after caller cancellation");

        let recovered = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("cancelled request's owned commit must still publish the object");
        assert_eq!(recovered.size, i64::try_from(payload.len()).expect("test payload length must fit i64"));
        probe.wait_for(1, 1).await;
        let normal_input = put_bytes(bucket.clone(), "normal.bin", Bytes::from_static(b"normal"));
        let envelope = write_envelope(
            Method::PUT,
            format!("/{bucket}/normal.bin").parse().expect("URI"),
            HeaderMap::new(),
            http::Extensions::new(),
        );
        Box::pin(DefaultObjectUsecase::with_context(Some(context)).execute_put_object(envelope, normal_input))
            .await
            .expect("normal response completion");
        let audits = probe.audits.lock().expect("audits");
        assert_eq!(audits.len(), 2, "both cancelled and returned commits audit exactly once");
        assert_eq!(audits[0].api.status.as_deref(), Some("success"));
        let events = probe.events.lock().expect("events");
        assert_eq!(events.len(), 2, "explicit completion and Drop must not double publish");
        assert_eq!(events[0].event_name, EventName::ObjectCreatedPut);
        assert_eq!(events[0].object.name, object);
    }

    #[tokio::test]
    async fn object_progress_tracks_zero_byte_and_zero_copy_put_lock_waits() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let object_traffic_health = Arc::new(ObjectTrafficHealth::enabled_for_test(Duration::ZERO));
        let context =
            crate::app::gating_test_env::app_context_with_object_traffic_health(Arc::clone(&object_traffic_health)).await;
        let store = context.object_store();
        let bucket = format!("progress-buffered-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("buffered PUT progress bucket must be created");

        let extra_body_object = "zero-byte-extra.bin";
        let extra_body_input = PutObjectWriteInput {
            content_length: Some(88),
            ..put_bytes(bucket.clone(), extra_body_object, Bytes::from_static(b"x"))
        };
        let extra_body_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let extra_body_envelope = write_envelope(
            Method::PUT,
            http::Uri::from_static("/"),
            streaming_headers(Some("0")),
            http::Extensions::new(),
        );
        let extra_body_err = Box::pin(extra_body_usecase.execute_put_object(extra_body_envelope, extra_body_input))
            .await
            .expect_err("decoded zero-byte PUT with body data must fail");
        assert_eq!(extra_body_err.code(), &OwnedS3ErrorCode::UnexpectedContent);
        assert!(!object_traffic_health.snapshot().write_stalled);
        let lookup_err = store
            .get_object_info(&bucket, extra_body_object, &ObjectOptions::default())
            .await
            .expect_err("rejected zero-byte PUT must not create an object");
        assert!(is_err_object_not_found(&lookup_err));

        let zero_object = "zero-byte.bin";
        let zero_write_lock = store
            .new_ns_lock(&bucket, zero_object)
            .await
            .expect("zero-byte PUT namespace lock must be created")
            .get_write_lock(Duration::from_secs(30))
            .await
            .expect("zero-byte PUT namespace lock must be held");
        let (body_polled_tx, body_polled_rx) = tokio::sync::oneshot::channel();
        let (body_release_tx, body_release_rx) = tokio::sync::oneshot::channel();
        let pending_zero_body = super::super::native_body::from_io_stream(futures::stream::once(async move {
            body_polled_tx.send(()).expect("zero-byte body poll signal must be received");
            body_release_rx.await.expect("zero-byte body EOF must be released");
            Ok::<Bytes, std::io::Error>(Bytes::new())
        }));
        let zero_input = PutObjectWriteInput {
            bucket: bucket.clone(),
            key: zero_object.to_string(),
            body: Some(pending_zero_body),
            content_length: Some(87),
            ..Default::default()
        };
        let zero_usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
        let zero_envelope = write_envelope(
            Method::PUT,
            http::Uri::from_static("/"),
            streaming_headers(Some("0")),
            http::Extensions::new(),
        );
        let zero_put = tokio::spawn(async move { Box::pin(zero_usecase.execute_put_object(zero_envelope, zero_input)).await });

        tokio::time::timeout(Duration::from_secs(30), body_polled_rx)
            .await
            .expect("zero-byte PUT body must be polled for EOF")
            .expect("zero-byte PUT body poll signal must be sent");
        assert!(!object_traffic_health.snapshot().write_stalled);
        assert!(!zero_put.is_finished(), "zero-byte PUT must still be waiting for request EOF");

        body_release_tx.send(()).expect("zero-byte PUT body EOF must be released");
        tokio::time::timeout(Duration::from_secs(30), async {
            while !object_traffic_health.snapshot().write_stalled {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("fully received zero-byte PUT must publish a storage stall");
        assert!(!zero_put.is_finished(), "zero-byte PUT must still be waiting for the held namespace lock");

        drop(zero_write_lock);
        tokio::time::timeout(Duration::from_secs(30), zero_put)
            .await
            .expect("zero-byte PUT must finish after releasing the lock")
            .expect("zero-byte PUT task must join")
            .expect("zero-byte PUT must succeed after releasing the lock");
        assert!(!object_traffic_health.snapshot().write_stalled);

        let zero_copy_object = "zero-copy-eager.jpg";
        let zero_copy_payload = Bytes::from(vec![b'z'; 1024 * 1024 + 1]);
        let zero_copy_size = i64::try_from(zero_copy_payload.len()).expect("zero-copy payload length must fit i64");
        let zero_copy_headers = HeaderMap::new();
        assert!(!is_disk_compressible(&zero_copy_headers, zero_copy_object));
        assert_eq!(
            zero_copy_eager_put_path_status(zero_copy_size, &zero_copy_headers, false, false, false),
            PUT_EAGER_STATUS_ELIGIBLE,
            "test payload must exercise the production zero-copy eager path",
        );
        let zero_copy_write_lock = store
            .new_ns_lock(&bucket, zero_copy_object)
            .await
            .expect("zero-copy PUT namespace lock must be created")
            .get_write_lock(Duration::from_secs(30))
            .await
            .expect("zero-copy PUT namespace lock must be held");
        let zero_copy_input = put_bytes(bucket, zero_copy_object, zero_copy_payload);
        let zero_copy_usecase = DefaultObjectUsecase::with_context(Some(context));
        let zero_copy_put = tokio::spawn(async move {
            Box::pin(zero_copy_usecase.execute_put_object(method_only_put_envelope(), zero_copy_input)).await
        });

        tokio::time::timeout(Duration::from_secs(30), async {
            while !object_traffic_health.snapshot().write_stalled {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("blocked zero-copy eager PUT must publish a storage stall");
        assert!(
            !zero_copy_put.is_finished(),
            "zero-copy PUT must still be waiting for the held namespace lock"
        );

        drop(zero_copy_write_lock);
        tokio::time::timeout(Duration::from_secs(30), zero_copy_put)
            .await
            .expect("zero-copy PUT must finish after releasing the lock")
            .expect("zero-copy PUT task must join")
            .expect("zero-copy PUT must succeed after releasing the lock");
        assert!(!object_traffic_health.snapshot().write_stalled);
    }

    #[tokio::test(start_paused = true)]
    async fn put_object_body_read_timeout_guard_aborts_on_stall() {
        // Inner stream never yields and never reports EOF (a proxy that forwarded
        // a partial body then went silent while holding the connection open).
        let inner: UploadChunks = Box::new(futures::stream::pending());
        let (mut guarded, _) = super::super::request_body::guard_native_upload_progress(
            inner,
            Duration::from_millis(1),
            "test-bucket",
            "stalled-object",
            "req-1",
            1024,
        );

        let err = guarded
            .next()
            .await
            .expect("guard should yield a stall error")
            .expect_err("stalled body should return an error");
        let io_err = err
            .downcast_ref::<std::io::Error>()
            .expect("stall error should wrap an io::Error");
        assert_eq!(io_err.kind(), std::io::ErrorKind::TimedOut);
        let error = S3Error::from(ApiError::from(s3s_body_error_to_io(err)));
        assert_eq!(error.code(), &S3ErrorCode::RequestTimeout);
        assert_eq!(error.status_code(), Some(http::StatusCode::BAD_REQUEST));

        // After a stall the guard terminates the stream instead of re-polling the
        // abandoned inner stream.
        assert!(guarded.next().await.is_none());
    }

    #[tokio::test]
    async fn put_object_body_read_timeout_guard_preserves_length_and_passes_through() {
        let body = super::super::native_body::from_io_stream_with_length(
            futures::stream::iter([Ok(Bytes::from_static(b"hello world"))]),
            Some(11),
        );
        assert_eq!(body.len_hint(), Some(11));

        let (chunks, _) = super::super::native_body::BodyChunks::new(body);
        let (mut guarded, _) = super::super::request_body::guard_native_upload_progress(
            Box::new(chunks),
            Duration::from_secs(60),
            "test-bucket",
            "ok-object",
            "req-2",
            11,
        );

        let mut collected = Vec::new();
        while let Some(chunk) = guarded.next().await {
            collected.extend_from_slice(&chunk.expect("chunk should read"));
        }
        assert_eq!(collected, b"hello world");

        // size_hint on UploadProgressStream must also forward the inner stream's bounds.
        let (sized_guarded, _) = super::super::request_body::guard_native_upload_progress(
            Box::new(futures::stream::iter([Ok(Bytes::from_static(b"hello world"))])),
            Duration::from_secs(60),
            "test-bucket",
            "ok-object",
            "req-3",
            11,
        );
        assert_eq!(sized_guarded.size_hint(), (1, Some(1)));
    }

    #[tokio::test]
    async fn put_object_body_read_timeout_guard_disabled_passthrough() {
        let (body, _) = super::super::native_body::BodyChunks::new(NativeBody::from_bytes(Bytes::from_static(b"data")));
        let (mut guarded, _) = super::super::request_body::guard_native_upload_progress(
            Box::new(body),
            Duration::ZERO,
            "test-bucket",
            "ok-object",
            "req-3",
            4,
        );

        let mut collected = Vec::new();
        while let Some(chunk) = guarded.next().await {
            collected.extend_from_slice(&chunk.expect("chunk should read"));
        }
        assert_eq!(collected, b"data");
    }

    #[test]
    fn should_use_zero_copy_rejects_encrypted_requests_with_sse_customer_algorithm() {
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM, HeaderValue::from_static("AES256"));

        assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
    }

    #[test]
    fn should_use_zero_copy_rejects_encrypted_requests_with_kms_key_id() {
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID, HeaderValue::from_static("test-kms-key-id"));

        assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
    }

    #[test]
    fn should_use_zero_copy_rejects_compressible_content_types() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json; charset=utf-8"));

        assert!(!should_use_zero_copy(2 * 1024 * 1024, &headers));
    }

    #[test]
    fn should_use_small_eager_put_path_keeps_small_objects_eager() {
        let headers = HeaderMap::new();

        assert!(should_use_small_eager_put_path(1024, &headers, false, false, false));
        assert!(should_use_small_eager_put_path(128 * 1024, &headers, false, false, false));
        assert!(should_use_small_eager_put_path(512 * 1024, &headers, false, false, false));
        assert!(!should_use_small_eager_put_path(512 * 1024 + 1, &headers, false, false, false));
        assert!(!should_use_small_eager_put_path(1024 * 1024, &headers, false, false, false));
    }

    #[test]
    fn select_put_path_switches_at_small_eager_boundary() {
        let headers = HeaderMap::new();

        let (small_path, _, use_zero_copy, use_small_eager) = select_put_path(512 * 1024, &headers, false, false, false);
        assert_eq!(small_path, "small_eager");
        assert!(!use_zero_copy);
        assert!(use_small_eager);

        let (streaming_path, _, use_zero_copy, use_small_eager) = select_put_path(512 * 1024 + 1, &headers, false, false, false);
        assert_eq!(streaming_path, "streaming");
        assert!(!use_zero_copy);
        assert!(!use_small_eager);
    }

    #[test]
    fn select_put_path_treats_bucket_default_sse_as_encrypted() {
        for (algorithm, kms_key_id) in [("AES256", None), ("aws:kms", Some("bucket-key"))] {
            let config = ServerSideEncryptionConfiguration {
                rules: vec![ServerSideEncryptionRule {
                    apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                        sse_algorithm: algorithm.to_owned(),
                        kms_master_key_id: kms_key_id.map(|id| id.to_string()),
                    }),
                    blocked_encryption_types: None,
                    bucket_key_enabled: None,
                }],
            };
            let (effective_sse, effective_kms_key_id) = resolve_bucket_default_sse(Some(&config), None, None, false);
            let encryption_requested = effective_sse.is_some() || effective_kms_key_id.is_some();

            for size in [512 * 1024, 2 * 1024 * 1024] {
                let (path, status, use_zero_copy, use_small_eager) =
                    select_put_path_with_concurrency(size, &HeaderMap::new(), encryption_requested, false, false, 256);

                assert_eq!(path, "streaming");
                assert_eq!(status, PUT_EAGER_STATUS_ENCRYPTED);
                assert!(!use_zero_copy);
                assert!(!use_small_eager);
            }
        }
    }

    #[test]
    fn should_use_small_eager_put_path_allows_a_b_override_at_1mb() {
        let headers = HeaderMap::new();

        assert!(should_use_small_eager_put_path_with_max_size(
            1024 * 1024,
            &headers,
            false,
            false,
            false,
            1024 * 1024,
        ));
        assert!(!should_use_small_eager_put_path_with_max_size(
            1024 * 1024 + 1,
            &headers,
            false,
            false,
            false,
            1024 * 1024,
        ));
    }

    #[test]
    fn should_use_small_eager_put_path_keeps_conditional_1mb_writes_atomic() {
        for header in [http::header::IF_MATCH, http::header::IF_NONE_MATCH] {
            let mut headers = HeaderMap::new();
            headers.insert(header, HeaderValue::from_static("*"));

            assert!(should_use_small_eager_put_path_with_max_size(
                1024 * 1024,
                &headers,
                false,
                false,
                false,
                512 * 1024,
            ));
            assert!(!should_use_small_eager_put_path_with_max_size(
                1024 * 1024 + 1,
                &headers,
                false,
                false,
                false,
                512 * 1024,
            ));
        }
    }

    #[test]
    fn should_use_small_eager_put_path_rejects_sse_requests() {
        let headers = HeaderMap::new();

        assert!(!should_use_small_eager_put_path(1024, &headers, true, false, false));
    }

    #[test]
    fn should_use_small_eager_put_path_rejects_compressible_objects() {
        let headers = HeaderMap::new();

        assert!(!should_use_small_eager_put_path(1024, &headers, false, true, false));
    }

    #[test]
    fn should_use_small_eager_put_path_rejects_extract_requests() {
        let headers = HeaderMap::new();

        assert!(!should_use_small_eager_put_path(1024, &headers, false, false, true));
    }

    #[test]
    fn should_use_small_eager_put_path_rejects_large_or_empty_objects() {
        let headers = HeaderMap::new();

        assert!(!should_use_small_eager_put_path(0, &headers, false, false, false));
        assert!(!should_use_small_eager_put_path(1024 * 1024 + 1, &headers, false, false, false));
    }

    #[test]
    fn dynamic_small_eager_threshold_sheds_memory_only_above_concurrency_limits() {
        assert_eq!(dynamic_small_eager_put_max_size_bytes(0), 512 * 1024);
        assert_eq!(dynamic_small_eager_put_max_size_bytes(SMALL_EAGER_CONCURRENCY_SOFT_LIMIT), 512 * 1024);
        assert_eq!(dynamic_small_eager_put_max_size_bytes(SMALL_EAGER_CONCURRENCY_SOFT_LIMIT + 1), 256 * 1024);
        assert_eq!(dynamic_small_eager_put_max_size_bytes(SMALL_EAGER_CONCURRENCY_HARD_LIMIT + 1), 128 * 1024);
    }

    #[test]
    fn dynamic_small_eager_threshold_preserves_tiny_objects_under_pressure() {
        let headers = HeaderMap::new();

        let (path, _, _, small_eager) = select_put_path_with_concurrency(128 * 1024, &headers, false, false, false, 256);
        assert_eq!(path, "small_eager");
        assert!(small_eager);

        let (path, _, _, small_eager) = select_put_path_with_concurrency(256 * 1024, &headers, false, false, false, 256);
        assert_eq!(path, "streaming");
        assert!(!small_eager);
    }

    #[tokio::test]
    async fn eager_rdma_reader_releases_each_multi_frame_owner_before_polling_again() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct Frame(Arc<AtomicUsize>);
        impl AsRef<[u8]> for Frame {
            fn as_ref(&self) -> &[u8] {
                b"abcd"
            }
        }
        impl Drop for Frame {
            fn drop(&mut self) {
                self.0.fetch_add(1, Ordering::SeqCst);
            }
        }
        let released = Arc::new(AtomicUsize::new(0));
        let body = futures::stream::iter((0..3).map(|i| {
            assert_eq!(released.load(Ordering::SeqCst), i);
            Ok::<_, std::io::Error>(Bytes::from_owner(Frame(released.clone())))
        }));
        let _reader = read_zero_copy_put_body_exact(body, 12, true).await.unwrap();
        assert_eq!(released.load(Ordering::SeqCst), 3);

        let body = futures::stream::once(std::future::ready(Ok::<_, std::io::Error>(Bytes::from_owner(Frame(released.clone())))));
        let reader = read_zero_copy_put_body_exact(body, 4, true).await.unwrap();
        assert_eq!(released.load(Ordering::SeqCst), 3);
        drop(reader);
        assert_eq!(released.load(Ordering::SeqCst), 4);

        let frame = Bytes::from_owner(Frame(released.clone()));
        let cached = retained_put_frame(frame, true);
        assert_eq!(released.load(Ordering::SeqCst), 5);
        assert_eq!(cached.as_ref(), b"abcd");
    }

    #[test]
    fn should_use_zero_copy_eager_put_path_allows_large_plain_objects_within_cap() {
        let headers = HeaderMap::new();

        assert!(should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, false, false, false));
        assert!(should_use_zero_copy_eager_put_path(16 * 1024 * 1024, &headers, false, false, false));
        assert!(!should_use_zero_copy_eager_put_path(16 * 1024 * 1024 + 1, &headers, false, false, false));
        assert_eq!(
            zero_copy_eager_put_path_status(16 * 1024 * 1024, &headers, false, false, false),
            PUT_EAGER_STATUS_ELIGIBLE
        );
        assert_eq!(
            zero_copy_eager_put_path_status(16 * 1024 * 1024 + 1, &headers, false, false, false),
            PUT_EAGER_STATUS_ABOVE_EAGER_MAX
        );
    }

    #[test]
    fn zero_copy_eager_put_path_status_honors_configured_cap() {
        let headers = HeaderMap::new();
        let max_size = 64 * 1024 * 1024;

        assert_eq!(
            zero_copy_eager_put_path_status_with_max_size(33 * 1024 * 1024, &headers, false, false, false, max_size),
            PUT_EAGER_STATUS_ELIGIBLE
        );
        assert_eq!(
            zero_copy_eager_put_path_status_with_max_size(65 * 1024 * 1024, &headers, false, false, false, max_size),
            PUT_EAGER_STATUS_ABOVE_EAGER_MAX
        );
    }

    #[test]
    fn should_use_zero_copy_eager_put_path_rejects_compression_sse_and_extract() {
        let headers = HeaderMap::new();

        assert!(!should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, true, false, false));
        assert!(!should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, false, true, false));
        assert!(!should_use_zero_copy_eager_put_path(2 * 1024 * 1024, &headers, false, false, true));
        assert_eq!(
            zero_copy_eager_put_path_status(2 * 1024 * 1024, &headers, true, false, false),
            PUT_EAGER_STATUS_ENCRYPTED
        );
        assert_eq!(
            zero_copy_eager_put_path_status(2 * 1024 * 1024, &headers, false, true, false),
            PUT_EAGER_STATUS_COMPRESSED
        );
        assert_eq!(
            zero_copy_eager_put_path_status(2 * 1024 * 1024, &headers, false, false, true),
            PUT_EAGER_STATUS_EXTRACT
        );
    }

    #[tokio::test]
    async fn read_small_put_body_maps_upload_stream_sha256_mismatch_to_content_sha256_mismatch() {
        let body = StreamReader::new(futures::stream::iter(vec![Err::<Bytes, std::io::Error>(s3s_body_error_to_io(Box::new(
            rustfs_rio::Sha256Mismatch {
                expected_sha256: "expected".into(),
                calculated_sha256: "calculated".into(),
            },
        )))]));

        let error = read_small_put_body_exact_direct(body, 1)
            .await
            .expect_err("SHA256 mismatch should reject the small PUT body");

        assert_eq!(error.code().as_str(), "XAmzContentSHA256Mismatch");
    }

    #[tokio::test]
    async fn read_zero_copy_put_body_maps_upload_stream_sha256_mismatch_to_content_sha256_mismatch() {
        let body = futures::stream::iter([Err::<Bytes, _>(rustfs_rio::Sha256Mismatch {
            expected_sha256: "expected".into(),
            calculated_sha256: "calculated".into(),
        })]);

        let error = match read_zero_copy_put_body_exact(body, 1, false).await {
            Ok(_) => panic!("SHA256 mismatch should reject the zero-copy PUT body"),
            Err(error) => error,
        };

        assert_eq!(error.code().as_str(), "XAmzContentSHA256Mismatch");
    }

    #[tokio::test]
    async fn eager_put_readers_preserve_typed_producer_failure() {
        use rustfs_gateway_stream::StreamError;
        use rustfs_io_core::BytesPoolConfig;

        #[derive(Debug, thiserror::Error)]
        #[error("fixture producer failure")]
        struct ProducerFailure;

        fn producer_error() -> StreamError {
            StreamError::upstream(Box::new(ProducerFailure))
        }

        fn assert_producer_failure<T>(result: Result<T, impl Into<rustfs_s3_types::S3Error>>, path: &str) {
            let Err(error) = result else {
                panic!("{path} accepted a producer error");
            };
            let error = error.into();
            assert_eq!(error.code().as_str(), "InternalError", "{path}");
            let mut cause = std::error::Error::source(&error);
            let mut stream = false;
            let mut producer = false;
            for _ in 0..8 {
                let Some(error) = cause else { break };
                stream |= error.is::<StreamError>();
                producer |= error.is::<ProducerFailure>();
                cause = error
                    .downcast_ref::<std::io::Error>()
                    .and_then(std::io::Error::get_ref)
                    .map(|inner| inner as &dyn std::error::Error)
                    .or_else(|| error.source());
            }
            assert!(stream, "{path} lost the typed stream error");
            assert!(producer, "{path} lost the typed producer failure");
        }

        let stream_reader = || {
            StreamReader::new(futures::stream::iter([
                Ok(Bytes::from_static(b"a")),
                Err(std::io::Error::other(producer_error())),
            ]))
        };
        assert_producer_failure(read_small_put_body_exact_direct(stream_reader(), 2).await, "direct");
        let pool = BytesPool::with_config(BytesPoolConfig::default());
        assert_producer_failure(read_small_put_body_exact_pooled(stream_reader(), 2, &pool).await, "pooled");
        let zero_copy = futures::stream::iter([Ok(Bytes::from_static(b"a")), Err(producer_error())]);
        assert_producer_failure(read_zero_copy_put_body_exact(zero_copy, 2, false).await, "zero-copy");
    }

    struct FragmentedBody {
        data: std::io::Cursor<Vec<u8>>,
    }

    impl AsyncRead for FragmentedBody {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            let position = usize::try_from(self.data.position()).expect("test cursor position should fit usize");
            let remaining = &self.data.get_ref()[position..];
            let copied = remaining.len().min(buf.remaining()).min(2);
            buf.put_slice(&remaining[..copied]);
            self.data
                .set_position(u64::try_from(position + copied).expect("test cursor position should fit u64"));
            Poll::Ready(Ok(()))
        }
    }

    struct InitializedLengthProbe {
        data: std::io::Cursor<Vec<u8>>,
        initialized_lengths: Arc<Mutex<Vec<usize>>>,
    }

    impl AsyncRead for InitializedLengthProbe {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            self.initialized_lengths
                .lock()
                .expect("initialized-length probe lock should not poison")
                .push(buf.initialized().len());
            let position = usize::try_from(self.data.position()).expect("test cursor position should fit usize");
            let remaining = &self.data.get_ref()[position..];
            let copied = remaining.len().min(buf.remaining());
            buf.put_slice(&remaining[..copied]);
            self.data
                .set_position(u64::try_from(position + copied).expect("test cursor position should fit u64"));
            Poll::Ready(Ok(()))
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_put_object_expires_stalled_body_without_creating_object() {
        use super::super::request_body::{BodyReadControl, ObservedBody};
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use http_body::Frame;
        use http_body_util::{BodyExt, StreamBody};
        use tokio_stream::wrappers::UnboundedReceiverStream;
        let (store, context) = real_store_test_context().await;
        let bucket = format!("put-progress-{}", Uuid::new_v4().simple());
        store.make_bucket(&bucket, &MakeBucketOptions::default()).await.unwrap();
        for size in [8192, 2 * 1024 * 1024, 32 * 1024 * 1024] {
            let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Result<Frame<Bytes>, std::io::Error>>();
            let control = BodyReadControl::default();
            let observed = ObservedBody::new(StreamBody::new(UnboundedReceiverStream::new(receiver)), control.clone());
            let body = super::super::native_body::from_io_stream(
                observed.into_data_stream().map(|chunk| chunk.map_err(std::io::Error::other)),
            );
            let key = format!("object-{size}.bin");
            let input = PutObjectWriteInput {
                bucket: bucket.clone(),
                key: key.clone(),
                body: Some(body),
                content_length: Some(size),
                ..Default::default()
            };
            let mut extensions = http::Extensions::new();
            extensions.insert(control.clone());
            let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), HeaderMap::new(), extensions);
            let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));
            let owner = tokio::spawn(async move { Box::pin(usecase.execute_put_object(envelope, input)).await });
            control.wait_until_pending_for_test().await;
            control.advance_wait_for_test(Duration::from_secs(60));
            sender.send(Ok(Frame::data(Bytes::new()))).unwrap();
            let error = owner.await.unwrap().expect_err("stalled eager/zero-copy/streaming body");
            assert_eq!(error.code(), &OwnedS3ErrorCode::RequestTimeout);
            assert!(is_err_object_not_found(
                &store
                    .get_object_info(&bucket, &key, &ObjectOptions::default())
                    .await
                    .unwrap_err()
            ));
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn pooled_upload_keeps_admission_and_buffer_during_real_commit_after_caller_cancel() {
        use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
        use rustfs_io_core::BytesPoolConfig;
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("upload-commit-owner", 16384).await;
        let manager = ConcurrencyManager::with_put_admission_for_test(true, 1, Duration::ZERO);
        let admission = manager.admit_put_object(8192).await.unwrap();
        let permit = match admission {
            ForegroundWriteAdmission::Admitted(permit) => permit,
            _ => panic!("initial permit"),
        };
        let pool = Arc::new(BytesPool::with_config(BytesPoolConfig {
            small_max: 1,
            ..Default::default()
        }));
        let (chunks, _) = super::super::native_body::BodyChunks::new(NativeBody::from_bytes(Bytes::from(vec![7; 8192])));
        let (body, control) = super::super::request_body::guard_native_upload_progress(
            Box::new(chunks),
            Duration::ZERO,
            &bucket,
            "object",
            "request",
            8192,
        );
        let buffer =
            read_small_put_body_exact_pooled(StreamReader::new(body.map(|item| item.map_err(s3s_body_error_to_io))), 8192, &pool)
                .await
                .unwrap();
        let reader = super::super::request_body::DemandReader::new(PooledBufferReader::new(buffer, 8192), control);
        let mut reader = PutObjReader::new(HashReader::from_stream(reader, 8192, 8192, None, None, false).unwrap());
        let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
        let write_store = Arc::clone(&store);
        let write_bucket = bucket.clone();
        let (finished, completion) = tokio::sync::oneshot::channel();
        let owner = tokio::spawn(async move {
            let permit_guard = permit;
            let result = write_store
                .put_object(&write_bucket, "object", &mut reader, &ObjectOptions::default())
                .await;
            drop(reader);
            drop(permit_guard);
            finished.send(result).unwrap();
        });
        barrier.wait_until_paused().await;
        drop(owner);
        assert!(pool.try_acquire_buffer(8192).is_none());
        assert!(matches!(
            manager.admit_put_object(8192).await.unwrap(),
            ForegroundWriteAdmission::Rejected(_)
        ));
        barrier.release();
        completion.await.unwrap().unwrap();
        assert!(pool.try_acquire_buffer(8192).is_some());
        assert!(matches!(
            manager.admit_put_object(8192).await.unwrap(),
            ForegroundWriteAdmission::Admitted(_)
        ));
        assert_eq!(
            store
                .get_object_info(&bucket, "object", &ObjectOptions::default())
                .await
                .unwrap()
                .size,
            8192
        );
    }

    #[tokio::test(start_paused = true)]
    async fn pooled_upload_exhaustion_falls_back_to_unpooled_and_recovers_after_stall() {
        use futures::poll;
        use rustfs_io_core::BytesPoolConfig;
        use tokio_stream::wrappers::UnboundedReceiverStream;
        let pool = BytesPool::with_config(BytesPoolConfig {
            small_max: 1,
            ..Default::default()
        });
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel::<Result<Bytes, std::io::Error>>();
        let (chunks, _) = super::super::native_body::BodyChunks::new(super::super::native_body::from_io_stream(
            UnboundedReceiverStream::new(receiver),
        ));
        let (body, _control) = super::super::request_body::guard_native_upload_progress(
            Box::new(chunks),
            Duration::ZERO,
            "bucket",
            "object",
            "request",
            8192,
        );
        let mut owner = Box::pin(read_small_put_body_exact_pooled(
            StreamReader::new(body.map(|item| item.map_err(s3s_body_error_to_io))),
            8192,
            &pool,
        ));
        assert!(poll!(owner.as_mut()).is_pending());
        let fallback = read_small_put_body_exact_pooled(std::io::Cursor::new(vec![0; 8192]), 8192, &pool)
            .await
            .expect("a full pool hands out an unpooled buffer instead of refusing");
        assert_eq!(&fallback[..], &[0; 8192]);
        drop(fallback);
        assert!(pool.try_acquire_buffer(8192).is_none(), "the unpooled buffer never touched pool capacity");
        for _ in 0..5 {
            tokio::time::advance(Duration::from_secs(10)).await;
            sender.send(Ok(Bytes::from_static(b"x"))).unwrap();
            assert!(poll!(owner.as_mut()).is_pending());
            assert!(pool.try_acquire_buffer(8192).is_none());
        }
        tokio::time::advance(Duration::from_secs(10)).await;
        assert_eq!(owner.await.err().expect("trickle must expire").code(), &OwnedS3ErrorCode::RequestTimeout);
        let healthy = read_small_put_body_exact_pooled(std::io::Cursor::new(vec![1; 8192]), 8192, &pool)
            .await
            .expect("timed-out buffer must be reusable");
        assert_eq!(&healthy[..], &[1; 8192]);
        assert!(pool.try_acquire_buffer(8192).is_none(), "commit reader still owns capacity");
        drop(healthy);
        assert!(pool.try_acquire_buffer(8192).is_some());
    }

    #[tokio::test]
    async fn read_small_put_body_exact_pooled_reads_exact_bytes_without_prefill() {
        let pool = get_concurrency_manager().bytes_pool();
        let initialized_lengths = Arc::new(Mutex::new(Vec::new()));
        let body = InitializedLengthProbe {
            data: std::io::Cursor::new(b"hello".to_vec()),
            initialized_lengths: Arc::clone(&initialized_lengths),
        };

        let buffer = read_small_put_body_exact_pooled(body, 5, pool.as_ref())
            .await
            .expect("pooled exact read should succeed");

        assert_eq!(&buffer[..5], b"hello");
        assert_eq!(buffer.len(), 5);
        assert_eq!(
            initialized_lengths
                .lock()
                .expect("initialized-length probe lock should not poison")[0],
            0,
            "the first pooled body read must use uninitialized spare capacity rather than a zero-filled slice"
        );
    }

    #[tokio::test]
    async fn read_small_put_body_exact_pooled_rejects_short_body() {
        let pool = get_concurrency_manager().bytes_pool();
        let body = std::io::Cursor::new(b"hell".to_vec());

        let err = match read_small_put_body_exact_pooled(body, 5, pool.as_ref()).await {
            Ok(_) => panic!("short pooled body should fail"),
            Err(err) => err,
        };

        assert_eq!(err.code(), &OwnedS3ErrorCode::IncompleteBody);
    }

    #[tokio::test]
    async fn read_small_put_body_exact_pooled_rejects_extra_body() {
        let pool = get_concurrency_manager().bytes_pool();
        let body = std::io::Cursor::new(b"hello!".to_vec());

        let err = match read_small_put_body_exact_pooled(body, 5, pool.as_ref()).await {
            Ok(_) => panic!("extra pooled body should fail"),
            Err(err) => err,
        };

        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[tokio::test]
    async fn read_small_put_body_exact_direct_reads_exact_bytes_without_prefill() {
        let body = std::io::Cursor::new(b"hello".to_vec());
        let reader = read_small_put_body_exact_direct(body, 5)
            .await
            .expect("direct exact read should succeed");

        assert_eq!(reader.get_ref().as_slice(), b"hello");
        assert_eq!(reader.get_ref().len(), 5);
    }

    #[tokio::test]
    async fn read_small_put_body_exact_direct_rejects_short_and_extra_bodies() {
        let short = read_small_put_body_exact_direct(std::io::Cursor::new(b"hell".to_vec()), 5)
            .await
            .expect_err("short direct body should fail");
        assert_eq!(short.code(), &OwnedS3ErrorCode::IncompleteBody);

        let extra = read_small_put_body_exact_direct(std::io::Cursor::new(b"hello!".to_vec()), 5)
            .await
            .expect_err("extra direct body should fail");
        assert_eq!(extra.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[tokio::test]
    async fn streaming_put_hash_reader_rejects_extra_byte_at_eager_boundary() {
        use tokio::io::AsyncReadExt;

        let declared_size = 512 * 1024;
        let declared_size_i64 = i64::try_from(declared_size).expect("test size should fit i64");
        let mut reader = HashReader::from_stream(
            std::io::Cursor::new(vec![0x5a; declared_size + 1]),
            declared_size_i64,
            declared_size_i64,
            None,
            None,
            false,
        )
        .expect("streaming PUT hash reader should be constructed");
        let mut body = Vec::new();

        let err = reader
            .read_to_end(&mut body)
            .await
            .expect_err("streaming PUT must reject a body larger than Content-Length");

        assert!(
            err.to_string().contains("more bytes than specified"),
            "unexpected extra-body error: {err}"
        );
        assert_eq!(body.len(), declared_size);
    }

    #[tokio::test]
    async fn read_small_put_body_exact_direct_handles_empty_body_boundary() {
        let empty = read_small_put_body_exact_direct(std::io::Cursor::new(Vec::<u8>::new()), 0)
            .await
            .expect("empty direct body should succeed");
        assert!(empty.get_ref().is_empty());

        let extra = read_small_put_body_exact_direct(std::io::Cursor::new(vec![1u8]), 0)
            .await
            .expect_err("non-empty body declared as empty should fail");
        assert_eq!(extra.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[tokio::test]
    async fn read_small_put_body_exact_direct_rejects_error_after_partial_read() {
        struct PartialThenError {
            delivered_prefix: bool,
        }

        impl AsyncRead for PartialThenError {
            fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
                if self.delivered_prefix {
                    return Poll::Ready(Err(std::io::Error::other("body read failed")));
                }

                self.delivered_prefix = true;
                buf.put_slice(b"he");
                Poll::Ready(Ok(()))
            }
        }

        let err = read_small_put_body_exact_direct(PartialThenError { delivered_prefix: false }, 5)
            .await
            .expect_err("a partial body followed by an I/O error must fail");

        assert_eq!(err.code(), &OwnedS3ErrorCode::InternalError);
    }

    #[tokio::test]
    async fn read_small_put_body_exact_direct_accepts_fragmented_body() {
        let reader = read_small_put_body_exact_direct(
            FragmentedBody {
                data: std::io::Cursor::new(b"hello".to_vec()),
            },
            5,
        )
        .await
        .expect("a fragmented exact-length body should succeed");

        assert_eq!(reader.get_ref().as_slice(), b"hello");
    }

    #[tokio::test]
    async fn read_small_put_body_exact_direct_rejects_fragmented_extra_body() {
        let err = read_small_put_body_exact_direct(
            FragmentedBody {
                data: std::io::Cursor::new(b"hello!".to_vec()),
            },
            5,
        )
        .await
        .expect_err("a fragmented body longer than declared must fail");

        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[tokio::test]
    async fn read_small_put_body_exact_direct_reads_into_uninitialized_spare_capacity() {
        let initialized_lengths = Arc::new(Mutex::new(Vec::new()));
        let body = InitializedLengthProbe {
            data: std::io::Cursor::new(b"hello".to_vec()),
            initialized_lengths: Arc::clone(&initialized_lengths),
        };

        let reader = read_small_put_body_exact_direct(body, 5)
            .await
            .expect("direct exact read should succeed");

        assert_eq!(reader.get_ref().as_slice(), b"hello");
        assert_eq!(
            initialized_lengths
                .lock()
                .expect("initialized-length probe lock should not poison")[0],
            0,
            "the first body read must use uninitialized spare capacity rather than a zero-filled slice"
        );
    }

    #[tokio::test]
    async fn read_zero_copy_put_body_exact_reads_chunked_body() {
        use tokio::io::AsyncReadExt;

        let body = futures::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"hello ")),
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"world")),
        ]);

        let mut reader = read_zero_copy_put_body_exact(body, 11, false)
            .await
            .expect("zero-copy eager body read should succeed");
        let mut out = Vec::new();
        reader
            .read_to_end(&mut out)
            .await
            .expect("chunked bytes reader should be readable");

        assert_eq!(out, b"hello world");
    }

    #[tokio::test]
    async fn read_zero_copy_put_body_exact_rejects_extra_bytes() {
        let body = futures::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"hello")),
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"!")),
        ]);

        let err = match read_zero_copy_put_body_exact(body, 5, false).await {
            Ok(_) => panic!("extra bytes should fail"),
            Err(err) => err,
        };

        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[tokio::test]
    async fn pooled_buffer_reader_keeps_buffer_alive_until_consumed() {
        use tokio::io::AsyncReadExt;

        let pool = get_concurrency_manager().bytes_pool();
        let body = std::io::Cursor::new(b"hello".to_vec());
        let buffer = read_small_put_body_exact_pooled(body, 5, pool.as_ref())
            .await
            .expect("pooled exact read should succeed");
        let mut reader = PooledBufferReader::new(buffer, 5);
        let mut out = Vec::new();

        reader.read_to_end(&mut out).await.expect("pooled reader should be readable");

        assert_eq!(out, b"hello");
    }

    #[test]
    fn should_use_zero_copy_allows_large_unencrypted_binary_objects() {
        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));

        assert!(should_use_zero_copy(2 * 1024 * 1024, &headers));
    }

    #[tokio::test]
    async fn post_object_metadata_cannot_dispatch_legacy_archive_extraction() {
        let input = PutObjectWriteInput::default();
        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new());
        let err = Box::pin(DefaultObjectUsecase::without_context().execute_put_object_extract_owned(envelope, input))
            .await
            .expect_err("a legacy form cannot authorize archive replay");
        assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn execute_put_object_rejects_post_object_etag_if_none_match_header() {
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("\"different-etag\""));

        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
        let usecase = DefaultObjectUsecase::without_context();
        let err = Box::pin(usecase.execute_put_object(envelope, input))
            .await
            .expect_err("POST header-only ETag precondition must fail before storage access");
        assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn gateway_post_archive_is_refused_before_body_on_both_internal_paths() {
        for direct_extract in [false, true] {
            let (body, polls) = PollCountingBody::native_body();
            let input = PutObjectWriteInput {
                bucket: "test-bucket".to_owned(),
                key: "archive.tar".to_owned(),
                body: Some(body),
                ..Default::default()
            };
            let mut headers = HeaderMap::new();
            headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
            // POST `/`, the snowball header, and the post-object marker. Credentials, region, and service stay absent.
            let mut envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
            assert!(!envelope.is_gateway_post(), "legacy provenance must remain distinct");
            envelope.mark_gateway_post();
            assert!(envelope.fork_for_authorization().is_gateway_post());
            let usecase = DefaultObjectUsecase::without_context();
            let result = if direct_extract {
                Box::pin(usecase.execute_put_object_extract_owned(envelope, input)).await
            } else {
                Box::pin(usecase.execute_put_object(envelope, input)).await
            };
            let error = result.expect_err("unbound gateway archive must be refused");
            assert_eq!(error.code().as_str(), "NotImplemented", "direct={direct_extract}");
            assert_eq!(
                polls.load(std::sync::atomic::Ordering::SeqCst),
                0,
                "direct={direct_extract}: refused archive must not poll its body"
            );
        }
    }

    #[tokio::test]
    async fn execute_put_object_rejects_post_object_sse_kms_from_input() {
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            server_side_encryption: Some("aws:kms".to_owned()),
            ..Default::default()
        };

        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new());
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
        assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn execute_put_object_rejects_extract_sse_kms() {
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "archive.tar".to_owned(),
            server_side_encryption: Some("aws:kms".to_owned()),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));

        let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
        assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn execute_put_object_extract_rejects_invalid_storage_class() {
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "archive.tar".to_owned(),
            storage_class: Some("INVALID".to_owned()),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));

        let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
        assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidStorageClass);
    }

    /// issue #7596: a single PUT whose declared length exceeds the 5 GiB
    /// ceiling must be rejected from the headers, before any body byte is
    /// requested.
    #[tokio::test]
    async fn execute_put_object_rejects_oversize_content_length_before_reading_the_body() {
        let ceiling = i64::try_from(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE).expect("ceiling fits i64");
        let polls = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let body_polls = std::sync::Arc::clone(&polls);
        let body = super::super::native_body::from_io_stream(futures::stream::repeat_with(move || {
            body_polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            Ok(Bytes::from_static(b"x"))
        }));
        // Same facts `from_legacy` carried. Checksums, SSE, metadata, and trailers stay absent.
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "huge.bin".to_owned(),
            body: Some(body),
            content_length: Some(ceiling + 1),
            ..Default::default()
        };
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
            .await
            .unwrap_err();
        assert_eq!(err.code(), &OwnedS3ErrorCode::EntityTooLarge);
        assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 0, "body must not be polled");
    }

    /// Admission uses the logical object size, not the wire length: a signed
    /// aws-chunked request whose framed `Content-Length` exceeds the cap but
    /// whose decoded length is within it must not be rejected as oversize,
    /// while a decoded length above the cap must be.
    #[tokio::test]
    async fn execute_put_object_oversize_admission_uses_decoded_length_for_aws_chunked() {
        let ceiling = i64::try_from(rustfs_config::MAX_SINGLE_PUT_OBJECT_SIZE).expect("ceiling fits i64");
        let framing_overhead = 1_000_000;

        for (decoded, expect_too_large) in [(ceiling, false), (ceiling + 1, true)] {
            let polls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let body_polls = Arc::clone(&polls);
            let body = super::super::native_body::from_io_stream(futures::stream::repeat_with(move || {
                body_polls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                Ok(Bytes::from_static(b"x"))
            }));
            let input = PutObjectWriteInput {
                bucket: "test-bucket".to_owned(),
                key: "huge.bin".to_owned(),
                body: Some(body),
                content_length: Some(decoded + framing_overhead),
                ..Default::default()
            };
            let mut headers = HeaderMap::new();
            headers.insert(http::header::CONTENT_ENCODING, HeaderValue::from_static("aws-chunked"));
            headers.insert(
                HeaderName::from_static("x-amz-content-sha256"),
                HeaderValue::from_static("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
            );
            headers.insert(
                HeaderName::from_static("x-amz-decoded-content-length"),
                HeaderValue::from_str(&decoded.to_string()).unwrap(),
            );
            let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
            let usecase = DefaultObjectUsecase::without_context();

            let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
            if expect_too_large {
                assert_eq!(err.code(), &OwnedS3ErrorCode::EntityTooLarge, "decoded {decoded}");
                assert_eq!(polls.load(std::sync::atomic::Ordering::SeqCst), 0, "body must not be polled");
            } else {
                assert_ne!(
                    err.code(),
                    &OwnedS3ErrorCode::EntityTooLarge,
                    "framed wire length above the cap must not reject a decoded length at the cap"
                );
            }
        }
    }

    #[tokio::test]
    async fn execute_put_object_rejects_post_object_sse_kms_from_headers() {
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SERVER_SIDE_ENCRYPTION, HeaderValue::from_static("aws:kms"));

        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
        assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn execute_put_object_rejects_post_object_sse_kms_key_id_header() {
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID, HeaderValue::from_static("test-kms-key-id"));

        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(envelope, input)).await.unwrap_err();
        assert_eq!(err.code(), &OwnedS3ErrorCode::NotImplemented);
    }

    #[tokio::test]
    async fn execute_put_object_rejects_post_object_unsigned_wire_sse_headers() {
        let key_b64 = base64_simd::STANDARD.encode_to_string([0x11_u8; 32]);
        let key_md5 = base64_simd::STANDARD.encode_to_string(Md5::digest([0x11_u8; 32]));
        let cases: &[(&str, Vec<(&str, &str)>)] = &[
            ("sse-s3", vec![("x-amz-server-side-encryption", "AES256")]),
            (
                "sse-c",
                vec![
                    ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
                    ("x-amz-server-side-encryption-customer-key", key_b64.as_str()),
                    ("x-amz-server-side-encryption-customer-key-md5", key_md5.as_str()),
                ],
            ),
            ("sse-context", vec![("x-amz-server-side-encryption-context", "e30=")]),
            ("sse-bucket-key", vec![("x-amz-server-side-encryption-bucket-key-enabled", "true")]),
        ];
        let usecase = DefaultObjectUsecase::without_context();

        for (label, wire_headers) in cases {
            let mut headers = HeaderMap::new();
            for (name, value) in wire_headers {
                headers.insert(
                    HeaderName::from_bytes(name.as_bytes()).expect("header name"),
                    HeaderValue::from_str(value).expect("header value"),
                );
            }
            let input = PutObjectWriteInput {
                bucket: "test-bucket".to_owned(),
                key: "test-key".to_owned(),
                ..Default::default()
            };
            let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers.clone(), http::Extensions::new());
            let err = Box::pin(usecase.execute_put_object(envelope, input))
                .await
                .expect_err("unsigned wire SSE on POST must be rejected, not downgraded");
            assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied, "{label}");

            // Even when the form specifies SSE-S3, additional unsigned wire SSE headers must be rejected.
            let combined_input = PutObjectWriteInput {
                bucket: "test-bucket".to_owned(),
                key: "test-key".to_owned(),
                server_side_encryption: Some("AES256".to_owned()),
                ..Default::default()
            };
            let mut gateway_envelope = RequestEnvelope::from_parts(
                crate::app::RequestHead {
                    method: Method::POST,
                    uri: http::Uri::from_static("/"),
                    headers,
                    credentials: None,
                    region: None,
                    service: None,
                },
                http::Extensions::new(),
            );
            gateway_envelope.mark_gateway_post();
            let err = Box::pin(usecase.execute_put_object(gateway_envelope, combined_input))
                .await
                .expect_err("wire SSE alongside form SSE must be rejected");
            assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied, "{label} (gateway)");
        }

        // Positive control: form-supplied SSE-S3 without wire SSE headers passes the POST wire-SSE guard.
        let form_sse_input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            server_side_encryption: Some("AES256".to_owned()),
            ..Default::default()
        };
        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), HeaderMap::new(), http::Extensions::new());
        let err = Box::pin(usecase.execute_put_object(envelope, form_sse_input))
            .await
            .expect_err("without_context stops at missing body");
        assert_eq!(err.code(), &OwnedS3ErrorCode::IncompleteBody);

        // Positive control: PUT keeps honoring signed wire SSE headers.
        let mut put_headers = HeaderMap::new();
        put_headers.insert(AMZ_SERVER_SIDE_ENCRYPTION, HeaderValue::from_static("AES256"));
        let put_input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            ..Default::default()
        };
        let put_envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), put_headers, http::Extensions::new());
        let err = Box::pin(usecase.execute_put_object(put_envelope, put_input))
            .await
            .expect_err("without_context stops at missing body");
        assert_eq!(err.code(), &OwnedS3ErrorCode::IncompleteBody);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_put_object_post_ignores_wire_lock_and_content_headers_without_projection() {
        use crate::app::storage_api::test::bucket::metadata::OBJECT_LOCK_CONFIG;
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("post-wire-lock-{}", Uuid::new_v4());
        store
            .make_bucket(
                &bucket,
                &MakeBucketOptions {
                    lock_enabled: true,
                    versioning_enabled: true,
                    ..Default::default()
                },
            )
            .await
            .expect("create object-lock bucket");
        metadata_sys::update(
            &bucket,
            OBJECT_LOCK_CONFIG,
            b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>1</Days></DefaultRetention></Rule></ObjectLockConfiguration>".to_vec(),
        )
        .await
        .expect("install bucket default retention");

        let mut headers = HeaderMap::new();
        headers.insert(AMZ_OBJECT_LOCK_MODE_LOWER, HeaderValue::from_static("GOVERNANCE"));
        headers.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, HeaderValue::from_static("2000-01-01T00:00:00Z"));
        headers.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, HeaderValue::from_static("ON"));
        headers.insert("content-disposition", HeaderValue::from_static("inline"));
        headers.insert("cache-control", HeaderValue::from_static("no-store"));
        headers.insert("x-amz-tagging", HeaderValue::from_static("injected=wire"));

        let envelope = write_envelope(Method::POST, http::Uri::from_static("/"), headers, http::Extensions::new());
        let input = put_bytes(bucket.clone(), "post-object.txt", Bytes::from_static(b"hello"));
        let usecase = DefaultObjectUsecase::with_context(Some(context));
        Box::pin(usecase.execute_put_object(envelope, input))
            .await
            .expect("POST upload should commit with bucket defaults");

        let stored = store
            .get_object_info(&bucket, "post-object.txt", &ObjectOptions::default())
            .await
            .expect("read stored POST object");
        assert!(!stored.user_defined.contains_key("content-disposition"));
        assert!(!stored.user_defined.contains_key("cache-control"));
        assert!(!stored.user_defined.contains_key(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER));
        assert!(stored.user_tags.is_empty(), "wire tags must not persist: {}", stored.user_tags);
        assert_eq!(
            stored.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str),
            Some("COMPLIANCE"),
            "bucket default retention mode must not be suppressed by wire headers"
        );
        let retain_until = stored
            .user_defined
            .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
            .expect("bucket default retain-until date");
        let parsed = time::OffsetDateTime::parse(retain_until, &time::format_description::well_known::Rfc3339)
            .expect("valid RFC3339 default retain-until date");
        assert!(
            parsed > time::OffsetDateTime::now_utc(),
            "wire past retain-until date must not suppress bucket default retention: {retain_until}"
        );
    }

    #[tokio::test]
    async fn execute_put_object_rejects_invalid_storage_class() {
        // Same facts `from_legacy` carried. Body, checksums, SSE, metadata, and trailers stay absent.
        let input = PutObjectWriteInput {
            bucket: "test-bucket".to_owned(),
            key: "test-key".to_owned(),
            storage_class: Some("INVALID-STORAGE-CLASS".to_owned()),
            ..Default::default()
        };

        let usecase = DefaultObjectUsecase::without_context();

        let err = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
            .await
            .unwrap_err();
        assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidStorageClass);
    }

    // https://github.com/rustfs/backlog/issues/1311 — bucket-quota admission must run against the authoritative
    // decoded/plain object length, never the aws-chunked wire Content-Length, and must reject negative/unknown lengths.
    // https://github.com/rustfs/backlog/issues/1336 — but Content-Encoding: aws-chunked alone is only a declared
    // encoding: without a STREAMING-* payload the body is unframed and the wire Content-Length is authoritative.
    fn aws_chunked_headers(decoded_len: Option<&str>) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_ENCODING, HeaderValue::from_static("aws-chunked"));
        if let Some(decoded) = decoded_len {
            headers.insert(
                HeaderName::from_bytes(AMZ_DECODED_CONTENT_LENGTH.as_bytes()).unwrap(),
                HeaderValue::from_str(decoded).unwrap(),
            );
        }
        headers
    }

    fn streaming_headers(decoded_len: Option<&str>) -> HeaderMap {
        let mut headers = aws_chunked_headers(decoded_len);
        headers.insert(
            HeaderName::from_bytes(AMZ_CONTENT_SHA256.as_bytes()).unwrap(),
            HeaderValue::from_static("STREAMING-AWS4-HMAC-SHA256-PAYLOAD"),
        );
        headers
    }

    #[test]
    fn authoritative_size_prefers_aws_chunked_decoded_over_wire_content_length() {
        // Wire Content-Length (chunk framing) differs from the decoded object length; the decoded length wins.
        let headers = streaming_headers(Some("1000"));
        let size = resolve_put_object_authoritative_size(&headers, Some(1088)).expect("decoded length is authoritative");
        assert_eq!(
            size, 1000,
            "aws-chunked admission must use the decoded object length, not the framed wire length"
        );

        // A declared-only aws-chunked request that still carries a decoded length behaves the same.
        let headers = aws_chunked_headers(Some("1000"));
        let size = resolve_put_object_authoritative_size(&headers, Some(1088)).expect("decoded length is authoritative");
        assert_eq!(size, 1000);
    }

    #[test]
    fn authoritative_size_streaming_without_content_encoding_uses_decoded_length() {
        // A streaming payload signals framing via x-amz-content-sha256 alone; Content-Encoding is optional.
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_bytes(AMZ_CONTENT_SHA256.as_bytes()).unwrap(),
            HeaderValue::from_static("STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
        );
        headers.insert(
            HeaderName::from_bytes(AMZ_DECODED_CONTENT_LENGTH.as_bytes()).unwrap(),
            HeaderValue::from_static("1000"),
        );
        let size = resolve_put_object_authoritative_size(&headers, Some(1088)).expect("decoded length is authoritative");
        assert_eq!(
            size, 1000,
            "a streaming payload without Content-Encoding must still use the decoded length"
        );
    }

    #[test]
    fn authoritative_size_rejects_framed_body_without_decoded_length() {
        // A genuinely framed upload without x-amz-decoded-content-length has no authoritative size;
        // the framed wire length must NOT be a fallback.
        let headers = streaming_headers(None);
        let err = resolve_put_object_authoritative_size(&headers, Some(1088))
            .expect_err("framed upload without decoded length must be rejected");
        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);

        // ... even when the wire Content-Length is also absent.
        let err =
            resolve_put_object_authoritative_size(&headers, None).expect_err("framed upload without any length must be rejected");
        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[test]
    fn authoritative_size_declared_aws_chunked_without_streaming_uses_wire_content_length() {
        // backlog#1336: an SDK PUT that merely declares Content-Encoding: aws-chunked (issue #1857
        // clients) has an unframed body and no decoded length; the wire Content-Length is the real
        // object size and the request must be admitted, not rejected with UnexpectedContent.
        let headers = aws_chunked_headers(None);
        let size = resolve_put_object_authoritative_size(&headers, Some(1088))
            .expect("declared-only aws-chunked must fall back to the wire Content-Length");
        assert_eq!(size, 1088);

        // Same for a combined declared encoding (aws-chunked,gzip).
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_ENCODING, HeaderValue::from_static("aws-chunked,gzip"));
        let size = resolve_put_object_authoritative_size(&headers, Some(2048))
            .expect("declared-only aws-chunked,gzip must fall back to the wire Content-Length");
        assert_eq!(size, 2048);

        // Without any length information it is still rejected.
        let headers = aws_chunked_headers(None);
        let err = resolve_put_object_authoritative_size(&headers, None)
            .expect_err("declared-only aws-chunked with no length at all must be rejected");
        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[test]
    fn authoritative_size_plain_put_uses_content_length() {
        let headers = HeaderMap::new();
        let size = resolve_put_object_authoritative_size(&headers, Some(4096)).expect("plain PUT uses Content-Length");
        assert_eq!(size, 4096);
    }

    #[test]
    fn authoritative_size_plain_put_falls_back_to_decoded_length() {
        // Non-chunked request that only surfaced an explicit decoded length.
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_bytes(AMZ_DECODED_CONTENT_LENGTH.as_bytes()).unwrap(),
            HeaderValue::from_static("2048"),
        );
        let size = resolve_put_object_authoritative_size(&headers, None).expect("decoded length is the fallback");
        assert_eq!(size, 2048);
    }

    #[test]
    fn authoritative_size_rejects_unknown_length() {
        let headers = HeaderMap::new();
        let err = resolve_put_object_authoritative_size(&headers, None).expect_err("no length information must be rejected");
        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
        assert_eq!(err.message(), Some("This request does not support content."));
        assert_eq!(err.status_code(), Some(http::StatusCode::BAD_REQUEST));
    }

    #[test]
    fn authoritative_size_rejects_negative_length() {
        // A negative decoded length would wrap to an enormous unsigned size for quota/buffer sizing; reject it.
        let headers = aws_chunked_headers(Some("-1"));
        let err =
            resolve_put_object_authoritative_size(&headers, Some(64)).expect_err("negative decoded length must be rejected");
        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);

        let plain = HeaderMap::new();
        let err =
            resolve_put_object_authoritative_size(&plain, Some(-100)).expect_err("negative Content-Length must be rejected");
        assert_eq!(err.code(), &OwnedS3ErrorCode::UnexpectedContent);
    }

    #[test]
    fn authoritative_size_accepts_exact_and_rejects_negative_boundary() {
        // Exact zero-length object is admissible (the over-by-1/exact-limit boundary is enforced by the quota checker on this value).
        let headers = aws_chunked_headers(Some("0"));
        assert_eq!(
            resolve_put_object_authoritative_size(&headers, Some(87)).expect("zero-length decoded is valid"),
            0
        );
    }

    async fn install_bucket_default_sse_for_test(bucket: &str, algorithm: &'static str, kms_key_id: Option<&str>) {
        use crate::app::storage_api::test::bucket::utils::serialize;
        use crate::app::storage_api::test::{get_global_bucket_metadata_sys, set_bucket_metadata};

        let sys = get_global_bucket_metadata_sys().expect("bucket metadata system");
        let metadata = {
            let sys = sys.read().await;
            sys.get(bucket).await.expect("bucket metadata cached")
        };
        let mut metadata = (*metadata).clone();
        let config = ServerSideEncryptionConfiguration {
            rules: vec![ServerSideEncryptionRule {
                apply_server_side_encryption_by_default: Some(ServerSideEncryptionByDefault {
                    sse_algorithm: algorithm.to_owned(),
                    kms_master_key_id: kms_key_id.map(|id| id.to_string()),
                }),
                blocked_encryption_types: None,
                bucket_key_enabled: None,
            }],
        };
        metadata.encryption_config_xml = serialize(&config).expect("sse config serializes");
        metadata.sse_config = Some(config);
        set_bucket_metadata(bucket.to_string(), metadata)
            .await
            .expect("install bucket default SSE");
    }

    /// backlog#2368 B1: an SSE-C request suppresses the bucket default, the way
    /// COPY already did. PUT passed a hard-coded `has_explicit_ssec = false`,
    /// so the default filled in a managed algorithm and the request then failed
    /// its own mutual-exclusion check — every bucket with default encryption
    /// refused SSE-C outright.
    #[tokio::test]
    #[serial_test::serial]
    async fn sse_c_put_is_accepted_on_a_bucket_with_default_encryption() {
        use md5::{Digest as _, Md5};

        let context = crate::storage::storage_api::bootstrap_instance_ctx();
        assert!(
            context.object_encryption_resolver().is_some(),
            "real SSE-C reads need the production encryption resolver"
        );

        for (algorithm, kms_key_id, prefix) in [
            ("AES256", None, "ssec-over-aes256-default"),
            ("aws:kms", Some("bucket-key"), "ssec-over-kms-default"),
        ] {
            let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket(prefix, 1 << 20).await;
            install_bucket_default_sse_for_test(&bucket, algorithm, kms_key_id).await;

            let customer_key = [0x2a_u8; 32];
            let key_md5 = {
                let mut hasher = Md5::new();
                hasher.update(customer_key);
                base64_simd::STANDARD.encode_to_string(hasher.finalize())
            };
            let payload = Bytes::from_static(b"customer-key protected payload");
            let input = PutObjectWriteInput {
                sse_customer_algorithm: Some("AES256".to_string()),
                sse_customer_key: Some(base64_simd::STANDARD.encode_to_string(customer_key)),
                sse_customer_key_md5: Some(key_md5.clone()),
                ..put_bytes(bucket.clone(), "ledger.csv", payload.clone())
            };

            let usecase = DefaultObjectUsecase::from_global();
            let response = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
                .await
                .unwrap_or_else(|err| panic!("a {algorithm} default bucket must accept an SSE-C PUT: {err:?}"));
            assert_eq!(response.server_side_encryption, None);
            assert_eq!(response.sse_customer_algorithm.as_deref(), Some("AES256"));
            assert_eq!(response.sse_customer_key_md5.as_deref(), Some(key_md5.as_str()));

            let encoded_key = base64_simd::STANDARD.encode_to_string(customer_key);
            let mut read_headers = HeaderMap::new();
            read_headers.insert("x-amz-server-side-encryption-customer-algorithm", HeaderValue::from_static("AES256"));
            read_headers.insert(
                "x-amz-server-side-encryption-customer-key",
                HeaderValue::from_str(&encoded_key).expect("encoded customer key is a valid header"),
            );
            read_headers.insert(
                "x-amz-server-side-encryption-customer-key-md5",
                HeaderValue::from_str(&key_md5).expect("customer key MD5 is a valid header"),
            );
            let head_input = rustfs_gateway_types::dto::HeadObjectInput {
                sse_customer_algorithm: Some("AES256".to_owned()),
                sse_customer_key: Some(SseCustomerKey::new(encoded_key.clone())),
                sse_customer_key_md5: Some(key_md5.clone()),
                ..head_object_input(&bucket, "ledger.csv", None)
            };
            let head = Box::pin(crate::app::test_seams::head_object_gateway(
                &usecase,
                head_envelope(read_headers.clone(), http::Extensions::new()),
                head_input,
            ))
            .await
            .expect("matching SSE-C key must authorize HEAD");
            assert_eq!(head.output.dto.server_side_encryption, None);
            assert_eq!(head.output.dto.sse_customer_algorithm.as_deref(), Some("AES256"));
            assert_eq!(head.output.dto.sse_customer_key_md5.as_deref(), Some(key_md5.as_str()));

            let get_input = rustfs_gateway_types::dto::GetObjectInput {
                sse_customer_algorithm: Some("AES256".to_owned()),
                sse_customer_key: Some(SseCustomerKey::new(encoded_key)),
                sse_customer_key_md5: Some(key_md5.clone()),
                ..get_object_input(&bucket, "ledger.csv", None)
            };
            let get = Box::pin(get_object_gateway(
                &usecase,
                get_envelope(read_headers, http::Extensions::new()),
                get_input,
            ))
            .await
            .expect("matching SSE-C key must authorize GET");
            assert_eq!(get.output.dto.server_side_encryption, None);
            assert_eq!(get.output.dto.sse_customer_algorithm.as_deref(), Some("AES256"));
            assert_eq!(get.output.dto.sse_customer_key_md5.as_deref(), Some(key_md5.as_str()));
            let body = get.output.body.expect("SSE-C GET must include the decrypted body");
            let plaintext = read_get_body(body).await;
            assert_eq!(plaintext, payload, "header classification must preserve the complete decrypted payload");

            let stored = store
                .get_object_info(&bucket, "ledger.csv", &ObjectOptions::default())
                .await
                .expect("the SSE-C object should be readable");
            assert!(
                stored
                    .user_defined
                    .keys()
                    .any(|key| key.eq_ignore_ascii_case("x-amz-server-side-encryption-customer-algorithm")),
                "the object must be stored as SSE-C: {:?}",
                stored.user_defined
            );
            assert!(
                !stored
                    .user_defined
                    .keys()
                    .any(|key| key.eq_ignore_ascii_case("x-amz-server-side-encryption-aws-kms-key-id")),
                "the bucket default must not attach a KMS key to an SSE-C object: {:?}",
                stored.user_defined
            );
            assert!(
                !stored.user_defined.values().any(|value| value == "aws:kms"),
                "the bucket default must not claim managed encryption on an SSE-C object: {:?}",
                stored.user_defined
            );
        }
    }

    /// The stored ETag form of a single-part customer-key object on an imported
    /// drive set; a response shows its last 32 characters.
    #[cfg(feature = "m-compatible")]
    const SEALED_ETAG: &str = "20000f00ae1b28a996b85ecef920fb8da6843e2838328dbfef3a9a266201f27ee3f8c64555ea36a2196275c2261d745d";

    #[cfg(feature = "m-compatible")]
    struct SealedEtagObject {
        store: Arc<ECStore>,
        bucket: String,
        encoded_key: String,
        key_md5: String,
        payload: Bytes,
    }

    /// Writes `ledger.csv` under a customer key and gives it [`SEALED_ETAG`]
    /// as its stored ETag, the way such an object arrives on an imported
    /// drive set.
    #[cfg(feature = "m-compatible")]
    async fn customer_key_object_with_sealed_etag(bucket_prefix: &str) -> SealedEtagObject {
        use md5::{Digest as _, Md5};

        let context = crate::storage::storage_api::bootstrap_instance_ctx();
        assert!(
            context.object_encryption_resolver().is_some(),
            "real SSE-C reads need the production encryption resolver"
        );
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket(bucket_prefix, 1 << 20).await;
        let object = "ledger.csv";

        let customer_key = [0x2a_u8; 32];
        let encoded_key = base64_simd::STANDARD.encode_to_string(customer_key);
        let key_md5 = {
            let mut hasher = Md5::new();
            hasher.update(customer_key);
            base64_simd::STANDARD.encode_to_string(hasher.finalize())
        };
        let payload = Bytes::from_static(b"customer-key protected payload");
        Box::pin(DefaultObjectUsecase::from_global().execute_put_object(
            method_only_put_envelope(),
            PutObjectWriteInput {
                sse_customer_algorithm: Some("AES256".to_string()),
                sse_customer_key: Some(encoded_key.clone()),
                sse_customer_key_md5: Some(key_md5.clone()),
                ..put_bytes(bucket.clone(), object, payload.clone())
            },
        ))
        .await
        .expect("SSE-C PUT");
        store
            .put_object_metadata(
                &bucket,
                object,
                &ObjectOptions {
                    eval_metadata: Some(HashMap::from([("etag".to_owned(), SEALED_ETAG.to_owned())])),
                    ..Default::default()
                },
            )
            .await
            .expect("store the sealed ETag form");
        let stored = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("stored object");
        assert_eq!(stored.etag.as_deref(), Some(SEALED_ETAG), "the fixture must reach the read path sealed");

        SealedEtagObject {
            store,
            bucket,
            encoded_key,
            key_md5,
            payload,
        }
    }

    /// A client can only send back the ETag a read answered with. Where the
    /// stored ETag is sealed that is not the stored one, and a conditional GET
    /// or HEAD has to compare the one the client holds: the ETag from HEAD
    /// must satisfy `If-Match` and turn `If-None-Match` into a 304.
    #[cfg(feature = "m-compatible")]
    #[tokio::test]
    #[serial_test::serial]
    async fn etag_answered_by_head_round_trips_through_conditional_reads_of_a_sealed_etag() {
        const SEALED: &str = SEALED_ETAG;
        let SealedEtagObject {
            bucket,
            encoded_key,
            key_md5,
            payload,
            ..
        } = customer_key_object_with_sealed_etag("sealed-etag-round-trip").await;
        let object = "ledger.csv";
        let usecase = DefaultObjectUsecase::from_global();

        let read_headers = |condition: Option<(http::HeaderName, &str)>| {
            let mut headers = HeaderMap::new();
            headers.insert("x-amz-server-side-encryption-customer-algorithm", HeaderValue::from_static("AES256"));
            headers.insert(
                "x-amz-server-side-encryption-customer-key",
                HeaderValue::from_str(&encoded_key).expect("encoded customer key is a valid header"),
            );
            headers.insert(
                "x-amz-server-side-encryption-customer-key-md5",
                HeaderValue::from_str(&key_md5).expect("customer key MD5 is a valid header"),
            );
            if let Some((name, value)) = condition {
                let value = if name == http::header::IF_MATCH || name == http::header::IF_NONE_MATCH {
                    format!("\"{value}\"")
                } else {
                    value.to_owned()
                };
                headers.insert(name, HeaderValue::from_str(&value).expect("condition header"));
            }
            headers
        };
        let head = |condition: Option<(http::HeaderName, &'static str)>| {
            let input = rustfs_gateway_types::dto::HeadObjectInput {
                sse_customer_algorithm: Some("AES256".to_owned()),
                sse_customer_key: Some(SseCustomerKey::new(encoded_key.clone())),
                sse_customer_key_md5: Some(key_md5.clone()),
                ..head_object_input(&bucket, object, None)
            };
            let envelope = head_envelope(read_headers(condition), http::Extensions::new());
            let usecase = &usecase;
            async move { Box::pin(crate::app::test_seams::head_object_gateway(usecase, envelope, input)).await }
        };
        let get = |condition: Option<(http::HeaderName, &'static str)>| {
            let input = rustfs_gateway_types::dto::GetObjectInput {
                sse_customer_algorithm: Some("AES256".to_owned()),
                sse_customer_key: Some(SseCustomerKey::new(encoded_key.clone())),
                sse_customer_key_md5: Some(key_md5.clone()),
                ..get_object_input(&bucket, object, None)
            };
            let envelope = get_envelope(read_headers(condition), http::Extensions::new());
            let usecase = &usecase;
            async move { Box::pin(get_object_gateway(usecase, envelope, input)).await }
        };

        let answered: &'static str = Box::leak(
            head(None)
                .await
                .expect("unconditional HEAD")
                .output
                .etag
                .expect("HEAD answers with an ETag")
                .opaque
                .into_boxed_str(),
        );
        assert_eq!(
            answered,
            &SEALED[SEALED.len() - 32..],
            "HEAD answers with the presented ETag, not the stored form"
        );

        // If-Match with the ETag HEAD answered with: both reads go through.
        head(Some((http::header::IF_MATCH, answered)))
            .await
            .expect("HEAD If-Match with the ETag HEAD answered with");
        let matched = get(Some((http::header::IF_MATCH, answered)))
            .await
            .expect("GET If-Match with the ETag HEAD answered with");
        assert_eq!(matched.output.etag.as_ref().map(|etag| etag.opaque.as_str()), Some(answered));
        assert_eq!(read_get_body(matched.output.body.expect("GET body")).await, payload);

        // If-None-Match with it: both reads are a 304 that carries the same ETag.
        let quoted = format!("\"{answered}\"");
        for not_modified in [
            head(Some((http::header::IF_NONE_MATCH, answered))).await.err(),
            get(Some((http::header::IF_NONE_MATCH, answered))).await.err(),
        ] {
            let not_modified = not_modified.expect("If-None-Match with the ETag HEAD answered with is a 304");
            assert_eq!(not_modified.code(), &OwnedS3ErrorCode::NotModified);
            assert_eq!(not_modified.headers().expect("304 validators")["etag"], quoted.as_str());
        }

        // A date condition names no ETag, and its 304 still carries the ETag
        // HEAD answers with, not the stored form.
        let last_modified = head(None)
            .await
            .expect("unconditional HEAD")
            .output
            .dto
            .last_modified
            .expect("HEAD answers with Last-Modified");
        let http_date: &'static str = Box::leak(
            time::OffsetDateTime::from_unix_timestamp(last_modified.secs())
                .expect("Last-Modified is a valid time")
                .format(&super::super::RFC1123)
                .expect("HTTP date")
                .into_boxed_str(),
        );
        for not_modified in [
            head(Some((http::header::IF_MODIFIED_SINCE, http_date))).await.err(),
            get(Some((http::header::IF_MODIFIED_SINCE, http_date))).await.err(),
        ] {
            let not_modified = not_modified.expect("If-Modified-Since with the Last-Modified HEAD answered with is a 304");
            assert_eq!(not_modified.code(), &OwnedS3ErrorCode::NotModified);
            assert_eq!(not_modified.headers().expect("304 validators")["etag"], quoted.as_str());
        }

        // The stored form was never shown to a client and matches nothing.
        for precondition_failed in [
            head(Some((http::header::IF_MATCH, SEALED))).await.err(),
            get(Some((http::header::IF_MATCH, SEALED))).await.err(),
        ] {
            assert_eq!(
                precondition_failed.expect("If-Match with the stored form fails").code(),
                &OwnedS3ErrorCode::PreconditionFailed
            );
        }
        let unmatched = get(Some((http::header::IF_NONE_MATCH, SEALED)))
            .await
            .expect("If-None-Match with the stored form reads the object");
        assert_eq!(read_get_body(unmatched.output.body.expect("GET body")).await, payload);
    }

    /// The same holds for the source conditions of a copy: the ETag HEAD
    /// answered with for the source satisfies `x-amz-copy-source-if-match` on
    /// CopyObject and UploadPartCopy, and the stored form matches nothing.
    #[cfg(feature = "m-compatible")]
    #[tokio::test]
    #[serial_test::serial]
    async fn etag_answered_by_head_satisfies_copy_source_conditions_on_a_sealed_etag() {
        use super::super::{CopyObjectWriteInput, CopySourceCondition};
        use crate::app::multipart_usecase::{DefaultMultipartUsecase, UploadPartCopyWriteInput, UploadPartTarget};
        use crate::storage::storage_api::contract::multipart::MultipartOperations as _;
        use rustfs_gateway_types::CopySourceValue;

        let SealedEtagObject {
            store,
            bucket,
            encoded_key,
            key_md5,
            payload,
        } = customer_key_object_with_sealed_etag("sealed-etag-copy-source").await;
        let answered = &SEALED_ETAG[SEALED_ETAG.len() - 32..];
        let source = || CopySourceValue::Bucket {
            bucket: bucket.clone(),
            key: "ledger.csv".to_owned(),
            version_id: None,
        };
        let strong = |etag: &str| Some(CopySourceCondition::Strong(etag.to_owned()));

        let usecase = DefaultObjectUsecase::from_global();
        let copy =
            |destination: &'static str, if_match: Option<CopySourceCondition>, if_none_match: Option<CopySourceCondition>| {
                let input = CopyObjectWriteInput {
                    bucket: bucket.clone(),
                    key: destination.to_owned(),
                    copy_source: Some(source()),
                    copy_source_sse_customer_algorithm: Some("AES256".to_owned()),
                    copy_source_sse_customer_key: Some(encoded_key.clone()),
                    copy_source_sse_customer_key_md5: Some(key_md5.clone()),
                    copy_source_if_match: if_match,
                    copy_source_if_none_match: if_none_match,
                    ..Default::default()
                };
                usecase.execute_copy_object_owned(method_only_put_envelope(), input)
            };
        copy("copied.csv", strong(answered), None)
            .await
            .expect("CopyObject with the ETag HEAD answered with for the source");
        let mut copied = store
            .get_object_reader(&bucket, "copied.csv", None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("copied object");
        let mut plaintext = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut copied.stream, &mut plaintext)
            .await
            .expect("copied body");
        assert_eq!(plaintext, payload, "the copy reads the source plaintext");
        for (refused, why) in [
            (copy("refused.csv", strong(SEALED_ETAG), None).await, "if-match with the stored form"),
            (copy("refused.csv", None, strong(answered)).await, "if-none-match with the answered ETag"),
        ] {
            let error = refused.err().unwrap_or_else(|| panic!("CopyObject must refuse {why}"));
            assert_eq!(error.code(), &OwnedS3ErrorCode::PreconditionFailed, "{why}");
        }

        let multipart = DefaultMultipartUsecase::from_global();
        let upload = store
            .new_multipart_upload(&bucket, "assembled.csv", &ObjectOptions::default())
            .await
            .expect("multipart upload");
        let copy_part = |if_match: Option<CopySourceCondition>, if_none_match: Option<CopySourceCondition>| {
            let input = UploadPartCopyWriteInput {
                target: UploadPartTarget::Legacy {
                    bucket: bucket.clone(),
                    key: "assembled.csv".to_owned(),
                    upload_id: upload.upload_id.clone(),
                },
                part_number: 1,
                copy_source: source(),
                copy_source_range: None,
                copy_source_if_match: if_match,
                copy_source_if_none_match: if_none_match,
                copy_source_dates: Default::default(),
                sse_customer_algorithm: None,
                sse_customer_key: None,
                sse_customer_key_md5: None,
                copy_source_sse_customer_algorithm: Some("AES256".to_owned()),
                copy_source_sse_customer_key: Some(encoded_key.clone()),
                copy_source_sse_customer_key_md5: Some(key_md5.clone()),
            };
            let multipart = &multipart;
            async move { Box::pin(multipart.execute_upload_part_copy_owned(method_only_put_envelope(), input)).await }
        };
        copy_part(strong(answered), None)
            .await
            .expect("UploadPartCopy with the ETag HEAD answered with for the source");
        for (refused, why) in [
            (copy_part(strong(SEALED_ETAG), None).await, "if-match with the stored form"),
            (copy_part(None, strong(answered)).await, "if-none-match with the answered ETag"),
        ] {
            let error = refused.err().unwrap_or_else(|| panic!("UploadPartCopy must refuse {why}"));
            assert_eq!(error.code(), &OwnedS3ErrorCode::PreconditionFailed, "{why}");
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn quota_rejects_ciphertext_replication_before_polling_the_body() {
        use std::sync::atomic::{AtomicBool, Ordering};

        let (_store, bucket) =
            crate::app::gating_test_env::durable_quota_test_bucket("ciphertext-replication-early-reject", 4096).await;
        let body_polled = Arc::new(AtomicBool::new(false));
        let body_polled_in_stream = Arc::clone(&body_polled);
        let body = super::super::native_body::from_io_stream(futures::stream::once(async move {
            body_polled_in_stream.store(true, Ordering::Release);
            Ok::<Bytes, std::io::Error>(Bytes::from_static(b"ciphertext"))
        }));
        let input = PutObjectWriteInput {
            bucket,
            key: "object".to_owned(),
            body: Some(body),
            content_length: Some(10),
            ..Default::default()
        };
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        headers.insert(rustfs_utils::http::REPLICATION_SSEC_ALGORITHM_HEADER, HeaderValue::from_static("AES256"));
        let mut extensions = http::Extensions::new();
        extensions.insert(crate::storage::req_info::ReqInfo {
            replication_request_authorized: true,
            ..Default::default()
        });

        let envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, extensions);
        let err = Box::pin(DefaultObjectUsecase::from_global().execute_put_object(envelope, input))
            .await
            .expect_err("quota-enabled ciphertext replication should fail at ingress");
        assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidRequest);
        assert!(!body_polled.load(Ordering::Acquire), "rejected ciphertext body must not be consumed");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn legacy_quota_rejects_full_put_before_polling_the_body() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use std::sync::atomic::{AtomicBool, Ordering};

        const GI_B: u64 = 1024 * 1024 * 1024;
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        let bucket = format!("legacy-quota-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create legacy quota test bucket");
        crate::app::storage_api::test::data_usage::seed_bucket_usage_memory_for_test(&bucket, 4 * GI_B).await;
        let metadata_sys = DefaultObjectUsecase::from_global()
            .bucket_metadata_sys()
            .expect("test app context should expose bucket metadata");
        QuotaChecker::new(metadata_sys)
            .set_quota_config(
                &bucket,
                BucketQuota {
                    quota: Some(5 * GI_B),
                    ..Default::default()
                },
            )
            .await
            .expect("configure legacy quota");

        let body_polled = Arc::new(AtomicBool::new(false));
        let body_polled_in_stream = Arc::clone(&body_polled);
        let body = super::super::native_body::from_io_stream(futures::stream::once(async move {
            body_polled_in_stream.store(true, Ordering::Release);
            Ok::<Bytes, std::io::Error>(Bytes::new())
        }));
        let input = PutObjectWriteInput {
            bucket,
            key: "object".to_string(),
            body: Some(body),
            content_length: Some(i64::try_from(2 * GI_B).expect("test size should fit i64")),
            ..Default::default()
        };

        let err = put_method_only(&DefaultObjectUsecase::from_global(), input)
            .await
            .expect_err("4 GiB used plus a 2 GiB PUT must exceed a 5 GiB legacy quota");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert!(!body_polled.load(Ordering::Acquire), "legacy quota rejection must not consume the body");
    }

    /// Regression (rustfs/backlog#2904, decision D3 in rustfs/backlog#2872): a
    /// bucket admitted by the durable reservation ledger must accept a write
    /// even when no scanner usage baseline exists anywhere, and the ledger
    /// alone still refuses an over-limit write. Before the fix the checker's
    /// `UsageUnavailable` was mapped to a retryable 503 for every PUT.
    #[tokio::test]
    #[serial_test::serial]
    async fn durable_quota_put_succeeds_without_any_usage_baseline() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        const LIMIT: u64 = 1 << 20;
        let store = crate::app::gating_test_env::shared_gating_ecstore().await;
        crate::app::runtime_sources::install_test_app_context(Arc::clone(&store)).await;
        let bucket = format!("durable-no-usage-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create durable quota test bucket");
        // Deliberately no usage seed: neither the memory cache nor a persisted
        // snapshot knows this bucket, so the scanner-side lookup fails.
        let metadata_sys = DefaultObjectUsecase::from_global()
            .bucket_metadata_sys()
            .expect("test app context should expose bucket metadata");
        QuotaChecker::new(metadata_sys)
            .set_quota_config(&bucket, BucketQuota::new(Some(LIMIT)))
            .await
            .expect("configure durable quota");
        crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test(Arc::clone(&store), &bucket)
            .await
            .expect("bootstrap authoritative quota usage");

        let payload = Bytes::from(vec![0x42; 1024]);
        let input = put_bytes(bucket.clone(), "fits", payload.clone());
        Box::pin(DefaultObjectUsecase::from_global().execute_put_object(method_only_put_envelope(), input))
            .await
            .expect("a ledger-admitted bucket must accept a write without scanner usage");

        let too_large = Bytes::from(vec![0x42; (LIMIT + 1) as usize]);
        let input = put_bytes(bucket, "too-large", too_large.clone());
        let err = Box::pin(DefaultObjectUsecase::from_global().execute_put_object(method_only_put_envelope(), input))
            .await
            .expect_err("the ledger must still reject a write above the quota limit");
        assert_eq!(err.code(), &OwnedS3ErrorCode::InvalidRequest);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn concurrent_puts_share_durable_bucket_quota_reservations() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("concurrent-put-quota", 6000).await;

        let first_opts = ObjectOptions::default();
        let second_opts = ObjectOptions::default();
        let first_store = Arc::clone(&store);
        let first_bucket = bucket.clone();
        let first = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x73; 4096]);
            first_store.put_object(&first_bucket, "first", &mut reader, &first_opts).await
        });
        let second = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x74; 4096]);
            store.put_object(&bucket, "second", &mut reader, &second_opts).await
        });
        let (first, second) = tokio::join!(first, second);
        let first = first.expect("first PUT task should not panic");
        let second = second.expect("second PUT task should not panic");

        assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
        let denied = first.err().or_else(|| second.err()).expect("one PUT must be denied");
        assert!(matches!(
            denied,
            StorageError::QuotaExceeded {
                current: 4096,
                limit: 6000
            }
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn concurrent_within_limit_puts_keep_independent_mutation_fences() {
        use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("concurrent-fence-quota", 8192).await;
        let first_barrier = PutObjectCommitBarrier::install(&bucket, "first", PutObjectCommitPause::BeforeQuotaRename);
        let second_barrier = PutObjectCommitBarrier::install(&bucket, "second", PutObjectCommitPause::BeforeQuotaRename);

        let first_store = Arc::clone(&store);
        let first_bucket = bucket.clone();
        let first = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x75; 4096]);
            first_store
                .put_object(&first_bucket, "first", &mut reader, &ObjectOptions::default())
                .await
        });
        let second_store = Arc::clone(&store);
        let second_bucket = bucket.clone();
        let second = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x76; 4096]);
            second_store
                .put_object(&second_bucket, "second", &mut reader, &ObjectOptions::default())
                .await
        });

        first_barrier.wait_until_paused().await;
        second_barrier.wait_until_paused().await;
        first_barrier.release();
        second_barrier.release();

        first
            .await
            .expect("first PUT task should not panic")
            .expect("first within-limit PUT should commit");
        second
            .await
            .expect("second PUT task should not panic")
            .expect("second within-limit PUT should commit");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn put_commits_after_quota_fleet_proof_loss_before_rename() {
        use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("rotated-proof-put-quota", 4096).await;
        let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
        let put_store = Arc::clone(&store);
        let put_bucket = bucket.clone();
        let put = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x77; 4096]);
            put_store
                .put_object(&put_bucket, "object", &mut reader, &ObjectOptions::default())
                .await
        });
        barrier.wait_until_paused().await;
        let _without_proof = crate::storage::storage_api::ecstore_notification::without_cross_pool_fence_fleet_proof_for_test();
        assert!(crate::storage::storage_api::ecstore_notification::acquire_cross_pool_fence_fleet_proof().is_none());
        barrier.release();

        put.await
            .expect("PUT task should not panic")
            .expect("fleet proof loss must not invalidate a live quota reservation and its disk fences");
        let stored = store
            .get_object_info(&bucket, "object", &ObjectOptions::default())
            .await
            .expect("the committed object must remain readable after fleet proof loss");
        assert_eq!(stored.size, 4096);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn data_movement_put_has_zero_quota_growth() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("data-movement-put-quota", 0).await;
        let mut reader = PutObjReader::from_vec(vec![0x79; 4096]);
        let stored = store
            .put_object(
                &bucket,
                "object",
                &mut reader,
                &ObjectOptions {
                    data_movement: true,
                    ..Default::default()
                },
            )
            .await
            .expect("moving an already-accounted object between pools must have zero quota growth");
        assert_eq!(stored.size, 4096);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelled_put_releases_durable_quota_reservation() {
        use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("cancelled-put-quota", 4096).await;

        let barrier = PutObjectCommitBarrier::install(&bucket, "cancelled", PutObjectCommitPause::AfterQuotaReservation);
        let cancelled_store = Arc::clone(&store);
        let cancelled_bucket = bucket.clone();
        let cancelled = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x51; 4096]);
            cancelled_store
                .put_object(&cancelled_bucket, "cancelled", &mut reader, &ObjectOptions::default())
                .await
        });
        barrier.wait_until_paused().await;
        cancelled.abort();
        let cancelled_result = cancelled.await;
        assert!(cancelled_result.is_err(), "the paused request must be cancelled");
        drop(barrier);

        let mut replacement = PutObjReader::from_vec(vec![0x52; 4096]);
        store
            .put_object(&bucket, "replacement", &mut replacement, &ObjectOptions::default())
            .await
            .expect("cancelling before commit must release the complete reservation");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelled_put_before_rename_releases_marked_quota_reservation() {
        use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("cancelled-spawned-put-quota", 4096).await;
        let commit_barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
        let first_store = Arc::clone(&store);
        let first_bucket = bucket.clone();
        let first = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x53; 4096]);
            first_store
                .put_object(&first_bucket, "object", &mut reader, &ObjectOptions::default())
                .await
        });
        commit_barrier.wait_until_paused().await;
        let mut denied = PutObjReader::from_vec(vec![0x54; 4096]);
        let error = store
            .put_object(&bucket, "replacement", &mut denied, &ObjectOptions::default())
            .await
            .expect_err("the live commit marker must still reserve the entire quota");
        assert!(matches!(error, StorageError::QuotaExceeded { .. }));
        first.abort();
        assert!(first.await.is_err(), "the outer request task must be cancelled");
        drop(commit_barrier);

        store
            .get_object_info(&bucket, "object", &ObjectOptions::default())
            .await
            .expect_err("cancelling before rename must not commit the object");
        // The owned pre-rename cancellation path proves no publication occurred,
        // releases the mutation fences, and aborts the reservation before unlock.
        let mut replacement = PutObjReader::from_vec(vec![0x54; 4096]);
        store
            .put_object(&bucket, "replacement", &mut replacement, &ObjectOptions::default())
            .await
            .expect("safe pre-rename rollback must release the marked reservation without a scan");
        let mut excess = PutObjReader::from_vec(vec![0x55]);
        let error = store
            .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
            .await
            .expect_err("the replacement must consume the reclaimed quota exactly once");
        assert!(matches!(
            error,
            StorageError::QuotaExceeded {
                current: 4096,
                limit: 4096
            }
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn committed_put_survives_quota_ledger_settlement_failure() {
        use crate::app::storage_api::test::set_disk::{
            PutObjectCommitBarrier, PutObjectCommitPause, fail_next_quota_ledger_save_for_test,
        };

        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("settlement-failure-quota", 4096).await;
        let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::BeforeQuotaRename);
        let put_store = Arc::clone(&store);
        let put_bucket = bucket.clone();
        let put = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x59; 4096]);
            put_store
                .put_object(&put_bucket, "object", &mut reader, &ObjectOptions::default())
                .await
        });
        barrier.wait_until_paused().await;
        fail_next_quota_ledger_save_for_test();
        barrier.release();
        put.await
            .expect("PUT task should not panic")
            .expect("a post-commit ledger failure must not change the successful write result");
        let stored = store
            .get_object_info(&bucket, "object", &ObjectOptions::default())
            .await
            .expect("the committed object must remain visible");
        assert_eq!(stored.size, 4096);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn suspended_null_version_overwrite_uses_exact_quota_delta() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("suspended-version-quota", 6200).await;
        let mut versioned_reader = PutObjReader::from_vec(vec![0x61; 4096]);
        store
            .put_object(
                &bucket,
                "object",
                &mut versioned_reader,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("write UUID version");

        for (size, byte) in [(1024, 0x62), (2048, 0x63)] {
            let mut reader = PutObjReader::from_vec(vec![byte; size]);
            store
                .put_object(
                    &bucket,
                    "object",
                    &mut reader,
                    &ObjectOptions {
                        version_suspended: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("suspended write should replace only the exact null version");
        }

        let mut excess = PutObjReader::from_vec(vec![0x64; 57]);
        let err = store
            .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
            .await
            .expect_err("UUID plus replacement null version must consume 6144 bytes");
        assert!(matches!(
            err,
            StorageError::QuotaExceeded {
                current: 6144,
                limit: 6200
            }
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn durable_quota_reservation_observes_lowered_config_revision() {
        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("lowered-quota-revision", 8192).await;
        let mut initial = PutObjReader::from_vec(vec![0x71; 4096]);
        store
            .put_object(&bucket, "initial", &mut initial, &ObjectOptions::default())
            .await
            .expect("write under original quota");

        let metadata_sys = DefaultObjectUsecase::from_global()
            .bucket_metadata_sys()
            .expect("test app context should expose bucket metadata");
        QuotaChecker::new(metadata_sys)
            .set_quota_config(&bucket, BucketQuota::new(Some(4096)))
            .await
            .expect("lower bucket quota");
        crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test(Arc::clone(&store), &bucket)
            .await
            .expect("bootstrap authoritative quota usage");
        let mut excess = PutObjReader::from_vec(vec![0x72]);
        let err = store
            .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
            .await
            .expect_err("reservation must not use the stale larger quota revision");
        assert!(matches!(
            err,
            StorageError::QuotaExceeded {
                current: 4096,
                limit: 4096
            }
        ));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn quota_enable_waits_for_unlimited_commit() {
        use crate::app::storage_api::test::metadata_sys::ConfigWriteLockProbe;
        use crate::app::storage_api::test::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};

        let (store, bucket) = crate::app::gating_test_env::durable_quota_test_bucket("quota-config-fence", 8192).await;
        let metadata_sys = DefaultObjectUsecase::from_global()
            .bucket_metadata_sys()
            .expect("test app context should expose bucket metadata");
        QuotaChecker::new(Arc::clone(&metadata_sys))
            .set_quota_config(&bucket, BucketQuota::new(None))
            .await
            .expect("clear quota before the fenced write");
        let barrier = PutObjectCommitBarrier::install(&bucket, "object", PutObjectCommitPause::AfterQuotaReservation);
        let put_store = Arc::clone(&store);
        let put_bucket = bucket.clone();
        let put = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x73; 4096]);
            put_store
                .put_object(&put_bucket, "object", &mut reader, &ObjectOptions::default())
                .await
        });
        barrier.wait_until_paused().await;

        let update_probe = ConfigWriteLockProbe::install(&bucket);
        let update_bucket = bucket.clone();
        let update = tokio::spawn(async move {
            QuotaChecker::new(metadata_sys)
                .set_quota_config(&update_bucket, BucketQuota::new(Some(0)))
                .await
        });
        update_probe.wait_until_attempted().await;
        assert!(
            !update.is_finished(),
            "quota mutation must wait for the reservation's metadata transaction guard"
        );

        barrier.release();
        put.await
            .expect("PUT task should not panic")
            .expect("the write linearized before the quota update must commit");
        update
            .await
            .expect("quota update task should not panic")
            .expect("quota update should proceed after commit");
        crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test(Arc::clone(&store), &bucket)
            .await
            .expect("bootstrap authoritative quota usage");

        let mut excess = PutObjReader::from_vec(vec![0x74]);
        let err = store
            .put_object(&bucket, "excess", &mut excess, &ObjectOptions::default())
            .await
            .expect_err("writes after the zero-byte quota update must be denied");
        assert!(matches!(err, StorageError::QuotaExceeded { current: 4096, limit: 0 }));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_put_object_refuses_a_bucket_whose_encryption_config_is_unreadable() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("put-sse-unreadable-{}", Uuid::new_v4());
        let object = "object.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("unreadable-encryption PUT bucket must be created");
        install_unreadable_bucket_sse_config(&bucket).await;

        let payload = Bytes::from_static(b"an operator mandated encryption for this bucket");
        let input = put_bytes(bucket.clone(), object, payload.clone());
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

        let err = Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
            .await
            .expect_err("an unreadable bucket encryption configuration must refuse the write");

        assert_eq!(err.code(), &OwnedS3ErrorCode::ServiceUnavailable);
        let lookup_err = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect_err("a refused PUT must not leave an object behind");
        assert!(is_err_object_not_found(&lookup_err), "{lookup_err}");
    }

    #[cfg(feature = "diagnostic-read-version-caller")]
    #[test]
    #[serial_test::serial]
    fn diagnostic_s3_put_preserves_api_through_app_owner_and_tier_lookup() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};
        use rustfs_io_metrics::s3_http_metrics::{S3HttpRequestGuard, current_s3_http_operation_name};

        const TEST: &str = "app::object::put::tests::diagnostic_s3_put_preserves_api_through_app_owner_and_tier_lookup";
        const CHILD: &str = "RUSTFS_TEST_PUT_DIAGNOSTIC_TIER_LOOKUP_CHILD";
        // Local disks normally reuse the rename result. Select the separate source lookup
        // before ecstore caches the setting, without changing other tests' write paths.
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().expect("test executable"))
                .args(["--exact", TEST, "--test-threads=1", "--color=never"])
                .env(CHILD, "1")
                .env("RUSTFS_PUT_TIER_FREE_VERSION_SOURCE_REUSE_RENAME_DATA", "false")
                .env("RUSTFS_PUT_TIER_FREE_VERSION_SOURCE_LOOKUP_COUNTERFACTUAL_SKIP", "false")
                .output()
                .expect("run isolated tier lookup");
            let stdout = String::from_utf8_lossy(&output.stdout);
            assert!(
                output.status.success() && stdout.lines().any(|line| line.starts_with("test result: ok. 1 passed;")),
                "isolated tier lookup failed:\n{stdout}\n{}",
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let (store, context) = runtime.block_on(Box::pin(real_store_test_context()));
        let bucket = format!("put-context-{}", Uuid::new_v4());
        runtime
            .block_on(Box::pin(store.make_bucket(&bucket, &MakeBucketOptions::default())))
            .expect("test bucket");
        let payload = Bytes::from_static(b"diagnostic PUT context");
        let slot = crate::app::runtime_sources::ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let recorder = DebuggingRecorder::new();
        let snapshotter = recorder.snapshotter();
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        let mut request = S3HttpRequestGuard::new("PUT");
        metrics::with_local_recorder(&recorder, || {
            request.in_scope(|| {
                runtime.block_on(async {
                    let gateway = crate::server::TestGateway::over(&context, slot);
                    let response =
                        Box::pin(gateway.signed(Method::PUT, &format!("/{bucket}/object.bin"), vec![], payload.clone()))
                            .await
                            .expect("signed PUT request");
                    assert_eq!(response.status(), http::StatusCode::OK, "S3 PUT must commit");
                    assert_eq!(current_s3_http_operation_name(), Some("s3:PutObject"));
                    assert_eq!(crate::app::storage_api::diagnostic::current_read_version_entry_source(), None);
                })
            });
        });
        let context_rows = snapshotter
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, _, _, _)| key.key().name() == "rustfs_storage_diagnostic_context_transitions_total")
            .map(|(key, _, _, value)| {
                (
                    key.key()
                        .labels()
                        .map(|l| (l.key().to_string(), l.value().to_string()))
                        .collect::<HashMap<_, _>>(),
                    value,
                )
            })
            .collect::<Vec<_>>();
        for boundary in ["app_put_owner", "put_commit_owner", "tier_free_version_source_lookup"] {
            assert!(
                context_rows.iter().any(|(labels, value)| {
                    labels.get("entry_source").map(String::as_str) == Some("app_put_owner")
                        && labels.get("boundary").map(String::as_str) == Some(boundary)
                        && labels.get("parent_api_operation").map(String::as_str) == Some("s3:PutObject")
                        && labels.get("child_api_operation").map(String::as_str) == Some("s3:PutObject")
                        && labels.get("api_context").map(String::as_str) == Some("preserved")
                        && matches!(value, DebugValue::Counter(count) if *count > 0)
                }),
                "actual S3 PUT boundary must preserve the parent API: {boundary}; {context_rows:?}"
            );
        }
        let info = runtime
            .block_on(Box::pin(store.get_object_info(&bucket, "object.bin", &ObjectOptions::default())))
            .expect("committed object");
        assert_eq!(info.size, i64::try_from(payload.len()).expect("payload length"));
        assert_eq!(current_s3_http_operation_name(), None);
        assert_eq!(crate::app::storage_api::diagnostic::current_read_version_entry_source(), None);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_put_object_still_writes_plaintext_without_bucket_encryption() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("put-sse-absent-{}", Uuid::new_v4());
        let object = "object.bin";
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("plaintext PUT bucket must be created");

        let payload = Bytes::from_static(b"no default encryption is configured for this bucket");
        let input = put_bytes(bucket.clone(), object, payload.clone());
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

        Box::pin(usecase.execute_put_object(method_only_put_envelope(), input))
            .await
            .expect("a bucket without default encryption must still accept a plaintext write");

        let stored = store
            .get_object_info(&bucket, object, &ObjectOptions::default())
            .await
            .expect("the plaintext object must be readable");
        assert_eq!(stored.size, i64::try_from(payload.len()).expect("test payload length must fit i64"));
        assert!(
            !stored
                .user_defined
                .keys()
                .any(|key| key.eq_ignore_ascii_case(AMZ_SERVER_SIDE_ENCRYPTION)
                    || key.starts_with("x-rustfs-encryption-")
                    || key.starts_with("x-minio-encryption-")),
            "the object must carry no encryption metadata: {:?}",
            stored.user_defined
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn execute_put_object_extract_refuses_a_bucket_whose_encryption_config_is_unreadable() {
        use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};

        let (store, context) = real_store_test_context().await;
        let bucket = format!("extract-sse-unreadable-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("unreadable-encryption extract bucket must be created");
        install_unreadable_bucket_sse_config(&bucket).await;

        let payload = Bytes::from_static(b"archive bytes that must never be unpacked in plaintext");
        let input = put_bytes(bucket.clone(), "archive.tar", payload.clone());
        let mut headers = HeaderMap::new();
        headers.insert(AMZ_SNOWBALL_EXTRACT, HeaderValue::from_static("true"));
        let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

        let err = Box::pin(usecase.execute_put_object(
            write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new()),
            input,
        ))
        .await
        .expect_err("an unreadable bucket encryption configuration must refuse the extract upload");

        assert_eq!(err.code(), &OwnedS3ErrorCode::ServiceUnavailable);
        let lookup_err = store
            .get_object_info(&bucket, "archive.tar", &ObjectOptions::default())
            .await
            .expect_err("a refused extract upload must not leave an object behind");
        assert!(is_err_object_not_found(&lookup_err), "{lookup_err}");
    }

    #[test]
    #[serial_test::serial]
    fn forged_replication_put_cannot_unlock_or_overwrite_locked_version() {
        crate::app::gating_test_env::run_large_stack_test("forged-replication-put-worm", || async {
            use crate::app::storage_api::object_usecase::StoragePutObjReader;
            use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use crate::app::storage_api::test::contract::object::ObjectIO as _;
            use rustfs_utils::http::metadata_compat::{
                SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, insert_str,
            };
            use rustfs_utils::http::{
                SUFFIX_SOURCE_ETAG, SUFFIX_SOURCE_MTIME, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP,
                SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
            };
            use tokio::io::AsyncReadExt as _;

            async fn set_policy(bucket: &str, statements: &str) {
                let policy_json = format!(r#"{{"Version":"2012-10-17","Statement":[{statements}]}}"#).replace("BUCKET", bucket);
                let mut metadata = (*crate::storage::get_bucket_metadata(bucket)
                    .await
                    .expect("load bucket metadata"))
                .clone();
                metadata.policy_config = Some(serde_json::from_str(&policy_json).expect("parse bucket policy"));
                metadata.policy_config_json = policy_json.into_bytes();
                crate::storage::storage_api::set_bucket_metadata(bucket.to_owned(), metadata)
                    .await
                    .expect("publish bucket policy");
            }

            async fn read_version_bytes(store: &Arc<ECStore>, bucket: &str, key: &str, version_id: &str) -> Vec<u8> {
                let opts = ObjectOptions {
                    versioned: true,
                    version_id: Some(version_id.to_owned()),
                    ..Default::default()
                };
                let mut reader = store
                    .get_object_reader(bucket, key, None, HeaderMap::new(), &opts)
                    .await
                    .expect("read locked object version");
                let mut bytes = Vec::new();
                reader.stream.read_to_end(&mut bytes).await.expect("read object bytes");
                bytes
            }

            fn replication_put_envelope(bucket: &str, key: &str, version_id: &str, headers: HeaderMap) -> RequestEnvelope {
                let mut envelope = write_envelope(Method::PUT, http::Uri::from_static("/"), headers, http::Extensions::new());
                envelope.install_req_info(crate::storage::req_info::ReqInfo {
                    bucket: Some(bucket.to_owned()),
                    object: Some(key.to_owned()),
                    version_id: Some(version_id.to_owned()),
                    replication_request_authorized: true,
                    ..Default::default()
                });
                envelope
            }

            const T_OLD: &str = "2026-01-01T00:00:00Z";
            const T_STALE: &str = "2025-01-01T00:00:00Z";
            const T_NEW: &str = "2099-01-01T00:00:00Z";
            const ALLOW_PUT_AND_REPLICATE: &str = r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:PutObject","s3:ReplicateObject"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
            const ALLOW_ALL: &str =
                r#"{"Effect":"Allow","Principal":{"AWS":"*"},"Action":["s3:*"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;
            const DENY_BYPASS: &str = r#"{"Effect":"Deny","Principal":{"AWS":"*"},"Action":["s3:BypassGovernanceRetention"],"Resource":["arn:aws:s3:::BUCKET/*"]}"#;

            let (store, context) = real_store_test_context().await;
            let bucket = format!("forged-repl-worm-{}", Uuid::new_v4().simple());
            store
                .make_bucket(
                    &bucket,
                    &MakeBucketOptions {
                        lock_enabled: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("create Object Lock bucket");
            let usecase = DefaultObjectUsecase::with_context(Some(Arc::clone(&context)));

            // Seed a COMPLIANCE + LegalHold ON version.
            let compliance_key = "compliance-evidence.bin";
            let compliance_payload = b"original compliance evidence";
            let mut compliance_meta = HashMap::new();
            compliance_meta.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_owned(), "COMPLIANCE".to_owned());
            compliance_meta.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), "2099-01-01T00:00:00Z".to_owned());
            compliance_meta.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_owned(), "ON".to_owned());
            insert_str(&mut compliance_meta, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, T_OLD.to_owned());
            insert_str(&mut compliance_meta, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, T_OLD.to_owned());
            let mut compliance_reader = StoragePutObjReader::from_vec(compliance_payload.to_vec());
            let seeded_compliance = store
                .put_object(
                    &bucket,
                    compliance_key,
                    &mut compliance_reader,
                    &ObjectOptions {
                        versioned: true,
                        user_defined: compliance_meta,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed COMPLIANCE + LegalHold version");
            let compliance_vid = seeded_compliance.version_id.expect("compliance version id").to_string();

            // Seed a GOVERNANCE-retained version.
            let governance_key = "governance-evidence.bin";
            let governance_payload = b"original governance evidence";
            let mut governance_meta = HashMap::new();
            governance_meta.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_owned(), "GOVERNANCE".to_owned());
            governance_meta.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_owned(), "2099-01-01T00:00:00Z".to_owned());
            insert_str(&mut governance_meta, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, T_OLD.to_owned());
            let mut governance_reader = StoragePutObjReader::from_vec(governance_payload.to_vec());
            let seeded_governance = store
                .put_object(
                    &bucket,
                    governance_key,
                    &mut governance_reader,
                    &ObjectOptions {
                        versioned: true,
                        user_defined: governance_meta,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed GOVERNANCE version");
            let governance_vid = seeded_governance.version_id.expect("governance version id").to_string();

            // 1. Caller with only PutObject + ReplicateObject cannot send source lock timestamp headers
            //    (via either x-rustfs-* or x-minio-* alias) without PutObjectRetention / PutObjectLegalHold.
            set_policy(&bucket, ALLOW_PUT_AND_REPLICATE).await;
            for (header_name, header_val) in [
                ("x-rustfs-source-replication-retention-timestamp", T_NEW),
                ("x-minio-source-replication-legalhold-timestamp", T_NEW),
            ] {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                headers.insert(HeaderName::from_static(header_name), HeaderValue::from_static(header_val));
                let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged"));
                input.version_id = Some(compliance_vid.clone());
                let err = Box::pin(
                    usecase
                        .execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
                )
                .await
                .expect_err("source lock timestamp headers must require PutObjectRetention/PutObjectLegalHold");
                assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied, "{header_name}");
            }

            // 2. Even with full s3:* permissions, forged future timestamps omitting lock headers or
            //    attempting to downgrade/shorten COMPLIANCE retention must be rejected.
            set_policy(&bucket, ALLOW_ALL).await;
            {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_NEW);
                let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged"));
                input.version_id = Some(compliance_vid.clone());
                let err = Box::pin(
                    usecase
                        .execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
                )
                .await
                .expect_err("forged future timestamps must not clear COMPLIANCE or LegalHold");
                assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied);
            }
            {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_NEW);
                let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged"));
                input.version_id = Some(compliance_vid.clone());
                input.object_lock_mode = Some("GOVERNANCE".to_owned());
                input.object_lock_retain_until_date = Some(
                    time::OffsetDateTime::parse("2099-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339)
                        .expect("valid RFC3339 date"),
                );
                input.object_lock_legal_hold_status = Some("ON".to_owned());
                let err = Box::pin(
                    usecase
                        .execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
                )
                .await
                .expect_err("replication PUT must not downgrade COMPLIANCE to GOVERNANCE");
                assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied);
            }

            // 3. Stale timestamps and legitimate COMPLIANCE extension + LegalHold OFF updates must
            //    never overwrite payload bytes, ETag, or mod_time on the locked version.
            {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_STALE);
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_STALE);
                insert_header(&mut headers, SUFFIX_SOURCE_MTIME, "2001-01-01T00:00:00Z");
                insert_header(&mut headers, SUFFIX_SOURCE_ETAG, "deadbeefdeadbeefdeadbeefdeadbeef");
                let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged stale body 28 bytes!!"));
                input.version_id = Some(compliance_vid.clone());
                let out = Box::pin(
                    usecase
                        .execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
                )
                .await
                .expect("stale replication PUT stays idempotent without mutating locked bytes");
                assert_eq!(out.e_tag.as_deref().map(|s| s.trim_matches('"')), seeded_compliance.etag.as_deref());
                assert_eq!(
                    read_version_bytes(&store, &bucket, compliance_key, &compliance_vid).await,
                    compliance_payload
                );
            }
            {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, T_NEW);
                insert_header(&mut headers, SUFFIX_SOURCE_MTIME, "2001-01-01T00:00:00Z");
                insert_header(&mut headers, SUFFIX_SOURCE_ETAG, "0123456789abcdef0123456789abcdef");
                let mut input = put_bytes(bucket.clone(), compliance_key, Bytes::from_static(b"forged same-len payload!!!!!"));
                input.version_id = Some(compliance_vid.clone());
                input.object_lock_mode = Some("COMPLIANCE".to_owned());
                input.object_lock_retain_until_date = Some(
                    time::OffsetDateTime::parse("2100-01-01T00:00:00Z", &time::format_description::well_known::Rfc3339)
                        .expect("valid RFC3339 date"),
                );
                input.object_lock_legal_hold_status = Some("OFF".to_owned());
                let out = Box::pin(
                    usecase
                        .execute_put_object(replication_put_envelope(&bucket, compliance_key, &compliance_vid, headers), input),
                )
                .await
                .expect("authorized COMPLIANCE extension + LegalHold release updates metadata only");
                assert_eq!(out.e_tag.as_deref().map(|s| s.trim_matches('"')), seeded_compliance.etag.as_deref());

                let info = store
                    .get_object_info(
                        &bucket,
                        compliance_key,
                        &ObjectOptions {
                            versioned: true,
                            version_id: Some(compliance_vid.clone()),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("load updated compliance object info");
                assert_eq!(info.etag, seeded_compliance.etag);
                assert_eq!(info.mod_time, seeded_compliance.mod_time);
                assert_eq!(info.size, seeded_compliance.size);
                assert_eq!(info.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), Some("COMPLIANCE"));
                assert_eq!(
                    info.user_defined
                        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
                        .map(String::as_str),
                    Some("2100-01-01T00:00:00Z")
                );
                assert_eq!(info.user_defined.get(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER).map(String::as_str), Some("OFF"));
                assert_eq!(
                    read_version_bytes(&store, &bucket, compliance_key, &compliance_vid).await,
                    compliance_payload,
                    "locked version payload bytes must remain byte-for-byte immutable"
                );
            }

            // 4. Clearing/weakening active GOVERNANCE via replication PUT requires s3:BypassGovernanceRetention.
            set_policy(&bucket, &format!("{ALLOW_ALL},{DENY_BYPASS}")).await;
            {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
                let mut input = put_bytes(bucket.clone(), governance_key, Bytes::from_static(b"forged"));
                input.version_id = Some(governance_vid.clone());
                let err = Box::pin(
                    usecase
                        .execute_put_object(replication_put_envelope(&bucket, governance_key, &governance_vid, headers), input),
                )
                .await
                .expect_err("clearing GOVERNANCE via replication PUT without BypassGovernanceRetention must be denied");
                assert_eq!(err.code(), &OwnedS3ErrorCode::AccessDenied);
            }
            set_policy(&bucket, ALLOW_ALL).await;
            {
                let mut headers = HeaderMap::new();
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
                insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, T_NEW);
                let mut input = put_bytes(bucket.clone(), governance_key, Bytes::from_static(b"forged"));
                input.version_id = Some(governance_vid.clone());
                Box::pin(
                    usecase
                        .execute_put_object(replication_put_envelope(&bucket, governance_key, &governance_vid, headers), input),
                )
                .await
                .expect("clearing GOVERNANCE via replication PUT with BypassGovernanceRetention updates metadata only");
                let info = store
                    .get_object_info(
                        &bucket,
                        governance_key,
                        &ObjectOptions {
                            versioned: true,
                            version_id: Some(governance_vid.clone()),
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("load updated governance object info");
                assert_eq!(info.etag, seeded_governance.etag);
                assert_eq!(info.mod_time, seeded_governance.mod_time);
                assert_eq!(info.user_defined.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str), None);
                assert_eq!(
                    read_version_bytes(&store, &bucket, governance_key, &governance_vid).await,
                    governance_payload,
                    "governance-locked version payload bytes must remain immutable on metadata-only LWW clear"
                );
            }
        });
    }
}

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
