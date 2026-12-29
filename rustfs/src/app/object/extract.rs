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

//! Snowball auto-extract (PutObject x-amz-meta-snowball-auto-extract) path.

use super::put_input::{PutObjectWriteInput, PutObjectWriteOutput};
use super::*;
use crate::app::RequestEnvelope;
use crate::app::storage_api::object_usecase::access::AuthorizationRequest;
use crate::app::storage_api::object_usecase::bucket::object_lock::types::LegalHoldStatus;
use crate::app::storage_api::object_usecase::bucket::replication::ReplicateDecision;
#[cfg(test)]
use crate::app::storage_api::object_usecase::concurrency::SNOWBALL_MEMBER_COMMIT_LIMIT;
use crate::app::storage_api::object_usecase::concurrency::SNOWBALL_STAGING_BYTES_LIMIT;
use futures::stream::FuturesUnordered;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::SUFFIX_SOURCE_VERSION_ID;
use rustfs_utils::http::headers::AMZ_ENCRYPTION_KMS;
use std::collections::HashSet;

// One logical member can be preceded by local PAX, GNU long-name, and GNU
// long-link records. Count all four physical headers without rejecting that
// compatible extension combination.
const EXTRACT_ARCHIVE_PHYSICAL_ENTRY_MULTIPLIER: u64 = 4;
// Sparse maps are metadata, so bound them independently of object byte quotas.
const EXTRACT_ARCHIVE_MAX_SPARSE_ENTRIES: u64 = 4_096;
const EXTRACT_ARCHIVE_MAX_SPARSE_CONTINUATION_BLOCKS: u64 = 256;
// Drain bounded remaining archive bytes on early non-transport errors so the
// gateway's verified request body can settle cleanly instead of turning an
// InvalidArgument rejection into IncompleteBody.
const EXTRACT_EARLY_ERROR_DRAIN_MAX_BYTES: u64 = 16 * 1024 * 1024;
const EXTRACT_EARLY_ERROR_DRAIN_TIMEOUT: Duration = Duration::from_secs(2);

fn quota_exceeded_extract_error(current_usage: u64, quota_limit: u64) -> S3Error {
    let mut error = S3Error::with_message(
        S3ErrorCode::InvalidRequest,
        format!("Bucket quota exceeded. Current usage: {current_usage} bytes, limit: {quota_limit} bytes"),
    );
    error.set_source(Box::new(StorageError::QuotaExceeded {
        current: current_usage,
        limit: quota_limit,
    }));
    error
}

fn ensure_extract_member_within_quota(
    result: &QuotaCheckResult,
    member_size: u64,
    cumulative_unpacked_size: u64,
) -> S3Result<()> {
    let Some(quota_limit) = result.quota_limit else {
        return Ok(());
    };
    // A single extracted member larger than the bucket's total quota limit can
    // never fit, even when overwriting an existing object. Reject it before
    // staging or writing any bytes to erasure disks under both durable and
    // legacy snapshot quotas.
    if member_size > quota_limit {
        return Err(quota_exceeded_extract_error(result.current_usage.unwrap_or(0), quota_limit));
    }
    if result.uses_durable_reservations {
        return Ok(());
    }
    let Some(current_usage) = result.current_usage else {
        return Ok(());
    };
    let expected_usage = current_usage
        .checked_add(cumulative_unpacked_size)
        .ok_or_else(|| s3_error!(InvalidArgument, "Archive total size overflowed quota accounting"))?;
    if expected_usage > quota_limit {
        return Err(quota_exceeded_extract_error(current_usage, quota_limit));
    }
    Ok(())
}

pin_project! {
    struct ExtractArchiveEtagReader<R> {
        #[pin]
        inner: R,
        md5: Md5,
        expected_length: u64,
        bytes_read: u64,
        pending_final_byte: Option<u8>,
        validating_eof: bool,
        finished: bool,
        state: Arc<Mutex<ExtractArchiveUploadState>>,
    }
}

pin_project! {
    struct ExtractArchiveDecoderReader<R> {
        #[pin]
        inner: R,
        _permit: OwnedSemaphorePermit,
    }
}

#[derive(Debug, Default)]
struct ExtractArchiveUploadState {
    etag: Option<String>,
    body_complete: bool,
}

fn resolve_extract_archive_format(key: &str, detected: CompressionFormat) -> CompressionFormat {
    // Zlib has no unambiguous magic. Preserve the legacy zlib/zz suffix
    // contract without letting other misleading suffixes override content
    // detection.
    if detected == CompressionFormat::Tar
        && Path::new(key)
            .extension()
            .and_then(|extension| extension.to_str())
            .is_some_and(|extension| CompressionFormat::from_extension(extension) == CompressionFormat::Zlib)
    {
        CompressionFormat::Zlib
    } else {
        detected
    }
}

impl<R> ExtractArchiveEtagReader<R> {
    fn new(inner: R, expected_length: u64, state: Arc<Mutex<ExtractArchiveUploadState>>) -> Self {
        Self {
            inner,
            md5: Md5::new(),
            expected_length,
            bytes_read: 0,
            pending_final_byte: None,
            validating_eof: expected_length == 0,
            finished: false,
            state,
        }
    }
}

impl<R> ExtractArchiveDecoderReader<R> {
    fn new(inner: R, permit: OwnedSemaphorePermit) -> Self {
        Self { inner, _permit: permit }
    }
}

impl<R> AsyncRead for ExtractArchiveDecoderReader<R>
where
    R: AsyncRead,
{
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        self.project().inner.poll_read(cx, buf)
    }
}

fn extract_archive_incomplete_body(remaining: u64) -> std::io::Error {
    let Ok(remaining) = i64::try_from(remaining) else {
        return std::io::Error::new(std::io::ErrorKind::InvalidData, "archive remaining body length exceeds i64");
    };
    std::io::Error::new(std::io::ErrorKind::UnexpectedEof, rustfs_rio::IncompleteBody { remaining })
}

struct RecoveredUploadChunks {
    chunks: super::request_body::UploadChunks,
    polled: bool,
    bytes_consumed: u64,
}

/// Retains ownership of the raw upload chunk stream so early archive validation
/// failures can drop the decoder stack, recover the remaining transport stream,
/// and drain it to EOF within a bounded budget.
struct RecoverableUploadChunks {
    inner: Option<super::request_body::UploadChunks>,
    polled: bool,
    bytes_consumed: u64,
    slot: Arc<Mutex<Option<RecoveredUploadChunks>>>,
}

impl RecoverableUploadChunks {
    fn wrap(
        inner: super::request_body::UploadChunks,
    ) -> (super::request_body::UploadChunks, Arc<Mutex<Option<RecoveredUploadChunks>>>) {
        let slot = Arc::new(Mutex::new(None));
        let wrapper = Self {
            inner: Some(inner),
            polled: false,
            bytes_consumed: 0,
            slot: Arc::clone(&slot),
        };
        (Box::new(wrapper), slot)
    }
}

impl Stream for RecoverableUploadChunks {
    type Item = Result<Bytes, rustfs_s3_types::StdError>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let Some(inner) = this.inner.as_mut() else {
            return Poll::Ready(None);
        };
        this.polled = true;
        let poll = Pin::new(inner).poll_next(cx);
        match &poll {
            Poll::Ready(Some(Ok(bytes))) => {
                this.bytes_consumed = this.bytes_consumed.saturating_add(bytes.len() as u64);
            }
            Poll::Ready(None) => {
                this.inner = None;
            }
            _ => {}
        }
        poll
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.as_ref().map_or((0, Some(0)), Stream::size_hint)
    }
}

impl Drop for RecoverableUploadChunks {
    fn drop(&mut self) {
        if let Some(chunks) = self.inner.take()
            && let Ok(mut guard) = self.slot.lock()
        {
            *guard = Some(RecoveredUploadChunks {
                chunks,
                polled: self.polled,
                bytes_consumed: self.bytes_consumed,
            });
        }
    }
}

pub(crate) fn is_extract_body_or_digest_error(code: &str) -> bool {
    matches!(
        code,
        "IncompleteBody"
            | "RequestTimeout"
            | "BadDigest"
            | "InvalidDigest"
            | "XAmzContentSHA256Mismatch"
            | "XAmzContentChecksumMismatch"
    )
}

fn should_drain_extract_body_on_early_error(err: &S3Error, polled: bool, remaining_archive_bytes: u64) -> bool {
    polled
        && remaining_archive_bytes <= EXTRACT_EARLY_ERROR_DRAIN_MAX_BYTES
        && !is_extract_body_or_digest_error(err.code().as_str())
}

fn drain_extract_upload_chunks(mut chunks: super::request_body::UploadChunks) -> futures::future::BoxFuture<'static, ()> {
    async move {
        let _ = tokio::time::timeout(EXTRACT_EARLY_ERROR_DRAIN_TIMEOUT, async move {
            let mut drained = 0u64;
            while let Some(chunk) = chunks.next().await {
                match chunk {
                    Ok(bytes) => {
                        drained = drained.saturating_add(bytes.len() as u64);
                        if drained > EXTRACT_EARLY_ERROR_DRAIN_MAX_BYTES {
                            break;
                        }
                    }
                    Err(_) => break,
                }
            }
        })
        .await;
    }
    .boxed()
}

/// Resolves the authoritative archive payload size using the same aws-chunked
/// precedence as regular PutObject uploads (`put::resolve_put_object_authoritative_size`).
fn resolve_extract_authoritative_size(headers: &HeaderMap, content_length: Option<i64>) -> S3Result<i64> {
    let decoded_content_length = decoded_content_length_from_headers(headers)?;
    let aws_chunked = request_uses_aws_chunked(headers) || request_body_is_aws_chunked_framed(headers);
    let size = match (aws_chunked, decoded_content_length, content_length) {
        (true, Some(decoded), _) => Some(decoded),
        (true, None, raw) if !request_body_is_aws_chunked_framed(headers) => raw,
        (true, None, _) => None,
        (false, decoded, raw) => raw.or(decoded),
    };

    size.filter(|&size| size >= 0)
        .ok_or_else(|| with_archive_error_message(s3_error!(UnexpectedContent)))
}

/// Settle the transport checksum and trailers before giving the final frame to the TAR parser.
/// A parser that rejects that frame may never poll the body again.
fn archive_transport_chunks(
    chunks: super::request_body::UploadChunks,
    expected_length: u64,
) -> impl Stream<Item = std::io::Result<Bytes>> {
    futures::stream::try_unfold((chunks.fuse(), expected_length), |(mut chunks, remaining)| async move {
        let Some(chunk) = chunks.next().await else {
            return Ok(None);
        };
        let chunk = chunk.map_err(s3s_body_error_to_io)?;
        let overlong = || std::io::Error::new(std::io::ErrorKind::InvalidData, "archive body exceeded expected Content-Length");
        let remaining = remaining.checked_sub(chunk.len() as u64).ok_or_else(overlong)?;
        if remaining == 0 {
            while let Some(trailing) = chunks.next().await {
                if !trailing.map_err(s3s_body_error_to_io)?.is_empty() {
                    return Err(overlong());
                }
            }
        }
        Ok(Some((chunk, (chunks, remaining))))
    })
}

impl<R: AsyncRead> AsyncRead for ExtractArchiveEtagReader<R> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let mut this = self.project();
        if buf.remaining() == 0 || *this.finished {
            return Poll::Ready(Ok(()));
        }

        loop {
            if *this.validating_eof {
                let mut probe = [0u8; 1];
                let mut probe_buf = ReadBuf::new(&mut probe);
                match this.inner.as_mut().poll_read(cx, &mut probe_buf) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Ready(Ok(())) if !probe_buf.filled().is_empty() => {
                        return Poll::Ready(Err(std::io::Error::new(
                            std::io::ErrorKind::InvalidData,
                            "archive body exceeded expected Content-Length",
                        )));
                    }
                    Poll::Ready(Ok(())) => {
                        if let Ok(mut state) = this.state.lock()
                            && !state.body_complete
                        {
                            state.etag =
                                Some(hex_simd::encode_to_string(this.md5.clone().finalize(), hex_simd::AsciiCase::Lower));
                            state.body_complete = true;
                        }
                        *this.validating_eof = false;
                        *this.finished = true;
                        if let Some(final_byte) = this.pending_final_byte.take() {
                            buf.put_slice(&[final_byte]);
                        }
                        return Poll::Ready(Ok(()));
                    }
                }
            }

            let remaining = *this.expected_length - *this.bytes_read;
            if remaining == 1 {
                let mut final_byte = [0u8; 1];
                let mut final_buf = ReadBuf::new(&mut final_byte);
                match this.inner.as_mut().poll_read(cx, &mut final_buf) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Ready(Ok(())) if final_buf.filled().is_empty() => {
                        return Poll::Ready(Err(extract_archive_incomplete_body(*this.expected_length - *this.bytes_read)));
                    }
                    Poll::Ready(Ok(())) => {
                        this.md5.update(final_buf.filled());
                        *this.bytes_read = match this.bytes_read.checked_add(1) {
                            Some(bytes_read) => bytes_read,
                            None => {
                                return Poll::Ready(Err(std::io::Error::other("archive read length overflow")));
                            }
                        };
                        *this.pending_final_byte = Some(final_buf.filled()[0]);
                        *this.validating_eof = true;
                        continue;
                    }
                }
            }

            let max_read = usize::try_from(remaining - 1).unwrap_or(usize::MAX).min(buf.remaining());
            let read_len = {
                let target = buf.initialize_unfilled_to(max_read);
                let mut limited_buf = ReadBuf::new(target);
                match this.inner.as_mut().poll_read(cx, &mut limited_buf) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                    Poll::Ready(Ok(())) if limited_buf.filled().is_empty() => {
                        return Poll::Ready(Err(extract_archive_incomplete_body(*this.expected_length - *this.bytes_read)));
                    }
                    Poll::Ready(Ok(())) => {
                        this.md5.update(limited_buf.filled());
                        limited_buf.filled().len()
                    }
                }
            };
            let read = match u64::try_from(read_len) {
                Ok(read) => read,
                Err(_) => {
                    return Poll::Ready(Err(std::io::Error::other("archive read length exceeds u64")));
                }
            };
            *this.bytes_read = match this.bytes_read.checked_add(read) {
                Some(bytes_read) => bytes_read,
                None => {
                    return Poll::Ready(Err(std::io::Error::other("archive read length overflow")));
                }
            };
            buf.advance(read_len);
            return Poll::Ready(Ok(()));
        }
    }
}

pin_project! {
    struct ExtractMemberReadTracker {
        #[pin]
        inner: HashReader,
        failed: Arc<AtomicBool>,
    }
}

impl AsyncRead for ExtractMemberReadTracker {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let this = self.project();
        match this.inner.poll_read(cx, buf) {
            Poll::Ready(Err(err)) => {
                this.failed.store(true, Ordering::Release);
                Poll::Ready(Err(err))
            }
            other => other,
        }
    }
}

impl rustfs_rio::EtagResolvable for ExtractMemberReadTracker {
    fn try_resolve_etag(&mut self) -> Option<String> {
        rustfs_rio::EtagResolvable::try_resolve_etag(&mut self.inner)
    }
}

impl rustfs_rio::HashReaderDetector for ExtractMemberReadTracker {}

impl rustfs_rio::TryGetIndex for ExtractMemberReadTracker {
    fn try_get_index(&self) -> Option<&rustfs_rio::Index> {
        rustfs_rio::TryGetIndex::try_get_index(&self.inner)
    }
}

fn track_extract_member_read_errors(reader: HashReader) -> std::io::Result<(HashReader, Arc<AtomicBool>)> {
    let size = reader.size();
    let actual_size = reader.actual_size();
    let failed = Arc::new(AtomicBool::new(false));
    let tracker = ExtractMemberReadTracker {
        inner: reader,
        failed: failed.clone(),
    };
    let mut tracked = HashReader::from_reader(tracker, HashReader::SIZE_PRESERVE_LAYER, actual_size, None, None, false)?;
    tracked.update_params(size, actual_size, None);
    Ok((tracked, failed))
}

fn classify_extract_member_write_error(
    error: S3Error,
    member_read_failed: &AtomicBool,
    is_quota_exceeded: bool,
) -> ExtractCommitError {
    if is_quota_exceeded || member_read_failed.load(Ordering::Acquire) {
        ExtractCommitError::Fatal(error)
    } else {
        ExtractCommitError::StorageWrite(error)
    }
}

pin_project! {
    struct ExtractDecodedLimitReader<R> {
        #[pin]
        inner: R,
        remaining: u64,
    }
}

impl<R> ExtractDecodedLimitReader<R> {
    fn new(inner: R, limit: u64) -> Self {
        Self { inner, remaining: limit }
    }
}

impl<R: AsyncRead> AsyncRead for ExtractDecodedLimitReader<R> {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        let mut this = self.project();
        let allowed = this.remaining.saturating_add(1);
        let max_read = usize::try_from(allowed).unwrap_or(usize::MAX).min(buf.remaining());
        let read_len = {
            let unfilled = buf.initialize_unfilled_to(max_read);
            let mut limited = ReadBuf::new(unfilled);
            match this.inner.as_mut().poll_read(cx, &mut limited) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(err)) => return Poll::Ready(Err(err)),
                Poll::Ready(Ok(())) => limited.filled().len(),
            }
        };
        let read = u64::try_from(read_len).unwrap_or(u64::MAX);
        if read > *this.remaining {
            return Poll::Ready(Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "archive decoded size exceeds limit",
            )));
        }

        *this.remaining -= read;
        buf.advance(read_len);
        Poll::Ready(Ok(()))
    }
}

const AMZ_SNOWBALL_EXTRACT_COMPAT: &str = "X-Amz-Snowball-Auto-Extract";

#[cfg(test)]
const AMZ_SNOWBALL_PREFIX_INTERNAL: &str = "X-Amz-Meta-Rustfs-Snowball-Prefix";

#[cfg(test)]
const AMZ_SNOWBALL_IGNORE_DIRS_INTERNAL: &str = "X-Amz-Meta-Rustfs-Snowball-Ignore-Dirs";

#[cfg(test)]
const AMZ_SNOWBALL_IGNORE_ERRORS_INTERNAL: &str = "X-Amz-Meta-Rustfs-Snowball-Ignore-Errors";

const AMZ_META_PREFIX_LOWER: &str = "x-amz-meta-";

const SNOWBALL_PREFIX_SUFFIX_LOWER: &str = "snowball-prefix";

const SNOWBALL_IGNORE_DIRS_SUFFIX_LOWER: &str = "snowball-ignore-dirs";

const SNOWBALL_IGNORE_ERRORS_SUFFIX_LOWER: &str = "snowball-ignore-errors";

const SNOWBALL_STORED_TRANSPORT_KEYS_LOWER: &[&str] = &[
    "snowball-auto-extract",
    "snowball-prefix",
    "snowball-ignore-dirs",
    "snowball-ignore-errors",
    "minio-snowball-prefix",
    "minio-snowball-ignore-dirs",
    "minio-snowball-ignore-errors",
    "rustfs-snowball-prefix",
    "rustfs-snowball-ignore-dirs",
    "rustfs-snowball-ignore-errors",
];

const SNOWBALL_PREFIX_HEADER_KEYS: &[&str] = &[AMZ_MINIO_SNOWBALL_PREFIX, AMZ_SNOWBALL_PREFIX, AMZ_RUSTFS_SNOWBALL_PREFIX];

const SNOWBALL_IGNORE_DIRS_HEADER_KEYS: &[&str] = &[
    AMZ_MINIO_SNOWBALL_IGNORE_DIRS,
    AMZ_SNOWBALL_IGNORE_DIRS,
    AMZ_RUSTFS_SNOWBALL_IGNORE_DIRS,
];

const SNOWBALL_IGNORE_ERRORS_HEADER_KEYS: &[&str] = &[
    AMZ_MINIO_SNOWBALL_IGNORE_ERRORS,
    AMZ_SNOWBALL_IGNORE_ERRORS,
    AMZ_RUSTFS_SNOWBALL_IGNORE_ERRORS,
];

const EXTRACT_MAX_EFFECTIVE_PAX_HEADER_BYTES: usize = 8 * 1024;
const EXTRACT_MAX_EFFECTIVE_PAX_USER_METADATA_BYTES: usize = 2 * 1024;
const EXTRACT_MAX_EFFECTIVE_PAX_FIELDS: usize = 4096;
const EXTRACT_MAX_EXPANDED_PAX_METADATA_BYTES: u64 = 128 * 1024 * 1024;
const EXTRACT_SMALL_MEMBER_MAX_BYTES: usize = 128 * 1024;
const EXTRACT_DEFAULT_MAX_INFLIGHT: usize = 16;
const EXTRACT_BATCH_MAX_MEMBERS: usize = 16;
const EXTRACT_BATCH_MAX_STAGING_BYTES: usize = 3 * 1024 * 1024;
const EXTRACT_MEMBER_CONTEXT_OVERHEAD_BYTES: usize = 512;
const EXTRACT_METADATA_ENTRY_OVERHEAD_BYTES: usize = 64;
const ENV_RUSTFS_SNOWBALL_EXTRACT_MAX_INFLIGHT: &str = "RUSTFS_SNOWBALL_EXTRACT_MAX_INFLIGHT";
const TAR_TYPEFLAG_OFFSET: usize = 156;

fn put_object_extract_max_inflight() -> usize {
    static MAX_INFLIGHT: OnceLock<usize> = OnceLock::new();
    *MAX_INFLIGHT.get_or_init(|| {
        normalize_put_object_extract_max_inflight(rustfs_utils::get_env_usize(
            ENV_RUSTFS_SNOWBALL_EXTRACT_MAX_INFLIGHT,
            EXTRACT_DEFAULT_MAX_INFLIGHT,
        ))
    })
}

fn normalize_put_object_extract_max_inflight(value: usize) -> usize {
    value.clamp(1, EXTRACT_BATCH_MAX_MEMBERS)
}

fn select_put_object_extract_max_inflight(configured: usize, ignore_errors: bool, quota_enabled: bool) -> usize {
    if ignore_errors && !quota_enabled { configured } else { 1 }
}

struct ExtractPutRequestGuard {
    inner: PutObjectGuard,
    succeeded: bool,
}

impl ExtractPutRequestGuard {
    fn new() -> Self {
        Self {
            inner: PutObjectGuard::new(),
            succeeded: false,
        }
    }

    fn finish_ok(&mut self) {
        self.succeeded = true;
    }
}

impl Drop for ExtractPutRequestGuard {
    fn drop(&mut self) {
        if self.succeeded {
            self.inner.finish_ok();
        } else {
            self.inner.finish_err();
        }
    }
}

struct ExtractStagedBody {
    reader: Option<super::put::PooledBufferReader>,
}

impl ExtractStagedBody {
    fn empty() -> Self {
        Self { reader: None }
    }
}

impl AsyncRead for ExtractStagedBody {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, target: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        let Some(reader) = self.reader.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        Pin::new(reader).poll_read(cx, target)
    }
}

fn stage_extract_member_body<'a, R>(body: &'a mut R, size: usize) -> futures::future::BoxFuture<'a, S3Result<ExtractStagedBody>>
where
    R: AsyncRead + Send + Unpin + 'a,
{
    async move {
        if size == 0 {
            return Ok(ExtractStagedBody::empty());
        }

        let pool = get_concurrency_manager().bytes_pool();
        let mut buffer = pool
            .try_acquire_buffer(size)
            .unwrap_or_else(|| rustfs_io_core::PooledBuffer::unpooled(size));
        super::put::read_small_put_body_into(body, &mut *buffer, size)
            .await
            .map_err(with_archive_error_message)?;
        Ok(ExtractStagedBody {
            reader: Some(super::put::PooledBufferReader::new(buffer, size)),
        })
    }
    .boxed()
}

fn checked_extract_hash_map_allocation<K, V>(map: &HashMap<K, V>) -> Option<usize> {
    // HashMap does not expose its raw bucket allocation. Twice the advertised
    // element capacity conservatively covers buckets plus control bytes while
    // keeping the accounting independent of the current hashbrown layout.
    map.capacity()
        .checked_mul(2)?
        .checked_mul(std::mem::size_of::<(K, V)>().checked_add(1)?)
}

fn checked_extract_member_staging_weight(
    path: &str,
    size: usize,
    opts: &ObjectOptions,
    replication: &ReplicateDecision,
) -> S3Result<usize> {
    let body_reservation = if size == 0 { 0 } else { EXTRACT_SMALL_MEMBER_MAX_BYTES };
    // The authorization request is dropped before staging. Account the two
    // retained key copies plus all dynamic maps frozen into ObjectOptions;
    // the fixed allowance covers the remaining options/write-plan handles.
    let mut total = body_reservation
        .checked_add(path.len().checked_mul(2).ok_or_else(|| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball prepared member path size overflowed")
        })?)
        .and_then(|bytes| bytes.checked_add(EXTRACT_MEMBER_CONTEXT_OVERHEAD_BYTES))
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball prepared member size overflowed"))?;
    for metadata in std::iter::once(&opts.user_defined).chain(opts.eval_metadata.iter()) {
        for (name, value) in metadata {
            total = total
                .checked_add(name.len())
                .and_then(|bytes| bytes.checked_add(value.len()))
                .and_then(|bytes| bytes.checked_add(EXTRACT_METADATA_ENTRY_OVERHEAD_BYTES))
                .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball prepared member size overflowed"))?;
        }
    }
    total = total
        .checked_add(checked_extract_hash_map_allocation(&replication.targets_map).ok_or_else(|| {
            S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball replication decision size overflowed")
        })?)
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball prepared member size overflowed"))?;
    for (target_name, target) in &replication.targets_map {
        total = total
            .checked_add(target_name.capacity())
            .and_then(|bytes| bytes.checked_add(target.arn.capacity()))
            .and_then(|bytes| bytes.checked_add(target.id.capacity()))
            .ok_or_else(|| {
                S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball replication decision size overflowed")
            })?;
    }
    Ok(total)
}

fn try_acquire_extract_staging_permit(manager: &ConcurrencyManager, staging_weight: usize) -> S3Result<OwnedSemaphorePermit> {
    if staging_weight > SNOWBALL_STAGING_BYTES_LIMIT {
        return Err(S3Error::with_message(
            S3ErrorCode::SlowDown,
            "Snowball member retained state exceeds the global staging budget",
        ));
    }
    let permits = u32::try_from(staging_weight).map_err(|_| {
        S3Error::with_message(S3ErrorCode::SlowDown, "Snowball member retained state exceeds the global staging budget")
    })?;
    manager.try_acquire_snowball_staging_bytes(permits).ok_or_else(|| {
        S3Error::with_message(
            S3ErrorCode::SlowDown,
            "Snowball staging budget is exhausted, please reduce your request rate",
        )
    })
}

fn build_admitted_extract_archive_decoder<'a, R>(
    manager: &'a ConcurrencyManager,
    key: &'a str,
    tracked_archive: R,
) -> futures::future::BoxFuture<'a, S3Result<ExtractArchiveDecoderReader<Box<dyn AsyncRead + Send + Unpin>>>>
where
    R: AsyncRead + Send + Unpin + 'static,
{
    async move {
        // Admission precedes stream inspection so saturation cannot allocate or
        // drive another codec. The returned reader owns the permit through archive
        // finalization and transport-length validation.
        let permit = manager.try_acquire_snowball_archive_decoder().ok_or_else(|| {
            S3Error::with_message(
                S3ErrorCode::SlowDown,
                "Snowball archive decoder limit reached, please reduce your request rate",
            )
        })?;
        let (detected_archive_format, sniffed_archive) =
            CompressionFormat::sniff(tracked_archive).await.map_err(|err| match err {
                ZipError::InspectStream(source) => map_extract_archive_error(source),
                _ => s3_error!(InvalidArgument, "Failed to detect archive compression"),
            })?;
        let archive_format = resolve_extract_archive_format(key, detected_archive_format);
        let decoder = archive_format.get_decoder(sniffed_archive).map_err(|e| {
            error!(error = ?e, "Archive decoder creation failed");
            s3_error!(InvalidArgument, "get_decoder err")
        })?;
        Ok(ExtractArchiveDecoderReader::new(decoder, permit))
    }
    .boxed()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExtractBatchAction {
    Stage,
    FlushThenStage,
    SerialBarrier,
}

#[derive(Debug, Default)]
struct ExtractBatchState {
    keys: HashSet<String>,
    staging_bytes: usize,
}

impl ExtractBatchState {
    fn action(
        &self,
        key: &str,
        member_size: usize,
        staging_weight: usize,
        max_inflight: usize,
        durable_quota: bool,
    ) -> ExtractBatchAction {
        if durable_quota
            || max_inflight <= 1
            || member_size > EXTRACT_SMALL_MEMBER_MAX_BYTES
            || staging_weight > EXTRACT_BATCH_MAX_STAGING_BYTES
        {
            return ExtractBatchAction::SerialBarrier;
        }

        if self.keys.contains(key)
            || self.keys.len() >= max_inflight
            || self
                .staging_bytes
                .checked_add(staging_weight)
                .is_none_or(|bytes| bytes > EXTRACT_BATCH_MAX_STAGING_BYTES)
        {
            ExtractBatchAction::FlushThenStage
        } else {
            ExtractBatchAction::Stage
        }
    }

    fn record(&mut self, key: &str, staging_weight: usize) {
        debug_assert!(!self.keys.contains(key));
        self.keys.insert(key.to_string());
        self.staging_bytes = self.staging_bytes.saturating_add(staging_weight);
    }

    fn clear(&mut self) {
        self.keys.clear();
        self.staging_bytes = 0;
    }
}

struct ExtractPreparedMember<R = ExtractStagedBody> {
    archive_seq: usize,
    key: String,
    size: i64,
    actual_size: i64,
    body: R,
    write_plan: WritePlan,
    opts: ObjectOptions,
    table_data_plane_publication_guards: Option<TableDataPlanePublicationGuards>,
    replication: ReplicateDecision,
    producer_identity: rustfs_scanner::SegmentInvalidationProducerIdentity,
    staging_permit: OwnedSemaphorePermit,
    member_permit: OwnedSemaphorePermit,
}

struct ExtractCommitContext {
    store: Arc<ECStore>,
    cache_adapter: Arc<ObjectDataCacheAdapter>,
    notify: Arc<dyn crate::runtime_sources::NotifyInterface>,
    bucket: String,
    quota_enabled: bool,
    request_context: request_context::RequestContext,
    req_params: hashbrown::HashMap<String, String>,
    host: String,
    port: u16,
    user_agent: String,
    wrote_any_entry: AtomicBool,
}

struct ExtractCommitSuccess {
    event: rustfs_notify::EventArgs,
    post_commit_error: Option<S3Error>,
}

enum ExtractCommitError {
    StorageWrite(S3Error),
    Fatal(S3Error),
}

impl From<ApiError> for ExtractCommitError {
    fn from(error: ApiError) -> Self {
        Self::Fatal(error.into())
    }
}

impl ExtractCommitError {
    fn into_unignored(self, ignore_errors: bool) -> Option<S3Error> {
        match self {
            Self::StorageWrite(error) if ignore_errors => {
                warn!(error = %error, "Archive object write skipped due to ignore-errors");
                None
            }
            Self::StorageWrite(error) | Self::Fatal(error) => Some(error),
        }
    }
}

struct ExtractCommitOutcome {
    archive_seq: usize,
    event: Option<rustfs_notify::EventArgs>,
    error: Option<ExtractCommitError>,
}

fn run_extract_owned_task<T, F>(task: F) -> futures::future::BoxFuture<'static, S3Result<T>>
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
{
    let handle = spawn_detached_mutation_owner(task);
    async move {
        handle.await.map_err(|error| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("Snowball commit owner task failed: {error}"))
        })
    }
    .boxed()
}

fn complete_extract_member_post_commit(
    context: Arc<ExtractCommitContext>,
    key: String,
    opts: ObjectOptions,
    replication: ReplicateDecision,
    obj_info: ObjectInfo,
    backfilled_old_current_size: Option<OldCurrentSize>,
) -> futures::future::BoxFuture<'static, ExtractCommitSuccess> {
    async move {
        let extract_versioned = opts.versioned;
        let post_commit_error = match quota_accounting_object_size(&obj_info, context.quota_enabled) {
            Ok(committed_size) => {
                record_committed_usage(
                    &context.bucket,
                    &obj_info,
                    None,
                    backfilled_old_current_size,
                    committed_size,
                    extract_versioned,
                )
                .await;
                None
            }
            Err(err) => Some(err),
        };
        let _ = invalidate_object_data_cache_after_put_success(&context.cache_adapter, &context.bucket, &key).await;

        if replication.replicate_any() {
            schedule_object_replication(
                obj_info.clone(),
                context.store.clone(),
                replication,
                opts.expected_bucket_incarnation_id,
            )
            .await;
        }

        let actual_version_id = extract_notification_version_id(obj_info.version_id, opts.versioned, opts.version_suspended);
        let mut event_object = convert_ecstore_object_info(obj_info);
        event_object.version_id = (!actual_version_id.is_empty()).then_some(actual_version_id.clone());
        let event = rustfs_notify::EventArgs {
            bucket_incarnation_id: opts.expected_bucket_incarnation_id,
            bucket_removed_targets: None,
            event_name: put_event_name_for_post_object(false),
            bucket_name: context.bucket.clone(),
            object: event_object,
            req_params: context.req_params.clone(),
            resp_elements: build_owned_event_resp_elements(&HeaderMap::new(), &context.request_context.request_id),
            version_id: actual_version_id,
            host: context.host.clone(),
            port: context.port,
            user_agent: context.user_agent.clone(),
            multipart_upload_event_data: None,
        };

        ExtractCommitSuccess {
            event,
            post_commit_error,
        }
    }
    .boxed()
}

fn commit_extract_member_inner<R>(
    context: Arc<ExtractCommitContext>,
    member: ExtractPreparedMember<R>,
    foreground_permit: Option<OwnedSemaphorePermit>,
) -> futures::future::BoxFuture<'static, Result<ExtractCommitSuccess, ExtractCommitError>>
where
    R: AsyncRead + Send + Sync + Unpin + 'static,
{
    async move {
        let ExtractPreparedMember {
            archive_seq: _,
            key,
            size,
            actual_size,
            body,
            write_plan,
            mut opts,
            table_data_plane_publication_guards,
            replication,
            producer_identity,
            staging_permit,
            member_permit,
        } = member;
        let hrd = HashReader::from_stream(body, size, actual_size, None, None, false).map_err(ApiError::from)?;
        let hrd = write_plan.apply(hrd, actual_size).map_err(ApiError::from)?;
        let (hrd, member_read_failed) = track_extract_member_read_errors(hrd).map_err(ApiError::from)?;
        let mut reader = PutObjReader::new(hrd);
        if let Some(guards) = table_data_plane_publication_guards.as_ref() {
            guards.add_lock_loss_fences(&mut opts);
        }
        let _ = invalidate_object_data_cache_before_mutation(&context.cache_adapter, &context.bucket, &key).await;

        let (obj_info, backfilled_old_current_size) = match context
            .store
            .put_object_with_old_current_size(&context.bucket, &key, &mut reader, &opts)
            .boxed()
            .await
        {
            Ok(result) => result,
            Err(error) => {
                let is_quota_exceeded = matches!(error, StorageError::QuotaExceeded { .. });
                let error: S3Error = ApiError::from(error).into();
                return Err(classify_extract_member_write_error(error, &member_read_failed, is_quota_exceeded));
            }
        };
        drop(reader);
        drop(staging_permit);
        drop(foreground_permit);

        // The independently owned commit publishes the authoritative mutation to
        // the scanner before its post-store awaits, then retains the lifecycle slot
        // through quota, cache, replication, and event construction.
        if !context.wrote_any_entry.swap(true, Ordering::AcqRel) {
            rustfs_scanner::record_dirty_usage_bucket_from_producer(&context.bucket, producer_identity);
        }
        let success =
            complete_extract_member_post_commit(context, key, opts, replication, obj_info, backfilled_old_current_size).await;
        drop(member_permit);
        Ok(success)
    }
    .boxed()
}

fn commit_extract_member<R>(
    context: Arc<ExtractCommitContext>,
    member: ExtractPreparedMember<R>,
) -> futures::future::BoxFuture<'static, ExtractCommitOutcome>
where
    R: AsyncRead + Send + Sync + Unpin + 'static,
{
    async move {
        let archive_seq = member.archive_seq;
        let manager = get_concurrency_manager();
        let foreground_permit = match manager.admit_snowball_foreground_write(member.actual_size).await {
            Ok(ForegroundWriteAdmission::Disabled) => None,
            Ok(ForegroundWriteAdmission::Admitted(permit)) => Some(permit),
            Ok(ForegroundWriteAdmission::Rejected(_)) => {
                return ExtractCommitOutcome {
                    archive_seq,
                    event: None,
                    error: Some(ExtractCommitError::StorageWrite(S3Error::with_message(
                        S3ErrorCode::SlowDown,
                        "foreground write concurrency limit reached, please reduce your request rate",
                    ))),
                };
            }
            Err(_) => {
                return ExtractCommitOutcome {
                    archive_seq,
                    event: None,
                    error: Some(ExtractCommitError::Fatal(S3Error::with_message(
                        S3ErrorCode::InternalError,
                        "Snowball foreground write admission closed",
                    ))),
                };
            }
        };
        match commit_extract_member_inner(context, member, foreground_permit).await {
            Ok(success) => ExtractCommitOutcome {
                archive_seq,
                event: Some(success.event),
                error: success.post_commit_error.map(ExtractCommitError::Fatal),
            },
            Err(error) => ExtractCommitOutcome {
                archive_seq,
                event: None,
                error: Some(error),
            },
        }
    }
    .boxed()
}

fn ordered_extract_outcomes(
    mut outcomes: Vec<ExtractCommitOutcome>,
    ignore_errors: bool,
) -> (Vec<rustfs_notify::EventArgs>, Option<S3Error>) {
    outcomes.sort_by_key(|outcome| outcome.archive_seq);
    let mut events = Vec::with_capacity(outcomes.len());
    let mut earliest_error = None;
    for outcome in outcomes {
        if let Some(event) = outcome.event {
            events.push(event);
        }
        let error = outcome.error.and_then(|error| error.into_unignored(ignore_errors));
        if earliest_error.is_none() {
            earliest_error = error;
        }
    }
    (events, earliest_error)
}

fn spawn_extract_notification_batch<F, Fut>(
    request_context: Option<request_context::RequestContext>,
    events: Vec<rustfs_notify::EventArgs>,
    notify: F,
) where
    F: Fn(rustfs_notify::EventArgs) -> Fut + Send + Sync + 'static,
    Fut: std::future::Future<Output = ()> + Send + 'static,
{
    spawn_delivery_with_context(request_context, async move {
        for event in events {
            notify(event).await;
        }
    });
}

fn finish_extract_outcomes(
    outcomes: Vec<ExtractCommitOutcome>,
    context: &Arc<ExtractCommitContext>,
    ignore_errors: bool,
) -> S3Result<()> {
    let (events, earliest_error) = ordered_extract_outcomes(outcomes, ignore_errors);
    if !events.is_empty() {
        let notify = context.notify.clone();
        spawn_extract_notification_batch(Some(context.request_context.clone()), events, move |event| {
            let notify = notify.clone();
            async move {
                notify.notify(event).await;
            }
        });
    }
    match earliest_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

fn run_extract_outcomes_owner<F>(
    context: Arc<ExtractCommitContext>,
    ignore_errors: bool,
    commits: F,
) -> futures::future::BoxFuture<'static, S3Result<()>>
where
    F: std::future::Future<Output = Vec<ExtractCommitOutcome>> + Send + 'static,
{
    async move {
        run_extract_owned_task(async move {
            let outcomes = commits.await;
            finish_extract_outcomes(outcomes, &context, ignore_errors)
        })
        .await?
    }
    .boxed()
}

fn drain_extract_commits<'a, F>(mut commits: FuturesUnordered<F>) -> futures::future::BoxFuture<'a, Vec<ExtractCommitOutcome>>
where
    F: std::future::Future<Output = ExtractCommitOutcome> + Send + 'a,
{
    async move {
        let mut outcomes = Vec::with_capacity(commits.len());
        while let Some(outcome) = commits.next().await {
            outcomes.push(outcome);
        }
        outcomes
    }
    .boxed()
}

fn run_extract_commits<'a, T, F, Fut>(
    members: impl IntoIterator<Item = T>,
    mut commit: F,
) -> futures::future::BoxFuture<'a, Vec<ExtractCommitOutcome>>
where
    F: FnMut(T) -> Fut,
    Fut: std::future::Future<Output = ExtractCommitOutcome> + Send + 'a,
{
    let commits = FuturesUnordered::new();
    for member in members {
        commits.push(commit(member));
    }
    drain_extract_commits(commits)
}

fn flush_extract_batch<'a>(
    batch: &'a mut Vec<ExtractPreparedMember>,
    batch_state: &'a mut ExtractBatchState,
    context: &'a Arc<ExtractCommitContext>,
    ignore_errors: bool,
) -> futures::future::BoxFuture<'a, S3Result<()>> {
    async move {
        if batch.is_empty() {
            batch_state.clear();
            return Ok(());
        }

        let members = batch.split_off(0);
        batch_state.clear();
        let commit_context = context.clone();
        run_extract_outcomes_owner(
            context.clone(),
            ignore_errors,
            async move { run_extract_commits(members, |member| commit_extract_member(commit_context.clone(), member)).await }
                .boxed(),
        )
        .await
    }
    .boxed()
}

fn acquire_extract_member_lifecycle_permit<'a>(
    batch: &'a mut Vec<ExtractPreparedMember>,
    batch_state: &'a mut ExtractBatchState,
    context: &'a Arc<ExtractCommitContext>,
    ignore_errors: bool,
) -> futures::future::BoxFuture<'a, S3Result<OwnedSemaphorePermit>> {
    async move {
        let manager = get_concurrency_manager();
        if let Some(permit) = manager.try_acquire_snowball_member_commit() {
            return Ok(permit);
        }
        if !batch.is_empty() {
            flush_extract_batch(batch, batch_state, context, ignore_errors).await?;
            if let Some(permit) = manager.try_acquire_snowball_member_commit() {
                return Ok(permit);
            }
        }
        manager
            .acquire_snowball_member_commit()
            .await
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "Snowball member lifecycle admission closed"))
    }
    .boxed()
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct PutObjectExtractOptions {
    prefix: Option<String>,
    ignore_dirs: bool,
    ignore_errors: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ExtractEntryKind {
    Directory,
    Object,
    Skip,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExtractNormalizedVersion {
    storage_id: String,
    authorization_id: String,
    requires_versioning: bool,
}

#[derive(Debug, Clone, Default)]
struct ExtractPaxOverrides {
    headers: HeaderMap,
    header_bytes: usize,
    user_metadata_bytes: usize,
    version_id: Option<String>,
}

fn header_value_is_true(headers: &HeaderMap, key: &str) -> bool {
    headers
        .get(key)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
}

fn classify_extract_entry_type(entry_type: tokio_tar::EntryType) -> ExtractEntryKind {
    if entry_type.is_dir() {
        ExtractEntryKind::Directory
    } else if entry_type.is_file()
        || entry_type.is_character_special()
        || entry_type.is_block_special()
        || entry_type.is_fifo()
        || entry_type.is_gnu_sparse()
    {
        // `EntryType::Regular` covers both POSIX TypeReg and the legacy NUL
        // TypeRegA marker. MinIO materializes zero-sized device and FIFO
        // members as empty objects instead of recreating filesystem nodes.
        ExtractEntryKind::Object
    } else {
        // Links, contiguous files, PAX extension carrier records, and unknown
        // typeflags are archive control/filesystem semantics, not S3 objects.
        // In particular, MinIO does not inherit global PAX metadata into later
        // Snowball members.
        ExtractEntryKind::Skip
    }
}

fn is_header_only_special_entry(entry_type: tokio_tar::EntryType) -> bool {
    entry_type.is_character_special() || entry_type.is_block_special() || entry_type.is_fifo()
}

fn validate_extract_special_entry_size(entry_type: tokio_tar::EntryType, size: u64) -> S3Result<()> {
    if is_header_only_special_entry(entry_type) && size != 0 {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Snowball special archive member declares a non-zero body",
        ));
    }
    Ok(())
}

fn is_legacy_null_directory(header: &tokio_tar::Header, path: &str) -> bool {
    header.as_bytes()[TAR_TYPEFLAG_OFFSET] == b'\0' && path.as_bytes().ends_with(b"/")
}

pub(super) fn is_snowball_transport_header(key: &str) -> bool {
    if key.eq_ignore_ascii_case(AMZ_SNOWBALL_EXTRACT) || key.eq_ignore_ascii_case(AMZ_SNOWBALL_EXTRACT_COMPAT) {
        return true;
    }

    if is_exact_snowball_meta_key(key, SNOWBALL_PREFIX_HEADER_KEYS)
        || is_exact_snowball_meta_key(key, SNOWBALL_IGNORE_DIRS_HEADER_KEYS)
        || is_exact_snowball_meta_key(key, SNOWBALL_IGNORE_ERRORS_HEADER_KEYS)
    {
        return true;
    }

    let key = key.to_ascii_lowercase();
    if SNOWBALL_STORED_TRANSPORT_KEYS_LOWER.contains(&key.as_str()) {
        return true;
    }

    key.starts_with(AMZ_META_PREFIX_LOWER)
        && (key.ends_with(SNOWBALL_PREFIX_SUFFIX_LOWER)
            || key.ends_with(SNOWBALL_IGNORE_DIRS_SUFFIX_LOWER)
            || key.ends_with(SNOWBALL_IGNORE_ERRORS_SUFFIX_LOWER))
}

fn is_snowball_excluded_replication_header(key: &str) -> bool {
    key.starts_with("x-rustfs-source-")
        || key.starts_with("x-minio-source-")
        || key.starts_with("x-rustfs-replication-")
        || key.starts_with("x-minio-replication-")
}

fn snowball_member_headers(headers: &HeaderMap) -> HeaderMap {
    let mut member_headers = headers.clone();
    let excluded_headers: Vec<_> = member_headers
        .keys()
        .filter(|name| is_snowball_transport_header(name.as_str()) || is_snowball_excluded_replication_header(name.as_str()))
        .cloned()
        .collect();
    for name in excluded_headers {
        member_headers.remove(name);
    }
    member_headers
}

/// Resolves the archive-level destination version so every extracted member is
/// authorized against the same version ID that storage will write. Query
/// `versionId` takes precedence over the replication source-version-id header.
fn resolve_extract_outer_version_id(
    version_id: Option<String>,
    headers: &HeaderMap,
    replication_authorized: bool,
) -> Option<String> {
    let raw = version_id.or_else(|| {
        replication_authorized
            .then(|| get_header(headers, SUFFIX_SOURCE_VERSION_ID).map(std::borrow::Cow::into_owned))
            .flatten()
    })?;
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("null") {
        return Some("null".to_owned());
    }
    Some(match Uuid::parse_str(trimmed) {
        Ok(id) if id.is_nil() => "null".to_owned(),
        Ok(id) => id.to_string(),
        Err(_) => trimmed.to_owned(),
    })
}

fn normalize_extract_version_id(value: &str) -> S3Result<ExtractNormalizedVersion> {
    let value = value.trim();
    if value == "null" {
        return Ok(ExtractNormalizedVersion {
            storage_id: Uuid::nil().to_string(),
            authorization_id: "null".to_string(),
            requires_versioning: false,
        });
    }

    let version_id = Uuid::parse_str(value).map_err(|_| s3_error!(InvalidArgument, "Invalid Snowball PAX version ID"))?;
    let version_id = version_id.to_string();
    Ok(ExtractNormalizedVersion {
        storage_id: version_id.clone(),
        authorization_id: version_id,
        requires_versioning: true,
    })
}

fn apply_extract_version_id(value: &str, opts: &mut ObjectOptions) -> S3Result<String> {
    let normalized = normalize_extract_version_id(value)?;
    if normalized.requires_versioning && !opts.versioned {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Snowball version ID requires bucket versioning to be enabled",
        ));
    }
    opts.version_id = Some(normalized.storage_id);
    Ok(normalized.authorization_id)
}

fn extract_notification_version_id(version_id: Option<Uuid>, versioned: bool, version_suspended: bool) -> String {
    match version_id {
        Some(version_id) if !version_id.is_nil() => version_id.to_string(),
        Some(_) if versioned || version_suspended => "null".to_string(),
        _ => String::new(),
    }
}

pub(crate) fn is_put_object_extract_requested(headers: &HeaderMap) -> bool {
    header_value_is_true(headers, AMZ_SNOWBALL_EXTRACT) || header_value_is_true(headers, AMZ_SNOWBALL_EXTRACT_COMPAT)
}

fn trimmed_header_value(headers: &HeaderMap, key: &str) -> Option<String> {
    headers
        .get(key)
        .and_then(|value| value.to_str().ok())
        .map(|value| value.trim().to_string())
}

fn is_exact_snowball_meta_key(key: &str, exact_keys: &[&str]) -> bool {
    exact_keys.iter().any(|exact_key| key.eq_ignore_ascii_case(exact_key))
}

fn snowball_meta_value_by_suffix(headers: &HeaderMap, suffix_lower: &str, exact_keys: &[&str]) -> Option<String> {
    for (name, value) in headers {
        let key = name.as_str();
        if key.starts_with(AMZ_META_PREFIX_LOWER)
            && key.ends_with(suffix_lower)
            && !is_exact_snowball_meta_key(key, exact_keys)
            && let Ok(parsed) = value.to_str()
        {
            return Some(parsed.trim().to_string());
        }
    }

    None
}

fn snowball_meta_value(headers: &HeaderMap, exact_keys: &[&str], suffix_lower: &str) -> Option<String> {
    for key in exact_keys {
        if let Some(value) = trimmed_header_value(headers, key) {
            return Some(value);
        }
    }

    snowball_meta_value_by_suffix(headers, suffix_lower, exact_keys)
}

fn snowball_meta_flag(headers: &HeaderMap, exact_keys: &[&str], suffix_lower: &str) -> bool {
    snowball_meta_value(headers, exact_keys, suffix_lower).is_some_and(|value| value.eq_ignore_ascii_case("true"))
}

/// Validates that an archive entry path does not escape the target bucket.
///
/// Delegates to [`rustfs_utils::path::validate_extract_relative_path`] and wraps
/// the result as an S3 error on failure.
pub fn validate_extract_relative_path(path: &str) -> S3Result<()> {
    rustfs_utils::path::validate_extract_relative_path(path).map_err(|msg| s3_error!(InvalidArgument, "{msg}"))
}

fn normalize_snowball_prefix(prefix: &str) -> S3Result<Option<String>> {
    let normalized = prefix.trim().trim_matches('/');
    if normalized.is_empty() {
        return Ok(None);
    }

    validate_extract_relative_path(normalized)?;

    Ok(Some(normalized.to_string()))
}

/// Normalizes an archive entry key by applying a prefix, trimming slashes,
/// and ensuring directory entries end with `/`.
///
/// Delegates to [`rustfs_utils::path::normalize_extract_entry_key`] and wraps
/// the result as an S3 error on failure.
pub fn normalize_extract_entry_key(path: &str, prefix: Option<&str>, is_dir: bool) -> S3Result<String> {
    rustfs_utils::path::normalize_extract_entry_key(path, prefix, is_dir).map_err(|msg| s3_error!(InvalidArgument, "{msg}"))
}

// Archive failures have historically included the S3 code's default message when their
// producer supplied none. Keep explicit messages and typed causes intact.
fn with_archive_error_message(mut error: S3Error) -> S3Error {
    if error.message().is_none()
        && let Some(message) = error.code().default_message()
    {
        error.set_message(message);
    }
    error
}

fn map_extract_archive_error(err: std::io::Error) -> S3Error {
    let api_error = ApiError::from(err);
    if api_error.code != S3ErrorCode::InternalError {
        return api_error.into();
    }

    let mut archive_error = s3_error!(InvalidArgument, "Failed to process archive entry: {}", api_error.message);
    archive_error.set_source(Box::new(api_error));
    archive_error
}

fn map_extract_pax_text_error(err: impl std::fmt::Display) -> S3Error {
    S3Error::with_message(S3ErrorCode::InvalidArgument, format!("Failed to decode archive PAX metadata: {}", err))
}

#[derive(Debug)]
enum ExtractEntryError {
    Fatal(S3Error),
    Recoverable(S3Error),
}

impl ExtractEntryError {
    fn into_s3_error(self) -> S3Error {
        match self {
            Self::Fatal(err) | Self::Recoverable(err) => err,
        }
    }

    fn ignore_or_return(self, ignore_errors: bool) -> S3Result<()> {
        match self {
            Self::Recoverable(_) if ignore_errors => Ok(()),
            Self::Fatal(err) | Self::Recoverable(err) => Err(err),
        }
    }

    #[cfg(test)]
    fn is_recoverable(&self) -> bool {
        matches!(self, Self::Recoverable(_))
    }
}

fn extract_entry_quota_growth(kind: ExtractEntryKind, entry_size: u64) -> u64 {
    match kind {
        ExtractEntryKind::Object => entry_size,
        ExtractEntryKind::Directory | ExtractEntryKind::Skip => 0,
    }
}

fn extract_archive_entry_mod_time(header: &tokio_tar::Header) -> S3Result<Option<OffsetDateTime>> {
    let modified_at_secs = header.mtime().map_err(map_extract_archive_error)?;
    // GNU base-256 represents negative values with an all-sign-extended first
    // byte. MinIO treats non-positive mtimes as unset, while the tar parser's
    // unsigned API exposes `-1` as `u64::MAX`.
    if modified_at_secs == 0 || header.as_old().mtime[0] == 0xff {
        return Ok(None);
    }

    let modified_at_secs = i64::try_from(modified_at_secs)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Archive entry modification time is out of range"))?;
    OffsetDateTime::from_unix_timestamp(modified_at_secs)
        .map(Some)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Archive entry modification time is out of range"))
}

fn strict_extract_entry_path(path: &[u8]) -> Result<&str, ExtractEntryError> {
    std::str::from_utf8(path)
        .map_err(|_| ExtractEntryError::Recoverable(s3_error!(InvalidArgument, "Archive entry path must be valid UTF-8")))
}

fn is_empty_extract_entry_path(path: &str) -> bool {
    path.is_empty() || path == "." || path == "./"
}

fn validate_extract_member_key(path: &str, limits: ArchiveLimits) -> Result<(), ExtractEntryError> {
    validate_put_object_extract_entry_path(path, limits).map_err(ExtractEntryError::Recoverable)?;
    validate_new_object_key(path, "PUT").map_err(ExtractEntryError::Recoverable)
}

fn record_extract_pax_metadata_bytes(
    entry_size: &mut u64,
    total_size: &mut u64,
    key_size: usize,
    value_size: usize,
    limits: ArchiveLimits,
) -> Result<(), ExtractEntryError> {
    let record_size = key_size
        .checked_add(value_size)
        .and_then(|size| u64::try_from(size).ok())
        .ok_or_else(|| {
            ExtractEntryError::Fatal(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                "Archive PAX metadata size overflowed while processing entry",
            ))
        })?;
    *entry_size = (*entry_size).checked_add(record_size).ok_or_else(|| {
        ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive PAX metadata size overflowed while processing entry",
        ))
    })?;
    *total_size = (*total_size).checked_add(record_size).ok_or_else(|| {
        ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive total PAX metadata size overflowed",
        ))
    })?;

    if *entry_size > limits.max_pax_metadata_size {
        return Err(ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive PAX metadata exceeds per-entry limit",
        )));
    }
    if *total_size > limits.max_total_pax_metadata_size {
        return Err(ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive total PAX metadata exceeds limit",
        )));
    }

    Ok(())
}

fn record_extract_pax_metadata_record(
    entry_records: &mut usize,
    total_records: &mut usize,
    limits: ArchiveLimits,
) -> Result<(), ExtractEntryError> {
    *entry_records = entry_records.checked_add(1).ok_or_else(|| {
        ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive PAX metadata record count overflowed",
        ))
    })?;
    *total_records = total_records.checked_add(1).ok_or_else(|| {
        ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive total PAX metadata record count overflowed",
        ))
    })?;

    if *entry_records > limits.max_pax_metadata_records {
        return Err(ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive PAX metadata record count exceeds per-entry limit",
        )));
    }
    if *total_records > limits.max_total_pax_metadata_records {
        return Err(ExtractEntryError::Fatal(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Archive total PAX metadata record count exceeds limit",
        )));
    }

    Ok(())
}

fn is_extract_user_metadata_header(name: &http::HeaderName) -> bool {
    ["x-amz-meta-", "x-minio-meta-", "x-rustfs-meta-"]
        .iter()
        .any(|prefix| name.as_str().starts_with(prefix))
}

fn extract_pax_header_bytes(name: &http::HeaderName, value: &HeaderValue) -> usize {
    name.as_str().len().saturating_add(value.as_bytes().len())
}

fn validate_extract_pax_header_budget(headers: &HeaderMap) -> S3Result<()> {
    if headers.len() > EXTRACT_MAX_EFFECTIVE_PAX_FIELDS {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Snowball PAX metadata field count exceeds limit",
        ));
    }

    let mut header_bytes = 0usize;
    let mut user_metadata_bytes = 0usize;
    for (name, value) in headers {
        let field_bytes = extract_pax_header_bytes(name, value);
        header_bytes = header_bytes
            .checked_add(field_bytes)
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball PAX metadata size overflowed"))?;
        if is_extract_user_metadata_header(name) {
            user_metadata_bytes = user_metadata_bytes.checked_add(field_bytes).ok_or_else(|| {
                S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball PAX user metadata size overflowed")
            })?;
        }
    }

    if header_bytes > EXTRACT_MAX_EFFECTIVE_PAX_HEADER_BYTES {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Snowball PAX metadata exceeds effective size limit",
        ));
    }
    if user_metadata_bytes > EXTRACT_MAX_EFFECTIVE_PAX_USER_METADATA_BYTES {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Snowball PAX user metadata exceeds effective size limit",
        ));
    }
    Ok(())
}

fn try_insert_extract_header(headers: &mut HeaderMap, name: http::HeaderName, value: HeaderValue) -> S3Result<()> {
    headers.try_insert(name, value).map(|_| ()).map_err(|_| {
        S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball PAX metadata field count exceeds header capacity")
    })
}

fn replace_extract_header(headers: &mut HeaderMap, name: &'static str, value: &str) -> S3Result<()> {
    let value = HeaderValue::from_str(value)
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid canonical Snowball PAX metadata value"))?;
    let name = http::HeaderName::from_bytes(name.as_bytes())
        .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid canonical Snowball PAX metadata header"))?;
    try_insert_extract_header(headers, name, value)
}

fn extract_pax_metadata_delta_bytes(baseline: &HashMap<String, String>, metadata: &HashMap<String, String>) -> S3Result<u64> {
    metadata
        .iter()
        .filter(|(key, value)| baseline.get(*key) != Some(*value))
        .try_fold(0u64, |total, (key, value)| {
            let field_bytes = key
                .len()
                .checked_add(value.len())
                .and_then(|size| u64::try_from(size).ok())
                .ok_or_else(|| {
                    S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball expanded PAX metadata size overflowed")
                })?;
            total.checked_add(field_bytes).ok_or_else(|| {
                S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball expanded PAX metadata size overflowed")
            })
        })
}

fn validate_extract_expanded_pax_metadata_total(total: u64) -> S3Result<()> {
    if total > EXTRACT_MAX_EXPANDED_PAX_METADATA_BYTES {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Snowball expanded PAX metadata exceeds archive limit",
        ));
    }
    Ok(())
}

impl ExtractPaxOverrides {
    fn overlay_record(&mut self, key: &str, value: impl AsRef<[u8]>) -> S3Result<()> {
        let value = value.as_ref();
        if key == "minio.versionId" {
            let value = std::str::from_utf8(value).map_err(map_extract_pax_text_error)?;
            if value.is_empty() {
                self.version_id = None;
            } else {
                self.version_id = Some(normalize_extract_version_id(value)?.authorization_id);
            }
            return Ok(());
        }

        let Some(meta_key) = key.strip_prefix("minio.metadata.") else {
            return Ok(());
        };
        let value = std::str::from_utf8(value).map_err(map_extract_pax_text_error)?;
        if meta_key.is_empty() {
            return Ok(());
        }

        let name = http::HeaderName::from_bytes(meta_key.as_bytes())
            .map_err(|_| s3_error!(InvalidArgument, "Invalid Snowball PAX metadata header"))?;
        if is_snowball_transport_header(name.as_str()) {
            return Ok(());
        }
        if value.is_empty() {
            if let Some(previous) = self.headers.remove(&name) {
                let previous_bytes = extract_pax_header_bytes(&name, &previous);
                self.header_bytes = self.header_bytes.saturating_sub(previous_bytes);
                if is_extract_user_metadata_header(&name) {
                    self.user_metadata_bytes = self.user_metadata_bytes.saturating_sub(previous_bytes);
                }
            }
            return Ok(());
        }
        let header_value = HeaderValue::from_str(value)
            .map_err(|_| S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid Snowball PAX metadata value"))?;

        let previous_bytes = self
            .headers
            .get(&name)
            .map(|previous| extract_pax_header_bytes(&name, previous))
            .unwrap_or_default();
        let next_bytes = extract_pax_header_bytes(&name, &header_value);
        let next_header_bytes = self
            .header_bytes
            .checked_sub(previous_bytes)
            .and_then(|bytes| bytes.checked_add(next_bytes))
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball PAX metadata size overflowed"))?;
        if next_header_bytes > EXTRACT_MAX_EFFECTIVE_PAX_HEADER_BYTES {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                "Snowball PAX metadata exceeds effective size limit",
            ));
        }

        let next_user_metadata_bytes = if is_extract_user_metadata_header(&name) {
            self.user_metadata_bytes
                .checked_sub(previous_bytes)
                .and_then(|bytes| bytes.checked_add(next_bytes))
                .ok_or_else(|| {
                    S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball PAX user metadata size overflowed")
                })?
        } else {
            self.user_metadata_bytes
        };
        if next_user_metadata_bytes > EXTRACT_MAX_EFFECTIVE_PAX_USER_METADATA_BYTES {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                "Snowball PAX user metadata exceeds effective size limit",
            ));
        }
        if !self.headers.contains_key(&name) && self.headers.len() >= EXTRACT_MAX_EFFECTIVE_PAX_FIELDS {
            return Err(S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                "Snowball PAX metadata field count exceeds limit",
            ));
        }

        try_insert_extract_header(&mut self.headers, name, header_value)?;
        self.header_bytes = next_header_bytes;
        self.user_metadata_bytes = next_user_metadata_bytes;
        Ok(())
    }
}

fn overlay_extract_pax_extensions<'a, R>(
    entry: &'a mut tokio_tar::Entry<Archive<R>>,
    overrides: &'a mut ExtractPaxOverrides,
) -> futures::future::BoxFuture<'a, S3Result<()>>
where
    R: AsyncRead + Send + Unpin + 'static,
{
    async move {
        let Some(extensions) = entry.pax_extensions().await.map_err(map_extract_archive_error)? else {
            return Ok(());
        };

        for ext in extensions {
            let ext = ext.map_err(map_extract_archive_error)?;
            let key = ext.key().map_err(map_extract_pax_text_error)?;
            overrides.overlay_record(key, ext.value_bytes())?;
        }
        Ok(())
    }
    .boxed()
}

#[derive(Debug, Default)]
struct ExtractEntryPaxAuthorization {
    headers: HeaderMap,
    version_id: Option<String>,
    object_lock_legal_hold_status: Option<String>,
    object_lock_mode: Option<String>,
    object_lock_retain_until_date: Option<OffsetDateTime>,
    expanded_metadata_bytes: u64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct ExtractMemberIamRequirements {
    tagging: bool,
    retention: bool,
    legal_hold: bool,
    replication: bool,
}

fn extract_member_iam_requirements(
    metadata: &HashMap<String, String>,
    object_lock_legal_hold_status: Option<&String>,
    object_lock_mode: Option<&String>,
    object_lock_retain_until_date: Option<&OffsetDateTime>,
    explicit_version_id: Option<&str>,
    replica: bool,
) -> ExtractMemberIamRequirements {
    ExtractMemberIamRequirements {
        tagging: metadata.contains_key(AMZ_OBJECT_TAGGING),
        retention: object_lock_mode.is_some() || object_lock_retain_until_date.is_some(),
        legal_hold: object_lock_legal_hold_status.is_some(),
        replication: explicit_version_id.is_some() || replica || metadata.contains_key(AMZ_BUCKET_REPLICATION_STATUS),
    }
}

// Version and replica controls require authorization even when the archive does not set a time.
// An mtime-only member can still be uploaded with server time when the caller lacks that permission.
fn authorized_extract_member_mod_time<'a, R: AuthorizationRequest + Send + ?Sized>(
    req: &'a mut R,
    replication_required: bool,
    archive_time: Option<OffsetDateTime>,
) -> futures::future::BoxFuture<'a, S3Result<Option<OffsetDateTime>>> {
    async move {
        if !replication_required {
            if archive_time.is_none() {
                return Ok(None);
            }
            req_info_mut(req)?.suppress_denial_log = true;
        }
        match authorize_request(req, Action::S3Action(S3Action::ReplicateObjectAction)).await {
            Ok(()) => Ok(archive_time),
            Err(err) if !replication_required && err.code() == &S3ErrorCode::AccessDenied => Ok(None),
            Err(err) => Err(with_archive_error_message(err)),
        }
    }
    .boxed()
}

fn apply_extract_pax_overrides(
    overrides: &ExtractPaxOverrides,
    bucket: &str,
    object_name: &str,
    object_lock_config_state: &metadata_sys::ObjectLockConfigState,
    metadata: &mut HashMap<String, String>,
    opts: &mut ObjectOptions,
) -> S3Result<ExtractEntryPaxAuthorization> {
    let baseline_metadata = metadata.clone();
    let mut canonical_headers = overrides.headers.clone();
    let normalized_version = overrides
        .version_id
        .as_deref()
        .map(normalize_extract_version_id)
        .transpose()?;
    if let Some(version) = normalized_version.as_ref() {
        opts.version_id = Some(version.storage_id.clone());
    }

    let storage_class = canonical_headers
        .get(AMZ_STORAGE_CLASS)
        .map(|value| {
            value
                .to_str()
                .map(str::trim)
                .map(str::to_owned)
                .map_err(|_| with_archive_error_message(S3Error::new(S3ErrorCode::InvalidStorageClass)))
        })
        .transpose()?;
    if let Some(storage_class) = storage_class.as_deref() {
        if !is_valid_storage_class(storage_class) {
            return Err(with_archive_error_message(S3Error::new(S3ErrorCode::InvalidStorageClass)));
        }
        replace_extract_header(&mut canonical_headers, AMZ_STORAGE_CLASS, storage_class)?;
    }

    let tagging = canonical_headers
        .get("x-amz-tagging")
        .map(|value| {
            let value = value
                .to_str()
                .map_err(|_| s3_error!(InvalidArgument, "Invalid Snowball object tagging value"))?;
            crate::app::storage_api::object_usecase::s3_api::tagging::parse_copy_object_tags(value)
        })
        .transpose()?;
    if let Some(tagging) = tagging.as_deref() {
        replace_extract_header(&mut canonical_headers, "x-amz-tagging", tagging)?;
    }

    let object_lock_mode = canonical_headers
        .get(AMZ_OBJECT_LOCK_MODE_LOWER)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| RetentionMode::parse(value.trim()))
                .map(|value| value.as_str().to_owned())
                .ok_or_else(|| s3_error!(InvalidArgument, "Invalid Snowball Object Lock mode"))
        })
        .transpose()?;
    if let Some(mode) = object_lock_mode.as_ref() {
        replace_extract_header(&mut canonical_headers, AMZ_OBJECT_LOCK_MODE_LOWER, mode.as_str())?;
    }

    let object_lock_retain_until_date = canonical_headers
        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
        .map(|value| {
            let value = value.to_str().map(str::trim).map_err(|_| {
                S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid Snowball Object Lock retain-until date")
            })?;
            OffsetDateTime::parse(value, &Rfc3339)
                .map_err(|_| s3_error!(InvalidArgument, "Invalid Snowball Object Lock retain-until date"))
        })
        .transpose()?;
    if let Some(retain_until_date) = object_lock_retain_until_date.as_ref() {
        let formatted = (*retain_until_date)
            .to_offset(time::UtcOffset::UTC)
            .format(&Rfc3339)
            .map_err(|_| s3_error!(InvalidArgument, "Invalid Snowball Object Lock retain-until date"))?;
        replace_extract_header(&mut canonical_headers, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, &formatted)?;
    }

    let object_lock_legal_hold_status = canonical_headers
        .get(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER)
        .map(|value| {
            value
                .to_str()
                .ok()
                .and_then(|value| LegalHoldStatus::parse(value.trim()))
                .map(|value| value.as_str().to_owned())
                .ok_or_else(|| s3_error!(InvalidArgument, "Invalid Snowball Object Lock legal-hold status"))
        })
        .transpose()?;
    if let Some(status) = object_lock_legal_hold_status.as_ref() {
        replace_extract_header(&mut canonical_headers, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, status.as_str())?;
    }

    let replica = canonical_headers
        .get(AMZ_BUCKET_REPLICATION_STATUS)
        .map(|value| {
            let value = value
                .to_str()
                .map(str::trim)
                .map_err(|_| s3_error!(InvalidArgument, "Invalid Snowball replication status"))?;
            if value.eq_ignore_ascii_case(ReplicationStatusType::Replica.as_str()) {
                Ok(true)
            } else {
                Err(s3_error!(InvalidArgument, "Invalid Snowball replication status"))
            }
        })
        .transpose()?
        .unwrap_or(false);
    if replica {
        replace_extract_header(
            &mut canonical_headers,
            AMZ_BUCKET_REPLICATION_STATUS,
            ReplicationStatusType::Replica.as_str(),
        )?;
    }

    validate_extract_pax_header_budget(&canonical_headers)?;

    for (name, value) in &canonical_headers {
        let value = value
            .to_str()
            .map_err(|_| s3_error!(InvalidArgument, "Invalid Snowball PAX metadata value"))?;
        preserve_unclassified_user_metadata(metadata, name.as_str(), value);
    }

    let mut authorization_headers = HeaderMap::new();
    for name in [
        AMZ_STORAGE_CLASS,
        "x-amz-tagging",
        AMZ_OBJECT_LOCK_MODE_LOWER,
        AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER,
        AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
    ] {
        if let Some(value) = canonical_headers.get(name) {
            try_insert_extract_header(&mut authorization_headers, http::HeaderName::from_static(name), value.clone())?;
        }
    }

    let mut metadata_headers = canonical_headers;
    metadata_headers.remove("x-amz-tagging");
    metadata_headers.remove(AMZ_OBJECT_LOCK_MODE_LOWER);
    metadata_headers.remove(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER);
    metadata_headers.remove(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER);
    metadata_headers.remove(AMZ_BUCKET_REPLICATION_STATUS);

    if let Some(tagging) = tagging {
        metadata.insert(AMZ_OBJECT_TAGGING.to_owned(), tagging);
    }

    extract_metadata_from_mime_with_object_name(&metadata_headers, metadata, false, Some(object_name));
    if replica {
        metadata.retain(|key, _| !key.eq_ignore_ascii_case(AMZ_BUCKET_REPLICATION_STATUS));
        metadata.insert(
            AMZ_BUCKET_REPLICATION_STATUS.to_string(),
            ReplicationStatusType::Replica.as_str().to_string(),
        );
        opts.set_replica_status(ReplicationStatusType::Replica);
    }
    if let Some(object_lock_metadata) = build_put_like_object_lock_metadata_native(
        bucket,
        object_lock_config_state,
        object_lock_legal_hold_status.clone(),
        object_lock_mode.clone(),
        object_lock_retain_until_date,
    )? {
        metadata.extend(object_lock_metadata);
    }
    let expanded_metadata_bytes = extract_pax_metadata_delta_bytes(&baseline_metadata, metadata)?;

    Ok(ExtractEntryPaxAuthorization {
        headers: authorization_headers,
        version_id: normalized_version.map(|version| version.authorization_id),
        object_lock_legal_hold_status,
        object_lock_mode,
        object_lock_retain_until_date,
        expanded_metadata_bytes,
    })
}

fn count_extract_entry_pax_metadata<'a, R>(
    entry: &'a mut tokio_tar::Entry<Archive<R>>,
    total_pax_metadata_size: &'a mut u64,
    total_pax_metadata_records: &'a mut usize,
    limits: ArchiveLimits,
) -> futures::future::BoxFuture<'a, Result<(), ExtractEntryError>>
where
    R: AsyncRead + Send + Unpin + 'static,
{
    async move {
        let Some(extensions) = entry
            .pax_extensions()
            .await
            .map_err(|err| ExtractEntryError::Fatal(map_extract_archive_error(err)))?
        else {
            return Ok(());
        };

        let mut entry_pax_metadata_size = 0u64;
        let mut entry_pax_metadata_records = 0usize;
        for ext in extensions {
            let ext = ext.map_err(|err| ExtractEntryError::Fatal(map_extract_archive_error(err)))?;
            record_extract_pax_metadata_record(&mut entry_pax_metadata_records, total_pax_metadata_records, limits)?;
            record_extract_pax_metadata_bytes(
                &mut entry_pax_metadata_size,
                total_pax_metadata_size,
                ext.key_bytes().len(),
                ext.value_bytes().len(),
                limits,
            )?;
        }
        Ok(())
    }
    .boxed()
}

fn apply_extract_entry_pax_extensions<'a, R>(
    entry: &'a mut tokio_tar::Entry<Archive<R>>,
    bucket: &'a str,
    object_name: &'a str,
    object_lock_config_state: &'a metadata_sys::ObjectLockConfigState,
    metadata: &'a mut HashMap<String, String>,
    opts: &'a mut ObjectOptions,
) -> futures::future::BoxFuture<'a, Result<ExtractEntryPaxAuthorization, ExtractEntryError>>
where
    R: AsyncRead + Send + Unpin + 'static,
{
    async move {
        let mut overrides = ExtractPaxOverrides::default();
        overlay_extract_pax_extensions(entry, &mut overrides)
            .await
            .map_err(ExtractEntryError::Recoverable)?;
        apply_extract_pax_overrides(&overrides, bucket, object_name, object_lock_config_state, metadata, opts)
            .map_err(ExtractEntryError::Recoverable)
    }
    .boxed()
}

#[cfg(test)]
async fn apply_extract_entry_pax_extensions_for_test<R>(
    entry: &mut tokio_tar::Entry<Archive<R>>,
    bucket: &str,
    object_name: &str,
    object_lock_config_state: &metadata_sys::ObjectLockConfigState,
    metadata: &mut HashMap<String, String>,
    opts: &mut ObjectOptions,
) -> Result<ExtractEntryPaxAuthorization, ExtractEntryError>
where
    R: AsyncRead + Send + Unpin + 'static,
{
    let mut total_pax_metadata_size = 0;
    let mut total_pax_metadata_records = 0;
    count_extract_entry_pax_metadata(
        entry,
        &mut total_pax_metadata_size,
        &mut total_pax_metadata_records,
        ArchiveLimits::default(),
    )
    .await?;
    apply_extract_entry_pax_extensions(entry, bucket, object_name, object_lock_config_state, metadata, opts).await
}

pub(super) fn resolve_put_object_extract_options(headers: &HeaderMap) -> S3Result<PutObjectExtractOptions> {
    let prefix = snowball_meta_value(headers, SNOWBALL_PREFIX_HEADER_KEYS, SNOWBALL_PREFIX_SUFFIX_LOWER)
        .map(|value| normalize_snowball_prefix(&value))
        .transpose()?
        .flatten();
    let ignore_dirs = snowball_meta_flag(headers, SNOWBALL_IGNORE_DIRS_HEADER_KEYS, SNOWBALL_IGNORE_DIRS_SUFFIX_LOWER);
    let ignore_errors = snowball_meta_flag(headers, SNOWBALL_IGNORE_ERRORS_HEADER_KEYS, SNOWBALL_IGNORE_ERRORS_SUFFIX_LOWER);

    Ok(PutObjectExtractOptions {
        prefix,
        ignore_dirs,
        ignore_errors,
    })
}

fn put_object_extract_limits() -> ArchiveLimits {
    static LIMITS: OnceLock<ArchiveLimits> = OnceLock::new();
    *LIMITS.get_or_init(|| {
        normalize_put_object_extract_limits(
            rustfs_utils::get_env_u64(
                rustfs_config::ENV_SNOWBALL_MAX_ENTRY_BYTES,
                rustfs_config::DEFAULT_SNOWBALL_MAX_ENTRY_BYTES,
            ),
            rustfs_utils::get_env_u64(
                rustfs_config::ENV_SNOWBALL_MAX_UNPACKED_BYTES,
                rustfs_config::DEFAULT_SNOWBALL_MAX_UNPACKED_BYTES,
            ),
        )
    })
}

fn normalize_put_object_extract_limits(max_entry_bytes: u64, max_unpacked_bytes: u64) -> ArchiveLimits {
    let defaults = ArchiveLimits::default();
    let max_total_unpacked_size = max_unpacked_bytes.clamp(1, rustfs_config::MAX_SNOWBALL_UNPACKED_BYTES);
    let max_entry_size = max_entry_bytes
        .clamp(1, rustfs_config::MAX_SNOWBALL_ENTRY_BYTES)
        .min(max_total_unpacked_size);

    ArchiveLimits {
        max_entry_size,
        max_total_unpacked_size,
        max_decoded_size: max_total_unpacked_size.saturating_add(max_entry_size),
        ..defaults
    }
}

fn build_put_object_extract_archive<R>(decoder: R, limits: ArchiveLimits) -> Archive<R>
where
    R: AsyncRead + Unpin,
{
    let max_physical_entries = u64::try_from(limits.max_entries)
        .unwrap_or(u64::MAX)
        .saturating_mul(EXTRACT_ARCHIVE_PHYSICAL_ENTRY_MULTIPLIER);

    tokio_tar::ArchiveBuilder::new(decoder)
        .set_max_extension_entry_size(limits.max_pax_metadata_size)
        .set_max_total_extension_size(limits.max_total_pax_metadata_size)
        .set_max_physical_entries(max_physical_entries)
        .set_max_sparse_entries(EXTRACT_ARCHIVE_MAX_SPARSE_ENTRIES)
        .set_max_sparse_continuation_blocks(EXTRACT_ARCHIVE_MAX_SPARSE_CONTINUATION_BLOCKS)
        .build()
}

fn validate_put_object_extract_entry_count(count: usize, limits: ArchiveLimits) -> S3Result<()> {
    if count > limits.max_entries {
        return Err(s3_error!(
            InvalidArgument,
            "Archive entry count exceeds limit: count={}, limit={}",
            count,
            limits.max_entries
        ));
    }
    Ok(())
}

fn validate_put_object_extract_entry_size(path: &str, size: u64, limits: ArchiveLimits) -> S3Result<()> {
    if size > limits.max_entry_size {
        return Err(s3_error!(
            InvalidArgument,
            "Archive entry size exceeds limit for {}: size={}, limit={}",
            path,
            size,
            limits.max_entry_size
        ));
    }
    Ok(())
}

fn validate_put_object_extract_total_size(total_size: u64, limits: ArchiveLimits) -> S3Result<()> {
    if total_size > limits.max_total_unpacked_size {
        return Err(s3_error!(
            InvalidArgument,
            "Archive total unpacked size exceeds limit: size={}, limit={}",
            total_size,
            limits.max_total_unpacked_size
        ));
    }
    Ok(())
}

fn validate_put_object_extract_entry_path(path: &str, limits: ArchiveLimits) -> S3Result<()> {
    if path.len() > limits.max_path_length {
        return Err(s3_error!(
            InvalidArgument,
            "Archive entry path exceeds limit: length={}, limit={}",
            path.len(),
            limits.max_path_length
        ));
    }
    Ok(())
}

impl DefaultObjectUsecase {
    pub(crate) fn execute_put_object_extract_owned(
        &self,
        envelope: RequestEnvelope,
        input: PutObjectWriteInput,
    ) -> futures::future::BoxFuture<'_, S3Result<PutObjectWriteOutput>> {
        #[hotpath::measure(impl_type = "DefaultObjectUsecase")]
        async fn execute_put_object_extract_owned<Fut>(fut: Fut) -> S3Result<PutObjectWriteOutput>
        where
            Fut: std::future::Future<Output = S3Result<PutObjectWriteOutput>>,
        {
            fut.await
        }

        tracing::Instrument::instrument(
            execute_put_object_extract_owned(async move {
                // The legacy edge has no verified replay binding for individual members.
                if envelope.post_object().is_some() && !envelope.is_gateway_post() {
                    return Err(s3_error!(NotImplemented, "POST archive extraction is not supported"));
                }
                let input = if envelope.is_gateway_post() {
                    let mut input = input;
                    let archive = input
                        .post_archive
                        .take()
                        .ok_or_else(|| s3_error!(NotImplemented, "POST archive extraction is not supported"))?;
                    if input.body.is_some()
                        || input.content_length.is_some()
                        || input.frame_trailers.is_some()
                        || input.trailing_headers.is_some()
                    {
                        return Err(s3_error!(InvalidRequest, "POST archive replay is ambiguous"));
                    }
                    let (body, length) = archive.into_replay(&envelope, &input.bucket, &input.key)?;
                    input.body = Some(body);
                    input.content_length = Some(length);
                    input
                } else {
                    if input.post_archive.is_some() {
                        return Err(s3_error!(InvalidRequest, "POST archive replay requires its original request"));
                    }
                    input
                };
                self.execute_put_object_extract_inner(envelope, input).await
            }),
            tracing::debug_span!("execute_put_object_extract"),
        )
        .boxed()
    }

    fn execute_put_object_extract_inner(
        &self,
        envelope: RequestEnvelope,
        input: PutObjectWriteInput,
    ) -> futures::future::BoxFuture<'_, S3Result<PutObjectWriteOutput>> {
        async move {
        let helper = OperationHelper::from_view(&envelope.audit_view(), EventName::ObjectCreatedPut, S3Operation::PutObject)
            .suppress_event()
            .with_detached_mutation_owner(DetachedMutationOwnerGuard::acquire());
        let request_context = helper.request_context_or_from_view(&envelope.audit_view());
        let is_post_object = envelope.post_object().is_some() || envelope.is_gateway_post();
        let extract_options = resolve_put_object_extract_options(envelope.headers())?;
        let member_request_headers = if let Some(metadata_headers) = input.metadata_headers.as_ref() {
            snowball_member_headers(metadata_headers)
        } else if is_post_object {
            HeaderMap::new()
        } else {
            snowball_member_headers(envelope.headers())
        };
        let checksum_headers = input.checksum_headers.as_ref().unwrap_or_else(|| envelope.headers());
        // Extract uploads reject SSE-KMS before reaching the SSE layer, so the principal is
        // only carried for the day that restriction lifts; the NotImplemented answer below
        // deliberately stays ahead of any key authorization.
        let extract_principal = SseKmsPrincipal::from_request(&envelope);
        if is_sse_kms_requested(&input, envelope.headers()) {
            return Err(s3_error!(NotImplemented, "SSE-KMS is not supported for extract uploads"));
        }
        let replication_authorized = !is_post_object && replication_request_authorized(&envelope);
        let mut bucket_generation_opts = ObjectOptions::default();
        apply_bucket_generation_guard(&envelope, &input.bucket, &mut bucket_generation_opts)?;
        let expected_bucket_incarnation_id = bucket_generation_opts.expected_bucket_incarnation_id;
        let trailing_headers = input.trailing_headers.clone();

        let PutObjectWriteInput {
            body,
            bucket,
            key,
            version_id,
            cache_control,
            content_disposition,
            content_encoding,
            content_length,
            content_language,
            content_type,
            content_md5,
            expires,
            object_lock_legal_hold_status,
            object_lock_mode,
            object_lock_retain_until_date,
            server_side_encryption,
            sse_customer_algorithm,
            sse_customer_key,
            sse_customer_key_md5,
            ssekms_key_id,
            bucket_key_enabled,
            storage_class,
            tagging,
            website_redirect_location,
            ..
        } = input;

        let outer_version_id = resolve_extract_outer_version_id(version_id, envelope.headers(), replication_authorized);
        let (sse_customer_algorithm, sse_customer_key, sse_customer_key_md5, original_sse) = if is_post_object {
            if super::put::has_wire_sse_headers(envelope.headers()) {
                return Err(s3_error!(AccessDenied, "POST encryption parameters must be supplied as form fields"));
            }
            (sse_customer_algorithm, sse_customer_key, sse_customer_key_md5, server_side_encryption)
        } else {
            let (h_algo, h_key, h_md5) = extract_ssec_params_from_headers(envelope.headers())?;
            let sse_customer_algorithm = sse_customer_algorithm.or(h_algo);
            let sse_customer_key = sse_customer_key.or(h_key);
            let sse_customer_key_md5 = sse_customer_key_md5.or(h_md5);
            let original_sse = server_side_encryption.or(extract_server_side_encryption_from_headers(envelope.headers())?);
            (sse_customer_algorithm, sse_customer_key, sse_customer_key_md5, original_sse)
        };
        let bucket_key_enabled = match bucket_key_enabled {
            Some(value) => Some(value),
            None if is_post_object => None,
            None => super::shared::optional_header_bool(envelope.headers(), rustfs_sse::BUCKET_KEY_HEADER)?,
        };
        let ssekms_context = if is_post_object {
            None
        } else {
            extract_ssekms_context_from_headers(envelope.headers())?
        };
        validate_sse_headers_for_write(
            original_sse.as_deref(),
            ssekms_key_id.as_ref(),
            ssekms_context.as_ref(),
            sse_customer_algorithm.as_ref(),
            sse_customer_key.as_ref(),
            sse_customer_key_md5.as_ref(),
            true,
            bucket_key_enabled,
        )?;
        let bucket_sse_config = load_bucket_default_sse_config(&bucket).await?;
        let (effective_sse, effective_kms_key_id) = resolve_bucket_default_sse(
            bucket_sse_config.as_ref().map(|(config, _timestamp)| config),
            original_sse,
            ssekms_key_id,
            sse_customer_algorithm.is_some() || sse_customer_key.is_some() || sse_customer_key_md5.is_some(),
        );
        if effective_sse
            .as_ref()
            .is_some_and(|sse| sse.as_str().eq_ignore_ascii_case(AMZ_ENCRYPTION_KMS))
        {
            return Err(s3_error!(NotImplemented, "SSE-KMS is not supported for extract uploads"));
        }
        let Some(body) = body else {
            return Err(with_archive_error_message(s3_error!(IncompleteBody)));
        };
        let (chunks, _) = super::native_body::BodyChunks::with_trailers(body, input.frame_trailers);
        let body: super::request_body::UploadChunks = Box::new(chunks);
        let (body, progress_control) = if let Some(control) = envelope.body_read_control() {
            control.activate_upload(
                put_object_body_read_timeout(),
                &bucket,
                &key,
                &request_context.request_id,
                content_length.unwrap_or_default().max(0) as u64,
            );
            (body, control.clone())
        } else {
            super::request_body::guard_native_upload_progress(
                body,
                put_object_body_read_timeout(),
                &bucket,
                &key,
                &request_context.request_id,
                content_length.unwrap_or_default().max(0) as u64,
            )
        };
        let body = super::request_body::demand_native_upload(body, progress_control.clone());

        let size = resolve_extract_authoritative_size(envelope.headers(), content_length)?;
        validate_new_object_key(&key, "PUT")?;
        validate_table_catalog_object_mutation(&bucket, &key).await?;
        let extract_quota_check = self.check_bucket_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 0).await?;
        // A zero-byte lookup does not enforce the legacy snapshot limit itself.
        // Durable overwrites still require the authoritative net-delta check.
        if let Some(quota_check) = extract_quota_check.as_ref() {
            ensure_extract_member_within_quota(quota_check, 0, 0)?;
        }
        match get_concurrency_manager()
            .admit_put_object(size)
            .await
            .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "foreground write admission closed"))?
        {
            ForegroundWriteAdmission::Disabled => {}
            ForegroundWriteAdmission::Admitted(permit) => {
                counter!("rustfs.put_object.foreground_admission.total", "result" => "admitted").increment(1);
                // The archive admission is a preflight. Each member later uses
                // its own logical size against the same foreground PUT policy.
                drop(permit);
            }
            ForegroundWriteAdmission::Rejected(_) => {
                counter!("rustfs.put_object.foreground_admission.total", "result" => "rejected").increment(1);
                return Err(S3Error::with_message(
                    S3ErrorCode::SlowDown,
                    "foreground write concurrency limit reached, please reduce your request rate",
                ));
            }
        }
        let mut put_request_guard = ExtractPutRequestGuard::new();

        // Apply adaptive buffer sizing based on file size for optimal streaming performance.
        // Uses workload profile configuration (enabled by default) to select appropriate buffer size.
        // Buffer sizes range from 32KB to 4MB depending on file size and configured workload profile.
        let buffer_size = get_buffer_size_opt_in(size);
        let expected_archive_length = u64::try_from(size).map_err(|_| S3Error::new(S3ErrorCode::UnexpectedContent))?;
        let mut checksums = PutObjectChecksums {
            crc32: input.checksum_crc32,
            crc32c: input.checksum_crc32c,
            sha1: input.checksum_sha1,
            sha256: input.checksum_sha256,
            crc64nvme: input.checksum_crc64nvme,
        };
        let checksum_algorithm = input.checksum_algorithm;
        let (recoverable_body, recovered_chunks) = RecoverableUploadChunks::wrap(body);
        let extract_result: S3Result<PutObjectWriteOutput> = async {
            let chunks = Box::pin(archive_transport_chunks(recoverable_body, expected_archive_length));
            let body = tokio::io::BufReader::with_capacity(buffer_size, StreamReader::new(chunks));

        let md5hex = if let Some(base64_md5) = content_md5 {
            let md5 = base64_simd::STANDARD
                .decode_to_vec(base64_md5.as_bytes())
                .map_err(|e| ApiError::from(StorageError::other(format!("Invalid content MD5: {e}"))))?;
            Some(hex_simd::encode_to_string(&md5, hex_simd::AsciiCase::Lower))
        } else {
            None
        };

        let sha256hex = get_content_sha256_with_query(envelope.headers(), envelope.uri().query());
        let actual_size = size;

        let mut archive_reader =
            HashReader::from_stream(body, size, actual_size, md5hex, sha256hex, false).map_err(ApiError::from)?;

        if let Err(err) = archive_reader.add_checksum(checksum_headers, trailing_headers.clone(), false) {
            return Err(ApiError::from(err).into());
        }

        let archive_upload_state = Arc::new(Mutex::new(ExtractArchiveUploadState::default()));
        let extract_limits = put_object_extract_limits();
        let tracked_archive =
            ExtractArchiveEtagReader::new(archive_reader, expected_archive_length, archive_upload_state.clone());
        let decoder = build_admitted_extract_archive_decoder(get_concurrency_manager(), &key, tracked_archive).await?;
        let decoder = ExtractDecodedLimitReader::new(decoder, extract_limits.max_decoded_size);
        let decoder = super::request_body::DemandReader::new(decoder, progress_control);

        let mut ar = build_put_object_extract_archive(decoder, extract_limits);
        let mut entries = ar.entries().map_err(|e| {
            error!(error = ?e, "Archive entry listing failed");
            s3_error!(InvalidArgument, "get entries err")
        })?;

        let Some(store) = self.object_store() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        let extract_quota_enabled = extract_quota_check
            .as_ref()
            .is_some_and(|result| result.quota_limit.is_some());
        let notify = current_notify_interface_for_context(self.context.as_deref());
        let req_params = rustfs_targets::extract_params_header(envelope.headers());
        let host = get_request_host(envelope.headers());
        let port = get_request_port(envelope.headers());
        let user_agent = get_request_user_agent(envelope.headers());
        let mut extracted_entry_count = 0usize;
        let mut resource_total_size = 0u64;
        let mut legacy_quota_growth = 0u64;
        let mut total_pax_metadata_size = 0u64;
        let mut total_pax_metadata_records = 0usize;
        let mut total_expanded_pax_metadata = 0u64;
        let object_lock_config_snapshot = store.object_lock_config_snapshot(&bucket).await.map_err(ApiError::from)?;
        let object_lock_config_state = object_lock_config_snapshot.state();
        let commit_context = Arc::new(ExtractCommitContext {
            store,
            cache_adapter: self.object_data_cache(),
            notify,
            bucket: bucket.clone(),
            quota_enabled: extract_quota_enabled,
            request_context,
            req_params,
            host,
            port,
            user_agent,
            wrote_any_entry: AtomicBool::new(false),
        });
        let durable_quota = extract_quota_check
            .as_ref()
            .is_some_and(|result| result.uses_durable_reservations);
        // Without ignore-errors, the legacy contract stops before attempting a
        // later member after the first storage failure. Parallel commits cannot
        // preserve that boundary, so only ignore-errors requests use the
        // configured micro-batch. Quota accounting can fail after storage
        // commit, so quota-enabled imports also remain serial. Setting
        // RUSTFS_SNOWBALL_EXTRACT_MAX_INFLIGHT=1 restores serial behavior. A
        // micro-batch is always drained; a fatal outcome stops later batches
        // but cannot roll back peers that already committed in the current
        // batch.
        let max_inflight = select_put_object_extract_max_inflight(
            put_object_extract_max_inflight(),
            extract_options.ignore_errors,
            extract_quota_enabled,
        );
        let mut batch = Vec::with_capacity(max_inflight);
        let mut batch_state = ExtractBatchState::default();

        macro_rules! extract_try {
            ($expression:expr) => {
                match $expression {
                    Ok(value) => value,
                    Err(error) => {
                        let error: S3Error = error.into();
                        flush_extract_batch(&mut batch, &mut batch_state, &commit_context, extract_options.ignore_errors).await?;
                        return Err(error);
                    }
                }
            };
        }

        while let Some(entry) = entries.next().await {
            let mut f = extract_try!(entry.map_err(map_extract_archive_error));
            extracted_entry_count = extracted_entry_count.saturating_add(1);
            extract_try!(validate_put_object_extract_entry_count(extracted_entry_count, extract_limits,));
            let entry_size = f.effective_size();
            extract_try!(validate_put_object_extract_entry_size("archive member", entry_size, extract_limits,));
            resource_total_size = extract_try!(resource_total_size.checked_add(entry_size).ok_or_else(|| {
                s3_error!(InvalidArgument, "Archive total unpacked size overflowed while processing entries")
            }));
            extract_try!(validate_put_object_extract_total_size(resource_total_size, extract_limits,));
            extract_try!(
                count_extract_entry_pax_metadata(
                    &mut f,
                    &mut total_pax_metadata_size,
                    &mut total_pax_metadata_records,
                    extract_limits,
                )
                .await
                .map_err(ExtractEntryError::into_s3_error)
            );

            let archive_entry_type = f.header().entry_type();
            let entry_kind = classify_extract_entry_type(archive_entry_type);
            match entry_kind {
                ExtractEntryKind::Skip => continue,
                ExtractEntryKind::Directory | ExtractEntryKind::Object => {}
            }
            extract_try!(validate_extract_special_entry_size(archive_entry_type, entry_size));

            let (fpath, is_dir) = {
                let path_bytes = extract_try!(f.path_bytes().map_err(map_extract_archive_error));
                let path = match strict_extract_entry_path(path_bytes.as_ref()) {
                    Ok(path) => path,
                    Err(error) => {
                        extract_try!(error.ignore_or_return(extract_options.ignore_errors));
                        continue;
                    }
                };
                if is_empty_extract_entry_path(path) {
                    continue;
                }
                let is_dir = entry_kind == ExtractEntryKind::Directory || is_legacy_null_directory(f.header(), path);
                if is_dir && extract_options.ignore_dirs {
                    continue;
                }
                let fpath = match normalize_extract_entry_key(path, extract_options.prefix.as_deref(), is_dir) {
                    Ok(fpath) => fpath,
                    Err(error) => {
                        extract_try!(ExtractEntryError::Fatal(error).ignore_or_return(extract_options.ignore_errors));
                        continue;
                    }
                };
                (fpath, is_dir)
            };

            if let Err(error) = validate_extract_member_key(&fpath, extract_limits) {
                extract_try!(error.ignore_or_return(extract_options.ignore_errors));
                continue;
            }
            if batch_state.keys.contains(&fpath)
                || durable_quota
                || max_inflight <= 1
                || (!is_dir && entry_size > EXTRACT_SMALL_MEMBER_MAX_BYTES as u64)
            {
                extract_try!(
                    flush_extract_batch(&mut batch, &mut batch_state, &commit_context, extract_options.ignore_errors,).await
                );
            }
            extract_try!(validate_table_catalog_object_mutation(&bucket, &fpath).await);

            let mut auth_req = envelope.fork_for_authorization();
            // The outer archive's cached tags may predate an overwrite of this
            // same key; each member needs a fresh authorization snapshot.
            let _ = auth_req.take_object_tag_conditions();
            {
                let req_info = extract_try!(req_info_mut(&mut auth_req));
                req_info.bucket = Some(bucket.clone());
                req_info.object = Some(fpath.clone());
                req_info.version_id = None;
            }
            let mut size = extract_try!(
                i64::try_from(entry_size).map_err(|_| s3_error!(InvalidArgument, "Archive entry size does not fit into i64"))
            );
            // mtime 0 or a negative GNU base-256 value means "unset". xl.meta
            // also cannot represent the Unix epoch as an object mod_time, so
            // those cases fall back to the upload time (rustfs#4842).
            let archive_entry_mod_time = extract_try!(extract_archive_entry_mod_time(f.header()));
            let mut metadata = HashMap::new();
            let has_explicit_object_lock_retention = object_lock_mode.is_some() || object_lock_retain_until_date.is_some();
            extract_try!(apply_put_request_metadata_native(
                &mut metadata,
                &member_request_headers,
                &fpath,
                PutObjectContentInput {
                    cache_control: cache_control.clone(),
                    content_disposition: content_disposition.clone(),
                    content_encoding: content_encoding.clone(),
                    content_language: content_language.clone(),
                    content_type: content_type.clone(),
                    expires: expires.clone(),
                    website_redirect_location: website_redirect_location.clone(),
                    tagging: tagging.clone(),
                    storage_class: storage_class.clone(),
                }
            ));
            extract_try!(apply_bucket_default_lock_retention(
                &bucket,
                object_lock_config_state,
                &mut metadata,
                has_explicit_object_lock_retention,
            ));
            let mut opts = extract_try!(
                put_opts_with_replication_authorization(
                    &bucket,
                    &fpath,
                    // The DTO version is applied with any PAX override below, then
                    // authorized against this member before publication. Header
                    // replication controls still require the outer authorization.
                    None,
                    &member_request_headers,
                    metadata.clone(),
                    replication_authorized,
                )
                .boxed()
                .await
                .map_err(ApiError::from)
            );
            if let Some(quota_check) = extract_quota_check.as_ref() {
                extract_try!(apply_quota_admission(&mut opts, quota_check));
            }
            opts.expected_bucket_incarnation_id = expected_bucket_incarnation_id;
            opts.object_lock_config_snapshot = Some(Arc::clone(&object_lock_config_snapshot));
            let pax_authorization = match apply_extract_entry_pax_extensions(
                &mut f,
                &bucket,
                &fpath,
                object_lock_config_state,
                &mut metadata,
                &mut opts,
            )
            .await
            {
                Ok(authorization) => authorization,
                Err(error) => {
                    extract_try!(error.ignore_or_return(extract_options.ignore_errors));
                    continue;
                }
            };
            total_expanded_pax_metadata = extract_try!(
                total_expanded_pax_metadata
                    .checked_add(pax_authorization.expanded_metadata_bytes)
                    .ok_or_else(|| {
                        S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball expanded PAX metadata size overflowed")
                    })
            );
            extract_try!(validate_extract_expanded_pax_metadata_total(total_expanded_pax_metadata,));
            // POST authorization reads the form projection, so PAX overrides
            // must describe the same stored member in both authorization views.
            for (name, value) in &pax_authorization.headers {
                extract_try!(auth_req.headers_mut().try_insert(name.clone(), value.clone()).map_err(|_| {
                    S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball IAM condition header capacity exceeded")
                }));
                if let Some(headers) = auth_req.post_object_policy_headers_mut() {
                    extract_try!(headers.try_insert(name.clone(), value.clone()).map_err(|_| {
                        S3Error::with_message(S3ErrorCode::InvalidArgument, "Snowball IAM condition header capacity exceeded")
                    }));
                }
            }
            let explicit_version_id = pax_authorization.version_id.as_deref().or(outer_version_id.as_deref());
            let authorization_version_id = extract_try!(
                explicit_version_id
                    .map(|version_id| apply_extract_version_id(version_id, &mut opts))
                    .transpose()
            );
            extract_try!(req_info_mut(&mut auth_req)).version_id = authorization_version_id;
            let effective_object_lock_legal_hold_status = pax_authorization
                .object_lock_legal_hold_status
                .clone()
                .or_else(|| object_lock_legal_hold_status.clone());
            let (effective_object_lock_mode, effective_object_lock_retain_until_date) =
                if pax_authorization.object_lock_mode.is_some() || pax_authorization.object_lock_retain_until_date.is_some() {
                    (
                        pax_authorization.object_lock_mode.clone(),
                        pax_authorization.object_lock_retain_until_date,
                    )
                } else {
                    (object_lock_mode.clone(), object_lock_retain_until_date)
                };
            let iam_requirements = extract_member_iam_requirements(
                &metadata,
                effective_object_lock_legal_hold_status.as_ref(),
                effective_object_lock_mode.as_ref(),
                effective_object_lock_retain_until_date.as_ref(),
                explicit_version_id,
                opts.delete_marker_replication_status() == ReplicationStatusType::Replica,
            );
            // auth_req inherits the outer request's date; a PAX override replaces it.
            set_requested_object_lock_retain_until(&mut auth_req, effective_object_lock_retain_until_date);
            extract_try!(authorize_request(&mut auth_req, Action::S3Action(S3Action::PutObjectAction)).await);
            if iam_requirements.tagging {
                extract_try!(authorize_request(&mut auth_req, Action::S3Action(S3Action::PutObjectTaggingAction)).await);
            }
            if iam_requirements.retention {
                extract_try!(authorize_request(&mut auth_req, Action::S3Action(S3Action::PutObjectRetentionAction)).await);
            }
            if iam_requirements.legal_hold {
                extract_try!(authorize_request(&mut auth_req, Action::S3Action(S3Action::PutObjectLegalHoldAction)).await);
            }
            if let Some(mod_time) = extract_try!(
                authorized_extract_member_mod_time(&mut auth_req, iam_requirements.replication, archive_entry_mod_time,).await
            ) && (!is_dir || opts.replication_request)
            {
                // The archive can be older than the folder that it replaces.
                // Other sites would then keep the replaced one.
                opts.mod_time = Some(mod_time);
            }
            if let Some(quota_check) = extract_quota_check.as_ref() {
                let member_quota_growth = extract_entry_quota_growth(
                    if is_dir { ExtractEntryKind::Directory } else { entry_kind },
                    entry_size,
                );
                let next_legacy_quota_growth = extract_try!(legacy_quota_growth.checked_add(member_quota_growth).ok_or_else(
                    || {
                        S3Error::with_message(
                            S3ErrorCode::InvalidArgument,
                            "Archive quota growth overflowed while processing entries",
                        )
                    }
                ));
                extract_try!(ensure_extract_member_within_quota(
                    quota_check,
                    member_quota_growth,
                    next_legacy_quota_growth,
                ));
                legacy_quota_growth = next_legacy_quota_growth;
            }
            let table_data_plane_publication_guards = retained_table_data_plane_publication_guards(&auth_req);
            drop(auth_req);
            extract_try!(reject_veeam_sosapi_mutation(|| Some(Arc::clone(&commit_context.store)), &bucket, &fpath).await);

            debug!("Extracting file: {}, size: {} bytes", fpath, size);

            if is_dir {
                size = 0;
            }
            let actual_size = size;
            let should_compress =
                !is_dir && is_disk_compressible(&HeaderMap::new(), &fpath) && size > MIN_DISK_COMPRESSIBLE_SIZE as i64;
            let mut write_plan = WritePlan::new();
            if should_compress {
                let algorithm = CompressionAlgorithm::default();
                insert_str(&mut metadata, SUFFIX_COMPRESSION, compression_metadata_value(algorithm));
                insert_str(&mut metadata, SUFFIX_ACTUAL_SIZE, size.to_string());
                write_plan = write_plan.with_compression(algorithm);
            }
            extract_try!(apply_put_request_object_lock_opts_native(
                &bucket,
                object_lock_config_state,
                effective_object_lock_legal_hold_status,
                effective_object_lock_mode,
                effective_object_lock_retain_until_date,
                &mut opts,
            ));
            if let Some(material) = extract_try!(
                sse_encryption(EncryptionRequest {
                    bucket: &bucket,
                    key: &fpath,
                    server_side_encryption: effective_sse.clone(),
                    ssekms_key_id: effective_kms_key_id.clone(),
                    ssekms_context: ssekms_context.clone(),
                    sse_customer_algorithm: sse_customer_algorithm.clone(),
                    sse_customer_key: sse_customer_key.clone(),
                    sse_customer_key_md5: sse_customer_key_md5.clone(),
                    content_size: actual_size,
                    principal: extract_principal.as_ref(),
                })
                .boxed()
                .await
            ) {
                write_plan = write_plan.with_encryption(material.write_encryption(None));
                let encryption_metadata = extract_try!(encryption_material_to_metadata(&material));
                metadata.extend(encryption_metadata.clone());
                opts.user_defined.extend(encryption_metadata);
            }
            opts.user_defined.extend(metadata);

            // Reserve the global member lifecycle before constructing the
            // potentially large replication decision. If this archive already
            // owns a batch, drain it before waiting so requests cannot deadlock
            // while each retains lifecycle capacity needed by its own batch.
            let member_permit = extract_try!(
                acquire_extract_member_lifecycle_permit(
                    &mut batch,
                    &mut batch_state,
                    &commit_context,
                    extract_options.ignore_errors,
                )
                .await
            );

            // One immutable decision drives both the pending metadata and the
            // post-commit schedule, matching the regular PUT contract.
            let replication = must_replicate_object(
                &bucket,
                &fpath,
                &opts.user_defined,
                "".to_string(),
                opts.delete_marker_replication_status(),
                opts.replication_request,
            )
            .boxed()
            .await;
            if replication.replicate_any() {
                insert_str(&mut opts.user_defined, SUFFIX_REPLICATION_GENERATION, Uuid::new_v4().to_string());
                insert_str(
                    &mut opts.user_defined,
                    SUFFIX_REPLICATION_TIMESTAMP,
                    jiff::ZonedDateTime::now().to_string(),
                );
                insert_str(
                    &mut opts.user_defined,
                    SUFFIX_REPLICATION_STATUS,
                    replication.pending_status().unwrap_or_default(),
                );
            }

            // Never wait while retaining a fully constructed replication
            // decision. The lifecycle gate bounds builders, and this byte gate
            // accounts every serial or staged member until storage returns.
            let manager = get_concurrency_manager();

            let member_size = extract_try!(usize::try_from(size).map_err(|_| S3Error::with_message(
                S3ErrorCode::InvalidArgument,
                "Snowball member size does not fit into usize"
            )));
            let staging_weight = extract_try!(checked_extract_member_staging_weight(&fpath, member_size, &opts, &replication,));
            let action = batch_state.action(&fpath, member_size, staging_weight, max_inflight, durable_quota);

            if matches!(action, ExtractBatchAction::FlushThenStage | ExtractBatchAction::SerialBarrier) {
                extract_try!(
                    flush_extract_batch(&mut batch, &mut batch_state, &commit_context, extract_options.ignore_errors,).await
                );
            }

            let mut staging_permit = try_acquire_extract_staging_permit(manager, staging_weight);
            if staging_permit.is_err() && !batch.is_empty() {
                extract_try!(
                    flush_extract_batch(&mut batch, &mut batch_state, &commit_context, extract_options.ignore_errors,).await
                );
                staging_permit = try_acquire_extract_staging_permit(manager, staging_weight);
            }
            let staging_permit = match staging_permit {
                Ok(permit) => permit,
                Err(error) if extract_options.ignore_errors => {
                    warn!(error = %error, "Archive object staging skipped due to ignore-errors");
                    continue;
                }
                Err(error) => extract_try!(Err::<OwnedSemaphorePermit, _>(error)),
            };

            if action == ExtractBatchAction::SerialBarrier {
                // Large and durable-quota members retain the legacy streaming
                // path. Await the owner inline so the producer never advances
                // the TAR while its Entry is alive. The complete commit and
                // notification aggregation move into that owner before ECStore
                // starts, so caller cancellation cannot interrupt a mutation
                // after its quorum commit point.
                let member_context = commit_context.clone();
                let owner_context = commit_context.clone();
                if is_dir {
                    drop(f);
                    extract_try!(
                        run_extract_outcomes_owner(
                            owner_context,
                            extract_options.ignore_errors,
                            Box::pin(async move {
                                vec![
                                    commit_extract_member(
                                        member_context,
                                        ExtractPreparedMember {
                                            archive_seq: extracted_entry_count,
                                            key: fpath,
                                            size,
                                            actual_size,
                                            body: std::io::Cursor::new(Vec::new()),
                                            write_plan,
                                            opts,
                                            table_data_plane_publication_guards,
                                            replication,
                                            producer_identity:
                                                rustfs_scanner::SegmentInvalidationProducerIdentity::DirectoryObject,
                                            staging_permit,
                                            member_permit,
                                        },
                                    )
                                    .await,
                                ]
                            })
                        )
                        .await
                    );
                } else {
                    extract_try!(
                        run_extract_outcomes_owner(
                            owner_context,
                            extract_options.ignore_errors,
                            Box::pin(async move {
                                vec![
                                    commit_extract_member(
                                        member_context,
                                        ExtractPreparedMember {
                                            archive_seq: extracted_entry_count,
                                            key: fpath,
                                            size,
                                            actual_size,
                                            body: f,
                                            write_plan,
                                            opts,
                                            table_data_plane_publication_guards,
                                            replication,
                                            producer_identity: rustfs_scanner::SegmentInvalidationProducerIdentity::PutObject,
                                            staging_permit,
                                            member_permit,
                                        },
                                    )
                                    .await,
                                ]
                            })
                        )
                        .await
                    );
                }
                continue;
            }

            let body = if is_dir {
                drop(f);
                ExtractStagedBody::empty()
            } else {
                extract_try!(stage_extract_member_body(&mut f, member_size).await)
            };
            batch_state.record(&fpath, staging_weight);
            batch.push(ExtractPreparedMember {
                archive_seq: extracted_entry_count,
                key: fpath,
                size,
                actual_size,
                body,
                write_plan,
                opts,
                table_data_plane_publication_guards,
                replication,
                producer_identity: if is_dir {
                    rustfs_scanner::SegmentInvalidationProducerIdentity::DirectoryObject
                } else {
                    rustfs_scanner::SegmentInvalidationProducerIdentity::PutObject
                },
                staging_permit,
                member_permit,
            });
        }
        extract_try!(flush_extract_batch(&mut batch, &mut batch_state, &commit_context, extract_options.ignore_errors,).await);

        warn!(
            "put object extract checksum_crc32={:?}, checksum_crc32c={:?}, checksum_sha1={:?}, checksum_sha256={:?}, checksum_crc64nvme={:?}",
            checksums.crc32, checksums.crc32c, checksums.sha1, checksums.sha256, checksums.crc64nvme,
        );

        drop(entries);
        let mut decoder = match ar.into_inner() {
            Ok(decoder) => decoder,
            Err(_) => {
                return Err(s3_error!(InvalidArgument, "Failed to finalize archive reader"));
            }
        };
        tokio::io::copy(&mut decoder, &mut tokio::io::sink())
            .await
            .map_err(map_extract_archive_error)?;
        let archive_etag = {
            let state = archive_upload_state
                .lock()
                .map_err(|_| S3Error::with_message(S3ErrorCode::InternalError, "Archive upload state lock was poisoned"))?;
            if !state.body_complete {
                return Err(S3Error::with_message(
                    S3ErrorCode::UnexpectedContent,
                    "Archive decoder did not consume the complete request body",
                ));
            }
            state.etag.clone()
        };
        // Keep decoder admission through body-complete validation, then release
        // it before response checksum and completion bookkeeping.
        drop(decoder);
        apply_trailing_checksums_native(checksum_algorithm.as_deref(), &trailing_headers, &mut checksums);

            let output = PutObjectWriteOutput {
                e_tag: archive_etag,
                checksum_crc32: checksums.crc32,
                checksum_crc32c: checksums.crc32c,
                checksum_sha1: checksums.sha1,
                checksum_sha256: checksums.sha256,
                checksum_crc64nvme: checksums.crc64nvme,
                ..Default::default()
            };
            Ok(output)
        }
        .await;
        let output = match extract_result {
            Ok(output) => output,
            Err(err) => {
                if let Some(recovered) = recovered_chunks.lock().ok().and_then(|mut guard| guard.take()) {
                    let remaining_archive_bytes = expected_archive_length.saturating_sub(recovered.bytes_consumed);
                    if should_drain_extract_body_on_early_error(&err, recovered.polled, remaining_archive_bytes) {
                        drain_extract_upload_chunks(recovered.chunks).await;
                    }
                }
                return Err(err);
            }
        };
        #[cfg(test)]
        super::super::storage_api::object_usecase::helper::pause_committed_mutation_for_test(&bucket).await;
        let result = Ok(output);
        let _ = helper.complete_owned(&result, http::StatusCode::OK, &HeaderMap::new());
        put_request_guard.finish_ok();
        result
        }
        .boxed()
    }
}

#[path = "extract/post_archive_preflight.rs"]
pub(super) mod post_archive_preflight;

#[cfg(test)]
#[path = "extract_tests.rs"]
mod tests;
