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

use crate::diagnostics::get::{
    GET_STAGE_READER_MMAP_ACCESS_CHECK, GET_STAGE_READER_MMAP_METADATA_LOOKUP, GET_STAGE_READER_MMAP_METADATA_VALIDATE,
    GET_STAGE_READER_MMAP_PATH_RESOLVE, GET_STAGE_READER_OPEN_MMAP_COPY_FALLBACK, GET_STAGE_READER_OPEN_MMAP_COPY_SUCCESS,
    GET_STAGE_READER_OPEN_STREAM, GET_STAGE_READER_STREAM_FIRST_READ, record_get_stage_duration_if_enabled,
};
#[cfg(unix)]
use crate::diagnostics::get::{
    GET_STAGE_READER_MMAP_BLOCKING_TASK, GET_STAGE_READER_MMAP_BLOCKING_WAIT, GET_STAGE_READER_MMAP_COPY_BUFFER,
    GET_STAGE_READER_MMAP_DIRECT_READ_COPY, GET_STAGE_READER_MMAP_FILE_OPEN, GET_STAGE_READER_MMAP_MAP,
};
#[cfg(feature = "hotpath")]
use crate::disk::FileWriter;
use crate::disk::{self, DiskAPI as _, DiskStore, FileReader, MmapCopyStageMetrics, error::DiskError};
use crate::erasure::coding::{BitrotReader, BitrotWriterWrapper, CustomWriter, ShardChunkRead};
use bytes::Bytes;
use rustfs_config::{
    DEFAULT_OBJECT_MMAP_READ_ENABLE, DEFAULT_OBJECT_MMAP_READ_MAX_LENGTH, ENV_OBJECT_MMAP_READ_ENABLE,
    ENV_OBJECT_MMAP_READ_MAX_LENGTH, ENV_OBJECT_ZERO_COPY_ENABLE,
};
use rustfs_rio::ChunkReaderBox;
use rustfs_utils::HashAlgorithm;
use std::future::Future;
use std::io::{self, Cursor};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};
use tracing::debug;

#[cfg(all(test, feature = "hotpath"))]
tokio::task_local! {
    static FORCE_MMAP_COPY_FAILURE_FOR_TEST: ();
}

/// A shard source for the bitrot reader.
///
/// `InMemory` keeps the `Bytes` concrete instead of erasing it behind
/// `dyn AsyncRead`, so `BitrotReader` can slice the `[hash][data]` block straight
/// out of the page-cache copy rather than copying it into a scratch buffer first
/// (rustfs/backlog#1159). A deferred source can do the same after it opens
/// an in-memory cursor. Other sources keep the streaming path.
pub enum ShardReader {
    InMemory(Cursor<Bytes>),
    Deferred(DeferredObjectReader),
    Chunked(ChunkReaderBox),
    Stream(Box<dyn AsyncRead + Send + Sync + Unpin>),
}

#[cfg(test)]
impl ShardReader {
    pub(crate) fn inline_bytes(&self) -> Option<&Bytes> {
        match self {
            Self::InMemory(cursor) => Some(cursor.get_ref()),
            Self::Chunked(_) | Self::Stream(_) | Self::Deferred(_) => None,
        }
    }
}

impl AsyncRead for ShardReader {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut tokio::io::ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            Self::InMemory(cursor) => Pin::new(cursor).poll_read(cx, buf),
            Self::Chunked(reader) => Pin::new(&mut **reader).poll_read(cx, buf),
            Self::Stream(reader) => Pin::new(reader).poll_read(cx, buf),
            Self::Deferred(reader) => Pin::new(reader).poll_read(cx, buf),
        }
    }
}

impl crate::erasure::coding::ShardSource for ShardReader {
    fn try_take_block(&mut self, n: usize) -> Option<Bytes> {
        match self {
            Self::InMemory(cursor) => cursor.try_take_block(n),
            Self::Chunked(_) | Self::Stream(_) | Self::Deferred(_) => None,
        }
    }

    fn poll_take_block(&mut self, cx: &mut Context<'_>, n: usize) -> Poll<io::Result<Option<Bytes>>> {
        match self {
            Self::Deferred(reader) => reader.poll_with(cx, |inner, _| Poll::Ready(Ok(inner.try_take_block(n)))),
            _ => Poll::Ready(Ok(self.try_take_block(n))),
        }
    }

    fn poll_read_chunk(self: Pin<&mut Self>, cx: &mut Context<'_>, max: usize) -> Poll<io::Result<ShardChunkRead>> {
        let Self::Chunked(reader) = self.get_mut() else {
            return Poll::Ready(Ok(ShardChunkRead::Unsupported));
        };
        match Pin::new(&mut **reader).poll_read_chunk(cx, max) {
            Poll::Ready(Ok(Some(chunk))) => Poll::Ready(Ok(ShardChunkRead::Chunk(chunk))),
            Poll::Ready(Ok(None)) => Poll::Ready(Ok(ShardChunkRead::Eof)),
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    }
}

type BoxedObjectReader = ShardReader;
type OpenObjectReaderFuture = Pin<Box<dyn Future<Output = disk::error::Result<Option<BoxedObjectReader>>> + Send>>;

#[derive(Clone, Copy)]
pub(crate) struct BitrotReaderStageMetrics {
    pub(crate) path: &'static str,
    pub(crate) reader_construction_stage: &'static str,
    pub(crate) file_open_stage: &'static str,
    pub(crate) bitrot_reader_init_stage: &'static str,
}

pub(crate) fn object_mmap_read_enabled() -> bool {
    rustfs_utils::get_env_bool_with_aliases(
        ENV_OBJECT_MMAP_READ_ENABLE,
        &[ENV_OBJECT_ZERO_COPY_ENABLE],
        DEFAULT_OBJECT_MMAP_READ_ENABLE,
    )
}

/// Mmap-copy read length cap. Cached: this is consulted on every shard open
/// and `std::env::var` takes a process-global lock. In test builds the env
/// var is read directly so `temp_env` overrides take effect.
pub(crate) fn object_mmap_read_max_length() -> usize {
    #[cfg(test)]
    {
        rustfs_utils::get_env_usize(ENV_OBJECT_MMAP_READ_MAX_LENGTH, DEFAULT_OBJECT_MMAP_READ_MAX_LENGTH)
    }
    #[cfg(not(test))]
    {
        static CACHED: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
        *CACHED.get_or_init(|| rustfs_utils::get_env_usize(ENV_OBJECT_MMAP_READ_MAX_LENGTH, DEFAULT_OBJECT_MMAP_READ_MAX_LENGTH))
    }
}

#[derive(Clone)]
struct BitrotReaderSource {
    inline_data: Option<Bytes>,
    disk: Option<DiskStore>,
    bucket: String,
    path: String,
    offset: usize,
    length: usize,
    small_shard: bool,
    use_mmap_read: bool,
    stage_metrics: Option<BitrotReaderStageMetrics>,
}

impl BitrotReaderSource {
    async fn open(self) -> disk::error::Result<Option<BoxedObjectReader>> {
        open_reader_source(
            self.inline_data,
            self.disk.as_ref(),
            &self.bucket,
            &self.path,
            self.offset,
            self.length,
            self.small_shard,
            self.use_mmap_read,
            self.stage_metrics.map(|metrics| metrics.path),
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn open_reader_source(
    inline_data: Option<Bytes>,
    disk: Option<&DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    small_shard: bool,
    use_mmap_read: bool,
    metrics_path: Option<&'static str>,
) -> disk::error::Result<Option<BoxedObjectReader>> {
    if let Some(data) = inline_data {
        #[cfg(test)]
        crate::set_disk::disk_call_counters::record_shard_open(path, true);
        let mut reader = Cursor::new(data);
        reader.set_position(u64::try_from(offset).map_err(|_| DiskError::FileCorrupt)?);
        Ok(Some(ShardReader::InMemory(reader)))
    } else if let Some(disk) = disk {
        #[cfg(test)]
        crate::set_disk::disk_call_counters::record_shard_open(path, false);
        let buffer_stream = small_shard && length >= MIN_BUFFERED_STREAM_BYTES;
        let reader = open_disk_reader(disk, bucket, path, offset, length, use_mmap_read, metrics_path).await?;
        let reader = if buffer_stream && matches!(reader, ShardReader::Stream(_)) && disk.is_local() {
            buffer_local_shard_stream(reader, length)?
        } else {
            reader
        };
        Ok(Some(reader))
    } else {
        Ok(None)
    }
}

const MIN_BUFFERED_STREAM_BYTES: usize = 1024 * 1024;

fn buffer_local_shard_stream(reader: ShardReader, length: usize) -> disk::error::Result<ShardReader> {
    if length < MIN_BUFFERED_STREAM_BYTES {
        return Ok(reader);
    }
    let ShardReader::Stream(reader) = reader else {
        return Ok(reader);
    };
    let limit = u64::try_from(length).map_err(|_| DiskError::FileCorrupt)?;
    if disk::has_resource_io_scope() {
        // ResourceFileReader reserves its buffer on demand. Prefetching here would
        // enlarge that reservation and allocate a second, unaccounted buffer.
        return Ok(ShardReader::Stream(Box::new(reader.take(limit))));
    }
    // Buffer long reads of small frames to avoid a blocking dispatch per frame.
    // Prefetch stays within the requested span, and each frame authenticates
    // when consumed by the bitrot reader.
    Ok(ShardReader::Stream(Box::new(tokio::io::BufReader::with_capacity(
        256 * 1024,
        reader.take(limit),
    ))))
}

struct FirstReadMetricsReader {
    inner: FileReader,
    metrics_path: &'static str,
    stage: &'static str,
    started_at: Option<Instant>,
    recorded: bool,
}

impl FirstReadMetricsReader {
    fn new(inner: FileReader, metrics_path: &'static str, stage: &'static str) -> Self {
        Self {
            inner,
            metrics_path,
            stage,
            started_at: None,
            recorded: false,
        }
    }
}

impl AsyncRead for FirstReadMetricsReader {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        if self.recorded {
            return Pin::new(&mut self.inner).poll_read(cx, buf);
        }

        let filled_before = buf.filled().len();
        if self.started_at.is_none() {
            self.started_at = Some(Instant::now());
        }

        match Pin::new(&mut self.inner).poll_read(cx, buf) {
            Poll::Ready(Ok(())) => {
                if buf.filled().len() > filled_before {
                    self.recorded = true;
                    record_get_stage_duration_if_enabled(self.metrics_path, self.stage, self.started_at.take());
                }
                Poll::Ready(Ok(()))
            }
            other => other,
        }
    }
}

/// A shard whose source opens on the first read, after any stripe advances.
pub struct DeferredObjectReader {
    state: Arc<Mutex<DeferredObjectReaderState>>,
}

enum DeferredObjectReaderState {
    Pending(Option<BitrotReaderSource>),
    Opening(OpenObjectReaderFuture),
    Ready(BoxedObjectReader),
    Failed,
}

impl DeferredObjectReader {
    fn new(source: BitrotReaderSource) -> Self {
        Self {
            state: Arc::new(Mutex::new(DeferredObjectReaderState::Pending(Some(source)))),
        }
    }

    fn stripe_handle(&self, stripe_stride: usize) -> DeferredReaderStripeHandle {
        DeferredReaderStripeHandle {
            state: Arc::clone(&self.state),
            stripe_stride,
            advanced: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        }
    }
}

/// Handle to a still-unopened [`DeferredObjectReader`] that can advance the
/// pending open offset by whole bitrot blocks (stripes) before the first read.
///
/// The GET lockstep decode reads only the data shards while the object is
/// healthy and keeps every parity slot as an unopened deferred reader. When a
/// data shard dies at stripe `k`, the decoder uses this handle to shift the
/// parity reader's pending open offset by `k` encoded blocks — the same
/// `bitrot_encoded_range` geometry used when the reader was created — so its
/// first read returns stripe `k` and the lockstep alignment invariant holds
/// (backlog#923; alignment rule from backlog#832).
///
/// `stripe_stride` is `shard_size + checksum_algo.size()` per full stripe.
/// For `hash_size == 0` (e.g. `HashAlgorithm::None`) this degrades to the
/// identity mapping `k * shard_size`, matching `bitrot_encoded_range`.
#[derive(Clone)]
pub(crate) struct DeferredReaderStripeHandle {
    state: Arc<Mutex<DeferredObjectReaderState>>,
    stripe_stride: usize,
    advanced: Arc<std::sync::atomic::AtomicUsize>,
}

impl DeferredReaderStripeHandle {
    pub(crate) fn integrity_position(&self) -> Arc<std::sync::atomic::AtomicUsize> {
        Arc::clone(&self.advanced)
    }

    /// Advance the pending source by `stripes` full stripes.
    ///
    /// Returns `false` when the reader has already been opened (or failed):
    /// its stream position is then unknown to the caller and it must not be
    /// engaged mid-object.
    pub(crate) fn advance_stripes(&self, stripes: usize) -> bool {
        if stripes == 0 {
            return true;
        }
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        match &mut *state {
            DeferredObjectReaderState::Pending(Some(source)) => {
                let Some(delta) = self.stripe_stride.checked_mul(stripes) else {
                    return false;
                };
                let Some(offset) = source.offset.checked_add(delta) else {
                    return false;
                };
                let Some(advanced) = self.advanced.load(std::sync::atomic::Ordering::Acquire).checked_add(stripes) else {
                    return false;
                };
                source.offset = offset;
                source.length = source.length.saturating_sub(delta);
                self.advanced.store(advanced, std::sync::atomic::Ordering::Release);
                true
            }
            _ => false,
        }
    }
}

impl AsyncRead for DeferredObjectReader {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.poll_with(cx, |reader, cx| Pin::new(reader).poll_read(cx, buf))
    }
}

impl DeferredObjectReader {
    fn poll_with<T>(
        &self,
        cx: &mut Context<'_>,
        read: impl FnOnce(&mut ShardReader, &mut Context<'_>) -> Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        loop {
            let mut state = match self.state.lock() {
                Ok(state) => state,
                Err(_) => return Poll::Ready(Err(io::Error::other("deferred bitrot reader state poisoned"))),
            };

            match &mut *state {
                DeferredObjectReaderState::Pending(source) => {
                    let Some(source) = source.take() else {
                        *state = DeferredObjectReaderState::Failed;
                        return Poll::Ready(Err(io::Error::other("deferred bitrot reader source missing")));
                    };
                    *state = DeferredObjectReaderState::Opening(Box::pin(source.open()));
                }
                DeferredObjectReaderState::Opening(open) => match open.as_mut().poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Ok(Some(reader))) => {
                        *state = DeferredObjectReaderState::Ready(reader);
                    }
                    Poll::Ready(Ok(None)) => {
                        *state = DeferredObjectReaderState::Failed;
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::NotFound,
                            "deferred bitrot reader source missing",
                        )));
                    }
                    Poll::Ready(Err(err)) => {
                        *state = DeferredObjectReaderState::Failed;
                        return Poll::Ready(Err(disk_error_to_io_error(err)));
                    }
                },
                DeferredObjectReaderState::Ready(reader) => return read(reader, cx),
                DeferredObjectReaderState::Failed => {
                    return Poll::Ready(Err(io::Error::other("deferred bitrot reader already failed")));
                }
            }
        }
    }
}

fn disk_error_to_io_error(err: DiskError) -> io::Error {
    // Keep the typed disk error attached to deferred-reader failures. The
    // decoder uses the marker to retire a stream that can no longer be
    // realigned, while quorum reduction still sees Timeout/NotFound instead
    // of an opaque `DiskError::Io` wrapper.
    crate::disk::error::terminal_read_error_to_io(err)
}

async fn open_disk_reader(
    disk: &DiskStore,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    use_mmap_read: bool,
    metrics_path: Option<&'static str>,
) -> disk::error::Result<ShardReader> {
    let metrics_path = metrics_path.filter(|_| rustfs_io_metrics::get_stage_metrics_enabled());
    let stage_metrics_enabled = metrics_path.is_some();

    // Preserve HTTP body ownership only on healthy remote reads. Instrumented
    // and local paths retain their existing AsyncRead wrappers.
    if use_mmap_read
        && !disk.is_local()
        && !stage_metrics_enabled
        && !cfg!(feature = "hotpath")
        && let Some(reader) = disk.read_file_stream_chunks(bucket, path, offset, length).await?
    {
        return Ok(ShardReader::Chunked(reader));
    }

    // Mmap-copy materializes the whole `offset..offset+length` range as one
    // owned allocation before any byte is served, and GET/heal shard reads
    // request the entire part span in one call. Over-cap reads (e.g. a huge
    // single-part object, rustfs#5123) take the bounded streaming path below.
    let use_mmap_copy = if use_mmap_read && disk.is_local() {
        let inflight_budget = crate::set_disk::read_budget::object_mmap_read_max_inflight_bytes();
        if inflight_budget == 0 || length > inflight_budget {
            rustfs_io_metrics::record_zero_copy_fallback("in_flight_read_budget_exceeded");
            false
        } else {
            let mmap_read_cap = object_mmap_read_max_length();
            let within_cap = length <= mmap_read_cap;
            if !within_cap {
                rustfs_io_metrics::record_zero_copy_fallback("read_length_exceeds_cap");
                debug!(
                    length,
                    mmap_read_cap,
                    path = %path,
                    "zero_copy_read_skipped_over_cap"
                );
            }
            within_cap
        }
    } else {
        false
    };

    if use_mmap_copy {
        let zero_copy_metrics_enabled = rustfs_io_metrics::metrics_enabled();
        let started = (stage_metrics_enabled || zero_copy_metrics_enabled).then(Instant::now);
        let mmap_metrics = metrics_path.map(|metrics_path| MmapCopyStageMetrics {
            path: metrics_path,
            access_check_stage: GET_STAGE_READER_MMAP_ACCESS_CHECK,
            path_resolve_stage: GET_STAGE_READER_MMAP_PATH_RESOLVE,
            metadata_lookup_stage: GET_STAGE_READER_MMAP_METADATA_LOOKUP,
            metadata_validate_stage: GET_STAGE_READER_MMAP_METADATA_VALIDATE,
            #[cfg(unix)]
            blocking_wait_stage: GET_STAGE_READER_MMAP_BLOCKING_WAIT,
            #[cfg(unix)]
            blocking_task_stage: GET_STAGE_READER_MMAP_BLOCKING_TASK,
            #[cfg(unix)]
            file_open_stage: GET_STAGE_READER_MMAP_FILE_OPEN,
            #[cfg(unix)]
            mmap_map_stage: GET_STAGE_READER_MMAP_MAP,
            #[cfg(unix)]
            mmap_copy_stage: GET_STAGE_READER_MMAP_COPY_BUFFER,
            #[cfg(unix)]
            direct_read_copy_stage: GET_STAGE_READER_MMAP_DIRECT_READ_COPY,
        });
        let mmap_result = {
            #[cfg(all(test, feature = "hotpath"))]
            if FORCE_MMAP_COPY_FAILURE_FOR_TEST.try_with(|_| ()).is_ok() {
                Err(DiskError::other("forced mmap-copy failure for test"))
            } else {
                disk.read_file_mmap_copy_with_metrics(bucket, path, offset, length, mmap_metrics)
                    .await
            }
            #[cfg(not(all(test, feature = "hotpath")))]
            {
                disk.read_file_mmap_copy_with_metrics(bucket, path, offset, length, mmap_metrics)
                    .await
            }
        };
        match mmap_result {
            Ok(bytes) => {
                if let Some(started) = started {
                    let elapsed_secs = started.elapsed().as_secs_f64();
                    if zero_copy_metrics_enabled {
                        rustfs_io_metrics::record_zero_copy_read(bytes.len(), elapsed_secs * 1000.0);
                    }
                    if let Some(metrics_path) = metrics_path {
                        rustfs_io_metrics::record_get_object_stage_duration(
                            metrics_path,
                            GET_STAGE_READER_OPEN_MMAP_COPY_SUCCESS,
                            elapsed_secs,
                        );
                    }
                }
                debug!(
                    size = bytes.len(),
                    path = %path,
                    "zero_copy_read_success"
                );

                return Ok(ShardReader::InMemory(Cursor::new(bytes)));
            }
            Err(err) => {
                if let Some(metrics_path) = metrics_path {
                    record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READER_OPEN_MMAP_COPY_FALLBACK, started);
                }
                let reason = format!("{err:?}");
                rustfs_io_metrics::record_zero_copy_fallback(&reason);
                debug!(
                    reason = %reason,
                    path = %path,
                    "zero_copy_fallback"
                );

                let stream_start = stage_metrics_enabled.then(Instant::now);
                let stream_result = disk.read_file_stream(bucket, path, offset, length).await;
                if let Some(metrics_path) = metrics_path {
                    record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READER_OPEN_STREAM, stream_start);
                }

                return match stream_result {
                    Ok(reader) => {
                        #[cfg(feature = "hotpath")]
                        let reader = instrument_raw_shard_reader(reader, disk.is_local());
                        Ok(wrap_first_read_metrics(reader, metrics_path))
                    }
                    Err(stream_err) if crate::set_disk::read_budget::is_in_flight_read_budget_exhausted(&err) => Err(stream_err),
                    Err(_) => Err(err),
                };
            }
        }
    }

    let stream_start = stage_metrics_enabled.then(Instant::now);
    let reader = disk.read_file_stream(bucket, path, offset, length).await?;
    #[cfg(feature = "hotpath")]
    let reader = instrument_raw_shard_reader(reader, disk.is_local());
    if let Some(metrics_path) = metrics_path {
        record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_READER_OPEN_STREAM, stream_start);
    }
    Ok(wrap_first_read_metrics(reader, metrics_path))
}

fn wrap_first_read_metrics(reader: FileReader, metrics_path: Option<&'static str>) -> ShardReader {
    if let Some(metrics_path) = metrics_path
        && rustfs_io_metrics::get_stage_metrics_enabled()
    {
        return ShardReader::Stream(Box::new(FirstReadMetricsReader::new(
            reader,
            metrics_path,
            GET_STAGE_READER_STREAM_FIRST_READ,
        )));
    }

    ShardReader::Stream(reader)
}

// The labels are deliberately fixed: object keys, disk paths, and remote hosts
// are all high-cardinality or sensitive and belong nowhere in a profiling report.
#[cfg(feature = "hotpath")]
const RAW_SHARD_READ_LOCAL_LABEL: &str = "EC raw shard read local";
#[cfg(feature = "hotpath")]
const RAW_SHARD_READ_REMOTE_LABEL: &str = "EC raw shard read remote";
#[cfg(feature = "hotpath")]
const RAW_SHARD_WRITE_LOCAL_LABEL: &str = "EC raw shard write local";
#[cfg(feature = "hotpath")]
const RAW_SHARD_WRITE_REMOTE_LABEL: &str = "EC raw shard write remote";

#[cfg(feature = "hotpath")]
fn instrument_raw_shard_reader(reader: FileReader, is_local: bool) -> FileReader {
    // `io!` aggregates by call site, so the local and remote branches must remain distinct.
    if is_local {
        Box::new(hotpath::io!(reader, label = RAW_SHARD_READ_LOCAL_LABEL))
    } else {
        Box::new(hotpath::io!(reader, label = RAW_SHARD_READ_REMOTE_LABEL))
    }
}

#[cfg(feature = "hotpath")]
fn instrument_raw_shard_writer(writer: FileWriter, is_local: bool) -> FileWriter {
    // `io!` aggregates by call site, so the local and remote branches must remain distinct.
    if is_local {
        Box::new(hotpath::io!(writer, label = RAW_SHARD_WRITE_LOCAL_LABEL))
    } else {
        Box::new(hotpath::io!(writer, label = RAW_SHARD_WRITE_REMOTE_LABEL))
    }
}

fn bitrot_encoded_range(offset: usize, length: usize, shard_size: usize, checksum_algo: HashAlgorithm) -> (usize, usize) {
    adjust_shard_read_params(offset, length, shard_size, &checksum_algo)
}

pub(crate) fn bitrot_encoded_range_with_frame_size(
    offset: usize,
    length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
) -> (usize, usize) {
    if frame_size == shard_size {
        return bitrot_encoded_range(offset, length, shard_size, checksum_algo);
    }

    // A frame-aligned range may begin inside a logical shard. Skip the hashes
    // in preceding logical shards as well as those before this frame.
    let frames_per_shard = shard_size.div_ceil(frame_size);
    let hash_size = checksum_algo.size();
    let logical_shards = offset / shard_size;
    let within_shard = offset % shard_size;
    let frame_index = within_shard / frame_size;
    let physical_offset = logical_shards * (shard_size + frames_per_shard * hash_size) + within_shard + frame_index * hash_size;
    let physical_length = length + length.div_ceil(frame_size) * hash_size;
    (physical_offset, physical_length)
}

/// Adjusts a raw (offset, length) pair to account for per-shard checksum overhead.
/// Returns (adjusted_offset, adjusted_length).
pub(crate) fn adjust_shard_read_params(
    offset: usize,
    length: usize,
    shard_size: usize,
    checksum_algo: &HashAlgorithm,
) -> (usize, usize) {
    let adj_len = length.div_ceil(shard_size) * checksum_algo.size() + length;
    let adj_off = offset.div_ceil(shard_size) * checksum_algo.size() + offset;
    (adj_off, adj_len)
}

/// Create a BitrotReader from either inline data or disk file stream
///
/// # Parameters
/// * `inline_data` - Optional inline data, if present, will use Cursor to read from memory
/// * `disk` - Optional disk reference for file stream reading
/// * `bucket` - Bucket name for file path
/// * `path` - File path within the bucket
/// * `offset` - Starting offset for reading
/// * `length` - Length to read
/// * `shard_size` - Shard size for erasure coding
/// * `checksum_algo` - Hash algorithm for bitrot verification
/// * `skip_verify` - If true, skip checksum verification
/// * `use_mmap_read` - If true, use mmap-copy read (mmap on Unix)
#[allow(clippy::too_many_arguments)]
pub async fn create_bitrot_reader(
    inline_data: Option<&[u8]>,
    disk: Option<&DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
) -> disk::error::Result<Option<BitrotReader<ShardReader>>> {
    create_bitrot_reader_with_stage_metrics(
        inline_data,
        disk,
        bucket,
        path,
        offset,
        length,
        shard_size,
        checksum_algo,
        skip_verify,
        use_mmap_read,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_bitrot_reader_with_stage_metrics(
    inline_data: Option<&[u8]>,
    disk: Option<&DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
    stage_metrics: Option<BitrotReaderStageMetrics>,
) -> disk::error::Result<Option<BitrotReader<ShardReader>>> {
    create_bitrot_reader_from_bytes_with_stage_metrics(
        inline_data.map(Bytes::copy_from_slice),
        disk,
        bucket,
        path,
        offset,
        length,
        shard_size,
        checksum_algo,
        skip_verify,
        use_mmap_read,
        stage_metrics,
    )
    .await
}

/// Create a BitrotReader from owned inline Bytes or a disk file stream.
///
/// Passing `Bytes` preserves the shared inline data buffer and avoids copying
/// shard payloads that are already owned by metadata.
#[allow(clippy::too_many_arguments)]
pub async fn create_bitrot_reader_from_bytes(
    inline_data: Option<Bytes>,
    disk: Option<&DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
) -> disk::error::Result<Option<BitrotReader<ShardReader>>> {
    create_bitrot_reader_from_bytes_with_stage_metrics(
        inline_data,
        disk,
        bucket,
        path,
        offset,
        length,
        shard_size,
        checksum_algo,
        skip_verify,
        use_mmap_read,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_bitrot_reader_from_bytes_with_stage_metrics(
    inline_data: Option<Bytes>,
    disk: Option<&DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
    stage_metrics: Option<BitrotReaderStageMetrics>,
) -> disk::error::Result<Option<BitrotReader<ShardReader>>> {
    create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics(
        inline_data,
        disk,
        bucket,
        path,
        offset,
        length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify,
        use_mmap_read,
        stage_metrics,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn create_bitrot_reader_from_bytes_with_frame_size_and_stage_metrics(
    inline_data: Option<Bytes>,
    disk: Option<&DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
    stage_metrics: Option<BitrotReaderStageMetrics>,
) -> disk::error::Result<Option<BitrotReader<ShardReader>>> {
    let stage_metrics = stage_metrics.filter(|_| rustfs_io_metrics::get_stage_metrics_enabled());
    let stage_metrics_enabled = stage_metrics.is_some();

    let reader_construction_start = stage_metrics_enabled.then(Instant::now);
    let (offset, length) = bitrot_encoded_range_with_frame_size(offset, length, shard_size, frame_size, checksum_algo.clone());
    if let Some(metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(metrics.path, metrics.reader_construction_stage, reader_construction_start);
    }

    let file_open_start = stage_metrics_enabled.then(Instant::now);
    let reader = open_reader_source(
        inline_data,
        disk,
        bucket,
        path,
        offset,
        length,
        shard_size != 0 && shard_size <= 128 * 1024,
        use_mmap_read,
        stage_metrics.map(|metrics| metrics.path),
    )
    .await?;
    if let Some(metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(metrics.path, metrics.file_open_stage, file_open_start);
    }

    let bitrot_reader_init_start = stage_metrics_enabled.then(Instant::now);
    let reader =
        reader.map(|reader| BitrotReader::new_with_frame_size(reader, shard_size, frame_size, checksum_algo, skip_verify));
    if let Some(metrics) = stage_metrics {
        record_get_stage_duration_if_enabled(metrics.path, metrics.bitrot_reader_init_stage, bitrot_reader_init_start);
    }

    Ok(reader)
}

#[allow(clippy::too_many_arguments)]
#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
pub fn create_deferred_bitrot_reader(
    inline_data: Option<Bytes>,
    disk: Option<DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
) -> BitrotReader<ShardReader> {
    create_deferred_bitrot_reader_with_stripe_handle(
        inline_data,
        disk,
        bucket,
        path,
        offset,
        length,
        shard_size,
        checksum_algo,
        skip_verify,
        use_mmap_read,
    )
    .0
}

/// Like [`create_deferred_bitrot_reader`], but also returns a
/// [`DeferredReaderStripeHandle`] that can realign the still-unopened reader
/// to a later stripe before its first read (backlog#923).
#[allow(clippy::too_many_arguments)]
pub(crate) fn create_deferred_bitrot_reader_with_stripe_handle(
    inline_data: Option<Bytes>,
    disk: Option<DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
) -> (BitrotReader<ShardReader>, DeferredReaderStripeHandle) {
    create_deferred_bitrot_reader_with_stripe_handle_and_frame_size(
        inline_data,
        disk,
        bucket,
        path,
        offset,
        length,
        shard_size,
        shard_size,
        checksum_algo,
        skip_verify,
        use_mmap_read,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn create_deferred_bitrot_reader_with_stripe_handle_and_frame_size(
    inline_data: Option<Bytes>,
    disk: Option<DiskStore>,
    bucket: &str,
    path: &str,
    offset: usize,
    length: usize,
    shard_size: usize,
    frame_size: usize,
    checksum_algo: HashAlgorithm,
    skip_verify: bool,
    use_mmap_read: bool,
) -> (BitrotReader<ShardReader>, DeferredReaderStripeHandle) {
    let frames_per_shard = shard_size.div_ceil(frame_size);
    let stripe_stride = shard_size + frames_per_shard * checksum_algo.size();
    let (offset, length) = bitrot_encoded_range_with_frame_size(offset, length, shard_size, frame_size, checksum_algo.clone());
    let inline_source = inline_data.is_some();
    let source = BitrotReaderSource {
        inline_data,
        disk,
        bucket: if inline_source { String::new() } else { bucket.to_string() },
        path: if inline_source { String::new() } else { path.to_string() },
        offset,
        length,
        small_shard: shard_size != 0 && shard_size <= 128 * 1024,
        use_mmap_read,
        stage_metrics: None,
    };

    let deferred = DeferredObjectReader::new(source);
    let handle = deferred.stripe_handle(stripe_stride);
    // A healthy read may still need a verification parity shard. Keep its
    // concrete source available for frame handoff without opening it early.
    let reader =
        BitrotReader::new_with_frame_size(ShardReader::Deferred(deferred), shard_size, frame_size, checksum_algo, skip_verify);
    (reader, handle)
}

/// Create a new BitrotWriterWrapper based on the provided parameters
///
/// # Parameters
/// - `is_inline_buffer`: If true, creates an in-memory buffer writer; if false, uses disk storage
/// - `disk`: Optional disk instance for file creation (used when is_inline_buffer is false)
/// - `shard_size`: Size of each shard for bitrot calculation
/// - `checksum_algo`: Hash algorithm to use for bitrot verification
/// - `volume`: Volume/bucket name for disk storage
/// - `path`: File path for disk storage
/// - `length`: Expected file length for disk storage
///
/// # Returns
/// A Result containing the BitrotWriterWrapper or an error
/// Size hint handed to `DiskAPI::create_file` for a bitrot-wrapped shard.
///
/// A known length is grown by one checksum per shard so the on-disk file size
/// matches what the bitrot writer emits. A negative length is the
/// unknown-size sentinel (`HashReader::SIZE_PRESERVE_LAYER`, used by SSE and
/// compression) and must be preserved: `RemoteDisk::create_file` forwards it
/// in the `put_file_stream` query, and the receiver only treats `size > 0` as
/// a fixed body length when locating the authenticated trailer. Clamping it
/// to `0` would claim an empty body and misframe the stream. `0` stays `0`
/// because a genuinely empty object still means an empty body.
fn bitrot_create_file_size(length: i64, shard_size: usize, checksum_algo: &HashAlgorithm) -> disk::error::Result<i64> {
    if length <= 0 {
        return Ok(length);
    }
    if shard_size == 0 {
        return Err(DiskError::other("bitrot shard size is zero"));
    }
    let payload = usize::try_from(length).map_err(|_| DiskError::other("bitrot shard length exceeds usize"))?;
    let framed = payload
        .div_ceil(shard_size)
        .checked_mul(checksum_algo.size())
        .and_then(|overhead| payload.checked_add(overhead))
        .ok_or_else(|| DiskError::other("bitrot framed length overflows"))?;
    i64::try_from(framed).map_err(|_| DiskError::other("bitrot framed length exceeds i64"))
}

pub async fn create_bitrot_writer(
    is_inline_buffer: bool,
    disk: Option<&DiskStore>,
    volume: &str,
    path: &str,
    length: i64,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
) -> disk::error::Result<BitrotWriterWrapper> {
    create_bitrot_writer_with_orig_volume(is_inline_buffer, disk, "", volume, path, length, shard_size, checksum_algo).await
}

#[allow(clippy::too_many_arguments)]
pub async fn create_bitrot_writer_with_orig_volume(
    is_inline_buffer: bool,
    disk: Option<&DiskStore>,
    origvolume: &str,
    volume: &str,
    path: &str,
    length: i64,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
) -> disk::error::Result<BitrotWriterWrapper> {
    create_bitrot_writer_with_orig_volume_and_cache_reclaim(
        is_inline_buffer,
        disk,
        origvolume,
        volume,
        path,
        length,
        shard_size,
        checksum_algo,
        false,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn create_bitrot_writer_with_orig_volume_and_cache_reclaim(
    is_inline_buffer: bool,
    disk: Option<&DiskStore>,
    origvolume: &str,
    volume: &str,
    path: &str,
    length: i64,
    shard_size: usize,
    checksum_algo: HashAlgorithm,
    reclaim_cache_on_close: bool,
) -> disk::error::Result<BitrotWriterWrapper> {
    let framed_length = bitrot_create_file_size(length, shard_size, &checksum_algo)?;
    let writer = if is_inline_buffer {
        if framed_length < 0 {
            CustomWriter::new_inline_buffer()
        } else {
            let limit = usize::try_from(framed_length).map_err(|_| DiskError::other("inline buffer limit exceeds usize"))?;
            CustomWriter::new_bounded_inline_buffer(limit)
        }
    } else if let Some(disk) = disk {
        let file = if reclaim_cache_on_close {
            disk.create_file_with_cache_reclaim(origvolume, volume, path, framed_length, true)
                .await?
        } else {
            disk.create_file(origvolume, volume, path, framed_length).await?
        };
        #[cfg(feature = "hotpath")]
        let file = instrument_raw_shard_writer(file, disk.is_local());
        CustomWriter::from_file_writer(file)
    } else {
        return Err(DiskError::DiskNotFound);
    };

    Ok(BitrotWriterWrapper::new(writer, shard_size, checksum_algo))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_rio::ChunkReader;
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct CountingWindowReader {
        source: Cursor<Vec<u8>>,
        reads: Arc<AtomicUsize>,
        bytes: Arc<AtomicUsize>,
    }

    impl AsyncRead for CountingWindowReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, out: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            let before = out.filled().len();
            let result = Pin::new(&mut self.source).poll_read(cx, out);
            self.reads.fetch_add(1, Ordering::Relaxed);
            self.bytes.fetch_add(out.filled().len() - before, Ordering::Relaxed);
            result
        }
    }

    #[tokio::test]
    async fn buffered_local_shard_stream_coalesces_reads_without_crossing_window() {
        const SHARD: usize = 32 * 1024;
        const TAIL: usize = 12_001;
        let algo = HashAlgorithm::HighwayHash256S;
        let data = vec![37; 37 * SHARD + TAIL];
        let mut encoded = Vec::new();
        {
            let mut writer = crate::erasure::coding::BitrotWriter::new(&mut encoded, SHARD, algo.clone());
            for chunk in data.chunks(SHARD) {
                writer.write(chunk).await.expect("encode full shards and short tail");
            }
        }
        let window = encoded.len();
        encoded.extend_from_slice(&vec![99; 100_000]);
        let reads = Arc::new(AtomicUsize::new(0));
        let bytes = Arc::new(AtomicUsize::new(0));
        let source = ShardReader::Stream(Box::new(CountingWindowReader {
            source: Cursor::new(encoded),
            reads: Arc::clone(&reads),
            bytes: Arc::clone(&bytes),
        }));
        let source = buffer_local_shard_stream(source, window).expect("buffer the exact local window");
        let mut reader = BitrotReader::new(source, SHARD, algo, false);
        let mut actual = Vec::new();
        for chunk in data.chunks(SHARD) {
            reader
                .read_appending(&mut actual, chunk.len())
                .await
                .expect("verify each buffered shard");
        }
        assert_eq!(actual, data);
        assert_eq!(
            bytes.load(Ordering::Relaxed),
            window,
            "prefetch must not consume the sentinel beyond the window"
        );
        assert_eq!(
            reads.load(Ordering::Relaxed),
            5,
            "thirty-eight logical reads should share five bounded source reads"
        );
        let mut extra = vec![0; 1];
        assert_eq!(
            reader.read(&mut extra).await.expect_err("window ended").kind(),
            io::ErrorKind::UnexpectedEof
        );
        assert_eq!(bytes.load(Ordering::Relaxed), window);
    }

    #[tokio::test]
    async fn buffered_local_shard_stream_still_rejects_corrupt_prefetched_frame() {
        const SHARD: usize = 32 * 1024;
        let algo = HashAlgorithm::HighwayHash256S;
        let payload = vec![73; SHARD];
        let mut encoded = Vec::new();
        {
            let mut writer = crate::erasure::coding::BitrotWriter::new(&mut encoded, SHARD, algo.clone());
            for _ in 0..33 {
                writer.write(&payload).await.expect("encode fixture shards");
            }
        }
        encoded[SHARD + algo.size() + algo.size() + 7] ^= 1;
        let window = encoded.len();
        let reads = Arc::new(AtomicUsize::new(0));
        let bytes = Arc::new(AtomicUsize::new(0));
        let source = buffer_local_shard_stream(
            ShardReader::Stream(Box::new(CountingWindowReader {
                source: Cursor::new(encoded),
                reads: Arc::clone(&reads),
                bytes: Arc::clone(&bytes),
            })),
            window,
        )
        .expect("buffer corruption fixture");
        let mut reader = BitrotReader::new(source, SHARD, algo, false);
        let mut output = vec![0xa5; SHARD];
        reader.read(&mut output).await.expect("first frame is valid");
        assert_eq!(output, payload);
        assert_eq!(reads.load(Ordering::Relaxed), 1);
        assert_eq!(
            bytes.load(Ordering::Relaxed),
            256 * 1024,
            "long stream must prefetch the corrupt second frame"
        );
        output.fill(0xa5);
        assert_eq!(
            reader
                .read(&mut output)
                .await
                .expect_err("corrupt second frame must fail")
                .kind(),
            io::ErrorKind::InvalidData
        );
        assert!(
            output.iter().all(|byte| *byte == 0xa5),
            "corrupt prefetched data must not escape verification"
        );
        assert_eq!(
            reads.load(Ordering::Relaxed),
            1,
            "corrupt prefetched frame must fail without another source read"
        );
    }

    #[tokio::test]
    async fn buffered_local_shard_stream_keeps_short_range_reads_direct() {
        const BLOCK: usize = 256 * 1024;
        const SHARD: usize = BLOCK / 2;
        let algo = HashAlgorithm::HighwayHash256S;
        // A short stream may be consumed only in part before cancellation.
        let logical_window = 5 * SHARD;
        let (_, wire_window) = adjust_shard_read_params(0, logical_window, SHARD, &algo);
        let payload = vec![73; SHARD];
        let mut encoded = Vec::new();
        {
            let mut writer = crate::erasure::coding::BitrotWriter::new(&mut encoded, SHARD, algo.clone());
            for _ in 0..4 {
                writer.write(&payload).await.expect("encode requested range frames");
            }
            writer.write(&vec![99; SHARD]).await.expect("encode unread tail frame");
        }
        assert_eq!(encoded.len(), wire_window);
        let reads = Arc::new(AtomicUsize::new(0));
        let bytes = Arc::new(AtomicUsize::new(0));
        let source = buffer_local_shard_stream(
            ShardReader::Stream(Box::new(CountingWindowReader {
                source: Cursor::new(encoded),
                reads: Arc::clone(&reads),
                bytes: Arc::clone(&bytes),
            })),
            wire_window,
        )
        .expect("open short range stream");
        let mut reader = BitrotReader::new(source, SHARD, algo.clone(), false);
        let mut output = Vec::new();
        for _ in 0..4 {
            reader
                .read_appending(&mut output, SHARD)
                .await
                .expect("read and authenticate requested frame");
        }
        assert_eq!(output, payload.repeat(4));
        assert_eq!(
            bytes.load(Ordering::Relaxed),
            4 * (SHARD + algo.size()),
            "four decoded frames must not prefetch the unrequested fifth frame"
        );
        assert_eq!(
            reads.load(Ordering::Relaxed),
            4,
            "short range should retain direct per-frame source reads"
        );
    }

    #[test]
    fn bitrot_create_file_size_grows_known_length_by_checksums() {
        // 10 bytes over 4-byte shards = 3 frames with a 32-byte prefix each.
        assert_eq!(
            bitrot_create_file_size(10, 4, &HashAlgorithm::HighwayHash256).expect("known frame size"),
            10 + 3 * 32
        );
        assert_eq!(bitrot_create_file_size(10, 4, &HashAlgorithm::None).expect("unhashed frame size"), 10);
    }

    #[test]
    fn bitrot_create_file_size_keeps_empty_and_unknown_distinct() {
        assert_eq!(
            bitrot_create_file_size(0, 4, &HashAlgorithm::HighwayHash256).expect("empty frame size"),
            0
        );
        // SSE/compression streams advertise SIZE_PRESERVE_LAYER (-1); the remote
        // put_file_stream receiver relies on a non-positive size to parse the auth
        // trailer from the stream tail, so the sentinel must survive untouched.
        assert_eq!(
            bitrot_create_file_size(rustfs_rio::HashReader::SIZE_PRESERVE_LAYER, 4, &HashAlgorithm::HighwayHash256)
                .expect("unknown length sentinel"),
            rustfs_rio::HashReader::SIZE_PRESERVE_LAYER
        );
    }

    #[test]
    fn bitrot_create_file_size_rejects_invalid_geometry_and_overflow() {
        assert!(bitrot_create_file_size(1, 0, &HashAlgorithm::HighwayHash256S).is_err());
        assert!(bitrot_create_file_size(i64::MAX, 1, &HashAlgorithm::HighwayHash256S).is_err());
        assert_eq!(
            bitrot_create_file_size(-7, 0, &HashAlgorithm::HighwayHash256S).expect("negative sentinel"),
            -7
        );
        assert_eq!(bitrot_create_file_size(0, 0, &HashAlgorithm::HighwayHash256S).expect("empty body"), 0);
    }

    struct TestChunkReader {
        chunks: VecDeque<Bytes>,
    }

    impl TestChunkReader {
        fn new(bytes: Bytes, fragment_sizes: &[usize]) -> Self {
            let mut chunks = VecDeque::new();
            let mut offset = 0;
            for &size in fragment_sizes {
                let end = (offset + size).min(bytes.len());
                if offset < end {
                    chunks.push_back(bytes.slice(offset..end));
                }
                offset = end;
            }
            if offset < bytes.len() {
                chunks.push_back(bytes.slice(offset..));
            }
            Self { chunks }
        }
    }

    impl AsyncRead for TestChunkReader {
        fn poll_read(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Err(io::Error::other("test chunk reader must use chunk handoff")))
        }
    }

    impl ChunkReader for TestChunkReader {
        fn poll_read_chunk(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, max: usize) -> Poll<io::Result<Option<Bytes>>> {
            let Some(mut chunk) = self.chunks.pop_front() else {
                return Poll::Ready(Ok(None));
            };
            let take = chunk.len().min(max);
            if take < chunk.len() {
                self.chunks.push_front(chunk.split_off(take));
            }
            chunk.truncate(take);
            Poll::Ready(Ok(Some(chunk)))
        }
    }

    #[cfg(feature = "hotpath")]
    use crate::cluster::rpc::RemoteDisk;
    #[cfg(feature = "hotpath")]
    use crate::cluster::rpc::internode_data_transport::{
        InternodeDataTransport, InternodeDataTransportCapabilities, ReadStreamRequest, WalkDirStreamRequest, WriteStreamRequest,
    };
    #[cfg(feature = "hotpath")]
    use crate::disk::{Disk, DiskOption, error::Result};

    #[cfg(feature = "hotpath")]
    #[derive(Debug, Clone, Default)]
    struct TestRemoteDataTransport {
        bytes: Arc<Mutex<Vec<u8>>>,
        write_error: Option<io::ErrorKind>,
    }

    #[cfg(feature = "hotpath")]
    impl TestRemoteDataTransport {
        fn with_write_error(kind: io::ErrorKind) -> Self {
            Self {
                bytes: Arc::default(),
                write_error: Some(kind),
            }
        }

        fn bytes(&self) -> Vec<u8> {
            self.bytes
                .lock()
                .expect("test remote transport bytes lock should not be poisoned")
                .clone()
        }
    }

    #[cfg(feature = "hotpath")]
    #[derive(Debug)]
    struct TestRemoteWriter {
        bytes: Arc<Mutex<Vec<u8>>>,
        write_error: Option<io::ErrorKind>,
    }

    #[cfg(feature = "hotpath")]
    impl tokio::io::AsyncWrite for TestRemoteWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
            if let Some(kind) = self.write_error {
                return Poll::Ready(Err(io::Error::from(kind)));
            }
            self.bytes
                .lock()
                .expect("test remote transport bytes lock should not be poisoned")
                .extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[cfg(feature = "hotpath")]
    #[async_trait::async_trait]
    impl InternodeDataTransport for TestRemoteDataTransport {
        async fn open_read(&self, _request: ReadStreamRequest) -> Result<FileReader> {
            Ok(Box::new(Cursor::new(self.bytes())))
        }

        async fn open_write(&self, _request: WriteStreamRequest) -> Result<FileWriter> {
            Ok(Box::new(TestRemoteWriter {
                bytes: Arc::clone(&self.bytes),
                write_error: self.write_error,
            }))
        }

        async fn open_walk_dir(&self, _request: WalkDirStreamRequest) -> Result<FileReader> {
            panic!("open_walk_dir must not be used by the raw shard I/O test")
        }

        fn name(&self) -> &'static str {
            "bitrot-test-remote"
        }

        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    async fn local_test_disk() -> (DiskStore, tempfile::TempDir) {
        use crate::disk::endpoint::Endpoint;
        use crate::disk::{DiskOption, new_disk};

        let dir = tempfile::tempdir().expect("tempdir should be created");
        let mut endpoint =
            Endpoint::try_from(dir.path().to_str().expect("tempdir path should be utf8")).expect("endpoint should parse");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("local disk should be created");

        (disk, dir)
    }

    #[tokio::test]
    async fn resource_scoped_local_shard_reads_on_demand_within_its_window() {
        use crate::disk::{BackgroundMemoryBudget, test_resource_units, with_optional_resource_unit};

        let (disk, _dir) = local_test_disk().await;
        let window = MIN_BUFFERED_STREAM_BYTES;
        disk.make_volume("test-bucket").await.expect("create volume");
        disk.write_all("test-bucket", "obj/shard", Bytes::from(vec![37; window + 1]))
            .await
            .expect("write shard with a byte beyond the window");
        let budget = BackgroundMemoryBudget::new();
        budget.set_sampled_limit(128 * 1024, std::time::Duration::from_secs(60));
        let (resources, _) = test_resource_units(1);
        let mut reader = with_optional_resource_unit(
            Some(resources.with_memory_budget(budget.clone())),
            open_reader_source(None, Some(&disk), "test-bucket", "obj/shard", 0, window, true, false, None),
        )
        .await
        .expect("open resource-scoped shard")
        .expect("local reader");
        let mut chunk = [0u8; 8192];
        let mut total = 0;
        loop {
            let n = reader.read(&mut chunk).await.expect("read without a 256 KiB prefetch grant");
            if n == 0 {
                break;
            }
            assert!(chunk[..n].iter().all(|&byte| byte == 37));
            total += n;
        }
        assert_eq!(total, window);
        drop(reader);
        assert_eq!(budget.snapshot().used, 0);
    }

    #[tokio::test]
    async fn deferred_local_opener_applies_buffer_gate_to_current_window() {
        use tokio::io::AsyncReadExt;

        const SHARD: usize = 128 * 1024;
        const WINDOW: usize = 1024 * 1024;
        let (disk, _dir) = local_test_disk().await;
        let payload: Vec<_> = (0u8..=250).cycle().take(2 * WINDOW + 1).collect();
        disk.make_volume("test-bucket").await.expect("create test volume");
        disk.write_all("test-bucket", "obj/buffer-gate", Bytes::from(payload.clone()))
            .await
            .expect("write source with bytes beyond every requested window");
        for (shard_size, length, advance, expected_end) in [
            (SHARD, WINDOW, 0, WINDOW),
            (SHARD + 1, WINDOW, 0, payload.len()),
            (SHARD, WINDOW + SHARD, 1, WINDOW + SHARD),
            (SHARD, WINDOW, 1, payload.len()),
        ] {
            let (_reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
                None,
                Some(disk.clone()),
                "test-bucket",
                "obj/buffer-gate",
                0,
                length,
                shard_size,
                HashAlgorithm::None,
                false,
                false,
            );
            assert!(handle.advance_stripes(advance), "advance the unopened source");
            let source = {
                let mut state = handle.state.lock().expect("lock pending reader state");
                let DeferredObjectReaderState::Pending(source) = &mut *state else {
                    panic!("advancing stripes must leave the source unopened");
                };
                source.take().expect("pending source must be available")
            };
            let mut source = source
                .open()
                .await
                .expect("open advanced local source")
                .expect("disk source must produce a reader");
            let mut actual = Vec::new();
            source.read_to_end(&mut actual).await.expect("read the opened source");
            // Unbuffered local streams expose the file remainder; buffered streams
            // must stop at the current encoded window, including after an advance.
            assert_eq!(
                actual.as_slice(),
                &payload[advance * shard_size..expected_end],
                "wrong buffering boundary for shard {shard_size}, advance {advance}"
            );
        }
    }

    #[cfg(feature = "hotpath")]
    async fn remote_test_disk(transport: TestRemoteDataTransport) -> (DiskStore, TestRemoteDataTransport) {
        use crate::disk::endpoint::Endpoint;

        let endpoint = Endpoint {
            url: url::Url::parse("http://remote-node:9000/data/rustfs0").expect("test remote endpoint should parse"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: 0,
        };
        let remote = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(transport.clone()),
        )
        .await
        .expect("test remote disk should be created");

        (Arc::new(Disk::Remote(Box::new(remote))), transport)
    }

    async fn round_trip_disk_bitrot(disk: &DiskStore, bucket: &str, path: &str, payload: &[u8], shard_size: usize) -> Vec<u8> {
        disk.make_volume(bucket).await.expect("volume should be created");
        let mut writer = create_bitrot_writer(
            false,
            Some(disk),
            bucket,
            path,
            i64::try_from(payload.len()).expect("test payload length should fit i64"),
            shard_size,
            HashAlgorithm::None,
        )
        .await
        .expect("disk bitrot writer should open the raw shard file");
        for chunk in payload.chunks(shard_size) {
            writer
                .write(chunk)
                .await
                .expect("disk bitrot writer should preserve each shard block");
        }
        writer.shutdown().await.expect("disk bitrot writer should close cleanly");

        let mut reader = create_bitrot_reader(
            None,
            Some(disk),
            bucket,
            path,
            0,
            payload.len(),
            shard_size,
            HashAlgorithm::None,
            false,
            false,
        )
        .await
        .expect("disk bitrot reader should open the raw shard file")
        .expect("disk bitrot reader should exist");
        let mut actual = Vec::with_capacity(payload.len());
        while actual.len() < payload.len() {
            let remaining = payload.len() - actual.len();
            let mut chunk = vec![0; remaining.min(shard_size)];
            let read = reader
                .read(&mut chunk)
                .await
                .expect("disk bitrot reader should return the complete shard body");
            assert!(read > 0, "disk bitrot reader must not end before the expected shard body is complete");
            actual.extend_from_slice(&chunk[..read]);
        }

        actual
    }

    #[test]
    fn object_mmap_read_enabled_accepts_legacy_zero_copy_alias() {
        temp_env::with_vars(
            [
                (ENV_OBJECT_MMAP_READ_ENABLE, None::<&str>),
                (ENV_OBJECT_ZERO_COPY_ENABLE, Some("false")),
            ],
            || {
                assert!(!object_mmap_read_enabled());
            },
        );
    }

    #[test]
    fn object_mmap_read_enabled_prefers_canonical_env() {
        temp_env::with_vars(
            [
                (ENV_OBJECT_MMAP_READ_ENABLE, Some("true")),
                (ENV_OBJECT_ZERO_COPY_ENABLE, Some("false")),
            ],
            || {
                assert!(object_mmap_read_enabled());
            },
        );
    }

    #[cfg(feature = "hotpath")]
    #[test]
    fn raw_shard_io_wrappers_report_fixed_labels_and_preserve_bytes() {
        const CHILD_ENV: &str = "RUSTFS_HOTPATH_RAW_SHARD_IO_TEST_CHILD";
        if std::env::var_os(CHILD_ENV).is_none() {
            let status = std::process::Command::new(std::env::current_exe().expect("test executable path should be available"))
                .arg("--exact")
                .arg("io_support::bitrot::tests::raw_shard_io_wrappers_report_fixed_labels_and_preserve_bytes")
                .arg("--nocapture")
                .env(CHILD_ENV, "1")
                .status()
                .expect("isolated HotPath I/O test process should start");
            assert!(status.success(), "isolated HotPath I/O test process should pass");
            return;
        }

        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime should be created")
            .block_on(raw_shard_io_wrappers_report_fixed_labels_and_preserve_bytes_in_isolated_process());
    }

    #[cfg(feature = "hotpath")]
    async fn raw_shard_io_wrappers_report_fixed_labels_and_preserve_bytes_in_isolated_process() {
        use hotpath::{Format, HotpathGuardBuilder, Section};
        use tokio::io::AsyncReadExt;

        let report_dir = tempfile::tempdir().expect("report tempdir should be created");
        let report_path = report_dir.path().join("hotpath-io.json");
        let guard = HotpathGuardBuilder::new("raw_shard_io_test")
            .format(Format::Json)
            .output_path(&report_path)
            .sections(vec![Section::Io])
            .build();

        let (disk, _dir) = local_test_disk().await;
        let bucket = "test-bucket";
        let path = "obj/hotpath-part.1";
        let payload = b"local shard bytes";
        let shard_size = 4;
        let local_read = round_trip_disk_bitrot(&disk, bucket, path, payload, shard_size).await;
        assert_eq!(local_read, payload, "local raw shard I/O instrumentation must not alter stored bytes");

        let fallback_path = "obj/hotpath-mmap-fallback-part.1";
        let fallback_payload = b"mmap fallback shard bytes";
        disk.write_all("test-bucket", fallback_path, Bytes::from_static(fallback_payload))
            .await
            .expect("fallback shard file should be written");
        let mut fallback_reader = FORCE_MMAP_COPY_FAILURE_FOR_TEST
            .scope((), open_disk_reader(&disk, bucket, fallback_path, 0, fallback_payload.len(), true, None))
            .await
            .expect("mmap-copy failure should fall back to a raw shard stream");
        assert!(
            matches!(fallback_reader, ShardReader::Stream(_)),
            "forced mmap-copy failure must use the streaming fallback"
        );
        let mut fallback_read = Vec::new();
        fallback_reader
            .read_to_end(&mut fallback_read)
            .await
            .expect("mmap-copy fallback stream should preserve bytes");
        assert_eq!(fallback_read, fallback_payload);

        let (remote_disk, remote_transport) = remote_test_disk(TestRemoteDataTransport::default()).await;
        let remote_payload = b"remote shard bytes";
        let mut remote_writer = create_bitrot_writer(
            false,
            Some(&remote_disk),
            bucket,
            "obj/hotpath-remote-part.1",
            i64::try_from(remote_payload.len()).expect("remote payload length should fit i64"),
            shard_size,
            HashAlgorithm::None,
        )
        .await
        .expect("remote bitrot writer should use the production raw writer path");
        for chunk in remote_payload.chunks(shard_size) {
            remote_writer
                .write(chunk)
                .await
                .expect("remote bitrot writer should preserve bytes");
        }
        remote_writer
            .shutdown()
            .await
            .expect("remote bitrot writer should close cleanly");
        assert_eq!(remote_transport.bytes(), remote_payload);

        let mut reader = create_bitrot_reader(
            None,
            Some(&remote_disk),
            bucket,
            "obj/hotpath-remote-part.1",
            0,
            remote_payload.len(),
            shard_size,
            HashAlgorithm::None,
            false,
            true,
        )
        .await
        .expect("remote bitrot reader should use the production raw reader path")
        .expect("remote bitrot reader should exist");
        let mut remote_read = Vec::with_capacity(remote_payload.len());
        while remote_read.len() < remote_payload.len() {
            let remaining = remote_payload.len() - remote_read.len();
            let mut chunk = vec![0; remaining.min(shard_size)];
            let read = reader
                .read(&mut chunk)
                .await
                .expect("remote bitrot reader should preserve bytes");
            assert!(read > 0, "remote bitrot reader must not end before the expected shard body is complete");
            remote_read.extend_from_slice(&chunk[..read]);
        }
        assert_eq!(remote_read, remote_payload);

        let (failing_remote_disk, _) = remote_test_disk(TestRemoteDataTransport::with_write_error(io::ErrorKind::Other)).await;
        let mut failing_writer = create_bitrot_writer(
            false,
            Some(&failing_remote_disk),
            bucket,
            "obj/hotpath-remote-write-error-part.1",
            4,
            shard_size,
            HashAlgorithm::None,
        )
        .await
        .expect("failing remote bitrot writer should open before its first write");
        let write_error = failing_writer
            .write(b"fail")
            .await
            .expect_err("raw shard writer failures must remain visible through the bitrot writer");
        assert_eq!(write_error.kind(), io::ErrorKind::Other);

        let (would_block_remote_disk, _) =
            remote_test_disk(TestRemoteDataTransport::with_write_error(io::ErrorKind::WouldBlock)).await;
        let mut would_block_writer = create_bitrot_writer(
            false,
            Some(&would_block_remote_disk),
            bucket,
            "obj/hotpath-remote-write-would-block-part.1",
            4,
            shard_size,
            HashAlgorithm::None,
        )
        .await
        .expect("would-block remote bitrot writer should open before its first write");
        let would_block = would_block_writer
            .write(b"wait")
            .await
            .expect_err("would-block must remain visible to the caller");
        assert_eq!(would_block.kind(), io::ErrorKind::WouldBlock);

        drop(guard);
        let report = std::fs::read_to_string(&report_path).expect("HotPath I/O report should be written");
        let report: serde_json::Value = serde_json::from_str(&report).expect("HotPath I/O report should be valid JSON");
        let entries = report["io"]["data"]
            .as_array()
            .expect("HotPath I/O report should include data rows");
        let io_bytes = |label: &str, direction: &str| {
            let byte_count: u64 = entries
                .iter()
                .filter(|entry| entry["label"].as_str().is_some_and(|entry_label| entry_label == label))
                .filter_map(|entry| entry[direction]["bytes"].as_u64())
                .sum();
            assert!(byte_count > 0, "report must include fixed label {label}");
            byte_count
        };
        let io_errors = |label: &str, direction: &str| {
            entries
                .iter()
                .filter(|entry| entry["label"].as_str().is_some_and(|entry_label| entry_label == label))
                .filter_map(|entry| entry[direction]["errors"].as_u64())
                .sum::<u64>()
        };
        let payload_len = u64::try_from(payload.len()).expect("test payload length should fit u64");
        assert_eq!(
            io_bytes(RAW_SHARD_READ_LOCAL_LABEL, "read"),
            payload_len + u64::try_from(fallback_payload.len()).expect("fallback payload length should fit u64")
        );
        assert_eq!(io_bytes(RAW_SHARD_WRITE_LOCAL_LABEL, "write"), payload_len);
        assert_eq!(
            io_bytes(RAW_SHARD_READ_REMOTE_LABEL, "read"),
            u64::try_from(remote_payload.len()).expect("remote payload length should fit u64")
        );
        assert_eq!(
            io_bytes(RAW_SHARD_WRITE_REMOTE_LABEL, "write"),
            u64::try_from(remote_payload.len()).expect("remote payload length should fit u64")
        );
        assert_eq!(
            io_errors(RAW_SHARD_WRITE_REMOTE_LABEL, "write"),
            1,
            "the wrapper must record the real remote writer failure without changing it, while excluding WouldBlock"
        );
        for label in [
            RAW_SHARD_READ_LOCAL_LABEL,
            RAW_SHARD_READ_REMOTE_LABEL,
            RAW_SHARD_WRITE_LOCAL_LABEL,
            RAW_SHARD_WRITE_REMOTE_LABEL,
        ] {
            assert!(
                !label.contains(['/', ':', '?', '@']),
                "raw shard I/O labels must not carry a path, host, query, or credential delimiter: {label}"
            );
        }
    }

    #[test]
    fn object_mmap_read_max_length_defaults_and_env_override() {
        temp_env::with_var(ENV_OBJECT_MMAP_READ_MAX_LENGTH, None::<&str>, || {
            assert_eq!(object_mmap_read_max_length(), DEFAULT_OBJECT_MMAP_READ_MAX_LENGTH);
        });
        temp_env::with_var(ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("1024"), || {
            assert_eq!(object_mmap_read_max_length(), 1024);
        });
        temp_env::with_var(ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("0"), || {
            assert_eq!(object_mmap_read_max_length(), 0);
        });
    }

    #[test]
    fn open_disk_reader_mmap_copy_records_only_enabled_metrics() {
        use crate::test_metrics::CapturingRecorder;

        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("mmap-copy metrics runtime");
        let (disk, _dir) = runtime.block_on(local_test_disk());
        runtime.block_on(async {
            disk.make_volume("test-bucket").await.expect("create test volume");
            disk.write_all("test-bucket", "obj/part.1", Bytes::from_static(b"payload"))
                .await
                .expect("write test shard");
        });

        let previous_metrics = rustfs_io_metrics::metrics_enabled();
        let previous_stage = rustfs_io_metrics::get_stage_metrics_enabled();
        let previous_summary = rustfs_io_metrics::get_stage_local_summary_enabled();
        for (metrics, stage) in [(false, false), (false, true), (true, false), (true, true)] {
            let recorder = CapturingRecorder::default();
            rustfs_io_metrics::set_metrics_enabled(metrics);
            rustfs_io_metrics::set_get_stage_metrics_enabled(stage);
            rustfs_io_metrics::set_get_stage_local_summary_enabled(false);
            let reader = metrics::with_local_recorder(&recorder, || {
                runtime.block_on(open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, 7, true, Some("test_mmap")))
            });
            rustfs_io_metrics::set_get_stage_local_summary_enabled(previous_summary);
            rustfs_io_metrics::set_get_stage_metrics_enabled(previous_stage);
            rustfs_io_metrics::set_metrics_enabled(previous_metrics);

            assert!(matches!(reader.expect("open test shard"), ShardReader::InMemory(_)));
            let general = recorder.histogram_values("rustfs_zero_copy_read_duration_ms", &[]);
            assert_eq!(general.len(), usize::from(metrics) * if cfg!(unix) { 2 } else { 1 });
            let stages = recorder.histogram_values(
                "rustfs_io_get_object_stage_duration_seconds",
                &[("path", "test_mmap"), ("stage", GET_STAGE_READER_OPEN_MMAP_COPY_SUCCESS)],
            );
            assert_eq!(stages.len(), usize::from(stage));
        }
    }

    // rustfs#5123: whole-part shard reads of large single-part objects must not
    // be materialized in memory by the mmap-copy path; over-cap reads stream.
    #[tokio::test]
    async fn open_disk_reader_streams_when_length_exceeds_mmap_cap() {
        use tokio::io::AsyncReadExt;

        let (disk, _dir) = local_test_disk().await;

        let payload = vec![7u8; 4096];
        disk.make_volume("test-bucket").await.expect("volume should be created");
        disk.write_all("test-bucket", "obj/part.1", Bytes::from(payload.clone()))
            .await
            .expect("shard file should be written");

        temp_env::async_with_vars([(ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("1024"))], async {
            let over_cap = open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, payload.len(), true, None)
                .await
                .expect("over-cap read should open");
            assert!(
                matches!(over_cap, ShardReader::Stream(_)),
                "read longer than the mmap cap must take the streaming path"
            );
            let mut over_cap = over_cap;
            let mut streamed = Vec::new();
            over_cap
                .read_to_end(&mut streamed)
                .await
                .expect("streaming fallback should read the range");
            assert_eq!(streamed, payload, "streaming fallback must return the same bytes");

            let under_cap = open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, 512, true, None)
                .await
                .expect("under-cap read should open");
            assert!(
                matches!(under_cap, ShardReader::InMemory(_)),
                "read within the mmap cap keeps the mmap-copy fast path"
            );

            let at_cap = open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, 1024, true, None)
                .await
                .expect("at-cap read should open");
            assert!(
                matches!(at_cap, ShardReader::InMemory(_)),
                "read of exactly the mmap cap keeps the mmap-copy fast path"
            );
        })
        .await;

        // Cap of 0 disables mmap-copy for every non-empty read.
        temp_env::async_with_vars([(ENV_OBJECT_MMAP_READ_MAX_LENGTH, Some("0"))], async {
            let disabled = open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, 512, true, None)
                .await
                .expect("read with cap 0 should open");
            assert!(
                matches!(disabled, ShardReader::Stream(_)),
                "cap 0 must route every non-empty read to the streaming path"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn open_disk_reader_preserves_disk_errors_and_streams_under_inflight_budget() {
        use crate::set_disk::read_budget::global_in_flight_read_budget;
        use rustfs_config::ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES;
        use tokio::io::AsyncReadExt;

        let (disk, _dir) = local_test_disk().await;
        let payload = vec![0x5Au8; 2048];
        disk.make_volume("test-bucket").await.expect("volume should be created");
        disk.write_all("test-bucket", "obj/part.1", Bytes::from(payload.clone()))
            .await
            .expect("shard file should be written");

        // 1. Exhausted non-zero budget: existing shard falls back to streaming,
        //    missing shard preserves DiskError::FileNotFound instead of WouldBlock.
        temp_env::async_with_vars([(ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES, Some("2048"))], async {
            let held_permit = global_in_flight_read_budget()
                .try_reserve(2048)
                .expect("initial permit should reserve full test budget");

            let existing = open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, payload.len(), true, None)
                .await
                .expect("existing shard must fall back to streaming when budget is exhausted");
            assert!(
                matches!(existing, ShardReader::Stream(_)),
                "budget exhaustion must route open_disk_reader to ShardReader::Stream"
            );
            let mut existing = existing;
            let mut streamed = Vec::new();
            existing
                .read_to_end(&mut streamed)
                .await
                .expect("streamed fallback read should succeed");
            assert_eq!(streamed, payload);

            let missing_err = open_disk_reader(&disk, "test-bucket", "obj/missing.1", 0, payload.len(), true, None)
                .await
                .err()
                .expect("missing shard must return an error");
            assert!(
                matches!(missing_err, DiskError::FileNotFound),
                "budget exhaustion must preserve DiskError::FileNotFound on missing shard, got: {missing_err:?}"
            );

            // Releasing the held permit restores the in-memory fast path and reclaims on drop.
            drop(held_permit);
            let fast = open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, payload.len(), true, None)
                .await
                .expect("read under reclaimed budget should succeed");
            assert!(
                matches!(fast, ShardReader::InMemory(_)),
                "read after permit reclamation must resume InMemory fast path"
            );
            assert_eq!(global_in_flight_read_budget().in_flight_bytes(), payload.len());
            drop(fast);
            assert_eq!(global_in_flight_read_budget().in_flight_bytes(), 0);
        })
        .await;

        // 2. Zero budget disables mmap-copy upfront: existing shard streams and
        //    missing shard preserves DiskError::FileNotFound.
        temp_env::async_with_vars([(ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES, Some("0"))], async {
            let existing = open_disk_reader(&disk, "test-bucket", "obj/part.1", 0, payload.len(), true, None)
                .await
                .expect("existing shard with zero budget must stream");
            assert!(
                matches!(existing, ShardReader::Stream(_)),
                "zero budget must route existing shard to ShardReader::Stream"
            );
            let mut existing = existing;
            let mut streamed = Vec::new();
            existing
                .read_to_end(&mut streamed)
                .await
                .expect("streamed read with zero budget should succeed");
            assert_eq!(streamed, payload);

            let missing_err = open_disk_reader(&disk, "test-bucket", "obj/missing.1", 0, payload.len(), true, None)
                .await
                .err()
                .expect("missing shard with zero budget must return an error");
            assert!(
                matches!(missing_err, DiskError::FileNotFound),
                "zero budget must preserve DiskError::FileNotFound on missing shard, got: {missing_err:?}"
            );
        })
        .await;
    }

    #[tokio::test]
    async fn disk_bitrot_reader_and_writer_preserve_full_shard_body() {
        let (disk, _dir) = local_test_disk().await;
        let bucket = "test-bucket";
        let path = "obj/wrapped-part.1";
        let payload = b"wrapped shard body";
        let actual = round_trip_disk_bitrot(&disk, bucket, path, payload, 4).await;

        assert_eq!(actual, payload, "raw shard I/O instrumentation must not alter stored bytes");
    }

    #[tokio::test]
    async fn test_create_bitrot_reader_with_inline_data() {
        let test_data = b"hello world test data";
        let shard_size = 16;
        let checksum_algo = HashAlgorithm::HighwayHash256S;

        let result = create_bitrot_reader(
            Some(test_data),
            None,
            "test-bucket",
            "test-path",
            0,
            0,
            shard_size,
            checksum_algo,
            false,
            false,
        )
        .await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_some());
    }

    #[tokio::test]
    async fn test_create_bitrot_reader_with_zero_copy_enabled() {
        let test_data = b"hello world test data";
        let shard_size = 16;
        let checksum_algo = HashAlgorithm::HighwayHash256S;

        // Test with mmap-copy enabled (should work the same for inline data)
        let result = create_bitrot_reader(
            Some(test_data),
            None,
            "test-bucket",
            "test-path",
            0,
            0,
            shard_size,
            checksum_algo,
            false,
            true,
        )
        .await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_some());
    }

    #[tokio::test]
    async fn test_create_bitrot_reader_with_inline_offset_starts_at_requested_shard() {
        let shard_size = 4;
        let checksum_algo = HashAlgorithm::HighwayHash256S;
        let payload = b"abcdefghijkl";

        let mut writer = create_bitrot_writer(
            true,
            None,
            "test-volume",
            "test-path",
            i64::try_from(payload.len()).expect("test payload length should fit i64"),
            shard_size,
            checksum_algo.clone(),
        )
        .await
        .expect("inline bitrot writer");

        for chunk in payload.chunks(shard_size) {
            writer.write(chunk).await.expect("write chunk");
        }

        let inline_data = writer.into_inline_data().expect("inline buffer");
        let mut reader = create_bitrot_reader(
            Some(&inline_data),
            None,
            "test-bucket",
            "test-path",
            shard_size,
            shard_size,
            shard_size,
            checksum_algo,
            false,
            false,
        )
        .await
        .expect("create reader")
        .expect("reader");

        let mut out = [0u8; 4];
        let n = reader.read(&mut out).await.expect("read second shard");

        assert_eq!(n, shard_size);
        assert_eq!(&out[..n], b"efgh");
    }

    #[tokio::test]
    async fn test_create_bitrot_reader_from_bytes_preserves_inline_body() {
        let shard_size = 4;
        let checksum_algo = HashAlgorithm::HighwayHash256S;
        let payload = b"abcdefghijkl";

        let mut writer = create_bitrot_writer(
            true,
            None,
            "test-volume",
            "test-path",
            payload.len() as i64,
            shard_size,
            checksum_algo.clone(),
        )
        .await
        .expect("inline bitrot writer");

        for chunk in payload.chunks(shard_size) {
            writer.write(chunk).await.expect("write chunk");
        }

        let inline_data = writer.into_inline_data().expect("inline buffer");
        let mut reader = create_bitrot_reader_from_bytes(
            Some(inline_data),
            None,
            "test-bucket",
            "test-path",
            shard_size,
            shard_size,
            shard_size,
            checksum_algo,
            false,
            false,
        )
        .await
        .expect("create reader from bytes")
        .expect("reader");

        let mut out = [0u8; 4];
        let n = reader.read(&mut out).await.expect("read second shard from bytes");

        assert_eq!(n, shard_size);
        assert_eq!(&out[..n], b"efgh");
    }

    #[tokio::test]
    async fn deferred_verified_frame_shares_only_the_requested_stripe() {
        let algo = HashAlgorithm::HighwayHash256S;
        let mut wire = Vec::new();
        for data in [b"aaaa", b"bbbb", b"cccc"] {
            wire.extend_from_slice(algo.hash_encode(data).as_ref());
            wire.extend_from_slice(data);
        }
        let wire = Bytes::from(wire);
        let start = 4 + 2 * algo.size();
        let (mut reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
            Some(wire.clone()),
            None,
            "bucket",
            "part",
            0,
            12,
            4,
            algo,
            false,
            false,
        );
        assert!(handle.advance_stripes(1));
        let frame = reader.read_verified_shard(4).await.expect("read the second stripe");
        assert_eq!(frame.as_ref(), b"bbbb");
        assert_eq!(frame.as_ptr(), wire[start..].as_ptr());
        assert!(!handle.advance_stripes(1));
        let mut last = [0; 4];
        assert_eq!(reader.read(&mut last).await.expect("stream the next stripe"), 4);
        assert_eq!(&last, b"cccc");
    }

    #[tokio::test]
    async fn deferred_verified_frame_rejects_corrupt_and_short_reads() {
        let algo = HashAlgorithm::HighwayHash256S;
        let mut wire = algo.hash_encode(b"data").as_ref().to_vec();
        wire.extend_from_slice(b"DATA");
        for size in [wire.len(), wire.len() - 1] {
            let mut reader = create_deferred_bitrot_reader(
                Some(Bytes::copy_from_slice(&wire[..size])),
                None,
                "bucket",
                "part",
                0,
                4,
                4,
                algo.clone(),
                false,
                false,
            );
            assert!(reader.read_verified_shard(4).await.is_err());
        }
    }

    #[tokio::test]
    async fn deferred_verified_frame_falls_back_after_a_pending_stream_open() {
        let algo = HashAlgorithm::HighwayHash256S;
        let mut wire = algo.hash_encode(b"data").as_ref().to_vec();
        wire.extend_from_slice(b"data");
        let deferred = DeferredObjectReader {
            state: Arc::new(Mutex::new(DeferredObjectReaderState::Opening(Box::pin(async move {
                tokio::task::yield_now().await;
                Ok(Some(ShardReader::Stream(Box::new(Cursor::new(wire)))))
            })))),
        };
        let mut reader = BitrotReader::new(ShardReader::Deferred(deferred), 4, algo, false);
        let bytes = reader.read_verified_shard(4).await.expect("read the complete streamed frame");
        assert_eq!(bytes.as_ref(), b"data");
    }

    #[tokio::test]
    async fn test_deferred_bitrot_reader_opens_inline_source_on_read() {
        let shard_size = 4;
        let checksum_algo = HashAlgorithm::HighwayHash256S;
        let payload = b"abcdefghijkl";

        let mut writer = create_bitrot_writer(
            true,
            None,
            "test-volume",
            "test-path",
            payload.len() as i64,
            shard_size,
            checksum_algo.clone(),
        )
        .await
        .expect("inline bitrot writer");

        for chunk in payload.chunks(shard_size) {
            writer.write(chunk).await.expect("write chunk");
        }

        let inline_data = writer.into_inline_data().expect("inline buffer");
        let mut reader = create_deferred_bitrot_reader(
            Some(inline_data),
            None,
            "test-bucket",
            "test-path",
            shard_size,
            shard_size,
            shard_size,
            checksum_algo,
            false,
            false,
        );

        let mut out = [0u8; 4];
        let n = reader.read(&mut out).await.expect("read deferred second shard");

        assert_eq!(n, shard_size);
        assert_eq!(&out[..n], b"efgh");
    }

    /// Merge gate for backlog#923: engaging a parity shard at stripe `k`
    /// converts `k` stripes into an encoded byte offset via the
    /// `bitrot_encoded_range` geometry. Cover both on-disk formats: the
    /// streaming checksum layout (32-byte hash per block) and the
    /// no-per-block-hash layout (`hash_size == 0`), where the mapping must
    /// degrade to the identity `k * shard_size`.
    #[tokio::test]
    async fn test_deferred_stripe_handle_aligns_reader_to_requested_stripe() {
        let shard_size = 4;
        let payload = b"aaaabbbbccccdddd"; // 4 full bitrot blocks

        for algo in [HashAlgorithm::HighwayHash256S, HashAlgorithm::None] {
            let mut writer =
                create_bitrot_writer(true, None, "test-volume", "test-path", payload.len() as i64, shard_size, algo.clone())
                    .await
                    .expect("inline bitrot writer");
            for chunk in payload.chunks(shard_size) {
                writer.write(chunk).await.expect("write chunk");
            }
            let inline_data = writer.into_inline_data().expect("inline buffer");

            for stripe in 0..payload.len() / shard_size {
                let (mut reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
                    Some(inline_data.clone()),
                    None,
                    "test-bucket",
                    "test-path",
                    0,
                    payload.len(),
                    shard_size,
                    algo.clone(),
                    false,
                    false,
                );

                assert!(
                    handle.advance_stripes(stripe),
                    "pending deferred reader must accept a stripe advance (algo={algo:?}, stripe={stripe})"
                );

                let mut out = [0u8; 4];
                let n = reader.read(&mut out).await.expect("read shard block after stripe advance");
                assert_eq!(n, shard_size);
                assert_eq!(
                    &out[..n],
                    &payload[stripe * shard_size..(stripe + 1) * shard_size],
                    "advanced reader must return exactly stripe {stripe} (algo={algo:?})"
                );
            }
        }
    }

    /// Bitrot verification must stay active for a parity shard engaged
    /// mid-object: after `advance_stripes(k)` the reader verifies stripe `k`'s
    /// block against stripe `k`'s stored hash.
    #[tokio::test]
    async fn test_deferred_stripe_handle_preserves_bitrot_verification_after_advance() {
        let shard_size = 4;
        let algo = HashAlgorithm::HighwayHash256S;
        let payload = b"aaaabbbbccccdddd";

        let mut writer =
            create_bitrot_writer(true, None, "test-volume", "test-path", payload.len() as i64, shard_size, algo.clone())
                .await
                .expect("inline bitrot writer");
        for chunk in payload.chunks(shard_size) {
            writer.write(chunk).await.expect("write chunk");
        }
        let mut inline_data = writer.into_inline_data().expect("inline buffer").to_vec();

        // Corrupt one payload byte of block 2 (blocks are hash + data).
        let block_len = algo.size() + shard_size;
        inline_data[2 * block_len + algo.size()] ^= 0x01;

        let (mut reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
            Some(inline_data.into()),
            None,
            "test-bucket",
            "test-path",
            0,
            payload.len(),
            shard_size,
            algo,
            false,
            false,
        );
        assert!(handle.advance_stripes(2));

        let mut out = [0u8; 4];
        let err = reader
            .read(&mut out)
            .await
            .expect_err("bitrot mismatch at the advanced stripe must fail the read");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    }

    /// A reader that has already been opened has an unknown stream position
    /// from the handle's point of view; the advance must be refused so the
    /// caller retires the reader instead of engaging it out of alignment.
    #[tokio::test]
    async fn test_deferred_stripe_handle_rejects_advance_after_open() {
        let shard_size = 4;
        let algo = HashAlgorithm::HighwayHash256S;
        let payload = b"aaaabbbb";

        let mut writer =
            create_bitrot_writer(true, None, "test-volume", "test-path", payload.len() as i64, shard_size, algo.clone())
                .await
                .expect("inline bitrot writer");
        for chunk in payload.chunks(shard_size) {
            writer.write(chunk).await.expect("write chunk");
        }
        let inline_data = writer.into_inline_data().expect("inline buffer");

        let (mut reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
            Some(inline_data),
            None,
            "test-bucket",
            "test-path",
            0,
            payload.len(),
            shard_size,
            algo,
            false,
            false,
        );

        let mut out = [0u8; 4];
        reader.read(&mut out).await.expect("first read opens the deferred source");

        assert!(!handle.advance_stripes(1), "an opened deferred reader must reject stripe advances");
    }

    #[tokio::test]
    async fn test_create_bitrot_reader_without_data_or_disk() {
        let shard_size = 16;
        let checksum_algo = HashAlgorithm::HighwayHash256S;

        let result =
            create_bitrot_reader(None, None, "test-bucket", "test-path", 0, 1024, shard_size, checksum_algo, false, false).await;

        assert!(result.is_ok());
        assert!(result.unwrap().is_none());
    }

    #[tokio::test]
    async fn bounded_inline_bitrot_writer_counts_each_frame_header() {
        let mut writer = create_bitrot_writer(true, None, "bucket", "object", 6, 4, HashAlgorithm::HighwayHash256S)
            .await
            .expect("bounded inline writer");
        writer.write(b"abcd").await.expect("first full frame");
        writer.write(b"ef").await.expect("final partial frame");
        let raw = writer.into_inline_data().expect("export framed bytes");
        assert_eq!(raw.len(), 6 + 2 * 32);
        let mut exact = create_bitrot_writer(true, None, "bucket", "object", 4, 4, HashAlgorithm::HighwayHash256S)
            .await
            .expect("exact bounded writer");
        exact.write(b"abcd").await.expect("fill admitted frame");
        assert!(exact.write(b"e").await.is_err());
        assert_eq!(exact.into_inline_data().expect("intact first frame").len(), 4 + 32);
        assert!(
            create_bitrot_writer(true, None, "bucket", "object", 1, 0, HashAlgorithm::HighwayHash256S)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_create_bitrot_writer_inline() {
        use rustfs_utils::HashAlgorithm;

        let wrapper = create_bitrot_writer(
            true, // is_inline_buffer
            None, // disk not needed for inline buffer
            "test-volume",
            "test-path",
            1024, // length
            1024, // shard_size
            HashAlgorithm::HighwayHash256S,
        )
        .await;

        assert!(wrapper.is_ok());
        let mut wrapper = wrapper.unwrap();

        // Test writing some data
        let test_data = b"hello world";
        let result = wrapper.write(test_data).await;
        assert!(result.is_ok());

        // Test getting inline data
        let inline_data = wrapper.into_inline_data();
        assert!(inline_data.is_some());
        // The inline data should contain both hash and data
        let data = inline_data.unwrap();
        assert!(!data.is_empty());
    }

    #[tokio::test]
    async fn test_create_bitrot_writer_disk_without_disk() {
        use rustfs_utils::HashAlgorithm;

        // Test error case: trying to create disk writer without providing disk instance
        let wrapper = create_bitrot_writer(
            false, // is_inline_buffer = false, so needs disk
            None,  // disk = None, should cause error
            "test-volume",
            "test-path",
            1024, // length
            1024, // shard_size
            HashAlgorithm::HighwayHash256S,
        )
        .await;

        assert!(wrapper.is_err());
        let error = wrapper.unwrap_err();
        println!("error: {error:?}");
        assert_eq!(error, DiskError::DiskNotFound);
    }

    #[tokio::test]
    async fn shard_reader_chunked_path_verifies_fragmented_remote_block() {
        const SHARD_SIZE: usize = 1024;
        let algo = HashAlgorithm::HighwayHash256S;
        let data = vec![42u8; SHARD_SIZE];
        let mut encoded = Vec::new();
        crate::erasure::coding::BitrotWriter::new(&mut encoded, SHARD_SIZE, algo.clone())
            .write(&data)
            .await
            .expect("test shard should encode");

        let source = TestChunkReader::new(Bytes::from(encoded), &[3, 7, 17, 31]);
        let mut reader = BitrotReader::new(ShardReader::Chunked(Box::new(source)), SHARD_SIZE, algo, false);
        let mut output = Vec::with_capacity(SHARD_SIZE);
        reader
            .read_appending(&mut output, SHARD_SIZE)
            .await
            .expect("fragmented remote shard should verify");

        assert_eq!(output, data);
    }

    #[tokio::test]
    async fn shard_reader_chunked_path_handles_more_than_one_poll_budget() {
        const SHARD_SIZE: usize = 1024;
        let algo = HashAlgorithm::HighwayHash256S;
        let data = vec![42u8; SHARD_SIZE];
        let mut encoded = Vec::new();
        crate::erasure::coding::BitrotWriter::new(&mut encoded, SHARD_SIZE, algo.clone())
            .write(&data)
            .await
            .expect("test shard should encode");

        let fragment_sizes = vec![1; encoded.len()];
        let source = TestChunkReader::new(Bytes::from(encoded), &fragment_sizes);
        let mut reader = BitrotReader::new(ShardReader::Chunked(Box::new(source)), SHARD_SIZE, algo, false);
        let mut output = Vec::with_capacity(SHARD_SIZE);
        reader
            .read_appending(&mut output, SHARD_SIZE)
            .await
            .expect("fragmented remote shard should verify after multiple polls");

        assert_eq!(output, data);
    }

    mod inline_memory_regressions {
        use super::*;
        use crate::disk::background_memory::Reservation;
        use crate::disk::{BackgroundMemoryBudget, test_resource_units, with_optional_resource_unit};
        use std::time::Duration;

        #[tokio::test]
        async fn owned_inline_reader_retains_existing_receipt_without_a_new_grant() {
            let memory = BackgroundMemoryBudget::new();
            memory.set_sampled_limit(64, Duration::from_secs(30));
            let receipt = memory.reserve(64).expect("existing metadata payload grant");
            let bytes = Reservation::wrap(Bytes::from(vec![7; 64]), Some(receipt));
            memory.set_sampled_limit(0, Duration::ZERO);
            let (resources, _) = test_resource_units(1);
            let mut reader = with_optional_resource_unit(
                Some(resources.with_memory_budget(memory.clone())),
                create_bitrot_reader_from_bytes(
                    Some(bytes.clone()),
                    None,
                    "bucket",
                    "inline",
                    0,
                    64,
                    64,
                    HashAlgorithm::None,
                    false,
                    false,
                ),
            )
            .await
            .expect("owned data requires no allocation")
            .expect("inline reader");
            drop(bytes);
            assert_eq!(memory.snapshot().used, 64, "the source owner must remain attached to the reader");
            let mut output = [0; 64];
            assert_eq!(reader.read(&mut output).await.expect("read existing payload"), 64);
            assert_eq!(output, [7; 64]);
            assert_eq!(memory.snapshot().used, 64);
            drop(reader);
            assert_eq!(memory.snapshot().used, 0);
        }

        #[tokio::test]
        async fn accounted_inline_writer_round_trips_bitrot_and_preserves_export_lifetime() {
            let memory = BackgroundMemoryBudget::new();
            memory.set_sampled_limit(192, Duration::from_secs(30));
            let (resources, _) = test_resource_units(1);
            let bytes = with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
                let mut writer = create_bitrot_writer(true, None, "bucket", "inline", 64, 64, HashAlgorithm::HighwayHash256S)
                    .await
                    .expect("inline writer");
                assert_eq!(writer.write(&[19; 64]).await.expect("complete shard"), 64);
                writer.shutdown().await.expect("shutdown");
                writer.into_inline_data().expect("bitrot bytes")
            })
            .await;
            assert_eq!(bytes.len(), 96);
            assert_eq!(memory.snapshot().used, 96, "exported [hash][shard] remains charged");
            let (resources, _) = test_resource_units(1);
            let mut reader = with_optional_resource_unit(
                Some(resources.with_memory_budget(memory.clone())),
                create_bitrot_reader_from_bytes(
                    Some(bytes.clone()),
                    None,
                    "bucket",
                    "inline",
                    0,
                    64,
                    64,
                    HashAlgorithm::HighwayHash256S,
                    false,
                    false,
                ),
            )
            .await
            .expect("reader")
            .expect("inline reader");
            let mut output = [0; 64];
            assert_eq!(reader.read(&mut output).await.expect("bitrot remains verified"), 64);
            assert_eq!(output, [19; 64]);
            assert_eq!(memory.snapshot().used, 192, "input owner and verification scratch are both live");
            drop(reader);
            assert_eq!(memory.snapshot().used, 96);
            let slice = bytes.slice(32..36);
            drop(bytes);
            assert_eq!(memory.snapshot().used, 96);
            drop(slice);
            assert_eq!(memory.snapshot().used, 0);
        }

        #[tokio::test]
        async fn inline_heal_writer_memory_denial_is_retryable_after_read_and_verify_fit() {
            use crate::erasure::coding::Erasure;
            let erasure = Erasure::new(2, 1, 16);
            let encoded = erasure.encode_data(&[37; 16]).expect("foreground test fixture");
            let readers = encoded
                .into_iter()
                .map(|shard| Some(BitrotReader::new(Cursor::new(shard), 8, HashAlgorithm::None, false)))
                .collect();
            let memory = BackgroundMemoryBudget::new();
            // Read shards: 24 bytes; source parity: 8; verify scratch: 8.
            // After verification, input shards still use 24. The target needs a
            // new 40-byte [hash][shard] allocation and must fail before copying.
            memory.set_sampled_limit(40, Duration::from_secs(30));
            let (resources, _) = test_resource_units(1);
            let result = with_optional_resource_unit(Some(resources.with_memory_budget(memory.clone())), async {
                let writer = create_bitrot_writer(true, None, "bucket", "inline", 8, 8, HashAlgorithm::HighwayHash256S)
                    .await
                    .expect("writer setup does not allocate payload");
                let mut writers = vec![Some(writer), None, None];
                erasure.heal(&mut writers, readers, 16, &[]).await
            })
            .await;
            assert!(matches!(result, Err(DiskError::Io(error)) if error.kind() == io::ErrorKind::WouldBlock));
            assert_eq!(memory.snapshot().used, 0);
        }
    }
}
