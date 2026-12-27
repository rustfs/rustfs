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

use super::adaptive_queue::{AdaptiveQueue, EncodeStream, QueuePressure, node_queue_bytes};
use crate::disk::error::Error;
use crate::disk::error_reduce::{
    OBJECT_OP_IGNORED_ERRS, WriteQuorumFailureSummary, build_write_quorum_failure_summary, reduce_write_quorum_errs,
};
use crate::erasure::codec::buffer_pool::{PooledEncodeBytesMut, checkout_encode_bytes_mut, return_encode_bytes_mut};
use crate::erasure::coding::BitrotWriterWrapper;
use crate::erasure::coding::Erasure;
use crate::erasure::coding::erasure::EncodedBlock;
use crate::io_support::shard_integrity::{IntegrityBuilder, PreparedIntegrity};
use crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT;
use crate::runtime::sources as runtime_sources;
use bytes::{Bytes, BytesMut};
use futures::StreamExt;
use futures::stream::FuturesUnordered;
use rustfs_config::{
    DEFAULT_ERASURE_ENCODE_AUTO_ADAPTIVE, ENV_ERASURE_ENCODE_AUTO_ADAPTIVE, ENV_ERASURE_ENCODE_AUTO_BUFFER_MS,
    ENV_ERASURE_ENCODE_AUTO_PEAK_STREAMS, ENV_ERASURE_ENCODE_AUTO_STREAM_MIB_PER_SEC,
};
use rustfs_object_data_cache::{EffectiveMemory, resolve_effective_memory};
use rustfs_utils::{EnvParseOutcome, HashAlgorithm};
use smallvec::SmallVec;
use std::sync::{Arc, OnceLock};
use std::time::Instant;
use std::vec;
use tokio::io::AsyncRead;
use tokio::runtime::RuntimeFlavor;
use tokio::sync::mpsc;
use tokio::task::{JoinError, JoinHandle};
use tracing::error;

/// Queue-capacity input for encoded blocks awaiting shard writers; it is not a
/// per-PUT or process-RSS memory limit.
const ENV_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES: &str = "RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES";
const ENV_RUSTFS_ERASURE_ENCODE_BATCH_BLOCKS: &str = "RUSTFS_ERASURE_ENCODE_BATCH_BLOCKS";
const ENV_RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST: &str = "RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST";
const DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES: usize = 32 * 1024 * 1024;
const SMALL_MEMORY_ENCODE_QUEUE_THRESHOLD_BYTES: u64 = 8 * 1024 * 1024 * 1024;
const SMALL_MEMORY_ENCODE_QUEUE_MIN_BYTES: usize = 4 * 1024 * 1024;
const DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BLOCKS: usize = 32;
const DEFAULT_RUSTFS_ERASURE_ENCODE_BATCH_BLOCKS: usize = 4;
const DEFAULT_RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST: bool = true;
const ENCODE_QUEUE_BLOCK_TIERS: [usize; 8] = [1, 2, 4, 8, 12, 16, 24, DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BLOCKS];
const EVENT_EC_ENCODE_QUEUE_BUDGET: &str = "ec_encode_queue_budget";
const EVENT_EC_ENCODE_QUEUE_CAPACITY: &str = "ec_encode_queue_capacity";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_ERASURE_ENCODE: &str = "erasure_encode";

pub(crate) enum IntegrityEncodeMode {
    Inline(usize),
    SingleBlock(usize),
    Streaming,
    Batched,
}

static ENCODE_QUEUE_BUDGET: OnceLock<EncodeQueueBudget> = OnceLock::new();
static ADAPTIVE_QUEUE: OnceLock<AdaptiveQueue> = OnceLock::new();
static FIXED_ENCODE_QUEUE_BYTES: OnceLock<EnvParseOutcome<usize>> = OnceLock::new();
static CACHED_BATCH_BLOCKS: OnceLock<usize> = OnceLock::new();
static CACHED_BYTESMUT_INGEST: OnceLock<bool> = OnceLock::new();

#[derive(Clone, Copy)]
enum EncodeQueueBudget {
    Fixed(usize),
    Auto {
        target_logical_bytes: u64,
        memory: EffectiveMemory,
        peak_streams: u64,
    },
}

impl EncodeQueueBudget {
    fn resolve(fixed: EnvParseOutcome<usize>, auto: impl FnOnce() -> Option<Self>) -> Self {
        Self::resolve_with_fallback(fixed, auto, || DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES)
    }

    fn resolve_with_fallback(
        fixed: EnvParseOutcome<usize>,
        auto: impl FnOnce() -> Option<Self>,
        absent_fallback_bytes: impl FnOnce() -> usize,
    ) -> Self {
        match fixed {
            EnvParseOutcome::Parsed(bytes) => Self::Fixed(bytes),
            EnvParseOutcome::Invalid => Self::Fixed(DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES),
            EnvParseOutcome::Absent => auto().unwrap_or_else(|| Self::Fixed(absent_fallback_bytes())),
        }
    }

    fn auto(
        stream_mib_per_sec: u64,
        buffer_ms: u64,
        peak_streams: u64,
        memory: impl FnOnce() -> EffectiveMemory,
    ) -> Option<Self> {
        if stream_mib_per_sec == 0 || buffer_ms == 0 || peak_streams == 0 {
            return None;
        }
        let target_logical_bytes = stream_mib_per_sec
            .checked_mul(buffer_ms)?
            .checked_mul(1024 * 1024)?
            .div_ceil(1000);
        let memory = memory();
        if memory.total_bytes == 0 {
            return None;
        }
        Some(Self::Auto {
            target_logical_bytes,
            memory,
            peak_streams,
        })
    }

    fn capacity(
        self,
        block_size: usize,
        expanded_block_bytes: usize,
        batch_blocks: usize,
        stream: Option<&EncodeStream>,
    ) -> usize {
        match self {
            Self::Fixed(bytes) => encode_channel_capacity(expanded_block_bytes, bytes),
            Self::Auto {
                mut target_logical_bytes,
                memory,
                peak_streams,
            } => {
                let mut node_bytes = node_queue_bytes(memory);
                let mut streams = peak_streams;
                if let Some(stream) = stream {
                    match stream.pressure {
                        QueuePressure::Clear => {}
                        QueuePressure::Writer => target_logical_bytes /= 2,
                        QueuePressure::Memory => return 1,
                    }
                    node_bytes = stream.node_bytes;
                    streams = streams.max(stream.active);
                }
                let per_stream_bytes = node_bytes / streams;
                let target_blocks = u128::from(target_logical_bytes).div_ceil(block_size as u128);
                let top_tier = ENCODE_QUEUE_BLOCK_TIERS
                    .iter()
                    .position(|&blocks| blocks as u128 >= target_blocks)
                    .unwrap_or(ENCODE_QUEUE_BLOCK_TIERS.len() - 1);
                ENCODE_QUEUE_BLOCK_TIERS[..=top_tier]
                    .iter()
                    .copied()
                    .rev()
                    .find(|&blocks| {
                        let batch = batch_blocks.min(blocks);
                        let queued = blocks.div_ceil(batch) * batch;
                        // Reserve one producer batch, one writer batch, and an ingest block.
                        let buffered = queued + 2 * batch + 1;
                        buffered as u128 * expanded_block_bytes as u128 <= u128::from(per_stream_bytes)
                    })
                    .unwrap_or(1)
            }
        }
    }
}

#[inline(always)]
fn stage_timer_if_enabled() -> Option<Instant> {
    rustfs_io_metrics::put_stage_metrics_enabled().then(Instant::now)
}

#[inline(always)]
fn record_internal_stage_if_enabled(stage: &'static str, started_at: Option<Instant>) {
    if let Some(started_at) = started_at {
        rustfs_io_metrics::record_stage_duration(stage, started_at.elapsed().as_secs_f64() * 1000.0);
    }
}

fn encode_channel_capacity(expanded_block_bytes: usize, max_inflight_bytes: usize) -> usize {
    if expanded_block_bytes == 0 {
        return 1;
    }

    max_inflight_bytes
        .saturating_div(expanded_block_bytes)
        .clamp(1, DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BLOCKS)
}

fn encode_batch_block_count() -> usize {
    *CACHED_BATCH_BLOCKS.get_or_init(|| {
        rustfs_utils::get_env_usize(ENV_RUSTFS_ERASURE_ENCODE_BATCH_BLOCKS, DEFAULT_RUSTFS_ERASURE_ENCODE_BATCH_BLOCKS)
            .clamp(1, DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BLOCKS)
    })
}

fn fixed_encode_queue_bytes() -> EnvParseOutcome<usize> {
    FIXED_ENCODE_QUEUE_BYTES
        .get_or_init(|| {
            let key = ENV_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES;
            let outcome = rustfs_utils::get_env_parse_outcome(key);
            if matches!(outcome, EnvParseOutcome::Absent) && std::env::var_os(key).is_some() {
                // The shared parser also reports a non-Unicode value as absent.
                return EnvParseOutcome::Invalid;
            }
            outcome
        })
        .clone()
}

fn encode_queue_budget() -> EncodeQueueBudget {
    ENCODE_QUEUE_BUDGET
        .get()
        .copied()
        .unwrap_or_else(|| EncodeQueueBudget::resolve(fixed_encode_queue_bytes(), || None))
}

fn start_encode_queue(block_size: usize, expanded_block_bytes: usize, batch_blocks: usize) -> (usize, Option<EncodeStream>) {
    let budget = encode_queue_budget();
    let stream = match budget {
        EncodeQueueBudget::Auto { .. } => ADAPTIVE_QUEUE.get().map(AdaptiveQueue::start_stream),
        EncodeQueueBudget::Fixed(_) => None,
    };
    let capacity = budget.capacity(block_size, expanded_block_bytes, batch_blocks, stream.as_ref());
    if let Some(stream) = &stream {
        tracing::debug!(
            event = EVENT_EC_ENCODE_QUEUE_CAPACITY,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_ERASURE_ENCODE,
            state = stream.pressure.as_str(),
            capacity_blocks = capacity,
            active_streams = stream.active,
            node_bytes = stream.node_bytes,
            expanded_block_bytes,
            "Selected adaptive encode queue capacity"
        );
    }
    (capacity, stream)
}

fn default_encode_queue_bytes_for_memory(total_bytes: u64) -> usize {
    if total_bytes == 0 || total_bytes > SMALL_MEMORY_ENCODE_QUEUE_THRESHOLD_BYTES {
        return DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES;
    }
    // On small-memory hosts (<= 8 GiB), an uncapped 32 MiB per-PUT channel lets
    // concurrent large PUTs pin 200+ MiB in heap and starve Linux Page Cache.
    // Scaling to ~total_bytes / 1024 (4 MiB on 4 GiB nodes -> 2 queued + 1
    // encoding + 1 writing = 4 blocks pipelined) preserves producer/writer
    // overlap while capping peak per-PUT memory.
    usize::try_from(total_bytes / 1024)
        .unwrap_or(DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES)
        .clamp(SMALL_MEMORY_ENCODE_QUEUE_MIN_BYTES, DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES)
}

pub(crate) async fn init_encode_queue_budget() {
    if ENCODE_QUEUE_BUDGET.get().is_some() {
        return;
    }
    // Standalone encoders and an interrupted startup probe use the fixed policy.
    let _ = tokio::task::spawn_blocking(|| {
        ENCODE_QUEUE_BUDGET.get_or_init(|| {
            let fixed = fixed_encode_queue_bytes();
            let auto_stream = rustfs_utils::get_env_opt_u64(ENV_ERASURE_ENCODE_AUTO_STREAM_MIB_PER_SEC);
            let auto_buffer = rustfs_utils::get_env_opt_u64(ENV_ERASURE_ENCODE_AUTO_BUFFER_MS);
            let auto_streams = rustfs_utils::get_env_opt_u64(ENV_ERASURE_ENCODE_AUTO_PEAK_STREAMS);
            let any_auto_env = auto_stream.is_some() || auto_buffer.is_some() || auto_streams.is_some();
            let budget = EncodeQueueBudget::resolve_with_fallback(
                fixed,
                || EncodeQueueBudget::auto(auto_stream?, auto_buffer?, auto_streams?, resolve_effective_memory),
                || {
                    if any_auto_env {
                        DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES
                    } else {
                        default_encode_queue_bytes_for_memory(resolve_effective_memory().total_bytes)
                    }
                },
            );
            if let EncodeQueueBudget::Auto {
                target_logical_bytes,
                memory,
                peak_streams,
            } = budget
            {
                let adaptive = rustfs_utils::get_env_bool(ENV_ERASURE_ENCODE_AUTO_ADAPTIVE, DEFAULT_ERASURE_ENCODE_AUTO_ADAPTIVE);
                if adaptive {
                    let _ = ADAPTIVE_QUEUE.set(AdaptiveQueue::new(memory));
                }
                let per_stream_bytes = node_queue_bytes(memory) / peak_streams;
                tracing::info!(
                    event = EVENT_EC_ENCODE_QUEUE_BUDGET,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_ERASURE_ENCODE,
                    state = "auto",
                    target_logical_bytes,
                    per_stream_bytes,
                    adaptive,
                    "Initialized encode queue budget"
                );
            }
            budget
        });
    })
    .await;
}

fn use_bytesmut_ingest() -> bool {
    *CACHED_BYTESMUT_INGEST.get_or_init(|| {
        rustfs_utils::get_env_bool(ENV_RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST, DEFAULT_RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST)
    })
}

fn small_ingest_capacity(erasure: &Erasure, size_hint: usize) -> usize {
    if size_hint <= erasure.block_size {
        erasure.encoded_capacity_for_data_len(size_hint)
    } else {
        erasure.block_size
    }
}

fn inline_ingest_capacity(erasure: &Erasure, size_hint: usize) -> std::io::Result<usize> {
    let capacity = small_ingest_capacity(erasure, size_hint);
    if capacity == 0 {
        return Ok(0);
    }
    erasure
        .total_shard_count()
        .checked_mul(HashAlgorithm::HighwayHash256S.size())
        .and_then(|hash_bytes| capacity.checked_add(hash_bytes))
        .ok_or_else(|| std::io::Error::new(std::io::ErrorKind::InvalidInput, "inline ingest capacity exceeds usize"))
}

/// Keeps the encoder producer scoped to its parent future. Tokio detaches a
/// task when its `JoinHandle` is dropped, so the producer must be aborted when
/// an upload is cancelled before the encode pipeline finishes.
struct AbortOnDropTask<T>(JoinHandle<T>);

impl<T> AbortOnDropTask<T> {
    fn new(task: JoinHandle<T>) -> Self {
        Self(task)
    }

    async fn abort_and_wait(&mut self) {
        self.0.abort();
        let _ = (&mut self.0).await;
    }

    async fn join(&mut self) -> Result<T, JoinError> {
        (&mut self.0).await
    }

    fn is_finished(&self) -> bool {
        self.0.is_finished()
    }
}

impl<T> Drop for AbortOnDropTask<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

enum ReadyProducerState {
    ReadError(std::io::Error),
    Finished,
}

async fn ready_producer_state<R>(task: &mut AbortOnDropTask<std::io::Result<(R, usize)>>) -> Option<ReadyProducerState> {
    if !task.is_finished() {
        tokio::task::yield_now().await;
    }
    if !task.is_finished() {
        return None;
    }
    match task.join().await {
        Ok(Err(err)) => Some(ReadyProducerState::ReadError(err)),
        Ok(Ok(_)) | Err(_) => Some(ReadyProducerState::Finished),
    }
}

trait EncodeIngestBuffer {
    fn is_buf_empty(&self) -> bool;
    fn buf_len(&self) -> usize;
    fn as_ingest_buf_mut(&mut self) -> impl bytes::BufMut + '_;
}

impl EncodeIngestBuffer for BytesMut {
    #[inline]
    fn is_buf_empty(&self) -> bool {
        self.is_empty()
    }

    #[inline]
    fn buf_len(&self) -> usize {
        self.len()
    }

    #[inline]
    fn as_ingest_buf_mut(&mut self) -> impl bytes::BufMut + '_ {
        self
    }
}

impl EncodeIngestBuffer for PooledEncodeBytesMut {
    #[inline]
    fn is_buf_empty(&self) -> bool {
        self.is_empty()
    }

    #[inline]
    fn buf_len(&self) -> usize {
        self.len()
    }

    #[inline]
    fn as_ingest_buf_mut(&mut self) -> impl bytes::BufMut + '_ {
        self.as_buf_mut()
    }
}

async fn read_all_into_bytes_mut<R, B>(reader: &mut R, buf: &mut B) -> std::io::Result<usize>
where
    R: AsyncRead + Unpin,
    B: EncodeIngestBuffer,
{
    use tokio::io::AsyncReadExt;

    loop {
        let read_res = {
            let mut target = buf.as_ingest_buf_mut();
            reader.read_buf(&mut target).await
        };
        match read_res {
            Ok(0) => return Ok(buf.buf_len()),
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
}

/// Read up to `limit` bytes into `buf`'s uninitialized spare capacity, appending after its
/// current length, and distinguish a clean EOF from a short read.
///
/// Mirrors `rustfs_utils::read_full_or_eof` semantics: returns `Ok(None)` when EOF is reached
/// before any byte is read, `Ok(Some(n))` once at least one byte is read, preserves
/// `InvalidData` errors (e.g. checksum mismatches) raised after a partial fill, and wraps other
/// partial-fill errors as `UnexpectedEof`. Unlike `resize` followed by a slice read, the spare
/// capacity is never zero-filled first, so full-block ingest skips a per-block memset.
async fn read_full_buf_or_eof<R, B>(reader: &mut R, buf: &mut B, limit: usize) -> std::io::Result<Option<usize>>
where
    R: AsyncRead + Unpin,
    B: EncodeIngestBuffer,
{
    use bytes::BufMut as _;
    use tokio::io::AsyncReadExt as _;

    debug_assert!(buf.is_buf_empty(), "block ingest buffer must start empty");
    debug_assert!(limit > 0, "limit must be non-zero (block_size is validated upstream)");
    let mut total = 0;
    while total < limit {
        let read_res = {
            let mut limited = buf.as_ingest_buf_mut().limit(limit - total);
            reader.read_buf(&mut limited).await
        };
        let n = match read_res {
            Ok(n) => n,
            Err(e) => {
                if total == 0 {
                    return Err(e);
                }
                // Preserve InvalidData (e.g. checksum mismatch) instead of wrapping it as
                // UnexpectedEof, so proper error handling can occur upstream.
                if e.kind() == std::io::ErrorKind::InvalidData {
                    return Err(e);
                }
                return Err(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, e));
            }
        };
        if n == 0 {
            break;
        }
        total += n;
    }
    if total == 0 { Ok(None) } else { Ok(Some(total)) }
}

#[allow(dead_code, reason = "byte accounting asserted by this file's tests (backlog#1823)")]
fn queued_block_bytes(block: &[Bytes]) -> usize {
    block.iter().map(Bytes::len).sum()
}

/// Owns an encoded queue entry's gauge contribution until its consumer takes it.
struct QueuedInflightBytes {
    bytes: usize,
}

impl QueuedInflightBytes {
    fn new(bytes: usize) -> Self {
        rustfs_io_metrics::add_ec_encode_inflight_bytes(bytes);
        Self { bytes }
    }

    fn settle(&mut self) {
        let bytes = std::mem::take(&mut self.bytes);
        if bytes != 0 {
            rustfs_io_metrics::remove_ec_encode_inflight_bytes(bytes);
        }
    }
}

impl Drop for QueuedInflightBytes {
    fn drop(&mut self) {
        self.settle();
    }
}

/// Couples an encoded block with its queue gauge contribution. Keeping the
/// guard in the queue entry also covers Tokio sends that complete through a
/// permit after the receiver has closed.
struct InflightEntry<T> {
    entry: T,
    accounting: QueuedInflightBytes,
}

impl<T> InflightEntry<T> {
    fn new(entry: T, bytes: usize) -> Self {
        Self {
            entry,
            accounting: QueuedInflightBytes::new(bytes),
        }
    }

    fn into_inner(mut self) -> T {
        self.accounting.settle();
        self.entry
    }
}

async fn send_queued<T>(
    sender: &mpsc::Sender<InflightEntry<T>>,
    entry: T,
    bytes: usize,
) -> Result<(), mpsc::error::SendError<InflightEntry<T>>> {
    let wait = ADAPTIVE_QUEUE
        .get()
        .filter(|_| sender.capacity() == 0)
        .map(|adaptive| (adaptive, Instant::now()));
    let result = sender.send(InflightEntry::new(entry, bytes)).await;
    if let Some((adaptive, started)) = wait
        && result.is_ok()
    {
        adaptive.observe_send_wait(started.elapsed());
    }
    result
}

fn queued_batch_bytes(batch: &[EncodedBlock]) -> usize {
    batch.iter().map(EncodedBlock::queued_bytes).sum()
}

fn dominant_error_summary_label(summary: &WriteQuorumFailureSummary) -> &'static str {
    summary.dominant_error_label
}

fn format_write_quorum_failure(summary: &WriteQuorumFailureSummary) -> String {
    format!(
        "erasure write quorum (required={}, achieved={}, failed={}, total={}, offline-disks={}/{}, retryable-failures={}, dominant-error={})",
        summary.required,
        summary.achieved,
        summary.failed,
        summary.total,
        summary.offline_disks,
        summary.total,
        summary.retryable_failures,
        dominant_error_summary_label(summary)
    )
}

fn quorum_dominant_error_metric_label(summary: &WriteQuorumFailureSummary) -> &'static str {
    dominant_error_summary_label(summary)
}

/// Progress deadlines that bound how long shard writers may stall.
///
/// A single shard write (or writer shutdown) is a unit of forward progress: for
/// a remote shard the underlying `HttpWriter` buffers the bytes and hands them
/// to a background HTTP task, so a peer that accepts the connection but never
/// drains the body eventually wedges the write once the bounded buffers fill.
/// Without a deadline that stalled writer is awaited forever and pins an
/// otherwise-healthy write quorum (rustfs/backlog#1319).
///
/// * `stall_timeout` is re-armed on every shard write, so it bounds a stall, not
///   the total transfer time of a large object — a slow-but-honest writer that
///   keeps completing shards is never killed.
/// * `absolute_cap` is an optional administrator backstop: the shard writers for
///   one object are engaged for at most this long in aggregate. It defends
///   against a "slow-drip" peer that produces just enough progress to reset the
///   per-shard timeout on every block while never converging. Disabled by
///   default so a legitimate large upload over a slow link is not killed on
///   total time alone.
#[derive(Debug, Clone, Copy)]
pub(crate) struct WriteProgressPolicy {
    stall_timeout: Option<std::time::Duration>,
    absolute_cap: Option<std::time::Duration>,
}

impl WriteProgressPolicy {
    /// Build a policy, mapping a zero duration to "disabled" for both knobs.
    pub(crate) fn new(stall_timeout: std::time::Duration, absolute_cap: std::time::Duration) -> Self {
        Self {
            stall_timeout: (!stall_timeout.is_zero()).then_some(stall_timeout),
            absolute_cap: (!absolute_cap.is_zero()).then_some(absolute_cap),
        }
    }
}

impl Default for WriteProgressPolicy {
    fn default() -> Self {
        Self::new(
            crate::disk::disk_store::get_object_disk_write_stall_timeout(),
            crate::disk::disk_store::get_object_disk_write_absolute_cap(),
        )
    }
}

/// Caller-specific completion behavior for an erasure write.
///
/// A multipart upload must not discard a different healthy shard from each
/// part merely because another quorum finished first: the final object needs
/// a quorum of disks carrying every part. Pending writers still obey the
/// existing progress and absolute deadlines and never count as completed.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ShardWritePolicy {
    quorum: usize,
    post_quorum: PostQuorumPolicy,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PostQuorumPolicy {
    Grace,
    ExistingBudget,
}

impl ShardWritePolicy {
    pub(crate) fn object(quorum: usize) -> Self {
        Self {
            quorum,
            post_quorum: PostQuorumPolicy::Grace,
        }
    }

    pub(crate) fn multipart(quorum: usize) -> Self {
        Self {
            quorum,
            post_quorum: PostQuorumPolicy::ExistingBudget,
        }
    }
}

/// After write quorum is already in hand, how long a slower shard may still
/// finish before it is dropped. The per-shard stall budget (30s by default)
/// is what a black-hole peer is allowed to consume *before* quorum exists.
/// Once quorum exists, waiting out that whole budget pins the caller for as
/// long as the client request timeout, so the client gives up on a write the
/// remaining disks have already accepted.
///
/// 1500ms remains 20x shorter than the 30s stall budget so truly hung peers are
/// dropped promptly, while giving healthy cloud/NVMe disks enough headroom for
/// normal 250-800ms write/fdatasync tail latency spikes without triggering
/// false degraded writes and metastable background heal storms.
const WRITE_QUORUM_STRAGGLER_GRACE: std::time::Duration = std::time::Duration::from_millis(1500);

fn post_quorum_straggler_grace(stall_timeout: Option<std::time::Duration>) -> Option<std::time::Duration> {
    stall_timeout.map(|stall| stall.min(WRITE_QUORUM_STRAGGLER_GRACE))
}

/// Drive shard operations within their existing deadlines. Ordinary object
/// writes additionally stop after the post-quorum grace; multipart writes keep
/// polling all candidates within the same operation budget. A `false` slot
/// never completed and must be excluded from commit.
async fn await_write_quorum<F>(
    write_quorum: usize,
    stall_timeout: Option<std::time::Duration>,
    slot_count: usize,
    post_quorum: PostQuorumPolicy,
    mut futures: FuturesUnordered<F>,
) -> SmallVec<bool, MAX_ERASURE_SET_DRIVE_COUNT>
where
    F: std::future::Future<Output = (usize, bool)>,
{
    let mut saw = SmallVec::from_iter(std::iter::repeat_n(false, slot_count));
    let mut successes = 0usize;
    let mut grace = std::pin::pin!(None::<tokio::time::Sleep>);
    loop {
        if futures.is_empty() {
            break;
        }
        let completed = match grace.as_mut().as_pin_mut() {
            Some(sleep) => {
                tokio::select! {
                    biased;
                    item = futures.next() => item,
                    () = sleep => break,
                }
            }
            None => futures.next().await,
        };
        let Some((index, succeeded)) = completed else {
            break;
        };
        if let Some(slot) = saw.get_mut(index) {
            *slot = true;
        }
        if succeeded {
            successes = successes.saturating_add(1);
            if successes >= write_quorum
                && post_quorum == PostQuorumPolicy::Grace
                && grace.is_none()
                && let Some(delay) = post_quorum_straggler_grace(stall_timeout)
            {
                grace.set(Some(tokio::time::sleep(delay)));
            }
        }
    }
    saw
}

fn abandon_unfinished_writers(writers: &mut [Option<BitrotWriterWrapper>], errs: &mut [Option<Error>], saw: &[bool]) {
    for (index, seen) in saw.iter().enumerate() {
        if *seen || errs.get(index).and_then(Option::as_ref).is_some() {
            continue;
        }
        if let Some(err) = errs.get_mut(index) {
            *err = Some(Error::Timeout);
        }
        if let Some(writer) = writers.get_mut(index) {
            *writer = None;
        }
    }
}

pub(crate) struct MultiWriter<'a> {
    writers: &'a mut [Option<BitrotWriterWrapper>],
    integrity: Option<&'a mut IntegrityBuilder>,
    write_quorum: usize,
    post_quorum: PostQuorumPolicy,
    errs: Vec<Option<Error>>,
    policy: WriteProgressPolicy,
    /// Absolute deadline for the whole object, armed lazily on the first
    /// progress-bounded operation when `policy.absolute_cap` is set.
    absolute_deadline: Option<tokio::time::Instant>,
}

impl<'a> MultiWriter<'a> {
    pub fn new(writers: &'a mut [Option<BitrotWriterWrapper>], write_policy: ShardWritePolicy) -> Self {
        Self::with_policy(writers, write_policy, WriteProgressPolicy::default())
    }

    pub fn with_policy(
        writers: &'a mut [Option<BitrotWriterWrapper>],
        write_policy: ShardWritePolicy,
        policy: WriteProgressPolicy,
    ) -> Self {
        let length = writers.len();
        MultiWriter {
            writers,
            integrity: None,
            write_quorum: write_policy.quorum,
            post_quorum: write_policy.post_quorum,
            errs: vec![None; length],
            policy,
            absolute_deadline: None,
        }
    }

    pub(super) fn take_retryable_internode_write_failure(&mut self) -> Option<Error> {
        self.errs
            .iter_mut()
            .find(|error| error.as_ref().is_some_and(Error::is_retryable_internode_write_failure))
            .and_then(Option::take)
    }

    /// Effective budget for one shard operation: the smaller of the per-shard
    /// stall timeout and the time remaining until the object's absolute cap.
    /// Returns `None` when neither deadline is configured (wait indefinitely).
    fn next_progress_budget(&mut self) -> Option<std::time::Duration> {
        if let Some(cap) = self.policy.absolute_cap {
            let deadline = *self
                .absolute_deadline
                .get_or_insert_with(|| tokio::time::Instant::now() + cap);
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.policy.stall_timeout {
                Some(stall) => Some(stall.min(remaining)),
                None => Some(remaining),
            }
        } else {
            self.policy.stall_timeout
        }
    }

    async fn write_shard_bytes(
        writer_opt: &mut Option<BitrotWriterWrapper>,
        err: &mut Option<Error>,
        digest_slot: Option<&mut Option<[u8; 32]>>,
        shard: Bytes,
        integrity_spec: Option<(rustfs_filemeta::shard_integrity::PartIntegrity, u32, usize)>,
    ) {
        let shard_len = shard.len();
        match writer_opt {
            Some(writer) => match writer.write_shard_bytes(shard, integrity_spec).await {
                Ok((n, digest)) => {
                    if let Some(slot) = digest_slot {
                        *slot = digest;
                    }
                    if n < shard_len {
                        *err = Some(Error::ShortWrite);
                        *writer_opt = None; // Mark as failed
                    } else {
                        *err = None;
                    }
                }
                Err(e) => {
                    *err = Some(Error::from(e));
                    *writer_opt = None; // Mark as failed so the caller drops this disk before commit
                }
            },
            None => {
                *err = Some(Error::DiskNotFound);
            }
        }
    }

    pub async fn write(&mut self, data: Vec<Bytes>) -> std::io::Result<()> {
        self.write_shards_bytes(data.into_iter(), (0..self.writers.len()).map(|_| None), None)
            .await
    }

    async fn write_block(&mut self, block: &EncodedBlock) -> std::io::Result<()> {
        let Some(integrity_part) = self.integrity.as_ref().map(|builder| builder.part().clone()) else {
            return self
                .write_shards_bytes(block.shards_bytes(), (0..self.writers.len()).map(|_| None), None)
                .await;
        };
        if block.shards().len() != integrity_part.layout.shards() {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "shard integrity verification failed",
            ));
        }

        let mut digests = vec![None; self.writers.len()];
        let write_res = self
            .write_shards_bytes(block.shards_bytes(), digests.iter_mut().map(Some), Some(&integrity_part))
            .await;
        if let Some(integrity) = &mut self.integrity {
            // Commit every coding index, including disks absent from the write.
            integrity.push_with_precomputed(block.shards(), &digests).await?;
        }
        write_res
    }

    async fn write_shards_bytes<'digest>(
        &mut self,
        shards: impl ExactSizeIterator<Item = Bytes>,
        digest_slots: impl ExactSizeIterator<Item = Option<&'digest mut Option<[u8; 32]>>>,
        integrity_part: Option<&rustfs_filemeta::shard_integrity::PartIntegrity>,
    ) -> std::io::Result<()> {
        assert_eq!(shards.len(), self.writers.len());
        assert_eq!(digest_slots.len(), self.writers.len());

        let budget = self.next_progress_budget();
        let stall_timeout = self.policy.stall_timeout;
        let write_quorum = self.write_quorum;
        let slot_count = self.writers.len();
        let saw = {
            let futures = FuturesUnordered::new();
            for (index, (((writer_opt, err), digest_slot), shard)) in self
                .writers
                .iter_mut()
                .zip(self.errs.iter_mut())
                .zip(digest_slots)
                .zip(shards)
                .enumerate()
            {
                if err.is_some() {
                    continue; // Skip if we already have an error for this writer
                }
                let integrity_spec = integrity_part.map(|part| (part.clone(), part.stripes, index));
                // A shard write that makes no forward progress within `budget` is
                // failed and its disk dropped, so a stalled peer cannot pin an
                // otherwise-healthy write quorum (rustfs/backlog#1319). `budget`
                // is recomputed per block, so it bounds a stall — not the total
                // transfer time. Only ordinary object writes add the shorter
                // post-quorum grace; multipart preserves this operation budget.
                futures.push(async move {
                    match budget {
                        Some(budget) => {
                            match tokio::time::timeout(
                                budget,
                                Self::write_shard_bytes(writer_opt, err, digest_slot, shard, integrity_spec),
                            )
                            .await
                            {
                                Ok(()) => {}
                                Err(_elapsed) => {
                                    *err = Some(Error::Timeout);
                                    *writer_opt = None;
                                }
                            }
                        }
                        None => Self::write_shard_bytes(writer_opt, err, digest_slot, shard, integrity_spec).await,
                    }
                    let succeeded = err.is_none() && writer_opt.is_some();
                    (index, succeeded)
                });
            }
            await_write_quorum(write_quorum, stall_timeout, slot_count, self.post_quorum, futures).await
        };
        abandon_unfinished_writers(self.writers, &mut self.errs, &saw);

        let nil_count = self.errs.iter().filter(|&e| e.is_none()).count();
        if nil_count >= self.write_quorum {
            return Ok(());
        }

        let write_err =
            reduce_write_quorum_errs(&self.errs, OBJECT_OP_IGNORED_ERRS, self.write_quorum).unwrap_or(Error::ErasureWriteQuorum);
        let summary = build_write_quorum_failure_summary(&self.errs, OBJECT_OP_IGNORED_ERRS, self.write_quorum);
        let summary_text = format_write_quorum_failure(&summary);
        runtime_sources::record_erasure_write_quorum_failure("write", quorum_dominant_error_metric_label(&summary));
        error!(
            required = summary.required,
            achieved = summary.achieved,
            failed = summary.failed,
            total = summary.total,
            offline_disks = summary.offline_disks,
            retryable_failures = summary.retryable_failures,
            dominant_error = summary.dominant_error_label,
            returned_error = %write_err,
            errs = ?self.errs,
            "Erasure encode write quorum unavailable: {summary_text}"
        );
        Err(write_err.into())
    }

    async fn shutdown_writer(writer_opt: &mut Option<BitrotWriterWrapper>, err: &mut Option<Error>) {
        match writer_opt {
            Some(writer) => match writer.shutdown().await {
                Ok(()) => {
                    *err = None;
                }
                Err(e) => {
                    *err = Some(Error::from(e));
                    *writer_opt = None;
                }
            },
            None => {
                *err = Some(Error::DiskNotFound);
            }
        }
    }

    pub(crate) async fn finish_and_shutdown(&mut self, total: usize) -> std::io::Result<()> {
        let mut prewritten = Vec::new();
        if let Some(integrity) = self.integrity.as_deref_mut() {
            let prepared = integrity.prepare(total).await?;
            if let Some(idx_bytes) = prepared.memory_bytes() {
                let idx_name = prepared.part.file_name();
                prewritten.resize(self.writers.len(), false);
                for (index, (writer_opt, err)) in self.writers.iter_mut().zip(self.errs.iter()).enumerate() {
                    if err.is_none()
                        && let Some(writer) = writer_opt.as_mut()
                    {
                        prewritten[index] = writer.set_pending_integrity_index(&idx_name, idx_bytes.clone());
                    }
                }
            }
        }
        self.shutdown().await?;
        if let Some(integrity) = self.integrity.take()
            && !prewritten.is_empty()
        {
            for (index, slot) in prewritten.iter_mut().enumerate() {
                if self.errs[index].is_some() || self.writers[index].is_none() {
                    *slot = false;
                }
            }
            integrity.set_prewritten_disks(prewritten);
        }
        Ok(())
    }

    pub async fn shutdown(&mut self) -> std::io::Result<()> {
        crate::hp_guard!("MultiWriter::shutdown");
        let budget = self.next_progress_budget();
        let stall_timeout = self.policy.stall_timeout;
        let write_quorum = self.write_quorum;
        let slot_count = self.writers.len();
        let saw = {
            let futures = FuturesUnordered::new();
            for (index, (writer_opt, err)) in self.writers.iter_mut().zip(self.errs.iter_mut()).enumerate() {
                if err.is_some() {
                    continue;
                }
                // Shutdown flushes the tail and waits for the remote to finish the
                // HTTP request; a black-hole peer that never responds would hang
                // here forever for a small object whose bytes were fully buffered
                // (so `write` never blocked). Bound it with the same progress
                // budget and drop the stalled writer before the quorum check.
                // Ordinary object writes also apply their post-quorum grace;
                // multipart waits for all candidates within this same budget.
                futures.push(async move {
                    match budget {
                        Some(budget) => match tokio::time::timeout(budget, Self::shutdown_writer(writer_opt, err)).await {
                            Ok(()) => {}
                            Err(_elapsed) => {
                                *err = Some(Error::Timeout);
                                *writer_opt = None;
                            }
                        },
                        None => Self::shutdown_writer(writer_opt, err).await,
                    }
                    let succeeded = err.is_none() && writer_opt.is_some();
                    (index, succeeded)
                });
            }
            await_write_quorum(write_quorum, stall_timeout, slot_count, self.post_quorum, futures).await
        };
        abandon_unfinished_writers(self.writers, &mut self.errs, &saw);

        let nil_count = self.errs.iter().filter(|&e| e.is_none()).count();
        if nil_count >= self.write_quorum {
            return Ok(());
        }

        let write_err =
            reduce_write_quorum_errs(&self.errs, OBJECT_OP_IGNORED_ERRS, self.write_quorum).unwrap_or(Error::ErasureWriteQuorum);
        let summary = build_write_quorum_failure_summary(&self.errs, OBJECT_OP_IGNORED_ERRS, self.write_quorum);
        let summary_text = format_write_quorum_failure(&summary);
        runtime_sources::record_erasure_write_quorum_failure("shutdown", quorum_dominant_error_metric_label(&summary));
        error!(
            required = summary.required,
            achieved = summary.achieved,
            failed = summary.failed,
            total = summary.total,
            offline_disks = summary.offline_disks,
            retryable_failures = summary.retryable_failures,
            dominant_error = summary.dominant_error_label,
            returned_error = %write_err,
            errs = ?self.errs,
            "Erasure encode shutdown quorum unavailable: {summary_text}"
        );
        Err(write_err.into())
    }
}

impl Erasure {
    pub(crate) async fn encode_with_shard_integrity<R>(
        self: Arc<Self>,
        reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        write_policy: ShardWritePolicy,
        part_number: usize,
        mode: IntegrityEncodeMode,
        protected: bool,
    ) -> std::io::Result<(R, usize, Option<Vec<Bytes>>, Option<PreparedIntegrity>)>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
    {
        let mut integrity = if protected {
            let layout = rustfs_filemeta::shard_integrity::IntegrityLayout::new(
                self.data_shards,
                self.parity_shards,
                self.block_size,
                self.uses_legacy_codec(),
            )
            .map_err(std::io::Error::other)?;
            Some(IntegrityBuilder::new(layout, part_number)?)
        } else {
            None
        };
        let (reader, size, inline) = match mode {
            IntegrityEncodeMode::Inline(hint) => {
                let (reader, size, shards) = self
                    .encode_inline_shards_with_integrity(reader, hint, integrity.as_mut())
                    .await?;
                (reader, size, Some(shards))
            }
            IntegrityEncodeMode::SingleBlock(hint) => {
                let (reader, size) = self
                    .encode_small_direct(reader, writers, write_policy, true, hint, integrity.as_mut())
                    .await?;
                (reader, size, None)
            }
            IntegrityEncodeMode::Streaming => {
                let (reader, size) = self
                    .encode_with_ingest_mode(reader, writers, write_policy, use_bytesmut_ingest(), integrity.as_mut())
                    .await?;
                (reader, size, None)
            }
            IntegrityEncodeMode::Batched => {
                let (reader, size) = self
                    .encode_batched_with_integrity(reader, writers, write_policy, integrity.as_mut())
                    .await?;
                (reader, size, None)
            }
        };
        let integrity = match integrity {
            Some(integrity) => Some(integrity.finish(size).await?),
            None => None,
        };
        Ok((reader, size, inline, integrity))
    }

    async fn encode_block(self: Arc<Self>, encode_buf: Vec<u8>, len: usize) -> std::io::Result<(EncodedBlock, Vec<u8>)> {
        let encode_stage_start = stage_timer_if_enabled();
        let encode_once = move || {
            let res = self.encode_data_block(&encode_buf[..len]);
            (res, encode_buf)
        };

        let (res, returned_buf) = match tokio::runtime::Handle::current().runtime_flavor() {
            // EC encode is a short CPU burst (~110µs per 1MiB block, p99 ~542µs).
            // On the multi-threaded runtime block_in_place parked the worker and
            // churned the scheduler for a cost comparable to the encode itself
            // (rustfs/backlog#932); at this duration a direct inline call is
            // cheaper and equally correct. CurrentThread (and any other flavor)
            // keep spawn_blocking so the sole executor thread is never blocked
            // and block_in_place's multi-thread-only requirement is respected.
            RuntimeFlavor::MultiThread => encode_once(),
            RuntimeFlavor::CurrentThread => tokio::task::spawn_blocking(encode_once)
                .await
                .map_err(|err| std::io::Error::other(format!("EC encode task failed: {err}")))?,
            _ => tokio::task::spawn_blocking(encode_once)
                .await
                .map_err(|err| std::io::Error::other(format!("EC encode task failed: {err}")))?,
        };

        record_internal_stage_if_enabled("erasure_encode_cpu", encode_stage_start);
        Ok((res?, returned_buf))
    }

    async fn encode_block_bytes_mut(
        self: Arc<Self>,
        encode_buf: PooledEncodeBytesMut,
        len: usize,
    ) -> std::io::Result<EncodedBlock> {
        let encode_stage_start = stage_timer_if_enabled();
        let encode_once = move || self.encode_pooled_bytes_mut_block(encode_buf, len);

        let res = match tokio::runtime::Handle::current().runtime_flavor() {
            // Same rationale as encode_block: inline the short EC burst on the
            // multi-threaded runtime instead of parking a worker via
            // block_in_place; keep spawn_blocking on single-threaded flavors.
            RuntimeFlavor::MultiThread => encode_once(),
            RuntimeFlavor::CurrentThread => tokio::task::spawn_blocking(encode_once)
                .await
                .map_err(|err| std::io::Error::other(format!("EC encode task failed: {err}")))?,
            _ => tokio::task::spawn_blocking(encode_once)
                .await
                .map_err(|err| std::io::Error::other(format!("EC encode task failed: {err}")))?,
        };

        record_internal_stage_if_enabled("erasure_encode_cpu", encode_stage_start);
        res
    }

    async fn encode_small_direct<R>(
        self: Arc<Self>,
        mut reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        write_policy: ShardWritePolicy,
        require_single_block: bool,
        size_hint: usize,
        integrity: Option<&mut IntegrityBuilder>,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin,
    {
        use tokio::io::AsyncReadExt;

        // Reserve 1 extra byte beyond the target capacity so the final `read_buf`
        // EOF check sees spare capacity even on zero-parity (`EC:0`) layouts.
        let mut buf = checkout_encode_bytes_mut(small_ingest_capacity(&self, size_hint).saturating_add(1).max(32));
        let read_res = if require_single_block {
            let read_limit = match self.block_size.checked_add(1).and_then(|n| u64::try_from(n).ok()) {
                Some(limit) => limit,
                None => {
                    return_encode_bytes_mut(buf);
                    return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "erasure block_size is too large"));
                }
            };
            let mut limited = (&mut reader).take(read_limit);
            read_all_into_bytes_mut(&mut limited, &mut buf).await
        } else {
            read_all_into_bytes_mut(&mut reader, &mut buf).await
        };
        let total = match read_res {
            Ok(total) => total,
            Err(err) => {
                return_encode_bytes_mut(buf);
                return Err(err);
            }
        };

        if total == 0 {
            return_encode_bytes_mut(buf);
            return Ok((reader, 0));
        }

        if require_single_block && total > self.block_size {
            return_encode_bytes_mut(buf);
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "single-block non-inline fast path expects total <= block_size",
            ));
        }

        let block = self.encode_pooled_bytes_mut_block(buf, total)?;
        let mut mw = MultiWriter::new(writers, write_policy);
        mw.integrity = integrity;
        mw.write_block(&block).await?;
        mw.finish_and_shutdown(total).await?;
        Ok((reader, total))
    }

    /// Encode a small inline object directly into its per-disk bitrot payloads.
    /// The returned bytes are the same `[hash][shard]` representation produced
    /// by `BitrotWriter`, ready to be embedded in each disk's staged `xl.meta`.
    #[hotpath::measure(impl_type = "Erasure")]
    #[cfg(test)]
    pub(crate) async fn encode_inline_shards_with_size_hint<R>(
        self: Arc<Self>,
        reader: R,
        size_hint: usize,
    ) -> std::io::Result<(R, usize, Vec<Bytes>)>
    where
        R: AsyncRead + Send + Sync + Unpin,
    {
        self.encode_inline_shards_with_integrity(reader, size_hint, None).await
    }

    async fn encode_inline_shards_with_integrity<R>(
        self: Arc<Self>,
        mut reader: R,
        size_hint: usize,
        integrity: Option<&mut IntegrityBuilder>,
    ) -> std::io::Result<(R, usize, Vec<Bytes>)>
    where
        R: AsyncRead + Send + Sync + Unpin,
    {
        // Match read_to_end's minimum allocation and keep 1 extra spare byte so
        // the EOF `read_buf` check never grows an exact-sized buffer.
        let mut buf = checkout_encode_bytes_mut(inline_ingest_capacity(&self, size_hint)?.saturating_add(1).max(32));
        let total = match read_all_into_bytes_mut(&mut reader, &mut buf).await {
            Ok(total) => total,
            Err(err) => {
                return_encode_bytes_mut(buf);
                return Err(err);
            }
        };
        if total == 0 {
            return_encode_bytes_mut(buf);
            return Ok((reader, 0, Vec::new()));
        }

        let block = self.encode_pooled_buffer_mut(buf, total)?;
        if let Some(integrity) = integrity {
            integrity.push(block.shards()).await?;
        }
        let inline_shards = block.into_inline_shards()?;

        Ok((reader, total, inline_shards))
    }

    #[hotpath::measure(impl_type = "Erasure")]
    pub async fn encode<R>(
        self: Arc<Self>,
        reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        quorum: usize,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
    {
        let use_bytesmut_ingest = use_bytesmut_ingest();
        self.encode_with_ingest_mode(reader, writers, ShardWritePolicy::object(quorum), use_bytesmut_ingest, None)
            .await
    }

    /// Streaming encode with an explicit ingest-buffer strategy. `encode` resolves the
    /// strategy from `RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST` once per process via
    /// `OnceLock`, so the cached value latches on first use; tests must call this
    /// directly with an explicit flag (not `encode` + env vars) to exercise both paths.
    async fn encode_with_ingest_mode<R>(
        self: Arc<Self>,
        mut reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        write_policy: ShardWritePolicy,
        use_bytesmut_ingest: bool,
        integrity: Option<&mut IntegrityBuilder>,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
    {
        if self.block_size == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "erasure block_size must be non-zero",
            ));
        }

        // Bound queued encoded blocks by a queue budget; this does not bound
        // reader, encoder, writer, allocator, or process-RSS memory.
        let expanded_block_bytes = self.shard_size().saturating_mul(self.total_shard_count());
        let (inflight_blocks, _stream) = start_encode_queue(self.block_size, expanded_block_bytes, 1);
        let (tx, mut rx) = mpsc::channel::<InflightEntry<EncodedBlock>>(inflight_blocks);

        let mut task = AbortOnDropTask::new(tokio::spawn(async move {
            let block_size = self.block_size;
            let mut total = 0;
            if use_bytesmut_ingest {
                // HP-10 (rustfs/backlog#931): reserve the EC-expanded block size up front.
                // Both shard-size formulas are monotone in data_len, so the resize to
                // `need_total_size` inside `encode_data_bytes_mut` always stays within this
                // capacity and never reallocates. Reading into uninitialized spare capacity
                // (instead of resize + slice read) also skips zero-filling each fresh buffer.
                let ingest_capacity = expanded_block_bytes.max(block_size);
                let mut buf = checkout_encode_bytes_mut(ingest_capacity);
                loop {
                    match read_full_buf_or_eof(&mut reader, &mut buf, block_size).await {
                        Ok(Some(n)) => {
                            debug_assert!(n > 0, "non-zero block_size prevents zero-length reads");
                            debug_assert_eq!(buf.len(), n, "ingest buffer length must equal bytes read");
                            total += n;
                            let encode_buf = buf;
                            let res = self.clone().encode_block_bytes_mut(encode_buf, n).await?;
                            let queued_bytes = res.queued_bytes();
                            let _producer_stage = rustfs_io_metrics::track_ec_encode_producer_bytes(queued_bytes);
                            let send_wait_stage_start = stage_timer_if_enabled();
                            if let Err(err) = send_queued(&tx, res, queued_bytes).await {
                                return Err(std::io::Error::other(format!("Failed to send encoded data : {err}")));
                            }
                            record_internal_stage_if_enabled("erasure_encode_send_wait", send_wait_stage_start);
                            // Encoded shards recycle the previous allocation via `freeze_pooled_bytes_mut`
                            // once all shard writers drop their `Bytes` slices.
                            buf = checkout_encode_bytes_mut(ingest_capacity);
                        }
                        Ok(None) => {
                            return_encode_bytes_mut(buf);
                            break;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                            return_encode_bytes_mut(buf);
                            if let Some(inner) = e.get_ref()
                                && rustfs_rio::is_checksum_mismatch(inner)
                            {
                                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()));
                            }
                            return Err(e);
                        }
                        Err(e) => {
                            return_encode_bytes_mut(buf);
                            return Err(e);
                        }
                    }
                }
            } else {
                let mut buf = vec![0u8; block_size];
                loop {
                    match rustfs_utils::read_full_or_eof(&mut reader, &mut buf).await {
                        Ok(Some(n)) => {
                            debug_assert!(n > 0, "non-zero block_size prevents zero-length reads");
                            total += n;
                            let encode_buf = std::mem::take(&mut buf);
                            let (res, returned_buf) = self.clone().encode_block(encode_buf, n).await?;
                            buf = returned_buf;
                            let queued_bytes = res.queued_bytes();
                            let _producer_stage = rustfs_io_metrics::track_ec_encode_producer_bytes(queued_bytes);
                            let send_wait_stage_start = stage_timer_if_enabled();
                            if let Err(err) = send_queued(&tx, res, queued_bytes).await {
                                return Err(std::io::Error::other(format!("Failed to send encoded data : {err}")));
                            }
                            record_internal_stage_if_enabled("erasure_encode_send_wait", send_wait_stage_start);
                        }
                        Ok(None) => {
                            break;
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                            // Check if the inner error is a checksum mismatch - if so, propagate it
                            if let Some(inner) = e.get_ref()
                                && rustfs_rio::is_checksum_mismatch(inner)
                            {
                                return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()));
                            }
                            return Err(e);
                        }
                        Err(e) => {
                            return Err(e);
                        }
                    }
                }
            }

            Ok((reader, total))
        }));

        let mut writers = MultiWriter::new(writers, write_policy);
        writers.integrity = integrity;

        let mut write_err = None;

        loop {
            let recv_wait_stage_start = stage_timer_if_enabled();
            let Some(block) = rx.recv().await else {
                break;
            };
            record_internal_stage_if_enabled("erasure_encode_recv_wait", recv_wait_stage_start);
            let block = block.into_inner();
            if block.is_empty() {
                break;
            }
            let _writer_stage = rustfs_io_metrics::track_ec_encode_writer_bytes(block.queued_bytes());
            let write_stage_start = stage_timer_if_enabled();
            if let Err(err) = writers.write_block(&block).await {
                write_err = Some(err);
                break;
            }
            record_internal_stage_if_enabled("erasure_encode_write", write_stage_start);
        }

        if let Some(mut err) = write_err {
            match ready_producer_state(&mut task).await {
                Some(ReadyProducerState::ReadError(read_err)) => err = read_err,
                Some(ReadyProducerState::Finished) => {}
                None => task.abort_and_wait().await,
            }
            drop(rx);
            let shutdown_stage_start = stage_timer_if_enabled();
            if let Err(shutdown_err) = writers.shutdown().await {
                error!("failed to shutdown erasure writers after write error: {:?}", shutdown_err);
            }
            record_internal_stage_if_enabled("erasure_encode_shutdown", shutdown_stage_start);
            return Err(err);
        }

        let (reader, total) = task.join().await??;
        let shutdown_stage_start = stage_timer_if_enabled();
        writers.finish_and_shutdown(total).await?;
        record_internal_stage_if_enabled("erasure_encode_shutdown", shutdown_stage_start);
        Ok((reader, total))
    }

    #[hotpath::measure(impl_type = "Erasure")]
    pub async fn encode_batched<R>(
        self: Arc<Self>,
        reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        quorum: usize,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
    {
        self.encode_batched_with_integrity(reader, writers, ShardWritePolicy::object(quorum), None)
            .await
    }

    async fn encode_batched_with_integrity<R>(
        self: Arc<Self>,
        mut reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        write_policy: ShardWritePolicy,
        integrity: Option<&mut IntegrityBuilder>,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin + 'static,
    {
        if self.block_size == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "erasure block_size must be non-zero",
            ));
        }

        let expanded_block_bytes = self.shard_size().saturating_mul(self.total_shard_count());
        let batch_blocks = encode_batch_block_count();
        let (inflight_blocks, _stream) = start_encode_queue(self.block_size, expanded_block_bytes, batch_blocks);
        let batch_blocks = batch_blocks.min(inflight_blocks);
        let channel_capacity = inflight_blocks.div_ceil(batch_blocks).max(1);
        let (tx, mut rx) = mpsc::channel::<InflightEntry<Vec<EncodedBlock>>>(channel_capacity);

        let mut task = AbortOnDropTask::new(tokio::spawn(async move {
            let block_size = self.block_size;
            let mut total = 0;
            let ingest_capacity = expanded_block_bytes.max(block_size);
            let mut buf = checkout_encode_bytes_mut(ingest_capacity);
            let mut pending_batch = Vec::with_capacity(batch_blocks);
            let mut pending_batch_bytes = 0usize;
            let mut pending_batch_stage = None;
            loop {
                match read_full_buf_or_eof(&mut reader, &mut buf, block_size).await {
                    Ok(Some(n)) => {
                        debug_assert!(n > 0, "non-zero block_size prevents zero-length reads");
                        total += n;
                        let res = self.clone().encode_block_bytes_mut(buf, n).await?;
                        buf = checkout_encode_bytes_mut(ingest_capacity);
                        let queued_bytes = res.queued_bytes();
                        pending_batch_bytes = pending_batch_bytes.saturating_add(queued_bytes);
                        pending_batch.push(res);
                        drop(pending_batch_stage.take());
                        pending_batch_stage = Some(rustfs_io_metrics::track_ec_encode_producer_bytes(pending_batch_bytes));

                        if pending_batch.len() >= batch_blocks {
                            let send_wait_stage_start = stage_timer_if_enabled();
                            if let Err(err) = send_queued(&tx, pending_batch, pending_batch_bytes).await {
                                return_encode_bytes_mut(buf);
                                return Err(std::io::Error::other(format!("Failed to send encoded data : {err}")));
                            }
                            record_internal_stage_if_enabled("erasure_encode_batched_send_wait", send_wait_stage_start);
                            drop(pending_batch_stage.take());
                            pending_batch = Vec::with_capacity(batch_blocks);
                            pending_batch_bytes = 0;
                        }
                    }
                    Ok(None) => {
                        return_encode_bytes_mut(buf);
                        break;
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                        return_encode_bytes_mut(buf);
                        if let Some(inner) = e.get_ref()
                            && rustfs_rio::is_checksum_mismatch(inner)
                        {
                            return Err(std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()));
                        }
                        return Err(e);
                    }
                    Err(e) => {
                        return_encode_bytes_mut(buf);
                        return Err(e);
                    }
                }
            }

            if !pending_batch.is_empty() {
                let send_wait_stage_start = stage_timer_if_enabled();
                if let Err(err) = send_queued(&tx, pending_batch, pending_batch_bytes).await {
                    return Err(std::io::Error::other(format!("Failed to send encoded data : {err}")));
                }
                record_internal_stage_if_enabled("erasure_encode_batched_send_wait", send_wait_stage_start);
                drop(pending_batch_stage);
            }

            Ok((reader, total))
        }));

        let mut writers = MultiWriter::new(writers, write_policy);
        writers.integrity = integrity;
        let mut write_err = None;

        loop {
            let recv_wait_stage_start = stage_timer_if_enabled();
            let Some(batch) = rx.recv().await else {
                break;
            };
            record_internal_stage_if_enabled("erasure_encode_batched_recv_wait", recv_wait_stage_start);
            let batch = batch.into_inner();
            let _writer_stage = rustfs_io_metrics::track_ec_encode_writer_bytes(queued_batch_bytes(&batch));
            let write_stage_start = stage_timer_if_enabled();
            for block in batch {
                if let Err(err) = writers.write_block(&block).await {
                    write_err = Some(err);
                    break;
                }
            }
            record_internal_stage_if_enabled("erasure_encode_batched_write", write_stage_start);
            if write_err.is_some() {
                break;
            }
        }

        if let Some(mut err) = write_err {
            match ready_producer_state(&mut task).await {
                Some(ReadyProducerState::ReadError(read_err)) => err = read_err,
                Some(ReadyProducerState::Finished) => {}
                None => task.abort_and_wait().await,
            }
            drop(rx);
            let shutdown_stage_start = stage_timer_if_enabled();
            if let Err(shutdown_err) = writers.shutdown().await {
                error!("failed to shutdown erasure writers after write error: {:?}", shutdown_err);
            }
            record_internal_stage_if_enabled("erasure_encode_batched_shutdown", shutdown_stage_start);
            return Err(err);
        }

        let (reader, total) = task.join().await??;
        let shutdown_stage_start = stage_timer_if_enabled();
        writers.finish_and_shutdown(total).await?;
        record_internal_stage_if_enabled("erasure_encode_batched_shutdown", shutdown_stage_start);
        Ok((reader, total))
    }

    /// Fast path for small inline objects: skip tokio::spawn + mpsc channel.
    /// Reads all data, encodes directly, writes shards sequentially.
    #[hotpath::measure(impl_type = "Erasure")]
    pub async fn encode_inline_small<R>(
        self: Arc<Self>,
        reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        quorum: usize,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin,
    {
        let size_hint = self.block_size;
        self.encode_small_direct(reader, writers, ShardWritePolicy::object(quorum), false, size_hint, None)
            .await
    }

    /// Size-aware inline fast path. `size_hint` only controls the bounded initial
    /// allocation; reads remain authoritative.
    #[hotpath::measure(impl_type = "Erasure")]
    pub async fn encode_inline_small_with_size_hint<R>(
        self: Arc<Self>,
        reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        quorum: usize,
        size_hint: usize,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin,
    {
        self.encode_small_direct(reader, writers, ShardWritePolicy::object(quorum), false, size_hint, None)
            .await
    }

    /// Fast path for single-block non-inline objects: avoids the producer/consumer
    /// pipeline in `encode()` while keeping the same writer/quorum/shutdown semantics.
    #[hotpath::measure(impl_type = "Erasure")]
    pub async fn encode_single_block_non_inline<R>(
        self: Arc<Self>,
        reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        quorum: usize,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin,
    {
        let size_hint = self.block_size;
        self.encode_small_direct(reader, writers, ShardWritePolicy::object(quorum), true, size_hint, None)
            .await
    }

    /// Size-aware single-block fast path. `size_hint` only controls the bounded
    /// initial allocation; reads remain authoritative.
    #[hotpath::measure(impl_type = "Erasure")]
    pub async fn encode_single_block_non_inline_with_size_hint<R>(
        self: Arc<Self>,
        reader: R,
        writers: &mut [Option<BitrotWriterWrapper>],
        quorum: usize,
        size_hint: usize,
    ) -> std::io::Result<(R, usize)>
    where
        R: AsyncRead + Send + Sync + Unpin,
    {
        self.encode_small_direct(reader, writers, ShardWritePolicy::object(quorum), true, size_hint, None)
            .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::erasure::coding::{BitrotWriterWrapper, CustomWriter};
    use crate::error::StorageError;
    use rustfs_rio::HardLimitReader;
    use rustfs_utils::HashAlgorithm;
    use std::future::Future;
    use std::io::Cursor;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll};
    use std::time::Duration;
    use tokio::io::{AsyncWrite, AsyncWriteExt, ReadBuf};
    use tokio::sync::oneshot;

    #[test]
    fn bytesmut_ingest_selector_defaults_to_owned_and_honors_overrides() {
        const CHILD_CASE: &str = "RUSTFS_TEST_BYTESMUT_INGEST_SELECTOR_CASE";
        if let Ok(case) = std::env::var(CHILD_CASE) {
            let expected = match case.as_str() {
                "default" | "true" => true,
                "false" => false,
                _ => panic!("unexpected ingest selector case: {case}"),
            };
            assert_eq!(use_bytesmut_ingest(), expected, "ingest selector case: {case}");
            return;
        }

        // Each selector probe needs a fresh OnceLock and an isolated environment.
        for case in ["default", "true", "false"] {
            let mut child = std::process::Command::new(std::env::current_exe().expect("ingest selector test executable"));
            child.args([
                "--exact",
                "erasure::coding::encode::tests::bytesmut_ingest_selector_defaults_to_owned_and_honors_overrides",
                "--nocapture",
            ]);
            child.env(CHILD_CASE, case);
            child.env_remove(ENV_RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST);
            if case != "default" {
                child.env(ENV_RUSTFS_ERASURE_ENCODE_BYTESMUT_INGEST, case);
            }
            let output = child.output().expect("start isolated ingest selector test");
            assert!(
                output.status.success(),
                "ingest selector case {case} failed:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
    }

    struct PendingReader {
        entered: Option<oneshot::Sender<()>>,
        dropped: Option<oneshot::Sender<()>>,
    }

    impl PendingReader {
        fn new() -> (Self, oneshot::Receiver<()>, oneshot::Receiver<()>) {
            let (entered_tx, entered_rx) = oneshot::channel();
            let (dropped_tx, dropped_rx) = oneshot::channel();
            (
                Self {
                    entered: Some(entered_tx),
                    dropped: Some(dropped_tx),
                },
                entered_rx,
                dropped_rx,
            )
        }
    }

    impl AsyncRead for PendingReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
            }
            Poll::Pending
        }
    }

    impl Drop for PendingReader {
        fn drop(&mut self) {
            if let Some(dropped) = self.dropped.take() {
                let _ = dropped.send(());
            }
        }
    }

    struct BlocksThenPendingReader {
        blocks_remaining: usize,
        block: Vec<u8>,
        blocked: Option<oneshot::Sender<()>>,
        dropped: Option<oneshot::Sender<()>>,
        final_block: Option<oneshot::Sender<()>>,
    }

    impl BlocksThenPendingReader {
        fn new(
            blocks_remaining: usize,
            block_size: usize,
        ) -> (Self, oneshot::Receiver<()>, oneshot::Receiver<()>, oneshot::Receiver<()>) {
            let (blocked_tx, blocked_rx) = oneshot::channel();
            let (dropped_tx, dropped_rx) = oneshot::channel();
            let (final_block_tx, final_block_rx) = oneshot::channel();
            (
                Self {
                    blocks_remaining,
                    block: vec![0x5a; block_size],
                    blocked: Some(blocked_tx),
                    dropped: Some(dropped_tx),
                    final_block: Some(final_block_tx),
                },
                blocked_rx,
                dropped_rx,
                final_block_rx,
            )
        }
    }

    impl AsyncRead for BlocksThenPendingReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if self.blocks_remaining == 0 {
                if let Some(blocked) = self.blocked.take() {
                    let _ = blocked.send(());
                }
                return Poll::Pending;
            }

            if self.blocks_remaining == 1
                && let Some(final_block) = self.final_block.take()
            {
                let _ = final_block.send(());
            }
            self.blocks_remaining -= 1;
            buf.put_slice(&self.block);
            Poll::Ready(Ok(()))
        }
    }

    impl Drop for BlocksThenPendingReader {
        fn drop(&mut self) {
            if let Some(dropped) = self.dropped.take() {
                let _ = dropped.send(());
            }
        }
    }

    #[derive(Debug)]
    struct ReadyReaderFailure;

    impl std::fmt::Display for ReadyReaderFailure {
        fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("injected reader failure")
        }
    }

    impl std::error::Error for ReadyReaderFailure {}

    #[derive(Debug)]
    struct BlocksThenErrorReader {
        blocks_remaining: usize,
        block: Vec<u8>,
        failed: Option<oneshot::Sender<()>>,
    }

    impl BlocksThenErrorReader {
        fn new(blocks_remaining: usize, block_size: usize) -> (Self, oneshot::Receiver<()>) {
            let (failed_tx, failed_rx) = oneshot::channel();
            (
                Self {
                    blocks_remaining,
                    block: vec![0x6b; block_size],
                    failed: Some(failed_tx),
                },
                failed_rx,
            )
        }
    }

    impl AsyncRead for BlocksThenErrorReader {
        fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
            if self.blocks_remaining > 0 {
                self.blocks_remaining -= 1;
                buf.put_slice(&self.block);
                return Poll::Ready(Ok(()));
            }
            if let Some(failed) = self.failed.take() {
                let _ = failed.send(());
            }
            Poll::Ready(Err(std::io::Error::other(ReadyReaderFailure)))
        }
    }

    fn erasure_with_zero_block_size() -> Erasure {
        let mut erasure = Erasure::default();
        erasure.data_shards = 1;
        erasure
    }

    #[derive(Clone, Default)]
    struct DeferredCommitWriter {
        buffered: Vec<u8>,
        committed: Arc<Mutex<Vec<u8>>>,
    }

    impl DeferredCommitWriter {
        fn new(committed: Arc<Mutex<Vec<u8>>>) -> Self {
            Self {
                buffered: Vec::new(),
                committed,
            }
        }
    }

    impl AsyncWrite for DeferredCommitWriter {
        fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            self.buffered.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            let buffered = std::mem::take(&mut self.buffered);
            let mut committed = self.committed.lock().unwrap();
            committed.extend_from_slice(&buffered);
            Poll::Ready(Ok(()))
        }
    }

    #[derive(Clone, Default)]
    struct FailingWriteWriter;

    impl AsyncWrite for FailingWriteWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Err(std::io::Error::other("injected write failure")))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct FailAfterReaderBlocksWriter {
        reader_blocked: oneshot::Receiver<()>,
        writes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl AsyncWrite for FailAfterReaderBlocksWriter {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, _buf: &[u8]) -> Poll<std::io::Result<usize>> {
            match Pin::new(&mut self.reader_blocked).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(_) => {
                    self.writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Poll::Ready(Err(std::io::Error::other("injected write failure after producer blocks")))
                }
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct FailAfterReaderErrorWriter {
        reader_failed: oneshot::Receiver<()>,
    }

    impl AsyncWrite for FailAfterReaderErrorWriter {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, _buf: &[u8]) -> Poll<std::io::Result<usize>> {
            match Pin::new(&mut self.reader_failed).poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(_) => Poll::Ready(Err(std::io::Error::other("injected write failure after reader error"))),
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct StallOnWriteWithSignal {
        entered: Option<oneshot::Sender<()>>,
        writes: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl AsyncWrite for StallOnWriteWithSignal {
        fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<std::io::Result<usize>> {
            self.writes.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if let Some(entered) = self.entered.take() {
                let _ = entered.send(());
            }
            Poll::Pending
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[derive(Clone, Default)]
    struct ShortWriteWriter;

    impl AsyncWrite for ShortWriteWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            Poll::Ready(Ok(buf.len().saturating_sub(1)))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[derive(Clone, Default)]
    struct ShutdownFailWriter {
        buffered: Vec<u8>,
    }

    impl AsyncWrite for ShutdownFailWriter {
        fn poll_write(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            self.buffered.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Err(std::io::Error::other("injected shutdown failure")))
        }
    }

    /// A writer that models a "black-hole" peer: it accepts up to `stall_after`
    /// bytes and then parks every subsequent `poll_write` forever (never
    /// registering a waker), the way a remote `HttpWriter` wedges once its
    /// bounded buffers fill and the peer never drains the body. With
    /// `stall_after = 0` it stalls on the very first byte. `poll_shutdown`
    /// completes only when `stall_shutdown` is false.
    #[derive(Clone)]
    struct StallingWriter {
        accepted: Arc<std::sync::atomic::AtomicUsize>,
        stall_after: usize,
        stall_shutdown: bool,
    }

    impl StallingWriter {
        fn stalls_on_write(stall_after: usize) -> Self {
            Self {
                accepted: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                stall_after,
                stall_shutdown: false,
            }
        }

        fn stalls_on_shutdown() -> Self {
            Self {
                accepted: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                stall_after: usize::MAX,
                stall_shutdown: true,
            }
        }
    }

    impl AsyncWrite for StallingWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            use std::sync::atomic::Ordering;
            let already = self.accepted.load(Ordering::SeqCst);
            if already >= self.stall_after {
                // Black hole: no forward progress, no waker registered.
                return Poll::Pending;
            }
            let take = buf.len().min(self.stall_after - already);
            self.accepted.fetch_add(take, Ordering::SeqCst);
            Poll::Ready(Ok(take))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            if self.stall_shutdown {
                Poll::Pending
            } else {
                Poll::Ready(Ok(()))
            }
        }
    }

    #[derive(Clone, Copy, Debug)]
    enum DelayedPhase {
        Write,
        Flush,
        Shutdown,
    }

    struct PhaseDelayedWriter {
        inner: DeferredCommitWriter,
        phase: DelayedPhase,
        delay: Duration,
        timer: Option<Pin<Box<tokio::time::Sleep>>>,
        ready: bool,
    }

    impl PhaseDelayedWriter {
        fn poll_delay(&mut self, cx: &mut Context<'_>) -> Poll<()> {
            if self.ready {
                return Poll::Ready(());
            }
            let timer = self.timer.get_or_insert_with(|| Box::pin(tokio::time::sleep(self.delay)));
            match timer.as_mut().poll(cx) {
                Poll::Pending => Poll::Pending,
                Poll::Ready(()) => {
                    self.ready = true;
                    Poll::Ready(())
                }
            }
        }
    }

    impl AsyncWrite for PhaseDelayedWriter {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<std::io::Result<usize>> {
            if matches!(self.phase, DelayedPhase::Write) && self.poll_delay(cx).is_pending() {
                return Poll::Pending;
            }
            Pin::new(&mut self.inner).poll_write(cx, bytes)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            if matches!(self.phase, DelayedPhase::Flush) && self.poll_delay(cx).is_pending() {
                return Poll::Pending;
            }
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            if matches!(self.phase, DelayedPhase::Shutdown) && self.poll_delay(cx).is_pending() {
                return Poll::Pending;
            }
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    #[tokio::test(start_paused = true)]
    async fn multipart_budget_keeps_slow_writers_in_every_encode_mode() {
        const BLOCK: usize = 64;
        for make_mode in [
            || IntegrityEncodeMode::SingleBlock(BLOCK),
            || IntegrityEncodeMode::Streaming,
            || IntegrityEncodeMode::Batched,
        ] {
            for phase in [DelayedPhase::Write, DelayedPhase::Flush, DelayedPhase::Shutdown] {
                for delay in [Duration::from_secs(2), Duration::from_secs(5)] {
                    let committed: Vec<_> = (0..4).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
                    let mut writers = committed
                        .iter()
                        .enumerate()
                        .map(|(slot, data)| {
                            if slot == 0 {
                                Some(bitrot_writer(
                                    PhaseDelayedWriter {
                                        inner: DeferredCommitWriter::new(data.clone()),
                                        phase,
                                        delay,
                                        timer: None,
                                        ready: false,
                                    },
                                    BLOCK / 2,
                                ))
                            } else {
                                Some(bitrot_writer(DeferredCommitWriter::new(data.clone()), BLOCK / 2))
                            }
                        })
                        .collect::<Vec<_>>();
                    let payload = vec![0x5a; BLOCK];
                    let erasure = Arc::new(Erasure::new(2, 2, BLOCK));
                    let started = tokio::time::Instant::now();
                    erasure
                        .encode_with_shard_integrity(
                            Cursor::new(payload.clone()),
                            &mut writers,
                            ShardWritePolicy::multipart(3),
                            1,
                            make_mode(),
                            false,
                        )
                        .await
                        .expect("multipart must keep finite slow writers within the existing budget");
                    assert!(started.elapsed() >= delay, "must await the slow phase: {phase:?}");
                    assert!(writers.iter().all(Option::is_some), "all four completed shards must survive");
                    for data in &committed {
                        let bytes = data.lock().expect("committed bytes").clone();
                        crate::erasure::coding::bitrot_verify(
                            Cursor::new(bytes.clone()),
                            bytes.len(),
                            BLOCK / 2,
                            HashAlgorithm::HighwayHash256S,
                            BLOCK / 2,
                        )
                        .await
                        .expect("each completed shard must retain valid bitrot framing");
                    }
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn multipart_budget_expires_blackholes_without_restarting_deadlines() {
        for shutdown in [false, true] {
            for blackholes in [1, 2] {
                for absolute in [Duration::ZERO, Duration::from_secs(3)] {
                    let mut writers = (0..4)
                        .map(|slot| {
                            if slot < blackholes {
                                Some(bitrot_writer_plain(
                                    if shutdown {
                                        StallingWriter::stalls_on_shutdown()
                                    } else {
                                        StallingWriter::stalls_on_write(0)
                                    },
                                    64,
                                ))
                            } else {
                                Some(bitrot_writer_plain(DeferredCommitWriter::new(Arc::new(Mutex::new(Vec::new()))), 64))
                            }
                        })
                        .collect::<Vec<_>>();
                    let started = tokio::time::Instant::now();
                    let result = {
                        let mut writer = MultiWriter::with_policy(
                            &mut writers,
                            ShardWritePolicy::multipart(3),
                            WriteProgressPolicy::new(Duration::from_secs(7), absolute),
                        );
                        if shutdown {
                            writer.write(four_shards()).await.expect("buffered writes should complete");
                            tokio::time::sleep(Duration::from_secs(1)).await;
                            writer.shutdown().await
                        } else {
                            writer.write(four_shards()).await
                        }
                    };
                    assert_eq!(result.is_ok(), blackholes == 1, "only a confirmed quorum may succeed");
                    let expected = if absolute.is_zero() {
                        Duration::from_secs(7 + u64::from(shutdown))
                    } else {
                        absolute
                    };
                    assert_eq!(started.elapsed(), expected, "budget must not restart at quorum or shutdown");
                    assert!(writers[..blackholes].iter().all(Option::is_none));
                    assert!(writers[blackholes..].iter().all(Option::is_some));
                }
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn multipart_budget_cancellation_drops_pending_writers() {
        struct DropSignal(Option<oneshot::Sender<()>>);
        impl Drop for DropSignal {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }
        impl AsyncWrite for DropSignal {
            fn poll_write(self: Pin<&mut Self>, _: &mut Context<'_>, bytes: &[u8]) -> Poll<std::io::Result<usize>> {
                Poll::Ready(Ok(bytes.len()))
            }
            fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Pending
            }
        }
        let (tx, rx) = oneshot::channel();
        let (entered_tx, entered) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut writers = vec![Some(bitrot_writer_plain(DropSignal(Some(tx)), 64))];
            writers.extend(
                (0..3).map(|_| Some(bitrot_writer_plain(DeferredCommitWriter::new(Arc::new(Mutex::new(Vec::new()))), 64))),
            );
            let mut writer = MultiWriter::new(&mut writers, ShardWritePolicy::multipart(3));
            writer.write(four_shards()).await.expect("buffered writes should succeed");
            let _ = entered_tx.send(());
            writer.shutdown().await
        });
        entered.await.expect("write must reach shutdown");
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        task.abort();
        assert!(
            task.await
                .expect_err("caller cancellation should cancel the task")
                .is_cancelled()
        );
        rx.await.expect("pending writer must be dropped with its owning task");
    }

    /// A writer that always makes forward progress but each `poll_write` first
    /// waits `delay` (on the runtime timer). Under a paused virtual clock this
    /// deterministically models a slow-but-honest peer: it must never be killed
    /// by the per-shard stall deadline as long as `delay < stall_timeout`, yet an
    /// absolute cap can still bound its aggregate engagement.
    struct SlowWriter {
        delay: std::time::Duration,
        timer: Option<Pin<Box<tokio::time::Sleep>>>,
    }

    impl SlowWriter {
        fn new(delay: std::time::Duration) -> Self {
            Self { delay, timer: None }
        }
    }

    impl AsyncWrite for SlowWriter {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
            let delay = self.delay;
            let timer = self.timer.get_or_insert_with(|| Box::pin(tokio::time::sleep(delay)));
            match timer.as_mut().poll(cx) {
                Poll::Ready(()) => {
                    self.timer = None;
                    Poll::Ready(Ok(buf.len()))
                }
                Poll::Pending => Poll::Pending,
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    fn bitrot_writer<W>(writer: W, shard_size: usize) -> BitrotWriterWrapper
    where
        W: AsyncWrite + Send + Sync + Unpin + 'static,
    {
        BitrotWriterWrapper::new(CustomWriter::new_tokio_writer(writer), shard_size, HashAlgorithm::HighwayHash256S)
    }

    /// Like `bitrot_writer` but with no interleaved hash, so one shard write
    /// issues a single `poll_write` to the underlying fake. Used by the paused
    /// virtual-clock stall tests so each block maps to exactly one modeled delay.
    fn bitrot_writer_plain<W>(writer: W, shard_size: usize) -> BitrotWriterWrapper
    where
        W: AsyncWrite + Send + Sync + Unpin + 'static,
    {
        BitrotWriterWrapper::new(CustomWriter::new_tokio_writer(writer), shard_size, HashAlgorithm::None)
    }

    #[derive(Clone, Copy)]
    enum EncodePipeline {
        Vec,
        BytesMut,
        Batched,
    }

    async fn aborting_encode_drops_blocked_producer(pipeline: EncodePipeline) {
        const BLOCK_SIZE: usize = 16;

        let gauge_baseline = rustfs_io_metrics::current_ec_encode_inflight_bytes();
        let committed = Arc::new(Mutex::new(Vec::new()));
        let mut writers = vec![Some(bitrot_writer(DeferredCommitWriter::new(committed.clone()), BLOCK_SIZE))];
        let (reader, entered, dropped) = PendingReader::new();
        let erasure = Arc::new(Erasure::new(1, 0, BLOCK_SIZE));

        let encode = match pipeline {
            EncodePipeline::Vec => tokio::spawn(async move {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), false, None)
                    .await
            }),
            EncodePipeline::BytesMut => tokio::spawn(async move {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), true, None)
                    .await
            }),
            EncodePipeline::Batched => tokio::spawn(async move { erasure.encode_batched(reader, &mut writers, 1).await }),
        };

        tokio::time::timeout(Duration::from_secs(1), entered)
            .await
            .expect("producer should enter the blocked reader before cancellation")
            .expect("blocked reader should signal entry");
        encode.abort();
        assert!(matches!(encode.await, Err(err) if err.is_cancelled()), "encode task should be cancelled");
        tokio::time::timeout(Duration::from_secs(1), dropped)
            .await
            .expect("cancelling encode should drop the producer reader")
            .expect("blocked reader should signal producer drop");
        assert!(
            committed.lock().expect("committed buffer should be lockable").is_empty(),
            "cancelling before the first encoded block must not make data visible"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            gauge_baseline,
            "cancelling the encode pipeline must preserve the inflight queue gauge"
        );
    }

    async fn writer_error_aborts_blocked_producer(pipeline: EncodePipeline) {
        let gauge_baseline = rustfs_io_metrics::current_ec_encode_inflight_bytes();
        let producer_baseline = rustfs_io_metrics::current_ec_encode_producer_bytes();
        let writer_baseline = rustfs_io_metrics::current_ec_encode_writer_bytes();
        let producer_peak_before = rustfs_io_metrics::current_ec_encode_producer_bytes_peak();
        let writer_peak_before = rustfs_io_metrics::current_ec_encode_writer_bytes_peak();
        let block_size = match pipeline {
            EncodePipeline::Batched => usize::try_from(producer_peak_before.max(writer_peak_before).saturating_add(1))
                .expect("stage peak fits the test address space"),
            EncodePipeline::Vec | EncodePipeline::BytesMut => 16,
        };
        rustfs_io_metrics::set_put_stage_metrics_enabled(true);
        let erasure = Arc::new(Erasure::new(1, 0, block_size));
        let configured_batch_blocks = encode_batch_block_count();
        let batch_blocks = configured_batch_blocks.min(encode_queue_budget().capacity(
            erasure.block_size,
            erasure.shard_size().saturating_mul(erasure.total_shard_count()),
            configured_batch_blocks,
            None,
        ));
        let blocks_before_pending = match pipeline {
            EncodePipeline::Batched => batch_blocks,
            EncodePipeline::Vec | EncodePipeline::BytesMut => 1,
        };
        let (reader, reader_blocked, reader_dropped, _final_block) =
            BlocksThenPendingReader::new(blocks_before_pending, block_size);
        let writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut writers = vec![Some(bitrot_writer(
            FailAfterReaderBlocksWriter {
                reader_blocked,
                writes: writes.clone(),
            },
            block_size,
        ))];

        let result = match pipeline {
            EncodePipeline::Vec => {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), false, None)
                    .await
            }
            EncodePipeline::BytesMut => {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), true, None)
                    .await
            }
            EncodePipeline::Batched => erasure.encode_batched(reader, &mut writers, 1).await,
        };

        let err = match result {
            Ok(_) => panic!("writer quorum failure should fail the encode pipeline"),
            Err(err) => err,
        };
        let err = StorageError::from(err);
        assert!(matches!(
            &err,
            StorageError::Io(source)
                if source.kind() == std::io::ErrorKind::Other
                    && source.to_string() == "injected write failure after producer blocks"
        ));
        assert!(!err.is_quorum_error());
        tokio::time::timeout(Duration::from_secs(1), reader_dropped)
            .await
            .expect("writer failure should abort the blocked producer")
            .expect("blocked producer should signal reader drop");
        assert_eq!(
            writes.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "writer failure must stop the pipeline before any additional shard write"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            gauge_baseline,
            "writer failure must settle all queued and pending encoded bytes"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_producer_bytes(),
            producer_baseline,
            "writer failure must settle producer stage bytes for every ingest pipeline"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_writer_bytes(),
            writer_baseline,
            "writer failure must settle writer stage bytes for every ingest pipeline"
        );
        if matches!(pipeline, EncodePipeline::Batched) {
            let expected_batch_bytes = u64::try_from(block_size)
                .expect("block size fits the stage gauge")
                .checked_mul(u64::try_from(batch_blocks).expect("batch block count fits the stage gauge"))
                .expect("test batch payload fits the stage gauge");
            assert!(
                rustfs_io_metrics::current_ec_encode_producer_bytes_peak() >= producer_peak_before.max(expected_batch_bytes),
                "batched producer must expose its full pending batch before writer failure"
            );
            assert!(
                rustfs_io_metrics::current_ec_encode_writer_bytes_peak() >= writer_peak_before.max(expected_batch_bytes),
                "batched writer must expose its full batch before writer failure"
            );
        }
        rustfs_io_metrics::set_put_stage_metrics_enabled(false);
    }

    async fn ready_reader_error_wins_over_writer_error(pipeline: EncodePipeline) {
        const BLOCK_SIZE: usize = 16;

        let erasure = Arc::new(Erasure::new(1, 0, BLOCK_SIZE));
        let configured_batch_blocks = encode_batch_block_count();
        let batch_blocks = configured_batch_blocks.min(encode_queue_budget().capacity(
            erasure.block_size,
            erasure.shard_size().saturating_mul(erasure.total_shard_count()),
            configured_batch_blocks,
            None,
        ));
        let blocks_before_error = match pipeline {
            EncodePipeline::Batched => batch_blocks,
            EncodePipeline::Vec | EncodePipeline::BytesMut => 1,
        };
        let (reader, reader_failed) = BlocksThenErrorReader::new(blocks_before_error, BLOCK_SIZE);
        let mut writers = vec![Some(bitrot_writer(FailAfterReaderErrorWriter { reader_failed }, BLOCK_SIZE))];

        let result = match pipeline {
            EncodePipeline::Vec => {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), false, None)
                    .await
            }
            EncodePipeline::BytesMut => {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), true, None)
                    .await
            }
            EncodePipeline::Batched => erasure.encode_batched(reader, &mut writers, 1).await,
        };

        let err = result.expect_err("reader and writer failures must fail the encode pipeline");
        assert!(
            err.get_ref().is_some_and(|source| source.is::<ReadyReaderFailure>()),
            "ready reader failures must keep precedence over writer failures: {err:?}"
        );
    }

    async fn aborting_full_queue_settles_pending_send() {
        const BLOCK_SIZE: usize = 16;

        let gauge_baseline = rustfs_io_metrics::current_ec_encode_inflight_bytes();
        let producer_baseline = rustfs_io_metrics::current_ec_encode_producer_bytes();
        let writer_baseline = rustfs_io_metrics::current_ec_encode_writer_bytes();
        rustfs_io_metrics::set_put_stage_metrics_enabled(true);
        let erasure = Arc::new(Erasure::new(1, 0, BLOCK_SIZE));
        let inflight_blocks = encode_queue_budget().capacity(
            erasure.block_size,
            erasure.shard_size().saturating_mul(erasure.total_shard_count()),
            1,
            None,
        );
        let (reader, _reader_blocked, reader_dropped, final_block) =
            BlocksThenPendingReader::new(inflight_blocks + 2, BLOCK_SIZE);
        let (writer_entered_tx, writer_entered) = oneshot::channel();
        let writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut writers = vec![Some(bitrot_writer(
            StallOnWriteWithSignal {
                entered: Some(writer_entered_tx),
                writes: writes.clone(),
            },
            BLOCK_SIZE,
        ))];
        let erasure_for_task = erasure.clone();
        let encode = tokio::spawn(async move {
            erasure_for_task
                .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), false, None)
                .await
        });

        tokio::time::timeout(Duration::from_secs(1), writer_entered)
            .await
            .expect("consumer should start the first writer call")
            .expect("stalling writer should signal entry");
        tokio::time::timeout(Duration::from_secs(1), final_block)
            .await
            .expect("producer should supply the block whose send fills the queue")
            .expect("reader should signal final block");

        let expected_queued_bytes =
            u64::try_from((inflight_blocks + 1) * BLOCK_SIZE).expect("queued byte count should fit the gauge");
        tokio::time::timeout(Duration::from_secs(1), async {
            while rustfs_io_metrics::current_ec_encode_inflight_bytes() < gauge_baseline + expected_queued_bytes {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("producer should account for the pending send after the queue fills");
        tokio::time::timeout(Duration::from_secs(1), async {
            while rustfs_io_metrics::current_ec_encode_producer_bytes() == producer_baseline
                || rustfs_io_metrics::current_ec_encode_writer_bytes() == writer_baseline
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("full queue must retain producer and writer stage ownership before cancellation");

        encode.abort();
        assert!(matches!(encode.await, Err(err) if err.is_cancelled()), "encode task should be cancelled");
        tokio::time::timeout(Duration::from_secs(1), reader_dropped)
            .await
            .expect("cancelling a full queue should abort its producer")
            .expect("full-queue producer should signal reader drop");
        assert_eq!(
            writes.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "cancellation must not resume the stalled writer"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            gauge_baseline,
            "cancelling a full queue must settle queued and pending bytes"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_producer_bytes(),
            producer_baseline,
            "cancelling a full queue must settle the pending producer stage"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_writer_bytes(),
            writer_baseline,
            "cancelling a full queue must settle the stalled writer stage"
        );
        rustfs_io_metrics::set_put_stage_metrics_enabled(false);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelling_vec_encode_drops_blocked_producer() {
        aborting_encode_drops_blocked_producer(EncodePipeline::Vec).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelling_bytesmut_encode_drops_blocked_producer() {
        aborting_encode_drops_blocked_producer(EncodePipeline::BytesMut).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelling_batched_encode_drops_blocked_producer() {
        aborting_encode_drops_blocked_producer(EncodePipeline::Batched).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn vec_writer_error_aborts_blocked_producer() {
        writer_error_aborts_blocked_producer(EncodePipeline::Vec).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bytesmut_writer_error_aborts_blocked_producer() {
        writer_error_aborts_blocked_producer(EncodePipeline::BytesMut).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn batched_writer_error_aborts_blocked_producer() {
        writer_error_aborts_blocked_producer(EncodePipeline::Batched).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn vec_ready_reader_error_wins_over_writer_error() {
        ready_reader_error_wins_over_writer_error(EncodePipeline::Vec).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bytesmut_ready_reader_error_wins_over_writer_error() {
        ready_reader_error_wins_over_writer_error(EncodePipeline::BytesMut).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn batched_ready_reader_error_wins_over_writer_error() {
        ready_reader_error_wins_over_writer_error(EncodePipeline::Batched).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn cancelling_full_queue_settles_pending_send() {
        aborting_full_queue_settles_pending_send().await;
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_reader_error_keeps_source_and_drops_every_encode_path() {
        #[derive(Debug, thiserror::Error)]
        #[error("injected request body inactivity")]
        struct BodyInactivity;

        #[derive(Debug)]
        struct StalledReader {
            data: Cursor<Vec<u8>>,
            timer: Option<Pin<Box<tokio::time::Sleep>>>,
            dropped: Arc<std::sync::atomic::AtomicBool>,
        }

        impl AsyncRead for StalledReader {
            fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
                if self.data.position() < self.data.get_ref().len() as u64 {
                    return Pin::new(&mut self.data).poll_read(cx, buf);
                }
                let timer = self
                    .timer
                    .get_or_insert_with(|| Box::pin(tokio::time::sleep(Duration::from_secs(300))));
                std::task::ready!(timer.as_mut().poll(cx));
                Poll::Ready(Err(std::io::Error::other(BodyInactivity)))
            }
        }

        impl Drop for StalledReader {
            fn drop(&mut self) {
                self.dropped.store(true, std::sync::atomic::Ordering::Release);
            }
        }

        // Explicit entry points select the paths; environment caches and input
        // size heuristics cannot silently turn this into repeated Vec coverage.
        for path in ["direct", "vec", "bytesmut", "batched"] {
            let dropped = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let reader = StalledReader {
                data: Cursor::new(vec![7; 64]),
                timer: None,
                dropped: Arc::clone(&dropped),
            };
            let committed = Arc::new(Mutex::new(Vec::new()));
            let mut writers = (0..4)
                .map(|_| Some(bitrot_writer(DeferredCommitWriter::new(Arc::clone(&committed)), 32)))
                .collect::<Vec<_>>();
            let erasure = Arc::new(Erasure::new(2, 2, 64));
            let result = match path {
                "direct" => erasure.encode_single_block_non_inline(reader, &mut writers, 2).await,
                "vec" => {
                    erasure
                        .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(2), false, None)
                        .await
                }
                "bytesmut" => {
                    erasure
                        .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(2), true, None)
                        .await
                }
                "batched" => erasure.encode_batched(reader, &mut writers, 2).await,
                _ => unreachable!(),
            };
            let error = result.expect_err("stalled input must fail before shard commit");
            assert!(error.get_ref().is_some_and(|source| source.is::<BodyInactivity>()), "{path}: {error:?}");
            assert!(
                dropped.load(std::sync::atomic::Ordering::Acquire),
                "{path} must release its reader/producer before returning"
            );
            assert!(
                committed.lock().expect("committed bytes").is_empty(),
                "{path} must not commit partial shards"
            );
        }
    }

    #[tokio::test]
    async fn helper_writers_cover_flush_and_shutdown_paths() {
        let mut failing_write = FailingWriteWriter;
        failing_write.flush().await.expect("failing-write flush should succeed");
        failing_write.shutdown().await.expect("failing-write shutdown should succeed");

        let mut short_write = ShortWriteWriter;
        let written = short_write
            .write(b"short")
            .await
            .expect("short-write helper should report a partial write");
        assert_eq!(written, 4);
        short_write.flush().await.expect("short-write flush should succeed");
        short_write.shutdown().await.expect("short-write shutdown should succeed");

        let mut shutdown_fail = ShutdownFailWriter::default();
        shutdown_fail.flush().await.expect("shutdown-fail flush should succeed");
        let err = shutdown_fail
            .shutdown()
            .await
            .expect_err("shutdown-fail writer should reject shutdown");
        assert_eq!(err.to_string(), "injected shutdown failure");
    }

    #[tokio::test]
    async fn multi_writer_short_write_fails_before_shutdown() {
        let mut writers = vec![Some(bitrot_writer(ShortWriteWriter, 32))];
        let err = {
            let mut writer = MultiWriter::new(&mut writers, ShardWritePolicy::object(1));
            writer
                .write(vec![Bytes::from_static(b"short-write payload")])
                .await
                .expect_err("short writes must fail the shard writer")
        };

        let err = StorageError::from(err);
        assert!(matches!(&err, StorageError::Io(source) if source.kind() == std::io::ErrorKind::WriteZero));
        assert!(!err.is_quorum_error());
        assert!(writers[0].is_none(), "short-write shard must be removed before commit");
    }

    #[tokio::test]
    async fn multi_writer_reports_fallback_summary_when_only_offline_writers_remain() {
        let mut writers = vec![None, None];
        let (err, summary) = {
            let mut writer = MultiWriter::new(&mut writers, ShardWritePolicy::object(1));
            let err = writer
                .write(vec![Bytes::from_static(b"offline-a"), Bytes::from_static(b"offline-b")])
                .await
                .expect_err("offline writers cannot satisfy write quorum");
            let summary = build_write_quorum_failure_summary(&writer.errs, OBJECT_OP_IGNORED_ERRS, writer.write_quorum);
            (err, format_write_quorum_failure(&summary))
        };

        assert_eq!(
            err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let err = StorageError::from(err);
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        assert!(err.is_quorum_error());
        assert!(summary.contains("offline-disks=2/2"));
        assert!(summary.contains("required=1"));

        let (shutdown_err, summary) = {
            let mut writer = MultiWriter::new(&mut writers, ShardWritePolicy::object(1));
            let err = writer
                .shutdown()
                .await
                .expect_err("offline writers cannot satisfy shutdown quorum");
            let summary = build_write_quorum_failure_summary(&writer.errs, OBJECT_OP_IGNORED_ERRS, writer.write_quorum);
            (err, format_write_quorum_failure(&summary))
        };

        assert_eq!(
            shutdown_err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let shutdown_err = StorageError::from(shutdown_err);
        assert_eq!(shutdown_err, StorageError::ErasureWriteQuorum);
        assert!(shutdown_err.is_quorum_error());
        assert!(summary.contains("offline-disks=2/2"));
        assert!(summary.contains("required=1"));
    }

    #[tokio::test]
    async fn multi_writer_reports_quorum_failure_when_quorum_exceeds_writer_count() {
        let committed = Arc::new(Mutex::new(Vec::new()));
        let mut writers = vec![Some(bitrot_writer(DeferredCommitWriter::new(committed), 32))];
        let mut writer = MultiWriter::new(&mut writers, ShardWritePolicy::object(2));

        let err = writer
            .write(vec![Bytes::from_static(b"quorum impossible")])
            .await
            .expect_err("write quorum above writer count must fail");
        assert_eq!(
            err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let err = StorageError::from(err);
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        assert!(err.is_quorum_error());
        let summary = build_write_quorum_failure_summary(&writer.errs, OBJECT_OP_IGNORED_ERRS, writer.write_quorum);
        let summary = format_write_quorum_failure(&summary);
        assert!(summary.contains("required=2"));
        assert!(summary.contains("erasure write quorum"));

        let shutdown_err = writer
            .shutdown()
            .await
            .expect_err("shutdown quorum above writer count must fail");
        assert_eq!(
            shutdown_err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let shutdown_err = StorageError::from(shutdown_err);
        assert_eq!(shutdown_err, StorageError::ErasureWriteQuorum);
        assert!(shutdown_err.is_quorum_error());
        let summary = build_write_quorum_failure_summary(&writer.errs, OBJECT_OP_IGNORED_ERRS, writer.write_quorum);
        let summary = format_write_quorum_failure(&summary);
        assert!(summary.contains("required=2"));
        assert!(summary.contains("erasure write quorum"));
    }

    // The production wiring (`MultiWriter::new`) must arm a real deadline by
    // default, and honor `0` as "disabled". This guards against the fix silently
    // regressing to wait-forever behavior on the default PUT path.
    #[test]
    fn default_write_progress_policy_is_armed_and_configurable() {
        temp_env::with_var_unset(rustfs_config::ENV_OBJECT_DISK_WRITE_STALL_TIMEOUT, || {
            temp_env::with_var_unset(rustfs_config::ENV_OBJECT_DISK_WRITE_ABSOLUTE_CAP, || {
                let policy = WriteProgressPolicy::default();
                assert_eq!(
                    policy.stall_timeout,
                    Some(Duration::from_secs(rustfs_config::DEFAULT_OBJECT_DISK_WRITE_STALL_TIMEOUT)),
                    "the default PUT path must be protected by a stall deadline"
                );
                assert_eq!(policy.absolute_cap, None, "the absolute cap is disabled by default");
            });
        });

        temp_env::with_var(rustfs_config::ENV_OBJECT_DISK_WRITE_STALL_TIMEOUT, Some("0"), || {
            let policy = WriteProgressPolicy::default();
            assert_eq!(policy.stall_timeout, None, "0 disables the stall deadline (wait indefinitely)");
        });
    }

    fn four_shards() -> Vec<Bytes> {
        vec![
            Bytes::from_static(b"shard-0"),
            Bytes::from_static(b"shard-1"),
            Bytes::from_static(b"shard-2"),
            Bytes::from_static(b"shard-3"),
        ]
    }

    /// Four full-`shard_size` shards. A shard shorter than `shard_size` marks the
    /// bitrot writer `finished`, so multi-block tests must send full shards to
    /// keep writing across iterations.
    fn four_full_shards(shard_size: usize) -> Vec<Bytes> {
        (0..4).map(|i| Bytes::from(vec![0x40 + i as u8; shard_size])).collect()
    }

    // rustfs/backlog#1319: a single black-hole writer that never accepts a byte
    // must be failed within the stall budget so the remaining 3/4 writers still
    // meet a write quorum of 3 — the write must not wait forever.
    #[tokio::test(start_paused = true)]
    async fn multi_writer_write_stall_fails_black_hole_but_meets_quorum() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..3).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(StallingWriter::stalls_on_write(0), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[0].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[2].clone()), 64)),
        ];

        {
            let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
            let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
            mw.write(four_shards())
                .await
                .expect("one stalled writer must still satisfy a 3/4 write quorum without hanging");
        }

        assert!(writers[0].is_none(), "the black-hole writer must be failed and dropped before commit");
        assert!(writers[1].is_some() && writers[2].is_some() && writers[3].is_some());
    }

    /// Quorum is met by the three healthy writers at t=0. The black-hole peer
    /// must be abandoned after the post-quorum grace, not after the full 5s
    /// stall budget. Waiting out the stall makes a 30s default stall consume
    /// the whole client request budget.
    #[tokio::test(start_paused = true)]
    async fn multi_writer_quorum_abandons_black_hole_after_straggler_grace() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..3).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(StallingWriter::stalls_on_write(0), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[0].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[2].clone()), 64)),
        ];

        let started = tokio::time::Instant::now();
        {
            let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
            let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
            mw.write(four_shards())
                .await
                .expect("quorum must succeed without waiting out the black-hole stall");
        }
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_secs(2),
            "post-quorum grace must cut the black-hole wait short of the 5s stall, elapsed {elapsed:?}"
        );
        assert!(
            elapsed >= WRITE_QUORUM_STRAGGLER_GRACE,
            "the healthy quorum must still give the straggler its grace window, elapsed {elapsed:?}"
        );
        assert!(writers[0].is_none(), "the black-hole writer must be dropped once grace expires");
        assert!(writers[1].is_some() && writers[2].is_some() && writers[3].is_some());
    }

    /// A slow-but-honest shard that finishes inside the post-quorum grace keeps
    /// its writer. The grace exists to drop peers that have stopped, not to
    /// discard a disk that is merely behind the fastest quorum.
    #[tokio::test(start_paused = true)]
    async fn multi_writer_quorum_keeps_straggler_that_finishes_within_grace() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..4).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(SlowWriter::new(Duration::from_millis(200)), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[2].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[3].clone()), 64)),
        ];

        {
            let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
            let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
            mw.write(four_shards())
                .await
                .expect("a straggler inside the grace window must still satisfy the write");
        }

        assert!(
            writers.iter().all(Option::is_some),
            "a shard that finishes within the grace window must not be dropped"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn multi_writer_quorum_keeps_cloud_disk_tail_straggler_at_600ms() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..4).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(SlowWriter::new(Duration::from_millis(600)), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[2].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[3].clone()), 64)),
        ];

        {
            let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
            let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
            mw.write(four_shards())
                .await
                .expect("a healthy disk experiencing a 600ms tail spike must finish within grace");
        }

        assert!(
            writers.iter().all(Option::is_some),
            "healthy disk with 600ms tail latency must not be dropped into a degraded write"
        );
    }

    #[test]
    fn default_encode_queue_bytes_for_memory_bounds_small_hosts_and_preserves_large_hosts() {
        const GIB: u64 = 1024 * 1024 * 1024;
        const MIB: usize = 1024 * 1024;
        assert_eq!(default_encode_queue_bytes_for_memory(0), DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES);
        assert_eq!(default_encode_queue_bytes_for_memory(2 * GIB), 4 * MIB);
        assert_eq!(default_encode_queue_bytes_for_memory(4 * GIB), 4 * MIB);
        assert_eq!(default_encode_queue_bytes_for_memory(8 * GIB), 8 * MIB);
        assert_eq!(
            default_encode_queue_bytes_for_memory(16 * GIB),
            DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES
        );
    }

    // Two black-hole writers drop the healthy count to 2/4, below the quorum of
    // 3, so the write must fail cleanly (not hang).
    #[tokio::test(start_paused = true)]
    async fn multi_writer_write_stall_two_black_holes_fail_quorum() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..2).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(StallingWriter::stalls_on_write(0), 64)),
            Some(bitrot_writer_plain(StallingWriter::stalls_on_write(0), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[0].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
        ];

        let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
        let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
        let err = mw
            .write(four_shards())
            .await
            .expect_err("two stalled writers must fail the write quorum instead of hanging");
        assert_eq!(
            err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let err = StorageError::from(err);
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        assert!(err.is_quorum_error());
    }

    // A small object whose bytes were fully buffered leaves `write` succeeding
    // for a black-hole peer; the stall must then be caught during shutdown so it
    // cannot pin the quorum there either.
    #[tokio::test(start_paused = true)]
    async fn multi_writer_shutdown_stall_fails_black_hole_but_meets_quorum() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..3).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(StallingWriter::stalls_on_shutdown(), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[0].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[2].clone()), 64)),
        ];

        {
            let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
            let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
            mw.write(four_shards()).await.expect("all writers accept the buffered shard");
            mw.shutdown()
                .await
                .expect("a single shutdown stall must still satisfy a 3/4 quorum without hanging");
        }

        assert!(writers[0].is_none(), "the writer that stalled shutdown must be failed and dropped");
    }

    #[tokio::test(start_paused = true)]
    async fn multi_writer_shutdown_stall_two_black_holes_fail_quorum() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..2).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(StallingWriter::stalls_on_shutdown(), 64)),
            Some(bitrot_writer_plain(StallingWriter::stalls_on_shutdown(), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[0].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
        ];

        let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
        let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
        mw.write(four_shards()).await.expect("all writers accept the buffered shard");
        let err = mw
            .shutdown()
            .await
            .expect_err("two shutdown stalls must fail the shutdown quorum instead of hanging");
        assert_eq!(
            err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let err = StorageError::from(err);
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        assert!(err.is_quorum_error());
    }

    // A slow-but-honest writer that keeps completing shards (delay < stall
    // budget) must never be killed, even across many blocks, when no absolute cap
    // is configured.
    #[tokio::test(start_paused = true)]
    async fn multi_writer_slow_but_progressing_writer_is_not_killed() {
        let mut writers = vec![
            Some(bitrot_writer_plain(SlowWriter::new(Duration::from_secs(1)), 64)),
            Some(bitrot_writer_plain(SlowWriter::new(Duration::from_secs(1)), 64)),
            Some(bitrot_writer_plain(SlowWriter::new(Duration::from_secs(1)), 64)),
            Some(bitrot_writer_plain(SlowWriter::new(Duration::from_secs(1)), 64)),
        ];

        {
            let policy = WriteProgressPolicy::new(Duration::from_secs(5), Duration::ZERO);
            let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
            for _ in 0..8 {
                mw.write(four_full_shards(64))
                    .await
                    .expect("a writer that keeps making progress within the stall budget must not be failed");
            }
        }

        assert!(writers.iter().all(Option::is_some), "no slow-but-honest writer should be dropped");
    }

    // Slow-drip defense: the per-shard stall timer resets on every block, so a
    // peer that dribbles just enough progress each block is not caught by the
    // stall timeout alone. The optional absolute cap bounds its aggregate
    // engagement and fails it within a finite budget, while the healthy writers
    // still meet quorum.
    #[tokio::test(start_paused = true)]
    async fn multi_writer_absolute_cap_bounds_slow_drip_writer() {
        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..3).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers = vec![
            Some(bitrot_writer_plain(SlowWriter::new(Duration::from_secs(8)), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[0].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[1].clone()), 64)),
            Some(bitrot_writer_plain(DeferredCommitWriter::new(committed[2].clone()), 64)),
        ];

        {
            // stall (10s) never fires for an 8s-per-block writer, but the 15s
            // absolute cap does once its aggregate engagement crosses the cap.
            let policy = WriteProgressPolicy::new(Duration::from_secs(10), Duration::from_secs(15));
            let mut mw = MultiWriter::with_policy(&mut writers, ShardWritePolicy::object(3), policy);
            for _ in 0..4 {
                mw.write(four_full_shards(64))
                    .await
                    .expect("healthy writers keep the 3/4 quorum while the drip writer is bounded");
            }
        }

        assert!(
            writers[0].is_none(),
            "the slow-drip writer must be failed within the absolute cap, not held forever"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn queued_inflight_bytes_are_settled_on_all_queue_exit_paths() {
        let baseline = rustfs_io_metrics::current_ec_encode_inflight_bytes();
        let (tx, rx) = mpsc::channel(1);
        let queued = vec![Bytes::from_static(b"queued")];
        let queued_bytes = queued_block_bytes(&queued);

        send_queued(&tx, queued, queued_bytes)
            .await
            .expect("first queue entry should fit");

        let blocked = vec![Bytes::from_static(b"blocked")];
        let blocked_bytes = queued_block_bytes(&blocked);
        {
            let pending_send = send_queued(&tx, blocked, blocked_bytes);
            tokio::pin!(pending_send);
            assert!(
                futures::poll!(pending_send.as_mut()).is_pending(),
                "full queue must suspend producer send"
            );
        }
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            baseline + u64::try_from(queued_bytes).expect("queue bytes fit the gauge"),
            "dropping a pending producer send must compensate its bytes"
        );

        drop(rx);
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            baseline,
            "dropping the receiver must settle every buffered entry"
        );

        let rejected = vec![Bytes::from_static(b"rejected")];
        let rejected_bytes = queued_block_bytes(&rejected);
        assert!(
            send_queued(&tx, rejected, rejected_bytes).await.is_err(),
            "closed receiver must reject a new send"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            baseline,
            "failed sends must compensate their bytes"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn queued_batch_entry_settles_bytes_before_handoff() {
        let baseline = rustfs_io_metrics::current_ec_encode_inflight_bytes();
        let (tx, rx) = mpsc::channel(2);
        let mut rx = rx;
        let erasure = Erasure::new(1, 0, 16);
        let batch = vec![
            erasure.encode_data_block(b"queued").expect("first block should encode"),
            erasure.encode_data_block(b"batch").expect("second block should encode"),
        ];
        let batch_bytes = queued_batch_bytes(&batch);

        send_queued(&tx, batch, batch_bytes).await.expect("batch should be queued");
        let batch = rx.recv().await.expect("queued batch should be received").into_inner();
        assert_eq!(batch_bytes, queued_batch_bytes(&batch));

        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            baseline,
            "receiving a batch must settle all contained block bytes before shard writes"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn queued_entry_settles_when_a_closed_receiver_accepts_an_outstanding_permit() {
        let baseline = rustfs_io_metrics::current_ec_encode_inflight_bytes();
        let (tx, mut rx) = mpsc::channel(1);
        let permit = tx
            .clone()
            .reserve_owned()
            .await
            .expect("open receiver should reserve queue capacity");
        rx.close();
        assert!(
            matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)),
            "an outstanding permit must leave the closed queue observably empty"
        );

        let block = vec![Bytes::from_static(b"late-permit")];
        let block_bytes = queued_block_bytes(&block);
        permit.send(InflightEntry::new(block, block_bytes));
        drop(rx);

        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            baseline,
            "a queue entry sent through an outstanding permit must settle when Tokio drops it"
        );
    }

    #[tokio::test]
    async fn encode_shutdowns_writers_after_small_shards() {
        let committed = Arc::new(Mutex::new(Vec::new()));
        let writer = DeferredCommitWriter::new(committed.clone());
        let mut writers = vec![Some(bitrot_writer(writer, 16))];

        let erasure = Arc::new(Erasure::new(1, 0, 16));
        let reader = tokio::io::BufReader::new(Cursor::new(b"small payload".to_vec()));
        let (_reader, written) = erasure.encode(reader, &mut writers, 1).await.unwrap();

        assert_eq!(written, b"small payload".len());
        assert!(!committed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn encode_bytesmut_ingest_streaming_path_writes_and_shutdowns_writers() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 32;

        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers: Vec<Option<BitrotWriterWrapper>> = committed
            .iter()
            .map(|c| Some(bitrot_writer(DeferredCommitWriter::new(c.clone()), BLOCK_SIZE / DATA_SHARDS)))
            .collect();

        let payload = vec![0x5a; BLOCK_SIZE * 2 + 7];
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(payload.clone()));
        let (_reader, written) = erasure
            .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(DATA_SHARDS), true, None)
            .await
            .expect("BytesMut ingest path should encode the streaming payload");

        assert_eq!(written, payload.len());
        for (index, committed) in committed.iter().enumerate() {
            assert!(
                !committed.lock().expect("committed buffer should be lockable").is_empty(),
                "shard {index} should receive bytesmut-ingest data"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn bytesmut_streaming_encode_observes_all_payload_stage_peaks() {
        let queue_baseline = rustfs_io_metrics::current_ec_encode_inflight_bytes();
        let producer_peak_before = rustfs_io_metrics::current_ec_encode_producer_bytes_peak();
        let queue_peak_before = rustfs_io_metrics::current_ec_encode_queue_bytes_peak();
        let writer_peak_before = rustfs_io_metrics::current_ec_encode_writer_bytes_peak();
        let prior_peak = producer_peak_before.max(queue_peak_before).max(writer_peak_before);
        let block_size = usize::try_from(prior_peak.saturating_add(1)).expect("stage peak fits the test address space");
        let erasure = Arc::new(Erasure::new(1, 0, block_size));
        let encoded_block_bytes = erasure.shard_size() * erasure.total_shard_count();
        let committed = Arc::new(Mutex::new(Vec::new()));
        let mut writers = vec![Some(bitrot_writer(DeferredCommitWriter::new(committed.clone()), block_size))];
        let reader = tokio::io::BufReader::new(Cursor::new(vec![0x5a; block_size * 2]));

        rustfs_io_metrics::set_put_stage_metrics_enabled(true);
        let result = erasure
            .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(1), true, None)
            .await;
        rustfs_io_metrics::set_put_stage_metrics_enabled(false);

        let (_reader, written) = result.expect("bytesmut streaming encode should complete");
        assert_eq!(written, block_size * 2);
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_inflight_bytes(),
            queue_baseline,
            "completed streaming encode must not retain queue bytes"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_producer_bytes(),
            0,
            "completed streaming encode must not retain producer bytes"
        );
        assert_eq!(
            rustfs_io_metrics::current_ec_encode_writer_bytes(),
            0,
            "completed streaming encode must not retain writer bytes"
        );
        let expected_peak = u64::try_from(encoded_block_bytes).expect("encoded block bytes fit the gauge");
        assert!(
            rustfs_io_metrics::current_ec_encode_producer_bytes_peak() >= producer_peak_before.max(expected_peak),
            "producer peak must observe encoded bytes before queue hand-off"
        );
        assert!(
            rustfs_io_metrics::current_ec_encode_queue_bytes_peak() >= queue_peak_before.max(expected_peak),
            "queue peak must observe encoded bytes pending shard writers"
        );
        assert!(
            rustfs_io_metrics::current_ec_encode_writer_bytes_peak() >= writer_peak_before.max(expected_peak),
            "writer peak must observe encoded bytes after queue hand-off"
        );
        assert!(
            !committed.lock().expect("committed buffer should be lockable").is_empty(),
            "stage peak observation must not change writer commit behavior"
        );
    }

    #[tokio::test]
    async fn encode_streaming_write_quorum_failure_aborts_and_reports_error() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let committed = Arc::new(Mutex::new(Vec::new()));
        let mut writers = vec![
            Some(bitrot_writer(DeferredCommitWriter::new(committed.clone()), BLOCK_SIZE / DATA_SHARDS)),
            Some(bitrot_writer(FailingWriteWriter, BLOCK_SIZE / DATA_SHARDS)),
            None,
            None,
        ];

        let payload = vec![3u8; BLOCK_SIZE * 8];
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(payload));
        let err = erasure
            .encode(reader, &mut writers, DATA_SHARDS)
            .await
            .expect_err("streaming encode must fail when write quorum is unavailable");

        assert_eq!(
            err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let err = StorageError::from(err);
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        assert!(err.is_quorum_error());
    }

    #[tokio::test]
    async fn encode_inline_small_write_quorum_failure_does_not_commit_partial_data() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let committed = Arc::new(Mutex::new(Vec::new()));
        let mut writers = vec![
            Some(bitrot_writer(DeferredCommitWriter::new(committed.clone()), BLOCK_SIZE / DATA_SHARDS)),
            Some(bitrot_writer(FailingWriteWriter, BLOCK_SIZE / DATA_SHARDS)),
            None,
            None,
        ];

        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(b"write quorum failure payload".to_vec()));
        let err = erasure
            .encode_inline_small(reader, &mut writers, DATA_SHARDS)
            .await
            .expect_err("write quorum failure must fail the inline encode");

        assert_eq!(
            err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let err = StorageError::from(err);
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        assert!(err.is_quorum_error());
        assert!(
            committed.lock().expect("committed buffer should be lockable").is_empty(),
            "successful writer must not be committed when write quorum fails before shutdown"
        );
    }

    #[tokio::test]
    async fn encode_inline_small_shutdown_quorum_failure_is_reported() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let committed = Arc::new(Mutex::new(Vec::new()));
        let mut writers = vec![
            Some(bitrot_writer(DeferredCommitWriter::new(committed.clone()), BLOCK_SIZE / DATA_SHARDS)),
            Some(bitrot_writer(ShutdownFailWriter::default(), BLOCK_SIZE / DATA_SHARDS)),
            Some(bitrot_writer(ShutdownFailWriter::default(), BLOCK_SIZE / DATA_SHARDS)),
            Some(bitrot_writer(ShutdownFailWriter::default(), BLOCK_SIZE / DATA_SHARDS)),
        ];

        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(b"shutdown quorum failure payload".to_vec()));
        let err = erasure
            .encode_inline_small(reader, &mut writers, DATA_SHARDS)
            .await
            .expect_err("shutdown quorum failure must fail the inline encode");

        let err = StorageError::from(err);
        assert!(matches!(
            &err,
            StorageError::Io(source)
                if source.kind() == std::io::ErrorKind::Other && source.to_string() == "injected shutdown failure"
        ));
        assert!(!err.is_quorum_error());
        assert!(
            !committed.lock().expect("committed buffer should be lockable").is_empty(),
            "the successful writer should have committed before shutdown quorum failure was reported"
        );
    }

    #[tokio::test]
    async fn cancelling_inline_small_drops_stalled_write() {
        const BLOCK_SIZE: usize = 16;

        let (writer_entered_tx, writer_entered) = oneshot::channel();
        let writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut writers = vec![Some(bitrot_writer_plain(
            StallOnWriteWithSignal {
                entered: Some(writer_entered_tx),
                writes: writes.clone(),
            },
            BLOCK_SIZE,
        ))];
        let erasure = Arc::new(Erasure::new(1, 0, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(vec![0xA5; BLOCK_SIZE - 1]));
        let encode = tokio::spawn(async move { erasure.encode_inline_small(reader, &mut writers, 1).await });

        tokio::time::timeout(Duration::from_secs(1), writer_entered)
            .await
            .expect("inline writer should enter before cancellation")
            .expect("stalling writer should signal entry");
        encode.abort();
        assert!(
            matches!(encode.await, Err(err) if err.is_cancelled()),
            "inline encode task should be cancelled"
        );
        assert_eq!(
            writes.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "cancellation must drop the stalled write instead of polling it again"
        );
    }

    #[tokio::test]
    async fn encode_returns_unexpected_eof_for_truncated_limited_reader() {
        let committed = Arc::new(Mutex::new(Vec::new()));
        let writer = DeferredCommitWriter::new(committed);
        let mut writers = vec![Some(BitrotWriterWrapper::new(
            CustomWriter::new_tokio_writer(writer),
            16,
            HashAlgorithm::HighwayHash256S,
        ))];

        let erasure = Arc::new(Erasure::new(1, 0, 16));
        let truncated = HardLimitReader::new(Cursor::new(b"short".to_vec()), 10);

        let err = match erasure.encode(truncated, &mut writers, 1).await {
            Ok(_) => panic!("truncated input must fail"),
            Err(err) => err,
        };

        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    }

    #[tokio::test]
    async fn encode_rejects_zero_block_size() {
        let committed = Arc::new(Mutex::new(Vec::new()));
        let writer = DeferredCommitWriter::new(committed);
        let mut writers = vec![Some(BitrotWriterWrapper::new(
            CustomWriter::new_tokio_writer(writer),
            16,
            HashAlgorithm::HighwayHash256S,
        ))];

        let erasure = Arc::new(erasure_with_zero_block_size());
        let reader = tokio::io::BufReader::new(Cursor::new(b"payload".to_vec()));
        let err = erasure
            .encode(reader, &mut writers, 1)
            .await
            .expect_err("zero block size must be rejected");

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("block_size"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn encode_works_on_current_thread_runtime() {
        let committed = Arc::new(Mutex::new(Vec::new()));
        let writer = DeferredCommitWriter::new(committed);
        let mut writers = vec![Some(bitrot_writer(writer, 16))];

        let erasure = Arc::new(Erasure::new(1, 0, 16));
        let reader = tokio::io::BufReader::new(Cursor::new(b"current-thread payload".to_vec()));
        let (_reader, written) = erasure.encode(reader, &mut writers, 1).await.unwrap();

        assert_eq!(written, b"current-thread payload".len());
    }

    // Covers the RuntimeFlavor::MultiThread arm of encode_block /
    // encode_block_bytes_mut, which runs the EC compute inline instead of via
    // block_in_place (rustfs/backlog#932). The other tests default to the
    // current-thread runtime and only exercise the spawn_blocking arm.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn encode_works_on_multi_thread_runtime() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 32;

        let payload = vec![9u8; BLOCK_SIZE * 3 + 7];

        // Streaming encode() drives encode_block (Vec ingest).
        let streamed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut streamed_writers: Vec<Option<BitrotWriterWrapper>> = streamed
            .iter()
            .map(|c| Some(bitrot_writer(DeferredCommitWriter::new(c.clone()), BLOCK_SIZE / DATA_SHARDS)))
            .collect();
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let (_r, streamed_total) = erasure
            .clone()
            .encode(
                tokio::io::BufReader::new(Cursor::new(payload.clone())),
                &mut streamed_writers,
                DATA_SHARDS,
            )
            .await
            .expect("streaming encode should succeed on the multi-threaded runtime");
        assert_eq!(streamed_total, payload.len());

        // Batched encode() drives encode_block_bytes_mut (BytesMut ingest).
        let batched: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut batched_writers: Vec<Option<BitrotWriterWrapper>> = batched
            .iter()
            .map(|c| Some(bitrot_writer(DeferredCommitWriter::new(c.clone()), BLOCK_SIZE / DATA_SHARDS)))
            .collect();
        let (_r2, batched_total) = erasure
            .encode_batched(tokio::io::BufReader::new(Cursor::new(payload.clone())), &mut batched_writers, DATA_SHARDS)
            .await
            .expect("batched encode should succeed on the multi-threaded runtime");
        assert_eq!(batched_total, payload.len());

        // Both ingest paths must produce identical shard bytes regardless of the
        // runtime flavor / dispatch strategy.
        for (index, (a, b)) in streamed.iter().zip(batched.iter()).enumerate() {
            let a = a.lock().expect("streamed shard lockable").clone();
            let b = b.lock().expect("batched shard lockable").clone();
            assert!(!a.is_empty(), "shard {index} should receive committed data");
            assert_eq!(a, b, "shard {index} must match between streaming and batched encode");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn encode_block_bytes_mut_works_on_current_thread_runtime() {
        let erasure = Arc::new(Erasure::new(2, 2, 64));
        let payload = b"bytesmut current-thread payload";
        let mut encode_buf = checkout_encode_bytes_mut(erasure.encoded_capacity_for_data_len(payload.len()));
        encode_buf.extend_from_slice(payload);
        let shards = erasure
            .clone()
            .encode_block_bytes_mut(encode_buf, payload.len())
            .await
            .expect("bytesmut encode should succeed on current-thread runtime");

        let expected_shard_size = payload.len().div_ceil(erasure.data_shards);
        assert_eq!(shards.shards().len(), erasure.total_shard_count());
        assert!(shards.shards().all(|shard| shard.len() == expected_shard_size));

        let mut restored = Vec::new();
        for shard in shards.shards().take(erasure.data_shards) {
            restored.extend_from_slice(shard);
        }
        restored.truncate(payload.len());
        assert_eq!(restored, payload);
    }

    #[tokio::test]
    async fn encode_batched_writes_full_and_tail_batches() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 32;

        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers: Vec<Option<BitrotWriterWrapper>> = committed
            .iter()
            .map(|c| Some(bitrot_writer(DeferredCommitWriter::new(c.clone()), BLOCK_SIZE / DATA_SHARDS)))
            .collect();

        let payload = vec![7u8; BLOCK_SIZE * 5 + 3];
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(payload.clone()));
        let (_reader, total) = erasure
            .encode_batched(reader, &mut writers, DATA_SHARDS)
            .await
            .expect("batched encode should write full and tail batches");

        assert_eq!(total, payload.len());
        for (index, committed) in committed.iter().enumerate() {
            assert!(
                !committed.lock().expect("committed buffer should be lockable").is_empty(),
                "shard {index} should receive committed batched data"
            );
        }
    }

    #[tokio::test]
    async fn encode_batched_write_quorum_failure_aborts_and_reports_error() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 32;

        let committed = Arc::new(Mutex::new(Vec::new()));
        let mut writers = vec![
            Some(bitrot_writer(DeferredCommitWriter::new(committed.clone()), BLOCK_SIZE / DATA_SHARDS)),
            Some(bitrot_writer(FailingWriteWriter, BLOCK_SIZE / DATA_SHARDS)),
            None,
            None,
        ];

        let payload = vec![9u8; BLOCK_SIZE * 8];
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(payload));
        let err = erasure
            .encode_batched(reader, &mut writers, DATA_SHARDS)
            .await
            .expect_err("batched encode must fail when write quorum is unavailable");

        assert_eq!(
            err.get_ref().and_then(|source| source.downcast_ref::<Error>()),
            Some(&Error::ErasureWriteQuorum),
        );
        let err = StorageError::from(err);
        assert_eq!(err, StorageError::ErasureWriteQuorum);
        assert!(err.is_quorum_error());
    }

    #[tokio::test]
    async fn encode_batched_rejects_zero_block_size() {
        let committed = Arc::new(Mutex::new(Vec::new()));
        let writer = DeferredCommitWriter::new(committed);
        let mut writers = vec![Some(bitrot_writer(writer, 16))];

        let erasure = Arc::new(erasure_with_zero_block_size());
        let reader = tokio::io::BufReader::new(Cursor::new(b"payload".to_vec()));
        let err = erasure
            .encode_batched(reader, &mut writers, 1)
            .await
            .expect_err("zero block size must be rejected");

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("block_size"));
    }

    /// encode_inline_small: empty reader returns (reader, 0) without writing to any shard.
    #[tokio::test]
    async fn encode_inline_small_empty_stream_returns_zero() {
        let committed = Arc::new(Mutex::new(Vec::new()));
        let writer = DeferredCommitWriter::new(committed.clone());
        // 1 data shard, 0 parity shards, block_size = 16
        let mut writers = vec![Some(BitrotWriterWrapper::new(
            CustomWriter::new_tokio_writer(writer),
            16,
            HashAlgorithm::HighwayHash256S,
        ))];

        let erasure = Arc::new(Erasure::new(1, 0, 16));
        let reader = tokio::io::BufReader::new(Cursor::new(Vec::<u8>::new()));
        let (_reader, total) = erasure
            .encode_inline_small_with_size_hint(reader, &mut writers, 1, 0)
            .await
            .unwrap();

        assert_eq!(total, 0);
        // No shutdown was called, so nothing should be committed
        assert!(committed.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn encode_inline_shards_matches_writer_bitrot_layout() {
        const BLOCK_SIZE: usize = 64;
        let checksum_algo = HashAlgorithm::HighwayHash256S;
        for uses_legacy in [false, true] {
            for (data_shards, parity_shards) in [(1, 0), (2, 2), (4, 2), (12, 4)] {
                let erasure = Arc::new(Erasure::new_with_options(data_shards, parity_shards, BLOCK_SIZE, uses_legacy));
                for payload in [
                    Vec::new(),
                    vec![0xA5],
                    (0_u8..63).collect(),
                    (0_u8..64).collect(),
                    vec![0x5A; BLOCK_SIZE - 1],
                    vec![0xC3; BLOCK_SIZE],
                ] {
                    for hint in [0, payload.len(), BLOCK_SIZE * 2] {
                        let reader = tokio::io::BufReader::new(Cursor::new(payload.clone()));
                        let (_reader, total, inline_shards) = erasure
                            .clone()
                            .encode_inline_shards_with_size_hint(reader, hint)
                            .await
                            .expect("inline shards should encode");

                        assert_eq!(total, payload.len());
                        if payload.is_empty() {
                            assert!(inline_shards.is_empty());
                            continue;
                        }

                        let raw_shards = erasure.encode_data(&payload).expect("reference shards should encode");
                        assert_eq!(inline_shards.len(), data_shards + parity_shards);
                        for (inline, raw) in inline_shards.iter().zip(raw_shards) {
                            let mut writer =
                                BitrotWriterWrapper::new(CustomWriter::new_inline_buffer(), raw.len(), checksum_algo.clone());
                            writer.write(&raw).await.expect("reference writer should accept shard");
                            writer.shutdown().await.expect("reference writer should shutdown");
                            assert_eq!(inline.as_ref(), writer.into_inline_data().expect("reference writer should retain bytes"));
                        }
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn inline_framing_keeps_integrity_over_raw_shards() {
        use rustfs_filemeta::shard_integrity::IntegrityLayout;

        for uses_legacy in [false, true] {
            let erasure = Arc::new(Erasure::new_with_options(2, 2, 128 * 1024, uses_legacy));
            let payload: Vec<_> = (0_u8..=250).cycle().take(128 * 1024).collect();
            let raw_shards = erasure.encode_data(&payload).expect("reference data must encode");
            let layout = IntegrityLayout::new(2, 2, erasure.block_size, uses_legacy).expect("valid layout");

            let (_, total, inline, proof) = Arc::clone(&erasure)
                .encode_with_shard_integrity(
                    Cursor::new(payload.clone()),
                    &mut [],
                    ShardWritePolicy::object(3),
                    1,
                    IntegrityEncodeMode::Inline(payload.len()),
                    true,
                )
                .await
                .expect("protected inline data must encode");
            let proof = proof.expect("protected encode must retain its proof");

            assert_eq!(total, payload.len());
            assert_eq!(inline.expect("inline payload").len(), 4);
            proof.part.validate().expect("the prepared part must be valid");
            assert_eq!(proof.part.layout, layout);
            assert_eq!(proof.part.size, u64::try_from(payload.len()).expect("payload length fits u64"));
            assert_eq!(proof.part.stripes, 1);
            let index = proof.inline_bytes().expect("inline proof");
            assert_eq!(index.len(), proof.part.index_size().expect("valid proof length"));
            assert!(index.starts_with(&proof.part.index_header()));
            let offset = proof.part.record_offset(0).expect("first stripe exists");
            let record = &index[offset..offset + proof.part.record_size()];
            for (coding_index, raw_shard) in raw_shards.iter().enumerate() {
                proof
                    .part
                    .verify_shard(0, coding_index, raw_shard, record)
                    .expect("the authenticated proof must cover the raw shard without its bitrot prefix");
            }
        }
    }

    #[tokio::test]
    async fn inline_framing_preserves_eof_digest_validation() {
        use crate::io_support::rio::HashReader;

        let erasure = Arc::new(Erasure::new(2, 2, 64));
        let payload = vec![0xA5; 64];
        for (md5, sha256) in [(Some("0".repeat(32)), None), (None, Some("0".repeat(64)))] {
            let reader = HashReader::from_stream(Cursor::new(payload.clone()), 64, 64, md5, sha256, false)
                .expect("valid digest input shape");
            let err = Arc::clone(&erasure)
                .encode_inline_shards_with_size_hint(reader, payload.len())
                .await
                .err()
                .expect("a failed EOF digest must prevent inline publication");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        }
    }

    #[tokio::test]
    async fn inline_ingest_retries_interrupted_and_preserves_other_errors() {
        use std::task::{Context, Poll};
        use tokio::io::ReadBuf;

        struct ErrorAfterPrefix {
            prefix: Cursor<Vec<u8>>,
            error: Option<std::io::ErrorKind>,
        }

        impl AsyncRead for ErrorAfterPrefix {
            fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
                if self.prefix.position() < u64::try_from(self.prefix.get_ref().len()).expect("small test reader length") {
                    return Pin::new(&mut self.prefix).poll_read(cx, buf);
                }
                if let Some(kind) = self.error.take() {
                    return Poll::Ready(Err(std::io::Error::new(kind, "inline reader failed")));
                }
                Poll::Ready(Ok(()))
            }
        }

        let erasure = Arc::new(Erasure::new(2, 2, 64));
        for payload in [Vec::new(), (0_u8..7).collect()] {
            for kind in [
                std::io::ErrorKind::Interrupted,
                std::io::ErrorKind::InvalidData,
                std::io::ErrorKind::BrokenPipe,
            ] {
                let reader = ErrorAfterPrefix {
                    prefix: Cursor::new(payload.clone()),
                    error: Some(kind),
                };
                let result = Arc::clone(&erasure).encode_inline_shards_with_size_hint(reader, 0).await;
                if kind == std::io::ErrorKind::Interrupted {
                    let (_, total, shards) = result.expect("Interrupted must be retried through the final EOF");
                    assert_eq!(total, payload.len());
                    assert_eq!(shards.len(), if payload.is_empty() { 0 } else { 4 });
                } else {
                    let err = result.err().expect("the original read error must prevent inline publication");
                    assert_eq!(err.kind(), kind, "partial reads must preserve the error kind");
                    assert_eq!(err.to_string(), "inline reader failed");
                }
            }
        }
    }

    /// encode_inline_small: small payload is encoded into the correct number of shards
    /// and each writer receives data after shutdown.
    #[tokio::test]
    async fn encode_inline_small_payload_writes_all_shards() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 64;

        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();

        let mut writers: Vec<Option<BitrotWriterWrapper>> = committed
            .iter()
            .map(|c| {
                Some(BitrotWriterWrapper::new(
                    CustomWriter::new_tokio_writer(DeferredCommitWriter::new(c.clone())),
                    BLOCK_SIZE / DATA_SHARDS,
                    HashAlgorithm::HighwayHash256S,
                ))
            })
            .collect();

        let payload = b"hello inline small";
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(payload.to_vec()));
        let (_reader, total) = erasure
            .encode_inline_small_with_size_hint(reader, &mut writers, DATA_SHARDS, 1)
            .await
            .unwrap();

        assert_eq!(total, payload.len());
        // All shards must have received data (shutdown flushed the bitrot header + shard bytes)
        for (i, c) in committed.iter().enumerate() {
            assert!(!c.lock().unwrap().is_empty(), "shard {i} should have received data");
        }
    }

    #[tokio::test]
    async fn encode_single_block_non_inline_payload_writes_all_shards() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 64;

        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();

        let mut writers: Vec<Option<BitrotWriterWrapper>> = committed
            .iter()
            .map(|c| {
                Some(BitrotWriterWrapper::new(
                    CustomWriter::new_tokio_writer(DeferredCommitWriter::new(c.clone())),
                    BLOCK_SIZE / DATA_SHARDS,
                    HashAlgorithm::HighwayHash256S,
                ))
            })
            .collect();

        let payload = b"hello single block";
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(payload.to_vec()));
        let (_reader, total) = erasure
            .encode_single_block_non_inline(reader, &mut writers, DATA_SHARDS)
            .await
            .unwrap();

        assert_eq!(total, payload.len());
        for (i, c) in committed.iter().enumerate() {
            assert!(!c.lock().unwrap().is_empty(), "shard {i} should have received data");
        }
    }

    #[tokio::test]
    async fn encode_single_block_non_inline_rejects_multi_block_payload() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 64;

        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();

        let mut writers: Vec<Option<BitrotWriterWrapper>> = committed
            .iter()
            .map(|c| {
                Some(BitrotWriterWrapper::new(
                    CustomWriter::new_tokio_writer(DeferredCommitWriter::new(c.clone())),
                    BLOCK_SIZE / DATA_SHARDS,
                    HashAlgorithm::HighwayHash256S,
                ))
            })
            .collect();

        let payload = vec![1u8; BLOCK_SIZE + 1];
        let erasure = Arc::new(Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE));
        let reader = tokio::io::BufReader::new(Cursor::new(payload));
        let err = erasure
            .encode_single_block_non_inline_with_size_hint(reader, &mut writers, DATA_SHARDS, BLOCK_SIZE)
            .await
            .expect_err("single-block fast path must reject oversized readers");

        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput);
        assert!(err.to_string().contains("single-block non-inline fast path"));
        for c in committed {
            assert!(c.lock().unwrap().is_empty());
        }
    }

    #[test]
    fn small_ingest_capacity_uses_bounded_size_hint() {
        let erasure = Erasure::new(4, 2, 1024 * 1024);
        assert_eq!(small_ingest_capacity(&erasure, 0), 0);
        assert_eq!(small_ingest_capacity(&erasure, 4 * 1024), 6 * 1024);
        assert_eq!(small_ingest_capacity(&erasure, 16 * 1024), 24 * 1024);
        assert_eq!(
            small_ingest_capacity(&erasure, 1024 * 1024),
            erasure.encoded_capacity_for_data_len(1024 * 1024)
        );
        assert_eq!(small_ingest_capacity(&erasure, usize::MAX), 1024 * 1024);

        let legacy = Erasure::new_with_options(4, 2, 1024 * 1024, true);
        assert_eq!(small_ingest_capacity(&legacy, 4 * 1024), 6 * 1024);
        assert_eq!(
            small_ingest_capacity(&legacy, 1024 * 1024),
            legacy.encoded_capacity_for_data_len(1024 * 1024)
        );

        let high_parity = Erasure::new(4, 12, 1024 * 1024);
        assert_eq!(
            small_ingest_capacity(&high_parity, 1024 * 1024),
            high_parity.encoded_capacity_for_data_len(1024 * 1024)
        );
        assert_eq!(small_ingest_capacity(&high_parity, usize::MAX), 1024 * 1024);
    }

    #[tokio::test]
    async fn read_full_buf_or_eof_returns_none_on_empty_reader() {
        let mut reader = Cursor::new(Vec::<u8>::new());
        let mut buf = BytesMut::with_capacity(16);

        let res = read_full_buf_or_eof(&mut reader, &mut buf, 8).await.unwrap();

        assert_eq!(res, None);
        assert!(buf.is_empty());
    }

    #[tokio::test]
    async fn read_full_buf_or_eof_reads_partial_tail() {
        let data = b"tail".to_vec();
        let mut reader = Cursor::new(data.clone());
        let mut buf = BytesMut::with_capacity(64);

        let res = read_full_buf_or_eof(&mut reader, &mut buf, 16).await.unwrap();

        assert_eq!(res, Some(data.len()));
        assert_eq!(&buf[..], &data[..]);
        assert!(buf.capacity() >= 64, "pre-reserved spare capacity must be kept");
    }

    #[tokio::test]
    async fn read_full_buf_or_eof_stops_at_limit() {
        let data = vec![7u8; 32];
        let mut reader = Cursor::new(data.clone());
        let mut buf = BytesMut::with_capacity(64);

        let res = read_full_buf_or_eof(&mut reader, &mut buf, 16).await.unwrap();

        assert_eq!(res, Some(16));
        assert_eq!(&buf[..], &data[..16]);

        // The remaining bytes are still readable as the next block.
        let mut next = BytesMut::with_capacity(64);
        let res = read_full_buf_or_eof(&mut reader, &mut next, 16).await.unwrap();
        assert_eq!(res, Some(16));
        assert_eq!(&next[..], &data[16..]);
    }

    async fn committed_shards_for_pipeline(pipeline: EncodePipeline, uses_legacy: bool, payload: &[u8]) -> Vec<Vec<u8>> {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 64;

        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers: Vec<Option<BitrotWriterWrapper>> = committed
            .iter()
            .map(|c| Some(bitrot_writer(DeferredCommitWriter::new(c.clone()), BLOCK_SIZE / DATA_SHARDS)))
            .collect();

        let erasure = Arc::new(Erasure::new_with_options(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE, uses_legacy));
        let reader = tokio::io::BufReader::new(Cursor::new(payload.to_vec()));
        let (_reader, total) = match pipeline {
            EncodePipeline::Vec => {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(DATA_SHARDS), false, None)
                    .await
            }
            EncodePipeline::BytesMut => {
                erasure
                    .encode_with_ingest_mode(reader, &mut writers, ShardWritePolicy::object(DATA_SHARDS), true, None)
                    .await
            }
            EncodePipeline::Batched => erasure.encode_batched(reader, &mut writers, DATA_SHARDS).await,
        }
        .expect("encode should succeed");
        assert_eq!(total, payload.len());

        committed
            .iter()
            .map(|c| c.lock().expect("committed buffer should be lockable").clone())
            .collect()
    }

    async fn expected_committed_shards(uses_legacy: bool, payload: &[u8]) -> Vec<Vec<u8>> {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const TOTAL_SHARDS: usize = DATA_SHARDS + PARITY_SHARDS;
        const BLOCK_SIZE: usize = 64;

        let committed: Vec<Arc<Mutex<Vec<u8>>>> = (0..TOTAL_SHARDS).map(|_| Arc::new(Mutex::new(Vec::new()))).collect();
        let mut writers: Vec<BitrotWriterWrapper> = committed
            .iter()
            .map(|c| bitrot_writer(DeferredCommitWriter::new(c.clone()), BLOCK_SIZE / DATA_SHARDS))
            .collect();
        let erasure = Erasure::new_with_options(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE, uses_legacy);

        for block in payload.chunks(BLOCK_SIZE) {
            let shards = erasure.encode_data(block).expect("reference block should encode");
            for (writer, shard) in writers.iter_mut().zip(shards) {
                let written = writer.write(&shard).await.expect("reference shard should write");
                assert_eq!(written, shard.len());
            }
        }
        for writer in &mut writers {
            writer.shutdown().await.expect("reference writer should commit");
        }

        committed
            .iter()
            .map(|c| c.lock().expect("committed buffer should be lockable").clone())
            .collect()
    }

    /// The streaming and batched paths must produce the same bitrot-wrapped shard
    /// bytes as the public block encoder for both shard-size formulas and all block
    /// boundary shapes.
    #[tokio::test]
    async fn bytesmut_ingest_matches_vec_ingest_byte_for_byte() {
        const BLOCK_SIZE: usize = 64;
        let payloads: Vec<Vec<u8>> = vec![
            Vec::new(),
            vec![1],
            vec![2; BLOCK_SIZE - 1],
            (0..BLOCK_SIZE as u32).map(|i| i as u8).collect(), // exactly one full block
            vec![4; BLOCK_SIZE + 1],
            vec![3u8; BLOCK_SIZE * 4],                                           // whole number of blocks
            (0..(BLOCK_SIZE * 3 + 7) as u32).map(|i| (i % 251) as u8).collect(), // partial tail
        ];

        for uses_legacy in [false, true] {
            for payload in &payloads {
                let expected = expected_committed_shards(uses_legacy, payload).await;
                for pipeline in [EncodePipeline::Vec, EncodePipeline::BytesMut, EncodePipeline::Batched] {
                    let actual = committed_shards_for_pipeline(pipeline, uses_legacy, payload).await;
                    assert_eq!(
                        actual,
                        expected,
                        "streaming shards must match the public block encoder (legacy={uses_legacy}, payload_len={})",
                        payload.len()
                    );
                }
            }
        }
    }

    #[test]
    fn encode_channel_capacity_never_returns_zero() {
        assert_eq!(encode_channel_capacity(0, 1024), 1);
        assert_eq!(encode_channel_capacity(4096, 0), 1);
        assert_eq!(encode_channel_capacity(4096, 1024), 1);
    }

    #[test]
    fn write_quorum_failure_summary_uses_stable_dominant_error_label() {
        let err = Error::from(rustfs_rio::new_test_internode_http_io_error(
            rustfs_rio::InternodeHttpErrorKind::ConnectionReset,
        ));
        let summary = WriteQuorumFailureSummary {
            required: 2,
            achieved: 0,
            failed: 2,
            total: 2,
            offline_disks: 0,
            ignored_failures: 0,
            retryable_failures: 2,
            dominant_error: Some(err),
            dominant_error_label: "connection_reset",
        };
        let text = format_write_quorum_failure(&summary);

        assert!(text.contains("dominant-error=connection_reset"));
        assert!(!text.contains("/rustfs/rpc/put_file_stream"));
        assert!(!text.contains("PUT "));
    }

    #[test]
    fn encode_channel_capacity_respects_budget_and_hard_cap() {
        assert_eq!(encode_channel_capacity(4 * 1024 * 1024, 32 * 1024 * 1024), 8);
        assert_eq!(encode_channel_capacity(1536 * 1024, 32 * 1024 * 1024), 21);
        assert_eq!(encode_channel_capacity(16 * 1024 * 1024, 32 * 1024 * 1024), 2);
        assert_eq!(encode_channel_capacity(1, usize::MAX), DEFAULT_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BLOCKS);
    }

    #[tokio::test]
    async fn encode_queue_budget_startup_honors_environment_precedence() {
        const CHILD_CASE: &str = "RUSTFS_TEST_ENCODE_QUEUE_BUDGET_CASE";
        const MIB: usize = 1024 * 1024;

        if let Ok(case) = std::env::var(CHILD_CASE) {
            init_encode_queue_budget().await;
            let memory_detected = resolve_effective_memory().total_bytes > 0;
            let expected = match case.as_str() {
                "auto" | "adaptive" if memory_detected => 1,
                "fixed" | "fixed_with_adaptive" => 4,
                "auto" | "adaptive" | "invalid" | "non_unicode" | "incomplete" => 16,
                _ => panic!("unexpected encode queue budget case: {case}"),
            };
            assert_eq!(encode_queue_budget().capacity(MIB, 2 * MIB, 4, None), expected, "case {case}");
            assert_eq!(ADAPTIVE_QUEUE.get().is_some(), case == "adaptive" && memory_detected, "case {case}");
            return;
        }

        let cases = [
            "auto",
            "adaptive",
            "fixed",
            "fixed_with_adaptive",
            "invalid",
            "incomplete",
            #[cfg(unix)]
            "non_unicode",
        ];
        for case in cases {
            let mut child = std::process::Command::new(std::env::current_exe().expect("encode queue budget test executable"));
            child.args([
                "--exact",
                "erasure::coding::encode::tests::encode_queue_budget_startup_honors_environment_precedence",
                "--nocapture",
            ]);
            child
                .env(CHILD_CASE, case)
                .env_remove(ENV_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES)
                .env_remove(ENV_ERASURE_ENCODE_AUTO_BUFFER_MS)
                .env_remove(ENV_ERASURE_ENCODE_AUTO_ADAPTIVE)
                .env(ENV_ERASURE_ENCODE_AUTO_STREAM_MIB_PER_SEC, "1")
                .env(ENV_ERASURE_ENCODE_AUTO_PEAK_STREAMS, "1");
            if case != "incomplete" {
                child.env(ENV_ERASURE_ENCODE_AUTO_BUFFER_MS, "1");
            }
            if matches!(case, "adaptive" | "fixed_with_adaptive") {
                child.env(ENV_ERASURE_ENCODE_AUTO_ADAPTIVE, "true");
            }
            match case {
                "fixed" | "fixed_with_adaptive" => child.env(ENV_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES, (8 * MIB).to_string()),
                "invalid" => child.env(ENV_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES, "invalid"),
                #[cfg(unix)]
                "non_unicode" => {
                    use std::os::unix::ffi::OsStrExt;
                    child.env(ENV_RUSTFS_ERASURE_ENCODE_MAX_INFLIGHT_BYTES, std::ffi::OsStr::from_bytes(&[0xff]))
                }
                _ => &mut child,
            };
            let output = child.output().expect("start isolated encode queue budget test");
            assert!(
                output.status.success(),
                "encode queue budget case {case} failed:\n{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
    }

    #[test]
    fn encode_queue_budget_auto_limits_capacity_by_geometry_and_batch_rounding() {
        const MIB: usize = 1024 * 1024;
        let memory = || EffectiveMemory {
            total_bytes: 8 << 30,
            available_bytes: 184 << 20,
            basis: rustfs_object_data_cache::MemoryBasis::Cgroup,
        };
        let budget = EncodeQueueBudget::auto(70, 80, 4, memory).expect("complete auto profile");
        // The rate and window round up to tier 8. The memory budget is 23 MiB per stream.
        let erasure = Erasure::new(4, 2, MIB);
        let expanded = erasure.shard_size() * erasure.total_shard_count();
        assert_eq!(budget.capacity(erasure.block_size, expanded, 1, None), 8);
        assert_eq!(budget.capacity(erasure.block_size, expanded, 3, None), 4); // Tier 8 retains 9 + 6 + 1 blocks.
        let budget_with_low_limit = EncodeQueueBudget::auto(70, 80, 4, || EffectiveMemory {
            total_bytes: 1 << 30,
            available_bytes: 1 << 30,
            ..memory()
        })
        .expect("complete profile on a small node");
        assert_eq!(budget_with_low_limit.capacity(erasure.block_size, expanded, 1, None), 4);
        let erasure = Erasure::new(4, 4, 2 * MIB);
        let expanded = erasure.shard_size() * erasure.total_shard_count();
        assert_eq!(budget.capacity(erasure.block_size, expanded, 4, None), 1);
    }

    #[test]
    fn encode_queue_budget_auto_rejects_invalid_inputs_and_keeps_minimum_on_pressure() {
        let memory = || EffectiveMemory {
            total_bytes: 1 << 30,
            available_bytes: 0,
            basis: rustfs_object_data_cache::MemoryBasis::Cgroup,
        };
        for (rate, window, streams) in [(0, 1, 1), (1, 0, 1), (1, 1, 0), (u64::MAX, 2, 1)] {
            assert!(EncodeQueueBudget::auto(rate, window, streams, memory).is_none());
        }
        assert!(
            EncodeQueueBudget::auto(1, 1, 1, || EffectiveMemory {
                total_bytes: 0,
                ..memory()
            })
            .is_none()
        );
        let budget = EncodeQueueBudget::auto(100, 100, 1, memory).expect("known limit with zero headroom");
        assert_eq!(budget.capacity(1024, 2048, 4, None), 1);
    }

    #[tokio::test]
    async fn encode_queue_capacity_uses_live_pressure_and_stream_count() {
        const MIB: usize = 1024 * 1024;
        static ADAPTIVE: OnceLock<AdaptiveQueue> = OnceLock::new();
        let memory = || EffectiveMemory {
            total_bytes: 1200 << 20,
            available_bytes: 1200 << 20,
            basis: rustfs_object_data_cache::MemoryBasis::Cgroup,
        };
        let budget = EncodeQueueBudget::auto(200, 100, 1, memory).expect("complete auto profile");
        let adaptive = ADAPTIVE.get_or_init(|| AdaptiveQueue::new(memory()));
        let first = adaptive.start_stream();
        assert_eq!(budget.capacity(MIB, 2 * MIB, 1, Some(&first)), 24);
        let mut second = adaptive.start_stream();
        assert_eq!(budget.capacity(MIB, 2 * MIB, 1, Some(&second)), 12);
        drop(first);
        drop(second);
        second = adaptive.start_stream();
        assert_eq!(second.active, 1);
        second.pressure = QueuePressure::Writer;
        assert_eq!(budget.capacity(MIB, 2 * MIB, 1, Some(&second)), 12);
        second.pressure = QueuePressure::Memory;
        assert_eq!(budget.capacity(MIB, 2 * MIB, 1, Some(&second)), 1);
    }

    #[tokio::test]
    async fn read_full_buf_or_eof_preserves_invalid_data_and_wraps_truncated_io_errors() {
        use std::pin::Pin;
        use std::task::{Context, Poll};
        use tokio::io::{AsyncRead, ReadBuf};

        struct StepReader {
            prefix: Vec<u8>,
            offset: usize,
            err_kind: Option<std::io::ErrorKind>,
            err_msg: &'static str,
        }

        impl AsyncRead for StepReader {
            fn poll_read(mut self: Pin<&mut Self>, _cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
                if self.offset < self.prefix.len() {
                    let take = (self.prefix.len() - self.offset).min(buf.remaining());
                    buf.put_slice(&self.prefix[self.offset..self.offset + take]);
                    self.offset += take;
                    return Poll::Ready(Ok(()));
                }
                if let Some(kind) = self.err_kind.take() {
                    return Poll::Ready(Err(std::io::Error::new(kind, self.err_msg)));
                }
                Poll::Ready(Ok(()))
            }
        }

        // 1. Error on the very first read (total == 0) preserves the original ErrorKind.
        let mut r1 = StepReader {
            prefix: Vec::new(),
            offset: 0,
            err_kind: Some(std::io::ErrorKind::BrokenPipe),
            err_msg: "immediate broken pipe",
        };
        let mut buf = BytesMut::with_capacity(16);
        let err = read_full_buf_or_eof(&mut r1, &mut buf, 16)
            .await
            .expect_err("immediate read error must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::BrokenPipe);

        // 2. InvalidData (e.g. HashReader checksum/trailer mismatch) after partial fill preserves InvalidData.
        let mut r2 = StepReader {
            prefix: b"partial".to_vec(),
            offset: 0,
            err_kind: Some(std::io::ErrorKind::InvalidData),
            err_msg: "Checksum mismatch",
        };
        let mut buf2 = BytesMut::with_capacity(16);
        let err = read_full_buf_or_eof(&mut r2, &mut buf2, 16)
            .await
            .expect_err("InvalidData after partial fill must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert!(err.to_string().contains("Checksum mismatch"));

        // 3. Non-InvalidData error after partial fill is normalized to UnexpectedEof.
        let mut r3 = StepReader {
            prefix: b"partial".to_vec(),
            offset: 0,
            err_kind: Some(std::io::ErrorKind::BrokenPipe),
            err_msg: "mid-stream reset",
        };
        let mut buf3 = BytesMut::with_capacity(16);
        let err = read_full_buf_or_eof(&mut r3, &mut buf3, 16)
            .await
            .expect_err("truncated stream error must fail");
        assert_eq!(err.kind(), std::io::ErrorKind::UnexpectedEof);
    }
}
