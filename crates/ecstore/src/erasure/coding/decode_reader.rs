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
    GET_OBJECT_PATH_CODEC_STREAMING, GET_READER_BUFFER_OUTPUT, GET_READER_BUFFER_PREFETCH, GET_READER_POLL_PENDING,
    GET_READER_POLL_READY_DATA, GET_READER_POLL_READY_EMPTY, GET_READER_POLL_READY_ERROR, GET_READER_PREFETCH_DIRECT,
    GET_READER_PREFETCH_EOF, GET_READER_PREFETCH_ERROR_DEFERRED, GET_READER_PREFETCH_ERROR_IMMEDIATE, GET_READER_PREFETCH_STORED,
    GET_STAGE_DECODE, GET_STAGE_EMIT, GET_STAGE_FILL, GET_STAGE_OUTPUT_LOCK_WAIT, GET_STAGE_OUTPUT_POLL, GET_STAGE_RECONSTRUCT,
    GET_STAGE_STRIPE_READ, get_stage_timer_if_enabled, record_get_stage_duration_if_enabled,
};
use crate::disk::error::Error as DiskError;
use crate::erasure::codec::bridge::{ErasureDecodeEngine, GET_RECONSTRUCT_OUTCOME_SKIP_DATA_COMPLETE};
use crate::erasure::codec::buffer_pool::{checkout_ec_vec, return_ec_vec};
use crate::set_disk::shard_source::{ShardStripeSource, StripeReadState};
use bytes::Bytes;
use std::collections::VecDeque;
use std::future::Future;
use std::io;
use std::io::ErrorKind;
use std::pin::Pin;
#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, ready};
use std::time::Instant;
use tokio::io::{AsyncRead, ReadBuf};
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;

const ENV_RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT: &str = "RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT";
const DEFAULT_RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT: usize = 2;
const FILL_POLICY_SINGLE_INFLIGHT: &str = "single_inflight";
const FILL_POLICY_DUAL_INFLIGHT: &str = "dual_inflight";

#[cfg(test)]
static SINGLE_INFLIGHT_CONSTRUCTIONS: AtomicU64 = AtomicU64::new(0);

#[cfg(test)]
pub(crate) fn test_single_inflight_construction_count() -> u64 {
    SINGLE_INFLIGHT_CONSTRUCTIONS.load(Ordering::Relaxed)
}

type FillTask = oneshot::Receiver<FillResult>;
type FillBatch = (Vec<u8>, VecDeque<Vec<u8>>);

struct FillWorker {
    tx: mpsc::Sender<FillRequest>,
    task: JoinHandle<()>,
}

struct FillRequest {
    remaining: usize,
    reusable_buffers: Vec<Vec<u8>>,
    response: oneshot::Sender<FillResult>,
}

struct FillResult {
    result: io::Result<Option<Vec<u8>>>,
    queued_buffers: VecDeque<Vec<u8>>,
    reusable_buffers: Vec<Vec<u8>>,
    deferred_error: Option<io::Error>,
}

/// Maximum bytes of **owned copies** one in-flight part may retain for
/// deferred whole-part verification when its shard readers cannot share their
/// backing buffers. This matches the legacy shared replay cap
/// (`MAX_SHARED_MD5_BYTES` in `set_disk/read.rs`) and is further capped to a
/// small share of the process-wide read budget below, so one GET cannot pin
/// the budget that batch shard reads rely on.
const MAX_PART_VERIFICATION_REPLAY_BYTES: usize = 16 * 1024 * 1024;
/// A single part may own at most 1/16 of the configured read budget in replay
/// copies. With the default 256 MiB budget this is 16 MiB; a smaller
/// configured budget scales the owned replay window down with it.
const PART_VERIFICATION_REPLAY_BUDGET_DIVISOR: usize = 16;
/// Zero-copy replay stores only `Bytes` handles pointing at the part's shard
/// readers. Those readers already own (and budget) the batch-pread backing
/// allocations for the lifetime of the part. Bound the handle count so tiny
/// blocks or very large objects cannot grow metadata without limit.
const MAX_PART_VERIFICATION_SHARED_VIEWS: usize = 4096;

fn replay_limit_for_read_budget(budget_bytes: usize) -> usize {
    MAX_PART_VERIFICATION_REPLAY_BYTES.min(budget_bytes / PART_VERIFICATION_REPLAY_BUDGET_DIVISOR)
}

enum PartReplayChunk {
    /// A zero-copy slice into a shard reader's already-owned `Bytes` frame.
    Shared(Bytes),
    /// An owned copy for streaming/arena sources, with its budgeted permit.
    Owned {
        bytes: Vec<u8>,
        _permit: crate::set_disk::read_budget::ReadMemoryPermit,
    },
}

impl PartReplayChunk {
    fn len(&self) -> usize {
        match self {
            Self::Shared(bytes) => bytes.len(),
            Self::Owned { bytes, .. } => bytes.len(),
        }
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Shared(bytes) => bytes,
            Self::Owned { bytes, .. } => bytes,
        }
    }
}

struct PartVerification {
    expected: [u8; 16],
    hasher: super::erasure::LegacyPartDigest,
    exact_quorum: bool,
    /// Emitted stripes not yet hashed while every stripe so far had a
    /// surplus source. Drained in order into the hasher as soon as a stripe
    /// is decoded from exactly data_shards sources. Shared chunks are cheap
    /// `Bytes` views; owned fallback chunks hold a read-memory permit so they
    /// remain bounded by replay_limit and the shared budget.
    replay: VecDeque<PartReplayChunk>,
    budget: Arc<crate::set_disk::read_budget::InFlightReadBudget>,
    replay_bytes: usize,
    owned_replay_bytes: usize,
    shared_views: usize,
    replay_limit: usize,
    /// Logical bytes emitted before the current stripe. Used to replay the
    /// already-delivered prefix from the immutable shard snapshot if a late
    /// exact-quorum stripe forces full-part verification.
    emitted_bytes: usize,
    /// Whether the emitted prefix has already been supplied by a replay
    /// verifier instead of the retained window.
    prefix_replayed: bool,
    /// A replay verifier can recompute the whole delivered prefix from the
    /// immutable shard snapshot on a late exact-quorum stripe. Healthy stripes
    /// then need neither retained copies nor speculative hashing.
    replay_verifier_available: bool,
    /// Set when a replay reserve failed or an oversized stripe forced eager
    /// hashing; every later stripe must be hashed in order as well.
    eager_hash: bool,
    #[cfg(test)]
    hashed_bytes: usize,
}

impl PartVerification {
    fn new(expected: [u8; 16]) -> Self {
        let budget = Arc::clone(crate::set_disk::read_budget::global_in_flight_read_budget());
        let replay_limit = replay_limit_for_read_budget(budget.limit());
        Self::with_replay_limit_and_budget(expected, replay_limit, budget)
    }

    #[cfg(test)]
    fn with_replay_limit(expected: [u8; 16], replay_limit: usize) -> Self {
        Self::with_replay_limit_and_budget(
            expected,
            replay_limit,
            Arc::clone(crate::set_disk::read_budget::global_in_flight_read_budget()),
        )
    }

    fn with_replay_limit_and_budget(
        expected: [u8; 16],
        replay_limit: usize,
        budget: Arc<crate::set_disk::read_budget::InFlightReadBudget>,
    ) -> Self {
        Self {
            expected,
            hasher: super::erasure::LegacyPartDigest::default(),
            exact_quorum: false,
            replay: VecDeque::new(),
            budget,
            replay_bytes: 0,
            owned_replay_bytes: 0,
            shared_views: 0,
            replay_limit,
            emitted_bytes: 0,
            prefix_replayed: false,
            replay_verifier_available: false,
            eager_hash: false,
            #[cfg(test)]
            hashed_bytes: 0,
        }
    }

    fn hash(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
        #[cfg(test)]
        {
            self.hashed_bytes += bytes.len();
        }
    }

    fn evict_oldest(&mut self) -> bool {
        let Some(chunk) = self.replay.pop_front() else {
            return false;
        };
        let len = chunk.len();
        self.replay_bytes = self.replay_bytes.saturating_sub(len);
        match &chunk {
            PartReplayChunk::Shared(_) => self.shared_views = self.shared_views.saturating_sub(1),
            PartReplayChunk::Owned { .. } => {
                self.owned_replay_bytes = self.owned_replay_bytes.saturating_sub(len);
            }
        }
        self.hash(chunk.as_slice());
        true
    }

    fn flush_replay(&mut self) {
        while self.evict_oldest() {}
        debug_assert_eq!(self.replay_bytes, 0);
        debug_assert_eq!(self.owned_replay_bytes, 0);
        debug_assert_eq!(self.shared_views, 0);
    }

    fn clear_replay(&mut self) {
        self.replay.clear();
        self.replay_bytes = 0;
        self.owned_replay_bytes = 0;
        self.shared_views = 0;
    }

    fn hash_eager_from_now_on(&mut self, output: &[u8]) {
        self.flush_replay();
        self.hash(output);
        self.eager_hash = true;
    }

    /// Record one decoded stripe. While every stripe is backed by surplus
    /// sources the bytes are retained for deferred verification. When the
    /// shard readers expose shared `Bytes` frames, only zero-copy views are
    /// retained and no additional read budget is charged. Otherwise owned
    /// copies are bounded by replay_limit and evicted before reserving budget.
    /// The first exact-quorum stripe drains the retained prefix in order and
    /// hashes from then on, so the final comparison covers every logical byte.
    #[cfg(test)]
    fn observe(&mut self, output: &[u8], last: bool) {
        self.observe_with_views(output, None, last);
    }

    fn observe_with_views(&mut self, output: &[u8], shared_views: Option<&[Bytes]>, last: bool) {
        self.emitted_bytes = self.emitted_bytes.saturating_add(output.len());
        if self.eager_hash {
            self.hash(output);
            return;
        }
        if self.exact_quorum {
            self.hash_eager_from_now_on(output);
            return;
        }
        if self.replay_verifier_available {
            // The verifier recomputes the delivered prefix from the immutable
            // shard snapshot only if a later stripe reaches exact quorum.
            // Healthy surplus stripes therefore retain no replay copy/handles
            // and hash nothing.
            return;
        }
        if last {
            // Surplus sources verified every stripe; no whole-part digest is
            // needed, so drop the deferred bytes without hashing them.
            self.clear_replay();
            return;
        }
        if let Some(shared_views) = shared_views {
            // The backing allocations already belong to the part's shard
            // readers for the rest of this read; cloning Bytes only retains a
            // cheap handle and must not charge the read budget a second time.
            for view in shared_views {
                if view.is_empty() {
                    continue;
                }
                self.replay.push_back(PartReplayChunk::Shared(view.clone()));
                self.replay_bytes += view.len();
                self.shared_views += 1;
            }
            while self.shared_views > MAX_PART_VERIFICATION_SHARED_VIEWS && self.evict_oldest() {}
            return;
        }
        if self.replay_limit == 0 || output.len() > self.replay_limit {
            self.hash_eager_from_now_on(output);
            return;
        }
        // Evict and hash the oldest prefix before asking the shared budget for
        // the new stripe. Checking the reserve first would temporarily require
        // replay_limit + output.len() bytes and make a full window self-fail.
        while self.owned_replay_bytes > self.replay_limit - output.len() {
            if !self.evict_oldest() {
                break;
            }
        }
        // Deferred copies are charged to the shared in-flight read budget.
        // When the budget is exhausted, verify eagerly instead of growing heap.
        let Some(permit) = self.budget.try_reserve(output.len()) else {
            self.hash_eager_from_now_on(output);
            return;
        };
        self.replay.push_back(PartReplayChunk::Owned {
            bytes: output.to_vec(),
            _permit: permit,
        });
        self.replay_bytes += output.len();
        self.owned_replay_bytes += output.len();
    }

    #[cfg(test)]
    fn with_replay_verifier(mut self, available: bool) -> Self {
        self.replay_verifier_available = available;
        self
    }

    fn set_replay_verifier_available(&mut self, available: bool) {
        self.replay_verifier_available = available;
    }

    /// Prefix length that must be recomputed when a replay verifier is
    /// available and the first exact-quorum stripe has been reached.
    fn prefix_replay_len(&self) -> Option<usize> {
        (self.exact_quorum && !self.prefix_replayed && self.replay_verifier_available).then_some(self.emitted_bytes)
    }

    fn apply_prefix_replay(&mut self, hasher: super::erasure::LegacyPartDigest, output: &[u8]) {
        self.hasher = hasher;
        self.clear_replay();
        self.prefix_replayed = true;
        self.hash(output);
        self.emitted_bytes = self.emitted_bytes.saturating_add(output.len());
        self.eager_hash = true;
    }

    fn verified(&self) -> bool {
        self.hasher.matches(self.expected)
    }
}

pub(crate) type PartReplayDigestFuture = Pin<Box<dyn Future<Output = io::Result<super::erasure::LegacyPartDigest>> + Send>>;

/// Recomputes the whole-part digest of an already-delivered prefix when a
/// later stripe loses parity reserve. Production implementations re-read the
/// immutable shard snapshot, keeping the healthy path free of both owned
/// replay memory beyond the bounded window and speculative prefix hashing.
pub(crate) trait PartReplayVerifier: Send + Sync {
    fn verify_prefix(&self, prefix_len: usize) -> PartReplayDigestFuture;
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum FillPolicy {
    SingleInFlight,
    DualInFlight,
}

impl FillPolicy {
    fn load() -> Self {
        match rustfs_utils::get_env_usize(
            ENV_RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT,
            DEFAULT_RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT,
        ) {
            2 => Self::DualInFlight,
            _ => Self::SingleInFlight,
        }
    }

    fn from_env() -> Self {
        #[cfg(test)]
        {
            Self::load()
        }
        #[cfg(not(test))]
        {
            Self::cached_core(Self::load)
        }
    }

    fn cached_core(load: impl FnOnce() -> Self) -> Self {
        static CACHED: std::sync::OnceLock<FillPolicy> = std::sync::OnceLock::new();
        *CACHED.get_or_init(load)
    }

    const fn max_inflight(self) -> usize {
        match self {
            Self::SingleInFlight => 1,
            Self::DualInFlight => 2,
        }
    }

    const fn additional_queued_buffers(self) -> usize {
        self.max_inflight().saturating_sub(1)
    }

    const fn as_str(self) -> &'static str {
        match self {
            Self::SingleInFlight => FILL_POLICY_SINGLE_INFLIGHT,
            Self::DualInFlight => FILL_POLICY_DUAL_INFLIGHT,
        }
    }
}

pub(crate) struct ErasureDecodeReader<S, E>
where
    E: ErasureDecodeEngine,
{
    metrics_path: &'static str,
    stage_metrics_enabled: bool,
    fill_policy: FillPolicy,
    source: Option<S>,
    engine: Option<E>,
    workspace: Option<E::Workspace>,
    expected_part_digest: Option<[u8; 16]>,
    part_replay_verifier: Option<Arc<dyn PartReplayVerifier>>,
    worker: Option<FillWorker>,
    output_buf: Vec<u8>,
    output_pos: usize,
    reusable_output_bufs: Vec<Vec<u8>>,
    prefetched_bufs: VecDeque<Vec<u8>>,
    prefetch_error: Option<io::Error>,
    prefetch_wait_started_at: Option<Instant>,
    output_wait_started_at: Option<Instant>,
    remaining: usize,
    // Bounded lookahead controlled by `FillPolicy`.
    fill: Option<FillTask>,
}

impl<S, E> ErasureDecodeReader<S, E>
where
    S: ShardStripeSource + Send + 'static,
    E: ErasureDecodeEngine + Clone + Send + Sync + 'static,
{
    #[allow(
        dead_code,
        reason = "default-metrics-path constructor used only by this file's tests (backlog#1823)"
    )]
    pub(crate) fn new(source: S, engine: E, total_length: usize) -> io::Result<Self> {
        Self::new_with_metrics_path(source, engine, total_length, GET_OBJECT_PATH_CODEC_STREAMING)
    }

    pub(crate) fn new_with_metrics_path(
        source: S,
        engine: E,
        total_length: usize,
        metrics_path: &'static str,
    ) -> io::Result<Self> {
        Self::new_with_fill_policy_inner(source, engine, total_length, metrics_path, FillPolicy::from_env())
    }

    /// Construct the bounded reader without lookahead.
    ///
    /// Mid-size GETs are latency-sensitive and are already gated to a single
    /// plain part. Keeping one stripe in flight avoids retaining a second
    /// decoded output buffer while preserving the same source, reconstruction,
    /// bitrot and cancellation semantics as the general streaming reader.
    pub(crate) fn new_single_inflight_with_metrics_path(
        source: S,
        engine: E,
        total_length: usize,
        metrics_path: &'static str,
    ) -> io::Result<Self> {
        #[cfg(test)]
        SINGLE_INFLIGHT_CONSTRUCTIONS.fetch_add(1, Ordering::Relaxed);
        Self::new_with_fill_policy_inner(source, engine, total_length, metrics_path, FillPolicy::SingleInFlight)
    }

    fn new_with_fill_policy_inner(
        source: S,
        engine: E,
        total_length: usize,
        metrics_path: &'static str,
        fill_policy: FillPolicy,
    ) -> io::Result<Self> {
        if engine.data_shards() == 0 {
            return Err(io::Error::new(ErrorKind::InvalidInput, "erasure reader requires data shards"));
        }
        if engine.block_size() == 0 {
            return Err(io::Error::new(ErrorKind::InvalidInput, "erasure reader requires non-zero block size"));
        }

        let shard_len = engine.block_size().div_ceil(engine.data_shards());
        let workspace = engine.prepare_workspace(shard_len)?;

        Ok(Self {
            metrics_path,
            stage_metrics_enabled: rustfs_io_metrics::get_stage_metrics_enabled(),
            fill_policy,
            source: Some(source),
            engine: Some(engine),
            workspace: Some(workspace),
            expected_part_digest: None,
            part_replay_verifier: None,
            worker: None,
            output_buf: Vec::new(),
            output_pos: 0,
            reusable_output_bufs: Vec::new(),
            prefetched_bufs: VecDeque::new(),
            prefetch_error: None,
            prefetch_wait_started_at: None,
            output_wait_started_at: None,
            remaining: total_length,
            fill: None,
        })
    }

    fn max_reusable_output_bufs(&self) -> usize {
        self.fill_policy.max_inflight() + 1
    }

    fn push_reusable_output_buf(&mut self, mut buf: Vec<u8>) {
        if buf.capacity() == 0 {
            return;
        }
        if self.reusable_output_bufs.len() >= self.max_reusable_output_bufs() {
            return_ec_vec(buf);
            return;
        }
        buf.clear();
        self.reusable_output_bufs.push(buf);
    }

    fn recycle_drained_output_buf(&mut self) {
        if self.output_pos < self.output_buf.len() {
            return;
        }

        let buf = std::mem::take(&mut self.output_buf);
        self.output_pos = 0;
        self.push_reusable_output_buf(buf);
    }

    fn extend_reusable_output_bufs(&mut self, bufs: Vec<Vec<u8>>) {
        for buf in bufs {
            self.push_reusable_output_buf(buf);
        }
    }

    pub(crate) fn with_part_digest(mut self, expected: Option<[u8; 16]>) -> Self {
        self.expected_part_digest = expected;
        self
    }

    pub(crate) fn with_part_replay_verifier(mut self, verifier: Option<Arc<dyn PartReplayVerifier>>) -> Self {
        self.part_replay_verifier = verifier;
        self
    }

    fn fill_worker_tx(&mut self) -> io::Result<mpsc::Sender<FillRequest>> {
        if self.worker.is_none() {
            let Some(source) = self.source.take() else {
                return Err(io::Error::new(ErrorKind::BrokenPipe, "erasure reader source missing"));
            };
            let Some(engine) = self.engine.take() else {
                self.source = Some(source);
                return Err(io::Error::new(ErrorKind::BrokenPipe, "erasure reader engine missing"));
            };
            let Some(workspace) = self.workspace.take() else {
                self.source = Some(source);
                self.engine = Some(engine);
                return Err(io::Error::new(ErrorKind::BrokenPipe, "erasure reader workspace missing"));
            };

            let (tx, rx) = mpsc::channel(1);
            rustfs_io_metrics::record_get_object_fill_worker_started(self.metrics_path, self.fill_policy.as_str());
            let task = tokio::spawn(run_fill_worker(
                source,
                engine,
                workspace,
                self.fill_policy,
                (self.metrics_path, self.stage_metrics_enabled),
                self.expected_part_digest,
                self.part_replay_verifier.take(),
                rx,
            ));
            self.worker = Some(FillWorker { tx, task });
        }

        self.worker
            .as_ref()
            .map(|worker| worker.tx.clone())
            .ok_or_else(|| io::Error::new(ErrorKind::BrokenPipe, "erasure reader fill worker missing"))
    }

    #[cfg(test)]
    fn new_with_fill_policy(
        source: S,
        engine: E,
        total_length: usize,
        metrics_path: &'static str,
        fill_policy: FillPolicy,
    ) -> io::Result<Self> {
        Self::new_with_fill_policy_inner(source, engine, total_length, metrics_path, fill_policy)
    }

    fn poll_fill_result(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<Option<FillBatch>>> {
        if self.fill.is_none() {
            let fill_worker_tx = match self.fill_worker_tx() {
                Ok(tx) => tx,
                Err(err) => return Poll::Ready(Err(err)),
            };
            let metrics_path = self.metrics_path;
            let fill_policy = self.fill_policy;
            let remaining = self.remaining;
            let reusable_buffers = std::mem::take(&mut self.reusable_output_bufs);
            let (response, fill) = oneshot::channel();
            let request = FillRequest {
                remaining,
                reusable_buffers,
                response,
            };

            if let Err(err) = fill_worker_tx.try_send(request) {
                self.extend_reusable_output_bufs(err.into_inner().reusable_buffers);
                return Poll::Ready(Err(io::Error::new(
                    ErrorKind::BrokenPipe,
                    "erasure reader fill worker request queue is closed or full",
                )));
            }

            rustfs_io_metrics::record_get_object_fill_started(metrics_path, fill_policy.as_str());
            self.fill = Some(fill);
        }

        let fill = self
            .fill
            .as_mut()
            .ok_or_else(|| io::Error::new(ErrorKind::BrokenPipe, "erasure reader fill future missing"))?;
        let fill_result = ready!(Pin::new(fill).poll(cx));
        let FillResult {
            result,
            queued_buffers,
            reusable_buffers,
            deferred_error,
        } = match fill_result {
            Ok(result) => result,
            Err(err) => {
                self.fill = None;
                return Poll::Ready(Err(io::Error::other(format!("erasure reader fill worker stopped: {err}"))));
            }
        };

        self.fill = None;
        self.extend_reusable_output_bufs(reusable_buffers);
        if let Some(deferred_error) = deferred_error {
            self.prefetch_error = Some(deferred_error);
        }

        match result {
            Ok(Some(buf)) => {
                if buf.is_empty() && self.remaining > 0 {
                    return Poll::Ready(Err(DiskError::LessData.into()));
                }
                rustfs_io_metrics::record_get_object_reader_stripe(self.metrics_path);
                rustfs_io_metrics::record_get_object_reader_bytes(self.metrics_path, buf.len());
                // Queued stripes are delivered to the client via `prefetched_bufs.pop_front()`
                // in `poll_read` without touching `self.remaining`, so their bytes must be
                // accounted for here alongside the primary stripe. Buffers in `queued_buffers`
                // come only from `Ok(true)` decodes, so they are non-empty and their total is
                // bounded by `remaining - buf.len()`, ruling out underflow.
                self.remaining -= buf.len();
                self.remaining -= queued_buffers.iter().map(Vec::len).sum::<usize>();
                Poll::Ready(Ok(Some((buf, queued_buffers))))
            }
            Ok(None) => {
                if self.remaining == 0 {
                    Poll::Ready(Ok(None))
                } else {
                    Poll::Ready(Err(DiskError::LessData.into()))
                }
            }
            Err(err) => Poll::Ready(Err(err)),
        }
    }

    fn poll_prefetch(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.prefetched_bufs.len() >= self.fill_policy.max_inflight() || self.prefetch_error.is_some() || self.remaining == 0 {
            return Poll::Ready(Ok(()));
        }

        if self.stage_metrics_enabled && self.prefetch_wait_started_at.is_none() {
            self.prefetch_wait_started_at = Some(Instant::now());
        }

        let fill = match self.poll_fill_result(cx) {
            Poll::Ready(result) => {
                if self.stage_metrics_enabled
                    && let Some(started_at) = self.prefetch_wait_started_at.take()
                {
                    rustfs_io_metrics::record_get_object_reader_prefetch_wait(
                        self.metrics_path,
                        started_at.elapsed().as_secs_f64(),
                    );
                }
                result
            }
            Poll::Pending => return Poll::Pending,
        };

        match fill {
            Ok(Some((buf, queued_buffers))) => {
                let output_has_remaining = self.output_pos < self.output_buf.len() || !self.prefetched_bufs.is_empty();
                let mut queued_count = 0usize;
                let mut queued_bytes = 0usize;

                if output_has_remaining {
                    rustfs_io_metrics::record_get_object_fill_completed_before_output_drained(
                        self.metrics_path,
                        self.fill_policy.as_str(),
                    );
                    queued_bytes += buf.len();
                    queued_count += 1;
                    self.prefetched_bufs.push_back(buf);
                } else {
                    rustfs_io_metrics::record_get_object_reader_prefetch(self.metrics_path, GET_READER_PREFETCH_DIRECT);
                    rustfs_io_metrics::record_get_object_reader_buffer(self.metrics_path, GET_READER_BUFFER_OUTPUT, buf.len());
                    self.output_buf = buf;
                    self.output_pos = 0;
                }
                self.prefetched_bufs.extend(queued_buffers);

                if !self.prefetched_bufs.is_empty() {
                    let total_prefetched_bytes = self.prefetched_bufs.iter().map(Vec::len).sum::<usize>();
                    if total_prefetched_bytes > queued_bytes {
                        queued_bytes = total_prefetched_bytes;
                    }
                    if self.prefetched_bufs.len() > queued_count {
                        queued_count = self.prefetched_bufs.len();
                    }
                }
                if queued_count > 0 {
                    rustfs_io_metrics::record_get_object_fill_queued(self.metrics_path, self.fill_policy.as_str(), queued_count);
                    rustfs_io_metrics::record_get_object_reader_prefetch_bytes(
                        self.metrics_path,
                        self.fill_policy.as_str(),
                        queued_bytes,
                    );
                    rustfs_io_metrics::record_get_object_reader_prefetch(self.metrics_path, GET_READER_PREFETCH_STORED);
                    rustfs_io_metrics::record_get_object_reader_buffer(
                        self.metrics_path,
                        GET_READER_BUFFER_PREFETCH,
                        queued_bytes,
                    );
                }
                Poll::Ready(Ok(()))
            }
            Ok(None) => {
                rustfs_io_metrics::record_get_object_reader_prefetch(self.metrics_path, GET_READER_PREFETCH_EOF);
                Poll::Ready(Ok(()))
            }
            Err(err) => {
                if self.output_pos < self.output_buf.len() || !self.prefetched_bufs.is_empty() {
                    rustfs_io_metrics::record_get_object_reader_prefetch(self.metrics_path, GET_READER_PREFETCH_ERROR_DEFERRED);
                    self.prefetch_error = Some(err);
                    Poll::Ready(Ok(()))
                } else {
                    rustfs_io_metrics::record_get_object_reader_prefetch(self.metrics_path, GET_READER_PREFETCH_ERROR_IMMEDIATE);
                    Poll::Ready(Err(err))
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_fill_worker<S, E>(
    mut source: S,
    engine: E,
    mut workspace: E::Workspace,
    fill_policy: FillPolicy,
    (metrics_path, stage_metrics_enabled): (&'static str, bool),
    expected_part_digest: Option<[u8; 16]>,
    part_replay_verifier: Option<Arc<dyn PartReplayVerifier>>,
    mut rx: mpsc::Receiver<FillRequest>,
) where
    S: ShardStripeSource + Send + 'static,
    E: ErasureDecodeEngine + Send + Sync + 'static,
{
    let replay_verifier_available = part_replay_verifier.is_some();
    let mut part_digest = expected_part_digest.map(|expected| {
        let mut verification = PartVerification::new(expected);
        verification.set_replay_verifier_available(replay_verifier_available);
        verification
    });
    while let Some(request) = rx.recv().await {
        let response = request.response;
        let result = run_fill_request(FillRequestWork {
            source: &mut source,
            engine: &engine,
            workspace: &mut workspace,
            part_digest: part_digest.as_mut(),
            part_replay_verifier: part_replay_verifier.as_ref(),
            fill_policy,
            metrics_path,
            stage_metrics_enabled,
            remaining: request.remaining,
            reusable_buffers: request.reusable_buffers,
        })
        .await;
        if let Err(unsent) = response.send(result) {
            if let Ok(Some(buf)) = unsent.result {
                return_ec_vec(buf);
            }
            for buf in unsent.queued_buffers {
                return_ec_vec(buf);
            }
            for buf in unsent.reusable_buffers {
                return_ec_vec(buf);
            }
        }
    }
}

struct FillRequestWork<'a, S, E>
where
    E: ErasureDecodeEngine,
{
    source: &'a mut S,
    engine: &'a E,
    workspace: &'a mut E::Workspace,
    part_digest: Option<&'a mut PartVerification>,
    part_replay_verifier: Option<&'a Arc<dyn PartReplayVerifier>>,
    fill_policy: FillPolicy,
    metrics_path: &'static str,
    stage_metrics_enabled: bool,
    remaining: usize,
    reusable_buffers: Vec<Vec<u8>>,
}

async fn run_fill_request<S, E>(work: FillRequestWork<'_, S, E>) -> FillResult
where
    S: ShardStripeSource + Send,
    E: ErasureDecodeEngine,
{
    let FillRequestWork {
        source,
        engine,
        workspace,
        mut part_digest,
        part_replay_verifier,
        fill_policy,
        metrics_path,
        stage_metrics_enabled,
        remaining,
        mut reusable_buffers,
    } = work;
    let mut queued_buffers = VecDeque::new();
    let mut deferred_error = None;
    // Count sources before reconstruction fills missing slots. A later stripe
    // can lose parity, so the digest must include all preceding logical bytes.
    #[allow(clippy::too_many_arguments)]
    async fn decode_and_observe<E>(
        metrics_path: &'static str,
        stage_metrics_enabled: bool,
        engine: &E,
        workspace: &mut E::Workspace,
        state: &mut StripeReadState,
        remaining: usize,
        output: &mut Vec<u8>,
        part_digest: &mut Option<&mut PartVerification>,
        part_replay_verifier: Option<&Arc<dyn PartReplayVerifier>>,
    ) -> io::Result<bool>
    where
        E: ErasureDecodeEngine,
    {
        if let Some(check) = part_digest.as_deref_mut() {
            check.exact_quorum |= state.available_shards() == engine.data_shards();
        }
        let decoded = decode_stripe_into(metrics_path, stage_metrics_enabled, engine, workspace, state, remaining, output)?;
        if decoded && let Some(check) = part_digest.as_deref_mut() {
            let last = output.len() == remaining;
            if let Some(prefix_len) = check.prefix_replay_len()
                && let Some(verifier) = part_replay_verifier
            {
                let hasher = if prefix_len == 0 {
                    super::erasure::LegacyPartDigest::default()
                } else {
                    verifier.verify_prefix(prefix_len).await?
                };
                check.apply_prefix_replay(hasher, output);
            } else {
                let shared_views = (!last && !check.exact_quorum && !check.eager_hash)
                    .then(|| state.data_shard_views(engine.data_shards(), output.len()))
                    .flatten();
                check.observe_with_views(output, shared_views.as_deref(), last);
            }
            if last && check.exact_quorum && !check.verified() {
                return Err(io::Error::new(ErrorKind::InvalidData, "inconsistent read source shards"));
            }
        }
        Ok(decoded)
    }
    let fill_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    let stripe_read_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    let mut state = source.read_next_stripe().await;
    record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_STRIPE_READ, stripe_read_stage_start);
    let decode_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    let mut output_buf = reusable_buffers
        .pop()
        .unwrap_or_else(|| checkout_ec_vec(engine.block_size().min(remaining)));
    let result = match decode_and_observe(
        metrics_path,
        stage_metrics_enabled,
        engine,
        workspace,
        &mut state,
        remaining,
        &mut output_buf,
        &mut part_digest,
        part_replay_verifier,
    )
    .await
    {
        Ok(true) => Ok(Some(output_buf)),
        Ok(false) => {
            reusable_buffers.push(output_buf);
            Ok(None)
        }
        Err(err) => {
            reusable_buffers.push(output_buf);
            Err(err)
        }
    };
    source.recycle_stripe(state);
    record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_DECODE, decode_stage_start);
    if let Ok(Some(first_buf)) = result.as_ref() {
        let mut remaining_after_first = remaining.saturating_sub(first_buf.len());
        for _ in 0..fill_policy.additional_queued_buffers() {
            if remaining_after_first == 0 {
                break;
            }
            let stripe_read_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
            let mut state = source.read_next_stripe().await;
            record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_STRIPE_READ, stripe_read_stage_start);
            let decode_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
            let mut queued_buf = reusable_buffers
                .pop()
                .unwrap_or_else(|| checkout_ec_vec(engine.block_size().min(remaining_after_first)));
            let queued_result = decode_and_observe(
                metrics_path,
                stage_metrics_enabled,
                engine,
                workspace,
                &mut state,
                remaining_after_first,
                &mut queued_buf,
                &mut part_digest,
                part_replay_verifier,
            )
            .await;
            source.recycle_stripe(state);
            record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_DECODE, decode_stage_start);
            match queued_result {
                Ok(true) => {
                    remaining_after_first = remaining_after_first.saturating_sub(queued_buf.len());
                    queued_buffers.push_back(queued_buf);
                }
                Ok(false) => {
                    reusable_buffers.push(queued_buf);
                    if remaining_after_first > 0 {
                        deferred_error = Some(DiskError::LessData.into());
                    }
                    break;
                }
                Err(err) => {
                    reusable_buffers.push(queued_buf);
                    deferred_error = Some(err);
                    break;
                }
            }
        }
    }
    record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_FILL, fill_stage_start);

    FillResult {
        result,
        queued_buffers,
        reusable_buffers,
        deferred_error,
    }
}

impl<S, E> Drop for ErasureDecodeReader<S, E>
where
    E: ErasureDecodeEngine,
{
    fn drop(&mut self) {
        if self.fill.take().is_some() {
            rustfs_io_metrics::record_get_object_fill_cancelled_on_drop(self.metrics_path, self.fill_policy.as_str());
        }
        if let Some(worker) = self.worker.take() {
            worker.task.abort();
        }
        return_ec_vec(std::mem::take(&mut self.output_buf));
        for buf in self.reusable_output_bufs.drain(..) {
            return_ec_vec(buf);
        }
        for buf in self.prefetched_bufs.drain(..) {
            return_ec_vec(buf);
        }
    }
}

impl<S, E> Unpin for ErasureDecodeReader<S, E> where E: ErasureDecodeEngine {}

impl<S, E> AsyncRead for ErasureDecodeReader<S, E>
where
    S: ShardStripeSource + Send + 'static,
    E: ErasureDecodeEngine + Clone + Send + Sync + 'static,
{
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let filled_before_poll = buf.filled().len();

        loop {
            if self.output_pos < self.output_buf.len() {
                if self.fill_policy == FillPolicy::DualInFlight
                    && self.prefetched_bufs.len() < self.fill_policy.max_inflight()
                    && self.prefetch_error.is_none()
                    && self.remaining > 0
                    && let Poll::Ready(result) = self.poll_prefetch(cx)
                {
                    result?;
                }

                let available = &self.output_buf[self.output_pos..];
                let read_buf_remaining_before = buf.remaining();
                let output_remaining_before = available.len();
                let copy_len = available.len().min(buf.remaining());
                let copy_start = get_stage_timer_if_enabled(self.stage_metrics_enabled);
                buf.put_slice(&available[..copy_len]);
                self.output_pos += copy_len;
                if copy_len > 0
                    && let Some(copy_start) = copy_start
                {
                    rustfs_io_metrics::record_get_object_reader_copy(
                        self.metrics_path,
                        copy_len,
                        read_buf_remaining_before,
                        output_remaining_before,
                        copy_start.elapsed().as_secs_f64(),
                    );
                }
                if buf.remaining() == 0 {
                    return Poll::Ready(Ok(()));
                }
                continue;
            }

            self.recycle_drained_output_buf();

            if let Some(next_buf) = self.prefetched_bufs.pop_front() {
                rustfs_io_metrics::record_get_object_reader_buffer(self.metrics_path, GET_READER_BUFFER_OUTPUT, next_buf.len());
                self.output_buf = next_buf;
                self.output_pos = 0;
                continue;
            }

            if self.prefetch_error.is_some() && buf.filled().len() > filled_before_poll {
                return Poll::Ready(Ok(()));
            }
            if let Some(err) = self.prefetch_error.take() {
                return Poll::Ready(Err(err));
            }

            if self.remaining == 0 {
                return Poll::Ready(Ok(()));
            }

            if self.output_wait_started_at.is_none() {
                self.output_wait_started_at = get_stage_timer_if_enabled(self.stage_metrics_enabled);
            }
            let prefetch = match self.poll_prefetch(cx) {
                Poll::Ready(Err(err)) if buf.filled().len() > filled_before_poll => {
                    self.prefetch_error = Some(err);
                    return Poll::Ready(Ok(()));
                }
                Poll::Ready(result) => result,
                Poll::Pending if buf.filled().len() > filled_before_poll => return Poll::Ready(Ok(())),
                Poll::Pending => return Poll::Pending,
            };
            if self.stage_metrics_enabled
                && let Some(started_at) = self.output_wait_started_at.take()
            {
                rustfs_io_metrics::record_get_object_fill_waited_by_output(
                    self.metrics_path,
                    self.fill_policy.as_str(),
                    started_at.elapsed().as_secs_f64(),
                );
            }
            prefetch?;
        }
    }
}

pub(crate) struct SyncErasureDecodeReader<R> {
    inner: Mutex<R>,
    metrics_path: &'static str,
    stage_metrics_enabled: bool,
}

impl<R> SyncErasureDecodeReader<R> {
    #[allow(
        dead_code,
        reason = "default-metrics-path constructor used only by this file's tests (backlog#1823)"
    )]
    pub(crate) fn new(inner: R) -> Self {
        Self::new_with_metrics_path(inner, GET_OBJECT_PATH_CODEC_STREAMING)
    }

    pub(crate) fn new_with_metrics_path(inner: R, metrics_path: &'static str) -> Self {
        Self {
            inner: Mutex::new(inner),
            metrics_path,
            stage_metrics_enabled: rustfs_io_metrics::get_stage_metrics_enabled(),
        }
    }
}

impl<R> AsyncRead for SyncErasureDecodeReader<R>
where
    R: AsyncRead + Unpin + Send,
{
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let stage_metrics_enabled = self.stage_metrics_enabled;
        let lock_wait_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let mut inner = match self.inner.lock() {
            Ok(inner) => {
                record_get_stage_duration_if_enabled(self.metrics_path, GET_STAGE_OUTPUT_LOCK_WAIT, lock_wait_start);
                inner
            }
            Err(_) => {
                record_get_stage_duration_if_enabled(self.metrics_path, GET_STAGE_OUTPUT_LOCK_WAIT, lock_wait_start);
                return Poll::Ready(Err(io::Error::other("erasure decode reader lock poisoned")));
            }
        };
        let read_buf_remaining_before = stage_metrics_enabled.then(|| buf.remaining());
        let filled_before = stage_metrics_enabled.then(|| buf.filled().len());
        let poll_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let result = Pin::new(&mut *inner).poll_read(cx, buf);
        if let (Some(read_buf_remaining_before), Some(filled_before), Some(poll_start)) =
            (read_buf_remaining_before, filled_before, poll_start)
        {
            let poll_duration = poll_start.elapsed().as_secs_f64();
            let filled_bytes = buf.filled().len().saturating_sub(filled_before);
            let poll_outcome = match &result {
                Poll::Ready(Ok(())) if filled_bytes > 0 => GET_READER_POLL_READY_DATA,
                Poll::Ready(Ok(())) => GET_READER_POLL_READY_EMPTY,
                Poll::Ready(Err(_)) => GET_READER_POLL_READY_ERROR,
                Poll::Pending => GET_READER_POLL_PENDING,
            };
            rustfs_io_metrics::record_get_object_stage_duration(self.metrics_path, GET_STAGE_OUTPUT_POLL, poll_duration);
            rustfs_io_metrics::record_get_object_reader_poll(
                self.metrics_path,
                poll_outcome,
                read_buf_remaining_before,
                filled_bytes,
                poll_duration,
            );
        }
        result
    }
}

pub(crate) fn decode_stripe_into<E>(
    metrics_path: &'static str,
    stage_metrics_enabled: bool,
    engine: &E,
    workspace: &mut E::Workspace,
    state: &mut StripeReadState,
    remaining: usize,
    output: &mut Vec<u8>,
) -> io::Result<bool>
where
    E: ErasureDecodeEngine,
{
    output.clear();
    if state.is_empty() {
        return Ok(false);
    }
    if !state.can_decode() {
        if let Some(err) = state.parts_mut().1.iter_mut().find_map(|slot| match slot.take() {
            Some(DiskError::Io(err))
                if matches!(err.kind(), ErrorKind::InvalidData | ErrorKind::WouldBlock | ErrorKind::OutOfMemory) =>
            {
                Some(err)
            }
            other => {
                *slot = other;
                None
            }
        }) {
            return Err(err);
        }
        return Err(DiskError::ErasureReadQuorum.into());
    }

    let reconstruct_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    if state.data_shards_complete(engine.data_shards()) {
        // Surplus-parity verification and corrupt-shard localization are owned
        // once upstream by `ParallelReader::read_next_stripe` under the
        // foreground candidate budget (`MAX_LOCALIZE_CANDIDATES_FOREGROUND`),
        // so complete stripes emit directly without a second parity pass.
        rustfs_io_metrics::record_get_object_reconstruct_outcome(
            metrics_path,
            engine.engine_name(),
            GET_RECONSTRUCT_OUTCOME_SKIP_DATA_COMPLETE,
        );
        record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_RECONSTRUCT, reconstruct_stage_start);
        let emit_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        emit_data_shards_into(state, engine.data_shards(), engine.block_size(), remaining, output)?;
        record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_EMIT, emit_stage_start);
        return Ok(true);
    }

    // A part digest at EOF cannot verify a reconstructed stripe before emission.
    if state.integrity.is_none() && super::decode::is_lockstep_data_shards_only_explicitly_enabled() {
        super::erasure::require_reconstruction_surplus(state.available_shards(), engine.data_shards())?;
    }
    let reconstruct_outcome = match engine.reconstruct_into(state.shards_mut(), workspace) {
        Ok(outcome) => outcome,
        Err(err) => {
            record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_RECONSTRUCT, reconstruct_stage_start);
            return Err(err);
        }
    };
    rustfs_io_metrics::record_get_object_reconstruct_outcome(metrics_path, engine.engine_name(), reconstruct_outcome);
    record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_RECONSTRUCT, reconstruct_stage_start);
    state.verify_reconstructed_integrity()?;

    if state.shards_mut().len() < engine.data_shards() {
        return Err(io::Error::new(
            ErrorKind::UnexpectedEof,
            "decoded stripe has fewer shards than data shard count",
        ));
    }

    let emit_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    // A block emits at most `block_size` bytes; the shards also hold padding.
    let limit = engine.block_size().min(remaining);
    reserve_output_capacity(output, limit);
    for shard in state.shards_mut().iter().take(engine.data_shards()) {
        if output.len() >= limit {
            break;
        }
        let Some(shard) = shard else {
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "decoded stripe is missing a data shard"));
        };
        let copy_len = shard.len().min(limit - output.len());
        output.extend_from_slice(&shard[..copy_len]);
    }
    record_get_stage_duration_if_enabled(metrics_path, GET_STAGE_EMIT, emit_stage_start);

    Ok(true)
}

#[allow(dead_code, reason = "shard emission asserted by this file's tests (backlog#1823)")]
fn emit_data_shards(state: &StripeReadState, data_shards: usize, block_size: usize, remaining: usize) -> io::Result<Vec<u8>> {
    let mut output = Vec::new();
    emit_data_shards_into(state, data_shards, block_size, remaining, &mut output)?;
    Ok(output)
}

fn reserve_output_capacity(output: &mut Vec<u8>, target_capacity: usize) {
    if output.capacity() < target_capacity {
        output.reserve(target_capacity.saturating_sub(output.len()));
    }
}

fn emit_data_shards_into(
    state: &StripeReadState,
    data_shards: usize,
    block_size: usize,
    remaining: usize,
    output: &mut Vec<u8>,
) -> io::Result<()> {
    output.clear();
    // A block emits at most `block_size` bytes; the shards also hold padding.
    let limit = block_size.min(remaining);
    reserve_output_capacity(output, limit);
    for index in 0..data_shards {
        if output.len() >= limit {
            break;
        }
        let Some(shard) = state.data_bytes(index) else {
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "decoded stripe is missing a data shard"));
        };
        let copy_len = shard.len().min(limit - output.len());
        output.extend_from_slice(&shard[..copy_len]);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::erasure::codec::bridge::{
        CodecStreamingDecodeEngine, DecodeWorkspace, ErasureDecodeEngine, LegacyEcDecodeEngine, RustfsCodecDecodeEngine,
    };
    use crate::erasure::coding::decode::ParallelReader;
    use crate::erasure::coding::{BitrotReader, BitrotWriter, Erasure};
    use crate::set_disk::shard_source::StripeReadState;
    use rustfs_utils::HashAlgorithm;
    use std::collections::VecDeque;
    use std::future::{pending, poll_fn};
    use std::io::Cursor;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use temp_env::with_var;
    use tokio::io::AsyncReadExt;
    use tokio::sync::Notify;
    use tokio::task::yield_now;
    use tokio::time::{Duration, timeout};

    struct VecStripeSource {
        stripes: VecDeque<StripeReadState>,
        read_quorum: usize,
        read_count: Option<Arc<AtomicUsize>>,
    }

    struct RecordingStripeSource {
        stripes: VecDeque<StripeReadState>,
        read_quorum: usize,
        reads: usize,
        recycles: usize,
    }

    struct BlockingSource {
        started: Arc<Notify>,
        dropped: Arc<AtomicUsize>,
        read_quorum: usize,
    }

    struct BlockingSourceDropGuard {
        dropped: Arc<AtomicUsize>,
    }

    enum PollStep {
        Data(Vec<u8>),
        Empty,
        Error,
        Pending,
    }

    struct ScriptedAsyncReader {
        steps: VecDeque<PollStep>,
    }

    impl ScriptedAsyncReader {
        fn new(steps: Vec<PollStep>) -> Self {
            Self { steps: steps.into() }
        }
    }

    impl AsyncRead for ScriptedAsyncReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            match self.steps.pop_front() {
                Some(PollStep::Data(data)) => {
                    let copy_len = data.len().min(buf.remaining());
                    buf.put_slice(&data[..copy_len]);
                    Poll::Ready(Ok(()))
                }
                Some(PollStep::Empty) => Poll::Ready(Ok(())),
                Some(PollStep::Error) => Poll::Ready(Err(io::Error::other("scripted read failure"))),
                Some(PollStep::Pending) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                None => Poll::Ready(Ok(())),
            }
        }
    }

    impl Drop for BlockingSourceDropGuard {
        fn drop(&mut self) {
            self.dropped.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[async_trait::async_trait]
    impl ShardStripeSource for VecStripeSource {
        async fn read_next_stripe(&mut self) -> Box<StripeReadState> {
            if let Some(read_count) = &self.read_count {
                read_count.fetch_add(1, Ordering::SeqCst);
            }
            Box::new(
                self.stripes
                    .pop_front()
                    .unwrap_or_else(|| StripeReadState::from_parts(Vec::new(), Vec::new(), self.read_quorum)),
            )
        }
    }

    #[async_trait::async_trait]
    impl ShardStripeSource for RecordingStripeSource {
        async fn read_next_stripe(&mut self) -> Box<StripeReadState> {
            self.reads += 1;
            Box::new(
                self.stripes
                    .pop_front()
                    .unwrap_or_else(|| StripeReadState::from_parts(Vec::new(), Vec::new(), self.read_quorum)),
            )
        }

        fn recycle_stripe(&mut self, _state: Box<StripeReadState>) {
            self.recycles += 1;
        }
    }

    #[async_trait::async_trait]
    impl ShardStripeSource for BlockingSource {
        async fn read_next_stripe(&mut self) -> Box<StripeReadState> {
            let _guard = BlockingSourceDropGuard {
                dropped: Arc::clone(&self.dropped),
            };
            self.started.notify_one();
            pending::<()>().await;
            Box::new(StripeReadState::from_parts(Vec::new(), Vec::new(), self.read_quorum))
        }
    }

    #[derive(Clone)]
    struct NoopDecodeEngine {
        data_shards: usize,
        block_size: usize,
    }

    struct NoopDecodeWorkspace {
        shard_len: usize,
    }

    impl DecodeWorkspace for NoopDecodeWorkspace {
        fn shard_len(&self) -> usize {
            self.shard_len
        }
    }

    impl ErasureDecodeEngine for NoopDecodeEngine {
        type Workspace = NoopDecodeWorkspace;

        fn data_shards(&self) -> usize {
            self.data_shards
        }

        fn parity_shards(&self) -> usize {
            0
        }

        fn block_size(&self) -> usize {
            self.block_size
        }

        fn engine_name(&self) -> &'static str {
            "noop"
        }

        fn supports_progressive_decode(&self) -> bool {
            false
        }

        fn supports_aligned_shards(&self) -> bool {
            false
        }

        fn prepare_workspace(&self, shard_len: usize) -> io::Result<Self::Workspace> {
            Ok(NoopDecodeWorkspace { shard_len })
        }

        fn reconstruct_into<S: crate::erasure::codec::shard_buf::ShardBytes>(
            &self,
            _shards: &mut [Option<S>],
            _workspace: &mut Self::Workspace,
        ) -> io::Result<&'static str> {
            Ok("noop_called")
        }
    }

    /// Encodes `data` block by block, as a PUT does: one shard list per block.
    fn encode_stripes(erasure: &Erasure, data: &[u8]) -> Vec<Vec<Vec<u8>>> {
        data.chunks(erasure.block_size)
            .map(|block| {
                erasure
                    .encode_data(block)
                    .expect("test stripe should encode")
                    .into_iter()
                    .map(|shard| shard.to_vec())
                    .collect()
            })
            .collect()
    }

    fn source_from_stripes(stripes: &[Vec<Vec<u8>>], read_quorum: usize, missing_indexes: &[usize]) -> VecStripeSource {
        let stripes = stripes
            .iter()
            .map(|shards| {
                let shards = shards
                    .iter()
                    .enumerate()
                    .map(|(index, shard)| (!missing_indexes.contains(&index)).then(|| shard.clone()))
                    .collect();
                StripeReadState::from_parts(shards, Vec::new(), read_quorum)
            })
            .collect();

        VecStripeSource {
            stripes,
            read_quorum,
            read_count: None,
        }
    }

    fn source_from_data(erasure: &Erasure, data: &[u8], missing_indexes: &[usize]) -> VecStripeSource {
        source_from_stripes(&encode_stripes(erasure, data), erasure.data_shards, missing_indexes)
    }

    async fn decode_stripes<E>(
        engine: E,
        stripes: &[Vec<Vec<u8>>],
        read_quorum: usize,
        total_length: usize,
        missing_indexes: &[usize],
        fill_policy: FillPolicy,
    ) -> io::Result<Vec<u8>>
    where
        E: ErasureDecodeEngine + Clone + Send + Sync + 'static,
    {
        let source = source_from_stripes(stripes, read_quorum, missing_indexes);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            total_length,
            GET_OBJECT_PATH_CODEC_STREAMING,
            fill_policy,
        )?;
        let mut decoded = Vec::new();
        reader.read_to_end(&mut decoded).await?;
        Ok(decoded)
    }

    async fn decode_all_with_engine<E>(
        erasure: &Erasure,
        engine: E,
        data: &[u8],
        missing_indexes: &[usize],
    ) -> io::Result<Vec<u8>>
    where
        E: ErasureDecodeEngine + Clone + Send + Sync + 'static,
    {
        decode_all_with_engine_and_policy(erasure, engine, data, missing_indexes, FillPolicy::SingleInFlight).await
    }

    async fn decode_all_with_engine_and_policy<E>(
        erasure: &Erasure,
        engine: E,
        data: &[u8],
        missing_indexes: &[usize],
        fill_policy: FillPolicy,
    ) -> io::Result<Vec<u8>>
    where
        E: ErasureDecodeEngine + Clone + Send + Sync + 'static,
    {
        decode_stripes(
            engine,
            &encode_stripes(erasure, data),
            erasure.data_shards,
            data.len(),
            missing_indexes,
            fill_policy,
        )
        .await
    }

    async fn decode_all(erasure: Erasure, data: &[u8], missing_indexes: &[usize]) -> io::Result<Vec<u8>> {
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        decode_all_with_engine(&erasure, engine, data, missing_indexes).await
    }

    async fn bitrot_readers_from_encoded(
        erasure: &Erasure,
        data: &[u8],
        missing_indexes: &[usize],
        corrupt_indexes: &[usize],
        hash_algo: HashAlgorithm,
    ) -> Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> {
        let shard_size = erasure.shard_size();
        let mut readers = Vec::with_capacity(erasure.data_shards + erasure.parity_shards);
        for (index, shard) in erasure
            .encode_data(data)
            .expect("test stripe should encode")
            .into_iter()
            .enumerate()
        {
            if missing_indexes.contains(&index) {
                readers.push(None);
                continue;
            }

            let mut writer = BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone());
            writer.write(&shard).await.expect("test shard should write with bitrot hash");
            let mut encoded = writer.into_inner().into_inner();
            if corrupt_indexes.contains(&index) {
                let data_offset = hash_algo.size();
                if let Some(byte) = encoded.get_mut(data_offset) {
                    *byte ^= 0x80;
                }
            }
            readers.push(Some(BitrotReader::new(Cursor::new(encoded), shard_size, hash_algo.clone(), false)));
        }
        readers
    }

    #[test]
    fn fill_policy_defaults_to_dual_inflight() {
        with_var(ENV_RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT, None::<&str>, || {
            assert_eq!(FillPolicy::from_env(), FillPolicy::DualInFlight);
        });

        with_var(ENV_RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT, Some("2"), || {
            assert_eq!(FillPolicy::from_env(), FillPolicy::DualInFlight);
        });

        with_var(ENV_RUSTFS_GET_CODEC_STREAMING_MAX_INFLIGHT, Some("99"), || {
            assert_eq!(FillPolicy::from_env(), FillPolicy::SingleInFlight);
        });
    }

    #[test]
    fn fill_policy_production_cache_loads_once() {
        use std::cell::Cell;

        let loads = Cell::new(0);
        for _ in 0..3 {
            assert_eq!(
                FillPolicy::cached_core(|| {
                    loads.set(loads.get() + 1);
                    FillPolicy::DualInFlight
                }),
                FillPolicy::DualInFlight
            );
        }
        assert_eq!(loads.get(), 1, "the production fill policy must not re-read the environment per reader");
    }

    #[test]
    fn erasure_decode_reader_rejects_invalid_engine_shape() {
        let source = VecStripeSource {
            stripes: VecDeque::new(),
            read_quorum: 1,
            read_count: None,
        };
        let err = match ErasureDecodeReader::new(
            source,
            NoopDecodeEngine {
                data_shards: 0,
                block_size: 16,
            },
            1,
        ) {
            Ok(_) => panic!("zero data shard engine must be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::InvalidInput);

        let source = VecStripeSource {
            stripes: VecDeque::new(),
            read_quorum: 1,
            read_count: None,
        };
        let err = match ErasureDecodeReader::new_with_metrics_path(
            source,
            NoopDecodeEngine {
                data_shards: 1,
                block_size: 0,
            },
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
        ) {
            Ok(_) => panic!("zero block size engine must be rejected"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn erasure_decode_reader_reusable_buffer_bounds_and_missing_worker_parts_fail_closed() {
        let erasure = Erasure::new(2, 1, 16);
        let source = source_from_data(&erasure, b"fill worker missing fields", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");

        reader.push_reusable_output_buf(Vec::new());
        assert!(reader.reusable_output_bufs.is_empty());
        for _ in 0..reader.max_reusable_output_bufs() + 2 {
            reader.push_reusable_output_buf(Vec::with_capacity(8));
        }
        assert_eq!(reader.reusable_output_bufs.len(), reader.max_reusable_output_bufs());

        reader.source = None;
        let err = match reader.fill_worker_tx() {
            Ok(_) => panic!("missing source must fail closed"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);

        let source = source_from_data(&erasure, b"fill worker missing engine", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        reader.engine = None;
        let err = match reader.fill_worker_tx() {
            Ok(_) => panic!("missing engine must fail closed"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        assert!(reader.source.is_some());

        let source = source_from_data(&erasure, b"fill worker missing workspace", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        reader.workspace = None;
        let err = match reader.fill_worker_tx() {
            Ok(_) => panic!("missing workspace must fail closed"),
            Err(err) => err,
        };
        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        assert!(reader.source.is_some());
        assert!(reader.engine.is_some());
    }

    #[tokio::test]
    async fn erasure_decode_reader_poll_fill_result_rejects_cancelled_and_empty_fill() {
        let erasure = Erasure::new(2, 1, 16);
        let source = source_from_data(&erasure, b"cancelled fill", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let (_sender, receiver) = oneshot::channel();
        drop(_sender);
        reader.fill = Some(receiver);

        let err = poll_fn(|cx| reader.poll_fill_result(cx))
            .await
            .expect_err("cancelled fill result must fail");
        assert_eq!(err.kind(), ErrorKind::Other);

        let source = source_from_data(&erasure, b"empty fill", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let (sender, receiver) = oneshot::channel();
        assert!(
            sender
                .send(FillResult {
                    result: Ok(Some(Vec::new())),
                    queued_buffers: VecDeque::new(),
                    reusable_buffers: Vec::new(),
                    deferred_error: None,
                })
                .is_ok(),
            "test fill result should send"
        );
        reader.fill = Some(receiver);

        let err = poll_fn(|cx| reader.poll_fill_result(cx))
            .await
            .expect_err("empty buffer with remaining bytes must fail");
        assert_eq!(err.kind(), ErrorKind::Other);
    }

    #[tokio::test]
    async fn erasure_decode_reader_poll_fill_result_fails_when_request_queue_is_full() {
        let erasure = Erasure::new(2, 1, 16);
        let source = source_from_data(&erasure, b"queue full", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let (tx, rx) = mpsc::channel(1);
        let (response, _receiver) = oneshot::channel();
        assert!(
            tx.try_send(FillRequest {
                remaining: 1,
                reusable_buffers: Vec::new(),
                response,
            })
            .is_ok(),
            "test fill request should occupy the bounded queue"
        );
        reader.worker = Some(FillWorker {
            tx,
            task: tokio::spawn(async move {
                pending::<()>().await;
                drop(rx);
            }),
        });
        reader.reusable_output_bufs.push(Vec::with_capacity(8));

        let err = poll_fn(|cx| reader.poll_fill_result(cx))
            .await
            .expect_err("full fill request queue must fail closed");

        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        assert_eq!(reader.reusable_output_bufs.len(), 1);
    }

    #[tokio::test]
    async fn erasure_decode_reader_prefetch_queues_fill_when_output_is_not_drained() {
        let erasure = Erasure::new(2, 1, 16);
        let source = source_from_data(&erasure, b"queued prefetch", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            4,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::DualInFlight,
        )
        .expect("reader should be constructed");
        let (sender, receiver) = oneshot::channel();
        assert!(
            sender
                .send(FillResult {
                    result: Ok(Some(vec![3, 5, 8])),
                    queued_buffers: VecDeque::new(),
                    reusable_buffers: Vec::new(),
                    deferred_error: None,
                })
                .is_ok(),
            "ready fill result should send"
        );
        reader.fill = Some(receiver);
        reader.output_buf = vec![1, 2];
        reader.output_pos = 1;

        poll_fn(|cx| reader.poll_prefetch(cx))
            .await
            .expect("ready prefetch should be queued while output remains");

        assert_eq!(reader.output_buf, vec![1, 2]);
        assert_eq!(reader.output_pos, 1);
        assert_eq!(reader.prefetched_bufs.pop_front(), Some(vec![3, 5, 8]));

        reader.prefetched_bufs.push_back(vec![3, 5, 8]);
        reader.output_pos = reader.output_buf.len();
        let mut output = [0u8; 3];
        reader
            .read_exact(&mut output)
            .await
            .expect("queued prefetch should become reader output after the old buffer drains");
        assert_eq!(output, [3, 5, 8]);
    }

    #[tokio::test]
    async fn erasure_decode_reader_prefetch_defers_error_until_output_drains() {
        let erasure = Erasure::new(2, 1, 16);
        let source = source_from_data(&erasure, b"deferred prefetch error", &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            4,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::DualInFlight,
        )
        .expect("reader should be constructed");
        let (sender, receiver) = oneshot::channel();
        assert!(
            sender
                .send(FillResult {
                    result: Err(io::Error::new(ErrorKind::UnexpectedEof, "deferred fill error")),
                    queued_buffers: VecDeque::new(),
                    reusable_buffers: Vec::new(),
                    deferred_error: None,
                })
                .is_ok(),
            "ready fill error should send"
        );
        reader.fill = Some(receiver);
        reader.output_buf = vec![1, 2];
        reader.output_pos = 1;

        poll_fn(|cx| reader.poll_prefetch(cx))
            .await
            .expect("prefetch error should be deferred while output remains");

        assert_eq!(
            reader
                .prefetch_error
                .as_ref()
                .expect("prefetch error should be retained")
                .kind(),
            ErrorKind::UnexpectedEof
        );
    }

    #[test]
    fn noop_decode_engine_test_methods_report_static_shape() {
        let engine = NoopDecodeEngine {
            data_shards: 3,
            block_size: 96,
        };
        let workspace = engine.prepare_workspace(32).expect("workspace should be created");

        assert_eq!(workspace.shard_len(), 32);
        assert_eq!(engine.parity_shards(), 0);
        assert!(!engine.supports_progressive_decode());
        assert!(!engine.supports_aligned_shards());
    }

    #[test]
    #[serial_test::serial]
    fn erasure_decode_reader_caches_stage_metrics_enabled_at_construction() {
        let erasure = Erasure::new(4, 2, 32);
        let data = b"metrics switch cache";

        rustfs_io_metrics::set_get_stage_metrics_enabled(false);
        let source = source_from_data(&erasure, data, &[]);
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        assert!(!reader.stage_metrics_enabled);

        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        let source = source_from_data(&erasure, data, &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        assert!(reader.stage_metrics_enabled);

        rustfs_io_metrics::set_get_stage_metrics_enabled(false);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn erasure_decode_reader_records_metrics_while_copying_output() {
        let erasure = Erasure::new(4, 2, 16);
        let data = (0..48u8).collect::<Vec<_>>();
        let read_count = Arc::new(AtomicUsize::new(0));
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);

        let mut source = source_from_data(&erasure, &data, &[]);
        source.read_count = Some(Arc::clone(&read_count));
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::DualInFlight,
        )
        .expect("reader should be constructed");
        assert!(reader.stage_metrics_enabled);

        let mut first = [0u8; 1];
        let read = reader
            .read(&mut first)
            .await
            .expect("metrics-enabled reader should produce first byte");
        timeout(Duration::from_secs(1), async {
            while read_count.load(Ordering::SeqCst) < 3 {
                yield_now().await;
            }
        })
        .await
        .expect("metrics-enabled dual inflight reader should prefetch future stripes");

        rustfs_io_metrics::set_get_stage_metrics_enabled(false);
        assert_eq!(read, 1);
        assert_eq!(first[0], data[0]);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn sync_erasure_decode_reader_records_metric_poll_outcomes() {
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        let mut reader = SyncErasureDecodeReader::new_with_metrics_path(
            ScriptedAsyncReader::new(vec![
                PollStep::Pending,
                PollStep::Data(vec![3, 5]),
                PollStep::Empty,
                PollStep::Error,
            ]),
            GET_OBJECT_PATH_CODEC_STREAMING,
        );
        assert!(reader.stage_metrics_enabled);
        let mut output = [0u8; 4];

        let read = reader
            .read(&mut output)
            .await
            .expect("pending reader should wake and then return data");
        assert_eq!(read, 2);
        assert_eq!(&output[..read], &[3, 5]);

        let read = reader.read(&mut output).await.expect("empty ready poll should return EOF");
        assert_eq!(read, 0);

        let err = reader
            .read(&mut output)
            .await
            .expect_err("scripted read error should surface");
        assert_eq!(err.kind(), ErrorKind::Other);
        rustfs_io_metrics::set_get_stage_metrics_enabled(false);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn sync_erasure_decode_reader_fails_closed_on_poisoned_lock() {
        let mut reader = SyncErasureDecodeReader::new(Cursor::new(vec![1u8]));
        let previous_hook = std::panic::take_hook();
        std::panic::set_hook(Box::new(|_| {}));
        let poison_result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = reader.inner.lock().expect("lock should be acquired before poison");
            panic!("poison sync reader lock");
        }));
        std::panic::set_hook(previous_hook);
        assert!(poison_result.is_err(), "test setup should poison the reader lock");
        let mut output = [0u8; 1];

        let err = reader
            .read(&mut output)
            .await
            .expect_err("poisoned sync reader lock must fail closed");

        assert_eq!(err.kind(), ErrorKind::Other);
        assert!(err.to_string().contains("lock poisoned"));
    }

    #[tokio::test]
    async fn erasure_decode_reader_reads_single_stripe() {
        let erasure = Erasure::new(4, 2, 64);
        let data = b"single stripe decode reader output";

        let decoded = decode_all(erasure, data, &[])
            .await
            .expect("single stripe reader should decode");

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_reads_multiple_stripes() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..150u16).map(|value| value.to_le_bytes()[0]).collect::<Vec<_>>();

        let decoded = decode_all(erasure, &data, &[])
            .await
            .expect("multi stripe reader should decode");

        assert_eq!(decoded, data);
    }

    /// The pattern repeats every 251 bytes, so a block shifted by shard padding
    /// cannot match the expected bytes by accident.
    fn object_bytes(len: usize) -> Vec<u8> {
        (0..len)
            .map(|index| u8::try_from(index % 251).expect("a value below 251 fits in u8"))
            .collect()
    }

    fn lengths_around_block_edges(block_size: usize) -> Vec<usize> {
        let mut lengths = vec![1, block_size, block_size + 1, 2 * block_size, 3 * block_size - 1];
        lengths.sort_unstable();
        lengths.dedup();
        lengths
    }

    /// Healthy, one data shard, one parity shard, and the most loss the parity
    /// allows (the first `parity_shards` slots).
    fn missing_shard_cases(data_shards: usize, parity_shards: usize) -> Vec<Vec<usize>> {
        let mut cases = vec![Vec::new()];
        if parity_shards > 0 {
            for case in [vec![0], vec![data_shards], (0..parity_shards).collect()] {
                if !cases.contains(&case) {
                    cases.push(case);
                }
            }
        }
        cases
    }

    /// Describes how `decoded` differs from `expected`, or `None` when they match.
    fn byte_mismatch(decoded: &io::Result<Vec<u8>>, expected: &[u8]) -> Option<String> {
        let decoded = match decoded {
            Ok(decoded) => decoded,
            Err(error) => return Some(format!("error: {error}")),
        };
        if let Some(offset) = decoded.iter().zip(expected).position(|(left, right)| left != right) {
            return Some(format!("first wrong byte at offset {offset} of {}", expected.len()));
        }
        (decoded.len() != expected.len()).then(|| format!("length {} instead of {}", decoded.len(), expected.len()))
    }

    /// Decode engines whose Reed-Solomon code matches the erasure format. The
    /// rustfs engine implements only the modern (`galois_8`) code, so it does
    /// not decode legacy-format parity.
    fn decode_engines(erasure: &Erasure) -> Vec<(&'static str, CodecStreamingDecodeEngine)> {
        let mut engines = vec![("legacy", CodecStreamingDecodeEngine::legacy(erasure.clone()))];
        if !erasure.uses_legacy_codec() {
            engines.push((
                "rustfs",
                CodecStreamingDecodeEngine::rustfs(erasure).expect("rustfs engine should be created"),
            ));
        }
        engines
    }

    /// Decodes every small geometry of one shard-size format and fails with all
    /// cases whose output differs from the stored bytes. The block sizes give
    /// no padding (`8 * data_shards`) or, with `8 * data_shards ± 1`, up to
    /// `data_shards - 1` bytes of shard padding in the modern format and up to
    /// `2 * data_shards - 1` bytes in the legacy format (#10777).
    async fn assert_small_geometries_return_stored_bytes(uses_legacy: bool) {
        let mut failures = Vec::new();
        let mut checked = 0usize;
        for data_shards in 1..=16usize {
            for parity_shards in [0usize, 1, 2] {
                for block_size in [8 * data_shards, 8 * data_shards - 1, 8 * data_shards + 1] {
                    let erasure = Erasure::new_with_options(data_shards, parity_shards, block_size, uses_legacy);
                    let engines = decode_engines(&erasure);
                    for (len_index, len) in lengths_around_block_edges(block_size).into_iter().enumerate() {
                        let data = object_bytes(len);
                        let stripes = encode_stripes(&erasure, &data);
                        for (missing_index, missing) in missing_shard_cases(data_shards, parity_shards).into_iter().enumerate() {
                            // Alternate the fill policy across lengths to bound the
                            // run time; every missing-shard case of a geometry still
                            // runs with both policies.
                            let policy = if (len_index + missing_index) % 2 == 0 {
                                FillPolicy::SingleInFlight
                            } else {
                                FillPolicy::DualInFlight
                            };
                            for (engine_name, engine) in &engines {
                                checked += 1;
                                let decoded = decode_stripes(engine.clone(), &stripes, data_shards, len, &missing, policy).await;
                                if let Some(mismatch) = byte_mismatch(&decoded, &data) {
                                    failures.push(format!(
                                        "EC {data_shards}+{parity_shards}, block {block_size}, len {len}, missing {missing:?}, \
                                         {policy:?}, {engine_name} engine: {mismatch}"
                                    ));
                                }
                            }
                        }
                    }
                }
            }
        }
        assert!(
            failures.is_empty(),
            "legacy format {uses_legacy}: {} of {checked} decodes did not return the stored bytes; first 20:\n{}",
            failures.len(),
            failures.iter().take(20).cloned().collect::<Vec<_>>().join("\n")
        );
    }

    #[tokio::test]
    async fn erasure_decode_reader_returns_stored_bytes_for_small_geometries() {
        assert_small_geometries_return_stored_bytes(false).await;
    }

    #[tokio::test]
    async fn erasure_decode_reader_returns_stored_bytes_for_small_legacy_format_geometries() {
        assert_small_geometries_return_stored_bytes(true).await;
    }

    #[tokio::test]
    async fn erasure_decode_reader_returns_stored_bytes_for_issue_10777_geometry() {
        // EC 12+4 with 1 MiB blocks: 12 data shards of 87,382 bytes carry each
        // block, so every full block has 8 bytes of padding.
        let erasure = Erasure::new(12, 4, 1024 * 1024);
        let data = object_bytes(4 * 1024 * 1024 + 127);
        let stripes = encode_stripes(&erasure, &data);
        for missing in [vec![], vec![0], (0..4).collect::<Vec<_>>()] {
            for policy in [FillPolicy::SingleInFlight, FillPolicy::DualInFlight] {
                for (engine_name, engine) in decode_engines(&erasure) {
                    let decoded = decode_stripes(engine, &stripes, erasure.data_shards, data.len(), &missing, policy).await;
                    if let Some(mismatch) = byte_mismatch(&decoded, &data) {
                        panic!("{engine_name} engine, missing {missing:?}, {policy:?}: {mismatch}");
                    }
                }
            }
        }
    }

    proptest::proptest! {
        #![proptest_config(proptest::prelude::ProptestConfig::with_cases(48))]

        #[test]
        fn erasure_decode_reader_returns_stored_bytes_for_random_geometries(
            data_shards in 1usize..=16,
            parity_shards in 0usize..=4,
            uses_legacy in proptest::bool::ANY,
            block_size in 1usize..=4096,
            full_blocks in 0usize..4,
            tail in 1usize..=4096,
            missing_draws in proptest::collection::vec(0usize..20, 0..=4),
        ) {
            let erasure = Erasure::new_with_options(data_shards, parity_shards, block_size, uses_legacy);
            let len = full_blocks * block_size + tail.min(block_size);
            let data = object_bytes(len);
            let stripes = encode_stripes(&erasure, &data);
            let mut missing = Vec::new();
            for draw in missing_draws {
                let index = draw % (data_shards + parity_shards);
                if missing.len() < parity_shards && !missing.contains(&index) {
                    missing.push(index);
                }
            }
            let runtime = tokio::runtime::Builder::new_current_thread().build().expect("test runtime should start");
            for policy in [FillPolicy::SingleInFlight, FillPolicy::DualInFlight] {
                for (engine_name, engine) in decode_engines(&erasure) {
                    let decoded = runtime.block_on(decode_stripes(engine, &stripes, data_shards, len, &missing, policy));
                    let mismatch = byte_mismatch(&decoded, &data);
                    proptest::prop_assert!(
                        mismatch.is_none(),
                        "EC {}+{}, legacy format {}, block {}, len {}, missing {:?}, {:?}, {} engine: {:?}",
                        data_shards, parity_shards, uses_legacy, block_size, len, missing, policy, engine_name, mismatch
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn erasure_decode_reader_trims_shard_padding_from_each_block() {
        // Three 6-byte shards carry each 16-byte block, so every full block
        // has 2 padding bytes that must not reach the output (#10777).
        let erasure = Erasure::new(3, 1, 16);
        let object = (0..50u8).collect::<Vec<_>>();
        let missing_cases: [&[usize]; 2] = [&[], &[1]];
        for len in [1, 15, 16, 17, 48, 50] {
            let data = &object[..len];
            for missing in missing_cases {
                for policy in [FillPolicy::SingleInFlight, FillPolicy::DualInFlight] {
                    let legacy = LegacyEcDecodeEngine::new(erasure.clone());
                    let decoded = decode_all_with_engine_and_policy(&erasure, legacy, data, missing, policy)
                        .await
                        .expect("legacy engine should decode a padded multi-block object");
                    assert_eq!(decoded, data, "legacy engine, len {len}, missing {missing:?}, {policy:?}");

                    let rustfs = RustfsCodecDecodeEngine::new(&erasure).expect("engine should be created");
                    let decoded = decode_all_with_engine_and_policy(&erasure, rustfs, data, missing, policy)
                        .await
                        .expect("rustfs engine should decode a padded multi-block object");
                    assert_eq!(decoded, data, "rustfs engine, len {len}, missing {missing:?}, {policy:?}");
                }
            }
        }
    }

    #[tokio::test]
    async fn single_inflight_reader_reads_full_body_without_lookahead() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..96u8).collect::<Vec<_>>();
        let read_count = Arc::new(AtomicUsize::new(0));
        let mut source = source_from_data(&erasure, &data, &[]);
        source.read_count = Some(Arc::clone(&read_count));
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_single_inflight_with_metrics_path(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
        )
        .expect("single-inflight reader should be constructed");
        let mut decoded = Vec::new();

        reader
            .read_to_end(&mut decoded)
            .await
            .expect("single-inflight reader should decode the complete body");

        assert_eq!(decoded, data);
        assert_eq!(
            read_count.load(Ordering::SeqCst),
            3,
            "single-inflight must not read ahead after the final stripe"
        );
    }

    #[tokio::test]
    async fn single_inflight_reader_preserves_partial_reads() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..83u8).collect::<Vec<_>>();
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut reader = ErasureDecodeReader::new_single_inflight_with_metrics_path(
            source_from_data(&erasure, &data, &[]),
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
        )
        .expect("single-inflight reader should be constructed");
        let mut decoded = Vec::with_capacity(data.len());
        let mut chunk = [0u8; 3];

        loop {
            let read = reader.read(&mut chunk).await.expect("partial read should succeed");
            if read == 0 {
                break;
            }
            decoded.extend_from_slice(&chunk[..read]);
        }

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn single_inflight_reader_does_not_prefetch_before_output_is_drained() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..96u8).collect::<Vec<_>>();
        let read_count = Arc::new(AtomicUsize::new(0));
        let mut source = source_from_data(&erasure, &data, &[]);
        source.read_count = Some(Arc::clone(&read_count));
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_single_inflight_with_metrics_path(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
        )
        .expect("single-inflight reader should be constructed");
        let mut first = [0u8; 3];

        reader
            .read_exact(&mut first)
            .await
            .expect("first partial read should succeed");

        assert_eq!(
            read_count.load(Ordering::SeqCst),
            1,
            "single-inflight must not prefetch while output remains"
        );
        assert_eq!(&first, &data[..3]);
    }

    #[tokio::test]
    async fn single_inflight_reader_reconstructs_degraded_body() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..97u16).map(|value| value as u8).collect::<Vec<_>>();
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut reader = ErasureDecodeReader::new_single_inflight_with_metrics_path(
            source_from_data(&erasure, &data, &[1]),
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
        )
        .expect("single-inflight reader should be constructed");
        let mut decoded = Vec::new();

        reader
            .read_to_end(&mut decoded)
            .await
            .expect("a readable degraded stripe should be reconstructed");

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn single_inflight_reader_surfaces_error_after_buffered_body() {
        let erasure = Erasure::new(4, 2, 32);
        let first_stripe = (0..32u8).collect::<Vec<_>>();
        let first_state = source_from_data(&erasure, &first_stripe, &[])
            .stripes
            .pop_front()
            .expect("first stripe should exist");
        let source = VecStripeSource {
            stripes: VecDeque::from([
                first_state,
                StripeReadState::from_parts(Vec::new(), Vec::new(), erasure.data_shards),
            ]),
            read_quorum: erasure.data_shards,
            read_count: None,
        };
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_single_inflight_with_metrics_path(
            source,
            engine,
            first_stripe.len() + 1,
            GET_OBJECT_PATH_CODEC_STREAMING,
        )
        .expect("single-inflight reader should be constructed");
        let mut decoded = Vec::new();

        let error = reader
            .read_to_end(&mut decoded)
            .await
            .expect_err("short source error should be returned after buffered bytes");

        assert_eq!(error.kind(), ErrorKind::Other);
        assert_eq!(decoded, first_stripe);
    }

    #[tokio::test]
    async fn erasure_decode_reader_stops_at_eof_for_empty_object() {
        let erasure = Erasure::new(4, 2, 32);
        let source = source_from_data(&erasure, &[], &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            0,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("empty reader should be constructed");
        let mut decoded = Vec::new();

        let read = reader
            .read_to_end(&mut decoded)
            .await
            .expect("empty reader should finish without reading stripes");

        assert_eq!(read, 0);
        assert!(decoded.is_empty());
    }

    #[tokio::test]
    async fn erasure_decode_reader_reconstructs_missing_data_shard() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..120u16)
            .map(|value| value.wrapping_mul(17).to_le_bytes()[0])
            .collect::<Vec<_>>();

        let decoded = decode_all(erasure, &data, &[1])
            .await
            .expect("reader should reconstruct one missing data shard");

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_dual_inflight_prefetches_an_extra_stripe() {
        let erasure = Erasure::new(4, 2, 16);
        let data = (0..48u8).collect::<Vec<_>>();
        let read_count = Arc::new(AtomicUsize::new(0));
        let mut source = source_from_data(&erasure, &data, &[]);
        source.read_count = Some(Arc::clone(&read_count));
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::DualInFlight,
        )
        .expect("reader should be constructed");
        let mut first_read = [0u8; 1];

        let read = reader.read(&mut first_read).await.expect("first read should succeed");

        assert_eq!(read, 1);
        timeout(Duration::from_secs(1), async {
            while read_count.load(Ordering::SeqCst) < 3 {
                yield_now().await;
            }
        })
        .await
        .expect("dual inflight policy should prefetch two future stripes before current output drains");
    }

    #[tokio::test]
    async fn erasure_decode_reader_dual_inflight_preserves_stripe_order_when_prefetch_completes_before_output_drains() {
        let erasure = Erasure::new(4, 2, 16);
        let data = (0..96u8).collect::<Vec<_>>();
        let read_count = Arc::new(AtomicUsize::new(0));
        let mut source = source_from_data(&erasure, &data, &[]);
        source.read_count = Some(Arc::clone(&read_count));
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::DualInFlight,
        )
        .expect("reader should be constructed");

        let mut decoded = Vec::with_capacity(data.len());
        let mut chunk = [0u8; 5];
        loop {
            let n = reader.read(&mut chunk).await.expect("chunk read should succeed");
            if n == 0 {
                break;
            }
            decoded.extend_from_slice(&chunk[..n]);
            // Yield between partial reads so the DualInFlight worker completes
            // a 2-stripe fill (primary + queued_buffers) while output_buf still
            // has unconsumed bytes.
            for _ in 0..4 {
                yield_now().await;
            }
        }

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_dual_inflight_reads_multi_block_object_to_end() {
        // Regression for the byte-accounting bug: under DualInFlight each fill
        // delivers a main stripe plus a queued stripe, but only the main stripe
        // used to decrement `remaining`. A fully delivered multi-block object then
        // terminated with LessData. With three 32-byte stripes (96 bytes total)
        // the queued-stripe bytes must be accounted for so read_to_end succeeds.
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..96u8).collect::<Vec<_>>();
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let decoded = decode_all_with_engine_and_policy(&erasure, engine, &data, &[], FillPolicy::DualInFlight)
            .await
            .expect("dual inflight read_to_end should succeed for a multi-block object");
        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_dual_inflight_trims_non_block_aligned_tail() {
        // Regression companion: a non-block-aligned object (100 bytes, block_size
        // 32) must decode to exactly its real length under DualInFlight with no
        // trailing erasure padding. An inflated `remaining` would both fail with
        // LessData and let the final partial stripe emit padded output.
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..100u8).collect::<Vec<_>>();
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let decoded = decode_all_with_engine_and_policy(&erasure, engine, &data, &[], FillPolicy::DualInFlight)
            .await
            .expect("dual inflight read_to_end should succeed for a non-aligned object");
        assert_eq!(decoded.len(), 100);
        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_fill_policies_produce_identical_output() {
        // Policy-parameterized comparison: SingleInFlight and DualInFlight must
        // decode the same multi-stripe object to byte-identical output. This locks
        // the byte-accounting fix against future policy changes.
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..96u8).collect::<Vec<_>>();

        let single = decode_all_with_engine_and_policy(
            &erasure,
            LegacyEcDecodeEngine::new(erasure.clone()),
            &data,
            &[],
            FillPolicy::SingleInFlight,
        )
        .await
        .expect("single inflight decode should succeed");

        let dual = decode_all_with_engine_and_policy(
            &erasure,
            LegacyEcDecodeEngine::new(erasure.clone()),
            &data,
            &[],
            FillPolicy::DualInFlight,
        )
        .await
        .expect("dual inflight decode should succeed");

        assert_eq!(single, data);
        assert_eq!(single, dual);
    }

    #[tokio::test]
    async fn erasure_decode_reader_reports_ready_fill_error_after_returning_copied_bytes() {
        let erasure = Erasure::new(2, 1, 16);
        let mut reader = ErasureDecodeReader::new_single_inflight_with_metrics_path(
            source_from_data(&erasure, b"last", &[]),
            LegacyEcDecodeEngine::new(erasure),
            4,
            GET_OBJECT_PATH_CODEC_STREAMING,
        )
        .expect("build streaming reader");
        let (tx, rx) = oneshot::channel();
        assert!(
            tx.send(FillResult {
                result: Err(io::Error::new(ErrorKind::InvalidData, "inconsistent read source shards")),
                queued_buffers: VecDeque::new(),
                reusable_buffers: Vec::new(),
                deferred_error: None,
            })
            .is_ok()
        );
        reader.fill = Some(rx);
        reader.output_buf = vec![1, 2];
        let mut buf = [0; 8];
        assert_eq!(reader.read(&mut buf).await.expect("return buffered prefix"), 2);
        assert_eq!(buf[..2], [1, 2]);
        assert_eq!(
            reader.read(&mut buf).await.expect_err("report the fill error").kind(),
            ErrorKind::InvalidData
        );
    }

    #[tokio::test]
    async fn codec_streaming_checks_full_part_digest_only_at_exact_quorum() {
        let erasure = Erasure::new(2, 1, 16);
        let data = (0..55u8).collect::<Vec<_>>();
        let digest = rustfs_utils::hash::FastMd5::digest(&data);
        for policy in [FillPolicy::SingleInFlight, FillPolicy::DualInFlight] {
            for (lost, expected, reject) in [
                (None, [0; 16], false),
                (Some((0usize, 0usize)), [0; 16], true),
                (Some((1, 0)), digest, false),
                (Some((1, 0)), xxhash_rust::xxh3::xxh3_128(&data).to_be_bytes(), false),
                (Some((1, 0)), [0; 16], true),
                (Some((3, 0)), digest, false),
                (Some((3, 2)), [0; 16], true),
            ] {
                let mut source = source_from_data(&erasure, &data, &[]);
                if let Some((stripe, shard)) = lost {
                    source.stripes[stripe].shards_mut()[shard] = None;
                }
                let mut reader = ErasureDecodeReader::new_with_fill_policy(
                    source,
                    LegacyEcDecodeEngine::new(erasure.clone()),
                    data.len(),
                    GET_OBJECT_PATH_CODEC_STREAMING,
                    policy,
                )
                .expect("build streaming reader")
                .with_part_digest(Some(expected));
                let mut output = Vec::with_capacity(128);
                let result = reader.read_to_end(&mut output).await;
                if reject {
                    assert_eq!(result.expect_err("mismatched exact-quorum part").kind(), ErrorKind::InvalidData);
                    assert!(output.len() < data.len(), "withhold the final stripe on mismatch");
                } else {
                    assert_eq!(result.expect("verified or surplus read"), data.len());
                    assert_eq!(output, data);
                }
            }
        }
    }

    #[test]
    fn part_verification_defers_healthy_surplus_stripes_without_hashing() {
        let data: Vec<u8> = (0..1200u32).map(|index| (index % 251) as u8).collect();
        let chunks = data.chunks(300).collect::<Vec<_>>();
        assert_eq!(chunks.len(), 4);
        let expected = rustfs_utils::hash::FastMd5::digest(&data);
        let mut verification = PartVerification::with_replay_limit(expected, 1024);
        for (index, chunk) in chunks.iter().enumerate() {
            verification.observe(chunk, index + 1 == chunks.len());
        }
        assert_eq!(verification.hashed_bytes, 0, "healthy surplus stripes must not be hashed");
        assert!(verification.replay.is_empty(), "the deferred window is released at the final stripe");
        let mut wrong = PartVerification::with_replay_limit([0; 16], 1024);
        for (index, chunk) in chunks.iter().enumerate() {
            wrong.observe(chunk, index + 1 == chunks.len());
        }
        assert_eq!(wrong.hashed_bytes, 0);
        assert!(!wrong.verified());
    }

    #[test]
    fn part_verification_flushes_deferred_prefix_on_late_exact_quorum() {
        let data: Vec<u8> = (0..1200u32).map(|index| (index % 251) as u8).collect();
        let chunks = data.chunks(300).collect::<Vec<_>>();
        let expected = rustfs_utils::hash::FastMd5::digest(&data);
        let mut verification = PartVerification::with_replay_limit(expected, 1024);
        for chunk in &chunks[..3] {
            verification.observe(chunk, false);
        }
        assert_eq!(verification.hashed_bytes, 0);
        assert_eq!(verification.replay_bytes, 900);
        verification.exact_quorum = true;
        verification.observe(chunks[3], true);
        assert_eq!(verification.hashed_bytes, data.len(), "every logical byte is hashed once, in order");
        assert!(verification.verified());
        assert!(verification.replay.is_empty() && verification.replay_bytes == 0);
    }

    #[test]
    fn part_verification_replay_limit_is_bounded_share_of_read_budget() {
        assert_eq!(replay_limit_for_read_budget(256 * 1024 * 1024), MAX_PART_VERIFICATION_REPLAY_BYTES);
        assert_eq!(replay_limit_for_read_budget(64 * 1024 * 1024), 4 * 1024 * 1024);
        assert_eq!(replay_limit_for_read_budget(1024), 64);
        assert_eq!(replay_limit_for_read_budget(0), 0);
    }

    #[test]
    fn part_verification_evicts_before_reserving_the_new_stripe() {
        let data: Vec<u8> = (0..1200u32).map(|index| (index % 251) as u8).collect();
        let chunks = data.chunks(300).collect::<Vec<_>>();
        let expected = rustfs_utils::hash::FastMd5::digest(&data);
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(1024);
        let mut verification = PartVerification::with_replay_limit_and_budget(expected, 1024, Arc::clone(&budget));
        for chunk in &chunks[..3] {
            verification.observe(chunk, false);
        }
        assert_eq!(verification.replay_bytes, 900);
        assert_eq!(budget.in_flight_bytes(), 900);

        // A 300-byte stripe does not fit alongside the 900-byte replay window.
        // The oldest stripe must be evicted and released before try_reserve(300),
        // otherwise a window equal to the budget self-fails and switches eager.
        verification.observe(chunks[3], false);
        assert!(!verification.eager_hash);
        assert_eq!(verification.hashed_bytes, 300);
        assert_eq!(verification.replay_bytes, 900);
        assert_eq!(budget.in_flight_bytes(), 900);
    }

    #[test]
    fn part_verification_with_replay_verifier_skips_healthy_copies_and_hashing() {
        let data: Vec<u8> = (0..1200u32).map(|index| (index % 251) as u8).collect();
        let chunks = data.chunks(300).collect::<Vec<_>>();
        let expected = rustfs_utils::hash::FastMd5::digest(&data);
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(1024);
        let mut verification =
            PartVerification::with_replay_limit_and_budget(expected, 1024, Arc::clone(&budget)).with_replay_verifier(true);
        for chunk in &chunks[..3] {
            verification.observe(chunk, false);
        }
        assert_eq!(verification.hashed_bytes, 0);
        assert_eq!(verification.replay_bytes, 0);
        assert_eq!(verification.owned_replay_bytes, 0);
        assert_eq!(budget.in_flight_bytes(), 0);
        assert_eq!(verification.emitted_bytes, 900);
        verification.exact_quorum = true;
        assert_eq!(verification.prefix_replay_len(), Some(900));

        let mut replayed = crate::erasure::coding::erasure::LegacyPartDigest::default();
        replayed.update(&data[..900]);
        verification.apply_prefix_replay(replayed, chunks[3]);
        assert!(verification.verified());
        assert_eq!(verification.hashed_bytes, 300, "only the exact-quorum tail is hashed after replay");
    }

    #[test]
    fn part_verification_retains_zero_copy_views_without_extra_read_budget() {
        let data: Vec<u8> = (0..1200u32).map(|index| (index % 251) as u8).collect();
        let chunks = data.chunks(300).collect::<Vec<_>>();
        let expected = rustfs_utils::hash::FastMd5::digest(&data);
        let budget = crate::set_disk::read_budget::InFlightReadBudget::with_limit(1024);
        let mut verification = PartVerification::with_replay_limit_and_budget(expected, 600, Arc::clone(&budget));
        let views = chunks.iter().map(|chunk| Bytes::copy_from_slice(chunk)).collect::<Vec<_>>();
        for (index, chunk) in chunks[..3].iter().enumerate() {
            let shared = std::slice::from_ref(&views[index]);
            verification.observe_with_views(chunk, Some(shared), false);
        }
        assert_eq!(verification.hashed_bytes, 0, "zero-copy shared stripes must not be hashed while healthy");
        assert_eq!(verification.replay_bytes, 900);
        assert_eq!(verification.owned_replay_bytes, 0);
        assert_eq!(verification.shared_views, 3);
        assert_eq!(budget.in_flight_bytes(), 0, "shared views must not charge the read budget");

        verification.exact_quorum = true;
        verification.observe(chunks[3], true);
        assert_eq!(
            verification.hashed_bytes,
            data.len(),
            "late exact-quorum degradation hashes every retained shared byte in order"
        );
        assert!(verification.verified());
        assert_eq!(verification.shared_views, 0);
        assert_eq!(verification.owned_replay_bytes, 0);
    }

    #[test]
    fn part_verification_bounds_replay_and_hashes_evicted_prefix_before_late_degradation() {
        let data: Vec<u8> = (0..1200u32).map(|index| (index % 251) as u8).collect();
        let chunks = data.chunks(300).collect::<Vec<_>>();
        let expected = rustfs_utils::hash::FastMd5::digest(&data);
        let mut verification = PartVerification::with_replay_limit(expected, 600);
        for chunk in &chunks[..3] {
            verification.observe(chunk, false);
        }
        assert_eq!(verification.hashed_bytes, 300, "only the prefix that fell out of the window was hashed");
        assert_eq!(verification.replay_bytes, 600);
        verification.exact_quorum = true;
        verification.observe(chunks[3], true);
        assert_eq!(
            verification.hashed_bytes,
            data.len(),
            "evicted prefix + replayed window + tail cover the part once"
        );
        assert!(verification.verified());
    }

    struct PrefixReplayTestVerifier {
        prefix: Vec<u8>,
        calls: Arc<AtomicUsize>,
        last_prefix_len: Arc<AtomicUsize>,
    }

    impl PartReplayVerifier for PrefixReplayTestVerifier {
        fn verify_prefix(&self, prefix_len: usize) -> PartReplayDigestFuture {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.last_prefix_len.store(prefix_len, Ordering::Relaxed);
            let prefix = self.prefix[..prefix_len.min(self.prefix.len())].to_vec();
            Box::pin(async move {
                let mut hasher = crate::erasure::coding::erasure::LegacyPartDigest::default();
                hasher.update(&prefix);
                Ok(hasher)
            })
        }
    }

    #[tokio::test]
    async fn codec_streaming_verifier_replays_degraded_prefix_and_is_unused_when_healthy() {
        let erasure = Erasure::new(2, 2, 16);
        let data: Vec<u8> = (0..48u8).collect();
        let expected = rustfs_utils::hash::FastMd5::digest(&data);
        let stale_block = vec![0xAAu8; 16];
        let stale = erasure.encode_data(&stale_block).expect("encode stale stripe");
        for policy in [FillPolicy::SingleInFlight, FillPolicy::DualInFlight] {
            // Healthy surplus path: the replay verifier is never invoked.
            let calls = Arc::new(AtomicUsize::new(0));
            let verifier = PrefixReplayTestVerifier {
                prefix: data[..32].to_vec(),
                calls: Arc::clone(&calls),
                last_prefix_len: Arc::new(AtomicUsize::new(0)),
            };
            let mut reader = ErasureDecodeReader::new_with_fill_policy(
                source_from_data(&erasure, &data, &[]),
                LegacyEcDecodeEngine::new(erasure.clone()),
                data.len(),
                GET_OBJECT_PATH_CODEC_STREAMING,
                policy,
            )
            .expect("build healthy reader")
            .with_part_digest(Some(expected))
            .with_part_replay_verifier(Some(Arc::new(verifier)));
            let mut output = Vec::new();
            reader.read_to_end(&mut output).await.expect("healthy read passes");
            assert_eq!(output, data);
            assert_eq!(calls.load(Ordering::Relaxed), 0, "healthy reads must not replay the prefix");

            // Late exact quorum with a stale final stripe: recompute the prefix
            // through the verifier, then reject the unverified tail.
            let calls = Arc::new(AtomicUsize::new(0));
            let last_prefix_len = Arc::new(AtomicUsize::new(0));
            let verifier = PrefixReplayTestVerifier {
                prefix: data[..32].to_vec(),
                calls: Arc::clone(&calls),
                last_prefix_len: Arc::clone(&last_prefix_len),
            };
            let mut source = source_from_data(&erasure, &data, &[]);
            let last = source.stripes[2].shards_mut();
            last[0] = Some(stale[0].to_vec().into());
            last[1] = Some(stale[1].to_vec().into());
            last[2] = None;
            last[3] = None;
            let mut reader = ErasureDecodeReader::new_with_fill_policy(
                source,
                LegacyEcDecodeEngine::new(erasure.clone()),
                data.len(),
                GET_OBJECT_PATH_CODEC_STREAMING,
                policy,
            )
            .expect("build degraded reader")
            .with_part_digest(Some(expected))
            .with_part_replay_verifier(Some(Arc::new(verifier)));
            let mut output = Vec::new();
            let err = reader
                .read_to_end(&mut output)
                .await
                .expect_err("stale exact-quorum tail must be rejected");
            assert_eq!(err.kind(), ErrorKind::InvalidData);
            assert_eq!(output, data[..32], "healthy prefix may stream before failure");
            assert_eq!(calls.load(Ordering::Relaxed), 1, "degraded reads replay the prefix once");
            assert_eq!(last_prefix_len.load(Ordering::Relaxed), 32);

            // Intact exact-quorum tail passes with the same replayed prefix.
            let calls = Arc::new(AtomicUsize::new(0));
            let last_prefix_len = Arc::new(AtomicUsize::new(0));
            let verifier = PrefixReplayTestVerifier {
                prefix: data[..32].to_vec(),
                calls: Arc::clone(&calls),
                last_prefix_len: Arc::clone(&last_prefix_len),
            };
            let mut source = source_from_data(&erasure, &data, &[]);
            let last = source.stripes[2].shards_mut();
            last[2] = None;
            last[3] = None;
            let mut reader = ErasureDecodeReader::new_with_fill_policy(
                source,
                LegacyEcDecodeEngine::new(erasure.clone()),
                data.len(),
                GET_OBJECT_PATH_CODEC_STREAMING,
                policy,
            )
            .expect("build exact reader")
            .with_part_digest(Some(expected))
            .with_part_replay_verifier(Some(Arc::new(verifier)));
            let mut output = Vec::new();
            reader
                .read_to_end(&mut output)
                .await
                .expect("intact exact-quorum read passes");
            assert_eq!(output, data);
            assert_eq!(calls.load(Ordering::Relaxed), 1);
            assert_eq!(last_prefix_len.load(Ordering::Relaxed), 32);
        }
    }

    #[tokio::test]
    async fn codec_streaming_late_exact_quorum_replays_deferred_prefix_and_withholds_stale_tail() {
        let erasure = Erasure::new(2, 2, 16);
        let data: Vec<u8> = (0..48u8).collect();
        let stale_block = vec![0xAAu8; 16];
        let stale = erasure.encode_data(&stale_block).expect("encode stale stripe");
        for policy in [FillPolicy::SingleInFlight, FillPolicy::DualInFlight] {
            // Surplus sources on the first two stripes, exact quorum on the
            // final stripe: the deferred prefix must still be verified.
            let mut source = source_from_data(&erasure, &data, &[]);
            let last = source.stripes[2].shards_mut();
            last[0] = Some(stale[0].to_vec().into());
            last[1] = Some(stale[1].to_vec().into());
            last[2] = None;
            last[3] = None;
            let mut reader = ErasureDecodeReader::new_with_fill_policy(
                source,
                LegacyEcDecodeEngine::new(erasure.clone()),
                data.len(),
                GET_OBJECT_PATH_CODEC_STREAMING,
                policy,
            )
            .expect("build streaming reader")
            .with_part_digest(Some(rustfs_utils::hash::FastMd5::digest(&data)));
            let mut output = Vec::new();
            let err = reader
                .read_to_end(&mut output)
                .await
                .expect_err("stale final stripe at exact quorum must fail after replaying the deferred prefix");
            assert_eq!(err.kind(), ErrorKind::InvalidData);
            assert!(err.to_string().contains("inconsistent read source shards"), "{err}");
            assert!(output.len() < data.len(), "the stale final stripe must be withheld");
            assert_eq!(output, data[..32], "earlier healthy stripes may stream before the failure");

            // Correct control: same late exact quorum with intact data passes.
            let mut source = source_from_data(&erasure, &data, &[]);
            let last = source.stripes[2].shards_mut();
            last[2] = None;
            last[3] = None;
            let mut reader = ErasureDecodeReader::new_with_fill_policy(
                source,
                LegacyEcDecodeEngine::new(erasure.clone()),
                data.len(),
                GET_OBJECT_PATH_CODEC_STREAMING,
                policy,
            )
            .expect("build streaming reader")
            .with_part_digest(Some(rustfs_utils::hash::FastMd5::digest(&data)));
            let mut output = Vec::new();
            reader
                .read_to_end(&mut output)
                .await
                .expect("intact late exact-quorum read must pass");
            assert_eq!(output, data);
        }
    }

    #[tokio::test]
    async fn run_fill_request_dual_inflight_returns_deferred_eof_and_decode_errors() {
        let erasure = Erasure::new(4, 2, 16);
        let first = (0..16u8).collect::<Vec<_>>();
        let first_state = source_from_data(&erasure, &first, &[])
            .stripes
            .pop_front()
            .expect("first stripe should exist");
        let mut source = VecStripeSource {
            stripes: VecDeque::from([
                first_state,
                StripeReadState::from_parts(Vec::new(), Vec::new(), erasure.data_shards),
            ]),
            read_quorum: erasure.data_shards,
            read_count: None,
        };
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut workspace = engine
            .prepare_workspace(erasure.shard_size())
            .expect("workspace should be prepared");

        let result = run_fill_request(FillRequestWork {
            source: &mut source,
            engine: &engine,
            workspace: &mut workspace,
            part_digest: None,
            part_replay_verifier: None,
            fill_policy: FillPolicy::DualInFlight,
            metrics_path: GET_OBJECT_PATH_CODEC_STREAMING,
            stage_metrics_enabled: false,
            remaining: first.len() + 1,
            reusable_buffers: vec![Vec::new(), Vec::new()],
        })
        .await;

        assert_eq!(result.result.as_ref().expect("first stripe should decode").as_deref(), Some(&first[..]));
        assert_eq!(
            result
                .deferred_error
                .as_ref()
                .expect("second empty stripe should defer LessData")
                .kind(),
            ErrorKind::Other
        );

        let first_state = source_from_data(&erasure, &first, &[])
            .stripes
            .pop_front()
            .expect("first stripe should exist");
        let mut source = RecordingStripeSource {
            stripes: VecDeque::from([
                first_state,
                StripeReadState::from_parts(vec![Some(vec![1])], Vec::new(), erasure.data_shards),
            ]),
            read_quorum: erasure.data_shards,
            reads: 0,
            recycles: 0,
        };
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut workspace = engine.prepare_workspace(4).expect("workspace should be prepared");

        let result = run_fill_request(FillRequestWork {
            source: &mut source,
            engine: &engine,
            workspace: &mut workspace,
            part_digest: None,
            part_replay_verifier: None,
            fill_policy: FillPolicy::DualInFlight,
            metrics_path: GET_OBJECT_PATH_CODEC_STREAMING,
            stage_metrics_enabled: false,
            remaining: first.len() + 1,
            reusable_buffers: vec![Vec::new(), Vec::new()],
        })
        .await;

        assert!(result.result.expect("first stripe should decode").is_some());
        assert_eq!(
            result
                .deferred_error
                .as_ref()
                .expect("second quorum failure should be deferred")
                .kind(),
            ErrorKind::Other
        );
        assert_eq!(source.reads, 2, "the fill must read the primary and queued stripe");
        assert_eq!(source.recycles, source.reads, "every completed stripe read must be recycled");
    }

    #[tokio::test]
    async fn erasure_decode_reader_defers_short_read_error_until_buffer_drains() {
        let erasure = Erasure::new(4, 2, 32);
        let first_stripe = (0..32u8).collect::<Vec<_>>();
        let source = VecStripeSource {
            stripes: VecDeque::from([
                source_from_data(&erasure, &first_stripe, &[])
                    .stripes
                    .pop_front()
                    .expect("first stripe should exist"),
                StripeReadState::from_parts(Vec::new(), Vec::new(), erasure.data_shards),
            ]),
            read_quorum: erasure.data_shards,
            read_count: None,
        };
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            first_stripe.len() + 1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let mut decoded = Vec::new();

        let err = reader
            .read_to_end(&mut decoded)
            .await
            .expect_err("short-read error should surface after buffered output drains");

        assert_eq!(err.kind(), ErrorKind::Other);
        assert_eq!(decoded, first_stripe);
    }

    #[tokio::test]
    async fn erasure_decode_reader_drop_aborts_inflight_fill_task() {
        let started = Arc::new(Notify::new());
        let dropped = Arc::new(AtomicUsize::new(0));
        let source = BlockingSource {
            started: Arc::clone(&started),
            dropped: Arc::clone(&dropped),
            read_quorum: 1,
        };
        let engine = LegacyEcDecodeEngine::new(Erasure::new(1, 0, 32));
        let task = tokio::spawn(async move {
            let mut reader =
                ErasureDecodeReader::new_single_inflight_with_metrics_path(source, engine, 1, GET_OBJECT_PATH_CODEC_STREAMING)
                    .expect("reader should be constructed");
            let mut first_read = [0u8; 1];
            let _ = reader.read(&mut first_read).await;
        });

        started.notified().await;
        task.abort();
        let _ = task.await;

        timeout(Duration::from_secs(1), async {
            while dropped.load(Ordering::SeqCst) == 0 {
                yield_now().await;
            }
        })
        .await
        .expect("reader drop should abort the in-flight fill task");
    }

    #[tokio::test]
    async fn erasure_decode_reader_rejects_inconsistent_reconstruction_sources() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let data = (0u8..64u8).collect::<Vec<_>>();
        let encoded = erasure.encode_data(&data).expect("test stripe should encode");
        let mut corrupt_parity = encoded[DATA_SHARDS].to_vec();
        corrupt_parity[0] ^= 0x80;

        let source = VecStripeSource {
            stripes: VecDeque::from([StripeReadState::from_parts(
                vec![
                    None,
                    Some(encoded[1].to_vec()),
                    Some(corrupt_parity),
                    Some(encoded[DATA_SHARDS + 1].to_vec()),
                ],
                Vec::new(),
                DATA_SHARDS,
            )]),
            read_quorum: DATA_SHARDS,
            read_count: None,
        };
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let mut decoded = Vec::new();

        let err = reader
            .read_to_end(&mut decoded)
            .await
            .expect_err("streaming reader must reject inconsistent reconstruction sources");

        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains("inconsistent read source shards"));
        assert!(decoded.is_empty());
    }

    #[tokio::test]
    async fn erasure_decode_reader_rustfs_engine_matches_legacy_with_missing_data() {
        let erasure = Erasure::new(4, 2, 32);
        let data = b"rustfs codec reader output must match legacy reader output exactly";
        let legacy = LegacyEcDecodeEngine::new(erasure.clone());
        let rustfs = RustfsCodecDecodeEngine::new(&erasure).expect("engine should be created");

        let legacy_decoded = decode_all_with_engine(&erasure, legacy, data, &[1])
            .await
            .expect("legacy reader should decode");
        let rustfs_decoded = decode_all_with_engine(&erasure, rustfs, data, &[1])
            .await
            .expect("rustfs codec reader should decode");

        assert_eq!(rustfs_decoded, legacy_decoded);
        assert_eq!(rustfs_decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_rustfs_engine_handles_empty_object() {
        let erasure = Erasure::new(4, 2, 32);
        let engine = RustfsCodecDecodeEngine::new(&erasure).expect("engine should be created");

        let decoded = decode_all_with_engine(&erasure, engine, b"", &[])
            .await
            .expect("empty object should decode");

        assert!(decoded.is_empty());
    }

    #[tokio::test]
    async fn erasure_decode_reader_rustfs_engine_recovers_after_bitrot_source_mismatch() {
        let erasure = Erasure::new(4, 2, 64);
        let data = (0..64u16)
            .map(|value| value.wrapping_mul(29).to_le_bytes()[0])
            .collect::<Vec<_>>();
        let readers = bitrot_readers_from_encoded(&erasure, &data, &[0], &[1], HashAlgorithm::HighwayHash256).await;
        let source = ParallelReader::new_with_metrics_path_and_reconstruction_verification(
            readers,
            erasure.clone(),
            0,
            data.len(),
            Some(GET_OBJECT_PATH_CODEC_STREAMING),
        );
        let engine = RustfsCodecDecodeEngine::new(&erasure).expect("engine should be created");
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let mut decoded = Vec::new();

        reader
            .read_to_end(&mut decoded)
            .await
            .expect("rustfs reader should reconstruct from clean shards after bitrot mismatch");

        assert_eq!(decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_verifying_parallel_source_rejects_inconsistent_reconstruction_sources() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let data = (0u8..64u8).collect::<Vec<_>>();
        let shard_size = erasure.shard_size();
        let encoded = erasure.encode_data(&data).expect("test stripe should encode");
        let mut corrupt_parity = encoded[DATA_SHARDS].to_vec();
        corrupt_parity[0] ^= 0x80;
        let readers = vec![
            None,
            Some(BitrotReader::new(
                Cursor::new(encoded[1].to_vec()),
                shard_size,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(Cursor::new(corrupt_parity), shard_size, HashAlgorithm::None, false)),
            Some(BitrotReader::new(
                Cursor::new(encoded[DATA_SHARDS + 1].to_vec()),
                shard_size,
                HashAlgorithm::None,
                false,
            )),
        ];
        let source = ParallelReader::new_with_metrics_path_and_reconstruction_verification(
            readers,
            erasure.clone(),
            0,
            data.len(),
            Some(GET_OBJECT_PATH_CODEC_STREAMING),
        );
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let mut decoded = Vec::new();

        let err = reader
            .read_to_end(&mut decoded)
            .await
            .expect_err("streaming reader must reject inconsistent reconstruction sources");

        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains("inconsistent read source shards"));
        assert!(decoded.is_empty());
    }

    #[tokio::test]
    async fn erasure_decode_reader_codec_streaming_engine_enum_matches_legacy() {
        let erasure = Erasure::new(4, 2, 32);
        let data = b"selected codec streaming engine preserves reader output";
        let legacy = CodecStreamingDecodeEngine::legacy(erasure.clone());
        let rustfs = CodecStreamingDecodeEngine::rustfs(&erasure).expect("engine should be created");

        let legacy_decoded = decode_all_with_engine(&erasure, legacy, data, &[2])
            .await
            .expect("legacy enum reader should decode");
        let rustfs_decoded = decode_all_with_engine(&erasure, rustfs, data, &[2])
            .await
            .expect("rustfs enum reader should decode");

        assert_eq!(rustfs_decoded, legacy_decoded);
        assert_eq!(rustfs_decoded, data);
    }

    #[tokio::test]
    async fn erasure_decode_reader_reads_when_only_parity_shards_are_missing() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..120u16)
            .map(|value| value.wrapping_mul(11).to_le_bytes()[0])
            .collect::<Vec<_>>();

        let decoded = decode_all(erasure, &data, &[4, 5])
            .await
            .expect("reader should emit complete data shards without parity reconstruction");

        assert_eq!(decoded, data);
    }

    #[test]
    fn emit_data_shards_preserves_output_order() {
        let state =
            StripeReadState::from_parts(vec![Some(b"ab".to_vec()), Some(b"cd".to_vec()), Some(b"ef".to_vec())], Vec::new(), 2);

        let output = emit_data_shards(&state, 3, 6, 5).expect("data slots should emit by shard index");

        assert_eq!(output, b"abcde");
    }

    #[test]
    fn decode_stripe_into_rejects_missing_reconstructed_data_shards() {
        let engine = NoopDecodeEngine {
            data_shards: 2,
            block_size: 8,
        };
        let mut workspace = engine.prepare_workspace(4).expect("workspace should be prepared");
        let mut output = Vec::with_capacity(1);
        let mut short_state = StripeReadState::from_parts(vec![Some(vec![1, 2, 3, 4])], Vec::new(), 1);

        let err = decode_stripe_into(
            GET_OBJECT_PATH_CODEC_STREAMING,
            false,
            &engine,
            &mut workspace,
            &mut short_state,
            8,
            &mut output,
        )
        .expect_err("decoded stripe shorter than data shard count must fail");
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);

        let mut missing_state = StripeReadState::from_parts(vec![None, Some(vec![5, 6, 7, 8])], Vec::new(), 1);
        let err = decode_stripe_into(
            GET_OBJECT_PATH_CODEC_STREAMING,
            false,
            &engine,
            &mut workspace,
            &mut missing_state,
            8,
            &mut output,
        )
        .expect_err("missing reconstructed data shard must fail");
        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);

        reserve_output_capacity(&mut output, 32);
        assert!(output.capacity() >= 32);
    }

    #[test]
    fn decode_stripe_reconstructs_in_place_without_replacing_slot_storage() {
        let erasure = Erasure::new(2, 1, 8);
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut workspace = engine.prepare_workspace(4).expect("workspace should be prepared");
        let encoded = erasure.encode_data(b"abcdefgh").expect("test stripe should encode");
        let mut shards = encoded.into_iter().map(|shard| Some(shard.to_vec())).collect::<Vec<_>>();
        shards[0] = None;
        let mut state = StripeReadState::from_parts(shards, vec![Some(DiskError::FileCorrupt)], 2);
        let before = state.scratch_storage();
        let mut output = Vec::new();

        let decoded = decode_stripe_into(
            GET_OBJECT_PATH_CODEC_STREAMING,
            false,
            &engine,
            &mut workspace,
            &mut state,
            8,
            &mut output,
        )
        .expect("degraded stripe should reconstruct");

        assert!(decoded);
        assert_eq!(output, b"abcdefgh");
        assert_eq!(state.scratch_storage().0, before.0, "reconstruction must retain shard slot storage");
        assert_eq!(state.scratch_storage().1, before.1, "unused error storage must not be rebuilt");
    }

    #[tokio::test]
    async fn erasure_decode_reader_reports_short_source() {
        let erasure = Erasure::new(4, 2, 32);
        let source = VecStripeSource {
            stripes: VecDeque::new(),
            read_quorum: erasure.data_shards,
            read_count: None,
        };
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            1,
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let mut decoded = Vec::new();

        let err = reader
            .read_to_end(&mut decoded)
            .await
            .expect_err("reader should reject EOF before requested length");

        assert_eq!(err.kind(), ErrorKind::Other);
        assert!(decoded.is_empty());
    }

    #[tokio::test]
    async fn erasure_decode_reader_prefetches_next_stripe_while_output_remains() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..96u16)
            .map(|value| value.wrapping_mul(3).to_le_bytes()[0])
            .collect::<Vec<_>>();
        let read_count = Arc::new(AtomicUsize::new(0));
        let mut source = source_from_data(&erasure, &data, &[]);
        source.read_count = Some(Arc::clone(&read_count));
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::DualInFlight,
        )
        .expect("reader should be constructed");
        let mut first_read = [0u8; 1];

        let read = reader.read(&mut first_read).await.expect("first read should succeed");

        assert_eq!(read, first_read.len());
        assert_eq!(first_read[0], data[0]);
        assert_eq!(
            read_count.load(Ordering::SeqCst),
            2,
            "dual-inflight reader should prefetch the next stripe before returning the first byte"
        );
    }

    #[tokio::test]
    async fn erasure_decode_reader_reuses_output_buffers_after_drain() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..128u16)
            .map(|value| value.wrapping_mul(5).to_le_bytes()[0])
            .collect::<Vec<_>>();
        let source = source_from_data(&erasure, &data, &[]);
        let engine = LegacyEcDecodeEngine::new(erasure.clone());
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let mut decoded = Vec::new();

        reader
            .read_to_end(&mut decoded)
            .await
            .expect("reader should decode all stripes");

        assert_eq!(decoded, data);
        assert!(reader.reusable_output_bufs.len() <= reader.max_reusable_output_bufs());
        assert!(
            reader
                .reusable_output_bufs
                .iter()
                .any(|buf| buf.capacity() >= erasure.block_size),
            "drained stripe output buffers should be available for reuse"
        );
    }

    #[tokio::test]
    async fn erasure_decode_reader_reuses_single_fill_worker_across_fills() {
        let erasure = Erasure::new(4, 2, 32);
        let data = (0..128u16)
            .map(|value| value.wrapping_mul(7).to_le_bytes()[0])
            .collect::<Vec<_>>();
        let source = source_from_data(&erasure, &data, &[]);
        let engine = LegacyEcDecodeEngine::new(erasure);
        let mut reader = ErasureDecodeReader::new_with_fill_policy(
            source,
            engine,
            data.len(),
            GET_OBJECT_PATH_CODEC_STREAMING,
            FillPolicy::SingleInFlight,
        )
        .expect("reader should be constructed");
        let mut decoded = Vec::new();
        let mut first_read = [0u8; 1];

        let read = reader.read(&mut first_read).await.expect("first read should succeed");
        decoded.extend_from_slice(&first_read[..read]);

        assert!(reader.worker.is_some());
        assert!(reader.source.is_none());
        assert!(reader.engine.is_none());
        assert!(reader.workspace.is_none());

        reader
            .read_to_end(&mut decoded)
            .await
            .expect("reader should continue using the fill worker");

        assert_eq!(decoded, data);
        assert!(reader.worker.is_some());
    }

    fn raw_bitrot_readers_from_payload(
        erasure: &Erasure,
        data: &[u8],
        corrupt_first_stripe_indices: &[usize],
    ) -> Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> {
        let total = erasure.total_shard_count();
        let shard_size = erasure.shard_size();
        let mut per_shard = vec![Vec::new(); total];
        for (stripe_idx, block) in data.chunks(erasure.block_size).enumerate() {
            let encoded = erasure.encode_data(block).expect("test stripe should encode");
            for (shard_idx, shard) in encoded.into_iter().enumerate() {
                let mut bytes = shard.to_vec();
                if stripe_idx == 0 && corrupt_first_stripe_indices.contains(&shard_idx) {
                    let flip_at = if bytes.len() > 64 { 65 } else { 0 };
                    bytes[flip_at] ^= 0x5a;
                }
                per_shard[shard_idx].extend_from_slice(&bytes);
            }
        }
        per_shard
            .into_iter()
            .map(|bytes| Some(BitrotReader::new(Cursor::new(bytes), shard_size, HashAlgorithm::None, false)))
            .collect()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn erasure_decode_reader_codec_streaming_verifies_surplus_parity_stripes_once() {
        use crate::erasure::codec::bridge::GET_CODEC_STREAMING_ENGINE_RUSTFS;
        use crate::erasure::coding::erasure::{MAX_LOCALIZE_CANDIDATES_FOREGROUND, TestVerificationRecorder};

        const BLOCK_SIZE: usize = 524;
        const STRIPES: usize = 2;

        temp_env::async_with_vars([("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("false"))], async {
            let erasure = Erasure::new(4, 2, BLOCK_SIZE);
            let data: Vec<u8> = (0..(BLOCK_SIZE * STRIPES)).map(|i| ((i * 37 + 11) % 251) as u8).collect();

            for single_inflight in [false, true] {
                let recorder = TestVerificationRecorder::for_block_size(BLOCK_SIZE);
                let readers = raw_bitrot_readers_from_payload(&erasure, &data, &[]);
                let source = ParallelReader::new_with_metrics_path_and_reconstruction_verification(
                    readers,
                    erasure.clone(),
                    0,
                    data.len(),
                    Some(GET_OBJECT_PATH_CODEC_STREAMING),
                );
                let engine = CodecStreamingDecodeEngine::rustfs(&erasure).expect("rustfs codec engine should be created");
                assert_eq!(engine.engine_name(), GET_CODEC_STREAMING_ENGINE_RUSTFS);
                let mut reader = if single_inflight {
                    ErasureDecodeReader::new_single_inflight_with_metrics_path(
                        source,
                        engine,
                        data.len(),
                        GET_OBJECT_PATH_CODEC_STREAMING,
                    )
                } else {
                    ErasureDecodeReader::new_with_metrics_path(source, engine, data.len(), GET_OBJECT_PATH_CODEC_STREAMING)
                }
                .expect("codec-streaming reader should be constructed");

                let mut decoded = Vec::new();
                reader
                    .read_to_end(&mut decoded)
                    .await
                    .expect("healthy surplus-parity codec-streaming read should succeed");
                drop(reader);

                assert_eq!(decoded, data);
                let invocations = recorder.snapshot();
                assert_eq!(
                    invocations.len(),
                    STRIPES,
                    "each surplus-parity stripe must be verified exactly once (single_inflight={single_inflight})"
                );
                for invocation in invocations {
                    assert_eq!(invocation.max_candidates, MAX_LOCALIZE_CANDIDATES_FOREGROUND);
                    assert_eq!(invocation.candidates_evaluated, 0);
                }
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn erasure_decode_reader_codec_streaming_localizes_corrupt_surplus_stripe_once_with_foreground_budget() {
        use crate::erasure::codec::bridge::GET_CODEC_STREAMING_ENGINE_RUSTFS;
        use crate::erasure::coding::erasure::{MAX_LOCALIZE_CANDIDATES_FOREGROUND, TestVerificationRecorder};
        use crate::set_disk::shard_source::ShardReadRepair;

        temp_env::async_with_vars([("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("false"))], async {
            for (block_size, corrupt_idx) in [(548usize, 1usize), (556usize, 4usize)] {
                let recorder = TestVerificationRecorder::for_block_size(block_size);
                let erasure = Erasure::new(4, 2, block_size);
                let data: Vec<u8> = (0..block_size).map(|i| ((i * 53 + 19) % 251) as u8).collect();
                let readers = raw_bitrot_readers_from_payload(&erasure, &data, &[corrupt_idx]);
                let repair = Arc::new(ShardReadRepair::default());
                let source = ParallelReader::new_with_metrics_path_and_reconstruction_verification(
                    readers,
                    erasure.clone(),
                    0,
                    data.len(),
                    Some(GET_OBJECT_PATH_CODEC_STREAMING),
                )
                .with_repair_evidence(Arc::clone(&repair));
                let engine = CodecStreamingDecodeEngine::rustfs(&erasure).expect("rustfs codec engine should be created");
                assert_eq!(engine.engine_name(), GET_CODEC_STREAMING_ENGINE_RUSTFS);
                let mut reader =
                    ErasureDecodeReader::new_with_metrics_path(source, engine, data.len(), GET_OBJECT_PATH_CODEC_STREAMING)
                        .expect("codec-streaming reader should be constructed");

                let mut decoded = Vec::new();
                reader
                    .read_to_end(&mut decoded)
                    .await
                    .expect("single corrupt shard in surplus stripe must localize and repair");
                drop(reader);

                assert_eq!(decoded, data);
                assert!(
                    repair.needed(false),
                    "localized corrupt shard {corrupt_idx} must record read-repair evidence"
                );
                let invocations = recorder.snapshot();
                assert_eq!(
                    invocations.len(),
                    1,
                    "corrupt surplus stripe must be verified exactly once (corrupt_idx={corrupt_idx})"
                );
                assert_eq!(invocations[0].max_candidates, MAX_LOCALIZE_CANDIDATES_FOREGROUND);
                assert_eq!(invocations[0].candidates_evaluated, 6);
                assert!(invocations[0].candidates_evaluated <= MAX_LOCALIZE_CANDIDATES_FOREGROUND);
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn erasure_decode_reader_codec_streaming_enforces_foreground_candidate_budget_on_wide_stripe() {
        use crate::erasure::codec::bridge::GET_CODEC_STREAMING_ENGINE_RUSTFS;
        use crate::erasure::coding::erasure::{MAX_LOCALIZE_CANDIDATES_FOREGROUND, TestVerificationRecorder};

        const BLOCK_SIZE: usize = 852;

        temp_env::async_with_vars([("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", Some("false"))], async {
            let recorder = TestVerificationRecorder::for_block_size(BLOCK_SIZE);
            let erasure = Erasure::new(12, 4, BLOCK_SIZE);
            let data: Vec<u8> = (0..BLOCK_SIZE).map(|i| ((i * 71 + 7) % 251) as u8).collect();
            let readers = raw_bitrot_readers_from_payload(&erasure, &data, &[2, 14]);
            let source = ParallelReader::new_with_metrics_path_and_reconstruction_verification(
                readers,
                erasure.clone(),
                0,
                data.len(),
                Some(GET_OBJECT_PATH_CODEC_STREAMING),
            );
            let engine = CodecStreamingDecodeEngine::rustfs(&erasure).expect("rustfs codec engine should be created");
            assert_eq!(engine.engine_name(), GET_CODEC_STREAMING_ENGINE_RUSTFS);
            let mut reader =
                ErasureDecodeReader::new_with_metrics_path(source, engine, data.len(), GET_OBJECT_PATH_CODEC_STREAMING)
                    .expect("codec-streaming reader should be constructed");

            let mut decoded = Vec::new();
            let err = reader
                .read_to_end(&mut decoded)
                .await
                .expect_err("two corrupt shards on 12+4 must fail closed under foreground budget");
            drop(reader);

            assert_eq!(err.kind(), ErrorKind::InvalidData);
            assert!(err.to_string().contains("inconsistent read source shards"));
            assert!(decoded.is_empty());
            let invocations = recorder.snapshot();
            assert_eq!(invocations.len(), 1, "over-budget wide stripe must be verified exactly once");
            assert_eq!(invocations[0].max_candidates, MAX_LOCALIZE_CANDIDATES_FOREGROUND);
            assert_eq!(invocations[0].candidates_evaluated, 16);
            assert!(invocations[0].candidates_evaluated <= MAX_LOCALIZE_CANDIDATES_FOREGROUND);
        })
        .await;
    }
}
