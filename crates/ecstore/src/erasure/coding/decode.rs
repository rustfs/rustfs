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
    GET_OBJECT_PATH_LEGACY_DUPLEX, GET_SHARD_READ_ERROR_MISSING, GET_SHARD_READ_ERROR_NONE, GET_SHARD_READ_OUTCOME_ERROR,
    GET_SHARD_READ_OUTCOME_MISSING, GET_SHARD_READ_OUTCOME_SUCCESS, GET_SHARD_ROLE_DATA, GET_SHARD_ROLE_PARITY, GET_STAGE_EMIT,
    GET_STAGE_RANGE, GET_STAGE_RECONSTRUCT, GET_STAGE_STRIPE_READ, GET_STAGE_STRIPE_READ_FIRST_SHARD,
    GET_STAGE_STRIPE_READ_QUORUM, GetObjectFailureReason, classify_io_error, get_stage_timer_if_enabled,
    record_get_object_pipeline_failure, record_get_stage_duration_if_enabled,
};
use crate::disk::disk_store::get_object_disk_read_timeout;
use crate::disk::error::{Error, is_terminal_read_error};
use crate::disk::error_reduce::reduce_errs;
use crate::erasure::codec::shard_buf::ShardBuf;
use crate::erasure::codec::workspace::ShardBufferPool;
use crate::erasure::coding::{BitrotReader, Erasure};
use crate::io_support::bitrot::DeferredReaderStripeHandle;
use crate::set_disk::shard_source::{
    INLINE_SHARD_SLOTS, ShardBuffers, ShardErrors, ShardReadCost, ShardReadRepair, ShardStripeSource, StripeReadState,
};
use futures::FutureExt;
use futures::stream::{FuturesUnordered, StreamExt};
use pin_project_lite::pin_project;
use smallvec::{SmallVec, smallvec};
use std::future::Future;
use std::io;
use std::io::ErrorKind;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWrite;
use tokio::io::AsyncWriteExt;
use tracing::{debug, error, warn};

type ShardReadFuture<'a> = Pin<Box<dyn Future<Output = (usize, ShardReadCost, Result<ShardBuf, Error>, bool)> + Send + 'a>>;
type OwnedShardReadFuture<'a, R> =
    Pin<Box<dyn Future<Output = (usize, ShardReadCost, Result<ShardBuf, Error>, Option<BitrotReader<R>>, bool)> + Send + 'a>>;
pub(crate) type DeferredReaderReopener<R> = Arc<dyn Fn(usize) -> Option<BitrotReader<R>> + Send + Sync>;
#[derive(Debug, Default)]
pub(crate) struct DecodeOutcome {
    pub(crate) written: usize,
    pub(crate) error: Option<std::io::Error>,
    pub(crate) exact_quorum: bool,
    pub(crate) repair: ShardReadRepair,
    pub(crate) frame_count: usize,
    pub(crate) read_dispatch_count: usize,
}

type ShardIndexes = SmallVec<[usize; INLINE_SHARD_SLOTS]>;
type ActiveReaders = SmallVec<[bool; INLINE_SHARD_SLOTS]>;

/// One stripe's worth of shard buffers plus the per-shard read errors, as
/// returned by `ParallelReader::read` / `read_stripe_timed`.
type StripeReadOutput = (ShardBuffers, ShardErrors);

const ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING: &str = "RUSTFS_SHARD_LOCALITY_SCHEDULING";
const ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE: &str = "RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE";
const SHARD_LOCALITY_SCHEDULING_OFF: &str = "off";
const SHARD_LOCALITY_SCHEDULING_OBSERVE: &str = "observe";
const SHARD_LOCALITY_SCHEDULING_ON: &str = "on";

/// Read-ahead contract selected by the caller of the erasure decoder.
///
/// Ordinary GETs retain the configured overlap and all-shard lockstep
/// behavior. A server-side copy holds its source while the destination can
/// apply backpressure, so it uses the demand-bound variant: no speculative
/// stripe read and data shards only until reconstruction needs parity.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub(crate) enum DecodeReadPolicy {
    #[default]
    Default,
    DemandBound,
}

/// Maximum number of deferred parity reads that a demand-bound stripe may have
/// in flight at once.  The window is deliberately small: a 16+16 layout must
/// not turn one slow data shard into 16 simultaneous HTTP/H2 opens.  The
/// window is refilled as results arrive, so larger erasure sets still make
/// progress without an unbounded fan-out.
const MAX_DEMAND_BOUND_PARITY_IN_FLIGHT: usize = 4;

tokio::task_local! {
    static DECODE_READ_POLICY: DecodeReadPolicy;
}

pub(crate) fn decode_read_policy() -> DecodeReadPolicy {
    DECODE_READ_POLICY.try_with(|policy| *policy).unwrap_or_default()
}

pub(crate) fn with_decode_read_policy<F>(policy: DecodeReadPolicy, future: F) -> impl Future<Output = F::Output>
where
    F: Future,
{
    DECODE_READ_POLICY.scope(policy, future)
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum ShardLocalitySchedulingMode {
    Off,
    Observe,
    On,
}

impl ShardLocalitySchedulingMode {
    fn is_on(self) -> bool {
        matches!(self, ShardLocalitySchedulingMode::On)
    }
}

fn parse_shard_locality_scheduling_mode(value: &str) -> ShardLocalitySchedulingMode {
    match value.trim() {
        value if value.eq_ignore_ascii_case(SHARD_LOCALITY_SCHEDULING_OFF) => ShardLocalitySchedulingMode::Off,
        value if value.eq_ignore_ascii_case(SHARD_LOCALITY_SCHEDULING_OBSERVE) => ShardLocalitySchedulingMode::Observe,
        value if value.eq_ignore_ascii_case(SHARD_LOCALITY_SCHEDULING_ON) => ShardLocalitySchedulingMode::On,
        _ => ShardLocalitySchedulingMode::Off,
    }
}

fn get_shard_locality_scheduling_mode() -> ShardLocalitySchedulingMode {
    fn read() -> ShardLocalitySchedulingMode {
        if let Some(value) = rustfs_utils::get_env_opt_str(ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING) {
            return parse_shard_locality_scheduling_mode(&value);
        }

        if rustfs_utils::get_env_bool(ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, false) {
            return ShardLocalitySchedulingMode::On;
        }

        ShardLocalitySchedulingMode::Off
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static MODE: std::sync::LazyLock<ShardLocalitySchedulingMode> = std::sync::LazyLock::new(read);
        *MODE
    }
}

fn get_shard_locality_preference_enabled() -> bool {
    get_shard_locality_scheduling_mode().is_on()
}

pub(crate) fn should_collect_shard_read_costs() -> bool {
    // `observe` mode only feeds the stage-metrics histograms, so skip the
    // cost-collection overhead when those metrics cannot be reported anyway.
    rustfs_io_metrics::get_stage_metrics_enabled() || get_shard_locality_scheduling_mode().is_on()
}

/// Number of stripes to prefetch in the legacy decode path.
/// When > 1, stripe reads are batched to overlap disk I/O with decode.
/// Default: 1 (no prefetch, current behavior).
/// Set via environment variable RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT.
const ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT: &str = "RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT";
const DEFAULT_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT: usize = 1;

/// Get the stripe prefetch count from environment variable.
fn get_decode_stripe_prefetch_count() -> usize {
    fn read() -> usize {
        rustfs_utils::get_env_usize(
            ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT,
            DEFAULT_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT,
        )
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static COUNT: std::sync::LazyLock<usize> = std::sync::LazyLock::new(read);
        *COUNT
    }
}

/// Enable overlapping bitrot verification with stripe decode.
/// When enabled, bitrot verification for stripe N+1 runs concurrently
/// with decode of stripe N, reducing total pipeline latency.
/// Default: false (sequential behavior, current implementation).
const ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE: &str = "RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE";
const DEFAULT_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE: bool = false;

/// Enable the data-shards-only lockstep GET read (backlog#923).
/// When enabled, the reconstruction-verifying (lockstep) GET path reads only
/// the data shards per stripe while the object is healthy; parity slots stay
/// unopened deferred readers that are engaged — realigned to the failing
/// stripe via their stripe handle — only when a data shard is missing or dies.
/// This halves per-GET read bytes, IOPS, and bitrot hashing on healthy
/// objects with 2+2 layouts.
/// Default: false for raw `Erasure::decode` calls without deferred parity
/// handles; `DataBlocksFirst` reader setup attaches deferred parity handles and
/// leaves those parity reserves unengaged by default unless this env var is set
/// to `false`.
const ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE: &str = "RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE";
const DEFAULT_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE: bool = false;

/// Whether the data-shards-only lockstep GET read is enabled (backlog#923).
pub(crate) fn get_lockstep_data_shards_only_enabled() -> bool {
    if matches!(decode_read_policy(), DecodeReadPolicy::DemandBound) {
        return true;
    }
    fn read() -> bool {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE,
            DEFAULT_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE,
        )
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read);
        *ENABLED
    }
}

/// Whether `DataBlocksFirst` reader setup and `with_deferred_parity_handles`
/// should keep parity shards deferred until needed on healthy GETs.
pub(crate) fn get_lockstep_data_shards_only_with_deferred_parity_enabled() -> bool {
    if matches!(decode_read_policy(), DecodeReadPolicy::DemandBound) {
        return true;
    }
    fn read() -> bool {
        rustfs_utils::get_env_bool(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, true)
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read);
        *ENABLED
    }
}

/// Whether `RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE` was explicitly enabled
/// in the process environment.
pub(crate) fn is_lockstep_data_shards_only_explicitly_enabled() -> bool {
    fn read() -> bool {
        rustfs_utils::get_env_bool(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, false)
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read);
        *ENABLED
    }
}

/// Get whether bitrot-decode overlap is enabled.
fn is_bitrot_decode_overlap_enabled() -> bool {
    fn read() -> bool {
        rustfs_utils::get_env_bool(
            ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE,
            DEFAULT_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE,
        )
    }
    #[cfg(test)]
    {
        read()
    }
    #[cfg(not(test))]
    {
        static ENABLED: std::sync::LazyLock<bool> = std::sync::LazyLock::new(read);
        *ENABLED
    }
}

/// Whether the legacy decode duplex loop should prefetch the next stripe while
/// the current stripe is reconstructed and emitted (backlog#930 HP-9 step 2).
///
/// Two independent switches feed this decision:
/// * `RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT` (> 1) — the operator asks for
///   stripe reads to run ahead of decode.
/// * `RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE` — overlap the read+bitrot-verify
///   of the next stripe with the decode of the current one.
///
/// Both describe the same realisable mechanism. `ParallelReader::read` is
/// inherently serial: it takes `&mut self` and advances a shared stripe cursor,
/// so at most one stripe read can be in flight. The only overlap available is
/// issuing the *next* stripe read while the *current* stripe is reconstructed
/// and emitted (depth 1). A prefetch count above 1 therefore collapses to the
/// same single-stripe-ahead pipeline rather than reading several stripes ahead.
///
/// Default (`count == 1`, `overlap == false`) => disabled => the loop keeps its
/// pre-existing strictly-serial read → reconstruct → emit behaviour, byte for
/// byte.
fn legacy_stripe_prefetch_enabled() -> bool {
    !matches!(decode_read_policy(), DecodeReadPolicy::DemandBound)
        && (get_decode_stripe_prefetch_count() > 1 || is_bitrot_decode_overlap_enabled())
}

/// Outcome of reconstructing and emitting a single already-read stripe in the
/// legacy decode loop.
enum StripeFlow {
    /// The stripe was emitted; the loop should continue with the next stripe.
    Continue,
    /// A terminal condition was recorded in `ret_err`; the loop must stop.
    Stop,
}

#[derive(Default)]
struct ShardReadCostCounts {
    local: usize,
    same_node: usize,
    remote: usize,
    unknown: usize,
}

impl ShardReadCostCounts {
    fn record(&mut self, cost: ShardReadCost) {
        match cost {
            ShardReadCost::Local => self.local += 1,
            ShardReadCost::SameNode => self.same_node += 1,
            ShardReadCost::Remote => self.remote += 1,
            ShardReadCost::Unknown => self.unknown += 1,
        }
    }

    fn low_cost(&self) -> usize {
        self.local + self.same_node
    }
}
fn shard_read_launch_rank(cost: ShardReadCost) -> u8 {
    match cost {
        ShardReadCost::Local => 0,
        ShardReadCost::SameNode => 1,
        ShardReadCost::Remote => 2,
        ShardReadCost::Unknown => 3,
    }
}

#[cfg(test)]
fn shard_read_launch_order(read_costs: &[ShardReadCost], num_readers: usize, locality_preference_enabled: bool) -> Vec<usize> {
    let mut readers: Vec<Option<BitrotReader<std::io::Cursor<Vec<u8>>>>> =
        std::iter::repeat_with(|| None).take(num_readers).collect();
    ReaderLaunchIter::new(&mut readers, read_costs, locality_preference_enabled)
        .map(|(index, _)| index)
        .collect()
}

const INLINE_LOCALITY_READER_SLOTS: usize = 8;
type IndexedReader<'a, R> = (usize, &'a mut Option<BitrotReader<R>>);

enum ReaderLaunchIter<'a, R> {
    Original(std::iter::Enumerate<std::slice::IterMut<'a, Option<BitrotReader<R>>>>),
    Locality(smallvec::IntoIter<[IndexedReader<'a, R>; INLINE_LOCALITY_READER_SLOTS]>),
    WideLocality(std::vec::IntoIter<IndexedReader<'a, R>>),
}

impl<'a, R> ReaderLaunchIter<'a, R> {
    fn new(readers: &'a mut [Option<BitrotReader<R>>], read_costs: &[ShardReadCost], locality_preference_enabled: bool) -> Self {
        if !locality_preference_enabled || read_costs.is_empty() {
            return Self::Original(readers.iter_mut().enumerate());
        }

        let sort_key = |(index, _): &IndexedReader<'_, R>| {
            (
                shard_read_launch_rank(read_costs.get(*index).copied().unwrap_or(ShardReadCost::Unknown)),
                *index,
            )
        };
        if readers.len() > INLINE_LOCALITY_READER_SLOTS {
            let mut ordered_readers: Vec<_> = readers.iter_mut().enumerate().collect();
            ordered_readers.sort_by_key(sort_key);
            return Self::WideLocality(ordered_readers.into_iter());
        }

        let mut ordered_readers: SmallVec<[_; INLINE_LOCALITY_READER_SLOTS]> = readers.iter_mut().enumerate().collect();
        ordered_readers.sort_unstable_by_key(sort_key);
        Self::Locality(ordered_readers.into_iter())
    }
}

impl<'a, R> Iterator for ReaderLaunchIter<'a, R> {
    type Item = (usize, &'a mut Option<BitrotReader<R>>);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Original(iter) => iter.next(),
            Self::Locality(iter) => iter.next(),
            Self::WideLocality(iter) => iter.next(),
        }
    }
}

fn shard_role(index: usize, data_shards: usize) -> &'static str {
    if index < data_shards {
        GET_SHARD_ROLE_DATA
    } else {
        GET_SHARD_ROLE_PARITY
    }
}

#[allow(clippy::too_many_arguments)]
async fn read_shard_result<R>(
    index: usize,
    read_cost: ShardReadCost,
    reader: &mut BitrotReader<R>,
    recycled_buf: Option<ShardBuf>,
    shard_size: usize,
    data_shards: usize,
    read_timeout: Duration,
    metrics_path: Option<&'static str>,
) -> (Result<ShardBuf, Error>, bool)
where
    R: crate::erasure::coding::ShardSource,
{
    let role = shard_role(index, data_shards);
    // Capacity, not length: `read_appending` writes every byte it returns, so
    // the buffer never needs zeroing first (rustfs/backlog#1159).
    let mut buf = recycled_buf.unwrap_or_else(|| ShardBuf::with_capacity(shard_size));
    buf.clear();
    if metrics_path.is_some() {
        // Where the shard buffer lives, with the requested capacity as the
        // recorded value so the summary shows it next to the arena block size.
        let home = if buf.is_arena() { "shard_buf_arena" } else { "shard_buf_heap" };
        rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", home, shard_size as f64);
    }
    let read_start = metrics_path.map(|_| Instant::now());
    let read_result = if read_timeout.is_zero() {
        reader.read_shard_buffer(&mut buf, shard_size).await
    } else {
        match tokio::time::timeout(read_timeout, reader.read_shard_buffer(&mut buf, shard_size)).await {
            Ok(result) => result,
            Err(_) => {
                let timeout_error = io::Error::new(ErrorKind::TimedOut, "shard read timed out");
                let error_class = classify_io_error(&timeout_error).as_str();
                if let Some(path) = metrics_path {
                    rustfs_io_metrics::record_get_object_shard_read_observation(
                        path,
                        index,
                        role,
                        read_cost.as_str(),
                        GET_SHARD_READ_OUTCOME_ERROR,
                        error_class,
                        0,
                        read_start.map_or(0.0, |read_start| read_start.elapsed().as_secs_f64()),
                        reader.last_verify_duration().as_secs_f64(),
                    );
                }
                return (Err(Error::from(timeout_error)), true);
            }
        }
    };

    match read_result {
        Ok(n) => {
            debug_assert_eq!(buf.len(), n, "read_appending must grow the buffer by exactly n");
            if let Some(path) = metrics_path {
                rustfs_io_metrics::record_get_object_shard_read_observation(
                    path,
                    index,
                    role,
                    read_cost.as_str(),
                    GET_SHARD_READ_OUTCOME_SUCCESS,
                    GET_SHARD_READ_ERROR_NONE,
                    n,
                    read_start.map_or(0.0, |read_start| read_start.elapsed().as_secs_f64()),
                    reader.last_verify_duration().as_secs_f64(),
                );
            }
            (Ok(buf), false)
        }
        Err(e) => {
            let verify_duration_secs = reader.last_verify_duration().as_secs_f64();
            let error_class = classify_io_error(&e).as_str();
            let should_retire = e.kind() == ErrorKind::TimedOut || is_terminal_read_error(&e);
            if let Some(path) = metrics_path {
                rustfs_io_metrics::record_get_object_shard_read_observation(
                    path,
                    index,
                    role,
                    read_cost.as_str(),
                    GET_SHARD_READ_OUTCOME_ERROR,
                    error_class,
                    0,
                    read_start.map_or(0.0, |read_start| read_start.elapsed().as_secs_f64()),
                    verify_duration_secs,
                );
            }
            (Err(Error::from(e)), should_retire)
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn read_shard<'a, R>(
    index: usize,
    read_cost: ShardReadCost,
    reader: &'a mut Option<BitrotReader<R>>,
    recycled_buf: Option<ShardBuf>,
    shard_size: usize,
    data_shards: usize,
    read_timeout: Duration,
    metrics_path: Option<&'static str>,
) -> ShardReadFuture<'a>
where
    R: crate::erasure::coding::ShardSource + 'a,
{
    let role = shard_role(index, data_shards);
    if let Some(reader) = reader {
        Box::pin(async move {
            let (result, should_retire) = read_shard_result(
                index,
                read_cost,
                reader,
                recycled_buf,
                shard_size,
                data_shards,
                read_timeout,
                metrics_path,
            )
            .await;
            (index, read_cost, result, should_retire)
        })
    } else {
        Box::pin(async move {
            if let Some(path) = metrics_path {
                rustfs_io_metrics::record_get_object_shard_read_observation(
                    path,
                    index,
                    role,
                    read_cost.as_str(),
                    GET_SHARD_READ_OUTCOME_MISSING,
                    GET_SHARD_READ_ERROR_MISSING,
                    0,
                    0.0,
                    0.0,
                );
            }
            (index, read_cost, Err(Error::FileNotFound), false)
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn read_shard_owned<'a, R>(
    index: usize,
    read_cost: ShardReadCost,
    reader: Option<BitrotReader<R>>,
    recycled_buf: Option<ShardBuf>,
    shard_size: usize,
    data_shards: usize,
    read_timeout: Duration,
    metrics_path: Option<&'static str>,
) -> OwnedShardReadFuture<'a, R>
where
    R: crate::erasure::coding::ShardSource + 'a,
{
    let role = shard_role(index, data_shards);
    Box::pin(async move {
        let Some(mut reader) = reader else {
            if let Some(path) = metrics_path {
                rustfs_io_metrics::record_get_object_shard_read_observation(
                    path,
                    index,
                    role,
                    read_cost.as_str(),
                    GET_SHARD_READ_OUTCOME_MISSING,
                    GET_SHARD_READ_ERROR_MISSING,
                    0,
                    0.0,
                    0.0,
                );
            }
            return (index, read_cost, Err(Error::FileNotFound), None, false);
        };
        let (result, should_retire) = read_shard_result(
            index,
            read_cost,
            &mut reader,
            recycled_buf,
            shard_size,
            data_shards,
            read_timeout,
            metrics_path,
        )
        .await;
        (index, read_cost, result, Some(reader), should_retire)
    })
}

#[allow(clippy::too_many_arguments)]
fn launch_owned_shard<'a, R>(
    sets: &mut FuturesUnordered<OwnedShardReadFuture<'a, R>>,
    readers: &mut [Option<BitrotReader<R>>],
    buffers: &mut ShardBufferPool,
    active: &mut [bool],
    scheduled: &mut usize,
    index: usize,
    shard_size: usize,
    data_shards: usize,
    read_cost: ShardReadCost,
    read_timeout: Duration,
    metrics_path: Option<&'static str>,
) -> bool
where
    R: crate::erasure::coding::ShardSource + 'a,
{
    let Some(reader) = readers.get_mut(index).and_then(Option::take) else {
        return false;
    };
    launch_owned_reader(
        sets,
        buffers,
        active,
        scheduled,
        index,
        reader,
        shard_size,
        data_shards,
        read_cost,
        read_timeout,
        metrics_path,
    )
}

#[allow(clippy::too_many_arguments)]
fn launch_owned_reader<'a, R>(
    sets: &mut FuturesUnordered<OwnedShardReadFuture<'a, R>>,
    buffers: &mut ShardBufferPool,
    active: &mut [bool],
    scheduled: &mut usize,
    index: usize,
    reader: BitrotReader<R>,
    shard_size: usize,
    data_shards: usize,
    read_cost: ShardReadCost,
    read_timeout: Duration,
    metrics_path: Option<&'static str>,
) -> bool
where
    R: crate::erasure::coding::ShardSource + 'a,
{
    let recycled_buf = Some(buffers.take(index, shard_size));
    *scheduled += 1;
    active[index] = true;
    sets.push(read_shard_owned(
        index,
        read_cost,
        Some(reader),
        recycled_buf,
        shard_size,
        data_shards,
        read_timeout,
        metrics_path,
    ));
    true
}

pin_project! {
pub(crate) struct ParallelReader<R> {
    #[pin]
    readers: Vec<Option<BitrotReader<R>>>,
    erasure: Erasure,
    offset: usize,
    shard_size: usize,
    shard_file_size: usize,
    data_shards: usize,
    total_shards: usize,
    metrics_path: Option<&'static str>,
    read_costs: Vec<ShardReadCost>,
    read_timeout: Duration,
    verify_reconstruction: bool,
    locality_preference_enabled: bool,
    demand_bound_lockstep: bool,
    // Request-scoped shard buffers keyed by shard index. Keeping ownership in
    // `ParallelReader` avoids dropping unused parity/backup slot buffers between stripes.
    buffers: ShardBufferPool,
    stripe_state: Option<Box<StripeReadState>>,
    // Lockstep-path state (verify_reconstruction == true). `engaged[i]` marks
    // readers that participate in each stripe read: all data slots from the
    // start, parity slots only once a data shard is missing/dead. Unengaged
    // parity stays an unopened deferred reader; `deferred_handles[i]` realigns
    // it to the current stripe when it is engaged mid-object (backlog#923).
    engaged: SmallVec<[bool; INLINE_SHARD_SLOTS]>,
    deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
    // Demand-bound hedges use a fresh deferred reader so cancelling a hedge
    // never consumes the unopened reader reserved for a later stripe.
    deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
    // A latency hedge cancels a stream without proving that its disk failed.
    // Keep those slots available for a stripe-aligned reopen if a later stripe
    // loses another disk and needs the original erasure redundancy.
    hedged_readers: ActiveReaders,
    stripe_index: usize,
    integrity: Option<std::sync::Arc<crate::io_support::shard_integrity::PartProofReader>>,
    repair_evidence: Option<Arc<ShardReadRepair>>,
}
}

impl<R> ParallelReader<R>
where
    R: crate::erasure::coding::ShardSource,
{
    // Readers should handle disk errors before being passed in, ensuring each reader reaches the available number of BitrotReaders
    #[allow(
        dead_code,
        reason = "ParallelReader constructor used only by this file's tests (backlog#1823)"
    )]
    pub fn new(readers: Vec<Option<BitrotReader<R>>>, e: Erasure, offset: usize, total_length: usize) -> Self {
        Self::new_with_metrics_path_read_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            None,
            get_object_disk_read_timeout(),
            false,
        )
    }

    #[allow(dead_code, reason = "constructor used only by this file's tests (backlog#1823)")]
    pub fn new_with_metrics_path(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        metrics_path: Option<&'static str>,
    ) -> Self {
        Self::new_with_metrics_path_read_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            metrics_path,
            get_object_disk_read_timeout(),
            false,
        )
    }

    #[allow(dead_code, reason = "constructor used only by this file's tests (backlog#1823)")]
    pub fn new_with_metrics_path_and_read_costs(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        metrics_path: Option<&'static str>,
        read_costs: Vec<ShardReadCost>,
    ) -> Self {
        Self::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            metrics_path,
            read_costs,
            get_object_disk_read_timeout(),
            false,
        )
    }

    fn new_for_decode(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        metrics_path: Option<&'static str>,
    ) -> Self {
        Self::new_with_metrics_path_read_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            metrics_path,
            get_object_disk_read_timeout(),
            true,
        )
    }

    pub(crate) fn new_with_metrics_path_and_reconstruction_verification(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        metrics_path: Option<&'static str>,
    ) -> Self {
        Self::new_with_metrics_path_read_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            metrics_path,
            get_object_disk_read_timeout(),
            true,
        )
    }

    pub(crate) fn new_with_metrics_path_read_costs_and_reconstruction_verification(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        metrics_path: Option<&'static str>,
        read_costs: Vec<ShardReadCost>,
    ) -> Self {
        Self::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            metrics_path,
            read_costs,
            get_object_disk_read_timeout(),
            true,
        )
    }

    #[allow(dead_code, reason = "constructor used only by this file's tests (backlog#1823)")]
    fn new_with_read_timeout(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        read_timeout: Duration,
    ) -> Self {
        Self::new_with_metrics_path_read_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            None,
            read_timeout,
            false,
        )
    }

    fn new_with_metrics_path_read_timeout_and_reconstruction_verification(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        metrics_path: Option<&'static str>,
        read_timeout: Duration,
        verify_reconstruction: bool,
    ) -> Self {
        Self::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            e,
            offset,
            total_length,
            metrics_path,
            Vec::new(),
            read_timeout,
            verify_reconstruction,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        offset: usize,
        total_length: usize,
        metrics_path: Option<&'static str>,
        mut read_costs: Vec<ShardReadCost>,
        read_timeout: Duration,
        verify_reconstruction: bool,
    ) -> Self {
        let metrics_path = metrics_path.filter(|_| rustfs_io_metrics::get_stage_metrics_enabled());
        let shard_size = e.shard_size();
        let shard_file_size = e.shard_file_size(total_length as i64) as usize;

        let offset = (offset / e.block_size) * shard_size;
        // Slots without an explicit cost use Unknown at lookup time.
        read_costs.truncate(readers.len());

        // Ensure offset does not exceed shard_file_size

        // Default (gate off): every slot is engaged, i.e. the lockstep path
        // reads all live readers on every stripe — the pre-backlog#923
        // behavior. With the gate on, only data slots start engaged; parity is
        // engaged on demand, stripe-aligned through its deferred handle.
        let data_shards = e.data_shards;
        let total_shards = e.data_shards + e.parity_shards;
        let demand_bound_lockstep = get_lockstep_data_shards_only_enabled();
        let engaged: SmallVec<_> = (0..readers.len())
            .map(|index| !demand_bound_lockstep || index < data_shards)
            .collect();
        let hedged_readers = smallvec![false; readers.len()];
        ParallelReader {
            integrity: readers.iter().flatten().find_map(BitrotReader::integrity_proof),
            readers,
            erasure: e,
            offset,
            shard_size,
            shard_file_size,
            data_shards,
            total_shards,
            metrics_path,
            read_costs,
            read_timeout,
            verify_reconstruction,
            locality_preference_enabled: get_shard_locality_preference_enabled(),
            demand_bound_lockstep,
            buffers: ShardBufferPool::new(total_shards),
            stripe_state: None,
            engaged,
            deferred_handles: Vec::new(),
            deferred_reopeners: Vec::new(),
            hedged_readers,
            stripe_index: 0,
            repair_evidence: None,
        }
    }

    /// Build a reconstruction-verifying reader for one q-aligned slice of a
    /// logical EC block. The underlying erasure geometry still determines the
    /// number of data and parity readers, while `read_shard_size` describes the
    /// smaller byte vector that Reed-Solomon should reconstruct for this range.
    ///
    /// The q-range caller opens every reader at the same logical shard offset,
    /// so this reader only needs one local stripe and no global shard cursor.
    fn new_for_quantized_decode(
        readers: Vec<Option<BitrotReader<R>>>,
        e: Erasure,
        read_shard_size: usize,
        metrics_path: Option<&'static str>,
        read_costs: Option<Vec<ShardReadCost>>,
    ) -> Self {
        let mut reader = if let Some(read_costs) = read_costs {
            Self::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
                readers,
                e,
                0,
                0,
                metrics_path,
                read_costs,
                get_object_disk_read_timeout(),
                true,
            )
        } else {
            Self::new_with_metrics_path_read_timeout_and_reconstruction_verification(
                readers,
                e,
                0,
                0,
                metrics_path,
                get_object_disk_read_timeout(),
                true,
            )
        };
        reader.offset = 0;
        reader.shard_size = read_shard_size;
        reader.shard_file_size = read_shard_size;
        // A q-range is already bounded to the exact shard frames needed by the
        // client request.  Keep healthy reads demand-bound as well: read the
        // data quorum and retain parity as stripe-aligned reserves for a failed
        // data reader.  The ordinary GET rollout remains controlled by its
        // deployment gate, while this bounded path avoids paying parity I/O for
        // every small Range request.
        reader.demand_bound_lockstep = true;
        for (index, engaged) in reader.engaged.iter_mut().enumerate() {
            *engaged = index < reader.data_shards;
        }
        reader
    }

    pub(crate) fn with_repair_evidence(mut self, evidence: Arc<ShardReadRepair>) -> Self {
        self.repair_evidence = Some(evidence);
        self
    }

    /// Attach the per-slot deferred stripe handles produced during bitrot
    /// reader setup. Only parity slots are consulted: a handle lets the
    /// lockstep path open a parity shard aligned to the stripe where a data
    /// shard failed, instead of reading every parity shard on every stripe
    /// (backlog#923).
    pub(crate) fn with_deferred_parity_handles(mut self, mut handles: Vec<Option<DeferredReaderStripeHandle>>) -> Self {
        handles.resize_with(self.readers.len(), || None);
        handles.truncate(self.readers.len());
        if self.demand_bound_lockstep
            || (self.integrity.is_some() && get_lockstep_data_shards_only_with_deferred_parity_enabled())
        {
            for (index, handle) in handles.iter().enumerate().skip(self.data_shards) {
                if handle.is_some() {
                    self.engaged[index] = false;
                }
            }
        } else if get_lockstep_data_shards_only_with_deferred_parity_enabled()
            && self.erasure.parity_shards > 1
            && !legacy_stripe_prefetch_enabled()
        {
            // Without per-shard integrity proofs, healthy GETs need only one parity shard
            // (`data_shards + 1` total) to detect any silent/swapped shard corruption via
            // Reed-Solomon consistency verification. Prefer keeping a local parity shard
            // engaged to eliminate remote HTTP/HMAC traffic on healthy multi-node reads, and
            // keep remaining parity shards deferred; if corruption is detected or a shard
            // fails, `read_next_stripe`/`read_lockstep` engages the remaining deferred parity
            // shards on demand aligned to the failing stripe for full localization.
            let preferred_parity = (self.data_shards..self.readers.len())
                .find(|&idx| {
                    self.readers[idx].is_some() && matches!(self.read_costs.get(idx).copied(), Some(ShardReadCost::Local))
                })
                .or_else(|| (self.data_shards..self.readers.len()).find(|&idx| self.readers[idx].is_some()));
            for (index, handle) in handles.iter().enumerate().skip(self.data_shards) {
                if handle.is_some() && Some(index) != preferred_parity {
                    self.engaged[index] = false;
                }
            }
        }
        self.deferred_handles = handles;
        self
    }

    /// Attach factories for fresh readers. A factory must return a
    /// reader already aligned to the requested stripe. Keeping the original
    /// deferred reader in `self.readers` lets a cancelled parity hedge be
    /// discarded without poisoning the next-stripe reserve. Other slots can
    /// use the factory to recover from a latency hedge on an earlier stripe.
    pub(crate) fn with_deferred_parity_reopeners(mut self, mut reopeners: Vec<Option<DeferredReaderReopener<R>>>) -> Self {
        reopeners.resize_with(self.readers.len(), || None);
        reopeners.truncate(self.readers.len());
        self.deferred_reopeners = reopeners;
        self
    }
}

#[allow(clippy::too_many_arguments)]
fn record_shard_read_result(
    shards: &mut [Option<ShardBuf>],
    errs: &mut [Option<Error>],
    retire_readers: &mut ShardIndexes,
    success: &mut usize,
    successful_costs: &mut ShardReadCostCounts,
    i: usize,
    read_cost: ShardReadCost,
    result: Result<ShardBuf, Error>,
    should_retire: bool,
) -> bool {
    match result {
        Ok(v) => {
            shards[i] = Some(v);
            successful_costs.record(read_cost);
            *success += 1;
            false
        }
        Err(e) => {
            errs[i] = Some(e);
            if should_retire {
                retire_readers.push(i);
            }
            true
        }
    }
}

/// A slow or misaligned shard reader is retired once per stripe of every read
/// it lags on. The lines name only a shard index, so one per interval with the
/// suppressed count is enough.
const RETIRED_READER_LOG_INTERVAL_MS: u64 = 5_000;
static ABANDONED_READER_LOGS: rustfs_utils::LogThrottle = rustfs_utils::LogThrottle::new(RETIRED_READER_LOG_INTERVAL_MS);
static UNALIGNED_PARITY_READER_LOGS: rustfs_utils::LogThrottle = rustfs_utils::LogThrottle::new(RETIRED_READER_LOG_INTERVAL_MS);

fn retire_abandoned_readers(errs: &mut [Option<Error>], retire_readers: &mut ShardIndexes, active_readers: &[bool]) {
    for (i, active) in active_readers.iter().enumerate() {
        if !*active {
            continue;
        }

        if errs[i].is_none() {
            errs[i] = Some(Error::from(io::Error::new(ErrorKind::TimedOut, "shard read abandoned after read quorum")));
        }
        retire_readers.push(i);
        if let Some(suppressed) = ABANDONED_READER_LOGS.claim() {
            warn!(shard_index = i, suppressed, "retiring in-flight shard reader after read quorum");
        }
    }
}

const VERIFICATION_QUORUM_STRAGGLER_GRACE_MAX: Duration = Duration::from_millis(350);

fn shard_read_hedge_delay(read_timeout: Duration) -> Option<Duration> {
    if read_timeout.is_zero() {
        None
    } else {
        Some(read_timeout.min(Duration::from_millis(100)))
    }
}

/// Bounded post-hedge grace for an extra reconstruction-verification shard once
/// decode quorum (`data_shards`) has already completed.
///
/// Kept strictly below the internode body-stall cutoff (~`read_timeout / 3`) so
/// a full slow peer (e.g. 4 drives out of 16 in 4x4 EC(12+4)) settles cleanly at
/// decode quorum without triggering `BodyStalled`, while still waiting for normal
/// tail-latency verification shards (e.g. 200ms).
fn verification_quorum_straggler_grace(read_timeout: Duration) -> Option<Duration> {
    if read_timeout.is_zero() {
        return None;
    }
    let fifth = read_timeout / 5;
    if fifth.is_zero() {
        None
    } else {
        Some(fifth.min(VERIFICATION_QUORUM_STRAGGLER_GRACE_MAX))
    }
}

/// Return the number of new deferred parity readers that may be admitted for
/// the current demand-bound stripe.  The window is based on concrete state,
/// not on setup candidates: at most `missing_data + 1` parity reads are useful
/// for a verification quorum, and the global in-flight cap keeps a wide EC
/// layout from opening every remaining shard at once.  As a read completes the
/// caller invokes this again, which refills one slot after a failure or a
/// successful-but-insufficient parity result.
fn demand_bound_parity_admission_limit(shards: &[Option<ShardBuf>], active: &[bool], data_shards: usize) -> usize {
    let missing_data = shards.iter().take(data_shards).filter(|shard| shard.is_none()).count();
    if missing_data == 0 {
        return 0;
    }

    let successes = shards.iter().filter(|shard| shard.is_some()).count();
    let needed_for_verification = (data_shards + 1).saturating_sub(successes);
    let desired = missing_data
        .saturating_add(1)
        .min(needed_for_verification)
        .min(MAX_DEMAND_BOUND_PARITY_IN_FLIGHT);
    let active_parity = active
        .iter()
        .enumerate()
        .skip(data_shards)
        .filter(|(_, is_active)| **is_active)
        .count();
    desired.saturating_sub(active_parity)
}

fn shard_locality_remote_avoid_potential(remote_scheduled: usize, low_cost_available: usize, data_shards: usize) -> usize {
    let theoretical_remote_needed = data_shards.saturating_sub(low_cost_available);
    remote_scheduled.saturating_sub(theoretical_remote_needed)
}

#[allow(clippy::too_many_arguments)]
fn record_scheduled_read_cost(
    read_cost: ShardReadCost,
    locality_preference_enabled: bool,
    low_cost_available: usize,
    data_shards: usize,
    count_remote_as_fallback: bool,
    local_preferred: &mut usize,
    remote_scheduled: &mut usize,
    fallback_to_remote: &mut usize,
) {
    if read_cost.is_low_cost() {
        if locality_preference_enabled {
            *local_preferred += 1;
        }
    } else if read_cost.is_remote() {
        *remote_scheduled += 1;
        if locality_preference_enabled && (count_remote_as_fallback || low_cost_available < data_shards) {
            *fallback_to_remote += 1;
        }
    }
}

impl<R> ParallelReader<R>
where
    R: crate::erasure::coding::ShardSource,
{
    #[hotpath::measure(impl_type = "ParallelReader")]
    pub async fn read(&mut self) -> StripeReadOutput {
        let mut state = StripeReadState::with_slot_count(self.readers.len(), self.data_shards);
        self.read_into_state(&mut state).await;
        state.into_parts()
    }

    pub(crate) fn read_shape(&self) -> (usize, usize) {
        self.readers.iter().flatten().fold((0, 0), |(frames, dispatches), reader| {
            (
                frames.saturating_add(reader.last_frame_count()),
                dispatches.saturating_add(reader.last_read_dispatch_count()),
            )
        })
    }

    async fn read_into_state(&mut self, state: &mut StripeReadState) {
        // On the reconstruction-verifying GET path, read every live shard reader
        // in lockstep so all readers advance one block per stripe and stay
        // mutually aligned. The adaptive data-first path below only reads
        // `data_shards` readers per stripe and pulls in a parity reader as a
        // substitute on demand; a parity reader first used mid-object is still
        // positioned at its stream start (block 0) and returns an earlier stripe
        // than the data shards, producing "inconsistent read source shards" and
        // truncating large-object GETs under concurrency (backlog#832).
        if self.verify_reconstruction {
            self.read_lockstep(state).await;
            return;
        }
        // if self.readers.len() != self.total_shards {
        //     return Err(io::Error::new(ErrorKind::InvalidInput, "Invalid number of readers"));
        // }
        let num_readers = self.readers.len();
        state.reset(num_readers, self.data_shards);

        let shard_size = if self.offset + self.shard_size > self.shard_file_size {
            self.shard_file_size - self.offset
        } else {
            self.shard_size
        };

        if shard_size == 0 {
            return;
        }

        // Advance to the next stripe so the following read() computes the correct
        // (possibly shorter, final) stripe length. `offset` previously never
        // advanced, so every stripe after the first reused the first stripe's
        // geometry; combined with BitrotReader now rejecting short reads, the
        // per-stripe expected length must be exact (backlog#799 B2). `self.offset`
        // is only read above to derive `shard_size`, so advancing here is safe.
        self.offset += shard_size;

        let (shards, errs) = state.parts_mut();
        let read_costs = self.read_costs.as_slice();
        let locality_preference_enabled = self.locality_preference_enabled;
        let (mut low_cost_available, mut remote_available) = (0, 0);
        for (&cost, reader) in read_costs.iter().zip(&self.readers) {
            if reader.is_some() {
                low_cost_available += usize::from(cost.is_low_cost());
                remote_available += usize::from(cost.is_remote());
            }
        }
        let mut successful_costs = ShardReadCostCounts::default();
        let mut local_preferred = 0usize;
        let mut fallback_to_remote = 0usize;
        let mut remote_scheduled = 0usize;

        self.buffers.ensure_slots(num_readers);

        let mut retire_readers = ShardIndexes::new();
        if num_readers >= self.data_shards {
            let mut reader_iter = ReaderLaunchIter::new(&mut self.readers, read_costs, locality_preference_enabled);
            let mut sets = FuturesUnordered::new();
            let mut active_readers: ActiveReaders = smallvec![false; num_readers];
            let stripe_read_start = self.metrics_path.map(|_| Instant::now());
            let mut scheduled = 0usize;
            for _ in 0..self.data_shards {
                if let Some((i, reader)) = reader_iter.next() {
                    let has_reader = reader.is_some();
                    // Only claim a request-scoped buffer when a shard will actually be read.
                    let recycled_buf = if has_reader {
                        Some(self.buffers.take(i, shard_size))
                    } else {
                        None
                    };
                    let read_cost = read_costs.get(i).copied().unwrap_or(ShardReadCost::Unknown);
                    record_scheduled_read_cost(
                        read_cost,
                        locality_preference_enabled,
                        low_cost_available,
                        self.data_shards,
                        false,
                        &mut local_preferred,
                        &mut remote_scheduled,
                        &mut fallback_to_remote,
                    );
                    scheduled += 1;
                    active_readers[i] = has_reader;
                    sets.push(read_shard(
                        i,
                        read_cost,
                        reader,
                        recycled_buf,
                        shard_size,
                        self.data_shards,
                        self.read_timeout,
                        self.metrics_path,
                    ));
                }
            }

            let mut success = 0;
            let mut completed = 0usize;
            let mut failed = 0usize;
            let mut first_shard_recorded = false;
            let mut pending = sets.len();
            let mut scheduled_all = false;
            loop {
                let item = if !scheduled_all {
                    match shard_read_hedge_delay(self.read_timeout) {
                        Some(hedge_delay) => {
                            let hedge_sleep = tokio::time::sleep(hedge_delay);
                            tokio::pin!(hedge_sleep);
                            tokio::select! {
                                item = sets.next() => item,
                                _ = &mut hedge_sleep => {
                                    if let Some((next_i, next_reader)) = reader_iter.next() {
                                        let has_reader = next_reader.is_some();
                                        let recycled_buf = if has_reader {
                                            Some(self.buffers.take(next_i, shard_size))
                                        } else {
                                            None
                                        };
                                        let next_read_cost = read_costs.get(next_i).copied().unwrap_or(ShardReadCost::Unknown);
                                        record_scheduled_read_cost(
                                            next_read_cost,
                                            locality_preference_enabled,
                                            low_cost_available,
                                            self.data_shards,
                                            true,
                                            &mut local_preferred,
                                            &mut remote_scheduled,
                                            &mut fallback_to_remote,
                                        );
                                        active_readers[next_i] = has_reader;
                                        scheduled += 1;
                                        pending += 1;
                                        sets.push(read_shard(
                                            next_i,
                                            next_read_cost,
                                            next_reader,
                                            recycled_buf,
                                            shard_size,
                                            self.data_shards,
                                            self.read_timeout,
                                            self.metrics_path,
                                        ));
                                    } else {
                                        scheduled_all = true;
                                    }
                                    continue;
                                }
                            }
                        }
                        None => sets.next().await,
                    }
                } else {
                    sets.next().await
                };

                let Some((i, read_cost, result, should_retire)) = item else {
                    break;
                };

                pending = pending.saturating_sub(1);
                active_readers[i] = false;
                completed += 1;
                if !first_shard_recorded {
                    if let Some(path) = self.metrics_path {
                        record_get_stage_duration_if_enabled(path, GET_STAGE_STRIPE_READ_FIRST_SHARD, stripe_read_start);
                    }
                    first_shard_recorded = true;
                }

                let result_is_err = record_shard_read_result(
                    shards,
                    errs,
                    &mut retire_readers,
                    &mut success,
                    &mut successful_costs,
                    i,
                    read_cost,
                    result,
                    should_retire,
                );
                if result_is_err {
                    failed += 1;
                    if let Some((next_i, next_reader)) = reader_iter.next() {
                        let has_reader = next_reader.is_some();
                        let recycled_buf = if has_reader {
                            Some(self.buffers.take(next_i, shard_size))
                        } else {
                            None
                        };
                        let next_read_cost = read_costs.get(next_i).copied().unwrap_or(ShardReadCost::Unknown);
                        record_scheduled_read_cost(
                            next_read_cost,
                            locality_preference_enabled,
                            low_cost_available,
                            self.data_shards,
                            true,
                            &mut local_preferred,
                            &mut remote_scheduled,
                            &mut fallback_to_remote,
                        );
                        scheduled += 1;
                        active_readers[next_i] = has_reader;
                        pending += 1;
                        sets.push(read_shard(
                            next_i,
                            next_read_cost,
                            next_reader,
                            recycled_buf,
                            shard_size,
                            self.data_shards,
                            self.read_timeout,
                            self.metrics_path,
                        ));
                    } else {
                        scheduled_all = true;
                    }
                }

                if success >= self.data_shards {
                    break;
                }

                if success + pending < self.data_shards {
                    break;
                }
            }

            if success >= self.data_shards {
                while let Some(Some((i, read_cost, result, should_retire))) = sets.next().now_or_never() {
                    active_readers[i] = false;
                    completed += 1;
                    if record_shard_read_result(
                        shards,
                        errs,
                        &mut retire_readers,
                        &mut success,
                        &mut successful_costs,
                        i,
                        read_cost,
                        result,
                        should_retire,
                    ) {
                        failed += 1;
                    }
                }
                retire_abandoned_readers(errs, &mut retire_readers, &active_readers);
            }

            if let Some(path) = self.metrics_path {
                record_get_stage_duration_if_enabled(path, GET_STAGE_STRIPE_READ_QUORUM, stripe_read_start);
                rustfs_io_metrics::record_get_object_shard_read_fanout(path, scheduled, completed, success, failed);
                if locality_preference_enabled {
                    let remote_avoided = remote_available.saturating_sub(remote_scheduled);
                    rustfs_io_metrics::record_get_object_shard_locality_policy(
                        path,
                        local_preferred,
                        remote_avoided,
                        fallback_to_remote,
                    );
                } else {
                    let remote_avoid_potential =
                        shard_locality_remote_avoid_potential(remote_scheduled, low_cost_available, self.data_shards);
                    rustfs_io_metrics::record_get_object_shard_locality_observe_only(
                        path,
                        remote_scheduled,
                        remote_avoid_potential,
                    );
                    rustfs_io_metrics::record_get_object_shard_locality_policy_disabled(path);
                }
            }
        }

        if let Some(path) = self.metrics_path {
            rustfs_io_metrics::record_get_object_shard_read_cost_summary(
                path,
                successful_costs.local,
                successful_costs.same_node,
                successful_costs.remote,
                successful_costs.unknown,
                low_cost_available,
                successful_costs.low_cost(),
                self.data_shards,
                low_cost_available >= self.data_shards,
            );
        }

        for i in retire_readers {
            self.readers[i] = None;
        }
    }

    /// Lockstep stripe read for the reconstruction-verifying GET path.
    ///
    /// Reads every *engaged* shard reader exactly once per stripe and waits for
    /// all of them, so all engaged readers advance by one block per stripe and
    /// remain mutually block-aligned. This preserves the alignment invariant
    /// that removed the "inconsistent read source shards" desync (backlog#832):
    /// a reader must never contribute a block from a different stripe than the
    /// rest of the set.
    ///
    /// While the object is healthy only the data shards are engaged, so a
    /// healthy GET reads exactly `data_shards` shards per stripe instead of all
    /// `data + parity` shards (backlog#923). Parity slots stay unopened
    /// deferred readers; when a data shard is missing or dies at stripe `k`,
    /// enough parity readers are engaged — realigned to stripe `k` through
    /// their [`DeferredReaderStripeHandle`] — to restore the decode quorum
    /// *plus one extra shard* so reconstruction verification still has a
    /// source to check against (`erasure.rs` only verifies when
    /// `available_shards > data_shards`).
    ///
    /// Any reader that errors is retired for the rest of the object — data and
    /// newly engaged parity alike: a streaming shard read that failed mid-block
    /// can no longer be trusted to be aligned, so re-reading it on a later
    /// stripe would reintroduce the desync. A parity reader that cannot be
    /// realigned (no pending deferred handle) is likewise retired instead of
    /// being read out of position.
    async fn read_lockstep(&mut self, state: &mut StripeReadState) {
        if self.demand_bound_lockstep {
            self.read_lockstep_demand_bound(state).await;
            return;
        }

        let num_readers = self.readers.len();
        state.reset(num_readers, self.data_shards);
        let shard_size = if self.offset + self.shard_size > self.shard_file_size {
            self.shard_file_size - self.offset
        } else {
            self.shard_size
        };

        let (shards, errs) = state.parts_mut();
        if shard_size == 0 {
            return;
        }

        // Advance to the next stripe (see the matching note in `read`); the
        // lockstep path must track stripe geometry identically (backlog#799 B2).
        self.offset += shard_size;
        let stripe_index = self.stripe_index;
        self.stripe_index += 1;

        self.buffers.ensure_slots(num_readers);

        // Engage parity up front when data slots are already known to be
        // missing (offline at setup or retired on an earlier stripe), or when
        // RS verification needs a live parity shard (`self.integrity.is_none()`)
        // and no engaged parity reader remains, so the substitute reads run in
        // parallel with the surviving data reads.
        let need_verification_parity = self.integrity.is_none() && self.erasure.parity_shards > 0;
        let missing_data_readers = self.readers.iter().take(self.data_shards).filter(|r| r.is_none()).count();
        let want = if missing_data_readers > 0 {
            // One extra engaged parity beyond the reconstruction quorum keeps
            // reconstruction verification effective: with exactly
            // `data_shards` available shards the verification would silently
            // turn itself off.
            missing_data_readers + 1
        } else if need_verification_parity {
            1
        } else {
            0
        };
        if want > 0 {
            let mut have = (self.data_shards..num_readers)
                .filter(|&i| self.engaged[i] && self.readers[i].is_some())
                .count();
            for idx in self.data_shards..num_readers {
                if have >= want {
                    break;
                }
                if self.readers[idx].is_some() && !self.engaged[idx] && self.try_engage_parity(idx, stripe_index) {
                    have += 1;
                }
            }
        }

        // Pre-claim per-slot buffers so the `self.readers` borrow below stays
        // disjoint from `self.buffers`; `Some(buffer)` also records which slots
        // participate, avoiding a per-stripe sidecar allocation.
        let mut bufs: ShardBuffers = SmallVec::with_capacity(num_readers);
        for i in 0..num_readers {
            bufs.push(if self.engaged[i] && self.readers[i].is_some() {
                Some(self.buffers.take(i, shard_size))
            } else {
                None
            });
        }

        let data_shards = self.data_shards;
        let reconstruction_quorum = if need_verification_parity {
            data_shards + 1
        } else {
            data_shards
        };

        let read_timeout = self.read_timeout;
        let metrics_path = self.metrics_path;
        let locality_preference_enabled = self.locality_preference_enabled;
        let stripe_read_start = metrics_path.map(|_| Instant::now());
        let has_unengaged_parity = (data_shards..num_readers).any(|i| self.readers[i].is_some() && !self.engaged[i]);

        let mut retire_readers = ShardIndexes::new();
        let mut scheduled = 0usize;
        let mut success = 0usize;
        let mut completed = 0usize;
        let mut failed = 0usize;
        let mut first_shard_recorded = false;
        let mut hedged = false;
        // Scope the reader borrow (held by `reader_iter`/`sets`) so it is released
        // before the retirement pass mutates `self.readers` below.
        {
            let mut sets = FuturesUnordered::new();
            let reader_iter = ReaderLaunchIter::new(&mut self.readers, self.read_costs.as_slice(), locality_preference_enabled);
            for (i, reader) in reader_iter {
                if reader.is_none() {
                    continue;
                }
                let Some(recycled_buf) = bufs[i].take() else {
                    continue;
                };
                let read_cost = self.read_costs.get(i).copied().unwrap_or(ShardReadCost::Unknown);
                scheduled += 1;
                sets.push(read_shard(
                    i,
                    read_cost,
                    reader,
                    Some(recycled_buf),
                    shard_size,
                    data_shards,
                    read_timeout,
                    metrics_path,
                ));
            }

            // Hedge the straggler. Once every healthy shard has had `hedge_delay`
            // to return, stop waiting out the full per-shard `read_timeout` for a
            // slow shard: cancel the still-pending reads and let the stripe-aligned
            // parity substitution below cover their slots — but only when enough
            // unengaged parity remains to reconstruct them, otherwise keep waiting.
            // A slow shard here otherwise stalls the whole stripe (and the GET's
            // first byte) until the 10s read timeout fires: the large-object GET
            // first-byte tail seen in backlog#1156.
            let hedge_delay = shard_read_hedge_delay(read_timeout);
            let hedge_sleep = hedge_delay.map(tokio::time::sleep);
            tokio::pin!(hedge_sleep);
            let mut verification_grace_deadline: Option<tokio::time::Instant> = None;
            loop {
                let item = match hedge_sleep.as_mut().as_pin_mut() {
                    Some(sleep) if !hedged => {
                        tokio::select! {
                            biased;
                            item = sets.next() => item,
                            _ = sleep => {
                                hedged = true;
                                // Stop waiting for the straggler(s) only once the stripe
                                // can be finished without them: either every data shard
                                // is already in (no reconstruction needed), or there are
                                // at least `data_shards + 1` shards — decode quorum plus
                                // a reconstruction-verification source, so a missing data
                                // shard is reconstructed *and* verified, never settled at
                                // exactly `data_shards` (which would silently skip
                                // verification, erasure.rs). In the read-all default every
                                // slot is engaged, so `sets` already holds data + parity
                                // and this stops one slow shard from stalling the stripe
                                // (and the GET's first byte) for the full read timeout
                                // (backlog#1156). Otherwise, if decode quorum (`data_shards`)
                                // is already present, wait a bounded grace for an extra
                                // verification shard before retiring severely stalled peers.
                                let succeeded = shards.iter().filter(|shard| shard.is_some()).count();
                                let data_missing = shards.iter().take(data_shards).any(|shard| shard.is_none());
                                // When RS verification requires a parity shard (`need_verification_parity`),
                                // only break on `!data_missing` if an unengaged deferred parity shard exists
                                // for immediate post-hedge substitution; otherwise wait the bounded
                                // `verification_quorum_straggler_grace` so the sole parity shard is not
                                // retired prematurely at the 100ms hedge.
                                if succeeded >= reconstruction_quorum
                                    || (!data_missing && (!need_verification_parity || has_unengaged_parity))
                                {
                                    break;
                                }
                                if succeeded >= data_shards {
                                    verification_grace_deadline = verification_quorum_straggler_grace(read_timeout)
                                        .map(|grace| tokio::time::Instant::now() + grace);
                                }
                                continue;
                            }
                        }
                    }
                    _ => match verification_grace_deadline {
                        Some(deadline) => {
                            tokio::select! {
                                biased;
                                item = sets.next() => item,
                                _ = tokio::time::sleep_until(deadline) => {
                                    break;
                                }
                            }
                        }
                        None => sets.next().await,
                    },
                };
                let Some((i, _read_cost, result, _should_retire)) = item else {
                    break;
                };
                completed += 1;
                if !first_shard_recorded {
                    if let Some(path) = metrics_path {
                        record_get_stage_duration_if_enabled(path, GET_STAGE_STRIPE_READ_FIRST_SHARD, stripe_read_start);
                    }
                    first_shard_recorded = true;
                }
                match result {
                    Ok(v) => {
                        shards[i] = Some(v);
                        success += 1;
                    }
                    Err(e) => {
                        errs[i] = Some(e);
                        retire_readers.push(i);
                        failed += 1;
                    }
                }
                // Once the hedge has fired, stop as soon as the stripe can finish
                // (all data present, or the decode+verification quorum) rather than
                // draining every straggler — a shard that resolves just after the
                // hedge must not pull the first byte back out to the read timeout.
                // Gated on `hedged` so a healthy stripe still reads every shard
                // (the read-all default invariant, backlog#923 gate off).
                if hedged {
                    let succeeded = shards.iter().filter(|shard| shard.is_some()).count();
                    let data_missing = shards.iter().take(data_shards).any(|shard| shard.is_none());
                    if succeeded >= reconstruction_quorum
                        || (!data_missing && (!need_verification_parity || has_unengaged_parity))
                    {
                        break;
                    }
                    if verification_grace_deadline.is_none() && succeeded >= data_shards {
                        verification_grace_deadline =
                            verification_quorum_straggler_grace(read_timeout).map(|grace| tokio::time::Instant::now() + grace);
                    }
                }
            }
        }

        // Real peer read errors retire their slot permanently; never reopen them.
        for &i in &retire_readers {
            if let Some(reopener) = self.deferred_reopeners.get_mut(i) {
                *reopener = None;
            }
        }

        // Retire any shard the hedge left in flight: dropping `sets` above
        // cancelled its read, so the reader is now at an indeterminate stream
        // position and can never be block-aligned again — the same reason a
        // mid-block read error retires a reader. Its slot stays missing and is
        // covered by the stripe-aligned parity substitution below.
        if hedged {
            for i in 0..num_readers {
                if self.engaged[i] && self.readers[i].is_some() && shards[i].is_none() && errs[i].is_none() {
                    errs[i] = Some(Error::from(io::Error::new(ErrorKind::TimedOut, "shard read hedged after a slow shard")));
                    retire_readers.push(i);
                    self.hedged_readers[i] = self.deferred_reopeners.get(i).is_some_and(Option::is_some);
                }
            }
        }
        for i in retire_readers.drain(..) {
            self.readers[i] = None;
        }

        // A data shard may have died or been hedged this stripe. The unengaged
        // parity readers are still unopened, so they can be aligned to *this*
        // stripe and read now: engage them one at a time until the stripe has
        // `data_shards + 1` successful shards (decode quorum plus one
        // reconstruction-verification source) or parity runs out. In the read-all
        // default (`RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE` off) every parity
        // slot is already engaged, so `!self.engaged[idx]` finds nothing and this
        // loop is a no-op — the hedged data shard is reconstructed from the parity
        // already read above. Previously hedged or setup-skipped slow shards are
        // reopened only when surviving healthy shards fall below `data_shards`.
        loop {
            let success_now = shards.iter().filter(|shard| shard.is_some()).count();
            let data_shard_missing = shards.iter().take(data_shards).any(|shard| shard.is_none());
            let still_need_verification_parity = need_verification_parity && success_now < reconstruction_quorum;
            if (!data_shard_missing && !still_need_verification_parity) || success_now >= reconstruction_quorum {
                break;
            }
            let deferred_parity = (data_shards..num_readers).find(|&i| self.readers[i].is_some() && !self.engaged[i]);
            let fallback_reopen = if success_now < data_shards {
                self.hedged_readers
                    .iter()
                    .enumerate()
                    .find_map(|(i, &was_hedged)| (was_hedged && errs[i].is_none()).then_some(i))
                    .or_else(|| {
                        (0..num_readers).find(|&i| {
                            self.readers[i].is_none()
                                && shards[i].is_none()
                                && errs[i].is_none()
                                && self.deferred_reopeners.get(i).is_some_and(Option::is_some)
                        })
                    })
            } else {
                None
            };
            let Some(idx) = deferred_parity.or(fallback_reopen) else {
                break;
            };
            if self.hedged_readers[idx] {
                // Never resume the canceled stream: its last read may have
                // consumed a partial block. A fresh reader starts at this
                // stripe, and an actual read error retires it permanently.
                self.hedged_readers[idx] = false;
                self.readers[idx] = self.deferred_reopeners[idx].as_ref().and_then(|reopen| reopen(stripe_index));
                if self.readers[idx].is_none() {
                    continue;
                }
            } else if self.readers[idx].is_none() {
                // Setup skipped a deprioritized/straggler shard to avoid
                // stalling healthy reads. Reopen it once only when surviving
                // shards drop below decode quorum.
                self.readers[idx] = self.deferred_reopeners[idx].take().and_then(|reopen| reopen(stripe_index));
                if self.readers[idx].is_none() {
                    continue;
                }
                self.engaged[idx] = true;
            } else if !self.try_engage_parity(idx, stripe_index) {
                continue;
            }
            let read_cost = self.read_costs.get(idx).copied().unwrap_or(ShardReadCost::Unknown);
            let recycled_buf = Some(self.buffers.take(idx, shard_size));
            scheduled += 1;
            let (i, _read_cost, result, _should_retire) = read_shard(
                idx,
                read_cost,
                &mut self.readers[idx],
                recycled_buf,
                shard_size,
                data_shards,
                read_timeout,
                metrics_path,
            )
            .await;
            completed += 1;
            match result {
                Ok(v) => {
                    shards[i] = Some(v);
                    success += 1;
                }
                Err(e) => {
                    errs[i] = Some(e);
                    retire_readers.push(i);
                    if let Some(reopener) = self.deferred_reopeners.get_mut(i) {
                        *reopener = None;
                    }
                    failed += 1;
                }
            }
        }

        if let Some(path) = metrics_path {
            record_get_stage_duration_if_enabled(path, GET_STAGE_STRIPE_READ_QUORUM, stripe_read_start);
            rustfs_io_metrics::record_get_object_shard_read_fanout(path, scheduled, completed, success, failed);
        }

        for i in retire_readers {
            self.readers[i] = None;
        }
    }

    /// Demand-bound data-shards-only lockstep stripe read.
    ///
    /// The ordinary lockstep path can cancel every in-flight reader once it
    /// has a quorum because all of its parity readers are already engaged.
    /// Copy sources and the data-shards-only rollout gate keep parity unopened
    /// until a data reader is missing. A hedge therefore has to race the
    /// deferred parity reads against the original data reads and may retire the
    /// latter only after parity has produced an actual decode-plus-verification
    /// quorum. The futures own their readers so disjoint data/parity slots can
    /// be admitted while the other group is still pending; dropping an
    /// abandoned future retires its stream without leaving a borrowed slot
    /// behind.
    async fn read_lockstep_demand_bound(&mut self, state: &mut StripeReadState) {
        let num_readers = self.readers.len();
        state.reset(num_readers, self.data_shards);
        let shard_size = if self.offset + self.shard_size > self.shard_file_size {
            self.shard_file_size - self.offset
        } else {
            self.shard_size
        };

        let (shards, errs) = state.parts_mut();
        if shard_size == 0 {
            return;
        }

        self.offset += shard_size;
        let stripe_index = self.stripe_index;
        self.stripe_index += 1;
        self.buffers.ensure_slots(num_readers);

        // A data slot retired on an earlier stripe is already missing.  The
        // bounded parity launcher below admits enough substitutes before the
        // first data future is polled, preserving the lockstep alignment.
        let missing_data_readers = self.readers.iter().take(self.data_shards).filter(|r| r.is_none()).count();

        let data_shards = self.data_shards;
        let reconstruction_quorum = if self.integrity.is_some() {
            data_shards
        } else {
            data_shards + 1
        };
        let read_timeout = self.read_timeout;
        let metrics_path = self.metrics_path;
        let stripe_read_start = metrics_path.map(|_| Instant::now());
        let mut retire_readers = ShardIndexes::new();
        let mut scheduled = 0usize;
        let mut success = 0usize;
        let mut completed = 0usize;
        let mut failed = 0usize;
        let mut first_shard_recorded = false;
        let mut active: ActiveReaders = smallvec![false; num_readers];
        let mut temporary_parity: ActiveReaders = smallvec![false; num_readers];
        // A deferred parity slot is attempted at most once per stripe. A
        // failed disposable hedge keeps its unopened reserve for the next
        // stripe, but must not be relaunched in a tight same-stripe retry
        // loop (which would defeat the bounded fan-out and amplify a remote
        // outage).
        let mut attempted_parity: ActiveReaders = smallvec![false; num_readers];
        // Once a data reader has returned an error (or was already missing at
        // setup), the loss is permanent for lockstep alignment. Use the
        // deferred handle and keep parity engaged across subsequent stripes;
        // disposable reopeners are reserved for an as-yet unresolved slow
        // data reader.
        let mut data_failure_seen = missing_data_readers > 0;
        let mut sets: FuturesUnordered<OwnedShardReadFuture<'_, R>> = FuturesUnordered::new();
        // Once a deferred parity reader has been admitted, a concrete
        // `data_shards + 1` result is enough to finish a degraded stripe and
        // abandon only the still-pending readers.  Setup counts never set this
        // flag: they are candidates, not successful shards.
        let mut fallback_admitted = false;

        // Move engaged readers into owned futures.  This leaves the slots free
        // so a deferred parity reader can be admitted while these reads wait.
        for i in 0..num_readers {
            if !self.engaged[i] || self.readers[i].is_none() {
                continue;
            }
            let read_cost = self.read_costs.get(i).copied().unwrap_or(ShardReadCost::Unknown);
            let _ = launch_owned_shard(
                &mut sets,
                &mut self.readers,
                &mut self.buffers,
                &mut active,
                &mut scheduled,
                i,
                shard_size,
                data_shards,
                read_cost,
                read_timeout,
                metrics_path,
            );
        }

        if missing_data_readers > 0 {
            let want = (missing_data_readers + 1).min(MAX_DEMAND_BOUND_PARITY_IN_FLIGHT);
            if self.launch_demand_bound_parity(
                stripe_index,
                want,
                &mut sets,
                &mut active,
                &mut temporary_parity,
                &mut attempted_parity,
                false,
                &mut scheduled,
                shard_size,
                data_shards,
                read_timeout,
                metrics_path,
            ) > 0
            {
                fallback_admitted = true;
            }
        }

        let hedge_delay = shard_read_hedge_delay(read_timeout);
        let hedge_sleep = hedge_delay.map(tokio::time::sleep);
        tokio::pin!(hedge_sleep);
        let mut hedged = false;

        loop {
            let item = if !hedged {
                match hedge_sleep.as_mut().as_pin_mut() {
                    Some(sleep) => tokio::select! {
                        biased;
                        item = sets.next() => item,
                        _ = sleep => {
                            hedged = true;
                            // Do not cancel a pending data read based on setup
                            // counts.  Admit every still-unengaged parity
                            // reader as a bounded hedge batch; only concrete
                            // successful results below can satisfy the quorum.
                            let data_missing = shards.iter().take(data_shards).any(|shard| shard.is_none());
                            if data_missing {
                                let launched = self.launch_demand_bound_parity(
                                    stripe_index,
                                    demand_bound_parity_admission_limit(shards, &active, data_shards),
                                    &mut sets,
                                    &mut active,
                                    &mut temporary_parity,
                                    &mut attempted_parity,
                                    true,
                                    &mut scheduled,
                                    shard_size,
                                    data_shards,
                                    read_timeout,
                                    metrics_path,
                                );
                                if launched > 0 {
                                    fallback_admitted = true;
                                }
                            }
                            continue;
                        }
                    },
                    None => sets.next().await,
                }
            } else {
                sets.next().await
            };

            let Some((i, _read_cost, result, reader, should_retire)) = item else {
                // A fast failure can drain the initial data futures before the
                // hedge timer fires (and a zero timeout intentionally has no
                // timer).  Do not return a false quorum just because the
                // FuturesUnordered is momentarily empty: admit the deferred
                // parity candidates and race them now.
                let data_missing = shards.iter().take(data_shards).any(|shard| shard.is_none());
                data_failure_seen |= errs.iter().take(data_shards).any(Option::is_some);
                if data_missing && success < reconstruction_quorum {
                    let launched = self.launch_demand_bound_parity(
                        stripe_index,
                        demand_bound_parity_admission_limit(shards, &active, data_shards),
                        &mut sets,
                        &mut active,
                        &mut temporary_parity,
                        &mut attempted_parity,
                        !data_failure_seen,
                        &mut scheduled,
                        shard_size,
                        data_shards,
                        read_timeout,
                        metrics_path,
                    );
                    if launched > 0 {
                        fallback_admitted = true;
                        continue;
                    }
                }
                break;
            };
            let result_failed = result.is_err();
            active[i] = false;
            completed += 1;
            if !first_shard_recorded {
                if let Some(path) = metrics_path {
                    record_get_stage_duration_if_enabled(path, GET_STAGE_STRIPE_READ_FIRST_SHARD, stripe_read_start);
                }
                first_shard_recorded = true;
            }

            match result {
                Ok(v) => {
                    shards[i] = Some(v);
                    success += 1;
                    // A successful reader consumed exactly one aligned stripe
                    // and remains usable on the following stripe.
                    if temporary_parity[i] {
                        // A reopener hedge is disposable.  Keep the unopened
                        // reserve untouched even when the hedge wins: promoting
                        // the one-stripe reader would make every later healthy
                        // stripe read parity and would leave a reset/timeout
                        // without a way to reopen it at the next stripe.
                        drop(reader);
                        self.engaged[i] = false;
                    } else if !should_retire {
                        self.readers[i] = reader;
                    }
                }
                Err(e) => {
                    failed += 1;
                    if i < data_shards {
                        data_failure_seen = true;
                    }
                    if temporary_parity[i] {
                        // A disposable hedge reader is independent of the
                        // unopened deferred reserve. Its timeout/reset may be
                        // transient, so discard only the hedge and keep the
                        // reserve available for a later stripe. The factory
                        // already removed a slot when it could not produce an
                        // aligned reader at all; an error after launch must
                        // not turn that setup failure policy into permanent
                        // disk retirement. Do not publish this disposable
                        // error into `errs`: `emit_decoded_stripe` uses that
                        // vector for terminal FileNotFound/FileCorrupt
                        // attribution, and a speculative failure must not
                        // fail a stripe that later reaches a real quorum.
                        self.engaged[i] = false;
                    } else {
                        if let Some(evidence) = &self.repair_evidence {
                            evidence.observe(&[Some(e.clone())]);
                        }
                        errs[i] = Some(e);
                        // Lockstep cannot safely reuse a reader after any
                        // error, even when the low-level classifier called it
                        // nonfatal.
                        self.readers[i] = None;
                        retire_readers.push(i);
                    }
                }
            }

            // A degraded stripe should keep a small parity window full.  Admit
            // it immediately after any result (especially a fast data error,
            // or a zero-timeout read where no hedge timer exists).  Refill one
            // slot after a parity failure/success rather than opening every
            // candidate at once.  Pending data futures stay in `sets` and can
            // still win the race if the source recovers.
            let data_missing = shards.iter().take(data_shards).any(|shard| shard.is_none());
            if data_missing && success < reconstruction_quorum && (result_failed || fallback_admitted) {
                let launched = self.launch_demand_bound_parity(
                    stripe_index,
                    demand_bound_parity_admission_limit(shards, &active, data_shards),
                    &mut sets,
                    &mut active,
                    &mut temporary_parity,
                    &mut attempted_parity,
                    !data_failure_seen,
                    &mut scheduled,
                    shard_size,
                    data_shards,
                    read_timeout,
                    metrics_path,
                );
                if launched > 0 {
                    fallback_admitted = true;
                }
            }

            // Once a real quorum is present, abandon only the still-pending
            // futures.  If a parity read failed, the pending original data
            // reader remains in the race and can still rescue the stripe; no
            // optimistic setup count may retire it early.  A healthy stripe
            // can also finish as soon as every data shard has returned, even
            // when the hedge timer has not fired.
            let succeeded = shards.iter().filter(|shard| shard.is_some()).count();
            let data_missing = shards.iter().take(data_shards).any(|shard| shard.is_none());
            if !data_missing {
                break;
            }
            if (fallback_admitted || data_failure_seen) && succeeded >= reconstruction_quorum {
                break;
            }
        }

        // Dropping `sets` cancels all remaining owned reads.  A temporary
        // parity hedge has an untouched deferred reserve in `self.readers`, so
        // it can be abandoned without poisoning the next stripe. All other
        // active readers were consumed in this stripe and must be retired.
        for i in 0..num_readers {
            if active[i] {
                if temporary_parity[i] {
                    // The factory reader is disposable; leave the original
                    // deferred reader unengaged and available for a later
                    // stripe.
                    self.engaged[i] = false;
                    continue;
                }
                if shards[i].is_none() && errs[i].is_none() {
                    errs[i] = Some(Error::from(io::Error::new(ErrorKind::TimedOut, "shard read hedged after a slow shard")));
                    retire_readers.push(i);
                }
                self.readers[i] = None;
            }
        }
        drop(sets);

        if let Some(path) = metrics_path {
            record_get_stage_duration_if_enabled(path, GET_STAGE_STRIPE_READ_QUORUM, stripe_read_start);
            rustfs_io_metrics::record_get_object_shard_read_fanout(path, scheduled, completed, success, failed);
        }

        for i in retire_readers {
            self.readers[i] = None;
        }
    }

    /// Launch a bounded demand admission for deferred parity. `disposable`
    /// selects a speculative hedge (a fresh reopener whose reserve remains
    /// unopened) versus a confirmed loss (the deferred handle is engaged and
    /// retained across stripes). Tests and legacy callers without a reopener
    /// use the handle-based reader as a persistent fallback.
    #[allow(clippy::too_many_arguments)]
    fn launch_demand_bound_parity<'a>(
        &mut self,
        stripe_index: usize,
        max_new: usize,
        sets: &mut FuturesUnordered<OwnedShardReadFuture<'a, R>>,
        active: &mut [bool],
        temporary_parity: &mut [bool],
        attempted_parity: &mut [bool],
        disposable: bool,
        scheduled: &mut usize,
        shard_size: usize,
        data_shards: usize,
        read_timeout: Duration,
        metrics_path: Option<&'static str>,
    ) -> usize
    where
        R: 'a,
    {
        let mut launched = 0;
        for idx in self.data_shards..self.readers.len() {
            if launched >= max_new || self.engaged[idx] || self.readers[idx].is_none() || active[idx] || attempted_parity[idx] {
                continue;
            }

            // Mark before invoking the factory/handle so a setup failure is
            // also bounded to one attempt for this stripe.
            attempted_parity[idx] = true;

            let reopener = self.deferred_reopeners.get(idx).and_then(Option::clone);
            let (reader, temporary) = if disposable {
                if let Some(reopener) = reopener {
                    let Some(reader) = reopener(stripe_index) else {
                        // A factory failure is terminal for this parity slot.
                        // Do not leave an apparently available reader that
                        // cannot be aligned to the current stripe.
                        self.readers[idx] = None;
                        continue;
                    };
                    (reader, true)
                } else {
                    // Tests and legacy callers without a factory retain the
                    // handle-based fallback. It is a persistent admission,
                    // because consuming that reserve is the only safe way to
                    // keep the stream aligned for the next stripe.
                    if !self.try_engage_parity(idx, stripe_index) {
                        continue;
                    }
                    let Some(reader) = self.readers[idx].take() else {
                        self.engaged[idx] = false;
                        continue;
                    };
                    (reader, false)
                }
            } else if self.try_engage_parity(idx, stripe_index) {
                let Some(reader) = self.readers[idx].take() else {
                    self.engaged[idx] = false;
                    continue;
                };
                (reader, false)
            } else if let Some(reopener) = reopener {
                // A setup without a stripe handle can still make a known
                // missing slot persistent by promoting the factory reader.
                // This is a compatibility fallback; production CopySource
                // setup supplies both a reserve and a handle.
                let Some(reader) = reopener(stripe_index) else {
                    self.readers[idx] = None;
                    continue;
                };
                // A non-disposable reopener is the persistent reserve when a
                // setup did not retain a stripe handle. Mark it engaged just
                // like the handle path so subsequent stripes reuse the
                // aligned reader instead of reopening the remote shard.
                self.engaged[idx] = true;
                (reader, false)
            } else {
                continue;
            };

            let read_cost = self.read_costs.get(idx).copied().unwrap_or(ShardReadCost::Unknown);
            if launch_owned_reader(
                sets,
                &mut self.buffers,
                active,
                scheduled,
                idx,
                reader,
                shard_size,
                data_shards,
                read_cost,
                read_timeout,
                metrics_path,
            ) {
                temporary_parity[idx] = temporary;
                launched += 1;
            } else if !temporary {
                self.engaged[idx] = false;
            }
        }
        launched
    }

    fn try_engage_parity(&mut self, idx: usize, stripe_index: usize) -> bool {
        if stripe_index == 0 {
            self.engaged[idx] = true;
            return true;
        }
        let advanced = self
            .deferred_handles
            .get(idx)
            .and_then(|handle| handle.as_ref())
            .is_some_and(|handle| handle.advance_stripes(stripe_index));
        if advanced {
            self.engaged[idx] = true;
            true
        } else {
            if let Some(suppressed) = UNALIGNED_PARITY_READER_LOGS.claim() {
                warn!(
                    shard_index = idx,
                    stripe_index, suppressed, "retiring parity reader that cannot be aligned to the current stripe"
                );
            }
            self.readers[idx] = None;
            false
        }
    }

    pub fn recycle_shards(&mut self, shards: &mut [Option<ShardBuf>]) {
        for (i, reader) in self.readers.iter().enumerate() {
            if reader.is_some()
                && let Some(buf) = shards.get_mut(i).and_then(Option::take)
            {
                self.buffers.put(i, buf);
            }
        }
    }

    async fn engage_remaining_deferred_parity_for_stripe(
        &mut self,
        shards: &mut [Option<ShardBuf>],
        errs: &mut [Option<Error>],
        shard_len: usize,
    ) -> bool {
        let current_stripe = self.stripe_index.saturating_sub(1);
        let mut engaged_extra = false;
        for idx in self.data_shards..self.readers.len() {
            if self.readers[idx].is_some() && !self.engaged[idx] && self.try_engage_parity(idx, current_stripe) {
                let read_cost = self.read_costs.get(idx).copied().unwrap_or(ShardReadCost::Unknown);
                let recycled_buf = Some(self.buffers.take(idx, shard_len));
                let (i, _cost, result, _should_retire) = read_shard(
                    idx,
                    read_cost,
                    &mut self.readers[idx],
                    recycled_buf,
                    shard_len,
                    self.data_shards,
                    self.read_timeout,
                    self.metrics_path,
                )
                .await;
                match result {
                    Ok(buf) => {
                        if let Some(slot) = shards.get_mut(i) {
                            *slot = Some(buf);
                        }
                        engaged_extra = true;
                    }
                    Err(err) => {
                        if let Some(slot) = errs.get_mut(i) {
                            *slot = Some(err);
                        }
                        self.readers[i] = None;
                        if let Some(reopener) = self.deferred_reopeners.get_mut(i) {
                            *reopener = None;
                        }
                    }
                }
            }
        }
        engaged_extra
    }

    fn retire_corrupt_shards(&mut self, bad_indices: &[usize]) {
        for &idx in bad_indices {
            if idx < self.readers.len() {
                self.readers[idx] = None;
            }
            if let Some(reopener) = self.deferred_reopeners.get_mut(idx) {
                *reopener = None;
            }
            if let Some(hedged) = self.hedged_readers.get_mut(idx) {
                *hedged = false;
            }
        }
    }
}

#[async_trait::async_trait]
impl<R> ShardStripeSource for ParallelReader<R>
where
    R: crate::erasure::coding::ShardSource,
{
    async fn read_next_stripe(&mut self) -> Box<StripeReadState> {
        let stripe = self.offset.checked_div(self.shard_size);
        let mut state = self
            .stripe_state
            .take()
            .unwrap_or_else(|| Box::new(StripeReadState::with_slot_count(self.readers.len(), self.data_shards)));
        self.read_into_state(&mut state).await;
        if let Some(evidence) = &self.repair_evidence {
            evidence.observe(state.parts_mut().1);
        }
        if state.can_decode() {
            if let Some(proof) = &self.integrity {
                let result = match stripe {
                    Some(stripe) => proof.reconstruction_proof(stripe, state.shards_mut()).await,
                    None => Err(io::Error::new(ErrorKind::InvalidData, "invalid integrity stripe offset")),
                };
                match result {
                    Ok(proof) => state.integrity = proof,
                    Err(_) => {
                        let (shards, errors) = state.parts_mut();
                        shards.iter_mut().for_each(|shard| *shard = None);
                        errors.fill(Some(Error::FileCorrupt));
                    }
                }
            } else if self.verify_reconstruction && self.erasure.parity_shards > 0 && state.available_shards() > self.data_shards
            {
                let shard_len = state.shards_mut().iter().flatten().map(ShardBuf::len).max().unwrap_or(0);
                if shard_len > 0 {
                    let mut localize_result = self.erasure.verify_and_localize_corrupt_shard_buffers_with_budget(
                        state.shards_mut(),
                        shard_len,
                        super::erasure::MAX_LOCALIZE_CANDIDATES_FOREGROUND,
                    );
                    if localize_result.is_err() {
                        // A single verification parity shard detected an inconsistency, but
                        // localizing which shard is corrupt requires `>= data_shards + 2`
                        // shards. Engage all remaining deferred parity shards aligned to this
                        // stripe and re-run localization with the full available shard set.
                        let (shards, errors) = state.parts_mut();
                        if self
                            .engage_remaining_deferred_parity_for_stripe(shards, errors, shard_len)
                            .await
                        {
                            localize_result = self.erasure.verify_and_localize_corrupt_shard_buffers_with_budget(
                                state.shards_mut(),
                                shard_len,
                                super::erasure::MAX_LOCALIZE_CANDIDATES_FOREGROUND,
                            );
                        }
                    }
                    match localize_result {
                        Ok(bad_indices) => {
                            if !bad_indices.is_empty() {
                                let (_, errors) = state.parts_mut();
                                for &idx in &bad_indices {
                                    if idx < errors.len() {
                                        errors[idx] = Some(Error::FileCorrupt);
                                    }
                                }
                                self.retire_corrupt_shards(&bad_indices);
                                if let Some(evidence) = &self.repair_evidence {
                                    evidence.observe(&[Some(Error::FileCorrupt)]);
                                }
                            }
                        }
                        Err(err) => {
                            let (shards, errors) = state.parts_mut();
                            shards.iter_mut().for_each(|shard| *shard = None);
                            errors.fill(None);
                            if let Some(slot) = errors.first_mut() {
                                *slot = Some(Error::Io(err));
                            }
                        }
                    }
                }
            }
        }
        state
    }

    fn recycle_stripe(&mut self, mut state: Box<StripeReadState>) {
        self.recycle_shards(state.shards_mut());
        state.reset(0, self.data_shards);
        debug_assert!(self.stripe_state.is_none(), "a stripe cannot be recycled twice");
        self.stripe_state = Some(state);
    }
}

/// Get the total length of data blocks
fn get_data_block_len(shards: &[Option<ShardBuf>], data_blocks: usize) -> usize {
    let mut size = 0;
    for shard in shards.iter().take(data_blocks).flatten() {
        size += shard.len();
    }

    size
}

/// Read one stripe from the parallel reader, wrapped in the legacy-duplex
/// stripe-read stage timer. Factored out so the depth-1 prefetch loop and the
/// serial loop time reads identically. A free `async fn` (rather than a closure)
/// so the returned future's borrow of `reader` is correctly tied to the call.
async fn read_stripe_timed<R>(reader: &mut ParallelReader<R>, stage_metrics_enabled: bool) -> StripeReadOutput
where
    R: crate::erasure::coding::ShardSource,
{
    let stripe_read_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
    let out = reader.read().await;
    record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_STRIPE_READ, stripe_read_stage_start);
    out
}

/// Write data blocks from encoded blocks to target, supporting offset and length
#[cfg(test)]
async fn write_data_blocks<W>(
    writer: &mut W,
    en_blocks: &mut [Option<ShardBuf>],
    data_blocks: usize,
    offset: usize,
    length: usize,
) -> std::io::Result<usize>
where
    W: tokio::io::AsyncWrite + Send + Sync + Unpin,
{
    write_data_blocks_observed(writer, en_blocks, data_blocks, offset, length, None).await
}

async fn write_data_blocks_observed<W>(
    writer: &mut W,
    en_blocks: &mut [Option<ShardBuf>],
    data_blocks: usize,
    mut offset: usize,
    length: usize,
    on_zero_copy_emit: Option<fn(&mut W, &[u8])>,
) -> std::io::Result<usize>
where
    W: tokio::io::AsyncWrite + Send + Sync + Unpin,
{
    if en_blocks.len() < data_blocks {
        let reason = GetObjectFailureReason::RangeOrLengthInvalid;
        record_get_object_pipeline_failure(GET_STAGE_RANGE, reason);
        error!(
            data_blocks,
            available_shards = en_blocks.len(),
            stage = GET_STAGE_RANGE,
            reason = reason.as_str(),
            "Write data blocks received fewer shards than data blocks"
        );
        return Err(io::Error::new(ErrorKind::InvalidInput, "data block count exceeds available shards"));
    }

    if length == 0 {
        return Ok(0);
    }

    let Some(required_len) = offset.checked_add(length) else {
        let reason = GetObjectFailureReason::RangeOrLengthInvalid;
        record_get_object_pipeline_failure(GET_STAGE_RANGE, reason);
        error!(
            offset,
            length,
            stage = GET_STAGE_RANGE,
            reason = reason.as_str(),
            "Write data blocks offset and length overflow"
        );
        return Err(io::Error::new(ErrorKind::InvalidInput, "offset + length overflows"));
    };
    let data_len = get_data_block_len(en_blocks, data_blocks);
    if data_len < required_len {
        let reason = GetObjectFailureReason::ShortRead;
        error!(
            data_blocks,
            data_len,
            required_len,
            offset,
            length,
            stage = GET_STAGE_EMIT,
            reason = reason.as_str(),
            "Write data blocks had insufficient data after offset"
        );
        record_get_object_pipeline_failure(GET_STAGE_EMIT, reason);
        return Err(io::Error::new(ErrorKind::UnexpectedEof, "Not enough data blocks to write"));
    }

    let mut total_written = 0;
    let mut write_left = length;

    let emitter_offered = crate::erasure::codec::shard_emit::shard_emitter_offered();
    let emitter_accepts_heap = emitter_offered && crate::erasure::codec::shard_emit::shard_emitter_accepts_heap();
    let mut emitted_any = false;
    for block_op in en_blocks[..data_blocks].iter_mut() {
        let Some(block) = block_op.as_ref() else {
            let reason = GetObjectFailureReason::ShortRead;
            error!(
                data_blocks,
                offset,
                length,
                stage = GET_STAGE_EMIT,
                reason = reason.as_str(),
                "Write data blocks found a missing data shard"
            );
            record_get_object_pipeline_failure(GET_STAGE_EMIT, reason);
            return Err(io::Error::new(ErrorKind::UnexpectedEof, "Missing data block"));
        };

        if offset >= block.len() {
            offset -= block.len();
            continue;
        }

        let block_len = block.len();
        let start = offset;
        offset = 0;

        let write_len = write_left.min(block_len - start);
        let write_stage_start = get_stage_timer_if_enabled(rustfs_io_metrics::get_stage_metrics_enabled());
        // Zero-copy emit: a consumer that can send straight out of registered
        // arena memory (or a zero-copy HTTP chunk pipe) takes the shard slice;
        // the bytes still go out in order.
        if emitter_offered && write_stage_start.is_some() {
            rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", "emit_shard_offered", 0.0);
            if block.is_arena() {
                rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", "emit_shard_arena", 0.0);
            }
        }
        if emitter_offered && (block.is_arena() || emitter_accepts_heap) {
            let emitted = if emitter_accepts_heap {
                crate::erasure::codec::shard_emit::emit_shard_observed(block_op, start..start + write_len, |slice| {
                    if let Some(observer) = on_zero_copy_emit {
                        observer(writer, slice);
                    }
                })
                .await?
            } else {
                crate::erasure::codec::shard_emit::emit_shard(block_op, start..start + write_len).await?
            };
            if emitted {
                if write_stage_start.is_some() {
                    rustfs_io_metrics::record_get_object_stage_duration("legacy_duplex", "emit_shard_taken", 0.0);
                }
                if let Some(write_stage_start) = write_stage_start {
                    rustfs_io_metrics::record_get_object_duplex_backpressure_duration(write_stage_start.elapsed().as_secs_f64());
                }
                emitted_any = true;
                total_written += write_len;
                write_left -= write_len;
                if write_left == 0 {
                    crate::erasure::codec::shard_emit::flush_shards().await?;
                    return Ok(total_written);
                }
                continue;
            }
        }
        let block = block_op.as_ref().expect("the shard was not taken");
        let block_slice = &block[start..];
        if let Err(e) = writer.write_all(&block_slice[..write_len]).await {
            if let Some(write_stage_start) = write_stage_start {
                rustfs_io_metrics::record_get_object_duplex_backpressure_duration(write_stage_start.elapsed().as_secs_f64());
            }
            let reason = classify_io_error(&e);
            if reason == GetObjectFailureReason::DownstreamClosed {
                debug!(
                    write_len,
                    total_written,
                    write_left,
                    stage = GET_STAGE_EMIT,
                    reason = reason.as_str(),
                    error = ?e,
                    "Write data blocks stopped after downstream closed"
                );
            } else {
                record_get_object_pipeline_failure(GET_STAGE_EMIT, reason);
                error!(
                    write_len,
                    total_written,
                    write_left,
                    stage = GET_STAGE_EMIT,
                    reason = reason.as_str(),
                    error = ?e,
                    "Write data blocks failed to emit bytes"
                );
            }
            return Err(e);
        }
        if let Some(write_stage_start) = write_stage_start {
            rustfs_io_metrics::record_get_object_duplex_backpressure_duration(write_stage_start.elapsed().as_secs_f64());
        }

        total_written += write_len;
        write_left -= write_len;

        if write_left == 0 {
            if emitted_any {
                crate::erasure::codec::shard_emit::flush_shards().await?;
            }
            return Ok(total_written);
        }
    }

    let reason = GetObjectFailureReason::ShortRead;
    error!(
        total_written,
        write_left,
        length,
        stage = GET_STAGE_EMIT,
        reason = reason.as_str(),
        "Write data blocks exhausted data before completing requested length"
    );
    record_get_object_pipeline_failure(GET_STAGE_EMIT, reason);
    Err(io::Error::new(ErrorKind::UnexpectedEof, "Not enough data blocks to write"))
}

impl Erasure {
    #[hotpath::measure(impl_type = "Erasure")]
    pub async fn decode<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
    ) -> (usize, Option<std::io::Error>)
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        let outcome = self
            .decode_inner(writer, readers, offset, length, total_length, None, Vec::new(), Vec::new(), None, None)
            .await;
        (outcome.written, outcome.error)
    }

    #[allow(dead_code, reason = "read-cost decode path asserted by this file's tests (backlog#1823)")]
    pub(crate) async fn decode_with_read_costs<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
        read_costs: Vec<ShardReadCost>,
    ) -> (usize, Option<std::io::Error>)
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        let outcome = self
            .decode_inner(
                writer,
                readers,
                offset,
                length,
                total_length,
                Some(read_costs),
                Vec::new(),
                Vec::new(),
                None,
                None,
            )
            .await;
        (outcome.written, outcome.error)
    }

    /// GET decode entry point that also carries the deferred-parity stripe
    /// handles from bitrot reader setup, so unengaged parity readers can be
    /// opened aligned to the stripe where a data shard fails (backlog#923).
    #[allow(
        dead_code,
        reason = "kept as the compatibility wrapper for existing decode callers and tests"
    )]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn decode_with_stripe_handles<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
    ) -> (usize, Option<std::io::Error>)
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        self.decode_with_stripe_handles_and_reopeners(
            writer,
            readers,
            offset,
            length,
            total_length,
            read_costs,
            deferred_handles,
            Vec::new(),
        )
        .await
    }

    /// Decode entry point with disposable, stripe-aligned parity reopeners.
    /// CopySource uses these to hedge a slow data read without consuming the
    /// unopened parity reserve when the data stream recovers first.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn decode_with_stripe_handles_and_reopeners<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
        deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
    ) -> (usize, Option<std::io::Error>)
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        let outcome = self
            .decode_inner(
                writer,
                readers,
                offset,
                length,
                total_length,
                read_costs,
                deferred_handles,
                deferred_reopeners,
                None,
                None,
            )
            .await;
        (outcome.written, outcome.error)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn decode_with_stripe_handles_and_reopeners_with_diagnostics<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
        deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
    ) -> DecodeOutcome
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        self.decode_inner(
            writer,
            readers,
            offset,
            length,
            total_length,
            read_costs,
            deferred_handles,
            deferred_reopeners,
            None,
            None,
        )
        .await
    }

    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn decode_with_stripe_handles_and_reopeners_and_exact_quorum_signal<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
        deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
        exact_quorum_signal: &std::sync::atomic::AtomicBool,
    ) -> DecodeOutcome
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        self.decode_inner(
            writer,
            readers,
            offset,
            length,
            total_length,
            read_costs,
            deferred_handles,
            deferred_reopeners,
            Some(exact_quorum_signal),
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn decode_with_stripe_handles_and_reopeners_and_exact_quorum_signal_observed<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
        deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
        exact_quorum_signal: &std::sync::atomic::AtomicBool,
        on_zero_copy_emit: Option<fn(&mut W, &[u8])>,
    ) -> DecodeOutcome
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        self.decode_inner(
            writer,
            readers,
            offset,
            length,
            total_length,
            read_costs,
            deferred_handles,
            deferred_reopeners,
            Some(exact_quorum_signal),
            on_zero_copy_emit,
        )
        .await
    }

    /// Decode a range that was opened as one q-aligned slice of every data
    /// shard. The caller supplies the output offset within the concatenated
    /// q-slices (`shard_index * read_shard_size + offset_in_shard`). Keeping
    /// this path separate from `decode_inner` preserves the normal full-shard
    /// reader geometry for legacy and full-object GETs.
    /// `allow_direct_data_shard` requires the caller to have established its
    /// metadata/open quorum and enabled frame authentication; policies requiring
    /// reconstruction evidence must leave it false.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn decode_quantized_range_with_stripe_handles_and_reopeners<W, R>(
        &self,
        writer: &mut W,
        mut readers: Vec<Option<BitrotReader<R>>>,
        output_offset: usize,
        length: usize,
        read_shard_size: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        mut deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
        mut deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
        allow_direct_data_shard: bool,
    ) -> DecodeOutcome
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        if readers.len() != self.data_shards + self.parity_shards {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "Invalid number of readers")),
                ..Default::default()
            };
        }
        if read_shard_size == 0 {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "quantized shard size must be non-zero")),
                ..Default::default()
            };
        }
        let Some(required_len) = output_offset.checked_add(length) else {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "quantized output range overflows")),
                ..Default::default()
            };
        };
        let Some(max_len) = self.data_shards.checked_mul(read_shard_size) else {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "quantized shard geometry overflows")),
                ..Default::default()
            };
        };
        if required_len > max_len {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "quantized output range exceeds shard geometry")),
                ..Default::default()
            };
        }
        if length == 0 {
            return DecodeOutcome::default();
        }

        let target_shard = output_offset / read_shard_size;
        let within_shard = output_offset % read_shard_size;
        // The caller has already established the normal metadata and reader-
        // open quorum. A healthy systematic shard can serve a single-shard
        // range after authenticating every frame in its opened q-slice. Other
        // data shards contain no requested bytes; read them only if this shard
        // fails and reconstruction becomes necessary. Protected layouts and
        // policies requiring reconstruction evidence keep the quorum decoder.
        if allow_direct_data_shard
            && !self.uses_legacy_codec()
            && length <= read_shard_size - within_shard
            && readers.iter().flatten().all(|reader| reader.integrity_proof().is_none())
            && let Some(mut direct_reader) = readers[target_shard].take()
        {
            let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
            let metrics_path = (stage_metrics_enabled || rustfs_io_metrics::get_stage_local_summary_enabled())
                .then_some(GET_OBJECT_PATH_LEGACY_DUPLEX);
            let stripe_read_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
            let read_cost = read_costs
                .as_ref()
                .and_then(|costs| costs.get(target_shard))
                .copied()
                .unwrap_or(ShardReadCost::Unknown);
            let read_timeout = get_object_disk_read_timeout();
            let mut direct_read = Box::pin(read_shard_result(
                target_shard,
                read_cost,
                &mut direct_reader,
                None,
                read_shard_size,
                self.data_shards,
                read_timeout,
                metrics_path,
            ));
            let initial_result = if let Some(delay) = shard_read_hedge_delay(read_timeout) {
                tokio::select! {
                    biased;
                    result = &mut direct_read => Some(result.0),
                    _ = tokio::time::sleep(delay) => None,
                }
            } else {
                Some((&mut direct_read).await.0)
            };
            let mut outcome = DecodeOutcome::default();
            let selected_data;
            match initial_result {
                Some(Ok(data)) => selected_data = Some((data, within_shard)),
                initial_result => {
                    let repair = Arc::new(ShardReadRepair::default());
                    // Keep a pending target alive through its real deadline.
                    // The hedge only admits competing reconstruction; it is
                    // not evidence that this healthy source is missing.
                    if let Some(handle) = deferred_handles.get_mut(target_shard) {
                        *handle = None;
                    }
                    if let Some(reopener) = deferred_reopeners.get_mut(target_shard) {
                        *reopener = None;
                    }
                    if let Some(Err(error)) = &initial_result {
                        repair.observe(&[Some(error.clone())]);
                    }
                    // Buffer at most one requested data-shard slice. Neither
                    // contender writes to the downstream until authenticated
                    // direct bytes or a complete verified quorum has won.
                    let mut fallback_data = Vec::with_capacity(length);
                    let mut fallback = Box::pin(crate::erasure::codec::shard_emit::without_shard_emitter(
                        self.decode_quantized_range_quorum(
                            &mut fallback_data,
                            readers,
                            output_offset,
                            length,
                            read_shard_size,
                            read_costs,
                            deferred_handles,
                            deferred_reopeners,
                            Some(target_shard),
                            Arc::clone(&repair),
                        ),
                    ));
                    if initial_result.is_some() {
                        outcome = (&mut fallback).await;
                        drop(fallback);
                        selected_data = (outcome.written == length).then_some((fallback_data.into(), 0));
                    } else {
                        let race = tokio::select! {
                            biased;
                            result = &mut direct_read => Ok(result.0),
                            outcome = &mut fallback => Err(outcome),
                        };
                        match race {
                            Ok(Ok(data)) => {
                                drop(fallback);
                                selected_data = Some((data, within_shard));
                            }
                            Ok(Err(error)) => {
                                repair.observe(&[Some(error)]);
                                outcome = (&mut fallback).await;
                                drop(fallback);
                                selected_data = (outcome.written == length).then_some((fallback_data.into(), 0));
                            }
                            Err(fallback_outcome) => {
                                drop(fallback);
                                if fallback_outcome.written == length {
                                    outcome = fallback_outcome;
                                    selected_data = Some((fallback_data.into(), 0));
                                } else {
                                    // A failed alternative quorum must not vote
                                    // away a still-pending healthy target.
                                    match (&mut direct_read).await.0 {
                                        Ok(data) => selected_data = Some((data, within_shard)),
                                        Err(error) => {
                                            repair.observe(&[Some(error)]);
                                            outcome = fallback_outcome;
                                            selected_data = None;
                                        }
                                    }
                                }
                            }
                        }
                    }
                    outcome.repair = repair.snapshot();
                }
            }
            drop(direct_read);
            outcome.frame_count = outcome.frame_count.saturating_add(direct_reader.last_frame_count());
            outcome.read_dispatch_count = outcome
                .read_dispatch_count
                .saturating_add(direct_reader.last_read_dispatch_count());
            record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_STRIPE_READ, stripe_read_stage_start);
            if let Some((data, start)) = selected_data {
                let emit_stage_start = get_stage_timer_if_enabled(rustfs_io_metrics::get_stage_metrics_enabled());
                let result = writer.write_all(&data[start..start + length]).await;
                record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_EMIT, emit_stage_start);
                if let Err(error) = result {
                    outcome.written = 0;
                    outcome.error = Some(error);
                } else {
                    outcome.written = length;
                }
            }
            return outcome;
        }
        self.decode_quantized_range_quorum(
            writer,
            readers,
            output_offset,
            length,
            read_shard_size,
            read_costs,
            deferred_handles,
            deferred_reopeners,
            None,
            Arc::new(ShardReadRepair::default()),
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn decode_quantized_range_quorum<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        output_offset: usize,
        length: usize,
        read_shard_size: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
        deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
        pending_target: Option<usize>,
        repair: Arc<ShardReadRepair>,
    ) -> DecodeOutcome
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        let metrics_path = Some(GET_OBJECT_PATH_LEGACY_DUPLEX);
        let mut reader =
            ParallelReader::new_for_quantized_decode(readers, self.clone(), read_shard_size, metrics_path, read_costs)
                .with_deferred_parity_handles(deferred_handles)
                .with_deferred_parity_reopeners(deferred_reopeners)
                .with_repair_evidence(Arc::clone(&repair));
        let integrity = reader.integrity.clone();
        // The q-range reader still verifies each bitrot frame.  Requiring an
        // additional reconstruction source for a healthy range would defeat
        // demand-bound parity and turn every request back into an all-shard
        // read; parity is admitted by the lockstep reader only when data is
        // missing or fails verification.
        let require_surplus_source = false;

        let stripe_read_stage_start = get_stage_timer_if_enabled(rustfs_io_metrics::get_stage_metrics_enabled());
        let (mut shards, mut errs) = reader.read().await;
        if let Some(target_shard) = pending_target {
            // This slot is owned by the direct contender, rather than missing
            // from storage. Clear only its synthetic error; actual successful
            // shards still determine the reconstruction quorum below.
            errs[target_shard] = None;
        }
        let (frame_count, read_dispatch_count) = reader.read_shape();
        record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_STRIPE_READ, stripe_read_stage_start);
        let exact_quorum = shards.iter().filter(|shard| shard.is_some()).count() == self.data_shards;
        let mut written = 0;
        let mut ret_err = None;
        let flow = self
            .emit_decoded_stripe(
                writer,
                &mut shards,
                &mut errs,
                output_offset,
                length,
                &mut written,
                &mut ret_err,
                &repair,
                rustfs_io_metrics::get_stage_metrics_enabled(),
                require_surplus_source,
                integrity.as_ref(),
                0,
                Some(&mut reader),
                None,
            )
            .await;
        if matches!(flow, StripeFlow::Continue) {
            reader.recycle_shards(&mut shards);
        }
        if ret_err.is_none() && written < length {
            ret_err = Some(Error::LessData.into());
        }

        DecodeOutcome {
            written,
            error: ret_err,
            exact_quorum,
            repair: repair.snapshot(),
            frame_count,
            read_dispatch_count,
        }
    }

    /// Reconstruct and emit one already-read stripe.
    ///
    /// This is the shared per-stripe body used by both the serial legacy loop
    /// and the depth-1 prefetch loop, so the two paths cannot drift: the quorum
    /// check, reconstruction-verification, emit, error attribution, and stage
    /// metrics are identical regardless of whether the *next* stripe read is
    /// already running concurrently. It never recycles shard buffers — the
    /// caller owns that, because under prefetch the buffers must not return to
    /// the pool until the overlapping next-stripe read has claimed its own.
    #[allow(clippy::too_many_arguments)]
    async fn emit_decoded_stripe<W, R>(
        &self,
        writer: &mut W,
        shards: &mut [Option<ShardBuf>],
        errs: &mut [Option<Error>],
        block_offset: usize,
        block_length: usize,
        written: &mut usize,
        ret_err: &mut Option<std::io::Error>,
        repair: &ShardReadRepair,
        stage_metrics_enabled: bool,
        require_surplus_source: bool,
        integrity: Option<&std::sync::Arc<crate::io_support::shard_integrity::PartProofReader>>,
        request_offset: usize,
        mut parity_fallback: Option<&mut ParallelReader<R>>,
        on_zero_copy_emit: Option<fn(&mut W, &[u8])>,
    ) -> StripeFlow
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        repair.observe(errs);
        if ret_err.is_none()
            && let (_, Some(err)) = reduce_errs(errs, &[])
            && (err == Error::FileNotFound || err == Error::FileCorrupt)
        {
            *ret_err = Some(err.into());
        }

        // Shard-availability check, written out here rather than called on the
        // reader so this helper does not need to borrow it, leaving the reader
        // free for the concurrent next-stripe read under prefetch.
        let available_shards = shards.iter().filter(|shard| shard.is_some()).count();
        if available_shards < self.data_shards {
            let reason = GetObjectFailureReason::ReadQuorum;
            error!(
                data_shards = self.data_shards,
                total_shards = self.data_shards + self.parity_shards,
                available_shards,
                block_offset,
                block_length,
                stage = GET_STAGE_STRIPE_READ,
                reason = reason.as_str(),
                errors = ?errs,
                "Erasure decode could not gather enough shards"
            );
            record_get_object_pipeline_failure(GET_STAGE_STRIPE_READ, reason);
            *ret_err = Some(Error::ErasureReadQuorum.into());
            return StripeFlow::Stop;
        }

        // Decode the shards. If this stripe needed parity to reconstruct a
        // missing data shard and an extra source shard was available, verify
        // the reconstructed data against that source before streaming bytes.
        let reconstruct_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let proof = if let Some(integrity) = integrity {
            match integrity
                .reconstruction_proof((request_offset + *written) / self.block_size, shards)
                .await
            {
                Ok(proof) => proof,
                Err(error) => {
                    *ret_err = Some(error);
                    return StripeFlow::Stop;
                }
            }
        } else {
            None
        };
        let decode_result = if proof.is_none() && self.parity_shards > 0 && available_shards > self.data_shards {
            let stripe_shard_len = shards.iter().flatten().map(ShardBuf::len).max().unwrap_or(0);
            let mut localize_result = self.verify_and_localize_corrupt_shard_buffers_with_budget(
                shards,
                stripe_shard_len,
                super::erasure::MAX_LOCALIZE_CANDIDATES_FOREGROUND,
            );
            if localize_result.is_err()
                && let Some(fallback_reader) = parity_fallback.as_deref_mut()
                && fallback_reader
                    .engage_remaining_deferred_parity_for_stripe(shards, errs, stripe_shard_len)
                    .await
            {
                localize_result = self.verify_and_localize_corrupt_shard_buffers_with_budget(
                    shards,
                    stripe_shard_len,
                    super::erasure::MAX_LOCALIZE_CANDIDATES_FOREGROUND,
                );
            }
            match localize_result {
                Ok(bad_indices) => {
                    if !bad_indices.is_empty() {
                        if let Some(fallback_reader) = parity_fallback {
                            fallback_reader.retire_corrupt_shards(&bad_indices);
                        }
                        repair.observe(&[Some(Error::FileCorrupt)]);
                        Ok(true)
                    } else if require_surplus_source {
                        self.decode_data_with_reconstruction_verification_for_lockstep(shards)
                    } else {
                        self.decode_data_with_reconstruction_verification(shards)
                    }
                }
                Err(err) => Err(err),
            }
        } else if require_surplus_source {
            self.decode_data_with_reconstruction_verification_for_lockstep_with_proof(shards, proof.is_some())
        } else {
            self.decode_data_with_reconstruction_verification(shards)
        };
        if let Err(e) = decode_result {
            record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_RECONSTRUCT, reconstruct_stage_start);
            let reason = GetObjectFailureReason::DecodeError;
            error!(
                data_shards = self.data_shards,
                total_shards = self.data_shards + self.parity_shards,
                block_offset,
                block_length,
                stage = GET_STAGE_RECONSTRUCT,
                reason = reason.as_str(),
                error = ?e,
                "Erasure shard reconstruction failed"
            );
            record_get_object_pipeline_failure(GET_STAGE_RECONSTRUCT, reason);
            *ret_err = Some(e);
            return StripeFlow::Stop;
        }
        record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_RECONSTRUCT, reconstruct_stage_start);

        if let Some(proof) = proof
            && let Err(error) = proof.verify(shards)
        {
            *ret_err = Some(error);
            return StripeFlow::Stop;
        }
        let emit_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
        let n = match write_data_blocks_observed(writer, shards, self.data_shards, block_offset, block_length, on_zero_copy_emit)
            .await
        {
            Ok(n) => {
                record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_EMIT, emit_stage_start);
                n
            }
            Err(e) => {
                record_get_stage_duration_if_enabled(GET_OBJECT_PATH_LEGACY_DUPLEX, GET_STAGE_EMIT, emit_stage_start);
                let reason = classify_io_error(&e);
                if reason == GetObjectFailureReason::DownstreamClosed {
                    debug!(
                        block_offset,
                        block_length,
                        bytes_written = *written,
                        stage = GET_STAGE_EMIT,
                        reason = reason.as_str(),
                        error = ?e,
                        "Erasure decode stopped after downstream closed"
                    );
                } else {
                    error!(
                        block_offset,
                        block_length,
                        bytes_written = *written,
                        stage = GET_STAGE_EMIT,
                        reason = reason.as_str(),
                        error = ?e,
                        "Erasure decode failed to emit reconstructed data"
                    );
                }
                *ret_err = Some(e);
                return StripeFlow::Stop;
            }
        };

        *written += n;
        StripeFlow::Continue
    }

    #[allow(clippy::too_many_arguments)]
    async fn decode_inner<W, R>(
        &self,
        writer: &mut W,
        readers: Vec<Option<BitrotReader<R>>>,
        offset: usize,
        length: usize,
        total_length: usize,
        read_costs: Option<Vec<ShardReadCost>>,
        deferred_handles: Vec<Option<DeferredReaderStripeHandle>>,
        deferred_reopeners: Vec<Option<DeferredReaderReopener<R>>>,
        exact_quorum_signal: Option<&std::sync::atomic::AtomicBool>,
        on_zero_copy_emit: Option<fn(&mut W, &[u8])>,
    ) -> DecodeOutcome
    where
        W: AsyncWrite + Send + Sync + Unpin,
        R: crate::erasure::coding::ShardSource,
    {
        if readers.len() != self.data_shards + self.parity_shards {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "Invalid number of readers")),
                ..Default::default()
            };
        }

        // block_size/data_shards come from on-disk metadata; a corrupt FileInfo with a
        // zero here must surface as an error, not a divide-by-zero panic on every GET.
        if self.block_size == 0 || self.data_shards == 0 {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "Invalid erasure coding parameters")),
                ..Default::default()
            };
        }

        let Some(end_offset) = offset.checked_add(length) else {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "offset + length exceeds total length")),
                ..Default::default()
            };
        };
        if end_offset > total_length {
            record_get_object_pipeline_failure(GET_STAGE_RANGE, GetObjectFailureReason::RangeOrLengthInvalid);
            return DecodeOutcome {
                error: Some(io::Error::new(ErrorKind::InvalidInput, "offset + length exceeds total length")),
                ..Default::default()
            };
        }

        let mut ret_err = None;
        let repair = ShardReadRepair::default();

        if length == 0 {
            return DecodeOutcome::default();
        }

        let mut written = 0;

        let mut reader = if let Some(read_costs) = read_costs {
            ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
                readers,
                self.clone(),
                offset,
                total_length,
                Some(GET_OBJECT_PATH_LEGACY_DUPLEX),
                read_costs,
                get_object_disk_read_timeout(),
                true,
            )
        } else {
            ParallelReader::new_for_decode(readers, self.clone(), offset, total_length, Some(GET_OBJECT_PATH_LEGACY_DUPLEX))
        }
        .with_deferred_parity_handles(deferred_handles)
        .with_deferred_parity_reopeners(deferred_reopeners);

        let integrity = reader.integrity.clone();
        // Copy sources use demand-bound scheduling for backpressure, but retain
        // the ordinary GET read quorum. Only the opt-in GET rollout requires a
        // surplus source; available surplus shards and integrity proofs are
        // still verified before any reconstructed copy bytes are emitted.
        let require_surplus_source = integrity.is_none()
            && get_lockstep_data_shards_only_enabled()
            && matches!(decode_read_policy(), DecodeReadPolicy::Default);

        let start = offset / self.block_size;
        let end = end_offset.saturating_sub(1) / self.block_size;

        // Emit geometry (block offset, block length) for block `i`. Pure function
        // of `i`; identical to the original inline computation.
        let block_geometry = |i: usize| -> (usize, usize) {
            if start == end {
                (offset % self.block_size, length)
            } else if i == start {
                (offset % self.block_size, self.block_size - (offset % self.block_size))
            } else if i == end {
                let end_remainder = end_offset % self.block_size;
                (0, if end_remainder == 0 { self.block_size } else { end_remainder })
            } else {
                (0, self.block_size)
            }
        };

        let mut exact_quorum = false;
        if legacy_stripe_prefetch_enabled() {
            // Depth-1 stripe prefetch (backlog#930 HP-9 step 2): while the current
            // stripe is reconstructed and emitted, the next stripe's shard reads
            // (including bitrot verification) run concurrently, hiding read
            // latency under the emit / duplex-backpressure stage.
            //
            // Correctness notes:
            // * The reconstruct/emit body is the *same* `emit_decoded_stripe`
            //   used by the serial path, so error attribution, quorum handling,
            //   reconstruction verification and metrics are unchanged.
            // * A speculatively prefetched read for stripe N+1 is only ever
            //   consumed when the loop actually reaches stripe N+1. If stripe N
            //   stops the loop, the in-flight read is awaited (join) and then
            //   dropped, so its errors never surface against stripe N.
            // * Shard buffers are recycled only after the overlapping next read
            //   has already claimed its own buffers — costing one extra stripe of
            //   memory (double buffering) while preserving buffer reuse with a
            //   one-stripe lag.
            let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();

            // Block geometries to emit, stopping at the first zero-length block
            // exactly as the serial loop's `break` did.
            let mut blocks = Vec::with_capacity(end - start + 1);
            for i in start..=end {
                let geometry = block_geometry(i);
                if geometry.1 == 0 {
                    break;
                }
                blocks.push(geometry);
            }

            if !blocks.is_empty() {
                // Prime the first stripe read. `current` holds the stripe to
                // process next; `take()` moves it out cleanly per iteration and
                // the prefetch branch refills it with the overlapping read.
                let mut current = Some(read_stripe_timed(&mut reader, stage_metrics_enabled).await);

                for idx in 0..blocks.len() {
                    let (block_offset, block_length) = blocks[idx];
                    let Some((mut shards, mut errs)) = current.take() else {
                        break;
                    };
                    let stripe_exact_quorum = shards.iter().filter(|shard| shard.is_some()).count() == self.data_shards;
                    exact_quorum |= stripe_exact_quorum;
                    if stripe_exact_quorum && let Some(signal) = exact_quorum_signal {
                        signal.store(true, std::sync::atomic::Ordering::Relaxed);
                    }

                    if idx + 1 < blocks.len() {
                        // Overlap: read stripe idx+1 while reconstructing/emitting idx.
                        //
                        // Cancel-safety (https://github.com/rustfs/backlog/issues/1310):
                        // the prefetch read and the emit run concurrently, but if emit
                        // terminates the loop — client disconnect or any emit error —
                        // we must NOT keep waiting for the speculative next-stripe read.
                        // A plain `tokio::join!` did exactly that: it drove both futures
                        // to completion, so a `Stop` still blocked on the prefetch read,
                        // which could stall for a whole shard-read deadline on a slow or
                        // wedged remote shard before the GET could fail. Instead, drive
                        // both with a biased `select!` and, the moment emit reports
                        // `Stop`, drop the in-flight read future.
                        //
                        // Dropping the future is a real cancellation, not a detach: the
                        // entire read pipeline is structured async (a `FuturesUnordered`
                        // of `read_shard` futures inside `ParallelReader::read`, with no
                        // `tokio::spawn`), so dropping `read_fut` drops every in-flight
                        // shard read and propagates cancellation down to the
                        // RemoteDisk / HTTP reader — no background read is left behind.
                        //
                        // The default path (`legacy_stripe_prefetch_enabled() == false`)
                        // never reaches this branch, so this changes nothing for the
                        // strictly-serial read → reconstruct → emit default.
                        //
                        // The `select!` is scoped so that both pinned futures are
                        // dropped at the end of this inner block — before `reader` and
                        // `shards` are borrowed again below. In the `Stop` case that
                        // drop is what cancels the still-in-flight prefetch read.
                        let (flow, next): (Option<StripeFlow>, Option<StripeReadOutput>) = {
                            let read_fut = read_stripe_timed(&mut reader, stage_metrics_enabled);
                            let emit_fut = self.emit_decoded_stripe::<_, R>(
                                writer,
                                &mut shards,
                                &mut errs,
                                block_offset,
                                block_length,
                                &mut written,
                                &mut ret_err,
                                &repair,
                                stage_metrics_enabled,
                                require_surplus_source,
                                integrity.as_ref(),
                                offset,
                                None,
                                on_zero_copy_emit,
                            );
                            tokio::pin!(read_fut);
                            tokio::pin!(emit_fut);

                            let mut next: Option<StripeReadOutput> = None;
                            let mut flow: Option<StripeFlow> = None;
                            // Poll until emit finishes. Once it has, only keep waiting for
                            // the prefetch read when emit said `Continue` (that stripe is
                            // still needed). On `Stop` the loop condition is false
                            // immediately and we break; the pinned read future is then
                            // dropped at the end of this block, cancelling the in-flight
                            // read. `biased` polls emit first so a ready `Stop` cancels the
                            // read at the earliest opportunity.
                            while flow.is_none() || (matches!(flow, Some(StripeFlow::Continue)) && next.is_none()) {
                                tokio::select! {
                                    biased;
                                    f = &mut emit_fut, if flow.is_none() => flow = Some(f),
                                    n = &mut read_fut, if next.is_none() => next = Some(n),
                                }
                            }
                            (flow, next)
                        };

                        match flow {
                            // `next` is guaranteed `Some` here: the loop only exits with
                            // `Continue` once the read has also completed.
                            Some(StripeFlow::Continue) => {
                                reader.recycle_shards(&mut shards);
                                current = next;
                            }
                            // Emit stopped the loop. The speculative read is cancelled by
                            // dropping `read_fut` (it goes out of scope on `break`); its
                            // errors never surface against the stripe that stopped.
                            _ => break,
                        }
                    } else {
                        // Final stripe: nothing left to prefetch.
                        match self
                            .emit_decoded_stripe::<_, R>(
                                writer,
                                &mut shards,
                                &mut errs,
                                block_offset,
                                block_length,
                                &mut written,
                                &mut ret_err,
                                &repair,
                                stage_metrics_enabled,
                                require_surplus_source,
                                integrity.as_ref(),
                                offset,
                                None,
                                on_zero_copy_emit,
                            )
                            .await
                        {
                            StripeFlow::Continue => reader.recycle_shards(&mut shards),
                            StripeFlow::Stop => break,
                        }
                    }
                }
            }
        } else {
            // Default strictly-serial path: read → reconstruct → emit, one stripe
            // at a time. Byte-for-byte identical to the pre-HP-9 behaviour.
            for i in start..=end {
                let (block_offset, block_length) = block_geometry(i);

                if block_length == 0 {
                    // error!("erasure decode decode block_length == 0");
                    break;
                }

                let stage_metrics_enabled = rustfs_io_metrics::get_stage_metrics_enabled();
                let stripe_read_stage_start = get_stage_timer_if_enabled(stage_metrics_enabled);
                let (mut shards, mut errs) = reader.read().await;
                let stripe_exact_quorum = shards.iter().filter(|shard| shard.is_some()).count() == self.data_shards;
                exact_quorum |= stripe_exact_quorum;
                if stripe_exact_quorum && let Some(signal) = exact_quorum_signal {
                    signal.store(true, std::sync::atomic::Ordering::Relaxed);
                }
                record_get_stage_duration_if_enabled(
                    GET_OBJECT_PATH_LEGACY_DUPLEX,
                    GET_STAGE_STRIPE_READ,
                    stripe_read_stage_start,
                );

                match self
                    .emit_decoded_stripe(
                        writer,
                        &mut shards,
                        &mut errs,
                        block_offset,
                        block_length,
                        &mut written,
                        &mut ret_err,
                        &repair,
                        stage_metrics_enabled,
                        require_surplus_source,
                        integrity.as_ref(),
                        offset,
                        Some(&mut reader),
                        on_zero_copy_emit,
                    )
                    .await
                {
                    // Hand active-reader buffers back so the next stripe can reuse
                    // them without retaining offline shard data.
                    StripeFlow::Continue => reader.recycle_shards(&mut shards),
                    StripeFlow::Stop => break,
                }
            }
        }

        if ret_err.is_none() && written < length {
            ret_err = Some(Error::LessData.into());
        }

        DecodeOutcome {
            written,
            error: ret_err,
            exact_quorum,
            repair,
            frame_count: 0,
            read_dispatch_count: 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The warning is bounded; the retirement is not. Every call retires every
    /// reader still in flight and records why, however many calls came before.
    #[test]
    fn abandoned_readers_are_retired_on_every_call_while_their_log_is_bounded() {
        let active_readers = [true, false, true, true];
        for _ in 0..1_000 {
            let mut errs: Vec<Option<Error>> = vec![None, None, Some(Error::other("already failed")), None];
            let mut retire_readers = ShardIndexes::new();
            retire_abandoned_readers(&mut errs, &mut retire_readers, &active_readers);

            assert_eq!(retire_readers.as_slice(), &[0, 2, 3]);
            assert!(errs[1].is_none(), "an inactive reader is left alone");
            assert!(errs[0].is_some() && errs[3].is_some(), "an abandoned reader gets its timeout error");
            assert!(
                errs[2]
                    .as_ref()
                    .is_some_and(|error| error.to_string().contains("already failed")),
                "an existing error is kept"
            );
        }
        assert!(ABANDONED_READER_LOGS.claim().is_none(), "the burst used the window");
    }
    use crate::{
        disk::error::DiskError,
        erasure::codec::shard_emit::with_shard_emitter,
        erasure::coding::{BitrotReader, BitrotWriter},
        object_api::{GetObjectChunkReceiver, new_get_object_chunk_sink},
    };
    use rustfs_utils::HashAlgorithm;
    use std::future::Future;
    use std::io::Cursor;
    use std::pin::Pin;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use std::task::{Context, Poll};
    use tokio::io::AsyncRead;
    use tokio::io::ReadBuf;
    use tokio::time::{Instant as TokioInstant, Sleep};

    type BoxedShardReader = crate::io_support::bitrot::ShardReader;

    #[test]
    fn parallel_reader_keeps_stripe_scratch_out_of_line() {
        assert_eq!(
            std::mem::size_of::<Option<Box<StripeReadState>>>(),
            std::mem::size_of::<usize>(),
            "the request-scoped cache must remain pointer-sized",
        );
    }

    #[tokio::test]
    async fn parallel_reader_preserves_slot_count_above_inline_capacity() {
        const DATA_SHARDS: usize = INLINE_SHARD_SLOTS;
        const TOTAL_SHARDS: usize = INLINE_SHARD_SLOTS + 1;
        let readers = std::iter::repeat_with(|| None).take(TOTAL_SHARDS).collect();
        let erasure = Erasure::new(DATA_SHARDS, 1, DATA_SHARDS);
        let mut reader: ParallelReader<Cursor<Vec<u8>>> = ParallelReader::new(readers, erasure, 0, DATA_SHARDS);

        let (shards, errors) = reader.read().await;

        assert!(shards.spilled());
        assert!(errors.spilled());
        assert_eq!(shards.len(), TOTAL_SHARDS);
        assert_eq!(errors.len(), TOTAL_SHARDS);
    }

    #[tokio::test]
    async fn codec_reader_reuses_inline_and_spilled_stripe_scratch_between_reads() {
        for total_shards in [INLINE_SHARD_SLOTS, INLINE_SHARD_SLOTS + 1] {
            let data_shards = total_shards - 1;
            let readers = std::iter::repeat_with(|| None).take(total_shards).collect();
            let erasure = Erasure::new(data_shards, 1, data_shards * 2);
            let mut reader: ParallelReader<Cursor<Vec<u8>>> = ParallelReader::new(readers, erasure, 0, data_shards * 2);

            let first = ShardStripeSource::read_next_stripe(&mut reader).await;
            let first_state = (&*first) as *const StripeReadState;
            let first_storage = first.scratch_storage();
            assert_eq!(first_storage.2, total_shards > INLINE_SHARD_SLOTS);
            assert_eq!(first_storage.3, total_shards > INLINE_SHARD_SLOTS);
            ShardStripeSource::recycle_stripe(&mut reader, first);

            let second = ShardStripeSource::read_next_stripe(&mut reader).await;
            let second_storage = second.scratch_storage();

            assert_eq!(
                (&*second) as *const StripeReadState,
                first_state,
                "the request-scoped state must be reused"
            );
            assert_eq!(second_storage.0, first_storage.0, "shard slots must reuse their allocation");
            assert_eq!(second_storage.1, first_storage.1, "error slots must reuse their allocation");
            assert_eq!(second.into_parts().0.len(), total_shards);
        }
    }

    #[tokio::test]
    async fn empty_quantized_read_leaves_the_next_frame_intact() {
        let algo = HashAlgorithm::HighwayHash256S;
        let mut writer = BitrotWriter::new(Cursor::new(Vec::<u8>::new()), 4, algo.clone());
        writer.write(b"data").await.expect("encode frame");
        let wire = bytes::Bytes::from(writer.into_inner().into_inner());
        let mut reader = BitrotReader::new_with_frame_size(Cursor::new(wire), 8, 4, algo, false);
        let mut shard = ShardBuf::with_heap_capacity(8);
        assert_eq!(reader.read_shard_buffer(&mut shard, 0).await.expect("empty read"), 0);
        assert_eq!(reader.last_frame_count(), 0);
        assert_eq!(reader.read_shard_buffer(&mut shard, 4).await.expect("short shard"), 4);
        assert_eq!(shard.as_slice(), b"data");
        assert_eq!(reader.last_frame_count(), 1);
    }

    #[tokio::test]
    async fn verified_local_shard_keeps_the_frame_until_the_first_write() {
        let algo = HashAlgorithm::HighwayHash256S;
        let payload = vec![0x5a; 16 * 1024];
        let mut writer = BitrotWriter::new(Cursor::new(Vec::<u8>::new()), payload.len(), algo.clone());
        writer.write(&payload).await.expect("encode frame");
        let frame = bytes::Bytes::from(writer.into_inner().into_inner());
        let body = frame.slice(algo.size()..);

        for timeout in [Duration::ZERO, Duration::from_secs(5)] {
            let mut reader = BitrotReader::new(Cursor::new(frame.clone()), payload.len(), algo.clone(), false);
            let spare = ShardBuf::with_heap_capacity(payload.len());
            let original = spare.as_ptr();
            let (result, retired) =
                read_shard_result(0, ShardReadCost::Local, &mut reader, Some(spare), payload.len(), 2, timeout, None).await;
            let mut shard = result.expect("sound shard");
            assert!(!retired);
            assert_eq!(shard.as_slice(), payload);
            assert_eq!(shard.as_ptr(), body.as_ptr(), "the verified frame was copied");
            shard[1] ^= 1;
            assert_eq!(shard.as_ptr(), original, "reconstruction reuses the reserved buffer");
            assert_eq!(shard[1], 0x5b);
            assert_eq!(body.as_ref(), payload);
        }

        let mut bad = frame.to_vec();
        bad[algo.size()] ^= 1;
        let mut reader = BitrotReader::new(Cursor::new(bytes::Bytes::from(bad)), payload.len(), algo, false);
        let (result, _) =
            read_shard_result(0, ShardReadCost::Local, &mut reader, None, payload.len(), 2, Duration::ZERO, None).await;
        assert!(result.is_err(), "a damaged frame cannot enter the stripe");
    }

    #[tokio::test]
    async fn codec_reader_returns_shard_allocations_to_the_request_pool() {
        const SHARD_SIZE: usize = 16;
        let hash_algo = HashAlgorithm::None;
        let readers = vec![Some(create_reader(SHARD_SIZE, 2, 0x5a, &hash_algo, false).await)];
        let erasure = Erasure::new(1, 0, SHARD_SIZE);
        let mut reader = ParallelReader::new(readers, erasure, 0, SHARD_SIZE * 2);

        let first = ShardStripeSource::read_next_stripe(&mut reader).await;
        let first_allocation = first
            .shard_allocation(0)
            .expect("the first stripe should own its shard allocation");
        ShardStripeSource::recycle_stripe(&mut reader, first);
        assert_eq!(
            reader.buffers.stored_allocation(0),
            Some(first_allocation),
            "recycling a stripe must return its shard allocation to the request pool"
        );

        let second = ShardStripeSource::read_next_stripe(&mut reader).await;
        assert_eq!(
            second.shard_allocation(0),
            Some(first_allocation),
            "the next stripe must reuse the pooled shard allocation"
        );
    }

    /// Counts the raw bytes pulled from a shard stream, to prove which shards
    /// a decode path actually touches (backlog#923 call-count evidence).
    struct CountingShardReader {
        inner: Cursor<Vec<u8>>,
        bytes_read: Arc<AtomicUsize>,
    }

    /// Streaming test source: no in-memory block, so it exercises the same path a
    /// real disk stream takes.
    impl crate::erasure::coding::ShardSource for CountingShardReader {}

    impl AsyncRead for CountingShardReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            let before = buf.filled().len();
            let result = Pin::new(&mut self.inner).poll_read(cx, buf);
            if let Poll::Ready(Ok(())) = result {
                let delta = buf.filled().len() - before;
                self.bytes_read.fetch_add(delta, Ordering::SeqCst);
            }
            result
        }
    }

    async fn quantized_counting_readers(
        erasure: &Erasure,
        data: &[u8],
        frame_size: usize,
        slice_offset: usize,
        slice_length: usize,
        corrupt_shard: Option<usize>,
    ) -> (Vec<Option<BitrotReader<CountingShardReader>>>, Vec<Arc<AtomicUsize>>) {
        let shards = erasure.encode_data(data).expect("quantized fixture must encode");
        let mut readers = Vec::with_capacity(shards.len());
        let mut counters = Vec::with_capacity(shards.len());
        for shard in shards {
            let mut writer = BitrotWriter::new(Vec::new(), frame_size, HashAlgorithm::HighwayHash256S);
            for frame in shard[slice_offset..slice_offset + slice_length].chunks(frame_size) {
                writer.write(frame).await.expect("quantized fixture frame must write");
            }
            let mut encoded = writer.into_inner();
            if corrupt_shard == Some(readers.len()) {
                *encoded.last_mut().expect("fixture has a frame payload") ^= 0x80;
            }
            let bytes_read = Arc::new(AtomicUsize::new(0));
            readers.push(Some(BitrotReader::new_with_frame_size(
                CountingShardReader {
                    inner: Cursor::new(encoded),
                    bytes_read: Arc::clone(&bytes_read),
                },
                erasure.shard_size(),
                frame_size,
                HashAlgorithm::HighwayHash256S,
                false,
            )));
            counters.push(bytes_read);
        }
        (readers, counters)
    }

    async fn collect_chunk_sink(mut receiver: GetObjectChunkReceiver) -> Vec<u8> {
        let mut received = Vec::new();
        while let Some(chunk) = std::future::poll_fn(|cx| receiver.poll_next_chunk(cx, usize::MAX)).await {
            received.extend_from_slice(&chunk);
        }
        received
    }

    #[tokio::test]
    async fn quantized_direct_reads_only_the_requested_authenticated_data_shard() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        let (readers, counters) = quantized_counting_readers(&erasure, data, 4, 0, 4, None).await;
        let mut output = Vec::new();
        let outcome = erasure
            .decode_quantized_range_with_stripe_handles_and_reopeners(
                &mut output,
                readers,
                5,
                2,
                4,
                None,
                Vec::new(),
                Vec::new(),
                true,
            )
            .await;

        assert!(outcome.error.is_none(), "authenticated direct range must succeed: {:?}", outcome.error);
        assert_eq!(outcome.written, 2);
        assert_eq!(output, &data[9..11]);
        assert_eq!(outcome.frame_count, 1);
        assert_eq!(outcome.read_dispatch_count, 1);
        assert!(!outcome.repair.needed(true), "healthy reads must not report a repair");
        for (index, counter) in counters.iter().enumerate() {
            assert_eq!(
                counter.load(Ordering::SeqCst),
                if index == 1 {
                    HashAlgorithm::HighwayHash256S.size() + 4
                } else {
                    0
                },
                "healthy direct range must not read unrequested shard {index}"
            );
        }
    }

    #[tokio::test]
    async fn quantized_direct_can_be_disabled_without_changing_range_bytes() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        let (readers, counters) = quantized_counting_readers(&erasure, data, 4, 0, 4, None).await;
        let mut output = Vec::new();
        let outcome = erasure
            .decode_quantized_range_with_stripe_handles_and_reopeners(
                &mut output,
                readers,
                5,
                2,
                4,
                None,
                Vec::new(),
                Vec::new(),
                false,
            )
            .await;

        assert!(outcome.error.is_none(), "quorum decoder range must succeed: {:?}", outcome.error);
        assert_eq!(output, &data[9..11]);
        assert!(counters[0].load(Ordering::SeqCst) > 0, "disabled direct path must read the data quorum");
        assert!(
            counters[1].load(Ordering::SeqCst) > 0,
            "disabled direct path must read the requested data shard"
        );
        assert_eq!(counters[2].load(Ordering::SeqCst), 0);
        assert_eq!(counters[3].load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn quantized_direct_chunk_sink_verifies_every_frame_and_recovers_corruption() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        for corrupt in [false, true] {
            let (readers, counters) = quantized_counting_readers(&erasure, data, 4, 0, 8, corrupt.then_some(0)).await;
            let (sink, receiver) = new_get_object_chunk_sink(32);
            let (mut writer, emitter) = sink.take().expect("take the chunk sink").into_parts();
            let outcome = with_shard_emitter(
                emitter.expect("chunk sink must offer a shard emitter"),
                erasure.decode_quantized_range_with_stripe_handles_and_reopeners(
                    &mut writer,
                    readers,
                    2,
                    6,
                    8,
                    None,
                    Vec::new(),
                    Vec::new(),
                    true,
                ),
            )
            .await;

            assert!(outcome.error.is_none(), "corrupt={corrupt}: decode failed: {:?}", outcome.error);
            assert_eq!(
                outcome.written, 6,
                "corrupt={corrupt}: authenticated or reconstructed range must complete"
            );
            drop(writer);
            assert_eq!(
                collect_chunk_sink(receiver).await,
                &data[2..8],
                "corrupt={corrupt}: deliver the exact range once"
            );
            assert_eq!(
                outcome.repair.needed(false),
                corrupt,
                "observed corruption must survive successful reconstruction"
            );
            assert_eq!(
                counters[0].load(Ordering::SeqCst),
                2 * (HashAlgorithm::HighwayHash256S.size() + 4),
                "target must authenticate both frames exactly once, including the failing second frame"
            );
            if !corrupt {
                assert_eq!(outcome.frame_count, 2);
                assert_eq!(counters[1].load(Ordering::SeqCst), 0);
            } else {
                assert!(
                    counters[1].load(Ordering::SeqCst) > 0,
                    "reconstruction must read the remaining data shard"
                );
                assert!(counters[2].load(Ordering::SeqCst) + counters[3].load(Ordering::SeqCst) > 0);
            }
        }
    }

    #[tokio::test]
    async fn quantized_direct_missing_target_reconstructs_the_same_slice() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        let (mut readers, counters) = quantized_counting_readers(&erasure, data, 4, 4, 4, None).await;
        readers[1] = None;
        let mut output = Vec::new();
        let outcome = erasure
            .decode_quantized_range_with_stripe_handles_and_reopeners(
                &mut output,
                readers,
                5,
                2,
                4,
                None,
                Vec::new(),
                Vec::new(),
                true,
            )
            .await;

        assert_eq!(outcome.written, 2, "missing target must reconstruct from a read quorum");
        assert_eq!(output, &data[13..15], "fallback must remain aligned to the nonzero q slice");
        assert_eq!(counters[1].load(Ordering::SeqCst), 0);
        assert!(counters[0].load(Ordering::SeqCst) > 0);
        assert!(counters[2].load(Ordering::SeqCst) + counters[3].load(Ordering::SeqCst) > 0);
    }

    #[tokio::test]
    async fn quantized_direct_unrecoverable_corruption_emits_no_bytes() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        let (mut readers, _) = quantized_counting_readers(&erasure, data, 4, 0, 4, Some(0)).await;
        readers[1] = None;
        readers[3] = None;
        let mut output = Vec::new();
        let outcome = erasure
            .decode_quantized_range_with_stripe_handles_and_reopeners(
                &mut output,
                readers,
                1,
                2,
                4,
                None,
                Vec::new(),
                Vec::new(),
                true,
            )
            .await;

        assert!(outcome.error.is_some(), "insufficient reconstruction quorum must fail");
        assert_eq!(outcome.written, 0);
        assert!(output.is_empty(), "unverified data must never be emitted");
        assert!(outcome.repair.needed(false), "failed direct read must retain corruption evidence");
    }

    #[tokio::test]
    async fn quantized_direct_preserves_writer_failure() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        let (readers, _) = quantized_counting_readers(&erasure, data, 4, 0, 4, None).await;
        let outcome = erasure
            .decode_quantized_range_with_stripe_handles_and_reopeners(
                &mut FailingEmitWriter,
                readers,
                1,
                2,
                4,
                None,
                Vec::new(),
                Vec::new(),
                true,
            )
            .await;

        assert_eq!(outcome.error.expect("writer failure must escape").kind(), ErrorKind::BrokenPipe);
        assert_eq!(outcome.written, 0);
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn quantized_direct_chunk_sink_recovers_a_stalled_target_without_waiting_for_disk_timeout() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        let (readers, _) = quantized_counting_readers(&erasure, data, 4, 4, 4, None).await;
        let slow_until = TokioInstant::now() + Duration::from_secs(60);
        let readers = readers
            .into_iter()
            .enumerate()
            .map(|(index, reader)| {
                let bytes = reader.expect("fixture reader").inner_ref().inner.get_ref().clone();
                let source = if index == 1 {
                    TestShardReader::ReadyAt {
                        cursor: Cursor::new(bytes),
                        ready_at: slow_until,
                        sleep: None,
                    }
                } else {
                    TestShardReader::Ready(Cursor::new(bytes))
                };
                Some(BitrotReader::new_with_frame_size(
                    source,
                    erasure.shard_size(),
                    4,
                    HashAlgorithm::HighwayHash256S,
                    false,
                ))
            })
            .collect();
        let (sink, receiver) = new_get_object_chunk_sink(32);
        let (mut writer, emitter) = sink.take().expect("take the chunk sink").into_parts();
        let started = TokioInstant::now();
        let outcome = temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("30"))], async {
            with_shard_emitter(
                emitter.expect("chunk sink must offer a shard emitter"),
                erasure.decode_quantized_range_with_stripe_handles_and_reopeners(
                    &mut writer,
                    readers,
                    5,
                    2,
                    4,
                    None,
                    Vec::new(),
                    Vec::new(),
                    true,
                ),
            )
            .await
        })
        .await;

        assert!(outcome.error.is_none(), "hedged reconstruction failed: {:?}", outcome.error);
        assert_eq!(outcome.written, 2, "fast parity must recover the stalled q slice");
        drop(writer);
        assert_eq!(collect_chunk_sink(receiver).await, &data[13..15], "deliver the exact hedged range once");
        assert!(!outcome.repair.needed(true), "a hedged healthy target is not a missing storage shard");
        assert!(
            started.elapsed() <= Duration::from_millis(150),
            "direct attempt must admit reconstruction by the existing 100 ms hedge, elapsed={:?}",
            started.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn quantized_direct_pending_healthy_target_survives_missing_or_corrupt_parity() {
        let data = b"abcdefghijklmnop";
        let erasure = Erasure::new(2, 2, data.len());
        for corrupt_parity in [false, true] {
            let (readers, _) = quantized_counting_readers(&erasure, data, 4, 4, 4, None).await;
            let started = TokioInstant::now();
            let ready_at = started + Duration::from_millis(200);
            let readers = readers
                .into_iter()
                .enumerate()
                .map(|(index, reader)| {
                    let mut bytes = reader.expect("fixture reader").inner_ref().inner.get_ref().clone();
                    if index >= erasure.data_shards {
                        if !corrupt_parity {
                            return None;
                        }
                        *bytes.last_mut().expect("parity payload") ^= 0x80;
                    }
                    let source = if index == 1 {
                        TestShardReader::ReadyAt {
                            cursor: Cursor::new(bytes),
                            ready_at,
                            sleep: None,
                        }
                    } else {
                        TestShardReader::Ready(Cursor::new(bytes))
                    };
                    Some(BitrotReader::new_with_frame_size(
                        source,
                        erasure.shard_size(),
                        4,
                        HashAlgorithm::HighwayHash256S,
                        false,
                    ))
                })
                .collect();
            let mut output = Vec::new();
            let outcome = temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some("30"))], async {
                erasure
                    .decode_quantized_range_with_stripe_handles_and_reopeners(
                        &mut output,
                        readers,
                        5,
                        2,
                        4,
                        None,
                        Vec::new(),
                        Vec::new(),
                        true,
                    )
                    .await
            })
            .await;

            assert!(
                outcome.error.is_none(),
                "corrupt_parity={corrupt_parity}: healthy target must remain eligible"
            );
            assert_eq!(outcome.written, 2);
            assert_eq!(output, &data[13..15], "a failed competing quorum must not emit or duplicate range bytes");
            assert!(
                started.elapsed() >= Duration::from_millis(200) && started.elapsed() <= Duration::from_millis(250),
                "corrupt_parity={corrupt_parity}: wait for the healthy target, not the 30 s disk deadline"
            );
            assert_eq!(
                outcome.repair.needed(false),
                corrupt_parity,
                "actual observed parity corruption must survive a successful direct winner"
            );
        }
    }

    /// Build a production-shaped reader set: data shards as opened stream
    /// readers, parity shards as *unopened* deferred readers carrying stripe
    /// handles (mirroring `fill_deferred_bitrot_readers`). `truncate` shortens
    /// the given data shard buffers to simulate a reader dying mid-object.
    fn readers_with_deferred_parity(
        shard_bufs: &[Vec<u8>],
        data_shards: usize,
        shard_size: usize,
        hash_algo: &HashAlgorithm,
        truncate: &[(usize, usize)],
    ) -> (Vec<Option<BitrotReader<BoxedShardReader>>>, Vec<Option<DeferredReaderStripeHandle>>) {
        use crate::io_support::bitrot::create_deferred_bitrot_reader_with_stripe_handle;

        let mut readers = Vec::with_capacity(shard_bufs.len());
        let mut handles: Vec<Option<DeferredReaderStripeHandle>> = vec![None; shard_bufs.len()];
        for (i, buf) in shard_bufs.iter().enumerate() {
            if i < data_shards {
                let bytes = truncate
                    .iter()
                    .find(|(index, _)| *index == i)
                    .map(|(_, len)| buf[..*len].to_vec())
                    .unwrap_or_else(|| buf.clone());
                readers.push(Some(BitrotReader::new(
                    crate::io_support::bitrot::ShardReader::Stream(Box::new(Cursor::new(bytes))),
                    shard_size,
                    hash_algo.clone(),
                    false,
                )));
            } else {
                let (reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
                    Some(bytes::Bytes::from(buf.clone())),
                    None,
                    "test-bucket",
                    "test-object",
                    0,
                    buf.len(),
                    shard_size,
                    hash_algo.clone(),
                    false,
                    false,
                );
                readers.push(Some(reader));
                handles[i] = Some(handle);
            }
        }
        (readers, handles)
    }

    enum TestShardReader {
        Ready(Cursor<Vec<u8>>),
        ReadyAt {
            cursor: Cursor<Vec<u8>>,
            ready_at: TokioInstant,
            sleep: Option<Pin<Box<Sleep>>>,
        },
        Pending,
        /// Parks without self-waking so a surrounding timer can make a
        /// deterministic cancellation decision (unlike `Pending`, which is
        /// intentionally a busy-waking fixture for timeout tests).
        Parked,
        PartialThenPending {
            data: Vec<u8>,
            emitted: bool,
        },
        TimedOut,
        TerminalFileNotFound,
        /// Serves `cursor` (typically the first stripe's bytes) normally, then
        /// once it is exhausted parks on a long `sleep` instead of returning EOF —
        /// modelling a shard whose *next*-stripe read never completes (a wedged or
        /// very slow remote shard). Used by the prefetch cancel-safety test: the
        /// speculative next-stripe read must be cancelled, not waited out.
        PrefixThenSlow {
            cursor: Cursor<Vec<u8>>,
            stall: Duration,
            sleep: Option<Pin<Box<Sleep>>>,
            stall_polls: Arc<AtomicUsize>,
        },
    }

    impl crate::erasure::coding::ShardSource for TestShardReader {}

    impl AsyncRead for TestShardReader {
        fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
            match &mut *self {
                TestShardReader::Ready(cursor) => Pin::new(cursor).poll_read(cx, buf),
                TestShardReader::ReadyAt { cursor, ready_at, sleep } => {
                    if TokioInstant::now() < *ready_at {
                        let sleeper = sleep.get_or_insert_with(|| Box::pin(tokio::time::sleep_until(*ready_at)));
                        if sleeper.as_mut().poll(cx).is_pending() {
                            return Poll::Pending;
                        }
                    }
                    Pin::new(cursor).poll_read(cx, buf)
                }
                TestShardReader::Pending => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                TestShardReader::Parked => Poll::Pending,
                TestShardReader::PartialThenPending { data, emitted } => {
                    if *emitted {
                        cx.waker().wake_by_ref();
                        return Poll::Pending;
                    }

                    let len = data.len().min(buf.remaining());
                    buf.put_slice(&data[..len]);
                    *emitted = true;
                    Poll::Ready(Ok(()))
                }
                TestShardReader::TimedOut => Poll::Ready(Err(io::Error::new(ErrorKind::TimedOut, "test shard read timed out"))),
                TestShardReader::TerminalFileNotFound => {
                    Poll::Ready(Err(crate::disk::error::terminal_read_error_to_io(Error::FileNotFound)))
                }
                TestShardReader::PrefixThenSlow {
                    cursor,
                    stall,
                    sleep,
                    stall_polls,
                } => {
                    let before = buf.filled().len();
                    match Pin::new(cursor).poll_read(cx, buf) {
                        // Cursor still has bytes for the current stripe: serve them.
                        Poll::Ready(Ok(())) if buf.filled().len() != before => Poll::Ready(Ok(())),
                        // Cursor exhausted (would-be EOF): stall on a long sleep rather
                        // than signalling EOF, so the next-stripe read hangs. This parks
                        // the task cleanly (no busy `wake_by_ref` spin), letting the
                        // `#[tokio::test(start_paused = true)]` clock auto-advance.
                        Poll::Ready(Ok(())) => {
                            stall_polls.fetch_add(1, Ordering::SeqCst);
                            let stall = *stall;
                            let sleeper = sleep.get_or_insert_with(|| Box::pin(tokio::time::sleep(stall)));
                            let _ = sleeper.as_mut().poll(cx);
                            Poll::Pending
                        }
                        other => other,
                    }
                }
            }
        }
    }

    struct FailingEmitWriter;

    impl AsyncWrite for FailingEmitWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(io::Error::new(ErrorKind::BrokenPipe, "injected emit failure")))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct YieldOnceThenFailWriter {
        yielded: bool,
    }

    impl AsyncWrite for YieldOnceThenFailWriter {
        fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, _buf: &[u8]) -> Poll<io::Result<usize>> {
            if !self.yielded {
                self.yielded = true;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Err(io::Error::new(ErrorKind::BrokenPipe, "injected emit failure after prefetch poll")))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    struct DownstreamClosedWriter;

    impl AsyncWrite for DownstreamClosedWriter {
        fn poll_write(self: Pin<&mut Self>, _cx: &mut Context<'_>, _buf: &[u8]) -> Poll<io::Result<usize>> {
            Poll::Ready(Err(crate::diagnostics::get::mark_get_object_downstream_closed(io::Error::new(
                ErrorKind::BrokenPipe,
                "injected downstream close",
            ))))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    #[derive(Clone, Default)]
    struct CapturedLogs(Arc<Mutex<Vec<u8>>>);

    struct CapturedLogWriter(Arc<Mutex<Vec<u8>>>);

    impl CapturedLogs {
        fn contents(&self) -> String {
            String::from_utf8(self.0.lock().expect("captured logs mutex should not be poisoned").clone())
                .expect("captured logs should be valid UTF-8")
        }
    }

    impl std::io::Write for CapturedLogWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("captured logs mutex should not be poisoned")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedLogs {
        type Writer = CapturedLogWriter;

        fn make_writer(&'a self) -> Self::Writer {
            CapturedLogWriter(Arc::clone(&self.0))
        }
    }

    #[test]
    fn parallel_reader_constructor_variants_preserve_read_cost_and_verification_flags() {
        let erasure = Erasure::new(2, 1, 64);
        let readers = vec![None, None, None];
        let read_costs = vec![ShardReadCost::Local, ShardReadCost::Remote, ShardReadCost::Unknown];

        let reader: ParallelReader<Cursor<Vec<u8>>> =
            ParallelReader::new_with_metrics_path_read_costs_and_reconstruction_verification(
                readers,
                erasure.clone(),
                64,
                17,
                Some("constructor-test"),
                read_costs.clone(),
            );

        assert_eq!(reader.offset, reader.shard_size);
        assert_eq!(reader.read_costs, read_costs);
        assert!(reader.verify_reconstruction);

        let defaulted: ParallelReader<Cursor<Vec<u8>>> =
            ParallelReader::new_with_metrics_path_and_reconstruction_verification(vec![None, None, None], erasure, 0, 64, None);

        assert!(defaulted.read_costs.is_empty());
        assert_eq!(shard_read_launch_order(&defaulted.read_costs, 3, true), [0, 1, 2]);
        assert!(defaulted.verify_reconstruction);

        let quantized: ParallelReader<Cursor<Vec<u8>>> =
            ParallelReader::new_for_quantized_decode(vec![None, None, None], Erasure::new(2, 1, 64), 16, None, None);
        assert!(quantized.verify_reconstruction);
        assert!(quantized.demand_bound_lockstep);
        assert_eq!(quantized.engaged.as_slice(), &[true, true, false]);
    }

    #[tokio::test]
    async fn test_write_data_blocks_writes_range_across_blocks() {
        let mut blocks = vec![
            Some(ShardBuf::from(vec![1, 2, 3, 4])),
            Some(ShardBuf::from(vec![5, 6, 7])),
            Some(ShardBuf::from(vec![8, 9])),
        ];
        let mut out = Vec::new();

        let written = write_data_blocks(&mut out, &mut blocks, 3, 2, 5).await.unwrap();

        assert_eq!(written, 5);
        assert_eq!(out, vec![3, 4, 5, 6, 7]);
    }

    #[tokio::test]
    async fn test_write_data_blocks_rejects_short_data_after_offset() {
        let mut blocks = vec![Some(ShardBuf::from(vec![1, 2, 3, 4])), Some(ShardBuf::from(vec![5, 6, 7]))];
        let mut out = Vec::new();

        let err = write_data_blocks(&mut out, &mut blocks, 2, 3, 5).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn test_write_data_blocks_rejects_invalid_data_block_count() {
        let mut blocks = vec![Some(ShardBuf::from(vec![1, 2, 3, 4]))];
        let mut out = Vec::new();

        let err = write_data_blocks(&mut out, &mut blocks, 2, 0, 1).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn test_write_data_blocks_rejects_offset_length_overflow() {
        let mut blocks = vec![Some(ShardBuf::from(vec![1, 2, 3, 4]))];
        let mut out = Vec::new();

        let err = write_data_blocks(&mut out, &mut blocks, 1, usize::MAX, 1).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::InvalidInput);
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn test_write_data_blocks_rejects_missing_data_shard_even_when_total_bytes_are_available() {
        let mut blocks = vec![None, Some(ShardBuf::from(vec![1, 2, 3, 4]))];
        let mut out = Vec::new();

        let err = write_data_blocks(&mut out, &mut blocks, 2, 0, 1).await.unwrap_err();

        assert_eq!(err.kind(), ErrorKind::UnexpectedEof);
        assert!(out.is_empty());
    }

    #[tokio::test]
    async fn test_write_data_blocks_propagates_writer_emit_failure() {
        let mut blocks = vec![Some(ShardBuf::from(vec![1, 2, 3, 4]))];
        let mut writer = FailingEmitWriter;

        let err = write_data_blocks(&mut writer, &mut blocks, 1, 0, 4)
            .await
            .expect_err("writer failure must fail the decoded emit path");

        assert_eq!(err.kind(), ErrorKind::BrokenPipe);
        assert_eq!(err.to_string(), "injected emit failure");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn erasure_decode_logs_reconstructed_downstream_close_at_debug() {
        let logs = CapturedLogs::default();
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_writer(logs.clone())
            .with_ansi(false)
            .without_time()
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        let erasure = Erasure::new(2, 1, 64);
        let data: Vec<u8> = (0..64).collect();
        let shard_size = erasure.shard_size();
        let encoded = erasure.encode_data(&data).expect("test data should encode");
        let readers = vec![
            None,
            Some(BitrotReader::new(
                Cursor::new(encoded[1].to_vec()),
                shard_size,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(
                Cursor::new(encoded[2].to_vec()),
                shard_size,
                HashAlgorithm::None,
                false,
            )),
        ];

        let mut writer = DownstreamClosedWriter;
        let (written, err) = erasure.decode(&mut writer, readers, 0, data.len(), data.len()).await;

        assert_eq!(written, 0);
        assert_eq!(err.expect("downstream close must still terminate the GET").kind(), ErrorKind::BrokenPipe);
        let captured = logs.contents();
        assert!(captured.contains("Erasure decode stopped after downstream closed"));
        assert!(!captured.contains("Erasure decode failed to emit reconstructed data"));
    }

    #[tokio::test]
    async fn test_erasure_decode_rejects_reader_count_and_range_overflow() {
        let erasure = Erasure::new(2, 1, 64);
        let mut output = Vec::new();

        let (written, err) = erasure
            .decode(&mut output, Vec::<Option<BitrotReader<Cursor<Vec<u8>>>>>::new(), 0, 1, 1)
            .await;
        assert_eq!(written, 0);
        assert_eq!(err.expect("reader count mismatch should fail").kind(), ErrorKind::InvalidInput);

        let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = vec![None, None, None];
        let (written, err) = erasure.decode(&mut output, readers, usize::MAX, 1, usize::MAX).await;
        assert_eq!(written, 0);
        assert_eq!(err.expect("offset overflow should fail").kind(), ErrorKind::InvalidInput);

        let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = vec![None, None, None];
        let (written, err) = erasure.decode(&mut output, readers, 2, 8, 9).await;
        assert_eq!(written, 0);
        assert_eq!(err.expect("range beyond total length should fail").kind(), ErrorKind::InvalidInput);
    }

    #[tokio::test]
    async fn test_erasure_decode_zero_length_does_not_read_or_emit() {
        let erasure = Erasure::new(2, 1, 64);
        let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = vec![None, None, None];
        let mut output = Vec::new();

        let (written, err) = erasure.decode(&mut output, readers, 0, 0, 0).await;

        assert_eq!(written, 0);
        assert!(err.is_none());
        assert!(output.is_empty());
    }

    #[tokio::test]
    async fn test_erasure_decode_with_read_costs_restores_missing_data_shard_range() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let data: Vec<u8> = (0..BLOCK_SIZE as u8).collect();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let encoded = erasure.encode_data(&data).expect("encode should succeed");
        let readers = vec![
            None,
            Some(BitrotReader::new(
                Cursor::new(encoded[1].to_vec()),
                shard_size,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(
                Cursor::new(encoded[DATA_SHARDS].to_vec()),
                shard_size,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(
                Cursor::new(encoded[DATA_SHARDS + 1].to_vec()),
                shard_size,
                HashAlgorithm::None,
                false,
            )),
        ];
        let read_costs = vec![
            ShardReadCost::Local,
            ShardReadCost::SameNode,
            ShardReadCost::Remote,
            ShardReadCost::Unknown,
        ];

        let mut output = Vec::new();
        let (written, err) = erasure
            .decode_with_read_costs(&mut output, readers, 5, 37, data.len(), read_costs)
            .await;

        assert!(err.is_none(), "missing data shard should reconstruct with parity: {err:?}");
        assert_eq!(written, 37);
        assert_eq!(output, data[5..42]);
    }

    /// Regression for upstream issue #2716: ranged GETs going through
    /// `Erasure::decode` must return the requested byte range without
    /// panicking or truncating, including when the range starts at a
    /// non-zero offset and crosses EC block boundaries.
    #[tokio::test]
    async fn test_erasure_decode_ranged_read_returns_correct_bytes() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        // 200 bytes spans 3 full blocks + 1 partial block, exercising
        // the start/middle/end branches in `Erasure::decode`.
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let total_shards = DATA_SHARDS + PARITY_SHARDS;
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;

        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();

        let mut offset = 0;
        while offset < total_len {
            let end = (offset + BLOCK_SIZE).min(total_len);
            let shards = erasure.encode_data(&total_data[offset..end]).unwrap();
            for (i, shard) in shards.iter().enumerate() {
                shard_writers[i].write(shard).await.unwrap();
            }
            offset = end;
        }

        let shard_bufs: Vec<Vec<u8>> = shard_writers.into_iter().map(|w| w.into_inner().into_inner()).collect();

        // `Erasure::decode` does not seek the readers; the production caller
        // (`create_bitrot_reader`) positions each reader at the shard byte
        // offset corresponding to the request's start block. Mirror that here.
        let hash_size = hash_algo.size();
        let make_readers = |off: usize| -> Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> {
            let start_block = off / BLOCK_SIZE;
            let cursor_pos = start_block * (shard_size + hash_size);
            shard_bufs
                .iter()
                .map(|buf| {
                    let mut cursor = Cursor::new(buf.clone());
                    cursor.set_position(cursor_pos as u64);
                    Some(BitrotReader::new(cursor, shard_size, hash_algo.clone(), false))
                })
                .collect()
        };

        // (offset, length, description)
        let cases: &[(usize, usize, &str)] = &[
            (0, total_len, "full read"),
            (0, 50, "head from start, partial block"),
            (10, 30, "small range within first block"),
            (60, 80, "range crossing two block boundaries"),
            (128, 50, "range starting at block boundary"),
            (130, 10, "small range deep in middle"),
            (192, 8, "tail covering last partial block"),
        ];

        for &(off, len, desc) in cases {
            let mut output = Vec::new();
            let (written, err) = erasure.decode(&mut output, make_readers(off), off, len, total_len).await;
            assert!(err.is_none(), "{}: unexpected error: {:?}", desc, err);
            assert_eq!(written, len, "{}: written != length", desc);
            assert_eq!(output, total_data[off..off + len], "{}: bytes mismatch", desc);
        }
    }

    async fn copy_source_bitrot_shards(erasure: &Erasure, payload: &[u8], corrupt_parity: bool) -> Vec<Vec<u8>> {
        let mut writers: Vec<_> = (0..erasure.data_shards + erasure.parity_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), erasure.shard_size(), HashAlgorithm::HighwayHash256))
            .collect();
        for block in payload.chunks(erasure.block_size) {
            let shards = erasure.encode_data(block).expect("copy source should encode");
            for (index, shard) in shards.iter().enumerate() {
                let mut bytes = shard.to_vec();
                if corrupt_parity && index == erasure.data_shards {
                    // A stale source can have a valid per-shard bitrot checksum.
                    // Reframe the changed parity to exercise reconstruction verification.
                    bytes[0] ^= 0x80;
                }
                writers[index].write(&bytes).await.expect("copy source should frame");
            }
        }
        writers.into_iter().map(|writer| writer.into_inner().into_inner()).collect()
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copy_source_reads_exact_quorum_across_stripes_and_ranges() {
        const BLOCK_SIZE: usize = 768;
        let payload: Vec<_> = (0..BLOCK_SIZE * 3 + 37)
            .map(|index| (index.wrapping_mul(31) % 251) as u8)
            .collect();

        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(12, 4, BLOCK_SIZE, uses_legacy);
            let buffers = copy_source_bitrot_shards(&erasure, &payload, false).await;
            for offline in [[0, 1, 2, 3], [0, 5, 12, 15]] {
                for (offset, length) in [(0, payload.len()), (BLOCK_SIZE + 17, payload.len() - BLOCK_SIZE - 17)] {
                    let frame_offset = offset / BLOCK_SIZE * (erasure.shard_size() + HashAlgorithm::HighwayHash256.size());
                    let positioned: Vec<_> = buffers.iter().map(|bytes| bytes[frame_offset..].to_vec()).collect();
                    let (mut readers, handles) =
                        readers_with_deferred_parity(&positioned, 12, erasure.shard_size(), &HashAlgorithm::HighwayHash256, &[]);
                    for index in offline {
                        readers[index] = None;
                    }
                    let mut output = Vec::new();
                    let (written, error) = crate::set_disk::with_get_object_read_policy(
                        crate::set_disk::GetObjectReadPolicy::CopySource,
                        erasure.decode_with_stripe_handles(&mut output, readers, offset, length, payload.len(), None, handles),
                    )
                    .await;

                    assert!(error.is_none(), "legacy={uses_legacy}, offline={offline:?}, offset={offset}: {error:?}");
                    assert_eq!(written, length);
                    assert_eq!(output, payload[offset..offset + length]);
                }
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copy_source_recovers_exact_quorum_after_first_stripe() {
        const BLOCK_SIZE: usize = 768;
        let payload: Vec<_> = (0..BLOCK_SIZE * 3 + 37)
            .map(|index| (index.wrapping_mul(31) % 251) as u8)
            .collect();
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(12, 4, BLOCK_SIZE, uses_legacy);
            let buffers = copy_source_bitrot_shards(&erasure, &payload, false).await;
            let first_frame = erasure.shard_size() + HashAlgorithm::HighwayHash256.size();
            let (readers, handles) = readers_with_deferred_parity(
                &buffers,
                12,
                erasure.shard_size(),
                &HashAlgorithm::HighwayHash256,
                &[(0, first_frame), (1, first_frame), (2, first_frame), (3, first_frame)],
            );
            let mut output = Vec::new();
            let (written, error) = crate::set_disk::with_get_object_read_policy(
                crate::set_disk::GetObjectReadPolicy::CopySource,
                erasure.decode_with_stripe_handles(&mut output, readers, 0, payload.len(), payload.len(), None, handles),
            )
            .await;

            assert!(error.is_none(), "legacy={uses_legacy}: late shard loss should recover: {error:?}");
            assert_eq!(written, payload.len());
            assert_eq!(output, payload);
        }
    }

    #[tokio::test]
    async fn zero_parity_full_and_prefix_reads_reject_an_incomplete_stripe_before_output() {
        let block_size = 64;
        for data_shards in [1, 4] {
            let erasure = Erasure::new(data_shards, 0, block_size);
            let shard_size = erasure.shard_size();
            for length in [block_size, shard_size / 2] {
                let mut output = Vec::new();
                let readers = make_test_readers(data_shards, shard_size, 1, &HashAlgorithm::HighwayHash256, &[], &[]).await;
                let (written, error) = erasure.decode(&mut output, readers, 0, length, block_size).await;
                assert!(error.is_none(), "complete stripe: {error:?}");
                assert_eq!(written, length);
                assert_eq!(output.len(), length);

                let last = [data_shards - 1];
                for (missing, corrupt) in [(&last[..], &[][..]), (&[][..], &last[..])] {
                    output.clear();
                    let readers =
                        make_test_readers(data_shards, shard_size, 1, &HashAlgorithm::HighwayHash256, missing, corrupt).await;
                    let (written, error) = erasure.decode(&mut output, readers, 0, length, block_size).await;
                    assert_eq!(
                        error.expect("incomplete stripe must fail").to_string(),
                        Error::ErasureReadQuorum.to_string()
                    );
                    assert_eq!(written, 0);
                    assert!(output.is_empty());
                }
            }
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copy_source_below_read_quorum_fails_before_output() {
        const BLOCK_SIZE: usize = 768;
        let payload = vec![0x5a; BLOCK_SIZE * 2 + 37];
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(12, 4, BLOCK_SIZE, uses_legacy);
            let buffers = copy_source_bitrot_shards(&erasure, &payload, false).await;
            let (mut readers, handles) =
                readers_with_deferred_parity(&buffers, 12, erasure.shard_size(), &HashAlgorithm::HighwayHash256, &[]);
            for reader in readers.iter_mut().take(5) {
                *reader = None;
            }
            let mut output = Vec::new();
            let (written, error) = crate::set_disk::with_get_object_read_policy(
                crate::set_disk::GetObjectReadPolicy::CopySource,
                erasure.decode_with_stripe_handles(&mut output, readers, 0, payload.len(), payload.len(), None, handles),
            )
            .await;

            assert_eq!(written, 0);
            assert!(output.is_empty());
            assert_eq!(
                error
                    .expect("eleven shards cannot reconstruct twelve data shards")
                    .to_string(),
                Error::ErasureReadQuorum.to_string()
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn copy_source_rejects_corrupt_surplus_parity_before_output() {
        const BLOCK_SIZE: usize = 768;
        let payload = vec![0x5a; BLOCK_SIZE * 2 + 37];
        for uses_legacy in [false, true] {
            let erasure = Erasure::new_with_options(12, 4, BLOCK_SIZE, uses_legacy);
            let buffers = copy_source_bitrot_shards(&erasure, &payload, true).await;
            let (mut readers, handles) =
                readers_with_deferred_parity(&buffers, 12, erasure.shard_size(), &HashAlgorithm::HighwayHash256, &[]);
            for reader in readers.iter_mut().take(3) {
                *reader = None;
            }
            let mut output = Vec::new();
            let (written, error) = crate::set_disk::with_get_object_read_policy(
                crate::set_disk::GetObjectReadPolicy::CopySource,
                erasure.decode_with_stripe_handles(&mut output, readers, 0, payload.len(), payload.len(), None, handles),
            )
            .await;

            assert_eq!(written, 0);
            assert!(output.is_empty());
            let error = error.expect("copy must reject inconsistent surplus parity despite valid bitrot framing");
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            assert!(error.to_string().contains("inconsistent read source shards"));
        }
    }

    /// Guards the shard-buffer reuse in `ParallelReader`: a multi-stripe
    /// `Erasure::decode` that reconstructs missing data shards on every stripe
    /// must still return byte-exact output. Reconstructed and parity buffers are
    /// recycled into the next stripe, so this catches stale-byte leaks or a
    /// missing resize between stripes (including the short final stripe). Run
    /// with bitrot verification both on and off.
    #[tokio::test]
    async fn test_erasure_decode_with_missing_shards_reuses_buffers() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        // 200 bytes => 3 full blocks + 1 partial: several stripes are decoded
        // through the same `ParallelReader`, so its buffers are reused.
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let total_shards = DATA_SHARDS + PARITY_SHARDS;
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;

        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();

        let mut offset = 0;
        while offset < total_len {
            let end = (offset + BLOCK_SIZE).min(total_len);
            let shards = erasure.encode_data(&total_data[offset..end]).unwrap();
            for (i, shard) in shards.iter().enumerate() {
                shard_writers[i].write(shard).await.unwrap();
            }
            offset = end;
        }

        let shard_bufs: Vec<Vec<u8>> = shard_writers.into_iter().map(|w| w.into_inner().into_inner()).collect();

        // Drop two data shards: each stripe must be reconstructed from the
        // remaining data + parity shards, and those reconstructed buffers are
        // what gets recycled.
        let missing = [0usize, 2usize];
        for verify in [true, false] {
            let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = shard_bufs
                .iter()
                .enumerate()
                .map(|(i, buf)| {
                    if missing.contains(&i) {
                        None
                    } else {
                        Some(BitrotReader::new(Cursor::new(buf.clone()), shard_size, hash_algo.clone(), !verify))
                    }
                })
                .collect();

            let mut output = Vec::new();
            let (written, err) = erasure.decode(&mut output, readers, 0, total_len, total_len).await;
            assert!(err.is_none(), "verify={verify}: unexpected error: {err:?}");
            assert_eq!(written, total_len, "verify={verify}: short write");
            assert_eq!(output, total_data, "verify={verify}: reconstructed bytes mismatch");
        }
    }

    #[tokio::test]
    async fn test_erasure_decode_rejects_inconsistent_reconstruction_sources() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let data: Vec<u8> = (0..BLOCK_SIZE as u8).collect();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let encoded = erasure.encode_data(&data).expect("encode should succeed");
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

        let mut output = Vec::new();
        let (written, err) = erasure.decode(&mut output, readers, 0, data.len(), data.len()).await;

        assert_eq!(written, 0);
        let err = err.expect("inconsistent parity sources must fail the read");
        assert_eq!(err.kind(), ErrorKind::InvalidData);
        assert!(err.to_string().contains("inconsistent read source shards"));
        assert!(output.is_empty());
    }

    /// One mid-object data-shard death scenario, shared by the gate-on and
    /// gate-off variants of `test_erasure_decode_recovers_when_data_shard_dies_midway`.
    async fn run_decode_midway_death_case(hash_algo: HashAlgorithm, context: &str) {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        // 200 bytes => 3 full stripes + 1 partial: the failing data shard reads
        // the first stripe, then errors on every later stripe.
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let total_shards = DATA_SHARDS + PARITY_SHARDS;
        let shard_size = erasure.shard_size();
        let hash_size = hash_algo.size();

        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();

        let mut offset = 0;
        while offset < total_len {
            let end = (offset + BLOCK_SIZE).min(total_len);
            let shards = erasure.encode_data(&total_data[offset..end]).unwrap();
            for (i, shard) in shards.iter().enumerate() {
                shard_writers[i].write(shard).await.unwrap();
            }
            offset = end;
        }

        let shard_bufs: Vec<Vec<u8>> = shard_writers.into_iter().map(|w| w.into_inner().into_inner()).collect();

        // Truncate data shard 0 to only its first (hash+data) block: it reads
        // the first stripe successfully, then errors (UnexpectedEof), forcing
        // every later stripe to engage the deferred parity readers aligned to
        // the failing stripe.
        let first_block_len = (hash_size + shard_size).min(shard_bufs[0].len());
        let (readers, handles) =
            readers_with_deferred_parity(&shard_bufs, DATA_SHARDS, shard_size, &hash_algo, &[(0, first_block_len)]);

        let mut output = Vec::new();
        let (written, err) = erasure
            .decode_with_stripe_handles(&mut output, readers, 0, total_len, total_len, None, handles)
            .await;
        assert!(
            err.is_none(),
            "{context}, algo={hash_algo:?}: mid-object data-shard failure must still reconstruct: {err:?}"
        );
        assert_eq!(
            written, total_len,
            "{context}, algo={hash_algo:?}: short write after mid-object shard failure"
        );
        assert_eq!(
            output, total_data,
            "{context}, algo={hash_algo:?}: reconstructed bytes mismatch (stripe desync?)"
        );
    }

    /// Regression for backlog#832 (extended for backlog#923): a data shard
    /// reader that dies partway through a multi-stripe object must still
    /// reconstruct byte-exact output, and the parity readers that fill in for
    /// it must be aligned to the current stripe. With the data-shards-only
    /// gate on, parity slots are unopened deferred readers whose stripe handle
    /// advances the pending open offset to the failing stripe — mirroring the
    /// production GET reader setup. Covers both the streaming per-block
    /// checksum format and the no-per-block-hash (`hash_size == 0`) format,
    /// where the offset mapping degrades to the identity function (merge gate
    /// for backlog#923). Also run with the gate off to lock the default
    /// (read-all-shards) behavior.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_erasure_decode_recovers_when_data_shard_dies_midway() {
        for enabled in [None, Some("true")] {
            temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, enabled)], async {
                let context = if enabled.is_some() { "data-shards-only" } else { "default" };
                for hash_algo in [HashAlgorithm::HighwayHash256, HashAlgorithm::None] {
                    run_decode_midway_death_case(hash_algo, context).await;
                }
            })
            .await;
        }
    }

    // ---- backlog#930 HP-9 step 2: legacy decode-loop stripe prefetch ----

    /// Encode `total_data` into per-shard bitrot streams for the given layout,
    /// returning the raw shard buffers.
    async fn encode_prefetch_object(erasure: &Erasure, total_data: &[u8], hash_algo: &HashAlgorithm) -> Vec<Vec<u8>> {
        let total_shards = erasure.data_shards + erasure.parity_shards;
        let shard_size = erasure.shard_size();
        let block_size = erasure.block_size;
        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();
        let mut offset = 0;
        while offset < total_data.len() {
            let end = (offset + block_size).min(total_data.len());
            let shards = erasure.encode_data(&total_data[offset..end]).unwrap();
            for (i, shard) in shards.iter().enumerate() {
                shard_writers[i].write(shard).await.unwrap();
            }
            offset = end;
        }
        shard_writers.into_iter().map(|w| w.into_inner().into_inner()).collect()
    }

    /// Build a reader set positioned at the block covering `offset`, optionally
    /// dropping (`missing`) or byte-flipping (`corrupt`) individual shards. All
    /// readers keep bitrot verification ON so corruption is actually detected.
    fn build_prefetch_readers(
        shard_bufs: &[Vec<u8>],
        shard_size: usize,
        hash_algo: &HashAlgorithm,
        block_size: usize,
        offset: usize,
        missing: &[usize],
        corrupt: &[usize],
    ) -> Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> {
        let hash_size = hash_algo.size();
        let start_block = offset / block_size;
        let cursor_pos = start_block * (shard_size + hash_size);
        shard_bufs
            .iter()
            .enumerate()
            .map(|(i, buf)| {
                if missing.contains(&i) {
                    return None;
                }
                let mut bytes = buf.clone();
                if corrupt.contains(&i) {
                    // Flip the first data byte of the starting block, past its
                    // per-block checksum, so bitrot verification must reject it.
                    let flip = cursor_pos + hash_size;
                    if flip < bytes.len() {
                        bytes[flip] ^= 0xFF;
                    }
                }
                let mut cursor = Cursor::new(bytes);
                cursor.set_position(cursor_pos as u64);
                Some(BitrotReader::new(cursor, shard_size, hash_algo.clone(), false))
            })
            .collect()
    }

    /// One prefetch env configuration: a label plus the env vars it sets.
    type PrefetchEnvConfig = (&'static str, Vec<(&'static str, Option<&'static str>)>);

    /// Prefetch on/off env configurations exercised by the HP-9 tests.
    /// `serial-default` pins both switches off (the byte-identical serial path);
    /// the others turn the depth-1 prefetch pipeline on through each switch and
    /// through a count above 1 (which collapses to depth 1 by design).
    fn prefetch_env_configs() -> Vec<PrefetchEnvConfig> {
        vec![
            (
                "serial-default",
                vec![
                    (ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, None),
                    (ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, None),
                ],
            ),
            (
                "prefetch-count-2",
                vec![
                    (ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, Some("2")),
                    (ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, None),
                ],
            ),
            (
                "bitrot-overlap",
                vec![
                    (ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, None),
                    (ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, Some("true")),
                ],
            ),
            (
                "prefetch-count-8",
                vec![
                    (ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, Some("8")),
                    (ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, Some("true")),
                ],
            ),
        ]
    }

    /// Full and ranged healthy reads must be byte-exact under every prefetch
    /// configuration, proving the depth-1 pipeline preserves range offset/length
    /// precision, the short final stripe, and equivalence with the serial path.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_legacy_prefetch_full_and_range_reads_match_serial() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;
        let shard_bufs = encode_prefetch_object(&erasure, &total_data, &hash_algo).await;

        let cases: &[(usize, usize, &str)] = &[
            (0, total_len, "full read"),
            (0, 50, "head partial block"),
            (10, 30, "within first block"),
            (60, 80, "crossing two block boundaries"),
            (128, 50, "starting at block boundary"),
            (130, 10, "small range deep in middle"),
            (192, 8, "tail partial block"),
            // Multi-stripe ranges ending exactly on a block boundary exercise the
            // `end_remainder == 0 => block_size` geometry branch under the prefetch
            // pipeline (the final covered stripe must emit a full block, not a
            // short tail). See backlog#930 HP-9 step 2 adversarial review.
            (0, 128, "two full stripes ending on block boundary"),
            (64, 64, "single full interior stripe on boundaries"),
        ];

        for (label, vars) in prefetch_env_configs() {
            temp_env::async_with_vars(vars, async {
                for &(off, len, desc) in cases {
                    let readers = build_prefetch_readers(&shard_bufs, shard_size, &hash_algo, BLOCK_SIZE, off, &[], &[]);
                    let mut output = Vec::new();
                    let (written, err) = erasure.decode(&mut output, readers, off, len, total_len).await;
                    assert!(err.is_none(), "{label}/{desc}: unexpected error {err:?}");
                    assert_eq!(written, len, "{label}/{desc}: written mismatch");
                    assert_eq!(output, total_data[off..off + len], "{label}/{desc}: bytes mismatch");
                }
            })
            .await;
        }
    }

    /// Degraded read: two data shards offline, so every stripe reconstructs from
    /// the survivors. Must stay byte-exact under prefetch, exercising buffer
    /// recycle and reconstruction while the next stripe read runs concurrently.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_legacy_prefetch_degraded_read_reconstructs() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;
        let shard_bufs = encode_prefetch_object(&erasure, &total_data, &hash_algo).await;

        for (label, vars) in prefetch_env_configs() {
            temp_env::async_with_vars(vars, async {
                let readers = build_prefetch_readers(&shard_bufs, shard_size, &hash_algo, BLOCK_SIZE, 0, &[0, 2], &[]);
                let mut output = Vec::new();
                let (written, err) = erasure.decode(&mut output, readers, 0, total_len, total_len).await;
                assert!(err.is_none(), "{label}: degraded read errored {err:?}");
                assert_eq!(written, total_len, "{label}: degraded short write");
                assert_eq!(output, total_data, "{label}: degraded bytes mismatch");
            })
            .await;
        }
    }

    /// A single bit-flipped data shard must be rejected by HighwayHash on every
    /// prefetch configuration, and the object must still reconstruct byte-exact
    /// from the survivors — proving prefetch neither bypasses bitrot nor lets a
    /// corrupt shard leak into the output.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_legacy_prefetch_rejects_corrupt_shard_but_recovers() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;
        let shard_bufs = encode_prefetch_object(&erasure, &total_data, &hash_algo).await;

        for (label, vars) in prefetch_env_configs() {
            temp_env::async_with_vars(vars, async {
                let readers = build_prefetch_readers(&shard_bufs, shard_size, &hash_algo, BLOCK_SIZE, 0, &[], &[1]);
                let mut output = Vec::new();
                let outcome = erasure
                    .decode_with_stripe_handles_and_reopeners_with_diagnostics(
                        &mut output,
                        readers,
                        0,
                        total_len,
                        total_len,
                        None,
                        Vec::new(),
                        Vec::new(),
                    )
                    .await;
                assert!(outcome.error.is_none(), "{label}: corrupt-shard read errored {:?}", outcome.error);
                assert_eq!(outcome.written, total_len, "{label}: corrupt-shard short write");
                assert_eq!(output, total_data, "{label}: corrupt bytes leaked into output");
                assert!(
                    outcome.repair.needed(false),
                    "{label}: minority corruption must survive successful reconstruction"
                );
                let readers = build_prefetch_readers(&shard_bufs, shard_size, &hash_algo, BLOCK_SIZE, 0, &[], &[]);
                let mut healthy_output = Vec::new();
                let healthy = erasure
                    .decode_with_stripe_handles_and_reopeners_with_diagnostics(
                        &mut healthy_output,
                        readers,
                        0,
                        total_len,
                        total_len,
                        None,
                        Vec::new(),
                        Vec::new(),
                    )
                    .await;
                assert!(healthy.error.is_none());
                assert_eq!(healthy_output, total_data);
                assert!(
                    !healthy.repair.needed(true),
                    "{label}: healthy/deferred shards cannot create repair evidence"
                );
            })
            .await;
        }
    }

    /// Unrecoverable stripe 0 (two shards offline + one corrupt leaves < quorum)
    /// must fail the read on every prefetch configuration, and must not emit any
    /// bytes reconstructed from absent/corrupt data — so a speculatively
    /// prefetched read can never turn a failure into silent garbage output.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_legacy_prefetch_unrecoverable_corruption_errors() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;
        let shard_bufs = encode_prefetch_object(&erasure, &total_data, &hash_algo).await;

        for (label, vars) in prefetch_env_configs() {
            temp_env::async_with_vars(vars, async {
                let readers = build_prefetch_readers(&shard_bufs, shard_size, &hash_algo, BLOCK_SIZE, 0, &[0, 1], &[2]);
                let mut output = Vec::new();
                let (_written, err) = erasure.decode(&mut output, readers, 0, total_len, total_len).await;
                assert!(err.is_some(), "{label}: unrecoverable corruption must fail the read");
                assert!(output.is_empty(), "{label}: emitted bytes despite an unrecoverable stripe 0");
            })
            .await;
        }
    }

    /// The first stripe is fully recoverable but the parity readers are
    /// truncated to one block, so a *later* stripe loses quorum. Under prefetch
    /// that later read is issued speculatively while stripe 0 emits, yet its
    /// failure must be attributed to the later stripe: stripe 0's bytes are
    /// emitted and the read then fails, rather than the prefetch error poisoning
    /// the already-good stripe.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_legacy_prefetch_attributes_late_stripe_failure() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;
        let hash_size = hash_algo.size();
        let shard_bufs = encode_prefetch_object(&erasure, &total_data, &hash_algo).await;
        let first_block_len = hash_size + shard_size;

        for (label, vars) in prefetch_env_configs() {
            temp_env::async_with_vars(vars, async {
                let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = shard_bufs
                    .iter()
                    .enumerate()
                    .map(|(i, buf)| {
                        if i == 0 || i == 1 {
                            return None; // two data shards offline
                        }
                        let bytes = if i >= DATA_SHARDS {
                            buf[..first_block_len.min(buf.len())].to_vec() // parity: one block only
                        } else {
                            buf.clone()
                        };
                        Some(BitrotReader::new(Cursor::new(bytes), shard_size, hash_algo.clone(), false))
                    })
                    .collect();
                let mut output = Vec::new();
                let (written, err) = erasure.decode(&mut output, readers, 0, total_len, total_len).await;
                assert!(err.is_some(), "{label}: truncated-parity object must fail on the later stripe");
                assert_eq!(written, BLOCK_SIZE, "{label}: first stripe must emit before the later failure");
                assert_eq!(output, total_data[..BLOCK_SIZE], "{label}: first stripe bytes wrong");
            })
            .await;
        }
    }

    /// `hash_size == 0` (HashAlgorithm::None) direct pass-through must stay
    /// byte-exact under prefetch for both a full and a mid-object range read.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_legacy_prefetch_no_hash_passthrough() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::None;
        let shard_bufs = encode_prefetch_object(&erasure, &total_data, &hash_algo).await;

        for (label, vars) in prefetch_env_configs() {
            temp_env::async_with_vars(vars, async {
                for &(off, len) in &[(0usize, total_len), (70usize, 90usize)] {
                    let readers = build_prefetch_readers(&shard_bufs, shard_size, &hash_algo, BLOCK_SIZE, off, &[], &[]);
                    let mut output = Vec::new();
                    let (written, err) = erasure.decode(&mut output, readers, off, len, total_len).await;
                    assert!(err.is_none(), "{label}: no-hash read errored {err:?}");
                    assert_eq!(written, len, "{label}: no-hash written mismatch");
                    assert_eq!(output, total_data[off..off + len], "{label}: no-hash bytes mismatch");
                }
            })
            .await;
        }
    }

    /// The prefetch gate is off by default and turns on through either switch.
    #[test]
    #[serial_test::serial]
    fn test_legacy_stripe_prefetch_gate_defaults_off() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, None::<&str>),
                (ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, None::<&str>),
            ],
            || assert!(!legacy_stripe_prefetch_enabled(), "prefetch must default off"),
        );
        temp_env::with_vars([(ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, Some("2"))], || {
            assert!(legacy_stripe_prefetch_enabled(), "count > 1 must enable prefetch");
        });
        temp_env::with_vars([(ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, Some("true"))], || {
            assert!(legacy_stripe_prefetch_enabled(), "overlap switch must enable prefetch");
        });
        temp_env::with_vars([(ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, Some("1"))], || {
            assert!(!legacy_stripe_prefetch_enabled(), "count == 1 must stay serial");
        });
    }

    /// A copy source must remain demand-bound even when an operator has opted
    /// into the ordinary GET overlap switches. The policy also enables the
    /// deferred-parity lockstep mode so healthy copies do not consume parity
    /// streams until reconstruction needs them.
    #[tokio::test]
    #[serial_test::serial]
    async fn demand_bound_policy_disables_stripe_read_ahead_and_uses_data_only_lockstep() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, Some("8")),
                (ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, Some("true")),
                (ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, Some("false")),
            ],
            async {
                assert!(legacy_stripe_prefetch_enabled());
                assert!(!get_lockstep_data_shards_only_enabled());

                with_decode_read_policy(DecodeReadPolicy::DemandBound, async {
                    assert!(!legacy_stripe_prefetch_enabled());
                    assert!(get_lockstep_data_shards_only_enabled());
                })
                .await;

                assert!(legacy_stripe_prefetch_enabled());
                assert!(!get_lockstep_data_shards_only_enabled());
            },
        )
        .await;
    }

    /// Cancel-safety (https://github.com/rustfs/backlog/issues/1310): when the
    /// current stripe's emit fails (client disconnect / broken pipe), the
    /// speculatively prefetched next-stripe read must be *cancelled*, not waited
    /// out. Each shard serves the first stripe and then stalls for `STALL` on the
    /// next-stripe read (a wedged remote shard); the per-shard read timeout is
    /// pinned far above the assertion window. Under the paused clock the correct
    /// path returns at virtual t≈0 (read future dropped); a `tokio::join!`
    /// regression would block until the shard read timeout, so this test fails
    /// closed if cancel-safety is reverted.
    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn test_legacy_prefetch_cancels_next_read_on_emit_failure() {
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        // Two full stripes: stripe 0 emits (and fails), stripe 1 is the prefetch
        // that must be cancelled.
        let total_data: Vec<u8> = (0..(2 * BLOCK_SIZE) as u32).map(|i| i as u8).collect();
        let total_len = total_data.len();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;
        let hash_size = hash_algo.size();
        let shard_bufs = encode_prefetch_object(&erasure, &total_data, &hash_algo).await;
        let first_block_len = hash_size + shard_size;

        // Shard read timeout and next-stripe stall both far exceed the assertion
        // window, so a regression cannot "pass" by timing out inside the window.
        const READ_TIMEOUT_SECS: &str = "600";
        const STALL: Duration = Duration::from_secs(3600);
        const ASSERT_WINDOW: Duration = Duration::from_secs(5);

        // Overlap on (bitrot-decode overlap switch) so the prefetch branch runs.
        let vars = [
            (ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, Some("true")),
            (rustfs_config::ENV_OBJECT_DISK_READ_TIMEOUT, Some(READ_TIMEOUT_SECS)),
        ];
        temp_env::async_with_vars(vars, async {
            let stall_polls = Arc::new(AtomicUsize::new(0));
            let readers: Vec<Option<BitrotReader<TestShardReader>>> = shard_bufs
                .iter()
                .map(|buf| {
                    // Serve only the first stripe's bytes, then stall the next read.
                    let prefix = buf[..first_block_len.min(buf.len())].to_vec();
                    let reader = TestShardReader::PrefixThenSlow {
                        cursor: Cursor::new(prefix),
                        stall: STALL,
                        sleep: None,
                        stall_polls: Arc::clone(&stall_polls),
                    };
                    Some(BitrotReader::new(reader, shard_size, hash_algo.clone(), false))
                })
                .collect();

            let mut writer = YieldOnceThenFailWriter { yielded: false };
            let start = TokioInstant::now();
            let (written, err) = erasure.decode(&mut writer, readers, 0, total_len, total_len).await;
            let elapsed = start.elapsed();

            // Emit failed on stripe 0, so the GET fails with no bytes emitted.
            assert!(err.is_some(), "emit failure must surface as an error");
            assert_eq!(written, 0, "the failing writer accepts no bytes");
            assert!(
                stall_polls.load(Ordering::SeqCst) > 0,
                "the speculative next-stripe read must be in flight before emit fails"
            );
            // The decisive assertion: the prefetch read was cancelled rather than
            // awaited. Without cancel-safety this would take READ_TIMEOUT_SECS.
            assert!(
                elapsed < ASSERT_WINDOW,
                "prefetch next-stripe read was not cancelled on emit failure: took {elapsed:?} \
                 (>= {ASSERT_WINDOW:?}); a tokio::join! regression waits out the shard read timeout"
            );
        })
        .await;
    }

    /// Decode a healthy 2+2 multi-stripe object through the lockstep GET path
    /// and return the raw bytes pulled from each shard stream.
    async fn healthy_lockstep_shard_bytes() -> (usize, Vec<usize>) {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        // 200 bytes => 3 full stripes + 1 partial.
        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let total_shards = DATA_SHARDS + PARITY_SHARDS;
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;

        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();

        let mut offset = 0;
        while offset < total_len {
            let end = (offset + BLOCK_SIZE).min(total_len);
            let shards = erasure.encode_data(&total_data[offset..end]).unwrap();
            for (i, shard) in shards.iter().enumerate() {
                shard_writers[i].write(shard).await.unwrap();
            }
            offset = end;
        }

        let shard_bufs: Vec<Vec<u8>> = shard_writers.into_iter().map(|w| w.into_inner().into_inner()).collect();

        let counters: Vec<Arc<AtomicUsize>> = (0..total_shards).map(|_| Arc::new(AtomicUsize::new(0))).collect();
        let readers: Vec<Option<BitrotReader<CountingShardReader>>> = shard_bufs
            .iter()
            .enumerate()
            .map(|(i, buf)| {
                Some(BitrotReader::new(
                    CountingShardReader {
                        inner: Cursor::new(buf.clone()),
                        bytes_read: Arc::clone(&counters[i]),
                    },
                    shard_size,
                    hash_algo.clone(),
                    false,
                ))
            })
            .collect();

        // `Erasure::decode` is the reconstruction-verifying (lockstep) GET path.
        let mut output = Vec::new();
        let (written, err) = erasure.decode(&mut output, readers, 0, total_len, total_len).await;
        assert!(err.is_none(), "healthy decode must succeed: {err:?}");
        assert_eq!(written, total_len);
        assert_eq!(output, total_data);

        (DATA_SHARDS, counters.iter().map(|counter| counter.load(Ordering::SeqCst)).collect())
    }

    /// Merge gate for backlog#923: with the gate on, the healthy lockstep GET
    /// path must read only the data shards — parity readers stay unopened and
    /// contribute zero read bytes. This is the call-count proof of the 2x read
    /// amplification fix (2+2 layout reads 2 shards per stripe, not 4).
    #[tokio::test]
    #[serial_test::serial]
    async fn test_lockstep_healthy_get_reads_only_data_shards() {
        temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, Some("true"))], async {
            let (data_shards, shard_bytes) = healthy_lockstep_shard_bytes().await;
            for (i, bytes) in shard_bytes.iter().enumerate() {
                if i < data_shards {
                    assert!(*bytes > 0, "data shard {i} must be read on the healthy path");
                } else {
                    assert_eq!(
                        *bytes, 0,
                        "healthy GET must not read parity shard {i} (2x read amplification, backlog#923)"
                    );
                }
            }
        })
        .await;
    }

    /// Compatibility lock: with the gate off (default), raw `Erasure::decode`
    /// without deferred parity handles keeps the pre-backlog#923 behavior and
    /// reads every live shard — including parity — on every stripe.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_lockstep_default_reads_all_shards_per_stripe() {
        temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, None::<&str>)], async {
            let (_data_shards, shard_bytes) = healthy_lockstep_shard_bytes().await;
            for (i, bytes) in shard_bytes.iter().enumerate() {
                assert!(*bytes > 0, "default lockstep behavior must read shard {i} on every stripe");
            }
        })
        .await;
    }

    /// Merge gate for backlog#923: reconstruction verification must stay
    /// active when parity is engaged mid-object. When a data shard dies at
    /// stripe k, the lockstep path engages one parity reader beyond the decode
    /// quorum (`erasure.rs` only verifies when `available > data_shards`), so
    /// a parity shard whose content is inconsistent with the surviving data —
    /// while still passing its own bitrot hash — must be detected and fail the
    /// read instead of silently corrupting the reconstructed output. Run with
    /// the gate on and off: the rejection must hold in both modes.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_erasure_decode_rejects_inconsistent_parity_engaged_midstream() {
        for enabled in [None, Some("true")] {
            temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, enabled)], async {
                run_inconsistent_parity_midstream_case(if enabled.is_some() { "data-shards-only" } else { "default" }).await;
            })
            .await;
        }
    }

    async fn run_inconsistent_parity_midstream_case(context: &str) {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;

        let total_data: Vec<u8> = (0..200u32).map(|i| i as u8).collect();
        let total_len = total_data.len();

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let total_shards = DATA_SHARDS + PARITY_SHARDS;
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;
        let hash_size = hash_algo.size();

        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();

        let mut offset = 0;
        let mut stripe = 0usize;
        while offset < total_len {
            let end = (offset + BLOCK_SIZE).min(total_len);
            let shards = erasure.encode_data(&total_data[offset..end]).unwrap();
            for (i, shard) in shards.iter().enumerate() {
                // Corrupt the first parity shard's payload for every stripe
                // after the first, *before* it is bitrot-hashed: the shard
                // passes its own hash check but is inconsistent with the
                // erasure-coded set.
                if i == DATA_SHARDS && stripe >= 1 {
                    let mut corrupted = shard.to_vec();
                    corrupted[0] ^= 0x80;
                    shard_writers[i].write(&corrupted).await.unwrap();
                } else {
                    shard_writers[i].write(shard).await.unwrap();
                }
            }
            offset = end;
            stripe += 1;
        }

        let shard_bufs: Vec<Vec<u8>> = shard_writers.into_iter().map(|w| w.into_inner().into_inner()).collect();

        // Data shard 0 dies after stripe 0, forcing parity engagement at stripe 1.
        let first_block_len = (hash_size + shard_size).min(shard_bufs[0].len());
        let (readers, handles) =
            readers_with_deferred_parity(&shard_bufs, DATA_SHARDS, shard_size, &hash_algo, &[(0, first_block_len)]);

        let mut output = Vec::new();
        let (_written, err) = erasure
            .decode_with_stripe_handles(&mut output, readers, 0, total_len, total_len, None, handles)
            .await;

        let err = err.unwrap_or_else(|| panic!("{context}: inconsistent parity engaged mid-stream must fail the read"));
        assert_eq!(err.kind(), ErrorKind::InvalidData, "{context}");
        assert!(err.to_string().contains("inconsistent read source shards"), "{context}: {err}");
    }

    #[cfg(feature = "m-compatible")]
    #[tokio::test]
    async fn test_erasure_decode_preserves_compressed_stream_near_block_boundary() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 1024 * 1024;

        use crate::io_support::rio::CompressReader;
        use rustfs_utils::CompressionAlgorithm;
        use tokio::io::AsyncReadExt;

        let plaintext_size = 8 * BLOCK_SIZE + 123;
        let plaintext = (0..plaintext_size)
            .scan(0x9e37_79b9_7f4a_7c15u64, |state, _| {
                *state ^= *state << 7;
                *state ^= *state >> 9;
                *state = state.wrapping_mul(0xbf58_476d_1ce4_e5b9);
                Some((*state >> 32) as u8)
            })
            .collect::<Vec<_>>();

        let mut compressor = CompressReader::new(Cursor::new(plaintext), CompressionAlgorithm::default());
        let mut compressed = Vec::new();
        compressor.read_to_end(&mut compressed).await.unwrap();

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let total_shards = DATA_SHARDS + PARITY_SHARDS;
        let shard_size = erasure.shard_size();
        let hash_algo = HashAlgorithm::HighwayHash256;

        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();

        for block in compressed.chunks(BLOCK_SIZE) {
            let shards = erasure.encode_data(block).unwrap();
            for (i, shard) in shards.iter().enumerate() {
                shard_writers[i].write(shard).await.unwrap();
            }
        }

        let shard_bufs: Vec<Vec<u8>> = shard_writers.into_iter().map(|w| w.into_inner().into_inner()).collect();
        let readers = shard_bufs
            .iter()
            .map(|buf| Some(BitrotReader::new(Cursor::new(buf.clone()), shard_size, hash_algo.clone(), false)))
            .collect();

        let mut decoded = Vec::new();
        let (written, err) = erasure
            .decode(&mut decoded, readers, 0, compressed.len(), compressed.len())
            .await;

        assert!(err.is_none(), "unexpected decode error: {err:?}");
        assert_eq!(written, compressed.len());
        assert_eq!(decoded, compressed);
    }

    #[test]
    #[serial_test::serial]
    fn test_shard_locality_preference_gate_defaults_disabled() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, None::<&str>),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            || {
                assert_eq!(get_shard_locality_scheduling_mode(), ShardLocalitySchedulingMode::Off);
                assert!(!get_shard_locality_preference_enabled());
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_shard_locality_scheduling_mode_parses_supported_values() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("observe")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            || {
                assert_eq!(get_shard_locality_scheduling_mode(), ShardLocalitySchedulingMode::Observe);
                assert!(!get_shard_locality_preference_enabled());
            },
        );

        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("on")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            || {
                assert_eq!(get_shard_locality_scheduling_mode(), ShardLocalitySchedulingMode::On);
                assert!(get_shard_locality_preference_enabled());
                assert!(should_collect_shard_read_costs());
            },
        );

        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("unexpected")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, Some("true")),
            ],
            || {
                assert_eq!(get_shard_locality_scheduling_mode(), ShardLocalitySchedulingMode::Off);
                assert!(!get_shard_locality_preference_enabled());
            },
        );

        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, None::<&str>),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, Some("true")),
            ],
            || {
                assert_eq!(get_shard_locality_scheduling_mode(), ShardLocalitySchedulingMode::On);
                assert!(get_shard_locality_preference_enabled());
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_shard_locality_scheduling_off_does_not_collect_without_metrics() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("off")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            || {
                rustfs_io_metrics::set_get_stage_metrics_enabled(false);
                assert!(!should_collect_shard_read_costs());
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_shard_locality_scheduling_observe_collects_only_with_stage_metrics() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("observe")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            || {
                // Without stage metrics there is no reporting channel, so
                // observe mode must not pay the cost-collection overhead.
                rustfs_io_metrics::set_get_stage_metrics_enabled(false);
                assert!(!should_collect_shard_read_costs());

                rustfs_io_metrics::set_get_stage_metrics_enabled(true);
                assert!(should_collect_shard_read_costs());
                assert!(!get_shard_locality_preference_enabled());
                let read_costs = [ShardReadCost::Remote, ShardReadCost::Local, ShardReadCost::SameNode];
                assert_eq!(shard_read_launch_order(&read_costs, read_costs.len(), false), vec![0, 1, 2]);
                rustfs_io_metrics::set_get_stage_metrics_enabled(false);
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_shard_locality_scheduling_on_enables_reordering() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("on")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            || {
                assert!(get_shard_locality_preference_enabled());
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn test_shard_locality_legacy_preference_gate_still_enables_on() {
        temp_env::with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, None::<&str>),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, Some("true")),
            ],
            || {
                assert!(get_shard_locality_preference_enabled());
            },
        );
    }

    #[test]
    fn test_shard_locality_read_launch_order_is_gated() {
        let read_costs = [
            ShardReadCost::Remote,
            ShardReadCost::Local,
            ShardReadCost::Unknown,
            ShardReadCost::SameNode,
            ShardReadCost::Remote,
        ];

        assert_eq!(shard_read_launch_order(&read_costs, read_costs.len(), false), vec![0, 1, 2, 3, 4]);
        assert_eq!(shard_read_launch_order(&read_costs, read_costs.len(), true), vec![1, 3, 0, 4, 2]);
        assert_eq!(
            shard_read_launch_order(&[ShardReadCost::Remote, ShardReadCost::Local], 4, true),
            [1, 0, 2, 3]
        );
        let wide_order = shard_read_launch_order(&read_costs, INLINE_LOCALITY_READER_SLOTS + 1, true);
        let expected: Vec<_> = [1, 3, 0, 4, 2]
            .into_iter()
            .chain(read_costs.len()..=INLINE_LOCALITY_READER_SLOTS)
            .collect();
        assert_eq!(wide_order, expected);
    }

    #[test]
    fn test_shard_locality_remote_avoid_potential_is_observe_only() {
        assert_eq!(shard_locality_remote_avoid_potential(2, 4, 4), 2);
        assert_eq!(shard_locality_remote_avoid_potential(2, 2, 4), 0);
        assert_eq!(shard_locality_remote_avoid_potential(3, 3, 4), 2);
    }

    #[test]
    #[serial_test::serial]
    fn parallel_reader_drops_metrics_path_when_stage_metrics_disabled() {
        let erasure = Erasure::new(2, 1, 32);
        let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = vec![None, None, None];

        rustfs_io_metrics::set_get_stage_metrics_enabled(false);
        let reader = ParallelReader::new_with_metrics_path(readers, erasure.clone(), 0, 1, Some(GET_OBJECT_PATH_LEGACY_DUPLEX));
        assert_eq!(reader.metrics_path, None);

        let readers: Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> = vec![None, None, None];
        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        let reader = ParallelReader::new_with_metrics_path(readers, erasure, 0, 1, Some(GET_OBJECT_PATH_LEGACY_DUPLEX));
        assert_eq!(reader.metrics_path, Some(GET_OBJECT_PATH_LEGACY_DUPLEX));

        rustfs_io_metrics::set_get_stage_metrics_enabled(false);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn parallel_reader_records_metrics_for_observe_and_locality_policy_modes() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 4;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        for (mode, expected_data_slots) in [("off", vec![0, 1, 2, 3]), ("on", vec![2, 3, 4, 5])] {
            temp_env::async_with_vars(
                [
                    (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some(mode)),
                    (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
                ],
                async {
                    rustfs_io_metrics::set_get_stage_metrics_enabled(true);
                    let hash_algo = HashAlgorithm::HighwayHash256;
                    let readers =
                        make_test_readers(DATA_SHARDS + PARITY_SHARDS, SHARD_SIZE, NUM_SHARDS, &hash_algo, &[], &[]).await;
                    let read_costs = vec![
                        ShardReadCost::Remote,
                        ShardReadCost::Remote,
                        ShardReadCost::Local,
                        ShardReadCost::SameNode,
                        ShardReadCost::Local,
                        ShardReadCost::SameNode,
                    ];
                    let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
                    let mut parallel_reader = ParallelReader::new_with_metrics_path_and_read_costs(
                        readers,
                        erasure,
                        0,
                        NUM_SHARDS * BLOCK_SIZE,
                        Some(GET_OBJECT_PATH_LEGACY_DUPLEX),
                        read_costs,
                    );

                    let (bufs, errs) = parallel_reader.read().await;

                    assert_eq!(parallel_reader.metrics_path, Some(GET_OBJECT_PATH_LEGACY_DUPLEX));
                    assert!(errs.iter().all(Option::is_none));
                    for index in expected_data_slots {
                        assert_eq!(bufs[index].as_deref(), Some(&[(index % 256) as u8; SHARD_SIZE][..]));
                    }
                    rustfs_io_metrics::set_get_stage_metrics_enabled(false);
                },
            )
            .await;
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_parallel_reader_local_first_avoids_remote_when_local_quorum_exists() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("on")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            async {
                const NUM_SHARDS: usize = 1;
                const BLOCK_SIZE: usize = 64;
                const DATA_SHARDS: usize = 4;
                const PARITY_SHARDS: usize = 2;
                const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

                let hash_algo = HashAlgorithm::HighwayHash256;
                let readers = make_test_readers(DATA_SHARDS + PARITY_SHARDS, SHARD_SIZE, NUM_SHARDS, &hash_algo, &[], &[]).await;
                let read_costs = vec![
                    ShardReadCost::Remote,
                    ShardReadCost::Remote,
                    ShardReadCost::Local,
                    ShardReadCost::SameNode,
                    ShardReadCost::Local,
                    ShardReadCost::SameNode,
                ];
                let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
                let mut parallel_reader = ParallelReader::new_with_metrics_path_and_read_costs(
                    readers,
                    erasure,
                    0,
                    NUM_SHARDS * BLOCK_SIZE,
                    None,
                    read_costs,
                );

                let (bufs, errs) = parallel_reader.read().await;

                assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());
                assert!(bufs[0].is_none());
                assert!(bufs[1].is_none());
                for (index, buf) in bufs.iter().enumerate().take(DATA_SHARDS + PARITY_SHARDS).skip(2) {
                    assert_eq!(buf.as_deref(), Some(&[(index % 256) as u8; SHARD_SIZE][..]));
                }
                assert!(errs.iter().all(Option::is_none));
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_parallel_reader_local_missing_falls_back_to_remote() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("on")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            async {
                const NUM_SHARDS: usize = 1;
                const BLOCK_SIZE: usize = 64;
                const DATA_SHARDS: usize = 4;
                const PARITY_SHARDS: usize = 2;
                const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

                let hash_algo = HashAlgorithm::HighwayHash256;
                let readers = make_test_readers(DATA_SHARDS + PARITY_SHARDS, SHARD_SIZE, NUM_SHARDS, &hash_algo, &[1], &[]).await;
                let read_costs = vec![
                    ShardReadCost::Local,
                    ShardReadCost::Local,
                    ShardReadCost::Local,
                    ShardReadCost::Local,
                    ShardReadCost::Remote,
                    ShardReadCost::Remote,
                ];
                let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
                let mut parallel_reader = ParallelReader::new_with_metrics_path_and_read_costs(
                    readers,
                    erasure,
                    0,
                    NUM_SHARDS * BLOCK_SIZE,
                    None,
                    read_costs,
                );

                let (bufs, errs) = parallel_reader.read().await;

                assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());
                assert!(matches!(errs[1], Some(Error::FileNotFound)));
                assert_eq!(bufs[4].as_deref(), Some(&[4u8; SHARD_SIZE][..]));
                assert!(bufs[5].is_none());
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_parallel_reader_local_corrupt_falls_back_to_remote() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("on")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            async {
                const NUM_SHARDS: usize = 1;
                const BLOCK_SIZE: usize = 64;
                const DATA_SHARDS: usize = 4;
                const PARITY_SHARDS: usize = 2;
                const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

                let hash_algo = HashAlgorithm::HighwayHash256;
                let readers = make_test_readers(DATA_SHARDS + PARITY_SHARDS, SHARD_SIZE, NUM_SHARDS, &hash_algo, &[], &[1]).await;
                let read_costs = vec![
                    ShardReadCost::Local,
                    ShardReadCost::Local,
                    ShardReadCost::Local,
                    ShardReadCost::Local,
                    ShardReadCost::Remote,
                    ShardReadCost::Remote,
                ];
                let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
                let mut parallel_reader = ParallelReader::new_with_metrics_path_and_read_costs(
                    readers,
                    erasure,
                    0,
                    NUM_SHARDS * BLOCK_SIZE,
                    None,
                    read_costs,
                );

                let (bufs, errs) = parallel_reader.read().await;

                assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());
                assert_eq!(errs[1], Some(DiskError::FileCorrupt));
                assert_eq!(bufs[4].as_deref(), Some(&[4u8; SHARD_SIZE][..]));
                assert!(bufs[5].is_none());
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_erasure_decode_local_first_preserves_output_order() {
        temp_env::async_with_vars(
            [
                (ENV_RUSTFS_SHARD_LOCALITY_SCHEDULING, Some("on")),
                (ENV_RUSTFS_GET_SHARD_LOCALITY_PREFERENCE_ENABLE, None::<&str>),
            ],
            async {
                const DATA_SHARDS: usize = 4;
                const PARITY_SHARDS: usize = 2;
                const BLOCK_SIZE: usize = 64;

                let total_data: Vec<u8> = (0..BLOCK_SIZE as u32).map(|i| i as u8).collect();
                let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
                let shard_size = erasure.shard_size();
                let hash_algo = HashAlgorithm::HighwayHash256;
                let shard_bufs = encode_test_object(&erasure, &total_data, shard_size, &hash_algo).await;
                let readers = shard_bufs
                    .iter()
                    .map(|buf| Some(BitrotReader::new(Cursor::new(buf.clone()), shard_size, hash_algo.clone(), false)))
                    .collect();
                let read_costs = vec![
                    ShardReadCost::Remote,
                    ShardReadCost::Remote,
                    ShardReadCost::Local,
                    ShardReadCost::Local,
                    ShardReadCost::SameNode,
                    ShardReadCost::SameNode,
                ];

                let mut output = Vec::new();
                let (written, err) = erasure
                    .decode_with_read_costs(&mut output, readers, 0, total_data.len(), total_data.len(), read_costs)
                    .await;

                assert!(err.is_none(), "unexpected decode error: {err:?}");
                assert_eq!(written, total_data.len());
                assert_eq!(output, total_data);
            },
        )
        .await;
    }

    #[tokio::test]
    async fn test_parallel_reader_normal() {
        const BLOCK_SIZE: usize = 64;
        const NUM_SHARDS: usize = 2;
        const DATA_SHARDS: usize = 8;
        const PARITY_SHARDS: usize = 4;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let reader_offset = 0;
        let mut readers = vec![];
        for i in 0..(DATA_SHARDS + PARITY_SHARDS) {
            readers.push(Some(
                create_reader(SHARD_SIZE, NUM_SHARDS, (i % 256) as u8, &HashAlgorithm::HighwayHash256, false).await,
            ));
        }

        let erausre = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new(readers, erausre, reader_offset, NUM_SHARDS * BLOCK_SIZE);

        for _ in 0..NUM_SHARDS {
            let (bufs, errs) = parallel_reader.read().await;

            bufs.into_iter().enumerate().for_each(|(index, buf)| {
                if index < DATA_SHARDS {
                    assert!(buf.is_some());
                    let buf = buf.unwrap();
                    assert_eq!(SHARD_SIZE, buf.len());
                    assert_eq!(index as u8, buf[0]);
                } else {
                    assert!(buf.is_none());
                }
            });

            assert!(errs.iter().filter(|err| err.is_some()).count() == 0);
        }
    }

    #[tokio::test]
    async fn test_parallel_reader_with_offline_disks() {
        const OFFLINE_DISKS: usize = 2;
        const NUM_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 8;
        const PARITY_SHARDS: usize = 4;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let reader_offset = 0;
        let mut readers = vec![];
        for i in 0..(DATA_SHARDS + PARITY_SHARDS) {
            if i < OFFLINE_DISKS {
                // Two disks are offline
                readers.push(None);
            } else {
                readers.push(Some(
                    create_reader(SHARD_SIZE, NUM_SHARDS, (i % 256) as u8, &HashAlgorithm::HighwayHash256, false).await,
                ));
            }
        }

        let erausre = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new(readers, erausre, reader_offset, NUM_SHARDS * BLOCK_SIZE);

        for _ in 0..NUM_SHARDS {
            let (bufs, errs) = parallel_reader.read().await;

            assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());
            assert_eq!(OFFLINE_DISKS, errs.iter().filter(|err| err.is_some()).count());
        }
    }

    #[tokio::test]
    async fn test_parallel_reader_with_bitrots() {
        const BITROT_DISKS: usize = 2;
        const NUM_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 8;
        const PARITY_SHARDS: usize = 4;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let reader_offset = 0;
        let mut readers = vec![];
        for i in 0..(DATA_SHARDS + PARITY_SHARDS) {
            readers.push(Some(
                create_reader(SHARD_SIZE, NUM_SHARDS, (i % 256) as u8, &HashAlgorithm::HighwayHash256, i < BITROT_DISKS).await,
            ));
        }

        let erausre = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new(readers, erausre, reader_offset, NUM_SHARDS * BLOCK_SIZE);

        for _ in 0..NUM_SHARDS {
            let (bufs, errs) = parallel_reader.read().await;

            assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());
            assert_eq!(
                BITROT_DISKS,
                errs.iter().filter(|err| matches!(err, Some(DiskError::FileCorrupt))).count()
            );
        }
    }

    #[tokio::test]
    async fn test_parallel_reader_replaces_timed_out_shard_with_parity() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 1;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            Some(BitrotReader::new(TestShardReader::TimedOut, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new(readers, erasure, 0, NUM_SHARDS * BLOCK_SIZE);

        let (bufs, errs) = parallel_reader.read().await;

        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(parallel_reader.readers[0].is_none());
        assert!(bufs[0].is_none());
        assert!(bufs[1].is_some());
        assert!(bufs[2].is_some());
        assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());
    }

    #[tokio::test]
    async fn test_parallel_reader_schedules_extra_parity_for_reconstruction_verification() {
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            None,
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![3_u8; SHARD_SIZE])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader =
            ParallelReader::new_with_metrics_path_and_reconstruction_verification(readers, erasure, 0, BLOCK_SIZE, None);

        let (bufs, errs) = parallel_reader.read().await;

        assert!(errs[0].is_none() || matches!(&errs[0], Some(DiskError::FileNotFound)));
        assert!(bufs[0].is_none());
        assert_eq!(3, bufs.iter().filter(|buf| buf.is_some()).count());
        assert!(bufs[1].is_some());
        assert!(bufs[2].is_some());
        assert!(bufs[3].is_some());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_parallel_reader_records_metrics_for_success_missing_error_and_timeout() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        rustfs_io_metrics::set_get_stage_metrics_enabled(true);
        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(TestShardReader::TimedOut, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
            None,
        ];
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure,
            0,
            NUM_SHARDS * BLOCK_SIZE,
            Some(GET_OBJECT_PATH_LEGACY_DUPLEX),
            vec![
                ShardReadCost::Local,
                ShardReadCost::SameNode,
                ShardReadCost::Remote,
                ShardReadCost::Unknown,
            ],
            Duration::from_millis(20),
            false,
        );

        let started = std::time::Instant::now();
        let (bufs, errs) = parallel_reader.read().await;

        rustfs_io_metrics::set_get_stage_metrics_enabled(false);
        assert!(started.elapsed() < Duration::from_secs(1));
        assert_eq!(parallel_reader.metrics_path, Some(GET_OBJECT_PATH_LEGACY_DUPLEX));
        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(matches!(&errs[1], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(matches!(&errs[3], Some(Error::FileNotFound)));
        assert_eq!(bufs[2].as_deref(), Some(&[2_u8; SHARD_SIZE][..]));
    }

    #[tokio::test]
    async fn test_parallel_reader_uses_parity_without_waiting_for_pending_shard() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 1;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader =
            ParallelReader::new_with_read_timeout(readers, erasure, 0, NUM_SHARDS * BLOCK_SIZE, Duration::from_secs(60));

        let (bufs, errs) = tokio::time::timeout(Duration::from_millis(500), parallel_reader.read())
            .await
            .expect("parallel reader should use ready parity without waiting for pending data shard");

        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(parallel_reader.readers[0].is_none());
        assert!(bufs[0].is_none());
        assert!(bufs[1].is_some());
        assert!(bufs[2].is_some());
        assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());
    }

    /// Lockstep GET regression for the large-object first-byte tail (backlog#1156).
    /// A single slow data shard must not stall the stripe for the full per-shard
    /// `read_timeout`: once the hedge delay elapses and the stripe already holds a
    /// decode-plus-verification quorum, the lockstep read retires the straggler and
    /// returns in ~hedge_delay even though `read_timeout` is 60s. Before the hedge
    /// the lockstep path waited for every launched read, so this completed in
    /// ~read_timeout (the 10s stall observed on large-object GETs) instead of ~100ms.
    #[tokio::test]
    async fn test_lockstep_hedges_slow_shard_instead_of_waiting_read_timeout() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        // Two parity so data_shards + 1 shards are available without the slow one.
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            // Data shard 0 never resolves; without the hedge the stripe waits out
            // the full 60s read timeout for it.
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![3_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        // Reconstruction verification selects the lockstep read path.
        let mut parallel_reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure,
            0,
            NUM_SHARDS * BLOCK_SIZE,
            None,
            vec![ShardReadCost::Unknown; 4],
            Duration::from_secs(60),
            true,
        );
        assert!(parallel_reader.verify_reconstruction, "test must exercise the lockstep read path");

        let (bufs, errs) = tokio::time::timeout(Duration::from_millis(500), parallel_reader.read())
            .await
            .expect("lockstep read must hedge the slow shard instead of waiting out the 60s read timeout");

        // The slow data shard was hedged: retired with a TimedOut error; the stripe
        // reached data_shards + 1 shards from the healthy data + parity.
        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(parallel_reader.readers[0].is_none());
        assert!(bufs[0].is_none());
        assert!(bufs[1].is_some());
        assert!(bufs[2].is_some());
        assert!(bufs[3].is_some());
        assert_eq!(DATA_SHARDS + 1, bufs.iter().filter(|buf| buf.is_some()).count());
    }

    /// A peer that sends part of a shard and then stops must not pin the stripe
    /// for the full read timeout. The other EC 2+2 shards already hold a
    /// decode-plus-verification quorum, so the lockstep hedge retires the
    /// stalled reader and the stripe completes.
    #[tokio::test]
    async fn test_lockstep_hedges_shard_that_stops_mid_read() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            Some(BitrotReader::new(
                TestShardReader::PartialThenPending {
                    data: vec![0xab],
                    emitted: false,
                },
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![3_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure,
            0,
            NUM_SHARDS * BLOCK_SIZE,
            None,
            vec![ShardReadCost::Unknown; 4],
            Duration::from_secs(60),
            true,
        );

        let (bufs, errs) = tokio::time::timeout(Duration::from_millis(500), parallel_reader.read())
            .await
            .expect("a shard that stops mid-read must be hedged instead of waiting out the 60s read timeout");

        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(parallel_reader.readers[0].is_none());
        assert!(bufs[0].is_none());
        assert_eq!(DATA_SHARDS + 1, bufs.iter().filter(|buf| buf.is_some()).count());
    }

    #[tokio::test(start_paused = true)]
    async fn lockstep_reopens_hedged_shard_after_later_peer_loss() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let data: Vec<u8> = (0..192).collect();
        let mut shard_bytes = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
        for block in data.chunks(BLOCK_SIZE) {
            for (bytes, encoded) in shard_bytes
                .iter_mut()
                .zip(erasure.encode_data(block).expect("encode test stripe"))
            {
                bytes.extend_from_slice(&encoded);
            }
        }
        let mut readers: Vec<_> = shard_bytes
            .iter()
            .map(|bytes| {
                Some(BitrotReader::new(
                    TestShardReader::Ready(Cursor::new(bytes.clone())),
                    SHARD_SIZE,
                    HashAlgorithm::None,
                    false,
                ))
            })
            .collect();
        readers[0] = Some(BitrotReader::new(TestShardReader::Parked, SHARD_SIZE, HashAlgorithm::None, false));
        let reopen_calls = Arc::new(AtomicUsize::new(0));
        let mut reopeners: Vec<Option<DeferredReaderReopener<TestShardReader>>> = vec![None; readers.len()];
        let reopened_bytes = shard_bytes[0].clone();
        let calls = Arc::clone(&reopen_calls);
        reopeners[0] = Some(Arc::new(move |stripe| {
            calls.fetch_add(1, Ordering::SeqCst);
            let remaining = reopened_bytes.get(stripe * SHARD_SIZE..)?.to_vec();
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(remaining)),
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            ))
        }));
        for slot in &mut reopeners[1..3] {
            *slot = Some(Arc::new(|_| panic!("a real peer read error must not be retried")));
        }
        let mut reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure.clone(),
            0,
            data.len(),
            None,
            vec![ShardReadCost::Unknown; 4],
            Duration::from_secs(60),
            true,
        )
        .with_deferred_parity_reopeners(reopeners);

        let (first, errors) = reader.read().await;
        assert_eq!(first.iter().flatten().count(), DATA_SHARDS + 1);
        assert!(matches!(&errors[0], Some(DiskError::Io(error)) if error.kind() == ErrorKind::TimedOut));
        assert_eq!(reopen_calls.load(Ordering::SeqCst), 0, "a healthy stripe must keep its latency hedge");
        for slot in &mut reader.readers[1..3] {
            *slot = Some(BitrotReader::new(
                TestShardReader::TerminalFileNotFound,
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            ));
        }

        for stripe in 1..3 {
            let (mut shards, _) = reader.read().await;
            assert_eq!(
                shards.iter().flatten().count(),
                DATA_SHARDS,
                "surviving physical shards must remain usable"
            );
            assert_eq!(
                shards[0].as_deref(),
                Some(&shard_bytes[0][stripe * SHARD_SIZE..(stripe + 1) * SHARD_SIZE])
            );
            erasure
                .decode_data_with_reconstruction_verification(&mut shards)
                .expect("recover the stripe after peer loss");
            let actual: Vec<u8> = shards[..DATA_SHARDS]
                .iter()
                .flatten()
                .flat_map(|shard| shard.iter().copied())
                .collect();
            assert_eq!(actual, data[stripe * BLOCK_SIZE..(stripe + 1) * BLOCK_SIZE]);
        }
        assert_eq!(
            reopen_calls.load(Ordering::SeqCst),
            1,
            "a reopened healthy reader must stay aligned across stripes"
        );
    }

    /// Demand-bound lockstep regression: a slow data shard must be hedged as
    /// soon as deferred parity can provide the decode-plus-verification quorum.
    /// Before this guard, the hedge timer only looked at already-completed
    /// readers, so a 2+2 stripe with one ready data shard waited out the full
    /// read timeout even though both parity readers were available to engage.
    #[tokio::test]
    async fn test_demand_bound_lockstep_hedges_to_deferred_parity_quorum() {
        with_decode_read_policy(DecodeReadPolicy::DemandBound, assert_deferred_parity_hedges_slow_data()).await;
    }

    /// The ordinary GET rollout gate must use the same bounded parity race as
    /// CopySource. Leaving it on the legacy lockstep loop deadlocks the hedge:
    /// that loop waits for a parity success before cancelling the slow data
    /// read, but does not admit deferred parity until after the data read ends.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_data_shards_only_gate_hedges_to_deferred_parity_quorum() {
        temp_env::async_with_vars(
            [(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, Some("true"))],
            assert_deferred_parity_hedges_slow_data(),
        )
        .await;
    }

    async fn assert_deferred_parity_hedges_slow_data() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let slow_until = TokioInstant::now() + Duration::from_secs(60);
        let readers = vec![
            Some(BitrotReader::new(
                TestShardReader::ReadyAt {
                    cursor: Cursor::new(vec![0_u8; SHARD_SIZE * NUM_SHARDS]),
                    ready_at: slow_until,
                    sleep: None,
                },
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![3_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure,
            0,
            NUM_SHARDS * BLOCK_SIZE,
            None,
            vec![ShardReadCost::Unknown; DATA_SHARDS + PARITY_SHARDS],
            Duration::from_secs(60),
            true,
        );
        let (bufs, errs) = tokio::time::timeout(Duration::from_secs(2), parallel_reader.read())
            .await
            .expect("deferred parity must cover a hedged data shard without waiting for read_timeout");

        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert_eq!(bufs.iter().filter(|buf| buf.is_some()).count(), DATA_SHARDS + 1);
        assert_eq!(parallel_reader.engaged.as_slice(), &[true, true, true, true]);
        assert_eq!(
            parallel_reader.readers.iter().map(Option::is_some).collect::<Vec<_>>(),
            vec![false, true, true, true]
        );
    }

    /// A fast data failure must admit deferred parity immediately.  There is
    /// intentionally no hedge timer when `read_timeout == 0`, so relying on
    /// the timer would drain the initial futures and return a false quorum
    /// before the healthy parity readers are ever opened.
    #[tokio::test]
    async fn test_demand_bound_admits_parity_after_fast_data_failure_without_timer() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            Some(BitrotReader::new(TestShardReader::TimedOut, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![3_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let (bufs, errs, engaged, readers_remaining) = with_decode_read_policy(DecodeReadPolicy::DemandBound, async {
            let mut parallel_reader = ParallelReader::new_with_metrics_path_read_timeout_and_reconstruction_verification(
                readers,
                erasure,
                0,
                NUM_SHARDS * BLOCK_SIZE,
                None,
                Duration::ZERO,
                true,
            );
            let (bufs, errs) = tokio::time::timeout(Duration::from_millis(500), parallel_reader.read())
                .await
                .expect("fast data failure must immediately race healthy parity without a hedge timer");
            (
                bufs,
                errs,
                parallel_reader.engaged.clone(),
                parallel_reader.readers.iter().map(Option::is_some).collect::<Vec<_>>(),
            )
        })
        .await;

        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert_eq!(bufs.iter().filter(|buf| buf.is_some()).count(), DATA_SHARDS + 1);
        assert_eq!(engaged.as_slice(), &[true, true, true, true]);
        assert_eq!(readers_remaining, vec![false, true, true, true]);
    }

    #[tokio::test]
    async fn test_demand_bound_canceled_hedge_preserves_deferred_parity_for_next_stripe() {
        with_decode_read_policy(
            DecodeReadPolicy::DemandBound,
            assert_canceled_hedge_preserves_deferred_parity_for_next_stripe(),
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_data_shards_only_gate_canceled_hedge_preserves_deferred_parity_for_next_stripe() {
        temp_env::async_with_vars(
            [(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, Some("true"))],
            assert_canceled_hedge_preserves_deferred_parity_for_next_stripe(),
        )
        .await;
    }

    async fn assert_canceled_hedge_preserves_deferred_parity_for_next_stripe() {
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let parity_calls = Arc::new(AtomicUsize::new(0));
        let mut reopeners: Vec<Option<DeferredReaderReopener<TestShardReader>>> = vec![None; DATA_SHARDS + PARITY_SHARDS];
        for (idx, slot) in reopeners.iter_mut().enumerate().skip(DATA_SHARDS).take(PARITY_SHARDS) {
            let parity_calls = Arc::clone(&parity_calls);
            *slot = Some(Arc::new(move |_stripe_index| {
                let call = parity_calls.fetch_add(1, Ordering::SeqCst);
                let reader = if call == 0 {
                    // One hedge succeeds before the slow data reader returns;
                    // it must still remain disposable rather than being
                    // promoted into the next stripe.
                    TestShardReader::Ready(Cursor::new(vec![idx as u8; SHARD_SIZE]))
                } else if call < PARITY_SHARDS {
                    TestShardReader::Parked
                } else {
                    TestShardReader::Ready(Cursor::new(vec![idx as u8; SHARD_SIZE * 2]))
                };
                Some(BitrotReader::new(reader, SHARD_SIZE, HashAlgorithm::None, false))
            }));
        }

        let slow_until = TokioInstant::now() + Duration::from_millis(150);
        let readers = vec![
            Some(BitrotReader::new(
                TestShardReader::ReadyAt {
                    cursor: Cursor::new(vec![0_u8; SHARD_SIZE * 4]),
                    ready_at: slow_until,
                    sleep: None,
                },
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * 4])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, hash_algo, false)),
        ];

        let (first_parity_reserved, second_result) = {
            let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
            let mut parallel_reader = ParallelReader::new_with_metrics_path_read_timeout_and_reconstruction_verification(
                readers,
                erasure,
                0,
                BLOCK_SIZE * 4,
                None,
                Duration::from_secs(1),
                true,
            )
            .with_deferred_parity_reopeners(reopeners);

            let (first_buffers, first_errors) = tokio::time::timeout(Duration::from_secs(1), parallel_reader.read())
                .await
                .expect("healthy data recovery must not wait for canceled parity hedges");
            assert_eq!(first_buffers.iter().filter(|buffer| buffer.is_some()).count(), DATA_SHARDS + 1);
            assert!(first_errors.iter().take(DATA_SHARDS).all(Option::is_none));
            assert_eq!(parity_calls.load(Ordering::SeqCst), PARITY_SHARDS);
            assert!(parallel_reader.readers[2].is_some());
            assert!(parallel_reader.readers[3].is_some());
            assert!(!parallel_reader.engaged[2]);
            assert!(!parallel_reader.engaged[3]);

            // A healthy following stripe must not inherit the one-stripe hedge
            // reader. If a successful temporary hedge were promoted, this
            // read would schedule parity again and violate demand-bound
            // read-ahead.
            let (healthy_buffers, healthy_errors) = tokio::time::timeout(Duration::from_secs(1), parallel_reader.read())
                .await
                .expect("a healthy following stripe must complete without parity fan-out");
            assert!(healthy_errors.iter().take(DATA_SHARDS).all(Option::is_none));
            assert_eq!(healthy_buffers.iter().filter(|buffer| buffer.is_some()).count(), DATA_SHARDS);
            assert_eq!(parity_calls.load(Ordering::SeqCst), PARITY_SHARDS);
            assert!(!parallel_reader.engaged[2]);
            assert!(!parallel_reader.engaged[3]);

            // A later stripe loses data shard 0. The deferred reserves must be
            // available again; the second pair of factory calls returns the
            // aligned parity bytes for this stripe.
            parallel_reader.readers[0] =
                Some(BitrotReader::new(TestShardReader::TimedOut, SHARD_SIZE, HashAlgorithm::None, false));
            let (second_buffers, second_errors) = tokio::time::timeout(Duration::from_secs(1), parallel_reader.read())
                .await
                .expect("the next degraded stripe must reuse the preserved parity reserve");
            assert!(matches!(&second_errors[0], Some(DiskError::Io(error)) if error.kind() == ErrorKind::TimedOut));
            assert_eq!(second_buffers.iter().filter(|buffer| buffer.is_some()).count(), DATA_SHARDS + 1);

            // Once the parity readers have been persistently engaged, another
            // degraded stripe reuses their aligned streams; no new factory
            // calls (and therefore no new remote opens) are permitted.
            let (third_buffers, third_errors) = tokio::time::timeout(Duration::from_secs(1), parallel_reader.read())
                .await
                .expect("persistent parity readers must cover a subsequent degraded stripe");
            assert!(third_errors[0].is_none(), "an already-retired data slot has no new read error");
            assert_eq!(third_buffers.iter().filter(|buffer| buffer.is_some()).count(), DATA_SHARDS + 1);
            assert_eq!(parity_calls.load(Ordering::SeqCst), PARITY_SHARDS * 2);
            (
                parallel_reader.readers[2].is_some() && parallel_reader.readers[3].is_some(),
                (third_buffers, third_errors),
            )
        };

        assert!(first_parity_reserved);
        assert_eq!(parity_calls.load(Ordering::SeqCst), PARITY_SHARDS * 2);
        // `second_result` carries the third (persistently degraded) stripe;
        // the data slot was already retired by the preceding stripe, so it
        // must not emit a fresh timeout or trigger another remote open.
        let (buffers, errors) = second_result;
        assert!(errors[0].is_none());
        assert_eq!(buffers.iter().filter(|buffer| buffer.is_some()).count(), DATA_SHARDS + 1);
    }

    /// A disposable parity hedge is advisory. Its terminal error must not be
    /// copied into the stripe error vector, because the emitter treats
    /// FileNotFound/FileCorrupt there as an object-level failure even after a
    /// healthy data reader has recovered and supplied a complete stripe.
    #[tokio::test]
    async fn test_demand_bound_disposable_parity_error_does_not_poison_recovered_stripe() {
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let parity_calls = Arc::new(AtomicUsize::new(0));
        let mut reopeners: Vec<Option<DeferredReaderReopener<TestShardReader>>> = vec![None; DATA_SHARDS + PARITY_SHARDS];
        for (idx, slot) in reopeners.iter_mut().enumerate().skip(DATA_SHARDS).take(PARITY_SHARDS) {
            let parity_calls = Arc::clone(&parity_calls);
            *slot = Some(Arc::new(move |_stripe_index| {
                let call = parity_calls.fetch_add(1, Ordering::SeqCst);
                let reader = if call == 0 {
                    TestShardReader::TerminalFileNotFound
                } else {
                    TestShardReader::Ready(Cursor::new(vec![idx as u8; SHARD_SIZE]))
                };
                Some(BitrotReader::new(reader, SHARD_SIZE, HashAlgorithm::None, false))
            }));
        }

        let slow_until = TokioInstant::now() + Duration::from_millis(150);
        let readers = vec![
            Some(BitrotReader::new(
                TestShardReader::ReadyAt {
                    cursor: Cursor::new(vec![0_u8; SHARD_SIZE]),
                    ready_at: slow_until,
                    sleep: None,
                },
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE])),
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, HashAlgorithm::None, false)),
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, HashAlgorithm::None, false)),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut output = Vec::new();
        let (written, error) = with_decode_read_policy(DecodeReadPolicy::DemandBound, async {
            erasure
                .decode_with_stripe_handles_and_reopeners(
                    &mut output,
                    readers,
                    0,
                    BLOCK_SIZE,
                    BLOCK_SIZE,
                    None,
                    Vec::new(),
                    reopeners,
                )
                .await
        })
        .await;

        assert_eq!(parity_calls.load(Ordering::SeqCst), PARITY_SHARDS);
        assert_eq!(written, BLOCK_SIZE);
        assert_eq!(output.len(), BLOCK_SIZE);
        assert!(error.is_none(), "a failed disposable hedge must not fail a recovered stripe: {error:?}");
    }

    /// Rollout guard for backlog#1308: when a data shard and the first parity
    /// hedge both fail, the gate-on path must not settle at decode quorum and
    /// emit an unverified body. The second parity can restore decode quorum but
    /// cannot provide the extra source required for reconstruction verification,
    /// so the stripe must fail before exposing bytes.
    #[tokio::test]
    #[serial_test::serial]
    async fn test_data_shards_only_gate_data_and_parity_failure_fails_before_output() {
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;

        temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, Some("true"))], async {
            let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
            let payload = (0..BLOCK_SIZE).map(|value| value as u8).collect::<Vec<_>>();
            let shards = erasure.encode_data(&payload).expect("test payload should encode");
            let shard_size = erasure.shard_size();

            let readers = vec![
                Some(BitrotReader::new(TestShardReader::TimedOut, shard_size, HashAlgorithm::None, false)),
                Some(BitrotReader::new(
                    TestShardReader::Ready(Cursor::new(shards[1].to_vec())),
                    shard_size,
                    HashAlgorithm::None,
                    false,
                )),
                Some(BitrotReader::new(
                    TestShardReader::TerminalFileNotFound,
                    shard_size,
                    HashAlgorithm::None,
                    false,
                )),
                Some(BitrotReader::new(
                    TestShardReader::Ready(Cursor::new(shards[3].to_vec())),
                    shard_size,
                    HashAlgorithm::None,
                    false,
                )),
            ];

            let mut output = Vec::new();
            let (written, error) = erasure.decode(&mut output, readers, 0, payload.len(), payload.len()).await;

            assert_eq!(written, 0, "an unverified stripe must not report body bytes");
            assert!(output.is_empty(), "an unverified stripe must not expose a clean short body");
            let error = error.expect("data plus parity loss must fail closed");
            assert_eq!(error.kind(), ErrorKind::InvalidData);
            assert!(error.to_string().contains("insufficient source shards"));
        })
        .await;
    }

    /// Lockstep verification-quorum regression (backlog#1156). When a data shard is
    /// missing, the hedge must settle only at `data_shards + 1` (decode quorum plus
    /// a reconstruction-verification source), never at exactly `data_shards` — that
    /// would silently skip reconstruction verification (erasure.rs verifies only
    /// when `available_shards > data_shards`) and could stream a corrupt
    /// reconstruction. Here `data1` and `parity2` are instant, `data0` is dead-slow,
    /// and the verification-source `parity3` returns *after* the hedge delay. The
    /// read must wait for `parity3` (reaching `data_shards + 1`) rather than settle
    /// at `data_shards` and abandon it.
    #[tokio::test]
    async fn test_lockstep_hedge_waits_for_verification_quorum() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        // parity3 resolves 200ms in — after the 100ms hedge, but well under the
        // 500ms test bound and the 60s read timeout.
        let parity3_ready_at = TokioInstant::now() + Duration::from_millis(200);
        let readers = vec![
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::ReadyAt {
                    cursor: Cursor::new(vec![3_u8; SHARD_SIZE * NUM_SHARDS]),
                    ready_at: parity3_ready_at,
                    sleep: None,
                },
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure,
            0,
            NUM_SHARDS * BLOCK_SIZE,
            None,
            vec![ShardReadCost::Unknown; 4],
            Duration::from_secs(60),
            true,
        );
        assert!(parallel_reader.verify_reconstruction, "test must exercise the lockstep read path");

        let (bufs, errs) = tokio::time::timeout(Duration::from_millis(500), parallel_reader.read())
            .await
            .expect("hedge must reach data_shards + 1, not stall to the 60s read timeout");

        // data0 stays missing/retired; the verification-source parity3 was NOT
        // abandoned at the hedge — the read waited for it to reach data_shards + 1.
        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(parallel_reader.readers[0].is_none());
        assert!(bufs[0].is_none());
        assert!(bufs[1].is_some());
        assert!(bufs[2].is_some());
        assert!(bufs[3].is_some(), "verification-source parity must be used, not settled away");
        assert!(parallel_reader.readers[3].is_some(), "verification-source parity must not be retired");
        assert_eq!(DATA_SHARDS + 1, bufs.iter().filter(|buf| buf.is_some()).count());
    }

    #[tokio::test]
    async fn test_parallel_reader_drains_completed_shards_after_quorum() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 3;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let ready_at = TokioInstant::now() + Duration::from_millis(250);
        let readers = (0..DATA_SHARDS + PARITY_SHARDS)
            .map(|index| {
                Some(BitrotReader::new(
                    TestShardReader::ReadyAt {
                        cursor: Cursor::new(vec![index as u8; SHARD_SIZE * NUM_SHARDS]),
                        ready_at,
                        sleep: None,
                    },
                    SHARD_SIZE,
                    HashAlgorithm::None,
                    false,
                ))
            })
            .collect();
        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader =
            ParallelReader::new_with_read_timeout(readers, erasure, 0, NUM_SHARDS * BLOCK_SIZE, Duration::from_secs(2));

        let (bufs, errs) = parallel_reader.read().await;

        assert!(errs.iter().all(Option::is_none));
        assert!(bufs.iter().filter(|buf| buf.is_some()).count() >= DATA_SHARDS);
    }

    #[tokio::test]
    async fn test_parallel_reader_retires_partially_read_shard_after_quorum() {
        const NUM_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 1;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            Some(BitrotReader::new(
                TestShardReader::PartialThenPending {
                    data: vec![9_u8; SHARD_SIZE / 2],
                    emitted: false,
                },
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo.clone(),
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![2_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader =
            ParallelReader::new_with_read_timeout(readers, erasure, 0, NUM_SHARDS * BLOCK_SIZE, Duration::from_secs(60));

        let (bufs, errs) = tokio::time::timeout(Duration::from_millis(500), parallel_reader.read())
            .await
            .expect("parallel reader should use parity without waiting for a partially read shard");

        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(parallel_reader.readers[0].is_none());
        assert!(bufs[0].is_none());
        assert!(bufs[1].is_some());
        assert!(bufs[2].is_some());
        assert_eq!(DATA_SHARDS, bufs.iter().filter(|buf| buf.is_some()).count());

        let (next_bufs, next_errs) = tokio::time::timeout(Duration::from_millis(500), parallel_reader.read())
            .await
            .expect("retired partially read shard should not block the next stripe");

        assert!(matches!(&next_errs[0], Some(DiskError::FileNotFound)));
        assert!(next_bufs[0].is_none());
        assert!(next_bufs[1].is_some());
        assert!(next_bufs[2].is_some());
        assert_eq!(DATA_SHARDS, next_bufs.iter().filter(|buf| buf.is_some()).count());
    }

    #[tokio::test]
    async fn test_parallel_reader_retires_pending_shard_when_quorum_needs_it() {
        const NUM_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 1;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;

        let hash_algo = HashAlgorithm::None;
        let readers = vec![
            Some(BitrotReader::new(TestShardReader::Pending, SHARD_SIZE, hash_algo.clone(), false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(vec![1_u8; SHARD_SIZE * NUM_SHARDS])),
                SHARD_SIZE,
                hash_algo,
                false,
            )),
            None,
        ];

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let mut parallel_reader =
            ParallelReader::new_with_read_timeout(readers, erasure, 0, NUM_SHARDS * BLOCK_SIZE, Duration::from_millis(20));

        let started = std::time::Instant::now();
        let (bufs, errs) = parallel_reader.read().await;

        assert!(started.elapsed() < Duration::from_secs(1));
        assert!(matches!(&errs[0], Some(DiskError::Io(err)) if err.kind() == ErrorKind::TimedOut));
        assert!(matches!(&errs[2], Some(DiskError::FileNotFound)));
        assert!(parallel_reader.readers[0].is_none());
        assert!(bufs[0].is_none());
        assert!(bufs[1].is_some());
        assert!(bufs[2].is_none());
        assert!(bufs.iter().filter(|buf| buf.is_some()).count() < DATA_SHARDS);
    }

    #[test]
    fn test_zero_read_timeout_disables_scheduled_hedging() {
        assert_eq!(shard_read_hedge_delay(Duration::ZERO), None);
        assert_eq!(shard_read_hedge_delay(Duration::from_millis(50)), Some(Duration::from_millis(50)));
        assert_eq!(shard_read_hedge_delay(Duration::from_secs(60)), Some(Duration::from_millis(100)));
        assert_eq!(verification_quorum_straggler_grace(Duration::ZERO), None);
        assert_eq!(
            verification_quorum_straggler_grace(Duration::from_secs(1)),
            Some(Duration::from_millis(200))
        );
        assert_eq!(
            verification_quorum_straggler_grace(Duration::from_secs(10)),
            Some(Duration::from_millis(350))
        );
        assert_eq!(
            verification_quorum_straggler_grace(Duration::from_secs(60)),
            Some(Duration::from_millis(350))
        );

        temp_env::with_var(ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, None::<&str>, || {
            assert_eq!(get_decode_stripe_prefetch_count(), DEFAULT_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT);
        });
        temp_env::with_var(ENV_RUSTFS_GET_DECODE_STRIPE_PREFETCH_COUNT, Some("3"), || {
            assert_eq!(get_decode_stripe_prefetch_count(), 3);
        });
        temp_env::with_var(ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, None::<&str>, || {
            assert_eq!(is_bitrot_decode_overlap_enabled(), DEFAULT_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE);
        });
        temp_env::with_var(ENV_RUSTFS_GET_BITROT_DECODE_OVERLAP_ENABLE, Some("true"), || {
            assert!(is_bitrot_decode_overlap_enabled());
        });
    }

    #[tokio::test(start_paused = true)]
    async fn test_lockstep_verification_quorum_straggler_grace_settles_at_decode_quorum_and_skips_reopen() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;
        const NUM_STRIPES: usize = 3;

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let data: Vec<u8> = (0..(BLOCK_SIZE * NUM_STRIPES) as u8).collect();
        let mut shard_bytes = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
        for block in data.chunks(BLOCK_SIZE) {
            for (bytes, encoded) in shard_bytes
                .iter_mut()
                .zip(erasure.encode_data(block).expect("encode test stripe"))
            {
                bytes.extend_from_slice(&encoded);
            }
        }

        // Simulate 1 full slow node holding both a data shard (slot 0) and a
        // parity shard (slot 3); the other 2 shards (slots 1 and 2) are healthy.
        let readers = vec![
            Some(BitrotReader::new(TestShardReader::Parked, SHARD_SIZE, HashAlgorithm::None, false)),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(shard_bytes[1].clone())),
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(shard_bytes[2].clone())),
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(TestShardReader::Parked, SHARD_SIZE, HashAlgorithm::None, false)),
        ];
        let reopen_calls = Arc::new(AtomicUsize::new(0));
        let mut reopeners: Vec<Option<DeferredReaderReopener<TestShardReader>>> = vec![None; readers.len()];
        for slow_idx in [0usize, 3usize] {
            let reopened_bytes = shard_bytes[slow_idx].clone();
            let calls = Arc::clone(&reopen_calls);
            reopeners[slow_idx] = Some(Arc::new(move |stripe| {
                calls.fetch_add(1, Ordering::SeqCst);
                let remaining = reopened_bytes.get(stripe * SHARD_SIZE..)?.to_vec();
                Some(BitrotReader::new(
                    TestShardReader::Ready(Cursor::new(remaining)),
                    SHARD_SIZE,
                    HashAlgorithm::None,
                    false,
                ))
            }));
        }

        let mut reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure.clone(),
            0,
            data.len(),
            None,
            vec![ShardReadCost::Unknown; 4],
            Duration::from_secs(10),
            true,
        )
        .with_deferred_parity_reopeners(reopeners);

        // Stripe 0: settles at decode quorum after hedge + straggler grace
        // (100ms + 350ms = 450ms, well below the 3333ms body-stall cutoff).
        let started = TokioInstant::now();
        let (mut first, errs) = reader.read().await;
        let elapsed = started.elapsed();
        assert!(
            elapsed < Duration::from_millis(800),
            "straggler grace should settle below body stall, got {elapsed:?}"
        );
        assert_eq!(first.iter().flatten().count(), DATA_SHARDS);
        assert!(matches!(&errs[0], Some(DiskError::Io(e)) if e.kind() == ErrorKind::TimedOut));
        assert!(matches!(&errs[3], Some(DiskError::Io(e)) if e.kind() == ErrorKind::TimedOut));
        assert!(reader.readers[0].is_none() && reader.readers[3].is_none());
        assert_eq!(reopen_calls.load(Ordering::SeqCst), 0);
        erasure
            .decode_data_with_reconstruction_verification(&mut first)
            .expect("stripe 0 decode at decode quorum");

        // Stripe 1: surviving fast shards complete immediately with zero reopen calls.
        let (mut second, _) = reader.read().await;
        assert_eq!(second.iter().flatten().count(), DATA_SHARDS);
        assert_eq!(
            reopen_calls.load(Ordering::SeqCst),
            0,
            "subsequent healthy stripes must not reopen hedged slow peers while decode quorum holds"
        );
        erasure
            .decode_data_with_reconstruction_verification(&mut second)
            .expect("stripe 1 decode at decode quorum");

        // Stripe 2: losing one healthy shard drops below decode quorum, so the
        // hedged peer reopener rescues the stripe.
        reader.readers[1] = Some(BitrotReader::new(
            TestShardReader::TerminalFileNotFound,
            SHARD_SIZE,
            HashAlgorithm::None,
            false,
        ));
        let (mut third, _) = reader.read().await;
        assert_eq!(third.iter().flatten().count(), DATA_SHARDS);
        assert_eq!(reopen_calls.load(Ordering::SeqCst), 1);
        erasure
            .decode_data_with_reconstruction_verification(&mut third)
            .expect("stripe 2 decode via reopened hedged peer");
    }

    #[tokio::test(start_paused = true)]
    async fn test_lockstep_reopens_setup_skipped_shard_only_when_quorum_drops_below_data_shards() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;
        const NUM_STRIPES: usize = 2;

        let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
        let data: Vec<u8> = (0..(BLOCK_SIZE * NUM_STRIPES) as u8).collect();
        let mut shard_bytes = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
        for block in data.chunks(BLOCK_SIZE) {
            for (bytes, encoded) in shard_bytes
                .iter_mut()
                .zip(erasure.encode_data(block).expect("encode test stripe"))
            {
                bytes.extend_from_slice(&encoded);
            }
        }

        // Slots 0 and 3 were skipped during reader setup (None reader + Some reopener).
        let readers = vec![
            None,
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(shard_bytes[1].clone())),
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            )),
            Some(BitrotReader::new(
                TestShardReader::Ready(Cursor::new(shard_bytes[2].clone())),
                SHARD_SIZE,
                HashAlgorithm::None,
                false,
            )),
            None,
        ];
        let reopen_calls = Arc::new(AtomicUsize::new(0));
        let mut reopeners: Vec<Option<DeferredReaderReopener<TestShardReader>>> = vec![None; readers.len()];
        for skipped_idx in [0usize, 3usize] {
            let reopened_bytes = shard_bytes[skipped_idx].clone();
            let calls = Arc::clone(&reopen_calls);
            reopeners[skipped_idx] = Some(Arc::new(move |stripe| {
                calls.fetch_add(1, Ordering::SeqCst);
                let remaining = reopened_bytes.get(stripe * SHARD_SIZE..)?.to_vec();
                Some(BitrotReader::new(
                    TestShardReader::Ready(Cursor::new(remaining)),
                    SHARD_SIZE,
                    HashAlgorithm::None,
                    false,
                ))
            }));
        }

        let mut reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
            readers,
            erasure.clone(),
            0,
            data.len(),
            None,
            vec![ShardReadCost::Unknown; 4],
            Duration::from_secs(10),
            true,
        )
        .with_deferred_parity_reopeners(reopeners);

        let (mut first, _) = reader.read().await;
        assert_eq!(first.iter().flatten().count(), DATA_SHARDS);
        assert_eq!(reopen_calls.load(Ordering::SeqCst), 0);
        erasure
            .decode_data_with_reconstruction_verification(&mut first)
            .expect("stripe 0 should decode from fast healthy shards");

        reader.readers[1] = Some(BitrotReader::new(
            TestShardReader::TerminalFileNotFound,
            SHARD_SIZE,
            HashAlgorithm::None,
            false,
        ));
        let (mut second, _) = reader.read().await;
        assert_eq!(second.iter().flatten().count(), DATA_SHARDS);
        assert_eq!(reopen_calls.load(Ordering::SeqCst), 1);
        erasure
            .decode_data_with_reconstruction_verification(&mut second)
            .expect("stripe 1 should decode after reopening setup-skipped shard");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_lockstep_deferred_parity_engages_substitute_when_preferred_parity_fails_and_stays_engaged() {
        use crate::io_support::bitrot::create_deferred_bitrot_reader_with_stripe_handle;

        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 3;
        const BLOCK_SIZE: usize = 64;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;
        const NUM_STRIPES: usize = 3;

        temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, None::<&str>)], async {
            let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
            let data: Vec<u8> = (0..(BLOCK_SIZE * NUM_STRIPES) as u8).collect();
            let mut shard_bytes = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
            for block in data.chunks(BLOCK_SIZE) {
                for (bytes, encoded) in shard_bytes
                    .iter_mut()
                    .zip(erasure.encode_data(block).expect("encode test stripe"))
                {
                    bytes.extend_from_slice(&encoded);
                }
            }

            let mut readers: Vec<Option<BitrotReader<BoxedShardReader>>> = Vec::with_capacity(DATA_SHARDS + PARITY_SHARDS);
            let mut handles: Vec<Option<DeferredReaderStripeHandle>> = vec![None; DATA_SHARDS + PARITY_SHARDS];
            for (i, buf) in shard_bytes.iter().enumerate() {
                if i < DATA_SHARDS {
                    readers.push(Some(BitrotReader::new(
                        crate::io_support::bitrot::ShardReader::Stream(Box::new(Cursor::new(buf.clone()))),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                    )));
                } else if i == DATA_SHARDS {
                    // Preferred local parity slot fails immediately on stripe 0 while all data shards succeed.
                    let (_placeholder, handle) = create_deferred_bitrot_reader_with_stripe_handle(
                        Some(bytes::Bytes::from(buf.clone())),
                        None,
                        "test-bucket",
                        "test-object",
                        0,
                        buf.len(),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                        false,
                    );
                    readers.push(Some(BitrotReader::new(
                        crate::io_support::bitrot::ShardReader::Stream(Box::new(TestShardReader::TerminalFileNotFound)),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                    )));
                    handles[i] = Some(handle);
                } else {
                    let (reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
                        Some(bytes::Bytes::from(buf.clone())),
                        None,
                        "test-bucket",
                        "test-object",
                        0,
                        buf.len(),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                        false,
                    );
                    readers.push(Some(reader));
                    handles[i] = Some(handle);
                }
            }

            let read_costs = vec![
                ShardReadCost::Local,
                ShardReadCost::Remote,
                ShardReadCost::Local,
                ShardReadCost::Remote,
                ShardReadCost::Remote,
            ];
            let mut reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
                readers,
                erasure.clone(),
                0,
                data.len(),
                None,
                read_costs,
                Duration::from_secs(10),
                true,
            )
            .with_deferred_parity_handles(handles);

            assert!(reader.engaged[2], "preferred local parity must start engaged");
            assert!(!reader.engaged[3], "extra parity slot 3 must start deferred");
            assert!(!reader.engaged[4], "extra parity slot 4 must start deferred");

            // Stripe 0: preferred parity fails, all data shards succeed -> must engage deferred parity 3 for RS verification.
            let (mut first, errs0) = reader.read().await;
            assert!(errs0[2].is_some(), "preferred parity error should be recorded");
            assert!(reader.readers[2].is_none(), "failed preferred parity must be retired");
            assert!(reader.engaged[3], "deferred parity 3 must be engaged on stripe 0");
            assert!(!reader.engaged[4], "deferred parity 4 should remain deferred until needed");
            assert_eq!(first.iter().flatten().count(), DATA_SHARDS + 1);
            assert!(first[3].is_some());
            let bad0 = erasure
                .verify_and_localize_corrupt_shard_buffers_with_budget(&mut first, SHARD_SIZE, 8)
                .expect("stripe 0 RS verification must pass with deferred parity 3");
            assert!(bad0.is_empty());

            // Stripe 1: retire engaged parity 3 while all data shards remain live (`missing_data_readers == 0`) ->
            // up-front engagement must engage deferred parity 4 aligned to stripe 1 in parallel with data shards.
            reader.readers[3] = None;
            let (mut second, _) = reader.read().await;
            assert!(reader.engaged[4], "deferred parity 4 must be engaged up front on stripe 1");
            assert_eq!(second.iter().flatten().count(), DATA_SHARDS + 1);
            assert!(second[4].is_some());
            let bad1 = erasure
                .verify_and_localize_corrupt_shard_buffers_with_budget(&mut second, SHARD_SIZE, 8)
                .expect("stripe 1 RS verification must pass with deferred parity 4");
            assert!(bad1.is_empty());

            // Stripe 2: parity 4 stays engaged and aligned for the remainder of the object.
            let (mut third, _) = reader.read().await;
            assert_eq!(third.iter().flatten().count(), DATA_SHARDS + 1);
            assert!(third[4].is_some());
            let bad2 = erasure
                .verify_and_localize_corrupt_shard_buffers_with_budget(&mut third, SHARD_SIZE, 8)
                .expect("stripe 2 RS verification must pass with deferred parity 4");
            assert!(bad2.is_empty());
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn test_lockstep_deferred_parity_engages_substitute_when_preferred_parity_hits_hedge() {
        use crate::io_support::bitrot::create_deferred_bitrot_reader_with_stripe_handle;

        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 2;
        const BLOCK_SIZE: usize = 64;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;
        const NUM_STRIPES: usize = 2;

        temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, None::<&str>)], async {
            let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
            let data: Vec<u8> = (0..(BLOCK_SIZE * NUM_STRIPES) as u8).collect();
            let mut shard_bytes = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
            for block in data.chunks(BLOCK_SIZE) {
                for (bytes, encoded) in shard_bytes
                    .iter_mut()
                    .zip(erasure.encode_data(block).expect("encode test stripe"))
                {
                    bytes.extend_from_slice(&encoded);
                }
            }

            let mut readers: Vec<Option<BitrotReader<BoxedShardReader>>> = Vec::with_capacity(DATA_SHARDS + PARITY_SHARDS);
            let mut handles: Vec<Option<DeferredReaderStripeHandle>> = vec![None; DATA_SHARDS + PARITY_SHARDS];
            for (i, buf) in shard_bytes.iter().enumerate() {
                if i < DATA_SHARDS {
                    readers.push(Some(BitrotReader::new(
                        crate::io_support::bitrot::ShardReader::Stream(Box::new(Cursor::new(buf.clone()))),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                    )));
                } else if i == DATA_SHARDS {
                    let (_placeholder, handle) = create_deferred_bitrot_reader_with_stripe_handle(
                        Some(bytes::Bytes::from(buf.clone())),
                        None,
                        "test-bucket",
                        "test-object",
                        0,
                        buf.len(),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                        false,
                    );
                    readers.push(Some(BitrotReader::new(
                        crate::io_support::bitrot::ShardReader::Stream(Box::new(TestShardReader::Parked)),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                    )));
                    handles[i] = Some(handle);
                } else {
                    let (reader, handle) = create_deferred_bitrot_reader_with_stripe_handle(
                        Some(bytes::Bytes::from(buf.clone())),
                        None,
                        "test-bucket",
                        "test-object",
                        0,
                        buf.len(),
                        SHARD_SIZE,
                        HashAlgorithm::None,
                        false,
                        false,
                    );
                    readers.push(Some(reader));
                    handles[i] = Some(handle);
                }
            }

            let read_costs = vec![
                ShardReadCost::Local,
                ShardReadCost::Remote,
                ShardReadCost::Local,
                ShardReadCost::Remote,
            ];
            let mut reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
                readers,
                erasure.clone(),
                0,
                data.len(),
                None,
                read_costs,
                Duration::from_secs(10),
                true,
            )
            .with_deferred_parity_handles(handles);

            assert!(reader.engaged[2] && !reader.engaged[3]);

            // Stripe 0: parked preferred parity hits the 100ms hedge while data shards finish immediately.
            // Lockstep hedges slot 2 and substitutes deferred parity slot 3 so RS verification stays active.
            let started = TokioInstant::now();
            let (mut first, errs0) = reader.read().await;
            let elapsed = started.elapsed();
            assert!(
                elapsed < Duration::from_millis(250),
                "hedging slow preferred parity with deferred substitute should finish near 100ms, got {elapsed:?}"
            );
            assert!(matches!(&errs0[2], Some(DiskError::Io(e)) if e.kind() == ErrorKind::TimedOut));
            assert!(reader.readers[2].is_none());
            assert!(reader.engaged[3]);
            assert_eq!(first.iter().flatten().count(), DATA_SHARDS + 1);
            assert!(first[3].is_some());
            let bad0 = erasure
                .verify_and_localize_corrupt_shard_buffers_with_budget(&mut first, SHARD_SIZE, 8)
                .expect("stripe 0 RS verification must pass via substituted deferred parity");
            assert!(bad0.is_empty());

            // Stripe 1: substituted parity 3 stays engaged and completes immediately without another hedge.
            let started1 = TokioInstant::now();
            let (mut second, _) = reader.read().await;
            assert!(started1.elapsed() < Duration::from_millis(50));
            assert_eq!(second.iter().flatten().count(), DATA_SHARDS + 1);
            assert!(second[3].is_some());
            let bad1 = erasure
                .verify_and_localize_corrupt_shard_buffers_with_budget(&mut second, SHARD_SIZE, 8)
                .expect("stripe 1 RS verification must pass via retained parity 3");
            assert!(bad1.is_empty());
        })
        .await;
    }

    #[tokio::test(start_paused = true)]
    #[serial_test::serial]
    async fn test_lockstep_sole_verification_parity_waits_straggler_grace_at_hedge() {
        const DATA_SHARDS: usize = 2;
        const PARITY_SHARDS: usize = 1;
        const BLOCK_SIZE: usize = 64;
        const SHARD_SIZE: usize = BLOCK_SIZE / DATA_SHARDS;
        const NUM_STRIPES: usize = 2;

        temp_env::async_with_vars([(ENV_RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE, None::<&str>)], async {
            let erasure = Erasure::new(DATA_SHARDS, PARITY_SHARDS, BLOCK_SIZE);
            let data: Vec<u8> = (0..(BLOCK_SIZE * NUM_STRIPES) as u8).collect();
            let mut shard_bytes = vec![Vec::new(); DATA_SHARDS + PARITY_SHARDS];
            for block in data.chunks(BLOCK_SIZE) {
                for (bytes, encoded) in shard_bytes
                    .iter_mut()
                    .zip(erasure.encode_data(block).expect("encode test stripe"))
                {
                    bytes.extend_from_slice(&encoded);
                }
            }

            // Sole verification parity resolves at 200ms (past the 100ms hedge, inside the 350ms straggler grace).
            let parity_ready_at = TokioInstant::now() + Duration::from_millis(200);
            let readers = vec![
                Some(BitrotReader::new(
                    TestShardReader::Ready(Cursor::new(shard_bytes[0].clone())),
                    SHARD_SIZE,
                    HashAlgorithm::None,
                    false,
                )),
                Some(BitrotReader::new(
                    TestShardReader::Ready(Cursor::new(shard_bytes[1].clone())),
                    SHARD_SIZE,
                    HashAlgorithm::None,
                    false,
                )),
                Some(BitrotReader::new(
                    TestShardReader::ReadyAt {
                        cursor: Cursor::new(shard_bytes[2].clone()),
                        ready_at: parity_ready_at,
                        sleep: None,
                    },
                    SHARD_SIZE,
                    HashAlgorithm::None,
                    false,
                )),
            ];

            let mut reader = ParallelReader::new_with_metrics_path_read_costs_timeout_and_reconstruction_verification(
                readers,
                erasure.clone(),
                0,
                data.len(),
                None,
                vec![ShardReadCost::Unknown; DATA_SHARDS + PARITY_SHARDS],
                Duration::from_secs(10),
                true,
            );

            let (mut first, errs0) = reader.read().await;
            assert!(errs0.iter().all(Option::is_none));
            assert_eq!(first.iter().flatten().count(), DATA_SHARDS + 1);
            assert!(first[2].is_some(), "sole verification parity must not be dropped at 100ms hedge");
            assert!(reader.readers[2].is_some(), "sole verification parity must stay alive for later stripes");
            let bad0 = erasure
                .verify_and_localize_corrupt_shard_buffers_with_budget(&mut first, SHARD_SIZE, 8)
                .expect("stripe 0 RS verification must pass");
            assert!(bad0.is_empty());

            let (mut second, errs1) = reader.read().await;
            assert!(errs1.iter().all(Option::is_none));
            assert_eq!(second.iter().flatten().count(), DATA_SHARDS + 1);
            assert!(second[2].is_some());
            let bad1 = erasure
                .verify_and_localize_corrupt_shard_buffers_with_budget(&mut second, SHARD_SIZE, 8)
                .expect("stripe 1 RS verification must pass");
            assert!(bad1.is_empty());
        })
        .await;
    }

    async fn create_reader(
        shard_size: usize,
        num_shards: usize,
        value: u8,
        hash_algo: &HashAlgorithm,
        bitrot: bool,
    ) -> BitrotReader<Cursor<Vec<u8>>> {
        let len = (hash_algo.size() + shard_size) * num_shards;
        let buf = Cursor::new(vec![0u8; len]);

        let mut writer = BitrotWriter::new(buf, shard_size, hash_algo.clone());
        for _ in 0..num_shards {
            writer.write(vec![value; shard_size].as_slice()).await.unwrap();
        }

        let mut buf = writer.into_inner().into_inner();

        if bitrot {
            for i in 0..num_shards {
                // Rot one bit for each shard
                buf[i * (hash_algo.size() + shard_size)] ^= 1;
            }
        }

        let reader_cursor = Cursor::new(buf);
        BitrotReader::new(reader_cursor, shard_size, hash_algo.clone(), false)
    }

    async fn make_test_readers(
        total_shards: usize,
        shard_size: usize,
        num_shards: usize,
        hash_algo: &HashAlgorithm,
        missing: &[usize],
        corrupt: &[usize],
    ) -> Vec<Option<BitrotReader<Cursor<Vec<u8>>>>> {
        let mut readers = Vec::with_capacity(total_shards);
        for index in 0..total_shards {
            if missing.contains(&index) {
                readers.push(None);
            } else {
                readers.push(Some(
                    create_reader(shard_size, num_shards, (index % 256) as u8, hash_algo, corrupt.contains(&index)).await,
                ));
            }
        }
        readers
    }

    async fn encode_test_object(erasure: &Erasure, data: &[u8], shard_size: usize, hash_algo: &HashAlgorithm) -> Vec<Vec<u8>> {
        let total_shards = erasure.data_shards + erasure.parity_shards;
        let mut shard_writers: Vec<BitrotWriter<Cursor<Vec<u8>>>> = (0..total_shards)
            .map(|_| BitrotWriter::new(Cursor::new(Vec::new()), shard_size, hash_algo.clone()))
            .collect();

        let shards = erasure.encode_data(data).unwrap();
        for (index, shard) in shards.iter().enumerate() {
            shard_writers[index].write(shard).await.unwrap();
        }

        shard_writers
            .into_iter()
            .map(|writer| writer.into_inner().into_inner())
            .collect()
    }

    #[tokio::test]
    async fn write_data_blocks_observed_notifies_only_when_heap_emitter_accepts() {
        use crate::erasure::codec::shard_emit::ShardEmitter;
        use std::task::{Context, Poll};

        struct DecliningHeapEmitter;
        impl ShardEmitter for DecliningHeapEmitter {
            fn accepts_heap_shards(&self) -> bool {
                true
            }
            fn poll_emit_shard(
                &mut self,
                _cx: &mut Context<'_>,
                _shard: &mut Option<ShardBuf>,
                _range: std::ops::Range<usize>,
            ) -> Poll<std::io::Result<bool>> {
                Poll::Ready(Ok(false))
            }
        }

        #[derive(Default)]
        struct RecordingWriter {
            stream_bytes: Vec<u8>,
            zero_copy_bytes: Vec<u8>,
        }
        impl tokio::io::AsyncWrite for RecordingWriter {
            fn poll_write(mut self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
                self.stream_bytes.extend_from_slice(buf);
                Poll::Ready(Ok(buf.len()))
            }
            fn poll_flush(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
            fn poll_shutdown(self: std::pin::Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        // 1. Declining emitter must NOT fire `on_zero_copy_emit`; bytes fall back to `AsyncWrite` once.
        let mut declining_blocks = vec![Some(ShardBuf::from(b"abcd".to_vec())), Some(ShardBuf::from(b"efgh".to_vec()))];
        let mut writer = RecordingWriter::default();
        let written = with_shard_emitter(
            Box::new(DecliningHeapEmitter),
            write_data_blocks_observed(
                &mut writer,
                &mut declining_blocks,
                2,
                1,
                6,
                Some(|w, slice| w.zero_copy_bytes.extend_from_slice(slice)),
            ),
        )
        .await
        .expect("declining emitter should fall back to writer");
        assert_eq!(written, 6);
        assert!(writer.zero_copy_bytes.is_empty(), "declined shards must not trigger zero-copy observer");
        assert_eq!(writer.stream_bytes, b"bcdefg");

        // 2. Accepting chunk-pipe emitter fires `on_zero_copy_emit` once per accepted slice and skips `AsyncWrite`.
        let (sink, rx) = new_get_object_chunk_sink(64 * 1024);
        let (_, emitter) = sink.take().expect("sink writer").into_parts();
        let emitter = emitter.expect("chunk pipe must attach a shard emitter");
        let mut accepting_blocks = vec![Some(ShardBuf::from(b"abcd".to_vec())), Some(ShardBuf::from(b"efgh".to_vec()))];
        let mut writer = RecordingWriter::default();
        let written = with_shard_emitter(
            emitter,
            write_data_blocks_observed(
                &mut writer,
                &mut accepting_blocks,
                2,
                1,
                6,
                Some(|w, slice| w.zero_copy_bytes.extend_from_slice(slice)),
            ),
        )
        .await
        .expect("accepting emitter should take heap shards");
        assert_eq!(written, 6);
        assert_eq!(writer.zero_copy_bytes, b"bcdefg");
        assert!(writer.stream_bytes.is_empty(), "accepted shards must bypass AsyncWrite copy");

        assert_eq!(collect_chunk_sink(rx).await, b"bcdefg");
    }
}
