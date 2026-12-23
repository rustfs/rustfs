// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Bounded concurrency and memory accounting for `ListVectors` page scans.

use std::{
    num::{NonZeroU32, NonZeroUsize},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

#[cfg(any(test, feature = "test-support"))]
use futures::future::BoxFuture;
use futures::stream::{BoxStream, Stream, StreamExt};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::model::MAX_TOTAL_METADATA_BYTES;

use super::VectorProjection;

/// AWS S3 Vectors `ListVectors` per-page processed dataset ceiling (`60 MiB` = `62,914,560` B).
///
/// S3 Vectors sizes payload limits in binary powers of `1024` (`2 KiB` filterable strings,
/// `40 KiB` filterable metadata, `100 KiB` total metadata, `20 MiB` request bodies).
/// Metering counts the raw projected column bytes processed for each returned record
/// (`key` UTF-8 bytes + projected `float32` vector bytes + projected raw metadata JSON bytes)
/// without per-row JSON re-serialization or unprojected column reads.
pub const LIST_VECTORS_MAX_PROCESSED_BYTES: usize = 60 * 1024 * 1024;

/// Maximum retained decoded in-memory payload per `ListVectors` page (`62 MiB` = `65,011,712` B).
///
/// Bounded separately from [`LIST_VECTORS_MAX_PROCESSED_BYTES`] (`60 MiB` raw projected dataset
/// metering) so pathological dense JSON structures (for example `40,000`-element primitive arrays
/// expanding ~16x into 32-byte `serde_json::Value` slots) paginate cleanly within the page's
/// memory reservation instead of exceeding the node budget, while normal `60 MiB` string/vector
/// pages fit in a single page without premature splitting.
pub const LIST_VECTORS_MAX_DECODED_BYTES: usize = 62 * 1024 * 1024;

/// Default node-wide concurrent `ListVectors` memory budget (`256 MiB`).
///
/// Allows up to four concurrent full `60 MiB` (`maxResults = 1000, returnMetadata = true`)
/// scans or hundreds of concurrent key-only / small-page scans while bounding peak RSS.
pub const LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// Default maximum wait time when the concurrent `ListVectors` memory pool is saturated.
pub const LIST_VECTORS_DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);

const PERMIT_QUANTUM_BYTES: usize = 1024;
const MAX_PROTOCOL_VECTOR_DIMENSION: NonZeroU32 = NonZeroU32::new(4096).expect("4096 is non-zero");
const MAX_PROTOCOL_KEY_UTF8_BYTES: usize = 4 * 1024;
const METADATA_SCAN_BASE_OVERHEAD_BYTES: usize = 4 * 1024 * 1024;
const DATA_SCAN_BASE_OVERHEAD_BYTES: usize = 2 * 1024 * 1024;
const KEY_SCAN_BASE_OVERHEAD_BYTES: usize = 512 * 1024;
const METADATA_LIVE_BATCH_RESERVE_BYTES: usize = 2 * 1024 * 1024;
const DATA_LIVE_BATCH_RESERVE_BYTES: usize = 1024 * 1024;
const KEY_LIVE_BATCH_RESERVE_BYTES: usize = 256 * 1024;
/// Worst-case decoded heap footprint of a single valid metadata-bearing vector record.
///
/// S3 Vectors caps total serialized metadata per record at `100 KiB` (`102,400` B); packed
/// 1-key JSON objects (`{"a":0}`) can expand up to `~10.6 MiB` of `BTreeMap` leaves and
/// `serde_json::Value` slots, plus up to `4 KiB` key and `16 KiB` `4096`-D `float32` data.
/// Flooring metadata-enabled page reservations at `12 MiB` payload (`4 MiB` scan overhead +
/// `12 MiB` = `16 MiB` upfront, admitting at most `16` concurrent one-row metadata scans on
/// the `256 MiB` default node budget) ensures valid first rows fit within their upfront FIFO
/// reservation without multi-step semaphore waits.
const FIRST_METADATA_ROW_DECODED_FLOOR_BYTES: usize = 12 * 1024 * 1024;
const JSON_MAP_BUCKET_ESTIMATE_BYTES: usize = 72;

#[cfg(any(test, feature = "test-support"))]
type BatchHook = Arc<dyn Fn(usize) -> BoxFuture<'static, ()> + Send + Sync>;

/// Error returned when a `ListVectors` request cannot reserve execution memory within deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum ListVectorsBudgetError {
    #[error("ListVectors memory budget is closed")]
    Closed,
    #[error("timed out waiting for {requested_bytes} bytes from {limit_bytes}-byte ListVectors memory budget")]
    AcquireTimeout { requested_bytes: usize, limit_bytes: usize },
}

fn live_batch_reserve_bytes(projection: VectorProjection) -> usize {
    if projection.metadata {
        METADATA_LIVE_BATCH_RESERVE_BYTES
    } else if projection.data {
        DATA_LIVE_BATCH_RESERVE_BYTES
    } else {
        KEY_LIVE_BATCH_RESERVE_BYTES
    }
}

/// Estimates the upper-bound working memory (scan buffers + page payload) for one `ListVectors` page.
///
/// Every `ListVectors` request acquires its full page reservation in a single upfront FIFO
/// semaphore operation while holding zero permits, guaranteeing deadlock freedom.
pub fn estimate_list_page_memory_bytes(max_results: usize, dimension: NonZeroU32, projection: VectorProjection) -> usize {
    let base_overhead = if projection.metadata {
        METADATA_SCAN_BASE_OVERHEAD_BYTES
    } else if projection.data {
        DATA_SCAN_BASE_OVERHEAD_BYTES
    } else {
        KEY_SCAN_BASE_OVERHEAD_BYTES
    };
    let vector_bytes = if projection.data {
        usize::try_from(dimension.get())
            .unwrap_or(4096)
            .saturating_mul(std::mem::size_of::<f32>())
    } else {
        0
    };
    let metadata_bytes = if projection.metadata { MAX_TOTAL_METADATA_BYTES } else { 0 };
    let per_row_max = MAX_PROTOCOL_KEY_UTF8_BYTES
        .saturating_add(vector_bytes)
        .saturating_add(metadata_bytes);
    let raw_payload_bytes = max_results.saturating_mul(per_row_max);
    let floored_payload_bytes = if projection.metadata && max_results > 0 {
        raw_payload_bytes.max(FIRST_METADATA_ROW_DECODED_FLOOR_BYTES)
    } else {
        raw_payload_bytes
    };
    let page_payload_bytes = floored_payload_bytes.min(LIST_VECTORS_MAX_PROCESSED_BYTES);
    base_overhead.saturating_add(page_payload_bytes)
}

const JSON_MAP_LEAF_MIN_BYTES: usize = 632;

fn map_container_heap_bytes(len: usize) -> usize {
    if len == 0 {
        0
    } else {
        len.next_power_of_two()
            .max(4)
            .saturating_mul(JSON_MAP_BUCKET_ESTIMATE_BYTES)
            .max(JSON_MAP_LEAF_MIN_BYTES)
    }
}

/// Estimates the actual heap memory retained by one decoded output vector record
/// (`slot_bytes` in the output `Vec` + `key` UTF-8 capacity + `float32` vector buffer +
/// recursive `serde_json::Map` / `serde_json::Value` allocations).
pub fn estimate_decoded_vector_bytes(
    slot_bytes: usize,
    key: &str,
    data: Option<&[f32]>,
    metadata: Option<&serde_json::Map<String, serde_json::Value>>,
) -> usize {
    use serde_json::Value;

    let mut total = slot_bytes.saturating_add(key.len());
    if let Some(floats) = data {
        total = total.saturating_add(floats.len().saturating_mul(std::mem::size_of::<f32>()));
    }
    let Some(map) = metadata else {
        return total;
    };
    total = total.saturating_add(map_container_heap_bytes(map.len()));

    let mut stack: Vec<&Value> = Vec::new();
    for (k, v) in map {
        total = total.saturating_add(k.capacity());
        match v {
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
            Value::String(s) => {
                total = total.saturating_add(s.capacity());
            }
            Value::Array(_) | Value::Object(_) => stack.push(v),
        }
    }

    while let Some(node) = stack.pop() {
        match node {
            Value::Null | Value::Bool(_) | Value::Number(_) => {}
            Value::String(s) => {
                total = total.saturating_add(s.capacity());
            }
            Value::Array(items) => {
                total = total.saturating_add(items.capacity().saturating_mul(std::mem::size_of::<Value>()));
                for item in items {
                    match item {
                        Value::Null | Value::Bool(_) | Value::Number(_) => {}
                        Value::String(s) => {
                            total = total.saturating_add(s.capacity());
                        }
                        Value::Array(_) | Value::Object(_) => stack.push(item),
                    }
                }
            }
            Value::Object(sub) => {
                total = total.saturating_add(map_container_heap_bytes(sub.len()));
                for (k, v) in sub {
                    total = total.saturating_add(k.capacity());
                    match v {
                        Value::Null | Value::Bool(_) | Value::Number(_) => {}
                        Value::String(s) => {
                            total = total.saturating_add(s.capacity());
                        }
                        Value::Array(_) | Value::Object(_) => stack.push(v),
                    }
                }
            }
        }
    }
    total
}

/// Shared semaphore-backed memory and stream budget for concurrent `ListVectors` requests.
pub struct ListVectorsMemoryBudget {
    limit_bytes: NonZeroUsize,
    total_permits: u32,
    semaphore: Arc<Semaphore>,
    acquire_timeout: Duration,
    active_requests: AtomicUsize,
    peak_active_requests: AtomicUsize,
    reserved_bytes: AtomicUsize,
    peak_reserved_bytes: AtomicUsize,
    active_streams: AtomicUsize,
    peak_active_streams: AtomicUsize,
    live_arrow_batch_bytes: AtomicUsize,
    peak_arrow_batch_bytes: AtomicUsize,
    live_decoded_bytes: AtomicUsize,
    peak_decoded_bytes: AtomicUsize,
    #[cfg(any(test, feature = "test-support"))]
    batch_hook: std::sync::Mutex<Option<BatchHook>>,
}

impl std::fmt::Debug for ListVectorsMemoryBudget {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ListVectorsMemoryBudget")
            .field("limit_bytes", &self.limit_bytes.get())
            .field("active_requests", &self.active_requests())
            .field("reserved_bytes", &self.reserved_bytes())
            .field("active_streams", &self.active_streams())
            .field("live_arrow_batch_bytes", &self.live_arrow_batch_bytes())
            .field("live_decoded_bytes", &self.live_decoded_bytes())
            .finish()
    }
}

impl Default for ListVectorsMemoryBudget {
    fn default() -> Self {
        // Constant 256 MiB is strictly non-zero.
        let limit = NonZeroUsize::new(LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES).unwrap_or(NonZeroUsize::MIN);
        Self::new(limit)
    }
}

impl ListVectorsMemoryBudget {
    /// Creates a `ListVectors` memory budget capped at `limit_bytes`.
    pub fn new(limit_bytes: NonZeroUsize) -> Self {
        let raw_permits = limit_bytes.get().div_ceil(PERMIT_QUANTUM_BYTES).max(1);
        let total_permits = u32::try_from(raw_permits).unwrap_or(u32::MAX).max(1);
        Self {
            limit_bytes,
            total_permits,
            semaphore: Arc::new(Semaphore::new(usize::try_from(total_permits).unwrap_or(usize::MAX))),
            acquire_timeout: LIST_VECTORS_DEFAULT_ACQUIRE_TIMEOUT,
            active_requests: AtomicUsize::new(0),
            peak_active_requests: AtomicUsize::new(0),
            reserved_bytes: AtomicUsize::new(0),
            peak_reserved_bytes: AtomicUsize::new(0),
            active_streams: AtomicUsize::new(0),
            peak_active_streams: AtomicUsize::new(0),
            live_arrow_batch_bytes: AtomicUsize::new(0),
            peak_arrow_batch_bytes: AtomicUsize::new(0),
            live_decoded_bytes: AtomicUsize::new(0),
            peak_decoded_bytes: AtomicUsize::new(0),
            #[cfg(any(test, feature = "test-support"))]
            batch_hook: std::sync::Mutex::new(None),
        }
    }

    fn quantize_request(&self, requested_bytes: usize) -> (usize, u32, usize) {
        let limit = self.limit_bytes.get();
        let min_bytes = PERMIT_QUANTUM_BYTES.min(limit);
        let effective_bytes = requested_bytes.clamp(min_bytes, limit);
        let raw_permits = effective_bytes.div_ceil(PERMIT_QUANTUM_BYTES).max(1);
        let permits = u32::try_from(raw_permits)
            .unwrap_or(self.total_permits)
            .clamp(1, self.total_permits);
        let granted_bytes = usize::try_from(permits)
            .unwrap_or(1)
            .saturating_mul(PERMIT_QUANTUM_BYTES)
            .min(limit);
        (effective_bytes, permits, granted_bytes)
    }

    /// Configures the maximum wait duration for acquiring a page reservation under contention.
    pub fn with_acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    pub fn limit_bytes(&self) -> usize {
        self.limit_bytes.get()
    }

    pub fn active_requests(&self) -> usize {
        self.active_requests.load(Ordering::Acquire)
    }

    pub fn peak_active_requests(&self) -> usize {
        self.peak_active_requests.load(Ordering::Acquire)
    }

    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes.load(Ordering::Acquire)
    }

    pub fn peak_reserved_bytes(&self) -> usize {
        self.peak_reserved_bytes.load(Ordering::Acquire)
    }

    pub fn active_streams(&self) -> usize {
        self.active_streams.load(Ordering::Acquire)
    }

    pub fn peak_active_streams(&self) -> usize {
        self.peak_active_streams.load(Ordering::Acquire)
    }

    pub fn live_arrow_batch_bytes(&self) -> usize {
        self.live_arrow_batch_bytes.load(Ordering::Acquire)
    }

    pub fn peak_arrow_batch_bytes(&self) -> usize {
        self.peak_arrow_batch_bytes.load(Ordering::Acquire)
    }

    pub fn live_decoded_bytes(&self) -> usize {
        self.live_decoded_bytes.load(Ordering::Acquire)
    }

    pub fn peak_decoded_bytes(&self) -> usize {
        self.peak_decoded_bytes.load(Ordering::Acquire)
    }

    /// Acquires an upfront RAII memory reservation before opening index or bucket locks,
    /// assuming the protocol's maximum vector dimension (`4096`) when `projection.data` is set.
    ///
    /// Once the index catalog entry is bound, callers may invoke
    /// [`ListVectorsPagePermit::shrink_to_dimension`] to immediately return excess permits.
    pub async fn acquire_page_upfront(
        self: &Arc<Self>,
        max_results: usize,
        projection: VectorProjection,
    ) -> Result<ListVectorsPagePermit, ListVectorsBudgetError> {
        self.acquire_page(max_results, MAX_PROTOCOL_VECTOR_DIMENSION, projection)
            .await
    }

    /// Acquires an RAII memory reservation for one `ListVectors` page execution.
    ///
    /// Dropping the returned permit—or cancelling the future while waiting or scanning—
    /// immediately returns all reserved capacity to the pool.
    pub async fn acquire_page(
        self: &Arc<Self>,
        max_results: usize,
        dimension: NonZeroU32,
        projection: VectorProjection,
    ) -> Result<ListVectorsPagePermit, ListVectorsBudgetError> {
        let estimated = estimate_list_page_memory_bytes(max_results, dimension, projection);
        let mut permit = self.acquire_bytes(estimated).await?;
        permit.batch_reserve_bytes = live_batch_reserve_bytes(projection);
        Ok(permit)
    }

    /// Acquires an RAII reservation for `requested_bytes` (clamped to `[min(1 KiB, limit_bytes), limit_bytes]`).
    pub async fn acquire_bytes(
        self: &Arc<Self>,
        requested_bytes: usize,
    ) -> Result<ListVectorsPagePermit, ListVectorsBudgetError> {
        let (effective_bytes, permits, granted_bytes) = self.quantize_request(requested_bytes);

        let permit = tokio::time::timeout(self.acquire_timeout, Arc::clone(&self.semaphore).acquire_many_owned(permits))
            .await
            .map_err(|_| ListVectorsBudgetError::AcquireTimeout {
                requested_bytes: effective_bytes,
                limit_bytes: self.limit_bytes.get(),
            })?
            .map_err(|_| ListVectorsBudgetError::Closed)?;

        let active = self.active_requests.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        record_peak(&self.peak_active_requests, active);
        let reserved = self
            .reserved_bytes
            .fetch_add(granted_bytes, Ordering::AcqRel)
            .saturating_add(granted_bytes);
        record_peak(&self.peak_reserved_bytes, reserved);

        Ok(ListVectorsPagePermit {
            _permit: permit,
            budget: Arc::clone(self),
            permits_held: permits,
            granted_bytes,
            batch_reserve_bytes: 0,
            decoded_bytes: 0,
        })
    }

    pub(super) fn track_arrow_batch(self: &Arc<Self>, bytes: usize) -> ArrowBatchAllocationGuard {
        let live = self
            .live_arrow_batch_bytes
            .fetch_add(bytes, Ordering::AcqRel)
            .saturating_add(bytes);
        record_peak(&self.peak_arrow_batch_bytes, live);
        ArrowBatchAllocationGuard {
            budget: Arc::clone(self),
            bytes,
        }
    }

    pub(super) fn track_stream(self: &Arc<Self>) -> ListStreamLifecycleGuard {
        let active = self.active_streams.fetch_add(1, Ordering::AcqRel).saturating_add(1);
        record_peak(&self.peak_active_streams, active);
        ListStreamLifecycleGuard {
            budget: Arc::clone(self),
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn set_batch_hook<F>(&self, hook: F)
    where
        F: Fn(usize) -> BoxFuture<'static, ()> + Send + Sync + 'static,
    {
        if let Ok(mut slot) = self.batch_hook.lock() {
            *slot = Some(Arc::new(hook));
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn clear_batch_hook(&self) {
        if let Ok(mut slot) = self.batch_hook.lock() {
            *slot = None;
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn run_batch_hook(&self, batch_ordinal: usize) {
        let hook = self.batch_hook.lock().ok().and_then(|slot| slot.clone());
        if let Some(hook) = hook {
            hook(batch_ordinal).await;
        }
    }
}

fn record_peak(peak: &AtomicUsize, candidate: usize) {
    let mut current = peak.load(Ordering::Relaxed);
    while candidate > current {
        match peak.compare_exchange_weak(current, candidate, Ordering::AcqRel, Ordering::Relaxed) {
            Ok(_) => break,
            Err(observed) => current = observed,
        }
    }
}

/// RAII page memory reservation held across a `ListVectors` scan and output assembly.
#[derive(Debug)]
pub struct ListVectorsPagePermit {
    _permit: OwnedSemaphorePermit,
    budget: Arc<ListVectorsMemoryBudget>,
    permits_held: u32,
    granted_bytes: usize,
    batch_reserve_bytes: usize,
    decoded_bytes: usize,
}

impl ListVectorsPagePermit {
    pub fn granted_bytes(&self) -> usize {
        self.granted_bytes
    }

    /// Maximum decoded in-memory output payload bytes allowed on this page, bounded both by
    /// [`LIST_VECTORS_MAX_DECODED_BYTES`] and by this permit's granted reservation from the pool
    /// (preserving live Arrow batch headroom whenever `granted_bytes > batch_reserve_bytes`).
    pub fn max_decoded_bytes(&self) -> usize {
        let available = if self.granted_bytes > self.batch_reserve_bytes {
            self.granted_bytes - self.batch_reserve_bytes
        } else {
            self.granted_bytes
        };
        available.min(LIST_VECTORS_MAX_DECODED_BYTES)
    }

    /// Attempts to non-blockingly expand this reservation to cover `required_decoded_bytes`
    /// without waiting on the semaphore (preventing hold-and-wait deadlocks).
    pub fn try_grow_to_decoded(&mut self, required_decoded_bytes: usize) -> bool {
        if required_decoded_bytes <= self.max_decoded_bytes() {
            return true;
        }
        if required_decoded_bytes > LIST_VECTORS_MAX_DECODED_BYTES {
            return false;
        }
        let limit = self.budget.limit_bytes();
        if required_decoded_bytes > limit {
            return false;
        }
        let target_total = if limit > self.batch_reserve_bytes {
            let with_batch = required_decoded_bytes.saturating_add(self.batch_reserve_bytes);
            if with_batch > limit {
                return false;
            }
            with_batch
        } else {
            required_decoded_bytes
        };
        let (_, target_permits, target_granted_bytes) = self.budget.quantize_request(target_total);
        if target_permits > self.permits_held {
            let extra_permits = target_permits - self.permits_held;
            let Ok(extra) = Arc::clone(&self.budget.semaphore).try_acquire_many_owned(extra_permits) else {
                return false;
            };
            self._permit.merge(extra);
            let added_bytes = target_granted_bytes.saturating_sub(self.granted_bytes);
            self.permits_held = target_permits;
            self.granted_bytes = target_granted_bytes;
            let reserved = self
                .budget
                .reserved_bytes
                .fetch_add(added_bytes, Ordering::AcqRel)
                .saturating_add(added_bytes);
            record_peak(&self.budget.peak_reserved_bytes, reserved);
        }
        required_decoded_bytes <= self.max_decoded_bytes()
    }

    /// Releases excess semaphore permits immediately once the index's actual `dimension` is known,
    /// without re-acquiring or awaiting.
    pub fn shrink_to_dimension(&mut self, max_results: usize, dimension: NonZeroU32, projection: VectorProjection) {
        self.batch_reserve_bytes = live_batch_reserve_bytes(projection);
        let target_estimated = estimate_list_page_memory_bytes(max_results, dimension, projection);
        let (_, target_permits, target_granted_bytes) = self.budget.quantize_request(target_estimated);
        if target_permits < self.permits_held {
            let excess_permits = usize::try_from(self.permits_held - target_permits).unwrap_or(0);
            if excess_permits > 0
                && let Some(released) = self._permit.split(excess_permits)
            {
                drop(released);
                let excess_bytes = self.granted_bytes.saturating_sub(target_granted_bytes);
                self.permits_held = target_permits;
                self.granted_bytes = target_granted_bytes;
                self.budget.reserved_bytes.fetch_sub(excess_bytes, Ordering::AcqRel);
            }
        }
    }

    /// Updates the live decoded output memory attributed to this page permit.
    pub fn record_decoded_bytes(&mut self, total_decoded_bytes: usize) {
        if total_decoded_bytes >= self.decoded_bytes {
            let delta = total_decoded_bytes - self.decoded_bytes;
            if delta > 0 {
                let live = self
                    .budget
                    .live_decoded_bytes
                    .fetch_add(delta, Ordering::AcqRel)
                    .saturating_add(delta);
                record_peak(&self.budget.peak_decoded_bytes, live);
            }
        } else {
            let delta = self.decoded_bytes - total_decoded_bytes;
            self.budget.live_decoded_bytes.fetch_sub(delta, Ordering::AcqRel);
        }
        self.decoded_bytes = total_decoded_bytes;
    }
}

impl Drop for ListVectorsPagePermit {
    fn drop(&mut self) {
        if self.decoded_bytes > 0 {
            self.budget.live_decoded_bytes.fetch_sub(self.decoded_bytes, Ordering::AcqRel);
        }
        self.budget.reserved_bytes.fetch_sub(self.granted_bytes, Ordering::AcqRel);
        self.budget.active_requests.fetch_sub(1, Ordering::AcqRel);
    }
}

pub(super) struct ArrowBatchAllocationGuard {
    budget: Arc<ListVectorsMemoryBudget>,
    bytes: usize,
}

impl Drop for ArrowBatchAllocationGuard {
    fn drop(&mut self) {
        self.budget.live_arrow_batch_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

pub(super) struct ListStreamLifecycleGuard {
    budget: Arc<ListVectorsMemoryBudget>,
}

impl Drop for ListStreamLifecycleGuard {
    fn drop(&mut self) {
        self.budget.active_streams.fetch_sub(1, Ordering::AcqRel);
    }
}

struct GuardedListStream<T> {
    inner: BoxStream<'static, T>,
    guard: Option<ListStreamLifecycleGuard>,
}

impl<T> Stream for GuardedListStream<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let polled = self.inner.as_mut().poll_next(cx);
        if matches!(polled, Poll::Ready(None)) {
            self.guard.take();
        }
        polled
    }
}

pub(super) fn guard_list_stream<T: Send + 'static>(
    inner: BoxStream<'static, T>,
    guard: Option<ListStreamLifecycleGuard>,
) -> BoxStream<'static, T> {
    GuardedListStream { inner, guard }.boxed()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Map, Value, json};

    #[tokio::test]
    async fn sub_quantum_512_byte_budget_never_panics_and_enforces_single_permit_limit() {
        for raw_limit in [1_usize, 512, 1023, 1024] {
            let budget = Arc::new(
                ListVectorsMemoryBudget::new(NonZeroUsize::new(raw_limit).expect("nonzero"))
                    .with_acquire_timeout(Duration::from_millis(25)),
            );
            assert_eq!(budget.limit_bytes(), raw_limit);

            for req in [0_usize, 1, 256, 512, 1024, 64 * 1024 * 1024] {
                let permit = budget.acquire_bytes(req).await.expect("sub-quantum acquire must succeed");
                assert_eq!(permit.granted_bytes(), raw_limit);
                assert_eq!(budget.active_requests(), 1);
                assert_eq!(budget.reserved_bytes(), raw_limit);

                // Contending request must time out cleanly rather than panic or exceed limit_bytes.
                let err = budget
                    .acquire_bytes(128)
                    .await
                    .expect_err("saturated sub-quantum pool must time out");
                assert_eq!(
                    err,
                    ListVectorsBudgetError::AcquireTimeout {
                        requested_bytes: raw_limit,
                        limit_bytes: raw_limit,
                    }
                );
                drop(permit);
                assert_eq!(budget.active_requests(), 0);
                assert_eq!(budget.reserved_bytes(), 0);
            }

            let page_permit = budget
                .acquire_page_upfront(
                    500,
                    VectorProjection {
                        data: true,
                        metadata: true,
                    },
                )
                .await
                .expect("sub-quantum acquire_page_upfront");
            assert_eq!(page_permit.granted_bytes(), raw_limit);
            drop(page_permit);
            assert_eq!(budget.reserved_bytes(), 0);
        }
    }

    #[tokio::test]
    async fn upfront_permit_shrink_to_dimension_releases_excess_capacity_and_tracks_decoded_bytes() {
        let budget = Arc::new(ListVectorsMemoryBudget::new(NonZeroUsize::new(64 * 1024 * 1024).expect("nonzero")));
        let projection = VectorProjection {
            data: true,
            metadata: false,
        };
        let mut permit = budget
            .acquire_page_upfront(1000, projection)
            .await
            .expect("upfront 4096-D permit");
        let upfront = permit.granted_bytes();
        assert!(upfront > 20 * 1024 * 1024, "4096-D upfront reservation {upfront} B");
        assert_eq!(budget.reserved_bytes(), upfront);

        permit.shrink_to_dimension(1000, NonZeroU32::new(8).expect("nonzero"), projection);
        let shrunk = permit.granted_bytes();
        assert!(shrunk < 7 * 1024 * 1024, "8-D shrunk reservation {shrunk} B");
        assert_eq!(budget.reserved_bytes(), shrunk);

        permit.record_decoded_bytes(1_500_000);
        assert_eq!(budget.live_decoded_bytes(), 1_500_000);
        assert_eq!(budget.peak_decoded_bytes(), 1_500_000);
        drop(permit);
        assert_eq!(budget.live_decoded_bytes(), 0);
        assert_eq!(budget.reserved_bytes(), 0);
    }

    #[test]
    fn estimate_decoded_vector_bytes_captures_dense_json_value_array_amplification() {
        let mut meta = Map::new();
        meta.insert("zeros".to_owned(), Value::Array(vec![json!(0); 40_000]));
        let raw_json_bytes = serde_json::to_vec(&meta).expect("serialize").len();
        assert!(raw_json_bytes < 90_000, "raw JSON is ~80 KB ({raw_json_bytes} B)");

        let decoded_bytes = estimate_decoded_vector_bytes(88, "vec-0000", Some(&[1.0_f32; 4]), Some(&meta));
        let min_value_slots = 40_000 * std::mem::size_of::<Value>();
        assert!(
            decoded_bytes >= min_value_slots,
            "decoded estimate {decoded_bytes} B must cover at least {min_value_slots} B of Value slots"
        );
    }

    #[tokio::test]
    async fn single_row_metadata_reservation_covers_ten_thousand_single_key_maps_and_try_grow_is_nonblocking() {
        let mut meta = Map::new();
        meta.insert("m".to_owned(), Value::Array(vec![json!({"a": 0}); 10_000]));
        let raw_json = serde_json::to_vec(&meta).expect("serialize 10,000 maps");
        assert_eq!(raw_json.len(), 80_007, "exact 80,007 JSON bytes for 10,000 single-key maps");

        let decoded_row_bytes = estimate_decoded_vector_bytes(88, "map-0000", None, Some(&meta));
        assert!(
            decoded_row_bytes >= 6_320_000,
            "10,000 single-key maps must estimate >= 6.32 MB ({decoded_row_bytes} B)"
        );

        let projection = VectorProjection {
            data: false,
            metadata: true,
        };
        let default_budget = Arc::new(ListVectorsMemoryBudget::default());
        let permit = default_budget
            .acquire_page_upfront(1, projection)
            .await
            .expect("acquire 1-row metadata permit");
        assert_eq!(permit.granted_bytes(), 16 * 1024 * 1024);
        assert!(
            permit.max_decoded_bytes() >= decoded_row_bytes,
            "1-row metadata permit max_decoded_bytes {} must cover 10,000-map row ({decoded_row_bytes} B)",
            permit.max_decoded_bytes()
        );
        drop(permit);

        // Non-blocking try_grow_to_decoded succeeds when spare capacity exists and refuses cleanly when saturated.
        let small_pool = Arc::new(ListVectorsMemoryBudget::new(NonZeroUsize::new(16 * 1024 * 1024).expect("16 MiB")));
        let mut growable = small_pool.acquire_bytes(4 * 1024 * 1024).await.expect("4 MiB initial");
        assert!(growable.try_grow_to_decoded(decoded_row_bytes));
        assert!(growable.max_decoded_bytes() >= decoded_row_bytes);
        assert!(!growable.try_grow_to_decoded(20 * 1024 * 1024));
        drop(growable);
        assert_eq!(small_pool.reserved_bytes(), 0);
    }
}
