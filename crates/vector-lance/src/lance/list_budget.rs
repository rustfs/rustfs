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

/// Default node-wide concurrent `ListVectors` memory budget (`256 MiB`).
///
/// Allows up to four concurrent full `60 MiB` (`maxResults = 1000, returnMetadata = true`)
/// scans or hundreds of concurrent key-only / small-page scans while bounding peak RSS.
pub const LIST_VECTORS_DEFAULT_MEMORY_BUDGET_BYTES: usize = 256 * 1024 * 1024;

/// Default maximum wait time when the concurrent `ListVectors` memory pool is saturated.
pub const LIST_VECTORS_DEFAULT_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(30);

const PERMIT_QUANTUM_BYTES: usize = 1024;
const MAX_PROTOCOL_KEY_UTF8_BYTES: usize = 4 * 1024;
const METADATA_SCAN_BASE_OVERHEAD_BYTES: usize = 4 * 1024 * 1024;
const DATA_SCAN_BASE_OVERHEAD_BYTES: usize = 2 * 1024 * 1024;
const KEY_SCAN_BASE_OVERHEAD_BYTES: usize = 512 * 1024;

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
    let page_payload_bytes = max_results.saturating_mul(per_row_max).min(LIST_VECTORS_MAX_PROCESSED_BYTES);
    base_overhead.saturating_add(page_payload_bytes)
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
            #[cfg(any(test, feature = "test-support"))]
            batch_hook: std::sync::Mutex::new(None),
        }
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
        self.acquire_bytes(estimated).await
    }

    /// Acquires an RAII reservation for `requested_bytes` (clamped to `[1 KiB, limit_bytes]`).
    pub async fn acquire_bytes(
        self: &Arc<Self>,
        requested_bytes: usize,
    ) -> Result<ListVectorsPagePermit, ListVectorsBudgetError> {
        let effective_bytes = requested_bytes.clamp(PERMIT_QUANTUM_BYTES, self.limit_bytes.get());
        let raw_permits = effective_bytes.div_ceil(PERMIT_QUANTUM_BYTES).max(1);
        let permits = u32::try_from(raw_permits)
            .unwrap_or(self.total_permits)
            .clamp(1, self.total_permits);
        let granted_bytes = usize::try_from(permits)
            .unwrap_or(1)
            .saturating_mul(PERMIT_QUANTUM_BYTES)
            .min(self.limit_bytes.get());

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
            granted_bytes,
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
pub struct ListVectorsPagePermit {
    _permit: OwnedSemaphorePermit,
    budget: Arc<ListVectorsMemoryBudget>,
    granted_bytes: usize,
}

impl ListVectorsPagePermit {
    pub fn granted_bytes(&self) -> usize {
        self.granted_bytes
    }
}

impl Drop for ListVectorsPagePermit {
    fn drop(&mut self) {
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
