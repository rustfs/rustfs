// Copyright 2026 RustFS Team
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

//! Process-wide RAII byte budget for buffered local shard reads.
//!
//! Local batch positioned reads (`batch_shard_pread`) and mmap-copy shard reads
//! materialize full shard ranges in memory before returning a `ShardReader`.
//! Without a process-wide ceiling, concurrent unread or slow-consumed
//! `GetObject` responses can pin unbounded heap memory across requests.
//!
//! Callers reserve bytes *before* allocating shard buffers and bind the
//! resulting [`ReadMemoryPermit`] to the returned [`Bytes`] via
//! [`Bytes::from_owner`]. Dropping or cancelling the reader (and its last slice)
//! drops the backing payload first — freeing unpooled allocations immediately or
//! parking bounded slabs in `EC_VEC_POOL` — and then returns the reserved bytes
//! to the in-flight budget. When the budget cannot admit a request, callers fall
//! back to the streaming reader path.

use bytes::Bytes;
use rustfs_config::{DEFAULT_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES, ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};

/// Process-wide in-flight byte budget shared by buffered local shard reads.
static GLOBAL_IN_FLIGHT_READ_BUDGET: OnceLock<Arc<InFlightReadBudget>> = OnceLock::new();

const IN_FLIGHT_READ_BUDGET_EXHAUSTED_MSG: &str = "in-flight read memory budget exhausted";

/// Sentinel error returned by `LocalDisk::read_file_mmap_copy_with_metrics`
/// when the process-wide in-flight read memory budget cannot admit a read.
pub(crate) fn in_flight_read_budget_exhausted_error() -> crate::disk::error::DiskError {
    crate::disk::error::DiskError::Io(std::io::Error::new(std::io::ErrorKind::WouldBlock, IN_FLIGHT_READ_BUDGET_EXHAUSTED_MSG))
}

/// Returns `true` when `err` is the in-flight read memory budget exhaustion
/// sentinel produced by [`in_flight_read_budget_exhausted_error`].
pub(crate) fn is_in_flight_read_budget_exhausted(err: &crate::disk::error::DiskError) -> bool {
    matches!(
        err,
        crate::disk::error::DiskError::Io(io_err)
            if io_err.kind() == std::io::ErrorKind::WouldBlock
                && io_err.to_string() == IN_FLIGHT_READ_BUDGET_EXHAUSTED_MSG
    )
}

/// Configured process-wide in-flight read byte limit.
///
/// Cached via `OnceLock` in non-test builds to keep the hot read path free of
/// process-global environment locks; read directly in test builds so `temp_env`
/// overrides take effect immediately.
pub(crate) fn object_mmap_read_max_inflight_bytes() -> usize {
    #[cfg(test)]
    {
        rustfs_utils::get_env_usize(ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES, DEFAULT_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES)
    }
    #[cfg(not(test))]
    {
        static CACHED: OnceLock<usize> = OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_usize(ENV_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES, DEFAULT_OBJECT_MMAP_READ_MAX_INFLIGHT_BYTES)
        })
    }
}

/// Returns the process-wide in-flight read memory budget.
pub(crate) fn global_in_flight_read_budget() -> &'static Arc<InFlightReadBudget> {
    GLOBAL_IN_FLIGHT_READ_BUDGET.get_or_init(|| Arc::new(InFlightReadBudget::new_global()))
}

/// Maximum single internode HTTP `read_file_stream` request eligible for the
/// buffered `read_file_mmap_copy` fast path (`1 MiB`).
pub const INTERNODE_MMAP_READ_MAX_BYTES: usize = 1024 * 1024;

/// Atomically reserve `length` bytes from the internode 50% share of the
/// process-wide in-flight read budget when `RUSTFS_OBJECT_MMAP_READ_*` allows it.
///
/// Multi-megabyte budgets cap concurrent internode fast-path usage at `limit / 2`
/// so at least half of the process-wide budget remains available for local
/// `GetObject` reads even under concurrent peer requests.
pub fn try_reserve_internode_mmap_read_headroom(length: usize) -> Option<InternodeReadHeadroomPermit> {
    global_in_flight_read_budget().try_reserve_internode_headroom_with_controls(
        length,
        crate::io_support::bitrot::object_mmap_read_enabled(),
        crate::io_support::bitrot::object_mmap_read_max_length(),
    )
}

/// Returns currently reserved internode headroom bytes in the process-wide read budget.
pub fn global_internode_in_flight_read_budget_used_bytes() -> usize {
    global_in_flight_read_budget().internode_in_flight_bytes()
}

/// Lock-free byte budget tracking in-flight buffered shard allocations.
#[derive(Debug)]
pub(crate) struct InFlightReadBudget {
    in_flight_bytes: AtomicUsize,
    internode_in_flight_bytes: AtomicUsize,
    limit_override: Option<usize>,
}

impl InFlightReadBudget {
    fn new_global() -> Self {
        Self {
            in_flight_bytes: AtomicUsize::new(0),
            internode_in_flight_bytes: AtomicUsize::new(0),
            limit_override: None,
        }
    }

    /// Create an isolated budget with an explicit fixed limit (used by unit tests).
    #[cfg(test)]
    pub(crate) fn with_limit(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            in_flight_bytes: AtomicUsize::new(0),
            internode_in_flight_bytes: AtomicUsize::new(0),
            limit_override: Some(limit),
        })
    }

    /// Current configured byte ceiling.
    pub(crate) fn limit(&self) -> usize {
        self.limit_override.unwrap_or_else(object_mmap_read_max_inflight_bytes)
    }

    /// Currently reserved in-flight bytes.
    #[cfg(test)]
    pub(crate) fn in_flight_bytes(&self) -> usize {
        self.in_flight_bytes.load(Ordering::Acquire)
    }

    /// Currently reserved internode headroom bytes.
    pub(crate) fn internode_in_flight_bytes(&self) -> usize {
        self.internode_in_flight_bytes.load(Ordering::Acquire)
    }

    /// Atomically reserve `length` bytes against the internode headroom ceiling.
    pub(crate) fn try_reserve_internode_headroom_with_controls(
        self: &Arc<Self>,
        length: usize,
        enabled: bool,
        max_length: usize,
    ) -> Option<InternodeReadHeadroomPermit> {
        if length == 0 || length > INTERNODE_MMAP_READ_MAX_BYTES || !enabled || length > max_length {
            return None;
        }
        let limit = self.limit();
        if limit == 0 || length > limit {
            return None;
        }
        let internode_cap = if limit >= 2 * INTERNODE_MMAP_READ_MAX_BYTES {
            limit / 2
        } else {
            limit
        };
        if self.in_flight_bytes.load(Ordering::Acquire).checked_add(length)? > limit {
            return None;
        }
        let mut current = self.internode_in_flight_bytes.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(length)?;
            if next > internode_cap {
                return None;
            }
            match self
                .internode_in_flight_bytes
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    return Some(InternodeReadHeadroomPermit {
                        budget: Arc::clone(self),
                        bytes: length,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Attempt to reserve `bytes` from this budget without blocking.
    ///
    /// Returns `None` when the configured limit is `0` (buffered reads disabled)
    /// or when admitting `bytes` would overflow or exceed the current limit.
    pub(crate) fn try_reserve(self: &Arc<Self>, bytes: usize) -> Option<ReadMemoryPermit> {
        let limit = self.limit();
        if limit == 0 || bytes > limit {
            return None;
        }
        if bytes == 0 {
            return Some(ReadMemoryPermit {
                budget: Arc::clone(self),
                bytes: 0,
            });
        }

        let mut current = self.in_flight_bytes.load(Ordering::Acquire);
        loop {
            let next = current.checked_add(bytes)?;
            if next > limit {
                return None;
            }
            match self
                .in_flight_bytes
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    return Some(ReadMemoryPermit {
                        budget: Arc::clone(self),
                        bytes,
                    });
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Atomically reserve every shard length in `sizes` as an all-or-nothing
    /// batch, returning one independently droppable permit per entry.
    #[cfg(test)]
    pub(crate) fn try_reserve_batch(self: &Arc<Self>, sizes: &[usize]) -> Option<Vec<ReadMemoryPermit>> {
        let total = sizes.iter().try_fold(0usize, |acc, &size| acc.checked_add(size))?;
        let mut batch_permit = self.try_reserve(total)?;
        let mut permits = Vec::with_capacity(sizes.len());
        for &size in sizes {
            permits.push(batch_permit.split(size)?);
        }
        debug_assert_eq!(batch_permit.bytes, 0, "batch permit must be fully partitioned");
        Some(permits)
    }

    /// Reserve an equal-sized batch up front and split each permit on demand.
    /// Dropping the iterator refunds every byte it has not handed off.
    #[cfg(any(unix, test))]
    pub(crate) fn try_reserve_uniform_batch(
        self: &Arc<Self>,
        size: usize,
        count: usize,
    ) -> Option<impl Iterator<Item = ReadMemoryPermit> + use<>> {
        let mut batch = self.try_reserve(size.checked_mul(count)?)?;
        Some(std::iter::from_fn(move || batch.split(size)).take(count))
    }
}

/// RAII reservation of in-flight shard read bytes.
///
/// Dropping this permit immediately returns its reserved bytes to the owning
/// [`InFlightReadBudget`].
#[derive(Debug)]
pub(crate) struct ReadMemoryPermit {
    budget: Arc<InFlightReadBudget>,
    bytes: usize,
}

impl ReadMemoryPermit {
    /// Bytes reserved by this permit.
    #[cfg(test)]
    pub(crate) fn bytes(&self) -> usize {
        self.bytes
    }

    /// Attempt to charge `additional` extra backing-capacity bytes to this permit
    /// without blocking. Returns `false` and leaves the permit and budget unchanged
    /// when admitting `additional` would overflow or exceed the configured ceiling.
    #[cfg(any(unix, test))]
    pub(crate) fn try_grow(&mut self, additional: usize) -> bool {
        if additional == 0 {
            return true;
        }
        let limit = self.budget.limit();
        if limit == 0 {
            return false;
        }
        let Some(new_permit_bytes) = self.bytes.checked_add(additional) else {
            return false;
        };
        let mut current = self.budget.in_flight_bytes.load(Ordering::Acquire);
        loop {
            let Some(next) = current.checked_add(additional) else {
                return false;
            };
            if next > limit {
                return false;
            }
            match self
                .budget
                .in_flight_bytes
                .compare_exchange_weak(current, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => {
                    self.bytes = new_permit_bytes;
                    return true;
                }
                Err(observed) => current = observed,
            }
        }
    }

    /// Carve `amount` bytes off this permit into a child permit while conserving
    /// the total reserved byte count across parent and child.
    fn split(&mut self, amount: usize) -> Option<Self> {
        let remaining = self.bytes.checked_sub(amount)?;
        self.bytes = remaining;
        Some(Self {
            budget: Arc::clone(&self.budget),
            bytes: amount,
        })
    }

    /// Bind this permit to an owned `Vec<u8>` buffer via [`Bytes::from_owner`].
    ///
    /// If the buffer is empty, the permit is released immediately and an empty
    /// `Bytes` is returned. Otherwise the permit remains held until the last
    /// `Bytes` slice referencing the allocation is dropped, freeing the backing
    /// buffer before refunding the budget.
    pub(crate) fn wrap_vec(self, data: Vec<u8>) -> Bytes {
        if data.is_empty() {
            drop(data);
            drop(self);
            return Bytes::new();
        }
        Bytes::from_owner(BudgetedOwner { data, _permit: self })
    }

    /// Bind this permit to an already-constructed [`Bytes`] via
    /// [`Bytes::from_owner`].
    pub(crate) fn wrap_bytes(self, data: Bytes) -> Bytes {
        if data.is_empty() {
            drop(data);
            drop(self);
            return Bytes::new();
        }
        Bytes::from_owner(BudgetedOwner { data, _permit: self })
    }
}

impl Drop for ReadMemoryPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let prev = self.budget.in_flight_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
            debug_assert!(prev >= self.bytes, "in-flight read budget underflow");
        }
    }
}

/// Owner wrapper passed to [`Bytes::from_owner`].
///
/// Field declaration order is significant: `data` is dropped first (releasing
/// unpooled heap memory or returning bounded slabs to `EC_VEC_POOL`) before
/// `_permit` refunds the global in-flight read budget.
struct BudgetedOwner<T> {
    data: T,
    _permit: ReadMemoryPermit,
}

impl<T: AsRef<[u8]>> AsRef<[u8]> for BudgetedOwner<T> {
    fn as_ref(&self) -> &[u8] {
        self.data.as_ref()
    }
}

/// RAII reservation of internode fast-path headroom within [`InFlightReadBudget`].
#[derive(Debug)]
pub struct InternodeReadHeadroomPermit {
    budget: Arc<InFlightReadBudget>,
    bytes: usize,
}

impl InternodeReadHeadroomPermit {
    /// Attach this internode headroom permit to `data` without copying so both
    /// `data`'s backing allocation and this permit live until the last slice drops.
    pub fn attach_to_bytes(self, data: Bytes) -> Bytes {
        if data.is_empty() {
            drop(data);
            drop(self);
            return Bytes::new();
        }
        Bytes::from_owner(InternodeHeadroomOwner { data, _permit: self })
    }
}

impl Drop for InternodeReadHeadroomPermit {
    fn drop(&mut self) {
        if self.bytes > 0 {
            let prev = self.budget.internode_in_flight_bytes.fetch_sub(self.bytes, Ordering::AcqRel);
            debug_assert!(prev >= self.bytes, "internode in-flight read budget underflow");
        }
    }
}

/// Field declaration order drops `data` (and its underlying [`ReadMemoryPermit`])
/// before refunding the internode headroom counter.
struct InternodeHeadroomOwner {
    data: Bytes,
    _permit: InternodeReadHeadroomPermit,
}

impl AsRef<[u8]> for InternodeHeadroomOwner {
    fn as_ref(&self) -> &[u8] {
        self.data.as_ref()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    #[test]
    fn budget_reserves_enforces_cap_and_reclaims_on_drop() {
        let budget = InFlightReadBudget::with_limit(1024);
        assert_eq!(budget.in_flight_bytes(), 0);

        let p1 = budget.try_reserve(600).expect("first reservation under cap");
        assert_eq!(p1.bytes(), 600);
        assert_eq!(budget.in_flight_bytes(), 600);

        assert!(
            budget.try_reserve(500).is_none(),
            "reservation exceeding remaining capacity must fail without overshoot"
        );
        assert_eq!(budget.in_flight_bytes(), 600);

        let p2 = budget.try_reserve(424).expect("exact remaining capacity must succeed");
        assert_eq!(budget.in_flight_bytes(), 1024);
        assert!(budget.try_reserve(1).is_none());

        drop(p1);
        assert_eq!(budget.in_flight_bytes(), 424);
        drop(p2);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn permit_try_grow_charges_backing_capacity_and_rejects_overshoot() {
        let budget = InFlightReadBudget::with_limit(65_536);
        let mut permit = budget.try_reserve(4096).expect("initial logical reservation");
        assert_eq!(budget.in_flight_bytes(), 4096);

        // Grow to a 32 KiB pooled backing capacity: full 32 KiB is charged until drop.
        assert!(permit.try_grow(32_768 - 4096));
        assert_eq!(permit.bytes(), 32_768);
        assert_eq!(budget.in_flight_bytes(), 32_768);

        // Attempting to grow past the 64 KiB ceiling fails cleanly without overshoot.
        assert!(!permit.try_grow(40_960));
        assert_eq!(permit.bytes(), 32_768);
        assert_eq!(budget.in_flight_bytes(), 32_768);

        drop(permit);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn zero_limit_disables_all_reservations_including_empty() {
        let budget = InFlightReadBudget::with_limit(0);
        assert!(budget.try_reserve(0).is_none());
        assert!(budget.try_reserve(1).is_none());
        assert!(budget.try_reserve_batch(&[0, 0]).is_none());
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn batch_reservation_is_atomic_and_splits_independently() {
        let budget = InFlightReadBudget::with_limit(100);
        assert!(
            budget.try_reserve_batch(&[40, 40, 40]).is_none(),
            "all-or-nothing batch over limit must leave budget untouched"
        );
        assert_eq!(budget.in_flight_bytes(), 0);

        assert!(
            budget.try_reserve_batch(&[usize::MAX, 1]).is_none(),
            "overflowing batch sum must be rejected safely"
        );
        assert_eq!(budget.in_flight_bytes(), 0);

        let mut permits = budget.try_reserve_batch(&[30, 50, 20]).expect("exact batch fits");
        assert_eq!(budget.in_flight_bytes(), 100);
        assert_eq!(permits.len(), 3);

        let last = permits.pop().expect("third permit");
        drop(last);
        assert_eq!(budget.in_flight_bytes(), 80);

        drop(permits);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn uniform_batch_releases_unissued_and_issued_memory_separately() {
        let budget = InFlightReadBudget::with_limit(100);
        assert!(budget.try_reserve_uniform_batch(usize::MAX, 2).is_none());
        assert!(budget.try_reserve_uniform_batch(30, 4).is_none());
        assert_eq!(budget.in_flight_bytes(), 0);

        let mut permits = budget.try_reserve_uniform_batch(20, 4).expect("batch fits");
        assert_eq!(budget.in_flight_bytes(), 80);
        let first = permits.next().expect("first permit");
        assert_eq!(first.bytes(), 20);
        drop(permits);
        assert_eq!(budget.in_flight_bytes(), 20);
        drop(first);
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn bytes_owner_holds_permit_across_slices_and_releases_on_last_drop() {
        let budget = InFlightReadBudget::with_limit(64);
        let permit = budget.try_reserve(64).expect("reserve 64 bytes");
        let bytes = permit.wrap_vec(vec![0xAB; 64]);
        assert_eq!(budget.in_flight_bytes(), 64);

        let slice = bytes.slice(8..16);
        drop(bytes);
        assert_eq!(
            budget.in_flight_bytes(),
            64,
            "permit must stay held while a non-empty slice pins the backing allocation"
        );
        assert_eq!(slice.as_ref(), &[0xAB; 8]);

        drop(slice);
        assert_eq!(
            budget.in_flight_bytes(),
            0,
            "dropping the final slice must release the full reservation immediately"
        );
    }

    #[test]
    fn empty_buffer_releases_permit_immediately() {
        let budget = InFlightReadBudget::with_limit(64);
        let permit = budget.try_reserve(16).expect("reserve");
        let bytes = permit.wrap_vec(Vec::new());
        assert!(bytes.is_empty());
        assert_eq!(budget.in_flight_bytes(), 0);
    }

    #[test]
    fn concurrent_reservations_never_exceed_limit_or_leak() {
        const LIMIT: usize = 4096;
        const THREADS: usize = 8;
        const CHUNK: usize = 256;

        let budget = InFlightReadBudget::with_limit(LIMIT);
        let barrier = Arc::new(Barrier::new(THREADS));
        let mut handles = Vec::with_capacity(THREADS);

        for _ in 0..THREADS {
            let budget = Arc::clone(&budget);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let mut held = Vec::new();
                for _ in 0..200 {
                    if let Some(permit) = budget.try_reserve(CHUNK) {
                        assert!(
                            budget.in_flight_bytes() <= LIMIT,
                            "in-flight bytes must never overshoot the configured limit"
                        );
                        held.push(permit.wrap_vec(vec![1u8; CHUNK]));
                    } else {
                        held.pop();
                    }
                }
                drop(held);
            }));
        }

        for handle in handles {
            handle.join().expect("worker thread must not panic");
        }
        assert_eq!(budget.in_flight_bytes(), 0, "all reservations must be reclaimed");
    }

    #[test]
    fn internode_headroom_enforces_half_cap_small_budget_zero_limit_and_max_length() {
        let zero_budget = InFlightReadBudget::with_limit(0);
        assert!(
            zero_budget
                .try_reserve_internode_headroom_with_controls(16, true, INTERNODE_MMAP_READ_MAX_BYTES)
                .is_none()
        );

        // Budgets < 2 MiB allow full limit up to INTERNODE_MMAP_READ_MAX_BYTES.
        let small_budget = InFlightReadBudget::with_limit(64 * 1024);
        assert!(
            small_budget
                .try_reserve_internode_headroom_with_controls(0, true, INTERNODE_MMAP_READ_MAX_BYTES)
                .is_none()
        );
        assert!(
            small_budget
                .try_reserve_internode_headroom_with_controls(16, false, INTERNODE_MMAP_READ_MAX_BYTES)
                .is_none()
        );
        assert!(
            small_budget
                .try_reserve_internode_headroom_with_controls(32 * 1024, true, 16 * 1024)
                .is_none(),
            "length above RUSTFS_OBJECT_MMAP_READ_MAX_LENGTH must be rejected"
        );
        assert!(
            small_budget
                .try_reserve_internode_headroom_with_controls(64 * 1024 + 1, true, INTERNODE_MMAP_READ_MAX_BYTES)
                .is_none()
        );
        let full_small = small_budget
            .try_reserve_internode_headroom_with_controls(64 * 1024, true, INTERNODE_MMAP_READ_MAX_BYTES)
            .expect("small budget admits full limit");
        assert_eq!(small_budget.internode_in_flight_bytes(), 64 * 1024);
        drop(full_small);
        assert_eq!(small_budget.internode_in_flight_bytes(), 0);

        // Multi-megabyte budgets (>= 2 MiB) cap internode usage at 50% and keep permits across slices.
        let two_mib = InFlightReadBudget::with_limit(2 * INTERNODE_MMAP_READ_MAX_BYTES);
        assert!(
            two_mib
                .try_reserve_internode_headroom_with_controls(
                    INTERNODE_MMAP_READ_MAX_BYTES + 1,
                    true,
                    2 * INTERNODE_MMAP_READ_MAX_BYTES
                )
                .is_none()
        );
        let p1 = two_mib
            .try_reserve_internode_headroom_with_controls(INTERNODE_MMAP_READ_MAX_BYTES, true, 4 * INTERNODE_MMAP_READ_MAX_BYTES)
            .expect("first 1 MiB fits in 50% of 2 MiB");
        let mem = two_mib.try_reserve(INTERNODE_MMAP_READ_MAX_BYTES).expect("backing permit");
        let attached = p1.attach_to_bytes(mem.wrap_vec(vec![0x5Au8; 64]));
        assert!(
            two_mib
                .try_reserve_internode_headroom_with_controls(1, true, 4 * INTERNODE_MMAP_READ_MAX_BYTES)
                .is_none(),
            "internode reservation must reject at >50% of 2 MiB budget"
        );
        // Local GetObject can still reserve the remaining 1 MiB half!
        let local_permit = two_mib
            .try_reserve(INTERNODE_MMAP_READ_MAX_BYTES)
            .expect("50% local GetObject headroom must remain available");
        drop(local_permit);

        let slice = attached.slice(8..24);
        drop(attached);
        assert_eq!(two_mib.internode_in_flight_bytes(), INTERNODE_MMAP_READ_MAX_BYTES);
        drop(slice);
        assert_eq!(two_mib.internode_in_flight_bytes(), 0);
        assert_eq!(two_mib.in_flight_bytes(), 0);
    }

    #[test]
    fn internode_headroom_atomic_under_concurrent_1mib_contention() {
        const THREADS: usize = 8;
        let budget = InFlightReadBudget::with_limit(2 * INTERNODE_MMAP_READ_MAX_BYTES);
        let barrier = Arc::new(Barrier::new(THREADS));
        let admitted = Arc::new(AtomicUsize::new(0));
        let mut handles = Vec::with_capacity(THREADS);

        for _ in 0..THREADS {
            let budget = Arc::clone(&budget);
            let barrier = Arc::clone(&barrier);
            let admitted = Arc::clone(&admitted);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                let permit = budget.try_reserve_internode_headroom_with_controls(
                    INTERNODE_MMAP_READ_MAX_BYTES,
                    true,
                    4 * INTERNODE_MMAP_READ_MAX_BYTES,
                );
                if permit.is_some() {
                    admitted.fetch_add(1, Ordering::AcqRel);
                }
                assert!(
                    budget.internode_in_flight_bytes() <= INTERNODE_MMAP_READ_MAX_BYTES,
                    "concurrent internode reservations must never exceed 50% of a 2 MiB budget"
                );
                // Hold until every thread has attempted admission so they genuinely race.
                barrier.wait();
                drop(permit);
            }));
        }

        for handle in handles {
            handle.join().expect("worker thread must not panic");
        }
        assert_eq!(
            admitted.load(Ordering::Acquire),
            1,
            "exactly one concurrent 1 MiB internode read may be admitted under a 2 MiB budget"
        );
        assert_eq!(budget.internode_in_flight_bytes(), 0);
    }
}
