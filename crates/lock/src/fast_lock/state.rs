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

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;

use crate::fast_lock::optimized_notify::OptimizedNotify;
use crate::fast_lock::types::{LockMode, LockPriority};
use crate::sys::{LockClock as _, LockRuntime};

/// Optimized atomic lock state encoding in u64
/// Bits: [63:48] readers_count | [47:32] writers_waiting | [31:16] readers_waiting | [15:5] reserved | [4:2] writer_streak | [1] reader_turn | [0] writer_flag
///
/// The reader count is 16 bits wide because distributed bucket-scoped read locks (for example the
/// per-bucket lifecycle and metadata-transaction fences) are held by every in-flight request into that
/// bucket on every node, so a single key routinely has hundreds of concurrent holders.
const WRITER_FLAG_MASK: u64 = 0x1;
const READER_TURN_MASK: u64 = 0x2;
const WRITER_STREAK_SHIFT: u8 = 2;
const WRITER_STREAK_MASK: u64 = 0x7 << WRITER_STREAK_SHIFT;
const MAX_CONTENDED_WRITER_STREAK: u64 = 2;
const READERS_SHIFT: u8 = 48;
const READERS_MASK: u64 = 0xFFFF << READERS_SHIFT;
const READERS_WAITING_SHIFT: u8 = 16;
const READERS_WAITING_MASK: u64 = 0xFFFF << READERS_WAITING_SHIFT;
const WRITERS_WAITING_SHIFT: u8 = 32;
const WRITERS_WAITING_MASK: u64 = 0xFFFF << WRITERS_WAITING_SHIFT;

// Fast path check masks
const NO_WRITER_AND_NO_WAITING_WRITERS: u64 = WRITER_FLAG_MASK | WRITERS_WAITING_MASK;
const COMPLETELY_UNLOCKED: u64 = 0;
// Ownership and waiter masks
const OWNERSHIP_AND_WAITERS_MASK: u64 = WRITER_FLAG_MASK | READERS_MASK | READERS_WAITING_MASK | WRITERS_WAITING_MASK;

/// Fast atomic lock state for single version
#[derive(Debug)]
pub struct AtomicLockState {
    state: AtomicU64,
    last_accessed: AtomicU64,
}

impl Default for AtomicLockState {
    fn default() -> Self {
        Self::new()
    }
}

impl AtomicLockState {
    pub fn new() -> Self {
        Self::new_at(SystemTime::now())
    }

    pub(crate) fn new_at(now: SystemTime) -> Self {
        Self {
            state: AtomicU64::new(0),
            last_accessed: AtomicU64::new(now.duration_since(SystemTime::UNIX_EPOCH).unwrap_or(Duration::ZERO).as_secs()),
        }
    }

    /// Check if fast path is available for given lock mode
    #[inline(always)]
    pub fn is_fast_path_available(&self, mode: LockMode) -> bool {
        let state = self.state.load(Ordering::Relaxed); // Use Relaxed for better performance
        match mode {
            LockMode::Shared => {
                if (state & READER_TURN_MASK) != 0 {
                    (state & WRITER_FLAG_MASK) == 0
                } else {
                    // No writer and no waiting writers
                    (state & NO_WRITER_AND_NO_WAITING_WRITERS) == 0
                }
            }
            LockMode::Exclusive => {
                // Completely unlocked
                state == COMPLETELY_UNLOCKED
            }
        }
    }

    /// Try to acquire shared lock (fast path)
    pub fn try_acquire_shared(&self) -> bool {
        if self.try_acquire_shared_with_mask(NO_WRITER_AND_NO_WAITING_WRITERS) {
            self.update_access_time();
            true
        } else {
            false
        }
    }

    pub(crate) fn try_acquire_shared_phase_fair(&self) -> bool {
        loop {
            let current = self.state.load(Ordering::Acquire);
            let blocked_mask = if (current & READER_TURN_MASK) != 0 {
                WRITER_FLAG_MASK
            } else {
                NO_WRITER_AND_NO_WAITING_WRITERS
            };

            if (current & blocked_mask) != 0 {
                return false;
            }

            if self.readers_count(current) == u16::MAX {
                return false;
            }

            let new_state = current + (1 << READERS_SHIFT);

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    // Publication admission already orders readers against waiting writers.
    fn try_acquire_admitted_shared_raw(&self) -> bool {
        self.try_acquire_shared_with_mask(WRITER_FLAG_MASK)
    }

    fn try_acquire_shared_with_mask(&self, blocked_mask: u64) -> bool {
        loop {
            let current = self.state.load(Ordering::Acquire);

            if (current & blocked_mask) != 0 {
                return false;
            }

            if self.readers_count(current) == u16::MAX {
                return false; // Too many readers
            }

            let new_state = current + (1 << READERS_SHIFT);

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Try to acquire exclusive lock (fast path)
    pub fn try_acquire_exclusive(&self) -> bool {
        if self.try_acquire_exclusive_raw(0, false) {
            self.update_access_time();
            true
        } else {
            false
        }
    }

    fn try_acquire_exclusive_raw(&self, blocked_waiters: u64, has_live_reader_waiters: bool) -> bool {
        loop {
            let current = self.state.load(Ordering::Acquire);

            // Admitted writers ignore waiters. A new writer also tests the
            // queued-writer bits in the same CAS that claims ownership.
            if (current & (WRITER_FLAG_MASK | READERS_MASK | blocked_waiters)) != 0 {
                return false;
            }
            if (current & READER_TURN_MASK) != 0 && has_live_reader_waiters && self.readers_waiting(current) > 0 {
                return false;
            }

            let new_state = (current & !READER_TURN_MASK) | WRITER_FLAG_MASK;

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Release shared lock
    pub fn release_shared(&self) -> bool {
        self.release_shared_at(SystemTime::now())
    }

    pub(crate) fn release_shared_at(&self, now: SystemTime) -> bool {
        loop {
            let current = self.state.load(Ordering::Acquire);
            let readers = self.readers_count(current);

            if readers == 0 {
                return false; // No shared lock to release
            }

            let mut new_state = current - (1 << READERS_SHIFT);
            if readers == 1 {
                new_state &= !(READER_TURN_MASK | WRITER_STREAK_MASK);
            }

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.update_access_time_from(now);
                return true;
            }
        }
    }

    /// Release exclusive lock
    pub fn release_exclusive(&self) -> bool {
        self.release_exclusive_with_reader_turn(false).0
    }

    pub(crate) fn release_exclusive_with_reader_turn(&self, has_live_reader_waiters: bool) -> (bool, bool) {
        self.release_exclusive_with_reader_turn_at(has_live_reader_waiters, SystemTime::now())
    }

    pub(crate) fn release_exclusive_with_reader_turn_at(&self, has_live_reader_waiters: bool, now: SystemTime) -> (bool, bool) {
        loop {
            let current = self.state.load(Ordering::Acquire);

            if (current & WRITER_FLAG_MASK) == 0 {
                return (false, false); // No exclusive lock to release
            }

            let readers_waiting = self.readers_waiting(current);
            let writers_waiting = self.writers_waiting(current);
            let streak = (current & WRITER_STREAK_MASK) >> WRITER_STREAK_SHIFT;
            // Ordinary keys retain writer preference across short contention bursts
            // (`streak < MAX_CONTENDED_WRITER_STREAK`), then open a single parallel
            // reader-batch turn so sustained hot-key writes cannot starve GET/HEAD.
            let open_reader_turn =
                has_live_reader_waiters && readers_waiting > 0 && (writers_waiting == 0 || streak >= MAX_CONTENDED_WRITER_STREAK);
            let next_streak = if !open_reader_turn && has_live_reader_waiters && readers_waiting > 0 && writers_waiting > 0 {
                (streak + 1).min(0x7)
            } else {
                0
            };
            let mut new_state =
                (current & !(WRITER_FLAG_MASK | READER_TURN_MASK | WRITER_STREAK_MASK)) | (next_streak << WRITER_STREAK_SHIFT);
            if open_reader_turn {
                new_state |= READER_TURN_MASK;
            }

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                self.update_access_time_from(now);
                return (true, open_reader_turn);
            }
        }
    }

    /// Increment waiting readers count
    pub fn inc_readers_waiting(&self) -> bool {
        loop {
            let current = self.state.load(Ordering::Acquire);
            let waiting = self.readers_waiting(current);

            if waiting == 0xFFFF {
                return false; // Max waiting readers
            }

            let new_state = current + (1 << READERS_WAITING_SHIFT);

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Decrement waiting readers count
    pub fn dec_readers_waiting(&self) {
        let _ = self.dec_readers_waiting_closing_turn();
    }

    /// Decrements `readers_waiting`, closing an open `READER_TURN_MASK` if the last waiting
    /// reader leaves, and returns `true` if a waiting writer should now be notified.
    pub(crate) fn dec_readers_waiting_closing_turn(&self) -> bool {
        loop {
            let current = self.state.load(Ordering::Acquire);
            let waiting = self.readers_waiting(current);

            if waiting == 0 {
                return false; // No waiting readers
            }

            let mut new_state = current - (1 << READERS_WAITING_SHIFT);
            let cleared_turn = waiting == 1 && (current & READER_TURN_MASK) != 0;
            if waiting == 1 {
                new_state &= !(READER_TURN_MASK | WRITER_STREAK_MASK);
            }

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return cleared_turn
                    && (new_state & (WRITER_FLAG_MASK | READERS_MASK)) == 0
                    && self.writers_waiting(new_state) > 0;
            }
        }
    }

    /// Increment waiting writers count
    pub fn inc_writers_waiting(&self) -> bool {
        loop {
            let current = self.state.load(Ordering::Acquire);
            let waiting = self.writers_waiting(current);

            if waiting == 0xFFFF {
                return false; // Max waiting writers
            }

            let new_state = current + (1 << WRITERS_WAITING_SHIFT);

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                return true;
            }
        }
    }

    /// Decrement waiting writers count
    pub fn dec_writers_waiting(&self) {
        loop {
            let current = self.state.load(Ordering::Acquire);
            let waiting = self.writers_waiting(current);

            if waiting == 0 {
                break; // No waiting writers
            }

            let mut new_state = current - (1 << WRITERS_WAITING_SHIFT);
            if waiting == 1 {
                new_state &= !WRITER_STREAK_MASK;
            }

            if self
                .state
                .compare_exchange_weak(current, new_state, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
            {
                break;
            }
        }
    }

    /// Check if lock is completely free
    pub fn is_free(&self) -> bool {
        let state = self.state.load(Ordering::Acquire);
        (state & OWNERSHIP_AND_WAITERS_MASK) == 0
    }

    /// Check if anyone is waiting
    pub fn has_waiters(&self) -> bool {
        let state = self.state.load(Ordering::Acquire);
        self.readers_waiting(state) > 0 || self.writers_waiting(state) > 0
    }

    /// Get last access time
    pub fn last_accessed(&self) -> u64 {
        self.last_accessed.load(Ordering::Relaxed)
    }

    pub fn update_access_time(&self) {
        self.update_access_time_from(SystemTime::now());
    }

    #[inline(always)]
    fn update_access_time_from(&self, now: SystemTime) {
        let secs = now.duration_since(SystemTime::UNIX_EPOCH).unwrap_or(Duration::ZERO).as_secs();
        self.last_accessed.store(secs, Ordering::Relaxed);
    }

    fn readers_count(&self, state: u64) -> u16 {
        ((state & READERS_MASK) >> READERS_SHIFT) as u16
    }

    fn readers_waiting(&self, state: u64) -> u16 {
        ((state & READERS_WAITING_MASK) >> READERS_WAITING_SHIFT) as u16
    }

    fn writers_waiting(&self, state: u64) -> u16 {
        ((state & WRITERS_WAITING_MASK) >> WRITERS_WAITING_SHIFT) as u16
    }

    pub(crate) fn holder_and_waiter_counts(&self) -> (u64, u64) {
        let state = self.state.load(Ordering::Acquire);
        let holders = u64::from(self.readers_count(state)) + u64::from((state & WRITER_FLAG_MASK) != 0);
        let waiters = u64::from(self.readers_waiting(state)) + u64::from(self.writers_waiting(state));
        (holders, waiters)
    }

    #[cfg(test)]
    pub fn readers_waiting_count(&self) -> u16 {
        let state = self.state.load(Ordering::Acquire);
        self.readers_waiting(state)
    }

    #[cfg(test)]
    pub fn writers_waiting_count(&self) -> u16 {
        let state = self.state.load(Ordering::Acquire);
        self.writers_waiting(state)
    }
}

/// Object lock state with version support - optimized memory layout
#[derive(Debug)]
#[repr(align(64))] // Align to cache line boundary
pub struct ObjectLockState {
    // First cache line: Most frequently accessed data
    /// Atomic state for fast operations
    pub atomic_state: AtomicLockState,
    pub(super) admission: OnceLock<Arc<super::publication::AdmissionQueue>>,

    // Second cache line: Notification mechanisms
    /// Notification for readers (traditional)
    pub read_notify: Notify,
    /// Notification for writers (traditional)
    pub write_notify: Notify,
    /// Optimized notification system (optional)
    pub optimized_notify: OptimizedNotify,

    // Third cache line: Less frequently accessed data
    /// Current owner of exclusive lock (if any)
    pub current_owner: parking_lot::RwLock<Option<ExclusiveOwnerInfo>>,
    /// Shared owners - optimized for small number of readers
    pub shared_owners: parking_lot::RwLock<smallvec::SmallVec<[SharedOwnerEntry; 4]>>,
    /// Lock priority for conflict resolution
    pub priority: parking_lot::RwLock<LockPriority>,
    /// Clock and RNG runtime (zero-sized in production builds).
    pub(crate) runtime: LockRuntime,
}

#[derive(Clone, Debug)]
pub struct ExclusiveOwnerInfo {
    pub owner: Arc<str>,
    pub acquired_at: SystemTime,
    pub lock_timeout: Duration,
}

#[derive(Clone, Debug)]
pub struct SharedOwnerEntry {
    pub owner: Arc<str>,
    pub count: u32,
    pub acquired_at: SystemTime,
    pub lock_timeout: Duration,
}

impl Default for ObjectLockState {
    fn default() -> Self {
        Self::new()
    }
}

impl ObjectLockState {
    pub fn new() -> Self {
        Self::with_runtime(LockRuntime::default())
    }

    pub(crate) fn with_runtime(runtime: LockRuntime) -> Self {
        let now = runtime.now_system();
        let optimized_notify = OptimizedNotify::new_for_runtime(&runtime);
        Self {
            atomic_state: AtomicLockState::new_at(now),
            admission: OnceLock::new(),
            read_notify: Notify::new(),
            write_notify: Notify::new(),
            optimized_notify,
            current_owner: parking_lot::RwLock::new(None),
            shared_owners: parking_lot::RwLock::new(smallvec::SmallVec::new()),
            priority: parking_lot::RwLock::new(LockPriority::Normal),
            runtime,
        }
    }

    /// Try fast path shared lock acquisition
    pub fn try_acquire_shared_fast(&self, owner: &Arc<str>, lock_timeout: Duration) -> bool {
        if !self.atomic_state.try_acquire_shared_phase_fair() {
            return false;
        }

        self.record_shared_owner(owner, lock_timeout);
        true
    }

    pub(super) fn try_acquire_admitted_shared(&self, owner: &Arc<str>, lock_timeout: Duration) -> bool {
        if !self.atomic_state.try_acquire_admitted_shared_raw() {
            return false;
        }
        self.record_shared_owner(owner, lock_timeout);
        true
    }

    pub(super) fn try_acquire_admitted_exclusive(&self, owner: &Arc<str>, lock_timeout: Duration) -> bool {
        self.try_acquire_exclusive_fast(owner, lock_timeout)
    }

    fn record_shared_owner(&self, owner: &Arc<str>, lock_timeout: Duration) {
        let now = self.runtime.now_system();
        self.atomic_state.update_access_time_from(now);
        let mut shared = self.shared_owners.write();
        if let Some(entry) = shared.iter_mut().find(|entry| entry.owner.as_ref() == owner.as_ref()) {
            entry.count = entry.count.saturating_add(1);
            entry.acquired_at = now;
            entry.lock_timeout = lock_timeout;
        } else {
            shared.push(SharedOwnerEntry {
                owner: owner.clone(),
                count: 1,
                acquired_at: now,
                lock_timeout,
            });
        }
    }

    /// Try fast path exclusive lock acquisition
    pub fn try_acquire_exclusive_fast(&self, owner: &Arc<str>, lock_timeout: Duration) -> bool {
        self.try_acquire_exclusive_with_mask(owner, lock_timeout, 0)
    }

    pub(super) fn try_acquire_unqueued_exclusive(&self, owner: &Arc<str>, lock_timeout: Duration) -> bool {
        self.try_acquire_exclusive_with_mask(owner, lock_timeout, WRITERS_WAITING_MASK)
    }

    fn try_acquire_exclusive_with_mask(&self, owner: &Arc<str>, lock_timeout: Duration, blocked_waiters: u64) -> bool {
        let has_live_reader_waiters = self.optimized_notify.reader_waiters.load(Ordering::Acquire) > 0;
        if !self
            .atomic_state
            .try_acquire_exclusive_raw(blocked_waiters, has_live_reader_waiters)
        {
            return false;
        }

        let now = self.runtime.now_system();
        self.atomic_state.update_access_time_from(now);
        let mut current = self.current_owner.write();
        *current = Some(ExclusiveOwnerInfo {
            owner: owner.clone(),
            acquired_at: now,
            lock_timeout,
        });
        true
    }

    /// Release shared lock
    pub fn release_shared(&self, owner: &Arc<str>) -> bool {
        let mut shared = self.shared_owners.write();
        if let Some(pos) = shared.iter().position(|entry| entry.owner.as_ref() == owner.as_ref()) {
            if self.atomic_state.release_shared_at(self.runtime.now_system()) {
                if shared[pos].count > 1 {
                    shared[pos].count -= 1;
                } else {
                    shared.remove(pos);
                }
                if let Some(queue) = self.admission.get() {
                    queue.changed.notify_waiters();
                }
                if shared.is_empty() {
                    drop(shared);
                    self.optimized_notify.notify_writer();
                }
                true
            } else {
                tracing::warn!(
                    "Atomic state inconsistency during shared lock release: owner={}, remaining_entries={}",
                    owner,
                    shared.len()
                );
                false
            }
        } else {
            tracing::debug!(
                "Shared lock release failed - owner not found: owner={}, current_entries={:?}",
                owner,
                shared.iter().map(|s| s.owner.as_ref()).collect::<Vec<_>>()
            );
            false
        }
    }

    /// Release exclusive lock
    pub fn release_exclusive(&self, owner: &Arc<str>) -> bool {
        let mut current = self.current_owner.write();
        if current.as_ref().is_some_and(|info| info.owner.as_ref() == owner.as_ref()) {
            let has_live_reader_waiters = self.optimized_notify.reader_waiters.load(Ordering::Acquire) > 0;
            let (released, opened_reader_turn) = self
                .atomic_state
                .release_exclusive_with_reader_turn_at(has_live_reader_waiters, self.runtime.now_system());
            if released {
                *current = None;
                drop(current);
                if let Some(queue) = self.admission.get() {
                    queue.changed.notify_waiters();
                }
                // Phase-fair handoff: if readers were actively waiting while an exclusive
                // writer held the lock, admit one parallel reader batch before handing back
                // to waiting writers so continuous hot-key writes cannot starve GET/HEAD.
                if opened_reader_turn {
                    self.optimized_notify.notify_readers();
                } else if self
                    .atomic_state
                    .writers_waiting(self.atomic_state.state.load(Ordering::Acquire))
                    > 0
                {
                    self.optimized_notify.notify_writer();
                } else {
                    self.optimized_notify.notify_readers();
                }
                true
            } else {
                // Atomic state inconsistency - current owner matches but atomic release failed
                tracing::warn!(
                    "Atomic state inconsistency during exclusive lock release: owner={}, atomic_state={:b}",
                    owner,
                    self.atomic_state.state.load(Ordering::Acquire)
                );
                false
            }
        } else {
            // Owner mismatch
            tracing::debug!(
                "Exclusive lock release failed - owner mismatch: expected_owner={}, actual_owner={:?}",
                owner,
                current.as_ref().map(|s| s.owner.as_ref())
            );
            false
        }
    }

    /// Check if object is locked
    pub fn is_locked(&self) -> bool {
        !self.atomic_state.is_free()
    }

    /// Get current lock mode
    pub fn current_mode(&self) -> Option<LockMode> {
        let state = self.atomic_state.state.load(Ordering::Acquire);
        if (state & WRITER_FLAG_MASK) != 0 {
            Some(LockMode::Exclusive)
        } else if self.atomic_state.readers_count(state) > 0 {
            Some(LockMode::Shared)
        } else {
            None
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_atomic_lock_state() {
        let state = AtomicLockState::new();

        // Test shared lock
        assert!(state.try_acquire_shared());
        assert!(state.try_acquire_shared());
        assert!(!state.try_acquire_exclusive());

        assert!(state.release_shared());
        assert!(state.release_shared());
        assert!(!state.release_shared());

        // Test exclusive lock
        assert!(state.try_acquire_exclusive());
        assert!(!state.try_acquire_shared());
        assert!(!state.try_acquire_exclusive());

        assert!(state.release_exclusive());
        assert!(!state.release_exclusive());
    }

    // Regression for the waiter-preserving exclusive CAS.
    //
    // The acquisition CAS used to demand a fully-zero state word, which
    // includes the readers_waiting/writers_waiting counters. A free lock with
    // registered waiters was then acquirable by *no one* — including the
    // waiters themselves, each blocked by the others' registration — so
    // contended acquisition only succeeded in windows where every waiter
    // happened to be unregistered. Reverting to `expected = 0` must fail here.
    #[test]
    fn exclusive_acquisition_ignores_registered_waiters() {
        let state = AtomicLockState::new();

        // Waiters register while the lock is held, then the holder releases.
        assert!(state.try_acquire_exclusive());
        assert!(state.inc_writers_waiting());
        assert!(state.inc_readers_waiting());
        assert!(state.release_exclusive());

        // The lock is now free — only the waiting counters are set.
        assert!(
            state.try_acquire_exclusive(),
            "registered waiters must not block acquisition of a free lock"
        );
        // ...and the CAS must preserve those counters, not clobber them.
        assert_eq!(state.writers_waiting_count(), 1);
        assert_eq!(state.readers_waiting_count(), 1);

        assert!(state.release_exclusive());
        state.dec_writers_waiting();

        // Ownership bits still block, registered waiters or not.
        assert!(state.try_acquire_shared());
        assert!(!state.try_acquire_exclusive(), "an active reader must still block");
        assert!(state.release_shared());

        state.dec_readers_waiting();
        assert!(state.is_free());
    }

    // Bucket-scoped fences are read-locked by every in-flight request into the bucket, so one key
    // needs far more than 255 concurrent shared holders. The old 8-bit reader count refused the
    // 256th reader outright.
    #[test]
    fn shared_lock_admits_more_than_255_holders() {
        let state = ObjectLockState::new();
        let timeout = Duration::from_secs(30);
        let owners: Vec<Arc<str>> = (0..1024).map(|i| Arc::from(format!("owner-{i}"))).collect();

        for owner in &owners {
            assert!(
                state.try_acquire_shared_fast(owner, timeout),
                "shared acquisition for {owner} must succeed"
            );
        }
        assert_eq!(state.atomic_state.holder_and_waiter_counts(), (1024, 0));
        assert!(!state.try_acquire_exclusive_fast(&Arc::from("writer"), timeout));

        for owner in &owners {
            assert!(state.release_shared(owner), "shared release for {owner} must succeed");
        }
        assert!(state.try_acquire_exclusive_fast(&Arc::from("writer"), timeout));
    }

    #[test]
    fn shared_lock_refuses_readers_beyond_counter_capacity() {
        let state = AtomicLockState::new();
        assert!(state.inc_readers_waiting());

        for _ in 0..u16::MAX {
            assert!(state.try_acquire_shared());
        }
        assert!(!state.try_acquire_shared(), "the reader count must not overflow");
        assert_eq!(state.holder_and_waiter_counts(), (u64::from(u16::MAX), 1));
        assert_eq!(
            state.readers_waiting_count(),
            1,
            "a full reader count must not spill into the waiter counters"
        );

        assert!(state.release_shared());
        assert!(state.try_acquire_shared(), "a released slot must be reusable");
    }

    #[test]
    fn test_object_lock_state() {
        let state = ObjectLockState::new();
        let owner1 = Arc::from("owner1");
        let owner2 = Arc::from("owner2");

        // Test shared locks
        let timeout = Duration::from_secs(30);

        assert!(state.try_acquire_shared_fast(&owner1, timeout));
        assert!(state.try_acquire_shared_fast(&owner2, timeout));
        assert!(!state.try_acquire_exclusive_fast(&owner1, timeout));

        assert!(state.release_shared(&owner1));
        assert!(state.release_shared(&owner2));

        // Test exclusive lock
        assert!(state.try_acquire_exclusive_fast(&owner1, timeout));
        assert!(!state.try_acquire_shared_fast(&owner2, timeout));
        assert!(state.release_exclusive(&owner1));
    }
}
