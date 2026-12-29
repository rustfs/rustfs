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

use parking_lot::RwLock;
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(feature = "dst")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime};

use crate::distributed_lock::LockLostSignal;
use crate::fast_lock::{
    guard::{FastLockGuard, record_lock_held_acquire, record_lock_held_release},
    metrics::ShardMetrics,
    object_pool::ObjectStatePool,
    publication::{self, AdmissionTicket},
    state::ObjectLockState,
    types::{LockMode, LockResult, ObjectKey, ObjectLockRequest},
};
use crate::sys::{LockClock as _, LockInstant, LockRuntime};

#[derive(Debug)]
struct ActiveGuardInfo {
    key: ObjectKey,
    mode: LockMode,
    owner: Arc<str>,
    loss_signal: Option<Arc<LockLostSignal>>,
}

impl ActiveGuardInfo {
    fn matches(&self, key: &ObjectKey, mode: LockMode, owner: &Arc<str>) -> bool {
        &self.key == key && self.mode == mode && &self.owner == owner
    }
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct GuardHolderKey {
    key: ObjectKey,
    mode: LockMode,
    owner: Arc<str>,
}

#[cfg(test)]
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
enum TestPausePoint {
    FastExisting,
    BeforeFastWrite,
    FastWriteExisting,
    BeforeGuardRegistration,
    SlowLookup,
}

#[cfg(test)]
struct TestPause {
    entered: std::sync::mpsc::Sender<()>,
    resume: std::sync::mpsc::Receiver<()>,
}

#[cfg(test)]
static TEST_PAUSES: std::sync::LazyLock<parking_lot::Mutex<HashMap<(TestPausePoint, ObjectKey), TestPause>>> =
    std::sync::LazyLock::new(|| parking_lot::Mutex::new(HashMap::new()));

#[cfg(test)]
fn test_pause(point: TestPausePoint, key: &ObjectKey) {
    let pause = TEST_PAUSES.lock().remove(&(point, key.clone()));
    if let Some(pause) = pause {
        pause.entered.send(()).expect("pause receiver");
        pause.resume.recv_timeout(Duration::from_secs(5)).expect("resume signal");
    }
}

/// Lock shard to reduce global contention.
///
/// Lock `objects` before acquiring an owner or guard registry lock. The
/// state change and guard registration must both happen under that map lock
/// so force-unlock cannot revoke a hold before its guard is registered.
#[derive(Debug)]
pub struct LockShard {
    /// Object lock states - using parking_lot for better performance
    objects: RwLock<HashMap<ObjectKey, Arc<ObjectLockState>>>,
    /// Object state pool for memory optimization
    object_pool: ObjectStatePool,
    /// Shard-level metrics
    metrics: ShardMetrics,
    /// Shard ID for debugging
    _shard_id: usize,
    /// Active guard IDs to prevent cleanup of locks with live guards
    active_guards: parking_lot::Mutex<HashMap<u64, Option<ActiveGuardInfo>>>,
    /// Clock and RNG runtime (zero-sized in production builds).
    runtime: LockRuntime,
    /// Deterministic per-shard guard ID counter used only under DST mode.
    #[cfg(feature = "dst")]
    dst_guard_id_counter: AtomicU64,
}

/// Keep a sleeping reader visible until its wait completes or is cancelled.
struct WaitingReader<'a> {
    state: &'a ObjectLockState,
    counted: bool,
}

impl<'a> WaitingReader<'a> {
    fn new(state: &'a ObjectLockState) -> Self {
        Self {
            state,
            counted: state.atomic_state.inc_readers_waiting(),
        }
    }
}

impl Drop for WaitingReader<'_> {
    fn drop(&mut self) {
        if self.counted
            && self.state.atomic_state.dec_readers_waiting_closing_turn()
            && let Some(queue) = self.state.admission.get()
        {
            queue.changed.notify_waiters();
        }
    }
}

impl LockShard {
    pub fn new(shard_id: usize) -> Self {
        Self::with_runtime(shard_id, LockRuntime::default())
    }

    pub(crate) fn with_runtime(shard_id: usize, runtime: LockRuntime) -> Self {
        let object_pool = ObjectStatePool::with_runtime(runtime.clone());
        Self {
            objects: RwLock::new(HashMap::new()),
            object_pool,
            metrics: ShardMetrics::new(),
            _shard_id: shard_id,
            active_guards: parking_lot::Mutex::new(HashMap::new()),
            runtime,
            #[cfg(feature = "dst")]
            dst_guard_id_counter: AtomicU64::new(1),
        }
    }

    /// Create a shard bound to an explicit deterministic simulation clock.
    #[cfg(feature = "dst")]
    pub fn with_dst_clock(shard_id: usize, clock: crate::sys::DstLockClock) -> Self {
        Self::with_runtime(shard_id, LockRuntime::from_dst(clock))
    }

    #[cfg(feature = "dst")]
    pub(crate) fn next_dst_guard_id(&self) -> Option<u64> {
        self.runtime
            .is_dst()
            .then(|| self.dst_guard_id_counter.fetch_add(1, Ordering::Relaxed))
    }

    /// Acquire lock with fast path optimization
    pub async fn acquire_lock(&self, request: &ObjectLockRequest) -> Result<(), LockResult> {
        self.acquire_lock_with_contended(request, None).await.map(|_| ())
    }

    pub(super) async fn acquire_guard(
        self: &Arc<Self>,
        request: ObjectLockRequest,
        batch_fast_path: bool,
    ) -> Result<FastLockGuard, LockResult> {
        let id = FastLockGuard::next_id(self);
        let contended = if batch_fast_path && self.try_fast_path_only_with_guard(&request, Some(id)) {
            false
        } else {
            self.acquire_lock_with_contended(&request, Some(id)).await?
        };
        Ok(FastLockGuard::new_registered(
            request.key,
            request.mode,
            request.owner,
            self.clone(),
            id,
            contended,
        ))
    }

    /// Acquire lock and report whether acquisition waited behind contention.
    async fn acquire_lock_with_contended(&self, request: &ObjectLockRequest, guard_id: Option<u64>) -> Result<bool, LockResult> {
        if publication::applies(&request.key) {
            return self
                .acquire_queued(request, guard_id, self.runtime.now_instant(), request.acquire_timeout)
                .await;
        }

        // Try fast path first without sampling Instant::now()
        if let Some(_state) = self.try_fast_path(request, guard_id) {
            self.metrics.record_fast_path_success();
            return Ok(false);
        }

        let started = self.runtime.now_instant();
        let budget = self.calculate_adaptive_timeout(request);
        match request.mode {
            LockMode::Exclusive => self.acquire_queued(request, guard_id, started, budget).await,
            LockMode::Shared => self
                .acquire_read_slow_path(request, guard_id, started, budget)
                .await
                .map(|()| true),
        }
    }

    fn admission_ticket(&self, request: &ObjectLockRequest) -> Option<AdmissionTicket> {
        let mut objects = self.objects.write();
        let state = objects
            .entry(request.key.clone())
            .or_insert_with(|| Arc::new(*self.object_pool.acquire()))
            .clone();
        // Pin the entry against cleanup until the ticket owns its waiter count.
        let objects = parking_lot::RwLockWriteGuard::downgrade(objects);
        #[cfg(test)]
        test_pause(TestPausePoint::SlowLookup, &request.key);
        let ticket = AdmissionTicket::new(state, request.mode);
        drop(objects);
        ticket
    }

    fn try_acquire_ticket(&self, ticket: &AdmissionTicket, request: &ObjectLockRequest, guard_id: Option<u64>) -> bool {
        let _objects = self.objects.read();
        if !ticket.try_acquire(request) {
            return false;
        }
        self.register_acquired_guard(request, guard_id);
        true
    }

    async fn acquire_queued(
        &self,
        request: &ObjectLockRequest,
        guard_id: Option<u64>,
        started: LockInstant,
        budget: Duration,
    ) -> Result<bool, LockResult> {
        let Some(ticket) = self.admission_ticket(request) else {
            return Err(LockResult::Timeout);
        };
        let mut first_attempt = true;
        loop {
            // Register before checking so a release/cancellation cannot be lost
            // between the eligibility check and the notification wait.
            let notified = ticket.queue.changed.notified();
            let remaining = budget.saturating_sub(self.runtime.elapsed(started));
            if !first_attempt && remaining.is_zero() {
                self.metrics.record_timeout();
                return Err(LockResult::Timeout);
            }
            if self.try_acquire_ticket(&ticket, request, guard_id) {
                self.metrics.record_slow_path_success();
                return Ok(!first_attempt);
            }
            first_attempt = false;
            if remaining.is_zero() || self.runtime.timeout(remaining, notified).await.is_err() {
                self.metrics.record_timeout();
                return Err(LockResult::Timeout);
            }
        }
    }

    /// Try fast path only (without fallback to slow path)
    pub fn try_fast_path_only(&self, request: &ObjectLockRequest) -> bool {
        self.try_fast_path_only_with_guard(request, None)
    }

    fn try_fast_path_only_with_guard(&self, request: &ObjectLockRequest, guard_id: Option<u64>) -> bool {
        if publication::applies(&request.key) {
            // Batch acquisition must join the same queue, even for a no-wait
            // attempt. Dropping a failed ticket does not consume a queue turn.
            return self
                .admission_ticket(request)
                .is_some_and(|ticket| self.try_acquire_ticket(&ticket, request, guard_id));
        }
        // Early check to avoid unnecessary lock contention
        if let Some(state) = self.objects.read().get(&request.key)
            && !state.atomic_state.is_fast_path_available(request.mode)
        {
            return false;
        }
        // Count the acquisition like `acquire_lock` does: batch callers use
        // this path for every uncontended key, and the metric promises the
        // total of successful acquisitions.
        if self.try_fast_path(request, guard_id).is_some() {
            self.metrics.record_fast_path_success();
            true
        } else {
            false
        }
    }

    /// Try fast path lock acquisition (lock-free when possible)
    fn try_fast_path(&self, request: &ObjectLockRequest, guard_id: Option<u64>) -> Option<Arc<ObjectLockState>> {
        // First try to get existing state without write lock
        {
            let objects = self.objects.read();
            if let Some(state) = objects.get(&request.key) {
                let state = state.clone();

                #[cfg(test)]
                test_pause(TestPausePoint::FastExisting, &request.key);

                // Try atomic acquisition
                let success = match request.mode {
                    LockMode::Shared => state.try_acquire_shared_fast(&request.owner, request.lock_timeout),
                    LockMode::Exclusive => state.try_acquire_unqueued_exclusive(&request.owner, request.lock_timeout),
                };
                if success {
                    self.register_acquired_guard(request, guard_id);
                    return Some(state);
                }
            }
        }

        // If object doesn't exist and we're requesting exclusive lock,
        // try to create and acquire atomically
        if request.mode == LockMode::Exclusive {
            #[cfg(test)]
            test_pause(TestPausePoint::BeforeFastWrite, &request.key);
            let mut objects = self.objects.write();

            // Double-check after acquiring write lock
            if let Some(state) = objects.get(&request.key) {
                let state = state.clone();
                let _objects = parking_lot::RwLockWriteGuard::downgrade(objects);

                #[cfg(test)]
                test_pause(TestPausePoint::FastWriteExisting, &request.key);

                let acquired = state.try_acquire_unqueued_exclusive(&request.owner, request.lock_timeout);
                if acquired {
                    self.register_acquired_guard(request, guard_id);
                    return Some(state);
                }
            } else {
                // Create new state from pool and acquire immediately
                let state_box = self.object_pool.acquire();
                let state = Arc::new(*state_box);
                if state.try_acquire_unqueued_exclusive(&request.owner, request.lock_timeout) {
                    objects.insert(request.key.clone(), state.clone());
                    self.register_acquired_guard(request, guard_id);
                    return Some(state);
                }
            }
        }

        None
    }

    /// Ordinary readers retain writer preference and the pooled notification path.
    async fn acquire_read_slow_path(
        &self,
        request: &ObjectLockRequest,
        guard_id: Option<u64>,
        started: LockInstant,
        budget: Duration,
    ) -> Result<(), LockResult> {
        let deadline = started.checked_add(budget).unwrap_or(started);

        let mut retry_count = 0u32;
        const MAX_RETRIES: u32 = 10;
        // Upper bound for a single notification wait. The notification pool is
        // shared process-wide (a fixed set of `Notify` slots hashed by lock), so a
        // wakeup meant for this lock can be consumed by a waiter of a different
        // lock that hashes to the same slot, and this lock's waiter would then
        // sleep until the full deadline. Capping each wait turns that lost-wakeup
        // into bounded re-polling: on cap elapse we loop and re-`try_acquire`,
        // only returning `Timeout` once the real deadline passes. The notification
        // still delivers prompt wakeups in the common (no-collision) case.
        const NOTIFY_WAIT_CAP: Duration = Duration::from_millis(50);

        loop {
            // Keep the state in the map until its acquisition attempt completes.
            let (state, success) = {
                let mut objects = self.objects.write();
                let state = match objects.get(&request.key) {
                    Some(state) => state.clone(),
                    None => {
                        let state_box = self.object_pool.acquire();
                        let state = Arc::new(*state_box);
                        objects.insert(request.key.clone(), state.clone());
                        state
                    }
                };
                let objects = parking_lot::RwLockWriteGuard::downgrade(objects);

                #[cfg(test)]
                test_pause(TestPausePoint::SlowLookup, &request.key);
                let success = state.try_acquire_shared_fast(&request.owner, request.lock_timeout);
                if success {
                    self.register_acquired_guard(request, guard_id);
                }
                drop(objects);
                (state, success)
            };

            if success {
                self.metrics.record_slow_path_success();
                return Ok(());
            }

            // Check timeout
            let now = self.runtime.now_instant();
            if now >= deadline {
                self.metrics.record_timeout();
                return Err(LockResult::Timeout);
            }

            // Use intelligent wait strategy: mix of notification wait and exponential backoff
            let remaining = deadline.saturating_duration_since(now);

            if retry_count < MAX_RETRIES && remaining > Duration::from_millis(10) {
                // Wait for a release during early backoff, with a cap in case
                // another key consumes the pooled notification.
                let backoff_ms = std::cmp::min(10 << retry_count, 100); // 10ms, 20ms, 40ms, 80ms, 100ms max
                let backoff_duration = Duration::from_millis(backoff_ms);

                if backoff_duration < remaining {
                    let _reader = WaitingReader::new(&state);
                    if self
                        .runtime
                        .timeout(
                            backoff_duration,
                            state
                                .optimized_notify
                                .wait_for_read_unless(|| self.try_fast_path(request, guard_id).is_some()),
                        )
                        .await
                        .unwrap_or(false)
                    {
                        self.metrics.record_slow_path_success();
                        return Ok(());
                    }
                    retry_count += 1;
                    continue;
                }
            }

            // If we've exhausted quick retries or have little time left, use a
            // notification wait, but bounded by NOTIFY_WAIT_CAP so a lost/stolen
            // wakeup cannot strand this waiter until the deadline.
            let wait = remaining.min(NOTIFY_WAIT_CAP);
            let _reader = WaitingReader::new(&state);
            // A capped wait only re-polls. The request deadline above decides timeout.
            if self
                .runtime
                .timeout(
                    wait,
                    state
                        .optimized_notify
                        .wait_for_read_unless(|| self.try_fast_path(request, guard_id).is_some()),
                )
                .await
                .unwrap_or(false)
            {
                self.metrics.record_slow_path_success();
                return Ok(());
            }
            retry_count += 1;
        }
    }

    /// Release a hold acquired through the raw shard API.
    pub fn release_lock(&self, key: &ObjectKey, owner: &Arc<str>, mode: LockMode) -> bool {
        self.release_unregistered_lock(key, owner, mode, None)
    }

    fn release_unregistered_lock(&self, key: &ObjectKey, owner: &Arc<str>, mode: LockMode, guard_id: Option<u64>) -> bool {
        let should_cleanup;
        let result;

        {
            // Freeze new guard registration while distinguishing raw and keyed holds.
            let objects = self.objects.write();
            if let Some(state) = objects.get(key) {
                {
                    let mut guards = self.active_guards.lock();
                    let registered_count = guards
                        .values()
                        .flatten()
                        .filter(|info| info.matches(key, mode, owner))
                        .count();
                    if registered_count != 0 {
                        let held_count = match mode {
                            LockMode::Exclusive => 1,
                            LockMode::Shared => state
                                .shared_owners
                                .read()
                                .iter()
                                .find(|entry| &entry.owner == owner)
                                .map_or(0, |entry| entry.count as usize),
                        };
                        if held_count <= registered_count {
                            return false;
                        }
                    }
                    if let Some(guard_id) = guard_id {
                        if !matches!(guards.get(&guard_id), Some(None)) {
                            return false;
                        }
                        guards.remove(&guard_id);
                    }
                }
                result = match mode {
                    LockMode::Shared => state.release_shared(owner),
                    LockMode::Exclusive => state.release_exclusive(owner),
                };

                if result {
                    self.metrics.record_release();

                    // Check if cleanup is needed
                    should_cleanup = !state.is_locked() && !state.atomic_state.has_waiters();
                } else {
                    should_cleanup = false;
                    // Additional diagnostics for release failures
                    let current_mode = state.current_mode();
                    let is_locked = state.is_locked();
                    let has_waiters = state.atomic_state.has_waiters();

                    tracing::debug!(
                        "Lock release failed in shard: key={}, owner={}, mode={:?}, current_mode={:?}, is_locked={}, has_waiters={}",
                        key,
                        owner,
                        mode,
                        current_mode,
                        is_locked,
                        has_waiters
                    );
                }
            } else {
                result = false;
                should_cleanup = false;
                tracing::debug!(
                    "Lock release failed - key not found in shard: key={}, owner={}, mode={:?}",
                    key,
                    owner,
                    mode
                );
            }
        }

        // Perform cleanup outside of the map lock
        if should_cleanup {
            self.schedule_cleanup(key.clone());
        }

        result
    }

    /// Release lock with guard ID tracking for double-release prevention
    pub fn release_lock_with_guard(&self, key: &ObjectKey, owner: &Arc<str>, mode: LockMode, guard_id: u64) -> bool {
        let should_cleanup;
        let result;
        {
            let objects = self.objects.read();
            let Some(state) = objects.get(key) else {
                return false;
            };
            {
                let mut guards = self.active_guards.lock();
                match guards.get(&guard_id) {
                    Some(Some(info)) if info.matches(key, mode, owner) => {
                        if let Some(signal) = &info.loss_signal {
                            signal.mark_lost();
                        }
                    }
                    Some(None) => {
                        drop(guards);
                        drop(objects);
                        return self.release_unregistered_lock(key, owner, mode, Some(guard_id));
                    }
                    _ => return false,
                }
                guards.remove(&guard_id);
            }
            result = match mode {
                LockMode::Shared => state.release_shared(owner),
                LockMode::Exclusive => state.release_exclusive(owner),
            };
            if result {
                self.metrics.record_release();
            }
            should_cleanup = result && !state.is_locked() && !state.atomic_state.has_waiters();
        }

        if should_cleanup {
            self.schedule_cleanup(key.clone());
        }

        result
    }

    /// Register a guard to prevent premature cleanup
    pub fn register_guard(&self, guard_id: u64) {
        self.active_guards.lock().entry(guard_id).or_insert(None);
    }

    fn register_acquired_guard(&self, request: &ObjectLockRequest, guard_id: Option<u64>) {
        if let Some(guard_id) = guard_id {
            #[cfg(test)]
            test_pause(TestPausePoint::BeforeGuardRegistration, &request.key);
            self.active_guards.lock().insert(
                guard_id,
                Some(ActiveGuardInfo {
                    key: request.key.clone(),
                    mode: request.mode,
                    owner: request.owner.clone(),
                    loss_signal: None,
                }),
            );
            record_lock_held_acquire(request.mode);
        }
    }

    pub(super) fn holds_registered_guard(&self, guard_id: u64, key: &ObjectKey, mode: LockMode, owner: &Arc<str>) -> bool {
        self.active_guards
            .lock()
            .get(&guard_id)
            .and_then(Option::as_ref)
            .is_some_and(|info| info.matches(key, mode, owner))
    }

    pub(super) fn guard_loss_signal(
        &self,
        guard_id: u64,
        key: &ObjectKey,
        mode: LockMode,
        owner: &Arc<str>,
    ) -> Arc<LockLostSignal> {
        // Signal registration and grant revocation share the same mutex. A
        // subscriber sees either the registered signal or an already lost one.
        let mut guards = self.active_guards.lock();
        if let Some(Some(info)) = guards.get_mut(&guard_id)
            && info.matches(key, mode, owner)
        {
            return Arc::clone(info.loss_signal.get_or_insert_with(|| Arc::new(LockLostSignal::default())));
        }
        drop(guards);
        let signal = Arc::new(LockLostSignal::default());
        signal.mark_lost();
        signal
    }

    /// Unregister a raw shard guard.
    pub fn unregister_guard(&self, guard_id: u64) {
        let mut guards = self.active_guards.lock();
        if matches!(guards.get(&guard_id), Some(None)) {
            guards.remove(&guard_id);
        }
    }

    /// Get count of active guards (for testing)
    #[cfg(test)]
    pub fn active_guard_count(&self) -> usize {
        let guards = self.active_guards.lock();
        guards.len()
    }

    /// Check if a guard is active (for testing)
    #[cfg(test)]
    pub fn is_guard_active(&self, guard_id: u64) -> bool {
        let guards = self.active_guards.lock();
        guards.contains_key(&guard_id)
    }

    /// Calculate adaptive timeout based on current system load and request priority
    fn calculate_adaptive_timeout(&self, request: &ObjectLockRequest) -> Duration {
        let base_timeout = request.acquire_timeout;

        // Get current shard load metrics
        let lock_count = {
            let objects = self.objects.read();
            objects.len()
        };

        let active_guard_count = {
            let guards = self.active_guards.lock();
            guards.len()
        };

        // Calculate load factor with more generous thresholds for database workloads
        let total_load = (lock_count + active_guard_count) as f64;
        let load_factor = total_load / 500.0; // Lowered threshold for faster scaling

        // More aggressive priority multipliers for database scenarios
        let priority_multiplier = match request.priority {
            crate::fast_lock::types::LockPriority::Critical => 3.0, // Increased
            crate::fast_lock::types::LockPriority::High => 2.0,     // Increased
            crate::fast_lock::types::LockPriority::Normal => 1.2,   // Slightly increased base
            crate::fast_lock::types::LockPriority::Low => 0.9,
        };

        // More generous load-based scaling
        let load_multiplier = if load_factor > 2.0 {
            // Very high load: drastically extend timeout
            1.0 + (load_factor * 2.0)
        } else if load_factor > 1.0 {
            // High load: significantly extend timeout
            1.0 + (load_factor * 1.8)
        } else if load_factor > 0.3 {
            // Medium load: moderately extend timeout
            1.0 + (load_factor * 1.2)
        } else {
            // Low load: still give some buffer
            1.1
        };

        let total_multiplier = priority_multiplier * load_multiplier;
        let adaptive_timeout_secs =
            (base_timeout.as_secs_f64() * total_multiplier).min(crate::fast_lock::MAX_ACQUIRE_TIMEOUT.as_secs_f64());

        // Keep the caller-provided and global acquire timeouts as hard deadlines.
        let min_timeout_secs = base_timeout.as_secs_f64() * 0.8;
        let adaptive_timeout = Duration::from_secs_f64(adaptive_timeout_secs.max(min_timeout_secs));
        adaptive_timeout.min(base_timeout.min(crate::fast_lock::MAX_ACQUIRE_TIMEOUT))
    }

    /// Batch acquire locks with ordering to prevent deadlocks
    pub async fn acquire_locks_batch(
        &self,
        mut requests: Vec<ObjectLockRequest>,
        all_or_nothing: bool,
    ) -> Result<Vec<ObjectKey>, Vec<(ObjectKey, LockResult)>> {
        // Sort requests by key to prevent deadlocks
        requests.sort_by(|a, b| a.key.cmp(&b.key));

        let mut acquired = Vec::new();
        let mut failed = Vec::new();

        for request in requests {
            match self.acquire_lock(&request).await {
                Ok(()) => acquired.push((request.key.clone(), request.mode, request.owner.clone())),
                Err(err) => {
                    failed.push((request.key, err));

                    if all_or_nothing {
                        // Release all acquired locks using their correct owner and mode
                        let mut cleanup_failures = 0;
                        for (key, mode, owner) in &acquired {
                            if !self.release_lock(key, owner, *mode) {
                                cleanup_failures += 1;
                                tracing::warn!(
                                    "Failed to release lock during batch cleanup in shard: bucket={}, object={}",
                                    key.bucket,
                                    key.object
                                );
                            }
                        }

                        if cleanup_failures > 0 {
                            tracing::error!("Shard batch lock cleanup had {} failures", cleanup_failures);
                        }

                        return Err(failed);
                    }
                }
            }
        }

        if failed.is_empty() {
            Ok(acquired.into_iter().map(|(key, _, _)| key).collect())
        } else {
            Err(failed)
        }
    }

    /// Get lock information for monitoring
    pub fn get_lock_info(&self, key: &ObjectKey) -> Option<crate::fast_lock::types::ObjectLockInfo> {
        let objects = self.objects.read();
        if let Some(state) = objects.get(key)
            && let Some(mode) = state.current_mode()
        {
            let (owner, acquired_at, lock_timeout) = match mode {
                LockMode::Exclusive => {
                    let current_owner = state.current_owner.read();
                    let info = current_owner.clone()?;
                    (info.owner, info.acquired_at, info.lock_timeout)
                }
                LockMode::Shared => {
                    let shared_owners = state.shared_owners.read();
                    let entry = shared_owners.first()?.clone();
                    (entry.owner, entry.acquired_at, entry.lock_timeout)
                }
            };

            let priority = *state.priority.read();

            let expires_at = acquired_at
                .checked_add(lock_timeout)
                .unwrap_or_else(|| acquired_at + crate::fast_lock::DEFAULT_LOCK_TIMEOUT);

            return Some(crate::fast_lock::types::ObjectLockInfo {
                key: key.clone(),
                mode,
                owner,
                acquired_at,
                expires_at,
                priority,
            });
        }
        None
    }

    /// Enumerate every currently held lock in this shard.
    ///
    /// Exclusive locks yield a single entry; shared locks yield one entry per
    /// distinct owner so administrative "top locks" views can attribute every
    /// holder. Entries for objects that are tracked but not currently locked
    /// (e.g. pooled-but-idle state) are skipped.
    pub fn list_locks(&self) -> Vec<crate::fast_lock::types::ObjectLockInfo> {
        self.list_locks_with_holder_counts()
            .into_iter()
            .map(|(info, _)| info)
            .collect()
    }

    pub(crate) fn list_locks_with_holder_counts(&self) -> Vec<(crate::fast_lock::types::ObjectLockInfo, u32)> {
        Self::holder_counts(&self.objects.read())
    }

    fn holder_counts(objects: &HashMap<ObjectKey, Arc<ObjectLockState>>) -> Vec<(crate::fast_lock::types::ObjectLockInfo, u32)> {
        let mut infos = Vec::new();
        for (key, state) in objects {
            let Some(mode) = state.current_mode() else {
                continue;
            };
            let priority = *state.priority.read();
            match mode {
                LockMode::Exclusive => {
                    if let Some(info) = state.current_owner.read().clone() {
                        let expires_at = info
                            .acquired_at
                            .checked_add(info.lock_timeout)
                            .unwrap_or_else(|| info.acquired_at + crate::fast_lock::DEFAULT_LOCK_TIMEOUT);
                        infos.push((
                            crate::fast_lock::types::ObjectLockInfo {
                                key: key.clone(),
                                mode,
                                owner: info.owner,
                                acquired_at: info.acquired_at,
                                expires_at,
                                priority,
                            },
                            1,
                        ));
                    }
                }
                LockMode::Shared => {
                    for entry in state.shared_owners.read().iter() {
                        let expires_at = entry
                            .acquired_at
                            .checked_add(entry.lock_timeout)
                            .unwrap_or_else(|| entry.acquired_at + crate::fast_lock::DEFAULT_LOCK_TIMEOUT);
                        infos.push((
                            crate::fast_lock::types::ObjectLockInfo {
                                key: key.clone(),
                                mode,
                                owner: entry.owner.clone(),
                                acquired_at: entry.acquired_at,
                                expires_at,
                                priority,
                            },
                            entry.count,
                        ));
                    }
                }
            }
        }
        infos
    }

    pub(crate) fn list_locks_with_holder_generations(
        &self,
    ) -> Vec<(crate::fast_lock::types::ObjectLockInfo, u32, Option<Vec<u64>>)> {
        // A release followed by a same-owner acquisition can preserve the
        // count. Sample state and registrations under the same shard fence.
        let objects = self.objects.write();
        if objects.is_empty() {
            return Vec::new();
        }
        let infos = Self::holder_counts(&objects);
        let guards = self.active_guards.lock();
        let mut guard_ids_by_holder: HashMap<GuardHolderKey, Vec<u64>> = HashMap::with_capacity(guards.len());
        for (&guard_id, guard) in guards
            .iter()
            .filter_map(|(guard_id, guard)| guard.as_ref().map(|guard| (guard_id, guard)))
        {
            let key = GuardHolderKey {
                key: guard.key.clone(),
                mode: guard.mode,
                owner: guard.owner.clone(),
            };
            guard_ids_by_holder
                .entry(key)
                .and_modify(|guard_ids| guard_ids.push(guard_id))
                .or_insert_with(|| vec![guard_id]);
        }
        drop(guards);
        drop(objects);
        for guard_ids in guard_ids_by_holder.values_mut() {
            guard_ids.sort_unstable();
        }

        infos
            .into_iter()
            .map(|(info, holder_count)| {
                let key = GuardHolderKey {
                    key: info.key.clone(),
                    mode: info.mode,
                    owner: info.owner.clone(),
                };
                let generation = guard_ids_by_holder
                    .remove(&key)
                    .filter(|guard_ids| u32::try_from(guard_ids.len()).ok() == Some(holder_count));
                (info, holder_count, generation)
            })
            .collect()
    }

    pub(super) fn force_release_holder(&self, holder: &crate::fast_lock::types::ObjectLockInfo, generation: &[u64]) -> bool {
        if generation.is_empty() || !generation.windows(2).all(|pair| pair[0] < pair[1]) {
            return false;
        }
        {
            // All grants and releases take the objects lock before touching
            // registrations. Compare and revoke under one exclusive fence.
            let objects = self.objects.write();
            let Some(state) = objects.get(&holder.key) else {
                return false;
            };
            let count = match holder.mode {
                LockMode::Exclusive => u32::from(
                    state
                        .current_owner
                        .read()
                        .as_ref()
                        .is_some_and(|info| info.owner == holder.owner),
                ),
                LockMode::Shared => state
                    .shared_owners
                    .read()
                    .iter()
                    .find(|entry| entry.owner == holder.owner)
                    .map_or(0, |entry| entry.count),
            };
            if state.current_mode() != Some(holder.mode) || u32::try_from(generation.len()).ok() != Some(count) {
                return false;
            }
            let mut guards = self.active_guards.lock();
            if !generation.iter().all(|id| {
                guards
                    .get(id)
                    .and_then(Option::as_ref)
                    .is_some_and(|info| info.matches(&holder.key, holder.mode, &holder.owner))
            }) {
                return false;
            }
            for id in generation {
                if let Some(Some(info)) = guards.remove(id)
                    && let Some(signal) = info.loss_signal
                {
                    signal.mark_lost();
                }
                record_lock_held_release(holder.mode);
            }
            drop(guards);
            for _ in 0..count {
                let released = match holder.mode {
                    LockMode::Exclusive => state.release_exclusive(&holder.owner),
                    LockMode::Shared => state.release_shared(&holder.owner),
                };
                if !released {
                    return false;
                }
                self.metrics.record_release();
            }
        }
        self.schedule_cleanup(holder.key.clone());
        true
    }

    /// Force-release every holder of a lock on `key`, regardless of owner.
    ///
    /// Returns the number of owners that were released. Used by the admin
    /// force-unlock path to clear a stuck resource.
    pub fn force_release_all(&self, key: &ObjectKey) -> usize {
        let released = {
            // Exclude acquisition, registration and release for this interval.
            // This prevents a revoked guard from removing a successor with the
            // same owner string, including grants racing force-unlock.
            let objects = self.objects.write();
            let Some(state) = objects.get(key) else {
                return 0;
            };
            self.active_guards.lock().retain(|_, guard| {
                if let Some(info) = guard
                    && &info.key == key
                {
                    if let Some(signal) = &info.loss_signal {
                        signal.mark_lost();
                    }
                    record_lock_held_release(info.mode);
                    return false;
                }
                true
            });

            let exclusive = state.current_owner.read().clone();
            let shared = state.shared_owners.read().clone();
            let mut released = 0;
            if let Some(info) = exclusive
                && state.release_exclusive(&info.owner)
            {
                self.metrics.record_release();
                released += 1;
            }
            for entry in shared {
                let mut released_owner = false;
                for _ in 0..entry.count {
                    if state.release_shared(&entry.owner) {
                        self.metrics.record_release();
                        released_owner = true;
                    }
                }
                released += usize::from(released_owner);
            }
            released
        };

        if released > 0 {
            self.schedule_cleanup(key.clone());
        }
        released
    }

    /// Get current load factor of the shard
    pub fn current_load_factor(&self) -> f64 {
        let objects = self.objects.read();
        let total_locks = objects.len();
        if total_locks == 0 {
            return 0.0;
        }

        let active_locks = objects.values().filter(|state| state.is_locked()).count();
        active_locks as f64 / total_locks as f64
    }

    /// Get count of active locks
    pub fn active_lock_count(&self) -> usize {
        let objects = self.objects.read();
        objects.values().filter(|state| state.is_locked()).count()
    }

    pub(crate) fn current_lock_counts(&self, bucket: Option<&str>) -> (u64, u64) {
        self.objects
            .read()
            .iter()
            .filter(|(key, _)| bucket.is_none_or(|bucket| key.bucket.as_ref() == bucket))
            .map(|(_, state)| state.atomic_state.holder_and_waiter_counts())
            .fold((0, 0), |(holders, waiters), (state_holders, state_waiters)| {
                (holders.saturating_add(state_holders), waiters.saturating_add(state_waiters))
            })
    }

    /// Adaptive cleanup based on current load
    pub fn adaptive_cleanup(&self) -> usize {
        let current_load = self.current_load_factor();
        let lock_count = self.lock_count();
        let active_guard_count = self.active_guards.lock().len();

        // Be much more conservative if there are active guards or very high load
        if active_guard_count > 0 && current_load > 0.8 {
            tracing::debug!(
                "Skipping aggressive cleanup due to {} active guards and high load ({:.2})",
                active_guard_count,
                current_load
            );
            // Only clean very old entries when under high load with active guards
            return self.cleanup_expired_batch(3, 1_200_000); // 20 minutes, smaller batches
        }

        // Under extreme load, skip cleanup entirely to reduce contention
        if current_load > 1.5 && active_guard_count > 10 {
            tracing::debug!(
                "Skipping all cleanup due to extreme load ({:.2}) and {} active guards",
                current_load,
                active_guard_count
            );
            return 0;
        }

        // Dynamically adjust cleanup strategy based on load
        let cleanup_batch_size = match current_load {
            load if load > 0.9 => lock_count / 50, // Much smaller batches for high load
            load if load > 0.7 => lock_count / 20, // Smaller batches for medium load
            _ => lock_count / 10,                  // More conservative even for low load
        };

        // Use much longer timeouts to prevent premature cleanup
        let cleanup_threshold_millis = match current_load {
            load if load > 0.8 => 600_000, // 10 minutes for high load
            load if load > 0.5 => 300_000, // 5 minutes for medium load
            _ => 120_000,                  // 2 minutes for low load
        };

        self.cleanup_expired_batch_protected(cleanup_batch_size.max(5), cleanup_threshold_millis)
    }

    /// Cleanup expired and unused locks
    pub fn cleanup_expired(&self, max_idle_secs: u64) -> usize {
        let max_idle_millis = max_idle_secs * 1000;
        self.cleanup_expired_millis(max_idle_millis)
    }

    /// Cleanup expired and unused locks with millisecond precision
    pub fn cleanup_expired_millis(&self, max_idle_millis: u64) -> usize {
        let mut cleaned = 0;
        let now_millis = u64::try_from(
            self.runtime
                .now_system()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or(Duration::ZERO)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);

        let mut objects = self.objects.write();
        objects.retain(|_key, state| {
            if !state.is_locked() && !state.atomic_state.has_waiters() {
                let last_access_secs = state.atomic_state.last_accessed();
                let last_access_millis = last_access_secs * 1000; // Convert to millis
                let idle_time = now_millis.saturating_sub(last_access_millis);

                if idle_time > max_idle_millis {
                    cleaned += 1;
                    false // Remove this entry
                } else {
                    true // Keep this entry
                }
            } else {
                true // Keep locked or waited entries
            }
        });

        self.metrics.record_cleanup(cleaned);
        cleaned
    }

    /// Protected batch cleanup that respects active guards
    fn cleanup_expired_batch_protected(&self, max_batch_size: usize, cleanup_threshold_millis: u64) -> usize {
        let active_guards = self.active_guards.lock();
        let guard_count = active_guards.len();
        drop(active_guards); // Release lock early

        if guard_count > 0 {
            tracing::debug!("Cleanup with {} active guards, being conservative", guard_count);
        }

        self.cleanup_expired_batch(max_batch_size, cleanup_threshold_millis)
    }

    /// Batch cleanup with limited processing to avoid blocking
    fn cleanup_expired_batch(&self, max_batch_size: usize, cleanup_threshold_millis: u64) -> usize {
        let mut cleaned = 0;
        let now_millis = u64::try_from(
            self.runtime
                .now_system()
                .duration_since(SystemTime::UNIX_EPOCH)
                .unwrap_or(Duration::ZERO)
                .as_millis(),
        )
        .unwrap_or(u64::MAX);

        let mut objects = self.objects.write();
        let mut processed = 0;

        // Collect the keys to evict during the walk, then remove them afterward.
        // `retain` only exposes a shared `&Arc`, and cloning it keeps
        // `strong_count >= 2`, so `Arc::try_unwrap` on that clone can never
        // succeed. Removing the key after the walk hands back the owned `Arc`,
        // which can be unwrapped and recycled into the pool.
        let mut to_remove = Vec::new();
        objects.retain(|key, state| {
            if processed >= max_batch_size {
                return true; // Stop processing after batch limit
            }
            processed += 1;

            if !state.is_locked() && !state.atomic_state.has_waiters() {
                let last_access_millis = state.atomic_state.last_accessed() * 1000;
                let idle_time = now_millis.saturating_sub(last_access_millis);

                if idle_time > cleanup_threshold_millis {
                    to_remove.push(key.clone());
                    cleaned += 1;
                }
            }
            // Removal is deferred to the loop below so the owned `Arc` can be
            // recovered for recycling.
            true
        });

        // Evict the collected keys and recycle their states into the pool.
        // Removing the key yields the owned `Arc`; `try_unwrap` succeeds only
        // when this shard held the last reference, in which case the inner
        // state is reboxed and returned to the pool.
        for key in to_remove {
            if let Some(state) = objects.remove(&key)
                && let Ok(state) = Arc::try_unwrap(state)
            {
                self.object_pool.release(Box::new(state));
            }
        }

        self.metrics.record_cleanup(cleaned);
        cleaned
    }

    /// Get shard metrics
    pub fn metrics(&self) -> &ShardMetrics {
        &self.metrics
    }

    /// Get current lock count
    pub fn lock_count(&self) -> usize {
        self.objects.read().len()
    }

    /// Schedule background cleanup for a key
    fn schedule_cleanup(&self, key: ObjectKey) {
        // Don't immediately cleanup - let cleanup_expired handle it
        // This allows the cleanup test to work properly
        let _ = key; // Suppress unused variable warning
    }

    /// Get object pool statistics
    pub fn pool_stats(&self) -> (u64, u64, u64, usize) {
        self.object_pool.stats()
    }

    /// Get object pool hit rate
    pub fn pool_hit_rate(&self) -> f64 {
        self.object_pool.hit_rate()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fast_lock::types::{LockPriority, ObjectKey};
    use crate::fast_lock::{FastLockGuard, FastObjectLockManager};
    use std::time::Instant;

    fn install_pause(point: TestPausePoint, key: &ObjectKey) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (resume_tx, resume_rx) = std::sync::mpsc::channel();
        let previous = TEST_PAUSES.lock().insert(
            (point, key.clone()),
            TestPause {
                entered: entered_tx,
                resume: resume_rx,
            },
        );
        assert!(previous.is_none());
        (entered_rx, resume_tx)
    }

    fn test_manager() -> Arc<FastObjectLockManager> {
        // Construct outside a runtime so no background cleanup races the test.
        Arc::new(
            std::thread::spawn(|| {
                FastObjectLockManager::with_config(crate::fast_lock::types::LockConfig {
                    shard_count: 4,
                    ..Default::default()
                })
            })
            .join()
            .expect("manager construction"),
        )
    }

    fn start_acquisition(
        manager: &Arc<FastObjectLockManager>,
        request: ObjectLockRequest,
    ) -> tokio::task::JoinHandle<Result<FastLockGuard, LockResult>> {
        let manager = manager.clone();
        tokio::spawn(async move { manager.acquire_lock(request).await })
    }

    #[tokio::test]
    async fn raw_release_preserves_the_managed_hold_for_the_same_owner() {
        let manager = test_manager();
        let key = ObjectKey::new("bucket", "raw-and-managed-hold");
        let owner = Arc::<str>::from("owner");
        let shard = manager.get_shard(&key);
        let request = ObjectLockRequest::new_read(key.clone(), owner.clone());
        let unkeyed_id = u64::MAX;
        shard.acquire_lock(&request).await.expect("raw shared hold");
        shard.register_guard(unkeyed_id);
        let mut managed = manager.acquire_lock(request).await.expect("managed shared hold");

        shard.register_guard(managed.guard_id());
        shard.unregister_guard(managed.guard_id());
        assert!(!managed.is_released());
        assert!(shard.release_lock_with_guard(&key, &owner, LockMode::Shared, unkeyed_id));
        assert!(!shard.release_lock(&key, &owner, LockMode::Shared));
        assert!(managed.release());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn force_unlock_cannot_split_acquisition_and_guard_registration() {
        let manager = test_manager();
        let key = ObjectKey::new("bucket", "force-unlock-registration-race");
        let (entered, resume) = install_pause(TestPausePoint::BeforeGuardRegistration, &key);
        let pending = start_acquisition(&manager, ObjectLockRequest::new_write(key.clone(), "owner"));
        entered
            .recv_timeout(Duration::from_secs(5))
            .expect("before guard registration");

        let force_unlock_can_enter = manager.get_shard(&key).objects.try_write().is_some();
        resume.send(()).expect("resume acquisition");
        let old = pending.await.expect("acquisition task").expect("old guard");
        assert!(!force_unlock_can_enter);
        assert_eq!(manager.force_unlock(&key), 1);
        let mut successor = manager.acquire_write_lock(key, "owner").await.expect("successor guard");
        assert!(old.is_released());
        drop(old);
        assert!(successor.release());
    }

    async fn assert_cleanup_cannot_split_state(
        manager: Arc<FastObjectLockManager>,
        key: ObjectKey,
        entered: std::sync::mpsc::Receiver<()>,
        resume: std::sync::mpsc::Sender<()>,
        pending: tokio::task::JoinHandle<Result<FastLockGuard, LockResult>>,
        seed: Option<FastLockGuard>,
    ) {
        entered.recv_timeout(Duration::from_secs(5)).expect("state lookup");
        drop(seed);

        // Idle timestamps have one-second precision, while cleanup compares milliseconds.
        let initial_millis = SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis();
        while SystemTime::now().duration_since(SystemTime::UNIX_EPOCH).unwrap().as_millis() == initial_millis {
            std::thread::yield_now();
        }

        let can_write_map = manager.get_shard(&key).objects.try_write().is_some();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let mut cleanup = {
            let manager = manager.clone();
            let key = key.clone();
            tokio::task::spawn_blocking(move || {
                started_tx.send(()).expect("cleanup start receiver");
                manager.get_shard(&key).cleanup_expired_millis(0)
            })
        };
        started_rx.recv_timeout(Duration::from_secs(5)).expect("cleanup started");
        if can_write_map {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), &mut cleanup)
                    .await
                    .expect("cleanup completed")
                    .expect("cleanup task"),
                1
            );
            let successor = manager
                .acquire_write_lock(key.clone(), "second")
                .await
                .expect("successor should acquire after cleanup");
            resume.send(()).expect("resume acquisition");
            let result = tokio::time::timeout(Duration::from_secs(5), pending)
                .await
                .expect("acquisition completed")
                .expect("acquisition task");
            assert!(result.is_err(), "a removed state must not grant a conflicting lock");
            drop(successor);
        } else {
            resume.send(()).expect("resume acquisition");
            let first = tokio::time::timeout(Duration::from_secs(5), pending)
                .await
                .expect("acquisition completed")
                .expect("acquisition task")
                .expect("first acquisition");
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(5), cleanup)
                    .await
                    .expect("cleanup completed")
                    .expect("cleanup task"),
                0
            );
            let second = ObjectLockRequest::new_write(key.clone(), "second").with_acquire_timeout(Duration::from_millis(100));
            assert!(
                manager.acquire_lock(second).await.is_err(),
                "conflicting locks must remain mutually exclusive"
            );
            drop(first);
            let successor = manager
                .acquire_write_lock(key, "second")
                .await
                .expect("successor after release");
            drop(successor);
        }
        manager.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cleanup_during_fast_existing_state_acquisition() {
        let manager = test_manager();
        let key = ObjectKey::new("bucket", "fast-existing-cleanup");
        drop(manager.acquire_write_lock(key.clone(), "seed").await.expect("seed"));
        let (entered, resume) = install_pause(TestPausePoint::FastExisting, &key);
        let pending = start_acquisition(&manager, ObjectLockRequest::new_write(key.clone(), "first"));
        assert_cleanup_cannot_split_state(manager, key, entered, resume, pending, None).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cleanup_during_fast_write_recheck_acquisition() {
        let manager = test_manager();
        let key = ObjectKey::new("bucket", "fast-recheck-cleanup");
        let (first_entered, first_resume) = install_pause(TestPausePoint::BeforeFastWrite, &key);
        let pending = start_acquisition(&manager, ObjectLockRequest::new_write(key.clone(), "first"));
        first_entered
            .recv_timeout(Duration::from_secs(5))
            .expect("before write recheck");
        drop(manager.acquire_write_lock(key.clone(), "seed").await.expect("seed"));
        let (entered, resume) = install_pause(TestPausePoint::FastWriteExisting, &key);
        first_resume.send(()).expect("resume before write recheck");
        assert_cleanup_cannot_split_state(manager, key, entered, resume, pending, None).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cleanup_during_slow_existing_state_acquisition() {
        let manager = test_manager();
        let key = ObjectKey::new("bucket", "slow-existing-cleanup");
        let seed = manager.acquire_write_lock(key.clone(), "seed").await.expect("seed");
        let (entered, resume) = install_pause(TestPausePoint::SlowLookup, &key);
        let pending = start_acquisition(&manager, ObjectLockRequest::new_write(key.clone(), "first"));
        assert_cleanup_cannot_split_state(manager, key, entered, resume, pending, Some(seed)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_cleanup_during_slow_new_state_acquisition() {
        let manager = test_manager();
        let key = ObjectKey::new("bucket", "slow-new-cleanup");
        let (entered, resume) = install_pause(TestPausePoint::SlowLookup, &key);
        let pending = start_acquisition(&manager, ObjectLockRequest::new_read(key.clone(), "first"));
        assert_cleanup_cannot_split_state(manager, key, entered, resume, pending, None).await;
    }

    #[tokio::test]
    async fn test_cleanup_keeps_new_fast_state_while_held() {
        let manager = test_manager();
        let key = ObjectKey::new("bucket", "fast-new-cleanup");
        let first = manager
            .acquire_write_lock(key.clone(), "first")
            .await
            .expect("first acquisition");
        assert_eq!(manager.get_shard(&key).cleanup_expired_millis(0), 0);
        let second = ObjectLockRequest::new_write(key.clone(), "second").with_acquire_timeout(Duration::from_millis(100));
        assert!(manager.acquire_lock(second).await.is_err());
        drop(first);
        drop(
            manager
                .acquire_write_lock(key, "second")
                .await
                .expect("successor after release"),
        );
        manager.shutdown().await;
    }

    #[tokio::test]
    async fn test_shard_fast_path() {
        let shard = LockShard::new(0);
        let key = ObjectKey::new("bucket", "object");
        let owner: Arc<str> = Arc::from("owner");

        let request = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner: owner.clone(),
            acquire_timeout: Duration::from_secs(1),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        // Should succeed via fast path
        assert!(shard.acquire_lock(&request).await.is_ok());
        assert!(shard.release_lock(&key, &owner, LockMode::Exclusive));
    }

    #[tokio::test]
    async fn test_shard_contention() {
        let shard = Arc::new(LockShard::new(0));
        let key = ObjectKey::new("bucket", "object");

        let owner1: Arc<str> = Arc::from("owner1");
        let owner2: Arc<str> = Arc::from("owner2");

        let request1 = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner: owner1.clone(),
            acquire_timeout: Duration::from_secs(1),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        let request2 = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner: owner2.clone(),
            acquire_timeout: Duration::from_millis(100),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        // First lock should succeed
        assert!(shard.acquire_lock(&request1).await.is_ok());

        // Second lock should timeout
        assert!(matches!(shard.acquire_lock(&request2).await, Err(LockResult::Timeout)));

        // Release first lock
        assert!(shard.release_lock(&key, &owner1, LockMode::Exclusive));
    }

    // Regression for the waiter-preserving early retry (rustfs#5657).
    //
    // The early retries used a bare `sleep`, which subscribes to nothing.
    // `notify_writer`/`notify_readers` are gated on the waiter counters, so a
    // sleeping waiter is invisible to every release: the lock sits free while
    // each loser sleeps out its full 10/20/40/80/100ms rung, and under N-writer
    // same-key contention that ladder — not the hold — is what the wait costs.
    // Registration is what lets a release reach the waiter at all; the wakeup
    // itself is covered by `write_lock_waiter_is_not_stranded_by_missed_wakeup`.
    //
    // MAX_RETRIES rungs total ~750ms, so the window sampled here sits entirely
    // inside the early-retry phase, where a sleeping waiter registers nowhere.
    //
    // Wakeup *latency* is deliberately not asserted: NOTIFY_POOL is a global of
    // 128 `Notify`s shared by every lock in the process, so a waiter in another
    // concurrently-running test can consume this one's `notify_one` and push it
    // out to the end of its rung. That is the same stolen wakeup NOTIFY_WAIT_CAP
    // exists to bound, and it makes any latency budget flaky in-suite.
    #[tokio::test(flavor = "multi_thread")]
    async fn early_retry_registers_as_waiter() {
        let shard = Arc::new(LockShard::new(0));
        let key = ObjectKey::new("bucket", "object");
        let holder: Arc<str> = Arc::from("holder");
        let waiter: Arc<str> = Arc::from("waiter");

        let request = |owner: Arc<str>| ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner,
            acquire_timeout: Duration::from_secs(5),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        assert!(shard.acquire_lock(&request(holder.clone())).await.is_ok());

        let waiter_shard = shard.clone();
        let waiter_request = request(waiter.clone());
        let waiter_task = tokio::spawn(async move { waiter_shard.acquire_lock(&waiter_request).await });

        let sample_until = Instant::now() + Duration::from_millis(200);
        let mut registered = false;
        while !registered && Instant::now() < sample_until {
            registered = shard
                .objects
                .read()
                .get(&key)
                .is_some_and(|state| state.atomic_state.writers_waiting_count() > 0);
            tokio::time::sleep(Duration::from_millis(1)).await;
        }

        assert!(
            registered,
            "a waiter in the early-retry backoff must be registered in the writer waiter count, \
             otherwise releases cannot reach it"
        );

        assert!(shard.release_lock(&key, &holder, LockMode::Exclusive));
        waiter_task
            .await
            .expect("waiter task should not panic")
            .expect("waiter must acquire once the holder releases");
    }

    #[test]
    fn test_adaptive_timeout_does_not_exceed_request_acquire_timeout() {
        let shard = LockShard::new(0);
        let key = ObjectKey::new("bucket", "object");
        let owner: Arc<str> = Arc::from("owner");
        let acquire_timeout = Duration::from_millis(500);

        for priority in [LockPriority::Normal, LockPriority::High, LockPriority::Critical] {
            let request = ObjectLockRequest {
                key: key.clone(),
                mode: LockMode::Exclusive,
                owner: owner.clone(),
                acquire_timeout,
                lock_timeout: Duration::from_secs(30),
                priority,
            };

            assert_eq!(
                shard.calculate_adaptive_timeout(&request),
                acquire_timeout,
                "adaptive timeout must not extend the requested acquire timeout for {priority:?} priority"
            );
        }
    }

    #[test]
    fn test_adaptive_timeout_does_not_exceed_global_max_acquire_timeout() {
        let shard = LockShard::new(0);
        let request = ObjectLockRequest {
            key: ObjectKey::new("bucket", "object"),
            mode: LockMode::Exclusive,
            owner: Arc::from("owner"),
            acquire_timeout: crate::fast_lock::MAX_ACQUIRE_TIMEOUT + Duration::from_secs(60),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Critical,
        };

        assert_eq!(
            shard.calculate_adaptive_timeout(&request),
            crate::fast_lock::MAX_ACQUIRE_TIMEOUT,
            "adaptive timeout must not extend the global max acquire timeout"
        );
    }

    #[tokio::test]
    async fn test_batch_operations() {
        let shard = LockShard::new(0);
        let owner: Arc<str> = Arc::from("owner");

        let requests = vec![
            ObjectLockRequest {
                key: ObjectKey::new("bucket", "obj1"),
                mode: LockMode::Exclusive,
                owner: owner.clone(),
                acquire_timeout: Duration::from_secs(1),
                lock_timeout: Duration::from_secs(30),
                priority: LockPriority::Normal,
            },
            ObjectLockRequest {
                key: ObjectKey::new("bucket", "obj2"),
                mode: LockMode::Shared,
                owner: owner.clone(),
                acquire_timeout: Duration::from_secs(1),
                lock_timeout: Duration::from_secs(30),
                priority: LockPriority::Normal,
            },
        ];

        let result = shard.acquire_locks_batch(requests, true).await;
        assert!(result.is_ok());

        let acquired = result.unwrap();
        assert_eq!(acquired.len(), 2);
    }

    #[tokio::test]
    async fn test_batch_lock_cleanup_safety() {
        let shard = LockShard::new(0);

        // First acquire a lock that will block the batch operation
        let blocking_request = ObjectLockRequest::new_write(ObjectKey::new("bucket", "obj1"), "blocking_owner")
            .with_acquire_timeout(Duration::from_secs(1));
        shard.acquire_lock(&blocking_request).await.unwrap();

        // Use short acquire timeout so the test fails fast when obj1 is already locked
        // (default is 60s which would make this test very slow)
        let requests = vec![
            ObjectLockRequest::new_read(ObjectKey::new("bucket", "obj2"), "batch_owner")
                .with_acquire_timeout(Duration::from_millis(100)), // This should succeed
            ObjectLockRequest::new_write(ObjectKey::new("bucket", "obj1"), "batch_owner")
                .with_acquire_timeout(Duration::from_millis(100)), // This should fail due to existing lock
        ];

        let result = shard.acquire_locks_batch(requests, true).await;
        assert!(result.is_err()); // Should fail due to obj1 being locked

        // Verify that obj2 lock was properly cleaned up (no resource leak)
        let obj2_key = ObjectKey::new("bucket", "obj2");
        assert!(shard.get_lock_info(&obj2_key).is_none(), "obj2 should not be locked after cleanup");

        // Verify obj1 is still locked by the original owner
        let obj1_key = ObjectKey::new("bucket", "obj1");
        let lock_info = shard.get_lock_info(&obj1_key);
        assert!(lock_info.is_some(), "obj1 should still be locked by blocking_owner");
    }

    #[tokio::test]
    async fn test_exclusive_waiter_abort_does_not_block_following_shared_lock() {
        let shard = Arc::new(LockShard::new(0));
        let key = ObjectKey::new("bucket", "abort-waiter-key");

        let owner1: Arc<str> = Arc::from("writer-owner-1");
        let owner2: Arc<str> = Arc::from("writer-owner-2");
        let reader_owner: Arc<str> = Arc::from("reader-owner");

        let hold_writer = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner: owner1.clone(),
            acquire_timeout: Duration::from_secs(1),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        assert!(shard.acquire_lock(&hold_writer).await.is_ok());

        let contended_writer = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner: owner2.clone(),
            acquire_timeout: Duration::from_secs(5),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        let shard_for_waiter = shard.clone();
        let waiter_handle = tokio::spawn(async move { shard_for_waiter.acquire_lock(&contended_writer).await });

        // Ensure we actually enter slow-path wait registration before aborting.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(state) = shard.objects.read().get(&key).cloned()
                    && state.atomic_state.writers_waiting_count() > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out waiting for contended writer to register as waiting");
        waiter_handle.abort();
        let _ = waiter_handle.await;

        // The OptimizedNotify writer waiter counter must not leak after the
        // waiting future is dropped by the abort.
        if let Some(state) = shard.objects.read().get(&key).cloned() {
            assert_eq!(
                state
                    .optimized_notify
                    .writer_waiters
                    .load(std::sync::atomic::Ordering::Acquire),
                0,
                "optimized_notify writer waiter count must return to 0 after abort"
            );
        }

        assert!(shard.release_lock(&key, &owner1, LockMode::Exclusive));

        let followup_reader = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Shared,
            owner: reader_owner.clone(),
            acquire_timeout: Duration::from_millis(200),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        assert!(
            shard.acquire_lock(&followup_reader).await.is_ok(),
            "shared lock should succeed after writer waiter task is aborted"
        );
        assert!(shard.release_lock(&key, &reader_owner, LockMode::Shared));
    }

    #[tokio::test]
    async fn test_shared_waiter_abort_does_not_block_following_exclusive_lock() {
        let shard = Arc::new(LockShard::new(0));
        let key = ObjectKey::new("bucket", "abort-reader-waiter-key");

        let writer_owner: Arc<str> = Arc::from("writer-owner");
        let reader_owner: Arc<str> = Arc::from("reader-owner");
        let followup_owner: Arc<str> = Arc::from("followup-writer-owner");

        let hold_writer = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner: writer_owner.clone(),
            acquire_timeout: Duration::from_secs(1),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        assert!(shard.acquire_lock(&hold_writer).await.is_ok());

        let contended_reader = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Shared,
            owner: reader_owner.clone(),
            acquire_timeout: Duration::from_secs(5),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        let shard_for_waiter = shard.clone();
        let waiter_handle = tokio::spawn(async move { shard_for_waiter.acquire_lock(&contended_reader).await });

        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                if let Some(state) = shard.objects.read().get(&key).cloned()
                    && state.atomic_state.readers_waiting_count() > 0
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("timed out waiting for contended reader to register as waiting");
        waiter_handle.abort();
        let _ = waiter_handle.await;

        // The OptimizedNotify reader waiter counter must not leak after the
        // waiting future is dropped by the abort.
        if let Some(state) = shard.objects.read().get(&key).cloned() {
            assert_eq!(
                state
                    .optimized_notify
                    .reader_waiters
                    .load(std::sync::atomic::Ordering::Acquire),
                0,
                "optimized_notify reader waiter count must return to 0 after abort"
            );
        }

        assert!(shard.release_lock(&key, &writer_owner, LockMode::Exclusive));

        let followup_writer = ObjectLockRequest {
            key: key.clone(),
            mode: LockMode::Exclusive,
            owner: followup_owner.clone(),
            acquire_timeout: Duration::from_millis(200),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };

        assert!(
            shard.acquire_lock(&followup_writer).await.is_ok(),
            "exclusive lock should succeed after reader waiter task is aborted"
        );
        assert!(shard.release_lock(&key, &followup_owner, LockMode::Exclusive));
    }

    #[tokio::test]
    async fn test_cleanup_expired_batch_recycles_into_pool() {
        let shard = LockShard::new(0);
        let owner: Arc<str> = Arc::from("owner");
        const N: usize = 8;

        // Populate the shard with idle (acquired then released) lock states.
        for i in 0..N {
            let key = ObjectKey::new("bucket", format!("obj-{i}"));
            let request = ObjectLockRequest {
                key: key.clone(),
                mode: LockMode::Exclusive,
                owner: owner.clone(),
                acquire_timeout: Duration::from_secs(1),
                lock_timeout: Duration::from_secs(30),
                priority: LockPriority::Normal,
            };
            assert!(shard.acquire_lock(&request).await.is_ok());
            assert!(shard.release_lock(&key, &owner, LockMode::Exclusive));
        }

        // The pool started empty, so every acquisition allocated a fresh state:
        // N misses and no releases yet.
        let (_hits, misses, releases_before, _pool_size) = shard.pool_stats();
        assert_eq!(misses, N as u64);
        assert_eq!(releases_before, 0);

        // Make sure the idle states are old enough to be evicted, then force a
        // batch cleanup with a zero idle threshold.
        tokio::time::sleep(Duration::from_millis(5)).await;
        let cleaned = shard.cleanup_expired_batch(N, 0);
        assert_eq!(cleaned, N, "all idle states should be cleaned");
        assert_eq!(shard.lock_count(), 0, "cleaned entries must be removed from the shard");

        // The evicted states must actually be recycled back into the pool.
        let (_hits, _misses, releases_after, pool_size) = shard.pool_stats();
        assert_eq!(releases_after, N as u64, "cleanup must recycle evicted states into the pool");
        assert_eq!(pool_size, N, "recycled states must be available in the pool");

        // A subsequent acquire should reuse a pooled state, raising the hit rate.
        let key = ObjectKey::new("bucket", "reuse");
        let request = ObjectLockRequest {
            key,
            mode: LockMode::Exclusive,
            owner: owner.clone(),
            acquire_timeout: Duration::from_secs(1),
            lock_timeout: Duration::from_secs(30),
            priority: LockPriority::Normal,
        };
        assert!(shard.acquire_lock(&request).await.is_ok());
        let (hits, _misses, _releases, _pool_size) = shard.pool_stats();
        assert!(hits >= 1, "subsequent acquire should hit the recycled pool");
        assert!(shard.pool_hit_rate() > 0.0, "pool hit rate should rise after recycling");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_bounded_writer_preference_prevents_reader_starvation() {
        let shard = Arc::new(LockShard::new(0));
        let key = ObjectKey::new("bucket", "hot-key-fairness");
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

        // Continuous exclusive writers contending on the same hot key.
        let mut writer_tasks = Vec::new();
        for idx in 0..4 {
            let shard = shard.clone();
            let key = key.clone();
            let stop = stop.clone();
            writer_tasks.push(tokio::spawn(async move {
                let owner: Arc<str> = Arc::from(format!("writer-{idx}"));
                while !stop.load(std::sync::atomic::Ordering::Acquire) {
                    let req =
                        ObjectLockRequest::new_write(key.clone(), owner.clone()).with_acquire_timeout(Duration::from_secs(2));
                    if shard.acquire_lock(&req).await.is_ok() {
                        tokio::time::sleep(Duration::from_millis(2)).await;
                        assert!(shard.release_lock(&key, &owner, LockMode::Exclusive));
                    }
                }
            }));
        }

        // Allow writers to establish contention.
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Readers must complete promptly via bounded reader-turn instead of starving.
        let mut reader_tasks = Vec::new();
        for idx in 0..8 {
            let shard = shard.clone();
            let key = key.clone();
            reader_tasks.push(tokio::spawn(async move {
                let owner: Arc<str> = Arc::from(format!("reader-{idx}"));
                for _ in 0..5 {
                    let req =
                        ObjectLockRequest::new_read(key.clone(), owner.clone()).with_acquire_timeout(Duration::from_millis(500));
                    shard
                        .acquire_lock(&req)
                        .await
                        .expect("reader must not starve under continuous writer contention");
                    assert!(shard.release_lock(&key, &owner, LockMode::Shared));
                }
            }));
        }

        for reader in reader_tasks {
            reader.await.expect("reader task should not panic");
        }
        stop.store(true, std::sync::atomic::Ordering::Release);
        for writer in writer_tasks {
            writer.await.expect("writer task should not panic");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn test_aborted_reader_during_reader_turn_wakes_waiting_writer() {
        let shard = Arc::new(LockShard::new(0));
        let key = ObjectKey::new("bucket", "reader-turn-abort");
        let w1: Arc<str> = Arc::from("writer-1");
        let w2: Arc<str> = Arc::from("writer-2");
        let w3: Arc<str> = Arc::from("writer-3");
        let r1: Arc<str> = Arc::from("reader-1");

        // Writer 1 acquires.
        let req_w1 = ObjectLockRequest::new_write(key.clone(), w1.clone()).with_acquire_timeout(Duration::from_secs(1));
        assert!(shard.acquire_lock(&req_w1).await.is_ok());

        // Queue reader 1 and writer 2.
        let reader_handle = tokio::spawn({
            let shard = shard.clone();
            let key = key.clone();
            let r1 = r1.clone();
            async move {
                let req = ObjectLockRequest::new_read(key, r1).with_acquire_timeout(Duration::from_secs(5));
                shard.acquire_lock(&req).await
            }
        });
        let writer2_handle = tokio::spawn({
            let shard = shard.clone();
            let key = key.clone();
            let w2 = w2.clone();
            async move {
                let req = ObjectLockRequest::new_write(key, w2).with_acquire_timeout(Duration::from_secs(5));
                shard.acquire_lock(&req).await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(state) = shard.objects.read().get(&key).cloned()
                    && state.atomic_state.readers_waiting_count() == 1
                    && state.atomic_state.writers_waiting_count() == 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("reader and writer2 should register");

        // Release writer 1 -> writer 2 gets bounded writer preference (streak 0 -> 1).
        assert!(shard.release_lock(&key, &w1, LockMode::Exclusive));
        writer2_handle
            .await
            .expect("writer2 join")
            .expect("writer2 should acquire first");

        // Queue writer 3 while reader 1 is still waiting.
        let writer3_handle = tokio::spawn({
            let shard = shard.clone();
            let key = key.clone();
            let w3 = w3.clone();
            async move {
                let req = ObjectLockRequest::new_write(key, w3).with_acquire_timeout(Duration::from_secs(5));
                shard.acquire_lock(&req).await
            }
        });
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                if let Some(state) = shard.objects.read().get(&key).cloned()
                    && state.atomic_state.writers_waiting_count() == 1
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("writer3 should register");

        // Abort reader 1 and release writer 2; writer 3 must acquire promptly without stalling on a stale reader turn.
        reader_handle.abort();
        let _ = reader_handle.await;
        assert!(shard.release_lock(&key, &w2, LockMode::Exclusive));
        tokio::time::timeout(Duration::from_millis(500), writer3_handle)
            .await
            .expect("writer3 should not stall")
            .expect("writer3 join")
            .expect("writer3 should acquire");
        assert!(shard.release_lock(&key, &w3, LockMode::Exclusive));
    }
}
