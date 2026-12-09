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

//! Zero-overhead time, timer, and randomness facade for `rustfs-lock`.
//!
//! When the `dst` feature is disabled (the default for production builds),
//! [`ProdLockClock`] and [`LockRuntime`] are zero-sized types (`0` bytes) that
//! inline directly to `std::time::SystemTime`, `tokio::time`, `Uuid::new_v4`,
//! and `rand::rng()`.
//!
//! When the `dst` feature is enabled, [`DstLockClock`] wraps per-node
//! [`rustfs_dst_runtime::clock::SimClock`] and [`rustfs_dst_runtime::rng::SimRng`]
//! handles so multi-node simulations execute deterministically in virtual time
//! with independent per-node wall-clock skew and monotonic drift while leaving
//! default (`Prod`) callers unaffected.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};
use std::time::{Duration, SystemTime};
use tokio::sync::Notify;
use uuid::Uuid;

use rand::RngExt as _;

use crate::{LockId, LockMetadata, LockRequest, LockStats, LockType, ObjectKey};

#[cfg(feature = "dst")]
use std::pin::Pin;
#[cfg(feature = "dst")]
use std::task::{Context, Poll};

/// Process-wide tracker for background cleanup tasks spawned by production
/// (`Prod`) distributed lock guards and rollback paths.
static GLOBAL_PENDING_CLEANUP_TRACKER: LazyLock<Arc<PendingCleanupTracker>> =
    LazyLock::new(|| Arc::new(PendingCleanupTracker::new()));

/// Reference-counted counter and drain notifier for background cleanup tasks.
#[derive(Debug, Default)]
pub(crate) struct PendingCleanupTracker {
    pending: AtomicUsize,
    drained: Notify,
}

impl PendingCleanupTracker {
    pub(crate) const fn new() -> Self {
        Self {
            pending: AtomicUsize::new(0),
            drained: Notify::const_new(),
        }
    }

    pub(crate) fn count(&self) -> usize {
        self.pending.load(Ordering::Acquire)
    }

    fn increment(&self) {
        self.pending.fetch_add(1, Ordering::AcqRel);
    }

    fn decrement(&self) {
        if self.pending.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.drained.notify_waiters();
        }
    }

    pub(crate) async fn wait_drained(&self, runtime: &LockRuntime, timeout: Duration) -> usize {
        if self.count() == 0 {
            return 0;
        }
        let now = runtime.now_instant();
        let deadline = now.checked_add(timeout).unwrap_or(now);
        loop {
            let notified = self.drained.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let remaining = self.count();
            if remaining == 0 || runtime.now_instant() >= deadline {
                return remaining;
            }
            tokio::select! {
                biased;
                _ = &mut notified => {}
                _ = runtime.sleep_until(deadline) => {
                    return self.count();
                }
            }
        }
    }
}

/// RAII handle keeping a background cleanup task visible until completion.
pub(crate) struct PendingCleanupGuard {
    #[cfg(feature = "dst")]
    tracker: Arc<PendingCleanupTracker>,
}

impl PendingCleanupGuard {
    #[cfg(not(feature = "dst"))]
    #[inline(always)]
    pub(crate) fn new(_runtime: &LockRuntime) -> Self {
        GLOBAL_PENDING_CLEANUP_TRACKER.increment();
        Self {}
    }

    #[cfg(feature = "dst")]
    pub(crate) fn new(runtime: &LockRuntime) -> Self {
        let tracker = match runtime {
            LockRuntime::Prod => Arc::clone(&GLOBAL_PENDING_CLEANUP_TRACKER),
            LockRuntime::Dst(dst) => Arc::clone(&dst.pending_cleanups),
        };
        tracker.increment();
        Self { tracker }
    }
}

impl Drop for PendingCleanupGuard {
    #[inline(always)]
    fn drop(&mut self) {
        #[cfg(not(feature = "dst"))]
        {
            GLOBAL_PENDING_CLEANUP_TRACKER.decrement();
        }
        #[cfg(feature = "dst")]
        {
            self.tracker.decrement();
        }
    }
}

/// Wait on the process-global cleanup tracker using the production clock.
pub(crate) async fn wait_for_global_pending_cleanups(timeout: Duration) -> usize {
    let runtime = LockRuntime::default();
    GLOBAL_PENDING_CLEANUP_TRACKER.wait_drained(&runtime, timeout).await
}

/// Monotonic instant used internally across `rustfs-lock`.
///
/// In non-DST builds this aliases [`tokio::time::Instant`] directly with zero
/// layout or call overhead. In `dst` builds it carries either a real Tokio
/// instant or a simulated [`rustfs_dst_runtime::clock::SimInstant`] so default
/// tests and multi-node DST simulations can coexist cleanly in one binary.
#[cfg(not(feature = "dst"))]
pub type LockInstant = tokio::time::Instant;

/// Monotonic instant used across `rustfs-lock` when `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LockInstant {
    Prod(tokio::time::Instant),
    Sim(rustfs_dst_runtime::clock::SimInstant),
}

#[cfg(feature = "dst")]
impl LockInstant {
    /// Wrap a real Tokio monotonic instant.
    #[inline]
    pub const fn from_tokio(instant: tokio::time::Instant) -> Self {
        Self::Prod(instant)
    }

    /// Wrap a simulated monotonic instant.
    #[inline]
    pub const fn from_sim(instant: rustfs_dst_runtime::clock::SimInstant) -> Self {
        Self::Sim(instant)
    }

    /// Extract the underlying Tokio instant if this is a production timestamp.
    #[inline]
    pub const fn as_tokio(self) -> Option<tokio::time::Instant> {
        match self {
            Self::Prod(instant) => Some(instant),
            Self::Sim(_) => None,
        }
    }

    /// Extract the underlying simulated instant if this is a DST timestamp.
    #[inline]
    pub const fn as_sim(self) -> Option<rustfs_dst_runtime::clock::SimInstant> {
        match self {
            Self::Prod(_) => None,
            Self::Sim(instant) => Some(instant),
        }
    }

    /// Checked addition of a duration.
    #[inline]
    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        match self {
            Self::Prod(instant) => instant.checked_add(duration).map(Self::Prod),
            Self::Sim(instant) => instant.checked_add(duration).map(Self::Sim),
        }
    }

    /// Checked subtraction of a duration.
    #[inline]
    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        match self {
            Self::Prod(instant) => instant.checked_sub(duration).map(Self::Prod),
            Self::Sim(instant) => {
                let nanos = u64::try_from(duration.as_nanos()).ok()?;
                instant
                    .0
                    .checked_sub(nanos)
                    .map(|ns| Self::Sim(rustfs_dst_runtime::clock::SimInstant(ns)))
            }
        }
    }

    /// Saturating duration elapsed since `earlier`.
    #[inline]
    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        match (self, earlier) {
            (Self::Prod(lhs), Self::Prod(rhs)) => lhs.saturating_duration_since(rhs),
            (Self::Sim(lhs), Self::Sim(rhs)) => lhs.saturating_duration_since(rhs),
            _ => {
                debug_assert!(false, "attempted to subtract mismatched LockInstant domains");
                Duration::ZERO
            }
        }
    }

    /// Duration elapsed since `earlier`, saturating to zero if `earlier > self`.
    #[inline]
    pub fn duration_since(self, earlier: Self) -> Duration {
        self.saturating_duration_since(earlier)
    }
}

#[cfg(feature = "dst")]
impl From<tokio::time::Instant> for LockInstant {
    #[inline]
    fn from(instant: tokio::time::Instant) -> Self {
        Self::Prod(instant)
    }
}

#[cfg(feature = "dst")]
impl std::ops::Add<Duration> for LockInstant {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Duration) -> Self::Output {
        match self {
            Self::Prod(instant) => Self::Prod(instant + rhs),
            Self::Sim(instant) => Self::Sim(instant.saturating_add(rhs)),
        }
    }
}

#[cfg(feature = "dst")]
impl PartialOrd for LockInstant {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(feature = "dst")]
impl Ord for LockInstant {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Prod(lhs), Self::Prod(rhs)) => lhs.cmp(rhs),
            (Self::Sim(lhs), Self::Sim(rhs)) => lhs.cmp(rhs),
            (Self::Prod(_), Self::Sim(_)) => {
                debug_assert!(false, "attempted to compare mismatched LockInstant domains");
                std::cmp::Ordering::Less
            }
            (Self::Sim(_), Self::Prod(_)) => {
                debug_assert!(false, "attempted to compare mismatched LockInstant domains");
                std::cmp::Ordering::Greater
            }
        }
    }
}

/// Zero-overhead time and randomness abstraction for `rustfs-lock`.
pub trait LockClock: Send + Sync + Clone + std::fmt::Debug + 'static {
    /// Current wall-clock timestamp (subject to NTP step jumps).
    fn now_system(&self) -> SystemTime;

    /// Current monotonic timestamp used for lease expiration and deadlines.
    fn now_instant(&self) -> LockInstant;

    /// Suspend for `duration`.
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send;

    /// Suspend until `deadline`.
    fn sleep_until(&self, deadline: LockInstant) -> impl Future<Output = ()> + Send;

    /// Run `fut` bounded by `duration`, returning `Err(())` on expiration.
    fn timeout<F, T>(&self, duration: Duration, fut: F) -> impl Future<Output = std::result::Result<T, ()>> + Send
    where
        F: Future<Output = T> + Send;

    /// Run `fut` bounded by absolute `deadline`, returning `Err(())` on expiration.
    fn timeout_at<F, T>(&self, deadline: LockInstant, fut: F) -> impl Future<Output = std::result::Result<T, ()>> + Send
    where
        F: Future<Output = T> + Send;

    /// Generate an RFC 4122 version-4 UUID.
    fn gen_uuid_v4(&self) -> Uuid;

    /// Generate a uniform 64-bit random integer.
    fn next_u64(&self) -> u64;

    /// Generate a uniform integer in the inclusive range `low..=high_inclusive`.
    fn gen_range_u64(&self, low: u64, high_inclusive: u64) -> u64;

    /// Sample a jittered backoff duration in `[base / 2, base]`.
    fn jitter_backoff(&self, base: Duration) -> Duration {
        let base_nanos = u64::try_from(base.as_nanos()).unwrap_or(u64::MAX);
        if base_nanos == 0 {
            return Duration::ZERO;
        }
        let half = base_nanos / 2;
        Duration::from_nanos(self.gen_range_u64(half, base_nanos))
    }
}

/// Zero-sized production clock delegating directly to OS/Tokio primitives.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProdLockClock;

#[cfg(not(feature = "dst"))]
impl LockClock for ProdLockClock {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        SystemTime::now()
    }

    #[inline(always)]
    fn now_instant(&self) -> LockInstant {
        tokio::time::Instant::now()
    }

    #[inline(always)]
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    #[inline(always)]
    async fn sleep_until(&self, deadline: LockInstant) {
        tokio::time::sleep_until(deadline).await;
    }

    #[inline(always)]
    async fn timeout<F, T>(&self, duration: Duration, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        tokio::time::timeout(duration, fut).await.map_err(|_| ())
    }

    #[inline(always)]
    async fn timeout_at<F, T>(&self, deadline: LockInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        tokio::time::timeout_at(deadline, fut).await.map_err(|_| ())
    }

    #[inline(always)]
    fn gen_uuid_v4(&self) -> Uuid {
        Uuid::new_v4()
    }

    #[inline(always)]
    fn next_u64(&self) -> u64 {
        rand::rng().random()
    }

    #[inline(always)]
    fn gen_range_u64(&self, low: u64, high_inclusive: u64) -> u64 {
        if high_inclusive <= low {
            return low;
        }
        rand::rng().random_range(low..=high_inclusive)
    }
}

#[cfg(feature = "dst")]
impl LockClock for ProdLockClock {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        SystemTime::now()
    }

    #[inline(always)]
    fn now_instant(&self) -> LockInstant {
        LockInstant::Prod(tokio::time::Instant::now())
    }

    #[inline(always)]
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    #[inline(always)]
    async fn sleep_until(&self, deadline: LockInstant) {
        match deadline {
            LockInstant::Prod(inst) => tokio::time::sleep_until(inst).await,
            LockInstant::Sim(_) => {
                debug_assert!(false, "ProdLockClock::sleep_until called with SimInstant");
            }
        }
    }

    #[inline(always)]
    async fn timeout<F, T>(&self, duration: Duration, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        tokio::time::timeout(duration, fut).await.map_err(|_| ())
    }

    #[inline(always)]
    async fn timeout_at<F, T>(&self, deadline: LockInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        match deadline {
            LockInstant::Prod(inst) => tokio::time::timeout_at(inst, fut).await.map_err(|_| ()),
            LockInstant::Sim(_) => {
                debug_assert!(false, "ProdLockClock::timeout_at called with SimInstant");
                Err(())
            }
        }
    }

    #[inline(always)]
    fn gen_uuid_v4(&self) -> Uuid {
        Uuid::new_v4()
    }

    #[inline(always)]
    fn next_u64(&self) -> u64 {
        rand::rng().random()
    }

    #[inline(always)]
    fn gen_range_u64(&self, low: u64, high_inclusive: u64) -> u64 {
        if high_inclusive <= low {
            return low;
        }
        rand::rng().random_range(low..=high_inclusive)
    }
}

/// Deterministic simulation clock and RNG handle for a simulated RustFS node.
///
/// Use [`DstLockClock::for_node`] to derive per-node handles sharing the same
/// global simulation timeline and cleanup tracker while allowing independent
/// per-node wall-clock skew, monotonic drift, and domain-separated RNG streams.
///
/// Do not enable `SimClock::with_auto_advance(true)` when running concurrent
/// lock acquisitions or timeouts; advance the underlying `SimClock` explicitly
/// from the simulation driver instead.
#[cfg(feature = "dst")]
#[derive(Clone, Debug)]
pub struct DstLockClock {
    clock: rustfs_dst_runtime::clock::SimClock,
    rng: rustfs_dst_runtime::rng::SimRng,
    pending_cleanups: Arc<PendingCleanupTracker>,
}

#[cfg(feature = "dst")]
impl DstLockClock {
    /// Create a new deterministic lock clock backed by `SimClock` and `SimRng`.
    pub fn new(clock: rustfs_dst_runtime::clock::SimClock, rng: rustfs_dst_runtime::rng::SimRng) -> Self {
        Self {
            clock,
            rng,
            pending_cleanups: Arc::new(PendingCleanupTracker::new()),
        }
    }

    /// Derive a node-scoped deterministic clock sharing the underlying global
    /// `SimClock` timeline and pending-cleanup tracker, with an isolated
    /// domain-separated RNG sub-stream for `node_id`.
    pub fn for_node(&self, node_id: impl AsRef<str>) -> Self {
        let id = node_id.as_ref();
        Self {
            clock: self.clock.for_node(id),
            rng: self.rng.fork(&format!("lock-node:{id}")),
            pending_cleanups: Arc::clone(&self.pending_cleanups),
        }
    }

    /// Access the underlying `SimClock`.
    pub fn sim_clock(&self) -> &rustfs_dst_runtime::clock::SimClock {
        &self.clock
    }

    /// Access the underlying `SimRng`.
    pub fn sim_rng(&self) -> &rustfs_dst_runtime::rng::SimRng {
        &self.rng
    }

    /// Number of background lock cleanup tasks currently in flight for this
    /// simulated cluster.
    pub fn pending_cleanups(&self) -> usize {
        self.pending_cleanups.count()
    }

    /// Wait up to `timeout` (in simulated time) for all background cleanup tasks
    /// associated with this deterministic clock to finish.
    pub async fn wait_for_pending_cleanups(&self, timeout: Duration) -> usize {
        let runtime = LockRuntime::from_dst(self.clone());
        self.pending_cleanups.wait_drained(&runtime, timeout).await
    }

    /// Generate a deterministic [`LockId`] for `resource`.
    pub fn new_lock_id(&self, resource: &ObjectKey) -> LockId {
        LockId {
            resource: resource.clone(),
            uuid: self.gen_uuid_v4().to_string(),
        }
    }

    /// Generate a deterministic [`LockRequest`] populated from this clock/RNG.
    pub fn new_lock_request(&self, resource: ObjectKey, lock_type: LockType, owner: impl Into<String>) -> LockRequest {
        LockRuntime::from_dst(self.clone()).new_lock_request(resource, lock_type, owner)
    }
}

#[cfg(feature = "dst")]
impl LockClock for DstLockClock {
    #[inline]
    fn now_system(&self) -> SystemTime {
        use rustfs_dst_runtime::clock::Clock as _;
        self.clock.now_system()
    }

    #[inline]
    fn now_instant(&self) -> LockInstant {
        use rustfs_dst_runtime::clock::Clock as _;
        LockInstant::Sim(self.clock.now_instant())
    }

    async fn sleep(&self, duration: Duration) {
        use rustfs_dst_runtime::clock::Clock as _;
        self.clock.sleep(duration).await;
    }

    async fn sleep_until(&self, deadline: LockInstant) {
        use rustfs_dst_runtime::clock::Clock as _;
        loop {
            let now = self.now_instant();
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                return;
            }
            self.clock.sleep(remaining).await;
        }
    }

    async fn timeout<F, T>(&self, duration: Duration, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        let now = self.now_instant();
        let deadline = now.checked_add(duration).unwrap_or(now);
        self.timeout_at(deadline, fut).await
    }

    async fn timeout_at<F, T>(&self, deadline: LockInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        tokio::pin!(fut);
        let timer = self.sleep_until(deadline);
        tokio::pin!(timer);
        tokio::select! {
            biased;
            out = &mut fut => Ok(out),
            () = &mut timer => Err(()),
        }
    }

    #[inline]
    fn gen_uuid_v4(&self) -> Uuid {
        use rustfs_dst_runtime::rng::RngSource as _;
        self.rng.gen_uuid_v4()
    }

    #[inline]
    fn next_u64(&self) -> u64 {
        use rustfs_dst_runtime::rng::RngSource as _;
        self.rng.next_u64()
    }

    fn gen_range_u64(&self, low: u64, high_inclusive: u64) -> u64 {
        use rustfs_dst_runtime::rng::RngSource as _;
        if high_inclusive <= low {
            return low;
        }
        let span = high_inclusive - low;
        if span == u64::MAX {
            return self.rng.next_u64();
        }
        let bound = span + 1;
        let zone = u64::MAX - (u64::MAX % bound);
        loop {
            let value = self.rng.next_u64();
            if value < zone {
                return low + (value % bound);
            }
        }
    }
}

/// Internal runtime handle carried by lock managers, clients, and guards.
///
/// Strictly zero-sized (`0` bytes) when `not(feature = "dst")`.
#[cfg(not(feature = "dst"))]
#[derive(Clone, Debug, Default)]
pub struct LockRuntime {
    _private: (),
}

#[cfg(not(feature = "dst"))]
const _: () = assert!(std::mem::size_of::<LockRuntime>() == 0);

/// Internal runtime handle carried by lock managers, clients, and guards when
/// `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
#[derive(Clone, Debug, Default)]
pub enum LockRuntime {
    #[default]
    Prod,
    Dst(DstLockClock),
}

/// Periodic timer compatible with both Tokio production time and `SimClock`.
#[cfg(not(feature = "dst"))]
pub(crate) struct LockInterval(tokio::time::Interval);

#[cfg(not(feature = "dst"))]
impl LockInterval {
    #[inline(always)]
    pub(crate) async fn tick(&mut self) {
        self.0.tick().await;
    }
}

/// Periodic timer compatible with both Tokio production time and `SimClock`.
#[cfg(feature = "dst")]
pub(crate) enum LockInterval {
    Prod(tokio::time::Interval),
    Dst {
        clock: DstLockClock,
        next_tick: LockInstant,
        period: Duration,
        skip_missed: bool,
    },
}

#[cfg(feature = "dst")]
impl LockInterval {
    pub(crate) async fn tick(&mut self) {
        match self {
            Self::Prod(interval) => {
                interval.tick().await;
            }
            Self::Dst {
                clock,
                next_tick,
                period,
                skip_missed,
            } => {
                clock.sleep_until(*next_tick).await;
                let now = clock.now_instant();
                if *skip_missed {
                    let period_nanos = period.as_nanos();
                    let elapsed = now.saturating_duration_since(*next_tick);
                    if let Some(quotient) = elapsed.as_nanos().checked_div(period_nanos) {
                        let steps = quotient.saturating_add(1);
                        let advance_nanos = steps.saturating_mul(period_nanos);
                        let advance = Duration::from_nanos(u64::try_from(advance_nanos).unwrap_or(u64::MAX));
                        *next_tick = next_tick.checked_add(advance).unwrap_or(now);
                    } else {
                        *next_tick = now;
                    }
                } else {
                    *next_tick = now.checked_add(*period).unwrap_or(now);
                }
            }
        }
    }
}

/// Resettable sleep future used by the hedge timer loop.
///
/// Directly aliases [`tokio::time::Sleep`] in non-DST builds for zero heap
/// allocations and zero wrapper overhead.
#[cfg(not(feature = "dst"))]
pub(crate) type LockSleep = tokio::time::Sleep;

/// Resettable sleep future when `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
pub(crate) enum LockSleep {
    Prod(Pin<Box<tokio::time::Sleep>>),
    Dst {
        clock: DstLockClock,
        fut: Pin<Box<dyn Future<Output = ()> + Send>>,
    },
}

#[cfg(feature = "dst")]
impl LockSleep {
    pub(crate) fn reset(mut self: Pin<&mut Self>, deadline: LockInstant) {
        match &mut *self {
            Self::Prod(sleep) => {
                if let LockInstant::Prod(inst) = deadline {
                    sleep.as_mut().reset(inst);
                } else {
                    debug_assert!(false, "LockSleep::Prod reset with SimInstant");
                }
            }
            Self::Dst { clock, fut } => {
                let c = clock.clone();
                *fut = Box::pin(async move {
                    c.sleep_until(deadline).await;
                });
            }
        }
    }
}

#[cfg(feature = "dst")]
impl Future for LockSleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match &mut *self {
            Self::Prod(sleep) => sleep.as_mut().poll(cx),
            Self::Dst { fut, .. } => fut.as_mut().poll(cx),
        }
    }
}

impl LockRuntime {
    /// Convert a real Tokio instant into a [`LockInstant`] without redundant
    /// `Into` conversions when `not(feature = "dst")`.
    #[inline(always)]
    pub const fn from_tokio_instant(instant: tokio::time::Instant) -> LockInstant {
        #[cfg(not(feature = "dst"))]
        {
            instant
        }
        #[cfg(feature = "dst")]
        {
            LockInstant::Prod(instant)
        }
    }

    /// Wrap a deterministic simulation clock into a [`LockRuntime`].
    #[cfg(feature = "dst")]
    pub fn from_dst(clock: DstLockClock) -> Self {
        Self::Dst(clock)
    }

    /// Return `true` when this runtime uses simulated virtual time and RNG.
    #[inline(always)]
    pub fn is_dst(&self) -> bool {
        #[cfg(not(feature = "dst"))]
        {
            false
        }
        #[cfg(feature = "dst")]
        {
            matches!(self, Self::Dst(_))
        }
    }

    /// Return the underlying [`DstLockClock`] when running in simulation mode.
    #[cfg(feature = "dst")]
    #[inline]
    pub fn dst_clock(&self) -> Option<&DstLockClock> {
        match self {
            Self::Prod => None,
            Self::Dst(clock) => Some(clock),
        }
    }

    /// Monotonic duration elapsed since `earlier`.
    #[inline(always)]
    pub fn elapsed(&self, earlier: LockInstant) -> Duration {
        self.now_instant().saturating_duration_since(earlier)
    }

    /// Create a periodic timer whose first tick is immediate and missed ticks are skipped.
    #[inline(always)]
    pub(crate) fn interval_skip(&self, period: Duration) -> LockInterval {
        #[cfg(not(feature = "dst"))]
        {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            LockInterval(ticker)
        }
        #[cfg(feature = "dst")]
        {
            match self {
                Self::Prod => {
                    let mut ticker = tokio::time::interval(period);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    LockInterval::Prod(ticker)
                }
                Self::Dst(clock) => LockInterval::Dst {
                    next_tick: clock.now_instant(),
                    clock: clock.clone(),
                    period,
                    skip_missed: true,
                },
            }
        }
    }

    /// Create a periodic timer starting at `start` with `MissedTickBehavior::Delay`.
    #[inline(always)]
    pub(crate) fn interval_at_delay(&self, start: LockInstant, period: Duration) -> LockInterval {
        #[cfg(not(feature = "dst"))]
        {
            let mut ticker = tokio::time::interval_at(start, period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            LockInterval(ticker)
        }
        #[cfg(feature = "dst")]
        {
            match (self, start) {
                (Self::Prod, LockInstant::Prod(inst)) => {
                    let mut ticker = tokio::time::interval_at(inst, period);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    LockInterval::Prod(ticker)
                }
                (Self::Dst(clock), _) => LockInterval::Dst {
                    clock: clock.clone(),
                    next_tick: start,
                    period,
                    skip_missed: false,
                },
                (Self::Prod, LockInstant::Sim(_)) => {
                    debug_assert!(false, "interval_at_delay mismatch: Prod runtime with SimInstant");
                    let mut ticker = tokio::time::interval(period);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    LockInterval::Prod(ticker)
                }
            }
        }
    }

    /// Create a resettable sleep future targeting `deadline`.
    #[inline(always)]
    pub(crate) fn sleep_until_resettable(&self, deadline: LockInstant) -> LockSleep {
        #[cfg(not(feature = "dst"))]
        {
            tokio::time::sleep_until(deadline)
        }
        #[cfg(feature = "dst")]
        {
            match (self, deadline) {
                (Self::Prod, LockInstant::Prod(inst)) => LockSleep::Prod(Box::pin(tokio::time::sleep_until(inst))),
                (Self::Dst(clock), _) => {
                    let c = clock.clone();
                    LockSleep::Dst {
                        clock: clock.clone(),
                        fut: Box::pin(async move {
                            c.sleep_until(deadline).await;
                        }),
                    }
                }
                (Self::Prod, LockInstant::Sim(_)) => {
                    debug_assert!(false, "sleep_until_resettable mismatch: Prod runtime with SimInstant");
                    LockSleep::Prod(Box::pin(tokio::time::sleep(Duration::ZERO)))
                }
            }
        }
    }

    /// Generate a unique [`LockId`] using this runtime's UUID source.
    #[inline(always)]
    pub(crate) fn new_lock_id(&self, resource: &ObjectKey) -> LockId {
        LockId {
            resource: resource.clone(),
            uuid: self.gen_uuid_v4().to_string(),
        }
    }

    /// Build default [`LockMetadata`] stamped with this runtime's wall clock.
    #[inline(always)]
    pub(crate) fn default_lock_metadata(&self) -> LockMetadata {
        LockMetadata {
            client_info: None,
            operation_id: None,
            priority: None,
            tags: std::collections::HashMap::new(),
            created_at: self.now_system(),
        }
    }

    /// Build default [`LockStats`] stamped with this runtime's wall clock.
    #[inline(always)]
    pub(crate) fn default_lock_stats(&self) -> LockStats {
        LockStats {
            total_locks: 0,
            exclusive_locks: 0,
            shared_locks: 0,
            waiting_locks: 0,
            deadlock_detections: 0,
            priority_upgrades: 0,
            last_updated: self.now_system(),
            total_releases: 0,
            total_hold_time: Duration::ZERO,
            average_hold_time: Duration::ZERO,
            total_wait_queues: 0,
            queue_entries: 0,
            avg_wait_time: Duration::ZERO,
            successful_acquires: 0,
            failed_acquires: 0,
        }
    }

    /// Build a [`LockRequest`] using this runtime's deterministic UUID and wall clock.
    #[inline(always)]
    pub(crate) fn new_lock_request(&self, resource: ObjectKey, lock_type: LockType, owner: impl Into<String>) -> LockRequest {
        let lock_id = self.new_lock_id(&resource);
        let metadata = self.default_lock_metadata();
        LockRequest {
            lock_id,
            resource,
            lock_type,
            owner: owner.into(),
            acquire_timeout: Duration::from_secs(10),
            ttl: Duration::from_secs(30),
            metadata,
            priority: crate::LockPriority::default(),
            deadlock_detection: false,
            suppress_contention_logs: false,
            refresh_interval: None,
            cache_fence_stamp_requested: false,
            owner_incarnation: None,
        }
    }
}

#[cfg(not(feature = "dst"))]
impl LockClock for LockRuntime {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        ProdLockClock.now_system()
    }

    #[inline(always)]
    fn now_instant(&self) -> LockInstant {
        ProdLockClock.now_instant()
    }

    #[inline(always)]
    async fn sleep(&self, duration: Duration) {
        ProdLockClock.sleep(duration).await;
    }

    #[inline(always)]
    async fn sleep_until(&self, deadline: LockInstant) {
        ProdLockClock.sleep_until(deadline).await;
    }

    #[inline(always)]
    async fn timeout<F, T>(&self, duration: Duration, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        ProdLockClock.timeout(duration, fut).await
    }

    #[inline(always)]
    async fn timeout_at<F, T>(&self, deadline: LockInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        ProdLockClock.timeout_at(deadline, fut).await
    }

    #[inline(always)]
    fn gen_uuid_v4(&self) -> Uuid {
        ProdLockClock.gen_uuid_v4()
    }

    #[inline(always)]
    fn next_u64(&self) -> u64 {
        ProdLockClock.next_u64()
    }

    #[inline(always)]
    fn gen_range_u64(&self, low: u64, high_inclusive: u64) -> u64 {
        ProdLockClock.gen_range_u64(low, high_inclusive)
    }
}

#[cfg(feature = "dst")]
impl LockClock for LockRuntime {
    #[inline]
    fn now_system(&self) -> SystemTime {
        match self {
            Self::Prod => ProdLockClock.now_system(),
            Self::Dst(clock) => clock.now_system(),
        }
    }

    #[inline]
    fn now_instant(&self) -> LockInstant {
        match self {
            Self::Prod => ProdLockClock.now_instant(),
            Self::Dst(clock) => clock.now_instant(),
        }
    }

    async fn sleep(&self, duration: Duration) {
        match self {
            Self::Prod => ProdLockClock.sleep(duration).await,
            Self::Dst(clock) => clock.sleep(duration).await,
        }
    }

    async fn sleep_until(&self, deadline: LockInstant) {
        match self {
            Self::Prod => ProdLockClock.sleep_until(deadline).await,
            Self::Dst(clock) => clock.sleep_until(deadline).await,
        }
    }

    async fn timeout<F, T>(&self, duration: Duration, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        match self {
            Self::Prod => ProdLockClock.timeout(duration, fut).await,
            Self::Dst(clock) => clock.timeout(duration, fut).await,
        }
    }

    async fn timeout_at<F, T>(&self, deadline: LockInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        match self {
            Self::Prod => ProdLockClock.timeout_at(deadline, fut).await,
            Self::Dst(clock) => clock.timeout_at(deadline, fut).await,
        }
    }

    #[inline]
    fn gen_uuid_v4(&self) -> Uuid {
        match self {
            Self::Prod => ProdLockClock.gen_uuid_v4(),
            Self::Dst(clock) => clock.gen_uuid_v4(),
        }
    }

    #[inline]
    fn next_u64(&self) -> u64 {
        match self {
            Self::Prod => ProdLockClock.next_u64(),
            Self::Dst(clock) => clock.next_u64(),
        }
    }

    #[inline]
    fn gen_range_u64(&self, low: u64, high_inclusive: u64) -> u64 {
        match self {
            Self::Prod => ProdLockClock.gen_range_u64(low, high_inclusive),
            Self::Dst(clock) => clock.gen_range_u64(low, high_inclusive),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prod_lock_clock_is_zero_sized_and_jitter_is_bounded() {
        assert_eq!(std::mem::size_of::<ProdLockClock>(), 0);
        #[cfg(not(feature = "dst"))]
        assert_eq!(std::mem::size_of::<LockRuntime>(), 0);

        let clock = ProdLockClock;
        assert_eq!(clock.jitter_backoff(Duration::ZERO), Duration::ZERO);
        for _ in 0..64 {
            let sample = clock.jitter_backoff(Duration::from_millis(100));
            assert!(sample >= Duration::from_millis(50) && sample <= Duration::from_millis(100));
        }
    }

    #[cfg(feature = "dst")]
    #[test]
    fn dst_lock_clock_is_deterministic_and_node_isolated() {
        use rustfs_dst_runtime::clock::SimClock;
        use rustfs_dst_runtime::rng::SimRng;

        let make = |seed: u64| DstLockClock::new(SimClock::new(), SimRng::from_seed(seed));
        let a = make(42);
        let b = make(42);
        let c = make(43);

        let a_n1 = a.for_node("n1");
        let b_n1 = b.for_node("n1");
        let a_n2 = a.for_node("n2");
        let c_n1 = c.for_node("n1");

        let seq_a: Vec<(Uuid, u64, Duration)> = (0..16)
            .map(|_| {
                (
                    a_n1.gen_uuid_v4(),
                    a_n1.gen_range_u64(10, 100),
                    a_n1.jitter_backoff(Duration::from_millis(200)),
                )
            })
            .collect();
        let seq_b: Vec<(Uuid, u64, Duration)> = (0..16)
            .map(|_| {
                (
                    b_n1.gen_uuid_v4(),
                    b_n1.gen_range_u64(10, 100),
                    b_n1.jitter_backoff(Duration::from_millis(200)),
                )
            })
            .collect();
        let seq_n2: Vec<Uuid> = (0..16).map(|_| a_n2.gen_uuid_v4()).collect();
        let seq_c: Vec<Uuid> = (0..16).map(|_| c_n1.gen_uuid_v4()).collect();

        assert_eq!(seq_a, seq_b);
        assert_ne!(seq_a.iter().map(|t| t.0).collect::<Vec<_>>(), seq_n2);
        assert_ne!(seq_a.iter().map(|t| t.0).collect::<Vec<_>>(), seq_c);
    }

    #[cfg(feature = "dst")]
    #[tokio::test]
    async fn dst_lock_sleep_reset_and_interval_skip_run_in_virtual_time() {
        use rustfs_dst_runtime::clock::SimClock;
        use rustfs_dst_runtime::rng::SimRng;
        use std::task::Poll;

        let sim = SimClock::new();
        let dst = DstLockClock::new(sim.clone(), SimRng::from_seed(77));
        let rt = LockRuntime::from_dst(dst.clone());

        let t0 = rt.now_instant();
        let mut sleep = Box::pin(rt.sleep_until_resettable(t0 + Duration::from_millis(100)));
        assert!(matches!(futures::poll!(&mut sleep), Poll::Pending));
        sim.advance(Duration::from_millis(50));
        assert!(matches!(futures::poll!(&mut sleep), Poll::Pending));
        // Reset deadline to 200ms from t0.
        sleep.as_mut().reset(t0 + Duration::from_millis(200));
        sim.advance(Duration::from_millis(100)); // now at 150ms
        assert!(matches!(futures::poll!(&mut sleep), Poll::Pending));
        sim.advance(Duration::from_millis(50)); // now at 200ms
        assert!(matches!(futures::poll!(&mut sleep), Poll::Ready(())));

        // LockInterval::interval_skip fires immediately on first tick, then skips missed ticks.
        let mut interval = rt.interval_skip(Duration::from_secs(1));
        assert!(matches!(futures::poll!(Box::pin(interval.tick())), Poll::Ready(())));
        sim.advance(Duration::from_secs(5));
        assert!(matches!(futures::poll!(Box::pin(interval.tick())), Poll::Ready(())));
        let mut next_tick = Box::pin(interval.tick());
        assert!(matches!(futures::poll!(&mut next_tick), Poll::Pending));
        sim.advance(Duration::from_secs(1));
        assert!(matches!(futures::poll!(&mut next_tick), Poll::Ready(())));
    }
}
