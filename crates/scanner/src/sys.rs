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

//! Zero-overhead time, timer, and randomness facade for `rustfs-scanner`.
//!
//! When the `dst` feature is disabled (the default for production builds),
//! [`ProdScannerClock`] and [`ScannerRuntime`] are zero-sized types (`0` bytes)
//! that inline directly to `std::time::SystemTime`, `tokio::time`, `rand`, and
//! `Uuid::new_v4`.
//!
//! When the `dst` feature is enabled, [`DstScannerClock`] wraps per-node
//! [`rustfs_dst_runtime::clock::SimClock`] and [`rustfs_dst_runtime::rng::SimRng`]
//! handles so multi-node scanner simulations execute deterministically in
//! virtual time without sharing process-global wall-clock timers or RNG state.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Monotonic instant used internally across `rustfs-scanner`.
///
/// In non-DST builds this aliases [`tokio::time::Instant`] directly with zero
/// layout or call overhead. In `dst` builds it carries either a real Tokio
/// instant or a simulated [`rustfs_dst_runtime::clock::SimInstant`] so default
/// tests and multi-node DST simulations can coexist cleanly in one binary.
#[cfg(not(feature = "dst"))]
pub type ScannerInstant = tokio::time::Instant;

/// Monotonic instant used across `rustfs-scanner` when `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScannerInstant {
    /// Real monotonic instant from Tokio's timer driver.
    Prod(tokio::time::Instant),
    /// Deterministic virtual monotonic instant from `SimClock`.
    Sim(rustfs_dst_runtime::clock::SimInstant),
}

#[cfg(feature = "dst")]
impl ScannerInstant {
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
                debug_assert!(false, "attempted to subtract mismatched ScannerInstant domains");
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
impl From<tokio::time::Instant> for ScannerInstant {
    #[inline]
    fn from(instant: tokio::time::Instant) -> Self {
        Self::Prod(instant)
    }
}

#[cfg(feature = "dst")]
impl std::ops::Add<Duration> for ScannerInstant {
    type Output = Self;

    #[inline]
    fn add(self, rhs: Duration) -> Self::Output {
        match self {
            Self::Prod(instant) => Self::Prod(instant + rhs),
            Self::Sim(instant) => {
                let nanos = u64::try_from(rhs.as_nanos()).unwrap_or(u64::MAX);
                Self::Sim(rustfs_dst_runtime::clock::SimInstant(instant.0.saturating_add(nanos)))
            }
        }
    }
}

#[cfg(feature = "dst")]
impl std::ops::Sub<Duration> for ScannerInstant {
    type Output = Self;

    #[inline]
    fn sub(self, rhs: Duration) -> Self::Output {
        match self {
            Self::Prod(instant) => Self::Prod(instant - rhs),
            Self::Sim(instant) => {
                let nanos = u64::try_from(rhs.as_nanos()).unwrap_or(u64::MAX);
                Self::Sim(rustfs_dst_runtime::clock::SimInstant(instant.0.saturating_sub(nanos)))
            }
        }
    }
}

#[cfg(feature = "dst")]
impl PartialOrd for ScannerInstant {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(feature = "dst")]
impl Ord for ScannerInstant {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Prod(lhs), Self::Prod(rhs)) => lhs.cmp(rhs),
            (Self::Sim(lhs), Self::Sim(rhs)) => lhs.cmp(rhs),
            (Self::Prod(_), Self::Sim(_)) => std::cmp::Ordering::Less,
            (Self::Sim(_), Self::Prod(_)) => std::cmp::Ordering::Greater,
        }
    }
}

/// Timeout error returned by [`ScannerClock::timeout`] and [`ScannerRuntime::timeout`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TimeoutElapsed;

impl std::fmt::Display for TimeoutElapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for TimeoutElapsed {}

/// Clock, timer, and randomness abstraction for `rustfs-scanner`.
pub trait ScannerClock: Send + Sync + Clone + 'static {
    /// Current wall-clock timestamp.
    fn now_system(&self) -> SystemTime;

    /// Current monotonic instant.
    fn now_instant(&self) -> ScannerInstant;

    /// Asynchronously sleep for `dur`.
    fn sleep(&self, dur: Duration) -> impl Future<Output = ()> + Send;

    /// Asynchronously sleep until `deadline`.
    fn sleep_until(&self, deadline: ScannerInstant) -> impl Future<Output = ()> + Send;

    /// Run `fut` with a deadline of `dur`.
    fn timeout<F>(&self, dur: Duration, fut: F) -> impl Future<Output = Result<F::Output, TimeoutElapsed>> + Send
    where
        F: Future + Send;

    /// Draw a random `u64`.
    fn next_u64(&self) -> u64;

    /// Draw a uniform floating-point value in `[0.0, 1.0)`.
    fn next_f64(&self) -> f64;

    /// Draw a random `u64` uniformly in `[low, high)`.
    ///
    /// Returns `low` when `low >= high`.
    fn gen_range_u64(&self, low: u64, high: u64) -> u64;

    /// Generate a version-4 UUID.
    fn gen_uuid_v4(&self) -> Uuid;
}

/// Zero-sized production clock backed directly by `std::time`, `tokio::time`,
/// `rand`, and `Uuid::new_v4`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProdScannerClock;

#[cfg(not(feature = "dst"))]
const _: () = assert!(std::mem::size_of::<ProdScannerClock>() == 0);

#[inline(always)]
fn unbiased_range_u64(mut draw: impl FnMut() -> u64, low: u64, high: u64) -> u64 {
    if low >= high {
        return low;
    }
    let span = high - low;
    if span == u64::MAX {
        return low.wrapping_add(draw());
    }
    let zone = u64::MAX - (u64::MAX % span);
    loop {
        let value = draw();
        if value < zone {
            return low + (value % span);
        }
    }
}

#[cfg(feature = "dst")]
#[inline(always)]
fn u64_to_unit_f64(bits: u64) -> f64 {
    // 53 bits of uniform mantissa mapped cleanly into [0.0, 1.0).
    let mantissa = bits >> 11;
    (mantissa as f64) * (1.0 / ((1_u64 << 53) as f64))
}

impl ScannerClock for ProdScannerClock {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        SystemTime::now()
    }

    #[inline(always)]
    fn now_instant(&self) -> ScannerInstant {
        #[cfg(not(feature = "dst"))]
        {
            tokio::time::Instant::now()
        }
        #[cfg(feature = "dst")]
        {
            ScannerInstant::Prod(tokio::time::Instant::now())
        }
    }

    #[inline(always)]
    fn sleep(&self, dur: Duration) -> impl Future<Output = ()> + Send {
        tokio::time::sleep(dur)
    }

    #[cfg(not(feature = "dst"))]
    #[inline(always)]
    fn sleep_until(&self, deadline: ScannerInstant) -> impl Future<Output = ()> + Send {
        tokio::time::sleep_until(deadline)
    }

    #[cfg(feature = "dst")]
    #[inline(always)]
    async fn sleep_until(&self, deadline: ScannerInstant) {
        match deadline {
            ScannerInstant::Prod(instant) => tokio::time::sleep_until(instant).await,
            ScannerInstant::Sim(_) => {
                debug_assert!(false, "ProdScannerClock::sleep_until called with Sim instant");
            }
        }
    }

    #[inline(always)]
    async fn timeout<F>(&self, dur: Duration, fut: F) -> Result<F::Output, TimeoutElapsed>
    where
        F: Future + Send,
    {
        tokio::time::timeout(dur, fut).await.map_err(|_| TimeoutElapsed)
    }

    #[inline(always)]
    fn next_u64(&self) -> u64 {
        rand::random::<u64>()
    }

    #[inline(always)]
    fn next_f64(&self) -> f64 {
        rand::random::<f64>()
    }

    #[inline(always)]
    fn gen_range_u64(&self, low: u64, high: u64) -> u64 {
        unbiased_range_u64(rand::random::<u64>, low, high)
    }

    #[inline(always)]
    fn gen_uuid_v4(&self) -> Uuid {
        Uuid::new_v4()
    }
}

/// Deterministic simulation clock and RNG handle scoped to a single simulated node.
///
/// Use [`DstScannerClock::for_node`] to derive per-node handles sharing the same
/// global simulation timeline while allowing independent per-node wall-clock
/// skew, monotonic drift, and domain-separated RNG streams.
#[cfg(feature = "dst")]
#[derive(Clone, Debug)]
pub struct DstScannerClock {
    clock: rustfs_dst_runtime::clock::SimClock,
    rng: rustfs_dst_runtime::rng::SimRng,
}

#[cfg(feature = "dst")]
impl DstScannerClock {
    /// Create a simulated scanner clock/RNG backed by `SimClock` and `SimRng`.
    pub fn new(clock: rustfs_dst_runtime::clock::SimClock, rng: rustfs_dst_runtime::rng::SimRng) -> Self {
        Self { clock, rng }
    }

    /// Derive a node-scoped deterministic clock sharing the underlying global
    /// `SimClock` timeline with an isolated domain-separated RNG sub-stream.
    pub fn for_node(&self, node_id: impl AsRef<str>) -> Self {
        let id = node_id.as_ref();
        Self {
            clock: self.clock.for_node(id),
            rng: self.rng.fork(&format!("scanner-node:{id}")),
        }
    }

    /// Underlying shared [`rustfs_dst_runtime::clock::SimClock`].
    #[inline]
    pub fn sim_clock(&self) -> &rustfs_dst_runtime::clock::SimClock {
        &self.clock
    }

    /// Underlying [`rustfs_dst_runtime::rng::SimRng`].
    #[inline]
    pub fn sim_rng(&self) -> &rustfs_dst_runtime::rng::SimRng {
        &self.rng
    }
}

#[cfg(feature = "dst")]
impl ScannerClock for DstScannerClock {
    #[inline]
    fn now_system(&self) -> SystemTime {
        use rustfs_dst_runtime::clock::Clock as _;
        self.clock.now_system()
    }

    #[inline]
    fn now_instant(&self) -> ScannerInstant {
        use rustfs_dst_runtime::clock::Clock as _;
        ScannerInstant::Sim(self.clock.now_instant())
    }

    fn sleep(&self, dur: Duration) -> impl Future<Output = ()> + Send {
        let clock = self.clock.clone();
        async move {
            use rustfs_dst_runtime::clock::Clock as _;
            clock.sleep(dur).await;
        }
    }

    fn sleep_until(&self, deadline: ScannerInstant) -> impl Future<Output = ()> + Send {
        let clock = self.clock.clone();
        async move {
            use rustfs_dst_runtime::clock::Clock as _;
            match deadline {
                ScannerInstant::Sim(_) => loop {
                    let now = ScannerInstant::Sim(clock.now_instant());
                    let remaining = deadline.saturating_duration_since(now);
                    if remaining.is_zero() {
                        return;
                    }
                    clock.sleep(remaining).await;
                },
                ScannerInstant::Prod(instant) => {
                    tokio::time::sleep_until(instant).await;
                }
            }
        }
    }

    fn timeout<F>(&self, dur: Duration, fut: F) -> impl Future<Output = Result<F::Output, TimeoutElapsed>> + Send
    where
        F: Future + Send,
    {
        let sleep_fut = self.sleep(dur);
        async move {
            tokio::pin!(fut);
            tokio::pin!(sleep_fut);
            tokio::select! {
                biased;
                output = &mut fut => Ok(output),
                () = &mut sleep_fut => Err(TimeoutElapsed),
            }
        }
    }

    fn next_u64(&self) -> u64 {
        use rustfs_dst_runtime::rng::RngSource as _;
        self.rng.next_u64()
    }

    fn next_f64(&self) -> f64 {
        u64_to_unit_f64(self.next_u64())
    }

    fn gen_range_u64(&self, low: u64, high: u64) -> u64 {
        use rustfs_dst_runtime::rng::RngSource as _;
        unbiased_range_u64(|| self.rng.next_u64(), low, high)
    }

    fn gen_uuid_v4(&self) -> Uuid {
        use rustfs_dst_runtime::rng::RngSource as _;
        self.rng.gen_uuid_v4()
    }
}

/// Concrete runtime facade carried by `rustfs-scanner` sleepers, budgets, and loops.
///
/// Under default features (`not(feature = "dst")`), this is a **0-byte** ZST
/// wrapper around [`ProdScannerClock`]. Under `feature = "dst"`, it dynamically
/// dispatches between [`ProdScannerClock`] and [`DstScannerClock`] so existing
/// production/unit tests and deterministic multi-node simulations coexist with
/// zero generic parameter cascade.
#[cfg(not(feature = "dst"))]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ScannerRuntime;

/// Concrete runtime facade carried by `rustfs-scanner` sleepers, budgets, and loops
/// when `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
#[derive(Clone, Debug, Default)]
pub enum ScannerRuntime {
    /// Production wall/monotonic clock and OS-seeded RNG.
    #[default]
    Prod,
    /// Per-node deterministic simulation clock and seeded RNG.
    Dst(DstScannerClock),
}

#[cfg(not(feature = "dst"))]
const _: () = assert!(std::mem::size_of::<ScannerRuntime>() == 0);

impl ScannerRuntime {
    /// Construct the zero-overhead production runtime.
    #[inline(always)]
    pub const fn prod() -> Self {
        #[cfg(not(feature = "dst"))]
        {
            Self
        }
        #[cfg(feature = "dst")]
        {
            Self::Prod
        }
    }

    /// Construct a deterministic simulation runtime backed by `DstScannerClock`.
    #[cfg(feature = "dst")]
    #[inline]
    pub const fn dst(clock: DstScannerClock) -> Self {
        Self::Dst(clock)
    }

    /// Returns `true` if this runtime is backed by a simulated DST clock/RNG.
    #[inline(always)]
    pub const fn is_dst(&self) -> bool {
        #[cfg(not(feature = "dst"))]
        {
            false
        }
        #[cfg(feature = "dst")]
        {
            matches!(self, Self::Dst(_))
        }
    }

    /// Access the underlying [`DstScannerClock`] when running in DST mode.
    #[cfg(feature = "dst")]
    #[inline]
    pub fn as_dst(&self) -> Option<&DstScannerClock> {
        match self {
            Self::Prod => None,
            Self::Dst(clock) => Some(clock),
        }
    }

    /// Current wall-clock time as seconds since [`UNIX_EPOCH`].
    #[inline(always)]
    pub fn now_unix_secs(&self) -> u64 {
        self.now_system().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
    }

    /// Current wall-clock time as milliseconds since [`UNIX_EPOCH`].
    #[inline(always)]
    pub fn now_unix_millis(&self) -> u64 {
        self.now_system()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
    }

    /// Monotonic duration elapsed since `earlier`.
    #[inline(always)]
    pub fn elapsed(&self, earlier: ScannerInstant) -> Duration {
        self.now_instant().saturating_duration_since(earlier)
    }

    /// Run `fut` until `deadline` is reached on this runtime's monotonic clock.
    #[inline(always)]
    pub async fn timeout_at<F>(&self, deadline: ScannerInstant, fut: F) -> Result<F::Output, TimeoutElapsed>
    where
        F: Future + Send,
    {
        let sleep_fut = self.sleep_until(deadline);
        tokio::pin!(fut);
        tokio::pin!(sleep_fut);
        tokio::select! {
            biased;
            output = &mut fut => Ok(output),
            () = &mut sleep_fut => Err(TimeoutElapsed),
        }
    }

    /// Compute a uniformly jittered duration in `[min, max]`.
    #[inline(always)]
    pub fn jitter_range(&self, min: Duration, max: Duration) -> Duration {
        if min >= max {
            return min;
        }
        let min_ns = u64::try_from(min.as_nanos()).unwrap_or(u64::MAX);
        let max_ns = u64::try_from(max.as_nanos()).unwrap_or(u64::MAX);
        let chosen = self.gen_range_u64(min_ns, max_ns.saturating_add(1));
        Duration::from_nanos(chosen)
    }

    /// Compute an exponentially backed-off duration with full jitter up to `cap`.
    #[inline(always)]
    pub fn jitter_backoff(&self, base: Duration, attempt: u32, cap: Duration) -> Duration {
        if base.is_zero() || cap.is_zero() {
            return Duration::ZERO;
        }
        let shift = attempt.min(31);
        let scaled = base.saturating_mul(1_u32 << shift).min(cap);
        let half = scaled / 2;
        self.jitter_range(half, scaled)
    }

    /// Create a periodic interval timer backed by this runtime.
    #[inline(always)]
    pub fn interval(&self, period: Duration) -> ScannerInterval {
        ScannerInterval::new(self.clone(), period, false)
    }

    /// Create a periodic interval timer with `Delay` missed-tick semantics.
    #[inline(always)]
    pub fn interval_delay(&self, period: Duration) -> ScannerInterval {
        ScannerInterval::new(self.clone(), period, true)
    }
}

impl ScannerClock for ScannerRuntime {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.now_system()
        }
        #[cfg(feature = "dst")]
        match self {
            Self::Prod => ProdScannerClock.now_system(),
            Self::Dst(clock) => clock.now_system(),
        }
    }

    #[inline(always)]
    fn now_instant(&self) -> ScannerInstant {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.now_instant()
        }
        #[cfg(feature = "dst")]
        match self {
            Self::Prod => ProdScannerClock.now_instant(),
            Self::Dst(clock) => clock.now_instant(),
        }
    }

    #[inline(always)]
    fn sleep(&self, dur: Duration) -> impl Future<Output = ()> + Send {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.sleep(dur)
        }
        #[cfg(feature = "dst")]
        {
            let runtime = self.clone();
            async move {
                match runtime {
                    Self::Prod => ProdScannerClock.sleep(dur).await,
                    Self::Dst(clock) => clock.sleep(dur).await,
                }
            }
        }
    }

    #[inline(always)]
    fn sleep_until(&self, deadline: ScannerInstant) -> impl Future<Output = ()> + Send {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.sleep_until(deadline)
        }
        #[cfg(feature = "dst")]
        {
            let runtime = self.clone();
            async move {
                match runtime {
                    Self::Prod => ProdScannerClock.sleep_until(deadline).await,
                    Self::Dst(clock) => clock.sleep_until(deadline).await,
                }
            }
        }
    }

    #[inline(always)]
    fn timeout<F>(&self, dur: Duration, fut: F) -> impl Future<Output = Result<F::Output, TimeoutElapsed>> + Send
    where
        F: Future + Send,
    {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.timeout(dur, fut)
        }
        #[cfg(feature = "dst")]
        {
            let runtime = self.clone();
            async move {
                match runtime {
                    Self::Prod => ProdScannerClock.timeout(dur, fut).await,
                    Self::Dst(clock) => clock.timeout(dur, fut).await,
                }
            }
        }
    }

    #[inline(always)]
    fn next_u64(&self) -> u64 {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.next_u64()
        }
        #[cfg(feature = "dst")]
        match self {
            Self::Prod => ProdScannerClock.next_u64(),
            Self::Dst(clock) => clock.next_u64(),
        }
    }

    #[inline(always)]
    fn next_f64(&self) -> f64 {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.next_f64()
        }
        #[cfg(feature = "dst")]
        match self {
            Self::Prod => ProdScannerClock.next_f64(),
            Self::Dst(clock) => clock.next_f64(),
        }
    }

    #[inline(always)]
    fn gen_range_u64(&self, low: u64, high: u64) -> u64 {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.gen_range_u64(low, high)
        }
        #[cfg(feature = "dst")]
        match self {
            Self::Prod => ProdScannerClock.gen_range_u64(low, high),
            Self::Dst(clock) => clock.gen_range_u64(low, high),
        }
    }

    #[inline(always)]
    fn gen_uuid_v4(&self) -> Uuid {
        #[cfg(not(feature = "dst"))]
        {
            ProdScannerClock.gen_uuid_v4()
        }
        #[cfg(feature = "dst")]
        match self {
            Self::Prod => ProdScannerClock.gen_uuid_v4(),
            Self::Dst(clock) => clock.gen_uuid_v4(),
        }
    }
}

/// Periodic interval timer backed by [`ScannerRuntime`].
///
/// Mirrors `tokio::time::interval`: the first tick completes immediately, and
/// subsequent ticks fire every `period`.
#[cfg(not(feature = "dst"))]
pub struct ScannerInterval {
    inner: tokio::time::Interval,
}

/// Periodic interval timer backed by [`ScannerRuntime`] when `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
pub enum ScannerInterval {
    /// Real Tokio interval timer.
    Prod(tokio::time::Interval),
    /// Deterministic virtual interval timer.
    Sim {
        /// Node-scoped simulated clock.
        clock: DstScannerClock,
        /// Tick period.
        period: Duration,
        /// Next virtual tick deadline.
        next_tick: ScannerInstant,
        /// Whether missed ticks reschedule relative to `now` (`Delay`) vs fixed cadence.
        delay_mode: bool,
    },
}

impl ScannerInterval {
    #[inline(always)]
    fn new(runtime: ScannerRuntime, period: Duration, delay_mode: bool) -> Self {
        let period = period.max(Duration::from_nanos(1));
        #[cfg(not(feature = "dst"))]
        {
            let _ = runtime;
            let mut inner = tokio::time::interval(period);
            if delay_mode {
                inner.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            }
            Self { inner }
        }
        #[cfg(feature = "dst")]
        match runtime {
            ScannerRuntime::Prod => {
                let mut inner = tokio::time::interval(period);
                if delay_mode {
                    inner.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                }
                Self::Prod(inner)
            }
            ScannerRuntime::Dst(clock) => {
                let next_tick = clock.now_instant();
                Self::Sim {
                    clock,
                    period,
                    next_tick,
                    delay_mode,
                }
            }
        }
    }

    /// Wait until the next tick elapses and return its instant.
    #[inline(always)]
    pub async fn tick(&mut self) -> ScannerInstant {
        #[cfg(not(feature = "dst"))]
        {
            self.inner.tick().await
        }
        #[cfg(feature = "dst")]
        match self {
            Self::Prod(inner) => ScannerInstant::Prod(inner.tick().await),
            Self::Sim {
                clock,
                period,
                next_tick,
                delay_mode,
            } => {
                let target = *next_tick;
                clock.sleep_until(target).await;
                let now = clock.now_instant();
                *next_tick = if *delay_mode { now + *period } else { target + *period };
                now
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[cfg(not(feature = "dst"))]
    fn scanner_runtime_is_zero_sized_in_production() {
        assert_eq!(std::mem::size_of::<ProdScannerClock>(), 0);
        assert_eq!(std::mem::size_of::<ScannerRuntime>(), 0);
    }

    #[test]
    fn prod_scanner_runtime_generates_valid_ranges_and_uuids() {
        let rt = ScannerRuntime::prod();
        for _ in 0..32 {
            let v = rt.gen_range_u64(10, 20);
            assert!((10..20).contains(&v));
            let f = rt.next_f64();
            assert!((0.0..1.0).contains(&f));
        }
        assert_eq!(rt.gen_range_u64(7, 7), 7);
        assert_eq!(rt.gen_range_u64(9, 4), 9);
        assert_ne!(rt.gen_uuid_v4(), rt.gen_uuid_v4());
    }

    #[cfg(feature = "dst")]
    #[tokio::test]
    async fn dst_scanner_runtime_reproduces_and_sleeps_in_virtual_time() {
        use rustfs_dst_runtime::clock::SimClock;
        use rustfs_dst_runtime::rng::SimRng;

        let clock1 = SimClock::with_epoch_ms(1_700_000_000_000);
        let clock2 = SimClock::with_epoch_ms(1_700_000_000_000);
        let rt1 = ScannerRuntime::dst(DstScannerClock::new(clock1.clone(), SimRng::from_seed(42)).for_node("node-1"));
        let rt2 = ScannerRuntime::dst(DstScannerClock::new(clock2.clone(), SimRng::from_seed(42)).for_node("node-1"));

        assert_eq!(rt1.gen_uuid_v4(), rt2.gen_uuid_v4());
        assert_eq!(rt1.next_u64(), rt2.next_u64());
        assert_eq!(rt1.next_f64().to_bits(), rt2.next_f64().to_bits());
        assert_eq!(
            rt1.jitter_backoff(Duration::from_secs(1), 3, Duration::from_secs(30)),
            rt2.jitter_backoff(Duration::from_secs(1), 3, Duration::from_secs(30)),
        );

        let wall_start = std::time::Instant::now();
        let sleep_rt = rt1.clone();
        let waiter = tokio::spawn(async move {
            let t0 = sleep_rt.now_instant();
            sleep_rt.sleep(Duration::from_secs(120)).await;
            sleep_rt.elapsed(t0)
        });
        tokio::task::yield_now().await;
        clock1.advance(Duration::from_secs(120));
        let simulated_elapsed = waiter.await.expect("sleep task");
        assert_eq!(simulated_elapsed, Duration::from_secs(120));
        assert!(wall_start.elapsed() < Duration::from_secs(1));
    }
}
