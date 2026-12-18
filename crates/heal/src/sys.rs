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

//! Zero-overhead time, timer, and randomness facade for `rustfs-heal`.
//!
//! When the `dst` feature is disabled (the default for production builds),
//! [`ProdHealClock`] and [`HealRuntime`] are zero-sized types (`0` bytes) that
//! inline directly to `std::time::SystemTime`, `tokio::time`, and `Uuid::new_v4`.
//!
//! When the `dst` feature is enabled, [`DstHealClock`] wraps per-node
//! [`rustfs_dst_runtime::clock::SimClock`] and [`rustfs_dst_runtime::rng::SimRng`]
//! handles so multi-node heal simulations execute deterministically in virtual
//! time with independent per-node wall-clock skew and monotonic drift while
//! leaving default (`Prod`) callers unaffected.

use std::future::Future;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use uuid::Uuid;

/// Monotonic instant used internally across `rustfs-heal`.
///
/// In non-DST builds this aliases [`tokio::time::Instant`] directly with zero
/// layout or call overhead. In `dst` builds it carries either a real Tokio
/// instant or a simulated [`rustfs_dst_runtime::clock::SimInstant`] so default
/// tests and multi-node DST simulations can coexist cleanly in one binary.
#[cfg(not(feature = "dst"))]
pub type HealInstant = tokio::time::Instant;

/// Monotonic instant used across `rustfs-heal` when `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HealInstant {
    Prod(tokio::time::Instant),
    Sim(rustfs_dst_runtime::clock::SimInstant),
}

#[cfg(feature = "dst")]
impl HealInstant {
    /// Wrap a real Tokio monotonic instant.
    #[inline]
    pub const fn from_tokio(instant: tokio::time::Instant) -> Self {
        Self::Prod(instant)
    }

    #[cfg(test)]
    #[inline]
    pub(crate) fn now() -> Self {
        Self::Prod(tokio::time::Instant::now())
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
                debug_assert!(false, "attempted to subtract mismatched HealInstant domains");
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
impl From<tokio::time::Instant> for HealInstant {
    #[inline]
    fn from(instant: tokio::time::Instant) -> Self {
        Self::Prod(instant)
    }
}

#[cfg(feature = "dst")]
impl std::ops::Add<Duration> for HealInstant {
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
impl std::ops::Sub<Duration> for HealInstant {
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
impl PartialOrd for HealInstant {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(feature = "dst")]
impl Ord for HealInstant {
    #[inline]
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        match (self, other) {
            (Self::Prod(lhs), Self::Prod(rhs)) => lhs.cmp(rhs),
            (Self::Sim(lhs), Self::Sim(rhs)) => lhs.cmp(rhs),
            (Self::Prod(_), Self::Sim(_)) => {
                debug_assert!(false, "attempted to compare mismatched HealInstant domains");
                std::cmp::Ordering::Less
            }
            (Self::Sim(_), Self::Prod(_)) => {
                debug_assert!(false, "attempted to compare mismatched HealInstant domains");
                std::cmp::Ordering::Greater
            }
        }
    }
}

/// Zero-overhead time and randomness abstraction for `rustfs-heal`.
pub trait HealClock: Send + Sync + Clone + std::fmt::Debug + 'static {
    /// Current wall-clock timestamp (subject to NTP step jumps).
    fn now_system(&self) -> SystemTime;

    /// Current monotonic timestamp used for task timeouts, backoff, and cooldowns.
    fn now_instant(&self) -> HealInstant;

    /// Suspend for `duration`.
    fn sleep(&self, duration: Duration) -> impl Future<Output = ()> + Send;

    /// Suspend until `deadline`.
    fn sleep_until(&self, deadline: HealInstant) -> impl Future<Output = ()> + Send;

    /// Run `fut` bounded by `duration`, returning `Err(())` on expiration.
    fn timeout<F, T>(&self, duration: Duration, fut: F) -> impl Future<Output = std::result::Result<T, ()>> + Send
    where
        F: Future<Output = T> + Send;

    /// Run `fut` bounded by absolute `deadline`, returning `Err(())` on expiration.
    fn timeout_at<F, T>(&self, deadline: HealInstant, fut: F) -> impl Future<Output = std::result::Result<T, ()>> + Send
    where
        F: Future<Output = T> + Send;

    /// Generate an RFC 4122 version-4 UUID.
    fn gen_uuid_v4(&self) -> Uuid;

    /// Generate a uniform 64-bit random integer.
    fn next_u64(&self) -> u64;

    /// Generate a uniform integer in the inclusive range `low..=high_inclusive`.
    fn gen_range_u64(&self, low: u64, high_inclusive: u64) -> u64 {
        if high_inclusive <= low {
            return low;
        }
        let span = high_inclusive - low;
        if span == u64::MAX {
            return self.next_u64();
        }
        let bound = span + 1;
        let zone = u64::MAX - (u64::MAX % bound);
        loop {
            let value = self.next_u64();
            if value < zone {
                return low + (value % bound);
            }
        }
    }

    /// Sample a jittered backoff duration in `[base / 2, base]`.
    fn jitter_backoff(&self, base: Duration) -> Duration {
        let base_nanos = u64::try_from(base.as_nanos()).unwrap_or(u64::MAX);
        if base_nanos == 0 {
            return Duration::ZERO;
        }
        let half = base_nanos / 2;
        Duration::from_nanos(self.gen_range_u64(half, base_nanos))
    }

    /// Sample a jittered duration in `[floor, ceiling]`.
    fn jitter_range(&self, floor: Duration, ceiling: Duration) -> Duration {
        if ceiling <= floor {
            return floor;
        }
        let low = u64::try_from(floor.as_nanos()).unwrap_or(u64::MAX);
        let high = u64::try_from(ceiling.as_nanos()).unwrap_or(u64::MAX);
        Duration::from_nanos(self.gen_range_u64(low, high))
    }
}

/// Extract 64 unbiased random bits from `Uuid::new_v4()` (skipping version byte 6
/// and variant byte 8) without adding extra production RNG dependencies.
#[inline(always)]
fn prod_next_u64() -> u64 {
    let b = Uuid::new_v4();
    let bytes = b.as_bytes();
    u64::from_le_bytes([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[7], bytes[9]])
}

/// Zero-sized production clock delegating directly to OS/Tokio primitives.
#[derive(Clone, Copy, Debug, Default)]
pub struct ProdHealClock;

#[cfg(not(feature = "dst"))]
impl HealClock for ProdHealClock {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        SystemTime::now()
    }

    #[inline(always)]
    fn now_instant(&self) -> HealInstant {
        tokio::time::Instant::now()
    }

    #[inline(always)]
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    #[inline(always)]
    async fn sleep_until(&self, deadline: HealInstant) {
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
    async fn timeout_at<F, T>(&self, deadline: HealInstant, fut: F) -> std::result::Result<T, ()>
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
        prod_next_u64()
    }
}

#[cfg(feature = "dst")]
impl HealClock for ProdHealClock {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        SystemTime::now()
    }

    #[inline(always)]
    fn now_instant(&self) -> HealInstant {
        HealInstant::Prod(tokio::time::Instant::now())
    }

    #[inline(always)]
    async fn sleep(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    #[inline(always)]
    async fn sleep_until(&self, deadline: HealInstant) {
        match deadline {
            HealInstant::Prod(inst) => tokio::time::sleep_until(inst).await,
            HealInstant::Sim(_) => {
                debug_assert!(false, "ProdHealClock::sleep_until called with SimInstant");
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
    async fn timeout_at<F, T>(&self, deadline: HealInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        match deadline {
            HealInstant::Prod(inst) => tokio::time::timeout_at(inst, fut).await.map_err(|_| ()),
            HealInstant::Sim(_) => {
                debug_assert!(false, "ProdHealClock::timeout_at called with SimInstant");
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
        prod_next_u64()
    }
}

/// Deterministic simulation clock and RNG handle for a simulated RustFS heal node.
///
/// Use [`DstHealClock::for_node`] to derive per-node handles sharing the same
/// global simulation timeline while allowing independent per-node wall-clock
/// skew, monotonic drift, and domain-separated RNG streams.
#[cfg(feature = "dst")]
#[derive(Clone, Debug)]
pub struct DstHealClock {
    clock: rustfs_dst_runtime::clock::SimClock,
    rng: rustfs_dst_runtime::rng::SimRng,
}

#[cfg(feature = "dst")]
impl DstHealClock {
    /// Create a new deterministic heal clock backed by `SimClock` and `SimRng`.
    pub fn new(clock: rustfs_dst_runtime::clock::SimClock, rng: rustfs_dst_runtime::rng::SimRng) -> Self {
        Self { clock, rng }
    }

    /// Derive a node-scoped deterministic clock sharing the underlying global
    /// `SimClock` timeline with an isolated domain-separated RNG sub-stream.
    pub fn for_node(&self, node_id: impl AsRef<str>) -> Self {
        let id = node_id.as_ref();
        Self {
            clock: self.clock.for_node(id),
            rng: self.rng.fork(&format!("heal-node:{id}")),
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
}

#[cfg(feature = "dst")]
impl HealClock for DstHealClock {
    #[inline]
    fn now_system(&self) -> SystemTime {
        use rustfs_dst_runtime::clock::Clock as _;
        self.clock.now_system()
    }

    #[inline]
    fn now_instant(&self) -> HealInstant {
        use rustfs_dst_runtime::clock::Clock as _;
        HealInstant::Sim(self.clock.now_instant())
    }

    async fn sleep(&self, duration: Duration) {
        use rustfs_dst_runtime::clock::Clock as _;
        self.clock.sleep(duration).await;
    }

    async fn sleep_until(&self, deadline: HealInstant) {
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

    async fn timeout_at<F, T>(&self, deadline: HealInstant, fut: F) -> std::result::Result<T, ()>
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
}

/// Runtime facade carried by heal managers, tasks, pacers, MRF consumers, and resume loops.
///
/// Strictly zero-sized (`0` bytes) when `not(feature = "dst")`.
#[cfg(not(feature = "dst"))]
#[derive(Clone, Debug, Default)]
pub struct HealRuntime {
    _private: (),
}

#[cfg(not(feature = "dst"))]
const _: () = assert!(std::mem::size_of::<HealRuntime>() == 0);

/// Runtime facade carried by heal managers, tasks, pacers, MRF consumers, and resume loops
/// when `feature = "dst"` is enabled.
#[cfg(feature = "dst")]
#[derive(Clone, Debug, Default)]
pub enum HealRuntime {
    #[default]
    Prod,
    Dst(DstHealClock),
}

/// Periodic timer compatible with both Tokio production time and `SimClock`.
#[cfg(not(feature = "dst"))]
pub(crate) struct HealInterval(tokio::time::Interval);

#[cfg(not(feature = "dst"))]
impl HealInterval {
    #[inline(always)]
    pub(crate) async fn tick(&mut self) {
        self.0.tick().await;
    }
}

/// Periodic timer compatible with both Tokio production time and `SimClock`.
#[cfg(feature = "dst")]
pub(crate) enum HealInterval {
    Prod(tokio::time::Interval),
    Dst {
        clock: DstHealClock,
        next_tick: HealInstant,
        period: Duration,
        skip_missed: bool,
    },
}

#[cfg(feature = "dst")]
impl HealInterval {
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

impl HealRuntime {
    /// Construct the zero-overhead production runtime.
    #[inline(always)]
    pub const fn prod() -> Self {
        #[cfg(not(feature = "dst"))]
        {
            Self { _private: () }
        }
        #[cfg(feature = "dst")]
        {
            Self::Prod
        }
    }

    /// Wrap a deterministic simulation clock into a [`HealRuntime`].
    #[cfg(feature = "dst")]
    #[inline]
    pub const fn dst(clock: DstHealClock) -> Self {
        Self::Dst(clock)
    }

    /// Wrap a deterministic simulation clock into a [`HealRuntime`].
    #[cfg(feature = "dst")]
    #[inline]
    pub fn from_dst(clock: DstHealClock) -> Self {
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

    /// Return the underlying [`DstHealClock`] when running in simulation mode.
    #[cfg(feature = "dst")]
    #[inline]
    pub fn dst_clock(&self) -> Option<&DstHealClock> {
        match self {
            Self::Prod => None,
            Self::Dst(clock) => Some(clock),
        }
    }

    /// Current wall-clock seconds since UNIX epoch.
    #[inline(always)]
    pub fn now_unix_secs(&self) -> u64 {
        self.now_system().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs()
    }

    /// Current wall-clock milliseconds since UNIX epoch.
    #[inline(always)]
    pub fn now_unix_millis(&self) -> u64 {
        self.now_system()
            .duration_since(UNIX_EPOCH)
            .map(|duration| u64::try_from(duration.as_millis()).unwrap_or(u64::MAX))
            .unwrap_or_default()
    }

    /// Monotonic duration elapsed since `earlier`.
    #[inline(always)]
    pub fn elapsed(&self, earlier: HealInstant) -> Duration {
        self.now_instant().saturating_duration_since(earlier)
    }

    /// Create a periodic timer whose first tick is immediate with default burst/delay behavior.
    #[inline(always)]
    pub(crate) fn interval(&self, period: Duration) -> HealInterval {
        #[cfg(not(feature = "dst"))]
        {
            HealInterval(tokio::time::interval(period))
        }
        #[cfg(feature = "dst")]
        {
            match self {
                Self::Prod => HealInterval::Prod(tokio::time::interval(period)),
                Self::Dst(clock) => HealInterval::Dst {
                    next_tick: clock.now_instant(),
                    clock: clock.clone(),
                    period,
                    skip_missed: false,
                },
            }
        }
    }

    /// Create a periodic timer whose first tick is immediate and missed ticks delay the next tick.
    #[inline(always)]
    pub(crate) fn interval_delay(&self, period: Duration) -> HealInterval {
        #[cfg(not(feature = "dst"))]
        {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            HealInterval(ticker)
        }
        #[cfg(feature = "dst")]
        {
            match self {
                Self::Prod => {
                    let mut ticker = tokio::time::interval(period);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                    HealInterval::Prod(ticker)
                }
                Self::Dst(clock) => HealInterval::Dst {
                    next_tick: clock.now_instant(),
                    clock: clock.clone(),
                    period,
                    skip_missed: false,
                },
            }
        }
    }

    /// Create a periodic timer whose first tick is immediate and missed ticks are skipped.
    #[allow(dead_code)]
    #[inline(always)]
    pub(crate) fn interval_skip(&self, period: Duration) -> HealInterval {
        #[cfg(not(feature = "dst"))]
        {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            HealInterval(ticker)
        }
        #[cfg(feature = "dst")]
        {
            match self {
                Self::Prod => {
                    let mut ticker = tokio::time::interval(period);
                    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
                    HealInterval::Prod(ticker)
                }
                Self::Dst(clock) => HealInterval::Dst {
                    next_tick: clock.now_instant(),
                    clock: clock.clone(),
                    period,
                    skip_missed: true,
                },
            }
        }
    }
}

#[cfg(not(feature = "dst"))]
impl HealClock for HealRuntime {
    #[inline(always)]
    fn now_system(&self) -> SystemTime {
        ProdHealClock.now_system()
    }

    #[inline(always)]
    fn now_instant(&self) -> HealInstant {
        ProdHealClock.now_instant()
    }

    #[inline(always)]
    async fn sleep(&self, duration: Duration) {
        ProdHealClock.sleep(duration).await;
    }

    #[inline(always)]
    async fn sleep_until(&self, deadline: HealInstant) {
        ProdHealClock.sleep_until(deadline).await;
    }

    #[inline(always)]
    async fn timeout<F, T>(&self, duration: Duration, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        ProdHealClock.timeout(duration, fut).await
    }

    #[inline(always)]
    async fn timeout_at<F, T>(&self, deadline: HealInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        ProdHealClock.timeout_at(deadline, fut).await
    }

    #[inline(always)]
    fn gen_uuid_v4(&self) -> Uuid {
        ProdHealClock.gen_uuid_v4()
    }

    #[inline(always)]
    fn next_u64(&self) -> u64 {
        ProdHealClock.next_u64()
    }
}

#[cfg(feature = "dst")]
impl HealClock for HealRuntime {
    #[inline]
    fn now_system(&self) -> SystemTime {
        match self {
            Self::Prod => ProdHealClock.now_system(),
            Self::Dst(clock) => clock.now_system(),
        }
    }

    #[inline]
    fn now_instant(&self) -> HealInstant {
        match self {
            Self::Prod => ProdHealClock.now_instant(),
            Self::Dst(clock) => clock.now_instant(),
        }
    }

    async fn sleep(&self, duration: Duration) {
        match self {
            Self::Prod => ProdHealClock.sleep(duration).await,
            Self::Dst(clock) => clock.sleep(duration).await,
        }
    }

    async fn sleep_until(&self, deadline: HealInstant) {
        match self {
            Self::Prod => ProdHealClock.sleep_until(deadline).await,
            Self::Dst(clock) => clock.sleep_until(deadline).await,
        }
    }

    async fn timeout<F, T>(&self, duration: Duration, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        match self {
            Self::Prod => ProdHealClock.timeout(duration, fut).await,
            Self::Dst(clock) => clock.timeout(duration, fut).await,
        }
    }

    async fn timeout_at<F, T>(&self, deadline: HealInstant, fut: F) -> std::result::Result<T, ()>
    where
        F: Future<Output = T> + Send,
    {
        match self {
            Self::Prod => ProdHealClock.timeout_at(deadline, fut).await,
            Self::Dst(clock) => clock.timeout_at(deadline, fut).await,
        }
    }

    #[inline]
    fn gen_uuid_v4(&self) -> Uuid {
        match self {
            Self::Prod => ProdHealClock.gen_uuid_v4(),
            Self::Dst(clock) => clock.gen_uuid_v4(),
        }
    }

    #[inline]
    fn next_u64(&self) -> u64 {
        match self {
            Self::Prod => ProdHealClock.next_u64(),
            Self::Dst(clock) => clock.next_u64(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prod_heal_runtime_is_zero_sized_and_jitter_is_bounded() {
        assert_eq!(std::mem::size_of::<ProdHealClock>(), 0);
        #[cfg(not(feature = "dst"))]
        assert_eq!(std::mem::size_of::<HealRuntime>(), 0);

        let rt = HealRuntime::default();
        assert!(!rt.is_dst());
        assert_eq!(rt.jitter_backoff(Duration::ZERO), Duration::ZERO);
        for _ in 0..64 {
            let sample = rt.jitter_backoff(Duration::from_millis(100));
            assert!(sample >= Duration::from_millis(50) && sample <= Duration::from_millis(100));
            let ranged = rt.jitter_range(Duration::from_millis(20), Duration::from_millis(40));
            assert!(ranged >= Duration::from_millis(20) && ranged <= Duration::from_millis(40));
        }
    }

    #[cfg(feature = "dst")]
    #[test]
    fn dst_heal_clock_is_deterministic_and_node_isolated() {
        use rustfs_dst_runtime::clock::SimClock;
        use rustfs_dst_runtime::rng::SimRng;

        let make = |seed: u64| DstHealClock::new(SimClock::new(), SimRng::from_seed(seed));
        let a = make(101);
        let b = make(101);
        let c = make(202);

        let a_n1 = a.for_node("n1");
        let b_n1 = b.for_node("n1");
        let a_n2 = a.for_node("n2");
        let c_n1 = c.for_node("n1");

        let seq_a: Vec<(Uuid, u64, Duration)> = (0..16)
            .map(|_| {
                (
                    a_n1.gen_uuid_v4(),
                    a_n1.gen_range_u64(10, 500),
                    a_n1.jitter_backoff(Duration::from_millis(400)),
                )
            })
            .collect();
        let seq_b: Vec<(Uuid, u64, Duration)> = (0..16)
            .map(|_| {
                (
                    b_n1.gen_uuid_v4(),
                    b_n1.gen_range_u64(10, 500),
                    b_n1.jitter_backoff(Duration::from_millis(400)),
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
    async fn dst_heal_interval_and_timeout_run_in_virtual_time() {
        use rustfs_dst_runtime::clock::SimClock;
        use rustfs_dst_runtime::rng::SimRng;
        use std::task::Poll;

        let sim = SimClock::new();
        let dst = DstHealClock::new(sim.clone(), SimRng::from_seed(7));
        let rt = HealRuntime::from_dst(dst);
        assert!(rt.is_dst());

        let mut ticker = rt.interval_delay(Duration::from_secs(5));
        assert!(matches!(futures::poll!(Box::pin(ticker.tick())), Poll::Ready(())));
        let mut second_tick = Box::pin(ticker.tick());
        assert!(matches!(futures::poll!(&mut second_tick), Poll::Pending));
        sim.advance(Duration::from_secs(4));
        assert!(matches!(futures::poll!(&mut second_tick), Poll::Pending));
        sim.advance(Duration::from_secs(1));
        assert!(matches!(futures::poll!(&mut second_tick), Poll::Ready(())));

        let mut timed = Box::pin(rt.timeout(Duration::from_secs(10), std::future::pending::<()>()));
        assert!(matches!(futures::poll!(&mut timed), Poll::Pending));
        sim.advance(Duration::from_secs(10));
        assert!(matches!(futures::poll!(&mut timed), Poll::Ready(Err(()))));
    }
}
