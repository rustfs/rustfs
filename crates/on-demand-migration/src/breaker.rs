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

//! Per-bucket three-state circuit breaker protecting an on-demand migration
//! source (rustfs/backlog#2152).
//!
//! `Closed` lets every request through and counts consecutive failures
//! inside a sliding window; reaching the threshold opens the breaker. `Open`
//! rejects everything until the open duration elapses, then moves to
//! `HalfOpen`, which admits a single probe: success closes the breaker,
//! failure re-opens it. Timing uses `tokio::time::Instant` so tests can drive
//! it with `tokio::time::pause`.
//!
//! Only transport-level failures count (`Throttled`, `Timeout`, `Connect`,
//! `ServerError`). `NotFound` is a healthy answer and resets the failure
//! streak; `AccessDenied`, `Unsupported` and `Other` are configuration or
//! object problems that neither open nor close the breaker.

use super::source_client::SourceError;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;

/// Consecutive counted failures that open the breaker.
pub const BREAKER_FAILURE_THRESHOLD: u32 = 5;
/// Failures further apart than this do not accumulate.
pub const BREAKER_FAILURE_WINDOW: Duration = Duration::from_secs(30);
/// How long an open breaker rejects before admitting a probe.
pub const BREAKER_OPEN_DURATION: Duration = Duration::from_secs(30);
/// Probes admitted while half-open.
pub const BREAKER_HALF_OPEN_MAX_PROBES: u32 = 1;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BreakerState {
    Closed,
    Open,
    HalfOpen,
}

impl BreakerState {
    pub fn as_str(self) -> &'static str {
        match self {
            BreakerState::Closed => "closed",
            BreakerState::Open => "open",
            BreakerState::HalfOpen => "half_open",
        }
    }
}

/// A state change the caller may want to log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BreakerTransition {
    pub from: BreakerState,
    pub to: BreakerState,
}

/// How a source result is scored by the breaker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BreakerVerdict {
    /// Resets the failure streak; closes a half-open breaker.
    Success,
    /// Counts toward the threshold; re-opens a half-open breaker.
    Failure,
    /// Leaves the breaker state and failure streak untouched; releases a
    /// consumed half-open probe slot so the source can be probed again.
    Neutral,
}

impl BreakerVerdict {
    /// `None` is a successful source call.
    pub fn for_result(error: Option<&SourceError>) -> Self {
        match error {
            None | Some(SourceError::NotFound) => BreakerVerdict::Success,
            Some(SourceError::Throttled | SourceError::Timeout | SourceError::Connect(_) | SourceError::ServerError(_)) => {
                BreakerVerdict::Failure
            }
            Some(
                SourceError::AccessDenied
                | SourceError::Unsupported(_)
                | SourceError::InvalidPagination(_)
                | SourceError::Other(_),
            ) => BreakerVerdict::Neutral,
        }
    }
}

/// RAII permit for one breaker-admitted request.
///
/// A half-open admission consumes the single probe slot. Dropping the permit
/// without a recorded verdict — a cancelled future, a local error, or a
/// rate-limited list call — records [`BreakerVerdict::Neutral`], releasing the
/// slot so the source can be probed again instead of staying wedged
/// half-open. [`BreakerProbe::record`] consumes the permit with the request's
/// real verdict and disarms the drop release. Both paths are bound to the
/// breaker epoch the permit was admitted in, so a verdict or drop from an
/// earlier epoch can neither close a later half-open probe nor release its
/// slot.
#[derive(Debug)]
pub struct BreakerProbe {
    breaker: Option<Arc<Breaker>>,
    admitted_epoch: u64,
    half_open_probe: bool,
}

impl BreakerProbe {
    fn rejected() -> Self {
        Self {
            breaker: None,
            admitted_epoch: 0,
            half_open_probe: false,
        }
    }

    /// Whether the breaker admitted the request this permit belongs to.
    pub fn is_granted(&self) -> bool {
        self.breaker.is_some()
    }

    /// Scores the request this permit was admitted for and consumes the
    /// permit, returning the breaker transition it caused, if any. A verdict
    /// from an epoch the breaker has already left is ignored.
    pub fn record(mut self, verdict: BreakerVerdict) -> Option<BreakerTransition> {
        let half_open_owner = self.half_open_probe;
        self.half_open_probe = false;
        let breaker = self.breaker.take()?;
        breaker.record_admitted(self.admitted_epoch, half_open_owner, verdict)
    }
}

impl Drop for BreakerProbe {
    fn drop(&mut self) {
        if self.half_open_probe
            && let Some(breaker) = self.breaker.take()
        {
            breaker.release_half_open_slot(self.admitted_epoch);
        }
    }
}

#[derive(Debug)]
struct Inner {
    state: BreakerState,
    /// Incremented on every state transition, so permits from an earlier
    /// breaker epoch cannot act on the current one.
    epoch: u64,
    consecutive_failures: u32,
    last_failure_at: Option<Instant>,
    opened_at: Option<Instant>,
    half_open_probes: u32,
}

#[derive(Debug)]
pub struct Breaker {
    inner: Mutex<Inner>,
}

impl Default for Breaker {
    fn default() -> Self {
        Self::new()
    }
}

impl Breaker {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner {
                state: BreakerState::Closed,
                epoch: 0,
                consecutive_failures: 0,
                last_failure_at: None,
                opened_at: None,
                half_open_probes: 0,
            }),
        }
    }

    /// Current state after applying the open-duration timeout.
    pub fn state(&self) -> BreakerState {
        let mut inner = self.inner.lock();
        Self::advance(&mut inner, Instant::now());
        inner.state
    }

    /// Admission for one request that may reach the source right now.
    ///
    /// A granted permit consumes the half-open probe budget and must either be
    /// scored with [`BreakerProbe::record`] or dropped, which releases the
    /// slot. A rejected permit reports `is_granted() == false`.
    pub fn allow_request(self: &Arc<Self>) -> BreakerProbe {
        let mut inner = self.inner.lock();
        Self::advance(&mut inner, Instant::now());
        match inner.state {
            BreakerState::Closed => BreakerProbe {
                breaker: Some(Arc::clone(self)),
                admitted_epoch: inner.epoch,
                half_open_probe: false,
            },
            BreakerState::Open => BreakerProbe::rejected(),
            BreakerState::HalfOpen => {
                if inner.half_open_probes < BREAKER_HALF_OPEN_MAX_PROBES {
                    inner.half_open_probes += 1;
                    BreakerProbe {
                        breaker: Some(Arc::clone(self)),
                        admitted_epoch: inner.epoch,
                        half_open_probe: true,
                    }
                } else {
                    BreakerProbe::rejected()
                }
            }
        }
    }

    /// Applies a permit's verdict only if the breaker is still in the epoch
    /// that admitted the permit.
    fn record_admitted(&self, admitted_epoch: u64, half_open_owner: bool, verdict: BreakerVerdict) -> Option<BreakerTransition> {
        let mut inner = self.inner.lock();
        let now = Instant::now();
        Self::advance(&mut inner, now);
        if inner.epoch != admitted_epoch {
            return None;
        }
        match verdict {
            BreakerVerdict::Success => Self::apply_success(&mut inner, now),
            BreakerVerdict::Failure => Self::apply_failure(&mut inner, now),
            BreakerVerdict::Neutral => {
                if half_open_owner && inner.state == BreakerState::HalfOpen {
                    inner.half_open_probes = inner.half_open_probes.saturating_sub(1);
                }
                None
            }
        }
    }

    /// Releases the half-open slot owned by a dropped permit, unless the
    /// breaker has already left that epoch.
    fn release_half_open_slot(&self, admitted_epoch: u64) {
        let mut inner = self.inner.lock();
        if inner.epoch == admitted_epoch && inner.state == BreakerState::HalfOpen {
            inner.half_open_probes = inner.half_open_probes.saturating_sub(1);
        }
    }

    /// Scores a source result observed without a permit; returns the
    /// transition it caused, if any.
    ///
    /// Ungated results never decide a `HalfOpen` breaker: only the admitted
    /// probe (or dropping its permit) closes or re-opens it, and an ungated
    /// `Neutral` never releases another request's half-open slot.
    pub fn record(&self, verdict: BreakerVerdict) -> Option<BreakerTransition> {
        let mut inner = self.inner.lock();
        let now = Instant::now();
        Self::advance(&mut inner, now);
        if inner.state == BreakerState::HalfOpen {
            return None;
        }
        match verdict {
            BreakerVerdict::Success => Self::apply_success(&mut inner, now),
            BreakerVerdict::Failure => Self::apply_failure(&mut inner, now),
            BreakerVerdict::Neutral => None,
        }
    }

    pub fn record_success(&self) -> Option<BreakerTransition> {
        let mut inner = self.inner.lock();
        let now = Instant::now();
        Self::advance(&mut inner, now);
        Self::apply_success(&mut inner, now)
    }

    pub fn record_failure(&self) -> Option<BreakerTransition> {
        let mut inner = self.inner.lock();
        let now = Instant::now();
        Self::advance(&mut inner, now);
        Self::apply_failure(&mut inner, now)
    }

    fn apply_success(inner: &mut Inner, now: Instant) -> Option<BreakerTransition> {
        inner.consecutive_failures = 0;
        inner.last_failure_at = None;
        match inner.state {
            BreakerState::Closed => None,
            // A success while open can only come from a request admitted
            // before the breaker opened; it says nothing about recovery.
            BreakerState::Open => None,
            BreakerState::HalfOpen => Some(Self::transition(inner, BreakerState::Closed, now)),
        }
    }

    fn apply_failure(inner: &mut Inner, now: Instant) -> Option<BreakerTransition> {
        match inner.state {
            BreakerState::Closed => {
                let within_window = inner
                    .last_failure_at
                    .is_some_and(|last| now.saturating_duration_since(last) <= BREAKER_FAILURE_WINDOW);
                inner.consecutive_failures = if within_window { inner.consecutive_failures + 1 } else { 1 };
                inner.last_failure_at = Some(now);
                if inner.consecutive_failures >= BREAKER_FAILURE_THRESHOLD {
                    Some(Self::transition(inner, BreakerState::Open, now))
                } else {
                    None
                }
            }
            BreakerState::Open => None,
            BreakerState::HalfOpen => Some(Self::transition(inner, BreakerState::Open, now)),
        }
    }

    fn advance(inner: &mut Inner, now: Instant) {
        if inner.state == BreakerState::Open
            && inner
                .opened_at
                .is_some_and(|opened| now.saturating_duration_since(opened) >= BREAKER_OPEN_DURATION)
        {
            Self::transition(inner, BreakerState::HalfOpen, now);
        }
    }

    fn transition(inner: &mut Inner, to: BreakerState, now: Instant) -> BreakerTransition {
        let from = inner.state;
        inner.state = to;
        inner.epoch = inner.epoch.wrapping_add(1);
        match to {
            BreakerState::Open => {
                inner.opened_at = Some(now);
                inner.half_open_probes = 0;
            }
            BreakerState::HalfOpen => {
                inner.half_open_probes = 0;
            }
            BreakerState::Closed => {
                inner.opened_at = None;
                inner.half_open_probes = 0;
                inner.consecutive_failures = 0;
                inner.last_failure_at = None;
            }
        }
        BreakerTransition { from, to }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server_error() -> SourceError {
        SourceError::ServerError(503)
    }

    #[tokio::test(start_paused = true)]
    async fn five_failures_open_then_half_open_after_timeout() {
        let breaker = Arc::new(Breaker::new());
        for i in 0..BREAKER_FAILURE_THRESHOLD - 1 {
            assert_eq!(breaker.record(BreakerVerdict::for_result(Some(&server_error()))), None, "failure {i}");
            assert_eq!(breaker.state(), BreakerState::Closed);
        }
        assert_eq!(
            breaker.record(BreakerVerdict::for_result(Some(&server_error()))),
            Some(BreakerTransition {
                from: BreakerState::Closed,
                to: BreakerState::Open
            })
        );
        assert_eq!(breaker.state(), BreakerState::Open);
        assert!(!breaker.allow_request().is_granted());

        tokio::time::advance(BREAKER_OPEN_DURATION - Duration::from_secs(1)).await;
        assert!(!breaker.allow_request().is_granted());
        assert_eq!(breaker.state(), BreakerState::Open);

        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        let probe = breaker.allow_request();
        assert!(probe.is_granted(), "one probe is admitted");
        assert!(!breaker.allow_request().is_granted(), "second probe is rejected");
    }

    #[tokio::test(start_paused = true)]
    async fn half_open_probe_success_closes_and_failure_reopens() {
        let breaker = Arc::new(Breaker::new());
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert!(probe.is_granted());
        assert_eq!(
            probe.record(BreakerVerdict::Failure),
            Some(BreakerTransition {
                from: BreakerState::HalfOpen,
                to: BreakerState::Open
            })
        );
        assert!(!breaker.allow_request().is_granted());

        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert!(probe.is_granted());
        assert_eq!(
            probe.record(BreakerVerdict::Success),
            Some(BreakerTransition {
                from: BreakerState::HalfOpen,
                to: BreakerState::Closed
            })
        );
        assert_eq!(breaker.state(), BreakerState::Closed);
        assert!(breaker.allow_request().is_granted());
        // The streak restarts from zero after closing.
        for _ in 0..BREAKER_FAILURE_THRESHOLD - 1 {
            assert_eq!(breaker.record_failure(), None);
        }
        assert_eq!(breaker.state(), BreakerState::Closed);
    }

    #[tokio::test(start_paused = true)]
    async fn half_open_neutral_probe_releases_the_probe_budget() {
        let breaker = Arc::new(Breaker::new());
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert!(probe.is_granted());
        assert_eq!(probe.record(BreakerVerdict::Neutral), None);
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        let next = breaker.allow_request();
        assert!(next.is_granted(), "a neutral probe must release its half-open slot for the next request");
        assert!(!breaker.allow_request().is_granted(), "the probe budget is still bounded to one");
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_a_half_open_probe_releases_its_slot() {
        let breaker = Arc::new(Breaker::new());
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert!(probe.is_granted());
        drop(probe);
        assert_eq!(breaker.state(), BreakerState::HalfOpen, "dropping a probe does not score the source");
        assert!(
            breaker.allow_request().is_granted(),
            "a dropped probe must release the half-open slot for the next request"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn recording_a_probe_disarms_the_drop_release() {
        let breaker = Arc::new(Breaker::new());
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert!(probe.is_granted());
        assert_eq!(
            probe.record(BreakerVerdict::Success),
            Some(BreakerTransition {
                from: BreakerState::HalfOpen,
                to: BreakerState::Closed
            })
        );
        assert_eq!(breaker.state(), BreakerState::Closed);

        // Re-open, then record a failure: the consumed permit must not also
        // release a neutral slot when it is dropped.
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert_eq!(
            probe.record(BreakerVerdict::Failure),
            Some(BreakerTransition {
                from: BreakerState::HalfOpen,
                to: BreakerState::Open
            })
        );
        assert!(!breaker.allow_request().is_granted());

        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert!(probe.is_granted());
        drop(probe);
        assert!(
            breaker.allow_request().is_granted(),
            "the upper half-open slot is free after the previous permit was used"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn stale_probe_cannot_release_or_decide_a_later_half_open_epoch() {
        let breaker = Arc::new(Breaker::new());
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let old_probe = breaker.allow_request();
        assert!(old_probe.is_granted());

        // A failure re-opens the breaker; once the window elapses again a new
        // epoch admits its own probe.
        assert!(breaker.record_failure().is_some());
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let new_probe = breaker.allow_request();
        assert!(new_probe.is_granted());
        assert!(!breaker.allow_request().is_granted(), "the new epoch holds the only half-open slot");

        drop(old_probe);
        assert!(
            !breaker.allow_request().is_granted(),
            "a stale probe drop must not release the current epoch's slot"
        );
        assert_eq!(
            new_probe.record(BreakerVerdict::Success),
            Some(BreakerTransition {
                from: BreakerState::HalfOpen,
                to: BreakerState::Closed
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn closed_admitted_stale_probe_cannot_decide_a_half_open_epoch() {
        let breaker = Arc::new(Breaker::new());
        let old_probe = breaker.allow_request();
        assert!(old_probe.is_granted());
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        assert_eq!(breaker.state(), BreakerState::Open);
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        assert_eq!(
            old_probe.record(BreakerVerdict::Success),
            None,
            "a verdict admitted before the breaker opened must not close a later half-open epoch"
        );
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        assert!(breaker.allow_request().is_granted());
    }

    #[tokio::test(start_paused = true)]
    async fn ungated_records_do_not_decide_or_release_a_half_open_probe() {
        let breaker = Arc::new(Breaker::new());
        for _ in 0..BREAKER_FAILURE_THRESHOLD {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_OPEN_DURATION).await;
        let probe = breaker.allow_request();
        assert!(probe.is_granted());

        assert_eq!(breaker.record(BreakerVerdict::Success), None);
        assert_eq!(breaker.record(BreakerVerdict::Failure), None);
        assert_eq!(breaker.record(BreakerVerdict::Neutral), None);
        assert_eq!(breaker.state(), BreakerState::HalfOpen);
        assert!(
            !breaker.allow_request().is_granted(),
            "ungated records must not release the held half-open slot"
        );
        assert_eq!(
            probe.record(BreakerVerdict::Failure),
            Some(BreakerTransition {
                from: BreakerState::HalfOpen,
                to: BreakerState::Open
            })
        );
        assert_eq!(breaker.state(), BreakerState::Open);
    }

    #[test]
    fn closed_admission_drop_does_not_score_the_breaker() {
        let breaker = Arc::new(Breaker::new());
        for _ in 0..BREAKER_FAILURE_THRESHOLD - 1 {
            breaker.record_failure();
        }
        let probe = breaker.allow_request();
        assert!(probe.is_granted());
        drop(probe);
        assert_eq!(breaker.state(), BreakerState::Closed);
        // Dropping a closed admission leaves the failure streak alone, so one
        // more failure still reaches the threshold and opens the breaker.
        assert_eq!(
            breaker.record_failure(),
            Some(BreakerTransition {
                from: BreakerState::Closed,
                to: BreakerState::Open
            })
        );
    }

    #[tokio::test(start_paused = true)]
    async fn failures_outside_window_do_not_accumulate() {
        let breaker = Breaker::new();
        for _ in 0..BREAKER_FAILURE_THRESHOLD - 1 {
            breaker.record_failure();
        }
        tokio::time::advance(BREAKER_FAILURE_WINDOW + Duration::from_secs(1)).await;
        assert_eq!(breaker.record_failure(), None, "stale streak restarts at one");
        assert_eq!(breaker.state(), BreakerState::Closed);
    }

    #[test]
    fn not_found_and_access_denied_do_not_count() {
        let breaker = Breaker::new();
        for _ in 0..BREAKER_FAILURE_THRESHOLD - 1 {
            breaker.record(BreakerVerdict::for_result(Some(&server_error())));
        }
        assert_eq!(breaker.record(BreakerVerdict::for_result(Some(&SourceError::AccessDenied))), None);
        assert_eq!(breaker.state(), BreakerState::Closed);
        // AccessDenied is neutral: the streak is still one short of opening.
        assert_eq!(
            breaker.record(BreakerVerdict::for_result(Some(&SourceError::Unsupported("sse-c".into())))),
            None
        );
        assert_eq!(breaker.record(BreakerVerdict::for_result(Some(&SourceError::Other("x".into())))), None);
        // NotFound is a healthy answer and resets the streak entirely.
        assert_eq!(breaker.record(BreakerVerdict::for_result(Some(&SourceError::NotFound))), None);
        for _ in 0..BREAKER_FAILURE_THRESHOLD - 1 {
            assert_eq!(breaker.record(BreakerVerdict::for_result(Some(&SourceError::Timeout))), None);
        }
        assert_eq!(breaker.state(), BreakerState::Closed);
    }

    #[test]
    fn verdicts_cover_every_source_error_class() {
        assert_eq!(BreakerVerdict::for_result(None), BreakerVerdict::Success);
        assert_eq!(BreakerVerdict::for_result(Some(&SourceError::NotFound)), BreakerVerdict::Success);
        for failure in [
            SourceError::Throttled,
            SourceError::Timeout,
            SourceError::Connect("refused".into()),
            SourceError::ServerError(500),
        ] {
            assert_eq!(BreakerVerdict::for_result(Some(&failure)), BreakerVerdict::Failure, "{failure:?}");
        }
        for neutral in [
            SourceError::AccessDenied,
            SourceError::Unsupported("sse-c".into()),
            SourceError::Other("x".into()),
        ] {
            assert_eq!(BreakerVerdict::for_result(Some(&neutral)), BreakerVerdict::Neutral, "{neutral:?}");
        }
    }

    #[test]
    fn state_labels_are_stable() {
        assert_eq!(BreakerState::Closed.as_str(), "closed");
        assert_eq!(BreakerState::Open.as_str(), "open");
        assert_eq!(BreakerState::HalfOpen.as_str(), "half_open");
        assert_eq!(serde_json::to_string(&BreakerState::HalfOpen).unwrap(), "\"half_open\"");
    }
}
