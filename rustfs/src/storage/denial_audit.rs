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

//! Audit entries for authorization denials.
//!
//! A denial is caused by the caller, not by an operation the server chose to run, so the
//! rate of entries is bounded: anonymous callers share one token bucket; authenticated
//! callers are keyed by durable principal (parent user, or access key) with a bounded LRU
//! of per-principal buckets under a process-wide authenticated cap. Suppressed denials are
//! counted per bucket and the count is carried on the next entry that is let through.

use crate::module_switches::is_audit_module_enabled;
use crate::storage::authorization::{AuthorizationRequest, req_info_mut};
use crate::storage::helper::{AuditRequestView, DenialScope, authorization_denial_entry_for_view, spawn_background_with_context};
use crate::storage::request_context::RequestContext;
use rustfs_audit::{AuditEntry, global::AuditLogger};
use rustfs_policy::policy::action::Action;
use rustfs_s3_types::S3Result;
use serde_json::Value;
use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::Instant;

/// Tag on an entry that reports how many denials were suppressed since the previous entry.
pub(crate) const SUPPRESSED_DENIALS_TAG: &str = "suppressedDenials";

/// Upper bound on the number of per-principal authenticated buckets retained at once.
const MAX_PRINCIPAL_BUCKETS: usize = 1024;

/// Multiple of the authenticated per-principal rate reserved as the process-wide authenticated
/// cap. Several principals can each use their full rate concurrently, while rotating principals
/// or evicting their buckets cannot raise the aggregate authenticated rate above this cap.
const AUTHENTICATED_GLOBAL_RATE_FACTOR: u64 = 8;

struct Bucket {
    rate: f64,
    burst: f64,
    tokens: f64,
    /// Last time this bucket's tokens were brought forward; each bucket refills lazily so a
    /// denial only touches the buckets it uses.
    last: Instant,
    /// Denials dropped since this bucket last emitted an entry.
    suppressed: u64,
}

impl Bucket {
    fn new(rate_per_sec: u64, now: Instant) -> Self {
        let rate = rate_per_sec as f64;
        let burst = rate.max(1.0);
        Self {
            rate,
            burst,
            tokens: burst,
            last: now,
            suppressed: 0,
        }
    }

    fn refill(&mut self, now: Instant) {
        let elapsed = now.saturating_duration_since(self.last).as_secs_f64();
        if now > self.last {
            self.last = now;
        }
        if elapsed > 0.0 && self.rate > 0.0 {
            self.tokens = (self.tokens + elapsed * self.rate).min(self.burst);
        }
    }

    /// Refills the bucket and reports whether it can afford one entry. A bucket with rate 0 is
    /// switched off and never ready.
    fn ready(&mut self, now: Instant) -> bool {
        self.refill(now);
        self.rate > 0.0 && self.tokens >= 1.0
    }

    fn consume(&mut self) {
        debug_assert!(self.tokens >= 1.0, "consume called on a bucket without a token");
        self.tokens -= 1.0;
    }

    fn suppress(&mut self) {
        if self.rate > 0.0 {
            self.suppressed = self.suppressed.saturating_add(1);
        }
    }

    fn take_suppressed(&mut self) -> u64 {
        std::mem::take(&mut self.suppressed)
    }

    /// Admits one denial from a single bucket. `Suppress` drops the denial; a bucket with rate 0
    /// is switched off and does not count what it drops.
    fn admit(&mut self, now: Instant) -> Admission {
        if self.ready(now) {
            self.consume();
            Admission::Emit {
                suppressed: self.take_suppressed(),
            }
        } else {
            self.suppress();
            Admission::Suppress
        }
    }
}

struct PrincipalSlot {
    key: String,
    bucket: Bucket,
    /// Neighbour one step closer to the most-recently-used end.
    newer: Option<usize>,
    /// Neighbour one step closer to the least-recently-used end.
    older: Option<usize>,
}

/// Bounded map of principal buckets ordered by recency. Lookup, touch and eviction are O(1)
/// so a denial never scans or refills every retained principal under the limiter lock.
#[derive(Default)]
struct PrincipalBuckets {
    index: HashMap<String, usize>,
    slots: Vec<Option<PrincipalSlot>>,
    free: Vec<usize>,
    head: Option<usize>,
    tail: Option<usize>,
}

impl PrincipalBuckets {
    fn get_or_touch(&mut self, key: &str) -> Option<&mut Bucket> {
        let slot = *self.index.get(key)?;
        self.move_to_head(slot);
        self.slots[slot].as_mut().map(|slot| &mut slot.bucket)
    }

    fn move_to_head(&mut self, slot: usize) {
        if self.head == Some(slot) {
            return;
        }
        let (newer, older) = {
            let current = self.slots[slot].as_ref().expect("indexed principal slot exists");
            (current.newer, current.older)
        };
        if let Some(newer) = newer {
            self.slots[newer].as_mut().expect("linked principal slot exists").older = older;
        }
        if let Some(older) = older {
            self.slots[older].as_mut().expect("linked principal slot exists").newer = newer;
        } else {
            self.tail = newer;
        }
        let old_head = self.head;
        let current = self.slots[slot].as_mut().expect("indexed principal slot exists");
        current.newer = None;
        current.older = old_head;
        if let Some(head) = old_head {
            self.slots[head].as_mut().expect("head principal slot exists").newer = Some(slot);
        } else {
            self.tail = Some(slot);
        }
        self.head = Some(slot);
    }

    fn insert_bounded(&mut self, key: String, bucket: Bucket) {
        if self.index.len() >= MAX_PRINCIPAL_BUCKETS {
            self.evict_least_recently_used();
        }
        self.insert(key, bucket);
    }

    fn insert(&mut self, key: String, bucket: Bucket) {
        debug_assert!(self.index.len() < MAX_PRINCIPAL_BUCKETS);
        let slot = self.free.pop().unwrap_or_else(|| {
            self.slots.push(None);
            self.slots.len() - 1
        });
        debug_assert!(self.slots[slot].is_none());
        let old_head = self.head;
        self.slots[slot] = Some(PrincipalSlot {
            key: key.clone(),
            bucket,
            newer: None,
            older: old_head,
        });
        if let Some(head) = old_head {
            self.slots[head].as_mut().expect("head principal slot exists").newer = Some(slot);
        } else {
            self.tail = Some(slot);
        }
        self.head = Some(slot);
        self.index.insert(key, slot);
    }

    fn evict_least_recently_used(&mut self) {
        let Some(tail) = self.tail else { return };
        let newer = self.slots[tail].as_ref().expect("tail principal slot exists").newer;
        match newer {
            Some(newer) => {
                self.slots[newer].as_mut().expect("linked principal slot exists").older = None;
                self.tail = Some(newer);
            }
            None => {
                self.head = None;
                self.tail = None;
            }
        }
        if let Some(evicted) = self.slots[tail].take() {
            let removed = self.index.remove(&evicted.key);
            debug_assert!(removed.is_some(), "evicted principal must be indexed");
            self.free.push(tail);
        }
    }
}

struct AuthenticatedState {
    /// Process-wide authenticated cap shared by every principal bucket and the fallback bucket.
    global: Bucket,
    /// Bucket for authenticated callers with no durable principal key.
    fallback: Bucket,
    principals: PrincipalBuckets,
    rate: u64,
}

impl AuthenticatedState {
    fn new(rate: u64, now: Instant) -> Self {
        Self {
            global: Bucket::new(rate.saturating_mul(AUTHENTICATED_GLOBAL_RATE_FACTOR), now),
            fallback: Bucket::new(rate, now),
            principals: PrincipalBuckets::default(),
            rate,
        }
    }

    fn admit(&mut self, principal: Option<&str>, now: Instant) -> Admission {
        if self.rate == 0 {
            return Admission::Suppress;
        }
        let Some(principal) = principal.filter(|key| !key.is_empty()) else {
            return self.admit_fallback(now);
        };
        let rate = self.rate;
        let Self { global, principals, .. } = self;
        if let Some(bucket) = principals.get_or_touch(principal) {
            if !bucket.ready(now) {
                bucket.suppress();
                return Admission::Suppress;
            }
            if !global.ready(now) {
                bucket.suppress();
                return Admission::Suppress;
            }
            bucket.consume();
            global.consume();
            return Admission::Emit {
                suppressed: bucket.take_suppressed(),
            };
        }
        // A brand-new principal only emits an entry while the shared authenticated budget has a
        // token. When it does not, retain the suppressed count only in a free slot: rotating keys
        // must not evict retained principals or multiply the burst.
        if !global.ready(now) {
            if principals.index.len() < MAX_PRINCIPAL_BUCKETS {
                let mut bucket = Bucket::new(rate, now);
                bucket.suppress();
                principals.insert(principal.to_owned(), bucket);
            }
            return Admission::Suppress;
        }
        let mut bucket = Bucket::new(rate, now);
        bucket.consume();
        global.consume();
        principals.insert_bounded(principal.to_owned(), bucket);
        Admission::Emit { suppressed: 0 }
    }

    fn admit_fallback(&mut self, now: Instant) -> Admission {
        if !self.fallback.ready(now) {
            self.fallback.suppress();
            return Admission::Suppress;
        }
        if !self.global.ready(now) {
            self.fallback.suppress();
            return Admission::Suppress;
        }
        self.fallback.consume();
        self.global.consume();
        Admission::Emit {
            suppressed: self.fallback.take_suppressed(),
        }
    }
}

/// Outcome of asking the limiter for one denial entry.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Admission {
    /// Emit the entry; `suppressed` denials were dropped since the previous one.
    Emit {
        suppressed: u64,
    },
    Suppress,
}

pub(crate) struct DenialRateLimiter {
    authenticated: Mutex<AuthenticatedState>,
    anonymous: Mutex<Bucket>,
}

impl DenialRateLimiter {
    pub(crate) fn new(authenticated_rate: u64, anonymous_rate: u64, now: Instant) -> Self {
        Self {
            authenticated: Mutex::new(AuthenticatedState::new(authenticated_rate, now)),
            anonymous: Mutex::new(Bucket::new(anonymous_rate, now)),
        }
    }

    /// Admits one denial for `principal`. A bucket with rate 0 is switched off and allocates
    /// nothing. Authenticated callers with a durable principal key get a dedicated bucket
    /// (bounded to [`MAX_PRINCIPAL_BUCKETS`] entries, evicting the least recently active key),
    /// so one noisy account cannot starve the denial audit entries of other principals. Every
    /// authenticated admission also spends a token from the process-wide authenticated cap.
    pub(crate) fn admit_for(&self, anonymous: bool, principal: Option<&str>, now: Instant) -> Admission {
        if anonymous {
            let mut bucket = self.anonymous.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            return bucket.admit(now);
        }
        let mut state = self.authenticated.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.admit(principal, now)
    }
}

/// Durable rate-limit principal for a credential: the parent user when derived credentials
/// carry one (STS sessions and service accounts), otherwise the access key.
fn denial_principal(cred: &rustfs_credentials::Credentials) -> &str {
    if cred.parent_user.is_empty() {
        cred.access_key.as_str()
    } else {
        cred.parent_user.as_str()
    }
}

type Emit = Box<dyn Fn(Option<RequestContext>, AuditEntry) + Send + Sync>;

/// Builds, bounds and dispatches denial audit entries.
pub(crate) struct DenialAuditor {
    limiter: DenialRateLimiter,
    enabled: Box<dyn Fn() -> bool + Send + Sync>,
    emit: Emit,
    clock: Box<dyn Fn() -> Instant + Send + Sync>,
}

impl DenialAuditor {
    pub(crate) fn new(
        limiter: DenialRateLimiter,
        enabled: impl Fn() -> bool + Send + Sync + 'static,
        emit: impl Fn(Option<RequestContext>, AuditEntry) + Send + Sync + 'static,
    ) -> Self {
        Self {
            limiter,
            enabled: Box::new(enabled),
            emit: Box::new(emit),
            clock: Box::new(Instant::now),
        }
    }

    #[cfg(test)]
    pub(crate) fn collecting(
        rate: u64,
        clock: impl Fn() -> Instant + Send + Sync + 'static,
        emit: impl Fn(Option<RequestContext>, AuditEntry) + Send + Sync + 'static,
    ) -> Self {
        Self::new(DenialRateLimiter::new(rate, rate, clock()), || true, emit).with_clock(clock)
    }

    /// Replaces the clock the limiter is driven by; tests use a frozen one so no wall-clock
    /// refill can change an outcome.
    #[cfg(test)]
    pub(crate) fn with_clock(mut self, clock: impl Fn() -> Instant + Send + Sync + 'static) -> Self {
        self.clock = Box::new(clock);
        self
    }

    /// The process-wide auditor: audit switch from the module state, rates from the environment,
    /// entries dispatched to the audit system in the background.
    pub(crate) fn global() -> &'static Self {
        static AUDITOR: OnceLock<DenialAuditor> = OnceLock::new();
        AUDITOR.get_or_init(|| {
            let limiter = DenialRateLimiter::new(
                rustfs_utils::get_env_u64(rustfs_config::ENV_AUDIT_DENIAL_RATE, rustfs_config::DEFAULT_AUDIT_DENIAL_RATE),
                rustfs_utils::get_env_u64(
                    rustfs_config::ENV_AUDIT_DENIAL_ANONYMOUS_RATE,
                    rustfs_config::DEFAULT_AUDIT_DENIAL_ANONYMOUS_RATE,
                ),
                Instant::now(),
            );
            DenialAuditor::new(limiter, is_audit_module_enabled, |context, entry| {
                spawn_background_with_context(context, async move {
                    AuditLogger::log(entry).await;
                });
            })
        })
    }

    /// Audits a denial for a request an owned edge decoded into `view`.
    pub(crate) fn audit_owned(&self, view: &AuditRequestView<'_>, action: &Action, reason: &'static str, scope: DenialScope) {
        let principal = view.req_info.and_then(|info| info.cred.as_ref()).map(denial_principal);
        self.audit_if_admitted(principal.is_none(), principal, || {
            (view.request_context(), authorization_denial_entry_for_view(view, action, reason, scope))
        });
    }

    pub(crate) fn enabled(&self) -> bool {
        (self.enabled)()
    }

    /// Build and publish one confirmed refusal under the shared suppression budget, keyed by
    /// `principal` for authenticated callers.
    pub(crate) fn audit_if_admitted(
        &self,
        anonymous: bool,
        principal: Option<&str>,
        build: impl FnOnce() -> (Option<RequestContext>, AuditEntry),
    ) {
        if !self.enabled() {
            return;
        }
        let Admission::Emit { suppressed } = self.limiter.admit_for(anonymous, principal, (self.clock)()) else {
            return;
        };
        let (context, mut entry) = build();
        if suppressed > 0 {
            entry
                .tags
                .get_or_insert_with(Default::default)
                .insert(SUPPRESSED_DENIALS_TAG.to_string(), Value::from(suppressed));
        }
        (self.emit)(context, entry);
    }
}

/// Audits the refused keys of a bulk request (DeleteObjects) in aggregate instead of once per key.
///
/// `start_owned` marks the request so per-key denials are logged but not audited; `finish_owned` clears the
/// mark and emits one entry per denied action with the number of keys refused for it.
pub(crate) struct BulkDenialAudit {
    denied: Vec<(Action, u64)>,
}

impl BulkDenialAudit {
    pub(crate) fn start_owned<R: AuthorizationRequest + ?Sized>(request: &mut R) -> S3Result<Self> {
        req_info_mut(request)?.suppress_denial_audit = true;
        Ok(Self { denied: Vec::new() })
    }

    /// Counts one refused key for `action`.
    pub(crate) fn denied(&mut self, action: Action) {
        match self.denied.iter_mut().find(|(denied_action, _)| *denied_action == action) {
            Some((_, count)) => *count += 1,
            None => self.denied.push((action, 1)),
        }
    }

    pub(crate) fn finish_owned<R: AuthorizationRequest + ?Sized>(
        self,
        request: &mut R,
        audit_view: impl FnOnce(&R) -> AuditRequestView<'_>,
    ) -> S3Result<()> {
        self.finish_owned_with(request, audit_view, DenialAuditor::global())
    }

    pub(crate) fn finish_owned_with<R: AuthorizationRequest + ?Sized>(
        self,
        request: &mut R,
        audit_view: impl FnOnce(&R) -> AuditRequestView<'_>,
        auditor: &DenialAuditor,
    ) -> S3Result<()> {
        req_info_mut(request)?.suppress_denial_audit = false;
        let view = audit_view(request);
        for (action, keys) in self.denied {
            auditor.audit_owned(&view, &action, "bulk_request_keys_denied", DenialScope::Keys(keys));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AUTHENTICATED_GLOBAL_RATE_FACTOR, Admission, DenialAuditor, DenialRateLimiter, MAX_PRINCIPAL_BUCKETS, denial_principal,
    };
    use rustfs_audit::AuditEntry;
    use std::sync::{Arc, Mutex};
    use std::time::{Duration, Instant};

    fn global_burst(rate: u64) -> usize {
        (rate * AUTHENTICATED_GLOBAL_RATE_FACTOR) as usize
    }

    #[test]
    fn burst_is_bounded_and_suppressed_denials_are_counted_on_the_next_entry() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 1, t0);
        assert_eq!(limiter.admit_for(false, None, t0), Admission::Emit { suppressed: 0 });
        assert_eq!(limiter.admit_for(false, None, t0), Admission::Emit { suppressed: 0 });
        for _ in 0..5 {
            assert_eq!(limiter.admit_for(false, None, t0), Admission::Suppress);
        }
        // One second later the bucket has refilled: the next entry reports what was dropped.
        assert_eq!(
            limiter.admit_for(false, None, t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 5 }
        );
        assert_eq!(
            limiter.admit_for(false, None, t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 0 }
        );
    }

    #[test]
    fn suppressed_counts_are_kept_per_caller_class() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(1, 1, t0);
        assert_eq!(limiter.admit_for(true, None, t0), Admission::Emit { suppressed: 0 });
        for _ in 0..4 {
            assert_eq!(limiter.admit_for(true, None, t0), Admission::Suppress);
        }
        // The authenticated class dropped nothing, so it must not inherit the anonymous drops.
        assert_eq!(limiter.admit_for(false, None, t0), Admission::Emit { suppressed: 0 });
        assert_eq!(
            limiter.admit_for(true, None, t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 4 }
        );
    }

    #[test]
    fn a_zero_rate_disables_that_class_without_counting() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 0, t0);
        assert_eq!(limiter.admit_for(true, None, t0), Admission::Suppress);
        assert_eq!(limiter.admit_for(false, None, t0), Admission::Emit { suppressed: 0 });
    }

    #[test]
    fn zero_authenticated_rate_allocates_no_principal_buckets_and_counts_nothing() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(0, 0, t0);
        for index in 0..(MAX_PRINCIPAL_BUCKETS + 5) {
            let key = format!("principal-{index}");
            assert_eq!(limiter.admit_for(false, Some(&key), t0), Admission::Suppress);
        }
        assert_eq!(limiter.admit_for(false, None, t0), Admission::Suppress);
        assert_eq!(limiter.admit_for(true, Some("principal-0"), t0), Admission::Suppress);
        let state = limiter.authenticated.lock().unwrap();
        assert!(state.principals.index.is_empty(), "rate 0 must not allocate principal buckets");
        assert_eq!(state.fallback.suppressed, 0);
        assert_eq!(state.global.suppressed, 0);
        let anonymous = limiter.anonymous.lock().unwrap();
        assert_eq!(anonymous.suppressed, 0);
        drop(anonymous);
        drop(state);

        let anonymous_only = DenialRateLimiter::new(0, 2, t0);
        assert_eq!(anonymous_only.admit_for(false, Some("principal"), t0), Admission::Suppress);
        assert_eq!(anonymous_only.admit_for(true, None, t0), Admission::Emit { suppressed: 0 });
        assert!(anonymous_only.authenticated.lock().unwrap().principals.index.is_empty());
    }

    #[test]
    fn noisy_principal_does_not_starve_another_authenticated_principal() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 1, t0);
        assert_eq!(limiter.admit_for(false, Some("noisy"), t0), Admission::Emit { suppressed: 0 });
        assert_eq!(limiter.admit_for(false, Some("noisy"), t0), Admission::Emit { suppressed: 0 });
        for _ in 0..5 {
            assert_eq!(limiter.admit_for(false, Some("noisy"), t0), Admission::Suppress);
        }
        assert_eq!(limiter.admit_for(false, Some("quiet"), t0), Admission::Emit { suppressed: 0 });
        assert_eq!(limiter.admit_for(false, Some("quiet"), t0), Admission::Emit { suppressed: 0 });
        assert_eq!(limiter.admit_for(false, Some("quiet"), t0), Admission::Suppress);
        assert_eq!(
            limiter.admit_for(false, Some("noisy"), t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 5 },
            "suppressed counts stay with the principal that was suppressed"
        );
        assert_eq!(
            limiter.admit_for(false, Some("quiet"), t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 1 }
        );
    }

    #[test]
    fn a_principal_suppressed_by_its_own_bucket_does_not_spend_the_global_budget() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(1, 1, t0);
        assert_eq!(limiter.admit_for(false, Some("noisy"), t0), Admission::Emit { suppressed: 0 });
        for _ in 0..100 {
            assert_eq!(limiter.admit_for(false, Some("noisy"), t0), Admission::Suppress);
        }
        assert_eq!(
            limiter.admit_for(false, Some("quiet"), t0),
            Admission::Emit { suppressed: 0 },
            "suppressed denials of an exhausted principal must not consume the shared cap"
        );
    }

    #[test]
    fn global_authenticated_cap_bounds_principal_rotation() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 1, t0);
        let burst = global_burst(2);
        let mut emitted = 0;
        for index in 0..100 {
            let key = format!("rotating-{index}");
            if matches!(limiter.admit_for(false, Some(&key), t0), Admission::Emit { suppressed: 0 }) {
                emitted += 1;
            }
        }
        assert_eq!(emitted, burst, "rotating fresh keys must stop at the process-wide cap");
        {
            let state = limiter.authenticated.lock().unwrap();
            assert_eq!(
                state.principals.index.len(),
                100,
                "denied new principals retain their suppressed count while capacity remains"
            );
            assert_eq!(state.principals.slots.len(), 100);
        }
        let mut emitted_next_window = 0;
        let later = t0 + Duration::from_secs(1);
        for index in 100..200 {
            let key = format!("rotating-{index}");
            if matches!(limiter.admit_for(false, Some(&key), later), Admission::Emit { suppressed: 0 }) {
                emitted_next_window += 1;
            }
        }
        assert_eq!(emitted_next_window, burst, "the shared cap refills at its own rate");
        assert_eq!(limiter.authenticated.lock().unwrap().principals.index.len(), 200);
    }

    #[test]
    fn global_cap_suppression_of_a_new_principal_is_reported_when_it_is_admitted() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 1, t0);
        let burst = global_burst(2);
        for index in 0..burst {
            let key = format!("filler-{index}");
            assert_eq!(limiter.admit_for(false, Some(&key), t0), Admission::Emit { suppressed: 0 });
        }
        assert_eq!(limiter.admit_for(false, Some("late"), t0), Admission::Suppress);
        assert_eq!(
            limiter.admit_for(false, Some("late"), t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 1 }
        );
    }

    #[test]
    fn evicting_and_recreating_principals_cannot_reset_the_global_budget() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 1, t0);
        let burst = global_burst(2);
        let mut now = t0;
        for index in 0..MAX_PRINCIPAL_BUCKETS {
            now += Duration::from_millis(100);
            let key = format!("fill-{index}");
            assert_eq!(limiter.admit_for(false, Some(&key), now), Admission::Emit { suppressed: 0 });
        }
        {
            let state = limiter.authenticated.lock().unwrap();
            assert_eq!(state.principals.index.len(), MAX_PRINCIPAL_BUCKETS);
            assert_eq!(state.principals.slots.len(), MAX_PRINCIPAL_BUCKETS);
            assert!(state.principals.index.contains_key("fill-0"));
        }
        now += Duration::from_secs(1);
        assert!(limiter.authenticated.lock().unwrap().global.tokens >= global_burst(2) as f64);

        // Each new principal bucket starts full, but every admission also draws from the
        // shared cap: touching 100 rotating keys cannot emit 100 fresh bursts.
        let mut emitted = 0;
        for index in 0..100 {
            let key = format!("evict-{index}");
            if matches!(limiter.admit_for(false, Some(&key), now), Admission::Emit { suppressed: 0 }) {
                emitted += 1;
            }
        }
        assert_eq!(emitted, burst);
        assert_eq!(limiter.admit_for(false, Some("fill-0"), now), Admission::Suppress);
        {
            let state = limiter.authenticated.lock().unwrap();
            assert_eq!(state.principals.index.len(), MAX_PRINCIPAL_BUCKETS);
            assert_eq!(state.principals.slots.len(), MAX_PRINCIPAL_BUCKETS);
            assert!(!state.principals.index.contains_key("fill-0"), "the evicted key was not reinserted");
            assert!(!state.principals.index.contains_key("evict-99"), "full map rejects cap-denied new keys");
            assert!(state.principals.index.contains_key("fill-16"));
        }

        let later = now + Duration::from_secs(1);
        let mut emitted_later = 0;
        for index in 100..200 {
            let key = format!("evict-{index}");
            if matches!(limiter.admit_for(false, Some(&key), later), Admission::Emit { suppressed: 0 }) {
                emitted_later += 1;
            }
        }
        assert_eq!(emitted_later, burst, "the shared cap still bounds the next window");
    }

    #[test]
    fn principal_buckets_are_bounded_lru_and_keep_an_active_principals_suppressed_count() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(1000, 1, t0);
        // Exhaust the active principal's own burst and record three suppressions.
        for _ in 0..1000 {
            assert_eq!(limiter.admit_for(false, Some("active"), t0), Admission::Emit { suppressed: 0 });
        }
        for _ in 0..3 {
            assert_eq!(limiter.admit_for(false, Some("active"), t0), Admission::Suppress);
        }
        for index in 0..500 {
            let key = format!("principal-{index}");
            assert_eq!(limiter.admit_for(false, Some(&key), t0), Admission::Emit { suppressed: 0 });
        }
        // A suppressed denial also refreshes recency, moving the active principal to the newest end.
        assert_eq!(limiter.admit_for(false, Some("active"), t0), Admission::Suppress);
        for index in 500..(MAX_PRINCIPAL_BUCKETS + 1) {
            let key = format!("principal-{index}");
            assert_eq!(limiter.admit_for(false, Some(&key), t0), Admission::Emit { suppressed: 0 });
        }
        {
            let state = limiter.authenticated.lock().unwrap();
            assert_eq!(state.principals.index.len(), MAX_PRINCIPAL_BUCKETS);
            assert_eq!(state.principals.slots.len(), MAX_PRINCIPAL_BUCKETS);
            assert!(state.principals.index.contains_key("active"), "an active principal must not be evicted");
            assert!(!state.principals.index.contains_key("principal-0"));
            assert!(!state.principals.index.contains_key("principal-1"));
            assert!(state.principals.index.contains_key("principal-2"));
            assert!(
                state
                    .principals
                    .index
                    .contains_key(&format!("principal-{}", MAX_PRINCIPAL_BUCKETS))
            );
        }
        // Shortly after the burst refills, the active principal reports the four suppressions
        // accumulated before the 1024 newer principals were inserted.
        assert_eq!(
            limiter.admit_for(false, Some("active"), t0 + Duration::from_millis(2)),
            Admission::Emit { suppressed: 4 }
        );
    }

    #[test]
    fn buckets_refill_lazily_from_their_own_last_timestamp() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 1, t0);
        assert_eq!(limiter.admit_for(false, Some("alice"), t0), Admission::Emit { suppressed: 0 });
        let bob_time = t0 + Duration::from_secs(10);
        assert_eq!(limiter.admit_for(false, Some("bob"), bob_time), Admission::Emit { suppressed: 0 });
        let alice_time = t0 + Duration::from_secs(20);
        assert_eq!(limiter.admit_for(false, Some("alice"), alice_time), Admission::Emit { suppressed: 0 });
        {
            let state = limiter.authenticated.lock().unwrap();
            let bucket = |key: &str| {
                state.principals.slots[state.principals.index[key]]
                    .as_ref()
                    .expect("indexed principal slot exists")
                    .bucket
                    .last
            };
            assert_eq!(bucket("alice"), alice_time);
            assert_eq!(bucket("bob"), bob_time, "touching alice must not refill or re-stamp bob");
        }
    }

    #[test]
    fn global_cap_suppression_is_counted_on_the_affected_principal() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 1, t0);
        assert_eq!(limiter.admit_for(false, Some("victim"), t0), Admission::Emit { suppressed: 0 });
        for index in 0..(global_burst(2) - 1) {
            let key = format!("other-{index}");
            assert_eq!(limiter.admit_for(false, Some(&key), t0), Admission::Emit { suppressed: 0 });
        }
        // The victim still has a principal token, but the shared authenticated budget is empty.
        assert_eq!(limiter.admit_for(false, Some("victim"), t0), Admission::Suppress);
        assert_eq!(
            limiter.admit_for(false, Some("victim"), t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 1 }
        );
    }

    #[test]
    fn anonymous_admits_do_not_touch_authenticated_state() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(1, 1, t0);
        for _ in 0..100 {
            let _ = limiter.admit_for(true, Some("principal-ignored"), t0);
        }
        {
            let state = limiter.authenticated.lock().unwrap();
            assert!(state.principals.index.is_empty());
            assert_eq!(state.fallback.suppressed, 0);
            assert_eq!(state.global.suppressed, 0);
        }
        assert_eq!(limiter.admit_for(false, Some("principal-ignored"), t0), Admission::Emit { suppressed: 0 });
        assert_eq!(
            limiter.admit_for(true, None, t0 + Duration::from_secs(1)),
            Admission::Emit { suppressed: 99 }
        );
    }

    #[test]
    fn tokens_never_exceed_the_burst() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(2, 2, t0);
        let later = t0 + Duration::from_secs(3600);
        assert_eq!(limiter.admit_for(true, None, later), Admission::Emit { suppressed: 0 });
        assert_eq!(limiter.admit_for(true, None, later), Admission::Emit { suppressed: 0 });
        assert_eq!(limiter.admit_for(true, None, later), Admission::Suppress);
    }

    #[test]
    fn a_backwards_clock_does_not_refill_or_move_the_bucket_timestamp() {
        let t0 = Instant::now();
        let limiter = DenialRateLimiter::new(1, 1, t0);
        assert_eq!(limiter.admit_for(false, None, t0), Admission::Emit { suppressed: 0 });
        if let Some(earlier) = t0.checked_sub(Duration::from_secs(1)) {
            assert_eq!(limiter.admit_for(false, None, earlier), Admission::Suppress);
        }
        assert_eq!(limiter.authenticated.lock().unwrap().fallback.last, t0);
        assert_eq!(
            limiter.admit_for(false, None, t0 + Duration::from_millis(500)),
            Admission::Suppress,
            "time must not have moved backwards and refilled the bucket"
        );
    }

    #[test]
    fn credential_principal_prefers_the_durable_parent_user() {
        let mut cred = rustfs_credentials::Credentials {
            access_key: "session-access-key".to_owned(),
            ..Default::default()
        };
        assert_eq!(denial_principal(&cred), "session-access-key");
        cred.parent_user = "durable-parent".to_owned();
        assert_eq!(denial_principal(&cred), "durable-parent");
        cred.parent_user = "session-access-key".to_owned();
        assert_eq!(denial_principal(&cred), "session-access-key");
    }

    #[test]
    fn audit_if_admitted_passes_the_principal_to_the_limiter() {
        let t0 = Instant::now();
        let captured = Arc::new(Mutex::new(Vec::new()));
        let sink = Arc::clone(&captured);
        let auditor = DenialAuditor::new(
            DenialRateLimiter::new(1, 1, t0),
            || true,
            move |_, entry| sink.lock().unwrap().push(entry),
        )
        .with_clock(move || t0);
        for principal in [Some("alice"), Some("bob"), None] {
            auditor.audit_if_admitted(false, principal, || (None, AuditEntry::default()));
        }
        assert_eq!(captured.lock().unwrap().len(), 3, "each principal and the fallback get their own burst");
        auditor.audit_if_admitted(false, Some("alice"), || (None, AuditEntry::default()));
        auditor.audit_if_admitted(false, None, || (None, AuditEntry::default()));
        assert_eq!(captured.lock().unwrap().len(), 3, "both exhausted buckets suppress");
        auditor.audit_if_admitted(true, Some("alice"), || (None, AuditEntry::default()));
        auditor.audit_if_admitted(true, Some("bob"), || (None, AuditEntry::default()));
        assert_eq!(
            captured.lock().unwrap().len(),
            4,
            "anonymous callers share one bucket and ignore the principal"
        );
    }
}
