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

use crate::{
    ObjectKey,
    client::{BatchAcquireOutcome, LockCleanupOutcome, LockClient},
    error::{LockError, Result},
    sys::{LockClock as _, LockInstant, LockRuntime, PendingCleanupGuard, wait_for_global_pending_cleanups},
    types::{CacheFenceProof, CacheFenceStamp, LockAcquireStats, LockId, LockRequest, LockResponse, LockType},
};
use futures::{
    future::join_all,
    stream::{FuturesUnordered, StreamExt},
};
#[cfg(test)]
use rand::RngExt as _;
use rustfs_io_metrics::{
    record_lock_refresh_quorum_lost, record_read_lock_held_acquire, record_read_lock_held_release,
    record_write_lock_held_acquire, record_write_lock_held_release,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::Notify;
use tokio::task::{JoinHandle, JoinSet};
use tracing::{Instrument as _, debug, warn};

const EVENT_LOCK_REFRESH: &str = "lock_refresh";
const EVENT_DISTRIBUTED_LOCK_CLEANUP: &str = "distributed_lock_cleanup";
const EVENT_NAMESPACE_LOCK_ACQUIRE: &str = "namespace_lock_acquire";
const LOG_COMPONENT_LOCK: &str = "lock";
const LOG_SUBSYSTEM_NAMESPACE: &str = "namespace";

const UNLOCK_RETRY_ATTEMPTS: usize = 3;
const UNLOCK_RETRY_BACKOFF: Duration = Duration::from_millis(100);
/// Slow retry schedule for unlocks that survive the fast retry loop. Lock RPC
/// timeouts under load or nemesis partitions/SIGSTOP are transient (issue #7363);
/// cap each step at 1s across ~158.75s so deferred unlocks cover the full 150s
/// inbound lock signed-age window and drain promptly once connectivity heals.
const DEFERRED_UNLOCK_BACKOFF: [Duration; 160] = {
    let mut delays = [Duration::from_secs(1); 160];
    delays[0] = Duration::from_millis(250);
    delays[1] = Duration::from_millis(500);
    delays
};
const LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(250);
const ENV_LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF_MS: &str = "RUSTFS_LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF_MS";
const DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_INITIAL_BACKOFF_MS: u64 = 5;
const ENV_LOCK_ACQUIRE_RETRY_MAX_BACKOFF_MS: &str = "RUSTFS_LOCK_ACQUIRE_RETRY_MAX_BACKOFF_MS";
const DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_MAX_BACKOFF_MS: u64 = 25;
// Bound a peer's contention wait without discarding slow responses to that wait.
const LOCK_PEER_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(1);
// Bound first-round optimistic parallel Exclusive fanout contention wait across
// multi-voter sets so N-node local-first split votes yield within 15ms instead of
// deadlocking all voters for 1s, while keeping 1-RTT cold-key fast-path latency.
const ENV_LOCK_EXCLUSIVE_PROBE_TIMEOUT_MS: &str = "RUSTFS_LOCK_EXCLUSIVE_PROBE_TIMEOUT_MS";
const DEFAULT_LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT_MS: u64 = 15;
#[cfg(test)]
const LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT: Duration = Duration::from_millis(DEFAULT_LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT_MS);
// A retrying writer must keep its queue position through longer reader holds.
const LOCK_PEER_WRITER_RETRY_TIMEOUT: Duration = LOCK_PEER_ACQUIRE_TIMEOUT.saturating_mul(2);
const LOCK_ACQUIRE_SPARE_HEDGES: usize = 1;
const CANONICAL_COORD_ACQUIRE_TIMEOUT: Duration = Duration::from_millis(1500);
// Stay below the default three-second peer RPC deadline even on a queued retry.
const CANONICAL_COORD_RETRY_TIMEOUT: Duration = Duration::from_millis(2500);
const CANONICAL_COORD_ONLINE_PROBE_DELAY: Duration = Duration::from_millis(350);
const CANONICAL_FOLLOWER_ACQUIRE_TIMEOUT: Duration = Duration::from_millis(80);
// Match `LOCK_PEER_WRITER_RETRY_TIMEOUT` so a canonical writer can keep
// `writers_waiting > 0` on followers long enough to outlast >1s shared readers
// that bypass the canonical coordinator (`start_offset = coord_idx + 1`).
const CANONICAL_FOLLOWER_ACQUIRE_TIMEOUT_MAX: Duration = LOCK_PEER_WRITER_RETRY_TIMEOUT;
const CANONICAL_FOLLOWER_DELIVERY_SLACK: Duration = Duration::from_millis(40);
const CANONICAL_SPARE_DELAY: Duration = Duration::from_millis(4);
const CANONICAL_BATCH_ACQUIRE_TIMEOUT: Duration = Duration::from_millis(250);
const CANONICAL_BATCH_LARGE_KEY_THRESHOLD: usize = 128;
const CANONICAL_BATCH_LARGE_ACQUIRE_TIMEOUT: Duration = Duration::from_secs(1);
const HEARTBEAT_JITTER_MIN_INTERVAL: Duration = Duration::from_secs(1);
const HEARTBEAT_JITTER_MIN_LEAD: Duration = Duration::from_millis(50);
const HEARTBEAT_REPLENISH_INITIAL_INTERVAL: Duration = Duration::from_millis(500);
const HEARTBEAT_REPLENISH_MAX_BACKOFF: Duration = Duration::from_secs(2);
const HEARTBEAT_REPLENISH_MAX_RPC_TIMEOUT: Duration = Duration::from_secs(2);
const HEARTBEAT_REPLENISH_MAX_ACQUIRE_WAIT: Duration = Duration::from_millis(50);
const REMOTE_LOCK_RPC_FAILED_PREFIX: &str = "remote lock rpc failed:";
const REMOTE_LOCK_RPC_TIMED_OUT_PREFIX: &str = "remote lock rpc timed out:";
const UNRECOVERABLE_QUORUM_FAILURE_PREFIX: &str = "unrecoverable quorum failure";

/// Wait up to `timeout` for all background distributed lock release/cleanup tasks spawned
/// via [`DistributedLockGuard::drop`] / [`DistributedLock::spawn_cleanup`] to finish.
///
/// Returns the number of cleanup tasks still in flight when the call returns (`0` when drained).
pub async fn wait_for_pending_lock_releases(timeout: Duration) -> usize {
    wait_for_global_pending_cleanups(timeout).await
}

/// Wait up to `timeout` (in simulated time) for all background distributed lock cleanup
/// tasks bound to `clock` to finish.
#[cfg(feature = "dst")]
pub async fn wait_for_pending_lock_releases_with_clock(timeout: Duration, clock: &crate::sys::DstLockClock) -> usize {
    clock.wait_for_pending_cleanups(timeout).await
}

#[derive(Clone, Copy, Debug)]
enum LockAcquireFailureKind {
    NonRetryable,
    RetryableContention,
    AnchorContention,
    UnrecoverableQuorum,
}

#[derive(PartialEq, Eq)]
struct BatchLockPeerDiagnostics {
    peer_index: usize,
    granted_keys: usize,
    retryable_no_grant_keys: usize,
    terminal_no_grant_keys: usize,
    ambiguous_keys: usize,
    failed_response_keys: usize,
    missing_response_keys: usize,
    call_failed_keys: usize,
    extra_responses: usize,
    call_error_kind: Option<&'static str>,
    elapsed_ms: u128,
}

impl std::fmt::Debug for BatchLockPeerDiagnostics {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BatchLockPeerDiagnostics")
            .field("peer_index", &self.peer_index)
            .field("granted_keys", &self.granted_keys)
            .field("retryable_no_grant_keys", &self.retryable_no_grant_keys)
            .field("terminal_no_grant_keys", &self.terminal_no_grant_keys)
            .field("ambiguous_keys", &self.ambiguous_keys)
            .field("failed_response_keys", &self.failed_response_keys)
            .field("missing_response_keys", &self.missing_response_keys)
            .field("call_failed_keys", &self.call_failed_keys)
            .field("extra_responses", &self.extra_responses)
            .field("call_error_kind", &self.call_error_kind)
            .field("elapsed_ms", &self.elapsed_ms)
            .finish()
    }
}

impl BatchLockPeerDiagnostics {
    fn from_outcomes(peer_index: usize, key_count: usize, outcomes: &[BatchAcquireOutcome], elapsed: Duration) -> Self {
        let mut diagnostics = Self {
            peer_index,
            granted_keys: 0,
            retryable_no_grant_keys: 0,
            terminal_no_grant_keys: 0,
            ambiguous_keys: 0,
            failed_response_keys: 0,
            missing_response_keys: key_count.saturating_sub(outcomes.len()),
            call_failed_keys: 0,
            extra_responses: outcomes.len().saturating_sub(key_count),
            call_error_kind: None,
            elapsed_ms: elapsed.as_millis(),
        };
        for outcome in outcomes.iter().take(key_count) {
            match outcome {
                BatchAcquireOutcome::Granted { .. } => diagnostics.granted_keys += 1,
                BatchAcquireOutcome::RetryableNoGrant { .. } => diagnostics.retryable_no_grant_keys += 1,
                BatchAcquireOutcome::TerminalNoGrant { .. } => diagnostics.terminal_no_grant_keys += 1,
                BatchAcquireOutcome::Ambiguous { .. } => diagnostics.ambiguous_keys += 1,
            }
        }
        diagnostics.failed_response_keys =
            diagnostics.retryable_no_grant_keys + diagnostics.terminal_no_grant_keys + diagnostics.ambiguous_keys;
        diagnostics
    }

    #[cfg(test)]
    fn from_response(peer_index: usize, key_count: usize, response: &Result<Vec<LockResponse>>, elapsed: Duration) -> Self {
        let mut diagnostics = Self {
            peer_index,
            granted_keys: 0,
            retryable_no_grant_keys: 0,
            terminal_no_grant_keys: 0,
            ambiguous_keys: 0,
            failed_response_keys: 0,
            missing_response_keys: 0,
            call_failed_keys: 0,
            extra_responses: 0,
            call_error_kind: None,
            elapsed_ms: elapsed.as_millis(),
        };
        match response {
            Ok(responses) => {
                for response in responses.iter().take(key_count) {
                    if response.success {
                        diagnostics.granted_keys += 1;
                    } else {
                        // Legacy response errors have already lost their source;
                        // a failed response is not proof of contention or an RPC timeout.
                        diagnostics.failed_response_keys += 1;
                    }
                }
                diagnostics.missing_response_keys = key_count.saturating_sub(responses.len());
                diagnostics.extra_responses = responses.len().saturating_sub(key_count);
            }
            Err(error) => {
                diagnostics.call_failed_keys = key_count;
                diagnostics.call_error_kind = Some(match error {
                    LockError::Timeout { .. } => "timeout",
                    LockError::ResourceNotFound { .. } => "resource_not_found",
                    LockError::PermissionDenied { .. } => "permission_denied",
                    LockError::Network { .. } => "network",
                    LockError::Internal { .. } => "internal",
                    LockError::AlreadyLocked { .. } => "already_locked",
                    LockError::InvalidHandle { .. } => "invalid_handle",
                    LockError::Configuration { .. } => "configuration",
                    LockError::Serialization { .. } => "serialization",
                    LockError::Deserialization { .. } => "deserialization",
                    LockError::InsufficientNodes { .. } => "insufficient_nodes",
                    LockError::QuorumNotReached { .. } => "quorum_not_reached",
                    LockError::QueueFull { .. } => "queue_full",
                    LockError::NotOwner { .. } => "not_owner",
                });
            }
        }
        diagnostics
    }
}

fn fnv1a_64_coordinator_index(namespace: &str, resource: &ObjectKey, peer_count: usize) -> usize {
    const FNV_OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const FNV_PRIME: u64 = 0x100000001b3;

    if peer_count <= 1 {
        return 0;
    }
    let mut hash = FNV_OFFSET_BASIS;
    for &byte in namespace
        .as_bytes()
        .iter()
        .chain(std::iter::once(&b':'))
        .chain(resource.bucket.as_bytes().iter())
        .chain(std::iter::once(&b'/'))
        .chain(resource.object.as_bytes().iter())
    {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(FNV_PRIME);
    }
    if let Some(version) = resource.version.as_deref() {
        hash ^= u64::from(b'@');
        hash = hash.wrapping_mul(FNV_PRIME);
        for &byte in version.as_bytes() {
            hash ^= u64::from(byte);
            hash = hash.wrapping_mul(FNV_PRIME);
        }
    }
    (hash as usize) % peer_count
}
fn is_remote_lock_rpc_failure(error: &str) -> bool {
    has_case_insensitive_prefix(error, REMOTE_LOCK_RPC_FAILED_PREFIX)
        || has_case_insensitive_prefix(error, REMOTE_LOCK_RPC_TIMED_OUT_PREFIX)
}

fn is_remote_lock_rpc_timeout(error: &str) -> bool {
    has_case_insensitive_prefix(error, REMOTE_LOCK_RPC_TIMED_OUT_PREFIX)
}

/// Only the local backend's explicit no-grant responses permit reusing a round's ID.
/// RPC timeouts and unknown failures can still own a late grant and its cleanup.
fn is_definitive_lock_contention(error: &str) -> bool {
    error == "Lock acquisition timeout" || error.starts_with("Lock conflict: resource held by ")
}

fn has_case_insensitive_prefix(error: &str, expected_prefix: &str) -> bool {
    error
        .get(0..expected_prefix.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(expected_prefix))
}

fn is_unrecoverable_quorum_error(error: &str) -> bool {
    error
        .get(0..UNRECOVERABLE_QUORUM_FAILURE_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(UNRECOVERABLE_QUORUM_FAILURE_PREFIX))
}

/// Derive a safe heartbeat interval for a freshly acquired guard.
///
/// Deliberately avoids `Duration::clamp` (which asserts `min <= max` and would panic for
/// sub-second ttls where `ttl - 1s` underflows to zero). Returns `None` for degenerate cases so
/// no heartbeat is spawned:
/// - `entries_len == 0`: no acquired backend lease to renew,
/// - `interval.is_zero()` or `interval >= ttl`: too small a ttl / too large an interval to renew.
fn derive_refresh_interval(entries_len: usize, ttl: Duration, injected: Option<Duration>) -> Option<Duration> {
    if entries_len == 0 {
        return None;
    }
    let interval = injected.unwrap_or(ttl / 3);
    if interval.is_zero() || interval >= ttl {
        return None;
    }
    Some(interval)
}

/// Compute the initial heartbeat tick with bounded downward jitter (`0..interval/4`)
/// for intervals `>= 1s`, clamped safely to `>= now + 50ms` and strictly below
/// `quorum_valid_until` so large batches do not fire all `Refresh` RPCs on the exact
/// same millisecond. When `batch_slot` is `Some((slot, total))` with `total > 1`,
/// jitter is stratified evenly across `total` disjoint sub-windows within
/// `0..interval/4` (with `jitter_seed` decorrelating concurrent batches inside each
/// slot) so every batch guard refreshes smoothly across `[interval * 3 / 4, interval]`
/// without birthday-paradox clumping or missing `ttl / 3`. Short sub-second intervals
/// and delayed acquisitions whose base tick is already within `50ms` of `now` keep
/// their exact unjittered deadline.
fn first_heartbeat_instant(
    now: LockInstant,
    quorum_valid_until: Option<LockInstant>,
    ttl: Duration,
    interval: Duration,
    jitter_seed: u64,
    batch_slot: Option<(usize, usize)>,
) -> LockInstant {
    // Acquisition can consume most of the original lease. Anchor the first tick
    // to that lease instead of waiting another full interval after admission.
    let base = quorum_valid_until
        .and_then(|deadline| deadline.checked_sub(ttl.saturating_sub(interval)))
        .unwrap_or(now)
        .min(now.checked_add(interval).unwrap_or(now));

    if interval < HEARTBEAT_JITTER_MIN_INTERVAL {
        return base;
    }

    let Some(valid_until) = quorum_valid_until else {
        return base;
    };
    let min_first_refresh = now.checked_add(HEARTBEAT_JITTER_MIN_LEAD).unwrap_or(now);
    if base <= min_first_refresh || valid_until <= min_first_refresh {
        return base;
    }

    let max_jitter = interval / 4;
    let max_jitter_nanos = u64::try_from(max_jitter.as_nanos()).unwrap_or(u64::MAX);
    if max_jitter_nanos == 0 {
        return base;
    }

    let jitter_nanos = match batch_slot {
        Some((slot, total)) if total > 1 => {
            let bounded_slot = u128::from((slot % total) as u64);
            let total_u128 = u128::from(total as u64);
            let max_u128 = u128::from(max_jitter_nanos);
            let slot_start = (max_u128 * bounded_slot) / total_u128;
            let slot_end = (max_u128 * (bounded_slot + 1)) / total_u128;
            let slot_width = slot_end.saturating_sub(slot_start).max(1);
            let offset = u128::from(jitter_seed) % slot_width;
            u64::try_from((slot_start + offset).min(max_u128.saturating_sub(1))).unwrap_or(0)
        }
        _ => jitter_seed % max_jitter_nanos,
    };
    let jitter = Duration::from_nanos(jitter_nanos);
    let jittered = base.checked_sub(jitter).unwrap_or(min_first_refresh).max(min_first_refresh);
    if jittered < valid_until { jittered } else { base }
}

fn classify_lock_failure(error: &str) -> LockAcquireFailureKind {
    if is_unrecoverable_quorum_error(error) {
        return LockAcquireFailureKind::UnrecoverableQuorum;
    }

    if error.to_ascii_lowercase().contains("timeout") || is_remote_lock_rpc_failure(error) {
        return LockAcquireFailureKind::RetryableContention;
    }

    LockAcquireFailureKind::NonRetryable
}

fn classify_lock_error_failure(error: &LockError) -> LockAcquireFailureKind {
    if error.is_retryable() {
        LockAcquireFailureKind::RetryableContention
    } else {
        classify_lock_failure(&error.to_string())
    }
}

fn should_warn_lock_failure(error: &str) -> bool {
    if is_remote_lock_rpc_failure(error) {
        return !is_remote_lock_rpc_timeout(error);
    }

    matches!(
        classify_lock_failure(error),
        LockAcquireFailureKind::NonRetryable | LockAcquireFailureKind::UnrecoverableQuorum
    )
}

/// Shared signal that the associated lock grant can no longer authorize a write.
/// Distributed guards use lease and quorum state. Fast guards signal when their
/// local grant is removed.
#[derive(Debug, Default)]
pub struct LockLostSignal {
    lost: AtomicBool,
    valid_until: Mutex<Option<LockInstant>>,
    notify: Notify,
    voters: Option<Box<(usize, Vec<Arc<LockLostSignal>>)>>,
    runtime: LockRuntime,
}

impl LockLostSignal {
    fn with_runtime(runtime: LockRuntime) -> Self {
        Self {
            lost: AtomicBool::new(false),
            valid_until: Mutex::new(None),
            notify: Notify::new(),
            voters: None,
            runtime,
        }
    }

    fn set_valid_until(&self, valid_until: impl Into<LockInstant>) {
        let valid_until = valid_until.into();
        if self.lost.load(Ordering::SeqCst) {
            return;
        }
        match self.valid_until.lock() {
            Ok(mut deadline) => {
                if deadline.is_some_and(|current| self.runtime.now_instant() >= current) {
                    drop(deadline);
                    self.mark_lost();
                    return;
                }
                *deadline = Some(valid_until);
                self.notify.notify_waiters();
            }
            Err(_) => self.mark_lost(),
        }
    }

    pub(crate) fn mark_lost(&self) {
        self.lost.store(true, Ordering::SeqCst);
        self.notify.notify_waiters();
    }

    /// Whether the associated guard has lost its grant.
    pub fn is_lost(&self) -> bool {
        if self.lost.load(Ordering::SeqCst) {
            return true;
        }
        if let Some((quorum, votes)) = self.voters.as_deref()
            && votes.iter().filter(|vote| !vote.is_lost()).count() < *quorum
        {
            self.mark_lost();
            return true;
        }
        let expired = match self.valid_until.lock() {
            Ok(deadline) => deadline.is_some_and(|valid_until| self.runtime.now_instant() >= valid_until),
            Err(_) => true,
        };
        if expired {
            self.mark_lost();
        }
        expired
    }

    /// Resolves once the lock is declared lost (immediately if already lost).
    pub async fn notified(&self) {
        if let Some((_, votes)) = self.voters.as_deref() {
            let mut losses: FuturesUnordered<_> = votes.iter().map(|vote| Box::pin(vote.notified())).collect();
            loop {
                let notified = self.notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.is_lost() {
                    break;
                }
                tokio::select! {
                    _ = notified => {}
                    _ = losses.next() => {}
                }
            }
            return;
        }
        self.notified_after_registration(|| {}).await;
    }

    async fn notified_after_registration(&self, after_registration: impl FnOnce()) {
        let mut after_registration = Some(after_registration);
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            if let Some(after_registration) = after_registration.take() {
                after_registration();
            }
            if self.is_lost() {
                return;
            }

            let valid_until = match self.valid_until.lock() {
                Ok(deadline) => *deadline,
                Err(_) => return,
            };
            match valid_until {
                Some(valid_until) => {
                    tokio::select! {
                        _ = self.runtime.sleep_until(valid_until) => {}
                        _ = &mut notified => {}
                    }
                }
                None => notified.await,
            }
        }
    }
}

#[derive(Clone, Debug)]
struct HeldLockEntry {
    write_lease: Option<Arc<LockLostSignal>>,
    lock_id: LockId,
    client: Arc<dyn LockClient>,
    valid_until: LockInstant,
    cache_fence_stamp: Option<CacheFenceStamp>,
}

impl HeldLockEntry {
    fn track_write_lease(&mut self, runtime: &LockRuntime) {
        let lease = Arc::new(LockLostSignal::with_runtime(runtime.clone()));
        lease.set_valid_until(self.valid_until);
        self.write_lease = Some(lease);
    }

    fn write_vote(&self) -> Option<WriteVote> {
        Some(WriteVote {
            client: Arc::clone(&self.client),
            lock_id: self.lock_id.clone(),
            lease: Arc::clone(self.write_lease.as_ref()?),
        })
    }

    fn refreshed_until(&mut self, until: LockInstant) {
        self.valid_until = until;
        if let Some(lease) = &self.write_lease {
            lease.set_valid_until(until);
        }
    }

    fn release_entry(&self) -> (LockId, Arc<dyn LockClient>) {
        (self.lock_id.clone(), self.client.clone())
    }
}

/// Own grants and pending replies until normal completion transfers their cleanup.
/// Cancelling the caller must not abort a reply that can still carry a grant.
struct LockAcquireRound<'a> {
    pending: JoinSet<LockAcquireTaskResult>,
    grants: Vec<HeldLockEntry>,
    clients: &'a Arc<[Arc<dyn LockClient>]>,
    fallback_lock_id: &'a LockId,
    runtime: LockRuntime,
}

impl LockAcquireRound<'_> {
    fn release_pending(&mut self, context: &'static str) {
        if !self.pending.is_empty() {
            DistributedLock::spawn_pending_cleanup_with_runtime(
                std::mem::take(&mut self.pending),
                Arc::clone(self.clients),
                (*self.fallback_lock_id).clone(),
                context,
                self.runtime.clone(),
            );
        }
    }

    fn rollback(&mut self, confirmed_context: &'static str, pending_context: &'static str) -> usize {
        let grants = std::mem::take(&mut self.grants);
        let achieved = grants.len();
        DistributedLock::spawn_release_cleanup(
            grants.into_iter().map(|grant| (grant.lock_id, grant.client)).collect(),
            confirmed_context,
            self.runtime.clone(),
        );
        self.release_pending(pending_context);
        achieved
    }
}

impl Drop for LockAcquireRound<'_> {
    fn drop(&mut self) {
        self.rollback("distributed_lock_cancelled_acquisition", "distributed_lock_cancelled_acquisition_cleanup");
    }
}

#[derive(Clone, Copy, Default)]
struct LockVoterRetry {
    deadline: Option<LockInstant>,
    attempts: u32,
}

/// Keep completed grants and every unconsumed batch reply owned across cancellation.
struct LockBatchAcquireRound {
    pending: JoinSet<LockBatchAcquireTaskResult>,
    grants: Vec<Vec<HeldLockEntry>>,
    clients: Arc<[Arc<dyn LockClient>]>,
    span: tracing::Span,
    runtime: LockRuntime,
}

enum BatchRetryCleanupResult {
    Key { key: usize, confirmed: bool },
    Peer { key: usize, peer: usize, confirmed: bool },
}

impl Drop for LockBatchAcquireRound {
    fn drop(&mut self) {
        let _span = self.span.enter();
        let entries = self.grants.iter().flatten().map(HeldLockEntry::release_entry).collect();
        DistributedLock::spawn_release_cleanup(entries, "distributed_lock_cancelled_batch_acquisition", self.runtime.clone());
        if !self.pending.is_empty() {
            DistributedLock::spawn_pending_batch_cleanup(
                std::mem::take(&mut self.pending),
                self.clients.clone(),
                "distributed_lock_cancelled_batch_acquisition_cleanup",
                self.runtime.clone(),
            );
        }
    }
}

#[derive(Clone, Debug)]
struct LockHeartbeatConfig {
    ttl: Duration,
    interval: Option<Duration>,
    refresh_quorum: usize,
    owner: String,
    owner_incarnation: Option<uuid::Uuid>,
    resource: ObjectKey,
    lock_type: LockType,
    all_clients: Arc<[Arc<dyn LockClient>]>,
    batch_slot: Option<(usize, usize)>,
}

#[derive(Clone, Copy, Debug, Default)]
struct LockRefreshStats {
    started: Option<LockInstant>,
    refreshed: usize,
    not_found: usize,
    refresh_errors: usize,
}

#[derive(Debug)]
struct SharedGuardEntries {
    entries: Arc<Vec<HeldLockEntry>>,
    absent: Vec<bool>,
    release_claimed: bool,
}

impl SharedGuardEntries {
    fn new(entries: Arc<Vec<HeldLockEntry>>) -> Self {
        let absent = vec![false; entries.len()];
        Self {
            entries,
            absent,
            release_claimed: false,
        }
    }
}

struct ReplenishAcquireResult {
    voter_idx: usize,
    existing_entry_idx: Option<usize>,
    requested_lock_id: LockId,
    started: LockInstant,
    result: Result<LockResponse>,
}

/// Own in-flight replenishment RPCs so cancellation, timeout, or quorum loss never
/// leaks a late grant on a recovered voter.
struct ReplenishRound {
    pending: JoinSet<ReplenishAcquireResult>,
    clients: Arc<[Arc<dyn LockClient>]>,
    runtime: LockRuntime,
}

impl Drop for ReplenishRound {
    fn drop(&mut self) {
        if !self.pending.is_empty() {
            DistributedLock::spawn_pending_replenish_cleanup(
                std::mem::take(&mut self.pending),
                Arc::clone(&self.clients),
                "distributed_lock_replenish_pending_cleanup",
                self.runtime.clone(),
            );
        }
    }
}

enum HeartbeatEvent {
    Cancelled,
    QuorumExpired,
    RefreshTick,
    ReplenishTick,
}

enum ReplenishCycleOutcome {
    Continue { any_progress: bool },
    Exit,
}

struct HeartbeatContext {
    config: LockHeartbeatConfig,
    lock_lost: Arc<LockLostSignal>,
    shared_entries: Arc<Mutex<SharedGuardEntries>>,
    cancelled: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
    track_write_votes: bool,
    runtime: LockRuntime,
}

impl HeartbeatContext {
    fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::SeqCst)
    }

    fn mark_entry_absent(&self, idx: usize) {
        let mut state = self.shared_entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        state.absent[idx] = true;
        if let Some(lease) = &state.entries[idx].write_lease {
            lease.mark_lost();
        }
    }

    fn signal_refresh_quorum_lost(&self, entries: &[HeldLockEntry], absent: &[bool], stats: LockRefreshStats) {
        warn!(
            event = EVENT_LOCK_REFRESH,
            component = LOG_COMPONENT_LOCK,
            subsystem = LOG_SUBSYSTEM_NAMESPACE,
            state = "quorum_lost",
            result = "failed",
            phase = if stats.started.is_some() { "refresh" } else { "lease_check" },
            ttl_ms = u64::try_from(self.config.ttl.as_millis()).unwrap_or(u64::MAX),
            refresh_elapsed_ms = stats.started.map(|start| u64::try_from(
                self.runtime.now_instant().saturating_duration_since(start).as_millis()
            )
            .unwrap_or(u64::MAX)),
            absent_votes = absent.iter().filter(|lost| **lost).count(),
            refreshed = stats.refreshed,
            not_found = stats.not_found,
            refresh_errors = stats.refresh_errors,
            entries = entries.len(),
            refresh_quorum = self.config.refresh_quorum,
            "lock refresh lost quorum"
        );
        record_lock_refresh_quorum_lost();
        let surviving: Vec<_> = entries
            .iter()
            .enumerate()
            .filter(|(idx, _)| !absent.get(*idx).copied().unwrap_or(false))
            .map(|(_, entry)| entry.release_entry())
            .collect();
        let should_release = {
            let mut state = self.shared_entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if !state.release_claimed {
                state.release_claimed = true;
                true
            } else {
                false
            }
        };
        if should_release {
            DistributedLock::spawn_release_cleanup(surviving, "distributed_lock_heartbeat_quorum_lost", self.runtime.clone());
        }
        for lease in entries.iter().filter_map(|entry| entry.write_lease.as_ref()) {
            lease.mark_lost();
        }
        self.lock_lost.mark_lost();
    }
}

/// One confirmed writer grant, renewed only by the guard that acquired it.
#[derive(Clone, Debug)]
struct WriteVote {
    client: Arc<dyn LockClient>,
    lock_id: LockId,
    lease: Arc<LockLostSignal>,
}

#[derive(Debug)]
enum WriteDomainOwnership {
    Direct,
    Borrowed {
        votes: Vec<WriteVote>,
        _owners: Vec<Arc<crate::namespace::NamespaceLockGuard>>,
    },
}

// The public iterator lends IDs for the lifetime of the guard. Retain a
// replacement ID only when a caller actually observes it.
#[derive(Debug)]
struct ObservedGrantId {
    id: LockId,
    next: OnceLock<Box<ObservedGrantId>>,
}

impl Drop for ObservedGrantId {
    fn drop(&mut self) {
        let mut tail = self.next.take();
        while let Some(mut node) = tail {
            tail = node.next.take();
        }
    }
}

/// A RAII guard for distributed locks that releases the lock asynchronously when dropped.
#[derive(Debug)]
pub struct DistributedLockGuard {
    /// The public-facing lock id. For multi-client scenarios this is typically
    /// an aggregate id; for single-client it is the only id.
    lock_id: LockId,
    /// Immutable initial grants keep references returned by granted_lock_ids stable.
    entries: Arc<Vec<HeldLockEntry>>,
    observed_replacements: OnceLock<Box<ObservedGrantId>>,
    /// Shared live leases (initial + dynamically replenished voters) and release claim.
    /// Synchronized via `std::sync::Mutex` so `Drop`/`release()` synchronously snapshots
    /// and unlocks every held voter without racing the heartbeat task.
    shared_entries: Arc<Mutex<SharedGuardEntries>>,
    lock_type: LockType,
    /// If true, Drop will not try to release (used if user manually released).
    disarmed: bool,
    /// Cooperative cancellation flag/signal observed by the background heartbeat task.
    cancelled: Arc<AtomicBool>,
    cancel_notify: Arc<Notify>,
    /// Background lease task for renewable leases.
    refresh_task: Option<JoinHandle<()>>,
    /// Lock-loss signal, shared with the heartbeat task.
    lock_lost: Arc<LockLostSignal>,
    write_domain: Option<Box<WriteDomainOwnership>>,
    cache_fence_proof: Option<CacheFenceProof>,
    acquire_stats: LockAcquireStats,
    runtime: LockRuntime,
}

impl DistributedLockGuard {
    /// Create a new guard.
    ///
    /// - `lock_id` is the id returned to the caller (`lock_id()`).
    /// - `entries` is the full list of underlying leases that should be refreshed and released
    ///   with this guard.
    /// - `heartbeat`: lease TTL, optional renewal cadence, quorum, and diagnostics.
    fn new(
        lock_id: LockId,
        entries: Vec<HeldLockEntry>,
        lock_type: LockType,
        heartbeat: LockHeartbeatConfig,
        track_write_votes: bool,
        runtime: LockRuntime,
    ) -> Self {
        Self::new_with_stats(
            lock_id,
            entries,
            lock_type,
            heartbeat,
            track_write_votes,
            LockAcquireStats::default(),
            runtime,
        )
    }

    fn new_with_stats(
        lock_id: LockId,
        mut entries: Vec<HeldLockEntry>,
        lock_type: LockType,
        heartbeat: LockHeartbeatConfig,
        track_write_votes: bool,
        acquire_stats: LockAcquireStats,
        runtime: LockRuntime,
    ) -> Self {
        record_lock_held_acquire(lock_type);
        let cache_fence_proof = (lock_type == LockType::Shared)
            .then(|| {
                CacheFenceProof::from_grants(
                    &heartbeat.resource,
                    entries.iter().filter_map(|entry| entry.cache_fence_stamp),
                    heartbeat.refresh_quorum,
                )
            })
            .flatten();
        let lock_lost = Arc::new(LockLostSignal::with_runtime(runtime.clone()));
        match Self::quorum_valid_until(&entries, heartbeat.refresh_quorum) {
            Some(valid_until) => lock_lost.set_valid_until(valid_until),
            None => lock_lost.mark_lost(),
        }
        // Non-renewable guards are fenced directly by LockLostSignal's deadline checks.
        if track_write_votes {
            for entry in &mut entries {
                entry.track_write_lease(&runtime);
            }
        }
        // Most guards drop before their first heartbeat. Share the initial grants
        // until a refresh changes deadlines or a replacement changes membership.
        let entries = Arc::new(entries);
        let shared_entries = Arc::new(Mutex::new(SharedGuardEntries::new(Arc::clone(&entries))));
        let cancelled = Arc::new(AtomicBool::new(false));
        let cancel_notify = Arc::new(Notify::new());
        let refresh_task = heartbeat.interval.and_then(|_| {
            tokio::runtime::Handle::try_current().ok().map(|handle| {
                let entries = Arc::clone(&entries);
                let ctx = HeartbeatContext {
                    config: heartbeat,
                    lock_lost: Arc::clone(&lock_lost),
                    shared_entries: Arc::clone(&shared_entries),
                    cancelled: Arc::clone(&cancelled),
                    cancel_notify: Arc::clone(&cancel_notify),
                    track_write_votes,
                    runtime: runtime.clone(),
                };
                handle.spawn(tracing::Instrument::in_current_span(Self::run_heartbeat(entries, ctx)))
            })
        });
        Self {
            write_domain: track_write_votes.then(|| Box::new(WriteDomainOwnership::Direct)),
            lock_id,
            entries,
            observed_replacements: OnceLock::new(),
            shared_entries,
            lock_type,
            disarmed: false,
            cancelled,
            cancel_notify,
            refresh_task,
            lock_lost,
            cache_fence_proof,
            acquire_stats,
            runtime,
        }
    }

    fn quorum_valid_until(entries: &[HeldLockEntry], refresh_quorum: usize) -> Option<LockInstant> {
        if refresh_quorum == 0 || entries.len() < refresh_quorum {
            return None;
        }

        let mut deadlines: Vec<_> = entries.iter().map(|entry| entry.valid_until).collect();
        deadlines.sort_unstable();
        deadlines.get(deadlines.len() - refresh_quorum).copied()
    }

    /// Conservative quorum deadline considering only non-absent entries whose local deadline
    /// is strictly in the future (`> now`). Returns `None` once live valid voters drop below
    /// `refresh_quorum`.
    fn live_quorum_valid_until(
        entries: &[HeldLockEntry],
        absent: &[bool],
        refresh_quorum: usize,
        now: LockInstant,
    ) -> Option<LockInstant> {
        if refresh_quorum == 0 {
            return None;
        }

        let mut deadlines: Vec<LockInstant> = entries
            .iter()
            .enumerate()
            .filter(|(idx, entry)| !absent.get(*idx).copied().unwrap_or(false) && entry.valid_until > now)
            .map(|(_, entry)| entry.valid_until)
            .collect();
        if deadlines.len() < refresh_quorum {
            return None;
        }
        deadlines.sort_unstable();
        deadlines.get(deadlines.len() - refresh_quorum).copied()
    }

    /// Identify voters in `all_clients` that either have no tracked entry yet or whose
    /// tracked entry was authoritatively reported `absent` (`Ok(false)` on refresh).
    fn replenish_targets(
        all_clients: &[Arc<dyn LockClient>],
        entries: &[HeldLockEntry],
        absent: &[bool],
    ) -> Vec<(usize, Option<usize>)> {
        let mut targets = Vec::new();
        for (voter_idx, client) in all_clients.iter().enumerate() {
            if all_clients[..voter_idx].iter().any(|prev| Arc::ptr_eq(prev, client)) {
                continue;
            }
            let mut existing_absent = None;
            let mut has_tracked_live = false;
            for (entry_idx, entry) in entries.iter().enumerate() {
                if Arc::ptr_eq(&entry.client, client) {
                    if absent.get(entry_idx).copied().unwrap_or(false) {
                        existing_absent = Some(entry_idx);
                    } else {
                        has_tracked_live = true;
                        break;
                    }
                }
            }
            if !has_tracked_live {
                targets.push((voter_idx, existing_absent));
            }
        }
        targets
    }

    fn needs_degraded_maintenance(
        all_clients: &[Arc<dyn LockClient>],
        entries: &[HeldLockEntry],
        absent: &[bool],
        refresh_failed: &[bool],
        now: LockInstant,
    ) -> bool {
        let has_probe_entry = entries.iter().enumerate().any(|(idx, entry)| {
            !absent.get(idx).copied().unwrap_or(false)
                && (refresh_failed.get(idx).copied().unwrap_or(false) || entry.valid_until <= now)
        });
        has_probe_entry || !Self::replenish_targets(all_clients, entries, absent).is_empty()
    }

    /// Probe voters whose last refresh errored and replenish missing/absent voters while
    /// strictly maintaining a live refresh quorum.
    ///
    /// SAFETY INVARIANT (zero split-brain): never acquires a missing/absent voter unless
    /// `live_quorum_valid_until` strictly exceeds `now_instant()` both before dispatch and
    /// at commit time. Any grant received after cancellation or quorum loss is immediately
    /// released.
    async fn run_replenish_cycle(
        entries: &mut Vec<HeldLockEntry>,
        absent: &mut Vec<bool>,
        refresh_failed: &mut Vec<bool>,
        ctx: &HeartbeatContext,
    ) -> ReplenishCycleOutcome {
        if ctx.is_cancelled() {
            return ReplenishCycleOutcome::Exit;
        }
        let step_started = ctx.runtime.now_instant();
        let Some(mut valid_until) = Self::live_quorum_valid_until(entries, absent, ctx.config.refresh_quorum, step_started)
        else {
            ctx.signal_refresh_quorum_lost(entries, absent, LockRefreshStats::default());
            return ReplenishCycleOutcome::Exit;
        };
        ctx.lock_lost.set_valid_until(valid_until);

        let rpc_timeout = (ctx.config.ttl / 4).clamp(Duration::from_millis(1), HEARTBEAT_REPLENISH_MAX_RPC_TIMEOUT);
        let mut any_progress = false;

        // Phase A: Probe entries whose previous refresh returned an RPC error (or expired
        // without an authoritative `Ok(false)` yet) using `refresh` only. If the voter
        // restarted and returns `Ok(false)`, it becomes `absent` and is replenished below.
        let mut probe_pending = FuturesUnordered::new();
        for (idx, entry) in entries.iter().enumerate() {
            if !absent[idx] && (refresh_failed[idx] || entry.valid_until <= step_started) {
                let refresh_started = ctx.runtime.now_instant();
                let lock_id = entry.lock_id.clone();
                let client = Arc::clone(&entry.client);
                probe_pending.push(async move { (idx, refresh_started, client.refresh(&lock_id).await) });
            }
        }
        if !probe_pending.is_empty() {
            let probe_deadline = step_started.checked_add(rpc_timeout).unwrap_or(valid_until).min(valid_until);
            let cancelled = ctx.cancel_notify.notified();
            tokio::pin!(cancelled);
            cancelled.as_mut().enable();
            while !probe_pending.is_empty() {
                if ctx.is_cancelled() {
                    return ReplenishCycleOutcome::Exit;
                }
                let Some(current_valid_until) =
                    Self::live_quorum_valid_until(entries, absent, ctx.config.refresh_quorum, ctx.runtime.now_instant())
                else {
                    ctx.signal_refresh_quorum_lost(entries, absent, LockRefreshStats::default());
                    return ReplenishCycleOutcome::Exit;
                };
                valid_until = current_valid_until;
                ctx.lock_lost.set_valid_until(valid_until);

                let next = tokio::select! {
                    biased;
                    _ = &mut cancelled => return ReplenishCycleOutcome::Exit,
                    _ = ctx.runtime.sleep_until(valid_until) => {
                        ctx.signal_refresh_quorum_lost(entries, absent, LockRefreshStats::default());
                        return ReplenishCycleOutcome::Exit;
                    }
                    _ = ctx.runtime.sleep_until(probe_deadline) => break,
                    next = probe_pending.next() => next,
                };
                let Some((idx, refresh_started, result)) = next else {
                    break;
                };
                match result {
                    Ok(true) => {
                        refresh_failed[idx] = false;
                        entries[idx].refreshed_until(refresh_started.checked_add(ctx.config.ttl).unwrap_or(refresh_started));
                        any_progress = true;
                    }
                    Ok(false) => {
                        absent[idx] = true;
                        refresh_failed[idx] = false;
                        entries[idx].valid_until = ctx.runtime.now_instant();
                        ctx.mark_entry_absent(idx);
                        any_progress = true;
                    }
                    Err(_) => {
                        refresh_failed[idx] = true;
                    }
                }
            }
        }

        // Re-verify strict refresh quorum before issuing any replenishment `acquire_lock` RPCs.
        if ctx.is_cancelled() {
            return ReplenishCycleOutcome::Exit;
        }
        let after_probe = ctx.runtime.now_instant();
        let Some(valid_until) = Self::live_quorum_valid_until(entries, absent, ctx.config.refresh_quorum, after_probe) else {
            ctx.signal_refresh_quorum_lost(entries, absent, LockRefreshStats::default());
            return ReplenishCycleOutcome::Exit;
        };
        ctx.lock_lost.set_valid_until(valid_until);

        // Phase B: Issue short-timeout non-blocking `acquire_lock` RPCs in parallel to missing
        // or confirmed-`absent` voters while strictly holding a valid refresh quorum.
        let targets = Self::replenish_targets(&ctx.config.all_clients, entries, absent);
        if targets.is_empty() {
            return ReplenishCycleOutcome::Continue { any_progress };
        }

        let acquire_wait = (ctx.config.ttl / 4).clamp(Duration::from_millis(1), HEARTBEAT_REPLENISH_MAX_ACQUIRE_WAIT);
        let replenish_deadline = after_probe.checked_add(rpc_timeout).unwrap_or(valid_until).min(valid_until);
        let mut round = ReplenishRound {
            pending: JoinSet::new(),
            clients: Arc::clone(&ctx.config.all_clients),
            runtime: ctx.runtime.clone(),
        };
        for (voter_idx, existing_entry_idx) in targets {
            let client = Arc::clone(&ctx.config.all_clients[voter_idx]);
            let mut req = ctx
                .runtime
                .new_lock_request(ctx.config.resource.clone(), ctx.config.lock_type, ctx.config.owner.clone())
                .with_acquire_timeout(acquire_wait)
                .with_ttl(ctx.config.ttl)
                .with_suppress_contention_logs(true);
            if let Some(incarnation) = ctx.config.owner_incarnation {
                req = req.with_owner_incarnation(incarnation);
            }
            let requested_lock_id = req.lock_id.clone();
            let started = ctx.runtime.now_instant();
            round.pending.spawn(async move {
                let result = client.acquire_lock(&req).await;
                ReplenishAcquireResult {
                    voter_idx,
                    existing_entry_idx,
                    requested_lock_id,
                    started,
                    result,
                }
            });
        }

        let cancelled = ctx.cancel_notify.notified();
        tokio::pin!(cancelled);
        cancelled.as_mut().enable();
        while !round.pending.is_empty() {
            if ctx.is_cancelled() {
                drop(round);
                return ReplenishCycleOutcome::Exit;
            }
            let Some(current_valid_until) =
                Self::live_quorum_valid_until(entries, absent, ctx.config.refresh_quorum, ctx.runtime.now_instant())
            else {
                drop(round);
                ctx.signal_refresh_quorum_lost(entries, absent, LockRefreshStats::default());
                return ReplenishCycleOutcome::Exit;
            };
            ctx.lock_lost.set_valid_until(current_valid_until);

            let joined = tokio::select! {
                biased;
                _ = &mut cancelled => {
                    drop(round);
                    return ReplenishCycleOutcome::Exit;
                }
                _ = ctx.runtime.sleep_until(current_valid_until) => {
                    drop(round);
                    ctx.signal_refresh_quorum_lost(entries, absent, LockRefreshStats::default());
                    return ReplenishCycleOutcome::Exit;
                }
                _ = ctx.runtime.sleep_until(replenish_deadline) => break,
                joined = round.pending.join_next() => joined,
            };
            let Some(joined) = joined else {
                break;
            };
            let Ok(res) = joined else {
                continue;
            };
            let Ok(resp) = res.result else {
                continue;
            };
            if !resp.success {
                continue;
            }

            let grant_valid_until = res.started.checked_add(ctx.config.ttl).unwrap_or(res.started);
            let lock_id = resp.lock_info.map(|info| info.id).unwrap_or(res.requested_lock_id);
            let mut new_entry = HeldLockEntry {
                write_lease: None,
                lock_id,
                client: Arc::clone(&ctx.config.all_clients[res.voter_idx]),
                valid_until: grant_valid_until,
                cache_fence_stamp: resp.cache_fence_stamp,
            };
            let now_commit = ctx.runtime.now_instant();
            let quorum_still_valid =
                Self::live_quorum_valid_until(entries, absent, ctx.config.refresh_quorum, now_commit).is_some();
            let rejected_entry = if !quorum_still_valid || grant_valid_until <= now_commit {
                Some(new_entry)
            } else {
                let mut state = ctx.shared_entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.release_claimed || ctx.is_cancelled() {
                    Some(new_entry)
                } else {
                    // Reusing the lost lease would revive guards that borrowed the old grant.
                    if ctx.track_write_votes {
                        new_entry.track_write_lease(&ctx.runtime);
                    }
                    match res.existing_entry_idx {
                        Some(idx) => {
                            entries[idx] = new_entry.clone();
                            absent[idx] = false;
                            refresh_failed[idx] = false;
                            Arc::make_mut(&mut state.entries)[idx] = new_entry;
                            state.absent[idx] = false;
                        }
                        None => {
                            entries.push(new_entry.clone());
                            absent.push(false);
                            refresh_failed.push(false);
                            Arc::make_mut(&mut state.entries).push(new_entry);
                            state.absent.push(false);
                        }
                    }
                    None
                }
            };
            if let Some(rejected) = rejected_entry {
                DistributedLock::spawn_release_cleanup(
                    vec![(rejected.lock_id, rejected.client)],
                    "distributed_lock_replenish_discarded",
                    ctx.runtime.clone(),
                );
                if !quorum_still_valid {
                    drop(round);
                    ctx.signal_refresh_quorum_lost(entries, absent, LockRefreshStats::default());
                    return ReplenishCycleOutcome::Exit;
                }
                if ctx.is_cancelled() {
                    drop(round);
                    return ReplenishCycleOutcome::Exit;
                }
            } else {
                any_progress = true;
                if let Some(updated_valid_until) =
                    Self::live_quorum_valid_until(entries, absent, ctx.config.refresh_quorum, now_commit)
                {
                    ctx.lock_lost.set_valid_until(updated_valid_until);
                }
                let live_voters = entries
                    .iter()
                    .enumerate()
                    .filter(|(idx, entry)| !absent[*idx] && entry.valid_until > now_commit)
                    .count();
                debug!(
                    resource = %ctx.config.resource,
                    owner = %ctx.config.owner,
                    voter_idx = res.voter_idx,
                    live_voters,
                    total_voters = ctx.config.all_clients.len(),
                    "Replenished degraded distributed lock voter"
                );
            }
        }
        drop(round);
        ReplenishCycleOutcome::Continue { any_progress }
    }

    /// Refresh every tracked lease while a quorum is still known to be valid, and
    /// replenish degraded voters (missing or restarted) while strictly holding a valid
    /// refresh quorum.
    ///
    /// A successful refresh extends only that entry's conservative local deadline. RPC errors
    /// retain the previous deadline, so transient jitter is tolerated but an unconfirmed lease
    /// can never remain valid beyond its backend TTL. Waiting for a slow refresh is also fenced
    /// by the current quorum deadline.
    async fn run_heartbeat(mut entries: Arc<Vec<HeldLockEntry>>, ctx: HeartbeatContext) {
        let Some(interval) = ctx.config.interval else {
            return;
        };

        let now = ctx.runtime.now_instant();
        let jitter_seed: u64 = ctx.runtime.next_u64();
        let first_refresh = first_heartbeat_instant(
            now,
            Self::quorum_valid_until(&entries, ctx.config.refresh_quorum),
            ctx.config.ttl,
            interval,
            jitter_seed,
            ctx.config.batch_slot,
        );
        let mut ticker = ctx.runtime.interval_at_delay(first_refresh, interval);

        let base_replenish_interval = interval.min(HEARTBEAT_REPLENISH_INITIAL_INTERVAL);
        let max_replenish_backoff = interval.min(HEARTBEAT_REPLENISH_MAX_BACKOFF);
        let mut absent = vec![false; entries.len()];
        let mut refresh_failed = vec![false; entries.len()];
        let mut replenish_backoff = base_replenish_interval;
        let mut next_replenish: Option<LockInstant> =
            if Self::needs_degraded_maintenance(&ctx.config.all_clients, &entries, &absent, &refresh_failed, now) {
                now.checked_add(replenish_backoff)
            } else {
                None
            };

        loop {
            let cancelled = ctx.cancel_notify.notified();
            tokio::pin!(cancelled);
            cancelled.as_mut().enable();
            if ctx.is_cancelled() {
                return;
            }

            let loop_now = ctx.runtime.now_instant();
            let Some(valid_until) = Self::live_quorum_valid_until(&entries, &absent, ctx.config.refresh_quorum, loop_now) else {
                ctx.signal_refresh_quorum_lost(&entries, &absent, LockRefreshStats::default());
                return;
            };
            ctx.lock_lost.set_valid_until(valid_until);

            if !Self::needs_degraded_maintenance(&ctx.config.all_clients, &entries, &absent, &refresh_failed, loop_now) {
                next_replenish = None;
                replenish_backoff = base_replenish_interval;
            } else if next_replenish.is_none() {
                replenish_backoff = base_replenish_interval;
                next_replenish = loop_now.checked_add(replenish_backoff);
            }

            let event = tokio::select! {
                biased;
                _ = &mut cancelled => HeartbeatEvent::Cancelled,
                _ = ctx.runtime.sleep_until(valid_until) => HeartbeatEvent::QuorumExpired,
                _ = ticker.tick() => HeartbeatEvent::RefreshTick,
                _ = async {
                    if let Some(deadline) = next_replenish {
                        ctx.runtime.sleep_until(deadline).await;
                    }
                }, if next_replenish.is_some() => HeartbeatEvent::ReplenishTick,
            };

            match event {
                HeartbeatEvent::Cancelled => return,
                HeartbeatEvent::QuorumExpired => {
                    ctx.signal_refresh_quorum_lost(&entries, &absent, LockRefreshStats::default());
                    return;
                }
                HeartbeatEvent::ReplenishTick => {
                    match Self::run_replenish_cycle(Arc::make_mut(&mut entries), &mut absent, &mut refresh_failed, &ctx).await {
                        ReplenishCycleOutcome::Exit => return,
                        ReplenishCycleOutcome::Continue { any_progress } => {
                            let after_replenish = ctx.runtime.now_instant();
                            let Some(valid_until) =
                                Self::live_quorum_valid_until(&entries, &absent, ctx.config.refresh_quorum, after_replenish)
                            else {
                                ctx.signal_refresh_quorum_lost(&entries, &absent, LockRefreshStats::default());
                                return;
                            };
                            ctx.lock_lost.set_valid_until(valid_until);
                            if Self::needs_degraded_maintenance(
                                &ctx.config.all_clients,
                                &entries,
                                &absent,
                                &refresh_failed,
                                after_replenish,
                            ) {
                                if any_progress {
                                    replenish_backoff = base_replenish_interval;
                                } else {
                                    replenish_backoff = replenish_backoff.saturating_mul(2).min(max_replenish_backoff);
                                }
                                next_replenish = after_replenish.checked_add(replenish_backoff);
                            } else {
                                replenish_backoff = base_replenish_interval;
                                next_replenish = None;
                            }
                        }
                    }
                }
                HeartbeatEvent::RefreshTick => {
                    let mut stats = LockRefreshStats {
                        started: Some(ctx.runtime.now_instant()),
                        ..Default::default()
                    };
                    let mut state_changed = false;
                    let mut pending = FuturesUnordered::new();
                    for (idx, entry) in entries.iter().enumerate() {
                        if absent[idx] {
                            continue;
                        }
                        let refresh_started = ctx.runtime.now_instant();
                        let lock_id = entry.lock_id.clone();
                        let client = Arc::clone(&entry.client);
                        pending.push(async move { (idx, refresh_started, client.refresh(&lock_id).await) });
                    }

                    while !pending.is_empty() {
                        if ctx.is_cancelled() {
                            return;
                        }
                        let Some(valid_until) = Self::live_quorum_valid_until(
                            &entries,
                            &absent,
                            ctx.config.refresh_quorum,
                            ctx.runtime.now_instant(),
                        ) else {
                            ctx.signal_refresh_quorum_lost(&entries, &absent, stats);
                            return;
                        };
                        ctx.lock_lost.set_valid_until(valid_until);

                        let next = tokio::select! {
                            biased;
                            _ = &mut cancelled => return,
                            _ = ctx.runtime.sleep_until(valid_until) => {
                                ctx.signal_refresh_quorum_lost(&entries, &absent, stats);
                                return;
                            }
                            next = pending.next() => next
                        };
                        let Some((idx, refresh_started, result)) = next else {
                            break;
                        };

                        match result {
                            Ok(true) => {
                                stats.refreshed += 1;
                                if refresh_failed[idx] {
                                    refresh_failed[idx] = false;
                                    state_changed = true;
                                }
                                Arc::make_mut(&mut entries)[idx]
                                    .refreshed_until(refresh_started.checked_add(ctx.config.ttl).unwrap_or(refresh_started));
                            }
                            Ok(false) => {
                                stats.not_found += 1;
                                absent[idx] = true;
                                refresh_failed[idx] = false;
                                Arc::make_mut(&mut entries)[idx].valid_until = ctx.runtime.now_instant();
                                ctx.mark_entry_absent(idx);
                                state_changed = true;
                            }
                            Err(_) => {
                                stats.refresh_errors += 1;
                                if !refresh_failed[idx] {
                                    refresh_failed[idx] = true;
                                    state_changed = true;
                                }
                            }
                        }
                    }

                    let after_refresh = ctx.runtime.now_instant();
                    match Self::live_quorum_valid_until(&entries, &absent, ctx.config.refresh_quorum, after_refresh) {
                        Some(valid_until) => {
                            ctx.lock_lost.set_valid_until(valid_until);
                            if state_changed {
                                replenish_backoff = base_replenish_interval;
                                if Self::needs_degraded_maintenance(
                                    &ctx.config.all_clients,
                                    &entries,
                                    &absent,
                                    &refresh_failed,
                                    after_refresh,
                                ) {
                                    next_replenish = after_refresh.checked_add(replenish_backoff);
                                } else {
                                    next_replenish = None;
                                }
                            }
                        }
                        None => {
                            ctx.signal_refresh_quorum_lost(&entries, &absent, stats);
                            return;
                        }
                    }
                }
            }
        }
    }

    /// Get the lock id associated with this guard
    pub fn lock_id(&self) -> &LockId {
        &self.lock_id
    }

    fn write_votes(&self) -> Vec<WriteVote> {
        match self.write_domain.as_deref() {
            Some(WriteDomainOwnership::Direct) => {
                let state = self.shared_entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.release_claimed {
                    return Vec::new();
                }
                state
                    .entries
                    .iter()
                    .zip(&state.absent)
                    .filter(|(_, absent)| !**absent)
                    .filter_map(|(entry, _)| entry.write_vote())
                    .collect()
            }
            Some(WriteDomainOwnership::Borrowed { votes, .. }) => votes.clone(),
            None => Vec::new(),
        }
    }

    fn observed_grant_id(&self, index: usize, id: &LockId) -> &LockId {
        if let Some(initial) = self.entries.get(index)
            && initial.lock_id == *id
        {
            return &initial.lock_id;
        }
        let mut next = &self.observed_replacements;
        loop {
            let observed = next.get_or_init(|| {
                Box::new(ObservedGrantId {
                    id: id.clone(),
                    next: OnceLock::new(),
                })
            });
            if observed.id == *id {
                return &observed.id;
            }
            next = &observed.next;
        }
    }

    /// Snapshot the actual granted peer identities, including replenished voters.
    pub fn granted_lock_ids(&self) -> impl Iterator<Item = &LockId> {
        let mut ids = Vec::new();
        if let Some(WriteDomainOwnership::Borrowed { votes, .. }) = self.write_domain.as_deref() {
            ids.extend(votes.iter().filter(|vote| !vote.lease.is_lost()).map(|vote| &vote.lock_id));
        } else {
            let state = self.shared_entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if !state.release_claimed {
                ids.extend(
                    state
                        .entries
                        .iter()
                        .zip(&state.absent)
                        .enumerate()
                        .filter(|(_, (_, absent))| !**absent)
                        .map(|(idx, (entry, _))| self.observed_grant_id(idx, &entry.lock_id)),
                );
            }
        }
        ids.into_iter()
    }

    /// Read-quorum cache-fence proof carried by this guard, when every required
    /// voter supplied one valid, distinct stamp.
    pub fn cache_fence_proof(&self) -> Option<&CacheFenceProof> {
        self.cache_fence_proof.as_ref()
    }

    /// Quantitative telemetry captured during lock acquisition.
    pub fn acquire_stats(&self) -> LockAcquireStats {
        self.acquire_stats
    }

    pub(crate) fn is_exclusive(&self) -> bool {
        self.lock_type == LockType::Exclusive
    }

    /// Whether the guard's heartbeat has observed a refresh-quorum loss.
    pub fn is_lock_lost(&self) -> bool {
        self.lock_lost.is_lost()
    }

    /// Shared lock-loss signal (used by callers to `select!` on `notified()`; Phase 2).
    pub fn lock_lost(&self) -> Arc<LockLostSignal> {
        self.lock_lost.clone()
    }

    /// Abort the heartbeat task, if running. Idempotent.
    ///
    /// Aborting may truncate an in-flight refresh or replenishment round; refresh is
    /// idempotent and only extends an existing lease, while `ReplenishRound::drop` hands
    /// off any in-flight replenishment RPCs for background cleanup so no grant leaks.
    fn stop_heartbeat(&mut self) {
        self.cancelled.store(true, Ordering::SeqCst);
        self.cancel_notify.notify_waiters();
        if let Some(task) = self.refresh_task.take() {
            task.abort();
        }
    }

    fn invalidate_write_votes(&mut self) {
        if let Some(domain) = self.write_domain.take() {
            self.lock_lost.mark_lost();
            if matches!(*domain, WriteDomainOwnership::Direct) {
                let state = self.shared_entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
                for lease in state.entries.iter().filter_map(|entry| entry.write_lease.as_ref()) {
                    lease.mark_lost();
                }
            }
        }
    }

    /// Manually disarm the guard so dropping it won't release the lock.
    /// Call this if you explicitly released the lock elsewhere.
    pub fn disarm(&mut self) {
        // Stop renewing a lock the caller says it released elsewhere.
        self.stop_heartbeat();
        self.shared_entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .release_claimed = true;
        if !self.disarmed {
            self.invalidate_write_votes();
            record_lock_held_release(self.lock_type);
        }
        self.disarmed = true;
    }

    /// Check if the guard has been disarmed (lock already released)
    pub fn is_disarmed(&self) -> bool {
        self.disarmed
    }

    /// Manually release the lock early.
    /// This spawns a background release task and then disarms the guard
    /// to prevent double-release on drop.
    /// Returns true if release was scheduled or the guard was already disarmed.
    pub fn release(&mut self) -> bool {
        // Stop the heartbeat before releasing so no refresh or replenishment races the unlock.
        // Abort is safe even if disarmed (take() makes it idempotent / a no-op when never spawned).
        self.stop_heartbeat();

        if self.disarmed {
            // Lock was already released, return true to indicate lock is in released state
            return true;
        }

        let entries = {
            let mut state = self.shared_entries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
            if state.release_claimed {
                Vec::new()
            } else {
                state.release_claimed = true;
                state
                    .entries
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| !state.absent.get(*idx).copied().unwrap_or(false))
                    .map(|(_, entry)| entry.release_entry())
                    .collect()
            }
        };
        DistributedLock::spawn_release_cleanup(entries, "distributed_lock_guard_release", self.runtime.clone());
        self.invalidate_write_votes();

        // Disarm to prevent double-release on drop
        self.disarmed = true;
        record_lock_held_release(self.lock_type);
        true
    }
}

impl Drop for DistributedLockGuard {
    fn drop(&mut self) {
        // Call release() to handle the actual release logic
        // If already disarmed, release() will return early
        // Setting disarmed in release() is harmless here since we're dropping anyway
        let _ = self.release();
    }
}

/// Distributed lock handler for distributed use cases
/// Uses quorum-based acquisition and aggregate lock ID mapping
#[derive(Clone, Debug)]
pub struct DistributedLock {
    /// Lock clients for this namespace
    clients: Arc<[Arc<dyn LockClient>]>,
    /// Namespace identifier
    namespace: Arc<str>,
    /// Quorum size for exclusive/write operations
    quorum: usize,
    pub(crate) default_write_lease_ttl: Duration,
    /// Serialize single-key exclusive acquisitions through a deterministic key coordinator
    /// before follower fanout so multi-node hot-key writers queue in FIFO order instead of
    /// split-voting across peers.
    canonical_coordinator: bool,
    order_object_writes: bool,
    /// Clock and RNG runtime (zero-sized in production builds).
    runtime: LockRuntime,
}

// None means the round deadline elapsed before the voter was contacted.
type LockAcquireTaskResult = Option<(usize, Result<LockResponse>)>;
struct LockBatchAcquireTaskResult {
    peer_index: usize,
    key_indices: Vec<usize>,
    requests: Arc<[LockRequest]>,
    outcomes: Vec<BatchAcquireOutcome>,
    started: LockInstant,
    elapsed: Duration,
}

fn normalized_batch_outcome(request: &LockRequest, outcome: Option<BatchAcquireOutcome>) -> BatchAcquireOutcome {
    match outcome {
        Some(BatchAcquireOutcome::Granted {
            lock_info: Some(ref info),
            ..
        }) if info.id != request.lock_id || info.resource != request.resource || info.lock_type != request.lock_type => {
            BatchAcquireOutcome::Ambiguous {
                error: LockError::internal("Batch peer returned mismatched grant metadata"),
                cleanup_owned_by_client: false,
            }
        }
        Some(outcome) => outcome,
        None => BatchAcquireOutcome::Ambiguous {
            error: LockError::internal("Batch peer omitted an acquisition outcome"),
            cleanup_owned_by_client: false,
        },
    }
}

enum LockAcquireQuorumResult {
    Granted(Vec<HeldLockEntry>, LockAcquireStats),
    Failed(LockAcquireQuorumFailure),
}

struct LockAcquireQuorumFailure {
    error: String,
    achieved: usize,
    kind: LockAcquireFailureKind,
    quorum_impossible: bool,
    attempt_timed_out: bool,
    had_voter_contention: bool,
    dispatched_vote_rpcs: u32,
}

/// Whether both domains contain the same nonempty set of distinct write voters.
pub fn same_write_voters(left: &[Arc<dyn LockClient>], right: &[Arc<dyn LockClient>]) -> bool {
    !left.is_empty()
        && left.len() == right.len()
        && left.iter().enumerate().all(|(idx, client)| {
            !left[..idx].iter().any(|other| Arc::ptr_eq(client, other)) && right.iter().any(|other| Arc::ptr_eq(client, other))
        })
}

impl DistributedLock {
    pub(crate) fn shares_write_backend(&self, other: &Self) -> bool {
        self.quorum == other.quorum && same_write_voters(&self.clients, &other.clients)
    }

    /// Create new distributed lock
    pub fn new(namespace: String, clients: Vec<Arc<dyn LockClient>>, quorum: usize) -> Self {
        Self::new_shared(namespace.into(), clients.into(), quorum)
    }

    /// Create a distributed lock bound to a deterministic simulation clock.
    #[cfg(feature = "dst")]
    pub fn new_with_dst_clock(
        namespace: String,
        clients: Vec<Arc<dyn LockClient>>,
        quorum: usize,
        clock: crate::sys::DstLockClock,
    ) -> Self {
        Self::new_shared_with_runtime(namespace.into(), clients.into(), quorum, LockRuntime::from_dst(clock))
    }

    /// Attach a deterministic simulation clock to this distributed lock coordinator.
    #[cfg(feature = "dst")]
    pub fn with_dst_clock(mut self, clock: crate::sys::DstLockClock) -> Self {
        self.runtime = LockRuntime::from_dst(clock);
        self
    }

    /// Create a distributed lock that shares existing namespace and client allocations.
    pub(crate) fn new_shared(namespace: Arc<str>, clients: Arc<[Arc<dyn LockClient>]>, quorum: usize) -> Self {
        Self::new_shared_with_runtime(namespace, clients, quorum, LockRuntime::default())
    }

    fn new_shared_with_runtime(
        namespace: Arc<str>,
        clients: Arc<[Arc<dyn LockClient>]>,
        quorum: usize,
        runtime: LockRuntime,
    ) -> Self {
        let q = if clients.len() <= 1 {
            1
        } else {
            quorum.clamp(1, clients.len())
        };

        Self {
            clients,
            namespace,
            quorum: q,
            default_write_lease_ttl: crate::fast_lock::DEFAULT_LOCK_TIMEOUT,
            canonical_coordinator: false,
            order_object_writes: false,
            runtime,
        }
    }

    /// Enable or disable two-phase canonical-coordinator serialization for exclusive locks.
    pub fn with_canonical_coordinator(mut self, enabled: bool) -> Self {
        self.canonical_coordinator = enabled;
        self
    }

    pub(crate) fn order_object_writes(&mut self) {
        self.order_object_writes = true;
    }

    /// Get namespace identifier
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    fn read_quorum(&self) -> usize {
        let client_count = self.clients.len();
        if client_count <= 1 {
            1
        } else {
            client_count - (client_count / 2)
        }
    }

    fn required_quorum(&self, lock_type: LockType) -> usize {
        match lock_type {
            LockType::Shared => self.read_quorum(),
            LockType::Exclusive => self.quorum,
        }
    }

    /// Get resource key for this namespace
    pub fn get_resource_key(&self, resource: &ObjectKey) -> String {
        format!("{}:{}", self.namespace, resource)
    }

    /// Get clients (for health check and stats)
    pub(crate) fn clients(&self) -> &[Arc<dyn LockClient>] {
        &self.clients
    }

    /// Acquire a lock and return a RAII guard
    #[hotpath::measure]
    pub(crate) async fn acquire_guard(&self, request: &LockRequest) -> Result<Option<DistributedLockGuard>> {
        self.acquire_guard_inner(request, false, false).await
    }

    async fn acquire_guard_for_domain(
        &self,
        request: &LockRequest,
        track_write_votes: bool,
    ) -> Result<Option<DistributedLockGuard>> {
        self.acquire_guard_inner(request, track_write_votes, false).await
    }

    #[hotpath::measure]
    pub(crate) async fn acquire_guard_with_contended_hint(
        &self,
        request: &LockRequest,
        contended_hint: bool,
    ) -> Result<Option<DistributedLockGuard>> {
        self.acquire_guard_inner(request, false, contended_hint).await
    }

    async fn acquire_guard_inner(
        &self,
        request: &LockRequest,
        track_write_votes: bool,
        contended_hint: bool,
    ) -> Result<Option<DistributedLockGuard>> {
        if self.clients.is_empty() {
            return Err(LockError::internal("No lock clients available"));
        }

        let required_quorum = self.required_quorum(request.lock_type);
        match self.acquire_lock_quorum_with_retry(request, contended_hint).await? {
            LockAcquireQuorumResult::Granted(grants, acquire_stats) => {
                // Refresh and release use the exact IDs returned by the voters.
                let heartbeat = LockHeartbeatConfig {
                    ttl: request.ttl,
                    interval: derive_refresh_interval(grants.len(), request.ttl, request.refresh_interval),
                    refresh_quorum: required_quorum,
                    owner: request.owner.clone(),
                    owner_incarnation: request.owner_incarnation,
                    resource: request.resource.clone(),
                    lock_type: request.lock_type,
                    all_clients: Arc::clone(&self.clients),
                    batch_slot: None,
                };
                Ok(Some(DistributedLockGuard::new_with_stats(
                    self.runtime.new_lock_id(&request.resource),
                    grants,
                    request.lock_type,
                    heartbeat,
                    track_write_votes,
                    acquire_stats,
                    self.runtime.clone(),
                )))
            }
            LockAcquireQuorumResult::Failed(failure) => {
                let local_holder = self
                    .clients
                    .iter()
                    .find_map(|client| client.local_holder_snapshot(&request.resource));
                let local_holder_diag =
                    crate::client::format_lock_holder_diagnostic_at(local_holder.as_ref(), self.runtime.now_system());
                let timeout_ms = u64::try_from(request.acquire_timeout.as_millis()).unwrap_or(u64::MAX);
                if !request.suppress_contention_logs && matches!(failure.kind, LockAcquireFailureKind::NonRetryable) {
                    warn!(
                        event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                        component = LOG_COMPONENT_LOCK,
                        subsystem = LOG_SUBSYSTEM_NAMESPACE,
                        state = "error",
                        namespace = %self.namespace,
                        resource = %request.resource,
                        mode = ?request.lock_type,
                        owner = %request.owner,
                        required_quorum,
                        achieved = failure.achieved,
                        dispatched_vote_rpcs = failure.dispatched_vote_rpcs,
                        timeout_ms,
                        last_failure = %failure.error,
                        local_holder = %local_holder_diag,
                        "Namespace lock acquisition failed with non-retryable error"
                    );
                } else if !request.suppress_contention_logs && matches!(failure.kind, LockAcquireFailureKind::UnrecoverableQuorum)
                {
                    debug!(
                        event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                        component = LOG_COMPONENT_LOCK,
                        subsystem = LOG_SUBSYSTEM_NAMESPACE,
                        state = "quorum_unavailable",
                        namespace = %self.namespace,
                        resource = %request.resource,
                        mode = ?request.lock_type,
                        owner = %request.owner,
                        required_quorum,
                        achieved = failure.achieved,
                        dispatched_vote_rpcs = failure.dispatched_vote_rpcs,
                        timeout_ms,
                        last_failure = %failure.error,
                        local_holder = %local_holder_diag,
                        "Namespace lock acquisition quorum unavailable"
                    );
                } else if !request.suppress_contention_logs {
                    warn!(
                        event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                        component = LOG_COMPONENT_LOCK,
                        subsystem = LOG_SUBSYSTEM_NAMESPACE,
                        state = "timeout",
                        namespace = %self.namespace,
                        resource = %request.resource,
                        mode = ?request.lock_type,
                        owner = %request.owner,
                        required_quorum,
                        achieved = failure.achieved,
                        dispatched_vote_rpcs = failure.dispatched_vote_rpcs,
                        timeout_ms,
                        failure_kind = ?failure.kind,
                        last_failure = %failure.error,
                        local_holder = %local_holder_diag,
                        "Namespace lock acquisition timed out"
                    );
                } else {
                    debug!(
                        resource = %request.resource,
                        owner = %request.owner,
                        local_holder = %local_holder_diag,
                        "acquire_lock_quorum contention: {}",
                        failure.error
                    );
                }

                if matches!(failure.kind, LockAcquireFailureKind::UnrecoverableQuorum) {
                    Err(LockError::QuorumNotReached {
                        required: required_quorum,
                        achieved: failure.achieved,
                    })
                } else {
                    Ok(None)
                }
            }
        }
    }

    /// Convenience: acquire exclusive lock as a guard
    #[hotpath::measure]
    pub async fn lock_guard(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<DistributedLockGuard>> {
        self.lock_guard_with_contended_hint(resource, owner, timeout, ttl, false)
            .await
    }

    /// Acquire exclusive lock as a guard, optionally serializing round 1 on the canonical
    /// anchor voter when the initiator already observed local per-object write contention.
    #[hotpath::measure]
    pub async fn lock_guard_with_contended_hint(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
        contended_hint: bool,
    ) -> Result<Option<DistributedLockGuard>> {
        let req = self
            .runtime
            .new_lock_request(resource, LockType::Exclusive, owner)
            .with_acquire_timeout(timeout)
            .with_ttl(ttl);
        self.acquire_guard_with_contended_hint(&req, contended_hint).await
    }

    /// Acquire this domain's write quorum, retaining any same-key peer leases
    /// already owned by the enclosing publication.
    pub(crate) async fn extend_write_lock(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        held: &[Arc<crate::namespace::NamespaceLockGuard>],
    ) -> Result<DistributedLockGuard> {
        use crate::namespace::NamespaceLockGuard;
        let mut held_votes = Vec::new();
        for owner in held {
            let NamespaceLockGuard::Standard(guard) = owner.as_ref() else { continue };
            if guard.disarmed || guard.lock_id.resource != resource {
                continue;
            }
            if guard.write_domain.is_none()
                && guard
                    .shared_entries
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner())
                    .entries
                    .iter()
                    .any(|entry| self.clients.iter().any(|client| Arc::ptr_eq(client, &entry.client)))
            {
                return Err(LockError::invalid_handle(guard.lock_id.to_string()));
            }
            if !guard.is_lock_lost() {
                held_votes.push((owner, guard.write_votes()));
            }
        }
        let mut votes: Vec<WriteVote> = Vec::new();
        let mut missing = Vec::new();
        let mut owners = Vec::new();
        for client in self.clients.iter() {
            if votes.iter().any(|vote| Arc::ptr_eq(&vote.client, client)) || missing.iter().any(|peer| Arc::ptr_eq(peer, client))
            {
                return Err(LockError::internal("write lock domain has a duplicate voter"));
            }
            let grant = held_votes.iter().find_map(|(owner, votes)| {
                votes
                    .iter()
                    .find(|vote| Arc::ptr_eq(&vote.client, client) && !vote.lease.is_lost())
                    .map(|vote| (*owner, vote))
            });
            if let Some((owner, vote)) = grant {
                if !owners.iter().any(|held| Arc::ptr_eq(held, owner)) {
                    owners.push(Arc::clone(owner));
                }
                votes.push(vote.clone());
            } else {
                missing.push(Arc::clone(client));
            }
        }
        let request = self
            .runtime
            .new_lock_request(resource.clone(), LockType::Exclusive, owner)
            .with_acquire_timeout(timeout)
            .with_ttl(self.default_write_lease_ttl);
        if votes.is_empty() {
            return self
                .acquire_guard_for_domain(&request, true)
                .await?
                .ok_or_else(|| LockError::timeout(resource.to_string(), timeout));
        }
        if votes.len() + missing.len() < self.quorum {
            return Err(LockError::QuorumNotReached {
                required: self.quorum,
                achieved: votes.len(),
            });
        }
        let mut acquire_stats = LockAcquireStats::default();
        if votes.len() < self.quorum {
            let remaining = Self::new_shared_with_runtime(
                Arc::clone(&self.namespace),
                missing.into(),
                self.quorum - votes.len(),
                self.runtime.clone(),
            );
            let additional = remaining
                .acquire_guard_for_domain(&request, true)
                .await?
                .ok_or_else(|| LockError::timeout(resource.to_string(), timeout))?;
            acquire_stats = additional.acquire_stats();
            votes.extend(additional.write_votes());
            owners.push(Arc::new(NamespaceLockGuard::Standard(additional)));
        }
        let live = votes.iter().filter(|vote| !vote.lease.is_lost()).count();
        if live < self.quorum {
            return Err(LockError::QuorumNotReached {
                required: self.quorum,
                achieved: live,
            });
        }
        let lock_lost = Arc::new(LockLostSignal {
            voters: Some(Box::new((self.quorum, votes.iter().map(|vote| Arc::clone(&vote.lease)).collect()))),
            runtime: self.runtime.clone(),
            ..Default::default()
        });
        record_lock_held_acquire(LockType::Exclusive);
        let entries = Arc::new(Vec::new());
        Ok(DistributedLockGuard {
            lock_id: self.runtime.new_lock_id(&resource),
            entries: Arc::clone(&entries),
            observed_replacements: OnceLock::new(),
            shared_entries: Arc::new(Mutex::new(SharedGuardEntries::new(entries))),
            lock_type: LockType::Exclusive,
            disarmed: false,
            cancelled: Arc::new(AtomicBool::new(false)),
            cancel_notify: Arc::new(Notify::new()),
            refresh_task: None,
            lock_lost,
            cache_fence_proof: None,
            write_domain: Some(Box::new(WriteDomainOwnership::Borrowed { votes, _owners: owners })),
            acquire_stats,
            runtime: self.runtime.clone(),
        })
    }

    /// Convenience: acquire exclusive lock with expected contention logs suppressed
    #[hotpath::measure]
    pub async fn lock_guard_quiet(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<DistributedLockGuard>> {
        let req = self
            .runtime
            .new_lock_request(resource, LockType::Exclusive, owner)
            .with_acquire_timeout(timeout)
            .with_ttl(ttl)
            .with_suppress_contention_logs(true);
        self.acquire_guard(&req).await
    }

    /// Non-blocking distributed leader probe: dispatches a single non-waiting
    /// quorum attempt (serializing on the canonical anchor first when `clients.len() > 1`)
    /// within `rpc_timeout`.
    ///
    /// - Definitive contention from an active lock holder returns `Err(LockError::AlreadyLocked)`.
    /// - RPC timeouts return `Err(LockError::Timeout)`.
    /// - Quorum/transport failures return `Err(LockError::QuorumNotReached)`.
    pub async fn try_lock_guard_leader_quiet(
        &self,
        resource: ObjectKey,
        owner: &str,
        rpc_timeout: Duration,
        ttl: Duration,
    ) -> Result<DistributedLockGuard> {
        if self.clients.is_empty() {
            return Err(LockError::internal("No lock clients available"));
        }
        let effective_rpc_timeout = rpc_timeout.max(Duration::from_millis(50));
        let start = self.runtime.now_instant();
        let quorum_deadline = start.checked_add(effective_rpc_timeout).unwrap_or(start);
        let req = self
            .runtime
            .new_lock_request(resource.clone(), LockType::Exclusive, owner)
            .with_acquire_timeout(Duration::ZERO)
            .with_ttl(ttl)
            .with_suppress_contention_logs(true);
        let required_quorum = self.required_quorum(LockType::Exclusive);
        match self.acquire_lock_quorum_once(&req, quorum_deadline, true).await? {
            LockAcquireQuorumResult::Granted(grants, acquire_stats) => {
                let heartbeat = LockHeartbeatConfig {
                    ttl: req.ttl,
                    interval: derive_refresh_interval(grants.len(), req.ttl, req.refresh_interval),
                    refresh_quorum: required_quorum,
                    owner: req.owner.clone(),
                    owner_incarnation: req.owner_incarnation,
                    resource: req.resource.clone(),
                    lock_type: req.lock_type,
                    all_clients: Arc::clone(&self.clients),
                    batch_slot: None,
                };
                Ok(DistributedLockGuard::new_with_stats(
                    self.runtime.new_lock_id(&req.resource),
                    grants,
                    req.lock_type,
                    heartbeat,
                    false,
                    acquire_stats,
                    self.runtime.clone(),
                ))
            }
            LockAcquireQuorumResult::Failed(failure) => {
                let lower_err = failure.error.to_ascii_lowercase();
                if failure.attempt_timed_out || lower_err.contains(REMOTE_LOCK_RPC_TIMED_OUT_PREFIX) {
                    Err(LockError::timeout(resource.to_string(), effective_rpc_timeout))
                } else if failure.had_voter_contention && !failure.quorum_impossible {
                    Err(LockError::already_locked(resource.to_string(), "active-leader"))
                } else {
                    Err(LockError::QuorumNotReached {
                        required: required_quorum,
                        achieved: failure.achieved,
                    })
                }
            }
        }
    }

    /// Convenience: acquire shared lock as a guard
    #[hotpath::measure]
    pub async fn rlock_guard(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<DistributedLockGuard>> {
        let req = self
            .runtime
            .new_lock_request(resource, LockType::Shared, owner)
            .with_acquire_timeout(timeout)
            .with_ttl(ttl);
        self.acquire_guard(&req).await
    }

    /// Acquire a shared guard and request cache-fence stamps from capable voters.
    #[hotpath::measure]
    pub async fn rlock_guard_with_cache_fence(
        &self,
        resource: ObjectKey,
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Result<Option<DistributedLockGuard>> {
        let req = self
            .runtime
            .new_lock_request(resource, LockType::Shared, owner)
            .with_acquire_timeout(timeout)
            .with_ttl(ttl)
            .request_cache_fence_stamp();
        self.acquire_guard(&req).await
    }

    /// Acquire independent exclusive locks with one sub-batch per peer and round.
    /// A successful key starts its heartbeat immediately. Only completed, explicitly
    /// retryable attempts whose grants have been cleaned may enter another round.
    /// The acquisition, rollback wait and backoff share one absolute deadline.
    ///
    /// Cancellation or expiry transfers pending replies and exact-ID cleanup to
    /// independent owners. Exhausted cleanup retries still rely on backend leases;
    /// uncertain replies never establish that another attempt is safe on that peer.
    pub async fn acquire_guard_batch(
        &self,
        resources: &[ObjectKey],
        owner: &str,
        timeout: Duration,
        ttl: Duration,
    ) -> Vec<Result<DistributedLockGuard>> {
        let entered = self.runtime.now_instant();
        let deadline = entered.checked_add(timeout).unwrap_or(entered);
        if resources.is_empty() {
            return Vec::new();
        }
        if self.clients.is_empty() {
            return resources
                .iter()
                .map(|_| Err(LockError::internal("No lock clients available")))
                .collect();
        }

        let required_quorum = self.required_quorum(LockType::Exclusive);
        let mut results: Vec<Option<Result<DistributedLockGuard>>> = (0..resources.len()).map(|_| None).collect();
        let mut eligible = vec![vec![true; self.clients.len()]; resources.len()];
        let mut achieved = vec![0; resources.len()];
        let mut cleanup_pending = vec![false; resources.len()];
        let mut peer_cleanup_pending = vec![vec![false; self.clients.len()]; resources.len()];
        let cleanup_capacity = resources.len().saturating_mul(self.clients.len().saturating_add(1));
        let (cleanup_completed, mut cleanup_results) = tokio::sync::mpsc::channel(cleanup_capacity);
        let mut next_cleanup = None;
        let mut attempt = 0usize;
        while results.iter().any(Option::is_none) && self.runtime.now_instant() < deadline {
            while let Some(completed) = next_cleanup.take().or_else(|| cleanup_results.try_recv().ok()) {
                match completed {
                    BatchRetryCleanupResult::Key { key, confirmed } => {
                        cleanup_pending[key] = false;
                        if !confirmed && results[key].is_none() {
                            results[key] = Some(Err(LockError::QuorumNotReached {
                                required: required_quorum,
                                achieved: achieved[key],
                            }));
                        }
                    }
                    BatchRetryCleanupResult::Peer { key, peer, confirmed } => {
                        peer_cleanup_pending[key][peer] = false;
                        eligible[key][peer] = confirmed;
                    }
                }
            }
            for (key, result) in results.iter_mut().enumerate() {
                if result.is_none()
                    && !cleanup_pending[key]
                    && !peer_cleanup_pending[key].iter().any(|&pending| pending)
                    && eligible[key].iter().filter(|&&value| value).count() < required_quorum
                {
                    *result = Some(Err(LockError::QuorumNotReached {
                        required: required_quorum,
                        achieved: achieved[key],
                    }));
                }
            }
            if results.iter().all(Option::is_some) {
                break;
            }
            if !results.iter().enumerate().any(|(key, result)| {
                result.is_none()
                    && !cleanup_pending[key]
                    && eligible[key].iter().filter(|&&value| value).count() >= required_quorum
            }) {
                // Per-key cleanup tasks own their grants independently. Waiting
                // here is necessary only when no other key can start a round.
                match self.runtime.timeout_at(deadline, cleanup_results.recv()).await {
                    Ok(Some(completed)) => {
                        next_cleanup = Some(completed);
                        continue;
                    }
                    Ok(None) | Err(()) => break,
                }
            }
            if self.canonical_coordinator && self.clients.len() > 1 && required_quorum > 1 {
                let mut unresolved = results
                    .iter()
                    .enumerate()
                    .filter_map(|(key, res)| res.is_none().then_some(key));
                if let (Some(single_key), None) = (unresolved.next(), unresolved.next())
                    && !cleanup_pending[single_key]
                    && !peer_cleanup_pending[single_key].iter().any(|&pending| pending)
                    && eligible[single_key].iter().all(|&enabled| enabled)
                {
                    let remaining = deadline.saturating_duration_since(self.runtime.now_instant());
                    let single_req = self
                        .runtime
                        .new_lock_request(resources[single_key].clone(), LockType::Exclusive, owner)
                        .with_acquire_timeout(remaining)
                        .with_ttl(ttl);
                    results[single_key] = Some(match self.acquire_guard(&single_req).await {
                        Ok(Some(guard)) => Ok(guard),
                        Ok(None) => Err(LockError::QuorumNotReached {
                            required: required_quorum,
                            achieved: achieved[single_key],
                        }),
                        Err(err) => Err(err),
                    });
                    break;
                }
            }
            attempt = attempt.saturating_add(1);
            let round_started = self.runtime.now_instant();
            let unresolved_keys = results
                .iter()
                .enumerate()
                .filter(|&(key, res)| res.is_none() && !cleanup_pending[key])
                .count();
            let batch_wait_limit = self.batch_wait_limit(unresolved_keys);
            let wait = self.peer_acquire_timeout(deadline.saturating_duration_since(round_started), batch_wait_limit);
            let round_deadline = round_started.checked_add(wait).unwrap_or(round_started).min(deadline);
            let requests: Vec<_> = resources
                .iter()
                .enumerate()
                .map(|(key, resource)| {
                    (results[key].is_none() && !cleanup_pending[key]).then(|| {
                        self.runtime
                            .new_lock_request(resource.clone(), LockType::Exclusive, owner)
                            .with_acquire_timeout(wait)
                            .with_ttl(ttl)
                    })
                })
                .collect();
            let mut round = LockBatchAcquireRound {
                pending: JoinSet::new(),
                grants: vec![Vec::new(); resources.len()],
                clients: self.clients.clone(),
                span: tracing::Span::current(),
                runtime: self.runtime.clone(),
            };
            for (peer_index, client) in self.clients.iter().enumerate() {
                let key_indices: Vec<_> = (0..resources.len())
                    .filter(|&key| results[key].is_none() && !cleanup_pending[key] && eligible[key][peer_index])
                    .collect();
                if key_indices.is_empty() {
                    continue;
                }
                let requests: Arc<[LockRequest]> = key_indices.iter().filter_map(|&key| requests[key].clone()).collect();
                let client = client.clone();
                let runtime = self.runtime.clone();
                round.pending.spawn(
                    async move {
                        // The local deadline is fixed before scheduling or is_local().
                        // Remote clients need the total deadline for queue/RPC headroom.
                        let local = client.is_local().await;
                        let peer_deadline = if local { round_deadline } else { deadline };
                        let outcomes = if runtime.now_instant() >= peer_deadline {
                            requests
                                .iter()
                                .map(|request| BatchAcquireOutcome::RetryableNoGrant {
                                    error: LockError::timeout(request.resource.to_string(), request.acquire_timeout),
                                })
                                .collect()
                        } else {
                            #[cfg(not(feature = "dst"))]
                            {
                                client.acquire_locks_batch_until(&requests, peer_deadline).await
                            }
                            #[cfg(feature = "dst")]
                            {
                                match peer_deadline {
                                    LockInstant::Prod(inst) => client.acquire_locks_batch_until(&requests, inst).await,
                                    LockInstant::Sim(_) => client.acquire_locks_batch_until_sim(&requests, peer_deadline).await,
                                }
                            }
                        };
                        LockBatchAcquireTaskResult {
                            peer_index,
                            key_indices,
                            requests,
                            outcomes,
                            started: round_started,
                            elapsed: runtime.elapsed(round_started),
                        }
                    }
                    .in_current_span(),
                );
            }

            let mut pending_by_key: Vec<Vec<bool>> = eligible
                .iter()
                .enumerate()
                .map(|(key, peers)| {
                    peers
                        .iter()
                        .map(|&enabled| enabled && results[key].is_none() && !cleanup_pending[key])
                        .collect()
                })
                .collect();
            let mut excluded_pending = false;
            let mut can_retry_without_pending = false;
            let mut peer_outcomes = Vec::with_capacity(self.clients.len());
            let mut rollback_grants = 0usize;
            // A peer batch can contain both successful and unresolved keys. Keep
            // consuming its entire output until every key is settled or D_total.
            while !round.pending.is_empty() && results.iter().any(Option::is_none) {
                let wait_until = if can_retry_without_pending {
                    round_deadline.min(deadline)
                } else {
                    deadline
                };
                let joined = tokio::select! {
                    biased;
                    _ = self.runtime.sleep_until(wait_until) => {
                        if can_retry_without_pending && self.runtime.now_instant() < deadline {
                            for (key, peers) in eligible.iter_mut().enumerate() {
                                if results[key].is_none() {
                                    for (peer, enabled) in peers.iter_mut().enumerate() {
                                        if pending_by_key[key][peer] {
                                            *enabled = false;
                                            peer_cleanup_pending[key][peer] = true;
                                        }
                                    }
                                }
                            }
                            excluded_pending = true;
                        }
                        break;
                    }
                    joined = round.pending.join_next() => joined,
                };
                let Some(joined) = joined else { break };
                let reply = match joined {
                    Ok(reply) => reply,
                    Err(error) => {
                        warn!(
                            event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                            component = LOG_COMPONENT_LOCK,
                            subsystem = LOG_SUBSYSTEM_NAMESPACE,
                            state = "batch_task_failed",
                            failure = if error.is_cancelled() { "cancelled" } else { "panicked" },
                            "Namespace batch lock peer task failed"
                        );
                        // A panicked implementation cannot prove no-grant. Do not
                        // retry this round's requests with an unknown outcome.
                        for (key, peers) in eligible.iter_mut().enumerate() {
                            if results[key].is_none() {
                                peers.fill(false);
                            }
                        }
                        continue;
                    }
                };
                peer_outcomes.push(BatchLockPeerDiagnostics::from_outcomes(
                    reply.peer_index,
                    reply.requests.len(),
                    &reply.outcomes,
                    reply.elapsed,
                ));
                let client = self.clients[reply.peer_index].clone();
                let valid_until = reply.started.checked_add(ttl).unwrap_or(reply.started);
                let mut outcomes = reply.outcomes.into_iter();
                let mut redundant = Vec::new();
                let mut uncertain = Vec::new();
                for (&key, request) in reply.key_indices.iter().zip(reply.requests.iter()) {
                    pending_by_key[key][reply.peer_index] = false;
                    let outcome = normalized_batch_outcome(request, outcomes.next());
                    match outcome {
                        BatchAcquireOutcome::Granted { cache_fence_stamp, .. } => {
                            let entry = HeldLockEntry {
                                write_lease: None,
                                lock_id: request.lock_id.clone(),
                                client: client.clone(),
                                valid_until,
                                cache_fence_stamp,
                            };
                            if results[key].is_some() {
                                redundant.push(entry.release_entry());
                            } else {
                                round.grants[key].push(entry);
                            }
                        }
                        BatchAcquireOutcome::RetryableNoGrant { .. } => {}
                        BatchAcquireOutcome::TerminalNoGrant { .. } => eligible[key][reply.peer_index] = false,
                        BatchAcquireOutcome::Ambiguous {
                            cleanup_owned_by_client, ..
                        } => {
                            eligible[key][reply.peer_index] = false;
                            if !cleanup_owned_by_client {
                                uncertain.push((request.lock_id.clone(), client.clone()));
                            }
                        }
                    }
                }
                // Transfer cleanup synchronously before the next cancellation point.
                rollback_grants += redundant.len();
                Self::spawn_release_cleanup(redundant, "distributed_lock_batch_redundant_grants", self.runtime.clone());
                Self::spawn_uncertain_batch_cleanup(uncertain, "distributed_lock_batch_ambiguous", self.runtime.clone());

                let now = self.runtime.now_instant();
                for (key, resource) in resources.iter().enumerate() {
                    if results[key].is_some() || cleanup_pending[key] {
                        continue;
                    }
                    achieved[key] = round.grants[key].iter().filter(|entry| now < entry.valid_until).count();
                    if now < deadline && achieved[key] >= required_quorum {
                        let (entries, expired): (Vec<_>, Vec<_>) = std::mem::take(&mut round.grants[key])
                            .into_iter()
                            .partition(|entry| now < entry.valid_until);
                        rollback_grants += expired.len();
                        Self::spawn_release_cleanup(
                            expired.iter().map(HeldLockEntry::release_entry).collect(),
                            "distributed_lock_batch_expired_grants",
                            self.runtime.clone(),
                        );
                        let heartbeat = LockHeartbeatConfig {
                            ttl,
                            interval: derive_refresh_interval(entries.len(), ttl, None),
                            refresh_quorum: required_quorum,
                            owner: owner.to_owned(),
                            owner_incarnation: None,
                            resource: resource.clone(),
                            lock_type: LockType::Exclusive,
                            all_clients: Arc::clone(&self.clients),
                            batch_slot: (resources.len() > 1).then_some((key, resources.len())),
                        };
                        results[key] = Some(Ok(DistributedLockGuard::new(
                            self.runtime.new_lock_id(resource),
                            entries,
                            LockType::Exclusive,
                            heartbeat,
                            false,
                            self.runtime.clone(),
                        )));
                    }
                }
                // Completed eligible peers can form a new quorum after rollback,
                // even when a silent peer could complete the current quorum.
                // However, on wide clusters (e.g., 256 peers, quorum 129) a single
                // fast RetryableNoGrant among the first `required_quorum` replies
                // must NOT abort the remaining in-flight peers before `round_deadline`
                // while those pending peers can still complete quorum in this round.
                can_retry_without_pending = results.iter().enumerate().all(|(key, result)| {
                    if result.is_some() || cleanup_pending[key] {
                        return true;
                    }
                    let pending_votes = pending_by_key[key].iter().filter(|&&value| value).count();
                    pending_votes == 0
                        || eligible[key]
                            .iter()
                            .zip(&pending_by_key[key])
                            .filter(|(eligible, pending)| **eligible && !**pending)
                            .count()
                            >= required_quorum
                });
                let any_key_can_reach_quorum_with_pending = results.iter().enumerate().any(|(key, result)| {
                    if result.is_some() || cleanup_pending[key] {
                        return false;
                    }
                    let pending_votes = pending_by_key[key].iter().filter(|&&value| value).count();
                    pending_votes > 0 && achieved[key].saturating_add(pending_votes) >= required_quorum
                });
                if can_retry_without_pending
                    && !round.pending.is_empty()
                    && (now >= round_deadline || !any_key_can_reach_quorum_with_pending)
                {
                    for (key, peers) in eligible.iter_mut().enumerate() {
                        if results[key].is_none() {
                            for (peer, enabled) in peers.iter_mut().enumerate() {
                                if pending_by_key[key][peer] {
                                    *enabled = false;
                                    peer_cleanup_pending[key][peer] = true;
                                }
                            }
                        }
                    }
                    excluded_pending = true;
                    break;
                }
            }

            for (key, grants) in round.grants.iter_mut().enumerate() {
                if results[key].is_none() && !cleanup_pending[key] {
                    let now_grants = self.runtime.now_instant();
                    achieved[key] = grants.iter().filter(|entry| now_grants < entry.valid_until).count();
                }
                if grants.is_empty() {
                    continue;
                }
                rollback_grants += grants.len();
                cleanup_pending[key] = true;
                let entries = std::mem::take(grants);
                let completed = cleanup_completed.clone();
                let cleanup_runtime = self.runtime.clone();
                // Spawn before the next await so cancellation cannot abandon
                // these exact-ID grants. Other keys consume their own results.
                Self::spawn_cleanup(
                    async move {
                        let confirmed = Self::release_batch_for_retry(entries, cleanup_runtime).await;
                        let _ = completed.send(BatchRetryCleanupResult::Key { key, confirmed }).await;
                    },
                    "distributed_lock_batch_quorum_rollback",
                    self.runtime.clone(),
                );
            }
            // Dropping the round detaches all late replies before rollback awaits.
            // A selected peer is retried only when the old wave fully completed.
            let round_completed = round.pending.is_empty() || excluded_pending;
            if excluded_pending {
                Self::spawn_retry_peer_cleanup(
                    std::mem::take(&mut round.pending),
                    self.clients.clone(),
                    cleanup_completed.clone(),
                    self.runtime.clone(),
                );
            }
            drop(round);
            for (key, result) in results.iter_mut().enumerate() {
                if result.is_none()
                    && ((!cleanup_pending[key]
                        && (!round_completed
                            || (!peer_cleanup_pending[key].iter().any(|&pending| pending)
                                && eligible[key].iter().filter(|&&value| value).count() < required_quorum)))
                        || self.runtime.now_instant() >= deadline)
                {
                    *result = Some(Err(LockError::QuorumNotReached {
                        required: required_quorum,
                        achieved: achieved[key],
                    }));
                }
            }
            let mut keys_by_achieved_votes = vec![0; self.clients.len() + 1];
            for &votes in &achieved {
                keys_by_achieved_votes[votes] += 1;
            }
            let failed_keys = results.iter().filter(|result| matches!(result, Some(Err(_)))).count();
            let successful_keys = results.iter().filter(|result| matches!(result, Some(Ok(_)))).count();
            peer_outcomes.sort_unstable_by_key(|outcome| outcome.peer_index);
            if failed_keys > 0 {
                warn!(
                    event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                    component = LOG_COMPONENT_LOCK,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE,
                    state = "batch_quorum_failed",
                    round = attempt,
                    key_count = resources.len(),
                    peer_count = self.clients.len(),
                    required_quorum,
                    successful_keys,
                    failed_keys,
                    ?keys_by_achieved_votes,
                    ?peer_outcomes,
                    rollback_grants,
                    acquire_ms = self.runtime.elapsed(round_started).as_millis(),
                    "Namespace batch lock acquisition did not reach quorum for all keys"
                );
            } else {
                debug!(
                    event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                    component = LOG_COMPONENT_LOCK,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE,
                    state = "batch_round_completed",
                    round = attempt,
                    key_count = resources.len(),
                    peer_count = self.clients.len(),
                    required_quorum,
                    successful_keys,
                    retrying_keys = resources.len() - successful_keys,
                    ?keys_by_achieved_votes,
                    ?peer_outcomes,
                    rollback_grants,
                    acquire_ms = self.runtime.elapsed(round_started).as_millis(),
                    "Namespace batch lock acquisition round completed"
                );
            }
            if results.iter().any(Option::is_none) && self.runtime.now_instant() < deadline {
                let remaining = deadline.saturating_duration_since(self.runtime.now_instant());
                let raw_backoff = if self.canonical_coordinator && self.clients.len() > 1 {
                    self.jittered_duration_ms(10, 25)
                } else {
                    self.lock_acquire_retry_backoff_for_runtime(attempt)
                };
                let backoff = raw_backoff.min(remaining / 2);
                if backoff.is_zero() {
                    break;
                }
                let wake_at = self
                    .runtime
                    .now_instant()
                    .checked_add(backoff)
                    .unwrap_or(deadline)
                    .min(deadline);
                self.runtime.sleep_until(wake_at).await;
            }
        }
        results
            .into_iter()
            .map(|result| match result {
                Some(Ok(guard)) if !guard.is_lock_lost() => Ok(guard),
                Some(Ok(_)) | None => Err(LockError::QuorumNotReached {
                    required: required_quorum,
                    achieved: 0,
                }),
                Some(Err(error)) => Err(error),
            })
            .collect()
    }

    #[allow(clippy::too_many_arguments)]
    fn spawn_lock_requests_until(
        &self,
        pending: &mut JoinSet<LockAcquireTaskResult>,
        request: &LockRequest,
        next_client_index: &mut usize,
        target_pending: usize,
        start_offset: usize,
        quorum_deadline: LockInstant,
        dispatched_vote_rpcs: &mut u32,
    ) {
        let peer_count = self.clients.len();
        while pending.len() < target_pending {
            if *next_client_index >= peer_count {
                break;
            }
            let idx = (start_offset + *next_client_index) % peer_count;
            *next_client_index = (*next_client_index).saturating_add(1);
            self.spawn_lock_request(pending, request, idx, quorum_deadline, dispatched_vote_rpcs);
        }
    }

    fn spawn_lock_request(
        &self,
        pending: &mut JoinSet<LockAcquireTaskResult>,
        request: &LockRequest,
        idx: usize,
        quorum_deadline: LockInstant,
        dispatched_vote_rpcs: &mut u32,
    ) {
        let Some(client) = self.clients.get(idx).cloned() else {
            return;
        };
        *dispatched_vote_rpcs = dispatched_vote_rpcs.saturating_add(1);
        let mut request = request.clone();
        let runtime = self.runtime.clone();
        let scheduled = runtime.now_instant();
        pending.spawn(async move {
            let entered = runtime.now_instant();
            let remaining = quorum_deadline.saturating_duration_since(entered);
            if remaining.is_zero() {
                return None;
            }
            request.acquire_timeout = request.acquire_timeout.min(remaining);
            let response = client.acquire_lock(&request).await;
            if runtime.elapsed(scheduled) >= Duration::from_millis(100) {
                tracing::trace!(
                    target: "rustfs_lock::namespace_owner",
                    event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                    component = LOG_COMPONENT_LOCK,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE,
                    state = "peer_completed",
                    result = response.as_ref().is_ok_and(|response| response.success),
                    resource = %request.resource,
                    lock_id = %request.lock_id,
                    peer_index = idx,
                    queue_ms = entered.duration_since(scheduled).as_millis(),
                    acquire_ms = runtime.elapsed(entered).as_millis(),
                    "Namespace peer lock acquisition completed slowly"
                );
            }
            Some((idx, response))
        });
    }

    fn round_retry_backoff_bounds() -> (Duration, Duration) {
        #[cfg(test)]
        {
            let initial_ms = rustfs_utils::get_env_u64(
                ENV_LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF_MS,
                DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_INITIAL_BACKOFF_MS,
            )
            .max(1);
            let max_ms =
                rustfs_utils::get_env_u64(ENV_LOCK_ACQUIRE_RETRY_MAX_BACKOFF_MS, DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_MAX_BACKOFF_MS)
                    .max(initial_ms);
            (Duration::from_millis(initial_ms), Duration::from_millis(max_ms))
        }
        #[cfg(not(test))]
        {
            static CACHED: std::sync::OnceLock<(Duration, Duration)> = std::sync::OnceLock::new();
            *CACHED.get_or_init(|| {
                let initial_ms = rustfs_utils::get_env_u64(
                    ENV_LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF_MS,
                    DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_INITIAL_BACKOFF_MS,
                )
                .max(1);
                let max_ms = rustfs_utils::get_env_u64(
                    ENV_LOCK_ACQUIRE_RETRY_MAX_BACKOFF_MS,
                    DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_MAX_BACKOFF_MS,
                )
                .max(initial_ms);
                (Duration::from_millis(initial_ms), Duration::from_millis(max_ms))
            })
        }
    }

    fn exclusive_first_attempt_probe_timeout() -> Duration {
        #[cfg(test)]
        {
            match rustfs_utils::get_env_u64(ENV_LOCK_EXCLUSIVE_PROBE_TIMEOUT_MS, DEFAULT_LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT_MS) {
                0 => LOCK_PEER_ACQUIRE_TIMEOUT,
                ms => Duration::from_millis(ms),
            }
        }
        #[cfg(not(test))]
        {
            static CACHED: std::sync::OnceLock<Duration> = std::sync::OnceLock::new();
            *CACHED.get_or_init(|| {
                match rustfs_utils::get_env_u64(ENV_LOCK_EXCLUSIVE_PROBE_TIMEOUT_MS, DEFAULT_LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT_MS)
                {
                    0 => LOCK_PEER_ACQUIRE_TIMEOUT,
                    ms => Duration::from_millis(ms),
                }
            })
        }
    }

    #[cfg(test)]
    fn lock_acquire_retry_backoff(attempt: usize, rng: &mut impl rand::Rng) -> Duration {
        let (initial, max_backoff) = Self::round_retry_backoff_bounds();
        let base = initial
            .saturating_mul(attempt.try_into().unwrap_or(u32::MAX))
            .min(max_backoff);
        let jitter = base / 4;
        let lower = base.saturating_sub(jitter);
        let upper = base.saturating_add(jitter);
        let lower_nanos = u64::try_from(lower.as_nanos()).unwrap_or(u64::MAX);
        let upper_nanos = u64::try_from(upper.as_nanos()).unwrap_or(u64::MAX);

        Duration::from_nanos(rng.random_range(lower_nanos..=upper_nanos))
    }

    fn lock_acquire_retry_backoff_for_runtime(&self, attempt: usize) -> Duration {
        let (initial, max_backoff) = Self::round_retry_backoff_bounds();
        let base = initial
            .saturating_mul(attempt.try_into().unwrap_or(u32::MAX))
            .min(max_backoff);
        let jitter = base / 4;
        let lower = base.saturating_sub(jitter);
        let upper = base.saturating_add(jitter);
        let lower_nanos = u64::try_from(lower.as_nanos()).unwrap_or(u64::MAX);
        let upper_nanos = u64::try_from(upper.as_nanos()).unwrap_or(u64::MAX);

        Duration::from_nanos(self.runtime.gen_range_u64(lower_nanos, upper_nanos))
    }

    fn batch_wait_limit(&self, unresolved_keys: usize) -> Duration {
        if self.canonical_coordinator && self.clients.len() > 1 {
            if unresolved_keys >= CANONICAL_BATCH_LARGE_KEY_THRESHOLD {
                // Give >= 128-key batches the full 1s Round-1 wait so concurrent
                // hot-key writers do not prematurely time out Round 1 and force
                // rollback/retry storms before the batch deadline.
                CANONICAL_BATCH_LARGE_ACQUIRE_TIMEOUT
            } else {
                CANONICAL_BATCH_ACQUIRE_TIMEOUT
            }
        } else {
            LOCK_PEER_ACQUIRE_TIMEOUT
        }
    }

    fn peer_acquire_timeout(&self, remaining: Duration, peer_wait_limit: Duration) -> Duration {
        if self.clients.len() <= 1 {
            remaining
        } else {
            remaining.min(peer_wait_limit)
        }
    }

    #[cfg(test)]
    async fn release_entries(entries: Vec<(LockId, Arc<dyn LockClient>)>, context: &'static str) {
        Self::release_entries_with_runtime(entries, context, LockRuntime::default()).await;
    }

    async fn release_entries_with_runtime(
        entries: Vec<(LockId, Arc<dyn LockClient>)>,
        context: &'static str,
        runtime: LockRuntime,
    ) {
        let mut pending = entries;

        for attempt in 1..=UNLOCK_RETRY_ATTEMPTS {
            pending = Self::release_pending_once(pending, attempt, context).await;
            if pending.is_empty() {
                debug!(
                    event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                    component = LOG_COMPONENT_LOCK,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE,
                    state = "completed",
                    attempt,
                    context,
                    "Distributed unlock cleanup completed"
                );
                return;
            }

            if attempt < UNLOCK_RETRY_ATTEMPTS {
                let multiplier = u32::try_from(attempt).unwrap_or(u32::MAX);
                runtime.sleep(UNLOCK_RETRY_BACKOFF.saturating_mul(multiplier)).await;
            }
        }

        warn!(
            event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
            component = LOG_COMPONENT_LOCK,
            subsystem = LOG_SUBSYSTEM_NAMESPACE,
            state = "deferred",
            remaining = pending.len(),
            attempts = UNLOCK_RETRY_ATTEMPTS,
            context,
            "Distributed unlock cleanup remains unconfirmed; continuing with deferred retries"
        );
        Self::release_entries_deferred(pending, context, runtime).await;
    }

    /// Retain rollback ownership independently of the foreground deadline. Keys
    /// with an unconfirmed grant are not retried; their remaining cleanup continues.
    async fn release_batch_for_retry(mut entries: Vec<HeldLockEntry>, runtime: LockRuntime) -> bool {
        for attempt in 1..=UNLOCK_RETRY_ATTEMPTS {
            entries = join_all(entries.into_iter().map(|entry| async move {
                match entry.client.cleanup_grant(&entry.lock_id).await {
                    Ok(LockCleanupOutcome::Released | LockCleanupOutcome::AlreadyAbsent) => None,
                    Ok(LockCleanupOutcome::Unconfirmed) | Err(_) => Some(entry),
                }
            }))
            .await
            .into_iter()
            .flatten()
            .collect();
            if entries.is_empty() {
                return true;
            }
            if attempt < UNLOCK_RETRY_ATTEMPTS {
                let multiplier = u32::try_from(attempt).unwrap_or(u32::MAX);
                runtime.sleep(UNLOCK_RETRY_BACKOFF.saturating_mul(multiplier)).await;
            }
        }
        Self::spawn_cleanup(
            Self::release_entries_deferred(
                entries.into_iter().map(|entry| entry.release_entry()).collect(),
                "distributed_lock_batch_quorum_rollback",
                runtime.clone(),
            ),
            "distributed_lock_batch_quorum_rollback",
            runtime,
        );
        false
    }

    fn spawn_uncertain_batch_cleanup(entries: Vec<(LockId, Arc<dyn LockClient>)>, context: &'static str, runtime: LockRuntime) {
        if !entries.is_empty() {
            Self::spawn_cleanup(Self::release_uncertain_batch(entries, context, runtime.clone()), context, runtime);
        }
    }

    /// A peer skipped by the foreground round becomes usable again only after
    /// its old request completes and any exact-ID grant is confirmed cleaned.
    fn spawn_retry_peer_cleanup(
        mut pending: JoinSet<LockBatchAcquireTaskResult>,
        clients: Arc<[Arc<dyn LockClient>]>,
        completed: tokio::sync::mpsc::Sender<BatchRetryCleanupResult>,
        runtime: LockRuntime,
    ) {
        let task_runtime = runtime.clone();
        Self::spawn_cleanup(
            async move {
                let mut cleanups = JoinSet::new();
                while let Some(joined) = pending.join_next().await {
                    let Ok(reply) = joined else { continue };
                    let peer = reply.peer_index;
                    let Some(client) = clients.get(peer) else { continue };
                    let mut outcomes = reply.outcomes.into_iter();
                    for (&key, request) in reply.key_indices.iter().zip(reply.requests.iter()) {
                        let outcome = normalized_batch_outcome(request, outcomes.next());
                        let client = client.clone();
                        let entry = HeldLockEntry {
                            write_lease: None,
                            lock_id: request.lock_id.clone(),
                            client: client.clone(),
                            valid_until: reply.started,
                            cache_fence_stamp: None,
                        };
                        let completed = completed.clone();
                        let entry_runtime = task_runtime.clone();
                        // Each task owns its grant before the drain next awaits.
                        cleanups.spawn(
                            async move {
                                let confirmed = match outcome {
                                    BatchAcquireOutcome::Granted { .. } => {
                                        Self::release_batch_for_retry(vec![entry], entry_runtime).await
                                    }
                                    BatchAcquireOutcome::RetryableNoGrant { .. } => true,
                                    BatchAcquireOutcome::TerminalNoGrant { .. } => false,
                                    BatchAcquireOutcome::Ambiguous {
                                        cleanup_owned_by_client, ..
                                    } => {
                                        if !cleanup_owned_by_client {
                                            Self::spawn_uncertain_batch_cleanup(
                                                vec![(entry.lock_id, client)],
                                                "distributed_lock_batch_retry_late_ambiguous",
                                                entry_runtime,
                                            );
                                        }
                                        false
                                    }
                                };
                                let _ = completed.send(BatchRetryCleanupResult::Peer { key, peer, confirmed }).await;
                            }
                            .in_current_span(),
                        );
                    }
                }
                while cleanups.join_next().await.is_some() {}
            },
            "distributed_lock_batch_retry_late_cleanup",
            runtime,
        );
    }

    /// Ambiguous acquisitions can still grant after an absence reply. Only an
    /// exact-ID release acknowledgement ends this conservative cleanup schedule.
    async fn release_uncertain_batch(
        mut pending: Vec<(LockId, Arc<dyn LockClient>)>,
        context: &'static str,
        runtime: LockRuntime,
    ) {
        let delays = [Duration::ZERO, UNLOCK_RETRY_BACKOFF, UNLOCK_RETRY_BACKOFF * 2]
            .into_iter()
            .chain(DEFERRED_UNLOCK_BACKOFF);
        for delay in delays {
            if pending.is_empty() {
                return;
            }
            if !delay.is_zero() {
                runtime.sleep(delay).await;
            }
            pending = join_all(pending.into_iter().map(|(lock_id, client)| async move {
                match client.release(&lock_id).await {
                    Ok(true) => None,
                    Ok(false) | Err(_) => Some((lock_id, client)),
                }
            }))
            .await
            .into_iter()
            .flatten()
            .collect();
        }
        if !pending.is_empty() {
            warn!(
                event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                component = LOG_COMPONENT_LOCK,
                subsystem = LOG_SUBSYSTEM_NAMESPACE,
                state = "uncertain",
                context,
                remaining = pending.len(),
                "Ambiguous batch grant cleanup remains unconfirmed after bounded retries"
            );
        }
    }

    async fn release_pending_once(
        pending: Vec<(LockId, Arc<dyn LockClient>)>,
        attempt: usize,
        context: &'static str,
    ) -> Vec<(LockId, Arc<dyn LockClient>)> {
        let release_results = join_all(pending.into_iter().map(|(lock_id, client)| async move {
            match client.cleanup_grant(&lock_id).await {
                Ok(LockCleanupOutcome::Released | LockCleanupOutcome::AlreadyAbsent) => None,
                Ok(LockCleanupOutcome::Unconfirmed) => {
                    warn!(
                        event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                        component = LOG_COMPONENT_LOCK,
                        subsystem = LOG_SUBSYSTEM_NAMESPACE,
                        state = "unconfirmed",
                        %lock_id,
                        attempt,
                        context,
                        "Distributed unlock cleanup was not confirmed by client"
                    );
                    Some((lock_id, client))
                }
                Err(err) => {
                    warn!(
                        event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                        component = LOG_COMPONENT_LOCK,
                        subsystem = LOG_SUBSYSTEM_NAMESPACE,
                        state = "failed",
                        %lock_id,
                        attempt,
                        context,
                        error = %err,
                        "Distributed unlock cleanup failed on client"
                    );
                    Some((lock_id, client))
                }
            }
        }))
        .await;

        release_results.into_iter().flatten().collect()
    }

    /// Bounded slow retries for entries the fast loop could not release. Every
    /// caller runs on a background task, so waiting here blocks nobody; after
    /// the schedule is exhausted cleanup remains unconfirmed. A backend lease
    /// bounds the lifetime of any grant that still exists.
    async fn release_entries_deferred(
        mut pending: Vec<(LockId, Arc<dyn LockClient>)>,
        context: &'static str,
        runtime: LockRuntime,
    ) {
        let mut attempt = UNLOCK_RETRY_ATTEMPTS;
        for delay in DEFERRED_UNLOCK_BACKOFF {
            runtime.sleep(delay).await;
            attempt += 1;
            pending = Self::release_pending_once(pending, attempt, context).await;
            if pending.is_empty() {
                debug!(
                    event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                    component = LOG_COMPONENT_LOCK,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE,
                    state = "completed",
                    attempt,
                    context,
                    "Deferred distributed unlock cleanup converged"
                );
                return;
            }
        }

        warn!(
            event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
            component = LOG_COMPONENT_LOCK,
            subsystem = LOG_SUBSYSTEM_NAMESPACE,
            state = "unconfirmed",
            remaining = pending.len(),
            attempts = attempt,
            context,
            "Distributed unlock cleanup remains unconfirmed after deferred retries"
        );
    }

    fn spawn_release_cleanup(entries: Vec<(LockId, Arc<dyn LockClient>)>, context: &'static str, runtime: LockRuntime) {
        if entries.is_empty() {
            return;
        }

        Self::spawn_cleanup(Self::release_entries_with_runtime(entries, context, runtime.clone()), context, runtime);
    }

    fn spawn_cleanup(
        cleanup: impl std::future::Future<Output = ()> + Send + 'static,
        context: &'static str,
        runtime: LockRuntime,
    ) {
        let guard = PendingCleanupGuard::new(&runtime);
        let cleanup = async move {
            let _guard = guard;
            cleanup.await;
        }
        .in_current_span();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let join_handle = handle.spawn(cleanup);
            drop(join_handle);
            return;
        }

        let join_handle = std::thread::spawn(move || match tokio::runtime::Builder::new_current_thread().enable_all().build() {
            Ok(runtime) => runtime.block_on(cleanup),
            Err(err) => {
                drop(cleanup);
                warn!(
                    event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                    component = LOG_COMPONENT_LOCK,
                    subsystem = LOG_SUBSYSTEM_NAMESPACE,
                    state = "runtime_failed",
                    context,
                    error = %err,
                    "Failed to create fallback unlock runtime"
                );
            }
        });
        drop(join_handle);
    }

    fn spawn_pending_batch_cleanup(
        mut pending: JoinSet<LockBatchAcquireTaskResult>,
        clients: Arc<[Arc<dyn LockClient>]>,
        context: &'static str,
        runtime: LockRuntime,
    ) {
        let task_runtime = runtime.clone();
        Self::spawn_cleanup(
            async move {
                let mut releases = JoinSet::new();
                while let Some(joined) = pending.join_next().await {
                    match joined {
                        Ok(reply) => {
                            let peer_outcome = BatchLockPeerDiagnostics::from_outcomes(
                                reply.peer_index,
                                reply.requests.len(),
                                &reply.outcomes,
                                reply.elapsed,
                            );
                            debug!(
                                event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                                component = LOG_COMPONENT_LOCK,
                                subsystem = LOG_SUBSYSTEM_NAMESPACE,
                                state = "batch_reply_completed",
                                context,
                                ?peer_outcome,
                                "Unconsumed batch lock reply retained for cleanup"
                            );
                            let Some(client) = clients.get(reply.peer_index) else { continue };
                            let mut outcomes = reply.outcomes.into_iter();
                            let mut confirmed = Vec::new();
                            let mut uncertain = Vec::new();
                            for request in reply.requests.iter() {
                                match normalized_batch_outcome(request, outcomes.next()) {
                                    BatchAcquireOutcome::Granted { .. } => {
                                        confirmed.push((request.lock_id.clone(), client.clone()))
                                    }
                                    BatchAcquireOutcome::Ambiguous {
                                        cleanup_owned_by_client: false,
                                        ..
                                    } => {
                                        uncertain.push((request.lock_id.clone(), client.clone()));
                                    }
                                    BatchAcquireOutcome::RetryableNoGrant { .. }
                                    | BatchAcquireOutcome::TerminalNoGrant { .. }
                                    | BatchAcquireOutcome::Ambiguous {
                                        cleanup_owned_by_client: true,
                                        ..
                                    } => {}
                                }
                            }
                            let confirmed_runtime = task_runtime.clone();
                            let uncertain_runtime = task_runtime.clone();
                            // Keep cleanup concurrent across peers without blocking the
                            // drain on one release or one deferred uncertainty schedule.
                            releases.spawn(
                                async move {
                                    tokio::join!(
                                        Self::release_entries_with_runtime(confirmed, context, confirmed_runtime),
                                        Self::release_uncertain_batch(uncertain, context, uncertain_runtime)
                                    );
                                }
                                .in_current_span(),
                            );
                        }
                        Err(error) => warn!(
                            event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                            component = LOG_COMPONENT_LOCK,
                            subsystem = LOG_SUBSYSTEM_NAMESPACE,
                            state = "task_failed",
                            context,
                            failure = if error.is_cancelled() { "cancelled" } else { "panicked" },
                            "Pending batch lock acquisition task failed"
                        ),
                    }
                }
                while let Some(result) = releases.join_next().await {
                    if let Err(error) = result {
                        warn!(
                            event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                            component = LOG_COMPONENT_LOCK,
                            subsystem = LOG_SUBSYSTEM_NAMESPACE,
                            state = "task_failed",
                            context,
                            failure = if error.is_cancelled() { "cancelled" } else { "panicked" },
                            "Pending batch grant release cleanup task failed"
                        );
                    }
                }
            },
            context,
            runtime,
        );
    }

    #[cfg(test)]
    fn spawn_pending_cleanup(
        pending: JoinSet<LockAcquireTaskResult>,
        clients: Arc<[Arc<dyn LockClient>]>,
        fallback_lock_id: LockId,
        context: &'static str,
    ) {
        Self::spawn_pending_cleanup_with_runtime(pending, clients, fallback_lock_id, context, LockRuntime::default());
    }

    fn spawn_pending_cleanup_with_runtime(
        mut pending: JoinSet<LockAcquireTaskResult>,
        clients: Arc<[Arc<dyn LockClient>]>,
        fallback_lock_id: LockId,
        context: &'static str,
        runtime: LockRuntime,
    ) {
        let task_runtime = runtime.clone();
        Self::spawn_cleanup(
            async move {
                let mut releases = JoinSet::new();
                while let Some(join_result) = pending.join_next().await {
                    match join_result {
                        Ok(Some((idx, Ok(resp)))) if resp.success => {
                            let lock_id = resp.lock_info.map(|info| info.id).unwrap_or_else(|| fallback_lock_id.clone());
                            let Some(client) = clients.get(idx) else {
                                tracing::warn!("{context}: missing client for pending lock cleanup at index {}", idx);
                                continue;
                            };

                            // Deferred retries may wait tens of seconds; never hold up the
                            // next late completion behind them.
                            releases.spawn(Self::release_entries_with_runtime(
                                vec![(lock_id, client.clone())],
                                context,
                                task_runtime.clone(),
                            ));
                        }
                        Ok(Some((idx, Ok(resp)))) => {
                            tracing::debug!(
                                "{context}: pending lock request on client {} completed without success: {:?}",
                                idx,
                                resp.error
                            );
                        }
                        Ok(Some((idx, Err(err)))) => {
                            tracing::warn!("{context}: pending lock request on client {} failed: {}", idx, err);
                        }
                        Ok(None) => {}
                        Err(err) => {
                            tracing::warn!("{context}: pending lock cleanup task join failed: {}", err);
                        }
                    }
                }
                // Keep the cleanup runtime alive until releases finish. They run
                // concurrently, so a deferred retry never blocks another late grant.
                while let Some(result) = releases.join_next().await {
                    if let Err(error) = result {
                        warn!(
                            event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                            component = LOG_COMPONENT_LOCK,
                            subsystem = LOG_SUBSYSTEM_NAMESPACE,
                            state = "task_failed",
                            context,
                            failure = if error.is_cancelled() { "cancelled" } else { "panicked" },
                            "Pending grant release cleanup task failed"
                        );
                    }
                }
            },
            context,
            runtime,
        );
    }

    fn spawn_pending_replenish_cleanup(
        mut pending: JoinSet<ReplenishAcquireResult>,
        clients: Arc<[Arc<dyn LockClient>]>,
        context: &'static str,
        runtime: LockRuntime,
    ) {
        if pending.is_empty() {
            return;
        }
        let task_runtime = runtime.clone();
        Self::spawn_cleanup(
            async move {
                let mut releases = JoinSet::new();
                while let Some(join_result) = pending.join_next().await {
                    if let Ok(res) = join_result
                        && let Ok(resp) = res.result
                        && resp.success
                    {
                        let lock_id = resp.lock_info.map(|info| info.id).unwrap_or(res.requested_lock_id);
                        if let Some(client) = clients.get(res.voter_idx) {
                            releases.spawn(Self::release_entries_with_runtime(
                                vec![(lock_id, Arc::clone(client))],
                                context,
                                task_runtime.clone(),
                            ));
                        }
                    }
                }
                while let Some(result) = releases.join_next().await {
                    if let Err(error) = result {
                        warn!(
                            event = EVENT_DISTRIBUTED_LOCK_CLEANUP,
                            component = LOG_COMPONENT_LOCK,
                            subsystem = LOG_SUBSYSTEM_NAMESPACE,
                            state = "task_failed",
                            context,
                            failure = if error.is_cancelled() { "cancelled" } else { "panicked" },
                            "Pending replenish grant release cleanup task failed"
                        );
                    }
                }
            },
            context,
            runtime,
        );
    }

    fn log_failed_lock_response(&self, request: &LockRequest, idx: usize, error: &str) {
        if request.suppress_contention_logs || !should_warn_lock_failure(error) {
            tracing::debug!(
                resource = %request.resource,
                owner = %request.owner,
                "Failed to acquire lock on client from response: {}, error: {}",
                idx,
                error
            );
        } else {
            tracing::warn!(
                resource = %request.resource,
                owner = %request.owner,
                "Failed to acquire lock on client from response: {}, error: {}",
                idx,
                error
            );
        }
    }

    fn jittered_duration_ms(&self, low_ms: u64, high_ms: u64) -> Duration {
        Duration::from_millis(self.runtime.gen_range_u64(low_ms, high_ms))
    }

    fn jittered_duration_us(&self, low_us: u64, high_us: u64) -> Duration {
        Duration::from_micros(self.runtime.gen_range_u64(low_us, high_us))
    }

    async fn acquire_canonical_exclusive_quorum(
        &self,
        request: &LockRequest,
        contended_hint: bool,
    ) -> Result<LockAcquireQuorumResult> {
        let peer_count = self.clients.len();
        let required_quorum = self.required_quorum(LockType::Exclusive);
        let start = self.runtime.now_instant();
        let deadline = start.checked_add(request.acquire_timeout).unwrap_or(start);
        let base_coord = fnv1a_64_coordinator_index(&self.namespace, &request.resource, peer_count);
        let mut failed_peers = vec![false; peer_count];
        let mut coord_offset = 0usize;
        let mut queued_retry = None;
        let mut split_contention = false;
        let mut phase2_contentions: u32 = 0;
        let mut dispatched_vote_rpcs = 0_u32;
        let mut attempts = 0_u32;
        let mut had_contention = contended_hint;
        let mut last_failure: Option<String> = None;
        let mut last_failure_kind: Option<LockAcquireFailureKind> = None;
        let mut last_hard_failure_kind: Option<LockAcquireFailureKind> = None;
        let mut quorum_impossible_observed = false;

        while self.runtime.now_instant() < deadline {
            let failed_count = failed_peers.iter().filter(|&&failed| failed).count();
            if peer_count.saturating_sub(failed_count) < required_quorum {
                if matches!(last_hard_failure_kind, Some(LockAcquireFailureKind::RetryableContention)) {
                    quorum_impossible_observed = true;
                    let rem = deadline.saturating_duration_since(self.runtime.now_instant());
                    if rem.is_zero() {
                        break;
                    }
                    let backoff = self.lock_acquire_retry_backoff_for_runtime(attempts as usize);
                    let sleep_for = backoff.min(rem / 2).max(Duration::from_millis(1)).min(rem);
                    self.runtime.sleep(sleep_for).await;
                    failed_peers.fill(false);
                    coord_offset = 0;
                    continue;
                }
                let mut error =
                    format!("Unrecoverable quorum failure: 0/{required_quorum} required; {failed_count} clients failed");
                if let Some(last_failure) = last_failure {
                    error.push_str("; last failure: ");
                    error.push_str(&last_failure);
                }
                return Ok(LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
                    error,
                    achieved: 0,
                    kind: LockAcquireFailureKind::UnrecoverableQuorum,
                    quorum_impossible: true,
                    attempt_timed_out: false,
                    had_voter_contention: false,
                    dispatched_vote_rpcs,
                }));
            }

            while coord_offset < peer_count && failed_peers[(base_coord + coord_offset) % peer_count] {
                coord_offset += 1;
            }
            if coord_offset >= peer_count {
                break;
            }
            let coord_idx = (base_coord + coord_offset) % peer_count;

            let now = self.runtime.now_instant();
            let remaining = deadline.saturating_duration_since(now);
            if remaining.is_zero() {
                break;
            }
            attempts = attempts.saturating_add(1);

            // Phase 1: Queue exclusively on the canonical coordinator while holding 0 follower locks.
            // A timed-out voter drops its FIFO ticket. Repeating the same
            // short probe can keep an older writer behind newer arrivals.
            // Only retry the same responsive coordinator for longer, within
            // the original deadline and with at least half the lease left.
            let retry_same_peer = queued_retry.take() == Some(coord_idx);
            let coord_limit = if split_contention && coord_offset > 0 {
                Duration::from_millis(25)
            } else if retry_same_peer && request.ttl >= CANONICAL_COORD_RETRY_TIMEOUT * 2 {
                // Do not turn a live peer's contention response into an RPC
                // timeout. Keep the original probe on shorter transports.
                self.clients[coord_idx]
                    .acquire_rpc_timeout()
                    .map_or(CANONICAL_COORD_RETRY_TIMEOUT, |timeout| {
                        timeout
                            .saturating_sub(Duration::from_millis(500))
                            .clamp(CANONICAL_COORD_ACQUIRE_TIMEOUT, CANONICAL_COORD_RETRY_TIMEOUT)
                    })
            } else {
                CANONICAL_COORD_ACQUIRE_TIMEOUT
            };
            let mut coord_req = request.clone();
            coord_req.lock_id = self.runtime.new_lock_id(&request.resource);
            coord_req.acquire_timeout = remaining.min(coord_limit);
            let mut follower_req = request.clone();
            follower_req.lock_id = self.runtime.new_lock_id(&request.resource);
            let coord_started = self.runtime.now_instant();
            let coord_valid_until = coord_started.checked_add(request.ttl).unwrap_or(coord_started);
            let mut round = LockAcquireRound {
                pending: JoinSet::new(),
                grants: Vec::new(),
                clients: &self.clients,
                fallback_lock_id: &coord_req.lock_id,
                runtime: self.runtime.clone(),
            };
            self.spawn_lock_request(&mut round.pending, &coord_req, coord_idx, deadline, &mut dispatched_vote_rpcs);

            let mut online_probed = self.clients[coord_idx].is_local().await;
            let probe_at = coord_started
                .checked_add(CANONICAL_COORD_ONLINE_PROBE_DELAY)
                .unwrap_or(deadline)
                .min(deadline);
            let mut coord_blackholed = false;
            let mut coord_joined = None;

            while !round.pending.is_empty() {
                tokio::select! {
                    biased;
                    _ = self.runtime.sleep_until(deadline) => break,
                    res = round.pending.join_next() => {
                        coord_joined = res;
                        break;
                    }
                    _ = self.runtime.sleep_until(probe_at), if !online_probed => {
                        online_probed = true;
                        if !self.clients[coord_idx].is_online().await {
                            coord_blackholed = true;
                            break;
                        }
                    }
                }
            }

            if coord_blackholed {
                failed_peers[coord_idx] = true;
                coord_offset += 1;
                last_failure = Some(format!("canonical coordinator {coord_idx} offline during acquire"));
                last_failure_kind = Some(LockAcquireFailureKind::RetryableContention);
                last_hard_failure_kind = Some(LockAcquireFailureKind::UnrecoverableQuorum);
                drop(round);
                continue;
            }

            let Some(coord_joined) = coord_joined else {
                drop(round);
                break;
            };

            match coord_joined {
                // A scheduled vote can observe the deadline before the timer wakes this round.
                Ok(None) => {
                    drop(round);
                    break;
                }
                Ok(Some((idx, Ok(resp)))) if resp.success => {
                    let cache_fence_stamp = resp.cache_fence_stamp;
                    let lock_id = resp
                        .lock_info
                        .as_ref()
                        .map(|info| info.id.clone())
                        .unwrap_or_else(|| (*round.fallback_lock_id).clone());
                    if let Some(client) = self.clients.get(idx) {
                        round.grants.push(HeldLockEntry {
                            write_lease: None,
                            lock_id,
                            client: client.clone(),
                            valid_until: coord_valid_until,
                            cache_fence_stamp,
                        });
                    }
                }
                Ok(Some((idx, Ok(resp)))) => {
                    let error = resp.error.unwrap_or_else(|| "unknown error".to_string());
                    let failure_kind = classify_lock_failure(&error);
                    self.log_failed_lock_response(request, idx, &error);
                    last_failure = Some(error.clone());
                    last_failure_kind = Some(failure_kind);
                    drop(round);
                    if is_definitive_lock_contention(&error) {
                        if error == "Lock acquisition timeout" {
                            queued_retry = Some(coord_idx);
                        }
                        quorum_impossible_observed = false;
                        had_contention = true;
                        let rem = deadline.saturating_duration_since(self.runtime.now_instant());
                        if !rem.is_zero() {
                            self.runtime.sleep(self.jittered_duration_us(1000, 3000).min(rem)).await;
                        }
                        continue;
                    }
                    if is_remote_lock_rpc_failure(&error) || matches!(failure_kind, LockAcquireFailureKind::RetryableContention) {
                        failed_peers[coord_idx] = true;
                        coord_offset += 1;
                        if !is_remote_lock_rpc_timeout(&error) {
                            last_hard_failure_kind = Some(failure_kind);
                        }
                        continue;
                    }
                    return Ok(LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
                        error,
                        achieved: 0,
                        kind: failure_kind,
                        quorum_impossible: matches!(failure_kind, LockAcquireFailureKind::UnrecoverableQuorum),
                        attempt_timed_out: false,
                        had_voter_contention: false,
                        dispatched_vote_rpcs,
                    }));
                }
                Ok(Some((idx, Err(err)))) => {
                    let failure_kind = classify_lock_error_failure(&err);
                    tracing::warn!("Failed to acquire canonical coordinator lock on client {}: {}", idx, err);
                    last_failure = Some(err.to_string());
                    last_failure_kind = Some(failure_kind);
                    last_hard_failure_kind = Some(failure_kind);
                    failed_peers[coord_idx] = true;
                    coord_offset += 1;
                    drop(round);
                    continue;
                }
                Err(err) => {
                    tracing::warn!("Canonical coordinator lock task join failed: {}", err);
                    last_failure = Some(err.to_string());
                    last_failure_kind = Some(LockAcquireFailureKind::NonRetryable);
                    last_hard_failure_kind = Some(LockAcquireFailureKind::NonRetryable);
                    failed_peers[coord_idx] = true;
                    coord_offset += 1;
                    drop(round);
                    continue;
                }
            }

            // Phase 2: Fast parallel fanout to remaining healthy followers.
            // Escalate follower wait across consecutive Phase-2 contentions:
            // 80ms -> 160ms -> 320ms -> 640ms -> 1280ms, capped at 2000ms
            // (`LOCK_PEER_WRITER_RETRY_TIMEOUT`) and `remaining`.
            let now = self.runtime.now_instant();
            if now >= deadline || now >= coord_valid_until {
                drop(round);
                break;
            }
            let remaining = deadline.saturating_duration_since(now);
            let base_follower_timeout = if peer_count >= 128 {
                Duration::from_millis(350)
            } else if peer_count >= 32 {
                Duration::from_millis(160)
            } else {
                CANONICAL_FOLLOWER_ACQUIRE_TIMEOUT
            };
            let delivery_slack = if peer_count >= 128 {
                Duration::from_millis(150)
            } else if peer_count >= 32 {
                Duration::from_millis(80)
            } else {
                CANONICAL_FOLLOWER_DELIVERY_SLACK
            };
            let scaled_follower_wait = base_follower_timeout
                .saturating_mul(1u32.checked_shl(phase2_contentions.min(5)).unwrap_or(32))
                .min(CANONICAL_FOLLOWER_ACQUIRE_TIMEOUT_MAX);
            let follower_wait = remaining.min(scaled_follower_wait);
            follower_req.acquire_timeout = follower_wait;
            round.fallback_lock_id = &follower_req.lock_id;
            let follower_started = self.runtime.now_instant();
            let follower_valid_until = follower_started.checked_add(request.ttl).unwrap_or(follower_started);
            let phase2_deadline = follower_started
                .checked_add(follower_wait.saturating_add(delivery_slack))
                .unwrap_or(deadline)
                .min(deadline);
            // A busy peer can sit out one redundant vote. Keep full fanout for
            // retries, known contention and short acquisition or lease budgets.
            let may_defer = attempts == 1
                && !had_contention
                && peer_count > required_quorum
                && follower_wait == base_follower_timeout
                && phase2_deadline <= coord_valid_until.min(follower_valid_until);
            let mut deferred = if may_defer
                && let Some(until) = follower_started.checked_add(CANONICAL_SPARE_DELAY)
                && until < phase2_deadline
            {
                // Relieve the busiest eligible follower even if it appears last.
                self.clients
                    .iter()
                    .enumerate()
                    .filter(|(idx, _)| *idx != coord_idx && !failed_peers[*idx])
                    .filter_map(|(idx, client)| client.busy_release_count().map(|count| (idx, count)))
                    .max_by_key(|&(idx, count)| (count, std::cmp::Reverse(idx)))
                    .map(|(idx, _)| (idx, until))
            } else {
                None
            };
            for (idx, &failed) in failed_peers.iter().enumerate() {
                if idx != coord_idx && !failed && deferred.is_none_or(|(peer, _)| peer != idx) {
                    self.spawn_lock_request(&mut round.pending, &follower_req, idx, phase2_deadline, &mut dispatched_vote_rpcs);
                }
            }

            let mut follower_round_expired = false;
            while round.grants.len() < required_quorum {
                let mut wake_at = phase2_deadline;
                if let Some((idx, until)) = deferred {
                    let now = self.runtime.now_instant();
                    if now >= phase2_deadline {
                        follower_round_expired = true;
                        break;
                    }
                    // Never put a needed vote behind the timer. The original
                    // round deadline still bounds the fallback request.
                    if round.grants.len() + round.pending.len() < required_quorum || now >= until {
                        deferred = None;
                        self.spawn_lock_request(
                            &mut round.pending,
                            &follower_req,
                            idx,
                            phase2_deadline,
                            &mut dispatched_vote_rpcs,
                        );
                    } else {
                        wake_at = until;
                    }
                }
                if round.grants.len() + round.pending.len() < required_quorum {
                    break;
                }
                let joined = tokio::select! {
                    biased;
                    _ = self.runtime.sleep_until(wake_at) => {
                        if deferred.is_some() {
                            continue;
                        }
                        Ok(None)
                    },
                    Some(res) = round.pending.join_next() => res,
                };
                match joined {
                    // A scheduled vote can observe the deadline before the timer wakes this round.
                    Ok(None) => {
                        follower_round_expired = true;
                        break;
                    }
                    Ok(Some((idx, Ok(resp)))) if resp.success => {
                        let cache_fence_stamp = resp.cache_fence_stamp;
                        let lock_id = resp
                            .lock_info
                            .as_ref()
                            .map(|info| info.id.clone())
                            .unwrap_or_else(|| (*round.fallback_lock_id).clone());
                        if let Some(client) = self.clients.get(idx) {
                            round.grants.push(HeldLockEntry {
                                write_lease: None,
                                lock_id,
                                client: client.clone(),
                                valid_until: follower_valid_until.min(coord_valid_until),
                                cache_fence_stamp,
                            });
                        }
                    }
                    Ok(Some((idx, Ok(resp)))) => {
                        let error = resp.error.unwrap_or_else(|| "unknown error".to_string());
                        if is_definitive_lock_contention(&error) {
                            had_contention = true;
                        }
                        let failure_kind = classify_lock_failure(&error);
                        if is_remote_lock_rpc_failure(&error) && !is_remote_lock_rpc_timeout(&error) {
                            failed_peers[idx] = true;
                            last_hard_failure_kind = Some(failure_kind);
                        }
                        self.log_failed_lock_response(request, idx, &error);
                        last_failure = Some(error);
                        last_failure_kind = Some(failure_kind);
                    }
                    Ok(Some((idx, Err(err)))) => {
                        failed_peers[idx] = true;
                        let failure_kind = classify_lock_error_failure(&err);
                        tracing::warn!("Failed to acquire follower lock on client {}: {}", idx, err);
                        last_failure = Some(err.to_string());
                        last_failure_kind = Some(failure_kind);
                        last_hard_failure_kind = Some(failure_kind);
                    }
                    Err(err) => {
                        tracing::warn!("Follower lock acquisition task join failed: {}", err);
                        last_failure = Some(err.to_string());
                        last_failure_kind = Some(LockAcquireFailureKind::NonRetryable);
                    }
                }
            }

            if round.grants.len() >= required_quorum {
                let now = self.runtime.now_instant();
                if now < deadline && now < coord_valid_until && now < follower_valid_until {
                    round.release_pending("distributed_lock_canonical_success_cleanup");
                    return Ok(LockAcquireQuorumResult::Granted(
                        std::mem::take(&mut round.grants),
                        LockAcquireStats {
                            vote_rpcs_dispatched: dispatched_vote_rpcs,
                            attempts,
                            contended: had_contention || attempts > 1,
                        },
                    ));
                }
            }

            let phase2_failed_count = failed_peers.iter().filter(|&&failed| failed).count();
            // An incomplete retry does not show that a previously unreachable quorum recovered.
            if !follower_round_expired && peer_count.saturating_sub(phase2_failed_count) >= required_quorum {
                quorum_impossible_observed = false;
            }
            had_contention = true;
            split_contention = true;
            phase2_contentions = phase2_contentions.saturating_add(1);
            let held = std::mem::take(&mut round.grants);
            drop(round);
            if !held.is_empty() {
                let (tx, rx) = tokio::sync::oneshot::channel();
                let cleanup_runtime = self.runtime.clone();
                Self::spawn_cleanup(
                    async move {
                        let confirmed = Self::release_batch_for_retry(held, cleanup_runtime).await;
                        let _ = tx.send(confirmed);
                    },
                    "distributed_lock_canonical_phase2_rollback",
                    self.runtime.clone(),
                );
                let _ = self.runtime.timeout_at(deadline, rx).await;
            }
            let rem = deadline.saturating_duration_since(self.runtime.now_instant());
            if !rem.is_zero() {
                let backoff = if coord_offset > 0 {
                    self.jittered_duration_ms(8, 25)
                } else {
                    self.jittered_duration_ms(5, 15)
                };
                self.runtime.sleep(backoff.min(rem)).await;
            }
        }

        let failed_count = failed_peers.iter().filter(|&&failed| failed).count();
        if peer_count.saturating_sub(failed_count) < required_quorum || quorum_impossible_observed {
            let mut error = format!("Unrecoverable quorum failure: 0/{required_quorum} required; {failed_count} clients failed");
            if let Some(last_failure) = last_failure {
                error.push_str("; last failure: ");
                error.push_str(&last_failure);
            }
            return Ok(LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
                error,
                achieved: 0,
                kind: LockAcquireFailureKind::UnrecoverableQuorum,
                quorum_impossible: true,
                attempt_timed_out: false,
                had_voter_contention: false,
                dispatched_vote_rpcs,
            }));
        }

        let mut failure = Self::lock_acquire_attempt_timeout(0, last_failure, last_failure_kind);
        failure.dispatched_vote_rpcs = dispatched_vote_rpcs;
        Ok(LockAcquireQuorumResult::Failed(failure))
    }

    async fn acquire_lock_quorum_with_retry(
        &self,
        request: &LockRequest,
        contended_hint: bool,
    ) -> Result<LockAcquireQuorumResult> {
        if self.canonical_coordinator
            && request.lock_type == LockType::Exclusive
            && self.clients.len() > self.required_quorum(LockType::Exclusive)
            && self.required_quorum(LockType::Exclusive) > 1
        {
            return self.acquire_canonical_exclusive_quorum(request, contended_hint).await;
        }

        let start = self.runtime.now_instant();
        let deadline = start.checked_add(request.acquire_timeout).unwrap_or(start);
        let mut attempt = 1;
        let mut last_failure: Option<LockAcquireQuorumFailure> = None;
        let mut dispatched_vote_rpcs = 0_u32;

        loop {
            let remaining = deadline.saturating_duration_since(self.runtime.now_instant());
            if remaining.is_zero() {
                break;
            }

            let mut attempt_request = request.clone();
            // Give later writer attempts enough queue time to outlast readers that entered the gap.
            let exclusive = request.lock_type == LockType::Exclusive;
            let exclusive_retry = exclusive && (attempt > 1 || contended_hint);
            let peer_wait_limit = if exclusive_retry {
                LOCK_PEER_WRITER_RETRY_TIMEOUT
            } else if exclusive && !crate::fast_lock::is_publication_fence(&request.resource) {
                Self::exclusive_first_attempt_probe_timeout()
            } else {
                LOCK_PEER_ACQUIRE_TIMEOUT
            };
            attempt_request.acquire_timeout = self.peer_acquire_timeout(remaining, peer_wait_limit);
            attempt_request.lock_id = self.runtime.new_lock_id(&request.resource);

            // Object writers start at the anchor. An anchor-only refusal can represent
            // a single stale or contended voter, so the next attempt may bypass it.
            let serialize_on_anchor = (exclusive_retry || (self.order_object_writes && exclusive))
                && !last_failure
                    .as_ref()
                    .is_some_and(|failure| matches!(failure.kind, LockAcquireFailureKind::AnchorContention));
            let failure = match self
                .acquire_lock_quorum_once(&attempt_request, deadline, serialize_on_anchor)
                .await?
            {
                LockAcquireQuorumResult::Granted(grants, mut stats) => {
                    stats.vote_rpcs_dispatched = stats.vote_rpcs_dispatched.saturating_add(dispatched_vote_rpcs);
                    stats.attempts = u32::try_from(attempt).unwrap_or(u32::MAX);
                    stats.contended |= contended_hint || attempt > 1;
                    return Ok(LockAcquireQuorumResult::Granted(grants, stats));
                }
                LockAcquireQuorumResult::Failed(failure) => failure,
            };
            dispatched_vote_rpcs = dispatched_vote_rpcs.saturating_add(failure.dispatched_vote_rpcs);
            tracing::trace!(
                target: "rustfs_lock::namespace_owner",
                event = EVENT_NAMESPACE_LOCK_ACQUIRE,
                component = LOG_COMPONENT_LOCK,
                subsystem = LOG_SUBSYSTEM_NAMESPACE,
                state = "failed",
                namespace = %self.namespace,
                resource = %request.resource,
                lock_id = %attempt_request.lock_id,
                mode = ?request.lock_type,
                attempt,
                required = self.required_quorum(request.lock_type),
                achieved = failure.achieved,
                failure = ?failure.kind,
                timeout_ms = remaining.as_millis(),
                peer_timeout_ms = attempt_request.acquire_timeout.as_millis(),
                "Namespace quorum acquisition round failed"
            );
            if !matches!(
                failure.kind,
                LockAcquireFailureKind::RetryableContention | LockAcquireFailureKind::AnchorContention
            ) {
                return Ok(LockAcquireQuorumResult::Failed(failure));
            }

            // A final timeout cannot establish whether an earlier quorum failure recovered.
            let remaining = deadline.saturating_duration_since(self.runtime.now_instant());
            let preserve_quorum_failure = failure.attempt_timed_out
                && remaining.is_zero()
                && last_failure.as_ref().is_some_and(|failure| failure.quorum_impossible);
            if !preserve_quorum_failure {
                last_failure = Some(failure);
            }
            if remaining.is_zero() {
                break;
            }
            let backoff = if self.canonical_coordinator && request.lock_type == LockType::Shared && self.clients.len() > 1 {
                self.jittered_duration_ms(10, 25)
            } else {
                self.lock_acquire_retry_backoff_for_runtime(attempt)
            };
            // Keep time for another acquire attempt instead of abandoning the
            // caller's remaining budget when the jittered backoff grows large.
            self.runtime.sleep(backoff.min(remaining / 2)).await;
            attempt += 1;
        }

        let mut failure = last_failure.unwrap_or_else(|| Self::lock_acquire_attempt_timeout(0, None, None));
        if failure.quorum_impossible {
            failure.kind = LockAcquireFailureKind::UnrecoverableQuorum;
        }
        Ok(LockAcquireQuorumResult::Failed(failure))
    }

    fn lock_acquire_attempt_timeout(
        achieved: usize,
        last_failure: Option<String>,
        last_failure_kind: Option<LockAcquireFailureKind>,
    ) -> LockAcquireQuorumFailure {
        let kind = last_failure_kind.unwrap_or(LockAcquireFailureKind::RetryableContention);
        let mut error = "Lock acquisition timeout".to_string();
        if let Some(last_failure) = last_failure {
            error.push_str("; last failure: ");
            error.push_str(&last_failure);
        }
        LockAcquireQuorumFailure {
            error,
            achieved,
            kind,
            quorum_impossible: matches!(kind, LockAcquireFailureKind::UnrecoverableQuorum),
            attempt_timed_out: true,
            had_voter_contention: false,
            dispatched_vote_rpcs: 0,
        }
    }

    /// Quorum-based lock acquisition: success if at least the required quorum succeeds.
    /// Transfers the granted leases to the caller once quorum and deadlines are satisfied.
    async fn acquire_lock_quorum_once(
        &self,
        request: &LockRequest,
        quorum_deadline: LockInstant,
        serialize_on_anchor: bool,
    ) -> Result<LockAcquireQuorumResult> {
        let voter_count =
            u32::try_from(self.clients.len().max(1)).map_err(|_| LockError::internal("lock voter count exceeds u32"))?;
        let required_quorum = self.required_quorum(request.lock_type);
        let mut awaiting_anchor = serialize_on_anchor && self.clients.len() > 1;
        let attempt_started = self.runtime.now_instant();
        let quorum_timeout = quorum_deadline.saturating_duration_since(attempt_started);
        if quorum_timeout.is_zero() {
            return Ok(LockAcquireQuorumResult::Failed(Self::lock_acquire_attempt_timeout(0, None, None)));
        }
        let grant_valid_until = attempt_started.checked_add(request.ttl).unwrap_or(attempt_started);
        let mut round = LockAcquireRound {
            pending: JoinSet::new(),
            grants: Vec::new(),
            clients: &self.clients,
            fallback_lock_id: &request.lock_id,
            runtime: self.runtime.clone(),
        };
        let mut next_client_index = 0usize;
        let start_offset = if self.canonical_coordinator && request.lock_type == LockType::Shared && self.clients.len() > 1 {
            let coord_idx = fnv1a_64_coordinator_index(&self.namespace, &request.resource, self.clients.len());
            (coord_idx + 1) % self.clients.len()
        } else {
            0
        };
        let mut dispatched_vote_rpcs = 0_u32;
        let mut had_voter_contention = false;
        let initial_target = if awaiting_anchor {
            1
        } else {
            required_quorum
                .saturating_add(LOCK_ACQUIRE_SPARE_HEDGES)
                .min(self.clients.len())
        };
        self.spawn_lock_requests_until(
            &mut round.pending,
            request,
            &mut next_client_index,
            initial_target,
            start_offset,
            quorum_deadline,
            &mut dispatched_vote_rpcs,
        );
        let mut last_failure = None;
        let mut last_failure_kind = None;
        let mut last_hard_failure_kind = None;
        let mut hard_failures = 0usize;
        let mut retries: Vec<LockVoterRetry> = Vec::new();
        let hedge_interval = if request.acquire_timeout.is_zero() {
            (quorum_timeout / voter_count).max(Duration::from_millis(50))
        } else {
            request.acquire_timeout / voter_count
        };
        // Let the anchor use its peer wait before hedging where the budget allows.
        // Keep at least half the round available for a quorum without the anchor.
        let first_hedge = if awaiting_anchor {
            if request.acquire_timeout.is_zero() {
                quorum_timeout / 2
            } else {
                request.acquire_timeout.saturating_add(hedge_interval).min(quorum_timeout / 2)
            }
        } else {
            hedge_interval
        };
        let hedge_timer = self
            .runtime
            .sleep_until_resettable(attempt_started.checked_add(first_hedge).unwrap_or(quorum_deadline));
        let deadline_timer = self.runtime.sleep_until(quorum_deadline);
        tokio::pin!(hedge_timer, deadline_timer);

        while !round.pending.is_empty() {
            let next_retry = retries.iter().filter_map(|retry| retry.deadline).min();
            let next_result = tokio::select! {
                biased;
                _ = &mut deadline_timer => None,
                result = round.pending.join_next() => result,
                _ = async {
                    if let Some(deadline) = next_retry {
                        self.runtime.sleep_until(deadline).await;
                    }
                }, if next_retry.is_some() => {
                    let now = self.runtime.now_instant();
                    if now < quorum_deadline {
                        for (idx, retry) in retries.iter_mut().enumerate() {
                            if retry.deadline.is_some_and(|deadline| deadline <= now) {
                                retry.deadline = None;
                                self.spawn_lock_request(&mut round.pending, request, idx, quorum_deadline, &mut dispatched_vote_rpcs);
                            }
                        }
                    }
                    continue;
                }
                _ = &mut hedge_timer, if next_client_index < self.clients.len() => {
                    let now = self.runtime.now_instant();
                    if now < quorum_deadline {
                        // A silent anchor should not force one timer interval per voter.
                        let target_pending = if awaiting_anchor {
                            required_quorum.saturating_add(LOCK_ACQUIRE_SPARE_HEDGES)
                        } else {
                            round.pending.len().saturating_add(1)
                        };
                        awaiting_anchor = false;
                        self.spawn_lock_requests_until(
                            &mut round.pending,
                            request,
                            &mut next_client_index,
                            target_pending,
                            start_offset,
                            quorum_deadline,
                            &mut dispatched_vote_rpcs,
                        );
                    }
                    hedge_timer.as_mut().reset(now.checked_add(hedge_interval).unwrap_or(quorum_deadline));
                    continue;
                }
            };
            let Some(join_result) = next_result else {
                break;
            };

            match join_result {
                // A scheduled vote can observe the deadline before the timer wakes this round.
                Ok(None) => break,
                Ok(Some((idx, Ok(resp)))) => {
                    if resp.success {
                        let cache_fence_stamp = resp.cache_fence_stamp;
                        let lock_id = resp
                            .lock_info
                            .map(|info| info.id)
                            .unwrap_or_else(|| (*round.fallback_lock_id).clone());

                        if let Some(client) = self.clients.get(idx) {
                            round.grants.push(HeldLockEntry {
                                write_lease: None,
                                lock_id,
                                client: client.clone(),
                                valid_until: grant_valid_until,
                                cache_fence_stamp,
                            });
                        } else {
                            tracing::warn!("Missing lock client at index {} while recording success", idx);
                        }
                    } else {
                        let error = resp.error.unwrap_or_else(|| "unknown error".to_string());
                        self.log_failed_lock_response(request, idx, &error);
                        // Only an authoritative no-grant response is safe to retry under
                        // the same ID. A successful or still-pending voter is never retried.
                        if is_definitive_lock_contention(&error) {
                            had_voter_contention = true;
                            // Before a hedge starts, let the anchor arbitrate contention
                            // without acquiring partial votes at the remaining peers.
                            if awaiting_anchor {
                                // A required replacement must remain ordered on retry.
                                let can_bypass_anchor = self.clients.len().saturating_sub(next_client_index) >= required_quorum;
                                return Ok(LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
                                    error,
                                    achieved: 0,
                                    kind: if can_bypass_anchor {
                                        LockAcquireFailureKind::AnchorContention
                                    } else {
                                        LockAcquireFailureKind::RetryableContention
                                    },
                                    quorum_impossible: false,
                                    attempt_timed_out: false,
                                    had_voter_contention: true,
                                    dispatched_vote_rpcs,
                                }));
                            }
                            if !request.acquire_timeout.is_zero() {
                                if retries.is_empty() {
                                    retries.resize(self.clients.len(), LockVoterRetry::default());
                                }
                                let retry = &mut retries[idx];
                                retry.attempts = retry.attempts.saturating_add(1);
                                let backoff = if self.canonical_coordinator
                                    && request.lock_type == LockType::Shared
                                    && self.clients.len() > 1
                                {
                                    self.jittered_duration_ms(10, 25)
                                } else {
                                    LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF.saturating_mul(retry.attempts)
                                };
                                retry.deadline = self
                                    .runtime
                                    .now_instant()
                                    .checked_add(backoff)
                                    .filter(|deadline| *deadline < quorum_deadline);
                            }
                        }
                        let failure_kind = classify_lock_failure(&error);
                        if is_remote_lock_rpc_failure(&error) && !is_remote_lock_rpc_timeout(&error) {
                            hard_failures += 1;
                            last_hard_failure_kind = Some(failure_kind);
                        }
                        last_failure = Some(error);
                        last_failure_kind = Some(failure_kind);
                    }
                }
                Ok(Some((idx, Err(err)))) => {
                    hard_failures += 1;
                    let failure_kind = classify_lock_error_failure(&err);
                    tracing::warn!("Failed to acquire lock on client {}: {}", idx, err);
                    last_failure = Some(err.to_string());
                    last_failure_kind = Some(failure_kind);
                    last_hard_failure_kind = Some(failure_kind);
                }
                Err(err) => {
                    hard_failures += 1;
                    tracing::warn!("Lock acquisition task join failed: {}", err);
                    last_failure = Some(err.to_string());
                    last_failure_kind = Some(LockAcquireFailureKind::NonRetryable);
                    last_hard_failure_kind = Some(LockAcquireFailureKind::NonRetryable);
                }
            }

            if self.clients.len().saturating_sub(hard_failures) < required_quorum {
                let achieved = round.rollback("distributed_lock_quorum_rollback", "distributed_lock_failure_cleanup");
                let mut error = format!(
                    "Unrecoverable quorum failure: {achieved}/{required_quorum} required; {hard_failures} clients failed"
                );
                if let Some(last_failure) = last_failure {
                    error.push_str("; last failure: ");
                    error.push_str(&last_failure);
                }
                return Ok(LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
                    error,
                    achieved,
                    kind: last_hard_failure_kind.unwrap_or(LockAcquireFailureKind::UnrecoverableQuorum),
                    quorum_impossible: true,
                    attempt_timed_out: false,
                    had_voter_contention,
                    dispatched_vote_rpcs,
                }));
            }

            if round.grants.len() >= required_quorum {
                let now = self.runtime.now_instant();
                if now >= quorum_deadline {
                    break;
                }
                if now >= grant_valid_until {
                    let achieved = round.rollback("distributed_lock_expired_quorum", "distributed_lock_expired_quorum_cleanup");
                    return Ok(LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
                        error: "Lock acquisition timeout: grant lease expired before quorum".to_string(),
                        achieved,
                        kind: LockAcquireFailureKind::RetryableContention,
                        quorum_impossible: false,
                        attempt_timed_out: false,
                        had_voter_contention: false,
                        dispatched_vote_rpcs,
                    }));
                }
                round.release_pending("distributed_lock_success_cleanup");
                return Ok(LockAcquireQuorumResult::Granted(
                    std::mem::take(&mut round.grants),
                    LockAcquireStats {
                        vote_rpcs_dispatched: dispatched_vote_rpcs,
                        attempts: 1,
                        contended: had_voter_contention,
                    },
                ));
            }

            if awaiting_anchor && round.grants.is_empty() {
                // A timed-out or backoff probe can leave quorum possible.
                // Keep the next voter ordered until it grants or the hedge fires.
                self.spawn_lock_requests_until(
                    &mut round.pending,
                    request,
                    &mut next_client_index,
                    1,
                    start_offset,
                    quorum_deadline,
                    &mut dispatched_vote_rpcs,
                );
                continue;
            }
            awaiting_anchor = false;
            let needed = required_quorum.saturating_sub(round.grants.len());
            self.spawn_lock_requests_until(
                &mut round.pending,
                request,
                &mut next_client_index,
                needed.saturating_add(LOCK_ACQUIRE_SPARE_HEDGES),
                start_offset,
                quorum_deadline,
                &mut dispatched_vote_rpcs,
            );
            let unstarted_clients = self.clients.len().saturating_sub(next_client_index);
            // A split cohort must yield to competing callers. For transport
            // failures, retain the remaining replies to distinguish a retryable
            // round from one that has actually lost too many voters.
            if had_voter_contention && round.grants.len() + round.pending.len() + unstarted_clients < required_quorum {
                break;
            }
        }

        if self.runtime.now_instant() >= quorum_deadline {
            let achieved = round.rollback("distributed_lock_attempt_timeout", "distributed_lock_attempt_timeout_cleanup");
            let mut failure = Self::lock_acquire_attempt_timeout(achieved, last_failure, last_failure_kind);
            failure.dispatched_vote_rpcs = dispatched_vote_rpcs;
            return Ok(LockAcquireQuorumResult::Failed(failure));
        }

        let achieved = round.rollback("distributed_lock_quorum_rollback", "distributed_lock_failure_cleanup");
        let mut error = format!("Failed to acquire quorum: {achieved}/{required_quorum} required");
        if let Some(last_failure) = &last_failure {
            error.push_str("; last failure: ");
            error.push_str(last_failure);
        }
        Ok(LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
            error,
            achieved,
            kind: LockAcquireFailureKind::RetryableContention,
            quorum_impossible: false,
            attempt_timed_out: false,
            had_voter_contention,
            dispatched_vote_rpcs,
        }))
    }
}

#[inline(always)]
fn record_lock_held_acquire(lock_type: LockType) {
    match lock_type {
        LockType::Shared => record_read_lock_held_acquire(),
        LockType::Exclusive => record_write_lock_held_acquire(),
    }
}

#[inline(always)]
fn record_lock_held_release(lock_type: LockType) {
    match lock_type {
        LockType::Shared => record_read_lock_held_release(),
        LockType::Exclusive => record_write_lock_held_release(),
    }
}

#[cfg(test)]
mod batch_acquire_tests;

#[cfg(test)]
mod batch_retry_tests;

#[cfg(test)]
mod tests {
    use super::{
        BatchLockPeerDiagnostics, CANONICAL_BATCH_ACQUIRE_TIMEOUT, CANONICAL_BATCH_LARGE_ACQUIRE_TIMEOUT,
        CANONICAL_BATCH_LARGE_KEY_THRESHOLD, DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_INITIAL_BACKOFF_MS,
        DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_MAX_BACKOFF_MS, DEFERRED_UNLOCK_BACKOFF, DistributedLock, HeldLockEntry,
        LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF, LOCK_ACQUIRE_SPARE_HEDGES, LOCK_PEER_ACQUIRE_TIMEOUT,
        LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT, LOCK_PEER_WRITER_RETRY_TIMEOUT, LockAcquireFailureKind, LockAcquireQuorumFailure,
        LockAcquireQuorumResult, LockLostSignal, UNLOCK_RETRY_ATTEMPTS, UNLOCK_RETRY_BACKOFF, is_definitive_lock_contention,
        is_remote_lock_rpc_failure, should_warn_lock_failure,
    };
    use crate::{
        GlobalLockManager, LocalClient, LockCleanupOutcome, LockError, LockId, LockInfo, LockRequest, LockResponse, LockStats,
        LockType, ObjectKey, client::LockClient, sys::LockRuntime,
    };
    use rand::{SeedableRng as _, TryRng, rngs::StdRng};
    use std::assert_matches;
    use std::convert::Infallible;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::{
        collections::{HashMap, VecDeque},
        sync::{Arc, Mutex},
        time::Duration,
    };
    use tokio::time::Instant;

    fn expect_quorum_failure(result: LockAcquireQuorumResult) -> LockAcquireQuorumFailure {
        let LockAcquireQuorumResult::Failed(failure) = result else {
            panic!("expected quorum acquisition to fail");
        };
        failure
    }

    #[derive(Clone, Copy, Debug)]
    enum RefreshOutcome {
        Alive,               // Ok(true)  refresh succeeded
        SlowAlive(Duration), // Ok(true)  after a delayed response
        NotFound,            // Ok(false) remote already lost the lock (reclaimed / never held)
        RpcError,            // Err        RPC jitter
    }

    #[derive(Debug)]
    struct LegacyProofClient {
        inner: LocalClient,
    }

    impl LegacyProofClient {
        fn new() -> Self {
            Self {
                inner: LocalClient::with_manager(Arc::new(GlobalLockManager::new())),
            }
        }
    }

    #[async_trait::async_trait]
    impl LockClient for LegacyProofClient {
        async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
            let mut response = self.inner.acquire_lock(request).await?;
            response.cache_fence_stamp = None;
            Ok(response)
        }

        async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.inner.release(lock_id).await
        }

        async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.inner.refresh(lock_id).await
        }

        async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.inner.force_release(lock_id).await
        }

        async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            self.inner.check_status(lock_id).await
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            self.inner.get_stats().await
        }

        async fn close(&self) -> crate::Result<()> {
            self.inner.close().await
        }

        async fn is_online(&self) -> bool {
            true
        }

        async fn is_local(&self) -> bool {
            true
        }
    }

    fn stamped_voters(count: usize) -> Vec<Arc<dyn LockClient>> {
        (0..count)
            .map(|_| Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))) as Arc<dyn LockClient>)
            .collect()
    }

    #[tokio::test]
    async fn extending_a_write_quorum_rejects_overlapping_untracked_owners() {
        use crate::namespace::NamespaceLockGuard;
        let clients = stamped_voters(2);
        let fixed = DistributedLock::new("fixed".into(), vec![clients[0].clone()], 1);
        let disjoint = DistributedLock::new("disjoint".into(), vec![clients[1].clone()], 1);
        let target = DistributedLock::new("target".into(), clients, 2);
        let key = ObjectKey::new("bucket", "object");
        let timeout = Duration::from_secs(10);
        let owner = fixed
            .lock_guard(key.clone(), "fixed", timeout, timeout)
            .await
            .unwrap()
            .unwrap();
        let held = [Arc::new(NamespaceLockGuard::Standard(owner))];
        let result = tokio::time::timeout(
            Duration::from_millis(200),
            target.extend_write_lock(key.clone(), "extend", timeout, &held),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(LockError::InvalidHandle { .. })));
        assert!(disjoint.extend_write_lock(key, "disjoint", timeout, &held).await.is_ok());
    }

    #[tokio::test]
    async fn overlapping_write_domains_reuse_only_live_same_key_grants() {
        use crate::namespace::NamespaceLockGuard;
        let clients = stamped_voters(4);
        let fixed = DistributedLock::new("fixed".into(), clients[..3].to_vec(), 3);
        let target = DistributedLock::new("target".into(), clients[1..].to_vec(), 3);
        let key = ObjectKey::new("bucket", "catalog");
        let timeout = Duration::from_secs(1);
        let owner = fixed.extend_write_lock(key.clone(), "catalog", timeout, &[]).await.unwrap();
        let original: Vec<_> = owner.granted_lock_ids().cloned().collect();
        let fixed_guard = Arc::new(NamespaceLockGuard::Standard(owner));
        let held = [fixed_guard];
        let group = target.extend_write_lock(key.clone(), "put", timeout, &held).await.unwrap();
        assert_eq!(group.granted_lock_ids().count(), 3);
        assert_eq!(group.granted_lock_ids().filter(|id| original.contains(id)).count(), 2);
        drop(held);
        assert!(!group.is_lock_lost(), "the publication must retain its original owners");
        let different = ObjectKey::new("bucket", "another-key");
        let group = Arc::new(NamespaceLockGuard::Standard(group));
        let independent = target
            .extend_write_lock(different.clone(), "another", timeout, std::slice::from_ref(&group))
            .await
            .unwrap();
        assert!(independent.granted_lock_ids().all(|id| id.resource == different));
        let NamespaceLockGuard::Standard(group) = group.as_ref() else { unreachable!() };
        group.write_votes()[0].lease.mark_lost();
        assert!(group.is_lock_lost(), "the target requires every member of its three-vote quorum");
        tokio::time::timeout(timeout, group.lock_lost.notified()).await.unwrap();
        assert!(!independent.is_lock_lost());
    }

    #[tokio::test]
    async fn releasing_extended_quorum_wakes_waiters_and_preserves_borrowed_voter() {
        use crate::namespace::NamespaceLockGuard;
        let clients = stamped_voters(2);
        let fixed = DistributedLock::new("fixed".into(), vec![clients[0].clone()], 1);
        let target = DistributedLock::new("target".into(), clients.clone(), 2);
        let duplicate = DistributedLock::new("duplicate".into(), vec![clients[0].clone(), clients[0].clone()], 2);
        let key = ObjectKey::new("bucket", "release");
        let timeout = Duration::from_secs(1);
        let original = Arc::new(NamespaceLockGuard::Standard(
            fixed.extend_write_lock(key.clone(), "fixed", timeout, &[]).await.unwrap(),
        ));
        let held = std::slice::from_ref(&original);
        assert!(
            duplicate
                .extend_write_lock(key.clone(), "target", timeout, held)
                .await
                .is_err()
        );
        for disarm in [false, true] {
            let mut group = target.extend_write_lock(key.clone(), "target", timeout, held).await.unwrap();
            let signal = group.lock_lost();
            let wait = signal.notified();
            tokio::pin!(wait);
            assert!(futures::poll!(&mut wait).is_pending());
            if disarm {
                group.disarm();
            } else {
                assert!(group.release());
            }
            tokio::time::timeout(timeout, wait)
                .await
                .expect("invalidate the active waiter");
            assert!(!original.is_lock_lost());
            let independent = DistributedLock::new("extra".into(), vec![clients[1].clone()], 1);
            let _extra = independent
                .extend_write_lock(key.clone(), "next", timeout, &[])
                .await
                .expect("dropping the supplementary lease must not depend on dropping the extended guard");
        }
        let regular = fixed
            .lock_guard(ObjectKey::new("bucket", "ordinary"), "ordinary", timeout, Duration::from_secs(30))
            .await
            .unwrap()
            .unwrap();
        assert!(regular.write_domain.is_none(), "ordinary locks do not track per-voter proofs");
    }

    #[tokio::test]
    async fn shared_guard_exposes_complete_cache_fence_quorum_proof() {
        let lock = DistributedLock::new("cache-proof".to_owned(), stamped_voters(3), 2);
        let resource = ObjectKey::new("bucket", "object");
        let read = LockRequest::new(resource.clone(), LockType::Shared, "reader").request_cache_fence_stamp();
        let mut first = lock
            .acquire_guard(&read)
            .await
            .expect("read quorum acquisition")
            .expect("read quorum guard");
        let before = first.cache_fence_proof().expect("all new voters provide proof").clone();
        assert_eq!(before.stamps().len(), 2);
        assert!(first.release());

        let write = LockRequest::new(resource.clone(), LockType::Exclusive, "writer");
        let mut writer = lock
            .acquire_guard(&write)
            .await
            .expect("write quorum acquisition")
            .expect("write quorum guard");
        assert!(writer.cache_fence_proof().is_none(), "write guards never authorize cache hits");
        assert!(writer.release());

        let mut second = lock
            .acquire_guard(&read)
            .await
            .expect("second read quorum acquisition")
            .expect("second read quorum guard");
        let after = second.cache_fence_proof().expect("second read proof");
        assert_ne!(&before, after, "an intervening write quorum must change every later read proof");
        assert!(second.release());
    }

    #[tokio::test]
    async fn shared_guard_with_legacy_quorum_keeps_lock_but_withholds_proof() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(LegacyProofClient::new()),
            Arc::new(LegacyProofClient::new()),
            Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))),
        ];
        let lock = DistributedLock::new("mixed-cache-proof".to_owned(), clients, 2);
        let read = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Shared, "reader").request_cache_fence_stamp();
        let mut guard = lock
            .acquire_guard(&read)
            .await
            .expect("mixed read quorum acquisition")
            .expect("mixed read quorum guard remains available");
        assert!(guard.cache_fence_proof().is_none(), "legacy voters fail closed only for cache proof");
        assert!(!guard.is_lock_lost(), "missing proof must not weaken the acquired lock");
        assert!(guard.release());
    }

    struct ConstantRng(u64);

    impl TryRng for ConstantRng {
        type Error = Infallible;

        fn try_next_u32(&mut self) -> Result<u32, Self::Error> {
            Ok(self.0 as u32)
        }

        fn try_next_u64(&mut self) -> Result<u64, Self::Error> {
            Ok(self.0)
        }

        fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Self::Error> {
            for chunk in dst.chunks_mut(std::mem::size_of::<u64>()) {
                chunk.copy_from_slice(&self.0.to_ne_bytes()[..chunk.len()]);
            }
            Ok(())
        }
    }

    #[test]
    fn lock_acquire_retry_backoff_uses_bounded_jitter() {
        let mut rng = StdRng::seed_from_u64(42);
        let initial = Duration::from_millis(DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_INITIAL_BACKOFF_MS);
        let max_backoff = Duration::from_millis(DEFAULT_LOCK_ACQUIRE_ROUND_RETRY_MAX_BACKOFF_MS);
        let base = initial * 3;
        let jitter = base / 4;
        let lower = base - jitter;
        let upper = base + jitter;
        let samples = (0..32)
            .map(|_| DistributedLock::lock_acquire_retry_backoff(3, &mut rng))
            .collect::<Vec<_>>();

        assert!(samples.iter().all(|delay| *delay >= lower && *delay <= upper));
        assert!(samples.windows(2).any(|pair| pair[0] != pair[1]));

        let mut lower_rng = ConstantRng(0);
        let mut upper_rng = ConstantRng(u64::MAX);
        assert_eq!(DistributedLock::lock_acquire_retry_backoff(3, &mut lower_rng), lower);
        assert_eq!(DistributedLock::lock_acquire_retry_backoff(3, &mut upper_rng), upper);

        // High attempt counts must stay bounded by the retry ceiling.
        let capped_upper = max_backoff + (max_backoff / 4);
        assert_eq!(DistributedLock::lock_acquire_retry_backoff(32, &mut upper_rng), capped_upper);
    }

    /// Counting test client: acquires successfully and echoes back request.lock_id as
    /// the per-client id, so the guard heartbeat calls refresh with that id; refresh
    /// increments a counter and returns per the configured outcome.
    #[derive(Debug)]
    struct RefreshCountingClient {
        acquire_calls: AtomicUsize,
        acquire_delay: Duration,
        refresh_calls: Arc<AtomicUsize>,
        outcome: RefreshOutcome,
        active: tokio::sync::Mutex<std::collections::HashSet<LockId>>,
    }

    impl RefreshCountingClient {
        fn new(outcome: RefreshOutcome, counter: Arc<AtomicUsize>) -> Arc<Self> {
            Self::with_acquire_delay(outcome, counter, Duration::ZERO)
        }

        fn with_acquire_delay(outcome: RefreshOutcome, counter: Arc<AtomicUsize>, acquire_delay: Duration) -> Arc<Self> {
            Arc::new(Self {
                acquire_calls: AtomicUsize::new(0),
                acquire_delay,
                refresh_calls: counter,
                outcome,
                active: tokio::sync::Mutex::new(std::collections::HashSet::new()),
            })
        }
    }

    #[async_trait::async_trait]
    impl LockClient for RefreshCountingClient {
        async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
            self.acquire_calls.fetch_add(1, Ordering::SeqCst);
            if !self.acquire_delay.is_zero() {
                tokio::time::sleep(self.acquire_delay).await;
            }
            self.active.lock().await.insert(request.lock_id.clone());
            let info = LockInfo {
                id: request.lock_id.clone(),
                resource: request.resource.clone(),
                lock_type: request.lock_type,
                status: crate::types::LockStatus::Acquired,
                owner: request.owner.clone(),
                acquired_at: std::time::SystemTime::now(),
                expires_at: std::time::SystemTime::now() + request.ttl,
                last_refreshed: std::time::SystemTime::now(),
                metadata: request.metadata.clone(),
                priority: request.priority,
                wait_start_time: None,
            };
            Ok(LockResponse::success(info, Duration::ZERO))
        }
        async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
            Ok(self.active.lock().await.remove(lock_id))
        }
        async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
            self.refresh_calls.fetch_add(1, Ordering::SeqCst);
            match self.outcome {
                RefreshOutcome::Alive => Ok(true),
                RefreshOutcome::SlowAlive(delay) => {
                    tokio::time::sleep(delay).await;
                    Ok(true)
                }
                RefreshOutcome::NotFound => Ok(false),
                RefreshOutcome::RpcError => Err(LockError::internal("refresh rpc jitter")),
            }
        }
        async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.release(lock_id).await
        }
        async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            Ok(None)
        }
        async fn get_stats(&self) -> crate::Result<LockStats> {
            Ok(LockStats::default())
        }
        async fn close(&self) -> crate::Result<()> {
            Ok(())
        }
        async fn is_online(&self) -> bool {
            true
        }
        async fn is_local(&self) -> bool {
            false
        }
    }

    fn counting_clients(outcomes: &[RefreshOutcome]) -> (Vec<Arc<dyn LockClient>>, Vec<Arc<AtomicUsize>>) {
        let mut clients: Vec<Arc<dyn LockClient>> = Vec::new();
        let mut counters = Vec::new();
        for outcome in outcomes {
            let counter = Arc::new(AtomicUsize::new(0));
            clients.push(RefreshCountingClient::new(*outcome, counter.clone()) as Arc<dyn LockClient>);
            counters.push(counter);
        }
        (clients, counters)
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_quorum_refreshes_before_its_original_lease_expires() {
        let counter = Arc::new(AtomicUsize::new(0));
        let clients = (0..4)
            .map(|_| {
                RefreshCountingClient::with_acquire_delay(RefreshOutcome::Alive, counter.clone(), Duration::from_millis(250))
                    as Arc<dyn LockClient>
            })
            .collect();
        let lock = DistributedLock::new("delayed-quorum-refresh".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(300))
            .with_acquire_timeout(Duration::from_secs(1));
        let started = Instant::now();
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("acquisition result")
            .expect("live quorum");
        assert_eq!(started.elapsed(), Duration::from_millis(250));
        tokio::task::yield_now().await;
        assert!(counter.load(Ordering::SeqCst) >= 3, "renew before the remaining 50ms lease expires");
        for _ in 0..4 {
            tokio::time::advance(Duration::from_millis(100)).await;
            tokio::task::yield_now().await;
            assert!(!guard.is_lock_lost(), "renewed quorum must survive the original acquisition lease");
        }
        assert!(started.elapsed() > request.ttl);
        drop(guard);
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_quorum_failed_refresh_still_expires_at_original_deadline() {
        for outcome in [
            RefreshOutcome::RpcError,
            RefreshOutcome::SlowAlive(Duration::from_millis(100)),
        ] {
            let counter = Arc::new(AtomicUsize::new(0));
            let clients = (0..4)
                .map(|_| {
                    RefreshCountingClient::with_acquire_delay(outcome, counter.clone(), Duration::from_millis(250))
                        as Arc<dyn LockClient>
                })
                .collect();
            let lock = DistributedLock::new("delayed-quorum-failed-refresh".to_string(), clients, 3);
            let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
                .with_ttl(Duration::from_millis(300))
                .with_acquire_timeout(Duration::from_secs(1));
            let started = Instant::now();
            let guard = lock
                .acquire_guard(&request)
                .await
                .expect("acquisition result")
                .expect("live quorum");
            tokio::task::yield_now().await;
            assert!(counter.load(Ordering::SeqCst) >= 3, "remaining lease must allow a renewal attempt");
            guard.lock_lost().notified().await;
            assert_eq!(started.elapsed(), request.ttl, "unconfirmed renewal must not extend the lease");
            assert!(guard.is_lock_lost());
            drop(guard);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn fresh_quorum_keeps_normal_first_refresh_interval() {
        let (clients, counters) = counting_clients(&[RefreshOutcome::Alive; 4]);
        let lock = DistributedLock::new("fresh-quorum-refresh".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(300));
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("acquisition result")
            .expect("live quorum");
        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(99)).await;
        tokio::task::yield_now().await;
        assert!(counters.iter().all(|counter| counter.load(Ordering::SeqCst) == 0));
        tokio::time::advance(Duration::from_millis(1)).await;
        tokio::task::yield_now().await;
        assert!(counters.iter().filter(|counter| counter.load(Ordering::SeqCst) > 0).count() >= 3);
        drop(guard);
    }

    #[tokio::test(start_paused = true)]
    async fn a_new_writer_leaves_other_voters_free_while_waiting_for_the_first_vote() {
        let peers: Vec<_> = (0..4)
            .map(|index| {
                let delay = if index == 0 {
                    Duration::from_millis(30)
                } else {
                    Duration::ZERO
                };
                Arc::new(SequencedClient::new(
                    vec![AcquirePlan::Success { delay }],
                    Arc::new(Mutex::new(Vec::new())),
                ))
            })
            .collect();
        let mut lock = DistributedLock::new(
            "hot-write".to_owned(),
            peers.iter().map(|peer| peer.clone() as Arc<dyn LockClient>).collect(),
            3,
        );
        lock.order_object_writes();
        let writer = tokio::spawn(async move {
            let request = LockRequest::new(ObjectKey::new("bucket", "hot"), LockType::Exclusive, "writer")
                .with_acquire_timeout(Duration::from_secs(5));
            lock.acquire_guard(&request).await
        });
        while peers[0].requested_acquires.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
        tokio::time::advance(Duration::from_millis(10)).await;
        assert!(
            peers[1..]
                .iter()
                .all(|peer| peer.requested_acquires.load(Ordering::SeqCst) == 0)
        );
        let guard = writer.await.expect("writer task").expect("acquire").expect("write quorum");
        assert_eq!(guard.entries.len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn contended_write_retry_can_form_a_quorum_without_the_first_voter() {
        let peers = (0..4)
            .map(|index| {
                let delay = if index == 0 { Duration::from_secs(30) } else { Duration::ZERO };
                Arc::new(SequencedClient::new(
                    vec![AcquirePlan::Success { delay }],
                    Arc::new(Mutex::new(Vec::new())),
                )) as Arc<dyn LockClient>
            })
            .collect();
        let lock = DistributedLock::new("hot-write-fallback".to_owned(), peers, 3);
        let budget = Duration::from_secs(2);
        let request =
            LockRequest::new(ObjectKey::new("bucket", "hot"), LockType::Exclusive, "writer").with_acquire_timeout(budget);
        let started = Instant::now();
        let votes = lock
            .acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(started + budget), true)
            .await
            .expect("retry round");
        let LockAcquireQuorumResult::Granted(votes, _) = votes else {
            panic!("the remaining voters should form quorum");
        };
        assert_eq!(votes.len(), 3);
        assert!(started.elapsed() < budget);
        DistributedLock::release_entries(votes.iter().map(HeldLockEntry::release_entry).collect(), "test_ordered_retry").await;
    }

    #[tokio::test(start_paused = true)]
    async fn fast_read_quorum_keeps_initial_fanout_bound() {
        let peers: Vec<_> = (0..8)
            .map(|_| RefreshCountingClient::new(RefreshOutcome::Alive, Arc::new(AtomicUsize::new(0))))
            .collect();
        let clients = peers.iter().cloned().map(|peer| peer as Arc<dyn LockClient>).collect();
        let lock = DistributedLock::new("fast-fanout".to_string(), clients, 5);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Shared, "owner")
            .with_acquire_timeout(Duration::from_secs(1));
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("fast quorum")
            .expect("admitted guard");
        tokio::task::yield_now().await;
        let calls: usize = peers.iter().map(|peer| peer.acquire_calls.load(Ordering::SeqCst)).sum();
        assert!(calls >= 4, "four votes must be acquired");
        assert!(calls <= 4 + LOCK_ACQUIRE_SPARE_HEDGES, "fast success must not fan out to the whole fleet");
        drop(guard);
    }

    // A1 -- heartbeat broadcasts refresh every interval; a live lock stays refreshed (#899 keepalive).
    #[tokio::test]
    async fn heartbeat_keeps_distributed_lock_refreshed() {
        let (clients, counters) = counting_clients(&[
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
        ]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(200))
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20)); // interval < ttl -> spawn

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("acquire should not error")
            .expect("quorum should be reached");

        tokio::time::sleep(Duration::from_millis(90)).await; // spans >2 intervals

        // The guard tracks exactly the quorum of per-client locks (excess successes are cleaned
        // up on acquire), so the heartbeat broadcasts to at least `quorum` clients.
        let refreshed_clients = counters.iter().filter(|c| c.load(Ordering::SeqCst) >= 1).count();
        assert!(
            refreshed_clients >= 3,
            "heartbeat should refresh at least the quorum of tracked clients, got {refreshed_clients}"
        );
        assert!(!guard.is_lock_lost(), "all-alive refresh must not signal lock loss");
        drop(guard);
    }

    // A2 -- a quorum-one distributed lease still requires renewal.
    #[tokio::test]
    async fn single_client_guard_keeps_backend_lease_refreshed() {
        let (clients, counters) = counting_clients(&[RefreshOutcome::Alive]);
        let lock = DistributedLock::new("test".to_string(), clients, 1);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("single-client lock acquisition should not error")
            .expect("single-client lock quorum should be reached");
        assert!(
            guard.refresh_task.is_some(),
            "single-client distributed guard must spawn a background task"
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            while counters[0].load(Ordering::SeqCst) < 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("single-client distributed guard should renew before the test deadline");

        assert!(
            counters[0].load(Ordering::SeqCst) >= 2,
            "single-client distributed guard must renew beyond the original backend TTL"
        );
        assert!(!guard.is_lock_lost(), "successful quorum-one refresh must preserve the lease");
        drop(guard);
    }

    // A3 -- dropping the guard aborts the heartbeat before release; no refresh lands after drop.
    #[tokio::test]
    async fn dropping_guard_stops_heartbeat() {
        let (clients, counters) = counting_clients(&[
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
        ]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("distributed lock acquisition should not error")
            .expect("distributed lock quorum should be reached");
        tokio::time::sleep(Duration::from_millis(50)).await;
        drop(guard); // should abort the heartbeat first
        let after_drop: Vec<usize> = counters.iter().map(|c| c.load(Ordering::SeqCst)).collect();

        tokio::time::sleep(Duration::from_millis(80)).await; // wait >2 more intervals
        for (idx, counter) in counters.iter().enumerate() {
            assert_eq!(
                counter.load(Ordering::SeqCst),
                after_drop[idx],
                "client {idx} must not be refreshed after guard drop"
            );
        }
    }

    // A4 -- losing refresh quorum (not_found > n - refresh_quorum) signals lock loss.
    // 4 clients / write-quorum 3 -> n-quorum = 1; 2 NotFound (>1) -> lost.
    #[tokio::test]
    async fn heartbeat_quorum_loss_signals_lock_lost() {
        let (clients, _counters) = counting_clients(&[
            RefreshOutcome::NotFound,
            RefreshOutcome::NotFound,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
        ]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("distributed lock acquisition should not error")
            .expect("distributed lock quorum should be reached");
        tokio::time::sleep(Duration::from_millis(60)).await; // at least one tick

        assert!(
            guard.is_lock_lost(),
            "losing refresh quorum (2 not_found of 4, quorum 3) must signal lock loss"
        );
        let signal = guard.lock_lost();
        tokio::time::timeout(Duration::from_millis(20), signal.notified())
            .await
            .expect("lock_lost().notified() must resolve once quorum lost");
        drop(guard);
    }

    #[tokio::test]
    async fn lock_lost_notification_cannot_be_missed_after_waiter_registration() {
        let signal = LockLostSignal::default();

        tokio::time::timeout(Duration::from_secs(2), signal.notified_after_registration(|| signal.mark_lost()))
            .await
            .expect("loss between waiter registration and state recheck must still resolve");
    }

    #[tokio::test]
    async fn expired_lease_is_fenced_without_waiting_for_monitor_scheduling() {
        let signal = LockLostSignal::default();
        signal.set_valid_until(tokio::time::Instant::now());

        assert!(signal.is_lost(), "an elapsed backend deadline must fence the owner immediately");
        tokio::time::timeout(Duration::from_secs(2), signal.notified())
            .await
            .expect("an elapsed backend deadline must resolve lock-loss waiters immediately");
    }

    #[tokio::test]
    async fn deadline_notification_permanently_fences_the_signal() {
        let signal = LockLostSignal::default();
        signal.set_valid_until(tokio::time::Instant::now() + Duration::from_millis(10));

        tokio::time::timeout(Duration::from_secs(2), signal.notified())
            .await
            .expect("the backend deadline must resolve lock-loss waiters");

        assert!(
            signal.lost.load(Ordering::SeqCst),
            "deadline notification must persist the lock-loss fence"
        );
    }

    #[test]
    fn expired_lease_cannot_be_revived_by_a_later_deadline() {
        let signal = LockLostSignal::default();
        signal.set_valid_until(tokio::time::Instant::now());
        assert!(signal.is_lost(), "an elapsed lease must become permanently fenced");

        signal.set_valid_until(tokio::time::Instant::now() + Duration::from_secs(60));

        assert!(signal.is_lost(), "a later heartbeat must not revive an expired lease");
    }

    // Phase 2 passthrough: NamespaceLockGuard::Standard must forward the distributed
    // guard's lock-loss signal so the write path can fence its commit on it.
    #[tokio::test]
    async fn namespace_guard_forwards_lock_lost() {
        let (clients, _counters) = counting_clients(&[
            RefreshOutcome::NotFound,
            RefreshOutcome::NotFound,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
        ]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("namespace lock acquisition should not error")
            .expect("namespace lock quorum should be reached");
        tokio::time::sleep(Duration::from_millis(60)).await; // at least one tick -> lost

        let ns_guard = crate::namespace::NamespaceLockGuard::Standard(guard);
        assert!(
            ns_guard.is_lock_lost(),
            "NamespaceLockGuard::Standard must forward the distributed guard's lock-loss signal"
        );
    }

    // A5 -- refresh RPC jitter is tolerated within the lease, but an unconfirmed lease cannot
    // remain valid after its backend TTL.
    #[tokio::test]
    async fn heartbeat_rpc_error_expires_at_backend_ttl() {
        let (clients, _counters) = counting_clients(&[
            RefreshOutcome::RpcError,
            RefreshOutcome::RpcError,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
        ]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("distributed lock acquisition should not error")
            .expect("distributed lock quorum should be reached");
        tokio::time::sleep(Duration::from_millis(60)).await;

        assert!(
            !guard.is_lock_lost(),
            "transient RPC jitter before the backend TTL must not immediately signal lock loss"
        );

        let signal = guard.lock_lost();
        tokio::time::timeout(Duration::from_secs(2), signal.notified())
            .await
            .expect("unconfirmed leases must signal lock loss when their backend TTL expires");
        assert!(guard.is_lock_lost(), "the guard must fail closed once refresh quorum expires");
        drop(guard);
    }

    // A6 -- a refresh call that remains in flight cannot keep an expired quorum alive.
    #[tokio::test]
    async fn heartbeat_slow_refresh_is_fenced_by_backend_ttl() {
        let (clients, _counters) =
            counting_clients(&[RefreshOutcome::SlowAlive(Duration::from_millis(200)), RefreshOutcome::Alive]);
        let lock = DistributedLock::new("test".to_string(), clients, 2);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("distributed lock acquisition should not error")
            .expect("distributed lock quorum should be reached");
        let signal = guard.lock_lost();
        tokio::time::timeout(Duration::from_secs(2), signal.notified())
            .await
            .expect("an in-flight refresh must not extend an unconfirmed lease past its TTL");
        assert!(
            guard.is_lock_lost(),
            "slow refresh must fail closed at the last confirmed quorum deadline"
        );
        drop(guard);
    }

    // A7 -- sub-second ttl boundary: no panic, and skip heartbeat when interval>=ttl
    //        (fixes clamp panic; aligns with the 50ms-ttl distributed path in namespace tests).
    #[tokio::test]
    async fn subsecond_ttl_guard_does_not_panic_and_skips_heartbeat() {
        // tiny ttl; the point is that acquire must not panic.
        let (clients, _counters) = counting_clients(&[RefreshOutcome::Alive, RefreshOutcome::Alive, RefreshOutcome::Alive]);
        let lock = DistributedLock::new("test".to_string(), clients, 2);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(100))
            .with_ttl(Duration::from_millis(50)); // a clamp(1s, ttl-1s) would panic here
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("subsecond ttl acquire must not panic")
            .expect("quorum should be reached");
        drop(guard);

        // inject interval >= ttl -> degenerate to no spawn
        let (clients2, counters2) = counting_clients(&[RefreshOutcome::Alive, RefreshOutcome::Alive, RefreshOutcome::Alive]);
        let lock2 = DistributedLock::new("test".to_string(), clients2, 2);
        let request2 = LockRequest::new(ObjectKey::new("bucket", "object2"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(50))
            .with_refresh_interval(Duration::from_millis(50)); // interval >= ttl -> None
        let guard2 = lock2
            .acquire_guard(&request2)
            .await
            .expect("subsecond lock acquisition should not error")
            .expect("subsecond lock quorum should be reached");
        assert!(
            guard2.refresh_task.is_none(),
            "non-renewable subsecond guard must not spawn a background task"
        );
        tokio::time::timeout(Duration::from_secs(2), guard2.lock_lost().notified())
            .await
            .expect("non-renewable subsecond guard must signal loss at its backend TTL");
        for c in &counters2 {
            assert_eq!(c.load(Ordering::SeqCst), 0, "interval>=ttl must not refresh the backend lease");
        }
        assert!(guard2.is_lock_lost(), "interval>=ttl guard must fail closed after backend TTL");
        drop(guard2);
    }

    // A8 -- disarm() must also stop the heartbeat (public API gap).
    #[tokio::test]
    async fn disarm_stops_heartbeat() {
        let (clients, counters) = counting_clients(&[
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
            RefreshOutcome::Alive,
        ]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_ttl(Duration::from_millis(120))
            .with_refresh_interval(Duration::from_millis(20));

        let mut guard = lock
            .acquire_guard(&request)
            .await
            .expect("distributed lock acquisition should not error")
            .expect("distributed lock quorum should be reached");
        tokio::time::sleep(Duration::from_millis(50)).await;
        guard.disarm(); // should abort the heartbeat
        let after_disarm: Vec<usize> = counters.iter().map(|c| c.load(Ordering::SeqCst)).collect();

        tokio::time::sleep(Duration::from_millis(80)).await;
        for (idx, counter) in counters.iter().enumerate() {
            assert_eq!(
                counter.load(Ordering::SeqCst),
                after_disarm[idx],
                "disarm() must stop the heartbeat for client {idx}"
            );
        }
        drop(guard);
    }

    /// Fails `release` a fixed number of times before succeeding, mimicking a
    /// peer whose lock RPCs time out under load and then recover.
    #[derive(Debug)]
    struct FlakyReleaseClient {
        failures_left: AtomicUsize,
        release_calls: Arc<AtomicUsize>,
        release_success: bool,
    }

    #[async_trait::async_trait]
    impl LockClient for FlakyReleaseClient {
        async fn acquire_lock(&self, _request: &LockRequest) -> crate::Result<LockResponse> {
            Ok(LockResponse::failure("unused", Duration::ZERO))
        }

        async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
            self.release_calls.fetch_add(1, Ordering::SeqCst);
            if self.failures_left.load(Ordering::SeqCst) > 0 {
                self.failures_left.fetch_sub(1, Ordering::SeqCst);
                return Err(LockError::internal("remote lock rpc timed out: release"));
            }
            Ok(self.release_success)
        }

        async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            Ok(None)
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            Ok(LockStats::default())
        }

        async fn close(&self) -> crate::Result<()> {
            Ok(())
        }

        async fn is_online(&self) -> bool {
            true
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    #[tokio::test(start_paused = true)]
    async fn release_entries_keeps_retrying_transient_failures_after_the_fast_loop() {
        let release_calls = Arc::new(AtomicUsize::new(0));
        let client: Arc<dyn LockClient> = Arc::new(FlakyReleaseClient {
            failures_left: AtomicUsize::new(UNLOCK_RETRY_ATTEMPTS + 2),
            release_calls: release_calls.clone(),
            release_success: true,
        });
        let lock_id = LockId::new_unique(&ObjectKey::new("bucket", "object"));

        DistributedLock::release_entries(vec![(lock_id, client)], "test_deferred_unlock").await;

        assert_eq!(
            release_calls.load(Ordering::SeqCst),
            UNLOCK_RETRY_ATTEMPTS + 3,
            "two deferred attempts fail, the third releases the entry"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn release_entries_gives_up_after_the_deferred_schedule() {
        let release_calls = Arc::new(AtomicUsize::new(0));
        let client: Arc<dyn LockClient> = Arc::new(FlakyReleaseClient {
            failures_left: AtomicUsize::new(usize::MAX),
            release_calls: release_calls.clone(),
            release_success: true,
        });
        let lock_id = LockId::new_unique(&ObjectKey::new("bucket", "object"));

        DistributedLock::release_entries(vec![(lock_id, client)], "test_deferred_unlock_abandoned").await;

        assert_eq!(
            release_calls.load(Ordering::SeqCst),
            UNLOCK_RETRY_ATTEMPTS + DEFERRED_UNLOCK_BACKOFF.len(),
            "the retry budget stays bounded when cleanup cannot be confirmed"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn release_entries_keeps_retrying_unconfirmed_legacy_results() {
        let release_calls = Arc::new(AtomicUsize::new(0));
        let client: Arc<dyn LockClient> = Arc::new(FlakyReleaseClient {
            failures_left: AtomicUsize::new(0),
            release_calls: release_calls.clone(),
            release_success: false,
        });
        let lock_id = LockId::new_unique(&ObjectKey::new("bucket", "legacy-unlock"));

        DistributedLock::release_entries(vec![(lock_id, client)], "test_legacy_unlock").await;

        assert_eq!(
            release_calls.load(Ordering::SeqCst),
            UNLOCK_RETRY_ATTEMPTS + DEFERRED_UNLOCK_BACKOFF.len()
        );
    }

    /// Uses a real local backend, with only the transport acknowledgement lost.
    #[derive(Debug)]
    struct AckLossClient {
        backend: Arc<LocalClient>,
        lose_ack: AtomicBool,
        legacy_skip_absent_tombstone: bool,
        release_calls: AtomicUsize,
        released: tokio::sync::Notify,
        resume: tokio::sync::Notify,
    }

    impl AckLossClient {
        fn new(lose_ack: bool) -> Self {
            Self {
                backend: Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new()))),
                lose_ack: AtomicBool::new(lose_ack),
                legacy_skip_absent_tombstone: false,
                release_calls: AtomicUsize::new(0),
                released: tokio::sync::Notify::new(),
                resume: tokio::sync::Notify::new(),
            }
        }

        /// Simulate a legacy peer (e.g. `v1.0.7` during rolling upgrade) whose
        /// absent release does not install a cancelled-`LockId` tombstone.
        fn new_legacy_without_absent_tombstone() -> Self {
            Self {
                legacy_skip_absent_tombstone: true,
                ..Self::new(false)
            }
        }
    }

    #[async_trait::async_trait]
    impl LockClient for AckLossClient {
        async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
            self.backend.acquire_lock(request).await
        }

        async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.cleanup_grant(lock_id)
                .await
                .map(|outcome| matches!(outcome, LockCleanupOutcome::Released))
        }

        async fn cleanup_grant(&self, lock_id: &LockId) -> crate::Result<LockCleanupOutcome> {
            self.release_calls.fetch_add(1, Ordering::SeqCst);
            if self.legacy_skip_absent_tombstone && self.backend.check_status(lock_id).await?.is_none() {
                return Ok(LockCleanupOutcome::AlreadyAbsent);
            }
            let outcome = self.backend.cleanup_grant(lock_id).await?;
            if outcome == LockCleanupOutcome::Released {
                self.released.notify_one();
                if self.lose_ack.swap(false, Ordering::SeqCst) {
                    self.resume.notified().await;
                    return Err(LockError::internal("remote lock rpc timed out: release"));
                }
            }
            Ok(outcome)
        }

        async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.backend.refresh(lock_id).await
        }

        async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.backend.force_release(lock_id).await
        }

        async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            self.backend.check_status(lock_id).await
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            self.backend.get_stats().await
        }

        async fn close(&self) -> crate::Result<()> {
            self.backend.close().await
        }

        async fn is_online(&self) -> bool {
            true
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    #[tokio::test(start_paused = true)]
    async fn release_entries_converges_after_lost_ack_without_releasing_successor() {
        let client = Arc::new(AckLossClient::new(true));
        let request = LockRequest::new(ObjectKey::new("bucket", "lost-release-ack"), LockType::Exclusive, "first-owner");
        assert!(client.acquire_lock(&request).await.expect("acquire predecessor").success);
        let cleanup_client = client.clone();
        let lock_id = request.lock_id.clone();
        let started = tokio::time::Instant::now();
        let cleanup = tokio::spawn(async move {
            DistributedLock::release_entries(vec![(lock_id, cleanup_client)], "test_lost_release_ack").await;
        });
        tokio::time::timeout(Duration::from_secs(1), client.released.notified())
            .await
            .expect("predecessor was released before its ACK was lost");

        let successor = LockRequest::new(request.resource.clone(), LockType::Exclusive, "successor");
        assert!(client.acquire_lock(&successor).await.expect("acquire successor").success);
        client.resume.notify_one();
        tokio::time::timeout(Duration::from_secs(60), cleanup)
            .await
            .expect("cleanup stays bounded")
            .expect("cleanup task completed");

        assert_eq!(
            client.release_calls.load(Ordering::SeqCst),
            2,
            "stop at the first authoritative absence response"
        );
        assert_eq!(started.elapsed(), UNLOCK_RETRY_BACKOFF, "do not enter the deferred retry schedule");
        assert!(
            client
                .backend
                .check_status(&request.lock_id)
                .await
                .expect("check predecessor")
                .is_none()
        );
        assert!(
            client
                .backend
                .check_status(&successor.lock_id)
                .await
                .expect("check successor")
                .is_some()
        );
        // FastLock acquisition deadlines use the real clock. Resume Tokio time
        // so virtual-time retries cannot expire the successor's lease while
        // waiting for the contender's real-time deadline.
        tokio::time::resume();
        let contender =
            LockRequest::new(request.resource, LockType::Exclusive, "contender").with_acquire_timeout(Duration::from_millis(50));
        assert!(
            !client
                .acquire_lock(&contender)
                .await
                .expect("check successor exclusivity")
                .success
        );
        assert!(client.backend.release(&successor.lock_id).await.expect("release successor"));
    }

    #[tokio::test(start_paused = true)]
    async fn release_before_acquire_keeps_the_pending_grant_cleanup_owner() {
        // Part A: On a legacy non-tombstoning peer (rolling upgrade), an early absent release
        // does not prevent a late grant; `spawn_pending_cleanup` must still retain independent
        // cleanup ownership and release the grant once it arrives.
        let legacy_client = Arc::new(AckLossClient::new_legacy_without_absent_tombstone());
        let blocker = LockRequest::new(ObjectKey::new("bucket", "release-before-grant"), LockType::Exclusive, "blocker");
        assert!(legacy_client.acquire_lock(&blocker).await.expect("acquire blocker").success);
        let late = LockRequest::new(blocker.resource.clone(), LockType::Exclusive, "late-owner");
        let late_id = late.lock_id.clone();
        let started = Arc::new(tokio::sync::Notify::new());
        let task_started = started.clone();
        let acquire_client = legacy_client.clone();
        let mut pending = tokio::task::JoinSet::new();
        pending.spawn(async move {
            task_started.notify_one();
            Some((0, acquire_client.acquire_lock(&late).await))
        });
        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .expect("pending acquire task started");
        assert!(!legacy_client.release(&late_id).await.expect("release arrived before grant"));
        let clients: Arc<[Arc<dyn LockClient>]> = vec![legacy_client.clone() as Arc<dyn LockClient>].into();
        DistributedLock::spawn_pending_cleanup(pending, clients, late_id.clone(), "test_release_before_grant");
        assert!(
            legacy_client
                .backend
                .release(&blocker.lock_id)
                .await
                .expect("unblock pending acquire")
        );
        tokio::time::timeout(Duration::from_secs(1), legacy_client.released.notified())
            .await
            .expect("late grant retained its independent cleanup owner");

        assert!(
            legacy_client
                .backend
                .check_status(&late_id)
                .await
                .expect("check late grant")
                .is_none()
        );
        assert_eq!(
            legacy_client.release_calls.load(Ordering::SeqCst),
            2,
            "clean up again after the late grant actually succeeds"
        );

        // Part B: On an upgraded tombstoning `LocalClient`, the early absent release tombstones
        // `late_id` so the late acquire is rejected without ever registering a zombie lock.
        let client = Arc::new(AckLossClient::new(false));
        let blocker = LockRequest::new(
            ObjectKey::new("bucket", "release-before-grant-tombstoned"),
            LockType::Exclusive,
            "blocker",
        );
        assert!(client.acquire_lock(&blocker).await.expect("acquire blocker").success);
        let late = LockRequest::new(blocker.resource.clone(), LockType::Exclusive, "late-owner");
        let late_id = late.lock_id.clone();
        let started = Arc::new(tokio::sync::Notify::new());
        let task_started = started.clone();
        let acquire_client = client.clone();
        let mut pending = tokio::task::JoinSet::new();
        pending.spawn(async move {
            task_started.notify_one();
            Some((0, acquire_client.acquire_lock(&late).await))
        });
        tokio::time::timeout(Duration::from_secs(1), started.notified())
            .await
            .expect("pending acquire task started");
        assert!(!client.release(&late_id).await.expect("tombstone before grant"));
        let clients: Arc<[Arc<dyn LockClient>]> = vec![client.clone() as Arc<dyn LockClient>].into();
        DistributedLock::spawn_pending_cleanup(pending, clients, late_id.clone(), "test_release_before_grant_tombstoned");
        assert!(
            client
                .backend
                .release(&blocker.lock_id)
                .await
                .expect("unblock tombstoned pending acquire")
        );
        assert_eq!(
            crate::wait_for_pending_lock_releases(Duration::from_secs(1)).await,
            0,
            "pending cleanup must drain cleanly after tombstoned rejection"
        );
        assert!(
            client
                .backend
                .check_status(&late_id)
                .await
                .expect("check tombstoned late grant")
                .is_none()
        );
        assert_eq!(
            client.release_calls.load(Ordering::SeqCst),
            1,
            "tombstoned late acquire is rejected on the server without needing a second release"
        );
    }

    #[derive(Debug)]
    struct ResponseClient {
        response: LockResponse,
        delay: Duration,
    }

    impl ResponseClient {
        fn new(response: LockResponse) -> Self {
            Self {
                response,
                delay: Duration::ZERO,
            }
        }

        fn with_delay(mut self, delay: Duration) -> Self {
            self.delay = delay;
            self
        }

        fn into_client(self) -> Arc<dyn LockClient> {
            Arc::new(self)
        }
    }

    #[async_trait::async_trait]
    impl LockClient for ResponseClient {
        async fn acquire_lock(&self, _request: &LockRequest) -> crate::Result<LockResponse> {
            if !self.delay.is_zero() {
                tokio::time::sleep(self.delay).await;
            }
            Ok(self.response.clone())
        }

        async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            Ok(None)
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            Ok(LockStats::default())
        }

        async fn close(&self) -> crate::Result<()> {
            Ok(())
        }

        async fn is_online(&self) -> bool {
            true
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    #[derive(Debug)]
    struct TimeoutRecordingClient {
        seen_timeouts: Arc<Mutex<Vec<(LockId, tokio::time::Instant, Duration)>>>,
    }

    impl TimeoutRecordingClient {
        fn new(seen_timeouts: Arc<Mutex<Vec<(LockId, tokio::time::Instant, Duration)>>>) -> Self {
            Self { seen_timeouts }
        }

        fn into_client(self) -> Arc<dyn LockClient> {
            Arc::new(self)
        }
    }

    #[async_trait::async_trait]
    impl LockClient for TimeoutRecordingClient {
        async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
            self.seen_timeouts.lock().expect("record peer contention waits").push((
                request.lock_id.clone(),
                tokio::time::Instant::now(),
                request.acquire_timeout,
            ));
            Ok(LockResponse::failure("Lock acquisition timeout", Duration::ZERO))
        }

        async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            Ok(None)
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            Ok(LockStats::default())
        }

        async fn close(&self) -> crate::Result<()> {
            Ok(())
        }

        async fn is_online(&self) -> bool {
            true
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    #[derive(Debug, Clone, Copy)]
    enum AcquirePlan {
        Success { delay: Duration },
        Failure { error: &'static str, delay: Duration },
        ClientError { message: &'static str, delay: Duration },
    }

    #[derive(Debug)]
    struct SequencedClient {
        held_until: Option<(Instant, Duration)>,
        busy_releases: Option<usize>,
        plans: Mutex<VecDeque<AcquirePlan>>,
        active: tokio::sync::Mutex<HashMap<LockId, LockInfo>>,
        seen_ids: Arc<Mutex<Vec<LockId>>>,
        completed_acquires: AtomicUsize,
        requested_acquires: AtomicUsize,
        release_observer: Option<std::sync::mpsc::Sender<()>>,
    }

    impl SequencedClient {
        fn new(plans: Vec<AcquirePlan>, seen_ids: Arc<Mutex<Vec<LockId>>>) -> Self {
            Self {
                held_until: None,
                busy_releases: None,
                plans: Mutex::new(plans.into()),
                active: tokio::sync::Mutex::new(HashMap::new()),
                seen_ids,
                completed_acquires: AtomicUsize::new(0),
                requested_acquires: AtomicUsize::new(0),
                release_observer: None,
            }
        }
    }

    #[async_trait::async_trait]
    impl LockClient for SequencedClient {
        fn acquire_rpc_timeout(&self) -> Option<Duration> {
            self.held_until.map(|(_, timeout)| timeout)
        }

        fn busy_release_count(&self) -> Option<usize> {
            self.busy_releases
        }

        async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
            self.requested_acquires.fetch_add(1, Ordering::SeqCst);
            self.seen_ids.lock().unwrap().push(request.lock_id.clone());

            if let Some((until, rpc_timeout)) = self.held_until {
                let held = until.saturating_duration_since(Instant::now());
                let wait = request.acquire_timeout.min(rpc_timeout);
                tokio::time::sleep(held.min(wait)).await;
                if held >= wait {
                    let error = if wait == rpc_timeout {
                        "Remote lock RPC timed out: acquire"
                    } else {
                        "Lock acquisition timeout"
                    };
                    return Ok(LockResponse::failure(error, wait));
                }
            }

            let plan = self
                .plans
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or(AcquirePlan::Success { delay: Duration::ZERO });

            let response = match plan {
                AcquirePlan::Success { delay } => {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }

                    let lock_info = LockInfo {
                        id: request.lock_id.clone(),
                        resource: request.resource.clone(),
                        lock_type: request.lock_type,
                        status: crate::types::LockStatus::Acquired,
                        owner: request.owner.clone(),
                        acquired_at: std::time::SystemTime::now(),
                        expires_at: std::time::SystemTime::now() + request.ttl,
                        last_refreshed: std::time::SystemTime::now(),
                        metadata: request.metadata.clone(),
                        priority: request.priority,
                        wait_start_time: None,
                    };

                    self.active.lock().await.insert(request.lock_id.clone(), lock_info.clone());

                    Ok(LockResponse::success(lock_info, Duration::ZERO))
                }
                AcquirePlan::Failure { error, delay } => {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    Ok(LockResponse::failure(error, Duration::ZERO))
                }
                AcquirePlan::ClientError { message, delay } => {
                    if !delay.is_zero() {
                        tokio::time::sleep(delay).await;
                    }
                    Err(LockError::internal(message))
                }
            };
            self.completed_acquires.fetch_add(1, Ordering::SeqCst);
            response
        }

        async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
            let released = self.active.lock().await.remove(lock_id).is_some();
            if released && let Some(observer) = &self.release_observer {
                let _ = observer.send(());
            }
            Ok(released)
        }

        async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(false)
        }

        async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.release(lock_id).await
        }

        async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            Ok(self.active.lock().await.get(lock_id).cloned())
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            Ok(LockStats::default())
        }

        async fn close(&self) -> crate::Result<()> {
            Ok(())
        }

        async fn is_online(&self) -> bool {
            true
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    #[test]
    fn test_is_remote_lock_rpc_failure() {
        assert!(is_remote_lock_rpc_failure("Remote lock RPC failed: backend unreachable"));
        assert!(is_remote_lock_rpc_failure("remote lock rpc failed: temporary network issue"));
        assert!(is_remote_lock_rpc_failure("Remote lock RPC timed out: RPC timed out after 50ms"));
        assert!(!is_remote_lock_rpc_failure("Lock is already held"));
        assert!(!is_remote_lock_rpc_failure("acquired lock failed for other reason"));
    }

    #[test]
    fn only_backend_no_grant_responses_allow_same_round_retry() {
        assert!(is_definitive_lock_contention("Lock acquisition timeout"));
        assert!(is_definitive_lock_contention("Lock conflict: resource held by owner in Exclusive mode"));
        for error in [
            "Remote lock RPC timed out: Lock acquisition timeout",
            "Remote lock RPC failed: Lock conflict: resource held by owner in Exclusive mode",
            "Timeout { resource: bucket/object, timeout: 1s }",
            "permission denied",
            "unknown error",
        ] {
            assert!(
                !is_definitive_lock_contention(error),
                "ambiguous failure must not reuse a lock ID: {error}"
            );
        }
    }

    #[test]
    fn test_should_warn_lock_failure() {
        assert!(should_warn_lock_failure("Remote lock RPC failed: backend unreachable"));
        assert!(should_warn_lock_failure("permission denied"));
        assert!(should_warn_lock_failure("Unrecoverable quorum failure: 1/3 required"));
        assert!(!should_warn_lock_failure("Remote lock RPC timed out: RPC timed out after 50ms"));
        assert!(!should_warn_lock_failure("Lock acquisition timeout"));
    }

    #[tokio::test]
    async fn shared_lock_acquire_starts_quorum_plus_one_clients() {
        let seen_ids = (0..4).map(|_| Arc::new(Mutex::new(Vec::new()))).collect::<Vec<_>>();
        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success {
                    delay: Duration::from_millis(20),
                }],
                seen_ids[0].clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success {
                    delay: Duration::from_millis(20),
                }],
                seen_ids[1].clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success {
                    delay: Duration::from_millis(200),
                }],
                seen_ids[2].clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success { delay: Duration::ZERO }],
                seen_ids[3].clone(),
            )),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Shared, "owner")
            .with_acquire_timeout(Duration::from_secs(1));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("shared lock acquisition should not error")
            .expect("read quorum should be reached");

        assert_eq!(guard.entries.len(), 2, "read quorum should track exactly two acquired entries");
        assert_eq!(
            seen_ids[3].lock().unwrap().len(),
            0usize,
            "fourth client should stay unstarted while one hedge is pending"
        );
        drop(guard);
    }

    #[tokio::test]
    async fn shared_lock_acquire_replenishes_after_early_failure() {
        let seen_ids = (0..4).map(|_| Arc::new(Mutex::new(Vec::new()))).collect::<Vec<_>>();
        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Failure {
                    error: "lock already held",
                    delay: Duration::ZERO,
                }],
                seen_ids[0].clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success {
                    delay: Duration::from_millis(80),
                }],
                seen_ids[1].clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success {
                    delay: Duration::from_millis(120),
                }],
                seen_ids[2].clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success { delay: Duration::ZERO }],
                seen_ids[3].clone(),
            )),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Shared, "owner")
            .with_acquire_timeout(Duration::from_secs(1));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("shared lock acquisition should not error")
            .expect("read quorum should be reached after replenishing the failed slot");

        assert_eq!(guard.entries.len(), 2, "read quorum should be reached");
        assert_eq!(
            seen_ids[3].lock().unwrap().len(),
            1usize,
            "fourth client should be started after an early failure"
        );
        drop(guard);
    }

    #[tokio::test]
    async fn acquire_guard_returns_quorum_error_when_rpc_failures_make_quorum_impossible() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            ResponseClient::new(LockResponse::failure("Remote lock RPC failed: node unavailable", Duration::ZERO)).into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_millis(50))
                .into_client(),
            ResponseClient::new(LockResponse::failure("Remote lock RPC failed: connection refused", Duration::ZERO))
                .into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_millis(50))
                .into_client(),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(1));

        let result = lock.acquire_guard(&request).await;

        assert!(
            matches!(
                result,
                Err(LockError::QuorumNotReached {
                    required: 3,
                    achieved: 0
                })
            ),
            "unexpected result: {result:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn exclusive_retry_skips_unresponsive_anchor_without_skipping_quorum() {
        for (plan, expected_elapsed) in [
            (
                AcquirePlan::Failure {
                    error: "Remote lock RPC timed out: peer request breaker is open",
                    delay: Duration::ZERO,
                },
                Duration::ZERO,
            ),
            (
                AcquirePlan::Failure {
                    error: "Remote lock RPC timed out: transport deadline exceeded",
                    delay: Duration::ZERO,
                },
                Duration::ZERO,
            ),
            (
                AcquirePlan::Success {
                    delay: Duration::from_secs(3),
                },
                Duration::from_secs(1),
            ),
        ] {
            let anchor = Arc::new(SequencedClient::new(vec![plan], Arc::default()));
            let clients = std::iter::once(anchor.clone() as Arc<dyn LockClient>)
                .chain((0..3).map(|_| Arc::new(SequencedClient::new(Vec::new(), Arc::default())) as Arc<dyn LockClient>))
                .collect();
            let lock = DistributedLock::new("test".to_owned(), clients, 3);
            let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
                .with_acquire_timeout(Duration::from_secs(2));
            let started = tokio::time::Instant::now();

            let result = lock
                .acquire_lock_quorum_once(
                    &request,
                    LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout),
                    true,
                )
                .await
                .expect("the three remaining peers can form quorum");

            let LockAcquireQuorumResult::Granted(grants, _) = result else {
                panic!("the three remaining voters should form quorum");
            };
            assert_eq!(grants.len(), 3);
            assert_eq!(started.elapsed(), expected_elapsed);
            assert_eq!(anchor.requested_acquires.load(Ordering::SeqCst), 1);
            wait_for_acquisition_cleanup(&[anchor]).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn exclusive_retry_orders_votes_behind_the_first_reachable_anchor() {
        for error in [
            "Remote lock RPC failed: connection refused",
            "Remote lock RPC timed out: peer request breaker is open",
        ] {
            let offline = Arc::new(SequencedClient::new(
                vec![AcquirePlan::Failure {
                    error,
                    delay: Duration::ZERO,
                }],
                Arc::default(),
            ));
            let replacement = Arc::new(SequencedClient::new(
                vec![AcquirePlan::Success {
                    delay: Duration::from_millis(50),
                }],
                Arc::default(),
            ));
            let other_voters = Arc::new(Mutex::new(Vec::new()));
            let clients = vec![
                offline.clone() as Arc<dyn LockClient>,
                replacement.clone(),
                TimeoutRecordingClient::new(other_voters.clone()).into_client(),
                TimeoutRecordingClient::new(other_voters.clone()).into_client(),
            ];
            let lock = DistributedLock::new("ordered-anchor-fallback".to_owned(), clients, 3);
            let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
                .with_acquire_timeout(Duration::from_secs(1));
            let started = Instant::now();

            lock.acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(started + request.acquire_timeout), true)
                .await
                .expect("ordered fallback round should complete");

            assert_eq!(offline.requested_acquires.load(Ordering::SeqCst), 1);
            assert_eq!(replacement.requested_acquires.load(Ordering::SeqCst), 1);
            let other_voters = other_voters.lock().expect("record parallel voter dispatches");
            assert_eq!(other_voters.len(), 2);
            for (_, dispatched_at, _) in other_voters.iter() {
                assert_eq!(dispatched_at.duration_since(started), Duration::from_millis(50));
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn indispensable_replacement_anchor_keeps_retries_ordered() {
        let offline = ResponseClient::new(LockResponse::failure("Remote lock RPC failed: connection refused", Duration::ZERO))
            .into_client();
        let replacement = ResponseClient::new(LockResponse::failure("Lock acquisition timeout", Duration::ZERO)).into_client();
        let other_voters = Arc::new(Mutex::new(Vec::new()));
        let clients = vec![
            offline,
            replacement,
            TimeoutRecordingClient::new(other_voters.clone()).into_client(),
            TimeoutRecordingClient::new(other_voters.clone()).into_client(),
        ];
        let lock = DistributedLock::new("indispensable-anchor".to_owned(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(1));

        let failure = expect_quorum_failure(
            lock.acquire_lock_quorum_once(
                &request,
                LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout),
                true,
            )
            .await
            .expect("contended replacement must finish the ordered round"),
        );
        assert_matches!(failure.kind, LockAcquireFailureKind::RetryableContention);
        assert!(!failure.quorum_impossible);
        assert_eq!(failure.dispatched_vote_rpcs, 2);
        assert!(other_voters.lock().expect("record other voter calls").is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn exclusive_retry_avoids_fanout_after_definitive_anchor_contention() {
        for delay in [Duration::ZERO, Duration::from_millis(750)] {
            let anchor = Arc::new(SequencedClient::new(
                vec![AcquirePlan::Failure {
                    error: "Lock acquisition timeout",
                    delay,
                }],
                Arc::default(),
            ));
            let others: Vec<_> = (0..3)
                .map(|_| Arc::new(SequencedClient::new(Vec::new(), Arc::default())))
                .collect();
            let clients = std::iter::once(anchor as Arc<dyn LockClient>)
                .chain(others.iter().cloned().map(|client| client as Arc<dyn LockClient>))
                .collect();
            let lock = DistributedLock::new("test".to_owned(), clients, 3);
            let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
                .with_acquire_timeout(Duration::from_secs(2));

            let result = lock
                .acquire_lock_quorum_once(
                    &request,
                    LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout),
                    true,
                )
                .await
                .expect("the first voter can report definitive contention");

            let fallback_calls: usize = others
                .iter()
                .map(|client| client.requested_acquires.load(Ordering::SeqCst))
                .sum();
            assert_eq!(fallback_calls, 0, "anchor replied after {delay:?}");
            let failure = expect_quorum_failure(result);
            assert_matches!(failure.kind, LockAcquireFailureKind::AnchorContention);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn exclusive_retry_hedge_dispatches_the_remaining_quorum_with_the_remaining_budget() {
        let anchor = Arc::new(SequencedClient::new(
            vec![AcquirePlan::Success {
                delay: Duration::from_secs(3),
            }],
            Arc::default(),
        ));
        let seen_timeouts = Arc::new(Mutex::new(Vec::new()));
        let clients = std::iter::once(anchor as Arc<dyn LockClient>)
            .chain((0..3).map(|_| TimeoutRecordingClient::new(seen_timeouts.clone()).into_client()))
            .collect();
        let lock = DistributedLock::new("test".to_owned(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2));
        let started = tokio::time::Instant::now();

        let result = lock
            .acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout), true)
            .await
            .expect("the silent anchor must leave time for the remaining voters");

        expect_quorum_failure(result);
        let calls = seen_timeouts.lock().expect("record fallback voter waits");
        assert!(calls.len() >= 3);
        for (_, dispatched, wait) in &calls[..3] {
            assert_eq!(dispatched.duration_since(started), request.acquire_timeout / 2);
            assert!(*wait <= request.acquire_timeout.saturating_sub(dispatched.duration_since(started)));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn exclusive_retry_can_bypass_an_anchor_with_an_isolated_contender() {
        let anchor = Arc::new(SequencedClient::new(
            (0..16)
                .map(|_| AcquirePlan::Failure {
                    error: "Lock acquisition timeout",
                    delay: Duration::ZERO,
                })
                .collect(),
            Arc::default(),
        ));
        let clients = std::iter::once(anchor as Arc<dyn LockClient>)
            .chain((0..3).map(|_| {
                Arc::new(SequencedClient::new(
                    vec![AcquirePlan::Failure {
                        error: "Lock acquisition timeout",
                        delay: Duration::ZERO,
                    }],
                    Arc::default(),
                )) as Arc<dyn LockClient>
            }))
            .collect();
        let lock = DistributedLock::new("test".to_owned(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(4))
            .with_refresh_interval(Duration::ZERO);

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("the other three voters remain available")
            .expect("one contended voter must not control all later rounds");

        assert_eq!(guard.entries.len(), 3);
    }

    fn clients_with_initial_quorum_loss(retries: &[AcquirePlan]) -> Vec<Arc<dyn LockClient>> {
        (0..4)
            .map(|index| {
                let first = if index < 2 {
                    AcquirePlan::Success { delay: Duration::ZERO }
                } else {
                    AcquirePlan::Failure {
                        error: "Remote lock RPC failed: node unavailable",
                        delay: Duration::ZERO,
                    }
                };
                let mut plans = vec![first];
                plans.extend_from_slice(retries);
                Arc::new(SequencedClient::new(plans, Arc::new(Mutex::new(Vec::new())))) as Arc<dyn LockClient>
            })
            .collect()
    }

    fn canonical_voters(
        request: &LockRequest,
        plans: [AcquirePlan; 4],
        busy: [usize; 4],
    ) -> (DistributedLock, Vec<Arc<SequencedClient>>) {
        let voters = plans
            .into_iter()
            .zip(busy)
            .map(|(plan, backlog)| {
                let mut voter = SequencedClient::new(vec![plan], Arc::default());
                voter.busy_releases = (backlog > 0).then_some(backlog);
                Arc::new(voter)
            })
            .collect::<Vec<_>>();
        let mut clients: Vec<Arc<dyn LockClient>> = voters.iter().map(|peer| peer.clone() as Arc<dyn LockClient>).collect();
        let coordinator = super::fnv1a_64_coordinator_index("test", &request.resource, clients.len());
        clients.swap(0, coordinator);
        let lock = DistributedLock::new("test".to_owned(), clients, 3).with_canonical_coordinator(true);
        (lock, voters)
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_writer_defers_only_a_spare_busy_follower_with_time_to_recover() {
        let normal = LockRequest::new(ObjectKey::new("bucket", "exclusive"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_refresh_interval(Duration::ZERO);
        let ready = AcquirePlan::Success { delay: Duration::ZERO };
        let one_busy = [0, 0, 0, 16];
        for (request, contended, busy, defer) in [
            (&normal, false, [32, 0, 0, 16], true),
            (&normal, false, [32, 16, 17, 18], true),
            (&normal, false, [32, 0, 0, 0], false),
            (&normal, true, one_busy, false),
            (&normal.clone().with_acquire_timeout(Duration::from_millis(40)), false, one_busy, false),
            (&normal.clone().with_ttl(Duration::from_millis(40)), false, one_busy, false),
        ] {
            let (lock, voters) = canonical_voters(request, [ready; 4], busy);
            let guard = lock
                .acquire_guard_with_contended_hint(request, contended)
                .await
                .expect("healthy voters")
                .expect("write quorum");
            let dispatched = if defer { 3 } else { 4 };
            assert_eq!(guard.acquire_stats().vote_rpcs_dispatched, dispatched);
            assert_eq!(guard.entries.len(), 3);
            assert_eq!(voters[0].requested_acquires.load(Ordering::SeqCst), 1);
            drop(guard);
            wait_for_acquisition_cleanup(&voters[..usize::try_from(dispatched).expect("voter count")]).await;
            assert_eq!(voters[3].requested_acquires.load(Ordering::SeqCst), usize::from(!defer));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_writer_sends_a_needed_vote_immediately_and_hedges_a_late_vote() {
        let request = LockRequest::new(ObjectKey::new("bucket", "spare"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_refresh_interval(Duration::ZERO);
        let ready = AcquirePlan::Success { delay: Duration::ZERO };
        let failed = AcquirePlan::ClientError {
            message: "offline",
            delay: Duration::ZERO,
        };
        let stalled = AcquirePlan::Success {
            delay: Duration::from_millis(60),
        };
        for (peer, timed) in [(failed, false), (stalled, true)] {
            let (lock, voters) = canonical_voters(&request, [ready, ready, peer, ready], [0, 0, 0, 16]);
            let start = Instant::now();
            let guard = lock
                .acquire_guard(&request)
                .await
                .expect("one spare remains")
                .expect("write quorum");
            assert_eq!(start.elapsed() >= super::CANONICAL_SPARE_DELAY, timed);
            assert!(start.elapsed() < Duration::from_millis(60));
            assert_eq!(guard.acquire_stats().vote_rpcs_dispatched, 4);
            assert_eq!(guard.entries.len(), 3);
            assert_eq!(voters[3].active.lock().await.len(), 1);
            drop(guard);
            wait_for_acquisition_cleanup(&voters).await;
        }
        let (lock, voters) = canonical_voters(&request, [ready, ready, failed, failed], [0, 0, 0, 16]);
        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("transient failures")
            .expect("healthy retry");
        assert_eq!(guard.acquire_stats().attempts, 2);
        assert_eq!(guard.acquire_stats().vote_rpcs_dispatched, 8, "retry must fan out to every voter");
        drop(guard);
        wait_for_acquisition_cleanup(&voters).await;

        let (lock, voters) = canonical_voters(&request, [ready, ready, failed, failed], [0, 0, 0, 16]);
        let request = request.with_acquire_timeout(Duration::from_millis(150));
        for voter in &voters[2..] {
            voter.plans.lock().expect("keep both peers down").extend([failed; 32]);
        }
        let result = lock.acquire_guard(&request).await;
        assert!(
            matches!(result, Err(LockError::QuorumNotReached { required: 3, .. })),
            "unexpected result: {result:?}"
        );
        wait_for_acquisition_cleanup(&voters).await;
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_writer_cancellation_cleans_only_dispatched_votes_on_both_sides_of_the_timer() {
        let request = LockRequest::new(ObjectKey::new("bucket", "cancel-spare"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_refresh_interval(Duration::ZERO);
        let ready = AcquirePlan::Success { delay: Duration::ZERO };
        let stalled = AcquirePlan::Success {
            delay: Duration::from_millis(60),
        };
        let delay = super::CANONICAL_SPARE_DELAY;
        for (cancel_at, dispatched) in [(delay / 2, 3), (delay * 2, 4)] {
            let (lock, voters) = canonical_voters(&request, [ready, stalled, stalled, stalled], [0, 0, 0, 16]);
            tokio::time::timeout(cancel_at, lock.acquire_guard(&request))
                .await
                .expect_err("the caller cancels while waiting for followers");
            wait_for_acquisition_cleanup(&voters[..dispatched]).await;
            assert_eq!(voters[3].requested_acquires.load(Ordering::SeqCst), dispatched - 3);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_writer_distinguishes_expired_follower_retries_from_contention() {
        let slow = AcquirePlan::Success {
            delay: Duration::from_secs(1),
        };
        let contended = AcquirePlan::Failure {
            error: "Lock acquisition timeout",
            delay: Duration::ZERO,
        };
        for (retry, expires) in [(contended, false), (slow, true)] {
            let resource = ObjectKey::new("bucket", "retry");
            let mut clients = clients_with_initial_quorum_loss(&[retry; 32]);
            // Keep the coordinator available so both retries reach the follower phase.
            let coordinator = super::fnv1a_64_coordinator_index("test", &resource, clients.len());
            let seen = Arc::default();
            clients[0] = Arc::new(SequencedClient::new(Vec::new(), Arc::clone(&seen)));
            clients.swap(0, coordinator);
            let lock = DistributedLock::new("test".to_string(), clients, 3).with_canonical_coordinator(true);
            let request =
                LockRequest::new(resource, LockType::Exclusive, "owner").with_acquire_timeout(Duration::from_millis(100));

            let result = lock.acquire_guard(&request).await;

            assert!(seen.lock().expect("recorded coordinator requests").len() >= 2);
            if expires {
                assert!(
                    matches!(result, Err(LockError::QuorumNotReached { required: 3, .. })),
                    "an incomplete follower round must not hide the previous quorum failure: {result:?}"
                );
            } else {
                assert!(matches!(result, Ok(None)), "definitive contention must replace quorum loss: {result:?}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_preserves_quorum_failure_when_last_retry_times_out() {
        let clients = clients_with_initial_quorum_loss(&[AcquirePlan::Success {
            delay: Duration::from_secs(1),
        }]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(180));

        let result = lock.acquire_guard(&request).await;
        assert!(
            matches!(result, Err(LockError::QuorumNotReached { required: 3, .. })),
            "a late inconclusive retry must not hide an observed quorum failure: {result:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_preserves_quorum_failure_when_retry_backoff_fits_but_attempt_times_out() {
        let clients = clients_with_initial_quorum_loss(&[AcquirePlan::Success {
            delay: Duration::from_secs(1),
        }]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(500));

        let result = lock.acquire_guard(&request).await;
        assert!(
            matches!(result, Err(LockError::QuorumNotReached { required: 3, .. })),
            "an inconclusive final attempt must not hide an observed quorum failure: {result:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_recovers_quorum_with_shortened_retry() {
        let clients = clients_with_initial_quorum_loss(&[AcquirePlan::Success { delay: Duration::ZERO }]);
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(180));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("a retry should recover from quorum loss")
            .expect("a recovered quorum should acquire the lock");
        assert_eq!(guard.entries.len(), 3);
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_replaces_quorum_failure_with_later_contention() {
        let clients = clients_with_initial_quorum_loss(
            &[AcquirePlan::Failure {
                error: "Lock acquisition timeout",
                delay: Duration::ZERO,
            }; 64],
        );
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(180));

        let result = lock.acquire_guard(&request).await;
        assert!(matches!(result, Ok(None)), "later contention should replace the earlier quorum failure");
    }

    #[tokio::test]
    async fn acquire_guard_retries_rpc_timeouts_until_caller_timeout() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            ResponseClient::new(LockResponse::failure(
                "Remote lock RPC timed out: RPC timed out after 50ms",
                Duration::ZERO,
            ))
            .into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_millis(50))
                .into_client(),
            ResponseClient::new(LockResponse::failure(
                "Remote lock RPC timed out: RPC timed out after 50ms",
                Duration::ZERO,
            ))
            .into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_millis(50))
                .into_client(),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(900));

        let started = tokio::time::Instant::now();
        let result = lock.acquire_guard(&request).await;
        let elapsed = started.elapsed();

        assert_matches!(result, Ok(None));
        assert!(
            elapsed >= Duration::from_millis(250),
            "remote RPC timeouts should be retried within the caller timeout, got {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn acquire_guard_retries_remote_rpc_failures_that_temporarily_preclude_quorum() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Remote lock RPC failed: node unavailable",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Remote lock RPC failed: connection reset",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success { delay: Duration::ZERO },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success { delay: Duration::ZERO },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("transient remote RPC quorum gap should retry")
            .expect("second attempt should acquire quorum");

        assert!(guard.entries.len() >= 3, "retry should acquire quorum entries");
        drop(guard);
    }

    #[tokio::test]
    async fn acquire_guard_retries_client_errors_that_temporarily_preclude_quorum() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::ClientError {
                        message: "can not get client, err: temporary transport unavailable",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::ClientError {
                        message: "can not get client, err: connection pool busy",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success { delay: Duration::ZERO },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success { delay: Duration::ZERO },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("retryable client error quorum gap should retry")
            .expect("second attempt should acquire quorum");

        assert!(guard.entries.len() >= 3, "retry should acquire quorum entries");
        drop(guard);
    }

    #[tokio::test]
    async fn acquire_guard_returns_timeout_when_zero_locks_make_quorum_impossible_for_attempt() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO)).into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO)).into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_secs(1))
                .into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_secs(1))
                .into_client(),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(120));

        let started = tokio::time::Instant::now();
        let result = lock.acquire_guard(&request).await;

        assert_matches!(result, Ok(None));
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "acquire should fail this attempt before waiting for delayed impossible-quorum tasks"
        );
    }

    #[tokio::test]
    async fn acquire_guard_retries_attempt_timeout_when_hard_failure_does_not_preclude_quorum() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Remote lock RPC failed: node unavailable",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success {
                        delay: Duration::from_millis(1200),
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success {
                        delay: Duration::from_millis(1200),
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success {
                        delay: Duration::from_millis(1200),
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                Arc::new(Mutex::new(Vec::new())),
            )),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("attempt timeout with possible quorum should retry")
            .expect("second attempt should acquire quorum");

        assert_eq!(guard.entries.len(), 3);
        drop(guard);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_caller_deadline_skips_the_next_round() {
        let client = Arc::new(SequencedClient::new(Vec::new(), Arc::default()));
        let lock = DistributedLock::new("test".to_owned(), vec![client.clone()], 1);
        let request = LockRequest::new(ObjectKey::new("bucket", "expired"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(1));
        let deadline = Instant::now() + request.acquire_timeout;
        tokio::time::advance(request.acquire_timeout).await;

        let failure = expect_quorum_failure(
            lock.acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(deadline), false)
                .await
                .expect("expired round should finish without a peer request"),
        );
        assert!(failure.attempt_timed_out);
        assert_eq!(failure.achieved, 0);
        assert_eq!(client.requested_acquires.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn expired_scheduled_vote_reports_the_deadline_without_contacting_the_peer() {
        let client = Arc::new(SequencedClient::new(Vec::new(), Arc::default()));
        let lock = DistributedLock::new("test".to_owned(), vec![client.clone()], 1);
        let request = LockRequest::new(ObjectKey::new("bucket", "expired-vote"), LockType::Exclusive, "owner");
        let mut pending = tokio::task::JoinSet::new();
        let mut dispatched_vote_rpcs = 0;
        let remaining = Duration::from_secs(1);
        let deadline = Instant::now() + remaining;
        lock.spawn_lock_request(
            &mut pending,
            &request,
            0,
            LockRuntime::from_tokio_instant(deadline),
            &mut dispatched_vote_rpcs,
        );
        tokio::time::advance(remaining).await;

        assert_matches!(pending.join_next().await, Some(Ok(None)));
        assert_eq!(client.requested_acquires.load(Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_quorum_timeout_reports_and_releases_partial_grants() {
        let clients = (0..4)
            .map(|index| {
                Arc::new(SequencedClient::new(
                    vec![AcquirePlan::Success {
                        delay: if index == 0 { Duration::ZERO } else { Duration::from_secs(2) },
                    }],
                    Arc::new(Mutex::new(Vec::new())),
                ))
            })
            .collect::<Vec<_>>();
        let lock = DistributedLock::new(
            "partial-grants".to_string(),
            clients.iter().map(|client| client.clone() as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "partial-grants"), LockType::Shared, "owner")
            .with_acquire_timeout(Duration::from_secs(1));
        let result = lock
            .acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout), false)
            .await
            .expect("partial quorum should return a timeout response");
        let failure = expect_quorum_failure(result);
        assert!(failure.attempt_timed_out);
        assert_matches!(failure.kind, LockAcquireFailureKind::RetryableContention);
        assert_eq!(failure.achieved, 1, "report the confirmed grant in timeout diagnostics");
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[tokio::test]
    async fn acquire_quorum_timeout_preserves_non_retryable_failure() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            ResponseClient::new(LockResponse::failure("permission denied", Duration::ZERO)).into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_secs(1))
                .into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                .with_delay(Duration::from_secs(1))
                .into_client(),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 2);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(120));

        let failure = expect_quorum_failure(lock.acquire_lock_quorum_with_retry(&request, false).await.unwrap());

        assert_matches!(failure.kind, LockAcquireFailureKind::NonRetryable);
        assert!(failure.error.contains("permission denied"), "unexpected error: {}", failure.error);
    }

    #[tokio::test]
    async fn acquire_guard_retries_transient_timeout_before_quorum() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            ResponseClient::new(LockResponse::failure(
                "Timeout { resource: \"bucket/object-flaky-acquire@latest\", timeout: 1s }",
                Duration::ZERO,
            ))
            .into_client(),
            ResponseClient::new(LockResponse::failure(
                "Timeout { resource: \"bucket/object-flaky-acquire@latest\", timeout: 1s }",
                Duration::ZERO,
            ))
            .into_client(),
            ResponseClient::new(LockResponse::failure(
                "Timeout { resource: \"bucket/object-flaky-acquire@latest\", timeout: 1s }",
                Duration::ZERO,
            ))
            .into_client(),
            ResponseClient::new(LockResponse::failure(
                "Timeout { resource: \"bucket/object-flaky-acquire@latest\", timeout: 1s }",
                Duration::ZERO,
            ))
            .into_client(),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(900));

        let started = tokio::time::Instant::now();
        let result = lock.acquire_guard(&request).await;
        let elapsed = started.elapsed();

        assert_matches!(result, Ok(None));
        assert!(
            elapsed >= Duration::from_millis(250),
            "expected at least one retry attempt for transient timeout, got {elapsed:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_bounds_peer_contention_wait() {
        for lock_type in [LockType::Exclusive, LockType::Shared] {
            let seen_timeouts = Arc::new(Mutex::new(Vec::new()));
            let clients: Vec<Arc<dyn LockClient>> = (0..4)
                .map(|_| TimeoutRecordingClient::new(seen_timeouts.clone()).into_client())
                .collect();
            let lock = DistributedLock::new("test".to_string(), clients, 3);
            let request = LockRequest::new(ObjectKey::new("bucket", "object"), lock_type, "owner")
                .with_acquire_timeout(Duration::from_secs(5));
            let started = tokio::time::Instant::now();

            let result = lock.acquire_guard(&request).await;

            assert_matches!(result, Ok(None));
            assert_eq!(started.elapsed(), request.acquire_timeout, "contention must respect the caller deadline");
            let seen_timeouts = seen_timeouts.lock().expect("observed peer contention waits");
            assert!(!seen_timeouts.is_empty(), "expected lock clients to observe acquire timeouts");
            let first_round_id = &seen_timeouts[0].0;
            for (id, dispatched, timeout) in seen_timeouts.iter() {
                let limit = if lock_type == LockType::Exclusive {
                    if id != first_round_id {
                        LOCK_PEER_WRITER_RETRY_TIMEOUT
                    } else {
                        LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT
                    }
                } else {
                    LOCK_PEER_ACQUIRE_TIMEOUT
                };
                assert!(*timeout <= limit, "{lock_type:?} peer wait must respect its round limit");
                let remaining = request.acquire_timeout.saturating_sub(dispatched.duration_since(started));
                assert!(*timeout <= remaining, "a peer wait must fit the caller's remaining budget");
            }
            let expected_first_limit = if lock_type == LockType::Exclusive {
                LOCK_PEER_EXCLUSIVE_PROBE_TIMEOUT
            } else {
                LOCK_PEER_ACQUIRE_TIMEOUT
            };
            assert_eq!(seen_timeouts[0].2, expected_first_limit, "the first probe must retain its limit");
            if lock_type == LockType::Exclusive {
                assert!(
                    seen_timeouts
                        .iter()
                        .any(|(_, _, timeout)| *timeout == LOCK_PEER_WRITER_RETRY_TIMEOUT),
                    "a contended writer must receive the longer retry wait"
                );
            }
        }
    }

    async fn wait_for_acquisition_cleanup(clients: &[Arc<SequencedClient>]) {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let mut cleaned = true;
                for client in clients {
                    let requested = client.requested_acquires.load(Ordering::SeqCst);
                    cleaned &= requested >= 1
                        && client.completed_acquires.load(Ordering::SeqCst) == requested
                        && client.active.lock().await.is_empty();
                }
                if cleaned {
                    break;
                }
                tokio::time::advance(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("every completed and late grant must be cleaned up");
    }

    fn contention_retry_clients(error: &'static str, failures: usize, retry_delay: Duration) -> Vec<Arc<SequencedClient>> {
        (0..4)
            .map(|idx| {
                let plans = match idx {
                    2 => {
                        let mut plans = vec![
                            AcquirePlan::Failure {
                                error,
                                delay: Duration::ZERO
                            };
                            failures
                        ];
                        plans.push(AcquirePlan::Success { delay: retry_delay });
                        plans
                    }
                    3 => vec![AcquirePlan::Success {
                        delay: Duration::from_secs(3),
                    }],
                    _ => vec![AcquirePlan::Success { delay: Duration::ZERO }],
                };
                Arc::new(SequencedClient::new(plans, Arc::new(Mutex::new(Vec::new()))))
            })
            .collect()
    }

    #[tokio::test(start_paused = true)]
    async fn contended_voter_retries_without_discarding_grants_or_pending_peer() {
        for error in [
            "Lock acquisition timeout",
            "Lock conflict: resource held by owner in Exclusive mode",
        ] {
            let clients = contention_retry_clients(error, 1, Duration::ZERO);
            let lock = DistributedLock::new(
                "contention-with-silent-peer".to_string(),
                clients.iter().cloned().map(|client| client as Arc<dyn LockClient>).collect(),
                3,
            );
            let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
                .with_acquire_timeout(Duration::from_secs(2))
                .with_refresh_interval(Duration::ZERO);
            let started = Instant::now();
            let guard = lock
                .acquire_guard(&request)
                .await
                .expect("acquisition result")
                .expect("healthy voter retries");
            assert_eq!(started.elapsed(), LOCK_ACQUIRE_RETRY_INITIAL_BACKOFF);
            assert_eq!(guard.entries.len(), 3, "each voter can contribute at most one grant");
            let round_id = &guard.entries[0].lock_id;
            for (idx, client) in clients.iter().enumerate() {
                assert_eq!(client.requested_acquires.load(Ordering::SeqCst), if idx == 2 { 2 } else { 1 });
                assert!(client.seen_ids.lock().expect("observed IDs").iter().all(|id| id == round_id));
            }
            drop(guard);
            wait_for_acquisition_cleanup(&clients).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn ambiguous_voter_failure_never_retries_with_the_same_id() {
        for error in ["Remote lock RPC timed out: RPC timed out after 1s", "unknown error"] {
            let clients = contention_retry_clients(error, 1, Duration::ZERO);
            let lock = DistributedLock::new(
                "ambiguous-voter-failure".to_string(),
                clients.iter().cloned().map(|client| client as Arc<dyn LockClient>).collect(),
                3,
            );
            let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
                .with_acquire_timeout(Duration::from_secs(2));
            let result = lock
                .acquire_lock_quorum_once(
                    &request,
                    LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout),
                    false,
                )
                .await
                .expect("round result");
            let failure = expect_quorum_failure(result);
            assert!(failure.attempt_timed_out);
            assert_eq!(clients[2].requested_acquires.load(Ordering::SeqCst), 1);
            wait_for_acquisition_cleanup(&clients).await;
        }
    }

    #[tokio::test(start_paused = true)]
    async fn permanent_contention_retries_are_bounded_by_backoff_and_deadline() {
        let clients = contention_retry_clients("Lock acquisition timeout", 16, Duration::ZERO);
        let lock = DistributedLock::new(
            "bounded-voter-retries".to_string(),
            clients.iter().cloned().map(|client| client as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2));
        let started = Instant::now();
        let result = lock
            .acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout), false)
            .await
            .expect("round result");
        let failure = expect_quorum_failure(result);
        assert!(failure.attempt_timed_out);
        assert_eq!(started.elapsed(), request.acquire_timeout);
        assert_eq!(failure.achieved, 2, "retries must not duplicate existing votes");
        assert_eq!(clients[2].requested_acquires.load(Ordering::SeqCst), 4, "250ms, 500ms, 750ms backoffs");
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[tokio::test(start_paused = true)]
    async fn impossible_round_releases_partial_cohort_without_waiting_for_retries() {
        let clients = (0..4)
            .map(|idx| {
                Arc::new(SequencedClient::new(
                    vec![if idx < 2 {
                        AcquirePlan::Success { delay: Duration::ZERO }
                    } else {
                        AcquirePlan::Failure {
                            error: "Lock acquisition timeout",
                            delay: Duration::ZERO,
                        }
                    }],
                    Arc::new(Mutex::new(Vec::new())),
                ))
            })
            .collect::<Vec<_>>();
        let lock = DistributedLock::new(
            "split-exclusive-cohort".to_string(),
            clients.iter().cloned().map(|client| client as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2));
        let started = Instant::now();
        let result = lock
            .acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout), false)
            .await
            .expect("round result");
        let failure = expect_quorum_failure(result);
        assert!(
            !failure.attempt_timed_out,
            "a split minority must yield instead of retaining grants until the deadline"
        );
        assert_eq!(started.elapsed(), Duration::ZERO);
        assert!(
            clients
                .iter()
                .all(|client| client.requested_acquires.load(Ordering::SeqCst) == 1)
        );
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[tokio::test(start_paused = true)]
    async fn timed_out_contention_retry_releases_its_late_grant() {
        let clients = contention_retry_clients("Lock acquisition timeout", 1, Duration::from_secs(2));
        let lock = DistributedLock::new(
            "late-retry-cleanup".to_string(),
            clients.iter().cloned().map(|client| client as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(1));
        let result = lock
            .acquire_lock_quorum_once(&request, LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout), false)
            .await
            .expect("round result");
        let failure = expect_quorum_failure(result);
        assert!(failure.attempt_timed_out);
        assert_eq!(clients[2].requested_acquires.load(Ordering::SeqCst), 2);
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_keeps_slow_responses_in_the_same_quorum_round() {
        for lock_type in [LockType::Shared, LockType::Exclusive] {
            for delay in [Duration::from_millis(1200), Duration::from_millis(2500)] {
                let seen_ids = Arc::new(Mutex::new(Vec::new()));
                let clients = (0..4)
                    .map(|index| {
                        Arc::new(SequencedClient::new(
                            vec![
                                AcquirePlan::Success {
                                    delay: if index == 0 { Duration::ZERO } else { delay }
                                };
                                8
                            ],
                            seen_ids.clone(),
                        ))
                    })
                    .collect::<Vec<_>>();
                let lock = DistributedLock::new(
                    "slow-responses".to_string(),
                    clients.iter().map(|client| client.clone() as Arc<dyn LockClient>).collect(),
                    3,
                );
                let request = LockRequest::new(ObjectKey::new("bucket", "slow-responses"), lock_type, "owner")
                    .with_acquire_timeout(Duration::from_secs(5));
                let started = tokio::time::Instant::now();
                let guard = lock
                    .acquire_guard(&request)
                    .await
                    .expect("healthy delayed peers must not produce a quorum error")
                    .expect("slow responses must count toward the original quorum round");
                assert_eq!(guard.entries.len(), lock.required_quorum(lock_type));
                assert!(
                    started.elapsed() < Duration::from_secs(3),
                    "the first healthy round must finish within its latency"
                );
                let ids = seen_ids.lock().expect("recorded acquisition identities").clone();
                assert!(ids.len() >= 3, "quorum and spare voters must be contacted");
                assert!(
                    ids.iter().all(|id| id == &ids[0]),
                    "slow replies must not cause a fresh acquisition identity"
                );
                drop(guard);
                wait_for_acquisition_cleanup(&clients).await;
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_bounds_slow_quorum_wait_and_cleans_late_grants() {
        let clients = (0..4)
            .map(|index| {
                Arc::new(SequencedClient::new(
                    vec![AcquirePlan::Success {
                        delay: if index == 0 { Duration::ZERO } else { Duration::from_secs(6) },
                    }],
                    Arc::new(Mutex::new(Vec::new())),
                ))
            })
            .collect::<Vec<_>>();
        let lock = DistributedLock::new(
            "late-responses".to_string(),
            clients.iter().map(|client| client.clone() as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "late-responses"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(5));
        let started = tokio::time::Instant::now();
        assert!(
            lock.acquire_guard(&request)
                .await
                .expect("deadline is a retryable timeout")
                .is_none()
        );
        assert_eq!(
            started.elapsed(),
            Duration::from_secs(5),
            "pending peers must not extend the caller's budget"
        );
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_quorum_rejects_ready_final_vote_after_deadline() {
        use futures::poll;
        use std::task::Poll;

        let clients = (0..3)
            .map(|index| {
                Arc::new(SequencedClient::new(
                    vec![AcquirePlan::Success {
                        delay: if index == 0 { Duration::ZERO } else { Duration::from_secs(5) },
                    }],
                    Arc::new(Mutex::new(Vec::new())),
                ))
            })
            .collect::<Vec<_>>();
        let lock = DistributedLock::new(
            "ready-after-deadline".to_string(),
            clients.iter().map(|client| client.clone() as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "ready-after-deadline"), LockType::Shared, "owner")
            .with_acquire_timeout(Duration::from_secs(5));
        let mut attempt = Box::pin(tokio::task::unconstrained(lock.acquire_lock_quorum_once(
            &request,
            LockRuntime::from_tokio_instant(Instant::now() + request.acquire_timeout),
            false,
        )));
        assert!(matches!(poll!(&mut attempt), Poll::Pending));
        tokio::time::timeout(Duration::from_secs(1), async {
            while clients
                .iter()
                .any(|client| client.requested_acquires.load(Ordering::SeqCst) == 0)
                || clients[0].completed_acquires.load(Ordering::SeqCst) == 0
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("initial voters must start before delaying the coordinator");
        // Consume the first vote, then leave the coordinator inside its
        // timeout-wrapped join while the remaining responses become ready.
        assert!(matches!(poll!(&mut attempt), Poll::Pending));
        tokio::time::advance(Duration::from_secs(6)).await;
        tokio::time::timeout(Duration::from_secs(1), async {
            while clients
                .iter()
                .any(|client| client.completed_acquires.load(Ordering::SeqCst) == 0)
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("late votes must be queued before the coordinator resumes");
        let result = attempt.await.expect("an expired round should return a response");
        let failure = expect_quorum_failure(result);
        assert!(failure.attempt_timed_out, "ready join results must respect the expired caller budget");
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_rejects_quorum_after_grant_leases_expire() {
        let clients = (0..4)
            .map(|_| {
                Arc::new(SequencedClient::new(
                    vec![
                        AcquirePlan::Success {
                            delay: Duration::from_millis(1200)
                        };
                        8
                    ],
                    Arc::new(Mutex::new(Vec::new())),
                ))
            })
            .collect::<Vec<_>>();
        let lock = DistributedLock::new(
            "expired-responses".to_string(),
            clients.iter().map(|client| client.clone() as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "expired-responses"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(3))
            .with_ttl(Duration::from_secs(1));
        assert!(
            lock.acquire_guard(&request)
                .await
                .expect("expired grants may retry within the budget")
                .is_none()
        );
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[tokio::test(start_paused = true)]
    async fn cancelling_acquisition_cleans_confirmed_and_pending_grants() {
        let clients = (0..4)
            .map(|index| {
                Arc::new(SequencedClient::new(
                    vec![AcquirePlan::Success {
                        delay: if index == 0 {
                            Duration::ZERO
                        } else {
                            Duration::from_millis(1200)
                        },
                    }],
                    Arc::new(Mutex::new(Vec::new())),
                ))
            })
            .collect::<Vec<_>>();
        let lock = DistributedLock::new(
            "cancelled-acquisition".to_string(),
            clients.iter().map(|client| client.clone() as Arc<dyn LockClient>).collect(),
            3,
        );
        let request = LockRequest::new(ObjectKey::new("bucket", "cancelled-acquisition"), LockType::Shared, "owner")
            .with_acquire_timeout(Duration::from_secs(5));
        let task = tokio::spawn(async move { lock.acquire_guard(&request).await });
        tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if !clients[0].active.lock().await.is_empty()
                    && clients
                        .iter()
                        .all(|client| client.requested_acquires.load(Ordering::SeqCst) >= 1)
                {
                    break;
                }
                tokio::time::advance(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("one grant and pending voters must exist before cancellation");
        task.abort();
        assert!(task.await.expect_err("the caller must be cancelled").is_cancelled());
        wait_for_acquisition_cleanup(&clients).await;
    }

    #[test]
    fn pending_cleanup_runs_outside_the_callers_runtime() {
        let (released, observed) = std::sync::mpsc::channel();
        let mut client =
            SequencedClient::new(vec![AcquirePlan::Success { delay: Duration::ZERO }], Arc::new(Mutex::new(Vec::new())));
        client.release_observer = Some(released);
        let client = Arc::new(client);
        let request = LockRequest::new(ObjectKey::new("bucket", "outside-runtime"), LockType::Exclusive, "owner");
        let fallback_id = request.lock_id.clone();
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        let pending = runtime.block_on(async {
            let task_client = client.clone();
            let mut pending = tokio::task::JoinSet::new();
            pending.spawn(async move { Some((0, task_client.acquire_lock(&request).await)) });
            while client.completed_acquires.load(Ordering::SeqCst) == 0 {
                tokio::task::yield_now().await;
            }
            pending
        });
        drop(runtime);
        DistributedLock::spawn_pending_cleanup(
            pending,
            vec![client as Arc<dyn LockClient>].into(),
            fallback_id,
            "test_pending_cleanup_without_runtime",
        );
        observed
            .recv_timeout(Duration::from_secs(5))
            .expect("an unobserved grant must release even outside the caller runtime");
    }

    #[tokio::test]
    async fn acquire_guard_enforces_attempt_timeout_when_clients_ignore_budget() {
        let clients: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| {
                ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO))
                    .with_delay(Duration::from_secs(5))
                    .into_client()
            })
            .collect();
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(200));

        let result = tokio::time::timeout(Duration::from_millis(800), lock.acquire_guard(&request)).await;

        assert_matches!(result, Ok(Ok(None)));
    }

    #[tokio::test]
    async fn acquire_guard_retries_partial_quorum_after_rollback() {
        let seen_ids = Arc::new(Mutex::new(Vec::new()));
        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Success { delay: Duration::ZERO },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                seen_ids.clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Lock acquisition timeout",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                seen_ids.clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Lock acquisition timeout",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                seen_ids.clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Lock acquisition timeout",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                seen_ids.clone(),
            )),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("partial quorum retry should not fail")
            .expect("second attempt should reach quorum");

        let unique_id_count = seen_ids
            .lock()
            .unwrap()
            .iter()
            .fold(Vec::<String>::new(), |mut uuids, lock_id| {
                if !uuids.iter().any(|uuid| uuid == &lock_id.uuid) {
                    uuids.push(lock_id.uuid.clone());
                }
                uuids
            })
            .len();

        assert!(unique_id_count >= 2, "partial quorum should retry with a fresh lock id");
        drop(guard);
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_returns_timeout_when_quorum_remains_contended() {
        let clients: Vec<Arc<dyn LockClient>> = vec![
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO)).into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO)).into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO)).into_client(),
            ResponseClient::new(LockResponse::failure("lock already held", Duration::ZERO)).into_client(),
        ];
        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(120));

        let result = tokio::time::timeout(Duration::from_secs(1), lock.acquire_guard(&request)).await;

        assert_matches!(result, Ok(Ok(None)));
    }

    #[tokio::test]
    async fn acquire_guard_uses_fresh_lock_ids_across_retry_attempts() {
        let seen_ids = Arc::new(Mutex::new(Vec::new()));
        let delayed_success_a = Arc::new(SequencedClient::new(
            vec![
                AcquirePlan::Success {
                    delay: Duration::from_millis(400),
                },
                AcquirePlan::Success { delay: Duration::ZERO },
            ],
            seen_ids.clone(),
        ));
        let delayed_success_b = Arc::new(SequencedClient::new(
            vec![
                AcquirePlan::Success {
                    delay: Duration::from_millis(400),
                },
                AcquirePlan::Success { delay: Duration::ZERO },
            ],
            seen_ids.clone(),
        ));

        let clients: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Lock acquisition timeout",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                seen_ids.clone(),
            )),
            Arc::new(SequencedClient::new(
                vec![
                    AcquirePlan::Failure {
                        error: "Lock acquisition timeout",
                        delay: Duration::ZERO,
                    },
                    AcquirePlan::Success { delay: Duration::ZERO },
                ],
                seen_ids.clone(),
            )),
            delayed_success_a.clone(),
            delayed_success_b.clone(),
        ];

        let lock = DistributedLock::new("test".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_secs(2))
            .with_refresh_interval(Duration::ZERO);

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("retry path should not fail")
            .expect("second attempt should reach quorum");

        tokio::time::sleep(Duration::from_millis(700)).await;

        let mut unique_ids = Vec::new();
        for lock_id in seen_ids.lock().unwrap().iter() {
            if unique_ids.iter().all(|id: &LockId| id.uuid != lock_id.uuid) {
                unique_ids.push(lock_id.clone());
            }
        }

        assert!(
            unique_ids.len() >= 2,
            "expected retry attempts to use distinct lock ids, saw {unique_ids:?}"
        );

        let retry_lock_ids = unique_ids.iter().skip(1).cloned().collect::<Vec<_>>();
        assert!(
            !retry_lock_ids.is_empty(),
            "expected at least one retry-attempt lock id, saw {unique_ids:?}"
        );

        let delayed_a_active = delayed_success_a.active.lock().await;
        let delayed_b_active = delayed_success_b.active.lock().await;
        let remaining_delayed_lock_ids = delayed_a_active
            .keys()
            .chain(delayed_b_active.keys())
            .cloned()
            .collect::<Vec<_>>();

        assert!(
            remaining_delayed_lock_ids.len() == 1,
            "exactly one delayed client lock should remain held by the retry guard after late cleanup"
        );
        assert!(
            retry_lock_ids
                .iter()
                .any(|retry_lock_id| retry_lock_id.uuid == remaining_delayed_lock_ids[0].uuid),
            "late cleanup must not leave only a first-attempt delayed lock active"
        );
        drop(delayed_b_active);
        drop(delayed_a_active);

        drop(guard);
    }

    #[test]
    fn batch_peer_diagnostics_preserves_response_failure_and_missing_counts() {
        let success = LockResponse {
            success: true,
            lock_info: None,
            error: None,
            wait_time: Duration::ZERO,
            position_in_queue: None,
            cache_fence_stamp: None,
        };
        let responses = Ok(vec![
            success.clone(),
            LockResponse::failure("Remote lock RPC timed out", Duration::ZERO),
            success,
        ]);
        assert_eq!(
            BatchLockPeerDiagnostics::from_response(2, 4, &responses, Duration::from_millis(17)),
            BatchLockPeerDiagnostics {
                peer_index: 2,
                granted_keys: 2,
                retryable_no_grant_keys: 0,
                terminal_no_grant_keys: 0,
                ambiguous_keys: 0,
                failed_response_keys: 1,
                missing_response_keys: 1,
                call_failed_keys: 0,
                extra_responses: 0,
                call_error_kind: None,
                elapsed_ms: 17,
            },
            "failed legacy responses and missing entries must remain distinct without guessing their cause"
        );
        let extra = BatchLockPeerDiagnostics::from_response(0, 1, &responses, Duration::ZERO);
        assert_eq!(extra.granted_keys, 1, "out-of-range responses cannot add valid grant votes");
        assert_eq!(extra.failed_response_keys, 0);
        assert_eq!(extra.missing_response_keys, 0);
        assert_eq!(extra.extra_responses, 2, "extra peer entries must remain visible");
    }

    #[test]
    fn batch_peer_diagnostics_counts_all_keys_for_a_typed_call_failure() {
        for (error, expected_kind) in [
            (LockError::timeout("peer", Duration::from_secs(3)), "timeout"),
            (LockError::internal("Remote lock RPC timed out"), "internal"),
            (LockError::permission_denied("request rejected"), "permission_denied"),
        ] {
            assert_eq!(
                BatchLockPeerDiagnostics::from_response(1, 1000, &Err(error), Duration::from_secs(3)),
                BatchLockPeerDiagnostics {
                    peer_index: 1,
                    granted_keys: 0,
                    retryable_no_grant_keys: 0,
                    terminal_no_grant_keys: 0,
                    ambiguous_keys: 0,
                    failed_response_keys: 0,
                    missing_response_keys: 0,
                    call_failed_keys: 1000,
                    extra_responses: 0,
                    call_error_kind: Some(expected_kind),
                    elapsed_ms: 3000,
                },
                "one failed peer call affects every requested key, and only its typed variant identifies the cause"
            );
        }
    }

    /// Per-object scripted client: grants only the named objects and records
    /// every released lock's resource.
    #[derive(Debug)]
    struct ScriptedBatchClient {
        grants: Vec<String>,
        releases: Arc<Mutex<Vec<String>>>,
    }

    impl ScriptedBatchClient {
        fn build(grants: &[&str]) -> (Arc<dyn LockClient>, Arc<Mutex<Vec<String>>>) {
            let releases = Arc::new(Mutex::new(Vec::new()));
            let client = Arc::new(Self {
                grants: grants.iter().map(|object| (*object).to_string()).collect(),
                releases: Arc::clone(&releases),
            }) as Arc<dyn LockClient>;
            (client, releases)
        }
    }

    #[async_trait::async_trait]
    impl LockClient for ScriptedBatchClient {
        async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
            if self.grants.iter().any(|object| object == request.resource.object.as_ref()) {
                let info = LockInfo {
                    id: request.lock_id.clone(),
                    resource: request.resource.clone(),
                    lock_type: request.lock_type,
                    status: crate::types::LockStatus::Acquired,
                    owner: request.owner.clone(),
                    acquired_at: std::time::SystemTime::now(),
                    expires_at: std::time::SystemTime::now() + request.ttl,
                    last_refreshed: std::time::SystemTime::now(),
                    metadata: request.metadata.clone(),
                    priority: request.priority,
                    wait_start_time: None,
                };
                Ok(LockResponse::success(info, Duration::ZERO))
            } else {
                Ok(LockResponse::failure("denied by test script", Duration::ZERO))
            }
        }

        async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.releases
                .lock()
                .expect("release log")
                .push(lock_id.resource.object.to_string());
            Ok(true)
        }

        async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
            Ok(true)
        }

        async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.release(lock_id).await
        }

        async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            Ok(None)
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            Ok(LockStats::default())
        }

        async fn close(&self) -> crate::Result<()> {
            Ok(())
        }

        async fn is_online(&self) -> bool {
            true
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    /// A batch key granted by fewer than quorum clients fails alone, and its
    /// partial grants are released synchronously before the call returns
    /// (PR9155 review coverage for the distributed rollback path).
    #[tokio::test]
    async fn acquire_guard_batch_releases_partial_grants_below_quorum() {
        let (c0, c0_releases) = ScriptedBatchClient::build(&["kept", "lost"]);
        let (c1, _c1_releases) = ScriptedBatchClient::build(&["kept"]);
        let (c2, _c2_releases) = ScriptedBatchClient::build(&[]);
        let lock = DistributedLock::new("batch-test".to_string(), vec![c0, c1, c2], 2);

        let resources = vec![ObjectKey::new("bucket", "kept"), ObjectKey::new("bucket", "lost")];
        let results = lock
            .acquire_guard_batch(&resources, "owner", Duration::from_millis(200), Duration::from_secs(30))
            .await;

        assert!(results[0].is_ok(), "kept reached quorum: {:?}", results[0].as_ref().err());
        let error = results[1].as_ref().expect_err("lost must fail below quorum");
        assert!(
            matches!(
                error,
                LockError::QuorumNotReached {
                    required: 2,
                    achieved: 1
                }
            ),
            "lost must report its partial vote: {error:?}"
        );
        // Exactly the orphaned grant is released before the call returns,
        // while "kept" stays held by its live guard.
        assert_eq!(
            c0_releases.lock().expect("release log").clone(),
            vec!["lost".to_string()],
            "only the below-quorum key's partial grant is released synchronously"
        );
        drop(results);
    }

    #[tokio::test]
    async fn exclusive_retry_fans_out_to_remaining_voters_when_anchor_times_out_or_breaker_opens() {
        #[derive(Debug)]
        struct FixedResponseClient {
            calls: Arc<std::sync::atomic::AtomicUsize>,
            response: LockResponse,
        }

        #[async_trait::async_trait]
        impl LockClient for FixedResponseClient {
            async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
                self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if self.response.success {
                    Ok(LockResponse::success(
                        LockInfo {
                            id: request.lock_id.clone(),
                            resource: request.resource.clone(),
                            lock_type: request.lock_type,
                            status: crate::LockStatus::Acquired,
                            owner: request.owner.clone(),
                            acquired_at: std::time::SystemTime::now(),
                            expires_at: std::time::SystemTime::now() + request.ttl,
                            last_refreshed: std::time::SystemTime::now(),
                            metadata: request.metadata.clone(),
                            priority: request.priority,
                            wait_start_time: None,
                        },
                        Duration::ZERO,
                    ))
                } else {
                    Ok(self.response.clone())
                }
            }

            async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(true)
            }

            async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(true)
            }

            async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(true)
            }

            async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
                Ok(None)
            }

            async fn get_stats(&self) -> crate::Result<LockStats> {
                Ok(LockStats::default())
            }

            async fn close(&self) -> crate::Result<()> {
                Ok(())
            }

            async fn is_online(&self) -> bool {
                true
            }

            async fn is_local(&self) -> bool {
                false
            }
        }

        for anchor_error in [
            "RPC request backoff active for lock on http://127.0.0.1:9000",
            "remote lock RPC lock on http://127.0.0.1:9000 timed out after 1s",
        ] {
            let c0_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let c1_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let c2_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let c0: Arc<dyn LockClient> = Arc::new(FixedResponseClient {
                calls: Arc::clone(&c0_calls),
                response: LockResponse::failure(anchor_error, Duration::ZERO),
            });
            let grant_template = LockResponse::success(
                LockInfo {
                    id: LockId::new(ObjectKey::new("bucket", "key")),
                    resource: ObjectKey::new("bucket", "key"),
                    lock_type: LockType::Exclusive,
                    status: crate::LockStatus::Acquired,
                    owner: "owner".to_string(),
                    acquired_at: std::time::SystemTime::now(),
                    expires_at: std::time::SystemTime::now() + Duration::from_secs(30),
                    last_refreshed: std::time::SystemTime::now(),
                    metadata: Default::default(),
                    priority: Default::default(),
                    wait_start_time: None,
                },
                Duration::ZERO,
            );
            let c1: Arc<dyn LockClient> = Arc::new(FixedResponseClient {
                calls: Arc::clone(&c1_calls),
                response: grant_template.clone(),
            });
            let c2: Arc<dyn LockClient> = Arc::new(FixedResponseClient {
                calls: Arc::clone(&c2_calls),
                response: grant_template,
            });

            let lock = DistributedLock::new("anchor-breaker-test".to_string(), vec![c0, c1, c2], 2);
            let request = LockRequest::new(ObjectKey::new("bucket", "key"), LockType::Exclusive, "owner")
                .with_acquire_timeout(Duration::from_millis(500))
                .with_ttl(Duration::from_secs(30));

            let outcome = lock
                .acquire_lock_quorum_once(
                    &request,
                    LockRuntime::from_tokio_instant(Instant::now() + Duration::from_millis(500)),
                    true,
                )
                .await
                .expect("quorum attempt must complete");
            assert!(
                matches!(outcome, LockAcquireQuorumResult::Granted(..)),
                "anchor error `{anchor_error}` must fall through to remaining voters and reach 2/3 quorum"
            );
            assert_eq!(c0_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(c1_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert_eq!(c2_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        }

        // Conversely, definitive contention on the anchor must still short-circuit without
        // contacting the remaining voters.
        let c0_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let c1_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let c0: Arc<dyn LockClient> = Arc::new(FixedResponseClient {
            calls: Arc::clone(&c0_calls),
            response: LockResponse::failure("Lock conflict: resource held by other", Duration::ZERO),
        });
        let c1: Arc<dyn LockClient> = Arc::new(FixedResponseClient {
            calls: Arc::clone(&c1_calls),
            response: LockResponse::failure("unused", Duration::ZERO),
        });
        let c2: Arc<dyn LockClient> = Arc::new(FixedResponseClient {
            calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            response: LockResponse::failure("unused", Duration::ZERO),
        });
        let lock = DistributedLock::new("anchor-contention-test".to_string(), vec![c0, c1, c2], 2);
        let request = LockRequest::new(ObjectKey::new("bucket", "key"), LockType::Exclusive, "owner")
            .with_acquire_timeout(Duration::from_millis(500))
            .with_ttl(Duration::from_secs(30));
        let outcome = lock
            .acquire_lock_quorum_once(
                &request,
                LockRuntime::from_tokio_instant(Instant::now() + Duration::from_millis(500)),
                true,
            )
            .await
            .expect("contention attempt must complete");
        assert!(matches!(
            outcome,
            LockAcquireQuorumResult::Failed(LockAcquireQuorumFailure {
                kind: LockAcquireFailureKind::AnchorContention,
                ..
            })
        ));
        assert_eq!(c0_calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(c1_calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_coordinator_retry_keeps_a_writer_queued_through_three_durable_saves() {
        let peers: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| Arc::new(crate::LocalClient::with_manager(Arc::new(crate::GlobalLockManager::new()))) as Arc<dyn LockClient>)
            .collect();
        let lock = Arc::new(DistributedLock::new("quota-set".to_owned(), peers, 3).with_canonical_coordinator(true));
        let key = ObjectKey::new(".rustfs.sys", "config/quota-ledger/continuous.json");
        let mut writers = tokio::task::JoinSet::new();
        // Each of four nodes has at most one outstanding mutation. Three
        // other saves take 2.205 s, well within the caller's five-second budget.
        for node in 0..4 {
            let lock = Arc::clone(&lock);
            let key = key.clone();
            writers.spawn(async move {
                let owner = format!("node-{node}:9000");
                for _ in 0..4 {
                    let guard = lock
                        .lock_guard(key.clone(), &owner, Duration::from_secs(5), Duration::from_secs(30))
                        .await
                        .expect("coordinator request must complete")
                        .expect("a queued writer must not repeatedly lose its place to newer saves");
                    tokio::time::sleep(Duration::from_millis(735)).await;
                    drop(guard);
                }
            });
        }
        while let Some(result) = writers.join_next().await {
            result.expect("all four writers must finish");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_coordinator_retry_preserves_a_required_remote_vote_with_a_short_rpc_timeout() {
        let key = ObjectKey::new(".rustfs.sys", "config/quota-ledger/remote.json");
        let mut coordinator = SequencedClient::new(Vec::new(), Arc::default());
        let start = Instant::now();
        coordinator.held_until = Some((start + Duration::from_millis(3600), Duration::from_secs(2)));
        let offline = LockResponse::failure("Remote lock RPC failed: offline", Duration::ZERO);
        let mut peers: Vec<Arc<dyn LockClient>> = vec![
            Arc::new(coordinator),
            Arc::new(SequencedClient::new(Vec::new(), Arc::default())),
            Arc::new(SequencedClient::new(Vec::new(), Arc::default())),
            ResponseClient::new(offline).with_delay(Duration::from_secs(10)).into_client(),
        ];
        let index = super::fnv1a_64_coordinator_index("quota-set", &key, peers.len());
        peers.swap(0, index);
        let lock = DistributedLock::new("quota-set".to_owned(), peers, 3).with_canonical_coordinator(true);
        let _guard = lock
            .lock_guard(key, "writer", Duration::from_secs(5), Duration::from_secs(30))
            .await
            .expect("the healthy coordinator must remain eligible for quorum")
            .expect("three healthy peers must grant the write");
        assert!(start.elapsed() >= Duration::from_millis(3600));
        assert!(start.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_coordinator_queue_retry_respects_the_original_deadline() {
        let peers: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| Arc::new(crate::LocalClient::with_manager(Arc::new(crate::GlobalLockManager::new()))) as Arc<dyn LockClient>)
            .collect();
        let lock = DistributedLock::new("quota-set".to_owned(), peers, 3).with_canonical_coordinator(true);
        let key = ObjectKey::new(".rustfs.sys", "config/quota-ledger/held.json");
        let ttl = Duration::from_secs(30);
        let budget = Duration::from_secs(2);
        let held = lock
            .lock_guard(key.clone(), "holder", budget, ttl)
            .await
            .expect("holder request")
            .expect("initial quorum");
        let start = Instant::now();
        let waiter = lock
            .lock_guard(key.clone(), "waiter", budget, ttl)
            .await
            .expect("waiter request");
        assert!(waiter.is_none(), "a blocked writer must not acquire");
        assert_eq!(start.elapsed(), budget);
        drop(held);
        let _guard = lock
            .lock_guard(key, "next", budget, ttl)
            .await
            .expect("next request")
            .expect("expired waiter must not leave a ticket behind");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn canonical_coordinator_serializes_high_concurrency_hot_key_writers_and_batch_handoff() {
        let peers: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| Arc::new(crate::LocalClient::with_manager(Arc::new(crate::GlobalLockManager::new()))) as Arc<dyn LockClient>)
            .collect();
        let lock = Arc::new(DistributedLock::new("s3c-1307-test".to_string(), peers.clone(), 3).with_canonical_coordinator(true));
        let hot_key = ObjectKey::new("bucket", "target/0000");

        let started = Instant::now();
        let mut writers = tokio::task::JoinSet::new();
        for idx in 0..16 {
            let lock = Arc::clone(&lock);
            let resource = hot_key.clone();
            writers.spawn(async move {
                let owner = format!("node-{}:9000", idx % 4);
                let guard = lock
                    .lock_guard(resource, &owner, Duration::from_secs(5), Duration::from_secs(30))
                    .await
                    .expect("hot-key acquire result")
                    .expect("hot-key writer must acquire within 5s without split-vote livelock");
                tokio::time::sleep(Duration::from_millis(10)).await;
                drop(guard);
            });
        }

        let batch_lock = Arc::clone(&lock);
        let batch_resources: Vec<ObjectKey> = (0..16)
            .map(|idx| ObjectKey::new("bucket", format!("target/{idx:04}")))
            .collect();
        let batch_task = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(15)).await;
            let guards = batch_lock
                .acquire_guard_batch(&batch_resources, "batch-owner:9000", Duration::from_secs(5), Duration::from_secs(30))
                .await;
            assert_eq!(guards.len(), 16);
            for (idx, res) in guards.iter().enumerate() {
                assert!(res.is_ok(), "batch key {idx} failed under hot-key contention: {res:?}");
            }
            drop(guards);
        });

        while let Some(joined) = writers.join_next().await {
            joined.expect("writer task must not panic");
        }
        batch_task.await.expect("batch task must not panic");
        assert!(
            started.elapsed() < Duration::from_secs(4),
            "16 serialized 10ms writers + 1 batch must finish well within 5s budget, took {:?}",
            started.elapsed()
        );

        let _ = crate::wait_for_pending_lock_releases(Duration::from_secs(2)).await;
        let probe =
            LockRequest::new(hot_key, LockType::Exclusive, "verifier:9000").with_acquire_timeout(Duration::from_millis(50));
        for peer in &peers {
            let resp = peer.acquire_lock(&probe).await.expect("verifier acquire");
            assert!(resp.success, "no grant may remain leaked on any peer after contention test");
            assert!(peer.release(&probe.lock_id).await.expect("verifier release"));
        }
    }

    #[tokio::test]
    async fn canonical_coordinator_fails_over_when_primary_coordinator_errors() {
        #[derive(Debug)]
        struct OfflinePeer;
        #[async_trait::async_trait]
        impl LockClient for OfflinePeer {
            async fn acquire_lock(&self, _request: &LockRequest) -> crate::Result<LockResponse> {
                Err(LockError::network(
                    "primary coordinator unreachable",
                    std::io::Error::other("unreachable"),
                ))
            }
            async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(false)
            }
            async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(false)
            }
            async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(false)
            }
            async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
                Ok(None)
            }
            async fn get_stats(&self) -> crate::Result<LockStats> {
                Ok(LockStats::default())
            }
            async fn close(&self) -> crate::Result<()> {
                Ok(())
            }
            async fn is_online(&self) -> bool {
                false
            }
            async fn is_local(&self) -> bool {
                false
            }
        }

        let resource = ObjectKey::new("bucket", "failover-key");
        let coord_idx = super::fnv1a_64_coordinator_index("failover-ns", &resource, 4);
        let clients: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|idx| {
                if idx == coord_idx {
                    Arc::new(OfflinePeer) as Arc<dyn LockClient>
                } else {
                    Arc::new(crate::LocalClient::with_manager(Arc::new(crate::GlobalLockManager::new()))) as Arc<dyn LockClient>
                }
            })
            .collect();
        let lock = DistributedLock::new("failover-ns".to_string(), clients, 3).with_canonical_coordinator(true);
        let guard = lock
            .lock_guard(resource, "owner:9000", Duration::from_secs(2), Duration::from_secs(30))
            .await
            .expect("failover acquire result")
            .expect("canonical coordinator must fail over to next healthy peer");
        assert_eq!(guard.entries.len(), 3);
        drop(guard);
        let _ = crate::wait_for_pending_lock_releases(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn canonical_coordinator_shared_probes_skip_coordinator_first() {
        let resource = ObjectKey::new("bucket", "shared-order-key");
        let peer_count = 4;
        let coord_idx = super::fnv1a_64_coordinator_index("shared-order-ns", &resource, peer_count);
        let call_counts: Vec<Arc<AtomicUsize>> = (0..peer_count).map(|_| Arc::new(AtomicUsize::new(0))).collect();

        #[derive(Debug)]
        struct CountingLocalPeer {
            inner: crate::LocalClient,
            calls: Arc<AtomicUsize>,
        }
        #[async_trait::async_trait]
        impl LockClient for CountingLocalPeer {
            async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
                self.calls.fetch_add(1, Ordering::SeqCst);
                self.inner.acquire_lock(request).await
            }
            async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.release(lock_id).await
            }
            async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.refresh(lock_id).await
            }
            async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.force_release(lock_id).await
            }
            async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
                self.inner.check_status(lock_id).await
            }
            async fn get_stats(&self) -> crate::Result<LockStats> {
                self.inner.get_stats().await
            }
            async fn close(&self) -> crate::Result<()> {
                self.inner.close().await
            }
            async fn is_online(&self) -> bool {
                self.inner.is_online().await
            }
            async fn is_local(&self) -> bool {
                self.inner.is_local().await
            }
        }

        let clients: Vec<Arc<dyn LockClient>> = call_counts
            .iter()
            .map(|calls| {
                Arc::new(CountingLocalPeer {
                    inner: crate::LocalClient::with_manager(Arc::new(crate::GlobalLockManager::new())),
                    calls: Arc::clone(calls),
                }) as Arc<dyn LockClient>
            })
            .collect();
        // 4 peers -> read_quorum = 2, initial probes = read_quorum + 1 spare = 3 -> coord_idx must be skipped!
        let lock = DistributedLock::new("shared-order-ns".to_string(), clients, 3).with_canonical_coordinator(true);
        let guard = lock
            .rlock_guard(resource, "reader:9000", Duration::from_secs(2), Duration::from_secs(30))
            .await
            .expect("shared acquire result")
            .expect("shared lock should succeed without probing canonical coordinator");
        assert_eq!(
            call_counts[coord_idx].load(Ordering::SeqCst),
            0,
            "shared read lock should probe (coord_idx + 1) % peer_count first and leave coord_idx last"
        );
        drop(guard);
        let _ = crate::wait_for_pending_lock_releases(Duration::from_secs(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn canonical_exclusive_writer_outlasts_overlapping_shared_readers_exceeding_1s() {
        let resource = ObjectKey::new(".rustfs.sys", "pool.bin");
        let clients: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| Arc::new(crate::LocalClient::with_manager(Arc::new(crate::GlobalLockManager::new()))) as Arc<dyn LockClient>)
            .collect();
        let lock = Arc::new(DistributedLock::new("pool-0".to_string(), clients, 3).with_canonical_coordinator(true));

        let stop = Arc::new(AtomicBool::new(false));
        let first_held = Arc::new(tokio::sync::Notify::new());
        let mut readers = Vec::new();
        for worker in 0..3usize {
            let lock = Arc::clone(&lock);
            let resource = resource.clone();
            let stop = Arc::clone(&stop);
            let first_held = Arc::clone(&first_held);
            readers.push(tokio::spawn(async move {
                let owner = format!("reader-{worker}:9000");
                let mut signaled = false;
                // Stagger workers so consecutive 1150ms shared holds overlap continuously
                // across followers while bypassing the canonical coordinator.
                tokio::time::sleep(Duration::from_millis((worker as u64) * 350)).await;
                while !stop.load(Ordering::Relaxed) {
                    if let Ok(Some(guard)) = lock
                        .rlock_guard(resource.clone(), &owner, Duration::from_secs(2), Duration::from_secs(30))
                        .await
                    {
                        if !signaled {
                            signaled = true;
                            first_held.notify_one();
                        }
                        tokio::time::sleep(Duration::from_millis(1_150)).await;
                        drop(guard);
                    }
                }
            }));
        }

        first_held.notified().await;
        let started = tokio::time::Instant::now();
        let writer_result = lock
            .lock_guard(resource, "fr-b21-p0-n01:9000", Duration::from_secs(5), Duration::from_secs(30))
            .await;
        let elapsed = started.elapsed();
        stop.store(true, Ordering::Relaxed);
        for reader in readers {
            let _ = reader.await;
        }

        let guard = writer_result
            .expect("canonical exclusive writer should not hit hard error")
            .expect("canonical exclusive writer must outlast overlapping >1s shared readers within 5s");
        assert!(
            elapsed >= Duration::from_millis(1_150),
            "writer should have waited across at least one full >1s shared hold (elapsed={elapsed:?})"
        );
        assert!(guard.entries.len() >= 3);
        drop(guard);
        let _ = crate::wait_for_pending_lock_releases(Duration::from_secs(1)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn first_heartbeat_instant_bounds_and_stratifies_batch_slots() {
        let now = crate::sys::LockInstant::from(Instant::now());

        // Sub-second intervals keep their exact unjittered deadline.
        let short_ttl = Duration::from_millis(300);
        let short_interval = Duration::from_millis(100);
        assert_eq!(
            super::first_heartbeat_instant(now, Some(now + short_ttl), short_ttl, short_interval, 12_345, Some((7, 16))),
            now + short_interval
        );

        // Delayed acquisitions within HEARTBEAT_JITTER_MIN_LEAD keep their exact base tick.
        let ttl = Duration::from_secs(30);
        let interval = Duration::from_secs(10);
        let tight_valid_until = now + Duration::from_millis(20_020);
        assert_eq!(
            super::first_heartbeat_instant(now, Some(tight_valid_until), ttl, interval, 999_999, Some((15, 16))),
            now + Duration::from_millis(20)
        );

        // Single-guard jitter stays within (base - interval/4, base] and strictly below valid_until.
        let valid_until = now + ttl;
        let min_jittered = now + Duration::from_millis(7_500);
        let base = now + interval;
        for seed in [0u64, 1, 42, 999_999_999, u64::MAX] {
            let tick = super::first_heartbeat_instant(now, Some(valid_until), ttl, interval, seed, None);
            assert!(tick > min_jittered && tick <= base, "seed {seed} out of [7.5s, 10s]");
            assert!(tick < valid_until);
        }

        // Stratified batch slots partition (7.5s, 10s] strictly monotonically with zero bucket collisions.
        let mut ticks = Vec::with_capacity(16);
        for slot in 0..16 {
            let tick = super::first_heartbeat_instant(now, Some(valid_until), ttl, interval, 777_777, Some((slot, 16)));
            assert!(tick > min_jittered && tick <= base);
            ticks.push(tick);
        }
        for pair in ticks.windows(2) {
            assert!(pair[0] > pair[1], "higher batch slots should fire strictly earlier in the window");
        }
        let midpoint = now + Duration::from_millis(8_750);
        assert!(ticks[..8].iter().all(|&tick| tick > midpoint));
        assert!(ticks[8..].iter().all(|&tick| tick <= midpoint));
    }

    #[tokio::test(start_paused = true)]
    async fn acquire_guard_batch_staggers_heartbeats_across_jitter_window() {
        #[derive(Debug)]
        struct RecordingRefreshPeer {
            inner: LocalClient,
            refreshes: Arc<Mutex<HashMap<ObjectKey, Vec<Instant>>>>,
        }

        #[async_trait::async_trait]
        impl LockClient for RecordingRefreshPeer {
            async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
                self.inner.acquire_lock(request).await
            }

            async fn acquire_locks_batch_until(
                &self,
                requests: &[LockRequest],
                deadline: Instant,
            ) -> Vec<crate::client::BatchAcquireOutcome> {
                self.inner.acquire_locks_batch_until(requests, deadline).await
            }

            async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.release(lock_id).await
            }

            async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
                let ok = self.inner.refresh(lock_id).await?;
                if ok {
                    self.refreshes
                        .lock()
                        .expect("refresh log lock")
                        .entry(lock_id.resource.clone())
                        .or_default()
                        .push(Instant::now());
                }
                Ok(ok)
            }

            async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.force_release(lock_id).await
            }

            async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
                self.inner.check_status(lock_id).await
            }

            async fn get_stats(&self) -> crate::Result<LockStats> {
                self.inner.get_stats().await
            }

            async fn close(&self) -> crate::Result<()> {
                self.inner.close().await
            }

            async fn is_online(&self) -> bool {
                self.inner.is_online().await
            }

            async fn is_local(&self) -> bool {
                self.inner.is_local().await
            }
        }

        let refreshes: Arc<Mutex<HashMap<ObjectKey, Vec<Instant>>>> = Arc::new(Mutex::new(HashMap::new()));
        let clients: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| {
                Arc::new(RecordingRefreshPeer {
                    inner: LocalClient::with_manager(Arc::new(GlobalLockManager::new())),
                    refreshes: Arc::clone(&refreshes),
                }) as Arc<dyn LockClient>
            })
            .collect();
        let lock = DistributedLock::new("batch-stagger-ns".to_string(), clients, 3);
        let resources: Vec<ObjectKey> = (0..16)
            .map(|idx| ObjectKey::new("bucket", format!("batch-stagger-key-{idx}")))
            .collect();

        let acquired_at = Instant::now();
        let guards: Vec<_> = lock
            .acquire_guard_batch(&resources, "batch-owner:9000", Duration::from_secs(5), Duration::from_secs(30))
            .await
            .into_iter()
            .map(|res| res.expect("batch guard should acquire"))
            .collect();
        assert_eq!(guards.len(), 16);

        for _ in 0..8 {
            tokio::task::yield_now().await;
        }

        // Use `sleep_until` (not `advance`) so Tokio paused time auto-advances to each
        // heartbeat timer's own firing instant instead of collapsing all due timers onto
        // one jump timestamp.
        // Before interval * 3 / 4 (7.5s), no guard should refresh yet.
        tokio::time::sleep_until(acquired_at + Duration::from_millis(7_450)).await;
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert!(
            refreshes.lock().expect("refresh log").is_empty(),
            "batch heartbeats must not fire before the [7.5s, 10s] jitter window"
        );

        // At the 8.75s midpoint, exactly half (slots 8..16) have refreshed.
        tokio::time::sleep_until(acquired_at + Duration::from_millis(8_750)).await;
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            refreshes.lock().expect("refresh log").len(),
            8,
            "stratified batch heartbeats must spread across [7.5s, 10s] instead of firing together at 10s"
        );

        // By t=10.0s (ttl / 3), every guard in the batch must have refreshed across its quorum.
        tokio::time::sleep_until(acquired_at + Duration::from_millis(10_000)).await;
        for _ in 0..8 {
            tokio::task::yield_now().await;
        }
        let first_instants: Vec<Instant> = {
            let log = refreshes.lock().expect("refresh log");
            assert_eq!(log.len(), 16, "every batch guard must refresh by ttl / 3");
            for (key, times) in log.iter() {
                assert!(times.len() >= 3, "key {key} should refresh at least quorum (3) peers");
            }
            log.values().filter_map(|times| times.first().copied()).collect()
        };
        let min_refresh = *first_instants.iter().min().expect("min refresh");
        let max_refresh = *first_instants.iter().max().expect("max refresh");
        assert!(
            min_refresh >= acquired_at + Duration::from_millis(7_500)
                && max_refresh <= acquired_at + Duration::from_millis(10_005),
            "all batch refreshes must land within [7.5s, 10s] jitter window"
        );
        assert!(
            max_refresh.saturating_duration_since(min_refresh) >= Duration::from_millis(2_100),
            "stratified batch heartbeats must span the [7.5s, 10s] jitter window"
        );
        let distinct_instants: std::collections::HashSet<Instant> = first_instants.into_iter().collect();
        assert!(
            distinct_instants.len() >= 14,
            "stratified batch guards must refresh across distinct sub-windows, got {} distinct instants",
            distinct_instants.len()
        );

        drop(guards);
        let _ = crate::wait_for_pending_lock_releases(Duration::from_secs(1)).await;
    }

    #[tokio::test]
    async fn canonical_batch_wait_limit_uses_full_1s_round_wait_at_128_keys_and_above() {
        #[derive(Debug)]
        struct RecordingBatchTimeoutPeer {
            inner: LocalClient,
            observed_round_timeouts: Arc<Mutex<Vec<(usize, Duration)>>>,
        }

        #[async_trait::async_trait]
        impl LockClient for RecordingBatchTimeoutPeer {
            async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
                self.inner.acquire_lock(request).await
            }

            async fn acquire_locks_batch_until(
                &self,
                requests: &[LockRequest],
                deadline: Instant,
            ) -> Vec<crate::client::BatchAcquireOutcome> {
                if let Some(first) = requests.first() {
                    self.observed_round_timeouts
                        .lock()
                        .expect("batch timeout log")
                        .push((requests.len(), first.acquire_timeout));
                }
                self.inner.acquire_locks_batch_until(requests, deadline).await
            }

            async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.release(lock_id).await
            }

            async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.refresh(lock_id).await
            }

            async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
                self.inner.force_release(lock_id).await
            }

            async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
                self.inner.check_status(lock_id).await
            }

            async fn get_stats(&self) -> crate::Result<LockStats> {
                self.inner.get_stats().await
            }

            async fn close(&self) -> crate::Result<()> {
                self.inner.close().await
            }

            async fn is_online(&self) -> bool {
                self.inner.is_online().await
            }

            async fn is_local(&self) -> bool {
                self.inner.is_local().await
            }
        }

        let observed = Arc::new(Mutex::new(Vec::new()));
        let clients: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| {
                Arc::new(RecordingBatchTimeoutPeer {
                    inner: LocalClient::with_manager(Arc::new(GlobalLockManager::new())),
                    observed_round_timeouts: Arc::clone(&observed),
                }) as Arc<dyn LockClient>
            })
            .collect();
        let canonical =
            DistributedLock::new("batch-wait-limit-canonical".to_string(), clients.clone(), 3).with_canonical_coordinator(true);
        let non_canonical = DistributedLock::new("batch-wait-limit-plain".to_string(), clients.clone(), 3);
        let single_peer = DistributedLock::new("batch-wait-limit-single".to_string(), vec![clients[0].clone()], 1)
            .with_canonical_coordinator(true);

        for small_len in [0usize, 1, 16, CANONICAL_BATCH_LARGE_KEY_THRESHOLD - 1] {
            assert_eq!(
                canonical.batch_wait_limit(small_len),
                CANONICAL_BATCH_ACQUIRE_TIMEOUT,
                "canonical batch of {small_len} keys (< 128) must use 250ms round wait"
            );
            assert_eq!(non_canonical.batch_wait_limit(small_len), LOCK_PEER_ACQUIRE_TIMEOUT);
            assert_eq!(single_peer.batch_wait_limit(small_len), LOCK_PEER_ACQUIRE_TIMEOUT);
        }
        for large_len in [
            CANONICAL_BATCH_LARGE_KEY_THRESHOLD,
            CANONICAL_BATCH_LARGE_KEY_THRESHOLD + 1,
            255,
            256,
            384,
            1000,
        ] {
            assert_eq!(
                canonical.batch_wait_limit(large_len),
                CANONICAL_BATCH_LARGE_ACQUIRE_TIMEOUT,
                "canonical batch of {large_len} keys (>= 128) must get the full 1s round wait"
            );
            assert_eq!(canonical.batch_wait_limit(large_len), Duration::from_secs(1));
        }

        let resources_127: Vec<ObjectKey> = (0..(CANONICAL_BATCH_LARGE_KEY_THRESHOLD - 1))
            .map(|idx| ObjectKey::new("bucket", format!("small-batch-{idx:04}")))
            .collect();
        let guards_127: Vec<_> = canonical
            .acquire_guard_batch(&resources_127, "batch-owner:9000", Duration::from_secs(5), Duration::from_secs(30))
            .await
            .into_iter()
            .map(|res| res.expect("127-key batch guard should acquire"))
            .collect();
        assert_eq!(guards_127.len(), 127);
        {
            let recorded = observed.lock().expect("batch timeout log");
            assert_eq!(recorded.len(), 4);
            assert!(
                recorded
                    .iter()
                    .all(|&(count, timeout)| count == 127 && timeout == CANONICAL_BATCH_ACQUIRE_TIMEOUT),
                "127-key Round 1 must deliver 250ms timeout to every peer: {recorded:?}"
            );
        }
        drop(guards_127);
        observed.lock().expect("batch timeout log").clear();

        let resources_128: Vec<ObjectKey> = (0..CANONICAL_BATCH_LARGE_KEY_THRESHOLD)
            .map(|idx| ObjectKey::new("bucket", format!("large-batch-{idx:04}")))
            .collect();
        let guards_128: Vec<_> = canonical
            .acquire_guard_batch(&resources_128, "batch-owner:9000", Duration::from_secs(5), Duration::from_secs(30))
            .await
            .into_iter()
            .map(|res| res.expect("128-key batch guard should acquire"))
            .collect();
        assert_eq!(guards_128.len(), 128);
        {
            let recorded = observed.lock().expect("batch timeout log");
            assert_eq!(recorded.len(), 4);
            assert!(
                recorded
                    .iter()
                    .all(|&(count, timeout)| count == 128 && timeout == CANONICAL_BATCH_LARGE_ACQUIRE_TIMEOUT),
                "128-key Round 1 must deliver the full 1s timeout to every peer: {recorded:?}"
            );
        }
        drop(guards_128);
        let _ = crate::wait_for_pending_lock_releases(Duration::from_secs(1)).await;
    }

    #[test]
    fn deferred_unlock_backoff_covers_default_lock_ttl_with_bounded_steps() {
        let max_delay = DEFERRED_UNLOCK_BACKOFF
            .iter()
            .copied()
            .max()
            .expect("deferred unlock schedule must be non-empty");
        assert!(
            max_delay <= Duration::from_secs(1),
            "deferred unlock steps must cap at 1s for prompt post-heal recovery, got {max_delay:?}"
        );
        let total_window: Duration = DEFERRED_UNLOCK_BACKOFF.iter().copied().sum();
        assert!(
            total_window >= Duration::from_secs(150),
            "deferred unlock retry window must cover the 150s inbound lock signed-age window, got {total_window:?}"
        );
        assert!(
            total_window >= crate::fast_lock::DEFAULT_LOCK_TIMEOUT,
            "deferred unlock retry window must cover the 30s default lock TTL, got {total_window:?}"
        );
    }

    #[derive(Debug)]
    struct RestartableLocalVoter {
        online: AtomicBool,
        backend: Mutex<Arc<LocalClient>>,
        acquire_calls: AtomicUsize,
        refresh_calls: AtomicUsize,
        last_owner_incarnation: Mutex<Option<uuid::Uuid>>,
    }

    impl RestartableLocalVoter {
        fn new(online: bool) -> Arc<Self> {
            Arc::new(Self {
                online: AtomicBool::new(online),
                backend: Mutex::new(Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())))),
                acquire_calls: AtomicUsize::new(0),
                refresh_calls: AtomicUsize::new(0),
                last_owner_incarnation: Mutex::new(None),
            })
        }

        fn backend(&self) -> Arc<LocalClient> {
            Arc::clone(&self.backend.lock().expect("restartable voter backend lock"))
        }

        fn set_online(&self, online: bool) {
            self.online.store(online, Ordering::SeqCst);
        }

        fn wipe_and_restart(&self) {
            *self.backend.lock().expect("restartable voter backend lock") =
                Arc::new(LocalClient::with_manager(Arc::new(GlobalLockManager::new())));
        }

        async fn active_lease_count(&self) -> usize {
            self.backend().list_lock_leases().await.len()
        }
    }

    #[async_trait::async_trait]
    impl LockClient for RestartableLocalVoter {
        async fn acquire_lock(&self, request: &LockRequest) -> crate::Result<LockResponse> {
            self.acquire_calls.fetch_add(1, Ordering::SeqCst);
            if !self.online.load(Ordering::SeqCst) {
                return Ok(LockResponse::failure("Remote lock RPC failed: voter offline", Duration::ZERO));
            }
            *self.last_owner_incarnation.lock().expect("incarnation lock") = request.owner_incarnation;
            self.backend().acquire_lock(request).await
        }

        async fn release(&self, lock_id: &LockId) -> crate::Result<bool> {
            if !self.online.load(Ordering::SeqCst) {
                return Err(LockError::internal("remote lock rpc failed: voter offline"));
            }
            self.backend().release(lock_id).await
        }

        async fn cleanup_grant(&self, lock_id: &LockId) -> crate::Result<LockCleanupOutcome> {
            if !self.online.load(Ordering::SeqCst) {
                return Err(LockError::internal("remote lock rpc failed: voter offline"));
            }
            self.backend().cleanup_grant(lock_id).await
        }

        async fn refresh(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.refresh_calls.fetch_add(1, Ordering::SeqCst);
            if !self.online.load(Ordering::SeqCst) {
                return Err(LockError::internal("remote lock rpc failed: voter offline"));
            }
            self.backend().refresh(lock_id).await
        }

        async fn force_release(&self, lock_id: &LockId) -> crate::Result<bool> {
            self.backend().force_release(lock_id).await
        }

        async fn check_status(&self, lock_id: &LockId) -> crate::Result<Option<LockInfo>> {
            self.backend().check_status(lock_id).await
        }

        async fn get_stats(&self) -> crate::Result<LockStats> {
            self.backend().get_stats().await
        }

        async fn close(&self) -> crate::Result<()> {
            self.backend().close().await
        }

        async fn is_online(&self) -> bool {
            self.online.load(Ordering::SeqCst)
        }

        async fn is_local(&self) -> bool {
            false
        }
    }

    #[tokio::test]
    async fn extended_writer_reuses_replenished_voters_without_reviving_a_lost_grant() {
        use crate::namespace::NamespaceLockGuard;

        let voters = [
            RestartableLocalVoter::new(false),
            RestartableLocalVoter::new(true),
            RestartableLocalVoter::new(true),
        ];
        let clients: Vec<Arc<dyn LockClient>> = voters.iter().map(|voter| voter.clone() as Arc<dyn LockClient>).collect();
        let added = DistributedLock::new("added".into(), vec![clients[0].clone()], 1);
        let replaced = DistributedLock::new("replaced".into(), vec![clients[1].clone()], 1);
        let owner = DistributedLock::new("owner".into(), clients, 2);
        let key = ObjectKey::new("bucket", "extended.lock");
        let timeout = Duration::from_secs(2);
        let request = LockRequest::new(key.clone(), LockType::Exclusive, "writer")
            .with_acquire_timeout(timeout)
            .with_ttl(Duration::from_secs(3))
            .with_refresh_interval(Duration::from_millis(250));
        let guard = owner.acquire_guard_for_domain(&request, true).await.unwrap().unwrap();
        let held = [Arc::new(NamespaceLockGuard::Standard(guard))];
        let NamespaceLockGuard::Standard(owner) = held[0].as_ref() else { unreachable!() };
        {
            let live = owner.shared_entries.lock().expect("initial grants");
            assert!(Arc::ptr_eq(&owner.entries, &live.entries));
        }
        let before = replaced
            .extend_write_lock(key.clone(), "before", timeout, &held)
            .await
            .unwrap();
        let original = before.granted_lock_ids().next().expect("initial writer grant");
        voters[0].set_online(true);
        tokio::time::timeout(timeout, async {
            while owner.granted_lock_ids().count() != 3 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the guard exposes the newly acquired voter");
        assert_eq!(owner.entries.len(), 2, "replenishment must preserve the original grant snapshot");
        let added_attempts = voters[0].acquire_calls.load(Ordering::SeqCst);
        let added_guard = added.extend_write_lock(key.clone(), "added", timeout, &held).await.unwrap();
        assert_eq!(voters[0].acquire_calls.load(Ordering::SeqCst), added_attempts);
        assert!(!added_guard.is_lock_lost());

        // The initial fan-out can share a grant ID across multiple voters.
        let original_count = owner.granted_lock_ids().filter(|id| *id == original).count();
        assert!(original_count > 0);
        voters[1].wipe_and_restart();
        tokio::time::timeout(Duration::from_secs(3), async {
            while !before.is_lock_lost()
                || owner.granted_lock_ids().count() != 3
                || owner.granted_lock_ids().filter(|id| *id == original).count() >= original_count
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the replaced grant is fenced and its replacement published");
        let attempts = voters[1].acquire_calls.load(Ordering::SeqCst);
        let after = replaced.extend_write_lock(key, "after", timeout, &held).await.unwrap();
        let replacement = after.granted_lock_ids().next().expect("replenished writer grant");
        assert_ne!(replacement, original);
        assert!(voters[1].refresh(replacement).await.unwrap());
        assert_eq!(voters[1].acquire_calls.load(Ordering::SeqCst), attempts);
        assert!(before.is_lock_lost());
        assert!(!after.is_lock_lost());
    }

    #[tokio::test]
    async fn rolling_restart_replenishes_recovered_fourth_voter_and_survives_second_follower_restart() {
        let voters = vec![
            RestartableLocalVoter::new(false),
            RestartableLocalVoter::new(true),
            RestartableLocalVoter::new(true),
            RestartableLocalVoter::new(true),
        ];
        let clients: Vec<Arc<dyn LockClient>> = voters.iter().map(|voter| Arc::clone(voter) as Arc<dyn LockClient>).collect();
        let lock = DistributedLock::new("rolling-restart".to_string(), clients, 3);
        let incarnation = uuid::Uuid::new_v4();
        let request = LockRequest::new(ObjectKey::new("bucket", "leader.lock"), LockType::Exclusive, "node-leader")
            .with_acquire_timeout(Duration::from_secs(2))
            .with_ttl(Duration::from_secs(3))
            .with_refresh_interval(Duration::from_millis(600))
            .with_owner_incarnation(incarnation);

        let mut guard = lock
            .acquire_guard(&request)
            .await
            .expect("3/4 acquisition should not error")
            .expect("3/4 quorum should be reached with voter 0 offline");
        tokio::time::timeout(Duration::from_secs(1), async {
            while voters[0].acquire_calls.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("initial acquire attempt on offline voter 0 must finish before recovery");
        assert_eq!(voters[0].active_lease_count().await, 0);
        for (idx, voter) in voters[1..].iter().enumerate() {
            assert_eq!(voter.active_lease_count().await, 1, "initial voter {} should hold the lock", idx + 1);
        }

        // Bring voter 0 back online and verify degraded-voter replenishment restores 4/4 within 2s.
        voters[0].set_online(true);
        tokio::time::timeout(Duration::from_secs(2), async {
            while voters[0].active_lease_count().await != 1 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("heartbeat replenishment must restore recovered voter 0 within 2s");
        assert_eq!(
            *voters[0].last_owner_incarnation.lock().expect("incarnation lock"),
            Some(incarnation),
            "replenishment must propagate owner_incarnation"
        );
        for (idx, voter) in voters.iter().enumerate() {
            assert_eq!(voter.active_lease_count().await, 1, "voter {idx} should hold lock at 4/4");
        }
        assert!(!guard.is_lock_lost());

        // Simulate Restart #2 wiping follower voter 1's in-memory LocalLockClient.
        let voter0_refreshes_before = voters[0].refresh_calls.load(Ordering::SeqCst);
        voters[1].wipe_and_restart();
        assert_eq!(voters[1].active_lease_count().await, 0);

        // Wait for at least one heartbeat refresh on replenished voter 0 and re-replenishment of voter 1.
        tokio::time::timeout(Duration::from_secs(3), async {
            while voters[0].refresh_calls.load(Ordering::SeqCst) <= voter0_refreshes_before
                || voters[1].active_lease_count().await != 1
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("guard must keep refreshing replenished voter 0 and restore wiped voter 1");

        assert!(
            !guard.is_lock_lost(),
            "quorum must remain preserved (3/4 on {{0, 2, 3}}) across second follower restart"
        );
        assert!(
            !guard.lock_lost().is_lost(),
            "signal_refresh_quorum_lost must not fire when replenished voter preserves quorum"
        );
        for (idx, voter) in voters.iter().enumerate() {
            assert_eq!(voter.active_lease_count().await, 1, "voter {idx} should hold lock after recovery");
        }

        assert!(guard.release());
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut total = 0;
                for voter in &voters {
                    total += voter.active_lease_count().await;
                }
                if total == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("guard release must unlock all 4 voters including replenished voter 0");
        for (idx, voter) in voters.iter().enumerate() {
            assert_eq!(
                voter.active_lease_count().await,
                0,
                "voter {idx} must have 0 remaining locks after guard release"
            );
        }
    }

    #[tokio::test]
    async fn replenishment_never_runs_after_quorum_loss() {
        let voters = vec![
            RestartableLocalVoter::new(false),
            RestartableLocalVoter::new(true),
            RestartableLocalVoter::new(true),
            RestartableLocalVoter::new(true),
        ];
        let clients: Vec<Arc<dyn LockClient>> = voters.iter().map(|voter| Arc::clone(voter) as Arc<dyn LockClient>).collect();
        let lock = DistributedLock::new("quorum-loss-no-replenish".to_string(), clients, 3);
        let request = LockRequest::new(ObjectKey::new("bucket", "leader.lock"), LockType::Exclusive, "node-leader")
            .with_acquire_timeout(Duration::from_secs(2))
            .with_ttl(Duration::from_secs(2))
            .with_refresh_interval(Duration::from_millis(120));

        let guard = lock
            .acquire_guard(&request)
            .await
            .expect("3/4 acquisition should not error")
            .expect("3/4 quorum should be reached");
        tokio::time::timeout(Duration::from_secs(1), async {
            while voters[0].acquire_calls.load(Ordering::SeqCst) == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("initial acquire attempt on offline voter 0 must finish before quorum-loss check");
        assert_eq!(voters[0].active_lease_count().await, 0);
        for voter in &voters[1..] {
            assert_eq!(voter.active_lease_count().await, 1);
        }

        // Wipe BOTH voter 1 and voter 2 (dropping live voters to 1/4 < 3) while bringing voter 0 online.
        voters[1].wipe_and_restart();
        voters[2].wipe_and_restart();
        let voter0_acquires_before = voters[0].acquire_calls.load(Ordering::SeqCst);
        voters[0].set_online(true);

        tokio::time::timeout(Duration::from_secs(2), guard.lock_lost().notified())
            .await
            .expect("quorum loss must fire on the first refresh tick");
        tokio::time::sleep(Duration::from_millis(300)).await;

        assert!(guard.is_lock_lost(), "guard must remain permanently marked lost");
        assert_eq!(
            voters[0].active_lease_count().await,
            0,
            "quorum-lost guard must never acquire a replenishment lock on voter 0"
        );
        assert_eq!(
            voters[0].acquire_calls.load(Ordering::SeqCst),
            voter0_acquires_before,
            "replenishment must never dispatch acquire_lock after quorum loss"
        );
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                let mut total = 0;
                for voter in &voters {
                    total += voter.active_lease_count().await;
                }
                if total == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("quorum-loss cleanup must release all surviving voter locks");
        for (idx, voter) in voters.iter().enumerate() {
            assert_eq!(
                voter.active_lease_count().await,
                0,
                "voter {idx} must have 0 locks after quorum-loss cleanup"
            );
        }
        drop(guard);
    }

    #[tokio::test]
    async fn timeout_diagnostic_log_identifies_local_holder_and_last_failure() {
        use std::fmt::Write as _;
        use std::sync::Mutex as StdMutex;
        use tracing::field::{Field, Visit};
        use tracing::{Event, Metadata, Subscriber, span};

        #[derive(Clone, Default)]
        struct CaptureSubscriber {
            records: Arc<StdMutex<Vec<String>>>,
        }

        struct FieldCollector(String);
        impl Visit for FieldCollector {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                let _ = write!(self.0, "{}={:?} ", field.name(), value);
            }
        }

        impl Subscriber for CaptureSubscriber {
            fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
                true
            }
            fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
                span::Id::from_u64(1)
            }
            fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}
            fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}
            fn event(&self, event: &Event<'_>) {
                let mut collector = FieldCollector(String::new());
                event.record(&mut collector);
                self.records
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .push(collector.0);
            }
            fn enter(&self, _span: &span::Id) {}
            fn exit(&self, _span: &span::Id) {}
        }

        let manager = Arc::new(crate::GlobalLockManager::Enabled(Arc::new(crate::FastObjectLockManager::new())));
        let local = Arc::new(crate::client::local::LocalClient::with_manager(manager));
        let key = ObjectKey::new("diag-bucket", "volume-proxy/recovered");

        let holder_req = LockRequest::new(key.clone(), LockType::Exclusive, "holder-put-owner")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(Duration::from_secs(30));
        let holder_resp = local.acquire_lock(&holder_req).await.expect("acquire holder lock");
        assert!(holder_resp.success);
        let holder_lock_id = holder_resp.lock_info.expect("holder lock info").id;

        let lock = DistributedLock::new("diag-ns".to_string(), vec![local.clone()], 1);
        let waiter_req = LockRequest::new(key.clone(), LockType::Exclusive, "waiter-put-owner")
            .with_acquire_timeout(Duration::from_millis(60))
            .with_ttl(Duration::from_secs(30));

        let subscriber = CaptureSubscriber::default();
        let records = Arc::clone(&subscriber.records);
        let acquired = tracing::instrument::WithSubscriber::with_subscriber(lock.acquire_guard(&waiter_req), subscriber)
            .await
            .expect("timeout maps to Ok(None)");
        assert!(acquired.is_none(), "contended acquire should time out");

        let captured = records.lock().unwrap_or_else(std::sync::PoisonError::into_inner).join("\n");
        assert!(
            captured.contains("Namespace lock acquisition timed out"),
            "expected timeout warning log, got: {captured}"
        );
        assert!(
            captured.contains("holder-put-owner"),
            "timeout warning must identify the active lock holder, got: {captured}"
        );
        assert!(
            captured.contains("diag-bucket/volume-proxy/recovered@latest"),
            "timeout warning must identify the timed-out resource, got: {captured}"
        );

        let _ = local.release(&holder_lock_id).await;
    }

    #[tokio::test]
    async fn try_lock_guard_leader_quiet_returns_already_locked_only_on_real_voter_contention() {
        #[derive(Debug)]
        struct NonContentionFailClient;

        #[async_trait::async_trait]
        impl LockClient for NonContentionFailClient {
            async fn acquire_lock(&self, _req: &LockRequest) -> crate::Result<LockResponse> {
                Ok(LockResponse::failure("storage quorum temporarily unavailable", Duration::ZERO))
            }
            async fn release(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(true)
            }
            async fn refresh(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(true)
            }
            async fn force_release(&self, _lock_id: &LockId) -> crate::Result<bool> {
                Ok(true)
            }
            async fn check_status(&self, _lock_id: &LockId) -> crate::Result<Option<crate::types::LockInfo>> {
                Ok(None)
            }
            async fn get_stats(&self) -> crate::Result<crate::types::LockStats> {
                Ok(crate::types::LockStats::default())
            }
            async fn close(&self) -> crate::Result<()> {
                Ok(())
            }
            async fn is_online(&self) -> bool {
                true
            }
            async fn is_local(&self) -> bool {
                false
            }
        }

        let key = ObjectKey::new(".rustfs.sys", "replication/resync/load-resync.lock");

        // 1. Non-contention failure (`had_voter_contention == false`) must return `QuorumNotReached`,
        // NEVER `AlreadyLocked` (`@overtrue` P1 #7).
        let non_contention_lock = DistributedLock::new(
            "resync-leader-ns".to_string(),
            vec![Arc::new(NonContentionFailClient), Arc::new(NonContentionFailClient)],
            2,
        );
        let err = non_contention_lock
            .try_lock_guard_leader_quiet(key.clone(), "node-a", Duration::from_millis(200), Duration::from_secs(30))
            .await
            .expect_err("non-contention voter failure must fail");
        assert!(
            matches!(err, LockError::QuorumNotReached { .. }),
            "expected QuorumNotReached when had_voter_contention is false, got {err:?}"
        );

        // 2. Definitive active-holder contention (`had_voter_contention == true`, quorum healthy)
        // returns `LockError::AlreadyLocked` immediately.
        let manager = Arc::new(crate::GlobalLockManager::Enabled(Arc::new(crate::FastObjectLockManager::new())));
        let local = Arc::new(crate::client::local::LocalClient::with_manager(manager));
        let holder_req = LockRequest::new(key.clone(), LockType::Exclusive, "leader-node")
            .with_acquire_timeout(Duration::from_secs(1))
            .with_ttl(Duration::from_secs(30));
        let holder_resp = local.acquire_lock(&holder_req).await.expect("holder acquire");
        assert!(holder_resp.success);
        let holder_id = holder_resp.lock_info.expect("holder info").id;

        let contended_lock = DistributedLock::new("resync-leader-ns".to_string(), vec![local.clone()], 1);
        let contended_err = contended_lock
            .try_lock_guard_leader_quiet(key, "follower-node", Duration::from_millis(500), Duration::from_secs(30))
            .await
            .expect_err("active holder must reject follower probe");
        assert!(
            matches!(contended_err, LockError::AlreadyLocked { .. }),
            "expected AlreadyLocked on real active-holder contention, got {contended_err:?}"
        );
        let _ = local.release(&holder_id).await;
    }
}
