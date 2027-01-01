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

use crate::cluster::rpc::client::{
    AuthenticatedChannel, BatchLockRpcDeadline, TonicInterceptor, gen_tonic_signature_interceptor, node_service_time_out_client,
};
use crate::cluster::rpc::set_tonic_rolling_mutation_body_digest;
use async_trait::async_trait;
use bytes::Bytes;
use futures::{FutureExt, future::BoxFuture};
use rustfs_lock::{
    BatchAcquireOutcome, CacheFenceStamp, LockCleanupOutcome, LockClient, LockError, LockInfo, LockRequest, LockResponse,
    LockStats, LockStatus, LockType, Result,
    types::{LockId, LockMetadata, LockPriority},
};
use rustfs_protos::proto_gen::node_service::{
    BatchGenerallyLockRequest, BatchGenerallyLockResponse, GenerallyLockRequest, GenerallyLockResponse, GenerallyLockResult,
    LockAcquireStatus, LockReleaseStatus, PingRequest,
};
use rustfs_protos::{
    ChannelRebuildReason, ConnectionEvictionLogLevel, evict_failed_connection_with_reason, models::PingBodyBuilder,
    proto_gen::node_service::node_service_client::NodeServiceClient,
};
use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::time::{Instant, timeout, timeout_at};
use tonic::service::interceptor::InterceptedService;
use tonic::{Request, Response};
use tracing::{Instrument as _, debug, info, warn};

const EVENT_NAMESPACE_LOCK_RELEASE: &str = "namespace_lock_release";
const EVENT_REMOTE_LOCK_RPC_CLEANUP: &str = "remote_lock_rpc_cleanup";
const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_REMOTE_LOCK: &str = "remote_lock";

fn attach_lock_mutation_body_digest<T: rustfs_protos::CanonicalMutationBody>(request: &mut Request<T>) -> std::io::Result<()> {
    set_tonic_rolling_mutation_body_digest(request)
}

fn decode_cache_fence_stamp(encoded: Option<&Bytes>) -> Option<CacheFenceStamp> {
    encoded.and_then(|encoded| CacheFenceStamp::decode(encoded).ok())
}

/// Work to run if an RPC completes after its caller stops waiting.
type LateCompletion<T> = Option<Box<dyn FnOnce(T) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>>;
type LateFailure = LateCompletion<()>;
type RpcFuture<T> = BoxFuture<'static, std::thread::Result<std::result::Result<T, tonic::Status>>>;

/// Own admission before connecting as well as while an RPC is in flight.
struct LockRequestGuard<'a> {
    client: &'a RemoteClient,
    op: &'static str,
    admission: Option<LockRequestAdmission>,
}

impl LockRequestGuard<'_> {
    fn into_admission(mut self) -> Option<LockRequestAdmission> {
        self.admission.take()
    }
}

impl Drop for LockRequestGuard<'_> {
    fn drop(&mut self) {
        self.client.release_lock_request(self.op, self.admission.take());
    }
}

/// Release the per-peer late-release admission slot on both normal completion
/// and task cancellation/abort.
struct LateReleaseGuard<'a>(&'a RemoteClient);

impl Drop for LateReleaseGuard<'_> {
    fn drop(&mut self) {
        self.0.release_late_release();
    }
}

struct RpcCleanup<'a, T> {
    late: LateCompletion<T>,
    late_failure: LateFailure,
    admission: Option<LockRequestGuard<'a>>,
    batch_deadline: Option<BatchLockRpcDeadline>,
    rpc_failed_without_response: Option<Arc<AtomicBool>>,
    failure_code: Option<&'a mut tonic::Code>,
}

impl<'a, T> RpcCleanup<'a, T> {
    fn new(late: LateCompletion<T>, late_failure: LateFailure, admission: Option<LockRequestGuard<'a>>) -> Self {
        Self {
            late,
            late_failure,
            admission,
            batch_deadline: None,
            rpc_failed_without_response: None,
            failure_code: None,
        }
    }

    fn with_batch_deadline(mut self, deadline: BatchLockRpcDeadline) -> Self {
        self.batch_deadline = Some(deadline);
        self
    }

    fn with_rpc_failed_without_response(mut self, rpc_failed_without_response: Arc<AtomicBool>) -> Self {
        self.rpc_failed_without_response = Some(rpc_failed_without_response);
        self
    }
}

/// A dropped caller hands its RPC and cleanup to the same bounded owner as a timeout.
struct InFlightRpc<'a, T: Send + 'static> {
    client: &'a RemoteClient,
    op: &'static str,
    resource_summary: &'a str,
    future: Option<RpcFuture<T>>,
    cleanup: Option<RpcCleanup<'a, T>>,
    span: tracing::Span,
}

impl<T: Send + 'static> Drop for InFlightRpc<'_, T> {
    fn drop(&mut self) {
        let _span = self.span.enter();
        if let Some(future) = self.future.take()
            && let Some(cleanup) = self.cleanup.take()
        {
            if cleanup
                .batch_deadline
                .as_ref()
                .is_some_and(BatchLockRpcDeadline::cancel_before_dispatch)
            {
                // A cancelled readiness or channel queue wait must never send lock payload later.
                drop(future);
                return;
            }
            self.client.detach_rpc(self.op, self.resource_summary, future, cleanup);
        }
    }
}

/// The liveness window is this many RPC deadlines: a peer that completed a
/// lock RPC within it is slow, not gone, and keeps its channel on a timeout.
const LOCK_RPC_LIVENESS_WINDOW_DEADLINES: u32 = 2;
const LOCK_RPC_REQUEST_BACKOFF_THRESHOLD: u32 = 8;
const LOCK_RPC_REQUEST_BACKOFF_MAX: Duration = Duration::from_secs(30);
/// Grace window to wait for a detached lock RPC to finish naturally before
/// starting speculative `late_failure` cleanup on a fresh channel.
const DETACH_LATE_FAILURE_GRACE: Duration = Duration::from_secs(1);
/// Retry schedule for late lock release after an abandoned acquisition RPC.
/// Cap each step at 1s (matching `DEFERRED_UNLOCK_BACKOFF`) across a ~157.85s
/// window so a peer recovering from a pause, multi-minute partition, or 35-45s
/// restart clears late grants and installs server-side cancelled-ID tombstones
/// across the full 150s inbound lock signed-age window without giving up early.
const LATE_RELEASE_RETRY_DELAYS: [Duration; 160] = {
    let mut delays = [Duration::from_secs(1); 160];
    delays[0] = Duration::from_millis(100);
    delays[1] = Duration::from_millis(250);
    delays[2] = Duration::from_millis(500);
    delays
};
/// Number of consecutive `AlreadyAbsent` cleanup responses required after a
/// detached acquire RPC has already terminated with an error before settling
/// speculative `Uncertain` cleanup early.
const UNCERTAIN_ABSENT_CONFIRMATIONS_AFTER_RPC_FAILURE: u8 = 2;
const LATE_RELEASE_IN_FLIGHT_LIMIT: usize = 256;
const TIMEOUT_LOG_STATE_MAX: usize = 1024;
const TIMEOUT_LOG_STATE_RETENTION: Duration = Duration::from_secs(600);

fn is_request_breaker_operation(op: &'static str) -> bool {
    matches!(op, "lock" | "lock_batch")
}

/// Recent history of the shared lock channel to one peer (issue #7363).
///
/// A single request deadline says nothing about the HTTP/2 connection it ran
/// on: a peer whose lock service is merely slow keeps answering other streams.
/// Evicting the cached channel on every timeout turned that slowness into a
/// `RST_STREAM`/`GOAWAY too_many_resets`/re-dial loop across the cluster, so
/// eviction now requires the peer to have gone quiet and is rate limited.
#[derive(Debug, Clone, Copy, Default)]
struct LockPeerChannelHealth {
    last_success: Option<Instant>,
    last_eviction: Option<Instant>,
    consecutive_timeouts: u32,
    request_consecutive_timeouts: u32,
    request_backoff_until: Option<Instant>,
    request_backoff: Duration,
    request_probe_generation: Option<u64>,
    request_generation: u64,
    request_in_flight: usize,
    late_release_in_flight: usize,
    /// Timed-out RPCs still running in the background for this peer.
    detached_rpcs: usize,
    /// Set when a peer reachability `ping` fails so the subsequent `ping` recovery can
    /// transition an open request breaker to half-open without letting healthy-channel
    /// pings defeat lock overload backoff.
    last_ping_failed: bool,
}

#[derive(Debug, Clone, Copy, Default)]
struct TimeoutLogHealth {
    last_logged: Option<Instant>,
    suppressed: u64,
}

#[derive(Debug, Clone, Copy)]
enum LockRequestAdmission {
    Normal(u64),
    Probe(u64),
}

impl LockPeerChannelHealth {
    fn owns_probe(&self, admission: LockRequestAdmission) -> bool {
        matches!(admission, LockRequestAdmission::Probe(generation) if self.request_probe_generation == Some(generation))
    }

    fn accepts_request_result(&self, admission: LockRequestAdmission) -> bool {
        match admission {
            LockRequestAdmission::Normal(generation) => {
                self.request_backoff_until.is_none() && generation == self.request_generation
            }
            LockRequestAdmission::Probe(_) => self.owns_probe(admission),
        }
    }
}

fn lock_peer_channel_health() -> &'static Mutex<HashMap<String, LockPeerChannelHealth>> {
    static HEALTH: OnceLock<Mutex<HashMap<String, LockPeerChannelHealth>>> = OnceLock::new();
    HEALTH.get_or_init(Mutex::default)
}

fn endpoint_matches_audience(endpoint: &str, audience: &str) -> bool {
    endpoint
        .parse::<http::Uri>()
        .ok()
        .and_then(|uri| {
            uri.authority()
                .map(|authority| crate::cluster::rpc::normalize_tonic_rpc_audience(authority.as_str()))
        })
        .and_then(std::result::Result::ok)
        .is_some_and(|normalized| normalized == audience)
}

pub(crate) fn on_authenticated_peer_boot_epoch_changed(audience: &str, old_epoch: uuid::Uuid, new_epoch: uuid::Uuid) {
    if old_epoch == new_epoch {
        return;
    }
    let mut peers = lock_peer_channel_health()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (addr, health) in peers.iter_mut() {
        if endpoint_matches_audience(addr, audience) {
            health.consecutive_timeouts = 0;
            health.request_consecutive_timeouts = 0;
            health.request_backoff_until = None;
            health.request_backoff = Duration::ZERO;
            health.request_probe_generation = None;
            health.request_generation = health.request_generation.wrapping_add(1);
            health.last_ping_failed = false;
        }
    }
}

/// Transition any open lock request breaker for `peer_addr` to half-open immediately after
/// transport/drive recovery proves the same-incarnation peer is reachable again.
///
/// Unlike a full reset (reserved for authenticated peer restart), this admits only a single
/// half-open probe so a peer whose lock service is still genuinely overloaded cannot suffer a
/// thundering herd, while a peer recovering from a network partition or volume proxy blackhole
/// serves the next lock request immediately instead of waiting out stale exponential backoff.
pub(crate) fn expedite_lock_probe_for_peer(peer_addr: &str) {
    // Match RemoteClient::new exactly. A TCP recovery on one transport is
    // not evidence for a different scheme or port with the same host.
    let key = rustfs_io_metrics::internode_metrics::normalize_peer_key(peer_addr);
    let mut peers = lock_peer_channel_health()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(health) = peers.get_mut(key) {
        health.consecutive_timeouts = 0;
        health.last_ping_failed = false;
        if let Some(until) = health.request_backoff_until.as_mut() {
            *until = (*until).min(Instant::now());
        }
    }
}

fn timeout_log_health() -> &'static Mutex<HashMap<(String, &'static str), TimeoutLogHealth>> {
    static HEALTH: OnceLock<Mutex<HashMap<(String, &'static str), TimeoutLogHealth>>> = OnceLock::new();
    HEALTH.get_or_init(Mutex::default)
}

fn with_lock_peer_health<R>(addr: &str, update: impl FnOnce(&mut LockPeerChannelHealth) -> R) -> R {
    let mut peers = lock_peer_channel_health()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(health) = peers.get_mut(addr) {
        return update(health);
    }
    update(peers.entry(addr.to_string()).or_default())
}

pub(crate) fn reset_lock_peer_health_for_audience(audience: &str) {
    if audience.is_empty() {
        return;
    }
    let mut peers = lock_peer_channel_health()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for (addr, health) in peers.iter_mut() {
        let matches = addr
            .parse::<http::Uri>()
            .ok()
            .and_then(|uri| {
                uri.authority()
                    .map(|a| crate::cluster::rpc::http_auth::normalize_tonic_rpc_audience(a.as_str()))
            })
            .and_then(std::result::Result::ok)
            .is_some_and(|normalized| normalized == audience);
        if matches {
            health.consecutive_timeouts = 0;
            health.request_consecutive_timeouts = 0;
            health.request_backoff_until = None;
            health.request_backoff = Duration::ZERO;
            health.request_probe_generation = None;
            health.last_ping_failed = false;
        }
    }
}

#[cfg(test)]
fn lock_peer_health_for_test(addr: &str) -> LockPeerChannelHealth {
    lock_peer_channel_health()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .get(addr)
        .copied()
        .unwrap_or_default()
}

#[cfg(test)]
fn reset_lock_peer_health_for_test(addr: &str) {
    lock_peer_channel_health()
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .remove(addr);
}

#[cfg(test)]
type EvictionPause = (tokio::sync::oneshot::Sender<()>, tokio::sync::oneshot::Receiver<()>);

#[cfg(test)]
fn eviction_pauses_for_test() -> &'static Mutex<HashMap<String, EvictionPause>> {
    static PAUSES: OnceLock<Mutex<HashMap<String, EvictionPause>>> = OnceLock::new();
    PAUSES.get_or_init(Mutex::default)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvictionTrigger {
    /// The caller's deadline expired while the stream was still open.
    Timeout,
    /// The transport itself reported the failure (refused, reset, GOAWAY, ...).
    Transport,
}

impl EvictionTrigger {
    fn as_str(self) -> &'static str {
        match self {
            Self::Timeout => "timeout",
            Self::Transport => "transport",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EvictionVerdict {
    Evict,
    /// The peer completed a lock RPC within the liveness window: slow, not gone.
    PeerRecentlyServed,
    /// The channel was re-dialed within the cooldown; let it prove itself first.
    CoolingDown,
}

impl EvictionVerdict {
    fn as_str(self) -> &'static str {
        match self {
            Self::Evict => "evict",
            Self::PeerRecentlyServed => "peer_recently_served",
            Self::CoolingDown => "cooling_down",
        }
    }
}

/// Decide whether a failed lock RPC may evict the shared channel to its peer.
fn eviction_verdict(
    health: &LockPeerChannelHealth,
    now: Instant,
    trigger: EvictionTrigger,
    liveness_window: Duration,
    cooldown: Duration,
) -> EvictionVerdict {
    if trigger == EvictionTrigger::Timeout
        && health
            .last_success
            .is_some_and(|at| now.saturating_duration_since(at) < liveness_window)
    {
        return EvictionVerdict::PeerRecentlyServed;
    }
    if health
        .last_eviction
        .is_some_and(|at| now.saturating_duration_since(at) < cooldown)
    {
        return EvictionVerdict::CoolingDown;
    }
    EvictionVerdict::Evict
}

/// Use exactly the same conservative interpretation in foreground and late cleanup.
fn batch_acquire_outcome(lock_id: &LockId, lock_type: LockType, result: Option<&GenerallyLockResult>) -> BatchAcquireOutcome {
    let ambiguous = |message: String| BatchAcquireOutcome::Ambiguous {
        error: LockError::internal(message),
        cleanup_owned_by_client: false,
    };
    let Some(result) = result else {
        return ambiguous("Lock batch response missing entry".to_string());
    };
    let Ok(status) = LockAcquireStatus::try_from(result.acquire_status) else {
        return ambiguous("Unknown remote lock acquire status".to_string());
    };
    if result.release_status != LockReleaseStatus::Unspecified as i32 {
        return ambiguous("Lock batch response contains a release status".to_string());
    }
    if result.success {
        if status != LockAcquireStatus::Unspecified || result.error_info.is_some() {
            return ambiguous("Contradictory remote lock grant".to_string());
        }
        let lock_info = match result.lock_info.as_deref() {
            Some(json) => match serde_json::from_str::<LockInfo>(json) {
                Ok(info) if info.id == *lock_id && info.resource == lock_id.resource && info.lock_type == lock_type => {
                    Some(Box::new(info))
                }
                _ => {
                    return ambiguous("Remote lock grant does not match the requested identity".to_string());
                }
            },
            None => None,
        };
        // Legacy peers report a valid grant with no acquire_status or lock_info.
        return BatchAcquireOutcome::Granted {
            lock_info,
            wait_time: Duration::ZERO,
            cache_fence_stamp: decode_cache_fence_stamp(result.cache_fence_stamp.as_ref()),
        };
    }
    if result.lock_info.is_some() {
        return ambiguous("Remote no-grant response contains lock information".to_string());
    }
    let error = LockError::internal(
        result
            .error_info
            .clone()
            .unwrap_or_else(|| "Lock acquisition failed on remote server".to_string()),
    );
    match status {
        LockAcquireStatus::RetryableNoGrant => BatchAcquireOutcome::RetryableNoGrant { error },
        LockAcquireStatus::RejectedNoGrant => BatchAcquireOutcome::TerminalNoGrant { error },
        LockAcquireStatus::Unspecified => BatchAcquireOutcome::Ambiguous {
            error,
            cleanup_owned_by_client: false,
        },
    }
}

fn cleanup_outcome(success: bool, error_info: Option<&str>, release_status: i32) -> Result<LockCleanupOutcome> {
    let status =
        LockReleaseStatus::try_from(release_status).map_err(|_| LockError::internal("Unknown remote lock release status"))?;
    match status {
        LockReleaseStatus::AlreadyAbsent if !success => Ok(LockCleanupOutcome::AlreadyAbsent),
        LockReleaseStatus::Released if success && error_info.is_none() => Ok(LockCleanupOutcome::Released),
        LockReleaseStatus::Unspecified => {
            if let Some(error) = error_info {
                Err(LockError::internal(error))
            } else if success {
                Ok(LockCleanupOutcome::Released)
            } else {
                Ok(LockCleanupOutcome::Unconfirmed)
            }
        }
        _ => Err(LockError::internal("Inconsistent remote lock release status")),
    }
}

#[derive(Clone, Copy)]
enum AcquisitionCleanup {
    Confirmed,
    Uncertain,
}

// A single PUT can release several locks together. Keep small bursts on
// the unary path. After a burst, collect smaller groups briefly, but
// leave room for two slow releases and two new callers to run directly.
const DIRECT_UNLOCKS: usize = 8;
const BUSY_DIRECT_UNLOCKS: usize = 4;
const BUSY_UNLOCK_WINDOW: usize = 32;
const MAX_UNLOCK_BATCH: usize = 32;
// Ordinary release bursts can batch without delaying any new votes.
const FOLLOWER_RELEASE_BACKLOG: usize = 16;

// Keep the common channel payload small. All waiters on a failed RPC
// share its error until they resume their own cleanup.
#[derive(Clone)]
enum UnlockReply {
    RetryUnary,
    Outcome(LockCleanupOutcome),
    Failed(Arc<LockError>),
}

type PendingUnlock = (LockId, oneshot::Sender<UnlockReply>);

#[derive(Default)]
struct UnlockQueue {
    active: AtomicUsize,
    busy_remaining: AtomicUsize,
    pending: parking_lot::Mutex<Vec<PendingUnlock>>,
}

impl UnlockQueue {
    fn should_batch(&self, active: usize) -> bool {
        if active >= DIRECT_UNLOCKS {
            self.busy_remaining.store(BUSY_UNLOCK_WINDOW, Ordering::Relaxed);
            return true;
        }

        // Count unary calls too, so the lower threshold expires even if
        // traffic drops. Only the pending mutex protects the queued IDs.
        self.busy_remaining
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| left.checked_sub(1))
            .is_ok()
            && active >= BUSY_DIRECT_UNLOCKS
    }
}

struct UnlockAttempt<'a>(&'a AtomicUsize);

impl Drop for UnlockAttempt<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

struct UnlockCollector {
    client: RemoteClient,
    collecting: bool,
}

impl UnlockCollector {
    async fn dispatch(mut self) {
        tokio::task::yield_now().await;
        let mut pending = std::mem::take(&mut *self.client.unlocks.pending.lock());
        self.collecting = false;
        pending.retain(|(_, tx)| !tx.is_closed());
        if pending.len() == 1 {
            for (_, tx) in pending {
                let _ = tx.send(UnlockReply::RetryUnary);
            }
        } else if !pending.is_empty() {
            self.client.dispatch_unlocks(pending).await;
        }
    }
}

impl Drop for UnlockCollector {
    fn drop(&mut self) {
        if self.collecting {
            // Runtime shutdown can drop the task before its first poll.
            let pending = std::mem::take(&mut *self.client.unlocks.pending.lock());
            for (_, tx) in pending {
                let _ = tx.send(UnlockReply::RetryUnary);
            }
        }
    }
}

/// Remote lock client implementation
#[derive(Clone)]
pub struct RemoteClient {
    addr: String,
    unlocks: Arc<UnlockQueue>,
}

impl std::fmt::Debug for RemoteClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteClient").field("addr", &self.addr).finish()
    }
}

impl RemoteClient {
    const ONLINE_CHECK_RESOURCE: &'static str = "health-lock-online";

    fn record_release_ack(&self, lock_id: &LockId, outcome: LockCleanupOutcome) {
        tracing::trace!(
            target: "rustfs_ecstore::object_lock_diag",
            event = EVENT_NAMESPACE_LOCK_RELEASE,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
            state = "acknowledged",
            result = match outcome {
                LockCleanupOutcome::Released => "released",
                LockCleanupOutcome::AlreadyAbsent => "already_absent",
                LockCleanupOutcome::Unconfirmed => "unconfirmed",
            },
            peer_kind = "remote",
            lock_id = %lock_id,
            peer = %self.addr,
            "Remote namespace lock release acknowledged"
        );
    }

    pub fn new(mut endpoint: String) -> Self {
        endpoint.truncate(rustfs_io_metrics::internode_metrics::normalize_peer_key(&endpoint).len());
        Self {
            addr: endpoint,
            unlocks: Arc::default(),
        }
    }

    fn ping_body() -> Bytes {
        static BODY: OnceLock<Bytes> = OnceLock::new();
        BODY.get_or_init(|| {
            let mut fbb = flatbuffers::FlatBufferBuilder::new();
            let payload = fbb.create_vector(b"health-check");
            let mut builder = PingBodyBuilder::new(&mut fbb);
            builder.add_payload(payload);
            let root = builder.finish();
            fbb.finish(root, None);
            Bytes::copy_from_slice(fbb.finished_data())
        })
        .clone()
    }

    fn build_ping_request() -> PingRequest {
        PingRequest {
            version: 1,
            body: Self::ping_body(),
        }
    }

    #[cfg(test)]
    fn build_fresh_ping_request_for_test() -> PingRequest {
        let mut fbb = flatbuffers::FlatBufferBuilder::new();
        let payload = fbb.create_vector(b"health-check");
        let mut builder = PingBodyBuilder::new(&mut fbb);
        builder.add_payload(payload);
        let root = builder.finish();
        fbb.finish(root, None);

        PingRequest {
            version: 1,
            body: Bytes::copy_from_slice(fbb.finished_data()),
        }
    }

    /// Create a minimal LockRequest for unlock operations using only lock_id
    fn create_unlock_request(lock_id: &LockId) -> LockRequest {
        LockRequest {
            lock_id: lock_id.clone(),
            resource: lock_id.resource.clone(),
            lock_type: LockType::Exclusive, // Type doesn't matter for unlock
            owner: String::new(),           // Owner not needed, server uses lock_id
            acquire_timeout: std::time::Duration::from_secs(30),
            ttl: std::time::Duration::from_secs(300),
            metadata: LockMetadata::default(),
            priority: LockPriority::Normal,
            deadlock_detection: false,
            suppress_contention_logs: false,
            refresh_interval: None,
            cache_fence_stamp_requested: false,
            owner_incarnation: None,
        }
    }

    async fn get_client_checked(
        &self,
    ) -> std::result::Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, (LockError, bool)>
    {
        // P3-2 offline bypass (now covering the lock path too): fast-fail a peer already marked
        // offline instead of paying the connect timeout, so dsync reaches quorum sooner. Does not
        // change quorum; the self-healing re-probe keeps the peer recoverable.
        if let Some(reason) = crate::cluster::rpc::remote_disk::internode_offline_bypass_reason(&self.addr) {
            return Err((LockError::internal(reason), true));
        }
        self.get_client_for_cleanup().await.map_err(|err| (err, false))
    }

    pub async fn get_client(&self) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>> {
        self.get_client_checked().await.map_err(|(err, _)| err)
    }

    async fn get_client_for_cleanup(
        &self,
    ) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>> {
        // Unlock and late-release cleanup RPCs intentionally bypass `internode_offline_bypass_reason`
        // so that as soon as a partitioned or paused peer becomes reachable again, pending lock
        // releases clear immediately instead of waiting for `remote_disk`'s periodic health monitor.
        node_service_time_out_client(&self.addr, TonicInterceptor::Signature(gen_tonic_signature_interceptor()))
            .await
            .map_err(|err| LockError::internal(format!("can not get client, err: {err}")))
    }

    fn is_scanner_leader_lock(resource_summary: &str) -> bool {
        resource_summary == ".rustfs.sys/leader.lock@latest"
    }

    /// Classify a `tonic::Status` as a transport-level failure of the cached channel.
    ///
    /// Only genuine connection problems (connect refused/reset, keepalive/deadline
    /// on the channel itself, cancelled in-flight streams) justify evicting and
    /// re-dialing the cached channel. A broken transport surfaces either as one of
    /// the codes below or carries the underlying hyper/h2 error as its `source`.
    ///
    /// Server-produced application statuses (`Unauthenticated`/`PermissionDenied`
    /// from the signature interceptor, `Internal`/`FailedPrecondition` when the
    /// peer's lock service is not ready yet, `InvalidArgument`, `ResourceExhausted`,
    /// `Unimplemented`, ...) are reconstructed from grpc-status trailers on the
    /// client and have no `source`. Evicting the channel for those cannot help —
    /// the channel is healthy — and only churns the connection while advancing the
    /// peer toward the offline threshold. See issue #4567.
    fn is_transport_failure(status: &tonic::Status) -> bool {
        use tonic::Code;
        // A valid stale-epoch request is rejected before execution. Its signed
        // response refreshes the peer epoch on the existing healthy channel.
        let epoch_rejection = status.code() == Code::Unavailable && status.message() == "RPC boot epoch changed";
        std::error::Error::source(status).is_some()
            || (!epoch_rejection
                && matches!(
                    status.code(),
                    Code::Unavailable | Code::DeadlineExceeded | Code::Unknown | Code::Cancelled
                ))
    }

    async fn evict_connection(&self, op: &'static str, reason: &str, resource_summary: &str, trigger: EvictionTrigger) {
        let log_level = if Self::is_scanner_leader_lock(resource_summary) {
            debug!(
                addr = %self.addr,
                op,
                reason,
                resource_summary,
                "Evicting cached remote lock connection for scanner leader-lock RPC failure"
            );
            ConnectionEvictionLogLevel::Debug
        } else {
            warn!(
                addr = %self.addr,
                op,
                reason,
                resource_summary,
                "Evicting cached remote lock connection after RPC failure"
            );
            ConnectionEvictionLogLevel::Warn
        };
        let rebuild_reason = match trigger {
            EvictionTrigger::Timeout => ChannelRebuildReason::LockTimeout,
            EvictionTrigger::Transport => ChannelRebuildReason::LockTransport,
        };
        evict_failed_connection_with_reason(&self.addr, rebuild_reason, log_level).await;
    }

    fn summarize_resources(requests: &[LockRequest]) -> String {
        const LIMIT: usize = 3;
        let mut resources = requests
            .iter()
            .take(LIMIT)
            .map(|request| request.resource.to_string())
            .collect::<Vec<_>>();
        if requests.len() > LIMIT {
            resources.push(format!("... (+{} more)", requests.len() - LIMIT));
        }
        resources.join(", ")
    }

    fn rpc_timeout() -> Duration {
        Duration::from_millis(
            rustfs_utils::get_env_u64(
                rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS,
                rustfs_config::DEFAULT_OBJECT_LOCK_RPC_TIMEOUT_MS,
            )
            .max(1),
        )
    }

    fn online_check_timeout() -> Duration {
        Duration::from_millis(
            rustfs_utils::get_env_u64(
                rustfs_config::ENV_HEALTH_LOCK_ONLINE_TIMEOUT_MS,
                rustfs_config::DEFAULT_HEALTH_LOCK_ONLINE_TIMEOUT_MS,
            )
            .max(1),
        )
    }

    fn eviction_cooldown() -> Duration {
        Duration::from_millis(rustfs_utils::get_env_u64(
            rustfs_config::ENV_OBJECT_LOCK_RPC_EVICTION_COOLDOWN_MS,
            rustfs_config::DEFAULT_OBJECT_LOCK_RPC_EVICTION_COOLDOWN_MS,
        ))
    }

    fn detached_rpc_limit() -> usize {
        rustfs_utils::get_env_usize(
            rustfs_config::ENV_OBJECT_LOCK_RPC_DETACHED_LIMIT,
            rustfs_config::DEFAULT_OBJECT_LOCK_RPC_DETACHED_LIMIT,
        )
    }

    fn request_limit() -> usize {
        rustfs_utils::get_env_usize(
            rustfs_config::ENV_OBJECT_LOCK_RPC_REQUEST_LIMIT,
            rustfs_config::DEFAULT_OBJECT_LOCK_RPC_REQUEST_LIMIT,
        )
        .max(1)
    }

    fn liveness_window(deadline: Duration) -> Duration {
        deadline.saturating_mul(LOCK_RPC_LIVENESS_WINDOW_DEADLINES)
    }

    fn record_rpc_success(&self, op: &'static str, admission: Option<LockRequestAdmission>) {
        let now = Instant::now();
        with_lock_peer_health(&self.addr, |health| {
            health.last_success = Some(now);
            health.consecutive_timeouts = 0;
            if is_request_breaker_operation(op) && admission.is_some_and(|admission| health.accepts_request_result(admission)) {
                health.request_consecutive_timeouts = 0;
                health.request_backoff_until = None;
                health.request_backoff = Duration::ZERO;
                health.request_probe_generation = None;
                health.last_ping_failed = false;
            } else if op == "ping" && health.last_ping_failed {
                health.last_ping_failed = false;
                if let Some(until) = health.request_backoff_until.as_mut()
                    && *until > now
                {
                    *until = now;
                }
            }
        });
        // A successful lock RPC over a cached or fresh channel proves the peer is
        // reachable; reconcile the internode peer-health gauge so it does not stay
        // stale when no fresh dial fires (issue #9119).
        rustfs_io_metrics::internode_metrics::record_peer_reachable_if_offline(&self.addr);
    }

    fn note_ping_failure(&self) {
        with_lock_peer_health(&self.addr, |health| {
            health.last_ping_failed = true;
        });
    }

    fn admit_late_release(&self) -> bool {
        with_lock_peer_health(&self.addr, |health| {
            if health.late_release_in_flight >= LATE_RELEASE_IN_FLIGHT_LIMIT {
                false
            } else {
                health.late_release_in_flight += 1;
                true
            }
        })
    }

    fn release_late_release(&self) {
        with_lock_peer_health(&self.addr, |health| {
            health.late_release_in_flight = health.late_release_in_flight.saturating_sub(1);
        });
    }

    /// Admit a new lock acquisition unless this peer is in the request-level
    /// backoff window. A single half-open probe is allowed after the window;
    /// channel liveness and request admission are deliberately separate.
    fn admit_lock_request(&self, op: &'static str) -> Option<LockRequestAdmission> {
        if !is_request_breaker_operation(op) {
            return Some(LockRequestAdmission::Normal(0));
        }

        let now = Instant::now();
        let (admission, suppression_reason, snapshot) = with_lock_peer_health(&self.addr, |health| {
            let degraded = health.request_backoff_until.is_some() || health.request_consecutive_timeouts > 0;
            if degraded && health.request_in_flight >= Self::request_limit() {
                return (None, "in_flight_limit", Some(*health));
            }
            let Some(until) = health.request_backoff_until else {
                health.request_in_flight += 1;
                return (Some(LockRequestAdmission::Normal(health.request_generation)), "none", None);
            };
            if now < until || health.request_probe_generation.is_some() {
                return (None, "breaker_open", Some(*health));
            }
            health.request_generation = health.request_generation.wrapping_add(1);
            let generation = health.request_generation;
            health.request_probe_generation = Some(generation);
            health.request_in_flight += 1;
            (Some(LockRequestAdmission::Probe(generation)), "none", None)
        });
        if admission.is_none() {
            rustfs_io_metrics::lock_metrics::record_remote_lock_request_suppressed(&self.addr, op, suppression_reason);
            let (log_warning, suppressed) = self.timeout_log_decision("breaker_suppressed", Self::rpc_timeout());
            if log_warning && let Some(health) = snapshot {
                let backoff_remaining_ms = health.request_backoff_until.map_or(0, |until| {
                    u64::try_from(until.saturating_duration_since(now).as_millis()).unwrap_or(u64::MAX)
                });
                warn!(
                    event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                    state = "request_suppressed",
                    addr = %self.addr,
                    op,
                    reason = suppression_reason,
                    request_in_flight = health.request_in_flight,
                    detached_rpcs = health.detached_rpcs,
                    probe_active = health.request_probe_generation.is_some(),
                    backoff_remaining_ms,
                    consecutive_timeouts = health.request_consecutive_timeouts,
                    suppressed,
                    "Remote lock request suppressed by peer breaker"
                );
            }
        }
        admission
    }

    fn admit_lock_request_guard(&self, op: &'static str) -> Option<LockRequestGuard<'_>> {
        self.admit_lock_request(op).map(|admission| LockRequestGuard {
            client: self,
            op,
            admission: Some(admission),
        })
    }

    fn release_lock_request(&self, op: &'static str, admission: Option<LockRequestAdmission>) {
        if is_request_breaker_operation(op) && admission.is_some() {
            with_lock_peer_health(&self.addr, |health| {
                health.request_in_flight = health.request_in_flight.saturating_sub(1);
                if admission.is_some_and(|admission| health.owns_probe(admission)) {
                    health.request_probe_generation = None;
                }
            });
        }
    }

    fn record_request_timeout(&self, op: &'static str, deadline: Duration, admission: Option<LockRequestAdmission>) {
        if !is_request_breaker_operation(op) {
            return;
        }
        let Some(admission) = admission else {
            return;
        };

        let now = Instant::now();
        with_lock_peer_health(&self.addr, |health| {
            // Once open, only the active probe may extend the backoff. Older
            // RPCs may still complete after this probe recovers the breaker.
            if !health.accepts_request_result(admission) {
                return;
            }
            health.request_consecutive_timeouts = health.request_consecutive_timeouts.saturating_add(1);
            if health.request_consecutive_timeouts < LOCK_RPC_REQUEST_BACKOFF_THRESHOLD {
                return;
            }

            let next = if health.request_backoff.is_zero() {
                (deadline / 4).clamp(Duration::from_millis(1), Duration::from_millis(500))
            } else {
                health.request_backoff.saturating_mul(2)
            };
            health.request_backoff = next.min(LOCK_RPC_REQUEST_BACKOFF_MAX);
            health.request_backoff_until = Some(now + health.request_backoff);
        });
    }

    fn timeout_log_decision(&self, op: &'static str, interval: Duration) -> (bool, u64) {
        let now = Instant::now();
        let mut peers = timeout_log_health().lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if peers.len() >= TIMEOUT_LOG_STATE_MAX {
            peers.retain(|_, state| {
                state
                    .last_logged
                    .is_some_and(|at| now.saturating_duration_since(at) < TIMEOUT_LOG_STATE_RETENTION)
            });
        }
        let key = (self.addr.clone(), op);
        if peers.len() >= TIMEOUT_LOG_STATE_MAX
            && !peers.contains_key(&key)
            && let Some(eviction_key) = peers.keys().next().cloned()
        {
            peers.remove(&eviction_key);
        }
        let state = peers.entry(key).or_default();
        if state
            .last_logged
            .is_some_and(|at| now.saturating_duration_since(at) < interval)
        {
            state.suppressed = state.suppressed.saturating_add(1);
            return (false, state.suppressed);
        }

        let suppressed = state.suppressed;
        state.last_logged = Some(now);
        state.suppressed = 0;
        (true, suppressed)
    }

    fn bounded_acquire_request(request: &LockRequest, deadline: Duration) -> LockRequest {
        let mut bounded = request.clone();
        bounded.acquire_timeout = bounded.acquire_timeout.min(deadline);
        if bounded.owner_incarnation.is_none() {
            bounded.owner_incarnation = Some(crate::cluster::rpc::http_auth::tonic_rpc_boot_epoch());
        }
        bounded
    }

    /// Apply the per-peer eviction policy after a failed RPC.
    async fn maybe_evict_connection(
        &self,
        op: &'static str,
        reason: &str,
        resource_summary: &str,
        trigger: EvictionTrigger,
        deadline: Duration,
    ) {
        #[cfg(test)]
        let pause = eviction_pauses_for_test()
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.addr);
        #[cfg(test)]
        if let Some((entered, resume)) = pause {
            let _ = entered.send(());
            let _ = resume.await;
        }

        let now = Instant::now();
        let cooldown = Self::eviction_cooldown();
        let liveness_window = Self::liveness_window(deadline);
        let (verdict, consecutive_timeouts) = with_lock_peer_health(&self.addr, |health| {
            if trigger == EvictionTrigger::Timeout {
                health.consecutive_timeouts = health.consecutive_timeouts.saturating_add(1);
            }
            let verdict = eviction_verdict(health, now, trigger, liveness_window, cooldown);
            if verdict == EvictionVerdict::Evict {
                health.last_eviction = Some(now);
            }
            (verdict, health.consecutive_timeouts)
        });
        if verdict == EvictionVerdict::Evict {
            rustfs_io_metrics::lock_metrics::record_remote_lock_channel_eviction(&self.addr, trigger.as_str());
            self.evict_connection(op, reason, resource_summary, trigger).await;
            return;
        }
        rustfs_io_metrics::lock_metrics::record_remote_lock_channel_eviction_suppressed(&self.addr, verdict.as_str());
        debug!(
            addr = %self.addr,
            op,
            resource_summary,
            trigger = trigger.as_str(),
            verdict = verdict.as_str(),
            consecutive_timeouts,
            "Keeping cached remote lock connection after RPC failure"
        );
    }

    /// Keep an abandoned RPC running instead of cancelling its stream.
    ///
    /// Dropping the future sends `RST_STREAM`; under load those resets pile up
    /// in the server's pending-accept queue until it answers `GOAWAY
    /// too_many_resets` and kills every stream on the connection. A detached
    /// stream keeps draining in the background, the number per peer is bounded,
    /// and if a stream stalls past [`DETACH_LATE_FAILURE_GRACE`] speculative
    /// `late_failure` cleanup starts on a fresh channel while the old stream
    /// continues draining.
    fn detach_rpc<T: Send + 'static>(
        &self,
        op: &'static str,
        resource_summary: &str,
        future: RpcFuture<T>,
        cleanup: RpcCleanup<'_, T>,
    ) {
        let RpcCleanup {
            late,
            late_failure,
            admission,
            batch_deadline: _,
            rpc_failed_without_response,
            failure_code: _,
        } = cleanup;
        let admission = admission.and_then(LockRequestGuard::into_admission);
        let limit = Self::detached_rpc_limit();
        let admitted = with_lock_peer_health(&self.addr, |health| {
            if health.detached_rpcs >= limit {
                false
            } else {
                health.detached_rpcs += 1;
                // Release the half-open probe slot as soon as a timed-out or cancelled probe is
                // detached to drain in the background. Otherwise a stalled dead TCP/HTTP2 socket
                // keeps `request_probe_generation` occupied after `request_backoff_until` expires
                // and blocks every subsequent lock attempt even after the peer recovers.
                if is_request_breaker_operation(op) && admission.is_some_and(|admission| health.owns_probe(admission)) {
                    health.request_probe_generation = None;
                }
                true
            }
        });
        if !admitted {
            drop(future);
            self.release_lock_request(op, admission);
            if let Some(rpc_failed) = rpc_failed_without_response.as_ref() {
                rpc_failed.store(true, Ordering::Release);
            }
            if let Some(late_failure) = late_failure {
                drop(tokio::spawn(late_failure(()).in_current_span()));
            }
            rustfs_io_metrics::lock_metrics::record_remote_lock_rpc_detached(op, "aborted");
            debug!(
                event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                state = "detached_budget_exhausted",
                addr = %self.addr,
                op,
                resource_summary,
                limit,
                "Abandoned remote lock RPC cancelled"
            );
            return;
        }
        rustfs_io_metrics::lock_metrics::record_remote_lock_rpc_detached(op, "detached");
        let addr = self.addr.clone();
        tokio::spawn(
            async move {
                let mut future = future;
                let mut late_failure = late_failure;
                let (outcome, speculative_cleanup) = if late_failure.is_some() {
                    match timeout(DETACH_LATE_FAILURE_GRACE, &mut future).await {
                        Ok(outcome) => (outcome, None),
                        Err(_) => {
                            let speculative = late_failure.take().map(|late_failure_fn| {
                                debug!(
                                    event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                                    state = "speculative_late_cleanup_started",
                                    addr = %addr,
                                    op,
                                    grace_ms = DETACH_LATE_FAILURE_GRACE.as_millis(),
                                    "Detached remote lock RPC exceeded grace window; starting speculative cleanup"
                                );
                                tokio::spawn(late_failure_fn(()).in_current_span())
                            });
                            (future.await, speculative)
                        }
                    }
                } else {
                    (future.await, None)
                };
                with_lock_peer_health(&addr, |health| {
                    health.detached_rpcs = health.detached_rpcs.saturating_sub(1);
                    if is_request_breaker_operation(op) && admission.is_some() {
                        health.request_in_flight = health.request_in_flight.saturating_sub(1);
                        if admission.is_some_and(|admission| health.owns_probe(admission)) {
                            health.request_probe_generation = None;
                        }
                    }
                });
                match outcome {
                    Ok(Ok(response)) => {
                        with_lock_peer_health(&addr, |health| {
                            health.last_success = Some(Instant::now());
                        });
                        rustfs_io_metrics::internode_metrics::record_peer_reachable_if_offline(&addr);
                        rustfs_io_metrics::lock_metrics::record_remote_lock_rpc_late_completion(op, "success");
                        if let Some(handle) = speculative_cleanup {
                            handle.abort();
                            let _ = handle.await;
                        }
                        if let Some(late) = late {
                            late(response).await;
                        }
                    }
                    Ok(Err(status)) => {
                        if let Some(rpc_failed) = rpc_failed_without_response.as_ref() {
                            rpc_failed.store(true, Ordering::Release);
                        }
                        if let Some(late_failure) = late_failure {
                            late_failure(()).await;
                        }
                        rustfs_io_metrics::lock_metrics::record_remote_lock_rpc_late_completion(op, "error");
                        debug!(
                            event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                            state = "late_rpc_failed",
                            addr = %addr,
                            op,
                            tonic_code = ?status.code(),
                            tonic_message = status.message(),
                            "Abandoned remote lock RPC failed"
                        );
                    }
                    Err(_) => {
                        if let Some(rpc_failed) = rpc_failed_without_response.as_ref() {
                            rpc_failed.store(true, Ordering::Release);
                        }
                        if let Some(late_failure) = late_failure {
                            late_failure(()).await;
                        }
                        rustfs_io_metrics::lock_metrics::record_remote_lock_rpc_late_completion(op, "join_error");
                        debug!(
                            event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                            state = "late_rpc_panicked",
                            addr = %addr,
                            op,
                            "Abandoned remote lock RPC panicked"
                        );
                    }
                }
            }
            .in_current_span(),
        );
    }

    fn late_release_hooks(
        &self,
        lock_id: LockId,
    ) -> (LateCompletion<Response<GenerallyLockResponse>>, LateFailure, Arc<AtomicBool>) {
        let already_settled = Arc::new(AtomicBool::new(false));
        let rpc_failed_without_response = Arc::new(AtomicBool::new(false));
        let client = self.clone();
        let late_settled = Arc::clone(&already_settled);
        let late_lock_id = lock_id.clone();
        let late: LateCompletion<Response<GenerallyLockResponse>> =
            Some(Box::new(move |response: Response<GenerallyLockResponse>| {
                Box::pin(async move {
                    if late_settled.load(Ordering::Acquire) {
                        return;
                    }
                    if response.get_ref().success {
                        let _ = client
                            .release_late_acquisitions(vec![late_lock_id], AcquisitionCleanup::Confirmed)
                            .await;
                    }
                })
            }));
        let late_failure = self.late_release_failure_hook_with_state(
            vec![lock_id],
            Some(already_settled),
            Some(Arc::clone(&rpc_failed_without_response)),
        );
        (late, late_failure, rpc_failed_without_response)
    }

    fn late_release_batch_hook_with_settled(
        &self,
        requests: Vec<(LockId, LockType)>,
        already_settled: Option<Arc<AtomicBool>>,
    ) -> LateCompletion<Response<BatchGenerallyLockResponse>> {
        let client = self.clone();
        Some(Box::new(move |response: Response<BatchGenerallyLockResponse>| {
            Box::pin(async move {
                if already_settled
                    .as_ref()
                    .is_some_and(|settled| settled.load(Ordering::Acquire))
                {
                    return;
                }
                let mut confirmed = Vec::new();
                let mut uncertain = Vec::new();
                for (idx, (lock_id, lock_type)) in requests.into_iter().enumerate() {
                    match batch_acquire_outcome(&lock_id, lock_type, response.get_ref().results.get(idx)) {
                        BatchAcquireOutcome::Granted { .. } => confirmed.push(lock_id),
                        BatchAcquireOutcome::Ambiguous { .. } => uncertain.push(lock_id),
                        BatchAcquireOutcome::RetryableNoGrant { .. } | BatchAcquireOutcome::TerminalNoGrant { .. } => {}
                    }
                }
                tokio::join!(
                    async {
                        if !confirmed.is_empty() {
                            let _ = client
                                .release_late_acquisitions(confirmed, AcquisitionCleanup::Confirmed)
                                .await;
                        }
                    },
                    async {
                        if !uncertain.is_empty() {
                            let _ = client
                                .release_late_acquisitions(uncertain, AcquisitionCleanup::Uncertain)
                                .await;
                        }
                    },
                );
            })
        }))
    }

    fn late_release_batch_hook(&self, requests: Vec<(LockId, LockType)>) -> LateCompletion<Response<BatchGenerallyLockResponse>> {
        self.late_release_batch_hook_with_settled(requests, None)
    }

    fn late_release_batch_hooks(
        &self,
        requests: Vec<(LockId, LockType)>,
    ) -> (LateCompletion<Response<BatchGenerallyLockResponse>>, LateFailure, Arc<AtomicBool>) {
        let already_settled = Arc::new(AtomicBool::new(false));
        let rpc_failed_without_response = Arc::new(AtomicBool::new(false));
        let lock_ids = requests.iter().map(|(lock_id, _)| lock_id.clone()).collect();
        let late = self.late_release_batch_hook_with_settled(requests, Some(Arc::clone(&already_settled)));
        let late_failure = self.late_release_failure_hook_with_state(
            lock_ids,
            Some(already_settled),
            Some(Arc::clone(&rpc_failed_without_response)),
        );
        (late, late_failure, rpc_failed_without_response)
    }

    fn late_release_failure_hook_with_state(
        &self,
        lock_ids: Vec<LockId>,
        already_settled: Option<Arc<AtomicBool>>,
        rpc_failed_without_response: Option<Arc<AtomicBool>>,
    ) -> LateFailure {
        let client = self.clone();
        Some(Box::new(move |_| {
            Box::pin(async move {
                // Absence cannot settle an acquisition whose grant is still
                // uncertain while the RPC is in flight. Once the RPC fails without
                // response, repeated authoritative absence can settle cleanly.
                if client
                    .release_late_acquisitions_with_rpc_status(
                        lock_ids,
                        AcquisitionCleanup::Uncertain,
                        rpc_failed_without_response,
                    )
                    .await
                    && let Some(settled) = already_settled
                {
                    settled.store(true, Ordering::Release);
                }
            })
        }))
    }

    fn late_release_failure_hook(&self, lock_ids: Vec<LockId>) -> LateFailure {
        self.late_release_failure_hook_with_state(lock_ids, None, None)
    }

    fn is_replay_capability_changed_error(err: &LockError) -> bool {
        err.to_string().contains("RPC peer replay capability changed")
    }

    fn is_pre_handler_replay_admission_exhausted(status: &tonic::Status) -> bool {
        status.code() == tonic::Code::ResourceExhausted
            && status
                .metadata()
                .get("x-rustfs-rpc-admission")
                .and_then(|value| value.to_str().ok())
                == Some("replay-cache")
    }

    fn is_pre_handler_replay_admission_error(err: &LockError) -> bool {
        err.to_string().contains("RPC replay admission exhausted")
    }

    async fn probe_peer_replay_capability(&self, budget: Duration) {
        let probe_timeout = budget.min(Self::online_check_timeout()).max(Duration::from_millis(50));
        let _ = crate::cluster::rpc::client::probe_authenticated_peer_boot_epoch_for_addr(&self.addr, probe_timeout).await;
    }

    async fn request_release_once(&self, lock_id: &LockId) -> Result<GenerallyLockResponse> {
        // The wire payload owns the serialized ID. Do not keep a second
        // owned LockRequest across connection setup and the RPC.
        let request_string = serde_json::to_string(&Self::create_unlock_request(lock_id))
            .map_err(|e| LockError::internal(format!("Failed to serialize request: {e}")))?;
        let mut client = self.get_client_for_cleanup().await?;
        let resource_summary = lock_id.resource.to_string();
        let mut req = Request::new(GenerallyLockRequest { args: request_string });
        attach_lock_mutation_body_digest(&mut req)?;
        Ok(self
            .execute_rpc(
                "release",
                &resource_summary,
                Self::rpc_timeout(),
                async move { client.un_lock(req).await },
                RpcCleanup::new(None, None, None),
            )
            .await?
            .into_inner())
    }

    async fn request_release(&self, lock_id: &LockId) -> Result<GenerallyLockResponse> {
        match self.request_release_once(lock_id).await {
            Err(err) if Self::is_replay_capability_changed_error(&err) => {
                self.probe_peer_replay_capability(Self::rpc_timeout()).await;
                self.request_release_once(lock_id).await
            }
            other => other,
        }
    }

    async fn request_release_batch_once(
        &self,
        lock_ids: &[LockId],
        failure_code: Option<&mut tonic::Code>,
    ) -> Result<BatchGenerallyLockResponse> {
        let unlock_requests = lock_ids.iter().map(Self::create_unlock_request).collect::<Vec<_>>();
        let mut client = self.get_client_for_cleanup().await?;
        let resource_summary = Self::summarize_resources(&unlock_requests);
        let mut req = Request::new(BatchGenerallyLockRequest {
            args: unlock_requests
                .iter()
                .map(|request| {
                    serde_json::to_string(request).map_err(|e| LockError::internal(format!("Failed to serialize request: {e}")))
                })
                .collect::<Result<Vec<_>>>()?,
        });
        attach_lock_mutation_body_digest(&mut req)?;

        Ok(self
            .execute_rpc(
                "release_batch",
                &resource_summary,
                Self::rpc_timeout(),
                async move { client.un_lock_batch(req).await },
                RpcCleanup {
                    failure_code,
                    ..RpcCleanup::new(None, None, None)
                },
            )
            .await?
            .into_inner())
    }

    async fn request_release_batch(
        &self,
        lock_ids: &[LockId],
        mut failure_code: Option<&mut tonic::Code>,
    ) -> Result<BatchGenerallyLockResponse> {
        match self.request_release_batch_once(lock_ids, failure_code.as_deref_mut()).await {
            Err(err) if Self::is_replay_capability_changed_error(&err) => {
                self.probe_peer_replay_capability(Self::rpc_timeout()).await;
                if let Some(code) = failure_code.as_deref_mut() {
                    *code = tonic::Code::Ok;
                }
                self.request_release_batch_once(lock_ids, failure_code).await
            }
            other => other,
        }
    }

    fn cleanup_batch_results<'a>(
        &'a self,
        lock_ids: &'a [LockId],
        results: &'a [GenerallyLockResult],
    ) -> impl Iterator<Item = Result<LockCleanupOutcome>> + 'a {
        lock_ids.iter().enumerate().map(move |(idx, lock_id)| {
            let Some(result) = results.get(idx) else {
                return Ok(LockCleanupOutcome::Unconfirmed);
            };
            let outcome = cleanup_outcome(result.success, result.error_info.as_deref(), result.release_status)?;
            if matches!(outcome, LockCleanupOutcome::Released | LockCleanupOutcome::AlreadyAbsent) {
                self.record_release_ack(lock_id, outcome);
            }
            Ok(outcome)
        })
    }

    async fn cleanup_single(&self, lock_id: &LockId) -> Result<LockCleanupOutcome> {
        let resp = self.request_release(lock_id).await?;
        let outcome = cleanup_outcome(resp.success, resp.error_info.as_deref(), resp.release_status)?;
        if matches!(outcome, LockCleanupOutcome::Released | LockCleanupOutcome::AlreadyAbsent) {
            self.record_release_ack(lock_id, outcome);
        }
        Ok(outcome)
    }

    async fn dispatch_unlocks(&self, pending: Vec<PendingUnlock>) {
        let (ids, senders): (Vec<_>, Vec<_>) = pending.into_iter().unzip();
        // Only peers without UnLockBatch need unary fallback. All other
        // failures belong to the caller's backoff loop.
        let mut code = tonic::Code::Ok;
        let response = self.request_release_batch(&ids, Some(&mut code)).await;
        match response {
            Ok(response) => {
                for (tx, result) in senders.into_iter().zip(self.cleanup_batch_results(&ids, &response.results)) {
                    let reply = match result {
                        Ok(outcome) => UnlockReply::Outcome(outcome),
                        Err(err) => UnlockReply::Failed(Arc::new(err)),
                    };
                    let _ = tx.send(reply);
                }
            }
            Err(err) => {
                let reply = if code == tonic::Code::Unimplemented {
                    UnlockReply::RetryUnary
                } else {
                    UnlockReply::Failed(Arc::new(err))
                };
                for tx in senders {
                    let _ = tx.send(reply.clone());
                }
            }
        }
    }

    async fn cleanup_busy(&self, lock_id: &LockId) -> Option<Result<LockCleanupOutcome>> {
        let (receiver, first) = {
            let mut pending = self.unlocks.pending.lock();
            if pending.len() >= MAX_UNLOCK_BATCH {
                return None;
            }
            let (tx, rx) = oneshot::channel();
            pending.push((lock_id.clone(), tx));
            (rx, pending.len() == 1)
        };
        if first {
            // A caller may stop polling at any await. The batch must keep
            // progressing even while that caller is parked or cancelled.
            let collector = UnlockCollector {
                client: self.clone(),
                collecting: true,
            };
            drop(tokio::spawn(collector.dispatch().in_current_span()));
        }
        match receiver.await {
            Ok(UnlockReply::RetryUnary) => None,
            Ok(UnlockReply::Outcome(outcome)) => Some(Ok(outcome)),
            Ok(UnlockReply::Failed(err)) => Some(Err(Arc::unwrap_or_clone(err))),
            Err(_) => Some(Err(LockError::internal("Batch unlock dispatcher cancelled"))),
        }
    }

    async fn cleanup_grants_batch(&self, lock_ids: &[LockId]) -> Result<Vec<LockCleanupOutcome>> {
        if lock_ids.is_empty() {
            return Ok(Vec::new());
        }
        let response = self.request_release_batch(lock_ids, None).await?;
        // The late-grant probe retries unconfirmed IDs without retrying
        // siblings that the peer has already confirmed.
        Ok(self
            .cleanup_batch_results(lock_ids, &response.results)
            .map(|item| item.unwrap_or(LockCleanupOutcome::Unconfirmed))
            .collect())
    }

    /// A confirmed late grant can settle on authoritative absence. An
    /// uncertain acquisition retains retries while the RPC may still be in
    /// flight, and settles early once the RPC has terminated without response
    /// and authoritative absence is confirmed (or the peer's boot epoch changes).
    async fn release_late_acquisitions(&self, lock_ids: Vec<LockId>, acquisition: AcquisitionCleanup) -> bool {
        self.release_late_acquisitions_with_rpc_status(lock_ids, acquisition, None)
            .await
    }

    async fn release_late_acquisitions_with_rpc_status(
        &self,
        lock_ids: Vec<LockId>,
        acquisition: AcquisitionCleanup,
        rpc_failed_without_response: Option<Arc<AtomicBool>>,
    ) -> bool {
        self.release_late_acquisitions_with_probe(lock_ids, acquisition, rpc_failed_without_response, |ids| async move {
            self.cleanup_grants_batch(&ids).await
        })
        .await
    }

    async fn release_late_acquisitions_with_probe<F, Fut>(
        &self,
        lock_ids: Vec<LockId>,
        acquisition: AcquisitionCleanup,
        rpc_failed_without_response: Option<Arc<AtomicBool>>,
        mut probe_batch: F,
    ) -> bool
    where
        F: FnMut(Vec<LockId>) -> Fut,
        Fut: Future<Output = Result<Vec<LockCleanupOutcome>>>,
    {
        if !self.admit_late_release() {
            rustfs_io_metrics::lock_metrics::record_remote_lock_late_release("failed");
            let (log_warning, suppressed_timeouts) = self.timeout_log_decision("late_release", Self::rpc_timeout());
            if log_warning {
                warn!(
                    event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                    state = "budget_exhausted",
                    addr = %self.addr,
                    count = lock_ids.len(),
                    outcome = "budget_exhausted",
                    suppressed_timeouts,
                    "Skipped late remote lock release because the cleanup budget is exhausted"
                );
            }
            return false;
        }
        let late_release_guard = LateReleaseGuard(self);

        let original_count = lock_ids.len();
        let initial_peer_boot_epoch = crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(&self.addr);
        let peer_boot_epoch_changed = || {
            initial_peer_boot_epoch.is_some_and(|initial| {
                crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(&self.addr)
                    .is_some_and(|current| current != initial)
            })
        };
        let mut pending: Vec<(LockId, u8)> = lock_ids.into_iter().map(|lock_id| (lock_id, 0)).collect();
        let mut outcome = "failed";
        for (attempt, delay) in std::iter::once(Duration::ZERO).chain(LATE_RELEASE_RETRY_DELAYS).enumerate() {
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let rpc_failed_before_probe = rpc_failed_without_response
                .as_ref()
                .is_some_and(|flag| flag.load(Ordering::Acquire));
            if matches!(acquisition, AcquisitionCleanup::Uncertain) && rpc_failed_before_probe && peer_boot_epoch_changed() {
                outcome = "released";
                break;
            }

            let ids: Vec<LockId> = pending.iter().map(|(lock_id, _)| lock_id.clone()).collect();
            match probe_batch(ids).await {
                Ok(released) => {
                    let epoch_changed = peer_boot_epoch_changed();
                    pending = pending
                        .into_iter()
                        .enumerate()
                        .filter_map(|(idx, (lock_id, absent_count))| {
                            let item_outcome = released.get(idx).copied().unwrap_or(LockCleanupOutcome::Unconfirmed);
                            match (acquisition, item_outcome) {
                                (
                                    AcquisitionCleanup::Confirmed,
                                    LockCleanupOutcome::Released | LockCleanupOutcome::AlreadyAbsent,
                                ) => None,
                                (AcquisitionCleanup::Confirmed, LockCleanupOutcome::Unconfirmed) => Some((lock_id, 0)),
                                (AcquisitionCleanup::Uncertain, LockCleanupOutcome::Released) => None,
                                (AcquisitionCleanup::Uncertain, LockCleanupOutcome::AlreadyAbsent) => {
                                    if rpc_failed_before_probe {
                                        if epoch_changed {
                                            return None;
                                        }
                                        let next_absent = absent_count.saturating_add(1);
                                        if next_absent >= UNCERTAIN_ABSENT_CONFIRMATIONS_AFTER_RPC_FAILURE {
                                            None
                                        } else {
                                            Some((lock_id, next_absent))
                                        }
                                    } else {
                                        Some((lock_id, 0))
                                    }
                                }
                                (AcquisitionCleanup::Uncertain, LockCleanupOutcome::Unconfirmed) => {
                                    if rpc_failed_before_probe && epoch_changed {
                                        None
                                    } else {
                                        Some((lock_id, 0))
                                    }
                                }
                            }
                        })
                        .collect();
                    if pending.is_empty() {
                        outcome = "released";
                        break;
                    }
                    outcome = if attempt == LATE_RELEASE_RETRY_DELAYS.len() {
                        "partial"
                    } else {
                        "failed"
                    };
                }
                Err(_) => {
                    for (_, absent_count) in &mut pending {
                        *absent_count = 0;
                    }
                    outcome = "failed";
                }
            }
        }
        drop(late_release_guard);
        rustfs_io_metrics::lock_metrics::record_remote_lock_late_release(outcome);
        if outcome == "released" {
            debug!(
                event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                state = "late_cleanup_completed",
                addr = %self.addr,
                count = original_count,
                "Confirmed cleanup of late remote lock acquisitions"
            );
            true
        } else {
            let (log_warning, suppressed_timeouts) = self.timeout_log_decision("late_release", Self::rpc_timeout());
            if log_warning {
                warn!(
                    event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                    state = "late_cleanup_unconfirmed",
                    addr = %self.addr,
                    count = original_count,
                    outcome,
                    suppressed_timeouts,
                    "Could not confirm cleanup of every late remote lock acquisition"
                );
            } else {
                debug!(
                    event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                    state = "warning_suppressed",
                    addr = %self.addr,
                    count = original_count,
                    outcome,
                    suppressed_timeouts,
                    "Suppressed repeated late remote lock cleanup warning"
                );
            }
            false
        }
    }

    async fn finish_rpc_eviction(
        &self,
        op: &'static str,
        reason: &str,
        resource_summary: &str,
        trigger: EvictionTrigger,
        deadline: Duration,
        background: bool,
    ) {
        if background {
            let client = self.clone();
            let reason = reason.to_owned();
            let resource_summary = resource_summary.to_owned();
            drop(tokio::spawn(
                async move {
                    client
                        .maybe_evict_connection(op, &reason, &resource_summary, trigger, deadline)
                        .await;
                }
                .in_current_span(),
            ));
        } else {
            self.maybe_evict_connection(op, reason, resource_summary, trigger, deadline)
                .await;
        }
    }

    async fn execute_rpc<T, Fut>(
        &self,
        op: &'static str,
        resource_summary: &str,
        deadline: Duration,
        future: Fut,
        cleanup: RpcCleanup<'_, T>,
    ) -> std::result::Result<T, LockError>
    where
        Fut: Future<Output = std::result::Result<T, tonic::Status>> + Send + 'static,
        T: Send + 'static,
    {
        self.execute_rpc_until(op, resource_summary, deadline, Instant::now() + deadline, false, future, cleanup)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn execute_rpc_until<T, Fut>(
        &self,
        op: &'static str,
        resource_summary: &str,
        rpc_timeout: Duration,
        rpc_deadline: Instant,
        caller_budget_truncated: bool,
        future: Fut,
        cleanup: RpcCleanup<'_, T>,
    ) -> std::result::Result<T, LockError>
    where
        Fut: Future<Output = std::result::Result<T, tonic::Status>> + Send + 'static,
        T: Send + 'static,
    {
        let deadline = rpc_deadline.saturating_duration_since(Instant::now());
        let batch_deadline = cleanup.batch_deadline.clone();
        let mut rpc = InFlightRpc {
            client: self,
            op,
            resource_summary,
            future: Some(AssertUnwindSafe(future).catch_unwind().boxed()),
            cleanup: Some(cleanup),
            span: tracing::Span::current(),
        };
        let mut outcome = match rpc.future.as_mut() {
            Some(future) => tokio::select! {
                // A response becoming ready on the deadline tick must not turn an
                // expired caller budget into a transport error and channel eviction.
                biased;
                _ = tokio::time::sleep_until(rpc_deadline) => None,
                outcome = future => Some(outcome),
            },
            None => {
                return Err(LockError::internal("remote lock RPC has no in-flight future"));
            }
        };
        if batch_deadline.is_some()
            && Instant::now() >= rpc_deadline
            && let Some(completed) = outcome.take()
        {
            // A single poll can finish synchronous work after the timer was
            // polled. Preserve that response for late cleanup instead of
            // accepting an expired grant or dropping its cleanup responsibility.
            rpc.future = Some(futures::future::ready(completed).boxed());
        }
        if !matches!(&outcome, Some(Ok(Ok(_))))
            && batch_deadline
                .as_ref()
                .is_some_and(BatchLockRpcDeadline::cancel_before_dispatch)
        {
            // Readiness, signing or the channel queue never sent this request's
            // payload. Cancellation proves no grant and must not open the peer's breaker.
            rpc.future.take();
            rpc.cleanup.take();
            return match outcome {
                Some(Ok(Err(status))) => Err(LockError::internal(format!("{op} RPC failed before dispatch: {status}"))),
                Some(Err(_)) => Err(LockError::internal(format!("{op} RPC future panicked before dispatch"))),
                _ => Err(LockError::timeout(
                    format!("remote lock RPC {op} before dispatch on {}", self.addr),
                    deadline,
                )),
            };
        }
        if outcome.is_some() {
            rpc.future.take();
        }
        let Some(RpcCleanup {
            late: _,
            late_failure,
            admission,
            batch_deadline: _,
            rpc_failed_without_response,
            failure_code,
        }) = rpc.cleanup.as_mut()
        else {
            return Err(LockError::internal("remote lock RPC has no cleanup owner"));
        };
        let token = admission.as_ref().and_then(|guard| guard.admission);
        let result = match outcome {
            Some(Ok(Ok(response))) => {
                self.record_rpc_success(op, token);
                Ok(response)
            }
            Some(Ok(Err(err))) => {
                if let Some(code) = failure_code {
                    **code = err.code();
                }
                let reason = err.to_string();
                if err.code() == tonic::Code::DeadlineExceeded {
                    if caller_budget_truncated {
                        debug!(
                            addr = %self.addr,
                            op,
                            caller_budget_ms = deadline.as_millis(),
                            rpc_timeout_ms = rpc_timeout.as_millis(),
                            resource_summary,
                            "Remote lock RPC hit truncated caller budget deadline exceeded; skipping peer breaker and eviction"
                        );
                        if let Some(rpc_failed) = rpc_failed_without_response.as_ref() {
                            rpc_failed.store(true, Ordering::Release);
                        }
                        if let Some(late_failure) = late_failure.take() {
                            drop(tokio::spawn(late_failure(()).in_current_span()));
                        }
                        return Err(LockError::timeout(format!("remote lock RPC {op} on {}", self.addr), deadline));
                    }
                    rustfs_io_metrics::lock_metrics::record_remote_lock_rpc_timeout(&self.addr, op);
                    self.record_request_timeout(op, rpc_timeout, token);
                    let (log_timeout, suppressed_timeouts) = self.timeout_log_decision(op, rpc_timeout);
                    if Self::is_scanner_leader_lock(resource_summary) {
                        debug!(
                            addr = %self.addr,
                            op,
                            timeout_ms = deadline.as_millis(),
                            resource_summary,
                            "Remote lock RPC returned deadline exceeded for scanner leader lock"
                        );
                    } else if log_timeout {
                        warn!(
                            addr = %self.addr,
                            op,
                            timeout_ms = deadline.as_millis(),
                            resource_summary,
                            suppressed_timeouts,
                            "Remote lock RPC returned deadline exceeded"
                        );
                    } else {
                        debug!(
                            addr = %self.addr,
                            op,
                            timeout_ms = deadline.as_millis(),
                            resource_summary,
                            suppressed_timeouts,
                            "Suppressed repeated remote lock RPC deadline"
                        );
                    }
                    if let Some(rpc_failed) = rpc_failed_without_response.as_ref() {
                        rpc_failed.store(true, Ordering::Release);
                    }
                    if let Some(late_failure) = late_failure.take() {
                        drop(tokio::spawn(late_failure(()).in_current_span()));
                    }
                    self.finish_rpc_eviction(
                        op,
                        &reason,
                        resource_summary,
                        EvictionTrigger::Timeout,
                        rpc_timeout,
                        batch_deadline.is_some(),
                    )
                    .await;
                    return Err(LockError::timeout(format!("remote lock RPC {op} on {}", self.addr), deadline));
                }
                // Only evict (and re-dial) the cached channel when the failure is a genuine
                // transport problem. A server-produced application status (auth denied, peer
                // lock service not ready, invalid args, ...) arrives on a perfectly healthy
                // channel; evicting it just churns the connection and pushes the peer toward
                // the offline threshold for no benefit. See issue #4567.
                let transport_failure = Self::is_transport_failure(&err);
                if transport_failure {
                    self.record_request_timeout(op, rpc_timeout, token);
                }
                if Self::is_scanner_leader_lock(resource_summary) {
                    debug!(
                        addr = %self.addr,
                        op,
                        timeout_ms = deadline.as_millis(),
                        resource_summary,
                        tonic_code = ?err.code(),
                        tonic_message = err.message(),
                        transport_failure,
                        "Remote lock RPC returned tonic error for scanner leader lock"
                    );
                } else if transport_failure {
                    let (log_failure, suppressed_failures) = self.timeout_log_decision(op, rpc_timeout);
                    if log_failure {
                        warn!(
                            addr = %self.addr,
                            op,
                            timeout_ms = deadline.as_millis(),
                            resource_summary,
                            tonic_code = ?err.code(),
                            tonic_message = err.message(),
                            transport_failure,
                            suppressed_failures,
                            "Remote lock RPC returned transport error"
                        );
                    } else {
                        debug!(
                            addr = %self.addr,
                            op,
                            timeout_ms = deadline.as_millis(),
                            resource_summary,
                            tonic_code = ?err.code(),
                            suppressed_failures,
                            "Suppressed repeated remote lock transport error"
                        );
                    }
                } else {
                    warn!(
                        addr = %self.addr,
                        op,
                        timeout_ms = deadline.as_millis(),
                        resource_summary,
                        tonic_code = ?err.code(),
                        tonic_message = err.message(),
                        transport_failure,
                        "Remote lock RPC returned tonic error"
                    );
                }
                let pre_handler_replay_exhausted = Self::is_pre_handler_replay_admission_exhausted(&err);
                if !pre_handler_replay_exhausted && (transport_failure || batch_deadline.is_some()) {
                    // A submitted batch's application error cannot prove that no item was granted,
                    // except when the peer's pre-handler auth interceptor rejected the RPC before
                    // execution (e.g. replay-cache admission exhaustion).
                    if let Some(rpc_failed) = rpc_failed_without_response.as_ref() {
                        rpc_failed.store(true, Ordering::Release);
                    }
                    if let Some(late_failure) = late_failure.take() {
                        drop(tokio::spawn(late_failure(()).in_current_span()));
                    }
                }
                if transport_failure {
                    self.finish_rpc_eviction(
                        op,
                        &reason,
                        resource_summary,
                        EvictionTrigger::Transport,
                        rpc_timeout,
                        batch_deadline.is_some(),
                    )
                    .await;
                }
                Err(LockError::internal(format!("{op} RPC failed: {reason}")))
            }
            Some(Err(_)) => {
                warn!(
                    event = EVENT_REMOTE_LOCK_RPC_CLEANUP,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_REMOTE_LOCK,
                    state = "rpc_panicked",
                    addr = %self.addr,
                    op,
                    resource_summary,
                    "Remote lock RPC panicked"
                );
                if let Some(rpc_failed) = rpc_failed_without_response.as_ref() {
                    rpc_failed.store(true, Ordering::Release);
                }
                if let Some(late_failure) = late_failure.take() {
                    drop(tokio::spawn(late_failure(()).in_current_span()));
                }
                Err(LockError::internal(format!("{op} RPC future panicked")))
            }
            None => {
                if caller_budget_truncated {
                    debug!(
                        addr = %self.addr,
                        op,
                        caller_budget_ms = deadline.as_millis(),
                        rpc_timeout_ms = rpc_timeout.as_millis(),
                        resource_summary,
                        "Remote lock RPC expired on truncated caller budget; detaching without peer breaker or eviction"
                    );
                    // Continue draining the abandoned stream for late cleanup without poisoning peer health.
                    drop(rpc);
                    return Err(LockError::timeout(format!("remote lock RPC {op} on {}", self.addr), deadline));
                }
                let reason = format!("RPC timed out after {deadline:?}");
                rustfs_io_metrics::lock_metrics::record_remote_lock_rpc_timeout(&self.addr, op);
                self.record_request_timeout(op, rpc_timeout, token);
                let (log_timeout, suppressed_timeouts) = self.timeout_log_decision(op, rpc_timeout);
                if Self::is_scanner_leader_lock(resource_summary) {
                    debug!(
                        addr = %self.addr,
                        op,
                        timeout_ms = deadline.as_millis(),
                        resource_summary,
                        "Remote lock RPC timed out for scanner leader lock"
                    );
                } else if log_timeout {
                    warn!(
                        addr = %self.addr,
                        op,
                        timeout_ms = deadline.as_millis(),
                        resource_summary,
                        suppressed_timeouts,
                        "Remote lock RPC timed out"
                    );
                } else {
                    debug!(
                        addr = %self.addr,
                        op,
                        timeout_ms = deadline.as_millis(),
                        resource_summary,
                        suppressed_timeouts,
                        "Suppressed repeated remote lock RPC timeout"
                    );
                }
                // Continue draining the abandoned stream while channel eviction waits.
                drop(rpc);
                self.finish_rpc_eviction(
                    op,
                    &reason,
                    resource_summary,
                    EvictionTrigger::Timeout,
                    rpc_timeout,
                    batch_deadline.is_some(),
                )
                .await;
                return Err(LockError::timeout(format!("remote lock RPC {op} on {}", self.addr), deadline));
            }
        };
        if rpc.future.is_none() {
            rpc.cleanup.take();
        }
        result
    }

    fn rpc_timeout_failure_response(request: &LockRequest, err: &LockError) -> LockResponse {
        LockResponse::failure(format!("Remote lock RPC timed out: {err}"), request.acquire_timeout)
    }

    fn rpc_failure_response(_request: &LockRequest, err: &LockError) -> LockResponse {
        LockResponse::failure(format!("Remote lock RPC failed: {err}"), Duration::ZERO)
    }

    fn rpc_backoff_failure_response(request: &LockRequest) -> LockResponse {
        LockResponse::failure("Remote lock RPC timed out: peer request breaker is open", request.acquire_timeout)
    }

    fn build_lock_info(request: &LockRequest, lock_info_json: Option<String>) -> LockInfo {
        if let Some(lock_info_json) = lock_info_json {
            match serde_json::from_str::<LockInfo>(&lock_info_json) {
                Ok(info) => info,
                Err(e) => {
                    warn!("Failed to deserialize lock_info from response: {}, using request data", e);
                    LockInfo {
                        id: request.lock_id.clone(),
                        resource: request.resource.clone(),
                        lock_type: request.lock_type,
                        status: LockStatus::Acquired,
                        owner: request.owner.clone(),
                        acquired_at: std::time::SystemTime::now(),
                        expires_at: std::time::SystemTime::now() + request.ttl,
                        last_refreshed: std::time::SystemTime::now(),
                        metadata: request.metadata.clone(),
                        priority: request.priority,
                        wait_start_time: None,
                    }
                }
            }
        } else {
            LockInfo {
                id: request.lock_id.clone(),
                resource: request.resource.clone(),
                lock_type: request.lock_type,
                status: LockStatus::Acquired,
                owner: request.owner.clone(),
                acquired_at: std::time::SystemTime::now(),
                expires_at: std::time::SystemTime::now() + request.ttl,
                last_refreshed: std::time::SystemTime::now(),
                metadata: request.metadata.clone(),
                priority: request.priority,
                wait_start_time: None,
            }
        }
    }

    fn unknown_lock_info(lock_id: &LockId) -> LockInfo {
        LockInfo {
            id: lock_id.clone(),
            resource: lock_id.resource.clone(),
            lock_type: LockType::Exclusive,
            status: LockStatus::Acquired,
            owner: "unknown".to_string(),
            acquired_at: std::time::SystemTime::now(),
            expires_at: std::time::SystemTime::now() + std::time::Duration::from_secs(3600),
            last_refreshed: std::time::SystemTime::now(),
            metadata: LockMetadata::default(),
            priority: LockPriority::Normal,
            wait_start_time: None,
        }
    }
    /// Treat a batch lock call as caller-truncated only when the caller's
    /// remaining deadline at entry is strictly less than half of `rpc_timeout`.
    /// Callers passing `Instant::now() + rpc_timeout` with a few milliseconds
    /// of pre-call setup (for example `client.is_local().await`) retain full
    /// timeout accounting, breaker escalation, and connection eviction on
    /// genuine hangs, while short retry-tail deadlines cannot poison healthy
    /// peer channels.
    fn is_caller_budget_truncated(remaining: Duration, rpc_timeout: Duration) -> bool {
        remaining < rpc_timeout / 2
    }

    async fn acquire_lock_once(&self, request: &LockRequest) -> Result<AcquireLockAttempt> {
        let Some(admission) = self.admit_lock_request_guard("lock") else {
            return Ok(AcquireLockAttempt::BreakerOpen);
        };

        let rpc_timeout = Self::rpc_timeout();
        let bounded_request = Self::bounded_acquire_request(request, rpc_timeout);
        let mut client = match self.get_client_checked().await {
            Ok(client) => client,
            Err((err, offline_bypassed)) => {
                // Local offline-bypass rejections return instantaneously before any RPC is
                // dispatched; do not record them as full RPC timeouts or poison the 30s
                // lock request breaker. Return `RpcErr` (matching `execute_rpc` and
                // `acquire_locks_batch_with_budget`) so `DistributedLock` classifies dial
                // and offline-bypass failures as retryable RPC errors rather than
                // `NonRetryable`.
                if !offline_bypassed {
                    self.record_request_timeout("lock", rpc_timeout, admission.admission);
                }
                return Ok(AcquireLockAttempt::RpcErr(err));
            }
        };
        let resource_summary = request.resource.to_string();
        let args = serde_json::to_string(&bounded_request)
            .map_err(|err| LockError::internal(format!("Failed to serialize request: {err}")))?;
        let mut req = Request::new(GenerallyLockRequest { args });
        req.set_timeout(rpc_timeout);
        attach_lock_mutation_body_digest(&mut req)?;
        let (late, late_failure, rpc_failed) = self.late_release_hooks(request.lock_id.clone());

        match self
            .execute_rpc(
                "lock",
                &resource_summary,
                rpc_timeout,
                async move { client.lock(req).await },
                RpcCleanup::new(late, late_failure, Some(admission)).with_rpc_failed_without_response(rpc_failed),
            )
            .await
        {
            Ok(resp) => Ok(AcquireLockAttempt::Success(resp.into_inner())),
            Err(err) => Ok(AcquireLockAttempt::RpcErr(err)),
        }
    }

    async fn refresh_once(&self, lock_id: &LockId) -> Result<GenerallyLockResponse> {
        let refresh_request = Self::create_unlock_request(lock_id);
        let mut client = self.get_client().await?;
        let resource_summary = refresh_request.resource.to_string();
        let mut req = Request::new(GenerallyLockRequest {
            args: serde_json::to_string(&refresh_request)
                .map_err(|e| LockError::internal(format!("Failed to serialize request: {e}")))?,
        });
        attach_lock_mutation_body_digest(&mut req)?;
        Ok(self
            .execute_rpc(
                "refresh",
                &resource_summary,
                Self::rpc_timeout(),
                async move { client.refresh(req).await },
                RpcCleanup::new(None, None, None),
            )
            .await?
            .into_inner())
    }

    async fn force_release_once(&self, lock_id: &LockId) -> Result<GenerallyLockResponse> {
        let force_request = Self::create_unlock_request(lock_id);
        let mut client = self.get_client().await?;
        let resource_summary = force_request.resource.to_string();
        let mut req = Request::new(GenerallyLockRequest {
            args: serde_json::to_string(&force_request)
                .map_err(|e| LockError::internal(format!("Failed to serialize request: {e}")))?,
        });
        attach_lock_mutation_body_digest(&mut req)?;
        Ok(self
            .execute_rpc(
                "force_release",
                &resource_summary,
                Self::rpc_timeout(),
                async move { client.force_un_lock(req).await },
                RpcCleanup::new(None, None, None),
            )
            .await?
            .into_inner())
    }

    async fn acquire_locks_batch_with_budget(
        &self,
        requests: &[LockRequest],
        rpc_timeout: Duration,
        rpc_deadline: Instant,
        caller_budget_truncated: bool,
    ) -> Vec<BatchAcquireOutcome> {
        if requests.is_empty() {
            return Vec::new();
        }
        let no_grant = |error: LockError| {
            requests
                .iter()
                .map(|_| BatchAcquireOutcome::RetryableNoGrant { error: error.clone() })
                .collect::<Vec<_>>()
        };

        for allow_capability_probe in [true, false] {
            let entered = Instant::now();
            let expired =
                || LockError::timeout(format!("remote lock RPC lock_batch before dispatch on {}", self.addr), rpc_timeout);
            if rpc_deadline <= entered {
                return no_grant(expired());
            }
            let admission = match self.admit_lock_request_guard("lock_batch") {
                Some(admission) => admission,
                None => {
                    return no_grant(LockError::internal("Remote lock RPC timed out: peer request breaker is open"));
                }
            };
            let mut client = match timeout_at(rpc_deadline, self.get_client()).await {
                Ok(Ok(client)) => client,
                Ok(Err(error)) => {
                    return no_grant(LockError::internal(format!("Remote lock RPC failed: {error}")));
                }
                Err(_) => return no_grant(expired()),
            };
            let remaining = rpc_deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return no_grant(expired());
            }
            // Leave half the available RPC budget for transport, encoding and response delivery.
            // One second bounds backend contention only; it is not an RPC deadline.
            let acquire_wait = (remaining / 2).min(Duration::from_secs(1));
            let bounded_requests = requests
                .iter()
                .map(|request| Self::bounded_acquire_request(request, acquire_wait))
                .collect::<Vec<_>>();
            let max_acquire_wait = bounded_requests
                .iter()
                .map(|request| request.acquire_timeout)
                .max()
                .unwrap_or_default();
            let args = match bounded_requests
                .iter()
                .map(|request| {
                    serde_json::to_string(request)
                        .map_err(|error| LockError::internal(format!("Failed to serialize request: {error}")))
                })
                .collect::<Result<Vec<_>>>()
            {
                Ok(args) => args,
                Err(error) => {
                    return requests
                        .iter()
                        .map(|_| BatchAcquireOutcome::TerminalNoGrant { error: error.clone() })
                        .collect();
                }
            };
            let mut req = Request::new(BatchGenerallyLockRequest { args });
            if let Err(error) = attach_lock_mutation_body_digest(&mut req) {
                return requests
                    .iter()
                    .map(|_| BatchAcquireOutcome::TerminalNoGrant {
                        error: LockError::internal(error.to_string()),
                    })
                    .collect();
            }
            // Encoding cannot be preempted, so recheck its consumed budget before submission.
            if rpc_deadline.saturating_duration_since(Instant::now()) <= max_acquire_wait {
                return no_grant(expired());
            }
            let dispatch = BatchLockRpcDeadline::new(rpc_deadline, max_acquire_wait);
            req.extensions_mut().insert(dispatch.clone());
            let identities = requests
                .iter()
                .map(|request| (request.lock_id.clone(), request.lock_type))
                .collect();
            let (late, late_failure, rpc_failed) = self.late_release_batch_hooks(identities);
            let resource_summary = Self::summarize_resources(requests);
            let response = match self
                .execute_rpc_until(
                    "lock_batch",
                    &resource_summary,
                    rpc_timeout,
                    rpc_deadline,
                    caller_budget_truncated,
                    async move { client.lock_batch(req).await },
                    RpcCleanup::new(late, late_failure, Some(admission))
                        .with_batch_deadline(dispatch.clone())
                        .with_rpc_failed_without_response(rpc_failed),
                )
                .await
            {
                Ok(response) => response.into_inner(),
                Err(error)
                    if !dispatch.was_dispatched()
                        && allow_capability_probe
                        && Self::is_replay_capability_changed_error(&error)
                        && Instant::now() < rpc_deadline =>
                {
                    let probe_budget = rpc_deadline.saturating_duration_since(Instant::now());
                    self.probe_peer_replay_capability(probe_budget).await;
                    continue;
                }
                Err(error) if !dispatch.was_dispatched() || Self::is_pre_handler_replay_admission_error(&error) => {
                    return no_grant(error);
                }
                Err(error) => {
                    return requests
                        .iter()
                        .map(|_| BatchAcquireOutcome::Ambiguous {
                            error: error.clone(),
                            cleanup_owned_by_client: true,
                        })
                        .collect();
                }
            };
            let mut uncertain = Vec::new();
            let outcomes: Vec<_> = requests
                .iter()
                .enumerate()
                .map(|(idx, request)| {
                    let outcome = batch_acquire_outcome(&request.lock_id, request.lock_type, response.results.get(idx));
                    if let BatchAcquireOutcome::Ambiguous { error, .. } = outcome {
                        uncertain.push(request.lock_id.clone());
                        BatchAcquireOutcome::Ambiguous {
                            error,
                            cleanup_owned_by_client: true,
                        }
                    } else {
                        outcome
                    }
                })
                .collect();
            if Instant::now() >= rpc_deadline {
                // Decoding per-item lock metadata is synchronous and can consume
                // the remaining budget after the transport future has completed.
                let identities = requests
                    .iter()
                    .map(|request| (request.lock_id.clone(), request.lock_type))
                    .collect();
                if let Some(late) = self.late_release_batch_hook(identities) {
                    drop(tokio::spawn(late(Response::new(response)).in_current_span()));
                }
                return outcomes
                    .into_iter()
                    .map(|outcome| match outcome {
                        BatchAcquireOutcome::Granted { .. } => BatchAcquireOutcome::Ambiguous {
                            error: LockError::timeout(format!("remote lock RPC lock_batch on {}", self.addr), rpc_timeout),
                            cleanup_owned_by_client: true,
                        },
                        outcome => outcome,
                    })
                    .collect();
            }
            if !uncertain.is_empty() {
                // Normal responses have consumed the late hook; establish a new owner before returning.
                if let Some(cleanup) = self.late_release_failure_hook(uncertain) {
                    drop(tokio::spawn(cleanup(()).in_current_span()));
                }
            }
            return outcomes;
        }

        no_grant(LockError::internal("Remote lock RPC peer capability recovery exhausted"))
    }
}

enum AcquireLockAttempt {
    BreakerOpen,
    Success(GenerallyLockResponse),
    RpcErr(LockError),
}

#[async_trait]
impl LockClient for RemoteClient {
    fn acquire_rpc_timeout(&self) -> Option<Duration> {
        Some(Self::rpc_timeout())
    }

    fn busy_release_count(&self) -> Option<usize> {
        let active = self.unlocks.active.load(Ordering::Relaxed);
        (active >= FOLLOWER_RELEASE_BACKLOG).then_some(active)
    }

    async fn acquire_lock(&self, request: &LockRequest) -> Result<LockResponse> {
        let attempt = match self.acquire_lock_once(request).await? {
            AcquireLockAttempt::RpcErr(err) if Self::is_replay_capability_changed_error(&err) => {
                self.probe_peer_replay_capability(Self::rpc_timeout()).await;
                self.acquire_lock_once(request).await?
            }
            other => other,
        };
        let resp = match attempt {
            AcquireLockAttempt::BreakerOpen => return Ok(Self::rpc_backoff_failure_response(request)),
            AcquireLockAttempt::Success(resp) => resp,
            AcquireLockAttempt::RpcErr(err @ LockError::Timeout { .. }) => {
                return Ok(Self::rpc_timeout_failure_response(request, &err));
            }
            AcquireLockAttempt::RpcErr(err) => return Ok(Self::rpc_failure_response(request, &err)),
        };

        // Check if the lock acquisition was successful
        if resp.success {
            let lock_info = Self::build_lock_info(request, resp.lock_info);
            match decode_cache_fence_stamp(resp.cache_fence_stamp.as_ref()) {
                Some(stamp) => Ok(LockResponse::success_with_cache_fence_stamp(lock_info, std::time::Duration::ZERO, stamp)),
                None => Ok(LockResponse::success(lock_info, std::time::Duration::ZERO)),
            }
        } else {
            // Lock acquisition failed
            Ok(LockResponse::failure(
                resp.error_info
                    .unwrap_or_else(|| "Lock acquisition failed on remote server".to_string()),
                std::time::Duration::ZERO,
            ))
        }
    }

    async fn acquire_locks_batch(&self, requests: &[LockRequest]) -> Result<Vec<LockResponse>> {
        let rpc_timeout = Self::rpc_timeout();
        let outcomes = self
            .acquire_locks_batch_with_budget(requests, rpc_timeout, Instant::now() + rpc_timeout, false)
            .await;
        Ok(requests
            .iter()
            .zip(outcomes)
            .map(|(request, outcome)| match outcome {
                BatchAcquireOutcome::Granted {
                    lock_info,
                    wait_time,
                    cache_fence_stamp,
                } => {
                    let lock_info = lock_info
                        .map(|info| *info)
                        .unwrap_or_else(|| Self::build_lock_info(request, None));
                    match cache_fence_stamp {
                        Some(stamp) => LockResponse::success_with_cache_fence_stamp(lock_info, wait_time, stamp),
                        None => LockResponse::success(lock_info, wait_time),
                    }
                }
                BatchAcquireOutcome::Ambiguous {
                    error: error @ LockError::Timeout { .. },
                    ..
                } => Self::rpc_timeout_failure_response(request, &error),
                BatchAcquireOutcome::Ambiguous { error, .. } => Self::rpc_failure_response(request, &error),
                BatchAcquireOutcome::RetryableNoGrant { error } | BatchAcquireOutcome::TerminalNoGrant { error } => {
                    // An explicit contention result is a normal backend failure, not a transport failure.
                    match error {
                        error @ LockError::Timeout { .. } => Self::rpc_timeout_failure_response(request, &error),
                        LockError::Internal { message } => LockResponse::failure(message, Duration::ZERO),
                        error => LockResponse::failure(error.to_string(), Duration::ZERO),
                    }
                }
            })
            .collect())
    }

    async fn acquire_locks_batch_until(&self, requests: &[LockRequest], total_deadline: Instant) -> Vec<BatchAcquireOutcome> {
        let entered = Instant::now();
        let rpc_timeout = Self::rpc_timeout();
        let full_rpc_deadline = entered.checked_add(rpc_timeout).unwrap_or(total_deadline);
        let remaining = total_deadline.saturating_duration_since(entered);
        let caller_budget_truncated = Self::is_caller_budget_truncated(remaining, rpc_timeout);
        let rpc_deadline = full_rpc_deadline.min(total_deadline);
        self.acquire_locks_batch_with_budget(requests, rpc_timeout, rpc_deadline, caller_budget_truncated)
            .await
    }

    async fn release(&self, lock_id: &LockId) -> Result<bool> {
        let resp = self.request_release(lock_id).await?;
        if let Some(error_info) = resp.error_info {
            return Err(LockError::internal(error_info));
        }
        if resp.success {
            self.record_release_ack(lock_id, LockCleanupOutcome::Released);
        }
        Ok(resp.success)
    }

    async fn cleanup_grant(&self, lock_id: &LockId) -> Result<LockCleanupOutcome> {
        let active = self.unlocks.active.fetch_add(1, Ordering::Relaxed);
        let _attempt = UnlockAttempt(&self.unlocks.active);
        if self.unlocks.should_batch(active)
            && let Some(outcome) = self.cleanup_busy(lock_id).await
        {
            return outcome;
        }
        self.cleanup_single(lock_id).await
    }

    async fn release_locks_batch(&self, lock_ids: &[LockId]) -> Result<Vec<bool>> {
        if lock_ids.is_empty() {
            return Ok(Vec::new());
        }
        let resp = self.request_release_batch(lock_ids, None).await?;
        Ok(lock_ids
            .iter()
            .enumerate()
            .map(|(idx, lock_id)| {
                let result = resp.results.get(idx);
                if result.is_some_and(|result| result.success && result.error_info.is_none()) {
                    self.record_release_ack(lock_id, LockCleanupOutcome::Released);
                }
                result.map(|result| result.success).unwrap_or(false)
            })
            .collect())
    }

    async fn refresh(&self, lock_id: &LockId) -> Result<bool> {
        debug!("remote refresh for {}", lock_id);
        let resp = match self.refresh_once(lock_id).await {
            Err(err) if Self::is_replay_capability_changed_error(&err) => {
                self.probe_peer_replay_capability(Self::rpc_timeout()).await;
                self.refresh_once(lock_id).await?
            }
            other => other?,
        };
        if let Some(error_info) = resp.error_info {
            return Err(LockError::internal(error_info));
        }
        Ok(resp.success)
    }

    async fn force_release(&self, lock_id: &LockId) -> Result<bool> {
        info!("remote force_release for {}", lock_id);
        let resp = match self.force_release_once(lock_id).await {
            Err(err) if Self::is_replay_capability_changed_error(&err) => {
                self.probe_peer_replay_capability(Self::rpc_timeout()).await;
                self.force_release_once(lock_id).await?
            }
            other => other?,
        };
        if let Some(error_info) = resp.error_info {
            return Err(LockError::internal(error_info));
        }
        Ok(resp.success)
    }

    async fn check_status(&self, lock_id: &LockId) -> Result<Option<LockInfo>> {
        info!("remote check_status for {}", lock_id);

        // Since there's no direct status query in the gRPC service,
        // we attempt a non-blocking lock acquisition to check if the resource is available
        let probe_lock_id = LockId::new_unique(&lock_id.resource);
        let rpc_timeout = Self::rpc_timeout();
        let status_request = Self::create_unlock_request(&probe_lock_id).with_ttl(rpc_timeout);
        let bounded_status_request = Self::bounded_acquire_request(&status_request, rpc_timeout);
        let resource_summary = status_request.resource.to_string();
        let mut client = self.get_client().await?;
        let args = serde_json::to_string(&bounded_status_request)
            .map_err(|e| LockError::internal(format!("Failed to serialize request: {e}")))?;

        // Try to acquire a very short-lived lock to test availability
        let mut req = Request::new(GenerallyLockRequest { args: args.clone() });
        req.set_timeout(rpc_timeout);
        attach_lock_mutation_body_digest(&mut req)?;
        // A probe lock granted after the deadline must not linger on the peer.
        let (late, late_failure, rpc_failed) = self.late_release_hooks(probe_lock_id);

        // Try exclusive lock first with very short timeout
        let resp = match self
            .execute_rpc(
                "check_status",
                &resource_summary,
                rpc_timeout,
                async move { client.lock(req).await },
                RpcCleanup::new(late, late_failure, None).with_rpc_failed_without_response(rpc_failed),
            )
            .await
        {
            Ok(response) => response.into_inner(),
            Err(_) => return Ok(Some(Self::unknown_lock_info(lock_id))),
        };

        if resp.success {
            // If we successfully acquired the lock, the resource was free.
            // Immediately release it on a best-effort basis.
            let mut release_req = Request::new(GenerallyLockRequest { args });
            release_req.set_timeout(rpc_timeout);
            attach_lock_mutation_body_digest(&mut release_req)?;
            if let Ok(mut client) = self.get_client().await {
                let _ = self
                    .execute_rpc(
                        "check_status_release",
                        &resource_summary,
                        Self::rpc_timeout(),
                        async move { client.un_lock(release_req).await },
                        RpcCleanup::new(None, None, None),
                    )
                    .await;
            }

            Ok(None)
        } else {
            // Lock acquisition failed, meaning someone is holding it.
            // We can't determine the exact details remotely, so return a generic status.
            Ok(Some(Self::unknown_lock_info(lock_id)))
        }
    }

    async fn get_stats(&self) -> Result<LockStats> {
        info!("remote get_stats from {}", self.addr);

        // Since there's no direct statistics endpoint in the gRPC service,
        // we return basic stats indicating this is a remote client
        let stats = LockStats {
            last_updated: std::time::SystemTime::now(),
            ..Default::default()
        };

        // We could potentially enhance this by:
        // 1. Keeping local counters of operations performed
        // 2. Adding a stats gRPC method to the service
        // 3. Querying server health endpoints

        // For now, return minimal stats indicating remote connectivity
        Ok(stats)
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }

    async fn is_online(&self) -> bool {
        let online_timeout = Self::online_check_timeout();
        let mut client = match timeout(online_timeout, self.get_client()).await {
            Ok(Ok(client)) => client,
            Ok(Err(err)) => {
                self.note_ping_failure();
                debug!(
                    addr = %self.addr,
                    timeout_ms = online_timeout.as_millis(),
                    error = %err,
                    "remote lock client online check failed"
                );
                return false;
            }
            Err(_) => {
                self.note_ping_failure();
                warn!(
                    addr = %self.addr,
                    timeout_ms = online_timeout.as_millis(),
                    "remote lock client online check timed out while dialing"
                );
                return false;
            }
        };
        let mut ping_req = Request::new(Self::build_ping_request());
        ping_req
            .extensions_mut()
            .insert(crate::cluster::rpc::client::ForceBootEpochProbe);
        match self
            .execute_rpc(
                "ping",
                Self::ONLINE_CHECK_RESOURCE,
                online_timeout,
                async move { client.ping(ping_req).await },
                RpcCleanup::new(None, None, None),
            )
            .await
        {
            Ok(_) => {
                debug!(addr = %self.addr, timeout_ms = online_timeout.as_millis(), "remote lock client is online");
                true
            }
            Err(err) => {
                self.note_ping_failure();
                debug!(
                    addr = %self.addr,
                    timeout_ms = online_timeout.as_millis(),
                    error = %err,
                    "remote lock client online check failed"
                );
                false
            }
        }
    }

    async fn is_local(&self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn remote_lock_client_uses_peer_authority() {
        for endpoint in ["https://[::1]:9000/mnt/drive-a", "https://[::1]:9000/mnt/drive-b"] {
            let client = RemoteClient::new(endpoint.to_owned());
            assert_eq!(client.addr, "https://[::1]:9000");
        }
    }

    #[test]
    fn cleanup_outcome_requires_authoritative_absence() {
        assert_eq!(
            cleanup_outcome(false, Some("diagnostic text is not a protocol"), LockReleaseStatus::AlreadyAbsent.into())
                .expect("structured absence is authoritative"),
            LockCleanupOutcome::AlreadyAbsent
        );
        assert!(cleanup_outcome(false, Some("lock not found for release"), LockReleaseStatus::Unspecified.into()).is_err());
        assert_eq!(
            cleanup_outcome(false, None, LockReleaseStatus::Unspecified.into()).expect("legacy result is uncertain"),
            LockCleanupOutcome::Unconfirmed
        );
        for status in [LockReleaseStatus::Unspecified, LockReleaseStatus::Released] {
            assert_eq!(
                cleanup_outcome(true, None, status.into()).expect("positive release ACK"),
                LockCleanupOutcome::Released
            );
        }
    }

    #[test]
    fn cleanup_outcome_rejects_inconsistent_and_unknown_statuses() {
        for (success, error, status) in [
            (true, None, LockReleaseStatus::AlreadyAbsent.into()),
            (false, None, LockReleaseStatus::Released.into()),
            (true, Some("backend error"), LockReleaseStatus::Released.into()),
            (true, None, 99),
            (false, Some("backend error"), 99),
        ] {
            assert!(
                cleanup_outcome(success, error, status).is_err(),
                "must retain cleanup ownership for status {status}"
            );
        }
    }

    #[test]
    fn unlock_batch_threshold_recovers_after_a_burst() {
        let queue = UnlockQueue::default();
        for active in 0..8 {
            assert!(!queue.should_batch(active));
        }
        assert!(queue.should_batch(8));
        for active in 0..4 {
            assert!(!queue.should_batch(active));
        }
        assert!(queue.should_batch(4));

        // A new burst refreshes the window. Even single unlocks consume it.
        assert!(queue.should_batch(8));
        for _ in 1..32 {
            assert!(!queue.should_batch(0));
        }
        assert!(queue.should_batch(4));
        assert!(!queue.should_batch(4));
        assert!(!queue.should_batch(7));
    }

    #[tokio::test]
    async fn quiet_unlocks_bypass_the_queue_and_cancelled_collectors_free_waiters() {
        ensure_test_rpc_secret();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pending-handshake peer");
        let client = RemoteClient::new(format!("http://{}", listener.local_addr().unwrap()));
        let other = client.clone();
        let count = DIRECT_UNLOCKS + MAX_UNLOCK_BATCH + 1;
        let ids: Vec<_> = (0..count + 2)
            .map(|i| LockId::new_unique(&ObjectKey::new("bucket", format!("cleanup-{i}"))))
            .collect();

        let (ids, quiet) = ids.split_at(count);
        // Hold the unary RPCs at the handshake. Poll once per call so the
        // collector cannot start dispatching until all other requests arrive.
        let collector_runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .expect("collector runtime");
        let mut calls = Vec::new();
        for (i, id) in ids.iter().enumerate() {
            // Only the collector runs on the runtime we shut down.
            let _entered = (i == DIRECT_UNLOCKS).then(|| collector_runtime.enter());
            let mut call = other.cleanup_grant(id);
            assert!(futures::poll!(&mut call).is_pending());
            calls.push(call);
            assert_eq!(client.busy_release_count(), (i + 1 >= FOLLOWER_RELEASE_BACKLOG).then_some(i + 1));
            let queued = (i + 1).saturating_sub(DIRECT_UNLOCKS).min(MAX_UNLOCK_BATCH);
            assert_eq!(client.unlocks.pending.lock().len(), queued);
            if !(DIRECT_UNLOCKS..DIRECT_UNLOCKS + MAX_UNLOCK_BATCH).contains(&i) {
                assert_eq!(
                    Arc::strong_count(&id.resource.object),
                    1,
                    "a unary unlock must release its serialized request before waiting on the peer"
                );
            }
        }
        assert_eq!(client.unlocks.active.load(Ordering::Relaxed), ids.len());
        collector_runtime.shutdown_background();
        drop(calls.remove(DIRECT_UNLOCKS));
        assert!(client.unlocks.pending.lock().is_empty());
        // The remaining waiters must leave the cancelled group and start their
        // own unary calls, even though the peer is still busy.
        for call in &mut calls[DIRECT_UNLOCKS..] {
            assert!(futures::poll!(call).is_pending());
        }
        assert!(client.unlocks.pending.lock().is_empty());
        // Two slow calls can outlive the burst. The next pair must still
        // bypass the queue while the lower threshold is active.
        calls.truncate(2);
        assert_eq!(client.busy_release_count(), None);
        for id in quiet {
            let mut call = client.cleanup_grant(id);
            assert!(futures::poll!(&mut call).is_pending());
            calls.push(call);
            assert!(client.unlocks.pending.lock().is_empty());
        }
        drop(calls);
        assert_eq!(client.unlocks.active.load(Ordering::Relaxed), 0);
        let mut next = client.cleanup_grant(&ids[0]);
        assert!(futures::poll!(&mut next).is_pending());
        assert!(client.unlocks.pending.lock().is_empty());
    }

    #[tokio::test]
    async fn cancelling_a_dispatched_unlock_does_not_clear_the_next_group() {
        ensure_test_rpc_secret();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pending-handshake peer");
        let client = RemoteClient::new(format!("http://{}", listener.local_addr().unwrap()));
        let ids: Vec<_> = (0..3)
            .map(|i| LockId::new_unique(&ObjectKey::new("bucket", format!("unlock-{i}"))))
            .collect();
        let mut waiters = Vec::new();
        for id in &ids[..2] {
            let (tx, rx) = oneshot::channel();
            client.unlocks.pending.lock().push((id.clone(), tx));
            waiters.push(rx);
        }
        let start = || UnlockCollector {
            client: client.clone(),
            collecting: true,
        };
        let mut dispatch = Box::pin(start().dispatch());
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert_eq!(client.unlocks.pending.lock().len(), 2);
        assert!(futures::poll!(&mut dispatch).is_pending());
        assert!(client.unlocks.pending.lock().is_empty());

        let (tx, mut next) = oneshot::channel();
        client.unlocks.pending.lock().push((ids[2].clone(), tx));
        let collector = start();
        drop(dispatch);
        for mut waiter in waiters {
            assert!(matches!(waiter.try_recv(), Err(oneshot::error::TryRecvError::Closed)));
        }
        assert_eq!(client.unlocks.pending.lock().len(), 1);
        drop(collector);
        assert!(matches!(next.try_recv(), Ok(UnlockReply::RetryUnary)));
        assert!(client.unlocks.pending.lock().is_empty());
    }

    async fn rejecting_unlock_peer(
        code: tonic::Code,
    ) -> (RemoteClient, tokio::sync::mpsc::UnboundedReceiver<(bool, Vec<String>)>, JoinHandle<()>) {
        use http_body_util::BodyExt as _;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use tonic_prost::prost::Message as _;

        ensure_test_rpc_secret();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind unlock peer");
        let addr = format!("http://{}", listener.local_addr().expect("unlock peer address"));
        let (tx, received) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            let service = service_fn(move |request: http::Request<hyper::body::Incoming>| {
                let tx = tx.clone();
                async move {
                    let batch = request.uri().path().ends_with("/UnLockBatch");
                    assert!(batch || request.uri().path().ends_with("/UnLock"));
                    let body = request.into_body().collect().await.expect("unlock payload").to_bytes();
                    let args = if batch {
                        BatchGenerallyLockRequest::decode(&body[5..]).expect("batch unlock").args
                    } else {
                        vec![GenerallyLockRequest::decode(&body[5..]).expect("unary unlock").args]
                    };
                    tx.send((batch, args)).expect("record RPC");
                    let rejection = tonic::Status::new(code, "unlock rejected");
                    Ok::<_, std::convert::Infallible>(rejection.into_http::<tonic::body::Body>())
                }
            });
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.expect("accept unlock peer");
                let service = service.clone();
                connections.spawn(async move {
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });

        let channel = TonicEndpoint::from_shared(addr.clone())
            .expect("unlock endpoint")
            .connect()
            .await
            .expect("connect");
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;
        (RemoteClient::new(addr), received, server)
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn busy_unlock_progresses_while_first_caller_is_parked() {
        let (client, mut received, server) = rejecting_unlock_peer(tonic::Code::PermissionDenied).await;
        client.unlocks.active.store(DIRECT_UNLOCKS, Ordering::Relaxed);
        let first = LockId::new_unique(&ObjectKey::new("bucket", "parked"));
        let second = LockId::new_unique(&ObjectKey::new("bucket", "independent"));
        let mut parked = client.cleanup_grant(&first);
        assert!(futures::poll!(&mut parked).is_pending());

        let cancelled = LockId::new_unique(&ObjectKey::new("bucket", "cancelled"));
        let mut abandoned = client.cleanup_grant(&cancelled);
        assert!(futures::poll!(&mut abandoned).is_pending());
        drop(abandoned);

        let result = timeout(Duration::from_secs(2), client.cleanup_grant(&second))
            .await
            .expect("a paused caller must not stall other unlocks");
        assert!(result.expect_err("rejected batch").to_string().contains("unlock rejected"));
        assert!(parked.await.expect_err("same batch").to_string().contains("unlock rejected"));
        let (batch, args) = received.try_recv().expect("one batch");
        assert!(batch);
        let sent: Vec<_> = args
            .into_iter()
            .map(|arg| serde_json::from_str::<LockRequest>(&arg).expect("unlock ID").lock_id)
            .collect();
        assert_eq!(sent, [first, second]);
        assert!(received.try_recv().is_err());
        assert!(client.unlocks.pending.lock().is_empty());
        assert_eq!(client.unlocks.active.load(Ordering::Relaxed), DIRECT_UNLOCKS);
        rustfs_protos::evict_failed_connection(&client.addr).await;
        server.abort();
        let _ = server.await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn failed_unlock_batch_does_not_fan_out_unary_retries() {
        for code in [
            tonic::Code::DeadlineExceeded,
            tonic::Code::Unavailable,
            tonic::Code::PermissionDenied,
        ] {
            let (client, mut received, server) = rejecting_unlock_peer(code).await;
            // Keep the direct slots occupied and queue a full batch before polling its dispatcher again.
            client.unlocks.active.store(DIRECT_UNLOCKS, Ordering::Relaxed);
            let ids: Vec<_> = (0..MAX_UNLOCK_BATCH)
                .map(|i| LockId::new_unique(&ObjectKey::new("bucket", format!("failed-{i}"))))
                .collect();
            let mut calls: Vec<_> = ids.iter().map(|id| client.cleanup_grant(id)).collect();
            for call in &mut calls {
                assert!(futures::poll!(call).is_pending());
            }
            assert_eq!(client.unlocks.pending.lock().len(), ids.len());
            let results = futures::future::join_all(calls).await;
            let (batch, args) = received.try_recv().expect("one batch");
            assert!(batch);
            let sent: Vec<_> = args
                .into_iter()
                .map(|arg| serde_json::from_str::<LockRequest>(&arg).unwrap().lock_id)
                .collect();
            assert_eq!(sent, ids);
            assert!(received.try_recv().is_err(), "unexpected retry after {code:?}");
            for result in results {
                let error = result.expect_err("batch failure must reach each caller");
                if code == tonic::Code::DeadlineExceeded {
                    assert!(matches!(error, LockError::Timeout { .. }));
                } else {
                    assert!(error.to_string().contains("unlock rejected"), "{error}");
                }
            }
            assert_eq!(client.unlocks.active.load(Ordering::Relaxed), DIRECT_UNLOCKS);
            assert!(client.unlocks.pending.lock().is_empty());
            rustfs_protos::evict_failed_connection(&client.addr).await;
            server.abort();
            let _ = server.await;
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn rejected_unlock_batch_retries_each_id_once_without_claiming_success() {
        let (client, mut received, server) = rejecting_unlock_peer(tonic::Code::Unimplemented).await;
        // Exercise both the first large burst and the smaller group immediately afterwards.
        for direct in [DIRECT_UNLOCKS, BUSY_DIRECT_UNLOCKS] {
            let ids: Vec<_> = (0..direct + 2)
                .map(|i| LockId::new_unique(&ObjectKey::new("bucket", format!("fallback-{i}"))))
                .collect();
            let results = futures::future::join_all(ids.iter().map(|id| client.cleanup_grant(id))).await;
            assert!(results.iter().all(Result::is_err));
            let mut batches = Vec::new();
            let mut unary = ids.clone();
            while let Ok((batch, args)) = received.try_recv() {
                let mut sent = args
                    .into_iter()
                    .map(|arg| serde_json::from_str::<LockRequest>(&arg).expect("unlock JSON").lock_id);
                if batch {
                    batches.push(sent.collect::<Vec<_>>());
                } else {
                    let id = sent.next().expect("unary ID");
                    let pos = unary
                        .iter()
                        .position(|expected| *expected == id)
                        .expect("unexpected or repeated retry");
                    unary.swap_remove(pos);
                }
            }
            assert_eq!(batches, [ids[direct..].to_vec()]);
            assert!(unary.is_empty());
            assert_eq!(client.unlocks.active.load(Ordering::Relaxed), 0);
            assert!(client.unlocks.pending.lock().is_empty());
        }
        rustfs_protos::evict_failed_connection(&client.addr).await;
        server.abort();
        let _ = server.await;
    }

    #[test]
    fn cleanup_batch_results_preserves_each_lock_id_and_unknown_entries() {
        let client = RemoteClient::new("http://cleanup-batch-results-test".to_string());
        let lock_ids = (0..5)
            .map(|idx| LockId::new_unique(&ObjectKey::new("bucket", format!("cleanup-{idx}"))))
            .collect::<Vec<_>>();
        let results = vec![
            GenerallyLockResult {
                success: true,
                release_status: LockReleaseStatus::Released.into(),
                ..Default::default()
            },
            GenerallyLockResult {
                success: false,
                error_info: Some("already released".to_string()),
                release_status: LockReleaseStatus::AlreadyAbsent.into(),
                ..Default::default()
            },
            GenerallyLockResult {
                success: false,
                error_info: Some("lock not found for release".to_string()),
                ..Default::default()
            },
            GenerallyLockResult {
                success: true,
                release_status: 99,
                ..Default::default()
            },
        ];
        let outcomes = client.cleanup_batch_results(&lock_ids, &results).collect::<Vec<_>>();
        assert_eq!(outcomes.len(), lock_ids.len());
        assert!(matches!(outcomes[0], Ok(LockCleanupOutcome::Released)));
        assert!(matches!(outcomes[1], Ok(LockCleanupOutcome::AlreadyAbsent)));
        assert!(matches!(&outcomes[2], Err(LockError::Internal { message }) if message == "lock not found for release"));
        assert!(matches!(&outcomes[3], Err(LockError::Internal { message }) if message == "Unknown remote lock release status"));
        assert!(matches!(outcomes[4], Ok(LockCleanupOutcome::Unconfirmed)));
    }
    use crate::runtime::sources as runtime_sources;
    use rustfs_lock::{ObjectKey, types::LockPriority};
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tonic::transport::Endpoint as TonicEndpoint;

    async fn spawn_hanging_listener() -> Option<(String, JoinHandle<()>)> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = format!("http://{}", listener.local_addr().expect("listener local address should be available"));
        let task = tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                let _stream = stream;
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        });
        Some((addr, task))
    }

    async fn closed_listener_addr() -> Option<String> {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return None,
            Err(err) => panic!("test listener should bind: {err}"),
        };
        let addr = format!("http://{}", listener.local_addr().expect("listener local address should be available"));
        drop(listener);
        Some(addr)
    }

    async fn cache_lazy_channel(addr: &str) {
        let channel = TonicEndpoint::from_shared(addr.to_string()).unwrap().connect_lazy();
        runtime_sources::cache_test_node_channel(addr.to_string(), channel).await;
    }

    fn ensure_test_rpc_secret() {
        runtime_sources::ensure_test_rpc_secret();
    }

    fn test_lock_request(timeout_duration: Duration) -> LockRequest {
        LockRequest::new(ObjectKey::new("bucket", "object"), LockType::Exclusive, "owner-a")
            .with_acquire_timeout(timeout_duration)
            .with_priority(LockPriority::Normal)
    }

    #[test]
    fn eviction_verdict_distinguishes_slow_peers_from_dead_channels() {
        let now = Instant::now() + Duration::from_secs(3600);
        let window = Duration::from_secs(6);
        let cooldown = Duration::from_secs(5);

        let idle = LockPeerChannelHealth::default();
        assert_eq!(
            eviction_verdict(&idle, now, EvictionTrigger::Timeout, window, cooldown),
            EvictionVerdict::Evict
        );

        let serving = LockPeerChannelHealth {
            last_success: Some(now - Duration::from_secs(1)),
            ..Default::default()
        };
        assert_eq!(
            eviction_verdict(&serving, now, EvictionTrigger::Timeout, window, cooldown),
            EvictionVerdict::PeerRecentlyServed,
            "a timeout on a peer that just answered is load, not a dead channel"
        );
        assert_eq!(
            eviction_verdict(&serving, now, EvictionTrigger::Transport, window, cooldown),
            EvictionVerdict::Evict,
            "a transport failure is reported by the channel itself and still evicts"
        );

        let quiet = LockPeerChannelHealth {
            last_success: Some(now - Duration::from_secs(30)),
            ..Default::default()
        };
        assert_eq!(
            eviction_verdict(&quiet, now, EvictionTrigger::Timeout, window, cooldown),
            EvictionVerdict::Evict
        );

        let just_evicted = LockPeerChannelHealth {
            last_eviction: Some(now - Duration::from_secs(1)),
            ..Default::default()
        };
        assert_eq!(
            eviction_verdict(&just_evicted, now, EvictionTrigger::Timeout, window, cooldown),
            EvictionVerdict::CoolingDown
        );
        assert_eq!(
            eviction_verdict(&just_evicted, now, EvictionTrigger::Transport, window, cooldown),
            EvictionVerdict::CoolingDown
        );

        let cooled = LockPeerChannelHealth {
            last_eviction: Some(now - Duration::from_secs(10)),
            ..Default::default()
        };
        assert_eq!(
            eviction_verdict(&cooled, now, EvictionTrigger::Timeout, window, cooldown),
            EvictionVerdict::Evict
        );
    }

    #[tokio::test(start_paused = true)]
    async fn request_breaker_opens_after_three_timeouts_and_allows_one_probe() {
        let addr = "http://breaker-test";
        let client = RemoteClient::new(addr.to_string());
        reset_lock_peer_health_for_test(addr);

        for _ in 0..LOCK_RPC_REQUEST_BACKOFF_THRESHOLD {
            let admission = client.admit_lock_request("lock");
            assert!(admission.is_some());
            client.record_request_timeout("lock", Duration::from_millis(100), admission);
            client.release_lock_request("lock", admission);
        }

        assert!(
            client.admit_lock_request("lock").is_none(),
            "open breaker must reject requests during backoff"
        );
        tokio::time::advance(lock_peer_health_for_test(addr).request_backoff).await;

        let probe = client
            .admit_lock_request("lock")
            .expect("half-open breaker must admit one probe");
        assert!(matches!(probe, LockRequestAdmission::Probe(_)));
        assert!(client.admit_lock_request("lock").is_none(), "only one half-open probe may run");
        client.release_lock_request("lock", Some(probe));
        assert!(lock_peer_health_for_test(addr).request_probe_generation.is_none());
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test(start_paused = true)]
    async fn only_active_probe_timeouts_extend_the_request_breaker() {
        let addr = "http://breaker-token-test";
        let client = RemoteClient::new(addr.to_string());
        reset_lock_peer_health_for_test(addr);
        let deadline = Duration::from_millis(100);
        let old = client.admit_lock_request("lock").expect("closed breaker admits a request");
        for _ in 0..LOCK_RPC_REQUEST_BACKOFF_THRESHOLD {
            let admission = client.admit_lock_request("lock");
            assert!(admission.is_some());
            client.record_request_timeout("lock", deadline, admission);
            client.release_lock_request("lock", admission);
        }
        let opened = lock_peer_health_for_test(addr);
        client.record_request_timeout("lock", deadline, Some(old));
        assert_eq!(lock_peer_health_for_test(addr).request_backoff_until, opened.request_backoff_until);

        tokio::time::advance(opened.request_backoff).await;
        client.record_request_timeout("lock", deadline, Some(old));
        assert_eq!(lock_peer_health_for_test(addr).request_backoff_until, opened.request_backoff_until);
        let probe = client.admit_lock_request("lock").expect("probe should be admitted");
        client.record_rpc_success("lock", Some(old));
        client.record_request_timeout("lock", deadline, Some(old));
        assert_eq!(lock_peer_health_for_test(addr).request_backoff_until, opened.request_backoff_until);
        client.record_request_timeout("lock", deadline, Some(probe));
        assert_eq!(lock_peer_health_for_test(addr).request_backoff, opened.request_backoff * 2);
        client.release_lock_request("lock", Some(probe));

        tokio::time::advance(opened.request_backoff * 2).await;
        let recovery = client.admit_lock_request("lock").expect("next probe should be admitted");
        client.record_rpc_success("lock", Some(recovery));
        client.release_lock_request("lock", Some(recovery));
        client.record_request_timeout("lock", deadline, Some(old));
        client.release_lock_request("lock", Some(old));
        let recovered = lock_peer_health_for_test(addr);
        assert!(recovered.request_backoff_until.is_none());
        assert_eq!(recovered.request_consecutive_timeouts, 0, "old wave cannot re-open recovered breaker");
        reset_lock_peer_health_for_test(addr);
    }

    #[test]
    fn stale_probe_completion_cannot_clear_a_later_generation() {
        let addr = "http://breaker-generation-test";
        let client = RemoteClient::new(addr.to_string());
        reset_lock_peer_health_for_test(addr);
        with_lock_peer_health(addr, |health| {
            health.request_backoff_until = Some(Instant::now() - Duration::from_millis(1));
        });

        let first = client.admit_lock_request("lock").expect("first probe should be admitted");
        client.record_request_timeout("lock", Duration::from_millis(10), Some(first));
        with_lock_peer_health(addr, |health| {
            health.request_backoff_until = Some(Instant::now() - Duration::from_millis(1));
            health.request_in_flight = 0;
            health.request_probe_generation = None;
            health.request_consecutive_timeouts = 0;
        });
        let second = client.admit_lock_request("lock").expect("second probe should be admitted");
        assert!(!lock_peer_health_for_test(addr).owns_probe(first));

        client.record_rpc_success("lock", Some(first));
        client.release_lock_request("lock", Some(first));
        assert!(lock_peer_health_for_test(addr).owns_probe(second));
        assert!(lock_peer_health_for_test(addr).request_backoff_until.is_some());
        client.release_lock_request("lock", Some(second));
        reset_lock_peer_health_for_test(addr);
    }

    #[test]
    fn authenticated_peer_boot_epoch_change_clears_open_lock_breaker() {
        let addr = "http://127.0.0.1:19987";
        let client = RemoteClient::new(addr.to_string());
        reset_lock_peer_health_for_test(addr);
        let old_epoch = uuid::Uuid::from_u128(0x1111);
        let new_epoch = uuid::Uuid::from_u128(0x2222);
        crate::cluster::rpc::client::set_peer_authenticated_boot_epoch_for_addr_for_test(addr, Some(old_epoch));

        let stale_pre_restart = client
            .admit_lock_request("lock")
            .expect("initial lock request should be admitted");
        for _ in 0..LOCK_RPC_REQUEST_BACKOFF_THRESHOLD {
            let req = client.admit_lock_request("lock").expect("admitted before threshold");
            client.record_request_timeout("lock", Duration::from_secs(4), Some(req));
            client.release_lock_request("lock", Some(req));
        }
        assert!(client.admit_lock_request("lock").is_none(), "breaker should be open during peer outage");

        // Same-epoch ping does not clear lock request backoff (channel liveness != lock capacity).
        client.record_rpc_success("ping", None);
        assert!(
            client.admit_lock_request("lock").is_none(),
            "same-epoch ping must keep lock request backoff separate"
        );

        // Authenticated peer restart transitions boot_epoch -> stale backoff from dead incarnation clears.
        crate::cluster::rpc::client::set_peer_authenticated_boot_epoch_for_addr_for_test(addr, Some(new_epoch));
        let post_restart = client
            .admit_lock_request("lock")
            .expect("authenticated peer restart must clear stale lock request backoff immediately");
        assert!(matches!(post_restart, LockRequestAdmission::Normal(_)));
        client.release_lock_request("lock", Some(post_restart));

        // Even if the pre-restart straggler times out after restart, it must not re-arm timeouts.
        client.record_request_timeout("lock", Duration::from_secs(4), Some(stale_pre_restart));
        client.release_lock_request("lock", Some(stale_pre_restart));
        assert_eq!(lock_peer_health_for_test(addr).request_consecutive_timeouts, 0);

        crate::cluster::rpc::client::clear_peer_replay_state_for_addr(addr).expect("clear test replay state");
        reset_lock_peer_health_for_test(addr);
    }

    #[test]
    fn bounded_acquire_request_matches_transport_deadline() {
        let request = test_lock_request(Duration::from_secs(30));
        let bounded = RemoteClient::bounded_acquire_request(&request, Duration::from_secs(3));
        assert_eq!(bounded.acquire_timeout, Duration::from_secs(3));
        assert_eq!(bounded.owner_incarnation, Some(crate::cluster::rpc::http_auth::tonic_rpc_boot_epoch()));

        let request = test_lock_request(Duration::from_secs(1));
        let bounded = RemoteClient::bounded_acquire_request(&request, Duration::from_secs(3));
        assert_eq!(bounded.acquire_timeout, Duration::from_secs(1));
        assert_eq!(bounded.owner_incarnation, Some(crate::cluster::rpc::http_auth::tonic_rpc_boot_epoch()));
    }

    #[test]
    fn batch_acquire_classification_preserves_legacy_grants_and_requires_explicit_no_grant() {
        let request = test_lock_request(Duration::from_secs(30));
        let classify = |result: Option<&GenerallyLockResult>| batch_acquire_outcome(&request.lock_id, request.lock_type, result);
        let legacy_grant = GenerallyLockResult {
            success: true,
            ..Default::default()
        };
        assert!(matches!(
            classify(Some(&legacy_grant)),
            BatchAcquireOutcome::Granted { lock_info: None, .. }
        ));
        let info = RemoteClient::build_lock_info(&request, None);
        let grant = GenerallyLockResult {
            lock_info: Some(serde_json::to_string(&info).expect("encode info")),
            ..legacy_grant
        };
        let BatchAcquireOutcome::Granted {
            lock_info: Some(decoded),
            ..
        } = classify(Some(&grant))
        else {
            panic!("valid grant retains its lock information");
        };
        assert_eq!(decoded.id, request.lock_id);
        assert_eq!(decoded.resource, request.resource);
        assert_eq!(decoded.lock_type, request.lock_type);
        let no_grant = GenerallyLockResult {
            acquire_status: LockAcquireStatus::RetryableNoGrant as i32,
            ..Default::default()
        };
        assert!(matches!(classify(Some(&no_grant)), BatchAcquireOutcome::RetryableNoGrant { .. }));
        let rejected = GenerallyLockResult {
            acquire_status: LockAcquireStatus::RejectedNoGrant as i32,
            ..Default::default()
        };
        assert!(matches!(classify(Some(&rejected)), BatchAcquireOutcome::TerminalNoGrant { .. }));
        let mut wrong_identity = info;
        wrong_identity.id = test_lock_request(Duration::from_secs(30)).lock_id;
        let ambiguous = [
            GenerallyLockResult::default(),
            GenerallyLockResult {
                acquire_status: 99,
                ..Default::default()
            },
            GenerallyLockResult {
                success: true,
                acquire_status: LockAcquireStatus::RetryableNoGrant as i32,
                ..Default::default()
            },
            GenerallyLockResult {
                success: true,
                error_info: Some("failed".to_string()),
                ..Default::default()
            },
            GenerallyLockResult {
                acquire_status: LockAcquireStatus::RetryableNoGrant as i32,
                lock_info: Some("{}".to_string()),
                ..Default::default()
            },
            GenerallyLockResult {
                success: true,
                lock_info: Some("bad json".to_string()),
                ..Default::default()
            },
            GenerallyLockResult {
                success: true,
                lock_info: Some(serde_json::to_string(&wrong_identity).expect("encode wrong info")),
                ..Default::default()
            },
            GenerallyLockResult {
                success: true,
                release_status: LockReleaseStatus::Released as i32,
                ..Default::default()
            },
        ];
        for result in &ambiguous {
            assert!(
                matches!(
                    classify(Some(result)),
                    BatchAcquireOutcome::Ambiguous {
                        cleanup_owned_by_client: false,
                        ..
                    }
                ),
                "{result:?}"
            );
        }
        assert!(matches!(classify(None), BatchAcquireOutcome::Ambiguous { .. }));
    }

    #[test]
    fn cache_fence_stamp_decoder_accepts_current_wire_shape_and_rejects_malformed_values() {
        let mut encoded = Vec::with_capacity(27);
        encoded.push(1);
        encoded.extend_from_slice(uuid::Uuid::from_u128(7).as_bytes());
        encoded.extend_from_slice(&17_u16.to_le_bytes());
        encoded.extend_from_slice(&42_u64.to_le_bytes());
        let encoded = Bytes::from(encoded);

        let stamp = decode_cache_fence_stamp(Some(&encoded)).expect("current stamp wire shape");
        assert_eq!(stamp.voter_boot_id(), uuid::Uuid::from_u128(7));
        assert_eq!(stamp.shard_index(), 17);
        assert_eq!(stamp.generation(), 42);
        assert!(decode_cache_fence_stamp(None).is_none(), "legacy responses remain valid without proof");
        assert!(decode_cache_fence_stamp(Some(&Bytes::from_static(b"malformed"))).is_none());

        let request = test_lock_request(Duration::from_secs(30));
        let result = GenerallyLockResult {
            success: true,
            cache_fence_stamp: Some(encoded),
            ..Default::default()
        };
        let BatchAcquireOutcome::Granted {
            cache_fence_stamp: Some(batch_stamp),
            ..
        } = batch_acquire_outcome(&request.lock_id, request.lock_type, Some(&result))
        else {
            panic!("valid batch grant must retain its cache-fence stamp");
        };
        assert_eq!(batch_stamp, stamp);
    }

    #[tokio::test(start_paused = true)]
    async fn batch_success_crossing_deadline_in_one_poll_runs_late_cleanup_once() {
        use crate::cluster::rpc::client::NoOpInterceptor;
        use tonic::service::Interceptor;
        let addr = "http://batch-single-poll-late-success";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let deadline = Instant::now() + Duration::from_millis(20);
        let dispatch = BatchLockRpcDeadline::new(deadline, Duration::ZERO);
        let mut request = Request::new(());
        request.extensions_mut().insert(dispatch.clone());
        TonicInterceptor::NoOp(NoOpInterceptor)
            .call(request)
            .expect("prepare request");
        dispatch.dispatch_payload_for_test().await.expect("payload dispatched");
        let count = std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let cleanup_count = count.clone();
        let (cleanup_tx, cleanup_rx) = tokio::sync::oneshot::channel();
        let late: LateCompletion<bool> = Some(Box::new(move |granted| {
            Box::pin(async move {
                cleanup_count.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                cleanup_tx.send(granted).expect("cleanup observer");
            })
        }));
        let result = client
            .execute_rpc_until(
                "lock_batch",
                "bucket/object",
                Duration::from_millis(20),
                deadline,
                false,
                async move {
                    // The paused clock guarantees the select's timer is not ready.
                    // Resume only inside this poll, then finish past its deadline.
                    tokio::time::resume();
                    std::thread::sleep(deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(1));
                    Ok::<_, tonic::Status>(true)
                },
                RpcCleanup::new(late, None, None).with_batch_deadline(dispatch),
            )
            .await;
        assert!(
            matches!(result, Err(LockError::Timeout { .. })),
            "expired success must not escape to the caller"
        );
        assert!(
            timeout(Duration::from_secs(1), cleanup_rx)
                .await
                .expect("late cleanup runs")
                .expect("original grant response")
        );
        assert_eq!(count.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(lock_peer_health_for_test(addr).detached_rpcs, 0);
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn batch_readiness_deadline_cancels_without_late_submission_or_peer_timeout() {
        let addr = "http://batch-unsent-deadline";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let deadline = Instant::now() + Duration::from_millis(20);
        let dispatch = BatchLockRpcDeadline::new(deadline, Duration::ZERO);
        let (future_alive, future_dropped) = tokio::sync::oneshot::channel::<()>();
        let (cleanup_tx, cleanup_rx) = tokio::sync::oneshot::channel::<()>();
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                cleanup_tx.send(()).expect("cleanup observer");
            })
        }));
        let result = client
            .execute_rpc_until(
                "lock_batch",
                "bucket/object",
                Duration::from_millis(20),
                deadline,
                false,
                async move {
                    let _alive = future_alive;
                    std::future::pending::<()>().await;
                    Ok::<_, tonic::Status>(())
                },
                RpcCleanup::new(None, late_failure, client.admit_lock_request_guard("lock_batch"))
                    .with_batch_deadline(dispatch.clone()),
            )
            .await;
        assert!(matches!(result, Err(LockError::Timeout { .. })));
        assert!(future_dropped.await.is_err(), "unsent future was cancelled");
        assert!(cleanup_rx.await.is_err(), "unsent request must not create uncertain cleanup");
        assert!(dispatch.cancel_before_dispatch());
        let health = lock_peer_health_for_test(addr);
        assert_eq!(health.detached_rpcs, 0);
        assert_eq!(health.request_in_flight, 0);
        assert_eq!(health.request_consecutive_timeouts, 0);
        assert_eq!(health.consecutive_timeouts, 0);
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn cancelled_batch_readiness_wait_does_not_detach() {
        let addr = "http://batch-cancelled-ready";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let deadline = Instant::now() + Duration::from_secs(30);
        let dispatch = BatchLockRpcDeadline::new(deadline, Duration::ZERO);
        let caller_dispatch = dispatch.clone();
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            client
                .execute_rpc_until(
                    "lock_batch",
                    "bucket/object",
                    Duration::from_secs(30),
                    deadline,
                    false,
                    async move {
                        started_tx.send(()).expect("ready observer");
                        std::future::pending::<()>().await;
                        Ok::<_, tonic::Status>(())
                    },
                    RpcCleanup::new(None, None, client.admit_lock_request_guard("lock_batch"))
                        .with_batch_deadline(caller_dispatch),
                )
                .await
        });
        started_rx.await.expect("RPC enters readiness wait");
        caller.abort();
        assert!(caller.await.expect_err("cancelled caller").is_cancelled());
        assert!(dispatch.cancel_before_dispatch());
        assert!(!dispatch.was_dispatched());
        assert_eq!(lock_peer_health_for_test(addr).detached_rpcs, 0);
        assert_eq!(lock_peer_health_for_test(addr).request_in_flight, 0);
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn cancelled_batch_late_cleanup_retains_original_request_span() {
        let _subscriber = tracing::subscriber::set_default(tracing_subscriber::registry());
        let span = tracing::info_span!("batch_lock_request", request_id = "cancelled-batch-span");
        let expected_span = span.id();
        assert!(expected_span.is_some(), "test subscriber must retain the request span");
        let addr = "http://batch-cancelled-span";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let dispatch = BatchLockRpcDeadline::new(Instant::now() + Duration::from_secs(2), Duration::ZERO);
        dispatch.dispatch_payload_for_test().await.expect("payload dispatched");
        let (complete_tx, complete_rx) = tokio::sync::oneshot::channel::<bool>();
        let (cleanup_tx, cleanup_rx) = tokio::sync::oneshot::channel();
        let late: LateCompletion<bool> = Some(Box::new(move |granted| {
            Box::pin(async move {
                cleanup_tx
                    .send((tracing::Span::current().id(), granted))
                    .expect("cleanup span observer");
            })
        }));
        let rpc = {
            let _entered = span.enter();
            InFlightRpc {
                client: &client,
                op: "lock_batch",
                resource_summary: "bucket/object",
                future: Some(
                    AssertUnwindSafe(async move {
                        complete_rx
                            .await
                            .map_err(|_| tonic::Status::cancelled("test completion dropped"))
                    })
                    .catch_unwind()
                    .boxed(),
                ),
                cleanup: Some(RpcCleanup::new(late, None, None).with_batch_deadline(dispatch)),
                span: tracing::Span::current(),
            }
        };
        assert!(tracing::Span::current().id().is_none(), "caller is outside its original request span");
        drop(rpc);
        complete_tx.send(true).expect("complete detached RPC");
        let (cleanup_span, granted) = timeout(Duration::from_secs(1), cleanup_rx)
            .await
            .expect("late cleanup runs")
            .expect("cleanup span result");
        assert_eq!(
            cleanup_span, expected_span,
            "detached cleanup must retain the original request correlation"
        );
        assert!(granted);
        assert_eq!(lock_peer_health_for_test(addr).detached_rpcs, 0);
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn submitted_batch_application_error_establishes_uncertain_cleanup() {
        use crate::cluster::rpc::client::NoOpInterceptor;
        use tonic::service::Interceptor;
        let addr = "http://batch-application-error";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let deadline = Instant::now() + Duration::from_secs(1);
        let dispatch = BatchLockRpcDeadline::new(deadline, Duration::ZERO);
        let mut request = Request::new(());
        request.extensions_mut().insert(dispatch.clone());
        TonicInterceptor::NoOp(NoOpInterceptor)
            .call(request)
            .expect("prepare request");
        dispatch.dispatch_payload_for_test().await.expect("payload dispatched");
        let (cleanup_tx, cleanup_rx) = tokio::sync::oneshot::channel();
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                cleanup_tx.send(()).expect("cleanup observer");
            })
        }));
        assert!(
            client
                .execute_rpc_until(
                    "lock_batch",
                    "bucket/object",
                    Duration::from_secs(1),
                    deadline,
                    false,
                    async { Err::<(), _>(tonic::Status::internal("backend returned no per-item result",)) },
                    RpcCleanup::new(None, late_failure, None).with_batch_deadline(dispatch),
                )
                .await
                .is_err()
        );
        timeout(Duration::from_secs(1), cleanup_rx)
            .await
            .expect("cleanup runs")
            .expect("cleanup signal");
        assert_eq!(
            lock_peer_health_for_test(addr).request_consecutive_timeouts,
            0,
            "application error is not a transport timeout"
        );
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn caller_truncated_batch_deadline_does_not_evict_or_open_breaker() {
        use crate::cluster::rpc::client::NoOpInterceptor;
        use tonic::service::Interceptor;
        use tonic::transport::Endpoint as TonicEndpoint;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind dummy peer");
        let addr = format!("http://{}", listener.local_addr().expect("peer addr"));
        reset_lock_peer_health_for_test(&addr);
        let channel = TonicEndpoint::from_shared(addr.clone()).expect("endpoint").connect_lazy();
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        let client = RemoteClient::new(addr.clone());
        let truncated_deadline = Instant::now() + Duration::from_millis(10);
        let dispatch = BatchLockRpcDeadline::new(truncated_deadline, Duration::ZERO);
        let mut request = Request::new(());
        request.extensions_mut().insert(dispatch.clone());
        TonicInterceptor::NoOp(NoOpInterceptor)
            .call(request)
            .expect("prepare request");
        dispatch.dispatch_payload_for_test().await.expect("payload dispatched");

        let (complete_tx, complete_rx) = tokio::sync::oneshot::channel::<bool>();
        let (cleanup_tx, cleanup_rx) = tokio::sync::oneshot::channel();
        let late: LateCompletion<bool> = Some(Box::new(move |granted| {
            Box::pin(async move {
                cleanup_tx.send(granted).expect("cleanup observer");
            })
        }));

        let result = client
            .execute_rpc_until(
                "lock_batch",
                "bucket/object",
                Duration::from_secs(3),
                truncated_deadline,
                true,
                async move {
                    complete_rx
                        .await
                        .map_err(|_| tonic::Status::cancelled("test completion dropped"))
                },
                RpcCleanup::new(late, None, client.admit_lock_request_guard("lock_batch")).with_batch_deadline(dispatch),
            )
            .await;

        assert!(
            matches!(result, Err(LockError::Timeout { .. })),
            "truncated caller budget must still return Timeout"
        );
        // Complete the detached RPC and verify late cleanup still runs.
        complete_tx.send(true).expect("complete detached rpc");
        assert!(
            timeout(Duration::from_secs(1), cleanup_rx)
                .await
                .expect("late cleanup runs")
                .expect("granted response")
        );

        let health = lock_peer_health_for_test(&addr);
        assert_eq!(
            health.consecutive_timeouts, 0,
            "truncated caller budget must not increment eviction consecutive_timeouts"
        );
        assert_eq!(
            health.request_consecutive_timeouts, 0,
            "truncated caller budget must not increment breaker request_consecutive_timeouts"
        );
        assert!(
            health.request_backoff_until.is_none(),
            "truncated caller budget must not open peer request breaker"
        );
        assert!(
            runtime_sources::test_node_channel_is_cached(&addr).await,
            "truncated caller budget must not evict healthy cached peer channel"
        );

        evict_failed_connection_with_reason(&addr, ChannelRebuildReason::LockTimeout, ConnectionEvictionLogLevel::Debug).await;
        reset_lock_peer_health_for_test(&addr);
    }

    #[tokio::test]
    async fn full_rpc_timeout_batch_caller_after_setup_delay_still_records_timeout_and_evicts() {
        use crate::cluster::rpc::client::NoOpInterceptor;
        use tonic::service::Interceptor;
        use tonic::transport::Endpoint as TonicEndpoint;

        // Boundary contract: minor setup overhead on `Instant::now() + rpc_timeout`
        // must not classify as truncated, whereas genuinely short retry tails must.
        let rpc_timeout = Duration::from_secs(3);
        assert!(!RemoteClient::is_caller_budget_truncated(rpc_timeout, rpc_timeout));
        assert!(!RemoteClient::is_caller_budget_truncated(Duration::from_millis(2_990), rpc_timeout));
        assert!(!RemoteClient::is_caller_budget_truncated(Duration::from_millis(1_500), rpc_timeout));
        assert!(RemoteClient::is_caller_budget_truncated(Duration::from_millis(1_499), rpc_timeout));
        assert!(RemoteClient::is_caller_budget_truncated(Duration::from_micros(142), rpc_timeout));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind dummy peer");
        let addr = format!("http://{}", listener.local_addr().expect("peer addr"));
        reset_lock_peer_health_for_test(&addr);
        let channel = TonicEndpoint::from_shared(addr.clone()).expect("endpoint").connect_lazy();
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        // Simulate a caller passing `Instant::now() + rpc_timeout` that spent a few ms
        // in pre-call setup (e.g. `client.is_local().await`) before entering
        // `acquire_locks_batch_until`.
        let configured_timeout = Duration::from_millis(40);
        let remaining_after_setup = Duration::from_millis(35);
        assert!(
            !RemoteClient::is_caller_budget_truncated(remaining_after_setup, configured_timeout),
            "minor setup overhead must preserve full RPC timeout accounting"
        );
        let deadline = Instant::now() + remaining_after_setup;
        let dispatch = BatchLockRpcDeadline::new(deadline, Duration::ZERO);
        let mut request = Request::new(());
        request.extensions_mut().insert(dispatch.clone());
        TonicInterceptor::NoOp(NoOpInterceptor)
            .call(request)
            .expect("prepare request");
        dispatch.dispatch_payload_for_test().await.expect("payload dispatched");

        let client = RemoteClient::new(addr.clone());
        let result = client
            .execute_rpc_until(
                "lock_batch",
                "bucket/object",
                configured_timeout,
                deadline,
                RemoteClient::is_caller_budget_truncated(remaining_after_setup, configured_timeout),
                async move {
                    std::future::pending::<()>().await;
                    Ok::<(), tonic::Status>(())
                },
                RpcCleanup::new(None, None, client.admit_lock_request_guard("lock_batch")).with_batch_deadline(dispatch),
            )
            .await;

        assert!(matches!(result, Err(LockError::Timeout { .. })));
        let health = lock_peer_health_for_test(&addr);
        assert_eq!(
            health.request_consecutive_timeouts, 1,
            "full-length batch RPC hang must still record breaker timeout"
        );
        tokio::time::timeout(Duration::from_secs(1), async {
            while runtime_sources::test_node_channel_is_cached(&addr).await {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("full-length batch RPC hang must still evict cached channel");

        reset_lock_peer_health_for_test(&addr);
    }

    #[tokio::test]
    async fn test_remote_client_cancelled_connection_releases_request_admission() {
        ensure_test_rpc_secret();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind pending-handshake peer");
        let addr = format!("http://{}", listener.local_addr().expect("pending-handshake peer address"));
        let client = RemoteClient::new(addr.clone());
        let request = test_lock_request(Duration::from_secs(30));

        for batch in [false, true] {
            reset_lock_peer_health_for_test(&addr);
            with_lock_peer_health(&addr, |health| {
                health.request_backoff_until = Some(Instant::now() - Duration::from_secs(1));
            });
            let mut acquisition = Box::pin(async {
                if batch {
                    client.acquire_locks_batch(std::slice::from_ref(&request)).await.map(|_| ())
                } else {
                    client.acquire_lock(&request).await.map(|_| ())
                }
            });
            std::future::poll_fn(|cx| {
                assert!(acquisition.as_mut().poll(cx).is_pending(), "peer must wait for its HTTP/2 handshake");
                std::task::Poll::Ready(())
            })
            .await;
            let pending = lock_peer_health_for_test(&addr);
            assert_eq!(pending.request_in_flight, 1, "pending connection owns one request admission");
            assert!(pending.request_probe_generation.is_some(), "the request is the half-open probe");

            drop(acquisition);
            let cancelled = lock_peer_health_for_test(&addr);
            assert_eq!(cancelled.request_in_flight, 0, "cancellation must return request admission");
            assert!(cancelled.request_probe_generation.is_none(), "cancellation must unblock the next probe");
            let probe = client.admit_lock_request("lock").expect("cancelled peer can be probed again");
            client.release_lock_request("lock", Some(probe));
        }
        reset_lock_peer_health_for_test(&addr);
    }

    #[tokio::test]
    async fn test_remote_client_cancelled_rpc_runs_late_grant_cleanup() {
        let addr = "http://cancelled-rpc-late-grant";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (grant_tx, grant_rx) = tokio::sync::oneshot::channel();
        let (released_tx, released_rx) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            let late: LateCompletion<bool> = Some(Box::new(move |granted| {
                Box::pin(async move {
                    released_tx.send(granted).expect("late grant observer remains alive");
                })
            }));
            client
                .execute_rpc(
                    "lock",
                    "bucket/object",
                    Duration::from_secs(30),
                    async move {
                        started_tx.send(()).expect("caller observes RPC dispatch");
                        Ok(grant_rx.await.expect("test decides when peer grants lock"))
                    },
                    RpcCleanup::new(late, None, None),
                )
                .await
        });
        timeout(Duration::from_secs(1), started_rx)
            .await
            .expect("RPC must dispatch")
            .expect("dispatch signal");
        caller.abort();
        assert!(caller.await.expect_err("caller was cancelled").is_cancelled());
        assert_eq!(
            lock_peer_health_for_test(addr).detached_rpcs,
            1,
            "cancelled RPC uses bounded detached ownership"
        );
        grant_tx.send(true).expect("cancellation must preserve the running RPC");
        assert!(
            timeout(Duration::from_secs(1), released_rx)
                .await
                .expect("late grant must be cleaned up")
                .expect("cleanup result")
        );
        assert_eq!(lock_peer_health_for_test(addr).detached_rpcs, 0, "completed cleanup returns its slot");
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn test_remote_client_cancelled_rpc_runs_ambiguous_failure_cleanup() {
        let addr = "http://cancelled-rpc-late-failure";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (failure_tx, failure_rx) = tokio::sync::oneshot::channel();
        let (released_tx, released_rx) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            let late_failure: LateFailure = Some(Box::new(move |()| {
                Box::pin(async move {
                    released_tx.send(()).expect("ambiguous cleanup observer remains alive");
                })
            }));
            client
                .execute_rpc(
                    "lock_batch",
                    "bucket/object",
                    Duration::from_secs(30),
                    async move {
                        started_tx.send(()).expect("caller observes RPC dispatch");
                        failure_rx.await.expect("test decides when transport fails");
                        Err::<(), _>(tonic::Status::cancelled("transport failure after caller cancellation"))
                    },
                    RpcCleanup::new(None, late_failure, None),
                )
                .await
        });
        timeout(Duration::from_secs(1), started_rx)
            .await
            .expect("RPC must dispatch")
            .expect("dispatch signal");
        caller.abort();
        assert!(caller.await.expect_err("caller was cancelled").is_cancelled());
        failure_tx.send(()).expect("cancellation must preserve the running RPC");
        timeout(Duration::from_secs(1), released_rx)
            .await
            .expect("ambiguous grant must be cleaned up")
            .expect("cleanup signal");
        assert_eq!(lock_peer_health_for_test(addr).detached_rpcs, 0, "failed detached RPC returns its slot");
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn test_remote_client_cancelled_completed_failure_runs_cleanup() {
        for (label, status) in [
            ("transport", tonic::Status::cancelled("ambiguous transport failure")),
            ("deadline", tonic::Status::deadline_exceeded("ambiguous deadline failure")),
        ] {
            let addr = format!("http://cancelled-completed-{label}");
            reset_lock_peer_health_for_test(&addr);
            let client = RemoteClient::new(addr.clone());
            let (evicting_tx, evicting_rx) = tokio::sync::oneshot::channel();
            let (_resume_tx, resume_rx) = tokio::sync::oneshot::channel();
            eviction_pauses_for_test()
                .lock()
                .expect("eviction pause registry")
                .insert(addr.clone(), (evicting_tx, resume_rx));
            let (released_tx, released_rx) = tokio::sync::oneshot::channel();
            let caller = tokio::spawn(async move {
                let late_failure: LateFailure = Some(Box::new(move |()| {
                    Box::pin(async move {
                        released_tx
                            .send(())
                            .expect("completed-failure cleanup observer remains alive");
                    })
                }));
                client
                    .execute_rpc(
                        "lock",
                        "bucket/object",
                        Duration::from_secs(30),
                        async move { Err::<(), _>(status) },
                        RpcCleanup::new(None, late_failure, None),
                    )
                    .await
            });
            timeout(Duration::from_secs(1), evicting_rx)
                .await
                .expect("completed error must reach channel eviction")
                .expect("eviction signal");
            timeout(Duration::from_secs(1), released_rx)
                .await
                .expect("cleanup must transfer before channel eviction suspends")
                .expect("cleanup signal");
            caller.abort();
            assert!(caller.await.expect_err("caller is cancelled during eviction").is_cancelled());
            assert_eq!(
                lock_peer_health_for_test(&addr).detached_rpcs,
                0,
                "completed RPC cannot consume a detached slot"
            );
            reset_lock_peer_health_for_test(&addr);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn test_remote_client_deadline_wins_over_same_tick_transport_timeout() {
        let addr = "http://same-tick-rpc-deadline";
        reset_lock_peer_health_for_test(addr);
        with_lock_peer_health(addr, |health| health.last_success = Some(Instant::now()));
        let client = RemoteClient::new(addr.to_string());
        let budget = Duration::from_millis(50);
        let (released_tx, released_rx) = tokio::sync::oneshot::channel();
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                released_tx.send(()).expect("same-tick cleanup observer remains alive");
            })
        }));
        let result = client
            .execute_rpc(
                "lock",
                "bucket/object",
                budget,
                async move {
                    tokio::time::sleep(budget).await;
                    Err::<(), _>(tonic::Status::cancelled("inner transport deadline expired"))
                },
                RpcCleanup::new(None, late_failure, None),
            )
            .await;
        assert!(
            matches!(result, Err(LockError::Timeout { .. })),
            "expired caller budget must retain timeout classification"
        );
        let health = lock_peer_health_for_test(addr);
        assert_eq!(health.consecutive_timeouts, 1, "same-tick completion must follow timeout eviction policy");
        assert!(
            health.last_eviction.is_none(),
            "a recently serving peer keeps its channel after a caller timeout"
        );
        timeout(Duration::from_secs(1), released_rx)
            .await
            .expect("same-tick ambiguous completion must trigger cleanup")
            .expect("cleanup signal");
        assert_eq!(
            lock_peer_health_for_test(addr).detached_rpcs,
            0,
            "same-tick completion returns detached admission"
        );
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn test_remote_client_timeout_drains_late_grant_during_eviction() {
        let addr = "http://timeout-late-grant-during-eviction";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let (evicting_tx, evicting_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
        eviction_pauses_for_test()
            .lock()
            .expect("eviction pause registry")
            .insert(addr.to_string(), (evicting_tx, resume_rx));
        let (grant_tx, grant_rx) = tokio::sync::oneshot::channel();
        let (released_tx, released_rx) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            let late: LateCompletion<bool> = Some(Box::new(move |granted| {
                Box::pin(async move {
                    released_tx.send(granted).expect("late grant observer remains alive");
                })
            }));
            client
                .execute_rpc(
                    "lock",
                    "bucket/object",
                    Duration::from_millis(25),
                    async move { Ok(grant_rx.await.expect("test controls the late grant")) },
                    RpcCleanup::new(late, None, None),
                )
                .await
        });
        timeout(Duration::from_secs(1), evicting_rx)
            .await
            .expect("timed-out RPC must reach channel eviction")
            .expect("eviction signal");
        assert_eq!(
            lock_peer_health_for_test(addr).detached_rpcs,
            1,
            "eviction waits with a detached RPC owner"
        );
        grant_tx
            .send(true)
            .expect("timed-out stream remains available for a late grant");
        assert!(
            timeout(Duration::from_secs(1), released_rx)
                .await
                .expect("late grant must be cleaned up before eviction resumes")
                .expect("late cleanup result")
        );
        assert!(!caller.is_finished(), "channel eviction is still paused");
        assert_eq!(
            lock_peer_health_for_test(addr).detached_rpcs,
            0,
            "late completion returns detached admission"
        );
        resume_tx.send(()).expect("resume channel eviction");
        let result = caller.await.expect("timed-out caller completes without panicking");
        assert!(
            matches!(result, Err(LockError::Timeout { .. })),
            "caller preserves its RPC timeout result"
        );
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn test_remote_client_success_polls_rpc_on_callers_task() {
        tokio::spawn(async {
            let client = RemoteClient::new("http://direct-poll-success".to_string());
            let caller_id = tokio::task::id();
            let rpc_id = client
                .execute_rpc(
                    "ping",
                    "health-lock-online",
                    Duration::from_secs(1),
                    async { Ok(tokio::task::id()) },
                    RpcCleanup::new(None, None, None),
                )
                .await
                .expect("successful RPC must return its result");
            assert_eq!(rpc_id, caller_id, "successful RPC must not allocate and schedule a separate task");
        })
        .await
        .expect("caller task must complete");
    }

    #[tokio::test]
    async fn test_remote_client_rpc_panic_isolated_and_cleans_up() {
        let (released_tx, released_rx) = tokio::sync::oneshot::channel();
        let caller = tokio::spawn(async move {
            let client = RemoteClient::new("http://direct-poll-panic".to_string());
            let late_failure: LateFailure = Some(Box::new(move |()| {
                Box::pin(async move {
                    released_tx.send(()).expect("panic cleanup observer remains alive");
                })
            }));
            client
                .execute_rpc::<(), _>(
                    "lock",
                    "bucket/object",
                    Duration::from_secs(1),
                    async { panic!("test peer RPC panic") },
                    RpcCleanup::new(None, late_failure, None),
                )
                .await
        });
        let result = caller.await.expect("RPC panic must not escape to its caller");
        assert!(
            matches!(result, Err(LockError::Internal { .. })),
            "RPC panic remains an internal lock failure"
        );
        timeout(Duration::from_secs(1), released_rx)
            .await
            .expect("panic must trigger ambiguous-grant cleanup")
            .expect("cleanup signal");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_timeout_keeps_channel_of_recently_serving_peer() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;
        with_lock_peer_health(&addr, |health| health.last_success = Some(Instant::now()));

        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50"))], async {
            let client = RemoteClient::new(addr.clone());
            let response = client
                .acquire_lock(&test_lock_request(Duration::from_millis(5)))
                .await
                .unwrap();
            assert!(!response.success, "timed out lock acquisition should fail");
            assert!(
                runtime_sources::test_node_channel_is_cached(&addr).await,
                "a peer that served a lock RPC within the liveness window is slow, not gone"
            );
            assert_eq!(lock_peer_health_for_test(&addr).consecutive_timeouts, 1);
        })
        .await;

        accept_task.abort();
        reset_lock_peer_health_for_test(&addr);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_repeated_timeouts_evict_at_most_once_per_cooldown() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50")),
                (rustfs_config::ENV_OBJECT_LOCK_RPC_EVICTION_COOLDOWN_MS, Some("60000")),
            ],
            async {
                let client = RemoteClient::new(addr.clone());
                let request = test_lock_request(Duration::from_millis(5));

                let _ = client.acquire_lock(&request).await.unwrap();
                assert!(
                    !runtime_sources::test_node_channel_is_cached(&addr).await,
                    "the first timeout on a quiet peer evicts the cached channel"
                );

                cache_lazy_channel(&addr).await;
                let _ = client.acquire_lock(&request).await.unwrap();
                assert!(
                    runtime_sources::test_node_channel_is_cached(&addr).await,
                    "a second timeout inside the cooldown must not tear the fresh channel down again"
                );
                assert_eq!(lock_peer_health_for_test(&addr).consecutive_timeouts, 2);
            },
        )
        .await;

        accept_task.abort();
        reset_lock_peer_health_for_test(&addr);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_detaches_timed_out_rpc_and_reclaims_its_slot() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;

        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50"))], async {
            let client = RemoteClient::new(addr.clone());
            let _ = client
                .acquire_lock(&test_lock_request(Duration::from_millis(5)))
                .await
                .unwrap();
            assert_eq!(
                lock_peer_health_for_test(&addr).detached_rpcs,
                1,
                "the timed-out stream keeps running instead of being reset"
            );

            // The hanging listener drops its socket after two seconds; the detached
            // task then observes the transport failure and frees its slot.
            let deadline = Instant::now() + Duration::from_secs(10);
            while lock_peer_health_for_test(&addr).detached_rpcs != 0 {
                assert!(Instant::now() < deadline, "detached RPC slot must be reclaimed once the stream ends");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;

        accept_task.abort();
        reset_lock_peer_health_for_test(&addr);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_cancels_timed_out_rpc_when_detached_budget_is_exhausted() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50")),
                (rustfs_config::ENV_OBJECT_LOCK_RPC_DETACHED_LIMIT, Some("0")),
            ],
            async {
                let client = RemoteClient::new(addr.clone());
                let response = client
                    .acquire_lock(&test_lock_request(Duration::from_millis(5)))
                    .await
                    .unwrap();
                assert!(!response.success);
                assert_eq!(
                    lock_peer_health_for_test(&addr).detached_rpcs,
                    0,
                    "an exhausted detached budget falls back to cancelling the stream"
                );
            },
        )
        .await;

        accept_task.abort();
        reset_lock_peer_health_for_test(&addr);
    }

    #[test]
    fn lock_mutation_helper_marks_single_and_batch_requests_for_rolling_auth() {
        let mut single = Request::new(GenerallyLockRequest {
            args: "single-lock".to_string(),
        });
        attach_lock_mutation_body_digest(&mut single).expect("single lock digest must be attached");
        assert!(
            single
                .extensions()
                .get::<crate::cluster::rpc::http_auth::RollingMutationBodyDigest>()
                .is_some()
        );

        let mut batch = Request::new(BatchGenerallyLockRequest {
            args: vec!["batch-lock".to_string()],
        });
        attach_lock_mutation_body_digest(&mut batch).expect("batch lock digest must be attached");
        assert!(
            batch
                .extensions()
                .get::<crate::cluster::rpc::http_auth::RollingMutationBodyDigest>()
                .is_some()
        );
    }

    #[test]
    fn cached_ping_request_matches_fresh_flatbuffer_payload() {
        let cached = RemoteClient::build_ping_request();
        let fresh = RemoteClient::build_fresh_ping_request_for_test();

        assert_eq!(cached.version, fresh.version);
        assert_eq!(cached.body, fresh.body);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_acquire_lock_uses_rpc_timeout_and_evicts_connection() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50"))], async {
            let client = RemoteClient::new(addr.clone());
            assert_eq!(client.acquire_rpc_timeout(), Some(Duration::from_millis(50)));
            let request = test_lock_request(Duration::from_millis(5));
            let started_at = tokio::time::Instant::now();

            let response = client.acquire_lock(&request).await.unwrap();
            let elapsed = started_at.elapsed();

            assert!(
                elapsed >= Duration::from_millis(40),
                "remote lock RPC should use configured transport timeout, got {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_secs(1),
                "test RPC timeout should keep the test fast, got {elapsed:?}"
            );
            assert!(!response.success, "timed out lock acquisition should fail");
            assert!(
                response
                    .error
                    .as_deref()
                    .is_some_and(|error| error.contains("Remote lock RPC timed out")),
                "expected remote RPC timeout marker, got {:?}",
                response.error
            );
            assert!(
                !runtime_sources::test_node_channel_is_cached(&addr).await,
                "transport timeout should evict cached connection"
            );
        })
        .await;

        accept_task.abort();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_acquire_locks_batch_submitted_timeout_preserves_cleanup_ownership() {
        use http_body_util::BodyExt as _;
        use hyper::{body::Frame, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use tonic_prost::prost::Message as _;

        ensure_test_rpc_secret();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind batch timeout peer");
        let addr = format!("http://{}", listener.local_addr().expect("batch timeout peer address"));
        let (received_tx, mut received_rx) = tokio::sync::mpsc::unbounded_channel();
        let (cleanup_tx, mut cleanup_rx) = tokio::sync::mpsc::unbounded_channel();
        let release_response = Arc::new(tokio::sync::Notify::new());
        let server_release = Arc::clone(&release_response);
        let server = tokio::spawn(async move {
            let mut connections = tokio::task::JoinSet::new();
            loop {
                let (stream, _) = listener.accept().await.expect("accept batch timeout peer connection");
                let received_tx = received_tx.clone();
                let cleanup_tx = cleanup_tx.clone();
                let release = Arc::clone(&server_release);
                connections.spawn(async move {
                    let service = service_fn(move |request: http::Request<hyper::body::Incoming>| {
                        let received_tx = received_tx.clone();
                        let cleanup_tx = cleanup_tx.clone();
                        let release = Arc::clone(&release);
                        async move {
                            let is_acquire = request.uri().path().ends_with("/LockBatch");
                            assert!(is_acquire || request.uri().path().ends_with("/UnLockBatch"));
                            let body = request
                                .into_body()
                                .collect()
                                .await
                                .expect("complete batch payload")
                                .to_bytes();
                            assert!(body.len() >= 5, "uncompressed unary protobuf frame");
                            assert_eq!(body[0], 0);
                            let args = BatchGenerallyLockRequest::decode(&body[5..]).expect("decode batch request");
                            let ids = args
                                .args
                                .iter()
                                .map(|json| serde_json::from_str::<LockRequest>(json).expect("lock request JSON").lock_id)
                                .collect::<Vec<_>>();
                            let count = ids.len();
                            if is_acquire {
                                // Unlike an idle TCP listener, consuming the complete
                                // gRPC payload proves dispatch before the response stalls.
                                received_tx.send(ids).expect("payload observer");
                                release.notified().await;
                            } else {
                                cleanup_tx.send(ids).expect("exact-ID cleanup observer");
                            }
                            let response = BatchGenerallyLockResponse {
                                results: (0..count)
                                    .map(|_| GenerallyLockResult {
                                        success: true,
                                        release_status: if is_acquire {
                                            LockReleaseStatus::Unspecified.into()
                                        } else {
                                            LockReleaseStatus::Released.into()
                                        },
                                        ..Default::default()
                                    })
                                    .collect(),
                            }
                            .encode_to_vec();
                            let mut framed = vec![0];
                            framed.extend_from_slice(&u32::try_from(response.len()).expect("small response").to_be_bytes());
                            framed.extend_from_slice(&response);
                            let mut trailers = http::HeaderMap::new();
                            trailers.insert("grpc-status", "0".parse().expect("gRPC status"));
                            let frames = [
                                Ok::<_, tonic::Status>(Frame::data(Bytes::from(framed))),
                                Ok(Frame::trailers(trailers)),
                            ];
                            Ok::<_, std::convert::Infallible>(
                                http::Response::builder()
                                    .header("content-type", "application/grpc")
                                    .body(tonic::body::Body::new(http_body_util::StreamBody::new(futures::stream::iter(frames))))
                                    .expect("gRPC response"),
                            )
                        }
                    });
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        reset_lock_peer_health_for_test(&addr);
        let channel = TonicEndpoint::from_shared(addr.clone())
            .expect("batch timeout endpoint")
            .connect()
            .await
            .expect("connect batch timeout peer");
        runtime_sources::cache_test_node_channel(addr.clone(), channel).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("2000"))], async {
            let client = RemoteClient::new(addr.clone());
            let request = test_lock_request(Duration::from_millis(5));
            let expected_id = request.lock_id.clone();
            let started_at = tokio::time::Instant::now();
            let pending = tokio::spawn(async move {
                client
                    .acquire_locks_batch_until(&[request], Instant::now() + Duration::from_secs(5))
                    .await
            });
            let received = timeout(Duration::from_secs(2), received_rx.recv())
                .await
                .expect("peer consumes the batch payload")
                .expect("payload event");
            assert_eq!(received, vec![expected_id.clone()]);
            assert!(!pending.is_finished(), "payload receipt must precede the response deadline");
            let outcomes = timeout(Duration::from_secs(5), pending)
                .await
                .expect("configured RPC timeout bounds the caller")
                .expect("batch acquisition task");
            let elapsed = started_at.elapsed();
            assert!(
                elapsed >= Duration::from_millis(1800),
                "remote batch lock RPC should use configured transport timeout, got {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_secs(5),
                "test RPC timeout should keep the test fast, got {elapsed:?}"
            );
            assert!(
                matches!(
                    outcomes.as_slice(),
                    [BatchAcquireOutcome::Ambiguous {
                        error: LockError::Timeout { .. },
                        cleanup_owned_by_client: true,
                    }]
                ),
                "a submitted batch with no timely response must retain cleanup ownership: {outcomes:?}"
            );
            release_response.notify_one();
            let cleaned = timeout(Duration::from_secs(2), cleanup_rx.recv())
                .await
                .expect("late cleanup reaches the peer")
                .expect("cleanup event");
            assert_eq!(cleaned, vec![expected_id], "cleanup must retain the submitted exact lock ID");
            timeout(Duration::from_secs(2), async {
                loop {
                    let health = lock_peer_health_for_test(&addr);
                    if health.detached_rpcs == 0 && health.request_in_flight == 0 && health.late_release_in_flight == 0 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("late RPC and cleanup admission are released");
            assert!(
                matches!(cleanup_rx.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)),
                "one successful exact-ID ACK must settle cleanup without another attempt"
            );
        })
        .await;

        server.abort();
        let _ = server.await;
        rustfs_protos::evict_failed_connection(&addr).await;
        reset_lock_peer_health_for_test(&addr);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_release_uses_rpc_timeout_and_evicts_connection() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50"))], async {
            let client = RemoteClient::new(addr.clone());
            let request = test_lock_request(Duration::from_millis(5));
            let started_at = tokio::time::Instant::now();

            let err = client.release(&request.lock_id).await.expect_err("release should time out");
            let elapsed = started_at.elapsed();

            assert!(
                elapsed >= Duration::from_millis(40),
                "remote release RPC should use configured transport timeout, got {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_secs(1),
                "test RPC timeout should keep the test fast, got {elapsed:?}"
            );
            assert!(matches!(err, LockError::Timeout { .. }), "expected remote release timeout, got {err:?}");
            assert!(
                !runtime_sources::test_node_channel_is_cached(&addr).await,
                "release timeout should evict cached connection"
            );
        })
        .await;

        accept_task.abort();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_is_online_uses_health_timeout_and_evicts_connection() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_HEALTH_LOCK_ONLINE_TIMEOUT_MS, Some("50")),
                (rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("1000")),
            ],
            async {
                let client = RemoteClient::new(addr.clone());
                let started_at = tokio::time::Instant::now();

                let online = client.is_online().await;
                let elapsed = started_at.elapsed();

                assert!(!online, "hanging remote lock peer must not be reported online");
                assert!(
                    elapsed >= Duration::from_millis(40),
                    "remote online check should honor configured health timeout, got {elapsed:?}"
                );
                assert!(
                    elapsed < Duration::from_secs(1),
                    "health timeout should keep readiness probes bounded, got {elapsed:?}"
                );
                assert!(
                    !runtime_sources::test_node_channel_is_cached(&addr).await,
                    "online-check timeout should evict cached connection"
                );
            },
        )
        .await;

        accept_task.abort();
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_refresh_tonic_error_evicts_connection() {
        ensure_test_rpc_secret();
        let Some(addr) = closed_listener_addr().await else {
            return;
        };
        reset_lock_peer_health_for_test(&addr);
        cache_lazy_channel(&addr).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("500"))], async {
            let client = RemoteClient::new(addr.clone());
            let request = test_lock_request(Duration::from_millis(5));

            let err = client
                .refresh(&request.lock_id)
                .await
                .expect_err("refresh should report tonic failure");

            assert!(
                err.to_string().contains("refresh RPC failed"),
                "expected refresh RPC failure marker, got {err}"
            );
            assert!(
                !runtime_sources::test_node_channel_is_cached(&addr).await,
                "refresh tonic error should evict cached connection"
            );
        })
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn test_remote_client_check_status_timeout_evicts_connection_and_preserves_status_shape() {
        ensure_test_rpc_secret();
        let Some((addr, accept_task)) = spawn_hanging_listener().await else {
            return;
        };
        cache_lazy_channel(&addr).await;
        assert!(runtime_sources::test_node_channel_is_cached(&addr).await);

        temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50"))], async {
            let client = RemoteClient::new(addr.clone());
            let request = test_lock_request(Duration::from_millis(5));
            let started_at = tokio::time::Instant::now();

            let status = client.check_status(&request.lock_id).await.unwrap();
            let elapsed = started_at.elapsed();

            assert!(
                elapsed >= Duration::from_millis(40),
                "remote check_status RPC should use configured transport timeout, got {elapsed:?}"
            );
            assert!(
                elapsed < Duration::from_secs(1),
                "test RPC timeout should keep the test fast, got {elapsed:?}"
            );
            let info = status.expect("communication failure should preserve unknown lock status shape");
            assert_eq!(info.id, request.lock_id);
            assert_eq!(info.owner, "unknown");
            assert!(
                !runtime_sources::test_node_channel_is_cached(&addr).await,
                "check_status timeout should evict cached connection"
            );
        })
        .await;

        accept_task.abort();
    }

    #[test]
    fn test_is_transport_failure_classifies_only_channel_level_errors() {
        use tonic::{Code, Status};

        // Genuine transport failures: broken/unusable channel.
        for code in [Code::Unavailable, Code::DeadlineExceeded, Code::Unknown, Code::Cancelled] {
            assert!(
                RemoteClient::is_transport_failure(&Status::new(code, "boom")),
                "{code:?} should be treated as a transport failure"
            );
        }

        // A status carrying an underlying transport error as its source is a transport failure
        // regardless of code (tonic reports connection/h2 breakage this way).
        let sourced = Status::from_error(Box::new(std::io::Error::new(std::io::ErrorKind::ConnectionReset, "reset")));
        assert!(
            RemoteClient::is_transport_failure(&sourced),
            "a status with an underlying transport source should be a transport failure"
        );

        // Server-produced application statuses arrive on a healthy channel and must NOT evict it.
        for code in [
            Code::Unauthenticated,
            Code::PermissionDenied,
            Code::Internal,
            Code::FailedPrecondition,
            Code::InvalidArgument,
            Code::NotFound,
            Code::AlreadyExists,
            Code::ResourceExhausted,
            Code::Unimplemented,
            Code::Aborted,
            Code::OutOfRange,
        ] {
            assert!(
                !RemoteClient::is_transport_failure(&Status::new(code, "denied")),
                "{code:?} is an application status and must not be treated as a transport failure"
            );
        }
    }

    #[tokio::test]
    async fn stale_boot_epoch_rejections_do_not_open_lock_request_breaker() {
        let addr = "http://stale-boot-epoch-lock-breaker:9000";
        let client = RemoteClient::new(addr.to_string());
        reset_lock_peer_health_for_test(addr);

        for _ in 0..LOCK_RPC_REQUEST_BACKOFF_THRESHOLD {
            let error = client
                .execute_rpc::<(), _>(
                    "lock",
                    "bucket/new-object",
                    Duration::from_secs(1),
                    async { Err(tonic::Status::unavailable("RPC boot epoch changed")) },
                    RpcCleanup::new(None, None, None),
                )
                .await
                .expect_err("a stale epoch still rejects the operation before execution");
            assert!(error.to_string().contains("RPC boot epoch changed"));
        }

        let health = lock_peer_health_for_test(addr);
        assert_eq!(health.request_consecutive_timeouts, 0);
        assert!(health.request_backoff_until.is_none());
        assert!(health.last_eviction.is_none());
        let admission = client
            .admit_lock_request("lock")
            .expect("authenticated epoch refresh may proceed immediately");
        client.release_lock_request("lock", Some(admission));
        reset_lock_peer_health_for_test(addr);
    }

    #[test]
    #[serial_test::serial]
    fn test_remote_client_rpc_timeout_honors_configured_deadline() {
        temp_env::with_var(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, None::<&str>, || {
            assert_eq!(
                RemoteClient::rpc_timeout(),
                Duration::from_millis(rustfs_config::DEFAULT_OBJECT_LOCK_RPC_TIMEOUT_MS)
            );
        });
        temp_env::with_var(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("50"), || {
            assert_eq!(RemoteClient::rpc_timeout(), Duration::from_millis(50));
        });
        temp_env::with_var(rustfs_config::ENV_OBJECT_LOCK_RPC_TIMEOUT_MS, Some("0"), || {
            assert_eq!(RemoteClient::rpc_timeout(), Duration::from_millis(1));
        });
    }

    #[test]
    #[serial_test::serial]
    fn test_remote_client_online_timeout_honors_configured_deadline() {
        temp_env::with_var(rustfs_config::ENV_HEALTH_LOCK_ONLINE_TIMEOUT_MS, None::<&str>, || {
            assert_eq!(
                RemoteClient::online_check_timeout(),
                Duration::from_millis(rustfs_config::DEFAULT_HEALTH_LOCK_ONLINE_TIMEOUT_MS)
            );
        });
        temp_env::with_var(rustfs_config::ENV_HEALTH_LOCK_ONLINE_TIMEOUT_MS, Some("50"), || {
            assert_eq!(RemoteClient::online_check_timeout(), Duration::from_millis(50));
        });
        temp_env::with_var(rustfs_config::ENV_HEALTH_LOCK_ONLINE_TIMEOUT_MS, Some("0"), || {
            assert_eq!(RemoteClient::online_check_timeout(), Duration::from_millis(1));
        });
    }

    #[test]
    fn test_late_release_retry_delays_capped_at_one_second() {
        let max_delay = LATE_RELEASE_RETRY_DELAYS
            .iter()
            .copied()
            .max()
            .expect("retry schedule is non-empty");
        assert!(
            max_delay <= Duration::from_secs(1),
            "late release retry steps must cap at 1s for prompt post-heal recovery, got {max_delay:?}"
        );
        let total_window: Duration = LATE_RELEASE_RETRY_DELAYS.iter().copied().sum();
        assert!(
            total_window >= Duration::from_secs(150),
            "late release retry schedule must cover the 150s inbound lock signed-age window, got {total_window:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn test_detached_rpc_starts_speculative_late_failure_after_grace_while_draining() {
        let addr = "http://detached-rpc-speculative-late-failure";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let (future_complete_tx, future_complete_rx) = tokio::sync::oneshot::channel::<()>();
        let (late_failure_tx, late_failure_rx) = tokio::sync::oneshot::channel::<Instant>();
        let late_failure_runs = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let late_failure_runs_hook = Arc::clone(&late_failure_runs);
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                late_failure_runs_hook.fetch_add(1, Ordering::SeqCst);
                let _ = late_failure_tx.send(Instant::now());
            })
        }));

        let budget = Duration::from_millis(50);
        let started_at = Instant::now();
        let result = client
            .execute_rpc::<(), _>(
                "lock",
                "bucket/stalled-object",
                budget,
                async move {
                    let _ = future_complete_rx.await;
                    Err(tonic::Status::cancelled("stalled stream eventually closed"))
                },
                RpcCleanup::new(None, late_failure, client.admit_lock_request_guard("lock")),
            )
            .await;
        assert!(
            matches!(result, Err(LockError::Timeout { .. })),
            "caller should return timeout once RPC budget elapses"
        );
        let expected_detach_at = started_at + budget;
        assert_eq!(lock_peer_health_for_test(addr).detached_rpcs, 1);
        assert_eq!(lock_peer_health_for_test(addr).request_in_flight, 1);

        // Speculative late_failure must fire once DETACH_LATE_FAILURE_GRACE elapses,
        // without waiting 30s for the stalled H2 response to unwind. Measure from
        // `started_at + budget` rather than post-`execute_rpc` `Instant::now()` because
        // `finish_rpc_eviction()` awaits the process-global connection map lock after
        // detaching; under `start_paused = true` with parallel tests, brief lock
        // contention can auto-advance paused time past the grace timer before
        // `execute_rpc` returns.
        let fired_at = timeout(DETACH_LATE_FAILURE_GRACE + Duration::from_secs(1), late_failure_rx)
            .await
            .expect("speculative late_failure must fire promptly after grace")
            .expect("speculative late_failure timestamp");
        let delay_after_detach = fired_at.saturating_duration_since(expected_detach_at);
        assert!(
            delay_after_detach >= DETACH_LATE_FAILURE_GRACE,
            "speculative cleanup must wait for the grace window, fired after {delay_after_detach:?}"
        );
        assert!(
            delay_after_detach < DETACH_LATE_FAILURE_GRACE + Duration::from_millis(100),
            "speculative cleanup must fire promptly after grace, fired after {delay_after_detach:?}"
        );
        assert!(
            fired_at.saturating_duration_since(started_at) < Duration::from_secs(5),
            "speculative cleanup must not block behind a 30s stalled stream"
        );
        assert_eq!(
            lock_peer_health_for_test(addr).detached_rpcs,
            1,
            "stalled stream must continue draining in the background instead of being cancelled"
        );

        // Letting the stalled stream drain much later must reclaim its slot without
        // invoking late_failure a second time.
        tokio::time::advance(Duration::from_secs(25)).await;
        future_complete_tx
            .send(())
            .expect("detached future must still be alive and polling");
        timeout(Duration::from_secs(1), async {
            while lock_peer_health_for_test(addr).detached_rpcs != 0 || lock_peer_health_for_test(addr).request_in_flight != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("drained detached RPC must release detached and request slots");
        assert_eq!(
            late_failure_runs.load(Ordering::SeqCst),
            1,
            "late_failure must not run a second time after speculative cleanup already started"
        );
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test(start_paused = true)]
    async fn test_detached_rpc_aborts_speculative_cleanup_when_late_response_arrives() {
        let addr = "http://detached-rpc-speculative-aborted-on-late-ok";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let (response_tx, response_rx) = tokio::sync::oneshot::channel::<bool>();
        let (speculative_started_tx, speculative_started_rx) = tokio::sync::oneshot::channel::<()>();
        let (speculative_dropped_tx, speculative_dropped_rx) = tokio::sync::oneshot::channel::<()>();
        let (late_tx, late_rx) = tokio::sync::oneshot::channel::<bool>();

        struct NotifyOnDrop(Option<tokio::sync::oneshot::Sender<()>>);
        impl Drop for NotifyOnDrop {
            fn drop(&mut self) {
                if let Some(tx) = self.0.take() {
                    let _ = tx.send(());
                }
            }
        }

        let late: LateCompletion<bool> = Some(Box::new(move |granted| {
            Box::pin(async move {
                let _ = late_tx.send(granted);
            })
        }));
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                let _drop_guard = NotifyOnDrop(Some(speculative_dropped_tx));
                let _ = speculative_started_tx.send(());
                std::future::pending::<()>().await;
            })
        }));

        let result = client
            .execute_rpc(
                "lock",
                "bucket/late-ok-object",
                Duration::from_millis(50),
                async move { Ok(response_rx.await.expect("detached future stays alive until late response")) },
                RpcCleanup::new(late, late_failure, None),
            )
            .await;
        assert!(matches!(result, Err(LockError::Timeout { .. })));

        // Wait until speculative cleanup starts after DETACH_LATE_FAILURE_GRACE.
        timeout(DETACH_LATE_FAILURE_GRACE + Duration::from_secs(1), speculative_started_rx)
            .await
            .expect("speculative cleanup starts after grace")
            .expect("speculative start signal");

        // Now deliver a late Ok response: speculative cleanup must be aborted and
        // confirmed `late` hook must run with the response.
        response_tx.send(true).expect("deliver late response");
        timeout(Duration::from_secs(1), speculative_dropped_rx)
            .await
            .expect("unfinished speculative cleanup must be aborted on late Ok response")
            .expect("speculative drop signal");
        assert!(
            timeout(Duration::from_secs(1), late_rx)
                .await
                .expect("late completion hook must run on late Ok response")
                .expect("late hook value")
        );
        assert_eq!(lock_peer_health_for_test(addr).detached_rpcs, 0);
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test(start_paused = true)]
    async fn test_speculative_uncertain_cleanup_settles_promptly_after_detached_rpc_fails() {
        let addr = "http://speculative-uncertain-settles-after-rpc-failure";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let lock_id = LockId::new_unique(&ObjectKey::new("bucket", "partition-dropped-lock"));

        // Case 1: `AlreadyAbsent` while the RPC is still in flight does not settle;
        // once `rpc_failed_without_response` becomes true, a transport error resets the
        // confirmation count and 2 consecutive `AlreadyAbsent` responses settle cleanly.
        let rpc_failed = Arc::new(AtomicBool::new(false));
        let rpc_failed_probe = Arc::clone(&rpc_failed);
        let probe_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let probe_calls_inner = Arc::clone(&probe_calls);
        let started_at = Instant::now();
        let settled = client
            .release_late_acquisitions_with_probe(
                vec![lock_id.clone()],
                AcquisitionCleanup::Uncertain,
                Some(rpc_failed),
                move |ids| {
                    let rpc_failed_probe = Arc::clone(&rpc_failed_probe);
                    let probe_calls_inner = Arc::clone(&probe_calls_inner);
                    async move {
                        let call = probe_calls_inner.fetch_add(1, Ordering::SeqCst);
                        match call {
                            0 => Ok(vec![LockCleanupOutcome::AlreadyAbsent; ids.len()]),
                            1 => {
                                rpc_failed_probe.store(true, Ordering::Release);
                                Ok(vec![LockCleanupOutcome::AlreadyAbsent; ids.len()])
                            }
                            2 => Err(LockError::internal("transient transport error")),
                            _ => Ok(vec![LockCleanupOutcome::AlreadyAbsent; ids.len()]),
                        }
                    }
                },
            )
            .await;
        let elapsed = started_at.elapsed();
        assert!(settled, "uncertain cleanup must settle once RPC fails and AlreadyAbsent is confirmed");
        assert_eq!(
            probe_calls.load(Ordering::SeqCst),
            5,
            "expected 2 pre-failure probes + 1 transport error + 2 post-failure AlreadyAbsent confirmations"
        );
        assert!(
            elapsed < Duration::from_secs(5),
            "settled speculative cleanup must not wait out the 31s schedule (elapsed={elapsed:?})"
        );

        // Case 2: end-to-end through `detach_rpc` — speculative cleanup keeps polling while
        // the detached RPC is still alive, then settles promptly once the detached RPC fails.
        let rpc_failed = Arc::new(AtomicBool::new(false));
        let (rpc_fail_tx, rpc_fail_rx) = tokio::sync::oneshot::channel::<()>();
        let (cleanup_done_tx, mut cleanup_done_rx) = tokio::sync::oneshot::channel::<(bool, usize)>();
        let speculative_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let speculative_calls_hook = Arc::clone(&speculative_calls);
        let cleanup_client = client.clone();
        let cleanup_lock_id = lock_id.clone();
        let cleanup_rpc_failed = Arc::clone(&rpc_failed);
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                let calls = Arc::clone(&speculative_calls_hook);
                let ok = cleanup_client
                    .release_late_acquisitions_with_probe(
                        vec![cleanup_lock_id],
                        AcquisitionCleanup::Uncertain,
                        Some(cleanup_rpc_failed),
                        move |ids| {
                            let calls = Arc::clone(&calls);
                            async move {
                                calls.fetch_add(1, Ordering::SeqCst);
                                Ok(vec![LockCleanupOutcome::AlreadyAbsent; ids.len()])
                            }
                        },
                    )
                    .await;
                let _ = cleanup_done_tx.send((ok, speculative_calls_hook.load(Ordering::SeqCst)));
            })
        }));

        let result = client
            .execute_rpc::<(), _>(
                "lock",
                "bucket/partition-dropped-lock",
                Duration::from_millis(50),
                async move {
                    let _ = rpc_fail_rx.await;
                    Err(tonic::Status::unavailable("partition dropped acquire stream"))
                },
                RpcCleanup::new(None, late_failure, None).with_rpc_failed_without_response(Arc::clone(&rpc_failed)),
            )
            .await;
        assert!(matches!(result, Err(LockError::Timeout { .. })));

        // Advance past grace + retries incrementally while the detached RPC is still in flight.
        for _ in 0..20 {
            if speculative_calls.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::advance(Duration::from_millis(250)).await;
            tokio::task::yield_now().await;
        }
        assert!(!rpc_failed.load(Ordering::Acquire));
        assert!(
            speculative_calls.load(Ordering::SeqCst) >= 2,
            "speculative cleanup should be polling while detached RPC is still in flight"
        );
        assert!(
            cleanup_done_rx.try_recv().is_err(),
            "AlreadyAbsent must not settle speculative cleanup before the detached RPC fails"
        );

        // Terminate the detached RPC with a transport error; speculative cleanup must settle promptly.
        let failed_at = Instant::now();
        rpc_fail_tx
            .send(())
            .expect("detached RPC must still be awaiting transport outcome");
        let (settled, total_calls) = timeout(Duration::from_secs(5), cleanup_done_rx)
            .await
            .expect("speculative cleanup must settle promptly once detached RPC fails")
            .expect("cleanup result");
        let settle_elapsed = failed_at.elapsed();
        assert!(settled);
        assert!(rpc_failed.load(Ordering::Acquire));
        assert!(
            total_calls < LATE_RELEASE_RETRY_DELAYS.len(),
            "must stop well before exhausting all 35 retries (total_calls={total_calls})"
        );
        assert!(
            settle_elapsed < Duration::from_secs(4),
            "should settle within ~2 confirmation steps after RPC failure (settle_elapsed={settle_elapsed:?})"
        );

        // Case 3: peer boot epoch rotation after RPC failure settles immediately on first check.
        let epoch_addr = "http://speculative-uncertain-boot-epoch-changed:9000";
        reset_lock_peer_health_for_test(epoch_addr);
        let epoch_client = RemoteClient::new(epoch_addr.to_string());
        let epoch_1 = uuid::Uuid::new_v4();
        let epoch_2 = uuid::Uuid::new_v4();
        crate::cluster::rpc::client::set_peer_authenticated_boot_epoch_for_addr_for_test(epoch_addr, Some(epoch_1));
        assert_eq!(
            crate::cluster::rpc::client::peer_authenticated_boot_epoch_for_addr(epoch_addr),
            Some(epoch_1)
        );
        let rpc_failed_epoch = Arc::new(AtomicBool::new(true));
        let epoch_probe_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let epoch_probe_calls_inner = Arc::clone(&epoch_probe_calls);
        let settled_epoch = epoch_client
            .release_late_acquisitions_with_probe(
                vec![lock_id],
                AcquisitionCleanup::Uncertain,
                Some(rpc_failed_epoch),
                move |ids| {
                    let calls = Arc::clone(&epoch_probe_calls_inner);
                    async move {
                        calls.fetch_add(1, Ordering::SeqCst);
                        crate::cluster::rpc::client::set_peer_authenticated_boot_epoch_for_addr_for_test(
                            epoch_addr,
                            Some(epoch_2),
                        );
                        Ok(vec![LockCleanupOutcome::AlreadyAbsent; ids.len()])
                    }
                },
            )
            .await;
        crate::cluster::rpc::client::set_peer_authenticated_boot_epoch_for_addr_for_test(epoch_addr, None);
        assert!(settled_epoch, "peer boot epoch rotation after RPC failure must settle immediately");
        assert_eq!(epoch_probe_calls.load(Ordering::SeqCst), 1);

        reset_lock_peer_health_for_test(epoch_addr);
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test(start_paused = true)]
    async fn test_detached_rpc_exhausted_budget_marks_rpc_failed_for_cleanup_settlement() {
        let addr = "http://detached-budget-exhausted-marks-failed:9000";
        reset_lock_peer_health_for_test(addr);
        let limit = RemoteClient::detached_rpc_limit();
        with_lock_peer_health(addr, |health| {
            health.detached_rpcs = limit;
        });

        let client = RemoteClient::new(addr.to_string());
        let lock_id = LockId::new_unique(&ObjectKey::new("jepsen", "budget-exhausted-lock"));
        let rpc_failed = Arc::new(AtomicBool::new(false));
        let (done_tx, done_rx) = tokio::sync::oneshot::channel::<(bool, usize)>();
        let probe_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let probe_calls_hook = Arc::clone(&probe_calls);
        let cleanup_client = client.clone();
        let cleanup_rpc_failed = Arc::clone(&rpc_failed);
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                let calls = Arc::clone(&probe_calls_hook);
                let ok = cleanup_client
                    .release_late_acquisitions_with_probe(
                        vec![lock_id],
                        AcquisitionCleanup::Uncertain,
                        Some(cleanup_rpc_failed),
                        move |ids| {
                            let calls = Arc::clone(&calls);
                            async move {
                                calls.fetch_add(1, Ordering::SeqCst);
                                Ok(vec![LockCleanupOutcome::AlreadyAbsent; ids.len()])
                            }
                        },
                    )
                    .await;
                let _ = done_tx.send((ok, probe_calls_hook.load(Ordering::SeqCst)));
            })
        }));

        let result = client
            .execute_rpc::<(), _>(
                "lock",
                "jepsen/budget-exhausted-lock",
                Duration::from_millis(50),
                std::future::pending(),
                RpcCleanup::new(None, late_failure, None).with_rpc_failed_without_response(Arc::clone(&rpc_failed)),
            )
            .await;
        assert!(matches!(result, Err(LockError::Timeout { .. })));
        assert!(
            rpc_failed.load(Ordering::Acquire),
            "aborting future when detached budget is exhausted must mark rpc_failed_without_response"
        );

        let (settled, total_calls) = timeout(Duration::from_secs(5), done_rx)
            .await
            .expect("cleanup must settle promptly once cancelled future marks rpc_failed")
            .expect("cleanup outcome");
        assert!(settled);
        assert_eq!(total_calls, usize::from(UNCERTAIN_ABSENT_CONFIRMATIONS_AFTER_RPC_FAILURE));
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn pre_handler_replay_exhaustion_skips_late_failure_cleanup() {
        let addr = "http://127.0.0.1:49998";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let rpc_failed = Arc::new(AtomicBool::new(false));
        let late_failure_spawned = Arc::new(AtomicBool::new(false));
        let late_flag = Arc::clone(&late_failure_spawned);
        let late_failure: LateFailure = Some(Box::new(move |()| {
            Box::pin(async move {
                late_flag.store(true, Ordering::SeqCst);
            })
        }));

        let dispatch = BatchLockRpcDeadline::new(Instant::now() + Duration::from_secs(5), Duration::from_millis(50));
        let mut status = tonic::Status::resource_exhausted("RPC replay admission exhausted");
        status
            .metadata_mut()
            .insert("x-rustfs-rpc-admission", tonic::metadata::MetadataValue::from_static("replay-cache"));

        let result: Result<Response<()>> = client
            .execute_rpc_until(
                "lock_batch",
                "rsi/replay-exhausted-batch",
                Duration::from_secs(5),
                Instant::now() + Duration::from_secs(5),
                false,
                async move { Err(status) },
                RpcCleanup::new(None, late_failure, None)
                    .with_batch_deadline(dispatch)
                    .with_rpc_failed_without_response(Arc::clone(&rpc_failed)),
            )
            .await;

        let err = result.expect_err("replay admission exhaustion must return error");
        assert!(RemoteClient::is_pre_handler_replay_admission_error(&err));
        tokio::task::yield_now().await;
        assert!(
            !rpc_failed.load(Ordering::Acquire),
            "pre-handler replay rejection must not mark rpc_failed_without_response"
        );
        assert!(
            !late_failure_spawned.load(Ordering::SeqCst),
            "pre-handler replay rejection must not spawn speculative late_failure unlock storm"
        );
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test(start_paused = true)]
    async fn detached_timed_out_probe_releases_probe_slot_while_stalled_stream_drains() {
        let addr = "http://127.0.0.1:49997";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());

        for _ in 0..LOCK_RPC_REQUEST_BACKOFF_THRESHOLD {
            let admission = client.admit_lock_request("lock").expect("admit before breaker opens");
            client.record_request_timeout("lock", Duration::from_secs(3), Some(admission));
            client.release_lock_request("lock", Some(admission));
        }
        let initial_backoff = lock_peer_health_for_test(addr).request_backoff;
        assert!(client.admit_lock_request("lock").is_none(), "breaker must open after threshold");

        tokio::time::advance(initial_backoff).await;
        let probe_guard = client
            .admit_lock_request_guard("lock")
            .expect("half-open breaker must admit first probe");
        assert!(matches!(probe_guard.admission, Some(LockRequestAdmission::Probe(_))));
        assert!(
            lock_peer_health_for_test(addr).request_probe_generation.is_some(),
            "in-flight probe owns the probe generation"
        );

        let (stalled_tx, stalled_rx) = tokio::sync::oneshot::channel::<()>();
        let timed_out = client
            .execute_rpc::<(), _>(
                "lock",
                "bucket/volume-proxy-probe",
                Duration::from_millis(50),
                async move {
                    let _ = stalled_rx.await;
                    Err(tonic::Status::cancelled("blackholed stream eventually closed"))
                },
                RpcCleanup::new(None, None, Some(probe_guard)),
            )
            .await;
        assert!(matches!(timed_out, Err(LockError::Timeout { .. })));

        let after_detach = lock_peer_health_for_test(addr);
        assert_eq!(after_detach.detached_rpcs, 1, "timed-out probe remains detached while draining");
        assert_eq!(after_detach.request_in_flight, 1, "detached probe retains in-flight accounting");
        assert!(
            after_detach.request_probe_generation.is_none(),
            "detaching a timed-out probe must release the probe slot so the next probe is not deadlocked behind a stalled socket"
        );

        tokio::time::advance(after_detach.request_backoff).await;
        let next_probe = client
            .admit_lock_request("lock")
            .expect("next half-open probe must be admitted once backoff elapses even while old stream is stalled");
        assert!(matches!(next_probe, LockRequestAdmission::Probe(_)));
        client.record_rpc_success("lock", Some(next_probe));
        client.release_lock_request("lock", Some(next_probe));
        assert!(
            lock_peer_health_for_test(addr).request_backoff_until.is_none(),
            "successful second probe must close the breaker"
        );

        let _ = stalled_tx.send(());
        timeout(Duration::from_secs(1), async {
            while lock_peer_health_for_test(addr).detached_rpcs != 0 || lock_peer_health_for_test(addr).request_in_flight != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("late stalled stream completion must drain cleanly");
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test(start_paused = true)]
    async fn peer_transport_and_ping_recovery_expedite_half_open_lock_probe() {
        let addr = "http://127.0.0.1:49996";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(format!("{addr}/tmp/node0/drive1"));

        for _ in 0..LOCK_RPC_REQUEST_BACKOFF_THRESHOLD {
            let admission = client.admit_lock_request("lock").expect("admit before breaker opens");
            client.record_request_timeout("lock", Duration::from_secs(3), Some(admission));
            client.release_lock_request("lock", Some(admission));
        }
        // Escalate backoff well past a 5s foreground PUT lock budget.
        for _ in 0..5 {
            let backoff = lock_peer_health_for_test(addr).request_backoff;
            tokio::time::advance(backoff).await;
            let probe = client.admit_lock_request("lock").expect("admit probe during outage");
            client.record_request_timeout("lock", Duration::from_secs(3), Some(probe));
            client.release_lock_request("lock", Some(probe));
        }
        assert!(
            lock_peer_health_for_test(addr).request_backoff >= Duration::from_secs(16),
            "outage backoff should exceed the 5s foreground PUT timeout"
        );
        assert!(client.admit_lock_request("lock").is_none(), "breaker stays open during outage");

        // Healthy-channel ping without a prior ping failure must NOT bypass overload backoff.
        client.record_rpc_success("ping", None);
        assert!(
            client.admit_lock_request("lock").is_none(),
            "same-epoch ping without prior ping failure must keep backoff intact"
        );

        // Disk recovery for the same peer authority transitions the breaker immediately to half-open.
        expedite_lock_probe_for_peer(addr);
        let recovery_probe = client
            .admit_lock_request("lock")
            .expect("disk recovery must immediately admit a single half-open lock probe");
        assert!(matches!(recovery_probe, LockRequestAdmission::Probe(_)));
        assert!(
            client.admit_lock_request("lock").is_none(),
            "half-open recovery must still admit only one probe at a time"
        );
        // Simulate probe timeout again, then test ping failure -> ping recovery transition.
        client.record_request_timeout("lock", Duration::from_secs(3), Some(recovery_probe));
        client.release_lock_request("lock", Some(recovery_probe));
        assert!(client.admit_lock_request("lock").is_none());

        client.note_ping_failure();
        client.record_rpc_success("ping", None);
        let ping_recovery_probe = client
            .admit_lock_request("lock")
            .expect("ping recovery after ping failure must immediately admit a half-open lock probe");
        assert!(matches!(ping_recovery_probe, LockRequestAdmission::Probe(_)));
        client.record_rpc_success("lock", Some(ping_recovery_probe));
        client.release_lock_request("lock", Some(ping_recovery_probe));
        assert!(
            lock_peer_health_for_test(addr).request_backoff_until.is_none(),
            "successful probe closes the breaker"
        );
        reset_lock_peer_health_for_test(addr);
    }

    #[tokio::test]
    async fn peer_s3_recovery_expedites_one_lock_probe_only_for_the_recovered_endpoint() {
        use crate::cluster::rpc::peer_s3_client::RemotePeerS3Client;
        use crate::cluster::rpc::remote_disk::peer_health_for_addr;
        use crate::layout::endpoints::Node;
        use tokio::net::TcpSocket;

        // Reserve the endpoint without accepting connections until the monitor observes the failure.
        let socket = TcpSocket::new_v4().expect("create loopback socket");
        socket.bind(([127, 0, 0, 1], 0).into()).expect("reserve peer port");
        let endpoint = socket.local_addr().expect("peer address");
        let addr = format!("http://{endpoint}");
        let other = format!("https://{endpoint}");
        let disk_peer = peer_health_for_addr(&addr);
        let other_scheme = peer_health_for_addr(&other);
        let other_port = peer_health_for_addr(&format!("http://{}:{}", endpoint.ip(), endpoint.port() ^ 1));
        let probes = disk_peer.subscribe_recovery_probe();
        let scheme_probes = other_scheme.subscribe_recovery_probe();
        let port_probes = other_port.subscribe_recovery_probe();
        let progress = disk_peer.dispatch_progress();
        let deadline = Instant::now() + LOCK_RPC_REQUEST_BACKOFF_MAX;
        for key in [&addr, &other] {
            reset_lock_peer_health_for_test(key);
            with_lock_peer_health(key, |health| {
                health.request_backoff_until = Some(deadline);
                health.request_backoff = LOCK_RPC_REQUEST_BACKOFF_MAX;
                health.request_consecutive_timeouts = LOCK_RPC_REQUEST_BACKOFF_THRESHOLD;
            });
        }
        let lock = RemoteClient::new(format!("{addr}/data1"));
        let peer = RemotePeerS3Client::new(
            Some(Node {
                url: addr.parse().expect("peer URL"),
                pools: vec![0],
                is_local: false,
                grid_host: addr.clone(),
            }),
            Some(vec![0]),
        );
        // A bound, non-listening socket can silently drop SYNs. Drive the actual
        // connect timeout in virtual time without spending the breaker backoff.
        tokio::time::pause();
        let probe_timeout = crate::disk::disk_store::get_drive_active_check_timeout();
        timeout(probe_timeout + Duration::from_secs(2), async {
            while !peer.is_faulty_for_test() {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("active peer monitor must observe the partition");
        tokio::time::resume();
        assert!(lock.admit_lock_request("lock").is_none(), "an outage cannot open the probe slot");
        assert!(!probes.has_changed().expect("drive recovery watch is live"));

        let _listener = socket.listen(8).expect("restore peer connectivity");
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(5)).await;
        tokio::time::resume();
        timeout(Duration::from_secs(2), async {
            while peer.is_faulty_for_test() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the recovery monitor must observe the listening peer");
        assert!(Instant::now() < deadline, "must not wait for normal breaker expiry");
        assert!(probes.has_changed().expect("wake the recovered peer's drives"));
        assert!(!scheme_probes.has_changed().expect("other scheme watch is live"));
        assert!(!port_probes.has_changed().expect("other port watch is live"));
        assert_eq!(disk_peer.dispatch_progress(), progress, "TCP recovery is not a drive RPC reply");
        let probe = lock
            .admit_lock_request("lock")
            .expect("restored transport must expedite a lock probe");
        assert!(matches!(probe, LockRequestAdmission::Probe(_)));
        assert!(lock.admit_lock_request("lock_batch").is_none(), "no parallel probes");
        assert_eq!(lock_peer_health_for_test(&other).request_backoff_until, Some(deadline));
        lock.record_request_timeout("lock", Duration::from_secs(3), Some(probe));
        lock.release_lock_request("lock", Some(probe));
        assert!(lock.admit_lock_request("lock").is_none(), "failed probe must restore backoff");
        reset_lock_peer_health_for_test(&addr);
        reset_lock_peer_health_for_test(&other);
    }

    #[tokio::test]
    async fn acquire_lock_offline_bypass_returns_retryable_rpc_failure_without_poisoning_breaker() {
        let addr = "http://127.0.0.1:49995";
        reset_lock_peer_health_for_test(addr);
        let client = RemoteClient::new(addr.to_string());
        let request = test_lock_request(Duration::from_millis(200));

        // 1. With internode offline bypass enabled, repeated instant offline-bypass rejections
        // must return `Ok(LockResponse { success: false })` with the retryable
        // `"Remote lock RPC failed: ..."` prefix rather than `Err(LockError)` (which
        // `DistributedLock` treats as `NonRetryable`), and must not advance consecutive
        // timeout counts or open the 30s lock request breaker.
        temp_env::async_with_vars([(rustfs_config::ENV_INTERNODE_OFFLINE_BYPASS, Some("true"))], async {
            rustfs_io_metrics::internode_metrics::record_peer_unreachable(addr, 1);
            // Consume the initial self-healing reprobe slot so subsequent calls deterministically
            // hit the local offline-bypass fast-fail path.
            let _ = rustfs_io_metrics::internode_metrics::cluster_peer_should_bypass(addr, Duration::from_secs(60));

            for _ in 0..(LOCK_RPC_REQUEST_BACKOFF_THRESHOLD + 2) {
                let response = client
                    .acquire_lock(&request)
                    .await
                    .expect("offline-bypass lock failure must return Ok(LockResponse), not Err");
                assert!(!response.success);
                let err_msg = response.error.as_deref().unwrap_or("");
                assert!(
                    err_msg.starts_with("Remote lock RPC failed:"),
                    "expected retryable RPC failure prefix, got: {err_msg}"
                );
            }

            let health = lock_peer_health_for_test(addr);
            assert_eq!(
                health.request_consecutive_timeouts, 0,
                "instant offline-bypass rejection must not record request timeouts"
            );
            assert!(
                health.request_backoff_until.is_none(),
                "instant offline-bypass rejection must not open the peer lock request breaker"
            );
            assert_eq!(health.request_in_flight, 0, "guard must release in-flight counter");
            rustfs_io_metrics::internode_metrics::record_peer_reachable(addr);
        })
        .await;

        // 2. Even on a real `get_client()` dial error (offline bypass disabled), `acquire_lock`
        // must still return `Ok(LockResponse { success: false })` with `"Remote lock RPC failed:"`
        // instead of `Err(LockError::Internal)` (`NonRetryable`).
        reset_lock_peer_health_for_test(addr);
        let dial_resp = client
            .acquire_lock(&request)
            .await
            .expect("dial error must return Ok(LockResponse), not NonRetryable Err");
        assert!(!dial_resp.success);
        assert!(
            dial_resp
                .error
                .as_deref()
                .unwrap_or("")
                .starts_with("Remote lock RPC failed:"),
            "expected retryable RPC failure prefix on dial error, got: {:?}",
            dial_resp.error
        );
        reset_lock_peer_health_for_test(addr);
    }
}
