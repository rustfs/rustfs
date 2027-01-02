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

//! Deterministic in-memory remote lock RPC transport over [`SimNetwork`].
//!
//! Routes lock RPC frames (`Acquire`, `AcquireBatch`, `Release`, `CleanupGrant`,
//! `Refresh`, `ForceRelease`, `CheckStatus`, `GetStats`, `Ping`) between
//! simulated cluster nodes backed by real production [`LocalClient`] instances.
//!
//! Faithfully exercises:
//! - Symmetric and asymmetric network partitions (`NetError::Partitioned`);
//! - Deterministic per-link transit delays and client-side RPC timeouts;
//! - Post-grant reply loss (`NetError::ReplyLost`), where the target peer
//!   executes `acquire_lock` and grants the lock before the reply is dropped,
//!   triggering exact-ID deferred cleanup retries (`#7363`).

#![cfg(feature = "dst")]

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use rustfs_dst_faults::dst_assert_reachable;
use rustfs_dst_faults::probe::ProbeRegistry;
use rustfs_dst_runtime::network::{NetError, Network, RpcFrame, RpcHandler, SimNetwork};
use serde::{Deserialize, Serialize};
use tracing::debug;

use crate::client::local::LocalClient;
use crate::sys::{DstLockClock, LockClock as _, LockInstant, LockRuntime, PendingCleanupGuard};
use crate::{
    BatchAcquireOutcome, CacheFenceStamp, LockCleanupOutcome, LockClient, LockError, LockId, LockInfo, LockRequest, LockResponse,
    LockStats, Result,
};

/// RPC method identifiers exchanged over [`SimNetwork`].
pub const RPC_ACQUIRE: &str = "rustfs.lock.Acquire";
pub const RPC_ACQUIRE_BATCH: &str = "rustfs.lock.AcquireBatch";
pub const RPC_RELEASE: &str = "rustfs.lock.Release";
pub const RPC_CLEANUP_GRANT: &str = "rustfs.lock.CleanupGrant";
pub const RPC_REFRESH: &str = "rustfs.lock.Refresh";
pub const RPC_FORCE_RELEASE: &str = "rustfs.lock.ForceRelease";
pub const RPC_CHECK_STATUS: &str = "rustfs.lock.CheckStatus";
pub const RPC_GET_STATS: &str = "rustfs.lock.GetStats";
pub const RPC_PING: &str = "rustfs.lock.Ping";

const PING_TIMEOUT_CAP: Duration = Duration::from_millis(200);
const FAST_CLEANUP_RETRY_BACKOFF: Duration = Duration::from_millis(100);
const DEFERRED_CLEANUP_MAX_STEPS: usize = 160;

#[derive(Serialize, Deserialize)]
enum WireHandlerResult<T> {
    Ok(T),
    Err(String),
}

#[derive(Serialize, Deserialize)]
struct WireLockResponse {
    response: LockResponse,
    cache_fence_stamp: Option<Vec<u8>>,
}

impl WireLockResponse {
    fn from_response(response: LockResponse) -> Self {
        let cache_fence_stamp = response.cache_fence_stamp.map(|stamp| stamp.encode().to_vec());
        Self {
            response,
            cache_fence_stamp,
        }
    }

    fn into_response(self) -> LockResponse {
        let mut response = self.response;
        response.cache_fence_stamp = self
            .cache_fence_stamp
            .as_deref()
            .and_then(|bytes| CacheFenceStamp::decode(bytes).ok());
        response
    }
}

#[derive(Serialize, Deserialize)]
struct WireBatchAcquireRequest {
    requests: Vec<LockRequest>,
    timeout_ms: u64,
}

#[derive(Serialize, Deserialize)]
enum WireBatchAcquireOutcome {
    Granted {
        lock_info: Option<Box<LockInfo>>,
        wait_time: Duration,
        cache_fence_stamp: Option<Vec<u8>>,
    },
    RetryableNoGrant {
        message: String,
        timeout_resource: Option<String>,
        timeout_duration: Option<Duration>,
    },
    TerminalNoGrant {
        message: String,
    },
    Ambiguous {
        message: String,
    },
}

impl WireBatchAcquireOutcome {
    fn from_outcome(outcome: BatchAcquireOutcome) -> Self {
        match outcome {
            BatchAcquireOutcome::Granted {
                lock_info,
                wait_time,
                cache_fence_stamp,
            } => Self::Granted {
                lock_info,
                wait_time,
                cache_fence_stamp: cache_fence_stamp.map(|stamp| stamp.encode().to_vec()),
            },
            BatchAcquireOutcome::RetryableNoGrant { error } => match error {
                LockError::Timeout { resource, timeout } => Self::RetryableNoGrant {
                    message: String::new(),
                    timeout_resource: Some(resource),
                    timeout_duration: Some(timeout),
                },
                other => Self::RetryableNoGrant {
                    message: other.to_string(),
                    timeout_resource: None,
                    timeout_duration: None,
                },
            },
            BatchAcquireOutcome::TerminalNoGrant { error } => Self::TerminalNoGrant {
                message: error.to_string(),
            },
            BatchAcquireOutcome::Ambiguous { error, .. } => Self::Ambiguous {
                message: error.to_string(),
            },
        }
    }

    fn into_outcome(self) -> BatchAcquireOutcome {
        match self {
            Self::Granted {
                lock_info,
                wait_time,
                cache_fence_stamp,
            } => BatchAcquireOutcome::Granted {
                lock_info,
                wait_time,
                cache_fence_stamp: cache_fence_stamp
                    .as_deref()
                    .and_then(|bytes| CacheFenceStamp::decode(bytes).ok()),
            },
            Self::RetryableNoGrant {
                message,
                timeout_resource,
                timeout_duration,
            } => {
                let error = match (timeout_resource, timeout_duration) {
                    (Some(resource), Some(timeout)) => LockError::timeout(resource, timeout),
                    _ => LockError::internal(message),
                };
                BatchAcquireOutcome::RetryableNoGrant { error }
            }
            Self::TerminalNoGrant { message } => BatchAcquireOutcome::TerminalNoGrant {
                error: LockError::invalid_handle(message),
            },
            Self::Ambiguous { message } => BatchAcquireOutcome::Ambiguous {
                error: LockError::internal(message),
                cleanup_owned_by_client: false,
            },
        }
    }
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum WireCleanupOutcome {
    Released,
    AlreadyAbsent,
    Unconfirmed,
}

impl From<LockCleanupOutcome> for WireCleanupOutcome {
    fn from(outcome: LockCleanupOutcome) -> Self {
        match outcome {
            LockCleanupOutcome::Released => Self::Released,
            LockCleanupOutcome::AlreadyAbsent => Self::AlreadyAbsent,
            LockCleanupOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

impl From<WireCleanupOutcome> for LockCleanupOutcome {
    fn from(outcome: WireCleanupOutcome) -> Self {
        match outcome {
            WireCleanupOutcome::Released => Self::Released,
            WireCleanupOutcome::AlreadyAbsent => Self::AlreadyAbsent,
            WireCleanupOutcome::Unconfirmed => Self::Unconfirmed,
        }
    }
}

fn encode_handler_result<T: Serialize>(method: &str, result: Result<T>) -> std::result::Result<RpcFrame, NetError> {
    let wire = match result {
        Ok(value) => WireHandlerResult::Ok(value),
        Err(err) => WireHandlerResult::Err(err.to_string()),
    };
    let bytes = serde_json::to_vec(&wire).map_err(|err| NetError::Io(format!("encode {method} reply failed: {err}")))?;
    Ok(RpcFrame::new(method, bytes))
}

fn decode_handler_result<T: for<'de> Deserialize<'de>>(method: &str, frame: RpcFrame) -> Result<T> {
    let wire: WireHandlerResult<T> = serde_json::from_slice(&frame.payload)
        .map_err(|err| LockError::deserialization(format!("decode {method} reply failed: {err}"), err))?;
    match wire {
        WireHandlerResult::Ok(value) => Ok(value),
        WireHandlerResult::Err(message) => Err(LockError::internal(message)),
    }
}

/// [`RpcHandler`] adapter exposing a node's production [`LocalClient`] over [`SimNetwork`].
#[derive(Debug)]
pub struct DstSimLockRpcHandler {
    local: Arc<LocalClient>,
}

impl DstSimLockRpcHandler {
    /// Wrap a node's production [`LocalClient`] as a simulated RPC endpoint.
    pub fn new(local: Arc<LocalClient>) -> Self {
        Self { local }
    }

    /// Access the backing [`LocalClient`].
    pub fn local_client(&self) -> &Arc<LocalClient> {
        &self.local
    }
}

#[async_trait]
impl RpcHandler for DstSimLockRpcHandler {
    async fn handle(&self, _from: &str, request: RpcFrame) -> std::result::Result<RpcFrame, NetError> {
        match request.method.as_str() {
            RPC_ACQUIRE => {
                let req: LockRequest = serde_json::from_slice(&request.payload)
                    .map_err(|err| NetError::Io(format!("decode {RPC_ACQUIRE} request failed: {err}")))?;
                let res = self.local.acquire_lock(&req).await.map(WireLockResponse::from_response);
                encode_handler_result(RPC_ACQUIRE, res)
            }
            RPC_ACQUIRE_BATCH => {
                let wire_req: WireBatchAcquireRequest = serde_json::from_slice(&request.payload)
                    .map_err(|err| NetError::Io(format!("decode {RPC_ACQUIRE_BATCH} request failed: {err}")))?;
                let now = self.local.runtime().now_instant();
                let deadline = now.checked_add(Duration::from_millis(wire_req.timeout_ms)).unwrap_or(now);
                let outcomes = self
                    .local
                    .acquire_locks_batch_until_sim(&wire_req.requests, deadline)
                    .await
                    .into_iter()
                    .map(WireBatchAcquireOutcome::from_outcome)
                    .collect::<Vec<_>>();
                encode_handler_result(RPC_ACQUIRE_BATCH, Ok(outcomes))
            }
            RPC_RELEASE => {
                let lock_id: LockId = serde_json::from_slice(&request.payload)
                    .map_err(|err| NetError::Io(format!("decode {RPC_RELEASE} request failed: {err}")))?;
                let res = self.local.release(&lock_id).await;
                encode_handler_result(RPC_RELEASE, res)
            }
            RPC_CLEANUP_GRANT => {
                let lock_id: LockId = serde_json::from_slice(&request.payload)
                    .map_err(|err| NetError::Io(format!("decode {RPC_CLEANUP_GRANT} request failed: {err}")))?;
                let res = self.local.cleanup_grant(&lock_id).await.map(WireCleanupOutcome::from);
                encode_handler_result(RPC_CLEANUP_GRANT, res)
            }
            RPC_REFRESH => {
                let lock_id: LockId = serde_json::from_slice(&request.payload)
                    .map_err(|err| NetError::Io(format!("decode {RPC_REFRESH} request failed: {err}")))?;
                let res = self.local.refresh(&lock_id).await;
                encode_handler_result(RPC_REFRESH, res)
            }
            RPC_FORCE_RELEASE => {
                let lock_id: LockId = serde_json::from_slice(&request.payload)
                    .map_err(|err| NetError::Io(format!("decode {RPC_FORCE_RELEASE} request failed: {err}")))?;
                let res = self.local.force_release(&lock_id).await;
                encode_handler_result(RPC_FORCE_RELEASE, res)
            }
            RPC_CHECK_STATUS => {
                let lock_id: LockId = serde_json::from_slice(&request.payload)
                    .map_err(|err| NetError::Io(format!("decode {RPC_CHECK_STATUS} request failed: {err}")))?;
                let res = self.local.check_status(&lock_id).await;
                encode_handler_result(RPC_CHECK_STATUS, res)
            }
            RPC_GET_STATS => {
                let res = self.local.get_stats().await;
                encode_handler_result(RPC_GET_STATS, res)
            }
            RPC_PING => Ok(RpcFrame::new(RPC_PING, Vec::new())),
            unknown => Err(NetError::Io(format!("unsupported lock RPC method: {unknown}"))),
        }
    }
}

/// Drop guard that ensures cancelling an in-flight remote lock acquisition
/// schedules deterministic exact-ID cleanup on the target peer.
struct InFlightAcquireCleanupGuard {
    client: DstSimRemoteLockClient,
    lock_ids: Vec<LockId>,
    armed: bool,
}

impl InFlightAcquireCleanupGuard {
    fn new(client: DstSimRemoteLockClient, lock_ids: Vec<LockId>) -> Self {
        Self {
            client,
            lock_ids,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for InFlightAcquireCleanupGuard {
    fn drop(&mut self) {
        if self.armed && !self.lock_ids.is_empty() {
            let ids = std::mem::take(&mut self.lock_ids);
            if let Some(probes) = &self.client.probes {
                dst_assert_reachable!(probes, "lock.dst.in_flight_acquire_cancelled", {
                    "from": self.client.from_node,
                    "to": self.client.to_node,
                    "count": ids.len(),
                });
            }
            self.client.spawn_indeterminate_cleanup(ids);
        }
    }
}

/// Simulated remote [`LockClient`] over [`SimNetwork`].
///
/// Mirrors production `RemoteClient` semantics including request timeout
/// clamping, remote RPC error prefix conventions (`"remote lock rpc timed out:"`
/// vs `"remote lock rpc failed:"`), and exact-ID deferred cleanup retries on
/// post-grant reply loss, RPC timeout, or caller cancellation (`#7363`).
#[derive(Clone, Debug)]
pub struct DstSimRemoteLockClient {
    from_node: String,
    to_node: String,
    rpc_timeout: Duration,
    network: SimNetwork,
    clock: DstLockClock,
    probes: Option<ProbeRegistry>,
}

impl DstSimRemoteLockClient {
    /// Create a simulated remote lock client sending RPCs from `from_node` to `to_node`.
    pub fn new(
        from_node: impl Into<String>,
        to_node: impl Into<String>,
        rpc_timeout: Duration,
        network: SimNetwork,
        clock: DstLockClock,
    ) -> Self {
        Self {
            from_node: from_node.into(),
            to_node: to_node.into(),
            rpc_timeout,
            network,
            clock,
            probes: None,
        }
    }

    /// Attach a [`ProbeRegistry`] to record Antithesis-compatible reachability
    /// telemetry for reply-loss, cancellation, and deferred cleanup recovery.
    pub fn with_probes(mut self, probes: ProbeRegistry) -> Self {
        self.probes = Some(probes);
        self
    }

    /// Register a node's production [`LocalClient`] as a lock RPC target on `network`.
    pub fn register_node(network: &SimNetwork, node_id: impl Into<String>, local: Arc<LocalClient>) {
        network.register(node_id, Arc::new(DstSimLockRpcHandler::new(local)));
    }

    /// Source node identifier.
    pub fn from_node(&self) -> &str {
        &self.from_node
    }

    /// Destination node identifier.
    pub fn to_node(&self) -> &str {
        &self.to_node
    }

    /// Per-RPC timeout enforced against this client's simulated clock.
    pub fn rpc_timeout(&self) -> Duration {
        self.rpc_timeout
    }

    async fn call_rpc(&self, frame: RpcFrame, timeout: Duration) -> std::result::Result<RpcFrame, RpcCallFailure> {
        match self
            .clock
            .timeout(timeout, self.network.call(&self.from_node, &self.to_node, frame))
            .await
        {
            Ok(Ok(reply)) => Ok(reply),
            Ok(Err(err)) => Err(RpcCallFailure::Net(err)),
            Err(()) => Err(RpcCallFailure::Timeout(timeout)),
        }
    }

    fn spawn_indeterminate_cleanup(&self, lock_ids: Vec<LockId>) {
        if lock_ids.is_empty() {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let client = self.clone();
        let runtime = LockRuntime::from_dst(self.clock.clone());
        let guard = PendingCleanupGuard::new(&runtime);
        let task = handle.spawn(async move {
            let _guard = guard;
            let mut pending = lock_ids;
            // Fast immediate + bounded retries, followed by 1s deferred retries
            // driven strictly by the node's virtual SimClock.
            let fast_delays = [
                Duration::ZERO,
                FAST_CLEANUP_RETRY_BACKOFF,
                FAST_CLEANUP_RETRY_BACKOFF.saturating_mul(2),
                Duration::from_millis(250),
                Duration::from_millis(500),
            ];
            let all_delays = fast_delays
                .into_iter()
                .chain(std::iter::repeat_n(Duration::from_secs(1), DEFERRED_CLEANUP_MAX_STEPS));

            for delay in all_delays {
                if pending.is_empty() {
                    return;
                }
                if !delay.is_zero() {
                    client.clock.sleep(delay).await;
                }
                let mut still_pending = Vec::new();
                for lock_id in pending {
                    match client.cleanup_grant(&lock_id).await {
                        Ok(LockCleanupOutcome::Released) => {
                            if let Some(probes) = &client.probes {
                                dst_assert_reachable!(probes, "lock.dst.indeterminate_cleanup_reclaimed", {
                                    "from": client.from_node,
                                    "to": client.to_node,
                                    "lock_id": lock_id.to_string(),
                                });
                            }
                        }
                        Ok(LockCleanupOutcome::AlreadyAbsent) => {
                            if let Some(probes) = &client.probes {
                                dst_assert_reachable!(probes, "lock.dst.indeterminate_cleanup_already_absent", {
                                    "from": client.from_node,
                                    "to": client.to_node,
                                    "lock_id": lock_id.to_string(),
                                });
                            }
                        }
                        Ok(LockCleanupOutcome::Unconfirmed) | Err(_) => {
                            still_pending.push(lock_id);
                        }
                    }
                }
                pending = still_pending;
            }
            if !pending.is_empty() {
                debug!(
                    from = %client.from_node,
                    to = %client.to_node,
                    remaining = pending.len(),
                    "DST remote lock indeterminate cleanup exhausted retry schedule"
                );
            }
        });
        drop(task);
    }

    fn net_err_to_lock_err(&self, err: NetError) -> LockError {
        let message = format!("remote lock rpc failed: {} -> {}: {err}", self.from_node, self.to_node);
        LockError::network(message, err)
    }

    fn timeout_err_to_lock_err(&self, timeout: Duration) -> LockError {
        let err = NetError::Timeout {
            from: self.from_node.clone(),
            to: self.to_node.clone(),
            timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
        };
        let message = format!("remote lock rpc timed out: {} -> {}: {err}", self.from_node, self.to_node);
        LockError::network(message, err)
    }
}

enum RpcCallFailure {
    Net(NetError),
    Timeout(Duration),
}

#[async_trait]
impl LockClient for DstSimRemoteLockClient {
    fn acquire_rpc_timeout(&self) -> Option<Duration> {
        Some(self.rpc_timeout())
    }

    async fn acquire_lock(&self, request: &LockRequest) -> Result<LockResponse> {
        let mut bounded = request.clone();
        bounded.acquire_timeout = bounded.acquire_timeout.min(self.rpc_timeout);
        let payload = serde_json::to_vec(&bounded)
            .map_err(|err| LockError::serialization(format!("encode {RPC_ACQUIRE} request failed: {err}"), err))?;
        let frame = RpcFrame::new(RPC_ACQUIRE, payload);

        let mut cleanup_guard = InFlightAcquireCleanupGuard::new(self.clone(), vec![request.lock_id.clone()]);
        match self.call_rpc(frame, self.rpc_timeout).await {
            Ok(reply) => {
                cleanup_guard.disarm();
                let wire: WireLockResponse = decode_handler_result(RPC_ACQUIRE, reply)?;
                Ok(wire.into_response())
            }
            Err(RpcCallFailure::Net(err @ NetError::ReplyLost { .. })) => {
                // The remote peer already executed `acquire_lock` and may have granted
                // this LockId before the return frame was dropped (#7363). Retain
                // exact-ID deferred cleanup so the orphan grant is reclaimed once links heal.
                cleanup_guard.disarm();
                if let Some(probes) = &self.probes {
                    dst_assert_reachable!(probes, "lock.dst.post_grant_reply_lost", {
                        "from": self.from_node,
                        "to": self.to_node,
                        "lock_id": request.lock_id.to_string(),
                    });
                }
                self.spawn_indeterminate_cleanup(vec![request.lock_id.clone()]);
                Ok(LockResponse::failure(
                    format!("remote lock rpc timed out: {} -> {}: {err}", self.from_node, self.to_node),
                    request.acquire_timeout,
                ))
            }
            Err(RpcCallFailure::Timeout(timeout)) => {
                cleanup_guard.disarm();
                self.spawn_indeterminate_cleanup(vec![request.lock_id.clone()]);
                Ok(LockResponse::failure(
                    format!(
                        "remote lock rpc timed out: {} -> {} after {}ms",
                        self.from_node,
                        self.to_node,
                        timeout.as_millis()
                    ),
                    request.acquire_timeout,
                ))
            }
            Err(RpcCallFailure::Net(err @ NetError::PacketDropped { .. })) => {
                // Request dropped before dispatch: handler never executed.
                cleanup_guard.disarm();
                Ok(LockResponse::failure(
                    format!("remote lock rpc timed out: {} -> {}: {err}", self.from_node, self.to_node),
                    request.acquire_timeout,
                ))
            }
            Err(RpcCallFailure::Net(
                err @ (NetError::Partitioned { .. } | NetError::NodeDown(_) | NetError::UnregisteredNode(_)),
            )) => {
                // Partition or crashed target before dispatch: handler never executed.
                cleanup_guard.disarm();
                Err(self.net_err_to_lock_err(err))
            }
            Err(RpcCallFailure::Net(err)) => {
                cleanup_guard.disarm();
                self.spawn_indeterminate_cleanup(vec![request.lock_id.clone()]);
                Err(self.net_err_to_lock_err(err))
            }
        }
    }

    async fn acquire_locks_batch_until_sim(&self, requests: &[LockRequest], deadline: LockInstant) -> Vec<BatchAcquireOutcome> {
        if requests.is_empty() {
            return Vec::new();
        }
        let remaining = deadline.saturating_duration_since(self.clock.now_instant());
        if remaining.is_zero() {
            return requests
                .iter()
                .map(|request| BatchAcquireOutcome::RetryableNoGrant {
                    error: LockError::timeout(request.resource.to_string(), request.acquire_timeout),
                })
                .collect();
        }
        let effective_timeout = remaining.min(self.rpc_timeout);
        let bounded_requests: Vec<LockRequest> = requests
            .iter()
            .cloned()
            .map(|mut req| {
                req.acquire_timeout = req.acquire_timeout.min(effective_timeout);
                req
            })
            .collect();
        let wire_req = WireBatchAcquireRequest {
            requests: bounded_requests,
            timeout_ms: u64::try_from(effective_timeout.as_millis()).unwrap_or(u64::MAX),
        };
        let payload = match serde_json::to_vec(&wire_req) {
            Ok(payload) => payload,
            Err(err) => {
                let lock_err = LockError::serialization(format!("encode {RPC_ACQUIRE_BATCH} request failed: {err}"), err);
                return requests
                    .iter()
                    .map(|_| BatchAcquireOutcome::TerminalNoGrant { error: lock_err.clone() })
                    .collect();
            }
        };
        let lock_ids: Vec<LockId> = requests.iter().map(|req| req.lock_id.clone()).collect();
        let mut cleanup_guard = InFlightAcquireCleanupGuard::new(self.clone(), lock_ids.clone());
        let frame = RpcFrame::new(RPC_ACQUIRE_BATCH, payload);
        match self.call_rpc(frame, effective_timeout).await {
            Ok(reply) => {
                cleanup_guard.disarm();
                match decode_handler_result::<Vec<WireBatchAcquireOutcome>>(RPC_ACQUIRE_BATCH, reply) {
                    Ok(outcomes) => outcomes.into_iter().map(WireBatchAcquireOutcome::into_outcome).collect(),
                    Err(error) => {
                        self.spawn_indeterminate_cleanup(lock_ids);
                        requests
                            .iter()
                            .map(|_| BatchAcquireOutcome::Ambiguous {
                                error: error.clone(),
                                cleanup_owned_by_client: true,
                            })
                            .collect()
                    }
                }
            }
            Err(RpcCallFailure::Net(err @ NetError::ReplyLost { .. })) => {
                cleanup_guard.disarm();
                if let Some(probes) = &self.probes {
                    dst_assert_reachable!(probes, "lock.dst.batch_post_grant_reply_lost", {
                        "from": self.from_node,
                        "to": self.to_node,
                        "count": lock_ids.len(),
                    });
                }
                self.spawn_indeterminate_cleanup(lock_ids);
                let error = self.net_err_to_lock_err(err);
                requests
                    .iter()
                    .map(|_| BatchAcquireOutcome::Ambiguous {
                        error: error.clone(),
                        cleanup_owned_by_client: true,
                    })
                    .collect()
            }
            Err(RpcCallFailure::Timeout(timeout)) => {
                cleanup_guard.disarm();
                self.spawn_indeterminate_cleanup(lock_ids);
                let error = self.timeout_err_to_lock_err(timeout);
                requests
                    .iter()
                    .map(|_| BatchAcquireOutcome::Ambiguous {
                        error: error.clone(),
                        cleanup_owned_by_client: true,
                    })
                    .collect()
            }
            Err(RpcCallFailure::Net(
                err @ (NetError::Partitioned { .. }
                | NetError::NodeDown(_)
                | NetError::UnregisteredNode(_)
                | NetError::PacketDropped { .. }),
            )) => {
                cleanup_guard.disarm();
                let error = self.net_err_to_lock_err(err);
                requests
                    .iter()
                    .map(|_| BatchAcquireOutcome::RetryableNoGrant { error: error.clone() })
                    .collect()
            }
            Err(RpcCallFailure::Net(err)) => {
                cleanup_guard.disarm();
                self.spawn_indeterminate_cleanup(lock_ids);
                let error = self.net_err_to_lock_err(err);
                requests
                    .iter()
                    .map(|_| BatchAcquireOutcome::Ambiguous {
                        error: error.clone(),
                        cleanup_owned_by_client: true,
                    })
                    .collect()
            }
        }
    }

    async fn release(&self, lock_id: &LockId) -> Result<bool> {
        let payload = serde_json::to_vec(lock_id)
            .map_err(|err| LockError::serialization(format!("encode {RPC_RELEASE} request failed: {err}"), err))?;
        let reply = match self.call_rpc(RpcFrame::new(RPC_RELEASE, payload), self.rpc_timeout).await {
            Ok(reply) => reply,
            Err(RpcCallFailure::Net(err)) => return Err(self.net_err_to_lock_err(err)),
            Err(RpcCallFailure::Timeout(timeout)) => return Err(self.timeout_err_to_lock_err(timeout)),
        };
        decode_handler_result(RPC_RELEASE, reply)
    }

    async fn cleanup_grant(&self, lock_id: &LockId) -> Result<LockCleanupOutcome> {
        let payload = serde_json::to_vec(lock_id)
            .map_err(|err| LockError::serialization(format!("encode {RPC_CLEANUP_GRANT} request failed: {err}"), err))?;
        let reply = match self
            .call_rpc(RpcFrame::new(RPC_CLEANUP_GRANT, payload), self.rpc_timeout)
            .await
        {
            Ok(reply) => reply,
            Err(RpcCallFailure::Net(err)) => return Err(self.net_err_to_lock_err(err)),
            Err(RpcCallFailure::Timeout(timeout)) => return Err(self.timeout_err_to_lock_err(timeout)),
        };
        let wire: WireCleanupOutcome = decode_handler_result(RPC_CLEANUP_GRANT, reply)?;
        Ok(wire.into())
    }

    async fn refresh(&self, lock_id: &LockId) -> Result<bool> {
        let payload = serde_json::to_vec(lock_id)
            .map_err(|err| LockError::serialization(format!("encode {RPC_REFRESH} request failed: {err}"), err))?;
        let reply = match self.call_rpc(RpcFrame::new(RPC_REFRESH, payload), self.rpc_timeout).await {
            Ok(reply) => reply,
            Err(RpcCallFailure::Net(err)) => return Err(self.net_err_to_lock_err(err)),
            Err(RpcCallFailure::Timeout(timeout)) => return Err(self.timeout_err_to_lock_err(timeout)),
        };
        decode_handler_result(RPC_REFRESH, reply)
    }

    async fn force_release(&self, lock_id: &LockId) -> Result<bool> {
        let payload = serde_json::to_vec(lock_id)
            .map_err(|err| LockError::serialization(format!("encode {RPC_FORCE_RELEASE} request failed: {err}"), err))?;
        let reply = match self
            .call_rpc(RpcFrame::new(RPC_FORCE_RELEASE, payload), self.rpc_timeout)
            .await
        {
            Ok(reply) => reply,
            Err(RpcCallFailure::Net(err)) => return Err(self.net_err_to_lock_err(err)),
            Err(RpcCallFailure::Timeout(timeout)) => return Err(self.timeout_err_to_lock_err(timeout)),
        };
        decode_handler_result(RPC_FORCE_RELEASE, reply)
    }

    async fn check_status(&self, lock_id: &LockId) -> Result<Option<LockInfo>> {
        let payload = serde_json::to_vec(lock_id)
            .map_err(|err| LockError::serialization(format!("encode {RPC_CHECK_STATUS} request failed: {err}"), err))?;
        let reply = match self
            .call_rpc(RpcFrame::new(RPC_CHECK_STATUS, payload), self.rpc_timeout)
            .await
        {
            Ok(reply) => reply,
            Err(RpcCallFailure::Net(err)) => return Err(self.net_err_to_lock_err(err)),
            Err(RpcCallFailure::Timeout(timeout)) => return Err(self.timeout_err_to_lock_err(timeout)),
        };
        decode_handler_result(RPC_CHECK_STATUS, reply)
    }

    async fn get_stats(&self) -> Result<LockStats> {
        let reply = match self
            .call_rpc(RpcFrame::new(RPC_GET_STATS, Vec::new()), self.rpc_timeout)
            .await
        {
            Ok(reply) => reply,
            Err(RpcCallFailure::Net(err)) => return Err(self.net_err_to_lock_err(err)),
            Err(RpcCallFailure::Timeout(timeout)) => return Err(self.timeout_err_to_lock_err(timeout)),
        };
        decode_handler_result(RPC_GET_STATS, reply)
    }

    async fn close(&self) -> Result<()> {
        Ok(())
    }

    async fn is_online(&self) -> bool {
        let ping_timeout = self.rpc_timeout.min(PING_TIMEOUT_CAP);
        self.call_rpc(RpcFrame::new(RPC_PING, Vec::new()), ping_timeout).await.is_ok()
    }

    async fn is_local(&self) -> bool {
        false
    }
}
