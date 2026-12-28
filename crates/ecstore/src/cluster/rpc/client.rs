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

#[cfg(test)]
use crate::cluster::fleet_capabilities::{CapabilityBits, FleetCapabilityRuntime};
use crate::cluster::rpc::http_auth::{
    AuthenticatedPeerCapabilityBitset, AuthenticatedPeerMsgpackCapabilities, AuthenticatedPeerReplayCapabilities,
    PeerCapabilityBitsetObservation, RPC_AUTH_VERSION_HEADER_NAME, RPC_AUTH_VERSION_V2, RPC_BOOT_EPOCH_CHALLENGE_HEADER_NAME,
    RPC_CAPABILITY_BITSET_PROOF_HEADER_NAME, RPC_CONTENT_SHA256_HEADER_NAME, RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER_NAME,
    RPC_MSGPACK_MANIFEST_CAPABILITY_V1, RPC_REPLAY_CACHE_CAPABILITY_HEADER_NAME, RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME,
    RollingMutationBodyDigest, TIMESTAMP_HEADER_NAME, append_tonic_replay_scope_headers_with_admission,
    append_tonic_signature_headers, internode_rpc_body_digest_strict, rpc_background_admission, uuid_header_value,
    verify_tonic_peer_capability_bitset_for_authenticated_epoch, verify_tonic_peer_msgpack_capability_for_authenticated_epoch,
    verify_tonic_peer_replay_capabilities_response,
};
#[cfg(test)]
use crate::cluster::rpc::http_auth::{
    CapabilityBitsetAdvertisement, RPC_BOOT_EPOCH_CHALLENGE_HEADER, RPC_CAPABILITY_BITSET_HEADER,
    RPC_CAPABILITY_BITSET_VERSION_V1, RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER, RPC_REPLAY_SCOPE_VERSION_HEADER,
    tonic_boot_epoch_response_headers_with_capabilities,
};
#[cfg(test)]
use crate::cluster::rpc::http_auth::{
    tonic_boot_epoch_response_headers_with_msgpack_capability, tonic_msgpack_manifest_capability_requested,
};
use crate::cluster::rpc::normalize_tonic_rpc_audience;
#[cfg(test)]
use crate::cluster::rpc::{gen_tonic_signature_headers, tonic_boot_epoch_challenge, tonic_boot_epoch_response_headers};
use crate::disk::error::{DiskError, Error as DiskErrorType, RPC_PEER_REPLAY_CAPABILITY_CHANGED, RpcStatusError};
#[cfg(test)]
use crate::runtime::sources as runtime_sources;
use http::{HeaderValue, Request as HttpRequest, Response as HttpResponse, Uri};
use rustfs_common::{GrpcConnectionSnapshot, GrpcConnectionState};
use rustfs_protos::{
    ChannelClass, InternodeChannel, get_internode_channel_for_class,
    proto_gen::node_service::{
        heal_control_service_client::HealControlServiceClient, node_service_client::NodeServiceClient,
        scanner_control_service_client::ScannerControlServiceClient,
        tier_mutation_control_service_client::TierMutationControlServiceClient,
    },
};
use std::{
    collections::HashMap,
    error::Error,
    future::Future,
    io::ErrorKind,
    pin::Pin,
    sync::{
        Arc, LazyLock, Mutex,
        atomic::{AtomicU8, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};
use tonic::{codegen::StdError, service::interceptor::InterceptedService};
use tower::Service;
use tracing::debug;
use uuid::Uuid;

use super::context_propagation::{inject_request_id_into_metadata, inject_trace_context_into_metadata};

/// 3. Subsequent calls will attempt fresh connections
/// 4. If node is still down, connection will fail fast (3s timeout)
pub async fn node_service_time_out_client(
    addr: &str,
    interceptor: TonicInterceptor,
) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    // Default to the latency-sensitive control channel; bulk `bytes` RPCs opt in via the
    // `_for_class` variant below (grpc-optimization P1).
    node_service_time_out_client_for_class(addr, interceptor, ChannelClass::Control).await
}

pub(super) async fn lab_lock_client(
    addr: &str,
    interceptor: TonicInterceptor,
) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    static ISO: std::sync::LazyLock<bool> =
        std::sync::LazyLock::new(|| rustfs_utils::get_env_bool("RUSTFS_LAB_LOCK_ISOLATED", false));
    if !*ISO {
        return node_service_time_out_client(addr, interceptor).await;
    }
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr)?;
    Ok(node_client_on_channel(rustfs_protos::lab_lock_channel(addr).await?, interceptor))
}

pub(crate) async fn scanner_control_time_out_client(
    addr: &str,
    interceptor: TonicInterceptor,
) -> crate::error::Result<ScannerControlServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr)?;
    let channel = get_internode_channel_for_class(addr, ChannelClass::Control)
        .await
        .map_err(|err| crate::error::Error::other(err.to_string()))?;
    let connection_state = channel.connection_state();
    let interceptor = interceptor.with_connection_state(connection_state.clone());
    let channel = ReplayScopeChannel::new(
        ConnectionGenerationChannel::new(BatchLockDeadlineChannel::new(channel), connection_state.clone()),
        interceptor.replay_scope_audience(),
        connection_state,
    );
    let limit = rustfs_protos::scoped_dirty_usage::SCOPED_DIRTY_USAGE_MAX_REQUEST_BYTES as usize;
    Ok(ScannerControlServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(limit)
        .max_encoding_message_size(limit))
}

pub async fn heal_control_time_out_client(
    addr: &str,
    interceptor: TonicInterceptor,
) -> Result<HealControlServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr)?;
    let channel = get_internode_channel_for_class(addr, ChannelClass::Control).await?;
    let connection_state = channel.connection_state();
    let interceptor = interceptor.with_connection_state(connection_state.clone());
    let max_message_size = rustfs_protos::HEAL_CONTROL_RPC_MAX_MESSAGE_SIZE;
    let channel = ReplayScopeChannel::new(
        ConnectionGenerationChannel::new(BatchLockDeadlineChannel::new(channel), connection_state.clone()),
        interceptor.replay_scope_audience(),
        connection_state,
    );
    Ok(HealControlServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(max_message_size)
        .max_encoding_message_size(max_message_size))
}

pub async fn tier_mutation_control_time_out_client(
    addr: &str,
    interceptor: TonicInterceptor,
) -> Result<TierMutationControlServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr)?;
    let channel = get_internode_channel_for_class(addr, ChannelClass::Control).await?;
    let connection_state = channel.connection_state();
    let interceptor = interceptor.with_connection_state(connection_state.clone());
    let max_message_size = rustfs_protos::TIER_MUTATION_RPC_MAX_MESSAGE_SIZE;
    let channel = ReplayScopeChannel::new(
        ConnectionGenerationChannel::new(BatchLockDeadlineChannel::new(channel), connection_state.clone()),
        interceptor.replay_scope_audience(),
        connection_state,
    );
    Ok(TierMutationControlServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(max_message_size)
        .max_encoding_message_size(max_message_size))
}

/// Build a `NodeServiceClient` bound to the [`ChannelClass`]-appropriate channel for `addr`.
///
/// Bulk `bytes`-carrying RPCs, including native pool metadata recovery inventories, pass
/// [`ChannelClass::Bulk`] so, when channel isolation is enabled, they are physically isolated
/// from lock/health RPCs; everything else uses [`ChannelClass::Control`]. When isolation is
/// disabled the two classes resolve to the same cached channel, i.e. legacy behavior.
pub async fn node_service_time_out_client_for_class(
    addr: &str,
    interceptor: TonicInterceptor,
    class: ChannelClass,
) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    refresh_revoked_peer_replay_capability(addr).await;
    node_service_client_without_capability_refresh(addr, interceptor, class).await
}

async fn node_service_client_without_capability_refresh(
    addr: &str,
    interceptor: TonicInterceptor,
    class: ChannelClass,
) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    let interceptor = interceptor.with_rpc_audience(addr)?;
    let channel = get_internode_channel_for_class(addr, class).await?;
    Ok(node_client_on_channel(channel, interceptor))
}

/// Check the peer incarnation before encoding. Only construct a batch client
/// if the caller actually needs the one-request transport.
pub(super) async fn prepare_rename_batch_client(
    addr: &str,
    interceptor: TonicInterceptor,
) -> Result<Option<impl FnOnce() -> NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>>, Box<dyn Error>>
{
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr)?;
    let channel = get_internode_channel_for_class(addr, ChannelClass::Control).await?;
    if let (TonicInterceptor::Signature(signature), Some(connection)) = (&interceptor, channel.connection_snapshot())
        && let Some(audience) = signature.audience.as_deref()
        && rename_batch_unsupported(audience, connection)
    {
        return Ok(None);
    }
    Ok(Some(move || node_client_on_channel(channel, interceptor)))
}

pub(crate) async fn staged_shard_verification_client(
    addr: &str,
    interceptor: TonicInterceptor,
) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr)?;
    let channel = rustfs_protos::staged_shard_verification_channel(addr).await?;
    Ok(node_client_on_channel(channel, interceptor))
}

pub(super) async fn rename_stream_client(
    addr: &str,
) -> crate::disk::error::Result<(
    rustfs_protos::proto_gen::node_service::rename_stream_service_client::RenameStreamServiceClient<
        InterceptedService<AuthenticatedChannel, TonicInterceptor>,
    >,
    GrpcConnectionState,
)> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = TonicInterceptor::Signature(gen_tonic_signature_interceptor()).with_rpc_audience(addr)?;
    let class = if rustfs_utils::get_env_bool("RUSTFS_LAB_RENAME_CONTROL", false) {
        ChannelClass::Control
    } else {
        rustfs_protos::rename_stream_channel_class()
    };
    let channel = get_internode_channel_for_class(addr, class)
        .await
        .map_err(|err| DiskErrorType::RemoteClientUnavailable(err.to_string()))?;
    let state = channel.connection_state().ok_or(DiskErrorType::UnsupportedDisk)?;
    let (channel, interceptor) = authenticated_channel(channel, interceptor);
    let limit = rustfs_protos::RENAME_STREAM_LIMIT.min(rustfs_protos::internode_rpc_max_message_size());
    if rustfs_io_metrics::put_stage_metrics_enabled() {
        let label = match class {
            ChannelClass::Control => "set_disk_rename_stream_control_selected",
            ChannelClass::Bulk => "set_disk_rename_stream_bulk_selected",
        };
        rustfs_io_metrics::record_put_object_stage_duration(label, 0.0);
    }
    let client =
        rustfs_protos::proto_gen::node_service::rename_stream_service_client::RenameStreamServiceClient::with_interceptor(
            channel,
            interceptor,
        )
        .max_encoding_message_size(limit)
        .max_decoding_message_size(limit);
    Ok((client, state))
}

pub(super) async fn read_stream_client(
    addr: &str,
) -> crate::disk::error::Result<(
    rustfs_protos::proto_gen::node_service::read_version_service_client::ReadVersionServiceClient<
        InterceptedService<AuthenticatedChannel, TonicInterceptor>,
    >,
    GrpcConnectionState,
)> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = TonicInterceptor::Signature(gen_tonic_signature_interceptor()).with_rpc_audience(addr)?;
    let channel = get_internode_channel_for_class(addr, ChannelClass::Control)
        .await
        .map_err(|err| DiskErrorType::RemoteClientUnavailable(err.to_string()))?;
    let state = channel.connection_state().ok_or(DiskErrorType::UnsupportedDisk)?;
    let (channel, interceptor) = authenticated_channel(channel, interceptor);
    let limit = rustfs_protos::internode_rpc_max_message_size();
    let client = rustfs_protos::proto_gen::node_service::read_version_service_client::ReadVersionServiceClient::with_interceptor(
        channel,
        interceptor,
    )
    .max_encoding_message_size(rustfs_protos::READ_STREAM_REQUEST_LIMIT.min(limit))
    .max_decoding_message_size(rustfs_protos::READ_STREAM_RESPONSE_LIMIT.min(limit));
    Ok((client, state))
}

fn node_client_on_channel(
    channel: rustfs_protos::InternodeChannel,
    interceptor: TonicInterceptor,
) -> NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>> {
    let (channel, interceptor) = authenticated_channel(channel, interceptor);
    let max_message_size = rustfs_protos::internode_rpc_max_message_size();
    NodeServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(max_message_size)
        .max_encoding_message_size(max_message_size)
}

fn authenticated_channel(channel: InternodeChannel, interceptor: TonicInterceptor) -> (AuthenticatedChannel, TonicInterceptor) {
    let connection_state = channel.connection_state();
    let interceptor = interceptor.with_connection_state(connection_state.clone());
    let channel = ReplayScopeChannel::new(
        ConnectionGenerationChannel::new(BatchLockDeadlineChannel::new(channel), connection_state.clone()),
        interceptor.replay_scope_audience(),
        connection_state,
    );
    (channel, interceptor)
}

/// Build an eligible request client and capture its peer capability exactly once for this RPC.
pub(crate) async fn node_service_time_out_client_for_class_with_msgpack_policy(
    addr: &str,
    interceptor: TonicInterceptor,
    class: ChannelClass,
    payload: MsgpackPayload,
) -> Result<
    (
        NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>,
        MsgpackSendPolicy,
    ),
    Box<dyn Error>,
> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr)?;
    let audience = interceptor.replay_scope_audience();
    let channel = get_internode_channel_for_class(addr, class).await?;
    let connection_state = channel.connection_state();
    let policy = prepare_msgpack_send_policy(
        audience.as_deref(),
        connection_state.as_ref().and_then(GrpcConnectionState::snapshot),
        payload,
    );
    let interceptor = interceptor.with_connection_state(connection_state.clone());
    let max_message_size = rustfs_protos::internode_rpc_max_message_size();
    let channel = ReplayScopeChannel::new(
        ConnectionGenerationChannel::new(BatchLockDeadlineChannel::new(channel), connection_state.clone()),
        audience,
        connection_state,
    );
    Ok((
        NodeServiceClient::with_interceptor(channel, interceptor)
            .max_decoding_message_size(max_message_size)
            .max_encoding_message_size(max_message_size),
        policy,
    ))
}

pub(crate) async fn node_service_delete_recovery_client(
    addr: &str,
    interceptor: TonicInterceptor,
    timeout: std::time::Duration,
) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, DiskError> {
    refresh_revoked_peer_replay_capability(addr).await;
    let interceptor = interceptor.with_rpc_audience(addr).map_err(DiskError::from)?;
    let channel = rustfs_protos::create_internode_channel_with_timeout(addr, timeout)
        .await
        .map_err(|error| DiskError::RemoteClientUnavailable(error.to_string()))?;
    let connection_state = channel.connection_state();
    let interceptor = interceptor.with_connection_state(connection_state.clone());
    let channel = ReplayScopeChannel::new(
        ConnectionGenerationChannel::new(BatchLockDeadlineChannel::new(channel), connection_state.clone()),
        interceptor.replay_scope_audience(),
        connection_state,
    );
    let max_message_size = rustfs_protos::internode_rpc_max_message_size();
    Ok(NodeServiceClient::with_interceptor(channel, interceptor)
        .max_decoding_message_size(max_message_size)
        .max_encoding_message_size(max_message_size))
}

pub async fn node_service_time_out_client_no_auth(
    addr: &str,
) -> Result<NodeServiceClient<InterceptedService<AuthenticatedChannel, TonicInterceptor>>, Box<dyn Error>> {
    node_service_time_out_client(addr, TonicInterceptor::NoOp(NoOpInterceptor)).await
}

/// The typed `tonic::Status` an internode RPC failure was converted from, if
/// this error carries one.
pub(crate) fn embedded_tonic_status(io_err: &std::io::Error) -> Option<&tonic::Status> {
    io_err.get_ref()?.downcast_ref::<RpcStatusError>().map(RpcStatusError::status)
}

/// Decide whether a gRPC status reports a peer we cannot currently reach,
/// rather than an application outcome from a live peer.
///
/// `Unavailable` is the one code that means "no service behind this channel":
/// the client transport raises it when the connection is broken, and the
/// server's own not-ready gates use it deliberately.
///
/// `Unknown` is the client transport's escape hatch for a cause it could not
/// map to a code — tower's "Service was not ready: <cause>", an h2 error with
/// no gRPC mapping. Our handlers never return it, so there its message is the
/// only evidence available and the anchored needles decide.
///
/// Every other code is an answer from a live peer and is never a transport
/// failure, whatever its message says. That distinction is the point of
/// classifying by code: a peer relaying its own downstream trouble as
/// `Internal("connection refused ...")`, or a handler interpolating a local
/// `io::Error` into `Status::internal`, answered us perfectly well. Marking it
/// offline over that text is the bug this classification replaces. Likewise a
/// `Cancelled` "Timeout expired" from the per-RPC channel deadline means the
/// peer is slow, not gone; gating it would turn load into a partition.
pub(crate) fn is_network_like_status(status: &tonic::Status) -> bool {
    match status.code() {
        tonic::Code::Unavailable => true,
        tonic::Code::Unknown => message_has_network_needle(&status.to_string()),
        _ => false,
    }
}

/// Substring fallback for failures that only exist as text: dial errors
/// wrapped by `get_client`, remote `error_info` payloads, and statuses
/// flattened through `format!`. Needles must stay anchored to transport
/// context — a bare word like "unavailable" also matches application text
/// (e.g. a bucket named "unavailable-logs") and would take a healthy peer
/// offline.
pub(crate) fn message_has_network_needle(message: &str) -> bool {
    let message = message.to_ascii_lowercase();
    [
        "temporarily offline",
        "transport error",
        // tonic >= 0.14 renders Code::Unavailable as
        // `code: 'The service is currently unavailable'`.
        "code: 'the service is currently unavailable'",
        // RUSTFS_COMPAT_TODO(tonic-013-status-render): releases up to 1.0.0-alpha.38 shipped tonic 0.13, which rendered the same status as `status: Unavailable`, and peers relay that text in error_info. Remove after the minimum supported RustFS peer version ships tonic >= 0.14.
        "status: unavailable",
        "error trying to connect",
        "connection refused",
        "connection reset",
        "broken pipe",
        "not connected",
        "unexpected eof",
        "timed out",
        "deadline has elapsed",
        "connection closed",
        "connection aborted",
        "tcp connect error",
    ]
    .iter()
    .any(|needle| message.contains(needle))
}

pub(crate) fn is_network_like_disk_error(err: &DiskErrorType) -> bool {
    match err {
        DiskError::Timeout => true,
        DiskError::RemoteClientUnavailable(detail) => message_has_network_needle(detail),
        DiskError::Io(io_err) => {
            if let Some(status) = embedded_tonic_status(io_err) {
                return is_network_like_status(status);
            }
            if matches!(
                io_err.kind(),
                ErrorKind::TimedOut
                    | ErrorKind::ConnectionRefused
                    | ErrorKind::ConnectionReset
                    | ErrorKind::BrokenPipe
                    | ErrorKind::NotConnected
                    | ErrorKind::ConnectionAborted
                    | ErrorKind::UnexpectedEof
            ) {
                return true;
            }

            message_has_network_needle(&io_err.to_string())
        }
        _ => false,
    }
}

/// The transport service that learns an authenticated peer boot epoch and adds the replay-scoped
/// signature only after one has been observed. The v1/v2 interceptor stays inside this wrapper so
/// old servers continue receiving precisely the metadata they understand.
#[derive(Clone, Debug)]
pub struct ReplayScopeChannel<S> {
    inner: S,
    audience: Option<Arc<str>>,
    connection_state: Option<GrpcConnectionState>,
    #[cfg(test)]
    expected_topology_fingerprint: Option<Arc<String>>,
}

/// The channel type used by internode clients after v2 authentication and replay-scope handling.
pub type AuthenticatedChannel = ReplayScopeChannel<ConnectionGenerationChannel<BatchLockDeadlineChannel<InternodeChannel>>>;

const CONNECTION_GENERATION_PENDING: u8 = 0;
const CONNECTION_GENERATION_DISPATCHED: u8 = 1;
const CONNECTION_GENERATION_REJECTED: u8 = 2;

#[derive(Debug)]
struct ConnectionGenerationGuardInner {
    expected: GrpcConnectionSnapshot,
    expected_boot_epoch: Option<Uuid>,
    outcome: AtomicU8,
}

/// A request-owned proof that its encoded body targets one physical connection generation.
#[derive(Clone, Debug)]
pub(crate) struct ConnectionGenerationGuard(Arc<ConnectionGenerationGuardInner>);

impl ConnectionGenerationGuard {
    pub(crate) fn new(expected: GrpcConnectionSnapshot) -> Self {
        Self(Arc::new(ConnectionGenerationGuardInner {
            expected,
            expected_boot_epoch: None,
            outcome: AtomicU8::new(CONNECTION_GENERATION_PENDING),
        }))
    }

    fn for_peer_capability(expected: GrpcConnectionSnapshot, boot_epoch: Uuid) -> Self {
        Self(Arc::new(ConnectionGenerationGuardInner {
            expected,
            expected_boot_epoch: Some(boot_epoch),
            outcome: AtomicU8::new(CONNECTION_GENERATION_PENDING),
        }))
    }

    fn expected_peer_capability(&self) -> Option<(GrpcConnectionSnapshot, Uuid)> {
        self.0.expected_boot_epoch.map(|boot_epoch| (self.0.expected, boot_epoch))
    }

    fn reject_before_dispatch(&self) {
        let _ = self.0.outcome.compare_exchange(
            CONNECTION_GENERATION_PENDING,
            CONNECTION_GENERATION_REJECTED,
            Ordering::AcqRel,
            Ordering::Acquire,
        );
    }

    fn validate_before_call(&self, current: Option<GrpcConnectionSnapshot>) -> Result<(), StaleConnectionGenerationError> {
        if self.0.outcome.load(Ordering::Acquire) == CONNECTION_GENERATION_PENDING && current == Some(self.0.expected) {
            return Ok(());
        }
        self.reject_before_dispatch();
        Err(StaleConnectionGenerationError::new(self.0.expected, current))
    }

    fn begin_payload(&self, current: Option<GrpcConnectionSnapshot>) -> Result<(), tonic::Status> {
        if current != Some(self.0.expected) {
            self.reject_before_dispatch();
            return Err(stale_connection_generation_status());
        }
        self.0
            .outcome
            .compare_exchange(
                CONNECTION_GENERATION_PENDING,
                CONNECTION_GENERATION_DISPATCHED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .map(|_| ())
            .map_err(|_| stale_connection_generation_status())
    }

    fn rejected_before_dispatch(&self) -> bool {
        self.0.outcome.load(Ordering::Acquire) == CONNECTION_GENERATION_REJECTED
    }
}

fn stale_connection_generation_status() -> tonic::Status {
    tonic::Status::aborted("internode connection generation changed before request dispatch")
}

#[derive(Debug)]
struct StaleConnectionGenerationError {
    expected: GrpcConnectionSnapshot,
    current: Option<GrpcConnectionSnapshot>,
    status: tonic::Status,
}

impl StaleConnectionGenerationError {
    fn new(expected: GrpcConnectionSnapshot, current: Option<GrpcConnectionSnapshot>) -> Self {
        Self {
            expected,
            current,
            status: stale_connection_generation_status(),
        }
    }
}

impl std::fmt::Display for StaleConnectionGenerationError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            formatter,
            "internode connection changed before dispatch (expected {:?}, current {:?})",
            self.expected, self.current
        )
    }
}

impl Error for StaleConnectionGenerationError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&self.status)
    }
}

pin_project_lite::pin_project! {
    #[project = ConnectionGenerationFutureProj]
    #[doc(hidden)]
    pub enum ConnectionGenerationFuture<F, Response> {
        Inner { #[pin] future: F },
        Rejected { #[pin] future: std::future::Ready<Result<Response, StdError>> },
    }
}

impl<F, Response, InnerError> Future for ConnectionGenerationFuture<F, Response>
where
    F: Future<Output = Result<Response, InnerError>>,
    InnerError: Into<StdError>,
{
    type Output = Result<Response, StdError>;

    fn poll(self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<Self::Output> {
        match self.project() {
            ConnectionGenerationFutureProj::Inner { future } => {
                let result = future.poll(context).map_err(Into::into);
                if result.is_ready() {
                    rustfs_io_metrics::put_path::rpc_headers();
                }
                result
            }
            ConnectionGenerationFutureProj::Rejected { future } => future.poll(context),
        }
    }
}

/// Rejects a stale encoded request before dispatching any body data to tonic's channel.
#[derive(Clone, Debug)]
pub struct ConnectionGenerationChannel<S> {
    inner: S,
    connection_state: Option<GrpcConnectionState>,
}

impl<S> ConnectionGenerationChannel<S> {
    fn new(inner: S, connection_state: Option<GrpcConnectionState>) -> Self {
        Self { inner, connection_state }
    }
}

impl<S> Service<HttpRequest<tonic::body::Body>> for ConnectionGenerationChannel<S>
where
    S: Service<HttpRequest<tonic::body::Body>>,
    S::Error: Into<StdError>,
{
    type Response = S::Response;
    type Error = StdError;
    type Future = ConnectionGenerationFuture<S::Future, S::Response>;

    fn poll_ready(&mut self, context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(context).map_err(Into::into)
    }

    fn call(&mut self, mut request: HttpRequest<tonic::body::Body>) -> Self::Future {
        if request.uri().path().ends_with("/Lock") {
            rustfs_io_metrics::put_path::rpc_dispatch();
        }
        let Some(guard) = request.extensions().get::<ConnectionGenerationGuard>().cloned() else {
            return ConnectionGenerationFuture::Inner {
                future: self.inner.call(request),
            };
        };
        let current = self.connection_state.as_ref().and_then(GrpcConnectionState::snapshot);
        if let Err(error) = guard.validate_before_call(current) {
            return ConnectionGenerationFuture::Rejected {
                future: std::future::ready(Err(Box::new(error))),
            };
        }
        let body = std::mem::replace(request.body_mut(), tonic::body::Body::empty());
        *request.body_mut() = tonic::body::Body::new(ConnectionGenerationBody {
            inner: body,
            guard,
            connection_state: self.connection_state.clone(),
            checked: false,
            failed: false,
        });
        ConnectionGenerationFuture::Inner {
            future: self.inner.call(request),
        }
    }
}

struct ConnectionGenerationBody {
    inner: tonic::body::Body,
    guard: ConnectionGenerationGuard,
    connection_state: Option<GrpcConnectionState>,
    checked: bool,
    failed: bool,
}

impl http_body::Body for ConnectionGenerationBody {
    type Data = bytes::Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if self.failed {
            return Poll::Ready(None);
        }
        let frame = std::task::ready!(Pin::new(&mut self.inner).poll_frame(context));
        if let Some(Ok(frame)) = &frame
            && frame.is_data()
            && !self.checked
        {
            let current = self.connection_state.as_ref().and_then(GrpcConnectionState::snapshot);
            if let Err(error) = self.guard.begin_payload(current) {
                self.failed = true;
                return Poll::Ready(Some(Err(error)));
            }
            self.checked = true;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.failed || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

/// Gate lock-batch payloads after the transport's internal readiness queues.
/// Other RPC bodies pass through without an additional wrapper.
#[derive(Clone, Debug)]
pub struct BatchLockDeadlineChannel<S> {
    inner: S,
}

impl<S> BatchLockDeadlineChannel<S> {
    fn new(inner: S) -> Self {
        Self { inner }
    }
}

impl<S> Service<HttpRequest<tonic::body::Body>> for BatchLockDeadlineChannel<S>
where
    S: Service<HttpRequest<tonic::body::Body>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: HttpRequest<tonic::body::Body>) -> Self::Future {
        if let Some(deadline) = request.extensions().get::<BatchLockRpcDeadline>().cloned() {
            let body = std::mem::replace(request.body_mut(), tonic::body::Body::empty());
            *request.body_mut() = tonic::body::Body::new(BatchLockDeadlineBody {
                inner: body,
                deadline,
                dispatched: false,
                failed: false,
            });
        }
        self.inner.call(request)
    }
}

struct BatchLockDeadlineBody {
    inner: tonic::body::Body,
    deadline: BatchLockRpcDeadline,
    dispatched: bool,
    failed: bool,
}

impl http_body::Body for BatchLockDeadlineBody {
    type Data = bytes::Bytes;
    type Error = tonic::Status;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
        if self.failed {
            return Poll::Ready(None);
        }
        if !self.dispatched
            && let Err(error) = self.deadline.remaining_before_dispatch()
        {
            self.failed = true;
            return Poll::Ready(Some(Err(error)));
        }
        let frame = std::task::ready!(Pin::new(&mut self.inner).poll_frame(cx));
        if let Some(Ok(frame)) = &frame
            && frame.is_data()
            && !self.dispatched
        {
            // Codec work can consume the deadline in this poll. Arbitrate only
            // after encoding, immediately before any payload leaves the body.
            if let Err(error) = self.deadline.mark_dispatched() {
                self.failed = true;
                return Poll::Ready(Some(Err(error)));
            }
            self.dispatched = true;
        }
        Poll::Ready(frame)
    }

    fn is_end_stream(&self) -> bool {
        self.failed || self.inner.is_end_stream()
    }

    fn size_hint(&self) -> http_body::SizeHint {
        self.inner.size_hint()
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerReplayCapability {
    Capable { boot_epoch: Uuid },
    Revoked,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum PeerMsgpackCapability {
    Capable { boot_epoch: Uuid, connection_generation: u64 },
    Unsupported { boot_epoch: Uuid, connection_generation: u64 },
    Revoked { connection_generation: u64 },
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct PeerReplayState {
    boot_epoch: Option<Uuid>,
    cache_capability: Option<PeerReplayCapability>,
    // Compatibility state for unit services and externally injected untracked channels. Production
    // channels use the per-channel map in `PeerReplayRegistry`.
    msgpack_capability: Option<PeerMsgpackCapability>,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
struct PeerReplayStateSnapshot {
    replay: PeerReplayState,
    connection: Option<GrpcConnectionSnapshot>,
    msgpack_capability: Option<PeerMsgpackCapability>,
}

impl PeerReplayStateSnapshot {
    #[cfg(test)]
    fn untracked(replay: PeerReplayState) -> Self {
        Self {
            msgpack_capability: replay.msgpack_capability,
            replay,
            connection: None,
        }
    }
}

/// Observe-only snapshot of a peer's versioned fleet capability bitset for one authenticated epoch.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PeerFleetCapabilityObservation {
    /// Peer proved its capability bitset for the expected topology fingerprint.
    Supported(AuthenticatedPeerCapabilityBitset),
    /// Peer omitted the versioned capability bitset headers (`1.0.x` peer compatibility).
    Unsupported { boot_epoch: Uuid },
    /// Peer sent malformed, partial, unknown-version, wrong-topology, or tampered bitset headers.
    Rejected { boot_epoch: Uuid },
}

impl PeerFleetCapabilityObservation {
    /// Return the authenticated peer boot epoch associated with this observation.
    #[must_use]
    pub const fn boot_epoch(self) -> Uuid {
        match self {
            Self::Supported(bitset) => bitset.boot_epoch,
            Self::Unsupported { boot_epoch } | Self::Rejected { boot_epoch } => boot_epoch,
        }
    }
}

struct RecordedFleetCapabilityObservation {
    topology_fingerprint: Arc<String>,
    dispatch_seq: AtomicU64,
    recorded_seq: AtomicU64,
    observation: PeerFleetCapabilityObservation,
}

#[derive(Clone, Debug, Eq, PartialEq)]
struct PendingFleetCapabilityObservation {
    topology_fingerprint: Arc<String>,
    dispatch_seq: u64,
    expected_topology_epoch: Option<u64>,
    observation: PeerFleetCapabilityObservation,
}

// Bounds state left by explicitly rebuilt channel IDs. Eviction only forces that connection to
// request another proof; it cannot enable msgpack sending.
const MSGPACK_CONNECTION_STATES_PER_PEER: usize = 64;
const RENAME_BATCH_REJECTION_CAPACITY: usize = 512;
const FLEET_CAPABILITY_PEER_CAPACITY: usize = 512;
const RPC_AUDIENCE_CACHE_CAPACITY: usize = 512;

/// Monotonic invalidation epoch bumped whenever the cluster's fleet probe topology changes or
/// enters conflict so in-flight pre-cutover RPC responses cannot repopulate stale observations.
static FLEET_CAPABILITY_TOPOLOGY_EPOCH: AtomicU64 = AtomicU64::new(0);
static FLEET_CAPABILITY_DISPATCH_SEQ: AtomicU64 = AtomicU64::new(0);
static FLEET_CAPABILITY_RECORD_SEQ: AtomicU64 = AtomicU64::new(0);

#[inline]
fn next_fleet_capability_dispatch_seq() -> u64 {
    FLEET_CAPABILITY_DISPATCH_SEQ
        .fetch_add(1, Ordering::Relaxed)
        .wrapping_add(1)
        .max(1)
}

#[inline]
fn next_fleet_capability_record_seq() -> u64 {
    FLEET_CAPABILITY_RECORD_SEQ
        .fetch_add(1, Ordering::Relaxed)
        .wrapping_add(1)
        .max(1)
}

#[derive(Default)]
struct PeerReplayRegistry {
    replay: HashMap<String, PeerReplayState>,
    msgpack_by_channel: HashMap<String, HashMap<u64, PeerMsgpackCapability>>,
    rename_batch_rejections: HashMap<String, (GrpcConnectionSnapshot, Uuid)>,
    fleet_capability_by_peer: HashMap<String, RecordedFleetCapabilityObservation>,
}

impl PeerReplayRegistry {
    fn snapshot(&self, audience: &str, connection: Option<GrpcConnectionSnapshot>) -> PeerReplayStateSnapshot {
        let replay = self.replay.get(audience).copied().unwrap_or_default();
        let msgpack_capability = match connection {
            Some(connection) => self
                .msgpack_by_channel
                .get(audience)
                .and_then(|channels| channels.get(&connection.channel_id))
                .copied(),
            None => replay.msgpack_capability,
        };
        PeerReplayStateSnapshot {
            replay,
            connection,
            msgpack_capability,
        }
    }

    fn set_msgpack_capability(
        &mut self,
        audience: &str,
        connection: Option<GrpcConnectionSnapshot>,
        capability: PeerMsgpackCapability,
    ) {
        let Some(connection) = connection else {
            self.replay.entry(audience.to_owned()).or_default().msgpack_capability = Some(capability);
            return;
        };
        let channels = self.msgpack_by_channel.entry(audience.to_owned()).or_default();
        if channels.len() >= MSGPACK_CONNECTION_STATES_PER_PEER
            && !channels.contains_key(&connection.channel_id)
            && let Some(victim) = channels.keys().next().copied()
        {
            channels.remove(&victim);
        }
        channels.insert(connection.channel_id, capability);
    }

    fn set_fleet_capability(
        &mut self,
        audience: &str,
        topology_fingerprint: Arc<String>,
        dispatch_seq: u64,
        observation: PeerFleetCapabilityObservation,
    ) {
        if let Some(existing) = self.fleet_capability_by_peer.get(audience)
            && existing.observation.boot_epoch() == observation.boot_epoch()
            && existing.topology_fingerprint.as_str() == topology_fingerprint.as_str()
            && dispatch_seq != 0
            && existing.dispatch_seq.load(Ordering::Acquire) > dispatch_seq
        {
            return;
        }
        if self.fleet_capability_by_peer.len() >= FLEET_CAPABILITY_PEER_CAPACITY
            && !self.fleet_capability_by_peer.contains_key(audience)
            && let Some(victim) = self
                .fleet_capability_by_peer
                .iter()
                .min_by_key(|(_, entry)| entry.recorded_seq.load(Ordering::Relaxed))
                .map(|(key, _)| key.clone())
        {
            self.fleet_capability_by_peer.remove(&victim);
        }
        let recorded_seq = next_fleet_capability_record_seq();
        self.fleet_capability_by_peer.insert(
            audience.to_owned(),
            RecordedFleetCapabilityObservation {
                topology_fingerprint,
                dispatch_seq: AtomicU64::new(dispatch_seq),
                recorded_seq: AtomicU64::new(recorded_seq),
                observation,
            },
        );
    }
}

// Lock ordering: `PEER_REPLAY_STATES`, `RPC_AUDIENCE_BY_ADDR`, and
// `REPLAY_CAPABILITY_REFRESH_NOT_BEFORE` are independent leaf locks. Never acquire any of these
// locks while holding another lock in this module.
static PEER_REPLAY_STATES: LazyLock<parking_lot::RwLock<PeerReplayRegistry>> =
    LazyLock::new(|| parking_lot::RwLock::new(PeerReplayRegistry::default()));

static RPC_AUDIENCE_BY_ADDR: LazyLock<parking_lot::RwLock<HashMap<String, Arc<str>>>> =
    LazyLock::new(|| parking_lot::RwLock::new(HashMap::new()));

pub(super) fn rpc_audience_for_addr_shared(addr: &str) -> std::io::Result<Arc<str>> {
    if let Some(cached) = RPC_AUDIENCE_BY_ADDR.read().get(addr).cloned() {
        return Ok(cached);
    }
    let uri = addr
        .parse::<Uri>()
        .map_err(|_| std::io::Error::other("Invalid gRPC peer URI"))?;
    let authority = uri
        .authority()
        .ok_or_else(|| std::io::Error::other("Missing gRPC peer authority"))?;
    let normalized: Arc<str> = Arc::from(normalize_tonic_rpc_audience(authority.as_str())?);
    let mut cache = RPC_AUDIENCE_BY_ADDR.write();
    if let Some(existing) = cache.get(addr).cloned() {
        return Ok(existing);
    }
    if cache.len() >= RPC_AUDIENCE_CACHE_CAPACITY {
        cache.clear();
    }
    cache.insert(addr.to_owned(), Arc::clone(&normalized));
    Ok(normalized)
}

fn rename_batch_unsupported(audience: &str, connection: GrpcConnectionSnapshot) -> bool {
    let states = PEER_REPLAY_STATES.read();
    states
        .rename_batch_rejections
        .get(audience)
        .is_some_and(|(known, boot_epoch)| {
            *known == connection
                && states.replay.get(audience).is_some_and(|state| {
                    state.boot_epoch == Some(*boot_epoch) && state.cache_capability != Some(PeerReplayCapability::Revoked)
                })
        })
}

impl PeerReplayRegistry {
    fn remember_rename_batch_rejection(&mut self, audience: &str, connection: GrpcConnectionSnapshot, boot_epoch: Uuid) {
        if !self.replay.get(audience).is_some_and(|state| {
            state.boot_epoch == Some(boot_epoch) && state.cache_capability != Some(PeerReplayCapability::Revoked)
        }) || self
            .rename_batch_rejections
            .get(audience)
            .is_some_and(|(known, _)| known.generation >= connection.generation)
        {
            return;
        }

        // Eviction only permits another ordinary batch attempt.
        if self.rename_batch_rejections.len() >= RENAME_BATCH_REJECTION_CAPACITY
            && !self.rename_batch_rejections.contains_key(audience)
            && let Some(victim) = self.rename_batch_rejections.keys().next().cloned()
        {
            self.rename_batch_rejections.remove(&victim);
        }
        self.rename_batch_rejections
            .insert(audience.to_owned(), (connection, boot_epoch));
    }
}

fn remember_rename_batch_rejection(audience: &str, connection: GrpcConnectionSnapshot, boot_epoch: Uuid) {
    PEER_REPLAY_STATES
        .write()
        .remember_rename_batch_rejection(audience, connection, boot_epoch);
}

fn explicit_batch_rejection(status: http::StatusCode, headers: &http::HeaderMap) -> bool {
    status == http::StatusCode::OK
        && headers.get("grpc-status").is_some_and(|value| value.as_bytes() == b"12")
        && !headers.contains_key("grpc-status-details-bin")
        && tonic::Status::from_header_map(headers).is_some_and(|status| status.code() == tonic::Code::Unimplemented)
}

impl<S> ReplayScopeChannel<S> {
    fn new(inner: S, audience: Option<impl Into<Arc<str>>>, connection_state: Option<GrpcConnectionState>) -> Self {
        Self {
            inner,
            audience: audience.map(Into::into),
            connection_state,
            #[cfg(test)]
            expected_topology_fingerprint: None,
        }
    }

    #[cfg(test)]
    fn with_expected_topology_fingerprint(mut self, fingerprint: impl Into<String>) -> Self {
        self.expected_topology_fingerprint = Some(Arc::new(fingerprint.into()));
        self
    }
}

/// Invalidate all cached observe-only peer fleet capability observations across a topology change
/// or topology conflict and advance the topology epoch so in-flight pre-cutover RPC responses are
/// discarded fail-closed.
pub(crate) fn clear_all_peer_fleet_capabilities() {
    FLEET_CAPABILITY_TOPOLOGY_EPOCH.fetch_add(1, Ordering::AcqRel);
    PEER_REPLAY_STATES.write().fleet_capability_by_peer.clear();
}

/// Read the latest observe-only fleet capability bitset observation recorded for `audience`.
///
/// Normalizes `audience` to match `PeerReplayRegistry`'s canonical lowercase authority keys.
#[must_use]
pub fn peer_observed_fleet_capability(audience: &str) -> Option<PeerFleetCapabilityObservation> {
    let normalized = normalize_tonic_rpc_audience(audience).ok()?;
    PEER_REPLAY_STATES
        .read()
        .fleet_capability_by_peer
        .get(&normalized)
        .map(|entry| entry.observation)
}

#[allow(dead_code, reason = "replay-state probe asserted by this file's tests (backlog#1823)")]
fn peer_replay_state(audience: &str) -> PeerReplayState {
    PEER_REPLAY_STATES.read().replay.get(audience).copied().unwrap_or_default()
}

/// Whether the next authenticated response should carry a fresh capability proof.
///
/// This state remains observational until the encoder captures this generation and the transport
/// rejects a stale generation before dispatch; it must not by itself authorize omitting JSON.
fn should_request_msgpack_capability(state: PeerReplayStateSnapshot) -> bool {
    let expected_generation = state.connection.map_or(0, |connection| connection.generation);
    match (state.replay.boot_epoch, state.msgpack_capability) {
        (
            Some(boot_epoch),
            Some(
                PeerMsgpackCapability::Capable {
                    boot_epoch: capability_epoch,
                    connection_generation,
                }
                | PeerMsgpackCapability::Unsupported {
                    boot_epoch: capability_epoch,
                    connection_generation,
                },
            ),
        ) => boot_epoch != capability_epoch || expected_generation != connection_generation,
        _ => true,
    }
}

fn validate_peer_capability_guard(guard: &ConnectionGenerationGuard, state: PeerReplayStateSnapshot) {
    let Some((expected_connection, expected_boot_epoch)) = guard.expected_peer_capability() else {
        return;
    };
    let capability_is_current = state.connection == Some(expected_connection)
        && state.replay.boot_epoch == Some(expected_boot_epoch)
        && matches!(
            state.msgpack_capability,
            Some(PeerMsgpackCapability::Capable {
                boot_epoch,
                connection_generation,
            }) if boot_epoch == expected_boot_epoch
                && connection_generation == expected_connection.generation
        );
    if !capability_is_current {
        guard.reject_before_dispatch();
    }
}

#[derive(Clone, Debug)]
enum MsgpackSendMode {
    DualWrite,
    ManualFleet,
    PeerCapable { guard: ConnectionGenerationGuard },
}

/// One eligible RPC's immutable JSON/msgpack decision and optional pre-dispatch guard.
#[derive(Clone, Debug)]
pub(crate) struct MsgpackSendPolicy {
    mode: MsgpackSendMode,
}

impl MsgpackSendPolicy {
    #[cfg(test)]
    pub(crate) fn for_test(omit_eligible_json: bool) -> Self {
        Self {
            mode: if omit_eligible_json {
                MsgpackSendMode::ManualFleet
            } else {
                MsgpackSendMode::DualWrite
            },
        }
    }

    fn dual_write(reason: &'static str) -> Self {
        rustfs_io_metrics::internode_metrics::global_internode_metrics().record_msgpack_send_decision("dual_write", reason);
        Self {
            mode: MsgpackSendMode::DualWrite,
        }
    }

    fn manual_fleet() -> Self {
        rustfs_io_metrics::internode_metrics::global_internode_metrics()
            .record_msgpack_send_decision("msgpack_only", "manual_fleet");
        Self {
            mode: MsgpackSendMode::ManualFleet,
        }
    }

    fn peer_capable(connection: GrpcConnectionSnapshot, boot_epoch: Uuid) -> Self {
        rustfs_io_metrics::internode_metrics::global_internode_metrics()
            .record_msgpack_send_decision("msgpack_only", "peer_capable");
        Self {
            mode: MsgpackSendMode::PeerCapable {
                guard: ConnectionGenerationGuard::for_peer_capability(connection, boot_epoch),
            },
        }
    }

    pub(crate) fn omit_eligible_json(&self) -> bool {
        !matches!(self.mode, MsgpackSendMode::DualWrite)
    }

    pub(crate) fn guard_request<T>(&self, request: &mut tonic::Request<T>) {
        if let MsgpackSendMode::PeerCapable { guard } = &self.mode {
            request.extensions_mut().insert(guard.clone());
        }
    }

    /// Switch one peer-capability attempt to dual-write only after a proven local rejection.
    pub(crate) fn retry_dual_write_after_local_rejection(&mut self) -> bool {
        let rejected = matches!(
            &self.mode,
            MsgpackSendMode::PeerCapable { guard } if guard.rejected_before_dispatch()
        );
        if rejected {
            *self = Self::dual_write("peer_revoked");
        }
        rejected
    }
}

/// What an eligible request carries. It decides whether a current peer proof alone may drop the
/// request's JSON compatibility copy.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum MsgpackPayload {
    /// Metadata only: JSON is omitted only after the operator requests msgpack-only.
    Metadata,
    /// Inline object data. JSON encodes it as a decimal byte array (about 3.6 wire bytes per data
    /// byte) beside its msgpack copy, so while `RUSTFS_INTERNODE_RPC_INLINE_DATA_BINARY` is enabled
    /// on an affine connection, a peer that proved it decodes `_bin` first on this exact boot epoch and connection
    /// generation receives it once. Unknown, unsupported, revoked and reconnecting peers keep the
    /// dual write.
    InlineObjectData,
}

fn prepare_msgpack_send_policy(
    audience: Option<&str>,
    connection: Option<GrpcConnectionSnapshot>,
    payload: MsgpackPayload,
) -> MsgpackSendPolicy {
    prepare_msgpack_send_policy_with_gates(
        audience,
        connection,
        rustfs_protos::internode_rpc_msgpack_only(),
        (payload == MsgpackPayload::InlineObjectData && rustfs_protos::internode_rpc_inline_data_binary_enabled())
            || rustfs_protos::internode_rpc_msgpack_peer_capability_enabled(),
    )
}

fn prepare_msgpack_send_policy_with_gates(
    audience: Option<&str>,
    connection: Option<GrpcConnectionSnapshot>,
    manual_fleet: bool,
    peer_capability: bool,
) -> MsgpackSendPolicy {
    if manual_fleet {
        return MsgpackSendPolicy::manual_fleet();
    }
    if !peer_capability {
        return MsgpackSendPolicy::dual_write("not_requested");
    }
    let (Some(audience), Some(connection)) = (audience, connection) else {
        return MsgpackSendPolicy::dual_write("peer_unknown");
    };
    let snapshot = PEER_REPLAY_STATES.read().snapshot(audience, Some(connection));
    let (capable_epoch, revoked) = match (snapshot.replay.boot_epoch, snapshot.msgpack_capability) {
        (
            Some(boot_epoch),
            Some(PeerMsgpackCapability::Capable {
                boot_epoch: capability_epoch,
                connection_generation,
            }),
        ) if boot_epoch == capability_epoch && connection.generation == connection_generation => (Some(boot_epoch), false),
        (_, Some(PeerMsgpackCapability::Revoked { connection_generation })) if connection.generation == connection_generation => {
            (None, true)
        }
        _ => (None, false),
    };
    if let Some(boot_epoch) = capable_epoch {
        MsgpackSendPolicy::peer_capable(connection, boot_epoch)
    } else if revoked {
        MsgpackSendPolicy::dual_write("peer_revoked")
    } else {
        MsgpackSendPolicy::dual_write("peer_unknown")
    }
}

pub(crate) fn peer_authenticated_boot_epoch_for_addr(addr: &str) -> Option<Uuid> {
    let audience = rpc_audience_for_addr_shared(addr).ok()?;
    PEER_REPLAY_STATES
        .read()
        .replay
        .get(audience.as_ref())
        .and_then(|state| state.boot_epoch)
}

#[cfg(test)]
pub(crate) fn set_peer_authenticated_boot_epoch_for_addr_for_test(addr: &str, boot_epoch: Option<Uuid>) {
    let Ok(audience) = rpc_audience_for_addr_shared(addr) else {
        return;
    };
    let previous = {
        let mut states = PEER_REPLAY_STATES.write();
        let entry = states.replay.entry(audience.to_string()).or_default();
        let prev = entry.boot_epoch;
        entry.boot_epoch = boot_epoch;
        prev
    };
    if let (Some(old_epoch), Some(new_epoch)) = (previous, boot_epoch)
        && old_epoch != new_epoch
    {
        super::internode_data_transport::on_authenticated_peer_boot_epoch_changed(&audience, old_epoch, new_epoch);
        let _ = rustfs_lock::client::local::promote_authenticated_owner_incarnation(&audience, new_epoch);
        super::remote_locker::on_authenticated_peer_boot_epoch_changed(&audience, old_epoch, new_epoch);
        super::remote_disk::on_authenticated_peer_boot_epoch_changed(&audience, old_epoch, new_epoch);
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ForceBootEpochProbe;

const REPLAY_CAPABILITY_REFRESH_TIMEOUT: Duration = Duration::from_millis(1500);
const REPLAY_CAPABILITY_REFRESH_BACKOFF: Duration = Duration::from_millis(500);
const REPLAY_CAPABILITY_REFRESH_GATE_CAPACITY: usize = 512;

static REPLAY_CAPABILITY_REFRESH_NOT_BEFORE: LazyLock<Mutex<HashMap<String, std::time::Instant>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn peer_replay_cache_revoked(audience: &str) -> bool {
    matches!(
        PEER_REPLAY_STATES
            .read()
            .replay
            .get(audience)
            .and_then(|state| state.cache_capability),
        Some(PeerReplayCapability::Revoked)
    )
}

fn reserve_replay_capability_refresh(audience: &str, hold: Duration) -> bool {
    let Ok(mut gates) = REPLAY_CAPABILITY_REFRESH_NOT_BEFORE.lock() else {
        return false;
    };
    let now = std::time::Instant::now();
    if gates.get(audience).is_some_and(|next| *next > now) {
        return false;
    }
    if gates.len() >= REPLAY_CAPABILITY_REFRESH_GATE_CAPACITY && !gates.contains_key(audience) {
        gates.retain(|_, next| *next > now);
    }
    if gates.len() >= REPLAY_CAPABILITY_REFRESH_GATE_CAPACITY && !gates.contains_key(audience) {
        return false;
    }
    gates.insert(audience.to_owned(), now + hold);
    true
}

fn defer_replay_capability_refresh(audience: &str) {
    if let Ok(mut gates) = REPLAY_CAPABILITY_REFRESH_NOT_BEFORE.lock() {
        gates.insert(audience.to_owned(), std::time::Instant::now() + REPLAY_CAPABILITY_REFRESH_BACKOFF);
    }
}

fn clear_replay_capability_refresh_gate(audience: &str) {
    if let Ok(mut gates) = REPLAY_CAPABILITY_REFRESH_NOT_BEFORE.lock() {
        gates.remove(audience);
    }
}

/// A restart can revoke a pinned replay-cache capability. Body-bound mutations
/// stay fail-closed until this signed read-only probe proves the new epoch.
/// One probe is in flight per audience; a peer that stays revoked is not probed
/// again until the backoff measured from that probe's completion.
async fn refresh_revoked_peer_replay_capability(addr: &str) {
    let Ok(audience) = rpc_audience_for_addr_shared(addr) else {
        return;
    };
    if !peer_replay_cache_revoked(&audience) || !reserve_replay_capability_refresh(&audience, REPLAY_CAPABILITY_REFRESH_TIMEOUT) {
        return;
    }
    let _ = probe_authenticated_peer_boot_epoch_for_addr(addr, REPLAY_CAPABILITY_REFRESH_TIMEOUT).await;
    if peer_replay_cache_revoked(&audience) {
        defer_replay_capability_refresh(&audience);
        return;
    }
    clear_replay_capability_refresh_gate(&audience);
}

/// Actively probe a peer's cryptographically authenticated boot epoch via a signed v2 gRPC `Ping`
/// with a fresh challenge nonce (bypassing any stale v3 replay-scope epoch so a restarted peer can
/// answer the challenge and prove its new boot epoch).
pub(crate) async fn probe_authenticated_peer_boot_epoch_for_addr(addr: &str, timeout: Duration) -> Option<Uuid> {
    let probe = async {
        let mut client = node_service_client_without_capability_refresh(
            addr,
            TonicInterceptor::Signature(gen_tonic_signature_interceptor()),
            ChannelClass::Control,
        )
        .await
        .ok()?;
        let mut request = tonic::Request::new(rustfs_protos::proto_gen::node_service::PingRequest {
            version: 1,
            body: bytes::Bytes::new(),
        });
        request.extensions_mut().insert(ForceBootEpochProbe);
        let _ = client.ping(request).await;
        peer_authenticated_boot_epoch_for_addr(addr)
    };
    tokio::time::timeout(timeout, probe).await.ok().flatten()
}

pub(crate) fn clear_peer_replay_state_for_addr(addr: &str) -> std::io::Result<()> {
    let audience = rpc_audience_for_addr_shared(addr)?;
    let mut states = PEER_REPLAY_STATES.write();
    states.replay.remove(audience.as_ref());
    states.msgpack_by_channel.remove(audience.as_ref());
    states.rename_batch_rejections.remove(audience.as_ref());
    states.fleet_capability_by_peer.remove(audience.as_ref());
    Ok(())
}

#[cfg(test)]
fn apply_peer_replay_response(
    audience: String,
    sent_state: PeerReplayState,
    response: std::io::Result<AuthenticatedPeerReplayCapabilities>,
) {
    apply_peer_capabilities_response(audience, sent_state, response, None);
}

#[cfg(test)]
fn apply_peer_capabilities_response(
    audience: String,
    sent_state: PeerReplayState,
    replay_response: std::io::Result<AuthenticatedPeerReplayCapabilities>,
    msgpack_response: Option<std::io::Result<AuthenticatedPeerMsgpackCapabilities>>,
) {
    apply_peer_capabilities_response_for_connection(
        audience,
        PeerReplayStateSnapshot::untracked(sent_state),
        replay_response,
        msgpack_response,
        None,
    );
}

#[cfg(test)]
fn apply_peer_capabilities_response_for_connection(
    audience: String,
    sent_state: PeerReplayStateSnapshot,
    replay_response: std::io::Result<AuthenticatedPeerReplayCapabilities>,
    msgpack_response: Option<std::io::Result<AuthenticatedPeerMsgpackCapabilities>>,
    current_connection: Option<GrpcConnectionSnapshot>,
) {
    apply_peer_capabilities_response_for_connection_inner(
        Arc::from(audience),
        sent_state,
        replay_response,
        msgpack_response,
        None,
        current_connection,
        false,
    );
}

fn compute_next_peer_replay_state(
    sent_replay: PeerReplayState,
    current_state: PeerReplayState,
    replay_response: &std::io::Result<AuthenticatedPeerReplayCapabilities>,
    allow_revoked_legacy_rollback: bool,
) -> PeerReplayState {
    let mut next_state = current_state;
    if let Ok(response) = replay_response {
        next_state.boot_epoch = Some(response.boot_epoch);
    }

    let response_capability = replay_response
        .as_ref()
        .ok()
        .filter(|response| response.dynamic_replay_cache)
        .map(|response| response.boot_epoch);
    let authenticated_legacy_rollback = matches!(
        replay_response,
        Ok(response)
            if !response.dynamic_replay_cache
                && Some(response.boot_epoch) != current_state.boot_epoch
    ) && !internode_rpc_body_digest_strict();
    match (sent_replay.cache_capability, current_state.cache_capability, response_capability) {
        (None, None, Some(boot_epoch))
        | (Some(PeerReplayCapability::Revoked), Some(PeerReplayCapability::Revoked), Some(boot_epoch)) => {
            next_state.cache_capability = Some(PeerReplayCapability::Capable { boot_epoch });
        }
        (
            Some(PeerReplayCapability::Capable {
                boot_epoch: sent_boot_epoch,
            }),
            Some(PeerReplayCapability::Capable {
                boot_epoch: current_boot_epoch,
            }),
            Some(response_boot_epoch),
        ) if sent_boot_epoch == current_boot_epoch => {
            next_state.cache_capability = Some(PeerReplayCapability::Capable {
                boot_epoch: response_boot_epoch,
            });
        }
        (
            Some(PeerReplayCapability::Capable {
                boot_epoch: sent_boot_epoch,
            }),
            Some(PeerReplayCapability::Capable {
                boot_epoch: current_boot_epoch,
            }),
            None,
        ) if sent_boot_epoch == current_boot_epoch => {
            if authenticated_legacy_rollback {
                next_state.cache_capability = None;
            } else {
                next_state.cache_capability = Some(PeerReplayCapability::Revoked);
            }
        }
        (Some(PeerReplayCapability::Revoked), Some(PeerReplayCapability::Revoked), None)
            if allow_revoked_legacy_rollback && authenticated_legacy_rollback =>
        {
            next_state.cache_capability = None;
        }
        _ => {}
    }
    next_state
}

fn apply_peer_capabilities_response_for_connection_inner(
    audience: Arc<str>,
    sent_state: PeerReplayStateSnapshot,
    replay_response: std::io::Result<AuthenticatedPeerReplayCapabilities>,
    msgpack_response: Option<std::io::Result<AuthenticatedPeerMsgpackCapabilities>>,
    fleet_capability_observation: Option<PendingFleetCapabilityObservation>,
    current_connection: Option<GrpcConnectionSnapshot>,
    allow_revoked_legacy_rollback: bool,
) {
    {
        let states = PEER_REPLAY_STATES.read();
        if let Some(&current_state) = states.replay.get(audience.as_ref()) {
            if sent_state.replay.boot_epoch != current_state.boot_epoch {
                return;
            }
            let next_state =
                compute_next_peer_replay_state(sent_state.replay, current_state, &replay_response, allow_revoked_legacy_rollback);
            let revocation_clear_needed = next_state.cache_capability == Some(PeerReplayCapability::Revoked)
                && states.rename_batch_rejections.contains_key(audience.as_ref());
            if next_state == current_state && msgpack_response.is_none() && !revocation_clear_needed {
                match &fleet_capability_observation {
                    None => return,
                    Some(pending) => {
                        let topology_epoch_matches = pending
                            .expected_topology_epoch
                            .is_none_or(|expected| FLEET_CAPABILITY_TOPOLOGY_EPOCH.load(Ordering::Acquire) == expected);
                        if !topology_epoch_matches {
                            return;
                        }
                        if pending.dispatch_seq != 0
                            && let Some(existing) = states.fleet_capability_by_peer.get(audience.as_ref())
                            && existing.observation == pending.observation
                            && existing.topology_fingerprint.as_str() == pending.topology_fingerprint.as_str()
                        {
                            if existing.dispatch_seq.load(Ordering::Acquire) <= pending.dispatch_seq {
                                existing.dispatch_seq.fetch_max(pending.dispatch_seq, Ordering::AcqRel);
                                existing
                                    .recorded_seq
                                    .fetch_max(next_fleet_capability_record_seq(), Ordering::AcqRel);
                            }
                            return;
                        }
                    }
                }
            }
        }
    }

    let mut changed_boot_epoch: Option<(Uuid, Uuid, bool)> = None;
    let mut first_authenticated_boot: Option<(Uuid, bool)> = None;
    let new_peer_has_dynamic_replay_cache = replay_response.as_ref().is_ok_and(|response| response.dynamic_replay_cache);
    {
        let mut states = PEER_REPLAY_STATES.write();
        let current_snapshot = states.snapshot(audience.as_ref(), sent_state.connection);
        let current_state = current_snapshot.replay;
        // A forced probe changes request signing only. Its response still belongs to the dispatch epoch.
        if sent_state.replay.boot_epoch != current_state.boot_epoch {
            return;
        }
        let mut next_state =
            compute_next_peer_replay_state(sent_state.replay, current_state, &replay_response, allow_revoked_legacy_rollback);

        if current_state.boot_epoch != next_state.boot_epoch {
            states.msgpack_by_channel.remove(audience.as_ref());
            states.rename_batch_rejections.remove(audience.as_ref());
            states.fleet_capability_by_peer.remove(audience.as_ref());
            if let (Some(old_epoch), Some(new_epoch)) = (current_state.boot_epoch, next_state.boot_epoch) {
                changed_boot_epoch = Some((old_epoch, new_epoch, new_peer_has_dynamic_replay_cache));
            } else if current_state.boot_epoch.is_none()
                && let Some(new_epoch) = next_state.boot_epoch
            {
                first_authenticated_boot = Some((new_epoch, new_peer_has_dynamic_replay_cache));
            }
        }
        if let Some(pending) = fleet_capability_observation {
            let topology_epoch_matches = pending
                .expected_topology_epoch
                .is_none_or(|expected| FLEET_CAPABILITY_TOPOLOGY_EPOCH.load(Ordering::Acquire) == expected);
            if topology_epoch_matches {
                states.set_fleet_capability(
                    audience.as_ref(),
                    pending.topology_fingerprint,
                    pending.dispatch_seq,
                    pending.observation,
                );
            }
        }
        if next_state.cache_capability == Some(PeerReplayCapability::Revoked) {
            states.rename_batch_rejections.remove(audience.as_ref());
        }
        if sent_state.msgpack_capability == current_snapshot.msgpack_capability
            && sent_state.connection == current_connection
            && let Some(response) = msgpack_response
        {
            let connection_generation = sent_state.connection.map_or(0, |connection| connection.generation);
            let capability = match response {
                Ok(response) if response.msgpack_compat_manifest => PeerMsgpackCapability::Capable {
                    boot_epoch: response.boot_epoch,
                    connection_generation,
                },
                Ok(response) => PeerMsgpackCapability::Unsupported {
                    boot_epoch: response.boot_epoch,
                    connection_generation,
                },
                Err(_) => PeerMsgpackCapability::Revoked { connection_generation },
            };
            if sent_state.connection.is_some() {
                states.set_msgpack_capability(audience.as_ref(), sent_state.connection, capability);
            } else {
                next_state.msgpack_capability = Some(capability);
            }
        }
        states.replay.insert(audience.to_string(), next_state);
    }
    if let Some((old_epoch, new_epoch, capable)) = changed_boot_epoch {
        super::internode_data_transport::on_authenticated_peer_boot_epoch_changed_with_capability(
            &audience, old_epoch, new_epoch, capable,
        );
        let retired_active = rustfs_lock::client::local::promote_authenticated_owner_incarnation(&audience, new_epoch);
        let _ = rustfs_lock::client::local::reclaim_stale_local_guards_for_authenticated_incarnation_sync(
            &audience,
            new_epoch,
            retired_active,
        );
        super::remote_locker::on_authenticated_peer_boot_epoch_changed(&audience, old_epoch, new_epoch);
        super::remote_disk::on_authenticated_peer_boot_epoch_changed(&audience, old_epoch, new_epoch);
    } else if let Some((new_epoch, capable)) = first_authenticated_boot {
        let retired_active = rustfs_lock::client::local::promote_authenticated_owner_incarnation(&audience, new_epoch);
        let _ = rustfs_lock::client::local::reclaim_stale_local_guards_for_authenticated_incarnation_sync(
            &audience,
            new_epoch,
            retired_active,
        );
        if capable {
            super::internode_data_transport::on_authenticated_peer_capable_first_boot(&audience);
        }
    }
}

fn rename_data_grpc_stage(path: &str) -> bool {
    matches!(
        path,
        "/node_service.NodeService/RenameData"
            | "/node_service.NodeService/RenameMultipartData"
            | "/node_service.NodeService/RenameDataAtIncarnation"
            | "/node_service.NodeService/RenameDataWithQuotaFence"
    )
}

impl<S, ReqBody, ResBody> Service<HttpRequest<ReqBody>> for ReplayScopeChannel<S>
where
    S: Service<HttpRequest<ReqBody>, Response = HttpResponse<ResBody>>,
    S::Error: Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Send + 'static,
{
    type Response = HttpResponse<ResBody>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: HttpRequest<ReqBody>) -> Self::Future {
        let rpc_method = request.extensions().get::<tonic::GrpcMethod<'_>>().cloned();
        let observe_rename_data = rustfs_io_metrics::put_stage_metrics_enabled() && rename_data_grpc_stage(request.uri().path());
        let request_scope_started = if observe_rename_data {
            rustfs_io_metrics::put_stage_timer()
        } else {
            None
        };
        let authenticated = self.audience.as_ref().is_some_and(|_| {
            request
                .headers()
                .get(&RPC_AUTH_VERSION_HEADER_NAME)
                .and_then(|value| value.to_str().ok())
                == Some(RPC_AUTH_VERSION_V2)
        });
        let challenge = authenticated.then(Uuid::new_v4);
        let force_boot_epoch_probe = request.extensions().get::<ForceBootEpochProbe>().is_some();
        let sent_state = request
            .extensions()
            .get::<PeerReplayStateSnapshot>()
            .copied()
            .unwrap_or_default();
        if let Some(guard) = request.extensions().get::<ConnectionGenerationGuard>() {
            validate_peer_capability_guard(guard, sent_state);
        }
        let msgpack_capability_requested = authenticated && should_request_msgpack_capability(sent_state);
        if msgpack_capability_requested
            && request.uri().path() == "/node_service.NodeService/Ping"
            && request.extensions().get::<ConnectionGenerationGuard>().is_none()
            && let Some(expected) = sent_state.connection
        {
            request.extensions_mut().insert(ConnectionGenerationGuard::new(expected));
        }
        if let (Some(audience), Some(challenge)) = (self.audience.as_deref(), challenge) {
            // The challenge is independently HMAC-authenticated by the response proof. It is not
            // part of v2 so old peers ignore it, while a new peer can safely advertise its epoch.
            if let Ok(challenge_header) = uuid_header_value(challenge) {
                request
                    .headers_mut()
                    .insert(RPC_BOOT_EPOCH_CHALLENGE_HEADER_NAME, challenge_header);
            }
            if msgpack_capability_requested {
                request.headers_mut().insert(
                    RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER_NAME,
                    HeaderValue::from_static(RPC_MSGPACK_MANIFEST_CAPABILITY_V1),
                );
            }
            if !force_boot_epoch_probe && let Some(boot_epoch) = sent_state.replay.boot_epoch {
                let replay_inputs = (|| {
                    let timestamp = request
                        .headers()
                        .get(&TIMESTAMP_HEADER_NAME)
                        .and_then(|value| value.to_str().ok())?;
                    let content_sha256 = request
                        .headers()
                        .get(&RPC_CONTENT_SHA256_HEADER_NAME)
                        .and_then(|value| value.to_str().ok())?;
                    if timestamp.len() > 24 || content_sha256.len() > 64 {
                        return None;
                    }
                    let background = match rpc_background_admission(request.headers()) {
                        Ok(background) => background,
                        Err(error) => {
                            debug!(error = %error, "could not attach replay-scoped RPC signature");
                            return None;
                        }
                    };
                    let mut ts_copy = [0u8; 24];
                    ts_copy[..timestamp.len()].copy_from_slice(timestamp.as_bytes());
                    let mut sha_copy = [0u8; 64];
                    sha_copy[..content_sha256.len()].copy_from_slice(content_sha256.as_bytes());
                    Some((
                        request.uri().clone(),
                        ts_copy,
                        timestamp.len(),
                        sha_copy,
                        content_sha256.len(),
                        background,
                    ))
                })();
                if let Some((uri, ts_copy, ts_len, sha_copy, sha_len, background)) = replay_inputs
                    && let (Ok(timestamp_str), Ok(content_sha256_str)) =
                        (std::str::from_utf8(&ts_copy[..ts_len]), std::str::from_utf8(&sha_copy[..sha_len]))
                    && let Err(error) = append_tonic_replay_scope_headers_with_admission(
                        request.headers_mut(),
                        audience,
                        uri.path(),
                        timestamp_str,
                        content_sha256_str,
                        boot_epoch,
                        background,
                    )
                {
                    debug!(error = %error, "could not attach replay-scoped RPC signature");
                }
            }
        }
        rustfs_io_metrics::record_put_object_stage_duration_from(
            rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_REQUEST_SCOPE,
            request_scope_started,
        );

        let audience = self.audience.clone();
        let connection_state = self.connection_state.clone();
        #[cfg(test)]
        let use_configured_topology = self.expected_topology_fingerprint.is_none();
        #[cfg(not(test))]
        let use_configured_topology = true;
        let topology_epoch_before = use_configured_topology.then(|| FLEET_CAPABILITY_TOPOLOGY_EPOCH.load(Ordering::Acquire));
        #[cfg(test)]
        let expected_topology_fingerprint = self
            .expected_topology_fingerprint
            .clone()
            .or_else(crate::services::notification_sys::configured_fleet_topology_fingerprint_shared);
        #[cfg(not(test))]
        let expected_topology_fingerprint = crate::services::notification_sys::configured_fleet_topology_fingerprint_shared();
        let fleet_capability_dispatch_seq = if authenticated {
            next_fleet_capability_dispatch_seq()
        } else {
            0
        };
        let stream_probe = matches!(request.uri().path(), rustfs_protos::READ_STREAM_PATH | rustfs_protos::RENAME_STREAM_PATH);
        let future = self.inner.call(request);
        Box::pin(async move {
            let response = if observe_rename_data {
                rustfs_io_metrics::observe_put_stage_future(
                    future,
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL,
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL_POLL_PENDING_COUNT,
                    rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_TRANSPORT_CALL_FIRST_PENDING_TO_READY,
                )
                .await?
            } else {
                future.await?
            };
            let replay_response_started = if observe_rename_data {
                rustfs_io_metrics::put_stage_timer()
            } else {
                None
            };
            if let (Some(audience), Some(challenge)) = (audience, challenge) {
                // Unregistered services never run the peer interceptor. Their
                // trailers-only UNIMPLEMENTED carries no capability observation.
                if stream_probe
                    && explicit_batch_rejection(response.status(), response.headers())
                    && !response
                        .headers()
                        .contains_key(crate::cluster::rpc::http_auth::RPC_BOOT_EPOCH_HEADER)
                    && !response
                        .headers()
                        .contains_key(crate::cluster::rpc::http_auth::RPC_BOOT_EPOCH_PROOF_HEADER)
                    && !response.headers().contains_key(&RPC_REPLAY_CACHE_CAPABILITY_HEADER_NAME)
                    && !response
                        .headers()
                        .contains_key(&RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME)
                {
                    return Ok(response);
                }
                let response_state = verify_tonic_peer_replay_capabilities_response(&audience, challenge, response.headers());
                let msgpack_response = msgpack_capability_requested.then(|| match &response_state {
                    Ok(authenticated) => verify_tonic_peer_msgpack_capability_for_authenticated_epoch(
                        &audience,
                        challenge,
                        authenticated.boot_epoch,
                        response.headers(),
                    ),
                    Err(_) => Err(std::io::Error::other("RPC boot epoch capability verification failed")),
                });
                let active_topology_still_matches = if use_configured_topology {
                    crate::services::notification_sys::configured_fleet_topology_fingerprint_shared()
                        .as_deref()
                        .map(String::as_str)
                        == expected_topology_fingerprint.as_deref().map(String::as_str)
                } else {
                    true
                };
                let fleet_capability_observation = match (
                    active_topology_still_matches,
                    &response_state,
                    expected_topology_fingerprint.as_ref().filter(|fp| !fp.trim().is_empty()),
                ) {
                    (true, Ok(authenticated), Some(expected_topology)) => {
                        let observation = match verify_tonic_peer_capability_bitset_for_authenticated_epoch(
                            &audience,
                            challenge,
                            authenticated.boot_epoch,
                            expected_topology.as_str(),
                            response.headers(),
                        ) {
                            Ok(PeerCapabilityBitsetObservation::Supported(bitset)) => {
                                PeerFleetCapabilityObservation::Supported(bitset)
                            }
                            Ok(PeerCapabilityBitsetObservation::Unsupported { boot_epoch }) => {
                                PeerFleetCapabilityObservation::Unsupported { boot_epoch }
                            }
                            Err(error) => {
                                debug!(
                                    event = "internode_rpc_capability_bitset_proof_rejected",
                                    component = "ecstore",
                                    subsystem = "rpc_client",
                                    result = "rejected",
                                    audience = audience.rsplit('@').next().unwrap_or("unknown"),
                                    rpc_service = rpc_method.as_ref().map(|method| method.service()).unwrap_or("unknown"),
                                    rpc_method = rpc_method.as_ref().map(|method| method.method()).unwrap_or("unknown"),
                                    http_status = response.status().as_u16(),
                                    bitset_proof_present = response.headers().contains_key(&RPC_CAPABILITY_BITSET_PROOF_HEADER_NAME),
                                    error = %error,
                                    "internode RPC capability bitset proof rejected"
                                );
                                PeerFleetCapabilityObservation::Rejected {
                                    boot_epoch: authenticated.boot_epoch,
                                }
                            }
                        };
                        Some(PendingFleetCapabilityObservation {
                            topology_fingerprint: Arc::clone(expected_topology),
                            dispatch_seq: fleet_capability_dispatch_seq,
                            expected_topology_epoch: topology_epoch_before,
                            observation,
                        })
                    }
                    _ => None,
                };
                if let Err(error) = &response_state
                    && (response.headers().contains_key(&RPC_REPLAY_CACHE_CAPABILITY_HEADER_NAME)
                        || response
                            .headers()
                            .contains_key(&RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME)
                        || matches!(sent_state.replay.cache_capability, Some(PeerReplayCapability::Capable { .. })))
                {
                    debug!(
                        event = "internode_rpc_capability_proof_rejected",
                        component = "ecstore",
                        subsystem = "rpc_client",
                        result = "rejected",
                        audience = audience.rsplit('@').next().unwrap_or("unknown"),
                        rpc_service = rpc_method.as_ref().map(|method| method.service()).unwrap_or("unknown"),
                        rpc_method = rpc_method.as_ref().map(|method| method.method()).unwrap_or("unknown"),
                        http_status = response.status().as_u16(),
                        grpc_status = response.headers().get("grpc-status").and_then(|value| value.to_str().ok()).unwrap_or("trailers"),
                        capability_present = response.headers().contains_key(&RPC_REPLAY_CACHE_CAPABILITY_HEADER_NAME),
                        capability_proof_present = response.headers().contains_key(&RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER_NAME),
                        error = %error,
                        "internode RPC capability proof rejected"
                    )
                }
                let current_connection = connection_state.as_ref().and_then(GrpcConnectionState::snapshot);
                // A delayed or reconnected call cannot teach a different physical connection.
                let rejection = if rpc_method
                    .as_ref()
                    .is_some_and(|method| method.service() == "node_service.NodeService" && method.method() == "RenameDataBatch")
                    && explicit_batch_rejection(response.status(), response.headers())
                    && let Some(connection) = current_connection.filter(|_| current_connection == sent_state.connection)
                    && let Ok(proof) = &response_state
                {
                    Some((Arc::clone(&audience), connection, proof.boot_epoch))
                } else {
                    None
                };
                apply_peer_capabilities_response_for_connection_inner(
                    audience,
                    sent_state,
                    response_state,
                    msgpack_response,
                    fleet_capability_observation,
                    current_connection,
                    force_boot_epoch_probe,
                );
                if let Some((audience, connection, boot_epoch)) = rejection {
                    remember_rename_batch_rejection(&audience, connection, boot_epoch);
                }
            }
            rustfs_io_metrics::record_put_object_stage_duration_from(
                rustfs_io_metrics::PUT_STAGE_SET_DISK_RENAME_REMOTE_CLIENT_REPLAY_RESPONSE,
                replay_response_started,
            );
            Ok(response)
        })
    }
}

/// A batch may leave local readiness queues only while its original budget is live.
/// Cancellation and submission arbitrate once so a cancelled caller cannot send later.
#[derive(Clone, Debug)]
pub(crate) struct BatchLockRpcDeadline {
    deadline: tokio::time::Instant,
    max_acquire_wait: Duration,
    dispatch: Arc<AtomicU8>,
}

impl BatchLockRpcDeadline {
    const PENDING: u8 = 0;
    const DISPATCHED: u8 = 1;
    const CANCELLED: u8 = 2;

    pub(crate) fn new(deadline: tokio::time::Instant, max_acquire_wait: Duration) -> Self {
        Self {
            deadline,
            max_acquire_wait,
            dispatch: Arc::new(AtomicU8::new(Self::PENDING)),
        }
    }

    /// True proves that this batch cannot send payload or enter the server lock handler.
    /// Transport headers may already have left an internal channel queue.
    pub(crate) fn cancel_before_dispatch(&self) -> bool {
        match self
            .dispatch
            .compare_exchange(Self::PENDING, Self::CANCELLED, Ordering::AcqRel, Ordering::Acquire)
        {
            Ok(_) => true,
            Err(state) => state == Self::CANCELLED,
        }
    }

    pub(crate) fn was_dispatched(&self) -> bool {
        self.dispatch.load(Ordering::Acquire) == Self::DISPATCHED
    }

    fn remaining_before_dispatch(&self) -> Result<Duration, tonic::Status> {
        let remaining = self.deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining <= self.max_acquire_wait || self.dispatch.load(Ordering::Acquire) == Self::CANCELLED {
            return Err(tonic::Status::deadline_exceeded("Lock batch budget exhausted before payload dispatch"));
        }
        Ok(remaining)
    }

    fn update_timeout(&self, request: &mut tonic::Request<()>) -> Result<(), tonic::Status> {
        request.set_timeout(self.remaining_before_dispatch()?);
        Ok(())
    }

    fn mark_dispatched(&self) -> Result<(), tonic::Status> {
        self.remaining_before_dispatch()?;
        self.dispatch
            .compare_exchange(Self::PENDING, Self::DISPATCHED, Ordering::AcqRel, Ordering::Acquire)
            .map(|_| ())
            .map_err(|_| tonic::Status::deadline_exceeded("Lock batch cancelled before dispatch"))
    }

    #[cfg(test)]
    pub(super) async fn dispatch_payload_for_test(&self) -> Result<(), tonic::Status> {
        use http_body_util::BodyExt as _;
        let mut body = BatchLockDeadlineBody {
            inner: tonic::body::Body::new(http_body_util::Full::new(bytes::Bytes::from_static(b"payload"))),
            deadline: self.clone(),
            dispatched: false,
            failed: false,
        };
        match body.frame().await {
            Some(Ok(frame)) if frame.is_data() => Ok(()),
            Some(Err(error)) => Err(error),
            _ => Err(tonic::Status::internal("test lock payload did not produce a data frame")),
        }
    }
}

pub struct TonicSignatureInterceptor {
    audience: Option<Arc<str>>,
    body_digest_strict: bool,
    connection_state: Option<GrpcConnectionState>,
}

impl tonic::service::Interceptor for TonicSignatureInterceptor {
    fn call(&mut self, req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        let (mut metadata, mut extensions, message) = req.into_parts();
        {
            let method = extensions
                .get::<tonic::GrpcMethod<'_>>()
                .ok_or_else(|| tonic::Status::unauthenticated("Missing gRPC method metadata"))?;
            let audience = self
                .audience
                .as_deref()
                .ok_or_else(|| tonic::Status::unauthenticated("Missing gRPC audience"))?;
            let mut sha_buf = [0u8; 64];
            let content_sha256_len = match metadata
                .as_ref()
                .get(&RPC_CONTENT_SHA256_HEADER_NAME)
                .and_then(|value| value.to_str().ok())
            {
                Some(sha) if sha.len() <= sha_buf.len() => {
                    sha_buf[..sha.len()].copy_from_slice(sha.as_bytes());
                    Some(sha.len())
                }
                Some(_) => return Err(tonic::Status::unauthenticated("No valid auth token")),
                None => None,
            };
            // RUSTFS_COMPAT_TODO(disk-mutation-body-digest): use cache-free v2 for peers without an authenticated boot epoch. Remove after every supported peer advertises the authenticated dynamic replay-cache capability and body-digest strict mode is the default.
            // beta.11 verifies v2 body digests but stores their nonces in a fixed-size cache.
            let rolling_mutation = extensions.get::<RollingMutationBodyDigest>().is_some();
            let connection = self.connection_state.as_ref().and_then(GrpcConnectionState::snapshot);
            let peer_snapshot = PEER_REPLAY_STATES.read().snapshot(audience, connection);
            let peer_state = peer_snapshot.replay;
            let content_sha256 = if let Some(len) = content_sha256_len {
                if peer_state.cache_capability == Some(PeerReplayCapability::Revoked) {
                    return Err(tonic::Status::unauthenticated(RPC_PEER_REPLAY_CAPABILITY_CHANGED));
                }
                if rolling_mutation && !self.body_digest_strict && peer_state.boot_epoch.is_none() {
                    None
                } else {
                    std::str::from_utf8(&sha_buf[..len]).ok()
                }
            } else {
                None
            };
            append_tonic_signature_headers(metadata.as_mut(), audience, method.service(), method.method(), content_sha256)
                .map_err(|_| tonic::Status::unauthenticated("No valid auth token"))?;
            extensions.insert(peer_snapshot);
        }
        inject_trace_context_into_metadata(&mut metadata);
        inject_request_id_into_metadata(&mut metadata);
        Ok(tonic::Request::from_parts(metadata, extensions, message))
    }
}

pub fn gen_tonic_signature_interceptor() -> TonicSignatureInterceptor {
    TonicSignatureInterceptor {
        audience: None,
        body_digest_strict: internode_rpc_body_digest_strict(),
        connection_state: None,
    }
}

pub struct NoOpInterceptor;

impl tonic::service::Interceptor for NoOpInterceptor {
    fn call(&mut self, req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        Ok(req)
    }
}

pub enum TonicInterceptor {
    Signature(TonicSignatureInterceptor),
    NoOp(NoOpInterceptor),
}

impl TonicInterceptor {
    fn with_rpc_audience(mut self, addr: &str) -> std::io::Result<Self> {
        if let Self::Signature(interceptor) = &mut self {
            interceptor.audience = Some(rpc_audience_for_addr_shared(addr)?);
        }
        Ok(self)
    }

    fn with_connection_state(mut self, connection_state: Option<GrpcConnectionState>) -> Self {
        if let Self::Signature(interceptor) = &mut self {
            interceptor.connection_state = connection_state;
        }
        self
    }

    fn replay_scope_audience(&self) -> Option<Arc<str>> {
        match self {
            Self::Signature(interceptor) => interceptor.audience.clone(),
            Self::NoOp(_) => None,
        }
    }
}

impl tonic::service::Interceptor for TonicInterceptor {
    fn call(&mut self, mut req: tonic::Request<()>) -> Result<tonic::Request<()>, tonic::Status> {
        let batch_deadline = req.extensions().get::<BatchLockRpcDeadline>().cloned();
        if let Some(deadline) = &batch_deadline {
            deadline.update_timeout(&mut req)?;
        }
        let mut req = match self {
            TonicInterceptor::Signature(interceptor) => interceptor.call(req),
            TonicInterceptor::NoOp(interceptor) => interceptor.call(req),
        }?;
        if let Some(deadline) = batch_deadline {
            // Signing consumes budget, but Channel readiness only reserves a
            // queue slot. The payload body arbitrates actual dispatch later.
            deadline.update_timeout(&mut req)?;
        }
        Ok(req)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::rpc::http_auth::{
        RPC_CONTENT_SHA256_HEADER, RPC_REPLAY_CACHE_CAPABILITY_HEADER, RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER,
    };
    use opentelemetry::global;
    use opentelemetry::trace::{SpanContext, TraceContextExt, TraceFlags, TraceId, TraceState, TracerProvider as _};
    use opentelemetry_sdk::propagation::TraceContextPropagator;
    use opentelemetry_sdk::trace::SdkTracerProvider;
    use tonic::service::Interceptor;
    use tracing_opentelemetry::OpenTelemetrySpanExt;
    use tracing_subscriber::{Registry, layer::SubscriberExt};

    #[tokio::test]
    async fn connection_generation_guard_rejects_only_local_predispatch_races() {
        use http_body_util::BodyExt as _;
        use std::sync::atomic::AtomicUsize;

        #[derive(Clone)]
        struct DrainBodyService {
            calls: Arc<AtomicUsize>,
            payloads: Arc<AtomicUsize>,
        }

        impl Service<HttpRequest<tonic::body::Body>> for DrainBodyService {
            type Response = HttpResponse<tonic::body::Body>;
            type Error = tonic::Status;
            type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

            fn poll_ready(&mut self, _context: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
                Poll::Ready(Ok(()))
            }

            fn call(&mut self, request: HttpRequest<tonic::body::Body>) -> Self::Future {
                self.calls.fetch_add(1, Ordering::SeqCst);
                let payloads = Arc::clone(&self.payloads);
                Box::pin(async move {
                    let mut body = request.into_body();
                    match body.frame().await {
                        Some(Ok(frame)) if frame.is_data() => {
                            payloads.fetch_add(1, Ordering::SeqCst);
                            Ok(HttpResponse::new(tonic::body::Body::empty()))
                        }
                        Some(Err(error)) => Err(error),
                        _ => Err(tonic::Status::internal("guard test body did not produce payload data")),
                    }
                })
            }
        }

        fn request(guard: ConnectionGenerationGuard) -> HttpRequest<tonic::body::Body> {
            let mut request =
                HttpRequest::new(tonic::body::Body::new(http_body_util::Full::new(bytes::Bytes::from_static(b"payload"))));
            request.extensions_mut().insert(guard);
            request
        }

        fn has_local_generation_source(status: &tonic::Status) -> bool {
            let mut source = status.source();
            while let Some(error) = source {
                if error.downcast_ref::<StaleConnectionGenerationError>().is_some() {
                    return true;
                }
                source = error.source();
            }
            false
        }

        let state = GrpcConnectionState::new();
        let first = state.record_connected();
        let calls = Arc::new(AtomicUsize::new(0));
        let payloads = Arc::new(AtomicUsize::new(0));
        let service = DrainBodyService {
            calls: Arc::clone(&calls),
            payloads: Arc::clone(&payloads),
        };
        let mut channel = ConnectionGenerationChannel::new(service, Some(state.clone()));

        let rejected_before_call = ConnectionGenerationGuard::new(first);
        let second = state.record_connected();
        let error = channel
            .call(request(rejected_before_call.clone()))
            .await
            .expect_err("stale generation must fail before inner call");
        let status = tonic::Status::from_error(error);
        assert_eq!(status.code(), tonic::Code::Aborted);
        assert!(has_local_generation_source(&status));
        assert!(rejected_before_call.rejected_before_dispatch());
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert_eq!(payloads.load(Ordering::SeqCst), 0);
        assert!(!has_local_generation_source(&tonic::Status::aborted(status.message())));

        let rejected_before_payload = ConnectionGenerationGuard::new(second);
        let pending = channel.call(request(rejected_before_payload.clone()));
        let third = state.record_connected();
        let error = pending
            .await
            .expect_err("generation change before body poll must reject payload");
        assert_eq!(tonic::Status::from_error(error).code(), tonic::Code::Aborted);
        assert!(rejected_before_payload.rejected_before_dispatch());
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(payloads.load(Ordering::SeqCst), 0);

        let dispatched = ConnectionGenerationGuard::new(third);
        channel
            .call(request(dispatched.clone()))
            .await
            .expect("matching generation dispatches payload");
        assert!(!dispatched.rejected_before_dispatch());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(payloads.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn delete_recovery_channel_uses_its_scoped_deadline() {
        use bytes::Bytes;
        use http_body_util::StreamBody;
        use hyper::{body::Frame, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use rustfs_protos::proto_gen::node_service::{RecoverDeleteTransactionRequest, RecoverDeleteTransactionResponse};
        use tonic_prost::prost::Message;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind recovery peer");
        let addr = format!("http://{}", listener.local_addr().expect("peer address"));
        let server = tokio::spawn(async move {
            loop {
                let (stream, _) = listener.accept().await.expect("accept recovery connection");
                tokio::spawn(async move {
                    let service = service_fn(|_request: HttpRequest<hyper::body::Incoming>| async {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                        let payload = RecoverDeleteTransactionResponse {
                            success: true,
                            protocol_version: 1,
                            result: Bytes::new(),
                            error: None,
                        }
                        .encode_to_vec();
                        let mut data = vec![0];
                        data.extend_from_slice(&u32::try_from(payload.len()).expect("small response").to_be_bytes());
                        data.extend_from_slice(&payload);
                        let mut trailers = http::HeaderMap::new();
                        trailers.insert("grpc-status", "0".parse().expect("status"));
                        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
                            vec![Ok(Frame::data(data.into())), Ok(Frame::trailers(trailers))];
                        let mut response = HttpResponse::new(StreamBody::new(futures::stream::iter(frames)));
                        response
                            .headers_mut()
                            .insert("content-type", "application/grpc".parse().expect("content type"));
                        Ok::<_, std::convert::Infallible>(response)
                    });
                    let _ = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                        .serve_connection(TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let request = || RecoverDeleteTransactionRequest {
            disk: "disk".into(),
            volume: "bucket".into(),
            protocol_version: 1,
            operation: Bytes::new(),
        };
        // Seed an existing short-lived control channel to reproduce the inherited deadline.
        let control = tonic::transport::Endpoint::from_shared(addr.clone())
            .expect("test endpoint")
            .timeout(std::time::Duration::from_millis(50))
            .connect()
            .await
            .expect("control connect");
        rustfs_common::cache_connection(addr.clone(), control).await;
        let mut foreground = node_service_time_out_client(&addr, TonicInterceptor::NoOp(NoOpInterceptor))
            .await
            .expect("control client");
        let error = foreground
            .recover_delete_transaction(request())
            .await
            .expect_err("short control deadline");
        assert!(matches!(error.code(), tonic::Code::Cancelled | tonic::Code::DeadlineExceeded));
        // The 2-second test override bypasses the production range parser, which rejects 2.
        let mut recovery = node_service_delete_recovery_client(
            &addr,
            TonicInterceptor::NoOp(NoOpInterceptor),
            std::time::Duration::from_secs(2),
        )
        .await
        .expect("scoped recovery client");
        assert!(
            recovery
                .recover_delete_transaction(request())
                .await
                .expect("scoped deadline must survive control deadline")
                .into_inner()
                .success
        );
        server.abort();
        rustfs_protos::evict_failed_connection(&addr).await;
    }

    #[tokio::test]
    async fn rpc_client_factories_do_not_reuse_https_channels_without_tls_generation() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve local address");
        let addr = format!("https://{}", listener.local_addr().expect("local address"));
        drop(listener);
        for factory in 0..4 {
            let placeholder = tonic::transport::Endpoint::from_static("http://127.0.0.1:1").connect_lazy();
            runtime_sources::cache_test_node_channel(addr.clone(), placeholder).await;
            let interceptor = TonicInterceptor::NoOp(NoOpInterceptor);
            let _result = match factory {
                0 => scanner_control_time_out_client(&addr, interceptor)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                1 => heal_control_time_out_client(&addr, interceptor)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                2 => tier_mutation_control_time_out_client(&addr, interceptor)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
                _ => node_service_time_out_client(&addr, interceptor)
                    .await
                    .map(|_| ())
                    .map_err(|e| e.to_string()),
            };
            assert!(
                !runtime_sources::test_node_channel_is_cached(&addr).await,
                "factory {factory} must evict an unbound HTTPS cache entry before attempting a fresh dial"
            );
        }
    }

    #[derive(Clone)]
    struct EpochProofService {
        audience: String,
        include_capability: bool,
        seen_headers: std::sync::Arc<Mutex<Vec<http::HeaderMap>>>,
    }

    impl Service<HttpRequest<()>> for EpochProofService {
        type Response = HttpResponse<()>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: HttpRequest<()>) -> Self::Future {
            self.seen_headers
                .lock()
                .expect("test header capture lock must not be poisoned")
                .push(request.headers().clone());
            let challenge = tonic_boot_epoch_challenge(request.headers())
                .expect("client challenge must be syntactically valid")
                .expect("authenticated client request must carry a boot epoch challenge");
            let msgpack_capability_requested = tonic_msgpack_manifest_capability_requested(request.headers());
            let mut response = HttpResponse::new(());
            let mut headers = tonic_boot_epoch_response_headers_with_msgpack_capability(
                &self.audience,
                challenge,
                self.include_capability && msgpack_capability_requested,
            )
            .expect("test server must be able to sign an epoch proof");
            if !self.include_capability {
                headers.remove(RPC_REPLAY_CACHE_CAPABILITY_HEADER);
                headers.remove(RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER);
            }
            response.headers_mut().extend(headers);
            std::future::ready(Ok(response))
        }
    }

    #[derive(Clone)]
    struct MissingProofService;

    impl Service<HttpRequest<()>> for MissingProofService {
        type Response = HttpResponse<()>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, _request: HttpRequest<()>) -> Self::Future {
            std::future::ready(Ok(HttpResponse::new(())))
        }
    }

    fn ensure_test_rpc_secret() {
        runtime_sources::ensure_test_rpc_secret();
    }

    fn test_request() -> tonic::Request<()> {
        test_request_for("Ping")
    }

    #[test]
    fn batch_dispatch_and_cancellation_have_one_winner() {
        for _ in 0..100 {
            let deadline = BatchLockRpcDeadline::new(tokio::time::Instant::now() + Duration::from_secs(1), Duration::ZERO);
            let other = deadline.clone();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let other_barrier = barrier.clone();
            let submit = std::thread::spawn(move || {
                other_barrier.wait();
                other.mark_dispatched().is_ok()
            });
            barrier.wait();
            let cancelled = deadline.cancel_before_dispatch();
            let submitted = submit.join().expect("submission thread");
            assert_ne!(cancelled, submitted);
            assert_eq!(deadline.was_dispatched(), submitted);
            assert!(deadline.mark_dispatched().is_err());
        }
    }

    #[test]
    fn batch_interceptor_rejects_exhausted_wait_reserve_before_submission() {
        let deadline =
            BatchLockRpcDeadline::new(tokio::time::Instant::now() + Duration::from_millis(20), Duration::from_millis(30));
        let mut request = tonic::Request::new(());
        request.extensions_mut().insert(deadline.clone());
        let status = TonicInterceptor::NoOp(NoOpInterceptor)
            .call(request)
            .expect_err("insufficient wait reserve");
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
        assert!(!deadline.was_dispatched());
        assert!(deadline.cancel_before_dispatch());
    }

    #[test]
    fn batch_interceptor_rejects_cancelled_ready_request_and_accepts_live_budget() {
        let deadline = BatchLockRpcDeadline::new(tokio::time::Instant::now() + Duration::from_secs(2), Duration::from_millis(1));
        let mut request = tonic::Request::new(());
        request.extensions_mut().insert(deadline.clone());
        assert!(deadline.cancel_before_dispatch());
        assert!(TonicInterceptor::NoOp(NoOpInterceptor).call(request).is_err());
        assert!(!deadline.was_dispatched());

        let deadline = BatchLockRpcDeadline::new(tokio::time::Instant::now() + Duration::from_secs(2), Duration::from_millis(1));
        let mut request = tonic::Request::new(());
        request.extensions_mut().insert(deadline.clone());
        let request = TonicInterceptor::NoOp(NoOpInterceptor).call(request).expect("live budget");
        assert!(!deadline.was_dispatched(), "interceptor completion does not bypass the transport queue");
        assert!(request.metadata().contains_key("grpc-timeout"));
        assert!(deadline.cancel_before_dispatch());
    }

    #[tokio::test(start_paused = true)]
    async fn batch_body_rejects_payload_after_channel_queue_deadline() {
        let deadline = BatchLockRpcDeadline::new(tokio::time::Instant::now() + Duration::from_millis(20), Duration::ZERO);
        tokio::time::advance(Duration::from_millis(21)).await;
        let error = deadline
            .dispatch_payload_for_test()
            .await
            .expect_err("queued payload expired");
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!(!deadline.was_dispatched());
        assert!(deadline.cancel_before_dispatch());
    }

    #[tokio::test(start_paused = true)]
    async fn batch_body_rejects_payload_when_encoding_crosses_deadline_in_one_poll() {
        use http_body_util::BodyExt as _;
        struct SlowEncodingBody {
            deadline: tokio::time::Instant,
        }
        impl http_body::Body for SlowEncodingBody {
            type Data = bytes::Bytes;
            type Error = tonic::Status;

            fn poll_frame(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
            ) -> Poll<Option<Result<http_body::Frame<Self::Data>, Self::Error>>> {
                // Model codec work that begins before the deadline but blocks
                // this single poll until the original budget has expired.
                tokio::time::resume();
                std::thread::sleep(
                    self.deadline.saturating_duration_since(tokio::time::Instant::now()) + Duration::from_millis(1),
                );
                Poll::Ready(Some(Ok(http_body::Frame::data(bytes::Bytes::from_static(b"encoded payload")))))
            }
        }
        let expires = tokio::time::Instant::now() + Duration::from_millis(20);
        let deadline = BatchLockRpcDeadline::new(expires, Duration::ZERO);
        let mut body = BatchLockDeadlineBody {
            inner: tonic::body::Body::new(SlowEncodingBody { deadline: expires }),
            deadline: deadline.clone(),
            dispatched: false,
            failed: false,
        };
        let error = body
            .frame()
            .await
            .expect("first frame result")
            .expect_err("late encoded payload");
        assert_eq!(error.code(), tonic::Code::DeadlineExceeded);
        assert!(!deadline.was_dispatched());
        assert!(deadline.cancel_before_dispatch());
        assert!(body.frame().await.is_none(), "failed body must not expose a later frame");
    }

    #[tokio::test(start_paused = true)]
    async fn batch_body_keeps_cleanup_responsibility_after_first_payload() {
        use http_body_util::BodyExt as _;
        let deadline = BatchLockRpcDeadline::new(tokio::time::Instant::now() + Duration::from_millis(20), Duration::ZERO);
        let frames = futures::stream::iter([
            Ok::<_, tonic::Status>(http_body::Frame::data(bytes::Bytes::from_static(b"first"))),
            Ok(http_body::Frame::data(bytes::Bytes::from_static(b"last"))),
        ]);
        let mut body = BatchLockDeadlineBody {
            inner: tonic::body::Body::new(http_body_util::StreamBody::new(frames)),
            deadline: deadline.clone(),
            dispatched: false,
            failed: false,
        };
        assert!(body.frame().await.expect("first frame").expect("live payload").is_data());
        assert!(deadline.was_dispatched());
        assert!(!deadline.cancel_before_dispatch());
        tokio::time::advance(Duration::from_millis(21)).await;
        assert!(body.frame().await.expect("last frame").expect("late drain").is_data());
        assert!(body.frame().await.is_none());
        assert!(!deadline.cancel_before_dispatch(), "a sent payload requires late cleanup ownership");
    }

    fn test_request_for(method: &'static str) -> tonic::Request<()> {
        let mut request = tonic::Request::new(());
        request
            .extensions_mut()
            .insert(tonic::GrpcMethod::new("node_service.NodeService", method));
        request
    }

    fn test_interceptor() -> TonicSignatureInterceptor {
        test_interceptor_for("node-a:9000", false)
    }

    fn test_interceptor_for(audience: &str, body_digest_strict: bool) -> TonicSignatureInterceptor {
        TonicSignatureInterceptor {
            audience: Some(Arc::from(audience)),
            body_digest_strict,
            connection_state: None,
        }
    }

    fn clear_peer_capability(audience: &str) {
        let mut states = PEER_REPLAY_STATES.write();
        states.replay.remove(audience);
        states.msgpack_by_channel.remove(audience);
        states.rename_batch_rejections.remove(audience);
        states.fleet_capability_by_peer.remove(audience);
        if let Ok(normalized) = normalize_tonic_rpc_audience(audience) {
            states.fleet_capability_by_peer.remove(&normalized);
        }
    }

    fn set_peer_capability(audience: &str, state: PeerReplayState) {
        PEER_REPLAY_STATES.write().replay.insert(audience.to_string(), state);
    }

    fn rolling_mutation_request(method: &'static str) -> tonic::Request<()> {
        let mut request = tonic::Request::new(rustfs_protos::proto_gen::node_service::GenerallyLockRequest {
            args: "canonical mutation request".to_string(),
        });
        request
            .extensions_mut()
            .insert(tonic::GrpcMethod::new("node_service.NodeService", method));
        crate::cluster::rpc::set_tonic_rolling_mutation_body_digest(&mut request).expect("test mutation digest must be attached");
        request.map(|_| ())
    }

    fn replay_scope_request(audience: &str, method: &'static str) -> HttpRequest<()> {
        let mut request = HttpRequest::builder()
            .uri(format!("/node_service.NodeService/{method}"))
            .body(())
            .expect("test RPC request must build");
        request.headers_mut().extend(
            gen_tonic_signature_headers(audience, "node_service.NodeService", method, None).expect("v2 test headers must mint"),
        );
        request
            .extensions_mut()
            .insert(PeerReplayStateSnapshot::untracked(peer_replay_state(audience)));
        request
    }

    fn authenticated_peer_response(boot_epoch: Uuid, dynamic_replay_cache: bool) -> AuthenticatedPeerReplayCapabilities {
        AuthenticatedPeerReplayCapabilities {
            boot_epoch,
            dynamic_replay_cache,
        }
    }

    fn authenticated_msgpack_response(boot_epoch: Uuid, msgpack_compat_manifest: bool) -> AuthenticatedPeerMsgpackCapabilities {
        AuthenticatedPeerMsgpackCapabilities {
            boot_epoch,
            msgpack_compat_manifest,
        }
    }

    fn with_trace_parent<F>(trace_id_hex: &str, f: F)
    where
        F: FnOnce(),
    {
        global::set_text_map_propagator(TraceContextPropagator::new());

        let provider = SdkTracerProvider::builder().build();
        let tracer = provider.tracer("rpc-client-tests");
        let subscriber = Registry::default().with(tracing_opentelemetry::layer().with_tracer(tracer));

        tracing::subscriber::with_default(subscriber, || {
            let span = tracing::info_span!("rpc-client-test-span");
            let trace_id = TraceId::from_hex(trace_id_hex).expect("trace id should be valid hex");
            let span_id = opentelemetry::trace::SpanId::from_hex("0102030405060708").expect("span id should be valid hex");
            let parent = SpanContext::new(trace_id, span_id, TraceFlags::SAMPLED, true, TraceState::default());
            span.set_parent(opentelemetry::Context::new().with_remote_span_context(parent))
                .expect("failed to set parent context");
            let _guard = span.enter();

            f();
        });
        let _ = provider.shutdown();
    }

    #[test]
    fn network_like_disk_error_uses_typed_status_code() {
        // Transport-level Unavailable statuses justify retry/eviction.
        assert!(is_network_like_disk_error(&DiskError::from(tonic::Status::unavailable(
            "storage layer is not initialized"
        ))));
        // Application statuses from a live peer must not look network-like,
        // even when their message contains transport-sounding words.
        assert!(!is_network_like_disk_error(&DiskError::from(tonic::Status::internal(
            "failed to heal bucket \"unavailable-logs\""
        ))));
        assert!(!is_network_like_disk_error(&DiskError::from(tonic::Status::unauthenticated(
            "No valid auth token"
        ))));
        // A slow peer that blew the per-RPC deadline is still answering.
        assert!(!is_network_like_disk_error(&DiskError::from(tonic::Status::cancelled("Timeout expired"))));
    }

    #[test]
    fn embedded_tonic_status_is_recovered_across_error_conversions() {
        // DiskError and StorageError share one wrapper, so a status keeps its
        // typed classification whichever error it was converted into first.
        let from_storage: DiskErrorType = crate::error::Error::from(tonic::Status::unavailable("peer gone"))
            .narrow_to_disk()
            .expect("status-derived Io errors narrow through the bridge");
        let DiskError::Io(io_err) = &from_storage else {
            panic!("status-derived disk error should stay an Io error");
        };
        assert_eq!(embedded_tonic_status(io_err).map(|status| status.code()), Some(tonic::Code::Unavailable));

        let from_disk = crate::error::Error::from(DiskError::from(tonic::Status::unavailable("peer gone")));
        let crate::error::Error::Io(io_err) = &from_disk else {
            panic!("status-derived storage error should stay an Io error");
        };
        assert_eq!(embedded_tonic_status(io_err).map(|status| status.code()), Some(tonic::Code::Unavailable));
    }

    #[test]
    fn network_like_disk_error_ignores_transport_words_in_application_statuses() {
        // Same contract as the peer client: a status the peer answered with
        // is not a transport failure, so it must not drive a reconnect even
        // when its message describes one.
        assert!(!is_network_like_disk_error(&DiskError::from(tonic::Status::internal(
            "connection refused while dialing downstream backend"
        ))));
        assert!(!is_network_like_disk_error(&DiskError::from(tonic::Status::unauthenticated(
            "connection reset while validating token"
        ))));
    }

    #[test]
    fn network_like_disk_error_requires_anchored_unavailable_needle() {
        // Regression: a bare "unavailable" needle used to match application
        // text such as a bucket name.
        assert!(!is_network_like_disk_error(&DiskError::other("bucket \"unavailable-logs\" not found")));
        // Anchored renderings of a flattened Unavailable status still match.
        assert!(is_network_like_disk_error(&DiskError::other(
            "code: 'The service is currently unavailable', message: \"peer gone\""
        )));
        assert!(is_network_like_disk_error(&DiskError::other(
            "status: Unavailable, message: \"peer gone\""
        )));
        assert!(is_network_like_disk_error(&DiskError::other("connection refused")));
        assert!(!is_network_like_disk_error(&DiskError::FileNotFound));
    }

    #[test]
    fn network_like_disk_error_keeps_typed_client_failures_classified() {
        assert!(is_network_like_disk_error(&DiskError::RemoteClientUnavailable(
            "transport error: connection refused".to_string()
        )));
        assert!(!is_network_like_disk_error(&DiskError::RemoteClientUnavailable(
            "invalid client credentials".to_string()
        )));
    }

    #[test]
    fn test_signature_interceptor_keeps_auth_headers() {
        ensure_test_rpc_secret();
        let mut interceptor = test_interceptor();
        let req = test_request();

        let req = interceptor.call(req).expect("interceptor call should succeed");

        assert!(req.metadata().contains_key("x-rustfs-signature"));
        assert!(req.metadata().contains_key("x-rustfs-timestamp"));
        assert!(req.metadata().contains_key("x-rustfs-rpc-signature-v2"));
        assert!(req.metadata().contains_key("x-rustfs-rpc-nonce"));
        assert!(
            crate::cluster::rpc::verify_tonic_rpc_signature(
                "node-a:9000",
                "/node_service.NodeService/Ping",
                req.metadata().as_ref(),
            )
            .is_ok(),
            "interceptor signature should bind the configured peer audience and generated method"
        );
    }

    #[test]
    fn unknown_peer_mutations_use_cache_free_unsigned_v2() {
        ensure_test_rpc_secret();
        let audience = "legacy-body-digest-client-test:9000";
        clear_peer_capability(audience);
        let mut interceptor = test_interceptor_for(audience, false);
        for method in ["Lock", "WriteAll"] {
            let request = interceptor
                .call(rolling_mutation_request(method))
                .expect("interceptor call should succeed");

            assert_eq!(
                request
                    .metadata()
                    .get("x-rustfs-content-sha256")
                    .and_then(|value| value.to_str().ok()),
                Some("UNSIGNED-PAYLOAD")
            );
            assert_eq!(
                request
                    .metadata()
                    .get("x-rustfs-rpc-nonce")
                    .and_then(|value| value.to_str().ok()),
                Some("unsigned")
            );
            assert!(
                crate::cluster::rpc::verify_tonic_rpc_signature(
                    audience,
                    &format!("/node_service.NodeService/{method}"),
                    request.metadata().as_ref(),
                )
                .is_ok(),
                "the cache-free request must retain valid audience- and method-bound v2 authentication"
            );
        }
    }

    #[test]
    fn unknown_peer_exact_body_contract_remains_body_bound() {
        ensure_test_rpc_secret();
        let audience = "exact-body-contract-client-test:9000";
        clear_peer_capability(audience);
        let mut interceptor = test_interceptor_for(audience, false);
        let mut request = test_request_for("ScannerActivity");
        crate::cluster::rpc::set_tonic_canonical_body_digest(&mut request, b"exact scanner activity body")
            .expect("test exact body digest must be attached");
        let expected_digest = request
            .metadata()
            .get("x-rustfs-content-sha256")
            .and_then(|value| value.to_str().ok())
            .expect("test request must carry its digest")
            .to_string();

        let request = interceptor.call(request).expect("interceptor call should succeed");

        assert_eq!(
            request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some(expected_digest.as_str())
        );
        assert!(
            crate::cluster::rpc::verify_tonic_rpc_signature(
                audience,
                "/node_service.NodeService/ScannerActivity",
                request.metadata().as_ref(),
            )
            .is_ok()
        );
    }

    #[test]
    fn unknown_peer_iam_mutation_helper_remains_body_bound() {
        ensure_test_rpc_secret();
        let audience = "exact-iam-mutation-client-test:9000";
        clear_peer_capability(audience);
        let mut interceptor = test_interceptor_for(audience, false);
        let mut request = tonic::Request::new(rustfs_protos::proto_gen::node_service::DeleteUserRequest {
            access_key: "target-access-key".to_string(),
        });
        request
            .extensions_mut()
            .insert(tonic::GrpcMethod::new("node_service.NodeService", "DeleteUser"));
        crate::cluster::rpc::set_tonic_mutation_body_digest(&mut request).expect("test IAM mutation digest must be attached");
        let request = request.map(|_| ());
        let expected_digest = request
            .metadata()
            .get("x-rustfs-content-sha256")
            .and_then(|value| value.to_str().ok())
            .expect("test IAM mutation must carry its digest")
            .to_string();

        let request = interceptor.call(request).expect("interceptor call should succeed");

        assert_eq!(
            request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some(expected_digest.as_str())
        );
        assert!(
            crate::cluster::rpc::verify_tonic_rpc_signature(
                audience,
                "/node_service.NodeService/DeleteUser",
                request.metadata().as_ref(),
            )
            .is_ok(),
            "IAM mutations must remain body-bound before capability discovery"
        );
    }

    #[test]
    fn authenticated_replay_cache_capability_enables_body_binding() {
        ensure_test_rpc_secret();
        let audience = "body-digest-capable-client-test:9000";
        clear_peer_capability(audience);
        let seen_headers = std::sync::Arc::new(Mutex::new(Vec::new()));
        let service = EpochProofService {
            audience: audience.to_string(),
            include_capability: true,
            seen_headers,
        };
        let mut channel = ReplayScopeChannel::new(service, Some(audience.to_string()), None);
        futures::executor::block_on(channel.call(replay_scope_request(audience, "Ping")))
            .expect("authenticated capability probe must complete");

        let mut interceptor = test_interceptor_for(audience, false);
        let request = rolling_mutation_request("Lock");
        let expected_digest = request
            .metadata()
            .get("x-rustfs-content-sha256")
            .and_then(|value| value.to_str().ok())
            .expect("test mutation must carry its digest")
            .to_string();

        let request = interceptor.call(request).expect("interceptor call should succeed");

        assert_eq!(
            request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some(expected_digest.as_str())
        );
        let nonce = request
            .metadata()
            .get("x-rustfs-rpc-nonce")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Uuid::parse_str(value).ok())
            .expect("capable peer body-bound mutation must carry a UUID nonce");
        assert!(!nonce.is_nil());
        assert!(
            crate::cluster::rpc::verify_tonic_rpc_signature(
                audience,
                "/node_service.NodeService/Lock",
                request.metadata().as_ref(),
            )
            .is_ok(),
            "the body-bound request must retain valid audience- and method-bound v2 authentication"
        );
        clear_peer_capability(audience);
    }

    #[test]
    fn invalid_capability_proof_does_not_enable_body_binding() {
        ensure_test_rpc_secret();
        let audience = "invalid-capability-client-test:9000";
        clear_peer_capability(audience);
        let service = EpochProofService {
            audience: "wrong-capability-audience:9000".to_string(),
            include_capability: true,
            seen_headers: std::sync::Arc::new(Mutex::new(Vec::new())),
        };
        let mut channel = ReplayScopeChannel::new(service, Some(audience.to_string()), None);
        futures::executor::block_on(channel.call(replay_scope_request(audience, "Ping")))
            .expect("invalid capability response must still complete");

        let mut interceptor = test_interceptor_for(audience, false);
        let request = interceptor
            .call(rolling_mutation_request("Lock"))
            .expect("legacy-compatible mutation must still be signed");

        assert_eq!(
            request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some("UNSIGNED-PAYLOAD")
        );
    }

    #[test]
    fn legacy_boot_proof_keeps_mutations_body_bound_and_enables_non_ping_v3() {
        ensure_test_rpc_secret();
        let audience = "legacy-boot-proof-client-test:9000";
        clear_peer_capability(audience);
        let seen_headers = std::sync::Arc::new(Mutex::new(Vec::new()));
        let service = EpochProofService {
            audience: audience.to_string(),
            include_capability: false,
            seen_headers: seen_headers.clone(),
        };
        let mut channel = ReplayScopeChannel::new(service, Some(audience.to_string()), None);
        futures::executor::block_on(channel.call(replay_scope_request(audience, "Ping")))
            .expect("legacy boot proof response must complete");

        let state = peer_replay_state(audience);
        assert!(state.boot_epoch.is_some(), "authenticated legacy proof must enable replay-scoped v3");
        assert_eq!(state.cache_capability, None);
        assert_eq!(
            state.msgpack_capability,
            state.boot_epoch.map(|boot_epoch| PeerMsgpackCapability::Unsupported {
                boot_epoch,
                connection_generation: 0,
            })
        );

        let mut interceptor = test_interceptor_for(audience, false);
        let request = rolling_mutation_request("Lock");
        let expected_digest = request
            .metadata()
            .get("x-rustfs-content-sha256")
            .and_then(|value| value.to_str().ok())
            .expect("test mutation must carry its digest")
            .to_string();
        let request = interceptor.call(request).expect("legacy-compatible mutation must be signed");
        assert_eq!(
            request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some(expected_digest.as_str())
        );
        let (metadata, extensions, body) = request.into_parts();
        let mut request = HttpRequest::new(body);
        *request.uri_mut() = "/node_service.NodeService/Lock".parse().expect("test RPC URI must parse");
        *request.headers_mut() = metadata.into_headers();
        *request.extensions_mut() = extensions;
        futures::executor::block_on(channel.call(request)).expect("legacy strict-compatible lock request must complete");

        let headers = seen_headers.lock().expect("test header capture lock must not be poisoned");
        assert!(
            headers[1].contains_key(RPC_REPLAY_SCOPE_VERSION_HEADER),
            "authenticated legacy boot proof must enable v3 on a non-Ping request"
        );
        assert!(
            !headers[1].contains_key(RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER),
            "an unsupported capability bound to the current epoch must not be probed per request"
        );
    }

    #[test]
    fn reordered_capability_responses_cannot_undo_newer_state() {
        let audience = "reordered-capability-client-test:9000";
        let epoch_one = Uuid::new_v4();
        let epoch_two = Uuid::new_v4();
        clear_peer_capability(audience);

        let unknown = PeerReplayState::default();
        apply_peer_replay_response(audience.to_string(), unknown, Ok(authenticated_peer_response(epoch_one, true)));
        apply_peer_replay_response(audience.to_string(), unknown, Err(std::io::Error::other("delayed legacy response")));
        let epoch_one_state = PeerReplayState {
            boot_epoch: Some(epoch_one),
            cache_capability: Some(PeerReplayCapability::Capable { boot_epoch: epoch_one }),
            msgpack_capability: None,
        };
        assert_eq!(peer_replay_state(audience), epoch_one_state);

        apply_peer_replay_response(audience.to_string(), epoch_one_state, Err(std::io::Error::other("rollback response")));
        apply_peer_replay_response(audience.to_string(), epoch_one_state, Ok(authenticated_peer_response(epoch_one, true)));
        assert_eq!(
            peer_replay_state(audience),
            PeerReplayState {
                boot_epoch: Some(epoch_one),
                cache_capability: Some(PeerReplayCapability::Revoked),
                msgpack_capability: None,
            }
        );

        let revoked = peer_replay_state(audience);
        apply_peer_replay_response(audience.to_string(), revoked, Ok(authenticated_peer_response(epoch_two, true)));
        apply_peer_replay_response(audience.to_string(), epoch_one_state, Ok(authenticated_peer_response(epoch_one, true)));
        assert_eq!(
            peer_replay_state(audience),
            PeerReplayState {
                boot_epoch: Some(epoch_two),
                cache_capability: Some(PeerReplayCapability::Capable { boot_epoch: epoch_two }),
                msgpack_capability: None,
            }
        );
        clear_peer_capability(audience);
    }

    #[test]
    fn forced_probe_keeps_newer_authenticated_peer_state() {
        ensure_test_rpc_secret();
        let audience = "forced-boot-proof-client-test:9000";
        clear_peer_capability(audience);
        let initial_epoch = Uuid::new_v4();
        apply_peer_replay_response(
            audience.to_string(),
            PeerReplayState::default(),
            Ok(authenticated_peer_response(initial_epoch, true)),
        );
        let service = EpochProofService {
            audience: audience.to_string(),
            include_capability: true,
            seen_headers: std::sync::Arc::new(Mutex::new(Vec::new())),
        };
        let mut channel = ReplayScopeChannel::new(service, Some(audience.to_string()), None);
        let mut request = replay_scope_request(audience, "Ping");
        request.extensions_mut().insert(ForceBootEpochProbe);
        futures::executor::block_on(channel.call(request)).expect("forced probe must learn the authenticated peer epoch");
        let before = peer_replay_state(audience);
        assert!(before.boot_epoch.is_some_and(|epoch| epoch != initial_epoch));

        let mut request = replay_scope_request(audience, "Ping");
        request.extensions_mut().insert(ForceBootEpochProbe);
        let pending_response = channel.call(request);
        let newer_epoch = Uuid::new_v4();
        apply_peer_replay_response(audience.to_string(), before, Ok(authenticated_peer_response(newer_epoch, true)));
        let newer_state = peer_replay_state(audience);
        assert_eq!(newer_state.boot_epoch, Some(newer_epoch));
        futures::executor::block_on(pending_response).expect("in-flight probe must still return its transport response");
        assert_eq!(peer_replay_state(audience), newer_state);
        clear_peer_capability(audience);
    }

    #[test]
    fn stale_capability_response_cannot_cross_a_new_boot_epoch() {
        let audience = "cross-epoch-capability-client-test:9000";
        let epoch_one = Uuid::new_v4();
        let epoch_two = Uuid::new_v4();
        let epoch_three = Uuid::new_v4();
        clear_peer_capability(audience);

        let revoked_epoch_one = PeerReplayState {
            boot_epoch: Some(epoch_one),
            cache_capability: Some(PeerReplayCapability::Revoked),
            msgpack_capability: None,
        };
        PEER_REPLAY_STATES
            .write()
            .replay
            .insert(audience.to_string(), revoked_epoch_one);

        apply_peer_replay_response(
            audience.to_string(),
            revoked_epoch_one,
            Ok(authenticated_peer_response(epoch_three, false)),
        );
        apply_peer_replay_response(audience.to_string(), revoked_epoch_one, Ok(authenticated_peer_response(epoch_two, true)));

        assert_eq!(
            peer_replay_state(audience),
            PeerReplayState {
                boot_epoch: Some(epoch_three),
                cache_capability: Some(PeerReplayCapability::Revoked),
                msgpack_capability: None,
            },
            "a stale dynamic-cache proof must not cross a newer authenticated boot epoch"
        );
        clear_peer_capability(audience);
    }

    #[test]
    fn msgpack_capability_is_epoch_bound_and_reordered_responses_cannot_restore_it() {
        let audience = "msgpack-capability-epoch-test:9000";
        let epoch_one = Uuid::new_v4();
        let epoch_two = Uuid::new_v4();
        clear_peer_capability(audience);

        let unknown = PeerReplayState::default();
        apply_peer_capabilities_response(
            audience.to_string(),
            unknown,
            Ok(authenticated_peer_response(epoch_one, true)),
            Some(Ok(authenticated_msgpack_response(epoch_one, true))),
        );
        let epoch_one_state = peer_replay_state(audience);
        assert_eq!(
            epoch_one_state.msgpack_capability,
            Some(PeerMsgpackCapability::Capable {
                boot_epoch: epoch_one,
                connection_generation: 0,
            })
        );
        assert!(!should_request_msgpack_capability(PeerReplayStateSnapshot::untracked(epoch_one_state)));

        apply_peer_capabilities_response(
            audience.to_string(),
            epoch_one_state,
            Ok(authenticated_peer_response(epoch_two, true)),
            None,
        );
        let needs_epoch_two_probe = peer_replay_state(audience);
        assert_eq!(needs_epoch_two_probe.boot_epoch, Some(epoch_two));
        assert_eq!(
            needs_epoch_two_probe.msgpack_capability,
            Some(PeerMsgpackCapability::Capable {
                boot_epoch: epoch_one,
                connection_generation: 0,
            })
        );
        assert!(
            should_request_msgpack_capability(PeerReplayStateSnapshot::untracked(needs_epoch_two_probe)),
            "a new boot epoch must require a fresh capability proof"
        );

        apply_peer_capabilities_response(
            audience.to_string(),
            needs_epoch_two_probe,
            Ok(authenticated_peer_response(epoch_two, true)),
            Some(Ok(authenticated_msgpack_response(epoch_two, false))),
        );
        let epoch_two_state = peer_replay_state(audience);
        assert_eq!(
            epoch_two_state.msgpack_capability,
            Some(PeerMsgpackCapability::Unsupported {
                boot_epoch: epoch_two,
                connection_generation: 0,
            })
        );
        assert!(!should_request_msgpack_capability(PeerReplayStateSnapshot::untracked(epoch_two_state)));

        apply_peer_capabilities_response(
            audience.to_string(),
            epoch_one_state,
            Ok(authenticated_peer_response(epoch_one, true)),
            Some(Ok(authenticated_msgpack_response(epoch_one, true))),
        );
        assert_eq!(
            peer_replay_state(audience),
            epoch_two_state,
            "a delayed capability proof must not cross a newer boot epoch"
        );
        clear_peer_capability(audience);
    }

    #[test]
    fn invalid_msgpack_capability_proof_remains_retryable_without_enabling_send_policy() {
        let audience = "msgpack-capability-retry-test:9000";
        let boot_epoch = Uuid::new_v4();
        clear_peer_capability(audience);

        let unknown = PeerReplayState::default();
        apply_peer_capabilities_response(
            audience.to_string(),
            unknown,
            Ok(authenticated_peer_response(boot_epoch, true)),
            Some(Err(std::io::Error::other("forged msgpack capability proof"))),
        );
        let revoked = peer_replay_state(audience);
        assert_eq!(
            revoked.msgpack_capability,
            Some(PeerMsgpackCapability::Revoked {
                connection_generation: 0,
            })
        );
        assert!(should_request_msgpack_capability(PeerReplayStateSnapshot::untracked(revoked)));

        apply_peer_capabilities_response(
            audience.to_string(),
            revoked,
            Ok(authenticated_peer_response(boot_epoch, true)),
            Some(Ok(authenticated_msgpack_response(boot_epoch, true))),
        );
        let recovered = peer_replay_state(audience);
        assert_eq!(
            recovered.msgpack_capability,
            Some(PeerMsgpackCapability::Capable {
                boot_epoch,
                connection_generation: 0,
            })
        );
        assert!(!should_request_msgpack_capability(PeerReplayStateSnapshot::untracked(recovered)));
        clear_peer_capability(audience);
    }

    #[test]
    fn msgpack_capability_is_scoped_to_channel_and_physical_connection_generation() {
        let audience = "msgpack-connection-generation-test:9000";
        let boot_epoch = Uuid::new_v4();
        let control_one = GrpcConnectionSnapshot {
            channel_id: 11,
            generation: 101,
        };
        let bulk = GrpcConnectionSnapshot {
            channel_id: 12,
            generation: 102,
        };
        clear_peer_capability(audience);

        let control_unknown = PEER_REPLAY_STATES.read().snapshot(audience, Some(control_one));
        apply_peer_capabilities_response_for_connection(
            audience.to_string(),
            control_unknown,
            Ok(authenticated_peer_response(boot_epoch, true)),
            Some(Ok(authenticated_msgpack_response(boot_epoch, true))),
            Some(control_one),
        );
        let (control_capable, bulk_unknown) = {
            let states = PEER_REPLAY_STATES.read();
            (states.snapshot(audience, Some(control_one)), states.snapshot(audience, Some(bulk)))
        };
        assert!(!should_request_msgpack_capability(control_capable));
        assert!(should_request_msgpack_capability(bulk_unknown));

        apply_peer_capabilities_response_for_connection(
            audience.to_string(),
            bulk_unknown,
            Ok(authenticated_peer_response(boot_epoch, true)),
            Some(Ok(authenticated_msgpack_response(boot_epoch, false))),
            Some(bulk),
        );
        let (control_still_capable, bulk_unsupported) = {
            let states = PEER_REPLAY_STATES.read();
            (states.snapshot(audience, Some(control_one)), states.snapshot(audience, Some(bulk)))
        };
        assert!(!should_request_msgpack_capability(control_still_capable));
        assert!(!should_request_msgpack_capability(bulk_unsupported));

        let control_two = GrpcConnectionSnapshot {
            channel_id: control_one.channel_id,
            generation: 103,
        };
        let reconnected = PEER_REPLAY_STATES.read().snapshot(audience, Some(control_two));
        assert!(should_request_msgpack_capability(reconnected));
        apply_peer_capabilities_response_for_connection(
            audience.to_string(),
            reconnected,
            Ok(authenticated_peer_response(boot_epoch, true)),
            Some(Ok(authenticated_msgpack_response(boot_epoch, true))),
            Some(control_two),
        );
        apply_peer_capabilities_response_for_connection(
            audience.to_string(),
            control_capable,
            Ok(authenticated_peer_response(boot_epoch, true)),
            Some(Ok(authenticated_msgpack_response(boot_epoch, true))),
            Some(control_two),
        );
        let current = PEER_REPLAY_STATES.read().snapshot(audience, Some(control_two));
        assert_eq!(
            current.msgpack_capability,
            Some(PeerMsgpackCapability::Capable {
                boot_epoch,
                connection_generation: control_two.generation,
            })
        );
        assert!(!should_request_msgpack_capability(current));
        clear_peer_capability(audience);
    }

    #[test]
    fn msgpack_send_policy_requires_exact_capability_and_retries_only_local_rejection() {
        let audience = "msgpack-send-policy-test:9000";
        let boot_epoch = Uuid::new_v4();
        let connection = GrpcConnectionSnapshot {
            channel_id: 21,
            generation: 201,
        };
        clear_peer_capability(audience);
        let unknown = PEER_REPLAY_STATES.read().snapshot(audience, Some(connection));
        apply_peer_capabilities_response_for_connection(
            audience.to_string(),
            unknown,
            Ok(authenticated_peer_response(boot_epoch, true)),
            Some(Ok(authenticated_msgpack_response(boot_epoch, true))),
            Some(connection),
        );

        let mut peer_policy = prepare_msgpack_send_policy_with_gates(Some(audience), Some(connection), false, true);
        assert!(peer_policy.omit_eligible_json());
        let mut request = tonic::Request::new(());
        peer_policy.guard_request(&mut request);
        assert!(request.extensions().get::<ConnectionGenerationGuard>().is_some());
        let MsgpackSendMode::PeerCapable { guard } = &peer_policy.mode else {
            panic!("proved peer must use guarded msgpack-only policy");
        };
        let guard = guard.clone();
        {
            let mut states = PEER_REPLAY_STATES.write();
            states.set_msgpack_capability(
                audience,
                Some(connection),
                PeerMsgpackCapability::Revoked {
                    connection_generation: connection.generation,
                },
            );
        }
        let revoked = PEER_REPLAY_STATES.read().snapshot(audience, Some(connection));
        validate_peer_capability_guard(&guard, revoked);
        assert!(peer_policy.retry_dual_write_after_local_rejection());
        assert!(!peer_policy.omit_eligible_json());
        assert!(!peer_policy.retry_dual_write_after_local_rejection());

        let replacement = GrpcConnectionSnapshot {
            channel_id: connection.channel_id,
            generation: connection.generation + 1,
        };
        let unknown_policy = prepare_msgpack_send_policy_with_gates(Some(audience), Some(replacement), false, true);
        assert!(!unknown_policy.omit_eligible_json());
        let manual_policy = prepare_msgpack_send_policy_with_gates(None, None, true, false);
        assert!(manual_policy.omit_eligible_json());
        let disabled_policy = prepare_msgpack_send_policy_with_gates(Some(audience), Some(connection), false, false);
        assert!(!disabled_policy.omit_eligible_json());
        clear_peer_capability(audience);
    }

    /// Run one send-policy decision under a fresh recorder and return its `(decision, reason)` labels.
    fn recorded_send_decision<T>(decide: impl FnOnce() -> T) -> (T, Vec<(String, String)>) {
        use metrics_util::debugging::{DebugValue, DebuggingRecorder};

        let recorder = DebuggingRecorder::new();
        let snapshots = recorder.snapshotter();
        let value = metrics::with_local_recorder(&recorder, decide);
        let decisions = snapshots
            .snapshot()
            .into_vec()
            .into_iter()
            .filter(|(key, _, _, value)| {
                key.key().name() == "rustfs_system_network_internode_msgpack_send_decisions_total"
                    && matches!(value, DebugValue::Counter(1))
            })
            .map(|(key, _, _, _)| {
                let label = |name: &str| {
                    key.key()
                        .labels()
                        .find(|label| label.key() == name)
                        .map(|label| label.value().to_owned())
                        .unwrap_or_default()
                };
                (label("decision"), label("reason"))
            })
            .collect();
        (value, decisions)
    }

    fn decision(decision: &str, reason: &str) -> Vec<(String, String)> {
        vec![(decision.to_owned(), reason.to_owned())]
    }

    #[test]
    fn inline_object_data_requires_opt_in_and_a_current_peer_proof() {
        for switch in [None, Some("true"), Some("false")] {
            let enabled = switch == Some("true");
            temp_env::with_vars(
                [
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, None::<&str>),
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None),
                    (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY, None),
                    (rustfs_config::ENV_INTERNODE_RPC_INLINE_DATA_BINARY, switch),
                ],
                || {
                    rustfs_protos::reset_internode_rpc_msgpack_only_cache();
                    let audience = "msgpack-inline-payload-test:9000";
                    let boot_epoch = Uuid::new_v4();
                    let connection = GrpcConnectionSnapshot {
                        channel_id: 31,
                        generation: 301,
                    };
                    let prove = |capable: bool| {
                        clear_peer_capability(audience);
                        let unknown = PEER_REPLAY_STATES.read().snapshot(audience, Some(connection));
                        apply_peer_capabilities_response_for_connection(
                            audience.to_string(),
                            unknown,
                            Ok(authenticated_peer_response(boot_epoch, true)),
                            Some(Ok(authenticated_msgpack_response(boot_epoch, capable))),
                            Some(connection),
                        );
                    };
                    let inline = |connection| {
                        recorded_send_decision(|| {
                            prepare_msgpack_send_policy(Some(audience), connection, MsgpackPayload::InlineObjectData)
                        })
                    };
                    // With the switch off an inline rename is decided exactly like metadata.
                    let fallback = |reason| {
                        if enabled {
                            decision("dual_write", reason)
                        } else {
                            decision("dual_write", "not_requested")
                        }
                    };

                    clear_peer_capability(audience);
                    let (policy, recorded) = inline(Some(connection));
                    assert!(!policy.omit_eligible_json(), "an unproven peer keeps JSON");
                    assert_eq!(recorded, fallback("peer_unknown"));

                    prove(false);
                    let (policy, recorded) = inline(Some(connection));
                    assert!(!policy.omit_eligible_json(), "a peer without the manifest keeps JSON");
                    assert_eq!(recorded, fallback("peer_unknown"));

                    prove(true);
                    let (mut policy, recorded) = inline(Some(connection));
                    assert_eq!(
                        policy.omit_eligible_json(),
                        enabled,
                        "omitting JSON requires opt-in even with a current proof"
                    );
                    let mut request = tonic::Request::new(());
                    policy.guard_request(&mut request);
                    let guard = request.extensions().get::<ConnectionGenerationGuard>().cloned();
                    if enabled {
                        assert_eq!(recorded, decision("msgpack_only", "peer_capable"));
                        let guard = guard.expect("the omission stays bound to the proven connection generation");
                        // The proof is revoked between the decision and dispatch: the guard rejects
                        // the request locally and the one retry rebuilds it as a dual write.
                        PEER_REPLAY_STATES.write().set_msgpack_capability(
                            audience,
                            Some(connection),
                            PeerMsgpackCapability::Revoked {
                                connection_generation: connection.generation,
                            },
                        );
                        let revoked = PEER_REPLAY_STATES.read().snapshot(audience, Some(connection));
                        validate_peer_capability_guard(&guard, revoked);
                        let (retried, recorded) = recorded_send_decision(|| policy.retry_dual_write_after_local_rejection());
                        assert!(retried, "a locally rejected inline send retries once");
                        assert!(!policy.omit_eligible_json(), "the retry carries JSON");
                        assert_eq!(recorded, decision("dual_write", "peer_revoked"));
                        assert!(!policy.retry_dual_write_after_local_rejection(), "only one retry");
                    } else {
                        assert_eq!(recorded, decision("dual_write", "not_requested"));
                        assert!(guard.is_none(), "a dual write carries no generation guard");
                        assert!(!policy.retry_dual_write_after_local_rejection());
                        PEER_REPLAY_STATES.write().set_msgpack_capability(
                            audience,
                            Some(connection),
                            PeerMsgpackCapability::Revoked {
                                connection_generation: connection.generation,
                            },
                        );
                    }

                    // A revoked proof on the current connection keeps JSON for later inline renames.
                    let (policy, recorded) = inline(Some(connection));
                    assert!(!policy.omit_eligible_json(), "a revoked peer keeps JSON");
                    assert_eq!(recorded, fallback("peer_revoked"));

                    prove(true);
                    let replacement = GrpcConnectionSnapshot {
                        channel_id: connection.channel_id,
                        generation: connection.generation + 1,
                    };
                    let (policy, recorded) = inline(Some(replacement));
                    assert!(!policy.omit_eligible_json(), "a reconnect needs a fresh proof");
                    assert_eq!(recorded, fallback("peer_unknown"));
                    let (policy, recorded) = inline(None);
                    assert!(!policy.omit_eligible_json(), "an untracked connection keeps JSON");
                    assert_eq!(recorded, fallback("peer_unknown"));
                    let (policy, recorded) = recorded_send_decision(|| {
                        prepare_msgpack_send_policy(Some(audience), Some(connection), MsgpackPayload::Metadata)
                    });
                    assert!(
                        !policy.omit_eligible_json(),
                        "metadata-only requests keep JSON until the operator requests msgpack-only"
                    );
                    assert_eq!(recorded, decision("dual_write", "not_requested"));

                    clear_peer_capability(audience);
                    rustfs_protos::reset_internode_rpc_msgpack_only_cache();
                },
            );
        }
    }

    #[test]
    fn inline_data_switch_off_keeps_the_operator_peer_capability_mode() {
        temp_env::with_vars(
            [
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_ONLY_FLEET_CONFIRMED, None),
                (rustfs_config::ENV_INTERNODE_RPC_MSGPACK_PEER_CAPABILITY, Some("true")),
                (rustfs_config::ENV_INTERNODE_RPC_INLINE_DATA_BINARY, Some("false")),
            ],
            || {
                rustfs_protos::reset_internode_rpc_msgpack_only_cache();
                let audience = "msgpack-inline-operator-test:9000";
                let boot_epoch = Uuid::new_v4();
                let connection = GrpcConnectionSnapshot {
                    channel_id: 41,
                    generation: 401,
                };
                clear_peer_capability(audience);
                let unknown = PEER_REPLAY_STATES.read().snapshot(audience, Some(connection));
                apply_peer_capabilities_response_for_connection(
                    audience.to_string(),
                    unknown,
                    Ok(authenticated_peer_response(boot_epoch, true)),
                    Some(Ok(authenticated_msgpack_response(boot_epoch, true))),
                    Some(connection),
                );
                for payload in [MsgpackPayload::InlineObjectData, MsgpackPayload::Metadata] {
                    let (policy, recorded) =
                        recorded_send_decision(|| prepare_msgpack_send_policy(Some(audience), Some(connection), payload));
                    assert!(policy.omit_eligible_json(), "{payload:?} follows the operator's per-peer mode");
                    assert_eq!(recorded, decision("msgpack_only", "peer_capable"));
                }
                clear_peer_capability(audience);
                rustfs_protos::reset_internode_rpc_msgpack_only_cache();
            },
        );
    }

    #[test]
    fn rename_batch_rejection_table_remains_bounded_during_peer_churn() {
        let mut states = PeerReplayRegistry::default();
        let epoch = Uuid::new_v4();
        let mut last = String::new();
        for index in 0..=RENAME_BATCH_REJECTION_CAPACITY {
            let audience = format!("rename-churn-{index}:9000");
            let connection = GrpcConnectionState::new().record_connected();
            states.replay.insert(
                audience.clone(),
                PeerReplayState {
                    boot_epoch: Some(epoch),
                    ..Default::default()
                },
            );
            states.remember_rename_batch_rejection(&audience, connection, epoch);
            last = audience;
        }
        assert_eq!(states.rename_batch_rejections.len(), RENAME_BATCH_REJECTION_CAPACITY);
        assert!(states.rename_batch_rejections.contains_key(&last));
    }

    #[test]
    fn rename_batch_rejection_agrees_with_tonics_initial_status() {
        let mut headers = http::HeaderMap::new();
        headers.insert("grpc-status", http::HeaderValue::from_static("12"));
        assert!(explicit_batch_rejection(http::StatusCode::OK, &headers));
        assert!(!explicit_batch_rejection(http::StatusCode::NOT_FOUND, &headers));
        headers.insert("grpc-message", http::HeaderValue::from_static("%FF"));
        assert!(!explicit_batch_rejection(http::StatusCode::OK, &headers));
        headers.clear();
        headers.insert("grpc-status", http::HeaderValue::from_static("14"));
        assert!(!explicit_batch_rejection(http::StatusCode::OK, &headers));
    }

    #[test]
    fn rename_batch_rejection_follows_the_physical_connection_and_boot_epoch() {
        let audience = "rename-batch-rejection-generation-test:9000";
        clear_peer_capability(audience);
        let epoch = Uuid::new_v4();
        let state = GrpcConnectionState::new();
        let first = state.record_connected();
        set_peer_capability(
            audience,
            PeerReplayState {
                boot_epoch: Some(epoch),
                ..Default::default()
            },
        );
        remember_rename_batch_rejection(audience, first, epoch);
        assert!(rename_batch_unsupported(audience, first));

        let second = state.record_connected();
        assert!(!rename_batch_unsupported(audience, second));
        remember_rename_batch_rejection(audience, second, epoch);
        remember_rename_batch_rejection(audience, first, epoch);
        assert!(
            rename_batch_unsupported(audience, second),
            "a late response cannot replace the latest generation"
        );
        assert!(!rename_batch_unsupported(audience, first));

        set_peer_capability(
            audience,
            PeerReplayState {
                boot_epoch: Some(epoch),
                cache_capability: Some(PeerReplayCapability::Revoked),
                ..Default::default()
            },
        );
        assert!(
            !rename_batch_unsupported(audience, second),
            "a revoked proof cannot suppress a fresh probe"
        );

        let restarted_epoch = Uuid::new_v4();
        set_peer_capability(
            audience,
            PeerReplayState {
                boot_epoch: Some(restarted_epoch),
                ..Default::default()
            },
        );
        remember_rename_batch_rejection(audience, second, epoch);
        assert!(
            !rename_batch_unsupported(audience, second),
            "a superseded boot epoch cannot suppress a fresh probe"
        );
        clear_peer_capability(audience);
    }

    #[test]
    fn clear_peer_replay_state_for_addr_removes_normalized_audience() {
        let audience = "clear-peer-replay-state-test:9000";
        let boot_epoch = Uuid::new_v4();
        set_peer_capability(
            audience,
            PeerReplayState {
                boot_epoch: Some(boot_epoch),
                cache_capability: Some(PeerReplayCapability::Capable { boot_epoch }),
                msgpack_capability: None,
            },
        );

        clear_peer_replay_state_for_addr("http://clear-peer-replay-state-test:9000").expect("peer URI should clear replay state");

        assert_eq!(peer_replay_state(audience), PeerReplayState::default());
    }

    #[test]
    fn interceptor_snapshot_prevents_delayed_legacy_response_from_revoking_capability() {
        ensure_test_rpc_secret();
        let audience = "capability-snapshot-client-test:9000";
        clear_peer_capability(audience);
        let boot_epoch = Uuid::new_v4();
        let mut interceptor = test_interceptor_for(audience, false);
        let request = interceptor
            .call(rolling_mutation_request("Lock"))
            .expect("legacy-compatible request must pass the interceptor");
        assert_eq!(
            request
                .extensions()
                .get::<PeerReplayStateSnapshot>()
                .map(|snapshot| snapshot.replay),
            Some(PeerReplayState::default()),
            "interceptor must preserve its unknown-state admission snapshot"
        );

        let capable_state = PeerReplayState {
            boot_epoch: Some(boot_epoch),
            cache_capability: Some(PeerReplayCapability::Capable { boot_epoch }),
            msgpack_capability: None,
        };
        PEER_REPLAY_STATES.write().replay.insert(audience.to_string(), capable_state);
        let (metadata, extensions, body) = request.into_parts();
        let mut request = HttpRequest::new(body);
        *request.uri_mut() = "/node_service.NodeService/Lock".parse().expect("test RPC URI must parse");
        *request.headers_mut() = metadata.into_headers();
        *request.extensions_mut() = extensions;
        let mut channel = ReplayScopeChannel::new(MissingProofService, Some(audience.to_string()), None);

        futures::executor::block_on(channel.call(request)).expect("in-flight request response must complete");

        assert_eq!(peer_replay_state(audience), capable_state);
        clear_peer_capability(audience);
    }

    #[test]
    fn strict_mode_keeps_unknown_peer_mutations_body_bound() {
        ensure_test_rpc_secret();
        let audience = "strict-body-digest-client-test:9000";
        clear_peer_capability(audience);
        let mut interceptor = test_interceptor_for(audience, true);
        let request = rolling_mutation_request("WriteAll");
        let expected_digest = request
            .metadata()
            .get("x-rustfs-content-sha256")
            .and_then(|value| value.to_str().ok())
            .expect("test mutation must carry its digest")
            .to_string();

        let request = interceptor.call(request).expect("interceptor call should succeed");

        assert_eq!(
            request
                .metadata()
                .get("x-rustfs-content-sha256")
                .and_then(|value| value.to_str().ok()),
            Some(expected_digest.as_str())
        );
        let nonce = request
            .metadata()
            .get("x-rustfs-rpc-nonce")
            .and_then(|value| value.to_str().ok())
            .and_then(|value| Uuid::parse_str(value).ok())
            .expect("strict body-bound mutation must carry a UUID nonce");
        assert!(!nonce.is_nil());
        assert!(
            crate::cluster::rpc::verify_tonic_rpc_signature(
                audience,
                "/node_service.NodeService/WriteAll",
                request.metadata().as_ref(),
            )
            .is_ok()
        );
    }

    #[test]
    fn missing_capability_after_pin_fails_closed() {
        ensure_test_rpc_secret();
        let audience = "revoked-capability-client-test:9000";
        let boot_epoch = Uuid::new_v4();
        PEER_REPLAY_STATES.write().replay.insert(
            audience.to_string(),
            PeerReplayState {
                boot_epoch: Some(boot_epoch),
                cache_capability: Some(PeerReplayCapability::Capable { boot_epoch }),
                msgpack_capability: None,
            },
        );
        let mut channel = ReplayScopeChannel::new(MissingProofService, Some(audience.to_string()), None);
        futures::executor::block_on(channel.call(replay_scope_request(audience, "Ping")))
            .expect("legacy response must complete before capability rejection");

        let mut interceptor = test_interceptor_for(audience, false);
        let error = interceptor
            .call(rolling_mutation_request("Lock"))
            .expect_err("a peer that loses its pinned capability must fail closed");

        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert_eq!(error.message(), RPC_PEER_REPLAY_CAPABILITY_CHANGED);
        clear_peer_capability(audience);
    }

    #[test]
    fn authenticated_legacy_rollback_unpins_capability_and_rejects_same_epoch_strip() {
        ensure_test_rpc_secret();
        let audience = "legacy-rollback-capability-client-test:9000";
        let main_epoch = Uuid::new_v4();
        let v107_epoch = Uuid::new_v4();
        let capable = PeerReplayState {
            boot_epoch: Some(main_epoch),
            cache_capability: Some(PeerReplayCapability::Capable { boot_epoch: main_epoch }),
            msgpack_capability: None,
        };
        set_peer_capability(audience, capable);

        // Stripping capability header under the SAME boot_epoch must fail closed -> Revoked.
        apply_peer_replay_response(audience.to_string(), capable, Ok(authenticated_peer_response(main_epoch, false)));
        assert_eq!(peer_replay_state(audience).cache_capability, Some(PeerReplayCapability::Revoked));

        // Reset to Capable and simulate authenticated rolling rollback to v1.0.7 (fresh boot_epoch).
        set_peer_capability(audience, capable);
        apply_peer_replay_response(audience.to_string(), capable, Ok(authenticated_peer_response(v107_epoch, false)));
        assert_eq!(
            peer_replay_state(audience),
            PeerReplayState {
                boot_epoch: Some(v107_epoch),
                cache_capability: None,
                msgpack_capability: None,
            }
        );
        let mut interceptor = test_interceptor_for(audience, false);
        interceptor
            .call(rolling_mutation_request("Lock"))
            .expect("authenticated rolling rollback to v1.0.7 must permit lock RPCs");
        clear_peer_capability(audience);
    }

    #[tokio::test]
    async fn revoked_replay_refresh_backs_off_after_a_failed_probe() {
        let addr = "http://127.0.0.1:1";
        let audience = super::rpc_audience_for_addr_shared(addr).expect("closed-port probe audience");
        clear_peer_capability(&audience);
        super::clear_replay_capability_refresh_gate(&audience);
        set_peer_capability(
            &audience,
            PeerReplayState {
                boot_epoch: Some(Uuid::new_v4()),
                cache_capability: Some(PeerReplayCapability::Revoked),
                msgpack_capability: None,
            },
        );

        super::refresh_revoked_peer_replay_capability(addr).await;
        assert!(
            super::peer_replay_cache_revoked(&audience),
            "a refused probe must not restore a revoked capability"
        );
        let started = std::time::Instant::now();
        super::refresh_revoked_peer_replay_capability(addr).await;
        let second = started.elapsed();

        clear_peer_capability(&audience);
        super::clear_replay_capability_refresh_gate(&audience);
        assert!(
            second < std::time::Duration::from_millis(400),
            "a failed probe must suppress the next refresh, took {second:?}"
        );
    }

    #[tokio::test]
    async fn tier_reload_recovers_only_with_authenticated_replay_capability() {
        use super::super::peer_rest_client::{PeerRestClient, TierConfigReloadOutcome};
        use bytes::Bytes;
        use http_body_util::StreamBody;
        use hyper::{body::Frame, service::service_fn};
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use rustfs_protos::proto_gen::node_service::{LoadTransitionTierConfigResponse, PingResponse};
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        };
        use tonic_prost::prost::Message;

        ensure_test_rpc_secret();
        let server_epoch = crate::cluster::rpc::http_auth::tonic_rpc_boot_epoch();
        for (proof, restarted) in [
            ("valid", false),
            ("valid", true),
            ("missing", false),
            ("missing", true),
            ("invalid", false),
            ("invalid", true),
            ("rejected", false),
            ("rejected", true),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind test peer");
            let address = listener.local_addr().expect("test peer address");
            let audience = address.to_string();
            let client = PeerRestClient::new(
                rustfs_utils::XHost {
                    name: "127.0.0.1".to_string(),
                    port: address.port(),
                    is_port_set: true,
                },
                format!("http://{address}"),
            );
            let old_epoch = if restarted { Uuid::new_v4() } else { server_epoch };
            let pinned = PeerReplayState {
                boot_epoch: Some(old_epoch),
                cache_capability: Some(PeerReplayCapability::Capable { boot_epoch: old_epoch }),
                msgpack_capability: None,
            };
            set_peer_capability(&audience, pinned);
            apply_peer_replay_response(audience.clone(), pinned, Err(std::io::Error::other("startup response omitted proof")));
            let pings = Arc::new(AtomicUsize::new(0));
            let reloads = Arc::new(AtomicUsize::new(0));
            let server_audience = audience.clone();
            let server_pings = pings.clone();
            let server_reloads = reloads.clone();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.expect("accept test client");
                let service = service_fn(move |request: HttpRequest<hyper::body::Incoming>| {
                    let audience = server_audience.clone();
                    let pings = server_pings.clone();
                    let reloads = server_reloads.clone();
                    async move {
                        let authentication = crate::cluster::rpc::verify_tonic_rpc_signature_with_bootstrap(
                            &audience,
                            request.uri().path(),
                            request.headers(),
                            request.uri().path() == "/node_service.NodeService/Ping",
                        );
                        let stale_epoch = authentication
                            .as_ref()
                            .is_err_and(|error| error.to_string() == "RPC boot epoch is stale");
                        assert!(
                            authentication.is_ok() || stale_epoch,
                            "requests must retain valid signatures: {authentication:?}"
                        );
                        let challenge = tonic_boot_epoch_challenge(request.headers())
                            .expect("valid challenge")
                            .expect("challenge present");
                        let payload = match request.uri().path() {
                            "/node_service.NodeService/Ping" => {
                                pings.fetch_add(1, Ordering::SeqCst);
                                PingResponse {
                                    version: 1,
                                    body: Bytes::new(),
                                }
                                .encode_to_vec()
                            }
                            "/node_service.NodeService/LoadTransitionTierConfig" => {
                                reloads.fetch_add(1, Ordering::SeqCst);
                                assert!(
                                    request.headers().contains_key(RPC_CONTENT_SHA256_HEADER),
                                    "recovery must not downgrade body binding"
                                );
                                LoadTransitionTierConfigResponse {
                                    success: true,
                                    error_info: None,
                                    error_code: None,
                                }
                                .encode_to_vec()
                            }
                            path => panic!("unexpected test RPC: {path}"),
                        };
                        let mut data = vec![0];
                        data.extend_from_slice(&u32::try_from(payload.len()).expect("small test protobuf").to_be_bytes());
                        data.extend_from_slice(&payload);
                        let mut trailers = http::HeaderMap::new();
                        trailers.insert(
                            "grpc-status",
                            if proof == "rejected" {
                                "16"
                            } else if stale_epoch {
                                "14"
                            } else {
                                "0"
                            }
                            .parse()
                            .expect("status header"),
                        );
                        if proof == "rejected" {
                            trailers.insert("grpc-message", "invalid credentials".parse().expect("message header"));
                        }
                        let frames: Vec<Result<Frame<Bytes>, std::convert::Infallible>> =
                            vec![Ok(Frame::data(Bytes::from(data))), Ok(Frame::trailers(trailers))];
                        let mut response = HttpResponse::new(StreamBody::new(futures::stream::iter(frames)));
                        response
                            .headers_mut()
                            .insert("content-type", "application/grpc".parse().expect("content type"));
                        if matches!(proof, "valid" | "invalid") {
                            let mut headers =
                                tonic_boot_epoch_response_headers(&audience, challenge).expect("sign response proof");
                            if proof == "invalid" {
                                headers.insert(
                                    RPC_REPLAY_CACHE_CAPABILITY_PROOF_HEADER,
                                    "forged".parse().expect("forged proof header"),
                                );
                            }
                            response.headers_mut().extend(headers);
                        }
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
                hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(TokioIo::new(stream), service)
                    .await
                    .expect("serve test peer");
            });

            let first =
                tokio::time::timeout(std::time::Duration::from_secs(10), client.load_transition_tier_config_once_outcome())
                    .await
                    .expect("recovery attempt must finish");
            if proof == "valid" {
                assert!(
                    matches!(first, TierConfigReloadOutcome::Success),
                    "an authenticated capability proof must admit the same reload"
                );
                assert_eq!(reloads.load(Ordering::SeqCst), 1);
                assert_eq!(pings.load(Ordering::SeqCst), 1, "one signed probe precedes the mutation");
                assert_eq!(peer_replay_state(&audience).boot_epoch, Some(server_epoch));
                assert!(matches!(
                    peer_replay_state(&audience).cache_capability,
                    Some(PeerReplayCapability::Capable { .. })
                ));
            } else if proof == "rejected" {
                assert_eq!(reloads.load(Ordering::SeqCst), 0, "rejected credentials must not admit a mutation");
                assert!(pings.load(Ordering::SeqCst) >= 1, "revoked capability must probe before failing");
                assert!(
                    matches!(first, TierConfigReloadOutcome::Terminal(_)),
                    "invalid credentials must stay terminal"
                );
                assert_eq!(peer_replay_state(&audience).cache_capability, Some(PeerReplayCapability::Revoked));
            } else {
                assert_eq!(reloads.load(Ordering::SeqCst), 0, "unverified proof must not admit a mutation");
                assert!(
                    pings.load(Ordering::SeqCst) >= 1,
                    "revoked capability must trigger a signed read-only probe"
                );
                assert!(
                    matches!(
                        first,
                        TierConfigReloadOutcome::TransientReconnect(_) | TierConfigReloadOutcome::TransientRetrySameChannel(_)
                    ),
                    "a probe that does not restore capability must stay retryable"
                );
                let second =
                    tokio::time::timeout(std::time::Duration::from_secs(10), client.load_transition_tier_config_once_outcome())
                        .await
                        .expect("second reload attempt must finish");
                assert!(matches!(
                    second,
                    TierConfigReloadOutcome::TransientReconnect(_) | TierConfigReloadOutcome::TransientRetrySameChannel(_)
                ));
                assert_eq!(reloads.load(Ordering::SeqCst), 0, "unverified proof must not admit a mutation");
                assert_eq!(peer_replay_state(&audience).cache_capability, Some(PeerReplayCapability::Revoked));
            }
            server.abort();
            let _ = server.await;
            clear_peer_capability(&audience);
        }
    }

    #[test]
    fn test_signature_interceptor_binds_audience_from_peer_uri() {
        let interceptor = TonicInterceptor::Signature(gen_tonic_signature_interceptor())
            .with_rpc_audience("http://node-a:9000")
            .expect("peer URI should provide an audience");
        let TonicInterceptor::Signature(interceptor) = interceptor else {
            panic!("signature interceptor variant should be preserved");
        };

        assert_eq!(interceptor.audience.as_deref(), Some("node-a:9000"));
    }

    #[test]
    fn replay_scope_channel_unregistered_read_stream_does_not_revoke_mutations() {
        ensure_test_rpc_secret();
        let audience = "unregistered-stream:9000";
        clear_peer_capability(audience);
        let epoch = Uuid::new_v4();
        apply_peer_replay_response(
            audience.to_owned(),
            peer_replay_state(audience),
            Ok(authenticated_peer_response(epoch, true)),
        );
        let service = tower::service_fn(|_: HttpRequest<()>| async {
            Ok::<_, std::convert::Infallible>(
                HttpResponse::builder()
                    .header("grpc-status", "12")
                    .body(())
                    .expect("no route"),
            )
        });
        let mut channel = ReplayScopeChannel::new(service, Some(audience.to_string()), None);
        for _ in 0..2 {
            let mut request = replay_scope_request(audience, "Ping");
            *request.uri_mut() = rustfs_protos::READ_STREAM_PATH.parse().expect("stream URI");
            *request.headers_mut() =
                gen_tonic_signature_headers(audience, "node_service.ReadVersionService", "ReadVersionStream", None)
                    .expect("signed stream");
            futures::executor::block_on(channel.call(request)).expect("unimplemented");
            assert!(matches!(
                peer_replay_state(audience).cache_capability,
                Some(PeerReplayCapability::Capable { .. })
            ));
        }
        futures::executor::block_on(channel.call(replay_scope_request(audience, "Ping"))).expect("missing proof");
        assert!(matches!(
            peer_replay_state(audience).cache_capability,
            Some(PeerReplayCapability::Revoked)
        ));
        clear_peer_capability(audience);
    }

    #[test]
    fn replay_scope_channel_uses_epoch_proof_before_sending_v3() {
        ensure_test_rpc_secret();
        let audience = "replay-scope-client-test:9000";
        clear_peer_capability(audience);
        let seen_headers = std::sync::Arc::new(Mutex::new(Vec::new()));
        let service = EpochProofService {
            audience: audience.to_string(),
            include_capability: true,
            seen_headers: seen_headers.clone(),
        };
        let connection_state = GrpcConnectionState::new();
        let first_connection = connection_state.record_connected();
        let mut channel = ReplayScopeChannel::new(service, Some(audience.to_string()), Some(connection_state.clone()));
        let make_request = || {
            let mut request = replay_scope_request(audience, "Ping");
            let snapshot = PEER_REPLAY_STATES.read().snapshot(audience, connection_state.snapshot());
            request.extensions_mut().insert(snapshot);
            request
        };

        futures::executor::block_on(channel.call(make_request())).expect("first request must complete");
        futures::executor::block_on(channel.call(make_request())).expect("second request must complete");
        let second_connection = connection_state.record_connected();
        futures::executor::block_on(channel.call(make_request())).expect("reconnected request must complete");

        let headers = seen_headers.lock().expect("test header capture lock must not be poisoned");
        assert_eq!(headers.len(), 3);
        assert!(headers[0].contains_key(RPC_BOOT_EPOCH_CHALLENGE_HEADER));
        assert!(
            headers[0].contains_key(RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER),
            "the first authenticated request must probe an unknown peer capability"
        );
        assert!(
            !headers[0].contains_key(RPC_REPLAY_SCOPE_VERSION_HEADER),
            "the first request must remain v2-compatible until the peer proves its epoch"
        );
        assert!(
            headers[1].contains_key(RPC_REPLAY_SCOPE_VERSION_HEADER),
            "the second request must carry the replay-scoped v3 signature"
        );
        assert!(
            !headers[1].contains_key(RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER),
            "a capability proved for the current boot epoch must not be probed per request"
        );
        assert!(
            headers[2].contains_key(RPC_MSGPACK_MANIFEST_CAPABILITY_REQUEST_HEADER),
            "a transparent reconnect must request a proof for its new physical generation"
        );
        assert_eq!(first_connection.channel_id, second_connection.channel_id);
        assert_ne!(first_connection.generation, second_connection.generation);
        let state = PEER_REPLAY_STATES.read().snapshot(audience, Some(second_connection));
        assert_eq!(
            state.msgpack_capability,
            state.replay.boot_epoch.map(|boot_epoch| PeerMsgpackCapability::Capable {
                boot_epoch,
                connection_generation: second_connection.generation,
            })
        );
        clear_peer_capability(audience);
    }

    #[test]
    fn test_signature_interceptor_requires_generated_method_metadata() {
        ensure_test_rpc_secret();
        let mut interceptor = test_interceptor();
        let error = interceptor
            .call(tonic::Request::new(()))
            .expect_err("requests without an exact generated method must fail closed");

        assert_eq!(error.code(), tonic::Code::Unauthenticated);
        assert_eq!(error.message(), "Missing gRPC method metadata");
    }

    #[test]
    fn test_signature_interceptor_may_inject_request_id() {
        ensure_test_rpc_secret();
        let mut interceptor = test_interceptor();
        let req = test_request();

        let span = tracing::info_span!("grpc-rpc-test-span");
        let _guard = span.enter();
        let req = interceptor.call(req).expect("interceptor call should succeed");

        if let Some(v) = req.metadata().get("x-request-id") {
            assert!(!v.as_encoded_bytes().is_empty());
        }
    }

    #[test]
    fn test_signature_interceptor_injects_traceparent_metadata() {
        ensure_test_rpc_secret();
        let mut interceptor = test_interceptor();
        let req = test_request();

        with_trace_parent("4bf92f3577b34da6a3ce929d0e0e4736", || {
            let req = interceptor.call(req).expect("interceptor call should succeed");
            let traceparent = req
                .metadata()
                .get("traceparent")
                .and_then(|v| v.to_str().ok())
                .expect("traceparent metadata should be injected");
            assert!(traceparent.starts_with("00-4bf92f3577b34da6a3ce929d0e0e4736-"));
        });
    }

    #[tokio::test]
    async fn authenticated_first_boot_proof_promotes_new_epoch_and_reclaims_stale_inbound_guard() {
        use rustfs_lock::{GlobalLockManager, LocalClient, LockClient, LockRequest, LockType, ObjectKey};

        let audience = format!("auth-first-boot-lock-promote-{}:9000", Uuid::new_v4());
        let old_epoch = Uuid::new_v4();
        let new_epoch = Uuid::new_v4();
        clear_peer_capability(&audience);

        let local_client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let key = ObjectKey::new("bucket", "auth-boot-promote-key");
        let (reclaimed_init, _) =
            rustfs_lock::client::local::observe_inbound_owner_incarnation_and_reclaim(&audience, old_epoch, Some(1000)).await;
        assert_eq!(reclaimed_init, 0);

        let old_req = LockRequest::new(key.clone(), LockType::Exclusive, &audience)
            .with_owner_incarnation(old_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(local_client.acquire_lock(&old_req).await.expect("old grant").success);

        // Unverified inbound observation of new_epoch must not retire old_epoch.
        let (reclaimed_unverified, retired_unverified) =
            rustfs_lock::client::local::observe_inbound_owner_incarnation_and_reclaim(&audience, new_epoch, Some(1005)).await;
        assert_eq!(reclaimed_unverified, 0);
        assert!(retired_unverified.is_empty());
        assert!(!rustfs_lock::client::local::is_local_owner_incarnation_retired(&audience, old_epoch));

        // Authenticated boot-epoch proof promotes new_epoch, synchronously retires old_epoch,
        // and synchronously reclaims old_epoch's orphaned guard before returning.
        apply_peer_replay_response(
            audience.clone(),
            PeerReplayState::default(),
            Ok(authenticated_peer_response(new_epoch, true)),
        );
        assert!(
            rustfs_lock::client::local::is_local_owner_incarnation_retired(&audience, old_epoch),
            "authenticated boot proof must synchronously retire previous active incarnation"
        );
        assert!(
            local_client
                .check_status(&old_req.lock_id)
                .await
                .expect("check old status")
                .is_none(),
            "authenticated boot proof must synchronously reclaim stale incarnation guard"
        );

        let new_req = LockRequest::new(key, LockType::Exclusive, &audience)
            .with_owner_incarnation(new_epoch)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(local_client.acquire_lock(&new_req).await.expect("new grant").success);
        assert!(local_client.release(&new_req.lock_id).await.expect("release new grant"));
        clear_peer_capability(&audience);
    }

    #[tokio::test]
    async fn authenticated_boot_proof_reclaims_stale_guards_synchronously_without_tokio_runtime() {
        use rustfs_lock::{GlobalLockManager, LocalClient, LockClient, LockRequest, LockType, ObjectKey};

        let audience = format!("auth-sync-no-rt-reclaim-{}:9000", Uuid::new_v4());
        let initial_epoch = Uuid::new_v4();
        let epoch_one = Uuid::new_v4();
        let epoch_two = Uuid::new_v4();
        clear_peer_capability(&audience);

        let local_client = LocalClient::with_manager(Arc::new(GlobalLockManager::new()));
        let key_first = ObjectKey::new("bucket", "sync-reclaim-first-boot");
        let (reclaimed_init, _) =
            rustfs_lock::client::local::observe_inbound_owner_incarnation_and_reclaim(&audience, initial_epoch, Some(1000)).await;
        assert_eq!(reclaimed_init, 0);

        let initial_req = LockRequest::new(key_first.clone(), LockType::Exclusive, &audience)
            .with_owner_incarnation(initial_epoch)
            .with_ttl(Duration::from_secs(30));
        assert!(local_client.acquire_lock(&initial_req).await.expect("initial grant").success);

        // 1. first_authenticated_boot on a non-Tokio OS thread must synchronously reclaim initial_epoch.
        let audience_first = audience.clone();
        std::thread::spawn(move || {
            assert!(
                tokio::runtime::Handle::try_current().is_err(),
                "helper thread must have no Tokio runtime handle"
            );
            apply_peer_replay_response(
                audience_first,
                PeerReplayState::default(),
                Ok(authenticated_peer_response(epoch_one, true)),
            );
        })
        .join()
        .expect("first boot sync reclaim thread should not panic");

        assert!(rustfs_lock::client::local::is_local_owner_incarnation_retired(&audience, initial_epoch));
        assert!(
            local_client
                .check_status(&initial_req.lock_id)
                .await
                .expect("check initial guard status")
                .is_none(),
            "first_authenticated_boot must synchronously reclaim stale guard even without Tokio Handle"
        );

        let epoch_one_req = LockRequest::new(key_first, LockType::Exclusive, &audience)
            .with_owner_incarnation(epoch_one)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            local_client
                .acquire_lock(&epoch_one_req)
                .await
                .expect("epoch_one grant")
                .success
        );

        // 2. changed_boot_epoch on a non-Tokio OS thread must synchronously reclaim epoch_one.
        let sent_state = peer_replay_state(&audience);
        let audience_second = audience.clone();
        std::thread::spawn(move || {
            assert!(
                tokio::runtime::Handle::try_current().is_err(),
                "helper thread must have no Tokio runtime handle"
            );
            apply_peer_replay_response(audience_second, sent_state, Ok(authenticated_peer_response(epoch_two, true)));
        })
        .join()
        .expect("changed boot sync reclaim thread should not panic");

        assert!(rustfs_lock::client::local::is_local_owner_incarnation_retired(&audience, epoch_one));
        assert!(
            local_client
                .check_status(&epoch_one_req.lock_id)
                .await
                .expect("check epoch_one guard status")
                .is_none(),
            "changed_boot_epoch must synchronously reclaim stale guard even without Tokio Handle"
        );

        let epoch_two_req = LockRequest::new(ObjectKey::new("bucket", "sync-reclaim-first-boot"), LockType::Exclusive, &audience)
            .with_owner_incarnation(epoch_two)
            .with_ttl(Duration::from_secs(30))
            .with_acquire_timeout(Duration::from_millis(50));
        assert!(
            local_client
                .acquire_lock(&epoch_two_req)
                .await
                .expect("epoch_two grant")
                .success
        );
        assert!(local_client.release(&epoch_two_req.lock_id).await.expect("release epoch_two"));
        clear_peer_capability(&audience);
    }

    #[derive(Clone)]
    struct CapabilityBitsetTestService {
        audience: String,
        mode: CapabilityBitsetTestMode,
    }

    #[derive(Clone)]
    enum CapabilityBitsetTestMode {
        LegacyMissing,
        Valid {
            topology_fingerprint: String,
            reader_bits: CapabilityBits,
            writer_bits: CapabilityBits,
        },
        Tampered {
            topology_fingerprint: String,
            reader_bits: CapabilityBits,
            writer_bits: CapabilityBits,
        },
    }

    impl Service<HttpRequest<()>> for CapabilityBitsetTestService {
        type Response = HttpResponse<()>;
        type Error = std::convert::Infallible;
        type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: HttpRequest<()>) -> Self::Future {
            let challenge = tonic_boot_epoch_challenge(request.headers())
                .expect("client challenge must be syntactically valid")
                .expect("authenticated client request must carry a boot epoch challenge");
            let msgpack_requested = tonic_msgpack_manifest_capability_requested(request.headers());
            let mut headers = match &self.mode {
                CapabilityBitsetTestMode::LegacyMissing => {
                    tonic_boot_epoch_response_headers_with_msgpack_capability(&self.audience, challenge, msgpack_requested)
                        .expect("legacy response headers")
                }
                CapabilityBitsetTestMode::Valid {
                    topology_fingerprint,
                    reader_bits,
                    writer_bits,
                }
                | CapabilityBitsetTestMode::Tampered {
                    topology_fingerprint,
                    reader_bits,
                    writer_bits,
                } => tonic_boot_epoch_response_headers_with_capabilities(
                    &self.audience,
                    challenge,
                    msgpack_requested,
                    Some(CapabilityBitsetAdvertisement {
                        bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                        supported_reader_bits: *reader_bits,
                        active_writer_bits: *writer_bits,
                        topology_fingerprint,
                    }),
                )
                .expect("capability bitset response headers"),
            };
            if matches!(self.mode, CapabilityBitsetTestMode::Tampered { .. }) {
                headers.insert(
                    RPC_CAPABILITY_BITSET_HEADER,
                    http::HeaderValue::from_static("v1:0000000000000055:00000000000000ff"),
                );
            }
            let mut response = HttpResponse::new(());
            response.headers_mut().extend(headers);
            std::future::ready(Ok(response))
        }
    }

    #[tokio::test]
    async fn replay_scope_channel_observes_capability_bitset_without_breaking_legacy_or_msgpack() {
        ensure_test_rpc_secret();
        let audience = format!("fleet-cap-peer-{}:9000", Uuid::new_v4());
        let expected_topology = "expected-topology-sha256";
        clear_peer_capability(&audience);

        // 1. 1.0.x peer omits capability bitset headers => Unsupported, zero error, msgpack unaffected.
        let mut legacy_channel = ReplayScopeChannel::new(
            CapabilityBitsetTestService {
                audience: audience.clone(),
                mode: CapabilityBitsetTestMode::LegacyMissing,
            },
            Some(audience.clone()),
            None,
        )
        .with_expected_topology_fingerprint(expected_topology);
        legacy_channel
            .call(replay_scope_request(&audience, "Ping"))
            .await
            .expect("1.0.x peer missing bitset headers must succeed without error");
        let observed_epoch = peer_replay_state(&audience).boot_epoch.expect("boot epoch learned");
        assert_eq!(
            peer_observed_fleet_capability(&audience),
            Some(PeerFleetCapabilityObservation::Unsupported {
                boot_epoch: observed_epoch,
            })
        );
        assert!(matches!(
            peer_replay_state(&audience).msgpack_capability,
            Some(PeerMsgpackCapability::Capable { boot_epoch, .. }) if boot_epoch == observed_epoch
        ));

        // 2. 1.1.0+ peer advertises matching topology + valid capability bitset => Supported.
        let reader_bits = FleetCapabilityRuntime::local_supported_reader_bits();
        let writer_bits = CapabilityBits::SHARD_INTEGRITY_WRITE_V1;
        let mut capable_channel = ReplayScopeChannel::new(
            CapabilityBitsetTestService {
                audience: audience.clone(),
                mode: CapabilityBitsetTestMode::Valid {
                    topology_fingerprint: expected_topology.to_string(),
                    reader_bits,
                    writer_bits,
                },
            },
            Some(audience.clone()),
            None,
        )
        .with_expected_topology_fingerprint(expected_topology);
        capable_channel
            .call(replay_scope_request(&audience, "Ping"))
            .await
            .expect("capable peer RPC must succeed");
        assert_eq!(
            peer_observed_fleet_capability(&audience),
            Some(PeerFleetCapabilityObservation::Supported(AuthenticatedPeerCapabilityBitset {
                boot_epoch: observed_epoch,
                bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                supported_reader_bits: reader_bits,
                active_writer_bits: writer_bits,
            }))
        );

        // 3. Wrong topology fingerprint => Rejected (replaces previous Supported), RPC still succeeds.
        let mut wrong_topology_channel = ReplayScopeChannel::new(
            CapabilityBitsetTestService {
                audience: audience.clone(),
                mode: CapabilityBitsetTestMode::Valid {
                    topology_fingerprint: "other-topology-sha256".to_string(),
                    reader_bits,
                    writer_bits,
                },
            },
            Some(audience.clone()),
            None,
        )
        .with_expected_topology_fingerprint(expected_topology);
        wrong_topology_channel
            .call(replay_scope_request(&audience, "Ping"))
            .await
            .expect("observe-only rejection must not fail RPC or evict connection");
        assert_eq!(
            peer_observed_fleet_capability(&audience),
            Some(PeerFleetCapabilityObservation::Rejected {
                boot_epoch: observed_epoch,
            })
        );

        // 4. Tampered bitset => Rejected while msgpack and replay capabilities stay untouched.
        let mut tampered_channel = ReplayScopeChannel::new(
            CapabilityBitsetTestService {
                audience: audience.clone(),
                mode: CapabilityBitsetTestMode::Tampered {
                    topology_fingerprint: expected_topology.to_string(),
                    reader_bits,
                    writer_bits,
                },
            },
            Some(audience.clone()),
            None,
        )
        .with_expected_topology_fingerprint(expected_topology);
        tampered_channel
            .call(replay_scope_request(&audience, "Ping"))
            .await
            .expect("tampered bitset must remain observe-only in PR 1");
        assert_eq!(
            peer_observed_fleet_capability(&audience),
            Some(PeerFleetCapabilityObservation::Rejected {
                boot_epoch: observed_epoch,
            })
        );
        assert!(matches!(
            peer_replay_state(&audience).msgpack_capability,
            Some(PeerMsgpackCapability::Capable { boot_epoch, .. }) if boot_epoch == observed_epoch
        ));
        // 5. Mixed-case audience lookups normalize consistently and invalid authorities return None.
        assert_eq!(
            peer_observed_fleet_capability(&audience.to_ascii_uppercase()),
            Some(PeerFleetCapabilityObservation::Rejected {
                boot_epoch: observed_epoch,
            })
        );
        assert_eq!(peer_observed_fleet_capability("not a valid authority!!!"), None);
        clear_peer_capability(&audience);
    }

    #[derive(Clone)]
    struct GatedCapabilityBitsetService {
        audience: String,
        topology_fingerprint: String,
        reader_bits: CapabilityBits,
        writer_bits: CapabilityBits,
        gate: Option<Arc<tokio::sync::Notify>>,
    }

    impl Service<HttpRequest<()>> for GatedCapabilityBitsetService {
        type Response = HttpResponse<()>;
        type Error = std::convert::Infallible;
        type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: HttpRequest<()>) -> Self::Future {
            let challenge = tonic_boot_epoch_challenge(request.headers())
                .expect("client challenge must be syntactically valid")
                .expect("authenticated client request must carry a boot epoch challenge");
            let msgpack_requested = tonic_msgpack_manifest_capability_requested(request.headers());
            let headers = tonic_boot_epoch_response_headers_with_capabilities(
                &self.audience,
                challenge,
                msgpack_requested,
                Some(CapabilityBitsetAdvertisement {
                    bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                    supported_reader_bits: self.reader_bits,
                    active_writer_bits: self.writer_bits,
                    topology_fingerprint: &self.topology_fingerprint,
                }),
            )
            .expect("capability bitset response headers");
            let gate = self.gate.clone();
            Box::pin(async move {
                if let Some(gate) = gate {
                    gate.notified().await;
                }
                let mut response = HttpResponse::new(());
                response.headers_mut().extend(headers);
                Ok(response)
            })
        }
    }

    #[tokio::test]
    async fn replay_scope_channel_ignores_reordered_same_epoch_fleet_capability_response() {
        ensure_test_rpc_secret();
        let audience = format!("fleet-cap-order-{}:9000", Uuid::new_v4());
        let expected_topology = "expected-order-topology-sha256";
        clear_peer_capability(&audience);

        let reader_bits = FleetCapabilityRuntime::local_supported_reader_bits();
        let gate = Arc::new(tokio::sync::Notify::new());

        // Dispatch older RPC first (gated before completion) with stale active_writer_bits = EMPTY.
        let mut older_channel = ReplayScopeChannel::new(
            GatedCapabilityBitsetService {
                audience: audience.clone(),
                topology_fingerprint: expected_topology.to_string(),
                reader_bits,
                writer_bits: CapabilityBits::EMPTY,
                gate: Some(Arc::clone(&gate)),
            },
            Some(audience.clone()),
            None,
        )
        .with_expected_topology_fingerprint(expected_topology);
        let older_future = older_channel.call(replay_scope_request(&audience, "Ping"));

        // Dispatch newer RPC second and let it complete first with active_writer_bits = A1.
        let mut newer_channel = ReplayScopeChannel::new(
            GatedCapabilityBitsetService {
                audience: audience.clone(),
                topology_fingerprint: expected_topology.to_string(),
                reader_bits,
                writer_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
                gate: None,
            },
            Some(audience.clone()),
            None,
        )
        .with_expected_topology_fingerprint(expected_topology);
        newer_channel
            .call(replay_scope_request(&audience, "Ping"))
            .await
            .expect("newer RPC must succeed");
        let observed_epoch = peer_replay_state(&audience).boot_epoch.expect("boot epoch learned");
        let expected_newer = PeerFleetCapabilityObservation::Supported(AuthenticatedPeerCapabilityBitset {
            boot_epoch: observed_epoch,
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: reader_bits,
            active_writer_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
        });
        assert_eq!(peer_observed_fleet_capability(&audience), Some(expected_newer));

        // Now complete the older RPC; same-epoch sequence fencing must prevent overwriting newer state.
        gate.notify_one();
        older_future.await.expect("older RPC must succeed");
        assert_eq!(peer_observed_fleet_capability(&audience), Some(expected_newer));
        clear_peer_capability(&audience);
    }

    #[test]
    fn peer_replay_registry_fleet_capability_evicts_oldest_and_fences_topology_epoch() {
        let mut registry = PeerReplayRegistry::default();
        let boot_epoch = Uuid::new_v4();
        let make_obs = |writer_raw: u64| {
            PeerFleetCapabilityObservation::Supported(AuthenticatedPeerCapabilityBitset {
                boot_epoch,
                bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
                supported_reader_bits: FleetCapabilityRuntime::local_supported_reader_bits(),
                active_writer_bits: CapabilityBits::from_raw(writer_raw),
            })
        };

        // Insert FLEET_CAPABILITY_PEER_CAPACITY + 1 peers; peer-0 (oldest recorded_seq) must be evicted.
        let topo_v1 = Arc::new("topo-v1".to_string());
        for i in 0..=FLEET_CAPABILITY_PEER_CAPACITY {
            let seq = next_fleet_capability_dispatch_seq();
            registry.set_fleet_capability(&format!("peer-{i}:9000"), Arc::clone(&topo_v1), seq, make_obs(i as u64));
        }
        assert_eq!(registry.fleet_capability_by_peer.len(), FLEET_CAPABILITY_PEER_CAPACITY);
        assert!(
            !registry.fleet_capability_by_peer.contains_key("peer-0:9000"),
            "oldest peer entry must be evicted deterministically at capacity"
        );
        assert!(registry.fleet_capability_by_peer.contains_key("peer-1:9000"));
        assert!(
            registry
                .fleet_capability_by_peer
                .contains_key(&format!("peer-{FLEET_CAPABILITY_PEER_CAPACITY}:9000"))
        );

        // Stale topology epoch must discard pending observations on apply.
        let audience = format!("fleet-cap-epoch-{}:9000", Uuid::new_v4());
        clear_peer_capability(&audience);
        let stale_epoch = FLEET_CAPABILITY_TOPOLOGY_EPOCH.load(Ordering::Acquire).wrapping_sub(1);
        apply_peer_capabilities_response_for_connection_inner(
            Arc::from(audience.as_str()),
            PeerReplayStateSnapshot::default(),
            Ok(authenticated_peer_response(boot_epoch, true)),
            None,
            Some(PendingFleetCapabilityObservation {
                topology_fingerprint: Arc::new("topo-before-expand".to_string()),
                dispatch_seq: 1,
                expected_topology_epoch: Some(stale_epoch),
                observation: make_obs(2),
            }),
            None,
            false,
        );
        assert_eq!(
            peer_observed_fleet_capability(&audience),
            None,
            "stale topology epoch must discard pre-cutover fleet capability observation"
        );
        clear_peer_capability(&audience);
    }

    #[test]
    fn steady_state_peer_capability_confirmations_advance_dispatch_seq_under_concurrent_load() {
        let audience_str = format!("steady-state-rwlock-{}:9000", Uuid::new_v4());
        let audience: Arc<str> = Arc::from(audience_str.as_str());
        clear_peer_capability(&audience_str);

        let boot_epoch = Uuid::new_v4();
        let topo = Arc::new("steady-topo-v1".to_string());
        let reader_bits = FleetCapabilityRuntime::local_supported_reader_bits();
        let steady_obs = PeerFleetCapabilityObservation::Supported(AuthenticatedPeerCapabilityBitset {
            boot_epoch,
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: reader_bits,
            active_writer_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
        });

        let base_seq = next_fleet_capability_dispatch_seq();
        apply_peer_capabilities_response_for_connection_inner(
            Arc::clone(&audience),
            PeerReplayStateSnapshot::default(),
            Ok(authenticated_peer_response(boot_epoch, true)),
            None,
            Some(PendingFleetCapabilityObservation {
                topology_fingerprint: Arc::clone(&topo),
                dispatch_seq: base_seq,
                expected_topology_epoch: None,
                observation: steady_obs,
            }),
            None,
            false,
        );
        let steady_snapshot = PEER_REPLAY_STATES.read().snapshot(&audience, None);

        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut handles = Vec::with_capacity(8);
        let mut expected_max_seq = base_seq;
        for _ in 0..8 {
            let thread_seq = next_fleet_capability_dispatch_seq();
            expected_max_seq = expected_max_seq.max(thread_seq);
            let barrier = Arc::clone(&barrier);
            let audience = Arc::clone(&audience);
            let topo = Arc::clone(&topo);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                apply_peer_capabilities_response_for_connection_inner(
                    audience,
                    steady_snapshot,
                    Ok(authenticated_peer_response(boot_epoch, true)),
                    None,
                    Some(PendingFleetCapabilityObservation {
                        topology_fingerprint: topo,
                        dispatch_seq: thread_seq,
                        expected_topology_epoch: None,
                        observation: steady_obs,
                    }),
                    None,
                    false,
                );
            }));
        }
        for handle in handles {
            handle.join().expect("steady-state worker thread must not panic");
        }

        let recorded_dispatch = PEER_REPLAY_STATES
            .read()
            .fleet_capability_by_peer
            .get(audience.as_ref())
            .map(|entry| entry.dispatch_seq.load(Ordering::Acquire));
        assert_eq!(recorded_dispatch, Some(expected_max_seq));

        // Out-of-order response with lower dispatch_seq and different writer bits must be ignored.
        let stale_obs = PeerFleetCapabilityObservation::Supported(AuthenticatedPeerCapabilityBitset {
            boot_epoch,
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: reader_bits,
            active_writer_bits: CapabilityBits::EMPTY,
        });
        apply_peer_capabilities_response_for_connection_inner(
            Arc::clone(&audience),
            steady_snapshot,
            Ok(authenticated_peer_response(boot_epoch, true)),
            None,
            Some(PendingFleetCapabilityObservation {
                topology_fingerprint: Arc::clone(&topo),
                dispatch_seq: base_seq,
                expected_topology_epoch: None,
                observation: stale_obs,
            }),
            None,
            false,
        );
        assert_eq!(peer_observed_fleet_capability(&audience_str), Some(steady_obs));
        clear_peer_capability(&audience_str);
    }

    #[test]
    fn rpc_audience_cache_reuses_normalized_arc_and_rejects_invalid_addrs() {
        let addr = "http://UPPERCASE-PEER-NODE.local:9000/data/disk1";
        let first = rpc_audience_for_addr_shared(addr).expect("valid peer URI should resolve");
        let second = rpc_audience_for_addr_shared(addr).expect("cached peer URI should resolve");
        assert_eq!(first.as_ref(), "uppercase-peer-node.local:9000");
        assert!(Arc::ptr_eq(&first, &second), "repeat lookup must reuse the cached Arc<str>");
        assert!(rpc_audience_for_addr_shared("/missing-authority-path").is_err());
        assert!(rpc_audience_for_addr_shared("http:///no-host").is_err());

        // Exercise capacity-bound cache reset beyond RPC_AUDIENCE_CACHE_CAPACITY.
        for idx in 0..=RPC_AUDIENCE_CACHE_CAPACITY + 4 {
            let sample = format!("http://cache-cap-node-{idx}.local:9000/disk");
            let resolved = rpc_audience_for_addr_shared(&sample).expect("bounded cache lookup");
            assert_eq!(resolved.as_ref(), format!("cache-cap-node-{idx}.local:9000"));
        }
        assert!(RPC_AUDIENCE_BY_ADDR.read().len() <= RPC_AUDIENCE_CACHE_CAPACITY);
    }

    #[test]
    fn interceptor_error_precedence_and_non_allowlisted_replay_scope_methods_work() {
        ensure_test_rpc_secret();

        // Missing GrpcMethod must take precedence over missing audience.
        let mut no_audience = gen_tonic_signature_interceptor();
        let err = no_audience
            .call(tonic::Request::new(()))
            .expect_err("missing method metadata must fail");
        assert_eq!(err.message(), "Missing gRPC method metadata");

        // Oversized content-sha256 (> 64 bytes) must fail closed with "No valid auth token".
        let mut interceptor = test_interceptor_for("node-a:9000", true);
        let mut bad_sha_req = tonic::Request::new(());
        bad_sha_req
            .extensions_mut()
            .insert(tonic::GrpcMethod::new("node_service.NodeService", "ReadMultiple"));
        bad_sha_req.metadata_mut().insert(
            RPC_CONTENT_SHA256_HEADER,
            tonic::metadata::MetadataValue::try_from("a".repeat(65).as_str()).expect("metadata value"),
        );
        let sha_err = interceptor.call(bad_sha_req).expect_err("oversized sha256 must fail closed");
        assert_eq!(sha_err.message(), "No valid auth token");

        // Non-allowlisted RPC method ("ReadMultiple") must attach a valid v3 replay-scope signature.
        let audience = format!("non-allowlist-method-{}:9000", Uuid::new_v4());
        clear_peer_capability(&audience);
        let seen_headers = Arc::new(std::sync::Mutex::new(Vec::new()));
        let service = EpochProofService {
            audience: audience.clone(),
            include_capability: true,
            seen_headers: Arc::clone(&seen_headers),
        };
        let mut channel = ReplayScopeChannel::new(service, Some(audience.clone()), None);
        futures::executor::block_on(channel.call(replay_scope_request(&audience, "ReadMultiple")))
            .expect("first ReadMultiple probes epoch");
        let mut second_req = replay_scope_request(&audience, "ReadMultiple");
        let snapshot = PEER_REPLAY_STATES.read().snapshot(&audience, None);
        second_req.extensions_mut().insert(snapshot);
        futures::executor::block_on(channel.call(second_req)).expect("second ReadMultiple attaches v3");
        let captured = seen_headers.lock().expect("captured headers");
        assert_eq!(captured.len(), 2);
        assert!(captured[1].contains_key(RPC_REPLAY_SCOPE_VERSION_HEADER));
        crate::cluster::rpc::http_auth::verify_tonic_rpc_signature(
            &audience,
            "/node_service.NodeService/ReadMultiple",
            &captured[1],
        )
        .expect("v3 signature on ReadMultiple must verify");
        clear_peer_capability(&audience);
    }

    #[test]
    fn fast_path_reader_races_safely_against_writers_and_preserves_monotonic_recorded_seq() {
        let audience_str = format!("rwlock-race-{}:9000", Uuid::new_v4());
        let audience: Arc<str> = Arc::from(audience_str.as_str());
        clear_peer_capability(&audience_str);

        let epoch_a = Uuid::new_v4();
        let epoch_b = Uuid::new_v4();
        let topo = Arc::new("rwlock-race-topo-v1".to_string());
        let reader_bits = FleetCapabilityRuntime::local_supported_reader_bits();
        let obs_a = PeerFleetCapabilityObservation::Supported(AuthenticatedPeerCapabilityBitset {
            boot_epoch: epoch_a,
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: reader_bits,
            active_writer_bits: CapabilityBits::SHARD_INTEGRITY_WRITE_V1,
        });
        let obs_b = PeerFleetCapabilityObservation::Supported(AuthenticatedPeerCapabilityBitset {
            boot_epoch: epoch_b,
            bitset_version: RPC_CAPABILITY_BITSET_VERSION_V1,
            supported_reader_bits: reader_bits,
            active_writer_bits: CapabilityBits::EMPTY,
        });

        let init_seq = next_fleet_capability_dispatch_seq();
        apply_peer_capabilities_response_for_connection_inner(
            Arc::clone(&audience),
            PeerReplayStateSnapshot::default(),
            Ok(authenticated_peer_response(epoch_a, true)),
            None,
            Some(PendingFleetCapabilityObservation {
                topology_fingerprint: Arc::clone(&topo),
                dispatch_seq: init_seq,
                expected_topology_epoch: None,
                observation: obs_a,
            }),
            None,
            false,
        );
        let initial_recorded = PEER_REPLAY_STATES
            .read()
            .fleet_capability_by_peer
            .get(audience.as_ref())
            .expect("initial entry")
            .recorded_seq
            .load(Ordering::Acquire);

        let barrier = Arc::new(std::sync::Barrier::new(6));
        let mut handles = Vec::new();
        for _ in 0..4 {
            let barrier = Arc::clone(&barrier);
            let audience = Arc::clone(&audience);
            let topo = Arc::clone(&topo);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for _ in 0..32 {
                    let snapshot = PEER_REPLAY_STATES.read().snapshot(&audience, None);
                    let seq = next_fleet_capability_dispatch_seq();
                    apply_peer_capabilities_response_for_connection_inner(
                        Arc::clone(&audience),
                        snapshot,
                        Ok(authenticated_peer_response(epoch_a, true)),
                        None,
                        Some(PendingFleetCapabilityObservation {
                            topology_fingerprint: Arc::clone(&topo),
                            dispatch_seq: seq,
                            expected_topology_epoch: None,
                            observation: obs_a,
                        }),
                        None,
                        false,
                    );
                }
            }));
        }
        // Concurrent writer rotating epoch and capability state.
        {
            let barrier = Arc::clone(&barrier);
            let audience = Arc::clone(&audience);
            let topo = Arc::clone(&topo);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for idx in 0..8 {
                    let snapshot = PEER_REPLAY_STATES.read().snapshot(&audience, None);
                    let (epoch, obs) = if idx % 2 == 0 { (epoch_b, obs_b) } else { (epoch_a, obs_a) };
                    apply_peer_capabilities_response_for_connection_inner(
                        Arc::clone(&audience),
                        snapshot,
                        Ok(authenticated_peer_response(epoch, idx % 3 != 0)),
                        None,
                        Some(PendingFleetCapabilityObservation {
                            topology_fingerprint: Arc::clone(&topo),
                            dispatch_seq: next_fleet_capability_dispatch_seq(),
                            expected_topology_epoch: None,
                            observation: obs,
                        }),
                        None,
                        false,
                    );
                }
            }));
        }
        // Concurrent writer removing this peer entry and inserting/removing sibling peers under write lock.
        {
            let barrier = Arc::clone(&barrier);
            let audience = Arc::clone(&audience);
            let topo = Arc::clone(&topo);
            handles.push(std::thread::spawn(move || {
                barrier.wait();
                for idx in 0..16 {
                    if idx % 4 == 0 {
                        PEER_REPLAY_STATES.write().fleet_capability_by_peer.remove(audience.as_ref());
                    }
                    let peer_id = format!("rwlock-sibling-{}-{idx}:9000", Uuid::new_v4());
                    PEER_REPLAY_STATES.write().set_fleet_capability(
                        &peer_id,
                        Arc::clone(&topo),
                        next_fleet_capability_dispatch_seq(),
                        obs_a,
                    );
                    PEER_REPLAY_STATES.write().fleet_capability_by_peer.remove(&peer_id);
                }
            }));
        }
        for handle in handles {
            handle.join().expect("reader/writer race worker must not panic");
        }

        // Re-pin epoch_a cleanly after the race and assert two sequential fast-path confirmations
        // advance both dispatch_seq and recorded_seq strictly monotonically.
        set_peer_capability(
            &audience_str,
            PeerReplayState {
                boot_epoch: Some(epoch_a),
                cache_capability: Some(PeerReplayCapability::Capable { boot_epoch: epoch_a }),
                msgpack_capability: None,
            },
        );
        let snap = PEER_REPLAY_STATES.read().snapshot(&audience, None);
        let d1 = next_fleet_capability_dispatch_seq();
        apply_peer_capabilities_response_for_connection_inner(
            Arc::clone(&audience),
            snap,
            Ok(authenticated_peer_response(epoch_a, true)),
            None,
            Some(PendingFleetCapabilityObservation {
                topology_fingerprint: Arc::clone(&topo),
                dispatch_seq: d1,
                expected_topology_epoch: None,
                observation: obs_a,
            }),
            None,
            false,
        );
        let r1 = PEER_REPLAY_STATES
            .read()
            .fleet_capability_by_peer
            .get(audience.as_ref())
            .expect("entry restored")
            .recorded_seq
            .load(Ordering::Acquire);
        let d2 = next_fleet_capability_dispatch_seq();
        apply_peer_capabilities_response_for_connection_inner(
            Arc::clone(&audience),
            snap,
            Ok(authenticated_peer_response(epoch_a, true)),
            None,
            Some(PendingFleetCapabilityObservation {
                topology_fingerprint: Arc::clone(&topo),
                dispatch_seq: d2,
                expected_topology_epoch: None,
                observation: obs_a,
            }),
            None,
            false,
        );
        let (final_dispatch, r2) = {
            let states = PEER_REPLAY_STATES.read();
            let entry = states.fleet_capability_by_peer.get(audience.as_ref()).expect("entry present");
            (entry.dispatch_seq.load(Ordering::Acquire), entry.recorded_seq.load(Ordering::Acquire))
        };
        assert_eq!(final_dispatch, d2);
        assert!(r1 > initial_recorded && r2 > r1, "recorded_seq must advance strictly monotonically");
        clear_peer_capability(&audience_str);
    }
}
